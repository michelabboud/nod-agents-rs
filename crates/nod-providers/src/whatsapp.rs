//! WhatsApp Cloud API provider (port of the WhatsApp parts of
//! upstream `src/providers/chat-sdk/index.ts`): webhook
//! verification, envelope/message parsing, and Cloud API sends.
//!
//! Upstream routes through the Chat SDK's WhatsApp adapter; this
//! port calls the Graph API directly with the same observable
//! payloads. Inbound handling is text-and-reactions only, as
//! upstream: other message types parse-fail and are dropped.
//! The linked-device (Baileys) transport in
//! `providers/chat-sdk/whatsapp.ts` is not ported here.
//! GAP-2 A1 (G10) verdict: implement it in-process via
//! `whatsapp-rust` 0.8.0 behind a future
//! `nod_providers::whatsapp_linked` module (staged W1 storage
//! spike over the vault-sealed channel-session slots, W2 text,
//! W3 media; Node sidecar is the named fallback). Until W1
//! lands, the server's `LinkedWhatsAppTransport` stays
//! fail-closed (`PairingUnavailable`) and linked mode yields
//! no transport config — this module remains Cloud-only by
//! design, never a stub that pretends to link. Thread ids are
//! internal to the port (`whatsapp:{from}`).

use std::time::Duration;

use hmac::{Hmac, KeyInit, Mac};
use serde_json::{Value, json};
use sha2::Sha256;

use crate::telegram::{secret_matches, telegram_chunks, utf16_len};

pub const WHATSAPP_IMAGE_BYTES: usize = 5 * 1024 * 1024;
pub const WHATSAPP_TEXT_LIMIT: usize = 4096;

const DEFAULT_API_URL: &str = "https://graph.facebook.com/v25.0";
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
const UPLOAD_TIMEOUT: Duration = Duration::from_secs(60);

type HmacSha256 = Hmac<Sha256>;

#[derive(Debug, Clone)]
pub struct WhatsAppApiError {
    pub status: u16,
    pub code: Option<i64>,
    pub message: String,
}

impl std::fmt::Display for WhatsAppApiError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.message)
    }
}

impl std::error::Error for WhatsAppApiError {}

/// Upstream `WhatsAppUploadError`: fixed message, cause retained.
#[derive(Debug, Clone)]
pub struct WhatsAppUploadError {
    pub cause: String,
}

impl std::fmt::Display for WhatsAppUploadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "The image could not be uploaded.")
    }
}

impl std::error::Error for WhatsAppUploadError {}

#[derive(Debug)]
pub enum WhatsAppError {
    Api(WhatsAppApiError),
    Upload(WhatsAppUploadError),
    Http(String),
    Unavailable(String),
}

impl WhatsAppError {
    /// Upstream `post` classification: upload failures and Graph
    /// 4xx refusals (except 408/499) mark the file unsent rather
    /// than failing the whole post.
    pub fn is_unsendable(&self) -> bool {
        match self {
            WhatsAppError::Upload(_) => true,
            WhatsAppError::Api(api) => {
                (400..500).contains(&api.status) && api.status != 408 && api.status != 499
            }
            WhatsAppError::Http(_) | WhatsAppError::Unavailable(_) => false,
        }
    }
}

impl std::fmt::Display for WhatsAppError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            WhatsAppError::Api(error) => write!(f, "{error}"),
            WhatsAppError::Upload(error) => write!(f, "{error}"),
            WhatsAppError::Http(message) | WhatsAppError::Unavailable(message) => {
                write!(f, "{message}")
            }
        }
    }
}

impl std::error::Error for WhatsAppError {}

fn digits_in_range(value: &str, min: usize, max: usize) -> bool {
    (min..=max).contains(&value.len()) && value.bytes().all(|byte| byte.is_ascii_digit())
}

/// Port of the `WHATSAPP_*` validation in upstream's
/// `channelConfiguration`.
pub fn whatsapp_missing(
    access_token: Option<&str>,
    app_secret: Option<&str>,
    phone_number_id: Option<&str>,
    verify_token: Option<&str>,
    allowed_number: Option<&str>,
    policy_confirmed: bool,
) -> Vec<String> {
    let required: [(&str, Option<&str>); 5] = [
        ("WHATSAPP_ACCESS_TOKEN", access_token),
        ("WHATSAPP_APP_SECRET", app_secret),
        ("WHATSAPP_PHONE_NUMBER_ID", phone_number_id),
        ("WHATSAPP_VERIFY_TOKEN", verify_token),
        ("WHATSAPP_ALLOWED_NUMBER", allowed_number),
    ];
    let mut missing: Vec<String> = required
        .into_iter()
        .filter(|(_, value)| value.is_none_or(|text| text.is_empty()))
        .map(|(key, _)| key.to_string())
        .collect();
    if let Some(number) = allowed_number
        && !number.is_empty()
        && !digits_in_range(number, 7, 15)
    {
        missing.push("WHATSAPP_ALLOWED_NUMBER".to_string());
    }
    if let Some(phone_id) = phone_number_id
        && !phone_id.is_empty()
        && !digits_in_range(phone_id, 1, usize::MAX)
    {
        missing.push("WHATSAPP_PHONE_NUMBER_ID".to_string());
    }
    if !policy_confirmed {
        missing.push("WHATSAPP_POLICY_CONFIRMED".to_string());
    }
    missing
}

// ---- Webhook verification (index.ts `receive` GET + signature) -------------

/// GET verification handshake: returns the challenge to echo, or
/// the upstream 403 marker message.
pub fn verify_challenge(query: &Value, expected_token: &str) -> Result<String, String> {
    let invalid = || "Invalid webhook.".to_string();
    let map = query.as_object().ok_or_else(invalid)?;
    if map.get("hub.mode").and_then(Value::as_str) != Some("subscribe") {
        return Err(invalid());
    }
    let presented = map.get("hub.verify_token").and_then(Value::as_str);
    if !secret_matches(presented, expected_token) {
        return Err(invalid());
    }
    let challenge = map
        .get("hub.challenge")
        .and_then(Value::as_str)
        .ok_or_else(invalid)?;
    if !digits_in_range(challenge, 1, 256) {
        return Err(invalid());
    }
    Ok(challenge.to_string())
}

fn hex_lower(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        out.push_str(&format!("{byte:02x}"));
    }
    out
}

/// `x-hub-signature-256` check: HMAC-SHA256 over the raw body,
/// compared in constant time.
pub fn signature_valid(body: &[u8], signature_header: Option<&str>, app_secret: &str) -> bool {
    let mut mac =
        HmacSha256::new_from_slice(app_secret.as_bytes()).expect("HMAC accepts any key length");
    mac.update(body);
    let expected = format!("sha256={}", hex_lower(&mac.finalize().into_bytes()));
    secret_matches(signature_header, &expected)
}

// ---- Envelope and message schemas (index.ts zod schemas) -------------------

#[derive(Debug, Clone, PartialEq)]
pub struct WhatsAppReaction {
    pub id: String,
    pub from: String,
    pub message_id: String,
    pub emoji: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct WhatsAppTextMessage {
    pub id: String,
    pub from: String,
    /// Epoch seconds as sent (validated `^\d{1,12}$`).
    pub timestamp: String,
    pub context_id: Option<String>,
    pub body: String,
}

fn bounded(value: &Value, min_units: usize, max_units: usize) -> Option<String> {
    let text = value.as_str()?;
    let units = utf16_len(text);
    (units >= min_units && units <= max_units).then(|| text.to_string())
}

fn phone_number(value: &Value) -> Option<String> {
    let text = value.as_str()?;
    digits_in_range(text, 7, 15).then(|| text.to_string())
}

/// `whatsappReaction.safeParse` equivalent.
pub fn parse_reaction(value: &Value) -> Option<WhatsAppReaction> {
    let map = value.as_object()?;
    if map.get("type") != Some(&json!("reaction")) {
        return None;
    }
    let reaction = map.get("reaction")?.as_object()?;
    Some(WhatsAppReaction {
        id: bounded(map.get("id")?, 1, 256)?,
        from: phone_number(map.get("from")?)?,
        message_id: bounded(reaction.get("message_id")?, 1, 256)?,
        emoji: match reaction.get("emoji") {
            None => None,
            Some(item) => Some(bounded(item, 0, 64)?),
        },
    })
}

/// `whatsappMessage.safeParse` equivalent: text messages only.
pub fn parse_text_message(value: &Value) -> Option<WhatsAppTextMessage> {
    let map = value.as_object()?;
    if map.get("type") != Some(&json!("text")) {
        return None;
    }
    let timestamp = map.get("timestamp")?.as_str()?;
    if !digits_in_range(timestamp, 1, 12) {
        return None;
    }
    let text = map.get("text")?.as_object()?;
    let body = text.get("body")?.as_str()?;
    let body = body.trim();
    if body.is_empty() {
        return None;
    }
    let context_id = match map.get("context") {
        None => None,
        Some(item) => {
            let context = item.as_object()?;
            Some(bounded(context.get("id")?, 1, usize::MAX)?)
        }
    };
    Some(WhatsAppTextMessage {
        id: bounded(map.get("id")?, 1, usize::MAX)?,
        from: phone_number(map.get("from")?)?,
        timestamp: timestamp.to_string(),
        context_id,
        body: body.to_string(),
    })
}

/// Flattened `(phone_number_id, raw message)` pairs from a
/// webhook envelope, keeping only `messages` changes with a
/// metadata phone number id, as upstream's receive loop does.
/// An invalid envelope yields no pairs.
pub fn envelope_messages(value: &Value) -> Vec<(String, Value)> {
    let Some(map) = value.as_object() else {
        return Vec::new();
    };
    if map.get("object") != Some(&json!("whatsapp_business_account")) {
        return Vec::new();
    }
    let Some(entries) = map.get("entry").and_then(Value::as_array) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for entry in entries {
        let Some(changes) = entry.get("changes").and_then(Value::as_array) else {
            continue;
        };
        for change in changes {
            if change.get("field").and_then(Value::as_str) != Some("messages") {
                continue;
            }
            let Some(value) = change.get("value").and_then(Value::as_object) else {
                continue;
            };
            let Some(phone_number_id) = value
                .get("metadata")
                .and_then(|metadata| metadata.get("phone_number_id"))
                .and_then(Value::as_str)
            else {
                continue;
            };
            if let Some(messages) = value.get("messages").and_then(Value::as_array) {
                for message in messages {
                    out.push((phone_number_id.to_string(), message.clone()));
                }
            }
        }
    }
    out
}

pub fn thread_id(from: &str) -> String {
    format!("whatsapp:{from}")
}

pub fn parse_thread_id(value: &str) -> Option<&str> {
    value.strip_prefix("whatsapp:")
}

/// Split formatted text for sending. Upstream formats markdown,
/// converts emoji placeholders, then applies its adapter's
/// `splitMessage` (4096-char parts, blank parts dropped); the
/// splitter's internals are opaque, so this port splits at the
/// same limit with the Telegram chunker's boundary rules and
/// drops blank parts the same way.
pub fn whatsapp_chunks(formatted: &str) -> Vec<String> {
    telegram_chunks(formatted, WHATSAPP_TEXT_LIMIT)
        .into_iter()
        .filter(|part| !part.trim().is_empty())
        .collect()
}

// ---- Cloud API client -------------------------------------------------------

pub struct WhatsAppClient {
    http: reqwest::Client,
    access_token: String,
    phone_number_id: String,
    api_url: String,
}

impl WhatsAppClient {
    pub fn new(access_token: String, phone_number_id: String) -> Self {
        Self::with_api_url(access_token, phone_number_id, DEFAULT_API_URL)
    }

    pub fn with_api_url(
        access_token: String,
        phone_number_id: String,
        api_url: impl Into<String>,
    ) -> Self {
        Self {
            http: reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .build()
                .unwrap_or_default(),
            access_token,
            phone_number_id,
            api_url: api_url.into().trim_end_matches('/').to_string(),
        }
    }

    pub fn phone_number_id(&self) -> &str {
        &self.phone_number_id
    }

    fn redact(&self, text: &str) -> String {
        if self.access_token.is_empty() {
            return text.to_string();
        }
        text.replace(&self.access_token, "[redacted]")
    }

    fn interpret(&self, status: u16, body: Value) -> Result<Value, WhatsAppError> {
        if (200..300).contains(&status) {
            return Ok(body);
        }
        let error = body.get("error");
        let code = error
            .and_then(|item| item.get("code"))
            .and_then(Value::as_i64);
        let message = error
            .and_then(|item| item.get("message"))
            .and_then(Value::as_str)
            .map(|text| self.redact(text))
            .unwrap_or_else(|| format!("WhatsApp request failed with status {status}."));
        Err(WhatsAppError::Api(WhatsAppApiError {
            status,
            code,
            message,
        }))
    }

    async fn post_json(
        &self,
        path: &str,
        payload: Value,
        timeout: Duration,
    ) -> Result<Value, WhatsAppError> {
        let url = format!("{}{path}", self.api_url);
        let response = self
            .http
            .post(&url)
            .bearer_auth(&self.access_token)
            .json(&payload)
            .timeout(timeout)
            .send()
            .await
            .map_err(|error| WhatsAppError::Http(self.redact(&error.to_string())))?;
        let status = response.status().as_u16();
        let body: Value = response.json().await.unwrap_or(Value::Null);
        self.interpret(status, body)
    }

    fn first_message_id(result: &Value) -> Result<String, WhatsAppError> {
        result
            .pointer("/messages/0/id")
            .and_then(Value::as_str)
            .map(str::to_string)
            .ok_or_else(|| {
                WhatsAppError::Unavailable("WhatsApp send response had no message id.".to_string())
            })
    }

    pub async fn send_text(
        &self,
        to: &str,
        body: &str,
        reply_to_message_id: Option<&str>,
    ) -> Result<String, WhatsAppError> {
        let mut payload = json!({
            "messaging_product": "whatsapp",
            "to": to,
            "type": "text",
            "text": { "body": body },
        });
        if let Some(reply_to) = reply_to_message_id {
            payload["context"] = json!({ "message_id": reply_to });
        }
        let result = self
            .post_json(
                &format!("/{}/messages", self.phone_number_id),
                payload,
                REQUEST_TIMEOUT,
            )
            .await?;
        Self::first_message_id(&result)
    }

    pub async fn send_image(
        &self,
        to: &str,
        media_id: &str,
        caption: Option<&str>,
    ) -> Result<String, WhatsAppError> {
        let mut image = json!({ "id": media_id });
        if let Some(caption) = caption {
            image["caption"] = json!(caption);
        }
        let result = self
            .post_json(
                &format!("/{}/messages", self.phone_number_id),
                json!({
                    "messaging_product": "whatsapp",
                    "to": to,
                    "type": "image",
                    "image": image,
                }),
                REQUEST_TIMEOUT,
            )
            .await?;
        Self::first_message_id(&result)
    }

    pub async fn react(
        &self,
        to: &str,
        message_id: &str,
        emoji: &str,
    ) -> Result<String, WhatsAppError> {
        let result = self
            .post_json(
                &format!("/{}/messages", self.phone_number_id),
                json!({
                    "messaging_product": "whatsapp",
                    "to": to,
                    "type": "reaction",
                    "reaction": { "message_id": message_id, "emoji": emoji },
                }),
                REQUEST_TIMEOUT,
            )
            .await?;
        Self::first_message_id(&result)
    }

    /// Read receipt + typing indicator (upstream `typing`).
    pub async fn mark_read_typing(&self, message_id: &str) -> Result<(), WhatsAppError> {
        let result = self
            .post_json(
                &format!("/{}/messages", self.phone_number_id),
                json!({
                    "messaging_product": "whatsapp",
                    "status": "read",
                    "message_id": message_id,
                    "typing_indicator": { "type": "text" },
                }),
                REQUEST_TIMEOUT,
            )
            .await?;
        if result.get("success") == Some(&Value::Bool(false)) {
            return Err(WhatsAppError::Unavailable(
                "WhatsApp did not show typing.".to_string(),
            ));
        }
        Ok(())
    }

    /// Media upload; every failure surfaces as upstream's
    /// `WhatsAppUploadError` with the fixed message.
    pub async fn upload_media(
        &self,
        bytes: &[u8],
        file_name: &str,
        mime_type: &str,
    ) -> Result<String, WhatsAppError> {
        let result = self.upload_media_inner(bytes, file_name, mime_type).await;
        match result {
            Err(error) => Err(WhatsAppError::Upload(WhatsAppUploadError {
                cause: error.to_string(),
            })),
            Ok(result) => result
                .get("id")
                .and_then(Value::as_str)
                .map(str::to_string)
                .ok_or_else(|| {
                    WhatsAppError::Upload(WhatsAppUploadError {
                        cause: "WhatsApp upload response had no media id.".to_string(),
                    })
                }),
        }
    }

    async fn upload_media_inner(
        &self,
        bytes: &[u8],
        file_name: &str,
        mime_type: &str,
    ) -> Result<Value, WhatsAppError> {
        let part = reqwest::multipart::Part::bytes(bytes.to_vec())
            .file_name(file_name.to_string())
            .mime_str(mime_type)
            .map_err(|error| WhatsAppError::Http(error.to_string()))?;
        let form = reqwest::multipart::Form::new()
            .text("messaging_product", "whatsapp")
            .part("file", part);
        let url = format!("{}/{}/media", self.api_url, self.phone_number_id);
        let response = self
            .http
            .post(&url)
            .bearer_auth(&self.access_token)
            .multipart(form)
            .timeout(UPLOAD_TIMEOUT)
            .send()
            .await
            .map_err(|error| WhatsAppError::Http(self.redact(&error.to_string())))?;
        let status = response.status().as_u16();
        let body: Value = response.json().await.unwrap_or(Value::Null);
        self.interpret(status, body)
    }

    /// Media download by id: resolve the short-lived URL, then
    /// fetch bytes with an explicit cap.
    pub async fn download_media(
        &self,
        media_id: &str,
        cap_bytes: usize,
    ) -> Result<Vec<u8>, WhatsAppError> {
        let url = format!("{}/{media_id}", self.api_url);
        let info_response = self
            .http
            .get(&url)
            .bearer_auth(&self.access_token)
            .timeout(REQUEST_TIMEOUT)
            .send()
            .await
            .map_err(|error| WhatsAppError::Http(self.redact(&error.to_string())))?;
        let status = info_response.status().as_u16();
        let info: Value = info_response.json().await.unwrap_or(Value::Null);
        let info = self.interpret(status, info)?;
        let download_url = info.get("url").and_then(Value::as_str).ok_or_else(|| {
            WhatsAppError::Unavailable("WhatsApp media lookup had no url.".to_string())
        })?;
        let mut response = self
            .http
            .get(download_url)
            .bearer_auth(&self.access_token)
            .timeout(UPLOAD_TIMEOUT)
            .send()
            .await
            .map_err(|error| WhatsAppError::Http(self.redact(&error.to_string())))?;
        let status = response.status().as_u16();
        if status != 200 {
            let body: Value = response.json().await.unwrap_or(Value::Null);
            return Err(self.interpret(status, body).unwrap_err());
        }
        if response.content_length().unwrap_or(0) > cap_bytes as u64 {
            return Err(WhatsAppError::Unavailable(format!(
                "The WhatsApp media exceeds {cap_bytes} bytes."
            )));
        }
        let mut bytes = Vec::new();
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|error| WhatsAppError::Http(self.redact(&error.to_string())))?
        {
            if bytes.len() + chunk.len() > cap_bytes {
                return Err(WhatsAppError::Unavailable(format!(
                    "The WhatsApp media exceeds {cap_bytes} bytes."
                )));
            }
            bytes.extend_from_slice(&chunk);
        }
        Ok(bytes)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn config_missing_matrix() {
        assert!(
            whatsapp_missing(
                Some("tok"),
                Some("secret"),
                Some("123456789"),
                Some("verify"),
                Some("4915112345678"),
                true,
            )
            .is_empty()
        );
        let missing = whatsapp_missing(None, None, None, None, None, false);
        assert_eq!(
            missing,
            [
                "WHATSAPP_ACCESS_TOKEN",
                "WHATSAPP_APP_SECRET",
                "WHATSAPP_PHONE_NUMBER_ID",
                "WHATSAPP_VERIFY_TOKEN",
                "WHATSAPP_ALLOWED_NUMBER",
                "WHATSAPP_POLICY_CONFIRMED",
            ]
        );
        // Format violations are reported by name.
        let missing = whatsapp_missing(
            Some("tok"),
            Some("secret"),
            Some("phone-1"),
            Some("verify"),
            Some("123"),
            true,
        );
        assert!(missing.contains(&"WHATSAPP_PHONE_NUMBER_ID".to_string()));
        assert!(missing.contains(&"WHATSAPP_ALLOWED_NUMBER".to_string()));
        assert!(!missing.contains(&"WHATSAPP_POLICY_CONFIRMED".to_string()));
    }

    #[test]
    fn webhook_challenge_verification() {
        let query = json!({
            "hub.mode": "subscribe",
            "hub.verify_token": "verify-me",
            "hub.challenge": "115820",
        });
        assert_eq!(verify_challenge(&query, "verify-me").unwrap(), "115820");
        assert!(verify_challenge(&query, "wrong").is_err());

        let mut bad_mode = query.clone();
        bad_mode["hub.mode"] = json!("unsubscribe");
        assert!(verify_challenge(&bad_mode, "verify-me").is_err());

        let mut bad_challenge = query.clone();
        bad_challenge["hub.challenge"] = json!("12ab");
        assert!(verify_challenge(&bad_challenge, "verify-me").is_err());

        let mut long_challenge = query.clone();
        long_challenge["hub.challenge"] = json!("1".repeat(257));
        assert!(verify_challenge(&long_challenge, "verify-me").is_err());
    }

    #[test]
    fn webhook_signature_matches_rfc4231() {
        // RFC 4231 test case 1: key = 20 bytes of 0x0b,
        // data = "Hi There".
        let key = "\u{b}".repeat(20);
        let signature = "sha256=b0344c61d8db38535ca8afceaf0bf12b881dc200c9833da726e9376c2e32cff7";
        assert!(signature_valid(b"Hi There", Some(signature), &key));
        assert!(!signature_valid(b"Hi Therf", Some(signature), &key));
        assert!(!signature_valid(b"Hi There", None, &key));
        assert!(!signature_valid(b"Hi There", Some("sha256=00"), &key));
    }

    #[test]
    fn envelope_and_message_parsing() {
        let envelope = json!({
            "object": "whatsapp_business_account",
            "entry": [{
                "changes": [
                    {
                        "field": "messages",
                        "value": {
                            "metadata": { "phone_number_id": "109876" },
                            "messages": [
                                {
                                    "id": "wamid.1",
                                    "from": "4915112345678",
                                    "timestamp": "1700000000",
                                    "type": "text",
                                    "text": { "body": "  hello there  " }
                                },
                                {
                                    "id": "wamid.2",
                                    "from": "4915112345678",
                                    "timestamp": "1700000001",
                                    "type": "reaction",
                                    "reaction": { "message_id": "wamid.0", "emoji": "👍" }
                                },
                                {
                                    "id": "wamid.3",
                                    "from": "4915112345678",
                                    "timestamp": "1700000002",
                                    "type": "image",
                                    "image": { "id": "media1" }
                                }
                            ]
                        }
                    },
                    {
                        "field": "statuses",
                        "value": { "metadata": { "phone_number_id": "109876" } }
                    }
                ]
            }]
        });
        let flat = envelope_messages(&envelope);
        assert_eq!(flat.len(), 3);
        assert_eq!(flat[0].0, "109876");

        let text = parse_text_message(&flat[0].1).unwrap();
        assert_eq!(text.body, "hello there");
        assert_eq!(text.context_id, None);

        let reaction = parse_reaction(&flat[1].1).unwrap();
        assert_eq!(reaction.message_id, "wamid.0");
        assert_eq!(reaction.emoji.as_deref(), Some("👍"));

        // Media messages are dropped upstream (text-only inbound).
        assert!(parse_text_message(&flat[2].1).is_none());
        assert!(parse_reaction(&flat[0].1).is_none());

        let wrong_object = json!({ "object": "other", "entry": [] });
        assert!(envelope_messages(&wrong_object).is_empty());
    }

    #[test]
    fn chunks_split_and_filter() {
        assert!(whatsapp_chunks("   ").is_empty());
        assert_eq!(whatsapp_chunks("hello"), vec!["hello".to_string()]);

        let long = "a".repeat(9000);
        let parts = whatsapp_chunks(&long);
        assert_eq!(parts.len(), 3);
        assert!(parts.iter().all(|part| utf16_len(part) <= 4096));

        let with_blanks = format!("{}\n\n\n\n{}", "x".repeat(10), "y".repeat(10));
        let parts = whatsapp_chunks(&with_blanks);
        assert!(parts.iter().all(|part| !part.trim().is_empty()));
    }

    #[test]
    fn unsendable_classification() {
        let api = |status: u16| {
            WhatsAppError::Api(WhatsAppApiError {
                status,
                code: None,
                message: "boom".to_string(),
            })
        };
        assert!(
            WhatsAppError::Upload(WhatsAppUploadError {
                cause: "x".to_string()
            })
            .is_unsendable()
        );
        assert!(api(400).is_unsendable());
        assert!(api(404).is_unsendable());
        assert!(!api(408).is_unsendable());
        assert!(!api(499).is_unsendable());
        assert!(!api(500).is_unsendable());
        assert!(!WhatsAppError::Http("x".to_string()).is_unsendable());
    }

    #[test]
    fn thread_id_helpers() {
        assert_eq!(thread_id("49151"), "whatsapp:49151");
        assert_eq!(parse_thread_id("whatsapp:49151"), Some("49151"));
        assert_eq!(parse_thread_id("telegram:55"), None);
    }
}
