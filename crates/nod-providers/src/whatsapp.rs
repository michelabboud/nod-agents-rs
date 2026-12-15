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
//! `whatsapp-rust` 0.8.0 (staged W1 storage spike, W2 text,
//! W3 media; Node sidecar is the named fallback). The W1a
//! spike over vault-sealed PG slots FAILED its size gate
//! (see the `whatsapp_linked` module docs below): the
//! crate `Backend` needs ~62 required methods plus
//! fail-closed pending-inbound CAS methods, too
//! large/stateful for slots in one slice. Landed instead:
//! plan fallback (i), the crate `SqliteStore` under the
//! data root with the vault `channel_sessions.revision`
//! row as wipe/fence. This file's Cloud client is
//! unchanged; linked lives in the `whatsapp_linked`
//! submodule. Thread ids are internal to the port
//! (`whatsapp:{from}`).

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

// ---- Linked-device transport (GAP-2 A1/G10, staged W1-W3) -------------------
//
// W1a storage spike (verified 2026-12-10 against the published
// whatsapp-rust/wacore 0.8.0 sources): `BotBuilder::with_backend`
// takes a `Backend` bundle = SignalStore (33 methods) +
// AppSyncStore (16) + ProtocolStore (48) + MsgSecretStore (5) +
// DeviceStore (8). After trait defaults, ~62 methods remain
// REQUIRED, and the pending-inbound durability methods default
// to fail-closed `Err(unsupported_pending_inbound)` with CAS
// revision semantics (`replace_pending_inbound_if`,
// `insert_pending_batch_if_missing`, bounded group reads).
// AppSync `commit_patch`/`commit_snapshot_with_labels` demand
// multi-slot atomicity (version + mutation MACs + labels in
// one transaction). Struct codecs are NOT the blocker: Device,
// AppStateSyncKey, LidPnMappingEntry, TcTokenEntry,
// MsgSecretEntry and DeviceListRecord all derive
// Serialize/Deserialize, sessions/prekeys are far under the
// 1 MiB/slot cap, and per-message PG round-trips would be
// acceptable. The gate that fails is the plan's own second
// criterion: the trait surface proves too large/stateful for
// vault slots in one slice (plus a layering mismatch —
// nod-providers has no sqlx/seal access, so the Backend would
// need a new cross-crate slot-store seam and a delegating
// generic Backend, a second large unverifiable surface).
//
// Landed: plan fallback (i). The crate `SqliteStore` (feature
// `sqlite-storage-bundled`, no system SQLite) under the data
// root; the PG `channel_sessions.revision` row stays the
// wipe/fence mechanism (server side). Documented divergence:
// linked session bytes are NOT vault-sealed at rest — they sit
// in a 0600 file inside a 0700 directory; unlink deletes the
// file and bumps the revision. Node sidecar remains the named
// fallback if the sqlite path fails live. Never `voip*`
// features. MSRV: whatsapp-rust 0.8.0 needs rustc 1.95+
// (workspace pin is 1.100.0; `workspace.package.rust-version`
// 1.94 must rise — integration step, root Cargo.toml).
#[cfg(feature = "whatsapp-linked")]
pub mod whatsapp_linked {
    use std::collections::VecDeque;
    use std::path::Path;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use nod_ports::ChannelLinkStatus;
    use sha2::{Digest, Sha256};
    use whatsapp_rust::download::{DownloadLimits, DownloadParams, MediaType};
    use whatsapp_rust::media::{AudioOptions, DocumentOptions, ImageOptions, VideoOptions};
    use whatsapp_rust::pair_code::PairCodeOptions;
    use whatsapp_rust::prelude::*;
    use whatsapp_rust::upload::UploadOptions;

    pub use whatsapp_rust::Jid;
    pub use whatsapp_rust::prelude::{BotHandle, Client};
    use whatsapp_rust::{MessageId, SendOptions};

    /// Inbound media cap at the adapter boundary (upstream 50 MiB).
    pub const LINKED_MEDIA_BYTES: u64 = 50 * 1024 * 1024;
    /// Bounded inbound queue (upstream 1000 pending).
    pub const LINKED_QUEUE_CAP: usize = 1000;
    /// Overall pairing window: QR codes refresh inside it
    /// (upstream 5 min pairing expiry).
    const PAIRING_WINDOW: Duration = Duration::from_secs(300);

    fn now_ms() -> i64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|elapsed| elapsed.as_millis() as i64)
            .unwrap_or(0)
    }

    fn iso_ms(ms: i64) -> Option<String> {
        let nanos = i128::from(ms).checked_mul(1_000_000)?;
        let moment = time::OffsetDateTime::from_unix_timestamp_nanos(nanos).ok()?;
        moment
            .format(&time::format_description::well_known::Rfc3339)
            .ok()
    }

    /// Digits before `@` in a JID string (`49151@s.whatsapp.net`).
    pub fn jid_user(jid: &str) -> &str {
        jid.split('@').next().unwrap_or(jid)
    }

    /// Other-Nod tag (upstream `nodTag`, 36e61cd9): the first
    /// eight uppercase hex chars of the SHA-256 of
    /// `nod-whatsapp:<prefix>`, appended to a generated message
    /// id prefix so any updated Nod can recognize the message
    /// as one a Nod sent.
    fn nod_tag(prefix: &str) -> String {
        let mut hasher = Sha256::new();
        hasher.update(format!("nod-whatsapp:{prefix}").as_bytes());
        let digest = hasher.finalize();
        digest[..4]
            .iter()
            .map(|byte| format!("{byte:02X}"))
            .collect::<String>()
    }

    /// A fresh outgoing message id carrying this Nod's tag
    /// (upstream `nodMessageId`): a Baileys-shaped `3EB0` plus
    /// ten random uppercase hex chars (the 14-char prefix),
    /// then the tag — 22 chars matching `^3EB0[0-9A-F]{18}$`.
    pub fn nod_message_id() -> String {
        let raw = uuid::Uuid::new_v4().to_string();
        let hex: String = raw
            .chars()
            .filter(|ch| *ch != '-')
            .take(10)
            .collect::<String>()
            .to_ascii_uppercase();
        let prefix = format!("3EB0{hex}");
        format!("{prefix}{}", nod_tag(&prefix))
    }

    /// Whether `id` is a tagged Nod message id (upstream
    /// `isNodMessageId`): `3EB0` shape, eighteen uppercase hex
    /// chars, and the trailing tag recomputes from the prefix.
    pub fn is_nod_message_id(id: &str) -> bool {
        id.len() == 22
            && id.is_ascii()
            && id.starts_with("3EB0")
            && id[4..]
                .bytes()
                .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_lowercase())
            && id[14..] == nod_tag(&id[..14])
    }

    /// Phone-number JID for a digits-only number.
    pub fn pn_jid(phone_digits: &str) -> Result<Jid, String> {
        format!("{phone_digits}@s.whatsapp.net")
            .parse()
            .map_err(|error| format!("invalid WhatsApp number: {error}"))
    }

    #[derive(Debug, Default)]
    struct StatusInner {
        state: String,
        qr: Option<String>,
        qr_expires_at_ms: i64,
        pairing_deadline_ms: i64,
        rescan: bool,
        pair_code: Option<String>,
        linked_at_ms: i64,
        account_handle: Option<String>,
        account_name: Option<String>,
        error: Option<String>,
    }

    /// QR/pairing/status state machine behind `ChannelLinkStatus`.
    /// Handlers on the Bot builder drive it; the server reads
    /// snapshots. `pairing_id` is stable for one state instance:
    /// cancel matches it, anything else is unknown (`false`).
    #[derive(Debug)]
    pub struct LinkedStatusState {
        pairing_id: String,
        inner: Mutex<StatusInner>,
    }

    impl LinkedStatusState {
        pub fn new(pairing_id: impl Into<String>) -> Self {
            Self {
                pairing_id: pairing_id.into(),
                inner: Mutex::new(StatusInner {
                    state: "connecting".to_string(),
                    ..StatusInner::default()
                }),
            }
        }

        pub fn pairing_id(&self) -> &str {
            &self.pairing_id
        }

        pub fn on_qr(&self, code: String, timeout: Duration) {
            let now = now_ms();
            let mut inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
            if inner.state == "logged_out" || inner.state == "failed" {
                return;
            }
            if inner.pairing_deadline_ms > 0 && now > inner.pairing_deadline_ms {
                inner.state = "expired".to_string();
                inner.qr = None;
                return;
            }
            if inner.pairing_deadline_ms == 0 {
                inner.pairing_deadline_ms = now + PAIRING_WINDOW.as_millis() as i64;
            }
            inner.rescan = inner.qr.is_some();
            inner.qr = Some(code);
            inner.qr_expires_at_ms = now + timeout_ms(timeout);
            inner.state = "awaiting_scan".to_string();
            inner.error = None;
        }

        pub fn on_pair_code(&self, code: String, timeout: Duration) {
            let now = now_ms();
            let mut inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
            if inner.state == "logged_out" || inner.state == "failed" {
                return;
            }
            if inner.pairing_deadline_ms == 0 {
                inner.pairing_deadline_ms = now + PAIRING_WINDOW.as_millis() as i64;
            }
            inner.pair_code = Some(code);
            inner.qr_expires_at_ms = now + timeout_ms(timeout);
            inner.state = "awaiting_scan".to_string();
            inner.error = None;
        }

        pub fn on_connected(&self, account_handle: Option<String>, account_name: Option<String>) {
            let mut inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
            inner.state = "connected".to_string();
            inner.qr = None;
            inner.pair_code = None;
            inner.rescan = false;
            inner.linked_at_ms = now_ms();
            inner.account_handle = account_handle;
            inner.account_name = account_name.filter(|name| !name.is_empty());
            inner.error = None;
        }

        pub fn on_logged_out(&self, message: &str) {
            let mut inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
            inner.state = "logged_out".to_string();
            inner.qr = None;
            inner.pair_code = None;
            inner.error = Some(message.to_string());
        }

        pub fn on_disconnected(&self, message: &str) {
            let mut inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
            if inner.state == "logged_out" {
                return;
            }
            inner.state = "disconnected".to_string();
            inner.error = Some(message.to_string());
        }

        pub fn on_failed(&self, message: &str) {
            let mut inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
            inner.state = "failed".to_string();
            inner.qr = None;
            inner.pair_code = None;
            inner.error = Some(message.to_string());
        }

        /// Back to `connecting` for a fresh pairing attempt
        /// (cancel-with-restart). Account identity is kept only
        /// while connected; restart clears the QR surface.
        pub fn reset_pairing(&self) {
            let mut inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
            inner.state = "connecting".to_string();
            inner.qr = None;
            inner.pair_code = None;
            inner.pairing_deadline_ms = 0;
            inner.qr_expires_at_ms = 0;
            inner.rescan = false;
            inner.error = None;
        }

        pub fn pair_code(&self) -> Option<String> {
            self.inner
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .pair_code
                .clone()
        }

        pub fn snapshot(&self) -> ChannelLinkStatus {
            let now = now_ms();
            let inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
            let expired = inner.state == "awaiting_scan"
                && inner.pairing_deadline_ms > 0
                && now > inner.pairing_deadline_ms;
            ChannelLinkStatus {
                pairing_id: Some(self.pairing_id.clone()),
                state: if expired {
                    "expired".to_string()
                } else {
                    inner.state.clone()
                },
                qr: if expired { None } else { inner.qr.clone() },
                expires_at: if inner.qr_expires_at_ms > 0 {
                    iso_ms(inner.qr_expires_at_ms)
                } else {
                    None
                },
                rescan: inner.rescan.then_some(true),
                linked_at: (inner.linked_at_ms > 0)
                    .then(|| iso_ms(inner.linked_at_ms))
                    .flatten(),
                account_handle: inner.account_handle.clone(),
                account_name: inner.account_name.clone(),
                error: inner.error.clone(),
            }
        }
    }

    fn timeout_ms(timeout: Duration) -> i64 {
        i64::try_from(timeout.as_millis()).unwrap_or(i64::MAX)
    }
    /// CDN download fields for one inbound media message. Bytes are
    /// fetched eagerly by the message handler (50 MiB cap) into
    /// `LinkedInboundEvent::Message.media_bytes`; oversize/failed
    /// downloads keep metadata only (`None` bytes).
    #[derive(Debug, Clone)]
    pub struct LinkedMediaMeta {
        pub kind: &'static str,
        pub mimetype: Option<String>,
        pub file_name: Option<String>,
        pub file_length: Option<u64>,
        pub direct_path: String,
        pub media_key: Vec<u8>,
        pub file_sha256: Vec<u8>,
        pub file_enc_sha256: Vec<u8>,
    }

    /// One inbound event captured from `on_message`, before the
    /// server-side normalization (allowlist, pairing intake,
    /// ignored-JID drops) in `channel_transports`.
    #[derive(Debug, Clone)]
    pub enum LinkedInboundEvent {
        Message {
            provider_message_id: String,
            chat_jid: String,
            sender_jid: String,
            sender_alt_jid: Option<String>,
            is_from_me: bool,
            is_group: bool,
            sender_name: Option<String>,
            sent_at_secs: i64,
            text: Option<String>,
            caption: Option<String>,
            reply_to_provider_id: Option<String>,
            media: Option<Box<LinkedMediaMeta>>,
            media_bytes: Option<Vec<u8>>,
        },
        Reaction {
            /// Provider id of the reacted-to message.
            target_message_id: String,
            chat_jid: String,
            sender_jid: String,
            sender_alt_jid: Option<String>,
            /// `None` removes the reaction (empty reaction text).
            emoji: Option<String>,
        },
    }

    /// Bounded inbound queue (1000 pending, upstream). Overflow
    /// drops the NEW event and counts it: at-most-once intake is
    /// logged by the counter, never silently swallowed.
    #[derive(Debug)]
    pub struct LinkedInboundQueue {
        queue: Mutex<VecDeque<LinkedInboundEvent>>,
        dropped: AtomicU64,
    }

    impl Default for LinkedInboundQueue {
        fn default() -> Self {
            Self::new()
        }
    }

    impl LinkedInboundQueue {
        pub fn new() -> Self {
            Self {
                queue: Mutex::new(VecDeque::new()),
                dropped: AtomicU64::new(0),
            }
        }

        /// Returns false when dropped at capacity.
        pub fn push(&self, event: LinkedInboundEvent) -> bool {
            let mut queue = self.queue.lock().unwrap_or_else(|p| p.into_inner());
            if queue.len() >= LINKED_QUEUE_CAP {
                self.dropped.fetch_add(1, Ordering::SeqCst);
                return false;
            }
            queue.push_back(event);
            true
        }

        pub fn drain(&self) -> Vec<LinkedInboundEvent> {
            let mut queue = self.queue.lock().unwrap_or_else(|p| p.into_inner());
            queue.drain(..).collect()
        }

        pub fn len(&self) -> usize {
            self.queue.lock().unwrap_or_else(|p| p.into_inner()).len()
        }

        pub fn is_empty(&self) -> bool {
            self.queue
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .is_empty()
        }

        pub fn dropped(&self) -> u64 {
            self.dropped.load(Ordering::SeqCst)
        }
    }

    /// DownloadParams for one inbound media meta (pure; tested
    /// without network). Mirrors the `media.rs` builder fields.
    pub fn download_params(meta: &LinkedMediaMeta) -> Result<DownloadParams, String> {
        let media_type = match meta.kind {
            "image" => MediaType::Image,
            "video" => MediaType::Video,
            "audio" => MediaType::Audio,
            _ => MediaType::Document,
        };
        DownloadParams::encrypted(
            meta.direct_path.clone(),
            &meta.media_key,
            &meta.file_sha256,
            &meta.file_enc_sha256,
            meta.file_length.unwrap_or(0),
            media_type,
        )
        .map_err(|error| error.to_string())
    }

    /// Download+decrypt inbound media with the 50 MiB plaintext
    /// cap enforced by the crate budget (wire budget carries
    /// padding/MAC headroom). Declared oversize fails before any
    /// request is made.
    pub async fn download_media(
        client: &Client,
        meta: &LinkedMediaMeta,
        cap_bytes: u64,
    ) -> Result<Vec<u8>, String> {
        if meta.file_length.is_some_and(|length| length > cap_bytes) {
            return Err(format!("linked WhatsApp media exceeds {cap_bytes} bytes."));
        }
        let params = download_params(meta)?;
        let limits = DownloadLimits::new(cap_bytes.saturating_add(4096), cap_bytes);
        client
            .download(&params, limits)
            .await
            .map_err(|error| error.to_string())
    }

    #[allow(clippy::too_many_arguments)]
    fn meta_from(
        kind: &'static str,
        direct_path: Option<String>,
        media_key: Option<Vec<u8>>,
        file_sha256: Option<Vec<u8>>,
        file_enc_sha256: Option<Vec<u8>>,
        file_length: Option<u64>,
        mimetype: Option<String>,
        file_name: Option<String>,
    ) -> Option<LinkedMediaMeta> {
        Some(LinkedMediaMeta {
            kind,
            mimetype,
            file_name,
            file_length,
            direct_path: direct_path?,
            media_key: media_key?,
            file_sha256: file_sha256?,
            file_enc_sha256: file_enc_sha256?,
        })
    }

    /// Build the Bot over the crate SQLite store and spawn it.
    /// Returns the handle; `handle.client()` is the live client
    /// for sends once the device connects. QR/pair-code/connected/
    /// logged-out handlers drive `status`; messages land in
    /// `queue` (media bytes eagerly downloaded at the 50 MiB cap).
    /// Presence policy is Manual (upstream `markOnlineOnConnect:
    /// false` — the companion must not announce `available`).
    pub async fn build_and_spawn(
        db_path: &Path,
        status: Arc<LinkedStatusState>,
        queue: Arc<LinkedInboundQueue>,
        pair_phone: Option<String>,
    ) -> Result<BotHandle, String> {
        let db_url = db_path
            .to_str()
            .ok_or_else(|| "WhatsApp linked database path is not valid UTF-8.".to_string())?;
        let store = SqliteStore::open(db_url)
            .await
            .map_err(|error| error.to_string())?;
        let status_qr = Arc::clone(&status);
        let status_pc = Arc::clone(&status);
        let status_conn = Arc::clone(&status);
        let status_out = Arc::clone(&status);
        let queue_msg = Arc::clone(&queue);
        let mut builder = Bot::builder()
            .with_backend(store)
            .with_presence_policy(whatsapp_rust::PresencePolicy::Manual)
            .on_qr_code(move |code, timeout| {
                let status = Arc::clone(&status_qr);
                async move { status.on_qr(code, timeout) }
            })
            .on_pair_code(move |code, timeout| {
                let status = Arc::clone(&status_pc);
                async move { status.on_pair_code(code, timeout) }
            })
            .on_connected(move |client| {
                let status = Arc::clone(&status_conn);
                async move {
                    let handle = client
                        .pn()
                        .map(|jid| format!("+{}", jid_user(&jid.to_string())));
                    status.on_connected(handle, Some(client.push_name()));
                }
            })
            .on_logged_out(move |_info| {
                let status = Arc::clone(&status_out);
                async move { status.on_logged_out("linked WhatsApp device was logged out.") }
            })
            .on_message(move |ctx| {
                let queue = Arc::clone(&queue_msg);
                async move {
                    let base = ctx.message.get_base_message();
                    if let Some(reaction) = base.reaction_message.as_option() {
                        let target = reaction
                            .key
                            .as_option()
                            .and_then(|key| key.id.clone())
                            .unwrap_or_default();
                        let emoji = reaction.text.clone().filter(|text| !text.is_empty());
                        queue.push(LinkedInboundEvent::Reaction {
                            target_message_id: target,
                            chat_jid: ctx.info.source.chat.to_string(),
                            sender_jid: ctx.info.source.sender.to_string(),
                            sender_alt_jid: ctx
                                .info
                                .source
                                .sender_alt
                                .as_ref()
                                .map(|jid| jid.to_string()),
                            emoji,
                        });
                        return;
                    }
                    // Other-Nod drop (upstream `other_nod` intake,
                    // 36e61cd9): a tagged id is never queued here —
                    // another Nod's message, or this Nod's own
                    // tagged echo (normalize's `own_echo` covers
                    // the untagged media paths). Owner-typed
                    // messages carry ordinary phone ids and pass.
                    if is_nod_message_id(ctx.info.id.as_str()) {
                        return;
                    }
                    let media = base
                        .image_message
                        .as_option()
                        .and_then(|m| {
                            meta_from(
                                "image",
                                m.direct_path.clone(),
                                m.media_key.clone(),
                                m.file_sha256.clone(),
                                m.file_enc_sha256.clone(),
                                m.file_length,
                                m.mimetype.clone(),
                                None,
                            )
                        })
                        .or_else(|| {
                            base.video_message.as_option().and_then(|m| {
                                meta_from(
                                    "video",
                                    m.direct_path.clone(),
                                    m.media_key.clone(),
                                    m.file_sha256.clone(),
                                    m.file_enc_sha256.clone(),
                                    m.file_length,
                                    m.mimetype.clone(),
                                    None,
                                )
                            })
                        })
                        .or_else(|| {
                            base.audio_message.as_option().and_then(|m| {
                                meta_from(
                                    "audio",
                                    m.direct_path.clone(),
                                    m.media_key.clone(),
                                    m.file_sha256.clone(),
                                    m.file_enc_sha256.clone(),
                                    m.file_length,
                                    m.mimetype.clone(),
                                    None,
                                )
                            })
                        })
                        .or_else(|| {
                            base.document_message.as_option().and_then(|m| {
                                meta_from(
                                    "document",
                                    m.direct_path.clone(),
                                    m.media_key.clone(),
                                    m.file_sha256.clone(),
                                    m.file_enc_sha256.clone(),
                                    m.file_length,
                                    m.mimetype.clone(),
                                    m.file_name.clone(),
                                )
                            })
                        });
                    let media_bytes = match &media {
                        Some(meta)
                            if meta
                                .file_length
                                .is_none_or(|length| length <= LINKED_MEDIA_BYTES) =>
                        {
                            download_media(&ctx.client, meta, LINKED_MEDIA_BYTES)
                                .await
                                .ok()
                        }
                        _ => None,
                    };
                    let reply_to = base
                        .extended_text_message
                        .as_option()
                        .and_then(|m| m.context_info.as_option())
                        .and_then(|ci| ci.stanza_id.clone());
                    let text = base.text_content().map(str::to_string);
                    let caption = base.get_caption().map(str::to_string);
                    let sender_name = {
                        let name = ctx.info.push_name.to_string();
                        (!name.is_empty()).then_some(name)
                    };
                    queue.push(LinkedInboundEvent::Message {
                        provider_message_id: ctx.info.id.as_str().to_string(),
                        chat_jid: ctx.info.source.chat.to_string(),
                        sender_jid: ctx.info.source.sender.to_string(),
                        sender_alt_jid: ctx
                            .info
                            .source
                            .sender_alt
                            .as_ref()
                            .map(|jid| jid.to_string()),
                        is_from_me: ctx.info.source.is_from_me,
                        is_group: ctx.info.source.is_group,
                        sender_name,
                        sent_at_secs: ctx.info.timestamp.as_secs(),
                        text,
                        caption,
                        reply_to_provider_id: reply_to,
                        media: media.map(Box::new),
                        media_bytes,
                    });
                }
            });
        if let Some(phone) = pair_phone {
            builder = builder.with_pair_code(PairCodeOptions {
                phone_number: phone,
                custom_code: None,
                ..Default::default()
            });
        }
        let bot = builder.build().await.map_err(|error| error.to_string())?;
        Ok(bot.spawn())
    }
    /// Send one text chunk; returns the provider message id.
    /// The id carries this Nod's tag (upstream `nodMessageId`,
    /// 36e61cd9) so another updated Nod drops the echo instead
    /// of answering it; media sends carry the same tag (upstream
    /// tags all content through one send path).
    pub async fn send_text(client: &Client, jid: &Jid, text: &str) -> Result<String, String> {
        let message_id = MessageId::new(nod_message_id()).map_err(|error| error.to_string())?;
        let sent = client
            .send(
                SendRequest::new(jid, wa::Message::text(text))
                    .with_options(SendOptions::default().with_message_id(message_id)),
            )
            .await
            .map_err(|error| error.to_string())?;
        Ok(sent.message_id.to_string())
    }

    /// React to a DM message. Groups are ignored at intake upstream,
    /// so no participant key is built here; group reactions stay
    /// unsupported (documented divergence, W2 scope).
    pub async fn send_reaction_dm(
        client: &Client,
        chat_jid: &Jid,
        target_message_id: &str,
        emoji: &str,
    ) -> Result<String, String> {
        let mut key = wa::MessageKey::default();
        key.remote_jid = Some(chat_jid.to_string());
        key.from_me = Some(false);
        key.id = Some(target_message_id.to_string());
        let sent = client
            .send_reaction_raw(chat_jid.clone(), key, emoji)
            .await
            .map_err(|error| error.to_string())?;
        Ok(sent.message_id.to_string())
    }

    /// Presence primitive available in 0.8.0: subscribe to the
    /// sender's presence (upstream Baileys `presenceSubscribe`
    /// side-effect). Per-chat `composing` has no facade in 0.8.0;
    /// documented, not faked with a global `available` announce.
    pub async fn subscribe_presence(client: &Client, jid: &Jid) -> Result<(), String> {
        client
            .presence()
            .subscribe(jid.clone())
            .await
            .map_err(|error| error.to_string())
    }

    /// Upload + send one media file by MIME family (upstream
    /// post-matrix media arm): image/video/audio (Ogg/Opus PTT
    /// sniff) / document fallback. Returns the provider id.
    pub async fn upload_and_send_media(
        client: &Client,
        jid: &Jid,
        bytes: Vec<u8>,
        mime_type: &str,
        file_name: &str,
        caption: Option<String>,
    ) -> Result<String, String> {
        let mime = mime_type.to_ascii_lowercase();
        let message = if mime.starts_with("image/") {
            let upload = client
                .upload(bytes, MediaType::Image, UploadOptions::default())
                .await
                .map_err(|error| error.to_string())?;
            let mut opts = ImageOptions::default().with_mimetype(mime_type.to_string());
            if let Some(caption) = caption {
                opts = opts.with_caption(caption);
            }
            media_message_image(upload, opts)
        } else if mime.starts_with("video/") {
            let upload = client
                .upload(bytes, MediaType::Video, UploadOptions::default())
                .await
                .map_err(|error| error.to_string())?;
            let mut opts = VideoOptions::default().with_mimetype(mime_type.to_string());
            if let Some(caption) = caption {
                opts = opts.with_caption(caption);
            }
            media_message_video(upload, opts)
        } else if mime.starts_with("audio/") {
            let ptt = mime.contains("ogg") || mime.contains("opus");
            let kind = if ptt {
                MediaType::Ptt
            } else {
                MediaType::Audio
            };
            let upload = client
                .upload(bytes, kind, UploadOptions::default())
                .await
                .map_err(|error| error.to_string())?;
            let opts = AudioOptions::default()
                .with_mimetype(mime_type.to_string())
                .with_ptt(ptt);
            media_message_audio(upload, opts)
        } else {
            let upload = client
                .upload(bytes, MediaType::Document, UploadOptions::default())
                .await
                .map_err(|error| error.to_string())?;
            let mut opts = DocumentOptions::default()
                .with_mimetype(mime_type.to_string())
                .with_file_name(file_name.to_string());
            if let Some(caption) = caption {
                opts = opts.with_caption(caption);
            }
            media_message_document(upload, opts)
        };
        let message_id = MessageId::new(nod_message_id()).map_err(|error| error.to_string())?;
        let sent = client
            .send(
                SendRequest::new(jid, message)
                    .with_options(SendOptions::default().with_message_id(message_id)),
            )
            .await
            .map_err(|error| error.to_string())?;
        Ok(sent.message_id.to_string())
    }

    fn media_message_image(
        upload: whatsapp_rust::upload::UploadResponse,
        opts: ImageOptions,
    ) -> wa::Message {
        whatsapp_rust::media::image_message(upload, opts)
    }

    fn media_message_video(
        upload: whatsapp_rust::upload::UploadResponse,
        opts: VideoOptions,
    ) -> wa::Message {
        whatsapp_rust::media::video_message(upload, opts)
    }

    fn media_message_audio(
        upload: whatsapp_rust::upload::UploadResponse,
        opts: AudioOptions,
    ) -> wa::Message {
        whatsapp_rust::media::audio_message(upload, opts)
    }

    fn media_message_document(
        upload: whatsapp_rust::upload::UploadResponse,
        opts: DocumentOptions,
    ) -> wa::Message {
        whatsapp_rust::media::document_message(upload, opts)
    }

    /// Logout (unlink): server races this at 5 s upstream, then
    /// wipes the session file + revision. Outcome is best-effort
    /// by contract; the wipe proceeds regardless.
    pub async fn logout_best_effort(client: &Arc<Client>) {
        let _ = client.logout().await;
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        fn reaction_event(id: &str) -> LinkedInboundEvent {
            LinkedInboundEvent::Reaction {
                target_message_id: id.to_string(),
                chat_jid: "49151@s.whatsapp.net".to_string(),
                sender_jid: "49151@s.whatsapp.net".to_string(),
                sender_alt_jid: None,
                emoji: Some("ok".to_string()),
            }
        }

        #[test]
        fn nod_message_ids_carry_a_verifiable_tag() {
            // Upstream 36e61cd9 vectors: the known tagged id
            // verifies, an all-zero suffix does not, and fresh
            // ids round-trip through the checker.
            assert!(is_nod_message_id("3EB00123456789C96191F8"));
            assert!(!is_nod_message_id(&format!("3EB0{}", "0".repeat(18))));
            let fresh = nod_message_id();
            assert_eq!(fresh.len(), 22);
            assert!(is_nod_message_id(&fresh), "{fresh}");
            assert!(!is_nod_message_id("wamid.0"));
        }

        #[test]
        fn status_state_machine_qr_connected_logged_out() {
            let state = LinkedStatusState::new("pair-1");
            let fresh = state.snapshot();
            assert_eq!(fresh.state, "connecting");
            assert_eq!(fresh.pairing_id.as_deref(), Some("pair-1"));
            state.on_qr("QR-PAYLOAD".to_string(), Duration::from_secs(60));
            let pairing = state.snapshot();
            assert_eq!(pairing.state, "awaiting_scan");
            assert_eq!(pairing.qr.as_deref(), Some("QR-PAYLOAD"));
            assert!(pairing.expires_at.is_some());
            state.on_qr("QR-PAYLOAD-2".to_string(), Duration::from_secs(60));
            let rescanned = state.snapshot();
            assert_eq!(rescanned.qr.as_deref(), Some("QR-PAYLOAD-2"));
            assert_eq!(rescanned.rescan, Some(true));
            state.on_connected(Some("+4915112345678".to_string()), Some("Ada".to_string()));
            let connected = state.snapshot();
            assert_eq!(connected.state, "connected");
            assert_eq!(connected.qr, None);
            assert_eq!(connected.account_handle.as_deref(), Some("+4915112345678"));
            assert_eq!(connected.account_name.as_deref(), Some("Ada"));
            assert!(connected.linked_at.is_some());
            state.on_logged_out("gone");
            let out = state.snapshot();
            assert_eq!(out.state, "logged_out");
            assert_eq!(out.error.as_deref(), Some("gone"));
        }

        #[test]
        fn queue_caps_at_1000_and_counts_drops() {
            let queue = LinkedInboundQueue::new();
            for index in 0..LINKED_QUEUE_CAP {
                assert!(queue.push(reaction_event(&index.to_string())));
            }
            assert!(!queue.push(reaction_event("overflow")));
            assert_eq!(queue.len(), LINKED_QUEUE_CAP);
            assert_eq!(queue.dropped(), 1);
            let drained = queue.drain();
            assert_eq!(drained.len(), LINKED_QUEUE_CAP);
            assert_eq!(queue.len(), 0);
        }

        #[test]
        fn pn_jid_and_download_params_are_pure() {
            let jid = pn_jid("4915112345678").expect("valid pn jid");
            assert_eq!(jid.to_string(), "4915112345678@s.whatsapp.net");
            assert_eq!(jid_user("4915112345678@s.whatsapp.net"), "4915112345678");
            let meta = LinkedMediaMeta {
                kind: "image",
                mimetype: Some("image/jpeg".to_string()),
                file_name: None,
                file_length: Some(42),
                direct_path: "/v/image.ofpg".to_string(),
                media_key: vec![7u8; 32],
                file_sha256: vec![8u8; 32],
                file_enc_sha256: vec![9u8; 32],
            };
            assert!(download_params(&meta).is_ok());
            let short = LinkedMediaMeta {
                media_key: vec![1u8; 16],
                ..meta.clone()
            };
            assert!(download_params(&short).is_err());
        }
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
