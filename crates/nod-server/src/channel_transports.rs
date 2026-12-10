//! Live channel transports (Phase 4 Slice 7 Part A; upstream
//! `src/providers/chat-sdk/*` + `src/ports/messaging.ts`): the
//! server-local `MessagingTransport` trait, concrete Telegram
//! (webhook + long-poll) and WhatsApp Cloud (webhook) transports
//! over the existing `nod-providers` clients, inbound
//! normalization toward the thread submit path, and outbound
//! post/presence/react/progress primitives for the drain.
//!
//! Boundaries: this module owns wire concerns only — secret and
//! signature gates, update parsing, poll cursor persistence,
//! formatting/chunking, and provider sends. Inbox/outbox drain,
//! `submit`/`answer` intake, settle-time outbox creation, audio
//! messages, supervisor spawn, and route registration are Part B
//! (`channels.rs`/`audio_messages.rs`, `lib.rs`/`main.rs` wiring).
//! Registering this module (`pub mod channel_transports;`),
//! binding the webhook routes (paths already auth-exempt in
//! `access.rs`), and spawning the poll loop are integrator
//! steps; nothing here runs until then.
//!
//! Fail-closed throughout: a provider with missing or invalid
//! configuration is absent from the transport set, unknown
//! senders and bad secrets drop or refuse, and a post that sent
//! nothing is an error, never a fabricated success. Upstream has
//! no outbound token bucket; sends are sequential, per-call
//! timeouts live in the provider clients, and `retry_after` is
//! surfaced to the drain instead of retried inline here.

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::Value;
use sha2::{Digest, Sha256};
use sqlx::PgPool;
use tokio_util::sync::CancellationToken;

use nod_ports::ChannelProvider;
use nod_providers::telegram::{
    CallbackAction, TELEGRAM_FILE_BYTES, TELEGRAM_TEXT_LIMIT, TapResult, TelegramAttachment,
    TelegramClient, TelegramError, TelegramMessage, approval_keyboard, callback_action,
    composite_message_id, interaction_keyboard, normalize_reaction_emoji, parse_callback,
    parse_message, parse_reaction, parse_thread_id as telegram_chat_of, reaction_supported,
    secret_matches, telegram_attachments, telegram_chunks, telegram_missing, telegram_pairing,
    thread_id as telegram_thread_id, utf16_len, valid_token,
};
use nod_providers::whatsapp::{
    WHATSAPP_IMAGE_BYTES, WhatsAppClient, WhatsAppError, envelope_messages,
    parse_reaction as wa_parse_reaction, parse_text_message as wa_parse_text, signature_valid,
    thread_id as whatsapp_thread_id, verify_challenge, whatsapp_chunks, whatsapp_missing,
};
use nod_providers::{telegram_text, whatsapp_text};

use crate::channel_settings::PairingRequest;

/// Telegram long-poll shape (upstream `fetchUpdates`): limit 100,
/// server timeout 25 s; the client budget is 35 s inside
/// `TelegramClient::get_updates`.
pub const POLL_LIMIT: u32 = 100;
pub const POLL_TIMEOUT_SECS: u32 = 25;
/// Poll offsets older than this reset to 0 (upstream 24 h).
pub const POLL_OFFSET_TTL_MS: i64 = 24 * 60 * 60 * 1000;
/// Caption limit for single-file sends (upstream 1024).
pub const CAPTION_LIMIT_UTF16: usize = 1024;

#[derive(Debug, Clone, PartialEq)]
pub enum TransportError {
    /// Provider not built: configuration incomplete or disabled.
    NotConfigured {
        provider: &'static str,
        missing: Vec<String>,
    },
    /// Webhook secret/signature gate failed. Maps to 401;
    /// unconfigured providers never reach here (no handler).
    InvalidWebhook,
    /// Operation the provider/protocol does not support.
    Unsupported(&'static str),
    /// Linked-WhatsApp sidecar boundary: the Baileys process is
    /// not spawned by this build, so linking is unavailable.
    PairingUnavailable(&'static str),
    /// Provider refused this item (4xx classification); the
    /// drain sends the attachment-failure notice instead.
    Refusal(String),
    /// Transient failure; retry after `retry_after` when set,
    /// else the drain's backoff. Never retried inline here.
    Retryable {
        retry_after: Option<Duration>,
        message: String,
    },
    /// Nothing was confirmed sent. Never reported as success.
    NotConfirmed(&'static str),
    Provider(String),
}

impl std::fmt::Display for TransportError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            TransportError::NotConfigured { provider, missing } => {
                write!(
                    f,
                    "{provider} is not configured (missing: {})",
                    missing.join(", ")
                )
            }
            TransportError::InvalidWebhook => write!(f, "Invalid webhook."),
            TransportError::Unsupported(what) => {
                write!(f, "Unsupported channel operation: {what}.")
            }
            TransportError::PairingUnavailable(what) => {
                write!(f, "Channel pairing is unavailable: {what}.")
            }
            TransportError::Refusal(message) => write!(f, "{message}"),
            TransportError::Retryable { message, .. } => write!(f, "{message}"),
            TransportError::NotConfirmed(what) => write!(f, "{what}"),
            TransportError::Provider(message) => write!(f, "{message}"),
        }
    }
}

impl std::error::Error for TransportError {}

/// Provider error classification for drain retry policy (upstream
/// `telegramRefusal` + `retry_after`, WhatsApp `is_unsendable`).
/// Telegram 429 honors `retry_after`; other 4xx refusals (except
/// 401/403/404/429) stay item-level refusals; transport failures
/// are retryable. WhatsApp upload failures and 4xx except
/// 408/499 are item-level refusals.
pub fn classify_telegram_error(error: &TelegramError) -> TransportError {
    match error {
        TelegramError::Api(api) => {
            if api.status == 429 || api.code == Some(429) {
                return TransportError::Retryable {
                    retry_after: api
                        .retry_after
                        .map(|secs| Duration::from_secs(secs.max(0) as u64)),
                    message: error.to_string(),
                };
            }
            if let Some(refusal) = &api.refusal {
                return TransportError::Refusal(refusal.clone());
            }
            TransportError::Provider(error.to_string())
        }
        TelegramError::AttachmentTooLarge(too_large) => {
            TransportError::Refusal(too_large.to_string())
        }
        TelegramError::Unavailable(message) | TelegramError::Http(message) => {
            TransportError::Retryable {
                retry_after: None,
                message: message.clone(),
            }
        }
    }
}

pub fn classify_whatsapp_error(error: &WhatsAppError) -> TransportError {
    if error.is_unsendable() {
        return TransportError::Refusal(error.to_string());
    }
    match error {
        WhatsAppError::Api(_) | WhatsAppError::Http(_) | WhatsAppError::Unavailable(_) => {
            TransportError::Retryable {
                retry_after: None,
                message: error.to_string(),
            }
        }
        WhatsAppError::Upload(_) => TransportError::Refusal(error.to_string()),
    }
}

// ---- Identity helpers (upstream channels.ts naming) ---------------------------

fn sha256_hex(bytes: &[u8]) -> String {
    let digest: [u8; 32] = Sha256::digest(bytes).into();
    digest.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// `conversationChannel`: `provider:sha256(JSON[account,sender])[:32]`.
/// This string is `turns.channel` for channel-originated turns and
/// the answer-routing key; channels share the owner's active thread.
pub fn conversation_channel(
    provider: ChannelProvider,
    account_id: &str,
    sender_id: &str,
) -> String {
    let encoded = serde_json::to_string(&[account_id, sender_id]).unwrap_or_default();
    format!(
        "{}:{}",
        provider.as_str(),
        &sha256_hex(encoded.as_bytes())[..32]
    )
}

/// `sourceId` idempotency key: `channel:{provider}:{account}:{providerMessageId}`.
pub fn source_id_for(
    provider: ChannelProvider,
    account_id: &str,
    provider_message_id: &str,
) -> String {
    format!(
        "channel:{}:{account_id}:{provider_message_id}",
        provider.as_str()
    )
}

/// Turn source for reaction replies; the `reaction-reply:` prefix
/// keeps burst coalescing out of these turns (thread intake gate).
pub fn reaction_reply_source_id(provider_message_id: &str) -> String {
    format!("reaction-reply:{provider_message_id}")
}

/// Deterministic inbound message id: UUIDv5-shaped id from
/// `sha256(JSON[ownerId,sourceId])`, so retries/replays (webhook
/// redelivery, poll overlap after a crash) map to the same row.
pub fn inbound_message_id(owner_id: &str, source_id: &str) -> String {
    let encoded = serde_json::to_string(&[owner_id, source_id]).unwrap_or_default();
    let digest: [u8; 32] = Sha256::digest(encoded.as_bytes()).into();
    let mut bytes = [0u8; 16];
    bytes.copy_from_slice(&digest[..16]);
    bytes[6] = (bytes[6] & 0x0f) | 0x50;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    format!(
        "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
        bytes[0],
        bytes[1],
        bytes[2],
        bytes[3],
        bytes[4],
        bytes[5],
        bytes[6],
        bytes[7],
        bytes[8],
        bytes[9],
        bytes[10],
        bytes[11],
        bytes[12],
        bytes[13],
        bytes[14],
        bytes[15]
    )
}

/// Poll failure backoff (upstream): `retry_after` when Telegram
/// sends one, else `min(30s, 1s * 2^failures)`; `failures` counts
/// consecutive failures starting at 0.
pub fn poll_backoff(failures: u32, retry_after: Option<Duration>) -> Duration {
    if let Some(delay) = retry_after {
        return delay;
    }
    let shift = failures.min(5);
    Duration::from_secs((1u64 << shift).min(30))
}

/// Whether a stored poll offset has expired and must reset to 0.
pub fn poll_offset_expired(updated_at_ms: Option<i64>, now_ms: i64) -> bool {
    match updated_at_ms {
        None => true,
        Some(updated) => now_ms.saturating_sub(updated) > POLL_OFFSET_TTL_MS,
    }
}

/// Next poll offset after a batch: max `update_id` + 1, monotonic.
pub fn next_offset_after(current: i64, batches: &[Value]) -> i64 {
    let mut next = current;
    for update in batches {
        if let Some(id) = update.get("update_id").and_then(Value::as_i64) {
            next = next.max(id.saturating_add(1));
        }
    }
    next
}

/// Drop duplicate `update_id`s inside one batch, keeping order.
pub fn dedupe_updates(updates: Vec<Value>) -> Vec<Value> {
    let mut seen: HashSet<i64> = HashSet::new();
    updates
        .into_iter()
        .filter(
            |update| match update.get("update_id").and_then(Value::as_i64) {
                Some(id) => seen.insert(id),
                None => true,
            },
        )
        .collect()
}

/// Private-link gate for outbound text (upstream `channelText`
/// safety): loopback hosts, artifact/vault/credential/payment/
/// approval/browser paths must never reach a channel. The drain's
/// full `present()` rewrite stays Part B; this is the hard reject.
pub fn contains_private_link(text: &str) -> bool {
    let lowered = text.to_ascii_lowercase();
    const MARKERS: [&str; 7] = [
        "/api/artifacts/",
        "/vault",
        "/credentials",
        "/payments",
        "/approvals",
        "/browser",
        "localhost",
    ];
    if MARKERS.iter().any(|marker| lowered.contains(marker)) {
        return true;
    }
    for token in lowered.split_whitespace() {
        let token = token.trim_matches(|ch: char| {
            matches!(
                ch,
                '"' | '\'' | '<' | '>' | '(' | ')' | '[' | ']' | ',' | ';'
            )
        });
        if token.starts_with("http://127.")
            || token.starts_with("https://127.")
            || token.starts_with("http://[::1]")
            || token.starts_with("https://[::1]")
            || token.starts_with("http://0.0.0.0")
            || token.starts_with("https://0.0.0.0")
        {
            return true;
        }
    }
    false
}

/// Approval keyboard placement (upstream): buttons only on a
/// single-chunk text when callbacks are supported; otherwise the
/// written yes/no fallback (`approval_delivery='written'`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ApprovalDelivery {
    Buttons,
    Written,
}

pub fn plan_approval_delivery(chunk_count: usize, callbacks_supported: bool) -> ApprovalDelivery {
    if chunk_count == 1 && callbacks_supported {
        ApprovalDelivery::Buttons
    } else {
        ApprovalDelivery::Written
    }
}

// ---- Normalized inbound types ---------------------------------------------------
//
// The drain (Part B) maps these onto `channel_inbox` rows and the
// thread submit path (`submit_user_message_on_conn` with
// `source_id`, `client_message_id`, `channel`, `reply_to`,
// attachments). This module never creates turns.

#[derive(Debug, Clone, PartialEq)]
pub struct TransportAttachmentMeta {
    pub name: String,
    pub mime_type: String,
    pub size: i64,
    pub voice: bool,
    pub source: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct InboundMessage {
    pub provider: ChannelProvider,
    pub account_id: String,
    pub sender_id: String,
    /// Provider thread id (`telegram:{chat}` / `whatsapp:{from}`).
    pub thread_id: String,
    /// Provider message id (Telegram composite `{chat}:{message}`;
    /// WhatsApp `wamid.*`). Feeds `source_id_for` verbatim.
    pub provider_message_id: String,
    pub reply_to_provider_id: Option<String>,
    pub text: String,
    pub attachments: Vec<TransportAttachmentMeta>,
    /// Epoch seconds as sent by the provider.
    pub sent_at_secs: i64,
}

impl InboundMessage {
    pub fn source_id(&self) -> String {
        source_id_for(self.provider, &self.account_id, &self.provider_message_id)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct InboundReaction {
    pub provider: ChannelProvider,
    pub account_id: String,
    pub sender_id: String,
    pub thread_id: String,
    /// Provider id of the reacted-to message.
    pub provider_message_id: String,
    /// `None` removes the user's reaction.
    pub emoji: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct InboundApproval {
    pub account_id: String,
    pub sender_id: String,
    pub thread_id: String,
    pub chat_id: i64,
    pub callback_id: String,
    /// Bot message carrying the buttons (provider message id).
    pub bot_message_id: i64,
    pub approved: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct InboundInteraction {
    pub account_id: String,
    pub sender_id: String,
    pub thread_id: String,
    pub chat_id: i64,
    pub callback_id: String,
    pub bot_message_id: i64,
    pub interaction_id: String,
    pub option_index: usize,
}

/// One normalized provider update. `Dropped` is an ACK outcome
/// (upstream returns 200), never an error: retries must not loop.
#[derive(Debug, Clone, PartialEq)]
pub enum NormalizedUpdate {
    Message(InboundMessage),
    Reaction(InboundReaction),
    Approval(InboundApproval),
    Interaction(InboundInteraction),
    Pairing(PairingRequest),
    Dropped { reason: &'static str },
}

fn dropped(reason: &'static str) -> NormalizedUpdate {
    NormalizedUpdate::Dropped { reason }
}

// ---- Configuration (fail-closed from the settings environment) ------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TelegramMode {
    Polling,
    Webhook,
}

#[derive(Debug, Clone)]
pub struct TelegramConfig {
    pub token: String,
    pub secret_token: String,
    pub allowed_user_id: Option<String>,
    pub mode: TelegramMode,
    pub account_id: String,
}

impl TelegramConfig {
    /// `Ok(None)` when disabled or incomplete: no transport is
    /// built, mirroring upstream `channelConfiguration`.
    pub fn from_environment(
        env: &BTreeMap<String, String>,
    ) -> Result<Option<Self>, TransportError> {
        let get = |key: &str| env.get(key).cloned().filter(|v| !v.is_empty());
        if env.get("TELEGRAM_ENABLED").map(String::as_str) != Some("true") {
            return Ok(None);
        }
        let token = get("TELEGRAM_BOT_TOKEN");
        let secret = get("TELEGRAM_WEBHOOK_SECRET_TOKEN");
        let allowed = get("TELEGRAM_ALLOWED_USER_ID");
        let pairing_pending = env
            .get("TELEGRAM_PAIRING_EXPIRES_AT")
            .is_some_and(|value| !value.is_empty());
        let missing = telegram_missing(
            token.as_deref(),
            secret.as_deref(),
            allowed.as_deref(),
            pairing_pending,
        );
        if !missing.is_empty() {
            return Err(TransportError::NotConfigured {
                provider: "telegram",
                missing,
            });
        }
        let token = token.unwrap_or_default();
        if !valid_token(&token) {
            return Err(TransportError::NotConfigured {
                provider: "telegram",
                missing: vec!["TELEGRAM_BOT_TOKEN".to_string()],
            });
        }
        let mode = match env.get("TELEGRAM_MODE").map(String::as_str) {
            Some("webhook") => TelegramMode::Webhook,
            _ => TelegramMode::Polling,
        };
        Ok(Some(Self {
            account_id: token.split(':').next().unwrap_or_default().to_string(),
            allowed_user_id: allowed,
            secret_token: secret.unwrap_or_default(),
            token,
            mode,
        }))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WhatsAppMode {
    Cloud,
    Linked,
}

#[derive(Debug, Clone)]
pub struct WhatsAppConfig {
    pub access_token: String,
    pub app_secret: String,
    pub phone_number_id: String,
    pub verify_token: String,
    pub allowed_number: String,
    pub mode: WhatsAppMode,
}

impl WhatsAppConfig {
    pub fn from_environment(
        env: &BTreeMap<String, String>,
    ) -> Result<Option<Self>, TransportError> {
        let get = |key: &str| env.get(key).cloned().filter(|v| !v.is_empty());
        if env.get("WHATSAPP_ENABLED").map(String::as_str) != Some("true") {
            return Ok(None);
        }
        let mode = match env.get("WHATSAPP_MODE").map(String::as_str) {
            Some("linked") | Some("bot") | Some("self-chat") => WhatsAppMode::Linked,
            _ => WhatsAppMode::Cloud,
        };
        if mode == WhatsAppMode::Linked {
            // GAP-2 A1 (G10): linked-device lands via
            // `whatsapp-rust` 0.8.0 in staged W1–W3 behind the
            // storage spike gate (see the classification block on
            // `LinkedWhatsAppTransport`). Until W1 lands this
            // build has no linked transport: fail closed with no
            // config, settings surface pairing_unavailable, and
            // Cloud is never shadowed.
            return Ok(None);
        }
        let policy = env.get("WHATSAPP_POLICY_CONFIRMED").map(String::as_str) == Some("true");
        let missing = whatsapp_missing(
            get("WHATSAPP_ACCESS_TOKEN").as_deref(),
            get("WHATSAPP_APP_SECRET").as_deref(),
            get("WHATSAPP_PHONE_NUMBER_ID").as_deref(),
            get("WHATSAPP_VERIFY_TOKEN").as_deref(),
            get("WHATSAPP_ALLOWED_NUMBER").as_deref(),
            policy,
        );
        if !missing.is_empty() {
            return Err(TransportError::NotConfigured {
                provider: "whatsapp",
                missing,
            });
        }
        Ok(Some(Self {
            access_token: get("WHATSAPP_ACCESS_TOKEN").unwrap_or_default(),
            app_secret: get("WHATSAPP_APP_SECRET").unwrap_or_default(),
            phone_number_id: get("WHATSAPP_PHONE_NUMBER_ID").unwrap_or_default(),
            verify_token: get("WHATSAPP_VERIFY_TOKEN").unwrap_or_default(),
            allowed_number: get("WHATSAPP_ALLOWED_NUMBER").unwrap_or_default(),
            mode,
        }))
    }
}

// ---- Telegram normalization -------------------------------------------------------
//
// Private chats only, bot senders already excluded by the provider
// parser. Pairing (`/start <code>`) is recognized before the
// allowed-sender gate, exactly as upstream; every other stranger
// drops `unknown_sender`. All drops are ACK outcomes.

/// Webhook secret gate: `x-telegram-bot-api-secret-token` compared
/// in constant time. Returns `false` for any missing/mismatched
/// header; callers map that to 401 (never 404: the handler exists
/// only when this transport is configured).
pub fn telegram_webhook_authorized(config: &TelegramConfig, presented: Option<&str>) -> bool {
    secret_matches(presented, &config.secret_token)
}

fn telegram_message_update(config: &TelegramConfig, message: &TelegramMessage) -> NormalizedUpdate {
    if let Some(pairing) = telegram_pairing(message, &config.account_id) {
        return NormalizedUpdate::Pairing(PairingRequest {
            channel_id: "telegram".to_string(),
            sender_id: pairing.sender_id,
            sender_name: pairing.sender_name,
            sender_username: pairing.sender_username,
            account_id: pairing.account_id,
            message_id: composite_message_id(pairing.chat_id, pairing.message_id),
            thread_id: telegram_thread_id(pairing.chat_id),
            code: pairing.code,
        });
    }
    let allowed = config
        .allowed_user_id
        .as_deref()
        .is_some_and(|id| id == message.from_id.to_string());
    if !allowed {
        return dropped("unknown_sender");
    }
    if message.text.trim() == "/start" {
        return dropped("bare_start");
    }
    let attachments: Vec<TransportAttachmentMeta> = telegram_attachments(message)
        .into_iter()
        .map(|item| TransportAttachmentMeta {
            name: item.name,
            mime_type: item.mime_type,
            size: item.size,
            voice: item.voice,
            source: item.source.map(str::to_string),
        })
        .collect();
    let text = if !message.text.is_empty() {
        message.text.clone()
    } else {
        message.caption.clone().unwrap_or_default()
    };
    if text.trim().is_empty() && attachments.is_empty() {
        return dropped("unsupported_type");
    }
    NormalizedUpdate::Message(InboundMessage {
        provider: ChannelProvider::Telegram,
        account_id: config.account_id.clone(),
        sender_id: message.from_id.to_string(),
        thread_id: telegram_thread_id(message.chat_id),
        provider_message_id: composite_message_id(message.chat_id, message.message_id),
        reply_to_provider_id: message
            .reply_to_message_id
            .map(|id| composite_message_id(message.chat_id, id)),
        text,
        attachments,
        sent_at_secs: message.date,
    })
}

/// Normalize one Telegram update envelope (`message`,
/// `message_reaction`, or `callback_query`). Used identically by
/// the webhook handler and the poll loop (upstream replays poll
/// updates through `receive`).
pub fn normalize_telegram_update(config: &TelegramConfig, update: &Value) -> NormalizedUpdate {
    if let Some(raw) = update.get("callback_query") {
        let Some(callback) = parse_callback(raw) else {
            return dropped("unsupported_message");
        };
        return match callback_action(
            &callback,
            &config.account_id,
            config.allowed_user_id.as_deref(),
        ) {
            Some(CallbackAction::Approval { approved }) => {
                NormalizedUpdate::Approval(InboundApproval {
                    account_id: config.account_id.clone(),
                    sender_id: callback.from_id.to_string(),
                    thread_id: telegram_thread_id(callback.chat_id),
                    chat_id: callback.chat_id,
                    callback_id: callback.id,
                    bot_message_id: callback.message_id,
                    approved,
                })
            }
            Some(CallbackAction::Interaction {
                interaction_id,
                option_index,
            }) => NormalizedUpdate::Interaction(InboundInteraction {
                account_id: config.account_id.clone(),
                sender_id: callback.from_id.to_string(),
                thread_id: telegram_thread_id(callback.chat_id),
                chat_id: callback.chat_id,
                callback_id: callback.id,
                bot_message_id: callback.message_id,
                interaction_id,
                option_index,
            }),
            None => dropped("unsupported_callback"),
        };
    }
    if let Some(raw) = update.get("message_reaction") {
        let Some(reaction) = parse_reaction(raw) else {
            return dropped("unsupported_message");
        };
        let allowed = config
            .allowed_user_id
            .as_deref()
            .is_some_and(|id| id == reaction.user_id.to_string());
        if reaction.user_id != reaction.chat_id || !allowed {
            return dropped("unknown_sender");
        }
        let emoji = reaction
            .new_reaction
            .iter()
            .rev()
            .find(|(kind, _)| kind == "emoji")
            .and_then(|(_, text)| text.as_ref())
            .map(|text| normalize_reaction_emoji(text));
        return NormalizedUpdate::Reaction(InboundReaction {
            provider: ChannelProvider::Telegram,
            account_id: config.account_id.clone(),
            sender_id: reaction.user_id.to_string(),
            thread_id: telegram_thread_id(reaction.chat_id),
            provider_message_id: composite_message_id(reaction.chat_id, reaction.message_id),
            emoji,
        });
    }
    if let Some(raw) = update.get("message") {
        let Some(message) = parse_message(raw) else {
            return dropped("unsupported_message");
        };
        return telegram_message_update(config, &message);
    }
    dropped("unsupported_message")
}

// ---- WhatsApp Cloud normalization ---------------------------------------------------
//
// Signature gate first (HMAC over the raw body), then envelope
// flattening. Text and reactions only; media drops
// `unsupported_type` (upstream Cloud parity). The allowed-number
// check is the drain's `permitted()` gate, not done here.

/// GET verification handshake (`hub.mode=subscribe`); echoes the
/// challenge as `text/plain 200`, else refuses (403 upstream).
pub fn verify_whatsapp_challenge(
    config: &WhatsAppConfig,
    query: &Value,
) -> Result<String, TransportError> {
    verify_challenge(query, &config.verify_token).map_err(|_| TransportError::InvalidWebhook)
}

pub fn normalize_whatsapp_envelope(
    config: &WhatsAppConfig,
    raw_body: &[u8],
    signature_header: Option<&str>,
    parsed: &Value,
) -> Result<Vec<NormalizedUpdate>, TransportError> {
    if !signature_valid(raw_body, signature_header, &config.app_secret) {
        return Err(TransportError::InvalidWebhook);
    }
    let mut out = Vec::new();
    for (phone_number_id, raw) in envelope_messages(parsed) {
        if phone_number_id != config.phone_number_id {
            continue;
        }
        if let Some(text) = wa_parse_text(&raw) {
            out.push(NormalizedUpdate::Message(InboundMessage {
                provider: ChannelProvider::Whatsapp,
                account_id: config.phone_number_id.clone(),
                sender_id: text.from.clone(),
                thread_id: whatsapp_thread_id(&text.from),
                provider_message_id: text.id.clone(),
                reply_to_provider_id: text.context_id.clone(),
                text: text.body.clone(),
                attachments: Vec::new(),
                sent_at_secs: text.timestamp.parse().unwrap_or(0),
            }));
            continue;
        }
        if let Some(reaction) = wa_parse_reaction(&raw) {
            out.push(NormalizedUpdate::Reaction(InboundReaction {
                provider: ChannelProvider::Whatsapp,
                account_id: config.phone_number_id.clone(),
                sender_id: reaction.from.clone(),
                thread_id: whatsapp_thread_id(&reaction.from),
                provider_message_id: reaction.message_id.clone(),
                emoji: reaction.emoji.clone(),
            }));
            continue;
        }
        out.push(dropped("unsupported_type"));
    }
    Ok(out)
}

// ---- Outbound types and transport trait --------------------------------------------

#[derive(Debug, Clone, PartialEq)]
pub struct OutboundAttachment {
    pub name: String,
    pub mime_type: String,
    /// Declared size; gates use it exactly as upstream does.
    pub size: i64,
    pub bytes: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct UnsentFile {
    pub name: String,
    pub reason: String,
}

#[derive(Debug, Clone, PartialEq)]
pub struct PostReport {
    /// Provider message ids in send order (Telegram composite
    /// `{chat}:{message}`; WhatsApp `wamid.*`).
    pub provider_message_ids: Vec<String>,
    pub approval_delivery: Option<ApprovalDelivery>,
    pub unsent: Vec<UnsentFile>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct OutboundMessage {
    /// Provider thread id.
    pub thread_id: String,
    /// Assistant markdown; transports format + chunk it.
    pub text_markdown: String,
    /// Provider id to quote/reply to, when known.
    pub reply_to_provider_id: Option<String>,
    pub approval: Option<(String, String)>,
    pub interaction: Option<(String, Vec<String>)>,
    pub attachments: Vec<OutboundAttachment>,
    /// Follow-up text listing unsent files (drain-generated,
    /// upstream `attachmentFailure` presentation).
    pub attachment_failure_text: Option<String>,
}

impl OutboundMessage {
    pub fn text_only(thread_id: impl Into<String>, text_markdown: impl Into<String>) -> Self {
        Self {
            thread_id: thread_id.into(),
            text_markdown: text_markdown.into(),
            reply_to_provider_id: None,
            approval: None,
            interaction: None,
            attachments: Vec::new(),
            attachment_failure_text: None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReactOutcome {
    Sent,
    /// Emoji outside the provider allowlist; upstream reports
    /// `unsupported` without sending.
    Unsupported,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ApprovalAck {
    pub callback_id: String,
    pub thread_id: String,
    pub bot_provider_message_id: String,
    pub result: TapResult,
}

#[async_trait]
pub trait MessagingTransport: Send + Sync {
    fn channel_id(&self) -> &'static str;
    fn account_id(&self) -> &str;
    fn supports_attachments(&self) -> bool;
    /// Presence throttle (upstream descriptors: Telegram 3 s,
    /// WhatsApp Cloud 20 s, linked 4 s).
    fn presence_ms(&self) -> u64;
    /// Reply window for proactive sends (WhatsApp Cloud 24 h).
    fn reply_window_ms(&self) -> Option<u64> {
        None
    }
    async fn post(&self, message: &OutboundMessage) -> Result<PostReport, TransportError>;
    async fn react(
        &self,
        thread_id: &str,
        provider_message_id: &str,
        emoji: Option<&str>,
    ) -> Result<ReactOutcome, TransportError>;
    async fn presence(
        &self,
        thread_id: &str,
        provider_message_id: &str,
    ) -> Result<(), TransportError>;
    /// Live progress edit; provider-specific, unsupported default.
    async fn progress(
        &self,
        _thread_id: &str,
        _provider_message_id: &str,
        _status: &str,
    ) -> Result<(), TransportError> {
        Err(TransportError::Unsupported("progress"))
    }
    async fn acknowledge_approval(&self, _ack: &ApprovalAck) -> Result<(), TransportError> {
        Err(TransportError::Unsupported("acknowledge_approval"))
    }
    /// One raw poll batch with provider-native ids. Webhook-only
    /// transports return an empty batch; the Telegram poll loop
    /// drives `getUpdates` through here.
    async fn poll_batch(&self, _offset: i64) -> Result<Vec<Value>, TransportError> {
        Ok(Vec::new())
    }
    async fn close(&self) -> Result<(), TransportError> {
        Ok(())
    }
}

/// Last transport declaring a channel wins (upstream
/// `combineMessagingTransports`); there polling runs every
/// transport and rethrows the first failure. Hot-swap rebuilds
/// this set from the applied environment (Part B supervisor).
pub struct CombinedTransport {
    transports: Vec<Arc<dyn MessagingTransport>>,
}

impl CombinedTransport {
    pub fn new(transports: Vec<Arc<dyn MessagingTransport>>) -> Self {
        Self { transports }
    }

    pub fn for_channel(&self, channel_id: &str) -> Option<Arc<dyn MessagingTransport>> {
        self.transports
            .iter()
            .rev()
            .find(|transport| transport.channel_id() == channel_id)
            .cloned()
    }

    pub fn channels(&self) -> Vec<Arc<dyn MessagingTransport>> {
        let mut seen: HashSet<&'static str> = HashSet::new();
        let mut out = Vec::new();
        for transport in self.transports.iter().rev() {
            if seen.insert(transport.channel_id()) {
                out.push(transport.clone());
            }
        }
        out
    }

    pub async fn poll_all(&self, offset: i64) -> Result<Vec<Value>, TransportError> {
        let mut batches = Vec::new();
        let mut first_error: Option<TransportError> = None;
        for transport in &self.transports {
            match transport.poll_batch(offset).await {
                Ok(batch) => batches.push(batch),
                Err(error) => {
                    if first_error.is_none() {
                        first_error = Some(error);
                    }
                }
            }
        }
        match first_error {
            Some(error) => Err(error),
            None => Ok(batches.into_iter().flatten().collect()),
        }
    }
}

// ---- Telegram transport -------------------------------------------------------------

pub struct TelegramTransport {
    client: TelegramClient,
    config: TelegramConfig,
    /// Polling always supports callback buttons; webhook support
    /// is refreshed from `getWebhookInfo` (60 s cache upstream).
    callbacks_supported: AtomicBool,
}

impl TelegramTransport {
    pub fn new(config: TelegramConfig) -> Self {
        let polling = config.mode == TelegramMode::Polling;
        Self {
            client: TelegramClient::new(config_token(&config)),
            callbacks_supported: AtomicBool::new(polling),
            config,
        }
    }

    pub fn with_client(config: TelegramConfig, client: TelegramClient) -> Self {
        let polling = config.mode == TelegramMode::Polling;
        Self {
            client,
            callbacks_supported: AtomicBool::new(polling),
            config,
        }
    }

    pub fn config(&self) -> &TelegramConfig {
        &self.config
    }

    pub fn callbacks_supported(&self) -> bool {
        self.callbacks_supported.load(Ordering::SeqCst)
    }

    /// Refresh webhook callback support from `getWebhookInfo`.
    /// Polling mode never needs it (always supported).
    pub async fn refresh_callbacks_support(&self) -> Result<bool, TransportError> {
        let info = self
            .client
            .get_webhook_info()
            .await
            .map_err(|error| classify_telegram_error(&error))?;
        let supported = TelegramClient::webhook_allows_callbacks(&info);
        self.callbacks_supported.store(supported, Ordering::SeqCst);
        Ok(supported)
    }

    /// Attachment bytes for drain-side media prep (voice notes
    /// transcribe through the speech service in Part B).
    pub async fn attachment_bytes(
        &self,
        attachment: &TelegramAttachment,
    ) -> Result<Vec<u8>, TransportError> {
        self.client
            .attachment_bytes(attachment)
            .await
            .map_err(|error| classify_telegram_error(&error))
    }

    fn chat_id_of(thread_id: &str) -> Result<i64, TransportError> {
        telegram_chat_of(thread_id).ok_or(TransportError::Unsupported("telegram thread id"))
    }

    fn reply_target(&self, message: &OutboundMessage) -> Option<i64> {
        message
            .reply_to_provider_id
            .as_deref()
            .and_then(nod_providers::telegram::parse_composite_message_id)
            .map(|(_, id)| id)
            .or_else(|| {
                message
                    .reply_to_provider_id
                    .as_deref()
                    .and_then(|raw| raw.parse().ok())
            })
    }
}

fn config_token(config: &TelegramConfig) -> String {
    config.token.clone()
}

#[async_trait]
impl MessagingTransport for TelegramTransport {
    fn channel_id(&self) -> &'static str {
        "telegram"
    }

    fn account_id(&self) -> &str {
        &self.config.account_id
    }

    fn supports_attachments(&self) -> bool {
        true
    }

    fn presence_ms(&self) -> u64 {
        3_000
    }

    async fn post(&self, message: &OutboundMessage) -> Result<PostReport, TransportError> {
        if contains_private_link(&message.text_markdown) {
            return Err(TransportError::Refusal(
                "Channel presentation contains a private link.".to_string(),
            ));
        }
        let chat_id = Self::chat_id_of(&message.thread_id)?;
        let chat = chat_id.to_string();
        let formatted = telegram_text(&message.text_markdown);
        let mut chunks = telegram_chunks(&formatted, TELEGRAM_TEXT_LIMIT);
        // Every rendering must fit Telegram's 4096 UTF-16 cap.
        let mut fitted: Vec<String> = Vec::new();
        for chunk in chunks.drain(..) {
            if utf16_len(&chunk) <= 4096 {
                fitted.push(chunk);
            } else {
                fitted.extend(telegram_chunks(&chunk, 4096));
            }
        }
        fitted.retain(|chunk| !chunk.trim().is_empty());
        let mut sent: Vec<String> = Vec::new();
        let mut unsent: Vec<UnsentFile> = Vec::new();
        let delivery = message.approval.as_ref().map(|(approve, decline)| {
            (
                plan_approval_delivery(fitted.len(), self.callbacks_supported()),
                approve.clone(),
                decline.clone(),
            )
        });
        let single_file_caption = message.attachments.len() == 1
            && fitted.len() == 1
            && utf16_len(&fitted[0]) <= CAPTION_LIMIT_UTF16
            && message.approval.is_none()
            && message.interaction.is_none()
            && !is_telegram_audio(&message.attachments[0]);
        let mut text_sent = false;
        if !single_file_caption {
            for (index, chunk) in fitted.iter().enumerate() {
                let keyboard = if index == 0 {
                    match (&delivery, &message.interaction) {
                        (Some((ApprovalDelivery::Buttons, approve, decline)), _) => {
                            Some(approval_keyboard(approve, decline))
                        }
                        (_, Some((interaction_id, options))) if !options.is_empty() => {
                            Some(interaction_keyboard(interaction_id, options))
                        }
                        _ => None,
                    }
                } else {
                    None
                };
                let reply_to = if index == 0 {
                    self.reply_target(message)
                } else {
                    None
                };
                let id = self
                    .client
                    .send_message(&chat, chunk, reply_to, keyboard.as_ref())
                    .await
                    .map_err(|error| classify_telegram_error(&error))?;
                sent.push(composite_message_id(chat_id, id));
                text_sent = true;
            }
            if matched_written_hint(&delivery) && !fitted.is_empty() {
                let hint = telegram_text(nod_providers::telegram::APPROVAL_REPLY_HINT);
                let hint_id = self
                    .client
                    .send_message(
                        &chat,
                        &hint,
                        sent.last()
                            .and_then(|raw| raw.rsplit(':').next())
                            .and_then(|v| v.parse().ok()),
                        None,
                    )
                    .await
                    .map_err(|error| classify_telegram_error(&error))?;
                sent.push(composite_message_id(chat_id, hint_id));
            }
        }
        for (index, file) in message.attachments.iter().enumerate() {
            if file.size <= 0 || file.size > TELEGRAM_FILE_BYTES as i64 {
                unsent.push(UnsentFile {
                    name: file.name.clone(),
                    reason: "The channel file is too large.".to_string(),
                });
                continue;
            }
            let caption = if single_file_caption && index == 0 {
                Some(fitted[0].as_str())
            } else {
                None
            };
            let reply_to = if index == 0 && !text_sent {
                self.reply_target(message)
            } else {
                None
            };
            let result = send_telegram_file(&self.client, &chat, file, caption, reply_to).await;
            match result {
                Ok(id) => sent.push(composite_message_id(chat_id, id)),
                Err(TransportError::Refusal(reason)) => unsent.push(UnsentFile {
                    name: file.name.clone(),
                    reason,
                }),
                Err(error) => return Err(error),
            }
        }
        if !unsent.is_empty()
            && let Some(notice) = message
                .attachment_failure_text
                .as_deref()
                .filter(|text| !text.trim().is_empty())
        {
            for chunk in telegram_chunks(&telegram_text(notice), TELEGRAM_TEXT_LIMIT) {
                let id = self
                    .client
                    .send_message(&chat, &chunk, None, None)
                    .await
                    .map_err(|error| classify_telegram_error(&error))?;
                sent.push(composite_message_id(chat_id, id));
            }
        }
        if sent.is_empty() {
            return Err(TransportError::NotConfirmed(
                "Channel delivery was not confirmed.",
            ));
        }
        Ok(PostReport {
            provider_message_ids: sent,
            approval_delivery: delivery.map(|(plan, _, _)| plan),
            unsent,
        })
    }

    async fn react(
        &self,
        thread_id: &str,
        provider_message_id: &str,
        emoji: Option<&str>,
    ) -> Result<ReactOutcome, TransportError> {
        let chat_id = Self::chat_id_of(thread_id)?;
        let message_id = telegram_message_id_of(provider_message_id)
            .ok_or(TransportError::Unsupported("telegram message id"))?;
        let normalized = emoji.map(|value| {
            value
                .chars()
                .filter(|ch| *ch != '\u{FE0F}')
                .collect::<String>()
        });
        if let Some(value) = &normalized
            && !reaction_supported(value)
        {
            return Ok(ReactOutcome::Unsupported);
        }
        self.client
            .set_message_reaction(&chat_id.to_string(), message_id, normalized.as_deref())
            .await
            .map_err(|error| classify_telegram_error(&error))?;
        Ok(ReactOutcome::Sent)
    }

    async fn presence(
        &self,
        thread_id: &str,
        _provider_message_id: &str,
    ) -> Result<(), TransportError> {
        let chat_id = Self::chat_id_of(thread_id)?;
        self.client
            .typing(&chat_id.to_string())
            .await
            .map_err(|error| classify_telegram_error(&error))
    }

    async fn progress(
        &self,
        thread_id: &str,
        provider_message_id: &str,
        status: &str,
    ) -> Result<(), TransportError> {
        let chat_id = Self::chat_id_of(thread_id)?;
        let message_id = telegram_message_id_of(provider_message_id)
            .ok_or(TransportError::Unsupported("telegram message id"))?;
        let shortened = nod_providers::telegram::shorten(status, 1000);
        let formatted = telegram_text(&shortened);
        let text = telegram_chunks(&formatted, 4096)
            .into_iter()
            .next()
            .unwrap_or_default();
        // `edit_message_text` swallows not-modified/not-found.
        self.client
            .edit_message_text(&chat_id.to_string(), message_id, &text)
            .await
            .map_err(|error| classify_telegram_error(&error))?;
        Ok(())
    }

    async fn acknowledge_approval(&self, ack: &ApprovalAck) -> Result<(), TransportError> {
        let chat_id = Self::chat_id_of(&ack.thread_id)?;
        let message_id = telegram_message_id_of(&ack.bot_provider_message_id)
            .ok_or(TransportError::Unsupported("telegram message id"))?;
        self.client
            .acknowledge_callback(&ack.callback_id, chat_id, message_id, ack.result)
            .await
            .map_err(|error| classify_telegram_error(&error))
    }

    async fn poll_batch(&self, offset: i64) -> Result<Vec<Value>, TransportError> {
        if self.config.mode != TelegramMode::Polling {
            return Ok(Vec::new());
        }
        self.client
            .get_updates(offset, POLL_LIMIT, POLL_TIMEOUT_SECS)
            .await
            .map_err(|error| classify_telegram_error(&error))
    }
}

fn matched_written_hint(delivery: &Option<(ApprovalDelivery, String, String)>) -> bool {
    matches!(delivery, Some((ApprovalDelivery::Written, _, _)))
}

fn telegram_message_id_of(provider_message_id: &str) -> Option<i64> {
    nod_providers::telegram::parse_composite_message_id(provider_message_id)
        .map(|(_, id)| id)
        .or_else(|| provider_message_id.parse().ok())
}

fn is_telegram_audio(file: &OutboundAttachment) -> bool {
    let mime = file.mime_type.to_ascii_lowercase();
    matches!(
        mime.as_str(),
        "audio/ogg"
            | "audio/opus"
            | "audio/mpeg"
            | "audio/mp3"
            | "audio/mp4"
            | "audio/m4a"
            | "audio/aac"
            | "audio/x-m4a"
    )
}

/// Media send dispatch (upstream): voice/audio special-cased to
/// `sendVoice`/`sendAudio`, images to `sendPhoto`, everything
/// else to `sendDocument`. Refusals stay item-level; every other
/// failure propagates (started sends are the drain's `uncertain`).
async fn send_telegram_file(
    client: &TelegramClient,
    chat: &str,
    file: &OutboundAttachment,
    caption: Option<&str>,
    reply_to: Option<i64>,
) -> Result<i64, TransportError> {
    let mime = file.mime_type.to_ascii_lowercase();
    let result = if is_telegram_audio(file) {
        if mime == "audio/ogg" || mime == "audio/opus" {
            client
                .send_voice(chat, &file.bytes, caption, reply_to)
                .await
        } else {
            client
                .send_audio(
                    chat,
                    &file.bytes,
                    &file.name,
                    &file.mime_type,
                    caption,
                    reply_to,
                )
                .await
        }
    } else if mime.starts_with("image/") {
        client
            .send_photo(chat, &file.bytes, &file.name, caption, reply_to)
            .await
    } else {
        client
            .send_document(
                chat,
                &file.bytes,
                &file.name,
                &file.mime_type,
                caption,
                reply_to,
            )
            .await
    };
    result.map_err(|error| classify_telegram_error(&error))
}

// ---- WhatsApp Cloud transport ---------------------------------------------------------

pub struct WhatsAppCloudTransport {
    client: WhatsAppClient,
    config: WhatsAppConfig,
}

impl WhatsAppCloudTransport {
    pub fn new(config: WhatsAppConfig) -> Self {
        Self {
            client: WhatsAppClient::new(
                config.access_token.clone(),
                config.phone_number_id.clone(),
            ),
            config,
        }
    }

    pub fn with_client(config: WhatsAppConfig, client: WhatsAppClient) -> Self {
        Self { client, config }
    }

    pub fn config(&self) -> &WhatsAppConfig {
        &self.config
    }

    fn recipient_of(thread_id: &str) -> Result<String, TransportError> {
        nod_providers::whatsapp::parse_thread_id(thread_id)
            .map(str::to_string)
            .ok_or(TransportError::Unsupported("whatsapp thread id"))
    }
}

#[async_trait]
impl MessagingTransport for WhatsAppCloudTransport {
    fn channel_id(&self) -> &'static str {
        "whatsapp"
    }

    fn account_id(&self) -> &str {
        &self.config.phone_number_id
    }

    fn supports_attachments(&self) -> bool {
        true
    }

    fn presence_ms(&self) -> u64 {
        20_000
    }

    fn reply_window_ms(&self) -> Option<u64> {
        Some(86_400_000)
    }

    async fn post(&self, message: &OutboundMessage) -> Result<PostReport, TransportError> {
        if contains_private_link(&message.text_markdown) {
            return Err(TransportError::Refusal(
                "Channel presentation contains a private link.".to_string(),
            ));
        }
        let to = Self::recipient_of(&message.thread_id)?;
        let formatted = whatsapp_text(&message.text_markdown);
        let chunks = whatsapp_chunks(&formatted);
        let mut sent: Vec<String> = Vec::new();
        let mut unsent: Vec<UnsentFile> = Vec::new();
        // Cloud parity: images only, declared size must equal the
        // byte length; everything else is unsent + notice.
        let mut placeable: Vec<&OutboundAttachment> = Vec::new();
        for file in &message.attachments {
            let mime_ok = file.mime_type.to_ascii_lowercase().starts_with("image/");
            if !mime_ok || file.size <= 0 || file.size > WHATSAPP_IMAGE_BYTES as i64 {
                unsent.push(UnsentFile {
                    name: file.name.clone(),
                    reason: "WhatsApp accepts images up to 5 MiB only.".to_string(),
                });
            } else if file.bytes.len() as i64 != file.size {
                unsent.push(UnsentFile {
                    name: file.name.clone(),
                    reason: "The WhatsApp media size did not match.".to_string(),
                });
            } else {
                placeable.push(file);
            }
        }
        let caption_first = placeable.len() == 1
            && chunks.len() == 1
            && utf16_len(&chunks[0]) <= CAPTION_LIMIT_UTF16;
        if !caption_first {
            for (index, chunk) in chunks.iter().enumerate() {
                let reply_to = if index == 0 {
                    message.reply_to_provider_id.as_deref()
                } else {
                    None
                };
                let id = self
                    .client
                    .send_text(&to, chunk, reply_to)
                    .await
                    .map_err(|error| classify_whatsapp_error(&error))?;
                sent.push(id);
            }
        }
        for (index, file) in placeable.iter().enumerate() {
            let media_id = self
                .client
                .upload_media(&file.bytes, &file.name, &file.mime_type)
                .await
                .map_err(|error| classify_whatsapp_error(&error))?;
            let caption = if caption_first && index == 0 {
                Some(chunks[0].as_str())
            } else {
                None
            };
            let id = self
                .client
                .send_image(&to, &media_id, caption)
                .await
                .map_err(|error| classify_whatsapp_error(&error))?;
            sent.push(id);
        }
        if !unsent.is_empty()
            && let Some(notice) = message
                .attachment_failure_text
                .as_deref()
                .filter(|text| !text.trim().is_empty())
        {
            for chunk in whatsapp_chunks(&whatsapp_text(notice)) {
                let id = self
                    .client
                    .send_text(&to, &chunk, None)
                    .await
                    .map_err(|error| classify_whatsapp_error(&error))?;
                sent.push(id);
            }
        }
        if sent.is_empty() {
            return Err(TransportError::NotConfirmed(
                "Channel delivery was not confirmed.",
            ));
        }
        Ok(PostReport {
            provider_message_ids: sent,
            approval_delivery: None,
            unsent,
        })
    }

    async fn react(
        &self,
        thread_id: &str,
        provider_message_id: &str,
        emoji: Option<&str>,
    ) -> Result<ReactOutcome, TransportError> {
        let to = Self::recipient_of(thread_id)?;
        self.client
            .react(&to, provider_message_id, emoji.unwrap_or(""))
            .await
            .map_err(|error| classify_whatsapp_error(&error))?;
        Ok(ReactOutcome::Sent)
    }

    async fn presence(
        &self,
        _thread_id: &str,
        provider_message_id: &str,
    ) -> Result<(), TransportError> {
        self.client
            .mark_read_typing(provider_message_id)
            .await
            .map_err(|error| classify_whatsapp_error(&error))
    }
}

// ---- Linked-WhatsApp (GAP-2 A1, G10) classification -------------------------------
//
// Upstream linked-device transport is in-process Baileys
// (`makeWASocket` in `chat-sdk/whatsapp.ts`) with vault-sealed
// session slots (`channel_sessions`), QR pairing, and 1000-deep
// queues. GAP-2 verdict (crates.io verified 2026-12-10):
// IMPLEMENT in-process via `whatsapp-rust` 0.8.0 (MIT, QR +
// pairing-code, E2E send/receive, media up/download, LID APIs)
// behind a nod-providers `whatsapp_linked` module, in staged
// slices W1 (storage-over-vault-slots spike gate + QR/status +
// `ChannelLinkHooks` impl), W2 (text path), W3 (media); the
// Node-sidecar shape is the named fallback if the W1 spike
// fails. REJECTED: hand-rolled Noise+Signal (10⁴–10⁵ lines of
// multi-device parity), `wa-rs` 0.2.0 (single-version fork, no
// release cadence).
//
// This slice does NOT land W1: adding the dependency (with its
// MSRV ≥1.95 bump), running the storage-trait-vs-vault-slot
// spike, and wiring `ChannelLinkHooks` in composition are
// outside this change's file/tooling boundary (no-cargo slice),
// so the transport stays fail-closed by design rather than
// faked. Invariants preserved until W1 lands: every operation
// fails `PairingUnavailable`, `rebuild_transports` never
// includes it (Cloud WhatsApp is never shadowed by a dead
// transport), and `WhatsAppConfig::from_environment` returns
// no linked config. Audit classification: G10 remains GAP with
// a verified implementation path (see `docs/parity-audit.md`
// Baileys note); W1 is the trigger slice.

pub struct LinkedWhatsAppTransport;

impl LinkedWhatsAppTransport {
    pub fn sidecar_placeholder() -> Self {
        Self
    }

    fn unavailable() -> TransportError {
        TransportError::PairingUnavailable(
            "linked WhatsApp is unavailable in this build (whatsapp-rust W1 storage spike pending)",
        )
    }
}

#[async_trait]
impl MessagingTransport for LinkedWhatsAppTransport {
    fn channel_id(&self) -> &'static str {
        "whatsapp"
    }

    fn account_id(&self) -> &str {
        ""
    }

    fn supports_attachments(&self) -> bool {
        true
    }

    fn presence_ms(&self) -> u64 {
        4_000
    }

    async fn post(&self, _message: &OutboundMessage) -> Result<PostReport, TransportError> {
        Err(Self::unavailable())
    }

    async fn react(
        &self,
        _thread_id: &str,
        _provider_message_id: &str,
        _emoji: Option<&str>,
    ) -> Result<ReactOutcome, TransportError> {
        Err(Self::unavailable())
    }

    async fn presence(
        &self,
        _thread_id: &str,
        _provider_message_id: &str,
    ) -> Result<(), TransportError> {
        Err(Self::unavailable())
    }
}

// ---- Rebuild from applied environment ---------------------------------------------------

/// Build the live transport set from one applied settings
/// environment (`ChannelSettings::environment()` snapshot, as
/// delivered by `RebuildingApplyHook`). Disabled or incomplete
/// providers are absent; a hard configuration error (invalid
/// non-empty values) surfaces as `NotConfigured` for the caller
/// (supervisor) to log — never a half-built client.
pub fn rebuild_transports(
    env: &BTreeMap<String, String>,
) -> Result<Vec<Arc<dyn MessagingTransport>>, TransportError> {
    let mut transports: Vec<Arc<dyn MessagingTransport>> = Vec::new();
    if let Some(config) = TelegramConfig::from_environment(env)? {
        transports.push(Arc::new(TelegramTransport::new(config)));
    }
    if let Some(config) = WhatsAppConfig::from_environment(env)? {
        transports.push(Arc::new(WhatsAppCloudTransport::new(config)));
    }
    Ok(transports)
}

// ---- Telegram poll cursor persistence -----------------------------------------------------
//
// `channel_poll_offsets(provider, account_id, next_offset,
// updated_at)`. The offset advances only after the sink commits
// the batch's inbox rows (at-least-once ingest, deduped by the
// `source_id` primary key): a crash before commit redelivers,
// after commit it does not.

pub async fn load_poll_offset(pool: &PgPool, account_id: &str) -> Result<i64, TransportError> {
    let row: Option<(i64,)> = sqlx::query_as(
        "SELECT CASE WHEN updated_at IS NULL OR updated_at < now() - interval '24 hours' \
         THEN 0 ELSE next_offset END \
         FROM channel_poll_offsets WHERE provider = 'telegram' AND account_id = $1",
    )
    .bind(account_id)
    .fetch_optional(pool)
    .await
    .map_err(|error| TransportError::Provider(error.to_string()))?;
    Ok(row.map(|(offset,)| offset).unwrap_or(0))
}

pub async fn save_poll_offset(
    pool: &PgPool,
    account_id: &str,
    next_offset: i64,
) -> Result<(), TransportError> {
    sqlx::query(
        "INSERT INTO channel_poll_offsets(provider, account_id, next_offset, updated_at) \
         VALUES ('telegram', $1, $2, now()) \
         ON CONFLICT (provider, account_id) DO UPDATE SET \
           next_offset = CASE \
             WHEN channel_poll_offsets.updated_at IS NULL \
               OR channel_poll_offsets.updated_at < now() - interval '24 hours' \
             THEN EXCLUDED.next_offset \
             ELSE GREATEST(channel_poll_offsets.next_offset, EXCLUDED.next_offset) END, \
           updated_at = now()",
    )
    .bind(account_id)
    .bind(next_offset)
    .execute(pool)
    .await
    .map_err(|error| TransportError::Provider(error.to_string()))?;
    Ok(())
}

/// Sink for one committed poll batch. Implementations (Part B
/// drain) must make acceptance durable — inbox rows committed —
/// before returning `Ok`; the loop persists the new offset only
/// after that. `Err` leaves the offset untouched for redelivery.
#[async_trait]
pub trait PollSink: Send + Sync {
    async fn accept(&self, events: Vec<NormalizedUpdate>) -> Result<(), TransportError>;
}

/// Single-flight Telegram long-poll loop. Runs only in polling
/// mode (returns immediately otherwise). Sequential by
/// construction: fetch -> normalize -> sink commit -> offset
/// save. Failures back off with `poll_backoff` (honoring
/// Telegram `retry_after`) and abort promptly on shutdown.
pub async fn run_telegram_poll_loop(
    pool: PgPool,
    transport: Arc<TelegramTransport>,
    shutdown: CancellationToken,
    sink: Arc<dyn PollSink>,
) {
    if transport.config().mode != TelegramMode::Polling {
        return;
    }
    let account_id = transport.config().account_id.clone();
    let mut offset = match load_poll_offset(&pool, &account_id).await {
        Ok(offset) => offset,
        Err(error) => {
            tracing::warn!(event = "channel_poll_offset_failed", %error, "poll offset load failed");
            0
        }
    };
    let mut failures: u32 = 0;
    loop {
        if shutdown.is_cancelled() {
            return;
        }
        let batch = tokio::select! {
            _ = shutdown.cancelled() => return,
            result = transport.poll_batch(offset) => result,
        };
        match batch {
            Ok(updates) if updates.is_empty() => {
                failures = 0;
            }
            Ok(updates) => {
                let next = next_offset_after(offset, &updates);
                let events: Vec<NormalizedUpdate> = dedupe_updates(updates)
                    .iter()
                    .map(|update| normalize_telegram_update(transport.config(), update))
                    .collect();
                match sink.accept(events).await {
                    Ok(()) => match save_poll_offset(&pool, &account_id, next).await {
                        Ok(()) => {
                            offset = next;
                            failures = 0;
                        }
                        Err(error) => {
                            tracing::warn!(event = "channel_poll_offset_failed", %error, "poll offset save failed");
                            sleep_backoff(&shutdown, failures, None).await;
                            failures = failures.saturating_add(1);
                        }
                    },
                    Err(error) => {
                        tracing::warn!(event = "channel_poll_failed", %error, "poll batch rejected; offset held for redelivery");
                        let retry_after = match &error {
                            TransportError::Retryable { retry_after, .. } => *retry_after,
                            _ => None,
                        };
                        sleep_backoff(&shutdown, failures, retry_after).await;
                        failures = failures.saturating_add(1);
                    }
                }
            }
            Err(error) => {
                let retry_after = match &error {
                    TransportError::Retryable { retry_after, .. } => *retry_after,
                    _ => None,
                };
                tracing::warn!(event = "channel_poll_failed", %error, "telegram poll failed");
                sleep_backoff(&shutdown, failures, retry_after).await;
                failures = failures.saturating_add(1);
            }
        }
    }
}

async fn sleep_backoff(shutdown: &CancellationToken, failures: u32, retry_after: Option<Duration>) {
    let delay = poll_backoff(failures, retry_after);
    tokio::select! {
        _ = shutdown.cancelled() => {}
        _ = tokio::time::sleep(delay) => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::sync::Mutex;

    fn telegram_config(mode: TelegramMode) -> TelegramConfig {
        TelegramConfig {
            token: "555000111:AAEtoken-token_123".to_string(),
            secret_token: "0123456789abcdefgHij".to_string(),
            allowed_user_id: Some("777000222".to_string()),
            mode,
            account_id: "555000111".to_string(),
        }
    }

    fn whatsapp_config() -> WhatsAppConfig {
        WhatsAppConfig {
            access_token: "tok".to_string(),
            app_secret: "secret123".to_string(),
            phone_number_id: "109876543210".to_string(),
            verify_token: "verify-token".to_string(),
            allowed_number: "4915112345678".to_string(),
            mode: WhatsAppMode::Cloud,
        }
    }

    fn telegram_message(text: &str, from_id: i64) -> Value {
        json!({
            "update_id": 501,
            "message": {
                "message_id": 10,
                "date": 1700000000,
                "text": text,
                "from": {"id": from_id, "is_bot": false, "first_name": "Ada"},
                "chat": {"id": 777000222, "type": "private"}
            }
        })
    }

    fn telegram_callback(data: &str) -> Value {
        json!({
            "update_id": 502,
            "callback_query": {
                "id": "cb1",
                "data": data,
                "from": {"id": 777000222, "is_bot": false},
                "message": {
                    "message_id": 42,
                    "date": 1700000000,
                    "from": {"id": 555000111, "is_bot": true},
                    "chat": {"id": 777000222, "type": "private"}
                }
            }
        })
    }

    fn hmac_sha256_hex(key: &[u8], body: &[u8]) -> String {
        fn block(key: &[u8]) -> [u8; 64] {
            let mut padded = [0u8; 64];
            if key.len() > 64 {
                let digest: [u8; 32] = Sha256::digest(key).into();
                padded[..32].copy_from_slice(&digest);
            } else {
                padded[..key.len()].copy_from_slice(key);
            }
            padded
        }
        let padded = block(key);
        let inner_pad: Vec<u8> = padded.iter().map(|byte| byte ^ 0x36).collect();
        let outer_pad: Vec<u8> = padded.iter().map(|byte| byte ^ 0x5c).collect();
        let mut inner = inner_pad;
        inner.extend_from_slice(body);
        let inner_digest: [u8; 32] = Sha256::digest(&inner).into();
        let mut outer = outer_pad;
        outer.extend_from_slice(&inner_digest);
        let digest: [u8; 32] = Sha256::digest(&outer).into();
        digest.iter().map(|byte| format!("{byte:02x}")).collect()
    }

    #[test]
    fn telegram_webhook_secret_gate_accepts_only_exact_match() {
        let config = telegram_config(TelegramMode::Webhook);
        assert!(telegram_webhook_authorized(
            &config,
            Some("0123456789abcdefgHij")
        ));
        assert!(!telegram_webhook_authorized(
            &config,
            Some("0123456789abcdefgHix")
        ));
        assert!(!telegram_webhook_authorized(&config, Some("short")));
        assert!(!telegram_webhook_authorized(&config, None));
    }

    #[test]
    fn whatsapp_get_verification_echoes_challenge_only_for_subscribe() {
        let config = whatsapp_config();
        let query = json!({
            "hub.mode": "subscribe",
            "hub.verify_token": "verify-token",
            "hub.challenge": "115820",
        });
        assert_eq!(
            verify_whatsapp_challenge(&config, &query).unwrap(),
            "115820"
        );
        assert!(
            verify_whatsapp_challenge(
                &config,
                &json!({
                    "hub.mode": "unsubscribe",
                    "hub.verify_token": "verify-token",
                    "hub.challenge": "115820",
                })
            )
            .is_err()
        );
        assert!(
            verify_whatsapp_challenge(
                &config,
                &json!({
                    "hub.mode": "subscribe",
                    "hub.verify_token": "wrong",
                    "hub.challenge": "115820",
                })
            )
            .is_err()
        );
    }

    #[test]
    fn telegram_update_dispatches_message_reaction_callback() {
        let config = telegram_config(TelegramMode::Polling);
        let message =
            normalize_telegram_update(&config, &telegram_message("hello there", 777000222));
        let NormalizedUpdate::Message(inbound) = message else {
            panic!("expected message, got {message:?}");
        };
        assert_eq!(inbound.sender_id, "777000222");
        assert_eq!(inbound.provider_message_id, "777000222:10");
        assert_eq!(inbound.thread_id, "telegram:777000222");
        assert_eq!(inbound.text, "hello there");
        assert_eq!(
            inbound.source_id(),
            "channel:telegram:555000111:777000222:10"
        );
        assert_eq!(inbound.sent_at_secs, 1700000000);

        let reaction_update = json!({
            "update_id": 503,
            "message_reaction": {
                "message_id": 42,
                "user": {"id": 777000222, "is_bot": false},
                "chat": {"id": 777000222, "type": "private"},
                "new_reaction": [
                    {"type": "emoji", "emoji": "👍"},
                    {"type": "custom_emoji", "custom_emoji_id": "x"}
                ]
            }
        });
        let reaction = normalize_telegram_update(&config, &reaction_update);
        let NormalizedUpdate::Reaction(inbound_reaction) = reaction else {
            panic!("expected reaction, got {reaction:?}");
        };
        assert_eq!(inbound_reaction.provider_message_id, "777000222:42");
        assert!(
            inbound_reaction
                .emoji
                .is_some_and(|emoji| emoji.contains('👍'))
        );
        assert_eq!(
            reaction_reply_source_id(&inbound_reaction.provider_message_id),
            "reaction-reply:777000222:42"
        );

        let stranger = normalize_telegram_update(&config, &telegram_message("hi", 999000333));
        assert_eq!(stranger, dropped("unknown_sender"));
        let bare = normalize_telegram_update(&config, &telegram_message("/start", 777000222));
        assert_eq!(bare, dropped("bare_start"));
    }

    #[test]
    fn pairing_update_maps_to_pairing_request_without_turn() {
        let config = telegram_config(TelegramMode::Polling);
        let update = telegram_message("/start abcdefghijklmnop", 777000222);
        let normalized = normalize_telegram_update(&config, &update);
        let NormalizedUpdate::Pairing(request) = normalized else {
            panic!("expected pairing, got {normalized:?}");
        };
        assert_eq!(request.channel_id, "telegram");
        assert_eq!(request.account_id, "555000111");
        assert_eq!(request.sender_id, "777000222");
        assert_eq!(request.sender_name, "Ada");
        assert_eq!(request.code, "abcdefghijklmnop");
        assert_eq!(request.thread_id, "telegram:777000222");
        assert_eq!(request.message_id, "777000222:10");
    }

    #[test]
    fn callback_approval_maps_to_clicked_answer_selection() {
        let config = telegram_config(TelegramMode::Webhook);
        let normalized = normalize_telegram_update(&config, &telegram_callback("nod:approval:yes"));
        let NormalizedUpdate::Approval(approval) = normalized else {
            panic!("expected approval, got {normalized:?}");
        };
        assert!(approval.approved);
        assert_eq!(approval.callback_id, "cb1");
        assert_eq!(approval.bot_message_id, 42);
        assert_eq!(approval.chat_id, 777000222);
        assert_eq!(approval.thread_id, "telegram:777000222");

        let declined = normalize_telegram_update(&config, &telegram_callback("nod:approval:no"));
        let NormalizedUpdate::Approval(declined) = declined else {
            panic!("expected approval, got {declined:?}");
        };
        assert!(!declined.approved);

        let unknown = normalize_telegram_update(&config, &telegram_callback("nod:other"));
        assert_eq!(unknown, dropped("unsupported_callback"));
    }

    #[test]
    fn callback_interaction_maps_to_question_answer() {
        let config = telegram_config(TelegramMode::Webhook);
        let update = telegram_callback("nod:pick:0123456789abcdef0123456789abcdef:2");
        let normalized = normalize_telegram_update(&config, &update);
        let NormalizedUpdate::Interaction(interaction) = normalized else {
            panic!("expected interaction, got {normalized:?}");
        };
        assert_eq!(
            interaction.interaction_id,
            "01234567-89ab-cdef-0123-456789abcdef"
        );
        assert_eq!(interaction.option_index, 2);
        assert_eq!(interaction.bot_message_id, 42);
    }

    #[test]
    fn telegram_voice_attachment_normalizes_with_voice_flag() {
        let config = telegram_config(TelegramMode::Polling);
        let update = json!({
            "update_id": 504,
            "message": {
                "message_id": 11,
                "date": 1700000001,
                "voice": {"file_id": "voice1", "file_size": 1234},
                "from": {"id": 777000222, "is_bot": false, "first_name": "Ada"},
                "chat": {"id": 777000222, "type": "private"}
            }
        });
        let normalized = normalize_telegram_update(&config, &update);
        let NormalizedUpdate::Message(inbound) = normalized else {
            panic!("expected message, got {normalized:?}");
        };
        assert_eq!(inbound.attachments.len(), 1);
        assert!(inbound.attachments[0].voice);
        assert_eq!(inbound.attachments[0].mime_type, "audio/ogg");
        assert_eq!(inbound.attachments[0].size, 1234);
    }

    #[test]
    fn whatsapp_envelope_requires_valid_signature_and_drops_media() {
        let config = whatsapp_config();
        let envelope = json!({
            "object": "whatsapp_business_account",
            "entry": [{
                "changes": [{
                    "field": "messages",
                    "value": {
                        "metadata": {"phone_number_id": "109876543210"},
                        "messages": [
                            {
                                "id": "wamid.1",
                                "from": "4915112345678",
                                "timestamp": "1700000000",
                                "type": "text",
                                "text": {"body": "hello whatsapp"},
                                "context": {"id": "wamid.0"}
                            },
                            {
                                "id": "wamid.2",
                                "from": "4915112345678",
                                "timestamp": "1700000001",
                                "type": "image",
                                "image": {"id": "media1"}
                            }
                        ]
                    }
                }]
            }]
        });
        let raw = serde_json::to_vec(&envelope).unwrap();
        let signature = format!("sha256={}", hmac_sha256_hex(b"secret123", &raw));
        assert!(normalize_whatsapp_envelope(&config, &raw, Some("sha256=00"), &envelope).is_err());
        assert!(normalize_whatsapp_envelope(&config, &raw, None, &envelope).is_err());
        let events =
            normalize_whatsapp_envelope(&config, &raw, Some(&signature), &envelope).unwrap();
        assert_eq!(events.len(), 2);
        let NormalizedUpdate::Message(inbound) = &events[0] else {
            panic!("expected message, got {:?}", events[0]);
        };
        assert_eq!(inbound.provider, ChannelProvider::Whatsapp);
        assert_eq!(inbound.sender_id, "4915112345678");
        assert_eq!(inbound.thread_id, "whatsapp:4915112345678");
        assert_eq!(inbound.provider_message_id, "wamid.1");
        assert_eq!(inbound.reply_to_provider_id.as_deref(), Some("wamid.0"));
        assert_eq!(inbound.text, "hello whatsapp");
        assert_eq!(inbound.source_id(), "channel:whatsapp:109876543210:wamid.1");
        assert_eq!(events[1], dropped("unsupported_type"));
    }

    #[test]
    fn poll_offset_advances_only_past_committed_batches() {
        let batch = vec![
            json!({"update_id": 10}),
            json!({"update_id": 12}),
            json!({"update_id": 11}),
        ];
        assert_eq!(next_offset_after(0, &batch), 13);
        assert_eq!(next_offset_after(13, &batch), 13);
        assert_eq!(next_offset_after(5, &[]), 5);
        let deduped = dedupe_updates(vec![
            json!({"update_id": 7, "v": 1}),
            json!({"update_id": 7, "v": 2}),
            json!({"update_id": 8}),
        ]);
        assert_eq!(deduped.len(), 2);
        assert_eq!(poll_backoff(0, None), Duration::from_secs(1));
        assert_eq!(poll_backoff(1, None), Duration::from_secs(2));
        assert_eq!(poll_backoff(2, None), Duration::from_secs(4));
        assert_eq!(poll_backoff(9, None), Duration::from_secs(30));
        assert_eq!(
            poll_backoff(0, Some(Duration::from_secs(7))),
            Duration::from_secs(7)
        );
        assert!(poll_offset_expired(None, 1_000));
        assert!(!poll_offset_expired(
            Some(1_000),
            1_000 + POLL_OFFSET_TTL_MS
        ));
        assert!(poll_offset_expired(
            Some(1_000),
            1_000 + POLL_OFFSET_TTL_MS + 1
        ));
    }

    #[test]
    fn present_rejects_private_links_in_assistant_markdown() {
        assert!(contains_private_link("see http://localhost:4319/api/state"));
        assert!(contains_private_link("file at /api/artifacts/abc"));
        assert!(contains_private_link("open https://127.0.0.1:8080/vault"));
        assert!(contains_private_link("go to http://127.0.0.1/x"));
        assert!(!contains_private_link("see https://example.com/docs"));
        assert!(!contains_private_link("plain reply with no links"));
    }

    #[test]
    fn approval_delivery_falls_back_to_written_without_callbacks() {
        assert_eq!(plan_approval_delivery(1, true), ApprovalDelivery::Buttons);
        assert_eq!(plan_approval_delivery(1, false), ApprovalDelivery::Written);
        assert_eq!(plan_approval_delivery(3, true), ApprovalDelivery::Written);
        assert_eq!(plan_approval_delivery(0, true), ApprovalDelivery::Written);
        let polling = TelegramTransport::new(telegram_config(TelegramMode::Polling));
        assert!(polling.callbacks_supported());
        let webhook = TelegramTransport::new(telegram_config(TelegramMode::Webhook));
        assert!(!webhook.callbacks_supported());
    }

    #[test]
    fn outbox_retry_classification_matches_provider_refusals() {
        use nod_providers::telegram::{TelegramApiError, TelegramError};
        use nod_providers::whatsapp::{WhatsAppApiError, WhatsAppError};
        let refused = TelegramError::Api(TelegramApiError {
            status: 400,
            code: Some(400),
            description: Some("chat not found".to_string()),
            refusal: Some("chat not found".to_string()),
            retry_after: None,
        });
        assert!(matches!(
            classify_telegram_error(&refused),
            TransportError::Refusal(_)
        ));
        let limited = TelegramError::Api(TelegramApiError {
            status: 429,
            code: Some(429),
            description: Some("too many requests".to_string()),
            refusal: None,
            retry_after: Some(3),
        });
        assert_eq!(
            classify_telegram_error(&limited),
            TransportError::Retryable {
                retry_after: Some(Duration::from_secs(3)),
                message: "too many requests".to_string(),
            }
        );
        assert!(matches!(
            classify_telegram_error(&TelegramError::Http("down".to_string())),
            TransportError::Retryable { .. }
        ));
        let wa_refused = WhatsAppError::Api(WhatsAppApiError {
            status: 400,
            code: None,
            message: "bad".to_string(),
        });
        assert!(matches!(
            classify_whatsapp_error(&wa_refused),
            TransportError::Refusal(_)
        ));
        let wa_server = WhatsAppError::Api(WhatsAppApiError {
            status: 500,
            code: None,
            message: "oops".to_string(),
        });
        assert!(matches!(
            classify_whatsapp_error(&wa_server),
            TransportError::Retryable { .. }
        ));
    }

    #[test]
    fn identity_helpers_are_deterministic_and_shaped() {
        let channel = conversation_channel(ChannelProvider::Telegram, "555", "777");
        assert!(channel.starts_with("telegram:"));
        assert_eq!(channel.len(), "telegram:".len() + 32);
        assert_eq!(
            channel,
            conversation_channel(ChannelProvider::Telegram, "555", "777")
        );
        assert_ne!(
            channel,
            conversation_channel(ChannelProvider::Telegram, "555", "778")
        );
        let id = inbound_message_id("owner-1", "channel:telegram:555:777:10");
        assert_eq!(id.len(), 36);
        assert_eq!(id.chars().nth(14), Some('5'));
        assert!(matches!(id.chars().nth(19), Some('8' | '9' | 'a' | 'b')));
        assert_eq!(
            id,
            inbound_message_id("owner-1", "channel:telegram:555:777:10")
        );
        assert_ne!(
            id,
            inbound_message_id("owner-2", "channel:telegram:555:777:10")
        );
    }

    fn env(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    #[test]
    fn rebuild_fails_closed_on_missing_or_linked_config() {
        assert!(rebuild_transports(&BTreeMap::new()).unwrap().is_empty());
        let incomplete = env(&[
            ("TELEGRAM_ENABLED", "true"),
            ("TELEGRAM_WEBHOOK_SECRET_TOKEN", "0123456789abcdefgHij"),
            ("TELEGRAM_ALLOWED_USER_ID", "777000222"),
        ]);
        let error = match rebuild_transports(&incomplete) {
            Ok(_) => panic!("incomplete telegram config must fail closed"),
            Err(error) => error,
        };
        assert!(matches!(error, TransportError::NotConfigured { .. }));
        let linked = env(&[
            ("WHATSAPP_ENABLED", "true"),
            ("WHATSAPP_MODE", "linked"),
            ("WHATSAPP_POLICY_CONFIRMED", "true"),
        ]);
        assert!(rebuild_transports(&linked).unwrap().is_empty());
        let telegram = env(&[
            ("TELEGRAM_ENABLED", "true"),
            ("TELEGRAM_MODE", "polling"),
            ("TELEGRAM_BOT_TOKEN", "555000111:AAEtoken-token_123"),
            ("TELEGRAM_WEBHOOK_SECRET_TOKEN", "0123456789abcdefgHij"),
            ("TELEGRAM_ALLOWED_USER_ID", "777000222"),
        ]);
        let transports = rebuild_transports(&telegram).unwrap();
        assert_eq!(transports.len(), 1);
        assert_eq!(transports[0].channel_id(), "telegram");
        assert_eq!(transports[0].account_id(), "555000111");
    }

    struct FakeTransport {
        channel: &'static str,
        label: &'static str,
        posts: Arc<Mutex<Vec<String>>>,
        fail_not_confirmed: bool,
    }

    #[async_trait]
    impl MessagingTransport for FakeTransport {
        fn channel_id(&self) -> &'static str {
            self.channel
        }
        fn account_id(&self) -> &str {
            "fake-account"
        }
        fn supports_attachments(&self) -> bool {
            true
        }
        fn presence_ms(&self) -> u64 {
            1000
        }
        async fn post(&self, message: &OutboundMessage) -> Result<PostReport, TransportError> {
            self.posts
                .lock()
                .unwrap()
                .push(message.text_markdown.clone());
            if self.fail_not_confirmed {
                return Err(TransportError::NotConfirmed(
                    "Channel delivery was not confirmed.",
                ));
            }
            Ok(PostReport {
                provider_message_ids: vec![format!("{}-1", self.label)],
                approval_delivery: None,
                unsent: Vec::new(),
            })
        }
        async fn react(
            &self,
            _thread_id: &str,
            _provider_message_id: &str,
            _emoji: Option<&str>,
        ) -> Result<ReactOutcome, TransportError> {
            Ok(ReactOutcome::Sent)
        }
        async fn presence(
            &self,
            _thread_id: &str,
            _provider_message_id: &str,
        ) -> Result<(), TransportError> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn fake_transport_combined_last_wins_and_never_fakes_success() {
        let first_posts = Arc::new(Mutex::new(Vec::new()));
        let second_posts = Arc::new(Mutex::new(Vec::new()));
        let first: Arc<dyn MessagingTransport> = Arc::new(FakeTransport {
            channel: "telegram",
            label: "first",
            posts: first_posts.clone(),
            fail_not_confirmed: false,
        });
        let second: Arc<dyn MessagingTransport> = Arc::new(FakeTransport {
            channel: "telegram",
            label: "second",
            posts: second_posts.clone(),
            fail_not_confirmed: true,
        });
        let combined = CombinedTransport::new(vec![first, second]);
        let winner = combined.for_channel("telegram").unwrap();
        let outcome = winner
            .post(&OutboundMessage::text_only("telegram:777", "hello"))
            .await;
        assert!(matches!(outcome, Err(TransportError::NotConfirmed(_))));
        assert!(first_posts.lock().unwrap().is_empty());
        assert_eq!(second_posts.lock().unwrap().as_slice(), ["hello"]);
        assert!(combined.for_channel("whatsapp").is_none());
        assert_eq!(combined.channels().len(), 1);
    }

    #[tokio::test]
    async fn linked_sidecar_stub_fails_closed() {
        let stub = LinkedWhatsAppTransport::sidecar_placeholder();
        assert_eq!(stub.channel_id(), "whatsapp");
        assert_eq!(stub.presence_ms(), 4_000);
        let posted = stub
            .post(&OutboundMessage::text_only("whatsapp:49151", "hi"))
            .await;
        assert!(matches!(posted, Err(TransportError::PairingUnavailable(_))));
        let reacted = stub.react("whatsapp:49151", "wamid.1", Some("👍")).await;
        assert!(matches!(
            reacted,
            Err(TransportError::PairingUnavailable(_))
        ));
        let present = stub.presence("whatsapp:49151", "wamid.1").await;
        assert!(matches!(
            present,
            Err(TransportError::PairingUnavailable(_))
        ));
    }
}
