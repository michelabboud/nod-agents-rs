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

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use sqlx::PgPool;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use nod_ports::{ChannelLinkStatus, ChannelProvider};
use nod_providers::telegram::{
    CallbackAction, TELEGRAM_FILE_BYTES, TELEGRAM_TEXT_LIMIT, TapResult, TelegramAttachment,
    TelegramClient, TelegramError, TelegramMessage, approval_keyboard, callback_action,
    composite_message_id, interaction_keyboard, normalize_reaction_emoji, parse_callback,
    parse_message, parse_reaction, parse_thread_id as telegram_chat_of, reaction_supported,
    secret_matches, telegram_attachments, telegram_chunks, telegram_missing, telegram_pairing,
    thread_id as telegram_thread_id, utf16_len, valid_token,
};
use nod_providers::whatsapp::whatsapp_linked::{
    BotHandle, Client, LINKED_MEDIA_BYTES, LinkedInboundEvent, LinkedInboundQueue,
    LinkedStatusState, build_and_spawn, jid_user, logout_best_effort, pn_jid, send_reaction_dm,
    send_text, subscribe_presence, upload_and_send_media,
};
use nod_providers::whatsapp::{
    WHATSAPP_IMAGE_BYTES, WhatsAppClient, WhatsAppError, envelope_messages,
    parse_reaction as wa_parse_reaction, parse_text_message as wa_parse_text, signature_valid,
    thread_id as whatsapp_thread_id, verify_challenge, whatsapp_chunks, whatsapp_missing,
};
use nod_providers::{telegram_text, whatsapp_text};

use crate::channel_settings::{ChannelLinkHooks, ChannelSettingsError, PairingRequest};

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
    /// Explicit API refusal of a particular outbox text part. Network
    /// errors never carry permission to resume a partially sent message.
    TelegramRefused {
        confirmed: Vec<String>,
        digest: String,
        retry_after: Option<i64>,
    },
    PresentationChanged,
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
            TransportError::TelegramRefused { .. } => write!(f, "Telegram refused a message part."),
            TransportError::PresentationChanged => write!(f, "The prepared message changed."),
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
/// safety): loopback hosts, artifact/vault/trust/credential/
/// payment/approval/browser paths must never reach a channel.
/// The drain's full `present()` rewrite stays Part B; this is
/// the hard reject. Path markers need a boundary before the
/// slash (upstream 09543717): a relative path that merely
/// contains a page name as a later segment (`app/browser`,
/// `exports/payments/...`) is ordinary text, not a private
/// link; `browser` also needs a boundary after it, so a word
/// like `browser2` stays ordinary text.
pub fn contains_private_link(text: &str) -> bool {
    let lowered = text.to_ascii_lowercase();
    const MARKERS: [&str; 7] = [
        "/api/artifacts",
        "/vault",
        "/trust",
        "/browser",
        "/credentials",
        "/payments",
        "/approvals",
    ];
    for marker in MARKERS {
        let mut from = 0;
        while let Some(relative) = lowered[from..].find(marker) {
            let index = from + relative;
            let before_ok = lowered[..index].chars().next_back().is_none_or(|ch| {
                !(ch.is_alphanumeric() || matches!(ch, '_' | '.' | '~' | '/' | '-'))
            });
            let after_ok = marker != "/browser"
                || lowered[index + marker.len()..]
                    .chars()
                    .next()
                    .is_none_or(|ch| !(ch.is_alphanumeric() || matches!(ch, '_' | '-')));
            if before_ok && after_ok {
                return true;
            }
            from = index + 1;
        }
    }
    // Absolute URLs: path markers bind at the FIRST path segment,
    // so https://my-nod.example.com/vault is private even though
    // the marker is preceded by the host name, while a later
    // segment (exports/payments, app/browser) stays ordinary text.
    // Loopback hosts are private wherever the scheme appears,
    // including inside markdown link syntax ([x](http://127.…)).
    for (scheme_end, _) in lowered.match_indices("://") {
        let rest = &lowered[scheme_end + 3..];
        let authority_end = rest
            .find(|ch: char| {
                matches!(
                    ch,
                    '/' | '?' | '#' | '"' | '\'' | '<' | '>' | '(' | ')' | '[' | ']' | ',' | ';'
                ) || ch.is_whitespace()
            })
            .unwrap_or(rest.len());
        let authority = &rest[..authority_end];
        let host = authority.rsplit('@').next().unwrap_or(authority);
        if host.starts_with("127.")
            || host.starts_with("[::1]")
            || host.starts_with("0.0.0.0")
            || host == "localhost"
            || host.starts_with("localhost:")
        {
            return true;
        }
        let path = &rest[authority_end..];
        if path.starts_with('/') {
            for marker in MARKERS {
                if path.starts_with(marker) {
                    let after_ok = marker != "/browser"
                        || path
                            .strip_prefix(marker)
                            .and_then(|rest| rest.chars().next())
                            .is_none_or(|ch| !(ch.is_alphanumeric() || matches!(ch, '_' | '-')));
                    if after_ok {
                        return true;
                    }
                }
            }
        }
    }
    if lowered.contains("localhost") {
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
            // GAP-2 A1 (G10) W1c: linked config carries no Cloud
            // credentials. The policy gate stays mandatory
            // (fail-closed `NotConfigured` without it); the
            // allowed number, when set, drives pair-code intake
            // and the drain's permitted() gate. Plain
            // `rebuild_transports` still excludes linked (it has
            // no pool/owner/data-root context); the linked state
            // enters via `rebuild_transports_with_linked`.
            let policy = env.get("WHATSAPP_POLICY_CONFIRMED").map(String::as_str) == Some("true");
            if !policy {
                return Err(TransportError::NotConfigured {
                    provider: "whatsapp",
                    missing: vec!["WHATSAPP_POLICY_CONFIRMED".to_string()],
                });
            }
            return Ok(Some(Self {
                access_token: String::new(),
                app_secret: String::new(),
                phone_number_id: String::new(),
                verify_token: String::new(),
                allowed_number: get("WHATSAPP_ALLOWED_NUMBER").unwrap_or_default(),
                mode,
            }));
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

#[derive(Default)]
struct TextCheckpoint {
    digest: Option<String>,
    confirmed: Vec<String>,
}
impl TextCheckpoint {
    fn resume(&self, digest: &str, parts: usize) -> Result<Vec<String>, TransportError> {
        if self.digest.as_deref().is_some_and(|saved| saved != digest)
            || (!self.confirmed.is_empty()
                && (self.digest.is_none() || self.confirmed.len() >= parts))
        {
            return Err(TransportError::PresentationChanged);
        }
        Ok(self.confirmed.clone())
    }
}

#[test]
fn telegram_checkpoint_resumes_only_matching_unfinished_parts() {
    let saved = TextCheckpoint {
        digest: Some("same".into()),
        confirmed: vec!["999:1".into()],
    };
    assert_eq!(saved.resume("same", 2).unwrap(), ["999:1"]);
    assert_eq!(
        saved.resume("changed", 2),
        Err(TransportError::PresentationChanged)
    );
    assert_eq!(
        saved.resume("same", 1),
        Err(TransportError::PresentationChanged)
    );
}

pub struct TelegramTransport {
    checkpoint: Option<TextCheckpoint>,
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
            checkpoint: None,
            callbacks_supported: AtomicBool::new(polling),
            config,
        }
    }

    pub fn with_client(config: TelegramConfig, client: TelegramClient) -> Self {
        let polling = config.mode == TelegramMode::Polling;
        Self {
            client,
            checkpoint: None,
            callbacks_supported: AtomicBool::new(polling),
            config,
        }
    }

    pub(crate) fn for_outbox(mut self, digest: Option<String>, confirmed: Vec<String>) -> Self {
        self.checkpoint = Some(TextCheckpoint { digest, confirmed });
        self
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
        let digest = self.checkpoint.as_ref().map(|_| {
            sha256_hex(
                serde_json::json!([
                    self.config.account_id,
                    chat,
                    message.reply_to_provider_id,
                    message
                        .attachments
                        .iter()
                        .map(|f| (&f.name, &f.mime_type, sha256_hex(&f.bytes)))
                        .collect::<Vec<_>>(),
                    fitted
                ])
                .to_string()
                .as_bytes(),
            )
        });
        let mut sent = match (&self.checkpoint, &digest) {
            (Some(checkpoint), Some(digest)) => checkpoint.resume(digest, fitted.len())?,
            _ => Vec::new(),
        };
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
            for (index, chunk) in fitted.iter().enumerate().skip(sent.len()) {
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
                    .map_err(|error| {
                        if let (Some(digest), TelegramError::Api(api)) = (&digest, &error)
                            && (400..500).contains(&api.status)
                            && !matches!(api.status, 408 | 409 | 499)
                        {
                            return TransportError::TelegramRefused {
                                confirmed: sent.clone(),
                                digest: digest.clone(),
                                retry_after: (api.status == 429 && api.code == Some(429))
                                    .then_some(api.retry_after.unwrap_or(1)),
                            };
                        }
                        classify_telegram_error(&error)
                    })?;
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
        // The caption was withheld from the text pass. Only local rejection
        // or an explicit file refusal reaches this branch, never an unclear post.
        if single_file_caption && !unsent.is_empty() {
            let id = self
                .client
                .send_message(&chat, &fitted[0], self.reply_target(message), None)
                .await
                .map_err(|error| classify_telegram_error(&error))?;
            sent.push(composite_message_id(chat_id, id));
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
// W1a spike outcome (verified against the 0.8.0 sources,
// recorded in `nod_providers::whatsapp::whatsapp_linked`):
// vault-slot Backend FAILED its size gate (~62 required
// methods + fail-closed pending-inbound CAS + atomic AppSync
// commits = too large/stateful for slots), so W1 landed on
// plan fallback (i): crate SqliteStore under `<data_root>/whatsapp`
// (0700 dir, 0600 file) with the `channel_sessions.revision`
// row as wipe/fence. W1b/c + W2 + W3 landed below: Bot spawn
// with ready gate, QR/status state, `ChannelLinkHooks`,
// text/react/presence, inbound queue + normalization, media
// up/download at 50 MiB. Remaining seams (named, not faked):
// supervisor/drain consumption in `channels.rs` (poll loop +
// outbox transport selection) is follow-on wiring; group
// reactions unsupported (groups ignored at intake); per-chat
// `composing` presence has no 0.8.0 facade (subscribe only).
// Fail-closed until ready: ops before the Bot builds return
// `PairingUnavailable`, exactly as the placeholder did.

/// Shared linked-device state: one Bot per owner, created by
/// `linked_whatsapp_state` and shared by the settings hooks
/// and any transport instance (registry below). Construction
/// touches nothing (no DB, no FS, no Bot); `ensure_started`
/// does the revision fence + store open + spawn, once.
pub struct LinkedWhatsAppState {
    pool: PgPool,
    owner_id: String,
    #[allow(dead_code)]
    vault_keys: Option<Arc<crate::vault::CheckedKeyStore>>,
    db_path: PathBuf,
    allowed_number: Option<String>,
    status: Arc<LinkedStatusState>,
    queue: Arc<LinkedInboundQueue>,
    client: tokio::sync::RwLock<Option<Arc<Client>>>,
    handle: tokio::sync::Mutex<Option<BotHandle>>,
    started: AtomicBool,
    /// Own-PN digits, set once on first connected snapshot.
    /// `OnceLock` so `account_id()` can return `&str` soundly;
    /// known limitation: relinking a DIFFERENT number in one
    /// process keeps the first digits until restart (unlink
    /// does not clear it — settings paired_user still reads
    /// the allowed number, so status stays correct).
    account_lock: std::sync::OnceLock<String>,
}

impl LinkedWhatsAppState {
    pub fn new(
        pool: PgPool,
        owner_id: String,
        vault_keys: Option<Arc<crate::vault::CheckedKeyStore>>,
        db_path: PathBuf,
        allowed_number: Option<String>,
    ) -> Self {
        let pairing_id = Uuid::new_v4().to_string();
        Self {
            pool,
            owner_id,
            vault_keys,
            db_path,
            allowed_number,
            status: Arc::new(LinkedStatusState::new(pairing_id)),
            queue: Arc::new(LinkedInboundQueue::new()),
            client: tokio::sync::RwLock::new(None),
            handle: tokio::sync::Mutex::new(None),
            started: AtomicBool::new(false),
            account_lock: std::sync::OnceLock::new(),
        }
    }

    pub fn pairing_id(&self) -> &str {
        self.status.pairing_id()
    }

    pub fn queue(&self) -> &Arc<LinkedInboundQueue> {
        &self.queue
    }

    /// Synchronous snapshot (no Bot start): settings tests and
    /// the account-id cache read through here.
    pub fn snapshot_status(&self) -> ChannelLinkStatus {
        self.status.snapshot()
    }

    fn refresh_account_id(&self) {
        if self.account_lock.get().is_some() {
            return;
        }
        let snapshot = self.status.snapshot();
        if let Some(handle) = snapshot.account_handle.as_deref() {
            let digits = handle.trim_start_matches('+');
            if !digits.is_empty() {
                let _ = self.account_lock.set(digits.to_string());
            }
        }
    }

    pub fn account_id_cached(&self) -> String {
        self.refresh_account_id();
        self.account_lock.get().cloned().unwrap_or_default()
    }

    fn account_static_ref(&self) -> &str {
        self.refresh_account_id();
        self.account_lock.get().map(String::as_str).unwrap_or("")
    }

    /// Revision fence row: insert-if-missing, then read back.
    /// Unlink bumps it; a stale Bot holding the old revision
    /// must not resurrect wiped state (wipe deletes the file,
    /// so a restart after unlink re-pairs from empty).
    async fn ensure_revision(&self) -> Result<Uuid, TransportError> {
        sqlx::query(
            "INSERT INTO channel_sessions(owner_id,revision) VALUES($1,$2) \
             ON CONFLICT(owner_id) DO NOTHING",
        )
        .bind(&self.owner_id)
        .bind(Uuid::new_v4())
        .execute(&self.pool)
        .await
        .map_err(|error| TransportError::Provider(error.to_string()))?;
        let row: Option<(Uuid,)> =
            sqlx::query_as("SELECT revision FROM channel_sessions WHERE owner_id=$1")
                .bind(&self.owner_id)
                .fetch_optional(&self.pool)
                .await
                .map_err(|error| TransportError::Provider(error.to_string()))?;
        row.map(|(revision,)| revision)
            .ok_or_else(|| TransportError::Provider("channel session revision missing".to_string()))
    }

    fn ensure_db_dir(&self) -> Result<(), TransportError> {
        let Some(dir) = self.db_path.parent() else {
            return Ok(());
        };
        std::fs::create_dir_all(dir)
            .map_err(|error| TransportError::Provider(error.to_string()))?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700));
        }
        Ok(())
    }

    fn harden_db_file(&self) {
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(&self.db_path, std::fs::Permissions::from_mode(0o600));
        }
    }

    /// Build+spawn the Bot once (ready gate). Failure resets
    /// the started flag so a later call retries; the status
    /// surface records `failed` either way.
    pub async fn ensure_started(&self) -> Result<(), TransportError> {
        if self.started.swap(true, Ordering::SeqCst) {
            return Ok(());
        }
        let attempt = async {
            self.ensure_revision().await?;
            self.ensure_db_dir()?;
            let pair_phone = self
                .allowed_number
                .clone()
                .filter(|number| !number.is_empty());
            build_and_spawn(
                &self.db_path,
                Arc::clone(&self.status),
                Arc::clone(&self.queue),
                pair_phone,
            )
            .await
            .map_err(TransportError::Provider)
        }
        .await;
        match attempt {
            Ok(handle) => {
                self.harden_db_file();
                let client = handle.client();
                *self.handle.lock().await = Some(handle);
                *self.client.write().await = Some(client);
                Ok(())
            }
            Err(error) => {
                self.started.store(false, Ordering::SeqCst);
                self.status.on_failed(&error.to_string());
                Err(error)
            }
        }
    }

    async fn ready_client(&self) -> Result<Arc<Client>, TransportError> {
        self.ensure_started().await?;
        self.client
            .read()
            .await
            .clone()
            .ok_or(TransportError::PairingUnavailable(
                "linked WhatsApp is not ready (pairing incomplete)",
            ))
    }

    /// Stop the Bot task (cancel pairing / close). Idempotent.
    pub async fn stop_bot(&self) {
        let handle = self.handle.lock().await.take();
        *self.client.write().await = None;
        self.started.store(false, Ordering::SeqCst);
        if let Some(handle) = handle {
            let _ = handle.shutdown().await;
        }
    }

    /// Wipe link state: bump revision, delete any legacy slot
    /// rows, remove the sqlite file (+ WAL sidecars). Caller
    /// races logout first (see `unlink`).
    async fn wipe_link_files(&self) -> Result<(), TransportError> {
        sqlx::query(
            "INSERT INTO channel_sessions(owner_id,revision) VALUES($1,$2) \
             ON CONFLICT(owner_id) DO UPDATE SET revision=EXCLUDED.revision",
        )
        .bind(&self.owner_id)
        .bind(Uuid::new_v4())
        .execute(&self.pool)
        .await
        .map_err(|error| TransportError::Provider(error.to_string()))?;
        sqlx::query("DELETE FROM channel_session_keys WHERE owner_id=$1")
            .bind(&self.owner_id)
            .execute(&self.pool)
            .await
            .map_err(|error| TransportError::Provider(error.to_string()))?;
        for suffix in ["", "-wal", "-shm", "-journal"] {
            let mut path = self.db_path.clone().into_os_string();
            path.push(suffix);
            let _ = std::fs::remove_file(PathBuf::from(path));
        }
        Ok(())
    }

    /// Unlink: 5 s-raced logout, shutdown, wipe. Best-effort
    /// logout per upstream; wipe errors surface to settings.
    pub async fn unlink(&self) -> Result<(), TransportError> {
        if let Some(client) = self.client.read().await.clone() {
            let _ = tokio::time::timeout(Duration::from_secs(5), logout_best_effort(&client)).await;
        }
        self.stop_bot().await;
        self.wipe_link_files().await?;
        self.status
            .on_logged_out("linked WhatsApp account unlinked.");
        Ok(())
    }
}
/// Digits for a sender JID: PN user part, preferring the alt
/// (PN) form when the sender is a LID (`@lid`).
fn linked_sender_digits(sender_jid: &str, sender_alt_jid: Option<&str>) -> String {
    if sender_jid.ends_with("@lid")
        && let Some(alt) = sender_alt_jid
    {
        return jid_user(alt).to_string();
    }
    jid_user(sender_jid).to_string()
}

fn linked_jid_ignored(jid: &str) -> bool {
    jid.ends_with("@g.us")
        || jid.ends_with("@newsletter")
        || jid.ends_with("@broadcast")
        || jid == "status@broadcast"
}

/// Upstream pairing intake shape: `^[A-Za-z0-9_-]{32}$`.
fn is_link_pairing_code(text: &str) -> bool {
    text.len() == 32
        && text
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-')
}

/// Pure inbound mapping (providers event -> normalized update).
/// Ignored JIDs drop `unsupported_type`; own echoes drop
/// `own_echo` except self-chat (sender == own number);
/// a stranger 32-char code with an allowed number configured
/// becomes a `Pairing` request; everything else is a Message
/// (the drain's `permitted()` gate still applies downstream,
/// Cloud parity). Media bytes ride no further than the event:
/// attachments carry metadata; bytes were fetched eagerly by
/// the handler into the event and are dropped here by design
/// (drain-side media prep is follow-on `channels.rs` wiring).
pub fn normalize_linked_event(
    event: &LinkedInboundEvent,
    allowed_number: Option<&str>,
    own_number: Option<&str>,
) -> NormalizedUpdate {
    let account_id = own_number.unwrap_or_default().to_string();
    match event {
        LinkedInboundEvent::Reaction {
            target_message_id,
            chat_jid,
            sender_jid,
            sender_alt_jid,
            emoji,
        } => {
            if linked_jid_ignored(chat_jid) || linked_jid_ignored(sender_jid) {
                return dropped("unsupported_type");
            }
            let sender = linked_sender_digits(sender_jid, sender_alt_jid.as_deref());
            NormalizedUpdate::Reaction(InboundReaction {
                provider: ChannelProvider::Whatsapp,
                account_id,
                sender_id: sender.clone(),
                thread_id: whatsapp_thread_id(&sender),
                provider_message_id: target_message_id.clone(),
                emoji: emoji.clone(),
            })
        }
        LinkedInboundEvent::Message {
            provider_message_id,
            chat_jid,
            sender_jid,
            sender_alt_jid,
            is_from_me,
            sender_name,
            sent_at_secs,
            text,
            caption,
            reply_to_provider_id,
            media,
            ..
        } => {
            if linked_jid_ignored(chat_jid) || linked_jid_ignored(sender_jid) {
                return dropped("unsupported_type");
            }
            let sender = linked_sender_digits(sender_jid, sender_alt_jid.as_deref());
            let self_chat = *is_from_me
                && own_number.is_some_and(|own| !own.is_empty())
                && own_number == Some(sender.as_str());
            if *is_from_me && !self_chat {
                return dropped("own_echo");
            }
            let body = text.clone().unwrap_or_default();
            let trimmed = body.trim();
            if !self_chat
                && allowed_number.is_some_and(|allowed| !allowed.is_empty())
                && allowed_number != Some(sender.as_str())
                && is_link_pairing_code(trimmed)
            {
                return NormalizedUpdate::Pairing(PairingRequest {
                    channel_id: "whatsapp".to_string(),
                    sender_id: sender.clone(),
                    sender_name: sender_name
                        .clone()
                        .filter(|name| !name.is_empty())
                        .unwrap_or_else(|| sender.clone()),
                    sender_username: None,
                    account_id,
                    message_id: provider_message_id.clone(),
                    thread_id: whatsapp_thread_id(&sender),
                    code: trimmed.to_string(),
                });
            }
            let mut attachments = Vec::new();
            if let Some(meta) = media {
                let name = meta
                    .file_name
                    .clone()
                    .unwrap_or_else(|| format!("attachment.{}", meta.kind));
                let mime_type = meta
                    .mimetype
                    .clone()
                    .unwrap_or_else(|| "application/octet-stream".to_string());
                let voice = meta.kind == "audio"
                    && (mime_type.contains("ogg") || mime_type.contains("opus"));
                attachments.push(TransportAttachmentMeta {
                    name,
                    mime_type,
                    size: meta.file_length.map(|len| len as i64).unwrap_or(0),
                    voice,
                    source: None,
                });
            }
            let effective_text = if !body.is_empty() {
                body
            } else {
                caption.clone().unwrap_or_default()
            };
            if effective_text.trim().is_empty() && attachments.is_empty() {
                return dropped("unsupported_type");
            }
            NormalizedUpdate::Message(InboundMessage {
                provider: ChannelProvider::Whatsapp,
                account_id,
                sender_id: sender.clone(),
                thread_id: whatsapp_thread_id(&sender),
                provider_message_id: provider_message_id.clone(),
                reply_to_provider_id: reply_to_provider_id.clone(),
                text: effective_text,
                attachments,
                sent_at_secs: *sent_at_secs,
            })
        }
    }
}

/// JSON form of one queued event for `poll_batch` consumers
/// (supervisor wiring is follow-on; typed mapping is
/// `normalize_linked_event`).
fn linked_event_value(event: &LinkedInboundEvent) -> Value {
    match event {
        LinkedInboundEvent::Message {
            provider_message_id,
            chat_jid,
            sender_jid,
            sender_alt_jid,
            is_from_me,
            is_group,
            sender_name,
            sent_at_secs,
            text,
            caption,
            reply_to_provider_id,
            media,
            media_bytes,
        } => json!({
            "kind": "linked_message",
            "provider_message_id": provider_message_id,
            "chat_jid": chat_jid,
            "sender_jid": sender_jid,
            "sender_alt_jid": sender_alt_jid,
            "is_from_me": is_from_me,
            "is_group": is_group,
            "sender_name": sender_name,
            "sent_at_secs": sent_at_secs,
            "text": text,
            "caption": caption,
            "reply_to_provider_id": reply_to_provider_id,
            "media": media.as_ref().map(|m| json!({
                "kind": m.kind,
                "mimetype": m.mimetype,
                "file_name": m.file_name,
                "file_length": m.file_length,
            })),
            "media_bytes": media_bytes.as_ref().map(|b| b.len()),
        }),
        LinkedInboundEvent::Reaction {
            target_message_id,
            chat_jid,
            sender_jid,
            sender_alt_jid,
            emoji,
        } => json!({
            "kind": "linked_reaction",
            "target_message_id": target_message_id,
            "chat_jid": chat_jid,
            "sender_jid": sender_jid,
            "sender_alt_jid": sender_alt_jid,
            "emoji": emoji,
        }),
    }
}

pub struct LinkedWhatsAppTransport {
    state: Arc<LinkedWhatsAppState>,
}

impl LinkedWhatsAppTransport {
    pub fn new(state: Arc<LinkedWhatsAppState>) -> Self {
        Self { state }
    }

    pub fn state(&self) -> &Arc<LinkedWhatsAppState> {
        &self.state
    }

    fn recipient_of(thread_id: &str) -> Result<String, TransportError> {
        nod_providers::whatsapp::parse_thread_id(thread_id)
            .map(str::to_string)
            .ok_or(TransportError::Unsupported("whatsapp thread id"))
    }

    fn recipient_jid(
        thread_id: &str,
    ) -> Result<nod_providers::whatsapp::whatsapp_linked::Jid, TransportError> {
        let digits = Self::recipient_of(thread_id)?;
        pn_jid(&digits).map_err(|_| TransportError::Unsupported("whatsapp thread id"))
    }
}

#[async_trait]
impl MessagingTransport for LinkedWhatsAppTransport {
    fn channel_id(&self) -> &'static str {
        "whatsapp"
    }

    fn account_id(&self) -> &str {
        // Own-PN digits once connected, empty before pairing
        // (OnceLock-backed; see `LinkedWhatsAppState`).
        self.state.account_static_ref()
    }

    fn supports_attachments(&self) -> bool {
        true
    }

    fn presence_ms(&self) -> u64 {
        4_000
    }

    async fn post(&self, message: &OutboundMessage) -> Result<PostReport, TransportError> {
        if contains_private_link(&message.text_markdown) {
            return Err(TransportError::Refusal(
                "Channel presentation contains a private link.".to_string(),
            ));
        }
        let jid = Self::recipient_jid(&message.thread_id)?;
        let client = self.state.ready_client().await?;
        let formatted = whatsapp_text(&message.text_markdown);
        let chunks = whatsapp_chunks(&formatted);
        let mut sent: Vec<String> = Vec::new();
        let mut unsent: Vec<UnsentFile> = Vec::new();
        let mut placeable: Vec<&OutboundAttachment> = Vec::new();
        for file in &message.attachments {
            if file.size <= 0 || file.size > LINKED_MEDIA_BYTES as i64 {
                unsent.push(UnsentFile {
                    name: file.name.clone(),
                    reason: "The linked WhatsApp media exceeds 50 MiB.".to_string(),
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
            for chunk in chunks.iter() {
                let id = send_text(&client, &jid, chunk).await.map_err(|message| {
                    TransportError::Retryable {
                        retry_after: None,
                        message,
                    }
                })?;
                sent.push(id);
            }
        }
        for (index, file) in placeable.iter().enumerate() {
            let caption = if caption_first && index == 0 {
                Some(chunks[0].clone())
            } else {
                None
            };
            let media_jid = jid.clone();
            let id = upload_and_send_media(
                &client,
                &media_jid,
                file.bytes.clone(),
                &file.mime_type,
                &file.name,
                caption,
            )
            .await
            .map_err(|message| TransportError::Retryable {
                retry_after: None,
                message,
            })?;
            sent.push(id);
        }
        if !unsent.is_empty()
            && let Some(notice) = message
                .attachment_failure_text
                .as_deref()
                .filter(|text| !text.trim().is_empty())
        {
            for chunk in whatsapp_chunks(&whatsapp_text(notice)) {
                let id = send_text(&client, &jid, &chunk).await.map_err(|message| {
                    TransportError::Retryable {
                        retry_after: None,
                        message,
                    }
                })?;
                sent.push(id);
            }
        }
        if sent.is_empty() {
            return Err(TransportError::NotConfirmed(
                "Channel delivery was not confirmed.",
            ));
        }
        self.state.refresh_account_id();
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
        let jid = Self::recipient_jid(thread_id)?;
        let client = self.state.ready_client().await?;
        send_reaction_dm(&client, &jid, provider_message_id, emoji.unwrap_or(""))
            .await
            .map_err(|message| TransportError::Retryable {
                retry_after: None,
                message,
            })?;
        Ok(ReactOutcome::Sent)
    }

    async fn presence(
        &self,
        thread_id: &str,
        _provider_message_id: &str,
    ) -> Result<(), TransportError> {
        let jid = Self::recipient_jid(thread_id)?;
        let client = self.state.ready_client().await?;
        subscribe_presence(&client, &jid)
            .await
            .map_err(|message| TransportError::Retryable {
                retry_after: None,
                message,
            })
    }

    async fn poll_batch(&self, _offset: i64) -> Result<Vec<Value>, TransportError> {
        self.state.ensure_started().await?;
        let events = self.state.queue.drain();
        Ok(events.iter().map(linked_event_value).collect())
    }

    async fn close(&self) -> Result<(), TransportError> {
        self.state.stop_bot().await;
        Ok(())
    }
}
/// `ChannelLinkHooks` over the shared linked state (W1c).
/// `link_status` kicks the Bot start (settings polls it only
/// for enabled linked rows); a failed start still returns the
/// `failed` snapshot rather than erroring the status read.
pub struct LinkedLinkHooks {
    state: Arc<LinkedWhatsAppState>,
}

impl LinkedLinkHooks {
    pub fn new(state: Arc<LinkedWhatsAppState>) -> Self {
        Self { state }
    }

    pub fn state(&self) -> &Arc<LinkedWhatsAppState> {
        &self.state
    }
}

#[async_trait]
impl ChannelLinkHooks for LinkedLinkHooks {
    async fn link_status(&self) -> Result<ChannelLinkStatus, ChannelSettingsError> {
        let _ = self.state.ensure_started().await;
        Ok(self.state.snapshot_status())
    }

    async fn cancel_pairing(
        &self,
        pairing_id: &str,
        restart: bool,
    ) -> Result<bool, ChannelSettingsError> {
        if pairing_id != self.state.pairing_id() {
            return Ok(false);
        }
        self.state.stop_bot().await;
        self.state.status.reset_pairing();
        if restart {
            let _ = self.state.ensure_started().await;
        }
        Ok(true)
    }

    async fn unlink(&self) -> Result<(), ChannelSettingsError> {
        self.state
            .unlink()
            .await
            .map_err(|error| ChannelSettingsError::Internal(error.to_string()))
    }
}

static LINKED_STATES: OnceLock<std::sync::Mutex<HashMap<String, Arc<LinkedWhatsAppState>>>> =
    OnceLock::new();

/// One shared state per owner: settings hooks (composition)
/// and transports (rebuilds, future drain) must observe the
/// same Bot, QR surface, and queue. First construction wins
/// (pool/keys/data-root are process-static in practice);
/// `allowed_number` refreshes from the latest caller only
/// while still unset at construction time — changing the
/// allowed number needs a restart, documented.
pub fn linked_whatsapp_state(
    pool: PgPool,
    owner_id: String,
    vault_keys: Option<Arc<crate::vault::CheckedKeyStore>>,
    data_root: PathBuf,
    allowed_number: Option<String>,
) -> Arc<LinkedWhatsAppState> {
    let registry = LINKED_STATES.get_or_init(|| std::sync::Mutex::new(HashMap::new()));
    let mut states = registry.lock().unwrap_or_else(|p| p.into_inner());
    if let Some(existing) = states.get(&owner_id) {
        return Arc::clone(existing);
    }
    let state = Arc::new(LinkedWhatsAppState::new(
        pool,
        owner_id.clone(),
        vault_keys,
        data_root.join("whatsapp").join("linked.db"),
        allowed_number,
    ));
    states.insert(owner_id, Arc::clone(&state));
    state
}

/// Composition wiring (W1c): hooks exist only when a vault
/// key store is configured; otherwise settings stay
/// fail-closed (`PairingUnavailable`) exactly as before.
pub fn whatsapp_link_hooks(
    pool: PgPool,
    owner_id: String,
    vault_keys: Option<Arc<crate::vault::CheckedKeyStore>>,
    data_root: PathBuf,
) -> Option<Arc<dyn ChannelLinkHooks>> {
    let keys = vault_keys?;
    let state = linked_whatsapp_state(pool, owner_id, Some(keys), data_root, None);
    Some(Arc::new(LinkedLinkHooks::new(state)))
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
    rebuild_transports_with_linked(env, None)
}

/// Rebuild with the shared linked state when present.
/// Linked config without a state (no vault key / no pool
/// context) stays absent — Cloud is never shadowed by a
/// dead linked transport. The state also carries the
/// allowed number for pair-code intake once wired by the
/// supervisor follow-on in `channels.rs`.
pub fn rebuild_transports_with_linked(
    env: &BTreeMap<String, String>,
    linked: Option<Arc<LinkedWhatsAppState>>,
) -> Result<Vec<Arc<dyn MessagingTransport>>, TransportError> {
    let mut transports: Vec<Arc<dyn MessagingTransport>> = Vec::new();
    if let Some(config) = TelegramConfig::from_environment(env)? {
        transports.push(Arc::new(TelegramTransport::new(config)));
    }
    if let Some(config) = WhatsAppConfig::from_environment(env)? {
        match config.mode {
            WhatsAppMode::Cloud => {
                transports.push(Arc::new(WhatsAppCloudTransport::new(config)));
            }
            WhatsAppMode::Linked => {
                if let Some(state) = linked {
                    transports.push(Arc::new(LinkedWhatsAppTransport::new(state)));
                }
            }
        }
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

    #[tokio::test]
    async fn telegram_refusal_restarts_at_only_the_unconfirmed_part() {
        use axum::{Json, Router, http::StatusCode, routing::post};
        let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
        let capture = requests.clone();
        let app = Router::new().fallback(post(move |Json(body): Json<Value>| async move {
            let mut calls = capture.lock().unwrap();
            calls.push(body["text"].clone());
            if calls.len() == 2 {
                (
                    StatusCode::TOO_MANY_REQUESTS,
                    Json(json!({"ok":false,"error_code":429,"parameters":{"retry_after":60}})),
                )
            } else {
                (
                    StatusCode::OK,
                    Json(json!({"ok":true,"result":{"message_id":calls.len()}})),
                )
            }
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let make = || {
            TelegramTransport::with_client(
                telegram_config(TelegramMode::Polling),
                TelegramClient::with_api_url("synthetic".into(), format!("http://{address}")),
            )
        };
        let message = OutboundMessage::text_only(
            "telegram:999",
            format!("{}{}", "a".repeat(3500), "b".repeat(1300)),
        );
        let failure = make()
            .for_outbox(None, vec![])
            .post(&message)
            .await
            .unwrap_err();
        let TransportError::TelegramRefused {
            confirmed,
            digest,
            retry_after,
        } = failure
        else {
            panic!("expected explicit refusal")
        };
        assert_eq!(confirmed, ["999:1"]);
        assert_eq!(retry_after, Some(60));
        let restarted = make().for_outbox(Some(digest), confirmed);
        assert_eq!(
            restarted
                .post(&OutboundMessage::text_only("telegram:999", "changed"))
                .await
                .unwrap_err(),
            TransportError::PresentationChanged
        );
        let report = restarted.post(&message).await.unwrap();
        server.abort();
        assert_eq!(report.provider_message_ids, ["999:1", "999:3"]);
        let calls = requests.lock().unwrap();
        assert_eq!(calls.len(), 3);
        assert_ne!(calls[0], calls[1]);
        assert_eq!(calls[1], calls[2]);
    }

    #[tokio::test]
    async fn telegram_preserves_caption_when_attachment_cannot_be_sent() {
        use axum::{Json, Router, http::StatusCode, routing::post};
        let texts = Arc::new(std::sync::Mutex::new(Vec::new()));
        let capture = texts.clone();
        let app = Router::new()
            .route(
                "/{bot}/sendMessage",
                post(move |Json(body): Json<Value>| async move {
                    let mut sent = capture.lock().unwrap();
                    sent.push(body["text"].clone());
                    Json(json!({"ok":true,"result":{"message_id":sent.len()}}))
                }),
            )
            .fallback(post(async || {
                (
                    StatusCode::BAD_REQUEST,
                    Json(json!({"ok":false,"error_code":400,"description":"File refused"})),
                )
            }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = TelegramClient::with_api_url(
            "synthetic".into(),
            format!("http://{}", listener.local_addr().unwrap()),
        );
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let transport =
            TelegramTransport::with_client(telegram_config(TelegramMode::Polling), client)
                .for_outbox(None, vec![]);
        for size in [TELEGRAM_FILE_BYTES as i64 + 1, 3] {
            let mut message = OutboundMessage::text_only("telegram:999", "Report ready");
            message.attachment_failure_text = Some("Open in Nod".into());
            message.attachments.push(OutboundAttachment {
                name: "report.csv".into(),
                mime_type: "text/csv".into(),
                size,
                bytes: b"a,b".to_vec(),
            });
            let report = transport.post(&message).await.unwrap();
            assert_eq!(report.unsent.len(), 1);
        }
        server.abort();
        assert_eq!(
            *texts.lock().unwrap(),
            ["Report ready", "Open in Nod", "Report ready", "Open in Nod"]
        );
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
        // 09543717: relative paths containing page names as later
        // segments are ordinary text, not private links.
        assert!(!contains_private_link(
            "Clear the app/browser cache and open exports/payments/march.csv."
        ));
        assert!(contains_private_link("open /browser to see"));
        assert!(!contains_private_link("open /browser2 settings"));
        assert!(contains_private_link("see /trust?add=login"));
        assert!(contains_private_link("/vault"));
        // Absolute URLs: markers at the first path segment are
        // private regardless of the host; later segments are not.
        assert!(contains_private_link(
            "open https://my-nod.example.com/vault"
        ));
        assert!(contains_private_link(
            "open https://my-nod.example.com/api/artifacts/abc"
        ));
        assert!(contains_private_link(
            "[x](https://my-nod.example.com/trust)"
        ));
        assert!(!contains_private_link(
            "see https://example.com/app/browser"
        ));
        assert!(!contains_private_link(
            "see https://example.com/exports/payments/march.csv"
        ));
        assert!(!contains_private_link("see https://example.com/browser2"));
        // Loopback inside markdown link syntax is still loopback.
        assert!(contains_private_link("[x](http://127.0.0.1:4319/vault)"));
        assert!(contains_private_link(
            "open https://user@127.0.0.1:8080/docs"
        ));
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

    fn lazy_pool() -> PgPool {
        sqlx::postgres::PgPoolOptions::new()
            .acquire_timeout(Duration::from_millis(100))
            .connect_lazy("postgres://nod:nod@127.0.0.1:1/nod")
            .expect("lazy pool parses")
    }

    fn linked_test_state(owner: &str) -> Arc<LinkedWhatsAppState> {
        Arc::new(LinkedWhatsAppState::new(
            lazy_pool(),
            owner.to_string(),
            None,
            PathBuf::from("/tmp/nod-linked-test")
                .join(owner)
                .join("linked.db"),
            Some("4915112345678".to_string()),
        ))
    }

    #[tokio::test]
    async fn linked_transport_fails_closed_until_ready() {
        // No DB reachable: ensure_started fails at the revision
        // fence, every op errors (never a fabricated success),
        // and no Bot is spawned against the network in tests.
        let transport = LinkedWhatsAppTransport::new(linked_test_state("owner-ready"));
        assert_eq!(transport.channel_id(), "whatsapp");
        assert_eq!(transport.presence_ms(), 4_000);
        assert_eq!(transport.account_id(), "");
        tokio::time::timeout(Duration::from_secs(3), async {
            let posted = transport
                .post(&OutboundMessage::text_only("whatsapp:49151", "hi"))
                .await;
            assert!(posted.is_err());
            let reacted = transport
                .react("whatsapp:49151", "wamid.1", Some("👍"))
                .await;
            assert!(reacted.is_err());
            let present = transport.presence("whatsapp:49151", "wamid.1").await;
            assert!(present.is_err());
        })
        .await
        .expect("unreachable test database must fail promptly");
    }

    #[tokio::test]
    async fn linked_config_policy_gate_and_rebuild_with_state() {
        let linked = env(&[
            ("WHATSAPP_ENABLED", "true"),
            ("WHATSAPP_MODE", "linked"),
            ("WHATSAPP_POLICY_CONFIRMED", "true"),
            ("WHATSAPP_ALLOWED_NUMBER", "4915112345678"),
        ]);
        let config = WhatsAppConfig::from_environment(&linked)
            .unwrap()
            .expect("linked config with policy");
        assert_eq!(config.mode, WhatsAppMode::Linked);
        assert_eq!(config.allowed_number, "4915112345678");
        let unconfirmed = env(&[("WHATSAPP_ENABLED", "true"), ("WHATSAPP_MODE", "linked")]);
        assert!(matches!(
            WhatsAppConfig::from_environment(&unconfirmed),
            Err(TransportError::NotConfigured { .. })
        ));
        // Plain rebuild still excludes linked (no state ctx).
        assert!(rebuild_transports(&linked).unwrap().is_empty());
        assert!(
            rebuild_transports_with_linked(&linked, None)
                .unwrap()
                .is_empty()
        );
        let state = linked_test_state("owner-rebuild");
        let transports = rebuild_transports_with_linked(&linked, Some(state)).unwrap();
        assert_eq!(transports.len(), 1);
        assert_eq!(transports[0].channel_id(), "whatsapp");
        assert_eq!(transports[0].account_id(), "");
    }

    fn linked_message_event(text: &str, sender: &str) -> LinkedInboundEvent {
        LinkedInboundEvent::Message {
            provider_message_id: "wamid.9".to_string(),
            chat_jid: sender.to_string(),
            sender_jid: sender.to_string(),
            sender_alt_jid: None,
            is_from_me: false,
            is_group: false,
            sender_name: Some("Ada".to_string()),
            sent_at_secs: 1700000000,
            text: Some(text.to_string()),
            caption: None,
            reply_to_provider_id: None,
            media: None,
            media_bytes: None,
        }
    }

    #[test]
    fn linked_normalization_allowed_pairing_ignored_echo_reaction() {
        let allowed = Some("4915112345678");
        let own = Some("4915000000001");
        let msg = normalize_linked_event(
            &linked_message_event("hello linked", "4915112345678@s.whatsapp.net"),
            allowed,
            own,
        );
        let NormalizedUpdate::Message(inbound) = msg else {
            panic!("expected message, got {msg:?}");
        };
        assert_eq!(inbound.sender_id, "4915112345678");
        assert_eq!(inbound.thread_id, "whatsapp:4915112345678");
        assert_eq!(inbound.account_id, "4915000000001");
        assert_eq!(inbound.text, "hello linked");

        let code = "Abc123_-Abc123_-Abc123_-Abc12345";
        assert_eq!(code.len(), 32);
        let pairing = normalize_linked_event(
            &linked_message_event(code, "4915999999999@s.whatsapp.net"),
            allowed,
            own,
        );
        let NormalizedUpdate::Pairing(request) = pairing else {
            panic!("expected pairing, got {pairing:?}");
        };
        assert_eq!(request.channel_id, "whatsapp");
        assert_eq!(request.sender_id, "4915999999999");
        assert_eq!(request.code, code);

        let group =
            normalize_linked_event(&linked_message_event("hi", "12345-6789@g.us"), allowed, own);
        assert_eq!(group, dropped("unsupported_type"));
        let newsletter = normalize_linked_event(
            &linked_message_event("hi", "120207@example@newsletter"),
            allowed,
            own,
        );
        assert_eq!(newsletter, dropped("unsupported_type"));

        let mut echo = linked_message_event("mine", "4915112345678@s.whatsapp.net");
        if let LinkedInboundEvent::Message { is_from_me, .. } = &mut echo {
            *is_from_me = true;
        }
        assert_eq!(
            normalize_linked_event(&echo, allowed, own),
            dropped("own_echo")
        );
        let mut self_chat = linked_message_event("note to self", "4915000000001@s.whatsapp.net");
        if let LinkedInboundEvent::Message { is_from_me, .. } = &mut self_chat {
            *is_from_me = true;
        }
        assert!(matches!(
            normalize_linked_event(&self_chat, allowed, own),
            NormalizedUpdate::Message(_)
        ));

        let reaction = LinkedInboundEvent::Reaction {
            target_message_id: "wamid.1".to_string(),
            chat_jid: "4915112345678@s.whatsapp.net".to_string(),
            sender_jid: "999888777@lid".to_string(),
            sender_alt_jid: Some("4915112345678@s.whatsapp.net".to_string()),
            emoji: Some("👍".to_string()),
        };
        let NormalizedUpdate::Reaction(inbound_reaction) =
            normalize_linked_event(&reaction, allowed, own)
        else {
            panic!("expected reaction");
        };
        assert_eq!(inbound_reaction.sender_id, "4915112345678");
        assert_eq!(inbound_reaction.provider_message_id, "wamid.1");
    }

    #[tokio::test]
    async fn linked_hooks_cancel_unknown_pairing_is_false() {
        let hooks = LinkedLinkHooks::new(linked_test_state("owner-hooks"));
        assert!(!hooks.cancel_pairing("bogus-id", true).await.unwrap());
        let snapshot = hooks.state().snapshot_status();
        assert_eq!(snapshot.state, "connecting");
        assert_eq!(
            snapshot.pairing_id.as_deref(),
            Some(hooks.state().pairing_id())
        );
    }
}
