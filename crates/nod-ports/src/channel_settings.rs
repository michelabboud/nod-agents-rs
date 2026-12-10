//! Channel setup port (port of upstream
//! `src/ports/channel-settings.ts` plus the shared contract
//! types it references: `ChannelProvider`,
//! `ChannelSetupSummary`, `ChannelLinkStatus`).

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::Value;

fn utf16_len(value: &str) -> usize {
    value.chars().map(char::len_utf16).sum()
}

/// `telegramUserId`: `/^[1-9]\d{0,15}$/`
pub fn valid_telegram_user_id(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 16
        && value.as_bytes()[0] != b'0'
        && value.bytes().all(|byte| byte.is_ascii_digit())
}

/// `telegramSecret`: `/^[A-Za-z0-9_-]{16,256}$/`
pub fn valid_telegram_secret(value: &str) -> bool {
    (16..=256).contains(&utf16_len(value))
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-')
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ChannelProvider {
    Telegram,
    Whatsapp,
}

impl ChannelProvider {
    pub fn as_str(self) -> &'static str {
        match self {
            ChannelProvider::Telegram => "telegram",
            ChannelProvider::Whatsapp => "whatsapp",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "telegram" => Some(ChannelProvider::Telegram),
            "whatsapp" => Some(ChannelProvider::Whatsapp),
            _ => None,
        }
    }

    pub fn env_prefix(self) -> &'static str {
        match self {
            ChannelProvider::Telegram => "TELEGRAM",
            ChannelProvider::Whatsapp => "WHATSAPP",
        }
    }

    pub const ALL: [ChannelProvider; 2] = [ChannelProvider::Telegram, ChannelProvider::Whatsapp];
}

pub const LINK_STATES: [&str; 7] = [
    "connecting",
    "awaiting_scan",
    "connected",
    "disconnected",
    "logged_out",
    "expired",
    "failed",
];

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ChannelLinkStatus {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pairing_id: Option<String>,
    pub state: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub qr: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none", rename = "expiresAt")]
    pub expires_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rescan: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none", rename = "linkedAt")]
    pub linked_at: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        rename = "accountHandle"
    )]
    pub account_handle: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        rename = "accountName"
    )]
    pub account_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

impl ChannelLinkStatus {
    pub fn parse(value: &Value) -> Option<Self> {
        let status: ChannelLinkStatus = serde_json::from_value(value.clone()).ok()?;
        LINK_STATES
            .contains(&status.state.as_str())
            .then_some(status)
    }

    pub fn to_value(&self) -> Value {
        serde_json::to_value(self).unwrap_or(Value::Null)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SetupFailureReason {
    InvalidInput,
    VerificationFailed,
    ExistingWebhook,
    WebhookFailed,
    ActivationPending,
    ServerManaged,
    PairingUnavailable,
}

impl SetupFailureReason {
    pub fn as_str(self) -> &'static str {
        match self {
            SetupFailureReason::InvalidInput => "invalid_input",
            SetupFailureReason::VerificationFailed => "verification_failed",
            SetupFailureReason::ExistingWebhook => "existing_webhook",
            SetupFailureReason::WebhookFailed => "webhook_failed",
            SetupFailureReason::ActivationPending => "activation_pending",
            SetupFailureReason::ServerManaged => "server_managed",
            SetupFailureReason::PairingUnavailable => "pairing_unavailable",
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct ChannelSetupFailure {
    pub reason: SetupFailureReason,
    pub details: Option<String>,
}

impl ChannelSetupFailure {
    pub fn new(reason: SetupFailureReason) -> Self {
        Self {
            reason,
            details: None,
        }
    }

    pub fn with_details(reason: SetupFailureReason, details: String) -> Self {
        Self {
            reason,
            details: Some(details),
        }
    }
}

impl std::fmt::Display for ChannelSetupFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.reason.as_str())
    }
}

impl std::error::Error for ChannelSetupFailure {}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ChannelSetupSummary {
    pub provider: ChannelProvider,
    pub enabled: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub managed: Option<bool>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        rename = "accountName"
    )]
    pub account_name: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        rename = "accountHandle"
    )]
    pub account_handle: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        rename = "connectionState"
    )]
    pub connection_state: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        rename = "webhookStatus"
    )]
    pub webhook_status: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        rename = "webhookUrl"
    )]
    pub webhook_url: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        rename = "pairedUser"
    )]
    pub paired_user: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        rename = "pairedUsername"
    )]
    pub paired_username: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        rename = "allowedUserId"
    )]
    pub allowed_user_id: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        rename = "pairingExpiresAt"
    )]
    pub pairing_expires_at: Option<String>,
}

fn bounded(value: Option<&String>, min_units: usize, max_units: usize) -> bool {
    value.is_none_or(|text| {
        let units = utf16_len(text);
        units >= min_units && units <= max_units
    })
}

impl ChannelSetupSummary {
    pub fn new(provider: ChannelProvider, enabled: bool) -> Self {
        Self {
            provider,
            enabled,
            managed: None,
            account_name: None,
            account_handle: None,
            mode: None,
            connection_state: None,
            webhook_status: None,
            webhook_url: None,
            paired_user: None,
            paired_username: None,
            allowed_user_id: None,
            pairing_expires_at: None,
        }
    }

    /// `summarySchema.parse` equivalent: unknown keys are
    /// stripped by serde; field constraints follow the schema.
    /// (`webhookUrl` checks length only — URL validity is
    /// enforced when the value is produced by the verifier.)
    pub fn parse(value: &Value) -> Option<Self> {
        let summary: ChannelSetupSummary = serde_json::from_value(value.clone()).ok()?;
        if !bounded(summary.account_name.as_ref(), 0, 200)
            || !bounded(summary.account_handle.as_ref(), 0, 200)
            || !bounded(summary.webhook_url.as_ref(), 0, 2048)
            || !bounded(summary.paired_user.as_ref(), 1, 200)
        {
            return None;
        }
        if let Some(mode) = &summary.mode
            && !matches!(mode.as_str(), "polling" | "webhook" | "linked")
        {
            return None;
        }
        if let Some(state) = &summary.connection_state
            && !LINK_STATES.contains(&state.as_str())
        {
            return None;
        }
        if let Some(status) = &summary.webhook_status
            && !matches!(
                status.as_str(),
                "registered" | "manual_setup" | "registration_pending"
            )
        {
            return None;
        }
        if let Some(username) = &summary.paired_username
            && !((1..=64).contains(&username.chars().count())
                && username
                    .chars()
                    .all(|ch| ch.is_ascii_alphanumeric() || ch == '_'))
        {
            return None;
        }
        if let Some(user_id) = &summary.allowed_user_id
            && !valid_telegram_user_id(user_id)
        {
            return None;
        }
        if let Some(expires) = &summary.pairing_expires_at
            && !(expires.len() >= 10 && expires.contains('T'))
        {
            return None;
        }
        Some(summary)
    }

    pub fn to_value(&self) -> Value {
        serde_json::to_value(self).unwrap_or(Value::Null)
    }
}

#[derive(Debug, Clone)]
pub struct ChannelSetupConfiguration {
    pub environment: BTreeMap<String, String>,
    pub summary: ChannelSetupSummary,
}

/// Setup verification port (upstream `ChannelSetupVerifier`).
/// `register`/`unregister` are optional upstream; the defaults
/// model their absence.
#[async_trait::async_trait]
pub trait ChannelSetupVerifier: Send + Sync {
    fn supports_register(&self) -> bool {
        false
    }

    async fn verify(
        &self,
        provider: ChannelProvider,
        input: &Value,
    ) -> Result<ChannelSetupConfiguration, ChannelSetupFailure>;

    async fn register(
        &self,
        _provider: ChannelProvider,
        _configuration: &ChannelSetupConfiguration,
    ) -> Result<(), ChannelSetupFailure> {
        Err(ChannelSetupFailure::new(SetupFailureReason::InvalidInput))
    }

    async fn unregister(
        &self,
        _provider: ChannelProvider,
        _environment: &BTreeMap<String, String>,
    ) -> Result<(), ChannelSetupFailure> {
        Ok(())
    }
}
