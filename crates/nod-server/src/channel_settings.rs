//! Channel settings service (port of upstream
//! `src/server/channel-settings.ts`): vault-sealed channel
//! configuration storage, managed-environment summaries,
//! pairing-code issuance and redemption, and webhook
//! registration recovery.
//!
//! The `apply` hook rebuilds the live channel transport set
//! from the full environment after every settings change
//! (Phase 4 Slice 6 `RebuildingApplyHook`); concrete
//! transports consuming the applied environment landed with
//! Slice 7.
//! Connection observations emitted on `status()` upstream feed
//! analytics; that hook is not wired yet.

use std::collections::{BTreeMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};

use axum::body::Bytes;
use axum::extract::State;
use axum::http::HeaderValue;
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post, put};
use axum::{Json, Router};
use nod_ports::{
    ChannelLinkStatus, ChannelProvider, ChannelSetupConfiguration, ChannelSetupFailure,
    ChannelSetupSummary, ChannelSetupVerifier, SetupFailureReason, valid_telegram_user_id,
};
use serde_json::{Value, json};
use sqlx::PgPool;

fn utf16_len(value: &str) -> usize {
    value.chars().map(char::len_utf16).sum()
}

const PAIRING_LIFETIME_MS: i64 = 15 * 60 * 1000;
const LINKED_MODES: [&str; 3] = ["linked", "bot", "self-chat"];

#[derive(Debug)]
pub enum ChannelSettingsError {
    Setup(ChannelSetupFailure),
    /// Zod-equivalent validation failures (400 with the generic
    /// settings message, as upstream's scope error handler does).
    Validation(String),
    Internal(String),
}

impl std::fmt::Display for ChannelSettingsError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ChannelSettingsError::Setup(failure) => write!(f, "{failure}"),
            ChannelSettingsError::Validation(message) | ChannelSettingsError::Internal(message) => {
                write!(f, "{message}")
            }
        }
    }
}

impl std::error::Error for ChannelSettingsError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            ChannelSettingsError::Setup(failure) => Some(failure),
            _ => None,
        }
    }
}

pub type ChannelResult<T> = Result<T, ChannelSettingsError>;

fn internal(message: &str) -> ChannelSettingsError {
    ChannelSettingsError::Internal(message.to_string())
}

impl From<ChannelSetupFailure> for ChannelSettingsError {
    fn from(failure: ChannelSetupFailure) -> Self {
        ChannelSettingsError::Setup(failure)
    }
}

impl From<sqlx::Error> for ChannelSettingsError {
    fn from(error: sqlx::Error) -> Self {
        ChannelSettingsError::Internal(error.to_string())
    }
}

/// Rebuilds live channel transports after settings change
/// (upstream `apply`).
#[async_trait::async_trait]
pub trait ChannelApplyHook: Send + Sync {
    async fn apply(
        &self,
        environment: BTreeMap<String, String>,
    ) -> Result<(), ChannelSettingsError>;
}

/// Rebuilding hook (Phase 4 Slice 6): each `apply` atomically
/// replaces the applied-environment snapshot and bumps the
/// revision, so every settings write (and the startup recovery
/// re-apply) is observable by the transport layer. Concrete
/// transports read `environment()` from Slice 7.
pub struct RebuildingApplyHook {
    environment: RwLock<BTreeMap<String, String>>,
    revision: AtomicU64,
}

impl RebuildingApplyHook {
    pub fn new() -> Self {
        Self {
            environment: RwLock::new(BTreeMap::new()),
            revision: AtomicU64::new(0),
        }
    }

    /// The environment from the most recent `apply`.
    pub fn environment(&self) -> BTreeMap<String, String> {
        self.environment
            .read()
            .map(|snapshot| snapshot.clone())
            .unwrap_or_default()
    }

    /// How many times the applied environment has been rebuilt.
    pub fn revision(&self) -> u64 {
        self.revision.load(Ordering::SeqCst)
    }
}

impl Default for RebuildingApplyHook {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait::async_trait]
impl ChannelApplyHook for RebuildingApplyHook {
    async fn apply(
        &self,
        environment: BTreeMap<String, String>,
    ) -> Result<(), ChannelSettingsError> {
        {
            let mut snapshot = self.environment.write().map_err(|_| {
                ChannelSettingsError::Internal("apply hook lock poisoned".to_string())
            })?;
            *snapshot = environment;
        }
        self.revision.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

/// Linked-WhatsApp sidecar hooks (status, pairing cancel,
/// unlink), wired when the transport lands.
#[async_trait::async_trait]
pub trait ChannelLinkHooks: Send + Sync {
    async fn link_status(&self) -> Result<ChannelLinkStatus, ChannelSettingsError>;
    async fn cancel_pairing(
        &self,
        pairing_id: &str,
        restart: bool,
    ) -> Result<bool, ChannelSettingsError>;
    async fn unlink(&self) -> Result<(), ChannelSettingsError>;
}

fn channel_fields(provider: ChannelProvider) -> &'static [&'static str] {
    match provider {
        ChannelProvider::Telegram => &[
            "TELEGRAM_ENABLED",
            "TELEGRAM_BOT_TOKEN",
            "TELEGRAM_ALLOWED_USER_ID",
            "TELEGRAM_WEBHOOK_SECRET_TOKEN",
            "TELEGRAM_MODE",
            "TELEGRAM_PAIRING_CODE_HASH",
            "TELEGRAM_PAIRING_EXPIRES_AT",
            "TELEGRAM_PAIRING_CANDIDATE",
        ],
        ChannelProvider::Whatsapp => &[
            "WHATSAPP_ENABLED",
            "WHATSAPP_MODE",
            "WHATSAPP_POLICY_CONFIRMED",
            "WHATSAPP_ACCESS_TOKEN",
            "WHATSAPP_APP_SECRET",
            "WHATSAPP_PHONE_NUMBER_ID",
            "WHATSAPP_ALLOWED_NUMBER",
            "WHATSAPP_ALLOWED_LID",
            "WHATSAPP_VERIFY_TOKEN",
            "WHATSAPP_PAIRING_CODE_HASH",
            "WHATSAPP_PAIRING_EXPIRES_AT",
        ],
    }
}

fn digits_range(value: &str, min: usize, max: usize) -> bool {
    (min..=max).contains(&value.len()) && value.bytes().all(|byte| byte.is_ascii_digit())
}

fn random_secret() -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut bytes = [0u8; 32];
    getrandom::fill(&mut bytes).expect("operating system randomness");
    let mut out = String::new();
    for chunk in bytes.chunks(3) {
        let b = [
            chunk[0],
            *chunk.get(1).unwrap_or(&0),
            *chunk.get(2).unwrap_or(&0),
        ];
        out.push(ALPHABET[(b[0] >> 2) as usize] as char);
        out.push(ALPHABET[(((b[0] & 0x03) << 4) | (b[1] >> 4)) as usize] as char);
        if chunk.len() > 1 {
            out.push(ALPHABET[(((b[1] & 0x0f) << 2) | (b[2] >> 6)) as usize] as char);
        }
        if chunk.len() > 2 {
            out.push(ALPHABET[(b[2] & 0x3f) as usize] as char);
        }
    }
    out
}

/// Port of `managedChannelEnvironment`: server-environment
/// channel configuration, validated and defaulted.
pub fn managed_channel_environment(
    get: &dyn Fn(&str) -> Option<String>,
) -> Result<BTreeMap<ChannelProvider, BTreeMap<String, String>>, String> {
    let mut managed: BTreeMap<ChannelProvider, BTreeMap<String, String>> = BTreeMap::new();
    for provider in ChannelProvider::ALL {
        let prefix = provider.env_prefix();
        let mut values: BTreeMap<String, String> = BTreeMap::new();
        for name in channel_fields(provider) {
            if name.contains("_PAIRING_") || *name == "WHATSAPP_ALLOWED_LID" {
                continue;
            }
            if let Some(value) = get(name)
                && !value.is_empty()
            {
                values.insert((*name).to_string(), value);
            }
        }
        if values.is_empty() {
            continue;
        }
        let enabled_key = format!("{prefix}_ENABLED");
        let policy_key = "WHATSAPP_POLICY_CONFIRMED";
        let boolean_keys: Vec<String> = if provider == ChannelProvider::Whatsapp {
            vec![enabled_key.clone(), policy_key.to_string()]
        } else {
            vec![enabled_key.clone()]
        };
        for key in boolean_keys {
            if let Some(value) = values.get(&key)
                && !matches!(value.as_str(), "true" | "false")
            {
                return Err(format!("{key} must be true, false or empty."));
            }
        }
        values
            .entry(enabled_key.clone())
            .or_insert_with(|| "true".to_string());
        let mode_key = format!("{prefix}_MODE");
        values
            .entry(mode_key.clone())
            .or_insert_with(|| match provider {
                ChannelProvider::Telegram => "polling".to_string(),
                ChannelProvider::Whatsapp => "cloud".to_string(),
            });
        let mode = values.get(&mode_key).cloned().unwrap_or_default();
        let mode_ok = match provider {
            ChannelProvider::Telegram => matches!(mode.as_str(), "polling" | "webhook"),
            ChannelProvider::Whatsapp => mode == "cloud" || LINKED_MODES.contains(&mode.as_str()),
        };
        if !mode_ok {
            return Err(format!("Invalid {mode_key}."));
        }
        if provider == ChannelProvider::Whatsapp
            && values.get(&enabled_key).map(String::as_str) == Some("true")
            && mode != "cloud"
        {
            if values.get(policy_key).map(String::as_str) != Some("true") {
                return Err(
                    "Set WHATSAPP_POLICY_CONFIRMED=true before enabling linked WhatsApp."
                        .to_string(),
                );
            }
            if let Some(number) = values.get("WHATSAPP_ALLOWED_NUMBER")
                && !digits_range(number, 7, 15)
            {
                return Err("WHATSAPP_ALLOWED_NUMBER must contain 7 to 15 digits.".to_string());
            }
            if let Some(lid) = values.get("WHATSAPP_ALLOWED_LID")
                && !valid_lid(lid)
            {
                return Err("WHATSAPP_ALLOWED_LID must be a WhatsApp private ID.".to_string());
            }
        }
        if provider == ChannelProvider::Telegram && mode == "polling" {
            values
                .entry("TELEGRAM_WEBHOOK_SECRET_TOKEN".to_string())
                .or_insert_with(random_secret);
        }
        managed.insert(provider, values);
    }
    Ok(managed)
}

fn valid_lid(value: &str) -> bool {
    value
        .strip_suffix("@lid")
        .is_some_and(|digits| digits_range(digits, 1, 32))
}

/// Whether the managed (server-environment) configuration is
/// complete enough for the transport to run (upstream
/// `managedConfigurationReady`).
pub fn managed_configuration_ready(
    provider: ChannelProvider,
    values: &BTreeMap<String, String>,
) -> bool {
    let get = |key: &str| values.get(key).map(String::as_str).unwrap_or("");
    match provider {
        ChannelProvider::Telegram => {
            getrandom_token_ok(get("TELEGRAM_BOT_TOKEN"))
                && nod_ports::valid_telegram_secret(get("TELEGRAM_WEBHOOK_SECRET_TOKEN"))
        }
        ChannelProvider::Whatsapp => {
            if get("WHATSAPP_POLICY_CONFIRMED") != "true" {
                return false;
            }
            let mode = get("WHATSAPP_MODE");
            if LINKED_MODES.contains(&mode) {
                return true;
            }
            mode == "cloud"
                && [
                    "WHATSAPP_ACCESS_TOKEN",
                    "WHATSAPP_APP_SECRET",
                    "WHATSAPP_PHONE_NUMBER_ID",
                    "WHATSAPP_ALLOWED_NUMBER",
                    "WHATSAPP_VERIFY_TOKEN",
                ]
                .iter()
                .all(|key| !get(key).is_empty())
                && digits_range(get("WHATSAPP_PHONE_NUMBER_ID"), 1, usize::MAX)
                && digits_range(get("WHATSAPP_ALLOWED_NUMBER"), 7, 15)
        }
    }
}

fn getrandom_token_ok(token: &str) -> bool {
    let Some((digits, rest)) = token.split_once(':') else {
        return false;
    };
    !digits.is_empty()
        && digits.bytes().all(|byte| byte.is_ascii_digit())
        && !rest.is_empty()
        && rest
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-')
}

#[derive(Debug, Clone)]
struct SettingsRow {
    provider: String,
    enabled: bool,
    ciphertext: Option<String>,
    summary: Value,
}

fn row_provider(row: &SettingsRow) -> ChannelResult<ChannelProvider> {
    ChannelProvider::parse(&row.provider)
        .ok_or_else(|| ChannelSettingsError::Validation("invalid channel provider".to_string()))
}

pub struct ChannelSettings {
    pool: PgPool,
    owner_id: String,
    vault_keys: Option<Arc<crate::vault::CheckedKeyStore>>,
    verifier: Arc<dyn ChannelSetupVerifier>,
    managed: BTreeMap<ChannelProvider, BTreeMap<String, String>>,
    apply: Arc<dyn ChannelApplyHook>,
    link_hooks: Option<Arc<dyn ChannelLinkHooks>>,
    lock: tokio::sync::Mutex<()>,
}

pub struct ChangeOutcome {
    pub channel: ChannelSetupSummary,
    pub pairing_url: Option<String>,
}

impl ChannelSettings {
    pub fn new(
        pool: PgPool,
        owner_id: String,
        vault_keys: Option<Arc<crate::vault::CheckedKeyStore>>,
        verifier: Arc<dyn ChannelSetupVerifier>,
        managed: BTreeMap<ChannelProvider, BTreeMap<String, String>>,
        apply: Arc<dyn ChannelApplyHook>,
        link_hooks: Option<Arc<dyn ChannelLinkHooks>>,
    ) -> ChannelResult<Self> {
        if owner_id.is_empty() || utf16_len(&owner_id) > 200 {
            return Err(ChannelSettingsError::Validation(
                "Invalid owner id.".to_string(),
            ));
        }
        Ok(Self {
            pool,
            owner_id,
            vault_keys,
            verifier,
            managed,
            apply,
            link_hooks,
            lock: tokio::sync::Mutex::new(()),
        })
    }

    pub fn is_managed(&self, provider: ChannelProvider) -> bool {
        self.managed.contains_key(&provider)
    }

    pub fn key_configured(&self) -> bool {
        self.vault_keys.is_some()
    }

    pub async fn initialize(&self) -> ChannelResult<()> {
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS channel_settings(owner_id text NOT NULL,provider text NOT NULL,enabled boolean NOT NULL,ciphertext text,summary jsonb NOT NULL,updated_at timestamptz NOT NULL DEFAULT now(),PRIMARY KEY(owner_id,provider))",
        )
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn encryption_key(&self) -> ChannelResult<[u8; 32]> {
        match &self.vault_keys {
            None => Err(internal("The secure key store is not configured.")),
            Some(keys) => keys.get_key().await.map_err(ChannelSettingsError::Internal),
        }
    }

    fn binding(&self, provider: ChannelProvider) -> Vec<String> {
        vec![
            "nod-channel-settings-v1".to_string(),
            self.owner_id.clone(),
            provider.as_str().to_string(),
        ]
    }

    fn seal(
        &self,
        key: &[u8; 32],
        provider: ChannelProvider,
        env: &BTreeMap<String, String>,
    ) -> String {
        let plaintext = serde_json::to_string(env).unwrap_or_default();
        crate::vault::seal_text(key, &self.binding(provider), &plaintext)
    }

    fn open_settings(
        &self,
        key: &[u8; 32],
        row: &SettingsRow,
    ) -> ChannelResult<BTreeMap<String, String>> {
        let provider = row_provider(row)?;
        let ciphertext = row
            .ciphertext
            .clone()
            .ok_or_else(|| internal("Invalid channel configuration."))?;
        let plaintext = crate::vault::open_text(key, &self.binding(provider), &ciphertext)
            .map_err(ChannelSettingsError::Internal)?;
        let value: Value = serde_json::from_str(&plaintext).map_err(|_| {
            ChannelSettingsError::Validation("invalid channel configuration".to_string())
        })?;
        let Some(map) = value.as_object() else {
            return Err(ChannelSettingsError::Validation(
                "invalid channel configuration".to_string(),
            ));
        };
        let mut out: BTreeMap<String, String> = BTreeMap::new();
        for (key, item) in map {
            let Some(text) = item.as_str() else {
                return Err(ChannelSettingsError::Validation(
                    "invalid channel configuration".to_string(),
                ));
            };
            if utf16_len(text) > 8192 {
                return Err(ChannelSettingsError::Validation(
                    "invalid channel configuration".to_string(),
                ));
            }
            out.insert(key.clone(), text.to_string());
        }
        let allowed: HashSet<&str> = channel_fields(provider).iter().copied().collect();
        if out.keys().any(|key| !allowed.contains(key.as_str())) {
            return Err(internal("Invalid channel configuration."));
        }
        Ok(out)
    }

    async fn store_read(&self) -> ChannelResult<Vec<SettingsRow>> {
        self.store_read_on(&mut *self.pool.acquire().await?).await
    }

    async fn store_read_on(
        &self,
        conn: &mut sqlx::PgConnection,
    ) -> ChannelResult<Vec<SettingsRow>> {
        let rows: Vec<(String, bool, Option<String>, Value)> = sqlx::query_as(
            "SELECT provider,enabled,ciphertext,summary FROM channel_settings WHERE owner_id=$1 ORDER BY provider",
        )
        .bind(&self.owner_id)
        .fetch_all(conn)
        .await?;
        Ok(rows
            .into_iter()
            .map(|(provider, enabled, ciphertext, summary)| SettingsRow {
                provider,
                enabled,
                ciphertext,
                summary,
            })
            .collect())
    }

    async fn store_save(
        &self,
        row_provider: ChannelProvider,
        enabled: bool,
        ciphertext: Option<&str>,
        summary: &Value,
        before_commit: Option<(bool, Option<BTreeMap<String, String>>)>,
    ) -> ChannelResult<()> {
        let mut tx = self.pool.begin().await?;
        sqlx::query(
            "INSERT INTO channel_settings(owner_id,provider,enabled,ciphertext,summary) VALUES($1,$2,$3,$4,$5) ON CONFLICT(owner_id,provider) DO UPDATE SET enabled=EXCLUDED.enabled,ciphertext=EXCLUDED.ciphertext,summary=EXCLUDED.summary,updated_at=now()",
        )
        .bind(&self.owner_id)
        .bind(row_provider.as_str())
        .bind(enabled)
        .bind(ciphertext)
        .bind(summary)
        .execute(&mut *tx)
        .await?;
        if let Some((do_unlink, apply_env)) = before_commit {
            if do_unlink && let Some(hooks) = &self.link_hooks {
                hooks.unlink().await?;
            }
            if let Some(env) = apply_env {
                self.apply.apply(env).await?;
            }
        }
        tx.commit().await?;
        Ok(())
    }

    async fn store_activate(
        &self,
        provider: ChannelProvider,
    ) -> ChannelResult<ChannelSetupSummary> {
        let row: Option<(Value,)> = sqlx::query_as(
            "UPDATE channel_settings SET summary=jsonb_set(summary,'{webhookStatus}','\"registered\"'),updated_at=now() WHERE owner_id=$1 AND provider=$2 AND enabled=true RETURNING summary",
        )
        .bind(&self.owner_id)
        .bind(provider.as_str())
        .fetch_optional(&self.pool)
        .await?;
        let Some((summary,)) = row else {
            return Err(ChannelSettingsError::Validation(
                "missing channel summary".to_string(),
            ));
        };
        ChannelSetupSummary::parse(&summary)
            .ok_or_else(|| ChannelSettingsError::Validation("invalid channel summary".to_string()))
    }

    async fn store_replace(
        &self,
        previous: &SettingsRow,
        ciphertext: Option<&str>,
        summary: &Value,
    ) -> ChannelResult<()> {
        let result = sqlx::query(
            "UPDATE channel_settings SET ciphertext=$2,summary=$3::jsonb || CASE WHEN summary ? 'webhookStatus' THEN jsonb_build_object('webhookStatus',summary->'webhookStatus') ELSE '{}'::jsonb END,updated_at=now() WHERE owner_id=$1 AND provider=$5 AND enabled=true AND ciphertext=$4",
        )
        .bind(&self.owner_id)
        .bind(ciphertext)
        .bind(summary)
        .bind(previous.ciphertext.as_deref())
        .bind(&previous.provider)
        .execute(&self.pool)
        .await?;
        if result.rows_affected() != 1 {
            return Err(ChannelSetupFailure::new(SetupFailureReason::PairingUnavailable).into());
        }
        Ok(())
    }

    pub async fn environment(&self) -> ChannelResult<BTreeMap<String, String>> {
        self.environment_from(self.store_read().await?).await
    }

    pub(crate) async fn environment_on(
        &self,
        conn: &mut sqlx::PgConnection,
    ) -> ChannelResult<BTreeMap<String, String>> {
        self.environment_from(self.store_read_on(conn).await?).await
    }

    async fn environment_from(
        &self,
        rows: Vec<SettingsRow>,
    ) -> ChannelResult<BTreeMap<String, String>> {
        let mut result: BTreeMap<String, String> = BTreeMap::new();
        for values in self.managed.values() {
            result.extend(values.clone());
        }
        for row in &rows {
            let provider = row_provider(row)?;
            if self.managed.contains_key(&provider) {
                continue;
            }
            if row.enabled && row.ciphertext.is_some() {
                let key = self.encryption_key().await?;
                let opened = self.open_settings(&key, row)?;
                result.extend(opened);
            } else {
                result.insert(
                    format!("{}_ENABLED", provider.env_prefix()),
                    "false".to_string(),
                );
            }
        }
        Ok(result)
    }

    fn account_id(
        provider: ChannelProvider,
        configured: &BTreeMap<String, String>,
    ) -> Option<String> {
        match provider {
            ChannelProvider::Telegram => configured
                .get("TELEGRAM_BOT_TOKEN")
                .map(|token| token.split(':').next().unwrap_or_default().to_string())
                .filter(|id| !id.is_empty()),
            ChannelProvider::Whatsapp => configured.get("WHATSAPP_PHONE_NUMBER_ID").cloned(),
        }
    }

    pub async fn status(&self) -> ChannelResult<ChannelStatusView> {
        let mut rows: Vec<SettingsRow> = self
            .store_read()
            .await?
            .into_iter()
            .filter(|row| {
                ChannelProvider::parse(&row.provider)
                    .is_none_or(|provider| !self.managed.contains_key(&provider))
            })
            .collect();
        for provider in ChannelProvider::ALL {
            let Some(values) = self.managed.get(&provider) else {
                continue;
            };
            let prefix = provider.env_prefix();
            let mode = values.get(&format!("{prefix}_MODE")).map(String::as_str);
            let linked = provider == ChannelProvider::Whatsapp
                && mode.is_some_and(|mode| LINKED_MODES.contains(&mode));
            let mut summary = ChannelSetupSummary::new(
                provider,
                values.get(&format!("{prefix}_ENABLED")).map(String::as_str) == Some("true"),
            );
            summary.managed = Some(true);
            summary.mode = Some(
                if linked {
                    "linked"
                } else if mode == Some("polling") {
                    "polling"
                } else {
                    "webhook"
                }
                .to_string(),
            );
            if provider == ChannelProvider::Telegram
                && let Some(user_id) = values.get("TELEGRAM_ALLOWED_USER_ID")
                && valid_telegram_user_id(user_id)
            {
                summary.allowed_user_id = Some(user_id.clone());
            }
            rows.push(SettingsRow {
                provider: provider.as_str().to_string(),
                enabled: summary.enabled,
                ciphertext: None,
                summary: summary.to_value(),
            });
        }
        let linked_status: Option<ChannelLinkStatus> = if rows.iter().any(|row| {
            row.provider == "whatsapp"
                && row.enabled
                && row.summary.get("mode").and_then(Value::as_str) == Some("linked")
        }) {
            match &self.link_hooks {
                Some(hooks) => hooks.link_status().await.ok(),
                None => None,
            }
        } else {
            None
        };
        let mut channels = Vec::new();
        for row in &rows {
            let provider = row_provider(row)?;
            let mut summary = ChannelSetupSummary::parse(&row.summary).ok_or_else(|| {
                ChannelSettingsError::Validation("invalid channel summary".to_string())
            })?;
            summary.provider = provider;
            summary.enabled = row.enabled;
            if provider == ChannelProvider::Whatsapp
                && linked_status.is_some()
                && row.ciphertext.is_some()
                && let Ok(key) = self.encryption_key().await
                && let Ok(opened) = self.open_settings(&key, row)
                && let Some(number) = opened.get("WHATSAPP_ALLOWED_NUMBER")
            {
                summary.paired_user = Some(format!("+{number}"));
            }
            if provider == ChannelProvider::Whatsapp
                && let Some(linked) = &linked_status
            {
                summary.connection_state = Some(linked.state.clone());
                summary.account_handle = linked.account_handle.clone();
                summary.account_name = linked.account_name.clone();
            }
            channels.push(
                ChannelSetupSummary::parse(&summary.to_value()).ok_or_else(|| {
                    ChannelSettingsError::Validation("invalid channel summary".to_string())
                })?,
            );
        }
        Ok(ChannelStatusView {
            ready: self.key_configured(),
            channels,
        })
    }

    async fn activate(
        &self,
        provider: ChannelProvider,
        configuration: &ChannelSetupConfiguration,
    ) -> ChannelResult<ChannelSetupSummary> {
        if !self.verifier.supports_register() {
            return Err(ChannelSetupFailure::new(SetupFailureReason::ActivationPending).into());
        }
        let env = self.environment().await?;
        self.apply.apply(env).await?;
        self.verifier
            .register(provider, configuration)
            .await
            .map_err(ChannelSettingsError::Setup)?;
        self.store_activate(provider).await
    }

    pub async fn recover(&self) -> ChannelResult<bool> {
        let _guard = self.lock.lock().await;
        let rows = self.store_read().await?;
        for row in &rows {
            let provider = match row_provider(row) {
                Ok(provider) => provider,
                Err(_) => continue,
            };
            if self.managed.contains_key(&provider)
                || !row.enabled
                || row.summary.get("webhookStatus").and_then(Value::as_str)
                    != Some("registration_pending")
            {
                continue;
            }
            let attempt = async {
                let key = self.encryption_key().await?;
                let environment = self.open_settings(&key, row)?;
                let summary = ChannelSetupSummary::parse(&row.summary).ok_or_else(|| {
                    ChannelSettingsError::Validation("invalid channel summary".to_string())
                })?;
                let configuration = ChannelSetupConfiguration {
                    environment,
                    summary,
                };
                self.activate(provider, &configuration).await
            };
            if attempt.await.is_err() {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

pub struct ChannelStatusView {
    pub ready: bool,
    pub channels: Vec<ChannelSetupSummary>,
}

impl ChannelStatusView {
    pub fn to_value(&self) -> Value {
        json!({
            "ready": self.ready,
            "channels": self.channels.iter().map(ChannelSetupSummary::to_value).collect::<Vec<_>>(),
        })
    }
}

fn now_ms() -> i64 {
    time::OffsetDateTime::now_utc().unix_timestamp_nanos() as i64 / 1_000_000
}

fn iso_ms(ms: i64) -> String {
    let dt = time::OffsetDateTime::from_unix_timestamp_nanos((ms as i128) * 1_000_000)
        .unwrap_or(time::OffsetDateTime::UNIX_EPOCH);
    crate::memory::format_iso_ms(dt)
}

fn pairing_hash(code: &str) -> String {
    use sha2::{Digest, Sha256};
    let digest: [u8; 32] = Sha256::digest(code.as_bytes()).into();
    digest.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn base64url(bytes: &[u8]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut out = String::new();
    for chunk in bytes.chunks(3) {
        let b = [
            chunk[0],
            *chunk.get(1).unwrap_or(&0),
            *chunk.get(2).unwrap_or(&0),
        ];
        out.push(ALPHABET[(b[0] >> 2) as usize] as char);
        out.push(ALPHABET[(((b[0] & 0x03) << 4) | (b[1] >> 4)) as usize] as char);
        if chunk.len() > 1 {
            out.push(ALPHABET[(((b[1] & 0x0f) << 2) | (b[2] >> 6)) as usize] as char);
        }
        if chunk.len() > 2 {
            out.push(ALPHABET[(b[2] & 0x3f) as usize] as char);
        }
    }
    out
}

struct IssuedPairing {
    environment: BTreeMap<String, String>,
    summary: ChannelSetupSummary,
    pairing_url: String,
}

fn issue_pairing(
    mut summary: ChannelSetupSummary,
    address: Option<&str>,
) -> ChannelResult<IssuedPairing> {
    let provider = summary.provider;
    let telegram = provider == ChannelProvider::Telegram;
    let address_ok = match address {
        Some(address) if telegram => {
            address.len() > 1
                && address.starts_with('@')
                && (1..=64).contains(&(address.len() - 1))
                && address[1..]
                    .chars()
                    .all(|ch| ch.is_ascii_alphanumeric() || ch == '_')
        }
        Some(address) => {
            address.len() > 1 && address.starts_with('+') && digits_range(&address[1..], 7, 15)
        }
        None => false,
    };
    if !address_ok {
        return Err(ChannelSetupFailure::new(if telegram {
            SetupFailureReason::VerificationFailed
        } else {
            SetupFailureReason::PairingUnavailable
        })
        .into());
    }
    let address = address.unwrap();
    let mut code_bytes = [0u8; 24];
    getrandom::fill(&mut code_bytes).expect("operating system randomness");
    let code = base64url(&code_bytes);
    let expires_ms = now_ms() + PAIRING_LIFETIME_MS;
    let prefix = provider.env_prefix();
    let mut environment = BTreeMap::new();
    environment.insert(format!("{prefix}_PAIRING_CODE_HASH"), pairing_hash(&code));
    environment.insert(
        format!("{prefix}_PAIRING_EXPIRES_AT"),
        expires_ms.to_string(),
    );
    summary.pairing_expires_at = Some(iso_ms(expires_ms));
    let pairing_url = if telegram {
        format!("https://t.me/{}?start={code}", &address[1..])
    } else {
        format!("https://wa.me/{}?text={code}", &address[1..])
    };
    Ok(IssuedPairing {
        environment,
        summary,
        pairing_url,
    })
}

fn without_pairing(configured: &BTreeMap<String, String>) -> BTreeMap<String, String> {
    configured
        .iter()
        .filter(|(key, _)| !key.contains("_PAIRING_"))
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect()
}

fn owner_settings(provider: ChannelProvider, request: &PairingRequest) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    match provider {
        ChannelProvider::Telegram => {
            out.insert(
                "TELEGRAM_ALLOWED_USER_ID".to_string(),
                request.sender_id.clone(),
            );
        }
        ChannelProvider::Whatsapp => {
            if !request.sender_id.ends_with("@lid") {
                out.insert(
                    "WHATSAPP_ALLOWED_NUMBER".to_string(),
                    request.sender_id.clone(),
                );
            }
            if request.thread_id.ends_with("@lid") {
                out.insert(
                    "WHATSAPP_ALLOWED_LID".to_string(),
                    request.thread_id.clone(),
                );
            }
        }
    }
    out
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PairingRequest {
    pub channel_id: String,
    pub sender_id: String,
    pub sender_name: String,
    pub sender_username: Option<String>,
    pub account_id: String,
    pub message_id: String,
    pub thread_id: String,
    pub code: String,
}

impl ChannelSettings {
    async fn saved_row(
        &self,
        provider: ChannelProvider,
    ) -> ChannelResult<Option<(SettingsRow, BTreeMap<String, String>)>> {
        if self.managed.contains_key(&provider) {
            return Ok(None);
        }
        let rows = self.store_read().await?;
        let Some(row) = rows
            .into_iter()
            .find(|row| row.provider == provider.as_str() && row.enabled)
        else {
            return Ok(None);
        };
        match row.ciphertext.as_deref() {
            Some(_) => {
                let key = self.encryption_key().await?;
                let configured = self.open_settings(&key, &row)?;
                Ok(Some((row, configured)))
            }
            None => Ok(None),
        }
    }

    async fn replace_row(
        &self,
        row: &SettingsRow,
        next: &BTreeMap<String, String>,
        summary: &ChannelSetupSummary,
    ) -> ChannelResult<()> {
        let provider = row_provider(row)?;
        let key = self.encryption_key().await?;
        let ciphertext = self.seal(&key, provider, next);
        self.store_replace(row, Some(&ciphertext), &summary.to_value())
            .await
    }

    pub async fn change(
        &self,
        provider: ChannelProvider,
        input: Option<Value>,
        cancel_pairing_id: Option<String>,
    ) -> ChannelResult<ChangeOutcome> {
        let _guard = self.lock.lock().await;
        if self.managed.contains_key(&provider) {
            return Err(ChannelSetupFailure::new(SetupFailureReason::ServerManaged).into());
        }
        if let Some(pairing_id) = &cancel_pairing_id {
            let cancelled = match &self.link_hooks {
                Some(hooks) => hooks
                    .cancel_pairing(pairing_id, false)
                    .await
                    .unwrap_or(false),
                None => false,
            };
            if !cancelled {
                let rows = self.store_read().await?;
                let summary = rows
                    .iter()
                    .find(|row| row.provider == provider.as_str())
                    .and_then(|row| ChannelSetupSummary::parse(&row.summary))
                    .unwrap_or_else(|| ChannelSetupSummary::new(provider, false));
                return Ok(ChangeOutcome {
                    channel: summary,
                    pairing_url: None,
                });
            }
        }
        let old_environment = self.environment().await?;
        let mut ciphertext: Option<String> = None;
        let mut summary = ChannelSetupSummary::new(provider, false);
        let mut configured: BTreeMap<String, String> = BTreeMap::new();
        configured.insert(
            format!("{}_ENABLED", provider.env_prefix()),
            "false".to_string(),
        );
        let mut pairing_url: Option<String> = None;
        if let Some(input) = &input {
            let key = self.encryption_key().await?;
            let verified = self
                .verifier
                .verify(provider, input)
                .await
                .map_err(ChannelSettingsError::Setup)?;
            configured = verified.environment;
            let allowed: HashSet<&str> = channel_fields(provider).iter().copied().collect();
            if configured.keys().any(|key| !allowed.contains(key.as_str()))
                || configured.values().any(|value| utf16_len(value) > 8192)
            {
                return Err(internal("Invalid channel configuration."));
            }
            summary = verified.summary;
            summary.provider = provider;
            summary.enabled = true;
            summary = ChannelSetupSummary::parse(&summary.to_value()).ok_or_else(|| {
                ChannelSettingsError::Validation("invalid channel summary".to_string())
            })?;
            if provider == ChannelProvider::Telegram
                && configured
                    .get("TELEGRAM_ALLOWED_USER_ID")
                    .is_none_or(|value| value.is_empty())
            {
                let handle = summary.account_handle.clone();
                let issued = issue_pairing(summary, handle.as_deref())?;
                for (key, value) in &issued.environment {
                    configured.insert(key.clone(), value.clone());
                }
                summary = issued.summary;
                pairing_url = Some(issued.pairing_url);
            }
            ciphertext = Some(self.seal(&key, provider, &configured));
        }
        let provider_fields: HashSet<&str> = channel_fields(provider).iter().copied().collect();
        let mut next_environment: BTreeMap<String, String> = old_environment
            .iter()
            .filter(|(key, _)| !provider_fields.contains(key.as_str()))
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect();
        next_environment.extend(configured.clone());
        let unlink = provider == ChannelProvider::Whatsapp
            && old_environment
                .get("WHATSAPP_MODE")
                .is_some_and(|mode| LINKED_MODES.contains(&mode.as_str()))
            && (input.is_none()
                || !configured
                    .get("WHATSAPP_MODE")
                    .is_some_and(|mode| LINKED_MODES.contains(&mode.as_str())));
        if summary.webhook_status.as_deref() == Some("registration_pending") {
            if !self.verifier.supports_register()
                || provider != ChannelProvider::Telegram
                || summary.mode.as_deref() != Some("webhook")
            {
                return Err(internal("Channel registration is unavailable."));
            }
            self.store_save(
                provider,
                true,
                ciphertext.as_deref(),
                &summary.to_value(),
                None,
            )
            .await?;
            let configuration = ChannelSetupConfiguration {
                environment: configured,
                summary: summary.clone(),
            };
            summary =
                self.activate(provider, &configuration)
                    .await
                    .map_err(|error| match error {
                        ChannelSettingsError::Setup(failure) => ChannelSetupFailure {
                            reason: SetupFailureReason::ActivationPending,
                            details: failure.details,
                        }
                        .into(),
                        other => other,
                    })?;
            return Ok(ChangeOutcome {
                channel: summary,
                pairing_url,
            });
        }
        let saved = self
            .store_save(
                provider,
                input.is_some(),
                ciphertext.as_deref(),
                &summary.to_value(),
                Some((unlink, Some(next_environment))),
            )
            .await;
        if let Err(error) = saved {
            let _ = self.apply.apply(old_environment).await;
            return Err(error);
        }
        if input.is_none() {
            let _ = self.verifier.unregister(provider, &old_environment).await;
        }
        Ok(ChangeOutcome {
            channel: summary,
            pairing_url,
        })
    }

    pub async fn disable(&self, provider: ChannelProvider) -> ChannelResult<ChangeOutcome> {
        self.change(provider, None, None).await
    }

    pub async fn reconnect(&self, provider: ChannelProvider) -> ChannelResult<ChangeOutcome> {
        let _guard = self.lock.lock().await;
        let channel = self
            .status()
            .await?
            .channels
            .into_iter()
            .find(|channel| channel.provider == provider);
        let Some(channel) = channel.filter(|channel| channel.enabled) else {
            return Err(ChannelSetupFailure::new(SetupFailureReason::PairingUnavailable).into());
        };
        let configured = self.environment().await?;
        if provider == ChannelProvider::Telegram
            && !self.managed.contains_key(&provider)
            && channel.mode.as_deref() == Some("webhook")
        {
            let configuration = ChannelSetupConfiguration {
                environment: configured,
                summary: channel,
            };
            self.activate(provider, &configuration).await?;
        } else {
            self.apply.apply(configured).await?;
        }
        let fresh = self
            .status()
            .await?
            .channels
            .into_iter()
            .find(|channel| channel.provider == provider)
            .ok_or_else(|| internal("channel missing after reconnect"))?;
        Ok(ChangeOutcome {
            channel: fresh,
            pairing_url: None,
        })
    }

    pub async fn pair(&self, request: &PairingRequest) -> ChannelResult<bool> {
        let Some(provider) = ChannelProvider::parse(&request.channel_id) else {
            return Ok(false);
        };
        if !valid_pairing_request(provider, request) {
            return Ok(false);
        }
        let _guard = self.lock.lock().await;
        let Some((row, configured)) = self.saved_row(provider).await? else {
            return Ok(false);
        };
        let prefix = provider.env_prefix();
        let expected = configured
            .get(&format!("{prefix}_PAIRING_CODE_HASH"))
            .cloned()
            .unwrap_or_default();
        let expires: i64 = configured
            .get(&format!("{prefix}_PAIRING_EXPIRES_AT"))
            .and_then(|text| text.parse().ok())
            .unwrap_or(0);
        if expires <= now_ms()
            || expected.is_empty()
            || !nod_providers::telegram::secret_matches(
                Some(&pairing_hash(&request.code)),
                &expected,
            )
            || (provider == ChannelProvider::Telegram
                && Self::account_id(provider, &configured).as_deref()
                    != Some(request.account_id.as_str()))
        {
            return Ok(false);
        }
        let mut summary = ChannelSetupSummary::parse(&row.summary).ok_or_else(|| {
            ChannelSettingsError::Validation("invalid channel summary".to_string())
        })?;
        summary.pairing_expires_at = None;
        summary.paired_user = Some(request.sender_name.clone());
        summary.paired_username = request.sender_username.clone();
        if provider == ChannelProvider::Telegram {
            summary.allowed_user_id = Some(request.sender_id.clone());
        }
        let mut settings = without_pairing(&configured);
        settings.remove("WHATSAPP_ALLOWED_NUMBER");
        settings.remove("WHATSAPP_ALLOWED_LID");
        settings.extend(owner_settings(provider, request));
        self.replace_row(&row, &settings, &summary).await?;
        Ok(true)
    }

    pub async fn restart_pairing(&self, provider: ChannelProvider) -> ChannelResult<ChangeOutcome> {
        let _guard = self.lock.lock().await;
        if self.managed.contains_key(&provider) {
            return Err(ChannelSetupFailure::new(SetupFailureReason::ServerManaged).into());
        }
        let Some((row, configured)) = self.saved_row(provider).await? else {
            return Err(ChannelSetupFailure::new(SetupFailureReason::PairingUnavailable).into());
        };
        let summary = ChannelSetupSummary::parse(&row.summary).ok_or_else(|| {
            ChannelSettingsError::Validation("invalid channel summary".to_string())
        })?;
        let mut address = summary.account_handle.clone();
        if provider == ChannelProvider::Whatsapp {
            let linked = match &self.link_hooks {
                Some(hooks) => hooks.link_status().await.ok(),
                None => None,
            };
            match linked.filter(|status| status.state == "connected") {
                Some(status) => address = status.account_handle,
                None => {
                    return Err(
                        ChannelSetupFailure::new(SetupFailureReason::PairingUnavailable).into(),
                    );
                }
            }
        }
        let recovering = summary.webhook_status.as_deref() == Some("registration_pending");
        if recovering {
            let configuration = ChannelSetupConfiguration {
                environment: configured.clone(),
                summary: summary.clone(),
            };
            self.activate(provider, &configuration).await.map_err(|_| {
                ChannelSettingsError::Setup(ChannelSetupFailure::new(
                    SetupFailureReason::ActivationPending,
                ))
            })?;
        }
        let Some((latest_row, latest_configured)) = self.saved_row(provider).await? else {
            return Err(ChannelSetupFailure::new(SetupFailureReason::PairingUnavailable).into());
        };
        let channel = ChannelSetupSummary::parse(&latest_row.summary).ok_or_else(|| {
            ChannelSettingsError::Validation("invalid channel summary".to_string())
        })?;
        if recovering
            && latest_configured
                .get("TELEGRAM_ALLOWED_USER_ID")
                .is_some_and(|value| !value.is_empty())
        {
            return Ok(ChangeOutcome {
                channel,
                pairing_url: None,
            });
        }
        let issued = issue_pairing(channel, address.as_deref())?;
        let mut next = without_pairing(&latest_configured);
        next.extend(issued.environment.clone());
        self.replace_row(&latest_row, &next, &issued.summary)
            .await?;
        Ok(ChangeOutcome {
            channel: issued.summary,
            pairing_url: Some(issued.pairing_url),
        })
    }

    pub async fn cancel_whatsapp_pairing(
        &self,
        pairing_id: &str,
    ) -> ChannelResult<ChannelLinkStatus> {
        let _guard = self.lock.lock().await;
        let row = self.status().await?.channels.into_iter().any(|channel| {
            channel.provider == ChannelProvider::Whatsapp
                && channel.enabled
                && channel.mode.as_deref() == Some("linked")
        });
        let Some(hooks) = &self.link_hooks else {
            return Err(ChannelSetupFailure::new(SetupFailureReason::PairingUnavailable).into());
        };
        if !row {
            return Err(ChannelSetupFailure::new(SetupFailureReason::PairingUnavailable).into());
        }
        if !hooks.cancel_pairing(pairing_id, true).await? {
            return Err(ChannelSetupFailure::new(SetupFailureReason::PairingUnavailable).into());
        }
        let env = self.environment().await?;
        self.apply.apply(env).await?;
        hooks.link_status().await
    }
}

fn valid_pairing_request(provider: ChannelProvider, request: &PairingRequest) -> bool {
    let name_ok = (1..=200).contains(&utf16_len(&request.sender_name));
    let username_ok = request.sender_username.as_ref().is_none_or(|username| {
        (1..=64).contains(&username.chars().count())
            && username
                .chars()
                .all(|ch| ch.is_ascii_alphanumeric() || ch == '_')
    });
    let core_ok = name_ok
        && username_ok
        && !request.account_id.is_empty()
        && !request.message_id.is_empty()
        && (1..=256).contains(&utf16_len(&request.code));
    if !core_ok {
        return false;
    }
    match provider {
        ChannelProvider::Telegram => valid_telegram_user_id(&request.sender_id),
        ChannelProvider::Whatsapp => {
            let sender_ok =
                digits_range(&request.sender_id, 7, 15) || valid_lid(&request.sender_id);
            let thread_ok = match request.thread_id.rsplit_once('@') {
                Some((digits, domain)) => {
                    digits_range(digits, 1, 32) && matches!(domain, "s.whatsapp.net" | "lid")
                }
                None => false,
            };
            sender_ok && thread_ok
        }
    }
}

// ---- HTTP routes (channel-settings.ts registerRoutes) -----------------------

const GENERIC_ERROR: &str =
    "Channel settings could not be saved securely. Check the setup before retrying.";

fn svc(state: &crate::AppState) -> Result<Arc<ChannelSettings>, crate::ApiError> {
    state.channel_settings.clone().ok_or_else(|| {
        crate::ApiError::new(
            crate::status_code(503),
            "database not configured: set DATABASE_URL (see docker-compose.yaml)",
        )
    })
}

fn no_store(mut response: Response) -> Response {
    response.headers_mut().insert(
        axum::http::header::CACHE_CONTROL,
        HeaderValue::from_static("no-store"),
    );
    response
}

fn route_error(error: ChannelSettingsError) -> crate::ApiError {
    let (status, message) = match &error {
        ChannelSettingsError::Setup(failure) => {
            let messages: [(&str, &str); 7] = [
                (
                    "invalid_input",
                    "Check the account details and use a public HTTPS URL ending in the channel webhook path.",
                ),
                (
                    "verification_failed",
                    "The account could not be verified. Check the token, account and permissions.",
                ),
                (
                    "existing_webhook",
                    "This bot already uses a webhook. Remove it before connecting here, or configure webhook delivery on your server.",
                ),
                (
                    "webhook_failed",
                    "Telegram did not confirm the webhook registration. Check the public URL and try again.",
                ),
                (
                    "activation_pending",
                    "The setup was saved, but message delivery could not be confirmed. Retry the connection to continue.",
                ),
                (
                    "server_managed",
                    "This channel is managed by the server environment. Update it there and restart Nod.",
                ),
                (
                    "pairing_unavailable",
                    "This channel setup step is no longer available. Refresh Channels and try again.",
                ),
            ];
            let fallback = messages
                .iter()
                .find(|(key, _)| *key == failure.reason.as_str())
                .map(|(_, text)| *text)
                .unwrap_or(GENERIC_ERROR);
            let message = match (&failure.reason, &failure.details) {
                (SetupFailureReason::ActivationPending, Some(details)) => {
                    format!("{fallback} {details}")
                }
                (_, Some(details)) => details.clone(),
                _ => fallback.to_string(),
            };
            let status = match failure.reason {
                SetupFailureReason::ServerManaged => 409,
                SetupFailureReason::ActivationPending => 503,
                _ => 400,
            };
            (status, message)
        }
        ChannelSettingsError::Validation(_) => (400, GENERIC_ERROR.to_string()),
        ChannelSettingsError::Internal(_) => (503, GENERIC_ERROR.to_string()),
    };
    crate::ApiError::new(crate::status_code(status), &message)
}

fn too_large() -> crate::ApiError {
    crate::ApiError::new(crate::status_code(503), GENERIC_ERROR)
}

/// Slice 5A: reconnect/pairing/phone/disable routes take no JSON
/// fields — an empty body or `{}` only; anything else is a 400
/// instead of silently ignoring the body.
fn ensure_empty_body(body: &Bytes, limit: usize) -> Result<(), crate::ApiError> {
    if body.len() > limit {
        return Err(too_large());
    }
    if body.is_empty() {
        return Ok(());
    }
    let value: Value = serde_json::from_slice(body)
        .map_err(|_| crate::ApiError::new(crate::status_code(400), "Check the channel request."))?;
    if value.as_object().is_some_and(|object| object.is_empty()) {
        Ok(())
    } else {
        Err(crate::ApiError::new(
            crate::status_code(400),
            "Check the channel request.",
        ))
    }
}

fn body_value(bytes: &Bytes, limit: usize) -> Result<Value, crate::ApiError> {
    if bytes.len() > limit {
        return Err(too_large());
    }
    serde_json::from_slice(bytes).map_err(|_| too_large())
}

fn provider_param(raw: &str) -> Result<ChannelProvider, crate::ApiError> {
    ChannelProvider::parse(raw).ok_or_else(|| {
        route_error(ChannelSettingsError::Validation(
            "invalid channel provider".to_string(),
        ))
    })
}

fn pairing_id_of(body: &Value) -> Result<String, crate::ApiError> {
    let invalid = || {
        route_error(ChannelSettingsError::Validation(
            "invalid pairing id".to_string(),
        ))
    };
    let map = body.as_object().ok_or_else(invalid)?;
    if map.keys().any(|key| key != "pairingId") {
        return Err(invalid());
    }
    let text = map
        .get("pairingId")
        .and_then(Value::as_str)
        .ok_or_else(invalid)?;
    uuid::Uuid::parse_str(text)
        .map(|uuid| uuid.to_string())
        .map_err(|_| invalid())
}

fn outcome_response(outcome: ChangeOutcome) -> Response {
    let mut body = json!({ "ok": true, "channel": outcome.channel.to_value() });
    if let Some(url) = outcome.pairing_url {
        body["pairingUrl"] = json!(url);
    }
    Json(body).into_response()
}

async fn status_handler(State(state): State<crate::AppState>) -> Result<Response, crate::ApiError> {
    let service = svc(&state)?;
    let view = service.status().await.map_err(route_error)?;
    Ok(Json(view.to_value()).into_response())
}

async fn reconnect_handler(
    State(state): State<crate::AppState>,
    axum::extract::Path(provider): axum::extract::Path<String>,
    body: Bytes,
) -> Result<Response, crate::ApiError> {
    ensure_empty_body(&body, 1024)?;
    let service = svc(&state)?;
    let provider = provider_param(&provider)?;
    let outcome = service.reconnect(provider).await.map_err(route_error)?;
    Ok(outcome_response(outcome))
}

async fn whatsapp_pairing_get(
    State(state): State<crate::AppState>,
) -> Result<Response, crate::ApiError> {
    let service = svc(&state)?;
    let linked = service
        .status()
        .await
        .map_err(route_error)?
        .channels
        .iter()
        .any(|channel| {
            channel.provider == ChannelProvider::Whatsapp
                && channel.enabled
                && channel.mode.as_deref() == Some("linked")
        });
    if !linked {
        return Err(route_error(ChannelSettingsError::Setup(
            ChannelSetupFailure::new(SetupFailureReason::PairingUnavailable),
        )));
    }
    let Some(hooks) = service.link_hooks() else {
        return Err(route_error(ChannelSettingsError::Setup(
            ChannelSetupFailure::new(SetupFailureReason::PairingUnavailable),
        )));
    };
    let status = hooks.link_status().await.map_err(route_error)?;
    Ok(no_store(Json(status.to_value()).into_response()))
}

async fn whatsapp_pairing_post(
    State(state): State<crate::AppState>,
    body: Bytes,
) -> Result<Response, crate::ApiError> {
    let service = svc(&state)?;
    let value = body_value(&body, 1024)?;
    let pairing_id = pairing_id_of(&value)?;
    let status = service
        .cancel_whatsapp_pairing(&pairing_id)
        .await
        .map_err(route_error)?;
    Ok(no_store(Json(status.to_value()).into_response()))
}

async fn whatsapp_pairing_delete(
    State(state): State<crate::AppState>,
    body: Bytes,
) -> Result<Response, crate::ApiError> {
    let service = svc(&state)?;
    let value = body_value(&body, 1024)?;
    let pairing_id = pairing_id_of(&value)?;
    if service.is_managed(ChannelProvider::Whatsapp) {
        return Err(route_error(ChannelSettingsError::Setup(
            ChannelSetupFailure::new(SetupFailureReason::ServerManaged),
        )));
    }
    let outcome = service
        .change(ChannelProvider::Whatsapp, None, Some(pairing_id))
        .await
        .map_err(route_error)?;
    Ok(outcome_response(outcome))
}

async fn put_handler(
    State(state): State<crate::AppState>,
    axum::extract::Path(provider): axum::extract::Path<String>,
    body: Bytes,
) -> Result<Response, crate::ApiError> {
    let service = svc(&state)?;
    let provider = provider_param(&provider)?;
    let input = if body.is_empty() {
        None
    } else {
        Some(body_value(&body, 16_384)?)
    };
    let outcome = service
        .change(provider, input, None)
        .await
        .map_err(route_error)?;
    Ok(outcome_response(outcome))
}

async fn restart_handler(
    State(state): State<crate::AppState>,
    provider: ChannelProvider,
    body: Bytes,
) -> Result<Response, crate::ApiError> {
    ensure_empty_body(&body, 1024)?;
    let service = svc(&state)?;
    let outcome = service
        .restart_pairing(provider)
        .await
        .map_err(route_error)?;
    Ok(outcome_response(outcome))
}

pub fn routes() -> Router<crate::AppState> {
    Router::new()
        .route("/api/channel-settings", get(status_handler))
        .route(
            "/api/channel-settings/{provider}/reconnect",
            post(reconnect_handler),
        )
        .route(
            "/api/channel-settings/whatsapp/pairing",
            get(whatsapp_pairing_get),
        )
        .route(
            "/api/channel-settings/whatsapp/pairing",
            post(whatsapp_pairing_post),
        )
        .route(
            "/api/channel-settings/whatsapp/pairing",
            delete(whatsapp_pairing_delete),
        )
        .route("/api/channel-settings/{provider}", put(put_handler))
        .route(
            "/api/channel-settings/telegram/pairing",
            post(
                |State(state): State<crate::AppState>, body: Bytes| async move {
                    restart_handler(State(state), ChannelProvider::Telegram, body).await
                },
            ),
        )
        .route(
            "/api/channel-settings/whatsapp/phone",
            post(
                |State(state): State<crate::AppState>, body: Bytes| async move {
                    restart_handler(State(state), ChannelProvider::Whatsapp, body).await
                },
            ),
        )
        .route(
            "/api/channel-settings/{provider}",
            delete(
                |State(state): State<crate::AppState>,
                 axum::extract::Path(provider): axum::extract::Path<String>,
                 body: Bytes| async move {
                    ensure_empty_body(&body, 1_048_576)?;
                    let service = svc(&state)?;
                    let provider = provider_param(&provider)?;
                    let outcome = service.disable(provider).await.map_err(route_error)?;
                    Ok::<Response, crate::ApiError>(outcome_response(outcome))
                },
            ),
        )
        .route_layer(axum::extract::DefaultBodyLimit::disable())
}

impl ChannelSettings {
    pub fn link_hooks(&self) -> Option<Arc<dyn ChannelLinkHooks>> {
        self.link_hooks.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn env(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
        pairs
            .iter()
            .map(|(key, value)| (key.to_string(), value.to_string()))
            .collect()
    }

    #[tokio::test]
    async fn rebuilding_apply_hook_swaps_environment() {
        let hook = RebuildingApplyHook::new();
        assert_eq!(hook.revision(), 0);
        assert!(hook.environment().is_empty());

        hook.apply(env(&[("TELEGRAM_ENABLED", "true")]))
            .await
            .unwrap();
        assert_eq!(hook.revision(), 1);
        assert_eq!(hook.environment()["TELEGRAM_ENABLED"], "true");

        hook.apply(env(&[("TELEGRAM_ENABLED", "false")]))
            .await
            .unwrap();
        assert_eq!(hook.revision(), 2);
        assert_eq!(hook.environment()["TELEGRAM_ENABLED"], "false");
    }

    #[test]
    fn managed_empty_and_defaults() {
        let managed = managed_channel_environment(&|_| None).unwrap();
        assert!(managed.is_empty());

        let managed = managed_channel_environment(&|key| match key {
            "TELEGRAM_BOT_TOKEN" => Some("123:abc".to_string()),
            _ => None,
        })
        .unwrap();
        let telegram = &managed[&ChannelProvider::Telegram];
        assert_eq!(telegram["TELEGRAM_ENABLED"], "true");
        assert_eq!(telegram["TELEGRAM_MODE"], "polling");
        let secret = &telegram["TELEGRAM_WEBHOOK_SECRET_TOKEN"];
        assert!(nod_ports::valid_telegram_secret(secret), "secret: {secret}");
    }

    #[test]
    fn managed_validation_errors() {
        let err = managed_channel_environment(&|key| match key {
            "TELEGRAM_BOT_TOKEN" => Some("123:abc".to_string()),
            "TELEGRAM_ENABLED" => Some("yes".to_string()),
            _ => None,
        })
        .unwrap_err();
        assert_eq!(err, "TELEGRAM_ENABLED must be true, false or empty.");

        let err = managed_channel_environment(&|key| match key {
            "WHATSAPP_ACCESS_TOKEN" => Some("tok".to_string()),
            "WHATSAPP_MODE" => Some("linked".to_string()),
            _ => None,
        })
        .unwrap_err();
        assert_eq!(
            err,
            "Set WHATSAPP_POLICY_CONFIRMED=true before enabling linked WhatsApp."
        );

        let err = managed_channel_environment(&|key| match key {
            "TELEGRAM_BOT_TOKEN" => Some("123:abc".to_string()),
            "TELEGRAM_MODE" => Some("carrier-pigeon".to_string()),
            _ => None,
        })
        .unwrap_err();
        assert_eq!(err, "Invalid TELEGRAM_MODE.");
    }

    #[test]
    fn managed_readiness_rules() {
        let telegram = env(&[
            ("TELEGRAM_BOT_TOKEN", "123:abc"),
            (
                "TELEGRAM_WEBHOOK_SECRET_TOKEN",
                "0123456789abcdef0123456789abcdef",
            ),
        ]);
        assert!(managed_configuration_ready(
            ChannelProvider::Telegram,
            &telegram
        ));
        let whatsapp = env(&[
            ("WHATSAPP_POLICY_CONFIRMED", "true"),
            ("WHATSAPP_MODE", "linked"),
        ]);
        assert!(managed_configuration_ready(
            ChannelProvider::Whatsapp,
            &whatsapp
        ));
        let whatsapp_cloud = env(&[
            ("WHATSAPP_POLICY_CONFIRMED", "true"),
            ("WHATSAPP_MODE", "cloud"),
            ("WHATSAPP_ACCESS_TOKEN", "tok"),
            ("WHATSAPP_APP_SECRET", "secret"),
            ("WHATSAPP_PHONE_NUMBER_ID", "109876"),
            ("WHATSAPP_ALLOWED_NUMBER", "4915112345678"),
            ("WHATSAPP_VERIFY_TOKEN", "verify"),
        ]);
        assert!(managed_configuration_ready(
            ChannelProvider::Whatsapp,
            &whatsapp_cloud
        ));
    }

    #[test]
    fn pairing_url_and_validation() {
        let mut summary = ChannelSetupSummary::new(ChannelProvider::Telegram, true);
        summary.account_handle = Some("@mybot".to_string());
        let issued = issue_pairing(summary.clone(), Some("@mybot")).unwrap();
        assert!(issued.pairing_url.starts_with("https://t.me/mybot?start="));
        assert_eq!(
            issued.pairing_url.len(),
            issued.pairing_url.trim_end().len()
        );
        assert!(issued.summary.pairing_expires_at.is_some());
        assert!(issue_pairing(summary.clone(), Some("mybot")).is_err());

        let mut wa = ChannelSetupSummary::new(ChannelProvider::Whatsapp, true);
        wa.account_handle = Some("+4915112345678".to_string());
        let issued = issue_pairing(wa, Some("+4915112345678")).unwrap();
        assert!(
            issued
                .pairing_url
                .starts_with("https://wa.me/4915112345678?text=")
        );

        let request = PairingRequest {
            channel_id: "telegram".to_string(),
            sender_id: "12345".to_string(),
            sender_name: "Ada".to_string(),
            sender_username: None,
            account_id: "999".to_string(),
            message_id: "7".to_string(),
            thread_id: "telegram:12345".to_string(),
            code: "abcdefghijklmnop".to_string(),
        };
        assert!(valid_pairing_request(ChannelProvider::Telegram, &request));
        let mut bad = request.clone();
        bad.sender_id = "0123".to_string();
        assert!(!valid_pairing_request(ChannelProvider::Telegram, &bad));
    }
}
