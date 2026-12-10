//! Integrations service (port of upstream
//! `src/server/integrations.ts`): managed-app connection
//! lifecycle over the Composio provider — catalog, connect,
//! OAuth callback completion, reconnect, disconnect, setup
//! links, and the `/api/apps` HTTP routes.
//!
//! Scope deferrals (documented, no fake success):
//! - Discovered connections (direct apps, MCP discovery
//!   routes) are absent: the `discovered` seam is `None`,
//!   so upstream's guarded branches degrade exactly as they
//!   do with no discovered service injected. Bundled direct
//!   apps therefore do not appear in list/catalog yet.
//! - Agent-runtime execution surface (`execute`, `prepare`,
//!   `assertOffered`, activity reads/watches, inbox polling
//!   loops, event draining) lands with the Phase 4 runtime
//!   that consumes it; the methods exist and fail explicitly.
//! - The hosted connection browser is constructed by the
//!   composition root when available; until it ports, the
//!   provider runs with no browser (upstream's no-browser
//!   error path).

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use nod_ports::{IntegrationProvider, IntegrationServiceInfo, builtin_service};
use serde::Serialize;
use serde_json::{Map as JsonMap, Value, json};
use sha2::{Digest, Sha256};
use sqlx::AssertSqlSafe;
use sqlx::postgres::PgRow;
use sqlx::{PgPool, Row};
use tokio::sync::Mutex as TokioMutex;
use uuid::Uuid;

use crate::AppState;
use crate::analytics::AnalyticsService;
use crate::events::EventBus;
use crate::integration_connection::{
    IntegrationError, PendingConnection, verify_integration_completion,
};
use crate::link_previews::CachedIcons;
use crate::vault::{CheckedKeyStore, iso_millis};

pub(crate) fn utf16_len(text: &str) -> usize {
    text.chars().map(char::len_utf16).sum()
}

pub(crate) fn normalized_email(value: &str) -> Option<String> {
    let lowered = value.trim().to_lowercase();
    if utf16_len(&lowered) <= 320 && nod_providers::composio::valid_email(&lowered) {
        Some(lowered)
    } else {
        None
    }
}

fn sha256_hex(text: &str) -> String {
    let digest = Sha256::digest(text.as_bytes());
    digest.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn now_iso() -> String {
    iso_millis(time::OffsetDateTime::now_utc())
}

#[allow(dead_code)]
fn iso_from_unix_ms(milliseconds: i64) -> String {
    match time::OffsetDateTime::from_unix_timestamp_nanos(i128::from(milliseconds) * 1_000_000) {
        Ok(instant) => iso_millis(instant),
        Err(_) => String::new(),
    }
}

type ServiceResult<T> = Result<T, IntegrationError>;

fn service_error(status: u16, message: &str) -> IntegrationError {
    IntegrationError::new(status, message.to_string())
}

// ---- Connection rows -----------------------------------------------------------

#[derive(Debug, Clone)]
#[allow(dead_code)] // inbox/activity/watch fields land with Phase 4 loops
pub struct ConnectionRow {
    id: Uuid,
    slug: String,
    account_id: Option<String>,
    pending_account_id: Option<String>,
    pending_account_email: Option<String>,
    pending_auth_config_id: Option<String>,
    replaces_connection_id: Option<Uuid>,
    callback_hash: Option<String>,
    callback_claim_id: Option<String>,
    callback_verifier: Option<String>,
    setup_link_hash: Option<String>,
    callback_expires: Option<time::OffsetDateTime>,
    callback_timeout_recorded: bool,
    callback_return_to: String,
    expired: bool,
    trigger_id: Option<String>,
    triggers_enabled: bool,
    watch_requested: bool,
    watch_attempted: bool,
    watch_revision: i32,
    activity_token: Option<String>,
    activity_failed: bool,
    inbox_cursor: Option<String>,
    inbox_poll_at: Option<time::OffsetDateTime>,
    inbox_claim_id: Option<String>,
    inbox_checked_at: Option<time::OffsetDateTime>,
    inbox_failed: bool,
    inbox_reconnect_required: bool,
    writing_style_pending: Option<Value>,
    account_name: Option<String>,
    account_email: Option<String>,
    account_active: bool,
    account_checked_at: Option<time::OffsetDateTime>,
    revoked: bool,
    provider_id: String,
    configuration_id: Option<String>,
    turn_id: Option<Uuid>,
    created_at: time::OffsetDateTime,
}

const ROW_SELECT: &str = "SELECT *, \
    (callback_expires IS NOT NULL AND callback_expires<=now()) callback_expired \
    FROM app_connections";

impl ConnectionRow {
    fn from_row(row: &PgRow) -> Self {
        Self {
            id: row.get("id"),
            slug: row.get("slug"),
            account_id: row.get("account_id"),
            pending_account_id: row.get("pending_account_id"),
            pending_account_email: row.get("pending_account_email"),
            pending_auth_config_id: row.get("pending_auth_config_id"),
            replaces_connection_id: row.get("replaces_connection_id"),
            callback_hash: row.get("callback_hash"),
            callback_claim_id: row.get("callback_claim_id"),
            callback_verifier: row.get("callback_verifier"),
            setup_link_hash: row.get("setup_link_hash"),
            callback_expires: row.get("callback_expires"),
            callback_timeout_recorded: row.get("callback_timeout_recorded"),
            callback_return_to: row.get("callback_return_to"),
            expired: row.try_get("callback_expired").unwrap_or(false),
            trigger_id: row.get("trigger_id"),
            triggers_enabled: row.get("triggers_enabled"),
            watch_requested: row.get("watch_requested"),
            watch_attempted: row.get("watch_attempted"),
            watch_revision: row.get("watch_revision"),
            activity_token: row.get("activity_token"),
            activity_failed: row.get("activity_failed"),
            inbox_cursor: row.get("inbox_cursor"),
            inbox_poll_at: row.get("inbox_poll_at"),
            inbox_claim_id: row.get("inbox_claim_id"),
            inbox_checked_at: row.get("inbox_checked_at"),
            inbox_failed: row.get("inbox_failed"),
            inbox_reconnect_required: row.get("inbox_reconnect_required"),
            writing_style_pending: row.get("writing_style_pending"),
            account_name: row.get("account_name"),
            account_email: row.get("account_email"),
            account_active: row.get("account_active"),
            account_checked_at: row.get("account_checked_at"),
            revoked: row.get("revoked"),
            provider_id: row.get("provider_id"),
            configuration_id: row.get("configuration_id"),
            turn_id: row.get("turn_id"),
            created_at: row.get("created_at"),
        }
    }

    #[allow(dead_code)]
    fn pending_attempt(&self) -> Option<String> {
        (self.pending_account_id.is_some() && !self.expired).then(|| self.id.to_string())
    }

    #[allow(dead_code)]
    fn configuration_matches(&self, configured: Option<&str>) -> bool {
        self.configuration_id.as_deref() == configured
    }
}

/// Shared `Connection` contract entry (shared/contracts.ts).
#[derive(Debug, Clone, Serialize)]
pub struct Connection {
    pub slug: String,
    pub name: String,
    #[serde(rename = "logoUrl", skip_serializing_if = "Option::is_none")]
    pub logo_url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub categories: Option<Vec<String>>,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub direct: bool,
    pub status: String,
    #[serde(rename = "connectionId", skip_serializing_if = "Option::is_none")]
    pub connection_id: Option<String>,
    #[serde(rename = "accountId", skip_serializing_if = "Option::is_none")]
    pub account_id: Option<String>,
    #[serde(rename = "accountName", skip_serializing_if = "Option::is_none")]
    pub account_name: Option<String>,
    #[serde(rename = "accountEmail", skip_serializing_if = "Option::is_none")]
    pub account_email: Option<String>,
    #[serde(rename = "checkedAt", skip_serializing_if = "Option::is_none")]
    pub checked_at: Option<String>,
    #[serde(rename = "disconnectPending", skip_serializing_if = "Option::is_none")]
    pub disconnect_pending: Option<bool>,
    #[serde(rename = "reconnectRequired", skip_serializing_if = "Option::is_none")]
    pub reconnect_required: Option<bool>,
    #[serde(rename = "canReconnect", skip_serializing_if = "Option::is_none")]
    pub can_reconnect: Option<bool>,
    #[serde(rename = "triggersEnabled")]
    pub triggers_enabled: bool,
    #[serde(rename = "triggersActive", skip_serializing_if = "Option::is_none")]
    pub triggers_active: Option<bool>,
    #[serde(rename = "triggerStatus", skip_serializing_if = "Option::is_none")]
    pub trigger_status: Option<String>,
    #[serde(rename = "supportsTriggers")]
    pub supports_triggers: bool,
    pub description: String,
    #[serde(rename = "accessPaths", skip_serializing_if = "Vec::is_empty")]
    pub access_paths: Vec<Value>,
    #[serde(rename = "savedLogin", skip_serializing_if = "std::ops::Not::not")]
    pub saved_login: bool,
}

impl Connection {
    fn base(slug: &str, service: &IntegrationServiceInfo) -> Self {
        Self {
            slug: slug.to_string(),
            name: service.name.clone(),
            logo_url: service.logo_url.clone(),
            categories: service
                .categories
                .as_ref()
                .filter(|categories| !categories.is_empty())
                .cloned(),
            direct: false,
            status: String::new(),
            connection_id: None,
            account_id: None,
            account_name: None,
            account_email: None,
            checked_at: None,
            disconnect_pending: None,
            reconnect_required: None,
            can_reconnect: None,
            triggers_enabled: false,
            triggers_active: None,
            trigger_status: None,
            supports_triggers: false,
            description: service.description.clone(),
            access_paths: Vec::new(),
            saved_login: false,
        }
    }
}

/// Shared `AppSetupStatus` contract (setup-status route).
#[derive(Debug, Clone, Serialize)]
pub struct AppSetupStatus {
    pub completed: Vec<String>,
    pub apps: Vec<SetupAppEntry>,
}

#[derive(Debug, Clone, Serialize)]
pub struct SetupAppEntry {
    pub hash: String,
    pub slug: String,
    pub name: String,
    #[serde(rename = "logoUrl", skip_serializing_if = "Option::is_none")]
    pub logo_url: Option<String>,
    #[serde(
        rename = "pairingConfirmed",
        skip_serializing_if = "std::ops::Not::not"
    )]
    pub pairing_confirmed: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub available: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

struct IntegrationsState {
    service_catalog: TokioMutex<Option<HashMap<String, IntegrationServiceInfo>>>,
    active_callback_claims: TokioMutex<HashSet<String>>,
    refreshing: TokioMutex<bool>,
}

pub struct Integrations {
    pool: PgPool,
    owner_id: String,
    provider: Arc<dyn IntegrationProvider>,
    provider_id: String,
    base_url: String,
    callback_return_to_window: bool,
    events: EventBus,
    analytics: Option<Arc<AnalyticsService>>,
    vault_keys: Option<Arc<CheckedKeyStore>>,
    icons: Option<Arc<CachedIcons>>,
    state: Arc<IntegrationsState>,
}

fn valid_provider_id(value: &str) -> bool {
    let mut chars = value.chars();
    matches!(chars.next(), Some(first) if first.is_ascii_lowercase())
        && value.len() <= 40
        && value
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

impl Integrations {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        pool: PgPool,
        owner_id: String,
        provider: Arc<dyn IntegrationProvider>,
        base_url: String,
        callback_return_to_window: bool,
        events: EventBus,
        analytics: Option<Arc<AnalyticsService>>,
        vault_keys: Option<Arc<CheckedKeyStore>>,
        icons: Option<Arc<CachedIcons>>,
    ) -> ServiceResult<Self> {
        if owner_id.is_empty() || utf16_len(&owner_id) > 200 {
            return Err(service_error(500, "The connected-app owner is invalid."));
        }
        let provider_id = provider.id().to_string();
        if !valid_provider_id(&provider_id) {
            return Err(service_error(
                500,
                "The connected-app provider id is invalid.",
            ));
        }
        Ok(Self {
            pool,
            owner_id,
            provider,
            provider_id,
            base_url,
            callback_return_to_window,
            events,
            analytics,
            vault_keys,
            icons,
            state: Arc::new(IntegrationsState {
                service_catalog: TokioMutex::new(None),
                active_callback_claims: TokioMutex::new(HashSet::new()),
                refreshing: TokioMutex::new(false),
            }),
        })
    }

    pub fn provider_id(&self) -> &str {
        &self.provider_id
    }

    #[allow(dead_code)] // runtime-facing ownership guard (Phase 4)
    fn assert_owner(&self, owner_id: &str) -> ServiceResult<()> {
        if owner_id != self.owner_id {
            return Err(service_error(403, "This account is unavailable."));
        }
        Ok(())
    }

    fn required_provider(&self) -> ServiceResult<Arc<dyn IntegrationProvider>> {
        if !self.provider.configured() {
            return Err(service_error(
                503,
                "Configure a connection provider before linking services.",
            ));
        }
        Ok(self.provider.clone())
    }

    fn supports_service_cached(
        &self,
        slug: &str,
        catalog: &HashMap<String, IntegrationServiceInfo>,
    ) -> bool {
        self.provider.configured()
            && (catalog.contains_key(slug)
                || self
                    .provider
                    .supported_services()
                    .iter()
                    .any(|svc| svc == slug))
    }

    async fn require_service(&self, slug: &str) -> ServiceResult<()> {
        if self.provider.configured()
            && self
                .provider
                .supported_services()
                .iter()
                .any(|svc| svc == slug)
        {
            return Ok(());
        }
        if !self.provider_catalog().await?.contains_key(slug) {
            return Err(service_error(
                503,
                "This app is unavailable with the configured provider.",
            ));
        }
        Ok(())
    }

    fn service_info(
        &self,
        slug: &str,
        listed: Option<&IntegrationServiceInfo>,
    ) -> IntegrationServiceInfo {
        let builtin = builtin_service(slug);
        let first_text = |builtin_text: Option<&str>, listed_text: Option<&String>| -> String {
            builtin_text
                .filter(|text| !text.trim().is_empty())
                .map(|text| text.trim().to_string())
                .or_else(|| {
                    listed_text
                        .filter(|text| !text.trim().is_empty())
                        .map(|text| text.trim().to_string())
                })
                .unwrap_or_default()
        };
        IntegrationServiceInfo {
            slug: slug.to_string(),
            name: {
                let name = first_text(builtin.map(|b| b.name), listed.map(|entry| &entry.name));
                if name.is_empty() {
                    slug.replace('_', " ")
                } else {
                    name
                }
            },
            description: first_text(
                builtin.map(|b| b.description),
                listed.map(|entry| &entry.description),
            ),
            logo_url: listed.and_then(|entry| entry.logo_url.clone()),
            categories: listed.and_then(|entry| entry.categories.clone()),
        }
    }

    async fn provider_catalog(&self) -> ServiceResult<HashMap<String, IntegrationServiceInfo>> {
        {
            let cache = self.state.service_catalog.lock().await;
            if let Some(cached) = cache.as_ref() {
                return Ok(cached.clone());
            }
        }
        let catalog: HashMap<String, IntegrationServiceInfo> = if !self.provider.configured() {
            HashMap::new()
        } else {
            let listed = self
                .provider
                .list_services()
                .await
                .map_err(|error| match &error {
                    nod_ports::IntegrationError::CatalogAccessDenied(denied) => {
                        IntegrationError::new(403, denied.to_string())
                    }
                    nod_ports::IntegrationError::Connection(_)
                    | nod_ports::IntegrationError::Catalog(_) => {
                        IntegrationError::new(error.status_code(), error.to_string())
                    }
                    other => {
                        self.log_failure("app_catalog_failed", other);
                        IntegrationError::new(
                            502,
                            "The app catalog is unavailable. Try again later.",
                        )
                    }
                })?;
            listed
                .into_iter()
                .filter(|entry| entry.slug != "notion_mcp")
                .map(|entry| (entry.slug.clone(), entry))
                .collect()
        };
        *self.state.service_catalog.lock().await = Some(catalog.clone());
        Ok(catalog)
    }

    fn log_failure(&self, event: &str, error: &dyn std::fmt::Display) {
        eprintln!(
            "{}",
            json!({
                "event": event,
                "timestamp": now_iso(),
                "owner_id": self.owner_id,
                "error": error.to_string(),
            })
        );
    }

    #[allow(dead_code)] // waits gate the Phase 4 execution surface
    fn service_wait(&self, work: &str, action: Option<&str>) -> ServiceResult<()> {
        let Some(wait) = self.provider.connection_backoff() else {
            return Ok(());
        };
        if work == "read" {
            return Ok(());
        }
        if let Some(action) = action
            && (action == "CONNECTED_HTTP"
                || action == "CONNECTED_MCP_CALL"
                || action == "CONNECTED_CLI")
        {
            return Ok(());
        }
        let reason = match &wait.code {
            Some(code) => format!("{code}, HTTP {}", wait.status),
            None => format!("HTTP {}", wait.status),
        };
        let verb = if wait.status == 429 {
            "is rate limiting this install"
        } else {
            "is unavailable"
        };
        let until = iso_from_unix_ms(wait.until);
        let tail = if work == "background" {
            "Nod did not read this source. Do not retry this source now; it is checked again after that time."
        } else {
            "Nod did not send this action. It can run after that time."
        };
        let mut error = IntegrationError::with_code(
            wait.status,
            format!(
                "The connection service {verb} ({reason}), so Nod is not calling it until {until}. {tail}"
            ),
            wait.code.as_deref().unwrap_or(""),
        );
        error.code = wait.code.clone();
        error.not_run = true;
        Err(error)
    }

    fn configuration_matches(&self, row: &ConnectionRow) -> bool {
        row.provider_id == self.provider_id
            && self.provider.configured()
            && match self.provider.configuration_id() {
                None => true,
                Some(configured) => row.configuration_id.as_deref() == Some(configured.as_str()),
            }
    }

    fn row_provider(&self, row: &ConnectionRow) -> Option<Arc<dyn IntegrationProvider>> {
        self.configuration_matches(row)
            .then(|| self.provider.clone())
    }

    async fn connection_rows(&self) -> ServiceResult<Vec<ConnectionRow>> {
        self.connection_rows_in(None, false).await
    }

    async fn connection_rows_in(
        &self,
        tx: Option<&mut crate::approvals::Tx<'_>>,
        for_share: bool,
    ) -> ServiceResult<Vec<ConnectionRow>> {
        let sql = if for_share {
            format!("{ROW_SELECT} WHERE owner_id=$1 ORDER BY created_at,id FOR SHARE")
        } else {
            format!("{ROW_SELECT} WHERE owner_id=$1 ORDER BY created_at,id")
        };
        let query = sqlx::query(AssertSqlSafe(sql)).bind(&self.owner_id);
        let rows = match tx {
            Some(tx) => query.fetch_all(tx.as_mut()).await,
            None => query.fetch_all(&self.pool).await,
        }?;
        Ok(rows.iter().map(ConnectionRow::from_row).collect())
    }

    async fn row_by_id(
        &self,
        tx: Option<&mut crate::approvals::Tx<'_>>,
        id: Uuid,
    ) -> ServiceResult<Option<ConnectionRow>> {
        let query = sqlx::query(AssertSqlSafe(format!(
            "{ROW_SELECT} WHERE owner_id=$1 AND id=$2"
        )))
        .bind(&self.owner_id)
        .bind(id);
        let row = match tx {
            Some(tx) => query.fetch_optional(tx.as_mut()).await,
            None => query.fetch_optional(&self.pool).await,
        }?;
        Ok(row.as_ref().map(ConnectionRow::from_row))
    }

    fn supports_watch(&self, slug: &str) -> bool {
        self.provider.configured()
            && (self
                .provider
                .supports_subscriptions()
                .iter()
                .any(|svc| svc == slug)
                || self.inbox_polled(slug))
    }

    fn inbox_polled(&self, slug: &str) -> bool {
        slug == "gmail" && self.provider.configured()
    }

    async fn browser_accounts(&self) -> ServiceResult<Vec<(String, String, String)>> {
        let Some(keys) = &self.vault_keys else {
            return Ok(Vec::new());
        };
        let entries = crate::vault::list_entries(&self.pool, keys, &self.owner_id)
            .await
            .map_err(|error| IntegrationError::new(error.status, error.message.clone()))?;
        let mut parsed = Vec::new();
        for entry in entries {
            let id = entry.get("id").and_then(Value::as_str);
            let origin = entry.get("origin").and_then(Value::as_str);
            let label = entry.get("label").and_then(Value::as_str);
            if let (Some(id), Some(origin), Some(label)) = (id, origin, label) {
                parsed.push((id.to_string(), origin.to_string(), label.to_string()));
            }
        }
        Ok(parsed)
    }

    pub async fn list(&self, refresh: bool) -> ServiceResult<Vec<Connection>> {
        let rows = self.connection_rows().await?;
        let browser_accounts = self.browser_accounts().await?;
        let _ = self.provider_catalog().await;
        let catalog = self
            .state
            .service_catalog
            .lock()
            .await
            .clone()
            .unwrap_or_default();
        if refresh && self.provider.configured() {
            let mut guard = self.state.refreshing.lock().await;
            if !*guard {
                *guard = true;
                let snapshot = rows.clone();
                let pool = self.pool.clone();
                let provider = self.provider.clone();
                let owner_id = self.owner_id.clone();
                let events = self.events.clone();
                let state = self.state.clone();
                tokio::spawn(async move {
                    refresh_accounts_task(&pool, &provider, &owner_id, &events, snapshot).await;
                    *state.refreshing.lock().await = false;
                });
            }
        }
        let mut services: Vec<String> = Vec::new();
        for builtin in nod_ports::BUILTIN_SERVICES {
            services.push(builtin.slug.to_string());
        }
        for row in rows.iter().filter(|row| row.account_id.is_some()) {
            if !services.contains(&row.slug) {
                services.push(row.slug.clone());
            }
        }
        let mut result: Vec<Connection> = Vec::new();
        for slug in &services {
            let service = self.service_info(slug, catalog.get(slug));
            if slug == "notion_mcp" {
                for row in rows
                    .iter()
                    .filter(|row| row.slug == *slug && row.account_id.is_some())
                {
                    result.push(Connection {
                        slug: slug.clone(),
                        name: "Notion MCP".to_string(),
                        status: "disconnected".to_string(),
                        connection_id: Some(row.id.to_string()),
                        account_id: row.account_id.clone(),
                        account_name: row.account_name.clone(),
                        account_email: row.account_email.clone(),
                        disconnect_pending: Some(row.revoked),
                        reconnect_required: Some(true),
                        can_reconnect: Some(false),
                        description: "This older Notion MCP connection cannot read pages. Connect Notion again, then remove this connection in Apps.".to_string(),
                        ..Connection::base(slug, &service)
                    });
                }
                continue;
            }
            let accounts: Vec<&ConnectionRow> = rows
                .iter()
                .filter(|row| row.slug == *slug && row.account_id.is_some())
                .collect();
            let entries: Vec<Option<&ConnectionRow>> = if accounts.is_empty() {
                vec![None]
            } else {
                accounts.into_iter().map(Some).collect()
            };
            for row in entries {
                let changed = row.is_some_and(|row| !self.configuration_matches(row));
                let active = row.is_some_and(|row| !row.revoked && row.account_active && !changed);
                let supported = self.supports_watch(slug);
                let requested = supported && row.is_some_and(|r| r.watch_requested);
                let polling_supported = self.inbox_polled(slug);
                let polling_active = row.is_some_and(|r| {
                    polling_supported
                        && r.inbox_checked_at.is_some_and(|checked| {
                            !r.inbox_failed
                                && checked
                                    > time::OffsetDateTime::now_utc() - time::Duration::seconds(360)
                        })
                });
                let triggers_active = active
                    && requested
                    && !row.is_some_and(|r| r.inbox_reconnect_required)
                    && row.is_some_and(|r| {
                        (r.triggers_enabled && r.trigger_id.is_some()) || polling_active
                    });
                let mut entry = Connection::base(slug, &service);
                entry.status = if !self.provider.configured()
                    || (row.is_none() && !self.supports_service_cached(slug, &catalog))
                {
                    "not_configured".to_string()
                } else if active {
                    "connected".to_string()
                } else {
                    "disconnected".to_string()
                };
                if let Some(row) = row {
                    entry.connection_id = Some(row.id.to_string());
                    entry.account_id = row.account_id.clone();
                    entry.disconnect_pending = Some(row.revoked);
                    entry.reconnect_required = Some(changed || row.inbox_reconnect_required);
                    entry.can_reconnect = Some(
                        !row.revoked
                            && self.provider.configured()
                            && (row
                                .account_email
                                .as_deref()
                                .and_then(normalized_email)
                                .is_some()
                                || (!changed && self.provider.supports_reconnect(slug))),
                    );
                    entry.account_name = row.account_name.clone();
                    entry.account_email = row.account_email.clone();
                    entry.checked_at = row.account_checked_at.map(iso_millis);
                }
                entry.triggers_enabled = requested;
                entry.triggers_active = Some(triggers_active);
                entry.trigger_status = Some(
                    if !requested {
                        "disabled"
                    } else if triggers_active {
                        "active"
                    } else if (!self.provider.webhooks_configured() && !polling_supported)
                        || row.is_some_and(|r| r.inbox_failed)
                    {
                        "unavailable"
                    } else {
                        "pending"
                    }
                    .to_string(),
                );
                entry.supports_triggers = supported;
                entry.description = if changed {
                    "Nod's app connection settings changed since this account was connected. Connect it again to use it.".to_string()
                } else if row.is_some_and(|r| r.inbox_reconnect_required) {
                    "Inbox history expired. Reconnect this account to resume new email updates. Review the missing interval separately; reconnecting does not recover it.".to_string()
                } else {
                    service.description.clone()
                };
                result.push(entry);
            }
        }
        for (id, origin, label) in browser_accounts {
            let (slug, name) = browser_service(&origin);
            result.push(Connection {
                slug,
                name,
                logo_url: None,
                categories: None,
                direct: false,
                status: "connected".to_string(),
                connection_id: Some(id.clone()),
                account_id: None,
                account_name: Some(label),
                account_email: None,
                checked_at: None,
                disconnect_pending: None,
                reconnect_required: None,
                can_reconnect: None,
                triggers_enabled: false,
                triggers_active: None,
                trigger_status: None,
                supports_triggers: false,
                description: String::new(),
                access_paths: vec![json!({
                    "id": id,
                    "kind": "browser",
                    "endpoint": origin,
                })],
                saved_login: true,
            });
        }
        Ok(result)
    }
}

fn browser_service(origin: &str) -> (String, String) {
    let parsed = url::Url::parse(origin);
    let (hostname, url_origin) = match &parsed {
        Ok(url) => (
            url.host_str().unwrap_or_default().to_string(),
            url.origin().ascii_serialization(),
        ),
        Err(_) => (String::new(), origin.to_string()),
    };
    // Approximate tldts getDomain (registrable domain):
    // last two labels, or the hostname itself for IPs and
    // single-label hosts.
    let labels: Vec<&str> = hostname
        .split('.')
        .filter(|label| !label.is_empty())
        .collect();
    let name = if labels.len() <= 2 || hostname.parse::<std::net::IpAddr>().is_ok() {
        hostname.clone()
    } else {
        labels[labels.len() - 2..].join(".")
    };
    let cleaned: String = name
        .chars()
        .map(|ch| if ch.is_ascii_alphanumeric() { ch } else { '-' })
        .collect::<String>()
        .to_lowercase();
    let cleaned = utf16_slice(&cleaned, 40);
    let digest = sha256_hex(&url_origin);
    (format!("browser-{cleaned}-{}", &digest[..12]), name)
}

fn utf16_slice(text: &str, limit: usize) -> String {
    let mut used = 0usize;
    let mut out = String::new();
    for ch in text.chars() {
        let width = ch.len_utf16();
        if used + width > limit {
            break;
        }
        used += width;
        out.push(ch);
    }
    out
}

async fn refresh_accounts_task(
    pool: &PgPool,
    provider: &Arc<dyn IntegrationProvider>,
    owner_id: &str,
    events: &EventBus,
    rows: Vec<ConnectionRow>,
) {
    let pending: Vec<ConnectionRow> = rows
        .into_iter()
        .filter(|row| {
            row.account_id.is_some()
                && row.slug != "notion_mcp"
                && !row.revoked
                && row.provider_id == provider.id()
                && provider.configured()
                && match provider.configuration_id() {
                    None => true,
                    Some(configured) => {
                        row.configuration_id.as_deref() == Some(configured.as_str())
                    }
                }
                && row.account_checked_at.is_none_or(|checked| {
                    checked < time::OffsetDateTime::now_utc() - time::Duration::seconds(60)
                })
        })
        .collect();
    let queue = Arc::new(TokioMutex::new(
        pending
            .into_iter()
            .collect::<std::collections::VecDeque<_>>(),
    ));
    let workers = 4usize.min(queue.lock().await.len());
    let mut handles = Vec::new();
    for _ in 0..workers {
        let queue = queue.clone();
        let pool = pool.clone();
        let provider = provider.clone();
        let owner_id = owner_id.to_string();
        let events = events.clone();
        handles.push(tokio::spawn(async move {
            loop {
                let row = queue.lock().await.pop_front();
                let Some(row) = row else { break };
                let account_id = row.account_id.clone().unwrap_or_default();
                let operation = provider.inspect_account(&account_id, &owner_id, false);
                let outcome = tokio::time::timeout(Duration::from_secs(10), operation).await;
                match outcome {
                    Ok(Ok(remote)) => {
                        let active = remote.active && remote.service == row.slug;
                        let _ = sqlx::query(
                            "UPDATE app_connections SET account_active=$4,                             account_name=COALESCE($5,account_name),                             account_email=COALESCE($6,account_email),account_checked_at=now()                              WHERE id=$1 AND owner_id=$2 AND provider_id=$3 AND account_id=$7 AND NOT revoked",
                        )
                        .bind(row.id)
                        .bind(&owner_id)
                        .bind(&row.provider_id)
                        .bind(active)
                        .bind(&remote.account_name)
                        .bind(&remote.account_email)
                        .bind(&account_id)
                        .execute(&pool)
                        .await;
                        if active != row.account_active
                            || remote.account_name.as_deref() != row.account_name.as_deref()
                            || remote.account_email.as_deref() != row.account_email.as_deref()
                        {
                            events.refresh();
                        }
                    }
                    _ => {
                        let _ = sqlx::query(
                            "UPDATE app_connections SET account_checked_at=now()                              WHERE id=$1 AND owner_id=$2 AND provider_id=$3 AND account_id=$4 AND NOT revoked",
                        )
                        .bind(row.id)
                        .bind(&owner_id)
                        .bind(&row.provider_id)
                        .bind(&account_id)
                        .execute(&pool)
                        .await;
                    }
                }
            }
        }));
    }
    for handle in handles {
        let _ = handle.await;
    }
}

impl Integrations {
    pub async fn catalog(&self) -> ServiceResult<Vec<Connection>> {
        let services = self.provider_catalog().await?;
        let mut entries: Vec<IntegrationServiceInfo> = services.values().cloned().collect();
        let featured_rank = |slug: &str| -> usize {
            nod_ports::BUILTIN_SERVICES
                .iter()
                .position(|builtin| builtin.slug == slug)
                .unwrap_or(nod_ports::BUILTIN_SERVICES.len())
        };
        entries.sort_by(|left, right| {
            featured_rank(&left.slug)
                .cmp(&featured_rank(&right.slug))
                .then_with(|| left.name.cmp(&right.name))
        });
        Ok(entries
            .iter()
            .map(|entry| {
                let info = self.service_info(&entry.slug, Some(entry));
                let mut connection = Connection::base(&entry.slug, &info);
                connection.status = "disconnected".to_string();
                connection.triggers_enabled = false;
                connection.supports_triggers = self.supports_watch(&entry.slug);
                connection.description = info.description.clone();
                connection
            })
            .collect())
    }

    pub async fn connected_apps(
        &self,
        with_account: bool,
    ) -> ServiceResult<Vec<nod_ports::ConnectedApp>> {
        let listed = self.list(false).await?;
        Ok(listed
            .into_iter()
            .filter(|connection| connection.status == "connected" && !connection.saved_login)
            .map(|connection| {
                let mut access: Vec<String> = Vec::new();
                for path in &connection.access_paths {
                    if let Some(kind) = path.get("kind").and_then(Value::as_str)
                        && !access.iter().any(|existing| existing == kind)
                    {
                        access.push(kind.to_string());
                    }
                }
                if access.is_empty() {
                    access.push("api".to_string());
                }
                nod_ports::ConnectedApp {
                    slug: utf16_slice(&connection.slug, 100),
                    name: utf16_slice(&connection.name, 150),
                    status: connection.status.clone(),
                    connection_id: connection.connection_id.clone(),
                    account_name: connection
                        .account_name
                        .as_deref()
                        .map(|text| utf16_slice(text, 150)),
                    account_email: connection
                        .account_email
                        .as_deref()
                        .map(|text| utf16_slice(text, 320)),
                    access,
                    supports_triggers: connection.supports_triggers,
                    triggers_enabled: Some(connection.triggers_enabled),
                    trigger_status: connection.trigger_status.clone(),
                    checked_at: connection.checked_at.clone(),
                    account_id: with_account
                        .then(|| connection.account_id.clone())
                        .flatten(),
                }
            })
            .collect())
    }

    pub async fn analytics_connections(&self) -> ServiceResult<Vec<String>> {
        let rows = self.connection_rows().await?;
        Ok(rows
            .iter()
            .filter(|row| {
                row.account_id.is_some()
                    && row.account_active
                    && !row.revoked
                    && self.configuration_matches(row)
            })
            .map(|row| row.slug.clone())
            .collect())
    }

    pub async fn binding(&self, connection_id: &str) -> ServiceResult<Option<String>> {
        let id: Uuid = connection_id
            .parse()
            .map_err(|_| service_error(500, "Invalid connection id."))?;
        let Some(row) = self.row_by_id(None, id).await? else {
            return Ok(None);
        };
        if row.account_id.is_some()
            && !row.revoked
            && row.account_active
            && self.configuration_matches(&row)
        {
            Ok(Some(
                json!([
                    row.account_id,
                    row.provider_id,
                    row.configuration_id,
                    row.watch_revision,
                ])
                .to_string(),
            ))
        } else {
            Ok(None)
        }
    }

    pub async fn icon(&self, connection_id: &str) -> ServiceResult<Option<(Vec<u8>, String)>> {
        let Some(icons) = &self.icons else {
            return Ok(None);
        };
        if connection_id.parse::<Uuid>().is_err() {
            return Ok(None);
        }
        let listed = self.list(false).await?;
        let Some(connection) = listed
            .iter()
            .find(|entry| entry.connection_id.as_deref() == Some(connection_id))
        else {
            return Ok(None);
        };
        let endpoint = connection
            .access_paths
            .iter()
            .find(|path| path.get("kind").and_then(Value::as_str) != Some("cli"))
            .and_then(|path| path.get("endpoint"))
            .and_then(Value::as_str);
        let Some(endpoint) = endpoint else {
            return Ok(None);
        };
        let Ok(url) = url::Url::parse(endpoint) else {
            return Ok(None);
        };
        if url.scheme() != "https" || !url.username().is_empty() || url.password().is_some() {
            return Ok(None);
        }
        Ok(icons
            .icon(&url.origin().ascii_serialization())
            .await
            .map(|icon| (icon.bytes, icon.mime_type)))
    }
}

const CALLBACK_LIFETIME_MS: i64 = 600_000;

fn valid_slug_schema(value: &str) -> bool {
    let mut chars = value.chars();
    matches!(chars.next(), Some(first) if first.is_ascii_lowercase())
        && value.len() <= 80
        && value
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
}

/// `serviceFailureReason` (analytics-connections.ts) over
/// the ports' typed errors.
#[allow(dead_code)] // used by the Phase 4 execution surface
fn service_failure_reason(error: &nod_ports::IntegrationError) -> &'static str {
    use nod_ports::ConnectionReason;
    let (reason, status) = match error {
        nod_ports::IntegrationError::Connection(connection) => {
            (Some(connection.reason), connection.status)
        }
        nod_ports::IntegrationError::Catalog(failure) => (Some(failure.reason), failure.status),
        _ => (None, None),
    };
    if let Some(reason) = reason {
        return match reason {
            ConnectionReason::Authorization => "authentication",
            ConnectionReason::Permission => "permission",
            ConnectionReason::RateLimit => "rate_limited",
            ConnectionReason::Timeout => "timeout",
            ConnectionReason::Unavailable => "unavailable",
            ConnectionReason::InvalidRequest => "invalid_request",
        };
    }
    match status.or_else(|| Some(error.status_code())) {
        Some(401) => "authentication",
        Some(403) => "permission",
        Some(429) => "rate_limited",
        Some(408) | Some(504) => "timeout",
        Some(400) | Some(404) | Some(409) | Some(422) => "invalid_request",
        Some(status) if (500..=599).contains(&status) => "unavailable",
        Some(503) => "unavailable",
        _ => "unknown",
    }
}

impl Integrations {
    fn track(
        &self,
        app: &str,
        status: &str,
        failure_reason: Option<&str>,
        step: Option<&str>,
        error_status: Option<u16>,
    ) {
        let public_app = valid_slug_schema(app);
        let resolved_app = if public_app { app } else { "custom" };
        if let Some(analytics) = &self.analytics {
            let mut properties = json!({
                "app": resolved_app,
                "connection_method": "managed_app",
                "status": status,
            });
            if let Some(reason) = failure_reason {
                properties["failure_reason"] = json!(reason);
            }
            analytics.capture(
                &self.owner_id,
                "connection_changed",
                &properties,
                crate::analytics::Delivery::default(),
            );
        }
        if status == "failed" {
            eprintln!(
                "{}",
                json!({
                    "event": "app_connection_failed",
                    "timestamp": now_iso(),
                    "app": resolved_app,
                    "step": step,
                    "status": error_status,
                    "reason": failure_reason,
                })
            );
        }
    }

    fn watch_expiry(&self, slug: String, hash: String) {
        let pool = self.pool.clone();
        let owner_id = self.owner_id.clone();
        let service = Arc::new(self.clone_for_spawn());
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis((CALLBACK_LIFETIME_MS + 1000) as u64)).await;
            let updated = sqlx::query(
                "UPDATE app_connections SET callback_timeout_recorded=true \
                 WHERE owner_id=$1 AND callback_hash=$2 AND callback_claim_id IS NULL \
                 AND callback_expires<=now() AND NOT callback_timeout_recorded",
            )
            .bind(&owner_id)
            .bind(&hash)
            .execute(&pool)
            .await;
            let updated = matches!(updated, Ok(result) if result.rows_affected() > 0);
            if updated {
                service.track(&slug, "failed", Some("timeout"), Some("sign_in"), None);
            }
        });
    }

    fn clone_for_spawn(&self) -> Integrations {
        Integrations {
            pool: self.pool.clone(),
            owner_id: self.owner_id.clone(),
            provider: self.provider.clone(),
            provider_id: self.provider_id.clone(),
            base_url: self.base_url.clone(),
            callback_return_to_window: self.callback_return_to_window,
            events: self.events.clone(),
            analytics: self.analytics.clone(),
            vault_keys: self.vault_keys.clone(),
            icons: self.icons.clone(),
            state: self.state.clone(),
        }
    }

    async fn protected_callback(&self, row: &ConnectionRow) -> bool {
        let Some(claim_id) = &row.callback_claim_id else {
            return false;
        };
        !row.expired
            || self
                .state
                .active_callback_claims
                .lock()
                .await
                .contains(claim_id)
    }

    async fn discard_reconnect(&self, row: &ConnectionRow) {
        self.discard_reconnect_account(row, row.pending_account_id.as_deref())
            .await;
    }

    async fn discard_reconnect_account(&self, row: &ConnectionRow, account_id: Option<&str>) {
        let Some(account_id) = account_id else {
            return;
        };
        if row.account_id.as_deref() == Some(account_id) {
            return;
        }
        let Some(provider) = self.row_provider(row) else {
            return;
        };
        let retained: Option<(i32,)> = sqlx::query_as(
            "SELECT 1 FROM app_connections WHERE owner_id=$1 AND provider_id=$2 \
             AND (account_id=$3 OR pending_account_id=$3) LIMIT 1",
        )
        .bind(&self.owner_id)
        .bind(&row.provider_id)
        .bind(account_id)
        .fetch_optional(&self.pool)
        .await
        .ok()
        .flatten();
        if retained.is_none() {
            let _ = provider
                .delete_account(account_id, Some(&self.owner_id))
                .await;
        }
    }

    pub async fn connect(
        &self,
        slug: &str,
        return_to: &str,
        turn_id: Option<Uuid>,
        replacement: Option<&ConnectionRow>,
    ) -> ServiceResult<(String, Option<String>)> {
        if slug == "notion_mcp" {
            return Err(service_error(
                409,
                "This older Notion MCP connection cannot read pages. Connect Notion again, then remove this connection in Apps.",
            ));
        }
        self.require_service(slug).await?;
        let claims: Vec<String> = self
            .state
            .active_callback_claims
            .lock()
            .await
            .iter()
            .cloned()
            .collect();
        sqlx::query(
            "DELETE FROM app_connections WHERE owner_id=$1 AND account_id IS NULL \
             AND callback_expires<now() \
             AND (configuration_id IS NOT DISTINCT FROM $2 OR callback_expires<now()-interval '10 minutes') \
             AND (callback_claim_id IS NULL OR NOT (callback_claim_id=ANY($3::text[])))",
        )
        .bind(&self.owner_id)
        .bind(self.provider.configuration_id())
        .bind(&claims)
        .execute(&self.pool)
        .await?;
        let saved = self.connection_rows().await?;
        for row in saved.iter().filter(|row| row.slug == slug && !row.revoked) {
            if self.protected_callback(row).await {
                return Err(service_error(
                    409,
                    "This sign-in is finishing. Wait for its result before starting again.",
                ));
            }
        }
        let active_count = saved
            .iter()
            .filter(|row| {
                row.slug == slug
                    && row.account_id.is_some()
                    && !row.revoked
                    && self.configuration_matches(row)
            })
            .count();
        if active_count >= 10 {
            return Err(service_error(
                409,
                "This service supports up to ten connected accounts.",
            ));
        }
        let nonce = base64url_random_32();
        let hash = sha256_hex(&nonce);
        let callback_url = {
            let mut url = url::Url::parse(&format!(
                "{}/api/apps/callback",
                self.base_url.trim_end_matches('/')
            ))
            .map_err(|_| service_error(500, "The callback URL is invalid."))?;
            url.query_pairs_mut().append_pair("state", &nonce);
            url.to_string()
        };
        let configuration_id = self.provider.configuration_id();
        self.track(slug, "started", None, None, None);
        let attempt_result = async {
            let mut session: Option<Arc<dyn nod_ports::IntegrationSession>> = None;
            let provider = self.required_provider()?;
            if !provider.has_authorize() {
                let created = provider
                    .create_session(&self.owner_id, &Default::default())
                    .await
                    .map_err(port_error)?;
                session = Some(created);
            }
            let attempt = match &session {
                Some(session) => session.authorize(slug, &callback_url).await,
                None => provider.authorize(&self.owner_id, slug, &callback_url).await,
            }
            .map_err(port_error)?;
            if let Some(session) = &session {
                let _ = provider.delete_session(session.id()).await;
            }
            let redirect = url::Url::parse(&attempt.url)
                .map_err(|_| service_error(502, "The connection provider did not return a valid sign-in link."))?;
            if (redirect.scheme() != "https"
                && !provider.owns_connection_url(&attempt.url))
                || !redirect.username().is_empty()
                || redirect.password().is_some()
            {
                return Err(service_error(
                    502,
                    "The connection provider did not return a valid sign-in link.",
                ));
            }
            let mut discarded: Vec<ConnectionRow> = Vec::new();
            let mut tx = self.pool.begin().await?;
            let pending_rows = sqlx::query(AssertSqlSafe(format!(
                "{ROW_SELECT} WHERE owner_id=$1 AND slug=$2 AND callback_hash IS NOT NULL FOR UPDATE"
            )))
            .bind(&self.owner_id)
            .bind(slug)
            .fetch_all(tx.as_mut())
            .await?;
            let pending: Vec<ConnectionRow> =
                pending_rows.iter().map(ConnectionRow::from_row).collect();
            for row in &pending {
                if self.protected_callback(row).await {
                    return Err(service_error(
                        409,
                        "This sign-in is finishing. Wait for its result before starting again.",
                    ));
                }
            }
            if let Some(replacement) = replacement {
                let current = sqlx::query(AssertSqlSafe(format!(
                    "{ROW_SELECT} WHERE id=$1 AND owner_id=$2 AND provider_id=$3 \
                     AND account_id=$4 AND configuration_id IS NOT DISTINCT FROM $5 AND NOT revoked FOR UPDATE"
                )))
                .bind(replacement.id)
                .bind(&self.owner_id)
                .bind(&replacement.provider_id)
                .bind(replacement.account_id.clone())
                .bind(&replacement.configuration_id)
                .fetch_optional(tx.as_mut())
                .await?;
                let current = current.as_ref().map(ConnectionRow::from_row);
                let valid = current.as_ref().is_some_and(|current| {
                    !self.configuration_matches(current)
                        && current.account_email == replacement.account_email
                });
                if !valid {
                    return Err(service_error(409, "This connected account changed. Try again."));
                }
                let removed = sqlx::query(AssertSqlSafe(format!(
                    "{ROW_SELECT} WHERE owner_id=$1 AND replaces_connection_id=$2 AND account_id IS NULL FOR UPDATE"
                )))
                .bind(&self.owner_id)
                .bind(replacement.id)
                .fetch_all(tx.as_mut())
                .await?;
                discarded = removed.iter().map(ConnectionRow::from_row).collect();
                sqlx::query(
                    "DELETE FROM app_connections WHERE owner_id=$1 AND replaces_connection_id=$2 AND account_id IS NULL",
                )
                .bind(&self.owner_id)
                .bind(replacement.id)
                .execute(tx.as_mut())
                .await?;
            }
            let link_hash = sha256_hex(redirect.as_str());
            sqlx::query(
                "INSERT INTO app_connections (owner_id,slug,pending_account_id,callback_hash,\
                 callback_expires,provider_id,callback_return_to,turn_id,setup_link_hash,\
                 callback_verifier,configuration_id,replaces_connection_id,pending_account_email) \
                 VALUES ($1,$2,$3,$4,now() + $13 * interval '1 millisecond',$5,$6,$7,$8,$9,$10,$11,$12)",
            )
            .bind(&self.owner_id)
            .bind(slug)
            .bind(&attempt.account_id)
            .bind(&hash)
            .bind(&self.provider_id)
            .bind(return_to)
            .bind(turn_id)
            .bind(&link_hash)
            .bind(&attempt.verification_secret)
            .bind(&configuration_id)
            .bind(replacement.map(|row| row.id))
            .bind(
                replacement
                    .and_then(|row| row.account_email.as_deref())
                    .and_then(normalized_email),
            )
            .bind(CALLBACK_LIFETIME_MS)
            .execute(tx.as_mut())
            .await?;
            sqlx::query(
                "INSERT INTO app_setup_links(owner_id,link_hash,slug) VALUES($1,$2,$3) ON CONFLICT DO NOTHING",
            )
            .bind(&self.owner_id)
            .bind(&link_hash)
            .bind(slug)
            .execute(tx.as_mut())
            .await?;
            if self.provider.configuration_id() != configuration_id {
                return Err(service_error(
                    409,
                    "Your app connection changed while this was starting. Try again.",
                ));
            }
            tx.commit().await?;
            for previous in &discarded {
                self.discard_reconnect(previous).await;
            }
            self.watch_expiry(slug.to_string(), hash.clone());
            Ok((
                attempt.url.clone(),
                (return_to == "window" || return_to == "desktop").then_some(nonce.clone()),
            ))
        }
        .await;
        match attempt_result {
            Ok(value) => Ok(value),
            Err(error) => {
                let reason = error_status_reason(&error);
                self.track(
                    slug,
                    "failed",
                    Some(reason),
                    Some("start"),
                    Some(error.status_code),
                );
                Err(error)
            }
        }
    }
}

fn port_error(error: nod_ports::IntegrationError) -> IntegrationError {
    IntegrationError::new(error.status_code(), error.to_string())
}

fn error_status_reason(error: &IntegrationError) -> &'static str {
    match error.status_code {
        401 => "authentication",
        403 => "permission",
        429 => "rate_limited",
        408 | 504 => "timeout",
        400 | 404 | 409 | 422 => "invalid_request",
        500..=599 => "unavailable",
        _ => "unknown",
    }
}

const UNVERIFIED_ACCOUNT: &str = "Nod can't confirm this is the same account, so it can't reconnect it in place. Connect the app again as a new connection; the old one stays in Apps until you remove it.";
const RETIRED_NOTION_MESSAGE: &str = "This older Notion MCP connection cannot read pages. Connect Notion again, then remove this connection in Apps.";

pub struct ReconnectOutcome {
    pub url: String,
    pub attempt: Option<String>,
    pub account_name: Option<String>,
    pub account_email: String,
}

impl Integrations {
    async fn clear_reconnect(
        &self,
        id: Uuid,
        hash: &str,
        claim_id: Option<&str>,
        expired_only: bool,
    ) -> ServiceResult<Option<ConnectionRow>> {
        let discarded = sqlx::query(
            "DELETE FROM app_connections WHERE id=$1 AND owner_id=$2 AND callback_hash=$3 \
             AND account_id IS NULL AND callback_claim_id IS NOT DISTINCT FROM $4 \
             AND (NOT $5::boolean OR callback_expires<=now()) RETURNING *",
        )
        .bind(id)
        .bind(&self.owner_id)
        .bind(hash)
        .bind(claim_id)
        .bind(expired_only)
        .fetch_all(&self.pool)
        .await?;
        if let Some(row) = discarded.first() {
            let row = ConnectionRow::from_row(row);
            self.discard_reconnect(&row).await;
            return Ok(Some(row));
        }
        let updated = sqlx::query(
            "WITH pending AS (\
             SELECT * FROM app_connections WHERE id=$1 AND owner_id=$2 AND callback_hash=$3 AND account_id IS NOT NULL \
             AND callback_claim_id IS NOT DISTINCT FROM $4 AND (NOT $5::boolean OR callback_expires<=now()) FOR UPDATE\
             ) UPDATE app_connections c SET pending_account_id=NULL,pending_account_email=NULL,pending_auth_config_id=NULL,\
             callback_hash=NULL,callback_claim_id=NULL,callback_verifier=NULL,callback_expires=NULL,setup_link_hash=NULL FROM pending \
             WHERE c.id=pending.id RETURNING pending.*",
        )
        .bind(id)
        .bind(&self.owner_id)
        .bind(hash)
        .bind(claim_id)
        .bind(expired_only)
        .fetch_all(&self.pool)
        .await?;
        let row = updated.first().map(ConnectionRow::from_row);
        if let Some(row) = &row {
            self.discard_reconnect(row).await;
        }
        Ok(row)
    }

    pub async fn abandon_setup(&self, link_hash: &str, reason: &str) -> ServiceResult<bool> {
        let rows = sqlx::query(AssertSqlSafe(format!(
            "{ROW_SELECT} WHERE owner_id=$1 AND setup_link_hash=$2 \
             AND callback_hash IS NOT NULL AND callback_claim_id IS NULL"
        )))
        .bind(&self.owner_id)
        .bind(link_hash)
        .fetch_all(&self.pool)
        .await?;
        let mut abandoned = false;
        for raw in &rows {
            let row = ConnectionRow::from_row(raw);
            let Some(hash) = row.callback_hash.clone() else {
                continue;
            };
            if let Some(cleared) = self.clear_reconnect(row.id, &hash, None, false).await? {
                if !cleared.callback_timeout_recorded {
                    self.track(&row.slug, "failed", Some(reason), Some("sign_in"), None);
                }
                abandoned = true;
            }
        }
        Ok(abandoned)
    }

    async fn select_connection(
        &self,
        slug: &str,
        connection_id: Option<&str>,
        include_revoked: bool,
    ) -> ServiceResult<ConnectionRow> {
        let rows = self.connection_rows().await?;
        let configured_id = self.provider.configuration_id();
        let _ = configured_id;
        let candidates: Vec<&ConnectionRow> = rows
            .iter()
            .filter(|row| {
                row.slug == slug
                    && row.account_id.is_some()
                    && (!row.revoked || include_revoked)
                    && ((row.account_active && self.configuration_matches(row)) || include_revoked)
            })
            .collect();
        if let Some(connection_id) = connection_id {
            let found = candidates
                .iter()
                .find(|row| row.id.to_string() == connection_id);
            return found
                .map(|row| (*row).clone())
                .ok_or_else(|| service_error(404, "This connected account is unavailable."));
        }
        if candidates.len() > 1 {
            return Err(service_error(
                409,
                "Choose an account using connectionId from the connection list.",
            ));
        }
        candidates.first().map(|row| (*row).clone()).ok_or_else(|| {
            let name = {
                let catalog = self
                    .state
                    .service_catalog
                    .try_lock()
                    .ok()
                    .and_then(|cache| cache.clone())
                    .unwrap_or_default();
                self.service_info(slug, catalog.get(slug)).name
            };
            service_error(409, &format!("Connect {name} in Apps first."))
        })
    }

    pub async fn reconnect(
        &self,
        slug: &str,
        connection_id: &str,
        return_to: &str,
        turn_id: Option<Uuid>,
    ) -> ServiceResult<ReconnectOutcome> {
        if slug == "notion_mcp" {
            return Err(service_error(409, RETIRED_NOTION_MESSAGE));
        }
        let row = self
            .select_connection(slug, Some(connection_id), true)
            .await?;
        if self.protected_callback(&row).await {
            return Err(service_error(
                409,
                "This sign-in is finishing. Wait for its result before starting again.",
            ));
        }
        if row.callback_claim_id.is_some() && row.callback_hash.is_some() {
            self.clear_reconnect(
                row.id,
                row.callback_hash.as_deref().unwrap_or_default(),
                row.callback_claim_id.as_deref(),
                true,
            )
            .await?;
        }
        if !self.configuration_matches(&row) {
            if row.revoked
                || row
                    .account_email
                    .as_deref()
                    .and_then(normalized_email)
                    .is_none()
            {
                return Err(service_error(409, UNVERIFIED_ACCOUNT));
            }
            let (url, attempt) = self.connect(slug, return_to, turn_id, Some(&row)).await?;
            return Ok(ReconnectOutcome {
                url,
                attempt,
                account_name: row.account_name.clone(),
                account_email: row
                    .account_email
                    .as_deref()
                    .and_then(normalized_email)
                    .unwrap_or_default(),
            });
        }
        let provider = self
            .row_provider(&row)
            .ok_or_else(|| service_error(503, "This connection provider is unavailable."))?;
        if row.revoked || !provider.configured() || !provider.supports_reconnect(slug) {
            return Err(service_error(
                409,
                "This account cannot be reconnected. Add an account separately.",
            ));
        }
        let account_id = row.account_id.clone().unwrap_or_default();
        let mut email = row.account_email.as_deref().and_then(normalized_email);
        if email.is_none() {
            let original = provider
                .inspect_account(&account_id, &self.owner_id, false)
                .await
                .map_err(port_error)?;
            if original.active && original.service == slug {
                email = original.account_email.as_deref().and_then(normalized_email);
            }
        }
        let Some(email) = email else {
            return Err(service_error(409, UNVERIFIED_ACCOUNT));
        };
        let nonce = base64url_random_32();
        let hash = sha256_hex(&nonce);
        let callback_url = {
            let mut url = url::Url::parse(&format!(
                "{}/api/apps/callback",
                self.base_url.trim_end_matches('/')
            ))
            .map_err(|_| service_error(500, "The callback URL is invalid."))?;
            url.query_pairs_mut().append_pair("state", &nonce);
            url.to_string()
        };
        let claims: Vec<String> = self
            .state
            .active_callback_claims
            .lock()
            .await
            .iter()
            .cloned()
            .collect();
        let reserved = sqlx::query(
            "WITH previous AS (\
             SELECT * FROM app_connections WHERE id=$1 AND owner_id=$2 AND provider_id=$3 AND account_id=$4 AND NOT revoked \
             AND (callback_claim_id IS NULL OR callback_expires<=now()) \
             AND (callback_claim_id IS NULL OR NOT (callback_claim_id=ANY($9::text[]))) FOR UPDATE\
             ) UPDATE app_connections c SET pending_account_id=NULL,pending_account_email=$6,pending_auth_config_id=NULL,\
             callback_hash=$5,callback_claim_id=NULL,callback_verifier=NULL,callback_expires=now()+$10 * interval '1 millisecond',callback_timeout_recorded=false,callback_return_to=$7,setup_link_hash=NULL,turn_id=$8 \
             FROM previous WHERE c.id=previous.id RETURNING previous.*",
        )
        .bind(row.id)
        .bind(&self.owner_id)
        .bind(&row.provider_id)
        .bind(&account_id)
        .bind(&hash)
        .bind(&email)
        .bind(return_to)
        .bind(turn_id)
        .bind(&claims)
        .bind(CALLBACK_LIFETIME_MS)
        .fetch_all(&self.pool)
        .await?;
        let Some(reserved_row) = reserved.first().map(ConnectionRow::from_row) else {
            return Err(service_error(
                409,
                "This connected account changed. Try again.",
            ));
        };
        self.discard_reconnect(&reserved_row).await;
        self.track(slug, "started", None, None, None);
        let mut attempted_id: Option<String> = None;
        let attempt = async {
            let attempt = provider
                .reconnect_account(&self.owner_id, slug, &account_id, &callback_url)
                .await
                .map_err(port_error)?;
            if attempt.account_id.is_empty() || utf16_len(&attempt.account_id) > 200 {
                return Err(service_error(500, "Invalid reconnect attempt."));
            }
            if attempt.auth_config_id.is_empty() || utf16_len(&attempt.auth_config_id) > 200 {
                return Err(service_error(500, "Invalid reconnect attempt."));
            }
            attempted_id = Some(attempt.account_id.clone());
            let redirect = url::Url::parse(&attempt.url).map_err(|_| {
                service_error(502, "The connection provider did not return a valid sign-in link.")
            })?;
            if (redirect.scheme() != "https" && !provider.owns_connection_url(&attempt.url))
                || !redirect.username().is_empty()
                || redirect.password().is_some()
            {
                return Err(service_error(
                    502,
                    "The connection provider did not return a valid sign-in link.",
                ));
            }
            let link_hash = sha256_hex(redirect.as_str());
            let saved = sqlx::query(
                "UPDATE app_connections SET pending_account_id=$6,pending_auth_config_id=$7,\
                 setup_link_hash=$8,callback_verifier=$9 \
                 WHERE id=$1 AND owner_id=$2 AND provider_id=$3 AND account_id=$4 AND callback_hash=$5 AND NOT revoked",
            )
            .bind(row.id)
            .bind(&self.owner_id)
            .bind(&row.provider_id)
            .bind(&account_id)
            .bind(&hash)
            .bind(&attempt.account_id)
            .bind(&attempt.auth_config_id)
            .bind(&link_hash)
            .bind(&attempt.verification_secret)
            .execute(&self.pool)
            .await?;
            if saved.rows_affected() == 0 {
                return Err(service_error(
                    409,
                    "This connection attempt was replaced. Use the newest sign-in link.",
                ));
            }
            sqlx::query(
                "INSERT INTO app_setup_links(owner_id,link_hash,slug) VALUES($1,$2,$3) ON CONFLICT DO NOTHING",
            )
            .bind(&self.owner_id)
            .bind(&link_hash)
            .bind(slug)
            .execute(&self.pool)
            .await?;
            self.watch_expiry(slug.to_string(), hash.clone());
            Ok(ReconnectOutcome {
                url: attempt.url.clone(),
                attempt: (return_to == "window" || return_to == "desktop")
                    .then_some(nonce.clone()),
                account_name: row.account_name.clone(),
                account_email: email.clone(),
            })
        }
        .await;
        match attempt {
            Ok(outcome) => Ok(outcome),
            Err(error) => {
                let cleared = self
                    .clear_reconnect(row.id, &hash, None, false)
                    .await
                    .unwrap_or(None);
                if let Some(attempted) = &attempted_id
                    && cleared
                        .as_ref()
                        .and_then(|row| row.pending_account_id.as_deref())
                        != Some(attempted.as_str())
                {
                    self.discard_reconnect_account(&row, Some(attempted)).await;
                }
                self.track(
                    slug,
                    "failed",
                    Some(error_status_reason(&error)),
                    Some("reconnect"),
                    Some(error.status_code),
                );
                Err(error)
            }
        }
    }
}

impl Integrations {
    pub async fn complete_connection(
        &self,
        query: &Value,
        pending: &ConnectionRow,
    ) -> ServiceResult<String> {
        let provider = self
            .row_provider(pending)
            .ok_or_else(|| service_error(503, "This connection provider is unavailable."))?;
        let has_original = pending.account_id.is_some() || pending.replaces_connection_id.is_some();
        let pending_info = PendingConnection {
            slug: pending.slug.clone(),
            account_id: pending
                .pending_account_id
                .clone()
                .or_else(|| pending.account_id.clone()),
            callback_hash: pending.callback_hash.clone(),
            configuration_id: pending.configuration_id.clone(),
            original_email: has_original.then(|| pending.pending_account_email.clone()),
            original_auth_config_id: pending
                .account_id
                .is_some()
                .then(|| pending.pending_auth_config_id.clone())
                .flatten(),
            verify_owner: has_original,
        };
        let verified_seen: Arc<std::sync::Mutex<Option<String>>> =
            Arc::new(std::sync::Mutex::new(None));
        let seen_clone = verified_seen.clone();
        let hook = move |account_id: String| {
            *seen_clone.lock().expect("verified lock") = Some(account_id);
        };
        let verified = verify_integration_completion(
            query,
            provider.as_ref(),
            &self.owner_id,
            &pending_info,
            Some(&hook),
        )
        .await;
        let verified_account = verified_seen.lock().expect("verified lock").clone();
        if let (Some(verified_id), Some(pending_id)) =
            (verified_account, pending.pending_account_id.as_ref())
            && verified_id != *pending_id
        {
            self.discard_reconnect_account(pending, Some(&verified_id))
                .await;
        }
        let verified = verified?;
        let mut connected_id = pending.id;
        let mut tx = self.pool.begin().await?;
        if let Some(replaces_id) = pending.replaces_connection_id {
            let replacement = sqlx::query(
                "SELECT * FROM app_connections WHERE id=$1 AND owner_id=$2 AND slug=$3 AND NOT revoked FOR UPDATE",
            )
            .bind(replaces_id)
            .bind(&self.owner_id)
            .bind(&pending.slug)
            .fetch_optional(tx.as_mut())
            .await?;
            let valid = replacement.as_ref().is_some_and(|raw| {
                let replacement = ConnectionRow::from_row(raw);
                replacement.account_id.is_some()
                    && !self.configuration_matches(&replacement)
                    && replacement
                        .account_email
                        .as_deref()
                        .and_then(normalized_email)
                        == pending
                            .pending_account_email
                            .as_deref()
                            .and_then(normalized_email)
            });
            if !valid {
                return Err(service_error(
                    409,
                    "This connected account changed. Start sign-in again.",
                ));
            }
        }
        let claimed = sqlx::query(
            "SELECT * FROM app_connections WHERE id=$1 AND owner_id=$2 AND provider_id=$3 \
             AND callback_hash=$4 AND callback_expires>now() AND pending_account_id=$5 \
             AND account_id IS NOT DISTINCT FROM $6 AND callback_claim_id=$7 AND NOT revoked FOR UPDATE",
        )
        .bind(pending.id)
        .bind(&self.owner_id)
        .bind(&pending.provider_id)
        .bind(&verified.state_hash)
        .bind(&pending.pending_account_id)
        .bind(&pending.account_id)
        .bind(&pending.callback_claim_id)
        .fetch_optional(tx.as_mut())
        .await?;
        let Some(claimed_raw) = claimed else {
            return Err(service_error(409, "This connection link was already used."));
        };
        if let Some(link_hash) = &pending.setup_link_hash {
            sqlx::query(
                "INSERT INTO app_setup_completions (owner_id,link_hash) VALUES ($1,$2) ON CONFLICT DO NOTHING",
            )
            .bind(&self.owner_id)
            .bind(link_hash)
            .execute(tx.as_mut())
            .await?;
        }
        let existing_rows = sqlx::query(
            "SELECT * FROM app_connections WHERE owner_id=$1 AND provider_id=$2 AND account_id=$3 AND id<>$4 FOR UPDATE",
        )
        .bind(&self.owner_id)
        .bind(&pending.provider_id)
        .bind(&verified.account_id)
        .bind(pending.id)
        .fetch_all(tx.as_mut())
        .await?;
        let existing: Vec<ConnectionRow> =
            existing_rows.iter().map(ConnectionRow::from_row).collect();
        if pending.account_id.is_some() || pending.replaces_connection_id.is_some() {
            let previous = if let Some(replaces_id) = pending.replaces_connection_id {
                let raw = sqlx::query("SELECT * FROM app_connections WHERE id=$1 AND owner_id=$2")
                    .bind(replaces_id)
                    .bind(&self.owner_id)
                    .fetch_optional(tx.as_mut())
                    .await?;
                raw.as_ref()
                    .map(ConnectionRow::from_row)
                    .unwrap_or_else(|| pending.clone())
            } else {
                pending.clone()
            };
            connected_id = previous.id;
            if existing.iter().any(|item| item.id != connected_id) {
                return Err(service_error(
                    409,
                    "This account is already saved as another connection.",
                ));
            }
            sqlx::query(
                "UPDATE app_connections SET account_id=$4,pending_account_id=NULL,pending_account_email=NULL,pending_auth_config_id=NULL,\
                 callback_hash=NULL,callback_claim_id=NULL,callback_verifier=NULL,callback_expires=NULL,setup_link_hash=NULL,replaces_connection_id=NULL,account_active=true,account_checked_at=now(),account_name=$2,account_email=$3,\
                 trigger_id=NULL,triggers_enabled=false,watch_attempted=false,watch_attempted_at=NULL,watch_failures=0,watch_retry_at=NULL,\
                 watch_revision=watch_revision+1,inbox_cursor=NULL,inbox_poll_at=NULL,inbox_claim_id=NULL,inbox_checked_at=NULL,inbox_failed=false,inbox_reconnect_required=false,\
                 provider_id=$5,configuration_id=$6,turn_id=$7 WHERE id=$1 AND owner_id=$8",
            )
            .bind(connected_id)
            .bind(verified.account_name.clone().or_else(|| previous.account_name.clone()))
            .bind(&verified.account_email)
            .bind(&verified.account_id)
            .bind(&pending.provider_id)
            .bind(&pending.configuration_id)
            .bind(pending.turn_id)
            .bind(&self.owner_id)
            .execute(tx.as_mut())
            .await?;
            sqlx::query(
                "UPDATE integration_events SET state='discarded' WHERE owner_id=$1 AND state IN ('queued','processing') \
                 AND (poll_connection_id=$2 OR (provider_id=$3 AND account_id=$4))",
            )
            .bind(&self.owner_id)
            .bind(connected_id)
            .bind(&previous.provider_id)
            .bind(&previous.account_id)
            .execute(tx.as_mut())
            .await?;
            if pending.replaces_connection_id.is_some() {
                sqlx::query("DELETE FROM app_connections WHERE id=$1 AND owner_id=$2")
                    .bind(pending.id)
                    .bind(&self.owner_id)
                    .execute(tx.as_mut())
                    .await?;
            }
        } else if let Some(existing_row) = existing.first() {
            connected_id = existing_row.id;
            sqlx::query("DELETE FROM app_connections WHERE id=$1")
                .bind(pending.id)
                .execute(tx.as_mut())
                .await?;
            sqlx::query(
                "UPDATE app_connections SET revoked=false,account_active=true,account_checked_at=now(),account_name=$2,account_email=$3,configuration_id=$4,\
                 watch_requested=true,watch_attempted=CASE WHEN trigger_id IS NULL THEN false ELSE watch_attempted END WHERE id=$1",
            )
            .bind(connected_id)
            .bind(&verified.account_name)
            .bind(&verified.account_email)
            .bind(&pending.configuration_id)
            .execute(tx.as_mut())
            .await?;
            if existing_row.revoked || existing_row.inbox_reconnect_required {
                sqlx::query(
                    "UPDATE app_connections SET watch_revision=watch_revision+1,inbox_cursor=NULL,inbox_poll_at=NULL,\
                     inbox_claim_id=NULL,inbox_checked_at=NULL,inbox_failed=false,inbox_reconnect_required=false WHERE id=$1",
                )
                .bind(connected_id)
                .execute(tx.as_mut())
                .await?;
                sqlx::query(
                    "UPDATE integration_events SET state='discarded' WHERE poll_connection_id=$1 AND owner_id=$2 AND state IN ('queued','processing')",
                )
                .bind(connected_id)
                .bind(&self.owner_id)
                .execute(tx.as_mut())
                .await?;
            }
        } else {
            sqlx::query(
                "UPDATE app_connections SET account_id=$4,pending_account_id=NULL,callback_hash=NULL,callback_claim_id=NULL,callback_verifier=NULL,setup_link_hash=NULL,\
                 callback_expires=NULL,revoked=false,account_active=true,account_checked_at=now(),account_name=$2,account_email=$3 WHERE id=$1",
            )
            .bind(pending.id)
            .bind(&verified.account_name)
            .bind(&verified.account_email)
            .bind(&verified.account_id)
            .execute(tx.as_mut())
            .await?;
        }
        // Writing-style seam is not ported yet (Phase 4 memory):
        // pending style stays null, matching the no-writing-style path.
        sqlx::query(
            "UPDATE app_connections SET writing_style_pending=$3::jsonb WHERE id=$1 AND owner_id=$2",
        )
        .bind(connected_id)
        .bind(&self.owner_id)
        .bind(Option::<String>::None)
        .execute(tx.as_mut())
        .await?;
        tx.commit().await?;
        self.events.refresh();
        self.track(&pending.slug, "connected", None, None, None);
        if pending.account_id.is_some() {
            if let Some(trigger) = ConnectionRow::from_row(&claimed_raw).trigger_id {
                let _ = provider.unsubscribe(&trigger).await;
            }
            if pending.account_id.as_deref() != Some(verified.account_id.as_str())
                && let Some(old_account) = pending.account_id.clone()
            {
                let _ = provider.delete_account(&old_account, None).await;
            }
        }
        if self.supports_watch(&pending.slug) {
            self.activate_watch(connected_id).await;
        }
        Ok(connected_id.to_string())
    }

    pub async fn disconnect(&self, slug: &str, connection_id: &str) -> ServiceResult<()> {
        let initial = self
            .select_connection(slug, Some(connection_id), true)
            .await?;
        let mut tx = self.pool.begin().await?;
        let current = sqlx::query(
            "SELECT * FROM app_connections WHERE id=$1 AND owner_id=$2 AND provider_id=$3 FOR UPDATE",
        )
        .bind(initial.id)
        .bind(&self.owner_id)
        .bind(&initial.provider_id)
        .fetch_optional(tx.as_mut())
        .await?;
        let Some(current_raw) = current else {
            return Err(service_error(404, "This connected account is unavailable."));
        };
        let row = ConnectionRow::from_row(&current_raw);
        sqlx::query(
            "UPDATE app_connections SET revoked=true,triggers_enabled=false,watch_requested=false,writing_style_pending=NULL,\
             callback_hash=NULL,callback_claim_id=NULL,callback_verifier=NULL,callback_expires=NULL,setup_link_hash=NULL,pending_account_email=NULL,pending_auth_config_id=NULL,\
             watch_revision=watch_revision+1,inbox_cursor=NULL,inbox_poll_at=NULL,inbox_claim_id=NULL,inbox_checked_at=NULL,inbox_failed=false,inbox_reconnect_required=false \
             WHERE id=$1 AND owner_id=$2 AND provider_id=$3",
        )
        .bind(row.id)
        .bind(&self.owner_id)
        .bind(&row.provider_id)
        .execute(tx.as_mut())
        .await?;
        sqlx::query(
            "UPDATE integration_events SET state='discarded' WHERE poll_connection_id=$1 AND owner_id=$2 AND state IN ('queued','processing')",
        )
        .bind(row.id)
        .bind(&self.owner_id)
        .execute(tx.as_mut())
        .await?;
        tx.commit().await?;
        if !row.revoked {
            self.track(&row.slug, "disconnected", None, None, None);
        }
        if let Some(provider) = self.row_provider(&row) {
            if let Some(trigger_id) = &row.trigger_id {
                provider.unsubscribe(trigger_id).await.map_err(port_error)?;
            }
            if let Some(account_id) = &row.account_id {
                self.revoke_account(&provider, account_id).await?;
            }
            if row.pending_account_id.is_some() && row.pending_account_id != row.account_id {
                provider
                    .delete_account(
                        row.pending_account_id.as_deref().unwrap_or_default(),
                        Some(&self.owner_id),
                    )
                    .await
                    .map_err(port_error)?;
            }
        }
        sqlx::query(
            "DELETE FROM app_connections WHERE id=$1 AND owner_id=$2 AND provider_id=$3 AND revoked AND account_id=$4",
        )
        .bind(row.id)
        .bind(&self.owner_id)
        .bind(&row.provider_id)
        .bind(&row.account_id)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn revoke_account(
        &self,
        provider: &Arc<dyn IntegrationProvider>,
        account_id: &str,
    ) -> ServiceResult<()> {
        let missing = |error: &nod_ports::IntegrationError| error.status_code() == 404;
        let operation = provider.delete_account(account_id, Some(&self.owner_id));
        match tokio::time::timeout(Duration::from_secs(10), operation).await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(error)) => {
                if !missing(&error) {
                    return Err(port_error(error));
                }
                let inspect = provider.inspect_account(account_id, &self.owner_id, false);
                match tokio::time::timeout(Duration::from_secs(10), inspect).await {
                    Ok(Ok(_)) => Err(port_error(error)),
                    Ok(Err(reason)) if missing(&reason) => Ok(()),
                    Ok(Err(reason)) => Err(port_error(reason)),
                    Err(_) => Err(port_error(error)),
                }
            }
            Err(_) => Err(service_error(500, "Account removal timed out.")),
        }
    }

    pub async fn activate_watch(&self, id: Uuid) {
        if !self.provider.configured() || !self.provider.webhooks_configured() {
            return;
        }
        let subscriptions = self.provider.supports_subscriptions();
        let claimed = sqlx::query(
            "UPDATE app_connections SET watch_attempted=true,watch_attempted_at=now(),watch_revision=watch_revision+1 \
             WHERE id=$1 AND owner_id=$2 AND provider_id=$3 \
             AND watch_requested AND (NOT watch_attempted OR watch_attempted_at IS NULL OR watch_attempted_at < now()-interval '5 minutes') \
             AND (watch_retry_at IS NULL OR watch_retry_at<=now()) AND NOT revoked AND account_id IS NOT NULL \
             AND trigger_id IS NULL AND slug=ANY($4::text[]) \
             AND ($5::text IS NULL OR configuration_id=$5) RETURNING *",
        )
        .bind(id)
        .bind(&self.owner_id)
        .bind(&self.provider_id)
        .bind(&subscriptions)
        .bind(self.provider.configuration_id())
        .fetch_optional(&self.pool)
        .await
        .ok()
        .flatten();
        let Some(claimed_raw) = claimed else {
            return;
        };
        let row = ConnectionRow::from_row(&claimed_raw);
        let account_id = row.account_id.clone().unwrap_or_default();
        let subscribe = self
            .provider
            .subscribe(&self.owner_id, &row.slug, &account_id);
        match tokio::time::timeout(Duration::from_secs(30), subscribe).await {
            Ok(Ok(trigger)) => {
                let saved = sqlx::query(
                    "UPDATE app_connections SET trigger_id=$2,triggers_enabled=true,watch_failures=0,watch_retry_at=NULL \
                     WHERE id=$1 AND owner_id=$3 AND provider_id=$4 AND watch_requested AND NOT revoked \
                     AND watch_revision=$5 AND trigger_id IS NULL \
                     AND ($6::text IS NULL OR configuration_id=$6)",
                )
                .bind(row.id)
                .bind(&trigger)
                .bind(&self.owner_id)
                .bind(&self.provider_id)
                .bind(row.watch_revision)
                .bind(self.provider.configuration_id())
                .execute(&self.pool)
                .await;
                let saved = matches!(saved, Ok(result) if result.rows_affected() > 0);
                if !saved {
                    let _ = self.provider.unsubscribe(&trigger).await;
                }
            }
            _ => {
                let _ = sqlx::query(
                    "UPDATE app_connections SET watch_attempted=false,watch_failures=watch_failures+1,\
                     watch_retry_at=now()+LEAST(3600,5*power(2,LEAST(watch_failures,10)))*interval '1 second' \
                     WHERE id=$1 AND owner_id=$2 AND provider_id=$3 AND watch_revision=$4 AND trigger_id IS NULL \
                     AND ($5::text IS NULL OR configuration_id=$5)",
                )
                .bind(row.id)
                .bind(&self.owner_id)
                .bind(&self.provider_id)
                .bind(row.watch_revision)
                .bind(self.provider.configuration_id())
                .execute(&self.pool)
                .await;
            }
        }
    }

    pub async fn sync_watches(&self) {
        let Ok(rows) = self.connection_rows().await else {
            return;
        };
        for row in rows.iter().filter(|row| {
            row.provider_id == self.provider_id
                && self.configuration_matches(row)
                && self
                    .provider
                    .supports_subscriptions()
                    .iter()
                    .any(|svc| svc == &row.slug)
                && row.watch_requested
                && !row.revoked
                && row.account_id.is_some()
                && row.trigger_id.is_none()
        }) {
            self.activate_watch(row.id).await;
        }
    }

    /// Schema and provider identity are initialized by the
    /// composition root / `db.rs`; nothing further to prime.
    pub async fn ready(&self) -> ServiceResult<()> {
        Ok(())
    }
}

fn base64url_random_32() -> String {
    let mut bytes = [0u8; 32];
    getrandom::fill(&mut bytes).expect("operating system randomness");
    let mut out = String::with_capacity(43);
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    for chunk in bytes.chunks(3) {
        let value = chunk
            .iter()
            .fold(0u32, |acc, byte| (acc << 8) | u32::from(*byte));
        let groups = chunk.len().saturating_mul(8).div_ceil(6);
        for index in (0..groups).rev() {
            out.push(ALPHABET[((value >> (index * 6)) & 63) as usize] as char);
        }
    }
    out
}

// ---- HTTP routes (registerRoutes) ----------------------------------------------

fn svc(state: &AppState) -> Result<Arc<Integrations>, IntegrationError> {
    state.integrations.clone().ok_or_else(|| {
        IntegrationError::new(
            503,
            "database not configured: set DATABASE_URL (see docker-compose.yaml)",
        )
    })
}

fn route_error(error: IntegrationError) -> Response {
    if error.internal {
        eprintln!(
            "{}",
            json!({
                "event": "connection_failed",
                "timestamp": now_iso(),
                "error": error.message,
            })
        );
    }
    let status = StatusCode::from_u16(error.status_code).unwrap_or(StatusCode::BAD_GATEWAY);
    (status, Json(json!({ "error": error.message }))).into_response()
}

fn bad_request() -> IntegrationError {
    IntegrationError::new(400, "Check the connection request.")
}

fn no_store(mut response: Response) -> Response {
    response.headers_mut().insert(
        axum::http::header::CACHE_CONTROL,
        axum::http::HeaderValue::from_static("no-store"),
    );
    response
}

fn strict_object<'a>(
    value: &'a Value,
    allowed: &[&str],
) -> Result<&'a JsonMap<String, Value>, IntegrationError> {
    let object = value.as_object().ok_or_else(bad_request)?;
    if object.keys().any(|key| !allowed.contains(&key.as_str())) {
        return Err(bad_request());
    }
    Ok(object)
}

fn hex64(value: &Value) -> Result<String, IntegrationError> {
    value
        .as_str()
        .filter(|text| {
            text.len() == 64
                && text
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        })
        .map(str::to_string)
        .ok_or_else(bad_request)
}

async fn list_handler(State(state): State<AppState>) -> Response {
    let service = match svc(&state) {
        Ok(service) => service,
        Err(error) => return route_error(error),
    };
    match service.list(true).await {
        Ok(connections) => Json(
            connections
                .into_iter()
                .filter(|connection| {
                    !connection
                        .access_paths
                        .iter()
                        .any(|path| path.get("kind").and_then(Value::as_str) == Some("browser"))
                })
                .collect::<Vec<_>>(),
        )
        .into_response(),
        Err(error) => route_error(error),
    }
}

async fn catalog_handler(State(state): State<AppState>) -> Response {
    match svc(&state) {
        Ok(service) => match service.catalog().await {
            Ok(catalog) => Json(catalog).into_response(),
            Err(error) => route_error(error),
        },
        Err(error) => route_error(error),
    }
}

async fn setup_status_handler(State(state): State<AppState>, Json(body): Json<Value>) -> Response {
    let service = match svc(&state) {
        Ok(service) => service,
        Err(error) => return route_error(error),
    };
    match setup_status(&service, &body).await {
        Ok(status) => no_store(Json(status).into_response()),
        Err(error) => route_error(error),
    }
}

async fn setup_status(
    service: &Integrations,
    body: &Value,
) -> Result<AppSetupStatus, IntegrationError> {
    let object = strict_object(body, &["hashes", "connectionIds", "pairingUrl"])?;
    let hashes_value = object.get("hashes").ok_or_else(bad_request)?;
    let hashes_array = hashes_value.as_array().ok_or_else(bad_request)?;
    if hashes_array.is_empty() || hashes_array.len() > 100 {
        return Err(bad_request());
    }
    let mut hashes: Vec<String> = Vec::new();
    for value in hashes_array {
        hashes.push(hex64(value)?);
    }
    let connection_ids: Vec<String> = match object.get("connectionIds") {
        None | Some(Value::Null) => Vec::new(),
        Some(Value::Array(items)) => {
            if items.len() > 100 {
                return Err(bad_request());
            }
            let mut ids = Vec::new();
            for item in items {
                let text = item.as_str().ok_or_else(bad_request)?;
                if text.parse::<Uuid>().is_err() {
                    // Discovered connection ids are opaque to this route;
                    // keep opaque strings, reject non-strings only.
                    if item.as_str().is_none() {
                        return Err(bad_request());
                    }
                }
                ids.push(text.to_string());
            }
            ids
        }
        Some(_) => return Err(bad_request()),
    };
    let _ = connection_ids;
    let pairing_url: Option<String> = match object.get("pairingUrl") {
        None | Some(Value::Null) => None,
        Some(Value::String(text)) => {
            if utf16_len(text) > 16_000 || url::Url::parse(text).is_err() {
                return Err(bad_request());
            }
            Some(text.clone())
        }
        Some(_) => return Err(bad_request()),
    };
    struct LinkRow {
        hash: String,
        slug: String,
        completed: bool,
        available: bool,
        provider_id: Option<String>,
        configuration_id: Option<String>,
    }
    let raw_rows = sqlx::query(
        "SELECT link_hash AS hash,'' AS slug,true AS completed,false AS available,NULL AS provider_id,NULL AS configuration_id FROM app_setup_completions \
         WHERE owner_id=$1 AND link_hash=ANY($2::text[]) \
         UNION ALL \
         SELECT l.link_hash AS hash,l.slug,false AS completed, \
           coalesce(c.callback_expires>now() AND NOT c.revoked,false) AS available,c.provider_id,c.configuration_id \
         FROM app_setup_links l LEFT JOIN app_connections c ON c.owner_id=l.owner_id AND c.setup_link_hash=l.link_hash \
         WHERE l.owner_id=$1 AND l.link_hash=ANY($2::text[]) \
           AND NOT EXISTS(SELECT 1 FROM app_setup_completions done WHERE done.owner_id=l.owner_id AND done.link_hash=l.link_hash)",
    )
    .bind(&service.owner_id)
    .bind(&hashes)
    .fetch_all(&service.pool)
    .await?;
    let mut links: Vec<LinkRow> = raw_rows
        .iter()
        .map(|row| LinkRow {
            hash: row.get("hash"),
            slug: row.get("slug"),
            completed: row.get("completed"),
            available: row.get("available"),
            provider_id: row.get("provider_id"),
            configuration_id: row.get("configuration_id"),
        })
        .collect();
    let pairing_hash = pairing_url.as_deref().map(sha256_hex);
    let configured_id = service.provider.configuration_id();
    let pending_index = links.iter().position(|row| {
        row.available
            && pairing_hash.as_deref() == Some(row.hash.as_str())
            && row.provider_id.as_deref() == Some(service.provider_id.as_str())
            && service.provider.configured()
            && match &configured_id {
                None => true,
                Some(configured) => row.configuration_id.as_deref() == Some(configured.as_str()),
            }
    });
    if let (Some(url), Some(_index)) = (&pairing_url, pending_index)
        && service.provider.owns_connection_url(url)
    {
        // owns the URL: nothing to abandon (upstream abandons only
        // when the provider does NOT own the pairing URL).
    } else if let (Some(_url), Some(index)) = (&pairing_url, pending_index) {
        let hash = links[index].hash.clone();
        if service.abandon_setup(&hash, "unavailable").await? {
            links[index].available = false;
        }
    }
    let connection_status = match (&pairing_url, pending_index) {
        (Some(url), Some(index)) if links[index].available => service
            .provider
            .connection_status(&service.owner_id, url)
            .await
            .ok(),
        _ => None,
    };
    if let (Some(index), Some(status)) = (pending_index, &connection_status)
        && status.failed == Some(true)
    {
        let hash = links[index].hash.clone();
        if service.abandon_setup(&hash, "cancelled").await? {
            links[index].available = false;
        }
    }
    let _ = service.provider_catalog().await;
    let catalog = service
        .state
        .service_catalog
        .lock()
        .await
        .clone()
        .unwrap_or_default();
    let completed: Vec<String> = links
        .iter()
        .filter(|row| row.completed)
        .map(|row| row.hash.clone())
        .collect();
    let apps: Vec<SetupAppEntry> = links
        .iter()
        .filter(|row| !row.completed && hashes.contains(&row.hash))
        .map(|row| {
            let info = service.service_info(&row.slug, catalog.get(&row.slug));
            SetupAppEntry {
                hash: row.hash.clone(),
                slug: row.slug.clone(),
                name: info.name.clone(),
                logo_url: info.logo_url.clone(),
                pairing_confirmed: connection_status
                    .as_ref()
                    .is_some_and(|status| status.pairing_confirmed)
                    && pairing_hash.as_deref() == Some(row.hash.as_str()),
                available: Some(row.available),
                error: None,
            }
        })
        .collect();
    Ok(AppSetupStatus { completed, apps })
}

async fn catalog_icon_handler(
    State(_state): State<AppState>,
    Path(_slug): Path<String>,
) -> Response {
    // Direct (discovered) apps are deferred: no bundled icons yet.
    (
        StatusCode::NOT_FOUND,
        Json(json!({ "error": "The app icon is unavailable." })),
    )
        .into_response()
}

async fn connection_icon_handler(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Response {
    let service = match svc(&state) {
        Ok(service) => service,
        Err(error) => return route_error(error),
    };
    match service.icon(&id).await {
        Ok(Some((bytes, mime))) => {
            let mut response = bytes.into_response();
            let headers = response.headers_mut();
            headers.insert(
                axum::http::header::CONTENT_TYPE,
                mime.parse().unwrap_or(axum::http::HeaderValue::from_static(
                    "application/octet-stream",
                )),
            );
            headers.insert(
                "x-content-type-options",
                axum::http::HeaderValue::from_static("nosniff"),
            );
            headers.insert(
                "content-security-policy",
                axum::http::HeaderValue::from_static("default-src 'none'; sandbox"),
            );
            headers.insert(
                "cross-origin-resource-policy",
                axum::http::HeaderValue::from_static("same-origin"),
            );
            headers.insert(
                axum::http::header::CACHE_CONTROL,
                axum::http::HeaderValue::from_static("private, max-age=300"),
            );
            headers.insert(
                axum::http::header::REFERRER_POLICY,
                axum::http::HeaderValue::from_static("no-referrer"),
            );
            response
        }
        Ok(None) => (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": "The app icon is unavailable." })),
        )
            .into_response(),
        Err(error) => route_error(error),
    }
}

async fn setup_return_handler(State(state): State<AppState>, Json(body): Json<Value>) -> Response {
    let service = match svc(&state) {
        Ok(service) => service,
        Err(error) => return route_error(error),
    };
    let parsed = (|| -> Result<(String, String), IntegrationError> {
        let object = strict_object(&body, &["hash", "returnTo"])?;
        let hash = hex64(object.get("hash").ok_or_else(bad_request)?)?;
        let return_to = object
            .get("returnTo")
            .and_then(Value::as_str)
            .filter(|value| *value == "desktop")
            .ok_or_else(bad_request)?;
        Ok((hash, return_to.to_string()))
    })();
    let (hash, return_to) = match parsed {
        Ok(value) => value,
        Err(error) => return route_error(error),
    };
    let updated = sqlx::query(
        "UPDATE app_connections SET callback_return_to=$3 \
         WHERE owner_id=$1 AND setup_link_hash=$2 AND callback_hash IS NOT NULL \
         AND callback_claim_id IS NULL AND callback_expires>now() AND NOT revoked RETURNING id",
    )
    .bind(&service.owner_id)
    .bind(&hash)
    .bind(&return_to)
    .fetch_all(&service.pool)
    .await;
    match updated {
        Ok(rows) if !rows.is_empty() => no_store(Json(json!({ "ok": true })).into_response()),
        Ok(_) => route_error(service_error(
            409,
            "This sign-in link is no longer available.",
        )),
        Err(error) => route_error(error.into()),
    }
}

async fn setup_cancel_handler(State(state): State<AppState>, Json(body): Json<Value>) -> Response {
    let service = match svc(&state) {
        Ok(service) => service,
        Err(error) => return route_error(error),
    };
    let hash = match strict_object(&body, &["hash"])
        .and_then(|object| hex64(object.get("hash").ok_or_else(bad_request)?))
    {
        Ok(hash) => hash,
        Err(error) => return route_error(error),
    };
    match service.abandon_setup(&hash, "cancelled").await {
        Ok(_) => no_store(Json(json!({ "ok": true })).into_response()),
        Err(error) => route_error(error),
    }
}

async fn connect_handler(
    State(state): State<AppState>,
    Path(slug): Path<String>,
    body: Option<Json<Value>>,
) -> Response {
    let service = match svc(&state) {
        Ok(service) => service,
        Err(error) => return route_error(error),
    };
    let empty = Value::Object(JsonMap::new());
    let body_value = body.as_ref().map_or(&empty, |json| &json.0);
    let parsed =
        (|| -> Result<(String, Option<String>, bool, Option<String>), IntegrationError> {
            if body_value.is_null() {
                return Ok(("apps".to_string(), None, false, None));
            }
            let object = strict_object(
                body_value,
                &["returnTo", "connectionId", "newAccount", "restartAttempt"],
            )?;
            let return_to = match object.get("returnTo") {
                None => "apps".to_string(),
                Some(Value::String(text))
                    if matches!(text.as_str(), "apps" | "onboarding" | "window" | "desktop") =>
                {
                    text.clone()
                }
                Some(_) => return Err(bad_request()),
            };
            let connection_id: Option<String> = match object.get("connectionId") {
                None | Some(Value::Null) => None,
                Some(Value::String(text)) if text.parse::<Uuid>().is_ok() => Some(text.clone()),
                Some(_) => return Err(bad_request()),
            };
            let new_account = match object.get("newAccount") {
                None | Some(Value::Null) => false,
                Some(Value::Bool(flag)) => *flag,
                Some(_) => return Err(bad_request()),
            };
            let restart_attempt: Option<String> = match object.get("restartAttempt") {
                None | Some(Value::Null) => None,
                Some(Value::String(text))
                    if text.len() == 43
                        && text
                            .bytes()
                            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_') =>
                {
                    Some(text.clone())
                }
                Some(_) => return Err(bad_request()),
            };
            Ok((return_to, connection_id, new_account, restart_attempt))
        })();
    let (return_to, connection_id, new_account, restart_attempt) = match parsed {
        Ok(value) => value,
        Err(error) => return route_error(error),
    };
    let outcome = connect_route(
        &service,
        &slug,
        &return_to,
        connection_id.as_deref(),
        new_account,
        restart_attempt.as_deref(),
    )
    .await;
    match outcome {
        Ok(value) => Json(value).into_response(),
        Err(error) => route_error(error),
    }
}

async fn connect_route(
    service: &Integrations,
    slug_param: &str,
    return_to: &str,
    connection_id: Option<&str>,
    new_account: bool,
    restart_attempt: Option<&str>,
) -> Result<Value, IntegrationError> {
    let service_slug = if slug_param == "notion_mcp" {
        "notion"
    } else {
        slug_param
    };
    if slug_param == "notion_mcp" && connection_id.is_some() {
        return Err(service_error(409, RETIRED_NOTION_MESSAGE));
    }
    // Direct (discovered) apps are deferred: with no discovered
    // service injected, upstream never takes the direct branch
    // for managed slugs and would 503 for direct slugs. Managed
    // slugs are the only ones that can appear here, because the
    // bundled direct catalog is not ported yet.
    if connection_id.is_some() && new_account {
        return Err(service_error(
            400,
            "An additional account cannot replace a saved account.",
        ));
    }
    if let Some(restart) = restart_attempt {
        let hash = sha256_hex(restart);
        let rows = service.connection_rows().await?;
        let previous = rows.iter().find(|row| {
            row.slug == slug_param && row.callback_hash.as_deref() == Some(hash.as_str())
        });
        let valid = match previous {
            Some(previous) => {
                !service.protected_callback(previous).await
                    && if previous.account_id.is_some() {
                        connection_id == Some(previous.id.to_string().as_str())
                    } else {
                        connection_id.is_none()
                    }
                    && service
                        .clear_reconnect(
                            previous.id,
                            &hash,
                            previous.callback_claim_id.as_deref(),
                            previous.callback_claim_id.is_some(),
                        )
                        .await?
                        .is_some()
            }
            None => false,
        };
        if !valid {
            return Err(service_error(
                409,
                "This sign-in is finishing or has ended. Wait for its result before starting again.",
            ));
        }
    }
    if !valid_slug_schema(slug_param) {
        return Err(bad_request());
    }
    if let Some(connection_id) = connection_id {
        let outcome = service
            .reconnect(service_slug, connection_id, return_to, None)
            .await?;
        let mut body = JsonMap::new();
        body.insert("url".to_string(), Value::String(outcome.url));
        if let Some(attempt) = outcome.attempt {
            body.insert("attempt".to_string(), Value::String(attempt));
        }
        let mut account = JsonMap::new();
        if let Some(name) = outcome.account_name {
            account.insert("name".to_string(), Value::String(name));
        }
        account.insert("email".to_string(), Value::String(outcome.account_email));
        body.insert("account".to_string(), Value::Object(account));
        return Ok(Value::Object(body));
    }
    let (url, attempt) = service.connect(service_slug, return_to, None, None).await?;
    let mut body = JsonMap::new();
    body.insert("url".to_string(), Value::String(url));
    if let Some(attempt) = attempt {
        body.insert("attempt".to_string(), Value::String(attempt));
    }
    Ok(Value::Object(body))
}

const RETURN_PATHS: [(&str, &str); 5] = [
    ("apps", "/apps"),
    ("onboarding", "/onboarding"),
    ("window", "/connected.html"),
    ("desktop", "/connected.html"),
    ("chat", "/"),
];

fn return_path(target: &str) -> &'static str {
    RETURN_PATHS
        .iter()
        .find(|(name, _)| *name == target)
        .map_or("/apps", |(_, path)| path)
}

fn encode_uri_component(text: &str) -> String {
    let mut out = String::new();
    for byte in text.bytes() {
        match byte {
            b'A'..=b'Z'
            | b'a'..=b'z'
            | b'0'..=b'9'
            | b'-'
            | b'_'
            | b'.'
            | b'!'
            | b'~'
            | b'*'
            | 39
            | b'('
            | b')' => out.push(byte as char),
            _ => out.push_str(&format!("%{byte:02X}")),
        }
    }
    out
}

async fn callback_handler(
    State(state): State<AppState>,
    Query(query): Query<std::collections::HashMap<String, String>>,
) -> Response {
    let service = match svc(&state) {
        Ok(service) => service,
        Err(error) => return route_error(error),
    };
    let query_value = Value::Object(
        query
            .iter()
            .map(|(key, value)| (key.clone(), Value::String(value.clone())))
            .collect(),
    );
    let mut return_to = "apps".to_string();
    let mut outcome = "expired";
    let mut service_name: Option<String> = None;
    let mut attempt: Option<String> = None;
    let state_value = query.get("state").cloned().filter(|text| {
        text.len() == 43
            && text
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    });
    if let Some(state_text) = state_value {
        let hash = sha256_hex(&state_text);
        let row_raw =
            sqlx::query("SELECT * FROM app_connections WHERE owner_id=$1 AND callback_hash=$2")
                .bind(&service.owner_id)
                .bind(&hash)
                .fetch_optional(&service.pool)
                .await
                .ok()
                .flatten();
        if let Some(row_raw) = row_raw {
            let row = ConnectionRow::from_row(&row_raw);
            attempt = Some(state_text.clone());
            service_name = Some(row.slug.clone());
            if RETURN_PATHS
                .iter()
                .any(|(name, _)| *name == row.callback_return_to)
            {
                return_to = row.callback_return_to.clone();
            }
            if !service.configuration_matches(&row) {
                outcome = "failed";
                let cleared_pending = service
                    .clear_reconnect(row.id, &hash, row.callback_claim_id.as_deref(), false)
                    .await
                    .ok()
                    .flatten()
                    .and_then(|cleared| cleared.pending_account_id);
                if let (Some(pending_account), Some(provider)) =
                    (cleared_pending, service.row_provider(&row))
                {
                    let parsed = provider
                        .parse_callback(
                            &query_value,
                            Some(&nod_ports::PendingCallback {
                                account_id: pending_account.clone(),
                                verification_secret: row.callback_verifier.clone(),
                                service: row.slug.clone(),
                            }),
                        )
                        .await;
                    if let Ok(result) = parsed
                        && result.success
                        && result.account_id != pending_account
                    {
                        service
                            .discard_reconnect_account(&row, Some(&result.account_id))
                            .await;
                    }
                }
            } else {
                let claim_id = base64url_random_32();
                let claimed_raw = sqlx::query(
                    "UPDATE app_connections SET callback_claim_id=$4 WHERE id=$1 AND owner_id=$2 \
                     AND callback_hash=$3 AND callback_claim_id IS NULL AND callback_expires>now() AND NOT revoked RETURNING *",
                )
                .bind(row.id)
                .bind(&service.owner_id)
                .bind(&hash)
                .bind(&claim_id)
                .fetch_optional(&service.pool)
                .await
                .ok()
                .flatten();
                if let Some(claimed_raw) = claimed_raw {
                    let claimed = ConnectionRow::from_row(&claimed_raw);
                    service
                        .state
                        .active_callback_claims
                        .lock()
                        .await
                        .insert(claim_id.clone());
                    if RETURN_PATHS
                        .iter()
                        .any(|(name, _)| *name == claimed.callback_return_to)
                    {
                        return_to = claimed.callback_return_to.clone();
                    }
                    let provider = service.row_provider(&claimed);
                    let callback_pending = nod_ports::PendingCallback {
                        account_id: claimed.pending_account_id.clone().unwrap_or_default(),
                        verification_secret: claimed.callback_verifier.clone(),
                        service: claimed.slug.clone(),
                    };
                    let parsed = match &provider {
                        Some(provider) => {
                            provider
                                .parse_callback(&query_value, Some(&callback_pending))
                                .await
                        }
                        None => Err(nod_ports::IntegrationError::message(
                            "This connection provider is unavailable.",
                        )),
                    };
                    match parsed {
                        Ok(result) if !result.success => {
                            outcome = "cancelled";
                            let _ = service
                                .clear_reconnect(claimed.id, &hash, Some(&claim_id), false)
                                .await;
                            service.track(
                                &claimed.slug,
                                "failed",
                                Some("cancelled"),
                                Some("callback"),
                                None,
                            );
                        }
                        Ok(result) => {
                            let mut result_value = JsonMap::new();
                            result_value
                                .insert("state".to_string(), Value::String(result.state.clone()));
                            result_value.insert("success".to_string(), Value::Bool(true));
                            result_value.insert(
                                "accountId".to_string(),
                                Value::String(result.account_id.clone()),
                            );
                            if let Some(pending_id) = &result.pending_account_id {
                                result_value.insert(
                                    "pendingAccountId".to_string(),
                                    Value::String(pending_id.clone()),
                                );
                            }
                            match service
                                .complete_connection(&Value::Object(result_value), &claimed)
                                .await
                            {
                                Ok(_) => outcome = "connected",
                                Err(error) => {
                                    outcome = "failed";
                                    service.track(
                                        &claimed.slug,
                                        "failed",
                                        Some("verification_failed"),
                                        Some("callback"),
                                        Some(error.status_code),
                                    );
                                    let _ = service
                                        .clear_reconnect(claimed.id, &hash, Some(&claim_id), false)
                                        .await;
                                }
                            }
                        }
                        Err(error) => {
                            outcome = "failed";
                            service.track(
                                &claimed.slug,
                                "failed",
                                Some("verification_failed"),
                                Some("callback"),
                                Some(error.status_code()),
                            );
                            let _ = service
                                .clear_reconnect(claimed.id, &hash, Some(&claim_id), false)
                                .await;
                        }
                    }
                    service
                        .state
                        .active_callback_claims
                        .lock()
                        .await
                        .remove(&claim_id);
                } else {
                    let cleared = service
                        .clear_reconnect(row.id, &hash, None, true)
                        .await
                        .ok()
                        .flatten();
                    if cleared.is_some_and(|row| !row.callback_timeout_recorded) {
                        service.track(&row.slug, "failed", Some("timeout"), Some("callback"), None);
                    }
                }
            }
        }
    }
    let destination = if service.callback_return_to_window {
        "desktop"
    } else {
        return_to.as_str()
    };
    let completion_page = destination == "window" || destination == "desktop";
    let mut target = format!("{}?connection={outcome}", return_path(destination));
    if (destination == "chat" || completion_page)
        && let Some(slug) = &service_name
    {
        target.push_str(&format!("&service={slug}"));
    }
    if completion_page && let Some(slug) = &service_name {
        let _ = service.provider_catalog().await;
        let catalog = service
            .state
            .service_catalog
            .lock()
            .await
            .clone()
            .unwrap_or_default();
        let name = service.service_info(slug, catalog.get(slug)).name;
        target.push_str(&format!("&serviceName={}", encode_uri_component(&name)));
    }
    if completion_page && let Some(attempt_value) = &attempt {
        target.push_str(&format!("&attempt={attempt_value}"));
    }
    if destination == "desktop" {
        target.push_str("&desktop=1");
    }
    let redirect_url = format!("{}{}", service.base_url.trim_end_matches('/'), target);
    let mut response = (
        StatusCode::FOUND,
        [(axum::http::header::LOCATION, redirect_url)],
    )
        .into_response();
    response.headers_mut().insert(
        axum::http::header::CACHE_CONTROL,
        axum::http::HeaderValue::from_static("no-store"),
    );
    response.headers_mut().insert(
        axum::http::header::REFERRER_POLICY,
        axum::http::HeaderValue::from_static("no-referrer"),
    );
    response
}

async fn disconnect_handler(
    State(state): State<AppState>,
    Path((slug, connection_id)): Path<(String, String)>,
) -> Response {
    let service = match svc(&state) {
        Ok(service) => service,
        Err(error) => return route_error(error),
    };
    if connection_id.parse::<Uuid>().is_err() || !valid_slug_schema(&slug) {
        return route_error(bad_request());
    }
    match service.disconnect(&slug, &connection_id).await {
        Ok(()) => Json(json!({ "ok": true })).into_response(),
        Err(error) => route_error(error),
    }
}

pub fn routes() -> Router<AppState> {
    Router::new()
        .route("/api/apps", get(list_handler))
        .route("/api/apps/catalog", get(catalog_handler))
        .route("/api/apps/setup-status", post(setup_status_handler))
        .route("/api/apps/catalog/{slug}/icon", get(catalog_icon_handler))
        .route("/api/apps/{id}/icon", get(connection_icon_handler))
        .route("/api/apps/setup-return", post(setup_return_handler))
        .route("/api/apps/setup-cancel", post(setup_cancel_handler))
        .route("/api/apps/{slug}/connect", post(connect_handler))
        .route("/api/apps/callback", get(callback_handler))
        .route(
            "/api/apps/{slug}/accounts/{connectionId}/disconnect",
            post(disconnect_handler),
        )
}

async fn webhook_handler(
    State(state): State<AppState>,
    headers: axum::http::HeaderMap,
    body: axum::body::Bytes,
) -> Response {
    let service = match svc(&state) {
        Ok(service) => service,
        Err(error) => return route_error(error),
    };
    if !service.provider.webhooks_configured() {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "error": "Connection webhooks are not configured." })),
        )
            .into_response();
    }
    let mut header_values: std::collections::BTreeMap<String, Vec<String>> =
        std::collections::BTreeMap::new();
    for (name, value) in headers.iter() {
        if let Ok(text) = value.to_str() {
            header_values
                .entry(name.as_str().to_string())
                .or_default()
                .push(text.to_string());
        }
    }
    let body_value: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
    let event = match service
        .provider
        .verify_webhook(&body_value, &header_values)
        .await
    {
        Ok(event) => event,
        Err(_) => {
            return (
                StatusCode::UNAUTHORIZED,
                Json(json!({ "error": "Invalid webhook signature or payload." })),
            )
                .into_response();
        }
    };
    if !valid_slug_schema(&event.service) || event.owner_id != service.owner_id {
        return (StatusCode::ACCEPTED, Json(json!({ "ok": true }))).into_response();
    }
    let rows = match service.connection_rows().await {
        Ok(rows) => rows,
        Err(error) => return route_error(error),
    };
    let Some(row) = rows.iter().find(|row| {
        row.slug == event.service && row.account_id.as_deref() == Some(event.account_id.as_str())
    }) else {
        return (StatusCode::ACCEPTED, Json(json!({ "ok": true }))).into_response();
    };
    if row.provider_id != service.provider_id
        || !service.configuration_matches(row)
        || row.revoked
        || !row.triggers_enabled
        || row.trigger_id.as_deref() != Some(event.subscription_id.as_str())
        || row.account_id.as_deref() != Some(event.account_id.as_str())
        || !service
            .provider
            .matches_subscription(&event.service, &event.trigger)
    {
        return (StatusCode::ACCEPTED, Json(json!({ "ok": true }))).into_response();
    }
    if event.id.is_empty() || event.id.chars().count() > 200 {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "The webhook event has no valid identity." })),
        )
            .into_response();
    }
    let summary = format!(
        "Source connectionId: {}.\nConnected-app event from {}; trigger {}. Read the source for its current state.",
        row.id, event.service, event.trigger
    );
    let event_id = format!("{}:{}", service.provider_id, event.id);
    let _ = sqlx::query(
        "INSERT INTO integration_events (id,owner_id,summary,slug,account_id,trigger_id,provider_id) \
         VALUES ($1,$2,$3,$4,$5,$6,$7) ON CONFLICT(id) DO NOTHING",
    )
    .bind(&event_id)
    .bind(&service.owner_id)
    .bind(&summary)
    .bind(&event.service)
    .bind(&row.account_id)
    .bind(&row.trigger_id)
    .bind(&service.provider_id)
    .execute(&service.pool)
    .await;
    // Event draining lands with the Phase 4 runtime wake loop.
    (StatusCode::ACCEPTED, Json(json!({ "ok": true }))).into_response()
}

pub fn webhook_routes(state: &AppState) -> Router<AppState> {
    match &state.integrations {
        Some(service) => {
            let path = format!("/api/webhooks/{}", service.provider_id());
            Router::new().route(&path, post(webhook_handler))
        }
        None => Router::new(),
    }
}
