//! Integrations service (port of upstream
//! `src/server/integrations.ts`): managed-app connection
//! lifecycle over the Composio provider — catalog, connect,
//! OAuth callback completion, reconnect, disconnect, setup
//! links, and the `/api/apps` HTTP routes.
//!
//! Scope deferrals (documented, no fake success):
//! - Discovered execution and catalog are wired (Slices 3/6):
//!   the execution adapter below (`discovered_execute`)
//!   resolves the saved access path, asserts the account
//!   binding before and after reading the vault grant,
//!   refreshes OAuth tokens through the injected
//!   `DiscoveredOAuth` port (deduped in-flight,
//!   versioned-CAS replace), and calls the injected
//!   `DiscoveredTransport`. Bundled direct-app icons are
//!   deferred (no bundled icons yet).
//! - `CONNECTED_CLI` execution dispatches through the
//!   wired workspace runner (`with_connected_cli`): the
//!   saved path's command/source run as their own Unix
//!   user with the token mapped into the path's env names
//!   (upstream `runCli`). Without a wired workspace or a
//!   turn thread id it fails explicitly `notRun` 503.
//!   Verify-on-propose (upstream `verifyCli`) is a seam:
//!   proposing a CLI path validates shape only and never
//!   probes the command.
//!   `LOCAL_FILES_*` likewise fails explicitly: no
//!   local-files service exists in Rust yet.
//! - Agent-runtime execution surface (`execute`, `prepare`,
//!   `assertOffered`, `executeApproved`) landed with Phase
//!   4 Slice 3 over the Composio provider sessions.
//! - Activity reads/watches, inbox polling, and event
//!   draining landed with Phase 4 Slice 6: the 5-second
//!   loop (`run_loop` / `spawn_loop`) drives `drain`,
//!   `prune_events`, `sync_watches`, `poll_inboxes`, and
//!   `poll_activity_changes` behind an admission/shutdown
//!   gate (`LoopGate`), with per-event fail-closed delivery
//!   through the injected `IntegrationWakePort`.
//! - The hosted connection browser is constructed by the
//!   composition root when available; until it ports, the
//!   provider runs with no browser (upstream's no-browser
//!   error path).

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use nod_ports::{
    BUILTIN_SERVICES, DiscoveredOAuth, DiscoveredOAuthError, DiscoveredOAuthState,
    DiscoveredTransport, InboxPollMessage, IntegrationProvider, IntegrationServiceInfo,
    builtin_service,
};
use serde::Serialize;
use serde_json::{Map as JsonMap, Value, json};
use sha2::{Digest, Sha256};
use sqlx::AssertSqlSafe;
use sqlx::postgres::PgRow;
use sqlx::{PgPool, Row};
use tokio::sync::{Mutex as TokioMutex, OnceCell};
use tokio_util::sync::CancellationToken;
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

/// One `discovered_connections` catalog row as `query_as` reads it:
/// `(id, service, name, display_name, account_name, paths, account_id)`.
type DiscoveredConnectionRowTuple = (Uuid, String, String, Option<String>, String, Value, Uuid);

fn service_error(status: u16, message: &str) -> IntegrationError {
    IntegrationError::new(status, message.to_string())
}

// ---- Connection rows -----------------------------------------------------------

#[derive(Debug, Clone)]
#[allow(dead_code)] // inbox/activity/watch fields are read by the Slice 6 loops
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
    activity_poll_at: Option<time::OffsetDateTime>,
    activity_claim_id: Option<String>,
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
            activity_poll_at: row.get("activity_poll_at"),
            activity_claim_id: row.get("activity_claim_id"),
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
    /// Actions a provider session has confirmed it offers
    /// (upstream `offeredActions` memo for `assertOffered`).
    offered_actions: TokioMutex<HashSet<String>>,
    /// In-flight discovered OAuth refreshes, keyed by
    /// `[connection_id, account_id, paths]` (upstream
    /// `refreshes` map in `tokenFor`).
    discovered_refreshes: TokioMutex<HashMap<String, Arc<OnceCell<ServiceResult<String>>>>>,
    /// Slice 6 loop single-flight flags (upstream `draining`,
    /// `polling`, `activityPolling` promise slots).
    draining: AtomicBool,
    polling_inboxes: AtomicBool,
    polling_activity: AtomicBool,
    /// Last successful prune, unix ms (upstream `lastPruneAt`).
    last_prune_at_ms: TokioMutex<Option<i64>>,
    /// Injected wake port (upstream `options.wake` =
    /// triage `recordEvent`, `options.settle` = proactivity
    /// `due`). `None` until the composition root wires it;
    /// `drain` then leaves events queued untouched.
    wake_port: RwLock<Option<Arc<dyn IntegrationWakePort>>>,
    /// Preparation-pause probe for `pollInboxes` (upstream
    /// `options.paused`); `None` means never paused.
    paused_gate: RwLock<Option<Arc<dyn Fn() -> bool + Send + Sync>>>,
    /// Shared shutdown flag the polls consult for the
    /// stop-release path (upstream `stop` signal). Set by
    /// `run_loop` / `spawn_loop` from their `LoopGate`.
    shutdown_flag: RwLock<Option<Arc<AtomicBool>>>,
    /// Connected-CLI runner (upstream `options.runCli`,
    /// wired from the workspace session in composition):
    /// the workspace engine plus the host workspaces root
    /// (`<data_root>/workspaces`). `None` until the
    /// composition root wires it; `CONNECTED_CLI` then
    /// fails explicitly `notRun` 503.
    connected_cli: RwLock<Option<(Arc<dyn nod_ports::Workspace>, PathBuf)>>,
}

pub struct Integrations {
    pool: PgPool,
    owner_id: String,
    provider: Arc<dyn IntegrationProvider>,
    provider_id: String,
    base_url: String,
    desktop: bool,
    events: EventBus,
    analytics: Option<Arc<AnalyticsService>>,
    vault_keys: Option<Arc<CheckedKeyStore>>,
    icons: Option<Arc<CachedIcons>>,
    state: Arc<IntegrationsState>,
    discovered_transport: Option<Arc<dyn DiscoveredTransport>>,
    local_files: Option<Arc<crate::local_files::LocalFilesService>>,
    discovered_oauth: Option<Arc<dyn DiscoveredOAuth>>,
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
        desktop: bool,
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
            desktop,
            events,
            analytics,
            vault_keys,
            icons,
            state: Arc::new(IntegrationsState {
                service_catalog: TokioMutex::new(None),
                active_callback_claims: TokioMutex::new(HashSet::new()),
                refreshing: TokioMutex::new(false),
                offered_actions: TokioMutex::new(HashSet::new()),
                discovered_refreshes: TokioMutex::new(HashMap::new()),
                draining: AtomicBool::new(false),
                polling_inboxes: AtomicBool::new(false),
                polling_activity: AtomicBool::new(false),
                last_prune_at_ms: TokioMutex::new(None),
                wake_port: RwLock::new(None),
                paused_gate: RwLock::new(None),
                shutdown_flag: RwLock::new(None),
                connected_cli: RwLock::new(None),
            }),
            discovered_transport: None,
            local_files: None,
            discovered_oauth: None,
        })
    }

    /// Inject the discovered (direct-app) transport + OAuth
    /// ports the composition root constructs over the
    /// SSRF-safe fetch (upstream `options.transport` /
    /// `options.oauth`). Without them, `CONNECTED_*`
    /// execution fails explicitly as unavailable.
    pub fn with_discovered(
        mut self,
        transport: Arc<dyn DiscoveredTransport>,
        oauth: Arc<dyn DiscoveredOAuth>,
    ) -> Self {
        self.discovered_transport = Some(transport);
        self.discovered_oauth = Some(oauth);
        self
    }

    /// Only desktop servers may register the local-files service.
    pub fn with_local_files(
        mut self,
        local_files: Option<Arc<crate::local_files::LocalFilesService>>,
    ) -> Self {
        if self.desktop {
            self.local_files = local_files;
        }
        self
    }

    /// The wired local-files service, when composition built one
    /// (executor arms + keep-out routes + `files` bind gate).
    pub fn local_files(&self) -> Option<Arc<crate::local_files::LocalFilesService>> {
        self.local_files.clone()
    }

    /// Wire the connected-CLI runner (upstream
    /// `options.runCli`): the workspace engine and the
    /// host workspaces root the composition root built
    /// (`<data_root>/workspaces`, same root the sandbox
    /// tools open). Takes `&self` like `with_wake_port`
    /// so an already-`Arc`ed service can be wired once
    /// the workspace engine exists. Without it,
    /// `CONNECTED_CLI` fails explicitly `notRun` 503.
    pub fn with_connected_cli(&self, workspace: Arc<dyn nod_ports::Workspace>, root: PathBuf) {
        *self
            .state
            .connected_cli
            .write()
            .expect("connected CLI lock") = Some((workspace, root));
    }

    fn connected_cli(&self) -> Option<(Arc<dyn nod_ports::Workspace>, PathBuf)> {
        self.state
            .connected_cli
            .read()
            .expect("connected CLI lock")
            .clone()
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
        Err(backoff_refusal(&wait, work))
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
                    let _ = refresh_accounts_task(
                        &pool,
                        &provider,
                        &owner_id,
                        &events,
                        snapshot,
                        false,
                        "background",
                    )
                    .await;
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
                    // 6ef4527f: an inactive (but not revoked) account
                    // needs reconnecting, exactly like a changed
                    // configuration or expired inbox history.
                    entry.reconnect_required = Some(
                        changed
                            || row.inbox_reconnect_required
                            || (!row.revoked && !row.account_active),
                    );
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
                } else if row.is_some_and(|r| !r.revoked && !r.account_active) {
                    "This account is inactive. Reconnect it to use it again.".to_string()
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

/// Account refresh (upstream `refreshAccounts`, 6ef4527f +
/// 4a733329): re-inspects each pending account under the caller's
/// work class (`serviceWait(work)` gate included), returning
/// per-connection errors so `SEARCH_TOOLS` can surface a forced
/// refresh failure instead of a bare "unavailable". `force`
/// bypasses the 60-second freshness window.
async fn refresh_accounts_task(
    pool: &PgPool,
    provider: &Arc<dyn IntegrationProvider>,
    owner_id: &str,
    events: &EventBus,
    rows: Vec<ConnectionRow>,
    force: bool,
    work: &'static str,
) -> HashMap<Uuid, IntegrationError> {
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
                && (force
                    || row.account_checked_at.is_none_or(|checked| {
                        checked < time::OffsetDateTime::now_utc() - time::Duration::seconds(60)
                    }))
        })
        .collect();
    let queue = Arc::new(TokioMutex::new(
        pending
            .into_iter()
            .collect::<std::collections::VecDeque<_>>(),
    ));
    let errors = Arc::new(TokioMutex::new(HashMap::<Uuid, IntegrationError>::new()));
    let workers = 4usize.min(queue.lock().await.len());
    let mut handles = Vec::new();
    for _ in 0..workers {
        let queue = queue.clone();
        let pool = pool.clone();
        let provider = provider.clone();
        let owner_id = owner_id.to_string();
        let events = events.clone();
        let errors = errors.clone();
        handles.push(tokio::spawn(async move {
            loop {
                let row = queue.lock().await.pop_front();
                let Some(row) = row else { break };
                let account_id = row.account_id.clone().unwrap_or_default();
                // serviceWait(work) gate (4a733329): a backoff
                // refusal is this row's refresh error, never an
                // inspection. `read` work is never gated.
                let refusal = provider.connection_backoff().and_then(|wait| {
                    if work == "read" {
                        None
                    } else {
                        Some(backoff_refusal(&wait, work))
                    }
                });
                let failure: Option<IntegrationError> = match refusal {
                    Some(refusal) => Some(refusal),
                    None => {
                        let operation =
                            provider.inspect_account(&account_id, &owner_id, false);
                        match tokio::time::timeout(Duration::from_secs(10), operation).await {
                            Ok(Ok(remote)) => {
                                let active = remote.active && remote.service == row.slug;
                                let _ = sqlx::query(
                                    "UPDATE app_connections SET account_active=$4, account_name=COALESCE($5,account_name), account_email=COALESCE($6,account_email),account_checked_at=now() WHERE id=$1 AND owner_id=$2 AND provider_id=$3 AND account_id=$7 AND NOT revoked",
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
                                    || remote.account_name.as_deref()
                                        != row.account_name.as_deref()
                                    || remote.account_email.as_deref()
                                        != row.account_email.as_deref()
                                {
                                    events.refresh();
                                }
                                None
                            }
                            Ok(Err(error)) => Some(port_error(error)),
                            Err(_) => Some(service_error(
                                504,
                                "The connection service took too long to confirm this account.",
                            )),
                        }
                    }
                };
                if let Some(failure) = failure {
                    errors.lock().await.insert(row.id, failure);
                    let _ = sqlx::query(
                        "UPDATE app_connections SET account_checked_at=now() WHERE id=$1 AND owner_id=$2 AND provider_id=$3 AND account_id=$4 AND NOT revoked",
                    )
                    .bind(row.id)
                    .bind(&owner_id)
                    .bind(&row.provider_id)
                    .bind(&account_id)
                    .execute(&pool)
                    .await;
                }
            }
        }));
    }
    for handle in handles {
        let _ = handle.await;
    }
    errors.lock().await.clone()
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
            desktop: self.desktop,
            events: self.events.clone(),
            analytics: self.analytics.clone(),
            vault_keys: self.vault_keys.clone(),
            icons: self.icons.clone(),
            state: self.state.clone(),
            discovered_transport: self.discovered_transport.clone(),
            discovered_oauth: self.discovered_oauth.clone(),
            local_files: self.local_files.clone(),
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
            return Err(not_run_error(service_error(
                409,
                "This older Notion MCP connection cannot read pages. Connect Notion again, then remove this connection in Apps.",
            )));
        }
        self.require_service(slug).await.map_err(not_run_error)?;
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
        .await
        .map_err(|error| not_run_error(error.into()))?;
        let saved = self.connection_rows().await.map_err(not_run_error)?;
        for row in saved.iter().filter(|row| row.slug == slug && !row.revoked) {
            if self.protected_callback(row).await {
                return Err(not_run_error(service_error(
                    409,
                    "This sign-in is finishing. Wait for its result before starting again.",
                )));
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
            return Err(not_run_error(service_error(
                409,
                "This service supports up to ten connected accounts.",
            )));
        }
        let nonce = base64url_random_32();
        let hash = sha256_hex(&nonce);
        let callback_url = {
            let mut url = url::Url::parse(&format!(
                "{}/api/apps/callback",
                self.base_url.trim_end_matches('/')
            ))
            .map_err(|_| not_run_error(service_error(500, "The callback URL is invalid.")))?;
            url.query_pairs_mut().append_pair("state", &nonce);
            url.to_string()
        };
        let configuration_id = self.provider.configuration_id();
        self.track(slug, "started", None, None, None);
        let attempt_result = async {
            let mut session: Option<Arc<dyn nod_ports::IntegrationSession>> = None;
            let provider = self.required_provider().map_err(not_run_error)?;
            if !provider.has_authorize() {
                let created = provider
                    .create_session(&self.owner_id, &Default::default())
                    .await
                    .map_err(sign_in_port_error)?;
                session = Some(created);
            }
            let attempt = match &session {
                Some(session) => session.authorize(slug, &callback_url).await,
                None => provider.authorize(&self.owner_id, slug, &callback_url).await,
            }
            .map_err(sign_in_port_error)?;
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

/// The `serviceWait(work)` refusal for an active connection
/// backoff (upstream `serviceWait` error shape), shared by the
/// request path and account refresh (4a733329 passes the caller's
/// work class into refresh so background searches stay gated
/// exactly like direct ones).
fn backoff_refusal(wait: &nod_ports::IntegrationBackoff, work: &str) -> IntegrationError {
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
    error
}

fn port_error(error: nod_ports::IntegrationError) -> IntegrationError {
    // Preserve the connection-service code (6ef4527f searches
    // branch on `toolkit_unavailable`); the message/status mapping
    // is unchanged.
    let code = match &error {
        nod_ports::IntegrationError::Connection(connection) => connection.code.clone(),
        _ => None,
    };
    let mut mapped = IntegrationError::new(error.status_code(), error.to_string());
    mapped.code = code;
    mapped
}

fn sign_in_port_error(error: nod_ports::IntegrationError) -> IntegrationError {
    // The public status of a connection error can differ from the provider's response.
    let refused = match &error {
        nod_ports::IntegrationError::Connection(error) => {
            matches!(error.status, Some(400 | 401 | 403 | 404 | 422 | 429))
        }
        nod_ports::IntegrationError::Permission(_)
        | nod_ports::IntegrationError::CatalogAccessDenied(_) => true,
        _ => false,
    };
    let error = port_error(error);
    if refused { not_run_error(error) } else { error }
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
            return Err(not_run_error(service_error(409, RETIRED_NOTION_MESSAGE)));
        }
        let row = self
            .select_connection(slug, Some(connection_id), true)
            .await
            .map_err(not_run_error)?;
        if self.protected_callback(&row).await {
            return Err(not_run_error(service_error(
                409,
                "This sign-in is finishing. Wait for its result before starting again.",
            )));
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
                return Err(not_run_error(service_error(409, UNVERIFIED_ACCOUNT)));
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
        let provider = self.row_provider(&row).ok_or_else(|| {
            not_run_error(service_error(
                503,
                "This connection provider is unavailable.",
            ))
        })?;
        if row.revoked || !provider.configured() || !provider.supports_reconnect(slug) {
            return Err(not_run_error(service_error(
                409,
                "This account cannot be reconnected. Add an account separately.",
            )));
        }
        let account_id = row.account_id.clone().unwrap_or_default();
        let mut email = row.account_email.as_deref().and_then(normalized_email);
        if email.is_none() {
            let original = provider
                .inspect_account(&account_id, &self.owner_id, false)
                .await
                .map_err(|error| not_run_error(port_error(error)))?;
            if original.active && original.service == slug {
                email = original.account_email.as_deref().and_then(normalized_email);
            }
        }
        let Some(email) = email else {
            return Err(not_run_error(service_error(409, UNVERIFIED_ACCOUNT)));
        };
        let nonce = base64url_random_32();
        let hash = sha256_hex(&nonce);
        let callback_url = {
            let mut url = url::Url::parse(&format!(
                "{}/api/apps/callback",
                self.base_url.trim_end_matches('/')
            ))
            .map_err(|_| not_run_error(service_error(500, "The callback URL is invalid.")))?;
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
            return Err(not_run_error(service_error(
                409,
                "This connected account changed. Try again.",
            )));
        };
        self.discard_reconnect(&reserved_row).await;
        self.track(slug, "started", None, None, None);
        let mut attempted_id: Option<String> = None;
        let attempt = async {
            let attempt = provider
                .reconnect_account(&self.owner_id, slug, &account_id, &callback_url)
                .await
                .map_err(sign_in_port_error)?;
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

// ---- Slice 6 background loops (upstream integrations.ts) ----
//
// One 5-second timer drives five phases (`drain`,
// `pruneEvents`, `syncWatches`, `pollInboxes`,
// `pollActivityChanges`) through the admission gate, every
// call site swallowing rejection (integrations.ts:2488-2495).
// Cadences: inbox poll 15 min per connection (claims set
// `now()+15min`), activity poll 30 min (5 min on failure),
// watch retry `LEAST(3600, 5*2^min(failures,10))` seconds,
// prune hourly deleting terminal rows older than 30 days
// (max 1000/run), drain claims up to 20 events per tick with
// 5-minute stale reclaim. All writes are fenced on
// `(account_id, watch_revision, claim_id, configuration_id)`
// so a reconnect mid-poll can never write stale state.

/// Wake port the composition root wires to triage:
/// `record_event` is upstream `options.wake` (triage
/// `recordEvent`: signal the proactive source for the
/// event, returning false when the in-transaction
/// current-connection recheck aborts the signal) and
/// `settle` is upstream `options.settle` (proactivity
/// `due`). Errors are strings: drain treats `Err` as a
/// wake throw (requeue + stop batch, fail-closed).
#[async_trait::async_trait]
pub trait IntegrationWakePort: Send + Sync {
    async fn record_event(
        &self,
        summary: &str,
        event_id: &str,
        connection_id: Option<Uuid>,
    ) -> Result<bool, String>;
    async fn settle(&self) -> Result<(), String>;
}

/// Admission gate for the loop driver (upstream
/// `WorkAdmission.run` seam): every phase checks `enter()`
/// before claiming work; paused/closed skips silently for
/// background work. `pause()` is reserved for the
/// composition root (preparation pause / Slice 7 channels).
#[derive(Debug, Clone)]
pub struct LoopGate {
    shutdown: Arc<AtomicBool>,
    paused: Arc<AtomicBool>,
}

impl LoopGate {
    pub fn new(shutdown: Arc<AtomicBool>) -> Self {
        Self {
            shutdown,
            paused: Arc::new(AtomicBool::new(false)),
        }
    }

    pub fn enter(&self) -> bool {
        !self.shutdown.load(Ordering::SeqCst) && !self.paused.load(Ordering::SeqCst)
    }

    pub fn pause(&self) {
        self.paused.store(true, Ordering::SeqCst);
    }

    pub fn resume(&self) {
        self.paused.store(false, Ordering::SeqCst);
    }

    pub fn is_paused(&self) -> bool {
        self.paused.load(Ordering::SeqCst)
    }

    pub fn shutdown_requested(&self) -> bool {
        self.shutdown.load(Ordering::SeqCst)
    }

    pub fn shutdown_flag(&self) -> Arc<AtomicBool> {
        self.shutdown.clone()
    }
}

/// Watch-subscribe retry delay in seconds (upstream
/// `LEAST(3600, 5*2^LEAST(failures,10))`): 5 s doubling to
/// the 1-hour cap. `activate_watch`'s SQL spells the same
/// formula atomically; this core pins it for tests.
#[allow(dead_code)]
fn watch_backoff_seconds(failures: i32) -> i64 {
    let exponent = failures.clamp(0, 10) as u32;
    (5i64 << exponent).min(3600)
}

/// Inbox success-path next-poll delay in milliseconds
/// (upstream checkpoint): `Some` only when `hasMore` —
/// provider `retryAfterMs` capped at 300_000, or 0 (poll
/// again next tick) when absent/invalid; `None` keeps the
/// claimed +15 min (`ELSE inbox_poll_at`).
fn inbox_poll_delay_ms(has_more: bool, retry_after_ms: Option<i64>) -> Option<i64> {
    if !has_more {
        return None;
    }
    Some(match retry_after_ms {
        Some(ms) if ms > 0 => ms.min(300_000),
        _ => 0,
    })
}

/// Webhook event identity (upstream `${providerId}:${id}`).
fn webhook_event_id(provider_id: &str, event_id: &str) -> String {
    format!("{provider_id}:{event_id}")
}

/// Poll event identity (`${providerId}:gmail:${accountId}:${msgId}`).
fn poll_event_id(provider_id: &str, account_id: &str, message_id: &str) -> String {
    format!("{provider_id}:gmail:{account_id}:{message_id}")
}

/// Synthetic cursor-expired event identity
/// (`${providerId}:inbox-expired:${rowId}:${watchRevision}`).
fn inbox_expired_event_id(provider_id: &str, connection_id: Uuid, watch_revision: i32) -> String {
    format!("{provider_id}:inbox-expired:{connection_id}:{watch_revision}")
}

fn unix_ms_now() -> i64 {
    (time::OffsetDateTime::now_utc().unix_timestamp_nanos() / 1_000_000) as i64
}

/// Hourly prune gate (upstream `lastPruneAt`, 3_600_000 ms).
fn prune_due(last_ms: Option<i64>, now_ms: i64) -> bool {
    last_ms.is_none_or(|last| now_ms - last >= 3_600_000)
}

/// Failure reschedule: skip-and-retry 60 s out (upstream
/// `lastPruneAt = now - 3_600_000 + 60_000`), never throws.
fn prune_last_after_failure(now_ms: i64) -> i64 {
    now_ms - 3_600_000 + 60_000
}

/// One inbox poll failure, classified for the fenced
/// failure write (upstream catch in `pollInboxes`).
#[derive(Debug, Clone, PartialEq)]
enum InboxPollFailure {
    CursorExpired,
    Transient(i64),
    Deadline,
    Other,
}

impl InboxPollFailure {
    fn classify(error: &nod_ports::IntegrationError) -> Self {
        match error {
            nod_ports::IntegrationError::InboxCursorExpired => Self::CursorExpired,
            nod_ports::IntegrationError::InboxTransient(transient) => {
                Self::Transient(transient.retry_after_ms)
            }
            _ => Self::Other,
        }
    }

    fn reconnect_required(&self) -> bool {
        matches!(self, Self::CursorExpired)
    }

    /// `retryAfterMs` for the failure write: transient
    /// errors carry their own (60_000, or 300_000 for
    /// `public_budget_exceeded` from the port class),
    /// a 30 s deadline abort retries at 60_000, every
    /// other failure leaves the claimed poll time standing.
    fn retry_after_ms(&self) -> Option<i64> {
        match self {
            Self::Transient(ms) => Some(*ms),
            Self::Deadline => Some(60_000),
            Self::CursorExpired | Self::Other => None,
        }
    }
}

/// Change-token validity (upstream zod `string().min(1).max(2048)`).
fn valid_change_token(token: &str) -> bool {
    let len = token.chars().count();
    (1..=2048).contains(&len)
}

/// Stored token or the `'initial'` sentinel (upstream
/// `row.activity_token ?? 'initial'` in `activitySources`).
fn change_token_or_initial(token: Option<&str>) -> String {
    token
        .map(str::to_string)
        .unwrap_or_else(|| "initial".to_string())
}

/// Discovered-connection status is derived, never polled
/// (upstream discovered `list()`: `reconnect_required`
/// maps to `disconnected` + `canReconnect`, else
/// `connected`; there is no status timer). This is the
/// Slice 6 "status polling" semantics for discovered rows.
pub fn discovered_status(reconnect_required: bool) -> &'static str {
    if reconnect_required {
        "disconnected"
    } else {
        "connected"
    }
}

/// Upstream `canReconnect` accompanies `disconnected`.
pub fn discovered_can_reconnect(reconnect_required: bool) -> bool {
    reconnect_required
}

/// Activity revision fingerprint (upstream
/// `activityRevision`: SHA-256 of JSON
/// `[provider_id, configuration_id, slug, identity]`).
fn activity_revision_hex(
    provider_id: &str,
    configuration_id: Option<&str>,
    slug: &str,
    identity: &str,
) -> String {
    let text = json!([provider_id, configuration_id, slug, identity]).to_string();
    sha256_hex(&text)
}

/// One item of the `watchState` hash input (upstream
/// JSON `[id, watch_revision, inbox_cursor, activity_token,
/// latest event created_at]` per row, rows sorted by id).
#[derive(Debug, Clone, PartialEq)]
pub struct WatchStateItem {
    pub connection_id: String,
    pub watch_revision: i32,
    pub inbox_cursor: Option<String>,
    pub activity_token: Option<String>,
    pub latest_event: Option<String>,
}

fn watch_state_hash(items: &[WatchStateItem]) -> String {
    let mut sorted: Vec<&WatchStateItem> = items.iter().collect();
    sorted.sort_by(|a, b| a.connection_id.cmp(&b.connection_id));
    let value: Vec<Value> = sorted
        .iter()
        .map(|item| {
            json!([
                item.connection_id,
                item.watch_revision,
                item.inbox_cursor,
                item.activity_token,
                item.latest_event,
            ])
        })
        .collect();
    sha256_hex(&Value::Array(value).to_string())
}

/// Plain watch facts decoupled from `ConnectionRow` so the
/// `changeSignal` truth table is Tier-1 testable (upstream
/// `changeSignal(row)`, integrations.ts:2055).
#[derive(Debug, Clone, PartialEq)]
pub struct WatchFacts {
    pub has_account: bool,
    pub account_active: bool,
    pub watch_requested: bool,
    pub revoked: bool,
    pub configuration_matches: bool,
    pub inbox_polled_slug: bool,
    pub inbox_failed: bool,
    pub inbox_reconnect_required: bool,
    pub has_activity_reader: bool,
    pub activity_failed: bool,
    pub triggers_enabled: bool,
    pub has_trigger: bool,
}

/// Upstream `changeSignal`: watchable iff account present
/// and active, watch requested, not revoked, configuration
/// matches, and at least one signal path is healthy
/// (inbox poll, activity change token, or live webhook).
fn change_signal_facts(facts: &WatchFacts) -> bool {
    facts.has_account
        && facts.account_active
        && facts.watch_requested
        && !facts.revoked
        && facts.configuration_matches
        && ((facts.inbox_polled_slug && !facts.inbox_failed && !facts.inbox_reconnect_required)
            || (facts.has_activity_reader && !facts.activity_failed)
            || (facts.triggers_enabled && facts.has_trigger))
}

/// Upstream `activitySources` entry (integrations.ts:2027):
/// the change-token surface proactivity consumes as its
/// catalog (`getChanged` semantics — token plus revision,
/// `active` false when the last poll failed).
#[derive(Debug, Clone, Serialize)]
pub struct ActivitySource {
    #[serde(rename = "connectionId")]
    pub connection_id: Uuid,
    pub account: String,
    pub service: String,
    pub revision: String,
    pub active: bool,
    #[serde(rename = "changeToken", skip_serializing_if = "Option::is_none")]
    pub change_token: Option<String>,
    #[serde(rename = "eventDriven")]
    pub event_driven: bool,
}

/// Gmail poll event summary (upstream `eventOverview` via
/// `mailCheck`; paused → generic "read the source"). The
/// Rust port has no `mailCheck` overview service yet, so
/// the unpaused form carries the message facts verbatim
/// and the proactive turn re-reads the source; the paused
/// form matches upstream exactly in shape.
fn inbox_event_summary(connection_id: Uuid, message: &InboxPollMessage, paused: bool) -> String {
    if paused {
        format!(
            "Source connectionId: {connection_id}.\n\
             A Gmail message arrived; read the source for its current state."
        )
    } else {
        format!(
            "Source connectionId: {connection_id}.\n\
             Gmail message from {} at {}: {}",
            message.sender, message.received_at, message.subject
        )
    }
}

/// Synthetic expired-history event summary (upstream
/// `pollInboxes` catch insert, verbatim).
fn inbox_expired_summary(connection_id: Uuid) -> String {
    format!(
        "Gmail inbox updates need reconnection because the saved history \
         expired. Reconnect this account to resume future updates; the \
         missing interval still needs a separate inbox review. \
         Source connectionId: {connection_id}."
    )
}

/// Upstream `matchingConnection` predicate fragment
/// (alias `c` = app_connections, `e` = integration_events).
const MATCHING_CONNECTION: &str = "c.owner_id=e.owner_id AND c.slug=e.slug \
    AND c.account_id=e.account_id AND c.provider_id=e.provider_id AND NOT c.revoked AND ( \
    (e.poll_connection_id IS NULL AND c.trigger_id=e.trigger_id AND c.triggers_enabled) OR \
    (e.poll_connection_id=c.id AND c.watch_requested AND c.account_active))";

impl Integrations {
    /// Wire the triage wake port (composition root; takes
    /// `&self` so an already-`Arc`ed service can be wired).
    pub fn with_wake_port(&self, port: Arc<dyn IntegrationWakePort>) {
        *self.state.wake_port.write().expect("wake port lock") = Some(port);
    }

    /// Wire the preparation-pause probe for `pollInboxes`.
    pub fn with_paused_gate(&self, gate: Arc<dyn Fn() -> bool + Send + Sync>) {
        *self.state.paused_gate.write().expect("paused gate lock") = Some(gate);
    }

    fn wake_port(&self) -> Option<Arc<dyn IntegrationWakePort>> {
        self.state.wake_port.read().expect("wake port lock").clone()
    }

    fn paused(&self) -> bool {
        self.state
            .paused_gate
            .read()
            .expect("paused gate lock")
            .as_ref()
            .is_some_and(|gate| gate())
    }

    fn is_stopped(&self) -> bool {
        self.state
            .shutdown_flag
            .read()
            .expect("shutdown flag lock")
            .as_ref()
            .is_some_and(|flag| flag.load(Ordering::SeqCst))
    }

    fn watch_facts(&self, row: &ConnectionRow) -> WatchFacts {
        WatchFacts {
            has_account: row.account_id.is_some(),
            account_active: row.account_active,
            watch_requested: row.watch_requested,
            revoked: row.revoked,
            configuration_matches: self.configuration_matches(row),
            inbox_polled_slug: self.inbox_polled(&row.slug),
            inbox_failed: row.inbox_failed,
            inbox_reconnect_required: row.inbox_reconnect_required,
            has_activity_reader: self.provider.activity(&row.slug).is_some(),
            activity_failed: row.activity_failed,
            triggers_enabled: row.triggers_enabled,
            has_trigger: row.trigger_id.is_some(),
        }
    }

    fn change_signal(&self, row: &ConnectionRow) -> bool {
        change_signal_facts(&self.watch_facts(row))
    }

    /// Fire one drain pass off the webhook path (upstream
    /// `void background(drain)` after insert). Single-flight
    /// inside `drain`; no-op without a wake port.
    pub fn kick_drain(self: &Arc<Self>) {
        if self.wake_port().is_none() {
            return;
        }
        let service = self.clone();
        tokio::spawn(async move {
            service.drain().await;
        });
    }
}

impl Integrations {
    /// Event delivery pass (upstream `drain()`,
    /// integrations.ts:2389): discard pass for events whose
    /// connection no longer matches (unless a same-account
    /// connection under a different configuration exists),
    /// then up to 20 claimed events delivered through the
    /// wake port. Wake `Err` requeues fenced and breaks the
    /// batch (head-of-line stop preserves order); a lost
    /// fence leaves the row `processing` for the 5-minute
    /// stale reclaim (at-least-once — downstream `signal()`
    /// is an upsert). Settle failure is logged only.
    pub async fn drain(&self) {
        if !self.provider.configured() {
            return;
        }
        if self.state.draining.swap(true, Ordering::SeqCst) {
            return;
        }
        let outcome = self.drain_pass().await;
        self.state.draining.store(false, Ordering::SeqCst);
        if let Err(error) = outcome {
            self.log_failure("integration_drain", &error);
        }
    }

    async fn drain_pass(&self) -> ServiceResult<()> {
        let Some(wake) = self.wake_port() else {
            return Ok(());
        };
        let configuration_id = self.provider.configuration_id();
        let scope_matching = MATCHING_CONNECTION.to_string();
        // Discard pass.
        sqlx::query(AssertSqlSafe(format!(
            "UPDATE integration_events e SET state='discarded' \
             WHERE e.provider_id=$1 AND e.owner_id=$2 \
             AND e.state IN ('queued','processing') \
             AND NOT EXISTS (SELECT 1 FROM app_connections c WHERE {scope_matching} \
               AND ($3::text IS NULL OR c.configuration_id=$3)) \
             AND NOT EXISTS (SELECT 1 FROM app_connections c WHERE c.owner_id=e.owner_id \
               AND c.provider_id=e.provider_id AND c.account_id=e.account_id \
               AND $3::text IS NOT NULL AND c.configuration_id IS DISTINCT FROM $3)"
        )))
        .bind(&self.provider_id)
        .bind(&self.owner_id)
        .bind(&configuration_id)
        .execute(&self.pool)
        .await?;
        let mut delivered_any = false;
        for _ in 0..20 {
            let claimed = sqlx::query(AssertSqlSafe(format!(
                "WITH next AS (SELECT e.id FROM integration_events e \
                 WHERE e.provider_id=$1 AND e.owner_id=$2 \
                 AND e.state IN ('queued','processing') \
                 AND (e.state='queued' OR e.claimed_at < now()-interval '5 minutes') \
                 AND EXISTS (SELECT 1 FROM app_connections c WHERE {scope_matching} \
                   AND ($3::text IS NULL OR c.configuration_id=$3)) \
                 ORDER BY e.created_at LIMIT 1 FOR UPDATE SKIP LOCKED) \
                 UPDATE integration_events e SET state='processing', claimed_at=now() \
                 FROM next WHERE e.id=next.id \
                 RETURNING e.id, e.summary, e.claimed_at"
            )))
            .bind(&self.provider_id)
            .bind(&self.owner_id)
            .bind(&configuration_id)
            .fetch_optional(&self.pool)
            .await?;
            let Some(claimed) = claimed else {
                break;
            };
            let event_id: String = claimed.get("id");
            let summary: String = claimed.get("summary");
            let claim: time::OffsetDateTime = claimed.get("claimed_at");
            if !self
                .event_is_current(&event_id, claim, &configuration_id)
                .await?
            {
                continue;
            }
            let connection_id = self
                .matching_connection_id(&event_id, &configuration_id)
                .await?;
            match wake.record_event(&summary, &event_id, connection_id).await {
                Ok(_) => {
                    self.settle_event_state(&event_id, claim, &configuration_id, "delivered")
                        .await?;
                    delivered_any = true;
                }
                Err(error) => {
                    self.log_failure("integration_wake", &error);
                    let _ = self
                        .settle_event_state(&event_id, claim, &configuration_id, "queued")
                        .await;
                    break;
                }
            }
        }
        if delivered_any && let Err(error) = wake.settle().await {
            self.log_failure("proactive_due", &error);
        }
        Ok(())
    }

    async fn event_is_current(
        &self,
        event_id: &str,
        claim: time::OffsetDateTime,
        configuration_id: &Option<String>,
    ) -> ServiceResult<bool> {
        let row = sqlx::query(AssertSqlSafe(format!(
            "SELECT e.id FROM integration_events e JOIN app_connections c \
             ON {MATCHING_CONNECTION} \
             WHERE e.provider_id=$1 AND e.owner_id=$2 \
             AND ($3::text IS NULL OR c.configuration_id=$3) \
             AND e.id=$4 AND e.state='processing' AND e.claimed_at=$5"
        )))
        .bind(&self.provider_id)
        .bind(&self.owner_id)
        .bind(configuration_id)
        .bind(event_id)
        .bind(claim)
        .fetch_optional(&self.pool)
        .await?;
        Ok(row.is_some())
    }

    async fn matching_connection_id(
        &self,
        event_id: &str,
        configuration_id: &Option<String>,
    ) -> ServiceResult<Option<Uuid>> {
        let row = sqlx::query(AssertSqlSafe(format!(
            "SELECT c.id FROM integration_events e JOIN app_connections c \
             ON {MATCHING_CONNECTION} \
             WHERE e.id=$4 AND e.provider_id=$1 AND e.owner_id=$2 \
             AND ($3::text IS NULL OR c.configuration_id=$3) LIMIT 1"
        )))
        .bind(&self.provider_id)
        .bind(&self.owner_id)
        .bind(configuration_id)
        .bind(event_id)
        .fetch_optional(&self.pool)
        .await?;
        Ok(row.as_ref().map(|row| row.get::<Uuid, _>("id")))
    }

    async fn settle_event_state(
        &self,
        event_id: &str,
        claim: time::OffsetDateTime,
        configuration_id: &Option<String>,
        state: &str,
    ) -> ServiceResult<()> {
        sqlx::query(AssertSqlSafe(format!(
            "UPDATE integration_events e SET state=$6 \
             WHERE e.provider_id=$1 AND e.owner_id=$2 AND e.id=$4 \
             AND e.state='processing' AND e.claimed_at=$5 \
             AND EXISTS (SELECT 1 FROM app_connections c WHERE {MATCHING_CONNECTION} \
               AND ($3::text IS NULL OR c.configuration_id=$3))"
        )))
        .bind(&self.provider_id)
        .bind(&self.owner_id)
        .bind(configuration_id)
        .bind(event_id)
        .bind(claim)
        .bind(state)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Hourly-gated prune (upstream `pruneEvents`): delete
    /// terminal events older than 30 days, max 1000 rows;
    /// failure reschedules 60 s out, never throws.
    pub async fn prune_events(&self) {
        let now_ms = unix_ms_now();
        {
            let last = self.state.last_prune_at_ms.lock().await;
            if !prune_due(*last, now_ms) {
                return;
            }
        }
        let result = sqlx::query(
            "DELETE FROM integration_events WHERE owner_id=$1 \
             AND state IN ('delivered','discarded') \
             AND created_at < now()-interval '30 days' \
             AND id IN (SELECT id FROM integration_events \
               WHERE owner_id=$1 AND state IN ('delivered','discarded') \
               AND created_at < now()-interval '30 days' LIMIT 1000)",
        )
        .bind(&self.owner_id)
        .execute(&self.pool)
        .await;
        let mut last = self.state.last_prune_at_ms.lock().await;
        *last = Some(match result {
            Ok(_) => now_ms,
            Err(_) => prune_last_after_failure(now_ms),
        });
    }

    /// Gmail cursor poll (upstream `pollInboxes`): claim
    /// due rows (+15 min, claim-id fenced, LIMIT 4, `only`
    /// bypasses due+limit), poll under a 30 s deadline,
    /// then one transaction advancing cursor + inserting
    /// one event per message (`ON CONFLICT` revives
    /// `discarded`→`queued`, never touches `delivered`).
    /// Without `only`, the preparation-pause gate skips the
    /// whole poll. Failures are per-connection skip-with-
    /// backoff via `inbox_poll_failed`; never a wake.
    /// Rows run sequentially (upstream `Promise.all`);
    /// per-row outcomes and fencing are identical.
    /// Timer-shaped inbox poll (upstream `pollInboxes()`).
    pub async fn poll_inboxes(&self) {
        self.poll_inboxes_with_only(None).await;
    }

    /// Forced inbox poll for `watch_state` (upstream
    /// `pollInboxes(ids)` — bypasses due filter and limit,
    /// chains behind any in-flight poll).
    pub async fn poll_inboxes_only(&self, only: &[Uuid]) {
        self.poll_inboxes_with_only(Some(only)).await;
    }

    async fn poll_inboxes_with_only(&self, only: Option<&[Uuid]>) {
        if self.state.polling_inboxes.swap(true, Ordering::SeqCst) {
            if only.is_some() {
                while self.state.polling_inboxes.load(Ordering::SeqCst) {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                Box::pin(self.poll_inboxes_with_only(only)).await;
            }
            return;
        }
        let outcome = self.poll_inboxes_pass(only).await;
        self.state.polling_inboxes.store(false, Ordering::SeqCst);
        if let Err(error) = outcome {
            self.log_failure("integration_inbox_poll", &error);
        }
    }

    async fn poll_inboxes_pass(&self, only: Option<&[Uuid]>) -> ServiceResult<()> {
        if !self.provider.configured() {
            return Ok(());
        }
        if only.is_none() && self.paused() {
            return Ok(());
        }
        let configuration_id = self.provider.configuration_id();
        let only_ids: Option<Vec<Uuid>> = only.map(|ids| ids.to_vec());
        let claim_id = Uuid::new_v4().simple().to_string();
        let raw_rows = sqlx::query(
            "WITH due AS (SELECT id FROM app_connections \
             WHERE owner_id=$1 AND provider_id=$2 AND slug='gmail' \
             AND watch_requested AND account_active AND NOT revoked \
             AND NOT inbox_reconnect_required AND account_id IS NOT NULL \
             AND ($3::text IS NULL OR configuration_id=$3) \
             AND (($4::uuid[] IS NULL AND (inbox_poll_at IS NULL OR inbox_poll_at<=now())) \
               OR id=ANY($4::uuid[])) \
             ORDER BY inbox_poll_at NULLS FIRST \
             LIMIT CASE WHEN $4::uuid[] IS NULL THEN 4 END \
             FOR UPDATE SKIP LOCKED) \
             UPDATE app_connections c SET inbox_poll_at=now()+interval '15 minutes', \
             inbox_claim_id=$5 FROM due WHERE c.id=due.id RETURNING c.*",
        )
        .bind(&self.owner_id)
        .bind(&self.provider_id)
        .bind(&configuration_id)
        .bind(&only_ids)
        .bind(&claim_id)
        .fetch_all(&self.pool)
        .await?;
        let rows: Vec<ConnectionRow> = raw_rows.iter().map(ConnectionRow::from_row).collect();
        for row in &rows {
            self.poll_one_inbox(row, &configuration_id).await;
        }
        Ok(())
    }

    async fn poll_one_inbox(&self, row: &ConnectionRow, configuration_id: &Option<String>) {
        let account_id = row.account_id.clone().unwrap_or_default();
        let outcome: Result<nod_ports::IntegrationInboxPoll, InboxPollFailure> = async {
            self.service_wait("background", None)
                .map_err(|_| InboxPollFailure::Other)?;
            match tokio::time::timeout(
                Duration::from_secs(30),
                self.provider
                    .poll_inbox(&account_id, row.inbox_cursor.clone()),
            )
            .await
            {
                Ok(Ok(result)) => Ok(result),
                Ok(Err(error)) => Err(InboxPollFailure::classify(&error)),
                Err(_) => Err(InboxPollFailure::Deadline),
            }
        }
        .await;
        match outcome {
            Ok(result) if !self.is_stopped() => {
                if let Err(error) = self.inbox_checkpoint(row, configuration_id, &result).await {
                    self.log_failure("integration_inbox_checkpoint", &error);
                }
            }
            Ok(_) => {
                self.release_inbox_claim(row).await;
            }
            Err(failure) => {
                if self.is_stopped() {
                    self.release_inbox_claim(row).await;
                } else {
                    self.inbox_poll_failed(row, configuration_id, &failure)
                        .await;
                }
            }
        }
    }

    async fn inbox_checkpoint(
        &self,
        row: &ConnectionRow,
        configuration_id: &Option<String>,
        result: &nod_ports::IntegrationInboxPoll,
    ) -> ServiceResult<()> {
        let account_id = row.account_id.clone().unwrap_or_default();
        let delay_ms = inbox_poll_delay_ms(result.has_more, result.retry_after_ms).unwrap_or(0);
        let mut tx = self.pool.begin().await?;
        let saved = sqlx::query(
            "UPDATE app_connections SET inbox_cursor=$1,inbox_checked_at=now(),\
             inbox_failed=false, \
             inbox_poll_at=CASE WHEN $2 THEN now()+$10::integer*interval '1 millisecond' \
               ELSE inbox_poll_at END \
             WHERE id=$3 AND owner_id=$4 AND provider_id=$5 AND account_id=$6 \
             AND watch_revision=$7 AND inbox_claim_id=$8 \
             AND watch_requested AND account_active AND NOT revoked \
             AND ($9::text IS NULL OR configuration_id=$9) RETURNING id",
        )
        .bind(&result.cursor)
        .bind(result.has_more)
        .bind(row.id)
        .bind(&self.owner_id)
        .bind(&self.provider_id)
        .bind(&account_id)
        .bind(row.watch_revision)
        .bind(row.inbox_claim_id.as_deref())
        .bind(configuration_id)
        .bind(delay_ms)
        .fetch_optional(&mut *tx)
        .await?;
        let mut saved_count = 0usize;
        if saved.is_some() {
            saved_count = 1;
            let paused_now = self.paused();
            for message in &result.messages {
                let summary = inbox_event_summary(row.id, message, paused_now);
                sqlx::query(
                    "INSERT INTO integration_events \
                     (id,owner_id,summary,slug,account_id,provider_id,poll_connection_id) \
                     VALUES ($1,$2,$3,'gmail',$4,$5,$6) \
                     ON CONFLICT(id) DO UPDATE SET \
                       poll_connection_id=EXCLUDED.poll_connection_id, \
                       state=CASE WHEN integration_events.state='discarded' \
                         THEN 'queued' ELSE integration_events.state END \
                     WHERE integration_events.owner_id=EXCLUDED.owner_id \
                       AND integration_events.provider_id=EXCLUDED.provider_id \
                       AND integration_events.account_id=EXCLUDED.account_id \
                       AND integration_events.state<>'delivered'",
                )
                .bind(poll_event_id(&self.provider_id, &account_id, &message.id))
                .bind(&self.owner_id)
                .bind(&summary)
                .bind(&account_id)
                .bind(&self.provider_id)
                .bind(row.id)
                .execute(&mut *tx)
                .await?;
            }
        }
        tx.commit().await?;
        if saved_count > 0 {
            self.events.refresh();
        }
        Ok(())
    }

    /// Fenced failure write (upstream catch): mark failed,
    /// set reconnect-required only on cursor expiry (with
    /// the synthetic expired-history event in the same
    /// statement), and apply the classified retry delay.
    async fn inbox_poll_failed(
        &self,
        row: &ConnectionRow,
        configuration_id: &Option<String>,
        failure: &InboxPollFailure,
    ) {
        let account_id = row.account_id.clone().unwrap_or_default();
        let result = sqlx::query(
            "WITH failed AS (UPDATE app_connections SET inbox_failed=true, \
             inbox_reconnect_required=$7, \
             inbox_poll_at=CASE WHEN $11::integer IS NULL THEN inbox_poll_at \
               ELSE now()+$11::integer*interval '1 millisecond' END \
             WHERE id=$1 AND owner_id=$2 AND provider_id=$3 AND account_id=$4 \
             AND watch_revision=$5 AND inbox_claim_id=$6 \
             AND watch_requested AND account_active AND NOT revoked \
             AND ($10::text IS NULL OR configuration_id=$10) RETURNING id) \
             INSERT INTO integration_events \
               (id,owner_id,summary,slug,account_id,provider_id,poll_connection_id) \
             SELECT $8,$2,$9,'gmail',$4,$3,id FROM failed WHERE $7 \
             ON CONFLICT(id) DO NOTHING",
        )
        .bind(row.id)
        .bind(&self.owner_id)
        .bind(&self.provider_id)
        .bind(&account_id)
        .bind(row.watch_revision)
        .bind(row.inbox_claim_id.as_deref())
        .bind(failure.reconnect_required())
        .bind(inbox_expired_event_id(
            &self.provider_id,
            row.id,
            row.watch_revision,
        ))
        .bind(inbox_expired_summary(row.id))
        .bind(configuration_id)
        .bind(failure.retry_after_ms())
        .execute(&self.pool)
        .await;
        match result {
            Ok(_) => self.events.refresh(),
            Err(error) => self.log_failure("integration_inbox_failed_write", &error),
        }
    }

    /// Stop-aborted mid-poll: release the claim with no
    /// failure flag (upstream `stop.signal.aborted` path).
    async fn release_inbox_claim(&self, row: &ConnectionRow) {
        let account_id = row.account_id.clone().unwrap_or_default();
        let _ = sqlx::query(
            "UPDATE app_connections SET inbox_poll_at=now(),inbox_claim_id=NULL \
             WHERE id=$1 AND owner_id=$2 AND provider_id=$3 AND account_id=$4 \
             AND watch_revision=$5 AND inbox_claim_id=$6",
        )
        .bind(row.id)
        .bind(&self.owner_id)
        .bind(&self.provider_id)
        .bind(&account_id)
        .bind(row.watch_revision)
        .bind(row.inbox_claim_id.as_deref())
        .execute(&self.pool)
        .await;
    }

    /// Change-token poll (upstream `pollActivityChanges`):
    /// claim due activity-reader rows (+30 min, LIMIT 4,
    /// `only` bypasses due+limit), read `change_token`
    /// under a 15 s deadline, validate 1..2048 chars, then
    /// fenced token write. Any failure (including backoff)
    /// marks failed with a 5-minute retry. Emits no wake —
    /// the token is consumed by proactivity catalog diff
    /// and `watch_state`. Discovered rows are never polled
    /// here: they live in `discovered_connections`, not
    /// `app_connections`.
    /// Timer-shaped activity poll (upstream
    /// `pollActivityChanges()`).
    pub async fn poll_activity_changes(&self) {
        self.poll_activity_changes_with_only(None).await;
    }

    /// Forced activity poll for `watch_state` (upstream
    /// `pollActivityChanges(ids)`).
    pub async fn poll_activity_changes_only(&self, only: &[Uuid]) {
        self.poll_activity_changes_with_only(Some(only)).await;
    }

    async fn poll_activity_changes_with_only(&self, only: Option<&[Uuid]>) {
        if self.state.polling_activity.swap(true, Ordering::SeqCst) {
            if only.is_some() {
                while self.state.polling_activity.load(Ordering::SeqCst) {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                Box::pin(self.poll_activity_changes_with_only(only)).await;
            }
            return;
        }
        let outcome = self.poll_activity_pass(only).await;
        self.state.polling_activity.store(false, Ordering::SeqCst);
        if let Err(error) = outcome {
            self.log_failure("integration_activity_poll", &error);
        }
    }

    async fn poll_activity_pass(&self, only: Option<&[Uuid]>) -> ServiceResult<()> {
        if !self.provider.configured() {
            return Ok(());
        }
        let snapshot = self.connection_rows().await?;
        let mut services: Vec<String> = Vec::new();
        for row in &snapshot {
            if self.provider.activity(&row.slug).is_some() && !services.contains(&row.slug) {
                services.push(row.slug.clone());
            }
        }
        if services.is_empty() {
            return Ok(());
        }
        let configuration_id = self.provider.configuration_id();
        let only_ids: Option<Vec<Uuid>> = only.map(|ids| ids.to_vec());
        let claim_id = Uuid::new_v4().simple().to_string();
        let raw_rows = sqlx::query(
            "WITH due AS (SELECT id FROM app_connections \
             WHERE owner_id=$1 AND provider_id=$2 AND slug=ANY($3::text[]) \
             AND watch_requested AND account_active AND NOT revoked \
             AND account_id IS NOT NULL \
             AND ($4::text IS NULL OR configuration_id=$4) \
             AND (($6::uuid[] IS NULL AND (activity_poll_at IS NULL OR activity_poll_at<=now())) \
               OR id=ANY($6::uuid[])) \
             ORDER BY activity_poll_at NULLS FIRST \
             LIMIT CASE WHEN $6::uuid[] IS NULL THEN 4 END \
             FOR UPDATE SKIP LOCKED) \
             UPDATE app_connections c SET activity_poll_at=now()+interval '30 minutes', \
             activity_claim_id=$5 FROM due WHERE c.id=due.id RETURNING c.*",
        )
        .bind(&self.owner_id)
        .bind(&self.provider_id)
        .bind(&services)
        .bind(&configuration_id)
        .bind(&claim_id)
        .bind(&only_ids)
        .fetch_all(&self.pool)
        .await?;
        let rows: Vec<ConnectionRow> = raw_rows.iter().map(ConnectionRow::from_row).collect();
        for row in &rows {
            self.poll_one_activity(row).await;
        }
        Ok(())
    }

    async fn poll_one_activity(&self, row: &ConnectionRow) {
        let account_id = row.account_id.clone().unwrap_or_default();
        let reader = self.provider.activity(&row.slug);
        let account_for_poll = account_id.clone();
        let token: Result<String, ()> = async move {
            let reader = reader.ok_or(())?;
            self.service_wait("background", None).map_err(|_| ())?;
            match tokio::time::timeout(
                Duration::from_secs(15),
                reader.change_token(&account_for_poll),
            )
            .await
            {
                Ok(Ok(token)) if valid_change_token(&token) => Ok(token),
                _ => Err(()),
            }
        }
        .await;
        match token {
            Ok(token) => {
                let _ = sqlx::query(
                    "UPDATE app_connections SET activity_token=$1,activity_failed=false \
                     WHERE id=$2 AND owner_id=$3 AND provider_id=$4 AND account_id=$5 \
                     AND watch_revision=$6 AND activity_claim_id=$7 \
                     AND watch_requested AND account_active AND NOT revoked \
                     AND configuration_id IS NOT DISTINCT FROM $8",
                )
                .bind(&token)
                .bind(row.id)
                .bind(&self.owner_id)
                .bind(&self.provider_id)
                .bind(&account_id)
                .bind(row.watch_revision)
                .bind(row.activity_claim_id.as_deref())
                .bind(row.configuration_id.as_deref())
                .execute(&self.pool)
                .await;
            }
            Err(()) => {
                let _ = sqlx::query(
                    "UPDATE app_connections SET activity_failed=true, \
                     activity_poll_at=now()+interval '5 minutes' \
                     WHERE id=$1 AND owner_id=$2 AND provider_id=$3 AND account_id=$4 \
                     AND watch_revision=$5 AND activity_claim_id=$6 \
                     AND configuration_id IS NOT DISTINCT FROM $7 \
                     AND watch_requested AND account_active AND NOT revoked",
                )
                .bind(row.id)
                .bind(&self.owner_id)
                .bind(&self.provider_id)
                .bind(&account_id)
                .bind(row.watch_revision)
                .bind(row.activity_claim_id.as_deref())
                .bind(row.configuration_id.as_deref())
                .execute(&self.pool)
                .await;
            }
        }
    }

    /// Upstream `watchable(ids)` (§1f): every id exists and
    /// carries a healthy change signal.
    pub async fn watchable(&self, connection_ids: &[Uuid]) -> bool {
        let Ok(rows) = self.connection_rows().await else {
            return false;
        };
        connection_ids.iter().all(|id| {
            rows.iter()
                .any(|row| row.id == *id && self.change_signal(row))
        })
    }

    /// Upstream `watchState(ids)`: force inline polls,
    /// re-check, then SHA-256 over sorted
    /// `[id, watch_revision, inbox_cursor, activity_token,
    /// latest event]` — schedules use this as the
    /// unchanged-marker. `None` when any id is unwatchable
    /// before or after the forced polls.
    pub async fn watch_state(&self, connection_ids: &[Uuid]) -> Option<String> {
        if !self.watchable(connection_ids).await {
            return None;
        }
        self.poll_inboxes_only(connection_ids).await;
        self.poll_activity_changes_only(connection_ids).await;
        let rows: Vec<ConnectionRow> = self
            .connection_rows()
            .await
            .ok()?
            .into_iter()
            .filter(|row| connection_ids.contains(&row.id))
            .collect();
        if rows.len() != connection_ids.len() || !rows.iter().all(|row| self.change_signal(row)) {
            return None;
        }
        let accounts: Vec<String> = rows
            .iter()
            .filter_map(|row| row.account_id.clone())
            .collect();
        let event_rows = sqlx::query(
            "SELECT account_id,slug,max(created_at)::text AS latest \
             FROM integration_events WHERE owner_id=$1 AND provider_id=$2 \
             AND account_id=ANY($3::text[]) GROUP BY 1,2",
        )
        .bind(&self.owner_id)
        .bind(&self.provider_id)
        .bind(&accounts)
        .fetch_all(&self.pool)
        .await
        .ok()?;
        let latest_of = |account_id: &Option<String>, slug: &str| {
            event_rows.iter().find_map(|row| {
                let event_account: Option<String> = row.get("account_id");
                let event_slug: String = row.get("slug");
                if event_account.as_deref() == account_id.as_deref() && event_slug == slug {
                    row.get::<Option<String>, _>("latest")
                } else {
                    None
                }
            })
        };
        let items: Vec<WatchStateItem> = rows
            .iter()
            .map(|row| WatchStateItem {
                connection_id: row.id.to_string(),
                watch_revision: row.watch_revision,
                inbox_cursor: row.inbox_cursor.clone(),
                activity_token: row.activity_token.clone(),
                latest_event: latest_of(&row.account_id, &row.slug),
            })
            .collect();
        Some(watch_state_hash(&items))
    }

    /// Upstream `activitySources()` (§1d): managed
    /// connections with an activity reader, token fallback
    /// `'initial'`, `active` false when failed. The Rust
    /// port has no `changeToken` presence predicate, so
    /// reader presence stands in for it (a failing reader
    /// flips `activity_failed`, which gates `active`).
    pub async fn activity_sources(&self) -> ServiceResult<Vec<ActivitySource>> {
        let rows = self.connection_rows().await?;
        let mut result = Vec::new();
        for row in &rows {
            let Some(reader) = self.provider.activity(&row.slug) else {
                continue;
            };
            if row.account_id.is_none() || row.revoked || !self.configuration_matches(row) {
                continue;
            }
            let account_id = row.account_id.clone().unwrap_or_default();
            let identity = reader.identity(&account_id, row.account_email.as_deref());
            // Reader presence stands in for upstream
            // `checked = Boolean(reader.changeToken)` (see
            // doc comment), so `active`/`eventDriven` below
            // use it directly.
            result.push(ActivitySource {
                connection_id: row.id,
                account: row
                    .account_email
                    .clone()
                    .or_else(|| row.account_name.clone())
                    .unwrap_or_else(|| row.slug.clone()),
                service: row.slug.clone(),
                revision: activity_revision_hex(
                    &row.provider_id,
                    row.configuration_id.as_deref(),
                    &row.slug,
                    &identity,
                ),
                active: row.account_active && row.watch_requested && !row.activity_failed,
                change_token: Some(change_token_or_initial(row.activity_token.as_deref())),
                // Upstream: `watch_requested && (checked ||
                // native || live trigger)`; reader presence
                // as `checked` collapses this to
                // `watch_requested`.
                event_driven: row.watch_requested,
            });
        }
        Ok(result)
    }

    /// Recorded-activity read for one managed connection
    /// (upstream `readActivity`, `integrations.ts:2104`; Gap-4
    /// row 1): resolve the connection row + its activity reader,
    /// check the caller's revision against the live identity
    /// revision, read, then re-check the revision mid-read — a
    /// moved source fails closed with upstream's changed text
    /// instead of returning a batch read under a stale revision.
    pub async fn read_activity(
        &self,
        connection_id: Uuid,
        query: &nod_ports::ObservationQuery,
        cancel: CancellationToken,
    ) -> Result<nod_ports::ObservationBatch, String> {
        const UNAVAILABLE: &str = "This source is unavailable.";
        const CHANGED: &str = "The source changed before its read.";
        let revision_of =
            |row: &ConnectionRow, reader: &Arc<dyn nod_ports::ActivityReader>| -> String {
                let account_id = row.account_id.as_deref().unwrap_or_default();
                let identity = reader.identity(account_id, row.account_email.as_deref());
                activity_revision_hex(
                    &row.provider_id,
                    row.configuration_id.as_deref(),
                    &row.slug,
                    &identity,
                )
            };
        let rows = self
            .connection_rows()
            .await
            .map_err(|error| error.message.clone())?;
        let Some(row) = rows.iter().find(|row| row.id == connection_id) else {
            return Err(UNAVAILABLE.to_string());
        };
        if row.account_id.is_none() || row.revoked || !self.configuration_matches(row) {
            return Err(UNAVAILABLE.to_string());
        }
        let Some(reader) = self.provider.activity(&row.slug) else {
            return Err(UNAVAILABLE.to_string());
        };
        let current = revision_of(row, &reader);
        if query.revision.as_deref().is_some_and(|rev| rev != current) {
            return Err(CHANGED.to_string());
        }
        if cancel.is_cancelled() {
            return Err(UNAVAILABLE.to_string());
        }
        let account_id = row.account_id.clone().unwrap_or_default();
        let batch = reader
            .read(&account_id, query)
            .await
            .map_err(|error| error.to_string())?;
        // Mid-read recheck: re-resolve the row and revision; a
        // configuration/account change during the read discards
        // the batch rather than serving it under the old revision.
        let rows = self
            .connection_rows()
            .await
            .map_err(|error| error.message.clone())?;
        match rows.iter().find(|row| row.id == connection_id) {
            Some(row)
                if row.account_id.is_some()
                    && !row.revoked
                    && self.configuration_matches(row)
                    && revision_of(row, &reader) == current => {}
            _ => return Err(CHANGED.to_string()),
        }
        Ok(batch)
    }

    /// Derived discovered status for one row (no polling —
    /// see `discovered_status`). Missing/replaced rows are
    /// still reported from `reconnect_required` alone;
    /// execution selection (`discovered_row(active_only)`)
    /// remains the gate for calls.
    pub async fn discovered_status_for(
        &self,
        connection_id: Uuid,
    ) -> ServiceResult<Option<&'static str>> {
        let row = sqlx::query(
            "SELECT reconnect_required FROM discovered_connections \
             WHERE owner_id=$1 AND id=$2",
        )
        .bind(&self.owner_id)
        .bind(connection_id)
        .fetch_optional(&self.pool)
        .await?;
        Ok(row
            .as_ref()
            .map(|row| discovered_status(row.get::<bool, _>("reconnect_required"))))
    }
}

/// Schedules `WatchPort` over the integrations loops
/// (upstream `watchable`/`watchState` dependencies).
#[async_trait::async_trait]
impl crate::schedules::WatchPort for Integrations {
    async fn watchable(&self, connection_ids: &[Uuid]) -> bool {
        Integrations::watchable(self, connection_ids).await
    }

    async fn watch_state(&self, connection_ids: &[Uuid]) -> Option<String> {
        Integrations::watch_state(self, connection_ids).await
    }
}

impl Integrations {
    /// The 5-second loop body (spawnable task): upstream
    /// single `setInterval` firing drain, prune,
    /// sync-watches, inbox poll, activity poll in that
    /// order, each phase admission-gated and single-flight
    /// inside its own function, every failure logged and
    /// swallowed. First tick after 5 s, like `setInterval`.
    pub async fn run_loop(self: Arc<Self>, gate: LoopGate) {
        *self.state.shutdown_flag.write().expect("shutdown lock") = Some(gate.shutdown_flag());
        let mut ticker = tokio::time::interval(Duration::from_secs(5));
        ticker.tick().await;
        while !gate.shutdown_requested() {
            ticker.tick().await;
            if !gate.enter() {
                continue;
            }
            self.drain().await;
            if !gate.enter() {
                continue;
            }
            self.prune_events().await;
            if !gate.enter() {
                continue;
            }
            self.sync_watches().await;
            if !gate.enter() {
                continue;
            }
            self.poll_inboxes().await;
            if !gate.enter() {
                continue;
            }
            self.poll_activity_changes().await;
        }
    }

    /// Spawn `run_loop` (composition root owns the handle;
    /// upstream `.unref()` timer never keeps the process
    /// alive alone — the shutdown flag ends the task).
    pub fn spawn_loop(self: &Arc<Self>, gate: LoopGate) -> tokio::task::JoinHandle<()> {
        let service = self.clone();
        tokio::spawn(async move {
            service.run_loop(gate).await;
        })
    }
}

// ---- Agent-runtime execution surface (Phase 4 Slice 3) ----
//
// Port of upstream `execute` / `prepare` / `assertOffered` /
// `executeApproved` (`src/server/integrations.ts`). The
// confirmed-approval path calls `execute_approved` directly;
// the agent-runtime direct path calls `execute`, which adds
// `SEARCH_TOOLS` inline handling, `service_wait`, and
// `prepare`. Errors raised before the dispatch point carry
// `not_run = true` (upstream `error.notRun`), which the
// approvals executor maps to `expired`; post-dispatch
// failures map to `uncertain`. Never retry either here.

/// Upstream `matchingService`: the longest known slug whose
/// upper-case form prefixes `action` as `${SLUG}_`.
fn matching_service(action: &str, services: &HashSet<String>) -> Option<String> {
    services
        .iter()
        .filter(|slug| action.starts_with(&format!("{}_", slug.to_uppercase())))
        .max_by_key(|slug| slug.len())
        .cloned()
}

/// Upstream `actionToolkit` action-shape guard:
/// `^[A-Z][A-Z0-9_]*_[A-Z0-9_]+$`.
fn valid_action_shape(action: &str) -> bool {
    let mut parts = action.split('_');
    let Some(first) = parts.next() else {
        return false;
    };
    let mut chars = first.chars();
    match chars.next() {
        Some(c) if c.is_ascii_uppercase() => {}
        _ => return false,
    }
    if !first
        .bytes()
        .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
    {
        return false;
    }
    let rest: Vec<&str> = parts.collect();
    !rest.is_empty()
        && rest.iter().all(|part| {
            !part.is_empty()
                && part
                    .bytes()
                    .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
        })
}

fn is_local_files_action(action: &str) -> bool {
    action.starts_with("LOCAL_FILES_")
}

fn is_connected_action(action: &str) -> bool {
    matches!(
        action,
        "CONNECTED_HTTP" | "CONNECTED_MCP_CALL" | "CONNECTED_CLI"
    )
}

/// True when any nested object carries a `workspaceFile`
/// string reference (upstream `hasWorkspaceFiles`).
fn has_workspace_files(value: &Value) -> bool {
    match value {
        Value::Object(map) => {
            map.get("workspaceFile").is_some_and(Value::is_string)
                || map.values().any(has_workspace_files)
        }
        Value::Array(items) => items.iter().any(has_workspace_files),
        _ => false,
    }
}

/// True when every `workspaceFile` reference is already
/// pinned with `size` + `sha256` (upstream
/// `pinnedWorkspaceFiles`).
fn pinned_workspace_files(value: &Value) -> bool {
    match value {
        Value::Object(map) => {
            let own = match map.get("workspaceFile") {
                Some(Value::String(_)) => {
                    map.get("size").is_some_and(Value::is_number)
                        && map
                            .get("sha256")
                            .and_then(Value::as_str)
                            .is_some_and(|digest| {
                                digest.len() == 64 && digest.bytes().all(|b| b.is_ascii_hexdigit())
                            })
                }
                _ => true,
            };
            own && map.values().all(pinned_workspace_files)
        }
        Value::Array(items) => items.iter().all(pinned_workspace_files),
        _ => true,
    }
}

fn not_run_error(mut error: IntegrationError) -> IntegrationError {
    error.not_run = true;
    error
}

impl Integrations {
    /// Upstream `knownServices`: builtins + provider-supported
    /// + catalog-cached slugs + connected row slugs.
    ///
    /// The catalog snapshot is read without awaiting a fetch so
    /// resolution never blocks on the network.
    fn known_services(&self, rows: &[ConnectionRow]) -> HashSet<String> {
        let mut services: HashSet<String> = BUILTIN_SERVICES
            .iter()
            .map(|service| service.slug.to_string())
            .collect();
        services.extend(
            self.provider
                .supported_services()
                .into_iter()
                .filter(|slug| slug != "notion_mcp"),
        );
        if let Ok(cache) = self.state.service_catalog.try_lock()
            && let Some(catalog) = cache.as_ref()
        {
            services.extend(catalog.keys().cloned());
        }
        services.extend(rows.iter().map(|row| row.slug.clone()));
        services
    }

    /// Upstream `actionToolkit`: validate the action shape,
    /// resolve the owning service slug, and check a supplied
    /// `connectionId` belongs to it.
    async fn action_toolkit(
        &self,
        action: &str,
        connection_id: Option<&str>,
    ) -> ServiceResult<String> {
        if !valid_action_shape(action) {
            return Err(service_error(
                403,
                "This action is outside the connected apps.",
            ));
        }
        let rows = self.connection_rows().await?;
        let selected = match connection_id {
            Some(connection_id) => Some(
                rows.iter()
                    .find(|row| row.id.to_string() == connection_id)
                    .ok_or_else(|| service_error(404, "This connected account is unavailable."))?,
            ),
            None => None,
        };
        let slug = matching_service(action, &self.known_services(&rows))
            .ok_or_else(|| service_error(403, "This action is outside the connected apps."))?;
        if slug == "notion_mcp" {
            return Err(service_error(409, RETIRED_NOTION_MESSAGE));
        }
        if let Some(row) = selected
            && row.slug != slug
        {
            return Err(service_error(404, "This connected account is unavailable."));
        }
        Ok(slug)
    }

    /// Upstream `selectedConnection`: a UUID `connectionId`
    /// is required, then toolkit slug + row selection.
    async fn selected_connection(
        &self,
        action: &str,
        args: &Value,
    ) -> ServiceResult<ConnectionRow> {
        let connection_id = args
            .as_object()
            .and_then(|object| object.get("connectionId"))
            .and_then(Value::as_str)
            .filter(|value| value.parse::<Uuid>().is_ok())
            .ok_or_else(|| service_error(409, "Choose a connected account for this action."))?;
        let slug = self.action_toolkit(action, Some(connection_id)).await?;
        self.select_connection(&slug, Some(connection_id), false)
            .await
    }

    /// Upstream `withAccountSession` prologue: provider
    /// session creation for exactly `rows`, then a re-read
    /// proving every row is unchanged (revoked / inactive /
    /// reconfigured / account-switched rows refuse as
    /// `notRun`). The caller owns `delete_session` on every
    /// path (upstream `finally`).
    async fn account_session(
        &self,
        rows: &[ConnectionRow],
    ) -> ServiceResult<(
        Arc<dyn nod_ports::IntegrationSession>,
        Arc<dyn IntegrationProvider>,
    )> {
        for row in rows {
            if !self.configuration_matches(row) {
                return Err(not_run_error(service_error(
                    404,
                    "This connected account is unavailable.",
                )));
            }
        }
        let provider = self.required_provider()?;
        let mut accounts: std::collections::BTreeMap<String, Vec<String>> =
            std::collections::BTreeMap::new();
        for row in rows {
            accounts
                .entry(row.slug.clone())
                .or_default()
                .push(row.account_id.clone().unwrap_or_default());
        }
        let session = provider
            .create_session(&self.owner_id, &accounts)
            .await
            .map_err(port_error)?;
        let current = match self.connection_rows().await {
            Ok(current) => current,
            Err(error) => {
                let _ = provider.delete_session(session.id()).await;
                return Err(error);
            }
        };
        for row in rows {
            let latest = current.iter().find(|candidate| candidate.id == row.id);
            let unchanged = latest.is_some_and(|latest| {
                !latest.revoked
                    && latest.account_active
                    && self.configuration_matches(latest)
                    && latest.provider_id == row.provider_id
                    && latest.watch_revision == row.watch_revision
                    && latest.account_id == row.account_id
            });
            if !unchanged {
                let _ = provider.delete_session(session.id()).await;
                return Err(not_run_error(service_error(
                    404,
                    "This connected account is unavailable.",
                )));
            }
        }
        Ok((session, provider))
    }

    async fn close_session(
        provider: &dyn IntegrationProvider,
        session: &dyn nod_ports::IntegrationSession,
    ) {
        let _ = provider.delete_session(session.id()).await;
    }

    /// Upstream `assertOffered` (request path only): when the
    /// provider is configured, not backing off, and this
    /// action is not already known-offered, ask a bounded
    /// (15 s) account session whether it offers the action.
    /// Asking failures fail open; a definite `false` refuses.
    pub async fn assert_offered(&self, action: &str) -> ServiceResult<()> {
        if self.state.offered_actions.lock().await.contains(action)
            || !self.provider.configured()
            || self.provider.connection_backoff().is_some()
        {
            return Ok(());
        }
        let rows = match self.connection_rows().await {
            Ok(rows) => rows,
            Err(_) => return Ok(()),
        };
        let Some(slug) = matching_service(action, &self.known_services(&rows)) else {
            return Ok(());
        };
        if slug == "notion_mcp" {
            return Ok(());
        }
        // Direct (discovered) apps have no Rust catalog
        // service yet; there is no row to ask, so fail open
        // exactly like upstream's no-row branch.
        let Some(row) = rows.iter().find(|candidate| {
            candidate.slug == slug
                && candidate.account_id.is_some()
                && !candidate.revoked
                && candidate.account_active
                && self.configuration_matches(candidate)
        }) else {
            return Ok(());
        };
        let row = row.clone();
        let offered = async {
            let (session, provider) = self.account_session(std::slice::from_ref(&row)).await?;
            let answer =
                tokio::time::timeout(Duration::from_secs(15), session.offers(action)).await;
            Self::close_session(provider.as_ref(), session.as_ref()).await;
            match answer {
                Ok(Ok(offered)) => Ok(offered),
                Ok(Err(error)) => Err(port_error(error)),
                Err(_) => Err(service_error(504, "The connection service timed out.")),
            }
        }
        .await;
        match offered {
            Ok(false) => Err(service_error(
                404,
                &format!(
                    "{action} is not an action the connection service offers, so no app request was sent. Find the exact action name with SEARCH_TOOLS."
                ),
            )),
            Ok(true) => {
                self.state
                    .offered_actions
                    .lock()
                    .await
                    .insert(action.to_string());
                Ok(())
            }
            Err(_) => Ok(()),
        }
    }

    /// Upstream `prepare`: resolve and pin everything the
    /// dispatch needs before any provider call. Managed
    /// actions return args with the resolved `connectionId`
    /// pinned; `CONNECTED_*` validates the saved access path
    /// and returns args unchanged. Workspace-file uploads
    /// need the turn-scoped workspace reader (Phase 4
    /// Slice 9): already-pinned references pass through,
    /// unpinned ones fail explicitly instead of uploading
    /// different bytes than were confirmed.
    pub async fn prepare(&self, action: &str, args: &Value) -> ServiceResult<Value> {
        if is_local_files_action(action) {
            // Local-files slice (Gap-4 row 17): delegate when the
            // service is wired; preserve the hosted-mode 503 text
            // exactly when it is not.
            return match &self.local_files {
                Some(service) => service.prepare(action, args).await,
                None => Err(service_error(503, "Local files are unavailable.")),
            };
        }
        if is_connected_action(action) {
            if self.discovered_transport.is_none() {
                return Err(service_error(
                    503,
                    "Discovered connections are unavailable.",
                ));
            }
            self.discovered_validate(action, args).await?;
            return Ok(args.clone());
        }
        let connection_id = args
            .as_object()
            .and_then(|object| object.get("connectionId"))
            .and_then(Value::as_str)
            .map(str::to_string);
        let slug = self
            .action_toolkit(action, connection_id.as_deref())
            .await?;
        let row = self
            .select_connection(&slug, connection_id.as_deref(), false)
            .await?;
        if has_workspace_files(args) && !pinned_workspace_files(args) {
            return Err(service_error(503, "Workspace file upload is unavailable."));
        }
        let Some(mut prepared) = args.as_object().cloned() else {
            return Err(service_error(
                409,
                "Choose a connected account for this action.",
            ));
        };
        prepared.insert("connectionId".to_string(), json!(row.id.to_string()));
        Ok(Value::Object(prepared))
    }

    /// Upstream `executeApproved`: the confirmed-action
    /// dispatch. Managed actions re-read the selected
    /// connection inside an account session, re-check the
    /// account identity and (when supplied) the account
    /// binding, and only then dispatch; every failure
    /// before that point is `notRun`. Discovered actions
    /// delegate to `discovered_execute` (with `thread_id`
    /// for the `CONNECTED_CLI` workspace runner, upstream
    /// `turn.threadId`); local-file errors keep the file service's verdict.
    pub async fn execute_approved(
        &self,
        action: &str,
        args: &Value,
        expected_binding: Option<&str>,
        cancel: Option<CancellationToken>,
        thread_id: Option<Uuid>,
    ) -> ServiceResult<Value> {
        if is_local_files_action(action) {
            return match &self.local_files {
                Some(service) => service.execute(action, args, cancel).await,
                None => Err(not_run_error(service_error(
                    503,
                    "Local files are unavailable.",
                ))),
            };
        }
        if is_connected_action(action) {
            return self
                .discovered_execute(action, args, expected_binding, cancel, thread_id)
                .await;
        }
        let observed = args
            .as_object()
            .and_then(|object| object.get("connectionId"))
            .and_then(Value::as_str)
            .and_then(|value| value.parse::<Uuid>().ok());
        let known = match observed {
            Some(id) => match self.row_by_id(None, id).await.map_err(not_run_error)? {
                Some(row) => row,
                None => self
                    .selected_connection(action, args)
                    .await
                    .map_err(not_run_error)?,
            },
            None => self
                .selected_connection(action, args)
                .await
                .map_err(not_run_error)?,
        };
        let dispatched = std::sync::atomic::AtomicBool::new(false);
        let permission: Arc<TokioMutex<Option<String>>> = Arc::new(TokioMutex::new(None));
        let result = async {
            let row = self.selected_connection(action, args).await?;
            let mut provider_args = args.as_object().cloned().unwrap_or_default();
            provider_args.remove("connectionId");
            let (session, provider) = self.account_session(std::slice::from_ref(&row)).await?;
            let operation = async {
                let current = self.selected_connection(action, args).await?;
                let binding = self.binding(&row.id.to_string()).await?;
                if current.account_id != row.account_id
                    || (expected_binding.is_some() && binding.as_deref() != expected_binding)
                {
                    return Err(not_run_error(service_error(
                        409,
                        "The selected account changed.",
                    )));
                }
                if let Some(token) = &cancel
                    && token.is_cancelled()
                {
                    return Err(service_error(
                        502,
                        "The app request was cancelled before it ran.",
                    ));
                }
                dispatched.store(true, std::sync::atomic::Ordering::SeqCst);
                match session
                    .execute(action, &provider_args, row.account_id.as_deref())
                    .await
                {
                    Ok(value) => Ok(value),
                    Err(nod_ports::IntegrationError::Permission(denied)) => {
                        *permission.lock().await = Some(denied.to_string());
                        Err(service_error(502, "The app request failed."))
                    }
                    Err(error) => Err(port_error(error)),
                }
            }
            .await;
            Self::close_session(provider.as_ref(), session.as_ref()).await;
            operation
        }
        .await;
        match result {
            Ok(value) => Ok(value),
            Err(error) => {
                let mut failed = if let Some(denied) = permission.lock().await.take() {
                    service_error(
                        403,
                        &format!(
                            "The app request failed: {denied} The selected {} connection ({}) lacks permissions for this action. Preserve this account and prepared work. Do not retry until permissions change. Ask before switching to browser sign-in unless the user already chose that recovery. The connection service's auth configuration must request the missing permission before reconnection can grant it; its operator may need to update it first. If the user chooses to reconnect, use manage_apps connect {}.",
                            known.slug,
                            known.id,
                            json!({ "service": known.slug, "connectionId": known.id.to_string() })
                        ),
                    )
                } else {
                    error
                };
                if !dispatched.load(std::sync::atomic::Ordering::SeqCst) || failed.not_run {
                    failed.not_run = true;
                }
                Err(failed)
            }
        }
    }

    /// Upstream `execute` (direct path): `SEARCH_TOOLS`
    /// inline, otherwise `serviceWait` → `prepare` →
    /// `executeApproved`. `work` is the admission class the
    /// backoff gate reads (`action` for tool calls, `read`
    /// for background reads that must not be gated).
    pub async fn execute(
        &self,
        action: &str,
        args: &Value,
        expected_binding: Option<&str>,
        cancel: Option<CancellationToken>,
        work: &str,
        thread_id: Option<Uuid>,
    ) -> ServiceResult<Value> {
        if let Some(token) = &cancel
            && token.is_cancelled()
        {
            return Err(service_error(
                502,
                "The app request was cancelled before it ran.",
            ));
        }
        if action == "SEARCH_TOOLS" {
            return self.search_tools(args, cancel, work).await;
        }
        self.service_wait(work, Some(action))?;
        let prepared = self.prepare(action, args).await?;
        self.execute_approved(action, &prepared, expected_binding, cancel, thread_id)
            .await
    }

    fn request_failure(prefix: &str, error: IntegrationError) -> IntegrationError {
        let status = if error.status_code >= 400 {
            error.status_code
        } else {
            502
        };
        let mut failed = IntegrationError::new(status, format!("{prefix}: {}", error.message));
        failed.code = error.code;
        failed
    }

    /// Upstream `SEARCH_TOOLS` inline handling: provider
    /// session search over the connected accounts plus the
    /// discovered catalog half (`discovered_search`, Gap-4
    /// row 10) merged in, offered-action memoisation,
    /// exact-name and indexed-schema selection, and the
    /// `CONNECTED_*` pseudo-actions advertised whenever
    /// discovered accounts exist (upstream `integrations.ts:1816`).
    /// One managed-catalog search over `rows` (upstream
    /// `searchManagedRows`, 6ef4527f): `serviceWait(work)`, session
    /// search, offered-action memoisation, and retired/selected
    /// filtering. The error tuple's bool marks a connection-service
    /// refusal (upstream `failed instanceof
    /// IntegrationConnectionError`), which the background-refusal
    /// rule in `search_tools` reads.
    async fn search_managed_rows(
        &self,
        rows: &[ConnectionRow],
        query: &str,
        services: &HashSet<String>,
        scoped: bool,
        work: &str,
    ) -> Result<
        (
            serde_json::Map<String, Value>,
            Vec<nod_ports::SearchSuggestion>,
        ),
        (IntegrationError, bool),
    > {
        self.service_wait(work, None)
            .map_err(|error| (error, false))?;
        let (session, provider) = self
            .account_session(rows)
            .await
            .map_err(|error| (error, false))?;
        let found = session.search(query).await;
        Self::close_session(provider.as_ref(), session.as_ref()).await;
        let found = found.map_err(|error| {
            let connection = matches!(error, nod_ports::IntegrationError::Connection(_));
            (port_error(error), connection)
        })?;
        let mut tools: serde_json::Map<String, Value> = serde_json::Map::new();
        if let Some(found_tools) = found.tools.as_object() {
            for name in found_tools.keys() {
                self.state.offered_actions.lock().await.insert(name.clone());
            }
            for (name, definition) in found_tools {
                let slug = matching_service(name, services);
                let retired = slug.as_deref() == Some("notion_mcp");
                let selected = !scoped
                    || slug
                        .as_ref()
                        .is_some_and(|slug| rows.iter().any(|row| &row.slug == slug));
                if !retired && selected {
                    tools.insert(name.clone(), definition.clone());
                }
            }
        }
        let suggestions = found
            .suggestions
            .into_iter()
            .filter(|suggestion| {
                suggestion
                    .primary_tool_slugs
                    .iter()
                    .all(|name| tools.contains_key(name))
            })
            .collect();
        Ok((tools, suggestions))
    }

    async fn search_tools(
        &self,
        args: &Value,
        cancel: Option<CancellationToken>,
        work: &str,
    ) -> ServiceResult<Value> {
        let invalid = || {
            json!({
                "status": "rejected",
                "code": "invalid_search_arguments",
                "message": "SEARCH_TOOLS requires a query of 1 to 1000 characters and accepts an optional UUID connectionId. No app request was sent. Correct the arguments before continuing.",
            })
        };
        let Some(object) = args.as_object() else {
            return Ok(invalid());
        };
        let extra_keys = object
            .keys()
            .any(|key| key != "query" && key != "connectionId");
        let query = object
            .get("query")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|text| {
                let length = utf16_len(text);
                (1..=1000).contains(&length)
            });
        let connection_id = match object.get("connectionId") {
            None | Some(Value::Null) => None,
            Some(Value::String(value)) if value.parse::<Uuid>().is_ok() => Some(value.clone()),
            Some(_) => return Ok(invalid()),
        };
        let Some(query) = query.filter(|_| !extra_keys) else {
            return Ok(invalid());
        };
        let search = async {
            let work_static: &'static str = if work == "read" {
                "read"
            } else if work == "action" {
                "action"
            } else {
                "background"
            };
            let in_inventory = |inventory: &[Connection], id: &str| {
                inventory.iter().any(|connection| {
                    connection.connection_id.as_deref() == Some(id)
                })
            };
            let mut inventory = self.list(false).await?;
            let mut owner_rows = self.connection_rows().await?;
            if let Some(connection_id) = &connection_id
                && !in_inventory(&inventory, connection_id)
            {
                // 6ef4527f inactive-account recovery: a named but
                // inactive connection gets one forced refresh;
                // still missing afterwards surfaces the refresh
                // error or a 409, never a bare 404.
                let inactive = owner_rows
                    .iter()
                    .find(|row| {
                        row.id.to_string() == *connection_id
                            && row.account_id.is_some()
                            && !row.revoked
                            && !row.account_active
                            && row.slug != "notion_mcp"
                            && self.configuration_matches(row)
                    })
                    .cloned();
                if let Some(inactive) = inactive.filter(|_| self.provider.configured()) {
                    let refresh_errors = refresh_accounts_task(
                        &self.pool,
                        &self.provider,
                        &self.owner_id,
                        &self.events,
                        vec![inactive.clone()],
                        true,
                        work_static,
                    )
                    .await;
                    owner_rows = self.connection_rows().await?;
                    inventory = self.list(false).await?;
                    if !in_inventory(&inventory, connection_id) {
                        if let Some(error) = refresh_errors.get(&inactive.id) {
                            return Err(error.clone());
                        }
                        return Err(service_error(
                            409,
                            "This connected account is inactive. Reconnect it before using it again.",
                        ));
                    }
                }
                if !in_inventory(&inventory, connection_id) {
                    return Err(service_error(
                        404,
                        "This connected account is unavailable.",
                    ));
                }
            } else if connection_id.is_none() && self.provider.configured() {
                // Unscoped searches first refresh stale inactive
                // accounts (60-second freshness, as in `list`) so
                // a just-reconnected account joins this search.
                let stale: Vec<ConnectionRow> = owner_rows
                    .iter()
                    .filter(|row| {
                        row.account_id.is_some()
                            && !row.revoked
                            && !row.account_active
                            && row.slug != "notion_mcp"
                            && self.configuration_matches(row)
                            && row.account_checked_at.is_none_or(|checked| {
                                checked
                                    < time::OffsetDateTime::now_utc()
                                        - time::Duration::seconds(60)
                            })
                    })
                    .cloned()
                    .collect();
                if !stale.is_empty() {
                    let _ = refresh_accounts_task(
                        &self.pool,
                        &self.provider,
                        &self.owner_id,
                        &self.events,
                        stale,
                        false,
                        work_static,
                    )
                    .await;
                    owner_rows = self.connection_rows().await?;
                    inventory = self.list(false).await?;
                }
            }
            let rows: Vec<ConnectionRow> = owner_rows
                .iter()
                .filter(|row| {
                    row.account_id.is_some()
                        && !row.revoked
                        && row.account_active
                        && row.slug != "notion_mcp"
                        && self.configuration_matches(row)
                        && connection_id
                            .as_deref()
                            .is_none_or(|id| row.id.to_string() == id)
                })
                .cloned()
                .collect();
            let services = self.known_services(&owner_rows);
            let mut tools: serde_json::Map<String, Value> = serde_json::Map::new();
            let mut suggestions: Vec<nod_ports::SearchSuggestion> = Vec::new();
            let mut searched = false;
            let mut failed: Option<IntegrationError> = None;
            let mut failed_was_connection = false;
            if self.provider.configured()
                && (connection_id.is_none() || !rows.is_empty())
            {
                match self
                    .search_managed_rows(
                        &rows,
                        query,
                        &services,
                        connection_id.is_some(),
                        work,
                    )
                    .await
                {
                    Ok((found_tools, found_suggestions)) => {
                        tools = found_tools;
                        suggestions = found_suggestions;
                        searched = true;
                    }
                    Err((error, was_connection)) => {
                        failed = Some(error);
                        failed_was_connection = was_connection;
                        // 6ef4527f per-service isolation: an
                        // unscoped toolkit outage retries per slug
                        // group so one broken service cannot hide
                        // every other service's tools.
                        let mut by_slug: std::collections::BTreeMap<String, Vec<ConnectionRow>> =
                            std::collections::BTreeMap::new();
                        for row in &rows {
                            by_slug.entry(row.slug.clone()).or_default().push(row.clone());
                        }
                        if connection_id.is_none()
                            && failed.as_ref().is_some_and(|error| {
                                error.code.as_deref() == Some("toolkit_unavailable")
                            })
                            && by_slug.len() > 1
                        {
                            // Upstream keeps the first per-group
                            // rejection as the failure, not the
                            // combined-search error.
                            failed = None;
                            failed_was_connection = false;
                            for group in by_slug.values() {
                                match self
                                    .search_managed_rows(
                                        group,
                                        query,
                                        &services,
                                        false,
                                        work,
                                    )
                                    .await
                                {
                                    Ok((group_tools, group_suggestions)) => {
                                        for (name, definition) in group_tools {
                                            tools.insert(name, definition);
                                        }
                                        suggestions.extend(group_suggestions);
                                        searched = true;
                                    }
                                    Err((error, was_connection)) => {
                                        if failed.is_none() {
                                            failed = Some(error);
                                            failed_was_connection = was_connection;
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
            let discovered = self
                .discovered_search(query, connection_id.as_deref(), cancel.clone())
                .await?;
            // 6ef4527f background service refusal: a background
            // search that hit a coded 503/connection refusal fails
            // even when discovered accounts could answer, so
            // callers back off instead of treating a partial
            // catalog as complete.
            let background_refusal = work == "background"
                && failed.as_ref().is_some_and(|error| {
                    error.code.is_some()
                        && (error.status_code == 503 || failed_was_connection)
                });
            if !searched
                && (background_refusal
                    || (discovered.is_empty()
                        && (failed.is_some() || self.discovered_transport.is_none())))
            {
                if let Some(failed) = &failed {
                    return Err(failed.clone());
                }
                return Err(IntegrationError::new(
                    502,
                    "No app tool catalog is available.",
                ));
            }
            if !discovered.is_empty() {
                tools.insert(
                    "CONNECTED_HTTP".to_string(),
                    json!({
                        "description": "Call one saved HTTP API path.",
                        "parameters": {
                            "connectionId": "Saved account ID.",
                            "pathId": "Saved path ID.",
                            "method": "GET, POST, PUT, PATCH or DELETE.",
                            "path": "Relative API path.",
                            "body": "Optional JSON request body.",
                        },
                    }),
                );
                tools.insert(
                    "CONNECTED_MCP_CALL".to_string(),
                    json!({
                        "description": "Call one discovered MCP tool.",
                        "parameters": {
                            "connectionId": "Saved account ID.",
                            "pathId": "Saved path ID.",
                            "tool": "Exact MCP tool name.",
                            "input": "Exact tool arguments.",
                        },
                    }),
                );
                tools.insert(
                    "CONNECTED_CLI".to_string(),
                    json!({
                        "description": "Run one saved CLI path with its Vault grant.",
                        "parameters": {
                            "connectionId": "Saved account ID.",
                            "pathId": "Saved path ID.",
                            "argv": "CLI arguments without the program name or a token.",
                            "timeoutSeconds": "Optional runtime limit in seconds.",
                        },
                    }),
                );
            }
            let accounts: Vec<Value> = inventory
                .iter()
                .filter(|connection| {
                    connection_id.as_deref().is_none_or(|id| {
                        connection.connection_id.as_deref() == Some(id)
                    })
                })
                .filter_map(|connection| {
                    connection.connection_id.as_ref().map(|id| {
                        json!({
                            "connectionId": id,
                            "service": connection.slug,
                            "accountName": connection.account_name,
                            "accountEmail": connection.account_email,
                        })
                    })
                })
                .collect();
            let catalog: Vec<(String, Value)> =
                tools.into_iter().collect();
            let requested: HashSet<String> = query
                .to_lowercase()
                .split(|c: char| c.is_whitespace() || c == ',')
                .filter(|part| !part.is_empty())
                .map(str::to_string)
                .collect();
            let exact: Vec<(String, Value)> = catalog
                .iter()
                .filter(|(name, _)| requested.contains(&name.to_lowercase()))
                .cloned()
                .collect();
            let exact_match = exact.len() == requested.len();
            let selected = if exact_match { exact } else { catalog };
            let indexed = !exact_match && selected.len() > 6;
            let mut selected_tools = serde_json::Map::new();
            for (index, (name, definition)) in selected.iter().enumerate() {
                let value = if indexed
                    && index >= 3
                    && definition.as_object().is_some()
                {
                    let mut summary = serde_json::Map::new();
                    if let Some(description) = definition.get("description") {
                        summary.insert("description".to_string(), description.clone());
                    }
                    summary.insert("hasFullSchema".to_string(), json!(false));
                    Value::Object(summary)
                } else {
                    definition.clone()
                };
                selected_tools.insert(name.clone(), value);
            }
            let mut result = json!({
                "tools": selected_tools,
                "suggestions": suggestions,
                "accounts": accounts,
                "discovered": discovered,
            });
            if !exact_match && valid_action_shape(query) {
                result["schemaError"] = json!(format!(
                    "No tool named {query} was returned. Choose a returned tool name and read its schema."
                ));
            }
            if indexed {
                result["schemaLookup"] = json!(
                    "For a tool marked hasFullSchema:false, call SEARCH_TOOLS with its exact name as query to read its full schema. Several exact names can be separated by commas."
                );
            }
            if let Some(failed) = &failed {
                result["incomplete"] = json!(format!(
                    "Could not search {}: {} Matching tools may be missing.",
                    self.provider_id, failed.message
                ));
            }
            Ok(result)
        }
        .await;
        match search {
            Ok(value) => Ok(value),
            Err(error) => Err(Self::request_failure("App tool search failed", error)),
        }
    }

    /// Discovered SEARCH_TOOLS catalog half (upstream
    /// `discovered-connections.ts` `search()`, Gap-4 row 10):
    /// term-score the owner's discovered MCP catalogs per path,
    /// slice matching tools (25), and shape account entries with
    /// bundled-app description/documentation when the service is
    /// a bundled catalog app (row 11). Per-path catalog failures
    /// degrade to `unavailable: true` entries upstream-shaped;
    /// only row loading/cancellation fail the whole search.
    async fn discovered_search(
        &self,
        query: &str,
        connection_id: Option<&str>,
        cancel: Option<CancellationToken>,
    ) -> ServiceResult<Vec<Value>> {
        let Some(transport) = self.discovered_transport.clone() else {
            return Ok(Vec::new());
        };
        let terms: Vec<String> = query
            .to_lowercase()
            .split(|c: char| !c.is_alphanumeric())
            .filter(|word| !word.is_empty())
            .map(str::to_string)
            .collect();
        let words: Vec<String> = if terms.iter().any(|word| word.len() > 2) {
            terms
                .iter()
                .filter(|word| word.len() > 2)
                .cloned()
                .collect()
        } else {
            terms.clone()
        };
        let score = |text: &str| -> usize {
            let lowered = text.to_lowercase();
            words
                .iter()
                .filter(|word| lowered.contains(word.as_str()))
                .count()
        };
        let wanted: Option<Uuid> = connection_id.and_then(|id| id.parse().ok());
        let rows: Vec<DiscoveredConnectionRowTuple> = sqlx::query_as(
            "SELECT id,service,name,display_name,account_name,paths,account_id \
                 FROM discovered_connections WHERE owner_id=$1 AND ($2::uuid IS NULL OR id=$2)",
        )
        .bind(&self.owner_id)
        .bind(wanted)
        .fetch_all(&self.pool)
        .await?;
        let mut accounts = Vec::new();
        for (id, service, name, display_name, account_name, paths, account_id) in rows {
            if cancel.as_ref().is_some_and(|token| token.is_cancelled()) {
                return Err(service_error(
                    502,
                    "The app request was cancelled before it ran.",
                ));
            }
            let row = DiscoveredRow {
                id,
                account_id,
                service: service.clone(),
                account_name: account_name.clone(),
                paths: paths.clone(),
                reconnect_required: false,
            };
            let mut path_values = Vec::new();
            if let Some(paths) = paths.as_array() {
                for path in paths {
                    let kind = path.get("kind").and_then(Value::as_str).unwrap_or_default();
                    let path_id = path.get("id").cloned().unwrap_or(Value::Null);
                    if kind != "mcp" {
                        let mut entry = json!({
                            "id": path_id,
                            "kind": kind,
                            "endpoint": if kind == "cli" {
                                path.get("command").cloned().unwrap_or(Value::Null)
                            } else {
                                path.get("endpoint").cloned().unwrap_or(Value::Null)
                            },
                        });
                        if kind == "http" {
                            let mut read_check = json!({
                                "method": path.get("testMethod").and_then(Value::as_str).unwrap_or("GET"),
                                "path": path.get("testPath").cloned().unwrap_or(Value::Null),
                            });
                            if let Some(body) = path.get("testBody") {
                                read_check["body"] = body.clone();
                            }
                            entry["readCheck"] = read_check;
                        } else if let Some(argv) = path.get("testArgv") {
                            entry["readCheck"] = json!({ "argv": argv });
                        }
                        path_values.push(entry);
                        continue;
                    }
                    let endpoint = path
                        .get("endpoint")
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .to_string();
                    let catalog = async {
                        let token = self
                            .discovered_token_for(&row, path, cancel.clone())
                            .await
                            .map_err(|error| {
                                nod_ports::DiscoveredTransportError::new(error.message)
                            })?;
                        let headers = app_request_headers(path, &token);
                        transport
                            .list_tools(&endpoint, &headers, cancel.clone())
                            .await
                    }
                    .await;
                    match catalog {
                        Ok(catalog) => {
                            let account_match = score(&service)
                                + score(&name)
                                + score(display_name.as_deref().unwrap_or_default());
                            let mut scored: Vec<(usize, &nod_ports::DiscoveredTool)> = catalog
                                .tools
                                .iter()
                                .map(|tool| {
                                    (
                                        score(&format!(
                                            "{} {}",
                                            tool.name,
                                            tool.description.as_deref().unwrap_or_default()
                                        )),
                                        tool,
                                    )
                                })
                                .collect();
                            scored.sort_by_key(|a| std::cmp::Reverse(a.0));
                            let matching: Vec<&nod_ports::DiscoveredTool> = scored
                                .into_iter()
                                .filter(|(points, _)| *points > 0)
                                .map(|(_, tool)| tool)
                                .collect();
                            let available: Vec<&nod_ports::DiscoveredTool> =
                                catalog.tools.iter().collect();
                            let selected: Vec<&nod_ports::DiscoveredTool> = if !matching.is_empty()
                                || wanted.is_none()
                                || wanted.is_some() && account_match == 0
                            {
                                matching
                            } else {
                                available.clone()
                            };
                            let mut entry = json!({
                                "id": path_id,
                                "kind": kind,
                                "endpoint": endpoint,
                            });
                            if let Some(instructions) = catalog
                                .instructions
                                .as_deref()
                                .filter(|text| !text.is_empty())
                            {
                                entry["instructions"] = json!(instructions);
                            }
                            if account_match > 0 {
                                entry["toolNames"] = json!(
                                    available
                                        .iter()
                                        .take(200)
                                        .map(|tool| tool.name.clone())
                                        .collect::<Vec<_>>()
                                );
                                entry["toolCount"] = json!(available.len());
                            }
                            entry["tools"] = Value::Array(
                                selected
                                    .iter()
                                    .take(25)
                                    .map(|tool| {
                                        let mut item = serde_json::Map::new();
                                        item.insert("name".to_string(), json!(tool.name));
                                        if let Some(description) = &tool.description {
                                            item.insert(
                                                "description".to_string(),
                                                json!(description),
                                            );
                                        }
                                        item.insert(
                                            "inputSchema".to_string(),
                                            tool.input_schema.clone(),
                                        );
                                        Value::Object(item)
                                    })
                                    .collect(),
                            );
                            path_values.push(entry);
                        }
                        Err(_) => {
                            if cancel.as_ref().is_some_and(|token| token.is_cancelled()) {
                                return Err(service_error(
                                    502,
                                    "The app request was cancelled before it ran.",
                                ));
                            }
                            path_values.push(json!({
                                "id": path_id,
                                "kind": kind,
                                "endpoint": endpoint,
                                "unavailable": true,
                            }));
                        }
                    }
                }
            }
            let mut account = json!({
                "connectionId": id.to_string(),
                "service": service,
                "accountName": account_name,
                "paths": path_values,
            });
            if let Some(display_name) = &display_name {
                account["name"] = json!(display_name);
            }
            if let Some(app) = bundled_apps().get(&service) {
                account["description"] = json!(app.description);
                account["documentation"] = json!(app.contract_source);
            }
            accounts.push(account);
        }
        Ok(accounts)
    }

    /// Load one discovered connection row. `active_only`
    /// applies upstream `binding()`'s `NOT reconnect_required`
    /// filter.
    async fn discovered_row(
        &self,
        id: Uuid,
        active_only: bool,
    ) -> ServiceResult<Option<DiscoveredRow>> {
        let sql = if active_only {
            "SELECT id,account_id,service,account_name,paths,reconnect_required FROM discovered_connections \
             WHERE owner_id=$1 AND id=$2 AND NOT reconnect_required"
        } else {
            "SELECT id,account_id,service,account_name,paths,reconnect_required FROM discovered_connections \
             WHERE owner_id=$1 AND id=$2"
        };
        let row = sqlx::query(sql)
            .bind(&self.owner_id)
            .bind(id)
            .fetch_optional(&self.pool)
            .await?;
        Ok(row.as_ref().map(|row| DiscoveredRow {
            id: row.get("id"),
            account_id: row.get("account_id"),
            service: row.get("service"),
            account_name: row.get("account_name"),
            paths: row.get("paths"),
            reconnect_required: row.get("reconnect_required"),
        }))
    }

    /// Upstream discovered `binding(connectionId)`:
    /// `JSON.stringify([account_id, paths])` for an active
    /// (not reconnect-required) row, else `None`.
    pub async fn discovered_binding(&self, connection_id: &str) -> ServiceResult<Option<String>> {
        let id: Uuid = connection_id
            .parse()
            .map_err(|_| service_error(500, "Invalid connection id."))?;
        Ok(self
            .discovered_row(id, true)
            .await?
            .as_ref()
            .map(discovered_binding_string))
    }

    /// Upstream `assertBinding`: the re-read binding must
    /// equal both the row's own binding and the expected
    /// binding (when supplied), else 409 `notRun`.
    async fn discovered_assert_binding(
        &self,
        row: &DiscoveredRow,
        expected: Option<&str>,
    ) -> ServiceResult<()> {
        let current = self
            .discovered_row(row.id, true)
            .await?
            .as_ref()
            .map(discovered_binding_string);
        let own = discovered_binding_string(row);
        if current.as_deref() != Some(own.as_str())
            || (expected.is_some() && current.as_deref() != expected)
        {
            return Err(not_run_error(service_error(
                409,
                "This connected account changed.",
            )));
        }
        Ok(())
    }

    /// Upstream `selected(...)` for prepare-time validation:
    /// resolve the row, path, and call shape without any
    /// credential read or dispatch.
    async fn discovered_validate(&self, action: &str, args: &Value) -> ServiceResult<()> {
        self.discovered_selected(action, args).await?;
        Ok(())
    }

    /// Pin the exact request shown to the owner to the access path's binding.
    pub(crate) async fn http_confirmation_details(&self, args: &Value) -> ServiceResult<Value> {
        if self.discovered_transport.is_none() {
            return Err(service_error(
                503,
                "Discovered connections are unavailable.",
            ));
        }
        let (row, path, call) = self.discovered_selected("CONNECTED_HTTP", args).await?;
        if row.reconnect_required {
            return Err(service_error(
                409,
                "This connected account needs to be reconnected.",
            ));
        }
        if path.get("local").and_then(Value::as_bool) == Some(true) {
            return Err(service_error(
                503,
                "Connections to local addresses are unavailable.",
            ));
        }
        let DiscoveredCall::Http { method, url } = call else {
            return Err(service_error(400, "Choose an HTTP access path."));
        };
        let mut request = json!({ "method": method, "url": url });
        if method != "GET"
            && let Some(body) = args.get("body")
        {
            request["body"] = body.clone();
        }
        request["account"] = json!(if row.account_name.trim().is_empty() {
            format!("{} ({})", row.service, row.id)
        } else {
            format!("{} ({})", row.account_name, row.service)
        });
        let secrets = crate::redaction::environment_secrets_from_process();
        let shown = crate::redaction::redact_http_preview(&request, &secrets).map_err(|reason| {
            not_run_error(service_error(
                400,
                &format!("Nod cannot show the complete HTTP request with secrets redacted. {reason} The request was not sent."),
            ))
        })?;
        Ok(json!({
            "requestComplete": true,
            "request": shown,
            "verifiedBinding": discovered_binding_string(&row),
        }))
    }

    /// Verified MCP call details for the confirmation card and
    /// the trust check (upstream `approvalDetails` for
    /// `CONNECTED_MCP_CALL`, 6ef4527f): the account and exact tool
    /// are resolved from the saved access path, never from
    /// caller-supplied args.
    pub(crate) async fn mcp_confirmation_details(&self, args: &Value) -> ServiceResult<Value> {
        if self.discovered_transport.is_none() {
            return Err(service_error(
                503,
                "Discovered connections are unavailable.",
            ));
        }
        let (row, path, call) = self.discovered_selected("CONNECTED_MCP_CALL", args).await?;
        if row.reconnect_required {
            return Err(service_error(
                409,
                "This connected account needs to be reconnected.",
            ));
        }
        if path.get("local").and_then(Value::as_bool) == Some(true) {
            return Err(service_error(
                503,
                "Connections to local addresses are unavailable.",
            ));
        }
        let DiscoveredCall::Mcp { tool, input } = call else {
            return Err(service_error(400, "Choose an MCP access path."));
        };
        let account = if row.account_name.trim().is_empty() {
            format!("{} ({})", row.service, row.id)
        } else {
            format!("{} ({})", row.account_name, row.service)
        };
        Ok(json!({
            "account": account,
            "tool": { "name": tool, "input": Value::Object(input) },
            "verifiedBinding": discovered_binding_string(&row),
        }))
    }

    /// Upstream `selected(action, args)`: connectionId +
    /// pathId resolution and per-kind arg validation.
    /// Errors are plain here; `discovered_execute` marks
    /// them `notRun` exactly like upstream's wrap.
    async fn discovered_selected(
        &self,
        action: &str,
        args: &Value,
    ) -> ServiceResult<(DiscoveredRow, Value, DiscoveredCall)> {
        let connection_id = args
            .get("connectionId")
            .and_then(Value::as_str)
            .and_then(|value| value.parse::<Uuid>().ok());
        let path_id = args
            .get("pathId")
            .and_then(Value::as_str)
            .and_then(|value| value.parse::<Uuid>().ok());
        let row = match connection_id {
            Some(id) => self.discovered_row(id, false).await?,
            None => None,
        };
        let path = row
            .as_ref()
            .and_then(|row| row.paths.as_array())
            .and_then(|paths| {
                paths.iter().find(|path| {
                    path_id.is_some_and(|id| {
                        path.get("id").and_then(Value::as_str) == Some(id.to_string()).as_deref()
                    })
                })
            })
            .cloned();
        let (Some(row), Some(path)) = (row, path) else {
            return Err(service_error(
                404,
                "This access path is unavailable. Use a connectionId and pathId listed under discovered by apps SEARCH_TOOLS, or the app's own action.",
            ));
        };
        let kind = path.get("kind").and_then(Value::as_str);
        let call = match action {
            "CONNECTED_HTTP" => {
                if kind != Some("http") {
                    return Err(service_error(400, "Choose an HTTP access path."));
                }
                let method = args
                    .get("method")
                    .and_then(Value::as_str)
                    .filter(|method| {
                        matches!(method, &"GET" | &"POST" | &"PUT" | &"PATCH" | &"DELETE")
                    })
                    .ok_or_else(|| {
                        service_error(
                            400,
                            "Choose a supported HTTP method (GET, POST, PUT, PATCH or DELETE).",
                        )
                    })?
                    .to_string();
                let endpoint = path
                    .get("endpoint")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                let relative = args
                    .get("path")
                    .and_then(Value::as_str)
                    .ok_or_else(|| service_error(400, "Use a path in the saved API address."))?;
                let url = app_request_url(endpoint, relative)
                    .map_err(|message| service_error(400, &message))?;
                DiscoveredCall::Http { method, url }
            }
            "CONNECTED_CLI" => {
                if kind != Some("cli") {
                    return Err(service_error(400, "Choose a CLI access path."));
                }
                if path.get("source").is_none() || path.get("env").is_none() {
                    return Err(service_error(
                        409,
                        "Propose this CLI again with its install source and connectionId.",
                    ));
                }
                let argv = parse_cli_argv(args.get("argv"))?;
                let timeout_seconds = match args.get("timeoutSeconds") {
                    None | Some(Value::Null) => None,
                    Some(value) if value.as_i64().is_some_and(|n| n >= 1) => {
                        Some(value.as_i64().expect("checked"))
                    }
                    Some(_) => {
                        return Err(service_error(
                            400,
                            "Choose a CLI timeout of at least 1 second.",
                        ));
                    }
                };
                DiscoveredCall::Cli {
                    argv,
                    timeout_seconds,
                }
            }
            _ => {
                if action != "CONNECTED_MCP_CALL" || kind != Some("mcp") {
                    return Err(service_error(400, "Choose an MCP access path."));
                }
                let tool = args
                    .get("tool")
                    .and_then(Value::as_str)
                    .filter(|tool| {
                        let length = utf16_len(tool);
                        (1..=150).contains(&length)
                    })
                    .ok_or_else(|| service_error(400, "Choose an exact MCP tool name."))?
                    .to_string();
                let input = match args.get("input") {
                    None | Some(Value::Null) => JsonMap::new(),
                    Some(Value::Object(map)) => map.clone(),
                    Some(_) => {
                        return Err(service_error(400, "Choose exact MCP tool arguments."));
                    }
                };
                DiscoveredCall::Mcp { tool, input }
            }
        };
        Ok((row, path, call))
    }

    /// Upstream `signInRequired(row, required)`: flip
    /// `reconnect_required` only when account + paths are
    /// unchanged since the row was read.
    async fn discovered_sign_in_required(&self, row: &DiscoveredRow, required: bool) {
        let paths = serde_json::to_string(&row.paths).unwrap_or_default();
        if let Err(error) = sqlx::query(
            "UPDATE discovered_connections SET reconnect_required=$3 \
             WHERE id=$1 AND owner_id=$2 AND reconnect_required<>$3 \
             AND account_id=$4 AND paths=$5::jsonb",
        )
        .bind(row.id)
        .bind(&self.owner_id)
        .bind(required)
        .bind(row.account_id)
        .bind(paths)
        .execute(&self.pool)
        .await
        {
            self.log_failure("discovered_sign_in_required_failed", &error);
        }
    }

    /// Upstream `tokenFor`: binding-asserted vault-grant
    /// read; OAuth access tokens return directly while
    /// fresh (`expiresAt > now + 60s` or absent); expired
    /// ones refresh through the injected `DiscoveredOAuth`
    /// port, deduped in-flight by `[id, account_id, paths]`,
    /// replaced into the grant vault by versioned CAS (the
    /// CAS loser re-reads the latest token). Sign-in-gone
    /// flips `reconnect_required` and fails 409
    /// `authentication` *without* `notRun` (upstream maps
    /// that to `uncertain`); refresh transport failures
    /// fail 502 `notRun`.
    async fn discovered_token_for(
        &self,
        row: &DiscoveredRow,
        path: &Value,
        cancel: Option<CancellationToken>,
    ) -> ServiceResult<String> {
        if cancel.as_ref().is_some_and(|token| token.is_cancelled()) {
            return Err(service_error(500, "The action was cancelled."));
        }
        self.discovered_assert_binding(row, None).await?;
        let Some(keys) = self.vault_keys.clone() else {
            return Err(not_run_error(service_error(
                503,
                "The credential vault is unavailable.",
            )));
        };
        let grant = crate::vault::grant_read_versioned(
            &self.pool,
            &keys,
            &self.owner_id,
            &row.id.to_string(),
        )
        .await
        .map_err(|error| service_error(500, &error.to_string()))?;
        let Some((secret, version)) = grant else {
            return Err(service_error(409, "Connect this account again."));
        };
        if path.get("auth").and_then(Value::as_str) != Some("oauth") {
            return Ok(secret);
        }
        let saved: DiscoveredOAuthState = serde_json::from_str(&secret)
            .map_err(|error| service_error(400, &error.to_string()))?;
        let Some(tokens) = saved.tokens.clone() else {
            self.discovered_sign_in_required(row, true).await;
            return Err(service_error(409, "Connect this account again."));
        };
        if tokens.access_token.is_empty() {
            self.discovered_sign_in_required(row, true).await;
            return Err(service_error(409, "Connect this account again."));
        }
        let now_ms =
            i64::try_from(time::OffsetDateTime::now_utc().unix_timestamp_nanos() / 1_000_000)
                .unwrap_or(i64::MAX);
        if saved
            .expires_at
            .is_none_or(|expires| expires > now_ms + 60_000)
        {
            return Ok(tokens.access_token);
        }
        let refresh_key = json!([
            row.id.to_string(),
            row.account_id.to_string(),
            row.paths.clone()
        ])
        .to_string();
        let cell = {
            let mut refreshes = self.state.discovered_refreshes.lock().await;
            refreshes
                .entry(refresh_key.clone())
                .or_insert_with(|| Arc::new(OnceCell::new()))
                .clone()
        };
        let endpoint = path
            .get("endpoint")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        let secrets = [
            tokens.access_token.clone(),
            tokens.refresh_token.clone().unwrap_or_default(),
        ];
        let pool = self.pool.clone();
        let owner_id = self.owner_id.clone();
        let oauth_port = self.discovered_oauth.clone();
        let result = cell
            .get_or_init(move || async move {
                let inner = async {
                    self.discovered_assert_binding(row, None).await?;
                    let Some(oauth) = &oauth_port else {
                        return Err(not_run_error(service_error(
                            502,
                            "Refreshing the sign-in failed, so nothing ran: the OAuth provider is unavailable.",
                        )));
                    };
                    let child = cancel.as_ref().map(|token| token.child_token());
                    if let Some(timer) = child.clone() {
                        tokio::spawn(async move {
                            tokio::time::sleep(Duration::from_secs(30)).await;
                            timer.cancel();
                        });
                    }
                    let next = match oauth.refresh(&endpoint, saved.clone(), child).await {
                        Ok(next) => next,
                        Err(DiscoveredOAuthError::SignInRequired(required)) => {
                            self.discovered_sign_in_required(row, true).await;
                            return Err(service_error(409, &required.to_string()));
                        }
                        Err(DiscoveredOAuthError::Transport(failure)) => {
                            let mut message = failure.message.clone();
                            for secret in &secrets {
                                if !secret.is_empty() {
                                    message = redact_text_secret(
                                        &message,
                                        &credential_variants(secret),
                                    );
                                }
                            }
                            return Err(not_run_error(service_error(
                                502,
                                &format!(
                                    "Refreshing the sign-in failed, so nothing ran: {message}"
                                ),
                            )));
                        }
                    };
                    let Some(next_tokens) = next.tokens.clone() else {
                        return Err(not_run_error(service_error(
                            502,
                            "Refreshing the sign-in failed, so nothing ran: The service returned no access token.",
                        )));
                    };
                    if next_tokens.access_token.is_empty() {
                        return Err(not_run_error(service_error(
                            502,
                            "Refreshing the sign-in failed, so nothing ran: The service returned no access token.",
                        )));
                    }
                    let next_token = next_tokens.access_token.clone();
                    self.discovered_assert_binding(row, None).await?;
                    let serialized = serde_json::to_string(&next)
                        .map_err(|error| service_error(500, &error.to_string()))?;
                    let replaced = crate::vault::grant_replace(
                        &pool,
                        &keys,
                        &owner_id,
                        &row.id.to_string(),
                        version,
                        &serialized,
                    )
                    .await
                    .map_err(|error| service_error(500, &error.to_string()))?;
                    let token = if replaced {
                        next_token
                    } else {
                        let latest = crate::vault::grant_read_versioned(
                            &pool,
                            &keys,
                            &owner_id,
                            &row.id.to_string(),
                        )
                        .await
                        .map_err(|error| service_error(500, &error.to_string()))?;
                        let Some((latest_secret, _)) = latest else {
                            return Err(not_run_error(service_error(
                                502,
                                "Refreshing the sign-in failed, so nothing ran: The saved sign-in changed during the refresh.",
                            )));
                        };
                        let latest_state: DiscoveredOAuthState =
                            serde_json::from_str(&latest_secret).map_err(|_| {
                                not_run_error(service_error(
                                    502,
                                    "Refreshing the sign-in failed, so nothing ran: The saved sign-in changed during the refresh.",
                                ))
                            })?;
                        let latest_now = i64::try_from(
                            time::OffsetDateTime::now_utc().unix_timestamp_nanos() / 1_000_000,
                        )
                        .unwrap_or(i64::MAX);
                        let fresh = latest_state.tokens.as_ref().is_some_and(|latest| {
                            !latest.access_token.is_empty()
                                && latest_state
                                    .expires_at
                                    .is_some_and(|expires| expires > latest_now)
                        });
                        if !fresh {
                            return Err(not_run_error(service_error(
                                502,
                                "Refreshing the sign-in failed, so nothing ran: The saved sign-in changed during the refresh.",
                            )));
                        }
                        latest_state
                            .tokens
                            .expect("fresh checked")
                            .access_token
                    };
                    self.discovered_assert_binding(row, None).await?;
                    self.discovered_sign_in_required(row, false).await;
                    Ok(token)
                };
                inner.await
            })
            .await
            .clone();
        if cell.get().is_some() {
            let mut refreshes = self.state.discovered_refreshes.lock().await;
            if refreshes
                .get(&refresh_key)
                .is_some_and(|candidate| Arc::ptr_eq(candidate, &cell))
            {
                refreshes.remove(&refresh_key);
            }
        }
        result
    }

    /// Upstream discovered `execute`: `selected()` (failures
    /// `notRun`) → `assertBinding` → `tokenFor` →
    /// `assertBinding` → transport dispatch with the token
    /// redacted from results and errors. Post-token
    /// transport failures wrap as 502 without `notRun`.
    /// `CONNECTED_CLI` runs the saved command through the
    /// wired workspace runner scoped to `thread_id`
    /// (upstream `turn.threadId`); without a thread or a
    /// wired workspace it fails explicitly `notRun` 503,
    /// exactly like upstream's missing-turn/runner 503.
    /// Local-address paths fail `notRun` 503: Rust wires no
    /// per-origin local transport factory (upstream `via`).
    pub async fn discovered_execute(
        &self,
        action: &str,
        args: &Value,
        expected_binding: Option<&str>,
        cancel: Option<CancellationToken>,
        thread_id: Option<Uuid>,
    ) -> ServiceResult<Value> {
        let Some(transport) = self.discovered_transport.clone() else {
            return Err(not_run_error(service_error(
                503,
                "Discovered connections are unavailable.",
            )));
        };
        let (row, path, call) = self
            .discovered_selected(action, args)
            .await
            .map_err(not_run_error)?;
        if path.get("local").and_then(Value::as_bool) == Some(true) {
            return Err(not_run_error(service_error(
                503,
                "Connections to local addresses are unavailable.",
            )));
        }
        if cancel.as_ref().is_some_and(|token| token.is_cancelled()) {
            return Err(not_run_error(service_error(
                500,
                "The action was cancelled.",
            )));
        }
        self.discovered_assert_binding(&row, expected_binding)
            .await
            .map_err(not_run_error)?;
        let token = self
            .discovered_token_for(&row, &path, cancel.clone())
            .await
            .map_err(not_run_error)?;
        self.discovered_assert_binding(&row, expected_binding)
            .await
            .map_err(not_run_error)?;
        if cancel.as_ref().is_some_and(|token| token.is_cancelled()) {
            return Err(not_run_error(service_error(
                502,
                "The connected request was cancelled.",
            )));
        }
        let variants = credential_variants(&token);
        let headers = app_request_headers(&path, &token);
        let result = match &call {
            DiscoveredCall::Http { method, url } => {
                let body = if method == "GET" {
                    None
                } else {
                    args.get("body").cloned()
                };
                match transport
                    .http(url, &headers, method, body, cancel.clone())
                    .await
                {
                    Ok(nod_ports::DiscoveredHttpResponse::Body { status, body }) => {
                        json!({ "status": status, "body": body })
                    }
                    Ok(nod_ports::DiscoveredHttpResponse::File { status, file }) => {
                        let file_value = if contains_secret(&file.bytes, &variants) {
                            json!({
                                "name": redact_text_secret(&file.name, &variants),
                                "mimeType": file.mime_type,
                                "error": "The file was withheld because it contains the connection credential.",
                            })
                        } else {
                            json!({
                                "name": redact_text_secret(&file.name, &variants),
                                "mimeType": file.mime_type,
                                "bytes": file.bytes,
                            })
                        };
                        json!({ "status": status, "body": file_value })
                    }
                    Err(failure) => {
                        return Err(service_error(
                            502,
                            &format!(
                                "The connected API request failed: {}",
                                redact_text_secret(&failure.message, &variants)
                            ),
                        ));
                    }
                }
            }
            DiscoveredCall::Cli {
                argv,
                timeout_seconds,
            } => {
                // Upstream: missing turn or runner → 503
                // before anything runs (the token is already
                // read and binding-asserted above, as upstream).
                let unavailable =
                    || not_run_error(service_error(503, "CLI connections are unavailable."));
                let (Some(thread_id), Some((workspace, root))) = (thread_id, self.connected_cli())
                else {
                    return Err(unavailable());
                };
                let cli = connected_cli_from_path(&path).map_err(not_run_error)?;
                let environment =
                    connected_cli_environment(&path, &token).map_err(not_run_error)?;
                let mut secret_variants = variants.clone();
                for value in environment.values() {
                    secret_variants.extend(credential_variants(value));
                }
                run_connected_cli_dispatch(
                    workspace.as_ref(),
                    &root,
                    &thread_id.to_string(),
                    &cli,
                    argv,
                    &environment,
                    timeout_seconds.and_then(|seconds| u64::try_from(seconds).ok()),
                    cancel.clone().unwrap_or_default(),
                    &secret_variants,
                )
                .await?
            }
            DiscoveredCall::Mcp { tool, input } => {
                let endpoint = path
                    .get("endpoint")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                match transport
                    .call_tool(endpoint, &headers, tool, input, cancel.clone())
                    .await
                {
                    Ok(value) => value,
                    Err(failure) => {
                        return Err(service_error(
                            502,
                            &format!(
                                "The connected MCP request failed: {}",
                                redact_text_secret(&failure.message, &variants)
                            ),
                        ));
                    }
                }
            }
        };
        Ok(redact_value_secret(result, &variants))
    }
}

/// One `discovered_connections` row as the execution
/// adapter reads it.
#[derive(Debug, Clone)]
struct DiscoveredRow {
    id: Uuid,
    account_id: Uuid,
    service: String,
    account_name: String,
    paths: Value,
    #[allow(dead_code)]
    reconnect_required: bool,
}

/// Upstream binding string: `JSON.stringify([account_id, paths])`.
fn discovered_binding_string(row: &DiscoveredRow) -> String {
    json!([row.account_id.to_string(), row.paths.clone()]).to_string()
}

enum DiscoveredCall {
    Http {
        method: String,
        url: String,
    },
    Cli {
        argv: Vec<String>,
        timeout_seconds: Option<i64>,
    },
    Mcp {
        tool: String,
        input: JsonMap<String, Value>,
    },
}

/// The saved CLI path as the workspace runner sees it
/// (upstream `{id, command, source}`). `selected` already
/// required `source` + `env` to be present; a malformed
/// saved shape fails 409 plain, like that check.
fn connected_cli_from_path(path: &Value) -> ServiceResult<nod_ports::ConnectedCli> {
    let invalid = || {
        service_error(
            409,
            "Propose this CLI again with its install source and connectionId.",
        )
    };
    let id = path
        .get("id")
        .and_then(Value::as_str)
        .filter(|id| !id.is_empty())
        .ok_or_else(invalid)?
        .to_string();
    let command = path
        .get("command")
        .and_then(Value::as_str)
        .filter(|command| !command.is_empty())
        .ok_or_else(invalid)?
        .to_string();
    let source: nod_ports::CliSource = path
        .get("source")
        .cloned()
        .and_then(|value| serde_json::from_value(value).ok())
        .ok_or_else(invalid)?;
    Ok(nod_ports::ConnectedCli {
        id,
        command,
        source,
    })
}

/// Upstream environment build (`discovered-connections.ts`
/// execute): one env name → `{[name]: token}` verbatim;
/// several names → the token parsed as a JSON string
/// record. No env names → empty environment.
fn connected_cli_environment(path: &Value, token: &str) -> ServiceResult<BTreeMap<String, String>> {
    let invalid = || service_error(400, "The CLI credential is invalid.");
    let names: Vec<String> = match path.get("env") {
        None | Some(Value::Null) => Vec::new(),
        Some(Value::Array(items)) => items
            .iter()
            .map(|item| {
                item.as_str()
                    .filter(|name| !name.is_empty())
                    .map(str::to_string)
                    .ok_or_else(invalid)
            })
            .collect::<ServiceResult<Vec<String>>>()?,
        Some(_) => return Err(invalid()),
    };
    match names.len() {
        0 => Ok(BTreeMap::new()),
        1 => Ok(BTreeMap::from([(names[0].clone(), token.to_string())])),
        _ => {
            let record: serde_json::Map<String, Value> =
                serde_json::from_str(token).map_err(|_| invalid())?;
            let mut environment = BTreeMap::new();
            for name in &names {
                let value = record
                    .get(name)
                    .and_then(Value::as_str)
                    .ok_or_else(invalid)?;
                environment.insert(name.clone(), value.to_string());
            }
            Ok(environment)
        }
    }
}

/// One `CONNECTED_CLI` dispatch over the workspace runner
/// (upstream `runCli` + composition's session open):
/// opens `<root>/<thread_id>`, runs the saved command,
/// strips stdout/stderr, and redacts every credential
/// variant from the output. `Unavailable` workspace
/// failures (no runner on the session) map to the same
/// `notRun` 503 as a missing runner; other failures wrap
/// as 502 redacted, mirroring the HTTP/MCP arms.
#[allow(clippy::too_many_arguments)]
async fn run_connected_cli_dispatch(
    workspace: &dyn nod_ports::Workspace,
    root: &std::path::Path,
    thread_id: &str,
    cli: &nod_ports::ConnectedCli,
    argv: &[String],
    environment: &BTreeMap<String, String>,
    timeout_seconds: Option<u64>,
    cancel: CancellationToken,
    secret_variants: &[String],
) -> ServiceResult<Value> {
    let unavailable = || not_run_error(service_error(503, "CLI connections are unavailable."));
    let failed = |error: &nod_ports::WorkspaceError| {
        let detail = error
            .detail
            .clone()
            .unwrap_or_else(|| error.code.as_str().to_string());
        service_error(
            502,
            &format!(
                "The connected CLI command failed: {}",
                redact_text_secret(&detail, secret_variants)
            ),
        )
    };
    let session = workspace
        .open(thread_id, &root.join(thread_id), cancel.clone())
        .await
        .map_err(|error| {
            if error.code == nod_ports::WorkspaceErrorCode::Unavailable {
                unavailable()
            } else {
                failed(&error)
            }
        })?;
    let result = session
        .run_connected_cli(cli, argv, environment, timeout_seconds, cancel)
        .await
        .map_err(|error| {
            if error.code == nod_ports::WorkspaceErrorCode::Unavailable {
                unavailable()
            } else {
                failed(&error)
            }
        })?;
    Ok(json!({
        "exitCode": result.exit_code,
        "output": redact_text_secret(&result.output, secret_variants),
    }))
}

fn parse_cli_argv(value: Option<&Value>) -> ServiceResult<Vec<String>> {
    let invalid = || {
        service_error(
            400,
            "Choose CLI arguments without the program name or a token.",
        )
    };
    let Some(Value::Array(items)) = value else {
        return Err(invalid());
    };
    if items.is_empty() {
        return Err(invalid());
    }
    let mut argv = Vec::with_capacity(items.len());
    for item in items {
        let Some(text) = item.as_str() else {
            return Err(invalid());
        };
        if text.is_empty() || text.contains('\0') {
            return Err(invalid());
        }
        argv.push(text.to_string());
    }
    Ok(argv)
}

/// Percent-decode `%XX` runs to bytes; invalid escapes stay
/// literal (upstream's regex replace). Bytes map to chars
/// latin-1 style, which is all segment comparison needs.
fn percent_decode_loose(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out: Vec<u8> = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%'
            && index + 2 < bytes.len()
            && let Ok(hex) = std::str::from_utf8(&bytes[index + 1..index + 3])
            && let Ok(byte) = u8::from_str_radix(hex, 16)
        {
            out.push(byte);
            index += 3;
        } else {
            out.push(bytes[index]);
            index += 1;
        }
    }
    out.iter().map(|byte| *byte as char).collect()
}

fn percent_decode_strict(text: &str) -> Option<String> {
    let bytes = text.as_bytes();
    let mut out: Vec<u8> = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%' {
            if index + 2 >= bytes.len() {
                return None;
            }
            let hex = std::str::from_utf8(&bytes[index + 1..index + 3]).ok()?;
            out.push(u8::from_str_radix(hex, 16).ok()?);
            index += 3;
        } else {
            out.push(bytes[index]);
            index += 1;
        }
    }
    String::from_utf8(out).ok()
}

/// Upstream `leavesPath`: after repeated percent-decoding,
/// no `.`/`..` segment (split on `/ ? # ;`) and no backslash.
fn leaves_path(path: &str) -> bool {
    let mut text = path.to_string();
    loop {
        if text.contains('\\')
            || text
                .split(['/', '?', '#', ';'])
                .any(|part| part == "." || part == "..")
        {
            return true;
        }
        let decoded = percent_decode_loose(&text);
        if decoded == text {
            return false;
        }
        text = decoded;
    }
}

/// Port of upstream `appRequestUrl` (`app-requests.ts`):
/// resolve a model-supplied relative path inside the saved
/// endpoint, rejecting escapes, traversal, and origin moves.
fn app_request_url(endpoint: &str, relative: &str) -> Result<String, String> {
    let invalid = |message: &str| message.to_string();
    if relative.is_empty()
        || utf16_len(relative) > 2048
        || relative.starts_with("//")
        || relative.contains('\\')
        || relative.contains('#')
    {
        return Err(invalid("Use a path in the saved API address."));
    }
    let base =
        url::Url::parse(endpoint).map_err(|_| invalid("Use a path in the saved API address."))?;
    let mut base_dir = base.clone();
    if !base_dir.path().ends_with('/') {
        base_dir.set_path(&format!("{}/", base_dir.path()));
    }
    let joined = relative
        .strip_prefix('/')
        .map(|rest| format!("./{rest}"))
        .unwrap_or_else(|| relative.to_string());
    let url = base_dir
        .join(&joined)
        .map_err(|_| invalid("Use a path in the saved API address."))?;
    if percent_decode_strict(url.path()).is_none() {
        return Err(invalid("The API path has an invalid % escape."));
    }
    let relative_path = relative.split('?').next().unwrap_or_default();
    if leaves_path(relative_path) || leaves_path(url.path()) {
        return Err(invalid(
            "The request must stay in the saved API address, so its path cannot contain a . or .. segment or a backslash, even percent-encoded.",
        ));
    }
    let base_prefix = if base.path().ends_with('/') {
        base.path().to_string()
    } else {
        format!("{}/", base.path())
    };
    if url.origin() != base.origin() || !url.path().starts_with(&base_prefix) {
        return Err(invalid("The request must stay in the saved API address."));
    }
    Ok(url.to_string())
}

/// Port of upstream `appRequestHeaders`: Bearer auth by
/// default, the path's configured header for `x-api-key`.
fn app_request_headers(path: &Value, token: &str) -> JsonMap<String, Value> {
    let mut headers = JsonMap::new();
    if path.get("auth").and_then(Value::as_str) == Some("x-api-key") {
        let name = path
            .get("apiKeyHeader")
            .and_then(Value::as_str)
            .unwrap_or("X-API-Key");
        headers.insert(name.to_string(), json!(token));
    } else {
        headers.insert(
            "Authorization".to_string(),
            json!(format!("Bearer {token}")),
        );
    }
    headers
}

fn percent_encode_token(token: &str) -> String {
    let mut out = String::with_capacity(token.len());
    for byte in token.bytes() {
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
            | b'\''
            | b'('
            | b')' => out.push(byte as char),
            _ => out.push_str(&format!("%{byte:02X}")),
        }
    }
    out
}

fn lowercase_hex_escapes(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let bytes = text.as_bytes();
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%'
            && index + 2 < bytes.len()
            && bytes[index + 1].is_ascii_hexdigit()
            && bytes[index + 2].is_ascii_hexdigit()
        {
            out.push('%');
            out.push((bytes[index + 1] as char).to_ascii_lowercase());
            out.push((bytes[index + 2] as char).to_ascii_lowercase());
            index += 3;
        } else {
            out.push(bytes[index] as char);
            index += 1;
        }
    }
    out
}

/// Upstream `credentialVariants`: the token plus its
/// JSON-escaped and percent-encoded forms (longest first).
/// Rust approximates JS `encodeURIComponent` /
/// `URLSearchParams` encoding closely enough for redaction;
/// over-redaction is the safe direction.
fn credential_variants(token: &str) -> Vec<String> {
    let mut variants: HashSet<String> = HashSet::from([token.to_string()]);
    let encoded = serde_json::to_string(token).unwrap_or_default();
    if encoded.len() >= 2 {
        variants.insert(encoded[1..encoded.len() - 1].to_string());
    }
    let percent = percent_encode_token(token);
    variants.insert(lowercase_hex_escapes(&percent));
    variants.insert(percent);
    let mut variants: Vec<String> = variants.into_iter().collect();
    variants.sort_by_key(|variant| std::cmp::Reverse(variant.len()));
    variants
}

fn redact_text_secret(text: &str, variants: &[String]) -> String {
    variants
        .iter()
        .filter(|variant| !variant.is_empty())
        .fold(text.to_string(), |acc, variant| {
            acc.replace(variant.as_str(), "[redacted]")
        })
}

fn redact_value_secret(value: Value, variants: &[String]) -> Value {
    match value {
        Value::String(text) => json!(redact_text_secret(&text, variants)),
        Value::Array(items) => Value::Array(
            items
                .into_iter()
                .map(|item| redact_value_secret(item, variants))
                .collect(),
        ),
        Value::Object(map) => Value::Object(
            map.into_iter()
                .map(|(key, item)| {
                    (
                        redact_text_secret(&key, variants),
                        redact_value_secret(item, variants),
                    )
                })
                .collect(),
        ),
        other => other,
    }
}

fn contains_secret(bytes: &[u8], variants: &[String]) -> bool {
    variants.iter().filter(|v| !v.is_empty()).any(|variant| {
        let needle = variant.as_bytes();
        needle.len() <= bytes.len() && bytes.windows(needle.len()).any(|window| window == needle)
    })
}

fn map_exec_failure(error: IntegrationError) -> crate::approvals::ExecFailure {
    if error.not_run {
        crate::approvals::ExecFailure::NotRun(error.message)
    } else {
        crate::approvals::ExecFailure::Failed(error.message)
    }
}

/// The connected-app `ActionExecutor` (upstream composition
/// executor's app branch): `SEARCH_TOOLS` inline, then
/// `serviceWait` → `prepare` → binding derivation →
/// `executeApproved`. Wired as the `apps` handler of
/// `approvals::RoutingExecutor`; computer/browser/vault/
/// personal families stay fail-closed `NotRun` there until
/// their slices land their handlers.
pub struct IntegrationsActionExecutor {
    integrations: Arc<Integrations>,
}

impl IntegrationsActionExecutor {
    pub fn new(integrations: Arc<Integrations>) -> Self {
        Self { integrations }
    }
}

#[async_trait::async_trait]
impl crate::approvals::ActionExecutor for IntegrationsActionExecutor {
    async fn execute(
        &self,
        action: &str,
        args: &Value,
        context: &crate::approvals::ExecContext,
    ) -> Result<Value, crate::approvals::ExecFailure> {
        use crate::approvals::{ExecFailure, proactive_refusal};
        if let Some(message) = proactive_refusal(action, context.proactive) {
            return Err(ExecFailure::NotRun(message));
        }
        if action == "SEARCH_TOOLS" {
            return self
                .integrations
                .execute(action, args, None, None, "action", Some(context.thread_id))
                .await
                .map_err(map_exec_failure);
        }
        if action.starts_with("mcp__") {
            return Err(ExecFailure::NotRun(format!(
                "MCP tool expansion ({action}) is not dispatched through approvals. The action did not run."
            )));
        }
        if let Err(error) = self.integrations.service_wait("action", Some(action)) {
            return Err(ExecFailure::NotRun(error.message));
        }
        let prepared = match self.integrations.prepare(action, args).await {
            Ok(prepared) => prepared,
            Err(error) => return Err(ExecFailure::NotRun(error.message)),
        };
        // Upstream derives `verifiedBinding` at execution
        // time (`verifyConfirmedTarget`); a producer-stored
        // binding in details wins when present so an account
        // changed since confirmation refuses as `notRun`.
        let mut expected = context
            .details
            .as_ref()
            .and_then(|details| details.get("verifiedBinding"))
            .and_then(Value::as_str)
            .map(str::to_string);
        if expected.is_none()
            && let Some(connection_id) = prepared.get("connectionId").and_then(Value::as_str)
        {
            expected = if is_connected_action(action) {
                self.integrations
                    .discovered_binding(connection_id)
                    .await
                    .ok()
                    .flatten()
            } else {
                self.integrations
                    .binding(connection_id)
                    .await
                    .ok()
                    .flatten()
            };
        }
        self.integrations
            .execute_approved(
                action,
                &prepared,
                expected.as_deref(),
                None,
                Some(context.thread_id),
            )
            .await
            .map_err(map_exec_failure)
    }
}

/// Real `ApprovalPreflight` over `prepare` (upstream
/// composition preflight): managed actions resolve their
/// connection, `CONNECTED_*` validate the saved access
/// path, `LOCAL_FILES_*` refuse (no service yet). `NOD_*`
/// management actions refuse fail-closed here: their
/// `personal.validateReview` counterpart belongs with the
/// approvals-core personal handler wiring, and this slice
/// executes no `NOD_*` family, so nothing runs unvalidated.
/// `NOD_*` actions whose approval needs no preflight, exactly as
/// upstream's composition preflight (`composition.ts`, the
/// `['NOD_browser', 'NOD_vault_allow', 'NOD_bug_report_send',
/// 'NOD_workspace_command'].includes(action)` early return): their
/// arguments are validated by their own executors at run time.
/// Refusing them blocked every workspace `write`/`bash`/`edit`, so
/// the agent could create no file and therefore no artifact.
/// Upstream also passes desktop computer-use actions; this runtime
/// binds no computer-use tool, so none can reach here.
pub const PREFLIGHT_PASS_THROUGH: [&str; 5] = [
    crate::approvals::FETCH_CONTENT_ACTION,
    "NOD_browser",
    "NOD_vault_allow",
    "NOD_bug_report_send",
    "NOD_workspace_command",
];

pub struct IntegrationsPreflight {
    integrations: Arc<Integrations>,
}

impl IntegrationsPreflight {
    pub fn new(integrations: Arc<Integrations>) -> Self {
        Self { integrations }
    }
}

#[async_trait::async_trait]
impl crate::approvals::ApprovalPreflight for IntegrationsPreflight {
    async fn preflight(
        &self,
        _pool: &PgPool,
        owner_id: &str,
        action: &str,
        args: &Value,
        _expected_revision: Option<i32>,
    ) -> Result<(), String> {
        if owner_id != self.integrations.owner_id {
            return Err("This account is unavailable.".to_string());
        }
        if action == "SEARCH_TOOLS" || PREFLIGHT_PASS_THROUGH.contains(&action) {
            return Ok(());
        }
        if action.starts_with("NOD_") {
            return Err("Nod management actions are not available yet.".to_string());
        }
        self.integrations
            .prepare(action, args)
            .await
            .map(|_| ())
            .map_err(|error| error.message)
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
    let destination = if service.desktop {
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
    _: crate::EmptyOrEmptyObject,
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
        .route(
            "/api/apps/mcp/{service}",
            axum::routing::patch(patch_mcp_handler),
        )
        .route("/api/apps/mcp", post(create_mcp_handler))
        .route("/api/apps/discovery/{id}", get(discovery_handler))
        .route("/api/apps/discovery/{id}/instance", post(instance_handler))
        .route(
            "/api/apps/discovery/{id}/authorize",
            post(authorize_handler),
        )
        .route("/api/apps/discovery/{id}/complete", post(complete_handler))
}

// ---- Discovered-connections HTTP (discovered-connections.ts) ------------------
//
// The bundled app catalog (`loadAppCatalog` over
// `src/apps/*/plugin.json`, Gap-4 row 11) is vendored pinned to
// upstream `23b3df84` under `assets/bundled_apps/` and loaded by
// `bundled_apps()` below: structural validation is ported
// (folder/name, semver, description, fixture-type, MCP
// single-server rules, icon shape); full AJV JSON-schema
// validation is NOT ported — vendored pinned copies are valid by
// construction, and the loader still rejects tampered structural
// fields with upstream's `App {name}:` error prefix. The
// localhost-trusting transport (`local(origin)`) likewise has no
// port, so endpoint validation failures take upstream's
// no-local branch. Analytics `track()` calls are omitted (the
// connection_changed capture has no Rust discovered-side
// taxonomy yet); `verifyCli` remains the documented seam, and
// direct-slug connect creation for bundled apps stays behind
// this map as a follow-on slice (the map already feeds
// `catalogApp`, the instance flow, and SEARCH_TOOLS fields).

/// One vendored bundled app (upstream `BundledApp` metadata subset
/// the server routes consume).
#[derive(Debug, Clone)]
pub struct BundledApp {
    pub slug: String,
    pub name: String,
    pub description: String,
    pub categories: Vec<String>,
    /// `contract.source` documentation URL (SEARCH_TOOLS field).
    pub contract_source: String,
    /// Fixed MCP endpoint, when the app pins one (`mcp.json`).
    pub endpoint: Option<String>,
    /// Owner-supplied instance path (`connection.endpoint.path`).
    pub instance_path: Option<String>,
    /// Joined OAuth scopes, when declared.
    pub scope: Option<String>,
    /// Vendored icon bytes + MIME type (validated at load).
    pub icon: Option<(&'static str, &'static [u8])>,
}

fn bundled_name_valid(name: &str) -> bool {
    // Upstream: /^[a-z][a-z0-9-]{0,38}[a-z0-9]$/ and no `--`.
    let bytes = name.as_bytes();
    (2..=40).contains(&bytes.len())
        && bytes.first().is_some_and(u8::is_ascii_lowercase)
        && bytes
            .last()
            .is_some_and(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        && !name.contains("--")
}

fn bundled_semver_valid(version: &str) -> bool {
    // Structural semver: numeric core triple without leading
    // zeros, optional `-prerelease`/`+build` dot-separated
    // alphanumeric-hyphen identifiers.
    fn ident(text: &str, numeric_no_zero: bool) -> bool {
        !text.is_empty()
            && text.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
            && (!numeric_no_zero
                || text.len() == 1
                || !text.starts_with('0')
                || !text.bytes().all(|b| b.is_ascii_digit()))
    }
    let (core_pre, _build) = match version.split_once('+') {
        Some((core, build)) => (core, Some(build)),
        None => (version, None),
    };
    if let Some(build) = _build
        && !build.split('.').all(|part| ident(part, true))
    {
        return false;
    }
    let (core, pre) = match core_pre.split_once('-') {
        Some((core, pre)) => (core, Some(pre)),
        None => (core_pre, None),
    };
    if let Some(pre) = pre
        && !pre.split('.').all(|part| ident(part, true))
    {
        return false;
    }
    let parts: Vec<&str> = core.split('.').collect();
    parts.len() == 3
        && parts.iter().all(|part| {
            !part.is_empty()
                && part.bytes().all(|b| b.is_ascii_digit())
                && (part.len() == 1 || !part.starts_with('0'))
        })
}

fn bundled_contract_type(contract: &Value) -> Option<&'static str> {
    // Upstream zod union: the mcp variant defaults `type` to
    // "mcp" and is discriminated by `tool`; http by `request`;
    // cli by `argv`.
    if let Some(explicit) = contract.get("type").and_then(Value::as_str) {
        return match explicit {
            "mcp" => Some("mcp"),
            "http" => Some("http"),
            "cli" => Some("cli"),
            _ => None,
        };
    }
    if contract.get("tool").is_some() {
        Some("mcp")
    } else if contract.get("request").is_some() {
        Some("http")
    } else if contract.get("argv").is_some() {
        Some("cli")
    } else {
        None
    }
}

fn validate_bundled_app(
    folder: &str,
    manifest: &Value,
    app: &Value,
    contract: &Value,
    mcp: Option<&Value>,
    icon: Option<(&str, usize)>,
) -> Result<BundledApp, String> {
    let err = |text: &str| format!("App {folder}: {text}");
    let name = manifest
        .get("name")
        .and_then(Value::as_str)
        .unwrap_or_default();
    if name != folder || !bundled_name_valid(name) {
        return Err(err(
            "name must match its folder and use two to 40 lowercase letters, digits, or single hyphens. Start with a letter and end with a letter or digit.",
        ));
    }
    let version = manifest
        .get("version")
        .and_then(Value::as_str)
        .unwrap_or_default();
    if !bundled_semver_valid(version) {
        return Err(err("set a semantic version in plugin.json."));
    }
    let description = manifest
        .get("description")
        .and_then(Value::as_str)
        .unwrap_or_default();
    if description.trim().is_empty() || utf16_len(description) > 1000 {
        return Err(err("add a description of up to 1,000 characters."));
    }
    let extension_app = manifest
        .get("extensions")
        .and_then(|ext| ext.get("io.n8n.nod"))
        .and_then(|ext| ext.get("app"))
        .and_then(Value::as_str);
    if extension_app != Some("./io.n8n.nod/app.json") {
        return Err(format!(
            "App {folder}: invalid io.n8n.nod reference: extensions.io.n8n.nod.app must name ./io.n8n.nod/app.json"
        ));
    }
    let author_name = manifest
        .get("author")
        .and_then(|author| author.get("name"))
        .and_then(Value::as_str)
        .unwrap_or_default();
    let serialized = format!("{manifest}{app}{contract}");
    if author_name.trim().is_empty()
        || serialized.contains("Replace with")
        || serialized.contains("replace_with_")
        || serialized.contains("replace-with-")
    {
        return Err(err(
            "complete the maintainer, provider documentation, requirements, and limits.",
        ));
    }
    let connection = app
        .get("connection")
        .ok_or_else(|| err("invalid app.json: connection is required."))?;
    let connection_type = connection
        .get("type")
        .and_then(Value::as_str)
        .unwrap_or_default();
    if bundled_contract_type(contract) != Some(connection_type) {
        return Err(err("the read fixture must use the app connection type."));
    }
    if connection_type == "cli" {
        if mcp.is_some() {
            return Err(err("only MCP apps can include mcp.json."));
        }
        let environment = connection.get("environment");
        if let Some(hints) = connection.get("hints").and_then(Value::as_object) {
            for hint in hints.keys() {
                let known = environment.and_then(|env| env.get(hint)).is_some();
                if !known {
                    return Err(format!(
                        "App {folder}: hint {hint} names no environment field."
                    ));
                }
            }
        }
    }
    let mut endpoint: Option<String> = None;
    let mut instance_path: Option<String> = None;
    if connection_type == "mcp" {
        instance_path = connection
            .get("endpoint")
            .and_then(|endpoint| endpoint.get("path"))
            .and_then(Value::as_str)
            .map(str::to_string);
        if let Some(mcp) = mcp {
            let servers = mcp
                .get("mcpServers")
                .and_then(Value::as_object)
                .ok_or_else(|| {
                    err("mcp.json does not match Agent Plugins 1.0.0: mcpServers is required.")
                })?;
            if instance_path.is_some() || servers.len() != 1 {
                return Err(err(
                    "fixed apps need one MCP server; owner-supplied endpoints must omit mcp.json.",
                ));
            }
            let server_name = connection
                .get("server")
                .and_then(Value::as_str)
                .unwrap_or_default();
            let selected = servers.get(server_name).ok_or_else(|| {
                format!("App {folder}: mcp.json has no server named {server_name}.")
            })?;
            if selected.get("type").and_then(Value::as_str) != Some("streamable-http") {
                return Err(err("the selected server must use streamable-http."));
            }
            if selected
                .get("headers")
                .and_then(Value::as_object)
                .is_some_and(|headers| !headers.is_empty())
            {
                return Err(err(
                    "fixed MCP headers are not supported. Use private connection setup for credentials.",
                ));
            }
            endpoint = selected
                .get("url")
                .and_then(Value::as_str)
                .map(str::to_string);
        } else if instance_path.is_none() {
            return Err(err("add mcp.json for the selected server."));
        }
    }
    if let Some(icon_value) = app.get("icon").and_then(Value::as_str) {
        if !icon_value.starts_with("./io.n8n.nod/") {
            return Err(err("keep the icon in ./io.n8n.nod/."));
        }
        let mime_ok = icon_value.ends_with(".svg")
            || icon_value.ends_with(".png")
            || icon_value.ends_with(".webp");
        let (_, len) = icon.unwrap_or(("", 0));
        if !mime_ok || len == 0 || len > 128 * 1024 {
            return Err(err("use an SVG, PNG, or WebP icon of up to 128 KB."));
        }
    }
    let scope = connection
        .get("scopes")
        .and_then(Value::as_array)
        .map(|scopes| {
            scopes
                .iter()
                .filter_map(Value::as_str)
                .collect::<Vec<_>>()
                .join(" ")
        })
        .filter(|joined| !joined.is_empty());
    Ok(BundledApp {
        slug: name.to_string(),
        name: app
            .get("displayName")
            .and_then(Value::as_str)
            .unwrap_or(name)
            .to_string(),
        description: description.trim().to_string(),
        categories: app
            .get("categories")
            .and_then(Value::as_array)
            .map(|items| {
                items
                    .iter()
                    .filter_map(Value::as_str)
                    .map(str::to_string)
                    .collect()
            })
            .unwrap_or_default(),
        contract_source: contract
            .get("source")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string(),
        endpoint,
        instance_path,
        scope,
        icon: None,
    })
}

/// The vendored bundled catalog (upstream `bundledApps`), loaded
/// once from pinned assets. A vendored-invalid catalog panics at
/// first use exactly like upstream's boot-time throw; the unit
/// tests pin the structural rejections on tampered inputs.
pub fn bundled_apps() -> &'static std::collections::BTreeMap<String, BundledApp> {
    static APPS: std::sync::OnceLock<std::collections::BTreeMap<String, BundledApp>> =
        std::sync::OnceLock::new();
    APPS.get_or_init(load_bundled_apps)
}

fn load_bundled_apps() -> std::collections::BTreeMap<String, BundledApp> {
    fn parse(text: &str, slug: &str, file: &str) -> Value {
        serde_json::from_str(text).unwrap_or_else(|error| {
            panic!("App {slug}: could not read {file}: invalid JSON ({error})")
        })
    }
    fn load_one(
        slug: &str,
        manifest_text: &str,
        app_text: &str,
        contract_text: &str,
        mcp_text: Option<&str>,
        icon_bytes: &'static [u8],
        icon_path: &str,
    ) -> BundledApp {
        let manifest = parse(manifest_text, slug, "plugin.json");
        let app = parse(app_text, slug, "io.n8n.nod/app.json");
        let contract = parse(contract_text, slug, "io.n8n.nod/contract.json");
        let mcp = mcp_text.map(|text| parse(text, slug, "mcp.json"));
        let mut validated = validate_bundled_app(
            slug,
            &manifest,
            &app,
            &contract,
            mcp.as_ref(),
            Some((icon_path, icon_bytes.len())),
        )
        .unwrap_or_else(|error| panic!("{error}"));
        if app.get("icon").and_then(Value::as_str).is_some() {
            let mime = if icon_path.ends_with(".png") {
                "image/png"
            } else if icon_path.ends_with(".webp") {
                "image/webp"
            } else {
                "image/svg+xml"
            };
            validated.icon = Some((mime, icon_bytes));
        }
        validated
    }
    let mut out = std::collections::BTreeMap::new();
    let mut insert = |app: BundledApp| {
        out.insert(app.slug.clone(), app);
    };
    insert(load_one(
        "linear",
        include_str!("../assets/bundled_apps/linear/plugin.json"),
        include_str!("../assets/bundled_apps/linear/io.n8n.nod/app.json"),
        include_str!("../assets/bundled_apps/linear/io.n8n.nod/contract.json"),
        Some(include_str!("../assets/bundled_apps/linear/mcp.json")),
        include_bytes!("../assets/bundled_apps/linear/io.n8n.nod/icon.svg"),
        "./io.n8n.nod/icon.svg",
    ));
    insert(load_one(
        "n8n",
        include_str!("../assets/bundled_apps/n8n/plugin.json"),
        include_str!("../assets/bundled_apps/n8n/io.n8n.nod/app.json"),
        include_str!("../assets/bundled_apps/n8n/io.n8n.nod/contract.json"),
        None,
        include_bytes!("../assets/bundled_apps/n8n/io.n8n.nod/icon.svg"),
        "./io.n8n.nod/icon.svg",
    ));
    insert(load_one(
        "notion",
        include_str!("../assets/bundled_apps/notion/plugin.json"),
        include_str!("../assets/bundled_apps/notion/io.n8n.nod/app.json"),
        include_str!("../assets/bundled_apps/notion/io.n8n.nod/contract.json"),
        Some(include_str!("../assets/bundled_apps/notion/mcp.json")),
        include_bytes!("../assets/bundled_apps/notion/io.n8n.nod/icon.svg"),
        "./io.n8n.nod/icon.svg",
    ));
    insert(load_one(
        "qontext",
        include_str!("../assets/bundled_apps/qontext/plugin.json"),
        include_str!("../assets/bundled_apps/qontext/io.n8n.nod/app.json"),
        include_str!("../assets/bundled_apps/qontext/io.n8n.nod/contract.json"),
        Some(include_str!("../assets/bundled_apps/qontext/mcp.json")),
        include_bytes!("../assets/bundled_apps/qontext/io.n8n.nod/icon.svg"),
        "./io.n8n.nod/icon.svg",
    ));
    out
}

fn is_manual_mcp_service(service: &str) -> bool {
    service.strip_prefix("mcp-").is_some_and(|rest| {
        rest.len() == 24
            && rest
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    })
}

fn discovered_callback_url(base_url: &str) -> String {
    let Some((scheme, rest)) = base_url.split_once("://") else {
        return "/api/apps/callback".to_string();
    };
    let authority = rest.split(['/', '?', '#']).next().unwrap_or_default();
    let (userinfo, hostport) = match authority.rsplit_once('@') {
        Some((user, host)) => (format!("{user}@"), host),
        None => (String::new(), authority),
    };
    let hostport = if hostport == "localhost" || hostport.starts_with("localhost:") {
        format!("127.0.0.1{}", &hostport["localhost".len()..])
    } else {
        hostport.to_string()
    };
    format!("{scheme}://{userinfo}{hostport}/api/apps/callback")
}

fn strict_subset(body: &Value, allowed: &[&str]) -> bool {
    body.as_object()
        .is_some_and(|object| object.keys().all(|key| allowed.contains(&key.as_str())))
}

fn trimmed_name(raw: Option<&Value>) -> Option<String> {
    let text = raw?.as_str()?.trim();
    if text.is_empty() || utf16_len(text) > 80 {
        None
    } else {
        Some(text.to_string())
    }
}

fn discovered_headers(path: &Value, token: &str) -> serde_json::Map<String, Value> {
    let mut headers = serde_json::Map::new();
    if path.get("auth").and_then(Value::as_str) == Some("x-api-key") {
        let name = path
            .get("apiKeyHeader")
            .and_then(Value::as_str)
            .unwrap_or("X-API-Key")
            .to_string();
        headers.insert(name, json!(token));
    } else {
        headers.insert(
            "Authorization".to_string(),
            json!(format!("Bearer {token}")),
        );
    }
    headers
}

struct Proposal {
    id: Uuid,
    service: String,
    name: String,
    display_name: Option<String>,
    paths: Value,
    connection_id: Option<Uuid>,
    turn_id: Option<Uuid>,
    setup_url: Option<String>,
    setup_text: Option<String>,
    account_name: Option<String>,
    oauth_state_hash: Option<String>,
    oauth_status: Option<String>,
    oauth_error: Option<String>,
    callback_return_to: Option<String>,
    created_at: time::OffsetDateTime,
}

async fn load_proposal(
    conn: &mut sqlx::PgConnection,
    owner_id: &str,
    id: Uuid,
    lock: bool,
) -> ServiceResult<Proposal> {
    let sql = format!(
        "SELECT id,service,name,paths,connection_id,turn_id,setup_url,setup_text,account_name,oauth_state_hash,oauth_status,oauth_error,callback_return_to,created_at, \
         (SELECT min(display_name) FROM discovered_connections WHERE owner_id=$2 AND service=p.service) AS display_name \
         FROM discovered_connection_proposals p WHERE id=$1 AND owner_id=$2 AND expires_at>now(){}",
        if lock { " FOR UPDATE" } else { "" }
    );
    let row = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
        .bind(id)
        .bind(owner_id)
        .fetch_optional(&mut *conn)
        .await?;
    let Some(row) = row else {
        return Err(service_error(404, "This connection request expired."));
    };
    Ok(Proposal {
        id: row.get("id"),
        service: row.get("service"),
        name: row.get("name"),
        display_name: row.try_get("display_name").unwrap_or(None),
        paths: row.get("paths"),
        connection_id: row.try_get("connection_id").unwrap_or(None),
        turn_id: row.try_get("turn_id").unwrap_or(None),
        setup_url: row.try_get("setup_url").unwrap_or(None),
        setup_text: row.try_get("setup_text").unwrap_or(None),
        account_name: row.try_get("account_name").unwrap_or(None),
        oauth_state_hash: row.try_get("oauth_state_hash").unwrap_or(None),
        oauth_status: row.try_get("oauth_status").unwrap_or(None),
        oauth_error: row.try_get("oauth_error").unwrap_or(None),
        callback_return_to: row.try_get("callback_return_to").unwrap_or(None),
        created_at: row.get("created_at"),
    })
}

async fn load_proposal_pool(service: &Integrations, id: Uuid) -> ServiceResult<Proposal> {
    let mut conn = service.pool.acquire().await?;
    load_proposal(&mut conn, &service.owner_id, id, false).await
}

fn grant_keys(service: &Integrations) -> ServiceResult<Arc<CheckedKeyStore>> {
    service
        .vault_keys
        .clone()
        .ok_or_else(|| service_error(503, "This app grant is unavailable."))
}

fn vault_error(error: crate::vault::VaultError) -> IntegrationError {
    IntegrationError::new(error.status, error.message)
}

async fn patch_mcp_handler(
    State(state): State<AppState>,
    Path(service_name): Path<String>,
    Json(body): Json<Value>,
) -> Response {
    let service = match svc(&state) {
        Ok(service) => service,
        Err(error) => return route_error(error),
    };
    match patch_mcp(&service, &service_name, &body).await {
        Ok(name) => Json(json!({ "name": name })).into_response(),
        Err(error) => route_error(error),
    }
}

async fn patch_mcp(
    service: &Integrations,
    service_name: &str,
    body: &Value,
) -> ServiceResult<String> {
    if !is_manual_mcp_service(service_name) {
        return Err(service_error(404, "This custom MCP server is unavailable."));
    }
    if !strict_subset(body, &["name"]) {
        return Err(service_error(
            400,
            "To rename this server, enter a name of 1 to 80 characters.",
        ));
    }
    let Some(name) = trimmed_name(body.get("name")) else {
        return Err(service_error(
            400,
            "To rename this server, enter a name of 1 to 80 characters.",
        ));
    };
    let mut tx = service.pool.begin().await?;
    sqlx::query("SELECT pg_advisory_xact_lock(hashtext($1),hashtext($2))")
        .bind(format!("discovered-mcp-name:{}", service.owner_id))
        .bind(service_name)
        .execute(tx.as_mut())
        .await?;
    let updated = sqlx::query(
        "UPDATE discovered_connections SET display_name=$3 \
         WHERE owner_id=$1 AND service=$2 AND paths @> '[{\"kind\":\"mcp\"}]'::jsonb",
    )
    .bind(&service.owner_id)
    .bind(service_name)
    .bind(&name)
    .execute(tx.as_mut())
    .await?;
    if updated.rows_affected() == 0 {
        return Err(service_error(404, "This custom MCP server is unavailable."));
    }
    tx.commit().await?;
    service.events.refresh();
    Ok(name)
}

async fn create_mcp_handler(State(state): State<AppState>, Json(body): Json<Value>) -> Response {
    let service = match svc(&state) {
        Ok(service) => service,
        Err(error) => return route_error(error),
    };
    match create_mcp(&service, &body).await {
        Ok(result) => no_store(Json(result).into_response()),
        Err(error) => route_error(error),
    }
}

fn has_scheme_prefix(value: &str) -> bool {
    let Some((scheme, _)) = value.split_once("://") else {
        return false;
    };
    let mut chars = scheme.chars();
    chars.next().is_some_and(|c| c.is_ascii_alphabetic())
        && chars.all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '.' | '-'))
}

async fn create_mcp(service: &Integrations, body: &Value) -> ServiceResult<Value> {
    let generic = || service_error(400, "Enter a name, server URL and authentication method.");
    if !body.is_object() {
        return Err(generic());
    }
    let Some(name) = trimmed_name(body.get("name")) else {
        return Err(service_error(400, "Enter a name of 1 to 80 characters."));
    };
    let Some(endpoint_raw) = body.get("endpoint").and_then(Value::as_str) else {
        return Err(service_error(
            400,
            "Enter a valid server URL, such as https://example.com/mcp.",
        ));
    };
    let endpoint_trimmed = endpoint_raw.trim();
    let endpoint_candidate = if has_scheme_prefix(endpoint_trimmed) {
        endpoint_trimmed.to_string()
    } else {
        format!("https://{endpoint_trimmed}")
    };
    let endpoint_shape_ok = utf16_len(&endpoint_candidate) <= 2048
        && (endpoint_candidate.starts_with("http://")
            || endpoint_candidate.starts_with("https://"))
        && !endpoint_candidate
            .chars()
            .any(|c| c.is_whitespace() || c.is_control())
        && endpoint_candidate
            .split_once("://")
            .is_some_and(|(_, rest)| {
                let host = rest.split(['/', '?', '#']).next().unwrap_or_default();
                !host.is_empty() && !host.contains('@')
            });
    if !endpoint_shape_ok {
        return Err(service_error(
            400,
            "Enter a valid server URL, such as https://example.com/mcp.",
        ));
    }
    let Some(auth) = body.get("auth").and_then(Value::as_str) else {
        return Err(generic());
    };
    if !matches!(auth, "oauth" | "bearer" | "x-api-key") {
        return Err(generic());
    }
    let client_id_required = match body.get("clientIdRequired") {
        None => false,
        Some(value) => match value.as_bool() {
            Some(flag) => flag,
            None => return Err(generic()),
        },
    };
    if client_id_required && auth != "oauth" {
        return Err(generic());
    }
    if !strict_subset(body, &["name", "endpoint", "auth", "clientIdRequired"]) {
        return Err(generic());
    }
    let transport = service
        .discovered_transport
        .clone()
        .ok_or_else(|| service_error(503, "The app connection check is unavailable."))?;
    let endpoint = transport
        .validate_endpoint(&endpoint_candidate)
        .await
        .map_err(|error| {
            service_error(
                400,
                &format!(
                    "Use a public HTTPS server address without a query or fragment. {}",
                    error.message
                ),
            )
        })?;
    let service_id = format!("mcp-{}", &sha256_hex(&endpoint)[..24]);
    let proposal_id = Uuid::new_v4();
    let mut path = json!({
        "kind": "mcp",
        "endpoint": endpoint,
        "auth": auth,
        "id": proposal_id.to_string(),
    });
    if client_id_required {
        path["clientIdRequired"] = json!(true);
    }
    sqlx::query(
        "INSERT INTO discovered_connection_proposals \
         (id,owner_id,service,name,paths,connection_id,turn_id,setup_url,setup_text,callback_return_to) \
         VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)",
    )
    .bind(proposal_id)
    .bind(&service.owner_id)
    .bind(&service_id)
    .bind(&name)
    .bind(json!([path]))
    .bind(None::<Uuid>)
    .bind(None::<Uuid>)
    .bind(None::<String>)
    .bind(None::<String>)
    .bind("apps")
    .execute(&service.pool)
    .await?;
    Ok(json!({ "id": proposal_id.to_string(), "name": name }))
}

fn sanitized_paths(paths: &Value) -> Vec<Value> {
    let Some(items) = paths.as_array() else {
        return Vec::new();
    };
    items
        .iter()
        .map(|path| {
            let kind = path.get("kind").and_then(Value::as_str).unwrap_or("");
            if kind == "cli" {
                let mut out = json!({
                    "kind": "cli",
                    "command": path.get("command").cloned().unwrap_or(Value::Null),
                    "auth": path.get("auth").cloned().unwrap_or(Value::Null),
                    "env": path.get("env").cloned().unwrap_or(Value::Null),
                    "source": path.get("source").cloned().unwrap_or(Value::Null),
                });
                if let Some(test_argv) = path.get("testArgv") {
                    out["testArgv"] = test_argv.clone();
                }
                out
            } else {
                let mut out = json!({
                    "kind": path.get("kind").cloned().unwrap_or(Value::Null),
                    "endpoint": path.get("endpoint").cloned().unwrap_or(Value::Null),
                    "auth": path.get("auth").cloned().unwrap_or(Value::Null),
                });
                if let Some(test_path) = path.get("testPath") {
                    out["testPath"] = test_path.clone();
                }
                if kind == "http" {
                    for key in ["apiKeyHeader", "testMethod", "testBody"] {
                        if let Some(value) = path.get(key) {
                            out[key] = value.clone();
                        }
                    }
                }
                if let Some(scope) = path.get("scope") {
                    out["scope"] = scope.clone();
                }
                if let Some(required) = path.get("clientIdRequired") {
                    out["clientIdRequired"] = required.clone();
                }
                out
            }
        })
        .collect()
}

async fn discovery_handler(State(state): State<AppState>, Path(raw_id): Path<String>) -> Response {
    let service = match svc(&state) {
        Ok(service) => service,
        Err(error) => return route_error(error),
    };
    match discovery_view(&service, &raw_id).await {
        Ok(view) => no_store(Json(view).into_response()),
        Err(error) => route_error(error),
    }
}

async fn discovery_view(service: &Integrations, raw_id: &str) -> ServiceResult<Value> {
    let id = Uuid::parse_str(raw_id).map_err(|_| bad_request())?;
    let keys = grant_keys(service)?;
    let mut tx = service.pool.begin().await?;
    let proposal = load_proposal(tx.as_mut(), &service.owner_id, id, true).await?;
    let grant = if proposal.oauth_state_hash.is_some() {
        crate::vault::grant_read_versioned_on(
            tx.as_mut(),
            &keys,
            &service.owner_id,
            &proposal.id.to_string(),
        )
        .await
        .ok()
        .flatten()
        .map(|(value, _version)| value)
    } else {
        None
    };
    tx.commit().await?;
    let saved = grant.and_then(|value| serde_json::from_str::<Value>(&value).ok());
    let attempt = saved
        .as_ref()
        .and_then(|saved| saved.get("attempt"))
        .and_then(Value::as_str)
        .filter(|attempt| crate::integration_browser::is_token_shape(attempt))
        .filter(|attempt| {
            proposal.oauth_state_hash.as_deref() == Some(sha256_hex(attempt).as_str())
        })
        .map(str::to_string);
    let authorization_url = saved
        .as_ref()
        .and_then(|saved| saved.get("url"))
        .and_then(Value::as_str)
        .filter(|_| {
            saved
                .as_ref()
                .and_then(|saved| saved.get("attempt"))
                .is_none()
                || attempt.is_some()
        })
        .map(str::to_string);
    let needs_callback = proposal.paths.as_array().is_some_and(|paths| {
        paths.iter().any(|path| {
            path.get("kind").and_then(Value::as_str) != Some("cli")
                && path.get("clientIdRequired").and_then(Value::as_bool) == Some(true)
        })
    });
    let mut out = serde_json::Map::new();
    out.insert("service".to_string(), json!(proposal.service));
    out.insert(
        "name".to_string(),
        json!(
            proposal
                .display_name
                .clone()
                .unwrap_or_else(|| proposal.name.clone())
        ),
    );
    out.insert(
        "catalogApp".to_string(),
        json!(bundled_apps().contains_key(&proposal.service)),
    );
    out.insert(
        "oauthStatus".to_string(),
        match proposal.oauth_status.as_deref() {
            Some("completing") => json!("pending"),
            Some(status) => json!(status),
            None => Value::Null,
        },
    );
    if let Some(error) = &proposal.oauth_error {
        out.insert("oauthError".to_string(), json!(error));
    }
    if let Some(url) = authorization_url {
        out.insert("authorizationUrl".to_string(), json!(url));
    }
    if let Some(attempt) = attempt {
        out.insert("attempt".to_string(), json!(attempt));
    }
    if needs_callback {
        out.insert(
            "callbackUrl".to_string(),
            json!(discovered_callback_url(&service.base_url)),
        );
    }
    out.insert(
        "setupUrl".to_string(),
        proposal
            .setup_url
            .clone()
            .map(Value::String)
            .unwrap_or(Value::Null),
    );
    out.insert(
        "setupText".to_string(),
        proposal
            .setup_text
            .clone()
            .map(Value::String)
            .unwrap_or(Value::Null),
    );
    out.insert(
        "paths".to_string(),
        Value::Array(sanitized_paths(&proposal.paths)),
    );
    Ok(Value::Object(out))
}

async fn instance_handler(
    State(state): State<AppState>,
    Path(raw_id): Path<String>,
    Json(body): Json<Value>,
) -> Response {
    let service = match svc(&state) {
        Ok(service) => service,
        Err(error) => return route_error(error),
    };
    match instance_view(&service, &raw_id, &body).await {
        Ok(view) => no_store(Json(view).into_response()),
        Err(error) => route_error(error),
    }
}

async fn instance_view(service: &Integrations, raw_id: &str, body: &Value) -> ServiceResult<Value> {
    // Upstream `instance()` after strict body parsing and the
    // proposal read (Gap-4 row 11): bundled instance apps take
    // the address branch below; every other proposal keeps
    // upstream's own address error.
    if !strict_subset(body, &["instanceUrl", "token", "returnTo"]) {
        return Err(bad_request());
    }
    let instance_url = body
        .get("instanceUrl")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| (3..=2048).contains(&utf16_len(value)));
    if instance_url.is_none() {
        return Err(bad_request());
    }
    if let Some(token) = body.get("token") {
        let valid = token
            .as_str()
            .map(str::trim)
            .is_some_and(|value| (8..=8192).contains(&utf16_len(value)));
        if !valid {
            return Err(bad_request());
        }
    }
    if let Some(return_to) = body.get("returnTo")
        && !matches!(
            return_to.as_str(),
            Some("apps" | "onboarding" | "window" | "desktop")
        )
    {
        return Err(bad_request());
    }
    let id = Uuid::parse_str(raw_id).map_err(|_| bad_request())?;
    let proposal = load_proposal_pool(service, id).await?;
    // Bundled-catalog branch (Gap-4 row 11, upstream `instance()`):
    // only a bundled instance app with an untouched proposal
    // takes an address; everything else keeps upstream's own
    // "does not take an address" error.
    let not_instance = || service_error(400, "This connection does not take an address.");
    let Some(server) = bundled_apps().get(&proposal.service) else {
        return Err(not_instance());
    };
    let paths_empty = proposal
        .paths
        .as_array()
        .is_some_and(|paths| paths.is_empty());
    let (Some(instance_path), true) = (server.instance_path.clone(), paths_empty) else {
        return Err(not_instance());
    };
    let server_name = server.name.clone();
    let Some(instance_url) = instance_url else {
        return Err(bad_request());
    };
    let lowered_url = instance_url.to_lowercase();
    if let Some(end) = lowered_url.find("://") {
        let scheme = &lowered_url[..end];
        let valid_scheme = scheme
            .chars()
            .next()
            .is_some_and(|c| c.is_ascii_alphabetic())
            && scheme
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '.' | '-'));
        if valid_scheme && !matches!(scheme, "http" | "https") {
            return Err(service_error(
                400,
                &format!("Enter an http or https address for {server_name}."),
            ));
        }
    }
    if instance_url.contains(['?', '#']) {
        return Err(service_error(
            400,
            &format!("Enter your {server_name} address without ? or #."),
        ));
    }
    let schemeless = !lowered_url.starts_with("http://") && !lowered_url.starts_with("https://");
    let candidate = if schemeless {
        format!("https://{instance_url}")
    } else {
        instance_url.to_string()
    };
    let bad_address = || {
        service_error(
            400,
            &format!("Enter your {server_name} address, such as https://you.app.n8n.cloud."),
        )
    };
    let url = url::Url::parse(&candidate).map_err(|_| bad_address())?;
    if !matches!(url.scheme(), "http" | "https")
        || !url.username().is_empty()
        || url.password().is_some()
    {
        return Err(bad_address());
    }
    let typed_path = url.path().trim_end_matches('/');
    let service_path = if typed_path.ends_with(&instance_path) {
        typed_path.to_string()
    } else {
        format!("{typed_path}{instance_path}")
    };
    let authority = match (url.host_str(), url.port()) {
        (Some(host), Some(port)) => format!("{host}:{port}"),
        (Some(host), None) => host.to_string(),
        (None, _) => return Err(bad_address()),
    };
    let endpoint = format!("{}://{authority}{service_path}", url.scheme());
    let host = url.host_str().unwrap_or_default().to_string();
    // Validate through the SSRF-safe discovered transport (the
    // localhost-trusting `local(origin)` fallback has no Rust
    // port, so failures take upstream's no-local branch).
    let validated = match &service.discovered_transport {
        Some(transport) => transport.validate_endpoint(&endpoint).await,
        None => Err(nod_ports::DiscoveredTransportError::new(
            "transport unavailable",
        )),
    };
    if validated.is_err() {
        return Err(service_error(
            400,
            &format!("Use a public HTTPS address for {server_name}."),
        ));
    }
    let path = json!({
        "kind": "mcp",
        "endpoint": endpoint,
        "auth": if body.get("token").is_some() { "bearer" } else { "oauth" },
        "id": proposal.id.to_string(),
    });
    let same: Option<Uuid> = if proposal.connection_id.is_some() {
        None
    } else {
        let same_row = sqlx::query_as::<_, (Uuid,)>(
            "SELECT id FROM discovered_connections WHERE owner_id=$1 AND service=$2 \
             AND paths->0->>'endpoint'=$3 ORDER BY created_at LIMIT 1",
        )
        .bind(&service.owner_id)
        .bind(&proposal.service)
        .bind(&endpoint)
        .fetch_optional(&service.pool)
        .await?;
        same_row.map(|(id,)| id)
    };
    let updated = sqlx::query(
        "UPDATE discovered_connection_proposals SET paths=$3,account_name=$4,connection_id=COALESCE(connection_id,$5) \
         WHERE id=$1 AND owner_id=$2 AND expires_at>now() AND paths='[]'::jsonb",
    )
    .bind(id)
    .bind(&service.owner_id)
    .bind(json!([path]).to_string())
    .bind(&host)
    .bind(same)
    .execute(&service.pool)
    .await?;
    if updated.rows_affected() == 0 {
        return Err(service_error(409, "This connection request expired."));
    }
    let token = body
        .get("token")
        .and_then(Value::as_str)
        .map(|text| text.trim().to_string());
    let return_to = body
        .get("returnTo")
        .and_then(Value::as_str)
        .map(str::to_string);
    let unreachable = if proposal.service != "n8n" {
        format!("{server_name} MCP setup failed.")
    } else if token.is_some() {
        format!(
            "Nod could not use this token at {host}. Check the address and the token in {server_name} under Settings, Instance-level MCP."
        )
    } else {
        format!(
            "{server_name} did not answer at {host}. Check the address, and turn on MCP access in {server_name} under Settings, Instance-level MCP."
        )
    };
    let next = match &token {
        Some(token) => {
            complete_view(
                service,
                raw_id,
                &json!({ "token": token, "accountName": host }),
            )
            .await
        }
        None => authorize_view(service, raw_id, &json!({ "returnTo": return_to })).await,
    };
    match next {
        Ok(view) => Ok(view),
        Err(error) => {
            let _ = sqlx::query(
                "UPDATE discovered_connection_proposals SET paths='[]'::jsonb,oauth_status=NULL,oauth_error=NULL,oauth_state_hash=NULL \
                 WHERE id=$1 AND owner_id=$2 AND (oauth_status IS NULL OR oauth_status IN ('pending','failed'))",
            )
            .bind(id)
            .bind(&service.owner_id)
            .execute(&service.pool)
            .await;
            let status = error.status_code;
            if status < 500 && status != 409 && status != 422 {
                return Err(error);
            }
            let detail = match &token {
                Some(token) => redact_secrets(&error.message, std::slice::from_ref(token)),
                None => error.message.clone(),
            };
            Err(service_error(422, &format!("{unreachable} {detail}")))
        }
    }
}

fn check_oauth_state(proposal: &Proposal, supplied_hash: Option<&str>) -> ServiceResult<Value> {
    if let Some(supplied) = supplied_hash
        && proposal.oauth_state_hash.as_deref() != Some(supplied)
    {
        return Err(service_error(
            409,
            "This sign-in changed. Use the newest window or try again.",
        ));
    }
    let path = proposal
        .paths
        .as_array()
        .and_then(|paths| paths.first())
        .cloned()
        .filter(|path| {
            path.get("kind").and_then(Value::as_str) != Some("cli")
                && path.get("auth").and_then(Value::as_str) == Some("oauth")
        });
    let Some(path) = path else {
        return Err(service_error(400, "This connection uses a token."));
    };
    match proposal.oauth_status.as_deref() {
        Some("connected") => {
            return Err(service_error(409, "This app is already connected."));
        }
        Some("completing") => {
            return Err(service_error(409, "Sign-in is finishing. Wait a moment."));
        }
        _ => {}
    }
    Ok(path)
}

async fn authorize_handler(
    State(state): State<AppState>,
    Path(raw_id): Path<String>,
    Json(body): Json<Value>,
) -> Response {
    let service = match svc(&state) {
        Ok(service) => service,
        Err(error) => return route_error(error),
    };
    match authorize_view(&service, &raw_id, &body).await {
        Ok(view) => no_store(Json(view).into_response()),
        Err(error) => route_error(error),
    }
}

async fn authorize_view(
    service: &Integrations,
    raw_id: &str,
    body: &Value,
) -> ServiceResult<Value> {
    if !body.is_object()
        || !strict_subset(body, &["clientId", "returnTo", "restart", "restartAttempt"])
    {
        return Err(bad_request());
    }
    let id = Uuid::parse_str(raw_id).map_err(|_| bad_request())?;
    let client_id = match body.get("clientId") {
        None | Some(Value::Null) => None,
        Some(value) => {
            let text = value.as_str().map(str::trim).unwrap_or_default();
            if text.is_empty() || utf16_len(text) > 500 {
                return Err(bad_request());
            }
            Some(text.to_string())
        }
    };
    let return_to = match body.get("returnTo") {
        None | Some(Value::Null) => None,
        Some(value) => match value.as_str() {
            Some(target @ ("apps" | "onboarding" | "window" | "desktop")) => {
                Some(target.to_string())
            }
            _ => return Err(bad_request()),
        },
    };
    let restart = match body.get("restart") {
        None => false,
        Some(value) => value.as_bool().ok_or_else(bad_request)?,
    };
    let restart_attempt = match body.get("restartAttempt") {
        None | Some(Value::Null) => None,
        Some(Value::String(text)) if crate::integration_browser::is_token_shape(text) => {
            Some(text.clone())
        }
        Some(_) => return Err(bad_request()),
    };
    let supplied_hash = restart_attempt.as_ref().map(|attempt| sha256_hex(attempt));
    let keys = grant_keys(service)?;
    let oauth = service
        .discovered_oauth
        .clone()
        .ok_or_else(|| service_error(503, "The service sign-in is unavailable."))?;
    let result: ServiceResult<Value> = async {
        'flow: {
        // Phase 1: state checks + reuse fast path, locked.
        let prepared = {
            let mut tx = service.pool.begin().await?;
            let proposal =
                load_proposal(tx.as_mut(), &service.owner_id, id, true).await?;
            let path = check_oauth_state(&proposal, supplied_hash.as_deref())?;
            let mut saved: Option<Value> = None;
            if proposal.oauth_state_hash.is_some() {
                let grant = crate::vault::grant_read_versioned_on(
                    tx.as_mut(),
                    &keys,
                    &service.owner_id,
                    &proposal.id.to_string(),
                )
                .await
                .ok()
                .flatten()
                .map(|(value, _version)| value);
                saved = grant.and_then(|value| serde_json::from_str::<Value>(&value).ok());
                if !restart {
                    let url = saved
                        .as_ref()
                        .and_then(|saved| saved.get("url"))
                        .and_then(Value::as_str)
                        .map(str::to_string);
                    let Some(url) = url else {
                        break 'flow Err(service_error(
                            409,
                            "Continue the sign-in already open in your browser.",
                        ));
                    };
                    if let Some(target) = &return_to {
                        sqlx::query(
                            "UPDATE discovered_connection_proposals SET callback_return_to=$3 WHERE id=$1 AND owner_id=$2",
                        )
                        .bind(proposal.id)
                        .bind(&service.owner_id)
                        .bind(target)
                        .execute(tx.as_mut())
                        .await?;
                    }
                    let attempt = saved
                        .as_ref()
                        .and_then(|saved| saved.get("attempt"))
                        .and_then(Value::as_str)
                        .filter(|attempt| crate::integration_browser::is_token_shape(attempt))
                        .filter(|attempt| {
                            proposal.oauth_state_hash.as_deref()
                                == Some(sha256_hex(attempt).as_str())
                        })
                        .map(str::to_string);
                    tx.commit().await?;
                    let mut reused = serde_json::Map::new();
                    reused.insert("url".to_string(), json!(url));
                    if let Some(attempt) = attempt {
                        reused.insert("attempt".to_string(), json!(attempt));
                    }
                    break 'flow Ok(Value::Object(reused));
                }
            }
            let selected_client_id = client_id
                .clone()
                .or_else(|| {
                    saved
                        .as_ref()
                        .and_then(|saved| saved.get("clientId"))
                        .and_then(Value::as_str)
                        .map(str::to_string)
                });
            if path.get("clientIdRequired").and_then(Value::as_bool) == Some(true)
                && selected_client_id.is_none()
            {
                break 'flow Err(service_error(400, "Enter the client ID."));
            }
            let prepared = (
                proposal.id,
                path,
                selected_client_id,
                proposal.oauth_state_hash.clone(),
            );
            tx.commit().await?;
            prepared
        };
        let (_proposal_id, path, selected_client_id, prior_hash) = prepared;
        let endpoint = path
            .get("endpoint")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        let scope = path.get("scope").and_then(Value::as_str).map(str::to_string);
        let metadata = if path.get("kind").and_then(Value::as_str) == Some("http") {
            path.get("oauth").cloned()
        } else {
            None
        };
        let state_token = crate::integration_browser::random_token();
        let started = oauth
            .begin(
                &endpoint,
                &discovered_callback_url(&service.base_url),
                &state_token,
                scope,
                selected_client_id.clone(),
                metadata,
            )
            .await
            .map_err(|error| {
                let reason: String = crate::redaction::redact_secret_text(&error.to_string())
                    .chars()
                    .take(500)
                    .collect();
                service_error(
                    422,
                    &format!("The service sign-in could not start: {reason}"),
                )
            })?;
        // Phase 2: persist the attempt under lock.
        let mut tx = service.pool.begin().await?;
        let proposal = load_proposal(tx.as_mut(), &service.owner_id, id, true).await?;
        check_oauth_state(&proposal, supplied_hash.as_deref())?;
        if proposal.oauth_state_hash != prior_hash {
            break 'flow Err(service_error(
                409,
                "This sign-in changed. Use the newest window or try again.",
            ));
        }
        let account_name = proposal
            .account_name
            .clone()
            .unwrap_or_else(|| proposal.name.clone());
        let callback_return_to = return_to
            .clone()
            .or_else(|| proposal.callback_return_to.clone());
        let updated = sqlx::query(
            "UPDATE discovered_connection_proposals \
             SET account_name=$3,oauth_state_hash=$4,oauth_status='pending',oauth_error=NULL,link_hash=$5,callback_return_to=$6 \
             WHERE id=$1 AND owner_id=$2 AND expires_at>now()",
        )
        .bind(proposal.id)
        .bind(&service.owner_id)
        .bind(&account_name)
        .bind(sha256_hex(&state_token))
        .bind(sha256_hex(&started.url))
        .bind(callback_return_to)
        .execute(tx.as_mut())
        .await?;
        if updated.rows_affected() == 0 {
            break 'flow Err(service_error(409, "This connection request expired."));
        }
        let mut grant = json!({
            "state": serde_json::to_value(&started.saved).unwrap_or(Value::Null),
            "url": started.url,
            "attempt": state_token,
        });
        if let Some(client_id) = &selected_client_id {
            grant["clientId"] = json!(client_id);
        }
        let expires = chrono::DateTime::<chrono::Utc>::from(
            std::time::SystemTime::now() + std::time::Duration::from_secs(15 * 60),
        );
        crate::vault::grant_put_expiring_on(
            tx.as_mut(),
            &keys,
            &service.owner_id,
            &proposal.id.to_string(),
            &grant.to_string(),
            Some(expires),
        )
        .await
        .map_err(vault_error)?;
        tx.commit().await?;
        Ok(json!({ "url": started.url, "attempt": state_token }))
        }
    }
    .await;
    if result.is_err() {
        let _ = sqlx::query(
            "UPDATE discovered_connection_proposals SET oauth_error=NULL WHERE id=$1 AND owner_id=$2",
        )
        .bind(id)
        .bind(&service.owner_id)
        .execute(&service.pool)
        .await;
    }
    result
}

fn redact_secrets(text: &str, secrets: &[String]) -> String {
    let mut variants: Vec<String> = Vec::new();
    for secret in secrets {
        if secret.is_empty() {
            continue;
        }
        variants.push(secret.clone());
        let encoded = serde_json::to_string(secret).unwrap_or_default();
        if encoded.len() >= 2 {
            variants.push(encoded[1..encoded.len() - 1].to_string());
        }
        let mut percent = String::new();
        for byte in secret.bytes() {
            match byte {
                b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                    percent.push(byte as char)
                }
                _ => percent.push_str(&format!("%{byte:02X}")),
            }
        }
        variants.push(percent.clone());
        variants.push(percent.to_lowercase());
    }
    variants.sort_by_key(|variant| std::cmp::Reverse(variant.len()));
    variants.dedup();
    let mut out = text.to_string();
    for variant in variants {
        if !variant.is_empty() {
            out = out.replace(&variant, "[redacted]");
        }
    }
    out
}

async fn complete_handler(
    State(state): State<AppState>,
    Path(raw_id): Path<String>,
    Json(body): Json<Value>,
) -> Response {
    let service = match svc(&state) {
        Ok(service) => service,
        Err(error) => return route_error(error),
    };
    match complete_view(&service, &raw_id, &body).await {
        Ok(view) => no_store(Json(view).into_response()),
        Err(error) => route_error(error),
    }
}

async fn complete_view(service: &Integrations, raw_id: &str, body: &Value) -> ServiceResult<Value> {
    if !body.is_object() || !strict_subset(body, &["token", "accountName"]) {
        return Err(bad_request());
    }
    let account_name = body
        .get("accountName")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty() && utf16_len(value) <= 200)
        .map(str::to_string)
        .ok_or_else(bad_request)?;
    enum Entered {
        Text(String),
        Record(serde_json::Map<String, Value>),
    }
    let entered = match body.get("token") {
        Some(Value::String(text)) => {
            let trimmed = text.trim();
            if trimmed.is_empty() || utf16_len(trimmed) > 8192 {
                return Err(bad_request());
            }
            Entered::Text(trimmed.to_string())
        }
        Some(Value::Object(map)) => {
            for value in map.values() {
                let valid = value
                    .as_str()
                    .map(str::trim)
                    .is_some_and(|text| !text.is_empty() && utf16_len(text) <= 8192);
                if !valid {
                    return Err(bad_request());
                }
            }
            Entered::Record(map.clone())
        }
        _ => return Err(bad_request()),
    };
    let id = Uuid::parse_str(raw_id).map_err(|_| bad_request())?;
    let proposal = load_proposal_pool(service, id).await?;
    let paths = proposal.paths.as_array().cloned().unwrap_or_default();
    if paths
        .first()
        .and_then(|path| path.get("auth"))
        .and_then(Value::as_str)
        == Some("oauth")
    {
        return Err(service_error(400, "Use the service sign-in link."));
    }
    let cli_names: Vec<String> = paths
        .iter()
        .find(|path| path.get("kind").and_then(Value::as_str) == Some("cli"))
        .and_then(|path| path.get("env"))
        .and_then(Value::as_array)
        .map(|names| {
            names
                .iter()
                .filter_map(|name| name.as_str().map(str::to_string))
                .collect()
        })
        .unwrap_or_default();
    let (token, secrets) = match &entered {
        Entered::Text(text) => {
            if cli_names.len() > 1 {
                return Err(service_error(400, "Enter a value for each setting."));
            }
            (text.clone(), vec![text.clone()])
        }
        Entered::Record(map) => {
            let mut keys: Vec<&str> = map.keys().map(String::as_str).collect();
            let mut expected = cli_names.iter().map(String::as_str).collect::<Vec<_>>();
            keys.sort_unstable();
            expected.sort_unstable();
            if cli_names.is_empty() || keys != expected {
                return Err(service_error(400, "Enter a value for each setting."));
            }
            let values: Vec<String> = map
                .values()
                .filter_map(|value| value.as_str().map(str::trim).map(str::to_string))
                .collect();
            let token = if cli_names.len() == 1 {
                map.get(&cli_names[0])
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .trim()
                    .to_string()
            } else {
                Value::Object(map.clone()).to_string()
            };
            let mut secrets = values;
            secrets.push(token.clone());
            (token, secrets)
        }
    };
    let transport = service
        .discovered_transport
        .clone()
        .ok_or_else(|| service_error(503, "The app connection check is unavailable."))?;
    let verify_fail = |reason: String| -> IntegrationError {
        service_error(
            409,
            &format!(
                "The connection could not be verified: {}",
                redact_secrets(&reason, &secrets)
            ),
        )
    };
    let transport_reason = |error: &nod_ports::DiscoveredTransportError| -> String {
        if !error.message.is_empty() {
            error.message.clone()
        } else if let Some(status) = error.status {
            format!("The service answered {status}.")
        } else {
            "The service did not confirm access.".to_string()
        }
    };
    for path in &paths {
        let kind = path.get("kind").and_then(Value::as_str).unwrap_or("");
        match kind {
            "mcp" => {
                let endpoint = path
                    .get("endpoint")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                let headers = discovered_headers(path, &token);
                match transport.list_tools(endpoint, &headers, None).await {
                    Ok(catalog) if !catalog.tools.is_empty() => {}
                    Ok(_) => return Err(verify_fail("The server listed no tools.".to_string())),
                    Err(error) => return Err(verify_fail(transport_reason(&error))),
                }
            }
            "http" => {
                let Some(test_path) = path.get("testPath").and_then(Value::as_str) else {
                    return Err(verify_fail("The API path needs a read test.".to_string()));
                };
                let endpoint = path
                    .get("endpoint")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                let url = app_request_url(endpoint, test_path).map_err(&verify_fail)?;
                let method = path
                    .get("testMethod")
                    .and_then(Value::as_str)
                    .unwrap_or("GET");
                let test_body = path.get("testBody").cloned();
                let headers = discovered_headers(path, &token);
                match transport
                    .http(&url, &headers, method, test_body, None)
                    .await
                {
                    Ok(nod_ports::DiscoveredHttpResponse::Body { status, body }) => {
                        if !(200..300).contains(&status) {
                            let rendered: String = body.to_string().chars().take(4000).collect();
                            return Err(verify_fail(format!(
                                "The service answered {status}: {rendered}"
                            )));
                        }
                    }
                    Ok(nod_ports::DiscoveredHttpResponse::File { status, .. }) => {
                        if !(200..300).contains(&status) {
                            return Err(verify_fail(format!(
                                "The service answered {status}: null"
                            )));
                        }
                    }
                    Err(error) => return Err(verify_fail(transport_reason(&error))),
                }
            }
            "cli" if path.get("testArgv").is_some() => {
                // No `verifyCli` port exists; upstream's
                // no-verifyCli branch fails the check.
                return Err(verify_fail(
                    "The app connection check is unavailable.".to_string(),
                ));
            }
            _ => {}
        }
    }
    save_proposal(service, &proposal, &account_name, &token).await
}

async fn save_proposal(
    service: &Integrations,
    proposal: &Proposal,
    account_name: &str,
    token: &str,
) -> ServiceResult<Value> {
    let keys = grant_keys(service)?;
    let id_to_save = proposal.connection_id.unwrap_or_else(Uuid::new_v4);
    let mut tx = service.pool.begin().await?;
    let used = if let Some(hash) = &proposal.oauth_state_hash {
        sqlx::query(
            "UPDATE discovered_connection_proposals SET oauth_status='connected',oauth_state_hash=NULL \
             WHERE id=$1 AND owner_id=$2 AND expires_at>now() AND oauth_state_hash=$3 AND oauth_status='completing' \
             RETURNING id",
        )
        .bind(proposal.id)
        .bind(&service.owner_id)
        .bind(hash)
        .execute(tx.as_mut())
        .await?
        .rows_affected()
    } else {
        sqlx::query(
            "DELETE FROM discovered_connection_proposals WHERE id=$1 AND owner_id=$2 AND expires_at>now() RETURNING id",
        )
        .bind(proposal.id)
        .bind(&service.owner_id)
        .execute(tx.as_mut())
        .await?
        .rows_affected()
    };
    if used == 0 {
        return Err(service_error(409, "This connection request expired."));
    }
    if proposal.connection_id.is_some() {
        let target: Option<(Option<time::OffsetDateTime>,)> = sqlx::query_as(
            "SELECT replaced_at FROM discovered_connections WHERE id=$1 AND owner_id=$2 AND service=$3 FOR UPDATE",
        )
        .bind(id_to_save)
        .bind(&service.owner_id)
        .bind(&proposal.service)
        .fetch_optional(tx.as_mut())
        .await?;
        let Some((replaced_at,)) = target else {
            return Err(service_error(404, "This connected account is unavailable."));
        };
        let newer: Option<(i32,)> = sqlx::query_as(
            "SELECT 1 FROM discovered_connection_proposals WHERE owner_id=$1 AND connection_id=$2 AND id<>$3 \
             AND created_at>$4 AND (oauth_status='connected' OR (expires_at>now() \
               AND (oauth_status IS NULL OR oauth_status IN ('pending','completing')))) LIMIT 1",
        )
        .bind(&service.owner_id)
        .bind(id_to_save)
        .bind(proposal.id)
        .bind(proposal.created_at)
        .fetch_optional(tx.as_mut())
        .await?;
        if newer.is_some() || replaced_at.is_some_and(|at| at >= proposal.created_at) {
            return Err(service_error(
                409,
                "A newer sign-in exists for this account. Use the newest link.",
            ));
        }
        sqlx::query(
            "UPDATE discovered_connections SET name=$4,account_name=$5,paths=$6,account_id=gen_random_uuid(), \
             reconnect_required=false,replaced_at=$7 WHERE id=$1 AND owner_id=$2 AND service=$3",
        )
        .bind(id_to_save)
        .bind(&service.owner_id)
        .bind(&proposal.service)
        .bind(&proposal.name)
        .bind(account_name)
        .bind(&proposal.paths)
        .bind(proposal.created_at)
        .execute(tx.as_mut())
        .await?;
    } else {
        let shares_name = is_manual_mcp_service(&proposal.service)
            && proposal.paths.as_array().is_some_and(|paths| {
                paths
                    .iter()
                    .any(|path| path.get("kind").and_then(Value::as_str) == Some("mcp"))
            });
        if shares_name {
            sqlx::query("SELECT pg_advisory_xact_lock(hashtext($1),hashtext($2))")
                .bind(format!("discovered-mcp-name:{}", service.owner_id))
                .bind(&proposal.service)
                .execute(tx.as_mut())
                .await?;
        }
        sqlx::query(
            "INSERT INTO discovered_connections (id,owner_id,service,name,account_name,paths,display_name) \
             VALUES($1,$2,$3,$4,$5,$6,CASE WHEN $7 THEN \
               (SELECT min(display_name) FROM discovered_connections WHERE owner_id=$2 AND service=$3) \
             END)",
        )
        .bind(id_to_save)
        .bind(&service.owner_id)
        .bind(&proposal.service)
        .bind(&proposal.name)
        .bind(account_name)
        .bind(&proposal.paths)
        .bind(shares_name)
        .execute(tx.as_mut())
        .await?;
    }
    crate::vault::grant_put_on(
        tx.as_mut(),
        &keys,
        &service.owner_id,
        &id_to_save.to_string(),
        token,
    )
    .await
    .map_err(vault_error)?;
    tx.commit().await?;
    service.events.refresh();
    // Upstream then resumes the proposal's turn through
    // `options.resumeConnection`; no Rust turn-resume hook
    // exists for connection proposals yet, so `continued`
    // stays false rather than faking a wake.
    let _ = proposal.turn_id;
    Ok(json!({ "ok": true, "continued": false }))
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
    let event_id = webhook_event_id(&service.provider_id, &event.id);
    let inserted = sqlx::query(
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
    webhook_insert_response(&service, inserted)
}

fn webhook_insert_response(
    service: &Arc<Integrations>,
    inserted: Result<sqlx::postgres::PgQueryResult, sqlx::Error>,
) -> Response {
    if let Err(error) = inserted {
        // Database messages can include the rejected row. Report only
        // the failure class and SQLSTATE, never the event or its values.
        let kind = match &error {
            sqlx::Error::Database(_) => "database",
            sqlx::Error::PoolClosed => "pool_closed",
            sqlx::Error::PoolTimedOut => "pool_timeout",
            sqlx::Error::Io(_) => "io",
            _ => "other",
        };
        let sqlstate = error.as_database_error().and_then(|db| db.code());
        tracing::error!(kind, ?sqlstate, "Could not persist connected-app webhook");
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "error": "Could not save the event. Retry delivery." })),
        )
            .into_response();
    }
    // A previously stored event also counts as a successful delivery.
    service.kick_drain();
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

#[cfg(test)]
mod execution_surface_tests {
    use super::*;

    #[test]
    fn matching_service_picks_longest_slug() {
        let services: HashSet<String> = ["gmail", "google", "googlecalendar"]
            .into_iter()
            .map(str::to_string)
            .collect();
        assert_eq!(
            matching_service("GOOGLECALENDAR_CREATE_EVENT", &services),
            Some("googlecalendar".to_string())
        );
        assert_eq!(
            matching_service("GOOGLE_READ", &services),
            Some("google".to_string())
        );
        assert_eq!(matching_service("SLACK_SEND", &services), None);
    }

    #[test]
    fn action_shape_matches_upstream_regex() {
        for valid in ["GMAIL_SEND_EMAIL", "A_B", "GOOGLECALENDAR_CREATE_EVENT_2"] {
            assert!(valid_action_shape(valid), "{valid}");
        }
        for invalid in [
            "gmail_send",
            "GMAIL",
            "GMAIL_",
            "_SEND",
            "GMAIL SEND",
            "mcp__ns__tool",
            "SEARCH_TOOLS_EXTRA_",
        ] {
            assert!(!valid_action_shape(invalid), "{invalid}");
        }
    }

    #[test]
    fn workspace_file_detection_and_pinning() {
        let pinned = json!({
            "file": { "workspaceFile": "a.txt", "size": 3, "sha256": "a".repeat(64) }
        });
        assert!(has_workspace_files(&pinned));
        assert!(pinned_workspace_files(&pinned));
        let unpinned = json!({ "file": { "workspaceFile": "a.txt" } });
        assert!(has_workspace_files(&unpinned));
        assert!(!pinned_workspace_files(&unpinned));
        assert!(!has_workspace_files(&json!({ "name": "a.txt" })));
    }

    #[test]
    fn request_url_stays_inside_saved_endpoint() {
        let endpoint = "https://api.example.com/v1";
        assert_eq!(
            app_request_url(endpoint, "users/1").expect("join"),
            "https://api.example.com/v1/users/1"
        );
        assert_eq!(
            app_request_url(endpoint, "/users").expect("join"),
            "https://api.example.com/v1/users"
        );
        for rejected in [
            "../secret",
            "%2e%2e/secret",
            "%252e%252e/secret",
            "//evil.example/x",
            "a\\b",
            "a#b",
            "",
        ] {
            assert!(app_request_url(endpoint, rejected).is_err(), "{rejected}");
        }
        assert_eq!(
            app_request_url("https://api.example.com/v1/", "x?y=1").expect("join"),
            "https://api.example.com/v1/x?y=1"
        );
    }

    #[test]
    fn request_headers_follow_path_auth() {
        let bearer = app_request_headers(&json!({ "auth": "bearer" }), "tok");
        assert_eq!(bearer["Authorization"], json!("Bearer tok"));
        let keyed = app_request_headers(
            &json!({ "auth": "x-api-key", "apiKeyHeader": "X-Api-Key" }),
            "tok",
        );
        assert_eq!(keyed["X-Api-Key"], json!("tok"));
        let defaulted = app_request_headers(&json!({}), "tok");
        assert_eq!(defaulted["Authorization"], json!("Bearer tok"));
    }

    #[test]
    fn credential_redaction_covers_variants() {
        let variants = credential_variants("s3cr3t value");
        let text = "token is s3cr3t value and s3cr3t%20value end";
        let redacted = redact_text_secret(text, &variants);
        assert!(!redacted.contains("s3cr3t"), "{redacted}");
        let value = redact_value_secret(json!({ "s3cr3t value": ["s3cr3t value"] }), &variants);
        assert!(!value.to_string().contains("s3cr3t"));
        assert!(contains_secret(b"xx s3cr3t value yy", &variants));
        assert!(!contains_secret(b"nothing here", &variants));
    }

    #[test]
    fn discovered_binding_string_shape() {
        let row = DiscoveredRow {
            id: Uuid::nil(),
            account_id: Uuid::nil(),
            service: "example".to_string(),
            account_name: "Test account".to_string(),
            paths: json!([{ "id": "p1", "kind": "http" }]),
            reconnect_required: false,
        };
        assert_eq!(
            discovered_binding_string(&row),
            "[\"00000000-0000-0000-0000-000000000000\",[{\"id\":\"p1\",\"kind\":\"http\"}]]"
        );
    }

    #[test]
    fn cli_argv_validation() {
        assert_eq!(
            parse_cli_argv(Some(&json!(["--flag", "x"]))).expect("argv"),
            vec!["--flag".to_string(), "x".to_string()]
        );
        assert!(parse_cli_argv(Some(&json!([]))).is_err());
        assert!(parse_cli_argv(Some(&json!(["a\0b"]))).is_err());
        assert!(parse_cli_argv(None).is_err());
        assert!(parse_cli_argv(Some(&json!("run"))).is_err());
    }

    #[test]
    fn connected_cli_environment_single_multi_and_missing() {
        let single = json!({ "env": ["TOKEN"] });
        let env = connected_cli_environment(&single, "abc").expect("single");
        assert_eq!(
            env,
            BTreeMap::from([("TOKEN".to_string(), "abc".to_string())])
        );

        let multi = json!({ "env": ["A", "B"] });
        let env = connected_cli_environment(&multi, "{\"A\":\"1\",\"B\":\"2\"}").expect("multi");
        assert_eq!(
            env,
            BTreeMap::from([
                ("A".to_string(), "1".to_string()),
                ("B".to_string(), "2".to_string()),
            ])
        );
        // A named env missing from the token record refuses.
        let missing = connected_cli_environment(&multi, "{\"A\":\"1\"}").expect_err("missing");
        assert_eq!(missing.status_code, 400);
        // No env names -> empty environment; malformed token -> 400.
        assert!(
            connected_cli_environment(&json!({ "env": [] }), "abc")
                .expect("empty")
                .is_empty()
        );
        assert!(connected_cli_environment(&multi, "not json").is_err());
    }

    #[test]
    fn connected_cli_from_path_parses_saved_shape() {
        let path = json!({
            "id": "path-1",
            "command": "gh",
            "source": { "npm": "@scope/gh" },
            "env": ["GH_TOKEN"],
        });
        let cli = connected_cli_from_path(&path).expect("cli");
        assert_eq!(cli.id, "path-1");
        assert_eq!(cli.command, "gh");
        assert_eq!(
            cli.source,
            nod_ports::CliSource::Npm {
                npm: "@scope/gh".into()
            }
        );
        assert!(connected_cli_from_path(&json!({ "id": "p" })).is_err());
    }

    type CapturedCli = (Vec<String>, BTreeMap<String, String>, Option<u64>);

    struct FakeCliSession {
        captured: Arc<std::sync::Mutex<Option<CapturedCli>>>,
        unavailable: bool,
    }

    #[async_trait::async_trait]
    impl nod_ports::WorkspaceSession for FakeCliSession {
        fn path(&self) -> &str {
            "/workspace/thread-1"
        }
        fn instructions(&self) -> &str {
            ""
        }
        fn available(&self) -> bool {
            true
        }
        async fn exec(
            &self,
            _script: &str,
            _options: &nod_ports::WorkspaceExecOptions,
            _signal: CancellationToken,
        ) -> nod_ports::WorkspaceResult<nod_ports::WorkspaceExecResult> {
            Err(nod_ports::WorkspaceError::unavailable("no exec in fake"))
        }
        async fn run_connected_cli(
            &self,
            _cli: &nod_ports::ConnectedCli,
            args: &[String],
            environment: &BTreeMap<String, String>,
            timeout_seconds: Option<u64>,
            _signal: CancellationToken,
        ) -> nod_ports::WorkspaceResult<nod_ports::ConnectedCliResult> {
            if self.unavailable {
                return Err(nod_ports::WorkspaceError::unavailable(
                    "connected CLIs are not available in this workspace",
                ));
            }
            *self.captured.lock().expect("capture") =
                Some((args.to_vec(), environment.clone(), timeout_seconds));
            Ok(nod_ports::ConnectedCliResult {
                exit_code: 7,
                output: "ran with SECRET and tok123".to_string(),
                stdout: Some("SECRET".to_string()),
                stderr: Some("err".to_string()),
            })
        }
    }

    struct FakeCliWorkspace {
        session: Arc<FakeCliSession>,
        opened: Arc<std::sync::Mutex<Option<(String, PathBuf)>>>,
    }

    #[async_trait::async_trait]
    impl nod_ports::Workspace for FakeCliWorkspace {
        fn connected_cli_available(&self) -> bool {
            true
        }
        fn available(&self) -> bool {
            true
        }
        async fn open(
            &self,
            thread_id: &str,
            workspace_path: &std::path::Path,
            _signal: CancellationToken,
        ) -> nod_ports::WorkspaceResult<Arc<dyn nod_ports::WorkspaceSession>> {
            *self.opened.lock().expect("opened") =
                Some((thread_id.to_string(), workspace_path.to_path_buf()));
            Ok(self.session.clone())
        }
        async fn read_artifact(
            &self,
            _thread_id: &str,
            _path: &str,
            _max_bytes: usize,
            _purpose: Option<nod_ports::ArtifactPurpose>,
            _signal: CancellationToken,
        ) -> nod_ports::WorkspaceResult<Vec<u8>> {
            Err(nod_ports::WorkspaceError::unavailable(
                "no artifacts in fake",
            ))
        }
        async fn write_artifact(
            &self,
            _thread_id: &str,
            _path: &str,
            _bytes: &[u8],
            _signal: CancellationToken,
        ) -> nod_ports::WorkspaceResult<()> {
            Err(nod_ports::WorkspaceError::unavailable(
                "no artifacts in fake",
            ))
        }
        async fn dispose(&self, _signal: CancellationToken) -> nod_ports::WorkspaceResult<()> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn connected_cli_dispatch_forwards_redacts_and_strips_streams() {
        let captured = Arc::new(std::sync::Mutex::new(None));
        let opened = Arc::new(std::sync::Mutex::new(None));
        let workspace = FakeCliWorkspace {
            session: Arc::new(FakeCliSession {
                captured: captured.clone(),
                unavailable: false,
            }),
            opened: opened.clone(),
        };
        let cli = nod_ports::ConnectedCli {
            id: "path-1".to_string(),
            command: "gh".to_string(),
            source: nod_ports::CliSource::Npm {
                npm: "@scope/gh".into(),
            },
        };
        let environment = BTreeMap::from([("GH_TOKEN".to_string(), "tok123".to_string())]);
        let mut variants = credential_variants("tok123");
        variants.extend(credential_variants("SECRET"));
        let value = run_connected_cli_dispatch(
            &workspace,
            std::path::Path::new("/data/workspaces"),
            "thread-1",
            &cli,
            &["repo".to_string(), "list".to_string()],
            &environment,
            Some(45),
            CancellationToken::new(),
            &variants,
        )
        .await
        .expect("dispatch");
        assert_eq!(value["exitCode"], json!(7));
        assert_eq!(value["output"], json!("ran with [redacted] and [redacted]"));
        assert!(value.get("stdout").is_none() && value.get("stderr").is_none());
        let (thread, path) = opened.lock().expect("opened").clone().expect("open");
        assert_eq!(thread, "thread-1");
        assert_eq!(path, PathBuf::from("/data/workspaces/thread-1"));
        let (argv, env, timeout) = captured.lock().expect("capture").clone().expect("run");
        assert_eq!(argv, vec!["repo".to_string(), "list".to_string()]);
        assert_eq!(env, environment);
        assert_eq!(timeout, Some(45));
    }

    #[tokio::test]
    async fn connected_cli_dispatch_unavailable_is_not_run_503() {
        let workspace = FakeCliWorkspace {
            session: Arc::new(FakeCliSession {
                captured: Arc::new(std::sync::Mutex::new(None)),
                unavailable: true,
            }),
            opened: Arc::new(std::sync::Mutex::new(None)),
        };
        let cli = nod_ports::ConnectedCli {
            id: "path-1".to_string(),
            command: "gh".to_string(),
            source: nod_ports::CliSource::Npm {
                npm: "@scope/gh".into(),
            },
        };
        let error = run_connected_cli_dispatch(
            &workspace,
            std::path::Path::new("/data/workspaces"),
            "thread-1",
            &cli,
            &["repo".to_string()],
            &BTreeMap::new(),
            None,
            CancellationToken::new(),
            &credential_variants("tok123"),
        )
        .await
        .expect_err("unavailable must fail");
        assert_eq!(error.status_code, 503);
        assert!(error.not_run, "unavailable CLI is notRun: {error:?}");
    }

    struct StubProvider;

    #[async_trait::async_trait]
    impl nod_ports::IntegrationProvider for StubProvider {
        fn id(&self) -> &str {
            "stub"
        }
        fn configured(&self) -> bool {
            false
        }
    }

    fn stub_integrations() -> Arc<Integrations> {
        let pool = sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgres://nod:invalid@127.0.0.1:1/nod")
            .expect("lazy pool");
        Arc::new(
            Integrations::new(
                pool,
                "owner-1".to_string(),
                Arc::new(StubProvider),
                "http://127.0.0.1:1".to_string(),
                false,
                crate::events::EventBus::new(),
                None,
                None,
                None,
            )
            .expect("integrations"),
        )
    }

    fn exec_context() -> crate::approvals::ExecContext {
        crate::approvals::ExecContext {
            thread_id: Uuid::nil(),
            turn_id: Uuid::nil(),
            source_message_id: None,
            details: None,
            expected_revision: None,
            basis: None,
            instruction_change: None,
            proactive: false,
        }
    }

    #[tokio::test]
    async fn webhook_insert_failure_is_retryable_and_duplicates_are_accepted() {
        let service = stub_integrations();
        let failed = webhook_insert_response(&service, Err(sqlx::Error::PoolClosed));
        assert_eq!(failed.status(), StatusCode::SERVICE_UNAVAILABLE);
        // ON CONFLICT DO NOTHING returns a successful zero-row result.
        let duplicate = webhook_insert_response(&service, Ok(Default::default()));
        assert_eq!(duplicate.status(), StatusCode::ACCEPTED);
    }

    #[tokio::test]
    async fn executor_fails_closed_without_services() {
        use crate::approvals::{ActionExecutor, ExecFailure};
        let executor = IntegrationsActionExecutor::new(stub_integrations());
        let local = executor
            .execute("LOCAL_FILES_READ", &json!({}), &exec_context())
            .await;
        assert!(matches!(local, Err(ExecFailure::NotRun(_))), "{local:?}");
        let mcp = executor
            .execute("mcp__ns__tool", &json!({}), &exec_context())
            .await;
        assert!(matches!(mcp, Err(ExecFailure::NotRun(_))), "{mcp:?}");
        let rejected = executor
            .execute("SEARCH_TOOLS", &json!({ "query": "  " }), &exec_context())
            .await
            .expect("rejected is a value");
        assert_eq!(rejected["code"], json!("invalid_search_arguments"));
    }

    #[tokio::test]
    async fn hosted_integrations_refuse_local_file_registration_and_dispatch() {
        let mut service = stub_integrations().clone_for_spawn();
        let local_files = Arc::new(crate::local_files::LocalFilesService::new(
            service.pool.clone(),
            service.owner_id.clone(),
            Arc::new(nod_providers::XdgTrash::new()),
        ));
        service = service.with_local_files(Some(local_files.clone()));
        assert!(service.local_files().is_none());

        let action = "LOCAL_FILES_LIST";
        let args = json!({ "path": "~/Documents" });
        let preparation = service.prepare(action, &args).await.unwrap_err();
        assert_eq!(preparation.status_code, 503);
        let execution = service
            .execute_approved(action, &args, None, None, None)
            .await
            .unwrap_err();
        assert_eq!(execution.status_code, 503);
        assert!(execution.not_run);

        service.desktop = true;
        let desktop = service.with_local_files(Some(local_files));
        assert!(desktop.local_files().is_some());
    }
}

#[cfg(test)]
mod slice6_loop_tests {
    use super::*;

    #[test]
    fn watch_backoff_seconds_doubles_to_cap() {
        assert_eq!(watch_backoff_seconds(0), 5);
        assert_eq!(watch_backoff_seconds(1), 10);
        assert_eq!(watch_backoff_seconds(2), 20);
        assert_eq!(watch_backoff_seconds(5), 160);
        assert_eq!(watch_backoff_seconds(9), 2560);
        assert_eq!(watch_backoff_seconds(10), 3600);
        assert_eq!(watch_backoff_seconds(99), 3600);
        assert_eq!(watch_backoff_seconds(-3), 5);
    }

    #[test]
    fn inbox_poll_delay_ms_cases() {
        assert_eq!(inbox_poll_delay_ms(false, Some(5_000)), None);
        assert_eq!(inbox_poll_delay_ms(true, Some(5_000)), Some(5_000));
        assert_eq!(inbox_poll_delay_ms(true, Some(999_999)), Some(300_000));
        assert_eq!(inbox_poll_delay_ms(true, None), Some(0));
        assert_eq!(inbox_poll_delay_ms(true, Some(0)), Some(0));
        assert_eq!(inbox_poll_delay_ms(true, Some(-5)), Some(0));
    }

    #[test]
    fn event_id_shapes_match_upstream() {
        assert_eq!(webhook_event_id("composio", "evt-1"), "composio:evt-1");
        assert_eq!(
            poll_event_id("composio", "acct-9", "msg-7"),
            "composio:gmail:acct-9:msg-7"
        );
        assert_eq!(
            inbox_expired_event_id("composio", Uuid::nil(), 3),
            "composio:inbox-expired:00000000-0000-0000-0000-000000000000:3"
        );
    }

    #[test]
    fn prune_due_hourly_and_failure_reschedule() {
        let now = 10_000_000_000i64;
        assert!(prune_due(None, now));
        assert!(!prune_due(Some(now), now + 3_599_999));
        assert!(prune_due(Some(now), now + 3_600_000));
        let after_failure = prune_last_after_failure(now);
        assert_eq!(after_failure, now - 3_540_000);
        assert!(!prune_due(Some(after_failure), now + 59_999));
        assert!(prune_due(Some(after_failure), now + 60_000));
    }

    #[test]
    fn inbox_failure_classification_and_retry() {
        let expired = InboxPollFailure::classify(&nod_ports::IntegrationError::InboxCursorExpired);
        assert!(expired.reconnect_required());
        assert_eq!(expired.retry_after_ms(), None);
        let budget = InboxPollFailure::classify(&nod_ports::IntegrationError::InboxTransient(
            nod_ports::IntegrationInboxTransientError::new(
                Some(429),
                Some("public_budget_exceeded"),
            ),
        ));
        assert!(!budget.reconnect_required());
        assert_eq!(budget.retry_after_ms(), Some(300_000));
        let generic = InboxPollFailure::classify(&nod_ports::IntegrationError::message("boom"));
        assert_eq!(generic, InboxPollFailure::Other);
        assert_eq!(generic.retry_after_ms(), None);
        assert_eq!(InboxPollFailure::Deadline.retry_after_ms(), Some(60_000));
        assert!(!InboxPollFailure::Deadline.reconnect_required());
    }

    #[test]
    fn valid_change_token_bounds() {
        assert!(!valid_change_token(""));
        assert!(valid_change_token("x"));
        assert!(valid_change_token(&"x".repeat(2048)));
        assert!(!valid_change_token(&"x".repeat(2049)));
    }

    #[test]
    fn change_token_or_initial_fallback() {
        assert_eq!(change_token_or_initial(Some("tok")), "tok");
        assert_eq!(change_token_or_initial(None), "initial");
    }

    #[test]
    fn discovered_status_derived_from_reconnect_required() {
        assert_eq!(discovered_status(true), "disconnected");
        assert!(discovered_can_reconnect(true));
        assert_eq!(discovered_status(false), "connected");
        assert!(!discovered_can_reconnect(false));
    }

    #[test]
    fn bundled_catalog_loads_vendored_apps() {
        let apps = bundled_apps();
        for slug in ["linear", "n8n", "notion", "qontext"] {
            let app = apps.get(slug).unwrap_or_else(|| panic!("{slug} vendored"));
            assert!(!app.description.is_empty(), "{slug}");
            assert!(!app.contract_source.is_empty(), "{slug}");
            assert_eq!(app.icon.map(|(mime, _)| mime), Some("image/svg+xml"));
        }
        let n8n = apps.get("n8n").expect("n8n");
        assert_eq!(n8n.instance_path.as_deref(), Some("/mcp-server/http"));
        let linear = apps.get("linear").expect("linear");
        assert_eq!(
            linear.endpoint.as_deref(),
            Some("https://mcp.linear.app/mcp")
        );
        assert_eq!(linear.scope.as_deref(), Some("read write"));
    }

    #[test]
    fn bundled_validation_rejects_tampered_manifests() {
        let manifest = |name: &str, version: &str| {
            json!({
                "name": name,
                "version": version,
                "description": "Test app",
                "extensions": { "io.n8n.nod": { "app": "./io.n8n.nod/app.json" } },
                "author": { "name": "n8n" },
            })
        };
        let app = json!({
            "displayName": "Test",
            "connection": { "type": "mcp", "server": "test", "authentication": ["oauth2"] },
        });
        let mcp_contract = json!({ "source": "https://example.com/docs", "tool": {} });
        let mcp = json!({
            "mcpServers": { "test": { "type": "streamable-http", "url": "https://example.com/mcp" } },
        });
        // Folder/name mismatch.
        let error = validate_bundled_app(
            "linear",
            &manifest("other", "1.0.0"),
            &app,
            &mcp_contract,
            Some(&mcp),
            None,
        )
        .expect_err("name mismatch");
        assert!(
            error.starts_with("App linear: name must match its folder"),
            "{error}"
        );
        // Bad semver.
        let error = validate_bundled_app(
            "linear",
            &manifest("linear", "1.0"),
            &app,
            &mcp_contract,
            Some(&mcp),
            None,
        )
        .expect_err("bad semver");
        assert!(error.contains("set a semantic version"), "{error}");
        // Fixture-type mismatch (http contract under mcp connection).
        let http_contract = json!({ "source": "https://example.com/docs", "request": {} });
        let error = validate_bundled_app(
            "linear",
            &manifest("linear", "1.0.0"),
            &app,
            &http_contract,
            Some(&mcp),
            None,
        )
        .expect_err("fixture mismatch");
        assert!(
            error.contains("read fixture must use the app connection type"),
            "{error}"
        );
        // Valid shape loads.
        let loaded = validate_bundled_app(
            "linear",
            &manifest("linear", "1.0.0"),
            &app,
            &mcp_contract,
            Some(&mcp),
            None,
        )
        .expect("valid");
        assert_eq!(loaded.endpoint.as_deref(), Some("https://example.com/mcp"));
    }

    #[test]
    fn activity_revision_deterministic_and_sensitive() {
        let base = activity_revision_hex("composio", None, "gmail", "acct-1");
        assert_eq!(base.len(), 64);
        assert_eq!(
            base,
            activity_revision_hex("composio", None, "gmail", "acct-1")
        );
        assert_ne!(
            base,
            activity_revision_hex("composio", None, "googlecalendar", "acct-1")
        );
        assert_ne!(
            base,
            activity_revision_hex("composio", Some("cfg"), "gmail", "acct-1")
        );
    }

    #[test]
    fn watch_state_hash_order_independent_and_sensitive() {
        let item = |id: &str, cursor: Option<&str>| WatchStateItem {
            connection_id: id.to_string(),
            watch_revision: 2,
            inbox_cursor: cursor.map(str::to_string),
            activity_token: Some("tok".to_string()),
            latest_event: None,
        };
        let forward = vec![item("b-id", None), item("a-id", Some("c1"))];
        let reversed: Vec<WatchStateItem> = forward.iter().rev().cloned().collect();
        assert_eq!(watch_state_hash(&forward), watch_state_hash(&reversed));
        assert_eq!(watch_state_hash(&forward).len(), 64);
        let changed = vec![item("b-id", None), item("a-id", Some("c2"))];
        assert_ne!(watch_state_hash(&forward), watch_state_hash(&changed));
    }

    fn healthy_facts() -> WatchFacts {
        WatchFacts {
            has_account: true,
            account_active: true,
            watch_requested: true,
            revoked: false,
            configuration_matches: true,
            inbox_polled_slug: true,
            inbox_failed: false,
            inbox_reconnect_required: false,
            has_activity_reader: false,
            activity_failed: false,
            triggers_enabled: false,
            has_trigger: false,
        }
    }

    #[test]
    fn change_signal_facts_truth_table() {
        assert!(change_signal_facts(&healthy_facts()));
        let mut facts = healthy_facts();
        facts.revoked = true;
        assert!(!change_signal_facts(&facts));
        facts = healthy_facts();
        facts.has_account = false;
        assert!(!change_signal_facts(&facts));
        facts = healthy_facts();
        facts.account_active = false;
        assert!(!change_signal_facts(&facts));
        facts = healthy_facts();
        facts.configuration_matches = false;
        assert!(!change_signal_facts(&facts));
        facts = healthy_facts();
        facts.inbox_failed = true;
        assert!(!change_signal_facts(&facts));
        facts.triggers_enabled = true;
        facts.has_trigger = true;
        assert!(change_signal_facts(&facts));
        facts = healthy_facts();
        facts.has_activity_reader = true;
        facts.activity_failed = true;
        assert!(change_signal_facts(&facts));
        facts.inbox_reconnect_required = true;
        facts.inbox_failed = true;
        assert!(!change_signal_facts(&facts));
    }

    #[test]
    fn inbox_event_summary_paused_is_generic() {
        let message = InboxPollMessage {
            id: "m1".to_string(),
            thread_id: "t1".to_string(),
            subject: "Hello".to_string(),
            sender: "a@example.com".to_string(),
            received_at: "2026-01-01T00:00:00Z".to_string(),
        };
        let paused = inbox_event_summary(Uuid::nil(), &message, true);
        assert!(paused.contains("read the source"), "{paused}");
        assert!(!paused.contains("Hello"), "{paused}");
        let live = inbox_event_summary(Uuid::nil(), &message, false);
        assert!(live.contains("a@example.com"), "{live}");
        assert!(live.contains("Hello"), "{live}");
        assert!(live.contains("2026-01-01T00:00:00Z"), "{live}");
    }

    #[test]
    fn loop_gate_enter_checks_shutdown_and_pause() {
        let shutdown = Arc::new(AtomicBool::new(false));
        let gate = LoopGate::new(shutdown.clone());
        assert!(gate.enter());
        gate.pause();
        assert!(!gate.enter());
        assert!(gate.is_paused());
        gate.resume();
        assert!(gate.enter());
        shutdown.store(true, Ordering::SeqCst);
        assert!(!gate.enter());
        assert!(gate.shutdown_requested());
    }
}

#[cfg(test)]
mod recovery_search_tests {
    use super::*;

    #[derive(Clone)]
    #[allow(dead_code)] // Inactive arms the scoped-recovery tests once the search guard is fixed
    enum InspectOutcomeKind {
        Active,
        Inactive,
        Fail(String),
    }

    struct RecoveryState {
        inspect: InspectOutcomeKind,
        inspect_calls: Vec<String>,
        session_accounts: Vec<BTreeMap<String, Vec<String>>>,
    }

    struct RecoveryProvider {
        state: Arc<std::sync::Mutex<RecoveryState>>,
    }

    struct RecoverySession;

    #[async_trait::async_trait]
    impl nod_ports::IntegrationSession for RecoverySession {
        fn id(&self) -> &str {
            "recovery-session"
        }
        async fn authorize(
            &self,
            _service: &str,
            _callback_url: &str,
        ) -> Result<nod_ports::IntegrationAuthorization, nod_ports::IntegrationError> {
            Err(nod_ports::IntegrationError::message("no authorize in fake"))
        }
        async fn search(
            &self,
            _query: &str,
        ) -> Result<nod_ports::IntegrationSearch, nod_ports::IntegrationError> {
            Ok(nod_ports::IntegrationSearch {
                tools: json!({ "GMAIL_SEND_EMAIL": { "description": "Send an email" } }),
                suggestions: Vec::new(),
            })
        }
        async fn offers(&self, _action: &str) -> Result<bool, nod_ports::IntegrationError> {
            Ok(true)
        }
        async fn execute(
            &self,
            _action: &str,
            _args: &serde_json::Map<String, Value>,
            _account_id: Option<&str>,
        ) -> Result<Value, nod_ports::IntegrationError> {
            Err(nod_ports::IntegrationError::message("no execute in fake"))
        }
        async fn upload(
            &self,
            _action: &str,
            _file: nod_ports::IntegrationFile,
            _account_id: Option<&str>,
        ) -> Result<Value, nod_ports::IntegrationError> {
            Err(nod_ports::IntegrationError::message("no upload in fake"))
        }
    }

    #[async_trait::async_trait]
    impl nod_ports::IntegrationProvider for RecoveryProvider {
        fn id(&self) -> &str {
            "recoveryfake"
        }
        fn configured(&self) -> bool {
            true
        }
        async fn list_services(
            &self,
        ) -> Result<Vec<IntegrationServiceInfo>, nod_ports::IntegrationError> {
            Ok(Vec::new())
        }
        async fn inspect_account(
            &self,
            id: &str,
            _owner_id: &str,
            _verify_owner: bool,
        ) -> Result<nod_ports::InspectOutcome, nod_ports::IntegrationError> {
            let kind = {
                let mut state = self.state.lock().expect("state");
                state.inspect_calls.push(id.to_string());
                state.inspect.clone()
            };
            match kind {
                InspectOutcomeKind::Fail(message) => {
                    Err(nod_ports::IntegrationError::message(message))
                }
                InspectOutcomeKind::Active => Ok(nod_ports::InspectOutcome {
                    active: true,
                    service: "gmail".to_string(),
                    account_name: Some("Recovered User".to_string()),
                    account_email: Some("recovered@example.com".to_string()),
                    auth_config_id: None,
                }),
                InspectOutcomeKind::Inactive => Ok(nod_ports::InspectOutcome {
                    active: false,
                    service: "gmail".to_string(),
                    account_name: None,
                    account_email: None,
                    auth_config_id: None,
                }),
            }
        }
        async fn create_session(
            &self,
            _owner_id: &str,
            accounts: &BTreeMap<String, Vec<String>>,
        ) -> Result<Arc<dyn nod_ports::IntegrationSession>, nod_ports::IntegrationError> {
            self.state
                .lock()
                .expect("state")
                .session_accounts
                .push(accounts.clone());
            Ok(Arc::new(RecoverySession))
        }
    }

    async fn recovery_service(
        inspect: InspectOutcomeKind,
    ) -> (PgPool, String, Arc<RecoveryProvider>, Arc<Integrations>) {
        let url = std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL is set");
        let pool = PgPool::connect(&url).await.expect("pool");
        let owner = format!("recovery-search-{}", Uuid::new_v4());
        crate::db::initialize_database(&pool, &owner)
            .await
            .expect("schema");
        let provider = Arc::new(RecoveryProvider {
            state: Arc::new(std::sync::Mutex::new(RecoveryState {
                inspect,
                inspect_calls: Vec::new(),
                session_accounts: Vec::new(),
            })),
        });
        let service = Arc::new(
            Integrations::new(
                pool.clone(),
                owner.clone(),
                provider.clone(),
                "http://127.0.0.1:1".to_string(),
                false,
                EventBus::new(),
                None,
                None,
                None,
            )
            .expect("integrations"),
        );
        (pool, owner, provider, service)
    }

    async fn insert_inactive(
        pool: &PgPool,
        owner: &str,
        checked_seconds_ago: i64,
    ) -> (Uuid, String) {
        let id = Uuid::new_v4();
        let account_id = format!("acct-{id}");
        let checked_at =
            time::OffsetDateTime::now_utc() - time::Duration::seconds(checked_seconds_ago);
        sqlx::query(
            "INSERT INTO app_connections \
             (id, owner_id, slug, account_id, provider_id, account_active, account_checked_at, revoked) \
             VALUES ($1, $2, 'gmail', $3, 'recoveryfake', false, $4, false)",
        )
        .bind(id)
        .bind(owner)
        .bind(&account_id)
        .bind(checked_at)
        .execute(pool)
        .await
        .expect("insert inactive row");
        (id, account_id)
    }

    async fn cleanup(pool: &PgPool, owner: &str) {
        let _ = sqlx::query("DELETE FROM app_connections WHERE owner_id = $1")
            .bind(owner)
            .execute(pool)
            .await;
    }

    fn inspect_calls(provider: &RecoveryProvider) -> Vec<String> {
        provider.state.lock().expect("state").inspect_calls.clone()
    }

    fn session_had_account(provider: &RecoveryProvider, account_id: &str) -> bool {
        provider
            .state
            .lock()
            .expect("state")
            .session_accounts
            .iter()
            .any(|accounts| {
                accounts
                    .get("gmail")
                    .is_some_and(|ids| ids.iter().any(|id| id == account_id))
            })
    }

    #[tokio::test]
    #[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
    async fn refresh_task_force_bypasses_freshness_window() {
        let (pool, owner, provider, service) = recovery_service(InspectOutcomeKind::Active).await;
        let (_id, account_id) = insert_inactive(&pool, &owner, 0).await;
        let provider_dyn: Arc<dyn nod_ports::IntegrationProvider> = provider.clone();
        let rows = service.connection_rows().await.expect("rows");
        let skipped = refresh_accounts_task(
            &pool,
            &provider_dyn,
            &owner,
            &service.events,
            rows.clone(),
            false,
            "read",
        )
        .await;
        assert!(skipped.is_empty(), "fresh row must be skipped: {skipped:?}");
        assert!(
            inspect_calls(&provider).is_empty(),
            "non-force refresh must not inspect a fresh row"
        );
        let rows = service.connection_rows().await.expect("rows");
        assert!(
            !rows[0].account_active,
            "row stays inactive without refresh"
        );
        let forced = refresh_accounts_task(
            &pool,
            &provider_dyn,
            &owner,
            &service.events,
            rows,
            true,
            "read",
        )
        .await;
        assert!(forced.is_empty(), "forced refresh errors: {forced:?}");
        assert_eq!(inspect_calls(&provider), vec![account_id.clone()]);
        let rows = service.connection_rows().await.expect("rows");
        assert!(rows[0].account_active, "forced refresh reactivates the row");
        cleanup(&pool, &owner).await;
    }

    #[tokio::test]
    #[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
    async fn refresh_task_surfaces_inspect_error_and_bumps_checked_at() {
        let (pool, owner, provider, service) =
            recovery_service(InspectOutcomeKind::Fail("inspect exploded".to_string())).await;
        let (id, account_id) = insert_inactive(&pool, &owner, 120).await;
        let before = time::OffsetDateTime::now_utc();
        let provider_dyn: Arc<dyn nod_ports::IntegrationProvider> = provider.clone();
        let rows = service.connection_rows().await.expect("rows");
        let errors = refresh_accounts_task(
            &pool,
            &provider_dyn,
            &owner,
            &service.events,
            rows,
            false,
            "read",
        )
        .await;
        assert_eq!(inspect_calls(&provider), vec![account_id]);
        let error = errors.get(&id).expect("per-connection refresh error");
        assert_eq!(error.status_code, 502, "{error:?}");
        assert!(error.message.contains("inspect exploded"), "{error:?}");
        let rows = service.connection_rows().await.expect("rows");
        assert!(!rows[0].account_active, "failed refresh stays inactive");
        let checked_at = rows[0].account_checked_at.expect("checked_at bumped");
        assert!(
            checked_at > before - time::Duration::seconds(5),
            "failure path bumps account_checked_at: {checked_at} <= {before}"
        );
        cleanup(&pool, &owner).await;
    }

    #[tokio::test]
    #[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
    async fn unscoped_search_refreshes_stale_inactive_before_search() {
        let (pool, owner, provider, service) = recovery_service(InspectOutcomeKind::Active).await;
        let (_id, account_id) = insert_inactive(&pool, &owner, 120).await;
        let value = service
            .search_tools(&json!({ "query": "gmail send" }), None, "read")
            .await
            .expect("unscoped search succeeds");
        assert!(
            value["tools"].get("GMAIL_SEND_EMAIL").is_some(),
            "tools: {value}"
        );
        assert_eq!(inspect_calls(&provider), vec![account_id.clone()]);
        assert!(
            session_had_account(&provider, &account_id),
            "stale-inactive account is refreshed before the managed search"
        );
        let rows = service.connection_rows().await.expect("rows");
        assert!(rows[0].account_active, "refresh reactivates the row in DB");
        cleanup(&pool, &owner).await;
    }

    #[tokio::test]
    #[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
    async fn unscoped_search_skips_fresh_inactive_refresh() {
        let (pool, owner, provider, service) = recovery_service(InspectOutcomeKind::Active).await;
        let (_id, account_id) = insert_inactive(&pool, &owner, 0).await;
        let _ = service
            .search_tools(&json!({ "query": "gmail send" }), None, "read")
            .await
            .expect("unscoped search itself succeeds");
        assert!(
            inspect_calls(&provider).is_empty(),
            "fresh inactive row must not be refreshed on the unscoped path"
        );
        assert!(
            !session_had_account(&provider, &account_id),
            "unrefreshed inactive account stays out of the managed search"
        );
        let rows = service.connection_rows().await.expect("rows");
        assert!(!rows[0].account_active, "row remains inactive in DB");
        cleanup(&pool, &owner).await;
    }
}

#[cfg(test)]
mod integrations_backoff_tests {
    use super::*;

    // 2024-01-01T00:00:00.000Z in unix ms.
    const BACKOFF_UNTIL_MS: i64 = 1_704_067_200_000;

    fn backoff_wait(status: u16, code: Option<&str>) -> nod_ports::IntegrationBackoff {
        nod_ports::IntegrationBackoff {
            until: BACKOFF_UNTIL_MS,
            status,
            code: code.map(str::to_string),
        }
    }

    struct BackoffStubProvider {
        backoff: Option<nod_ports::IntegrationBackoff>,
    }

    #[async_trait::async_trait]
    impl nod_ports::IntegrationProvider for BackoffStubProvider {
        fn id(&self) -> &str {
            "stub-backoff"
        }
        fn configured(&self) -> bool {
            true
        }
        fn connection_backoff(&self) -> Option<nod_ports::IntegrationBackoff> {
            self.backoff.clone()
        }
    }

    struct DefaultBackoffProvider;

    #[async_trait::async_trait]
    impl nod_ports::IntegrationProvider for DefaultBackoffProvider {
        fn id(&self) -> &str {
            "stub-default"
        }
        fn configured(&self) -> bool {
            true
        }
        // `connection_backoff` intentionally not overridden.
    }

    fn integrations_with_backoff(backoff: Option<nod_ports::IntegrationBackoff>) -> Integrations {
        let pool = sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgres://nod:invalid@127.0.0.1:1/nod")
            .expect("lazy pool");
        Integrations::new(
            pool,
            "owner-1".to_string(),
            Arc::new(BackoffStubProvider { backoff }),
            "http://127.0.0.1:1".to_string(),
            false,
            crate::events::EventBus::new(),
            None,
            None,
            None,
        )
        .expect("integrations")
    }

    #[tokio::test]
    async fn preflight_passes_workspace_browser_vault_and_bug_report_actions() {
        use crate::approvals::ApprovalPreflight as _;
        let integrations = Arc::new(integrations_with_backoff(None));
        let preflight = IntegrationsPreflight::new(integrations);
        let pool = sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgres://nod:invalid@127.0.0.1:1/nod")
            .expect("lazy pool");
        let args = serde_json::json!({"command": "printf ok > note.md"});
        preflight
            .preflight(
                &pool,
                "owner-1",
                "fetch_content",
                &serde_json::json!({"url": "https://example.com/article"}),
                None,
            )
            .await
            .expect("site reads use the dedicated replay executor");
        for action in PREFLIGHT_PASS_THROUGH {
            assert_eq!(
                preflight
                    .preflight(&pool, "owner-1", action, &args, None)
                    .await,
                Ok(()),
                "{action} must pass preflight like upstream"
            );
        }
        // Other NOD_ actions still fail closed until their review
        // validators exist, and another owner is still refused.
        assert!(
            preflight
                .preflight(&pool, "owner-1", "NOD_schedule_create", &args, None)
                .await
                .is_err()
        );
        assert_eq!(
            preflight
                .preflight(&pool, "owner-2", "NOD_workspace_command", &args, None)
                .await,
            Err("This account is unavailable.".to_string())
        );
    }

    #[test]
    fn backoff_refusal_429_without_code_backoff() {
        let wait = backoff_wait(429, None);
        let error = backoff_refusal(&wait, "action");
        assert_eq!(error.status_code, 429);
        assert_eq!(error.code, None);
        assert!(error.not_run, "backoff refusal is notRun: {error:?}");
        assert!(
            !error.internal,
            "backoff refusal is not internal: {error:?}"
        );
        assert_eq!(
            error.message,
            "The connection service is rate limiting this install (HTTP 429), so Nod is not calling it until 2024-01-01T00:00:00.000Z. Nod did not send this action. It can run after that time."
        );
    }

    #[test]
    fn backoff_refusal_503_with_code_background_backoff() {
        let wait = backoff_wait(503, Some("public_budget_exceeded"));
        let error = backoff_refusal(&wait, "background");
        assert_eq!(error.status_code, 503);
        assert_eq!(error.code.as_deref(), Some("public_budget_exceeded"));
        assert!(error.not_run, "backoff refusal is notRun: {error:?}");
        assert!(
            !error.internal,
            "backoff refusal is not internal: {error:?}"
        );
        assert_eq!(
            error.message,
            "The connection service is unavailable (public_budget_exceeded, HTTP 503), so Nod is not calling it until 2024-01-01T00:00:00.000Z. Nod did not read this source. Do not retry this source now; it is checked again after that time."
        );
    }

    #[test]
    fn backoff_refusal_verb_reason_and_tail_variants_backoff() {
        // Non-429 without a code: unavailable verb, bare HTTP reason,
        // epoch formatting, and the non-background (action) tail for
        // any work other than exactly "background".
        let mut epoch_wait = backoff_wait(500, None);
        epoch_wait.until = 0;
        let error = backoff_refusal(&epoch_wait, "search");
        assert_eq!(error.status_code, 500);
        assert_eq!(error.code, None);
        assert!(error.not_run);
        assert_eq!(
            error.message,
            "The connection service is unavailable (HTTP 500), so Nod is not calling it until 1970-01-01T00:00:00.000Z. Nod did not send this action. It can run after that time."
        );

        // 429 with a code keeps the rate-limit verb and prefixes the
        // code to the reason.
        let coded_wait = backoff_wait(429, Some("provider_rate_limited"));
        let coded = backoff_refusal(&coded_wait, "action");
        assert_eq!(coded.status_code, 429);
        assert_eq!(coded.code.as_deref(), Some("provider_rate_limited"));
        assert_eq!(
            coded.message,
            "The connection service is rate limiting this install (provider_rate_limited, HTTP 429), so Nod is not calling it until 2024-01-01T00:00:00.000Z. Nod did not send this action. It can run after that time."
        );

        // The refusal builder itself has no read exemption: "read"
        // still gets the action tail. Exempting reads is the gate's
        // job (`service_wait`), not this formatter's.
        let read_error = backoff_refusal(&coded_wait, "read");
        assert!(
            read_error
                .message
                .ends_with("Nod did not send this action. It can run after that time."),
            "{read_error:?}"
        );
    }

    #[test]
    fn provider_default_connection_backoff_is_none_backoff() {
        assert_eq!(DefaultBackoffProvider.connection_backoff(), None);
        assert_eq!(
            BackoffStubProvider { backoff: None }.connection_backoff(),
            None
        );
        assert_eq!(
            BackoffStubProvider {
                backoff: Some(backoff_wait(503, Some("service_unavailable"))),
            }
            .connection_backoff(),
            Some(backoff_wait(503, Some("service_unavailable")))
        );
    }

    #[tokio::test]
    async fn service_wait_without_backoff_allows_all_backoff() {
        let service = integrations_with_backoff(None);
        for (work, action) in [
            ("action", Some("GMAIL_SEND_EMAIL")),
            ("background", None),
            ("read", None),
            ("search", Some("SEARCH_TOOLS")),
        ] {
            assert!(
                service.service_wait(work, action).is_ok(),
                "no backoff must allow {work:?} {action:?}"
            );
        }
    }

    #[tokio::test]
    async fn service_wait_read_work_is_exempt_backoff() {
        let service = integrations_with_backoff(Some(backoff_wait(429, None)));
        assert!(service.service_wait("read", None).is_ok());
        // The read exemption precedes the action check, so it holds
        // even alongside a non-exempt action name.
        assert!(
            service
                .service_wait("read", Some("GMAIL_SEND_EMAIL"))
                .is_ok()
        );
    }

    #[tokio::test]
    async fn service_wait_connected_actions_are_exempt_backoff() {
        let service = integrations_with_backoff(Some(backoff_wait(503, None)));
        for action in ["CONNECTED_HTTP", "CONNECTED_MCP_CALL", "CONNECTED_CLI"] {
            assert!(
                service.service_wait("action", Some(action)).is_ok(),
                "{action} must be exempt"
            );
            // The connected exemption also wins over background work.
            assert!(
                service.service_wait("background", Some(action)).is_ok(),
                "background {action} must be exempt"
            );
        }
    }

    #[tokio::test]
    async fn service_wait_refuses_non_exempt_work_backoff() {
        let wait = backoff_wait(503, Some("service_unavailable"));
        let service = integrations_with_backoff(Some(wait.clone()));

        let expected = backoff_refusal(&wait, "action");
        let error = service
            .service_wait("action", Some("GMAIL_SEND_EMAIL"))
            .expect_err("non-exempt action must be refused under backoff");
        assert_eq!(error.status_code, expected.status_code);
        assert_eq!(error.message, expected.message);
        assert_eq!(error.code, expected.code);
        assert_eq!(error.not_run, expected.not_run);
        assert!(error.not_run);

        // Background work without an exempt action gets the
        // background tail.
        let background = service
            .service_wait("background", None)
            .expect_err("background must be refused under backoff");
        assert_eq!(background.status_code, 503);
        assert_eq!(background.code.as_deref(), Some("service_unavailable"));
        assert!(background.message.contains("Nod did not read this source."));
        assert!(!background.message.contains("Nod did not send this action."));

        // Near-miss action names are not exempt: the match is exact
        // and case-sensitive.
        for action in ["CONNECTED_HTTP_EXTRA", "connected_http", "CONNECTED_HTTP "] {
            let refused = service.service_wait("action", Some(action));
            assert!(refused.is_err(), "{action:?} must not be exempt");
        }
    }
}
