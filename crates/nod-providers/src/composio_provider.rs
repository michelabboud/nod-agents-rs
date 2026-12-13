//! Composio integration provider (port of upstream
//! `src/providers/composio/integrations.ts`): service catalog
//! cache, tool-router sessions (search hydration, execute
//! failure classification, upload), account identity lookup,
//! reconnect/inspect/delete, and the Gmail inbox history poll.
//!
//! Divergences from upstream, all forced by the port surface:
//! - The `@composio/client` SDK is replaced by the raw signed
//!   proxy transport ([`ComposioApi`]); wire paths are inferred
//!   from SDK resource names (see `composio.rs` module docs).
//!   Search/execute responses are parsed tolerantly for both
//!   camelCase (SDK-normalized) and snake_case field names.
//! - `AbortSignal` parameters do not exist in the ports; the
//!   10s/15s/25s operation deadlines upstream are kept as
//!   `tokio` timeouts where upstream created them.
//! - Errors that upstream attaches a bare `status` property to
//!   (`Error & {status}`) lose that property; the ports'
//!   typed errors carry status where it matters.
//! - Zod parse failures surface as plain messages instead of
//!   `ZodError` payloads.
//! - Catalog name sorting uses code-unit order instead of
//!   `localeCompare`.
//! - Lazy download closures become `$nodDownload` markers
//!   (see `composio_files.rs`).

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Duration;

use nod_ports::{
    ConnectionPhase, ConnectionReason, IntegrationAuthorization, IntegrationBackoff,
    IntegrationCatalogAccessDenied, IntegrationCatalogFailure, IntegrationConnectionError,
    IntegrationError, IntegrationFile, IntegrationInboxPoll, IntegrationInboxTransientError,
    IntegrationPermissionError, IntegrationServiceInfo, ReconnectAuthorization, builtin_service,
    connection_reason,
};
use serde::Serialize;
use serde_json::{Map, Value, json};
use tokio::sync::OnceCell;

use crate::composio::{
    ComposioApi, ComposioHttpTransport, ComposioProxy, ComposioTransportError, blocked_request,
    now_ms, read_inbox_snippets, read_inbox_threads, read_sent_emails, transport_to_integration,
};
use crate::composio_activity::{CalendarActivityReader, GmailActivityReader};
use crate::telegram::shorten;

pub const MANAGED_TOOLKITS: [&str; 7] = [
    "gmail",
    "googlecalendar",
    "googledrive",
    "googlesheets",
    "googledocs",
    "slack",
    "outlook",
];

const CATALOG_TTL_MS: i64 = 15 * 60_000;
const CATALOG_RETRY_MS: i64 = 30_000;
const IDENTITY_TTL_MS: i64 = 15 * 60_000;
const IDENTITY_FAILURE_TTL_MS: i64 = 60_000;
const POLL_DEADLINE: Duration = Duration::from_secs(25);

pub(crate) fn utf16_len(text: &str) -> usize {
    text.chars().map(char::len_utf16).sum()
}

/// JS `String.slice(0, limit)` by UTF-16 code units; a cut
/// that would split a surrogate pair stops at the char
/// boundary instead (Rust strings cannot hold lone
/// surrogates).
pub(crate) fn utf16_slice(text: &str, limit: usize) -> String {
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

fn schema_toolkit(value: &str) -> Option<String> {
    let lowered = value.to_lowercase();
    let mut chars = lowered.chars();
    match chars.next() {
        Some(first) if first.is_ascii_lowercase() => {}
        _ => return None,
    }
    if lowered.len() > 80
        || !lowered
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
    {
        return None;
    }
    Some(lowered)
}

fn valid_tool_slug(value: &str) -> bool {
    if value.is_empty() || utf16_len(value) > 200 {
        return false;
    }
    let bytes = value.as_bytes();
    if !bytes[0].is_ascii_uppercase() {
        return false;
    }
    let Some(separator) = bytes.iter().position(|b| *b == b'_') else {
        return false;
    };
    separator >= 1
        && separator + 1 < bytes.len()
        && bytes
            .iter()
            .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || *b == b'_')
}

fn valid_short_id(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 200
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

fn valid_bounded_id(value: &str) -> bool {
    !value.is_empty() && utf16_len(value) <= 200
}

fn valid_digits(value: &str, max: usize) -> bool {
    !value.is_empty() && value.len() <= max && value.bytes().all(|b| b.is_ascii_digit())
}

/// Approximate `\p{Cc}` + `\p{Cf}` membership (common ranges).
fn has_control_or_format(text: &str) -> bool {
    text.chars().any(|ch| {
        ch.is_control()
            || matches!(ch,
                '\u{00ad}' | '\u{061c}' | '\u{180e}' | '\u{200b}'..='\u{200f}'
                | '\u{202a}'..='\u{202e}' | '\u{2060}'..='\u{2064}'
                | '\u{2066}'..='\u{206f}' | '\u{feff}' | '\u{fff9}'..='\u{fffb}'
                | '\u{110bd}' | '\u{13430}'..='\u{13438}' | '\u{1bca0}'..='\u{1bca3}'
                | '\u{1d173}'..='\u{1d182}' | '\u{e0001}' | '\u{e0020}'..='\u{e007f}')
    })
}

/// `accountDisplayName` (integrations.ts): trimmed, bounded,
/// no control/format chars, never a redaction placeholder.
fn valid_display_name(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || utf16_len(trimmed) > 200 || has_control_or_format(trimmed) {
        return None;
    }
    let lowered = trimmed.to_lowercase();
    if matches!(
        lowered.as_str(),
        "redacted" | "[redacted" | "redacted]" | "[redacted]" | "<redacted>"
    ) || (trimmed.len() >= 3 && trimmed.bytes().all(|b| b == b'*'))
    {
        return None;
    }
    Some(trimmed.to_string())
}

fn valid_category_name(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || utf16_len(trimmed) > 80 || has_control_or_format(trimmed) {
        return None;
    }
    Some(trimmed.to_string())
}

fn valid_catalog_logo(value: &str) -> bool {
    if utf16_len(value) > 2048 {
        return false;
    }
    let Some(rest) = value
        .strip_prefix("https://")
        .or_else(|| value.strip_prefix("HTTPS://"))
    else {
        return false;
    };
    fn strip_ci<'a>(text: &'a str, prefix: &str) -> Option<&'a str> {
        if text.len() >= prefix.len() && text[..prefix.len()].eq_ignore_ascii_case(prefix) {
            Some(&text[prefix.len()..])
        } else {
            None
        }
    }
    if let Some(tail) = strip_ci(rest, "logos.composio.dev/api/") {
        return !tail.is_empty()
            && tail
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-');
    }
    let Some(tail) = strip_ci(rest, "assets.composio.dev/logos/") else {
        return false;
    };
    let Some((name, extension)) = tail.rsplit_once('.') else {
        return false;
    };
    if !matches!(
        extension.to_ascii_lowercase().as_str(),
        "svg" | "png" | "webp" | "jpg" | "jpeg" | "ico"
    ) {
        return false;
    }
    let mut chars = name.chars();
    matches!(chars.next(), Some(first) if first.is_ascii_alphanumeric())
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-'))
}

// ---- Transport error classification (proxyRequestFailure) -------------------

struct ProxyFailure {
    reason: ConnectionReason,
    status: Option<u16>,
    code: Option<String>,
}

fn proxy_failure(error: &ComposioTransportError) -> Option<ProxyFailure> {
    match error {
        ComposioTransportError::Api { status, .. } => {
            let reason = connection_reason(Some(i64::from(*status)), false, false)?;
            Some(ProxyFailure {
                reason,
                status: Some(*status),
                code: error.code().map(str::to_string),
            })
        }
        ComposioTransportError::Timeout(_) => Some(ProxyFailure {
            reason: ConnectionReason::Timeout,
            status: None,
            code: None,
        }),
        ComposioTransportError::Unavailable(_) => Some(ProxyFailure {
            reason: ConnectionReason::Unavailable,
            status: None,
            code: None,
        }),
    }
}

fn phase_name(phase: ConnectionPhase) -> &'static str {
    match phase {
        ConnectionPhase::Session => "session",
        ConnectionPhase::Link => "link",
    }
}

fn connection_failure(phase: ConnectionPhase, error: ComposioTransportError) -> IntegrationError {
    if let ComposioTransportError::Api {
        status, headers, ..
    } = &error
        && let Some(blocked) =
            blocked_request(&format!("app {}", phase_name(phase)), *status, headers)
    {
        return IntegrationError::message(blocked.message);
    }
    if let Some(failure) = proxy_failure(&error) {
        return IntegrationConnectionError::new(
            failure.reason,
            phase,
            failure.status,
            failure.code.as_deref(),
        )
        .into();
    }
    IntegrationError::message(error.to_string())
}

fn connection_refusal(error: &ComposioTransportError) -> Option<IntegrationError> {
    let failure = proxy_failure(error)?;
    let code = failure.code?;
    (failure.status == Some(429) || failure.status == Some(503)).then(|| {
        IntegrationConnectionError::new(
            failure.reason,
            ConnectionPhase::Session,
            failure.status,
            Some(&code),
        )
        .into()
    })
}

// ---- Provider core ------------------------------------------------------------

#[derive(Debug, Clone)]
enum CatalogSharedError {
    Catalog(IntegrationCatalogFailure),
    AccessDenied(IntegrationCatalogAccessDenied),
    Message(String),
}

impl From<CatalogSharedError> for IntegrationError {
    fn from(error: CatalogSharedError) -> Self {
        match error {
            CatalogSharedError::Catalog(error) => error.into(),
            CatalogSharedError::AccessDenied(error) => error.into(),
            CatalogSharedError::Message(message) => IntegrationError::message(message),
        }
    }
}

#[derive(Debug, Clone)]
struct AccountIdentity {
    expires_at_ms: i64,
    account_name: Option<String>,
    account_email: Option<String>,
}

type CatalogCell = Arc<OnceCell<Result<Vec<IntegrationServiceInfo>, CatalogSharedError>>>;
type PendingIdentityCell = Arc<OnceCell<AccountIdentity>>;

pub(crate) struct ProviderCore {
    proxy: Arc<ComposioProxy>,
    api: Arc<dyn ComposioApi>,
    catalog_cache: std::sync::Mutex<Option<(Vec<IntegrationServiceInfo>, i64)>>,
    catalog_cell: std::sync::Mutex<Option<CatalogCell>>,
    catalog_retry_after_ms: AtomicI64,
    identities: std::sync::Mutex<HashMap<(String, String), AccountIdentity>>,
    pending_identities: std::sync::Mutex<HashMap<(String, String), PendingIdentityCell>>,
    inbox_retry_delay: Option<Arc<dyn Fn(i32) -> i64 + Send + Sync>>,
}

fn builtin_services() -> Vec<IntegrationServiceInfo> {
    MANAGED_TOOLKITS
        .iter()
        .map(|slug| {
            let builtin = builtin_service(slug);
            IntegrationServiceInfo {
                slug: (*slug).to_string(),
                name: builtin.map_or_else(|| (*slug).to_string(), |b| b.name.to_string()),
                description: builtin.map_or_else(String::new, |b| b.description.to_string()),
                logo_url: None,
                categories: None,
            }
        })
        .collect()
}

impl ProviderCore {
    fn user_id(&self, owner_id: &str) -> Result<String, IntegrationError> {
        if owner_id != self.proxy.owner_id() {
            return Err(IntegrationError::message(
                "This connected account owner is unavailable.",
            ));
        }
        self.proxy.user_id().map_err(IntegrationError::message)
    }

    fn catalog_cell_get(&self) -> CatalogCell {
        let mut guard = self.catalog_cell.lock().expect("catalog cell lock");
        guard
            .get_or_insert_with(|| Arc::new(OnceCell::new()))
            .clone()
    }

    fn service_name(&self, slug: &str) -> Option<String> {
        let cache = self.catalog_cache.lock().expect("catalog lock");
        if let Some((services, _)) = cache.as_ref()
            && let Some(service) = services.iter().find(|service| service.slug == slug)
        {
            return Some(service.name.clone());
        }
        builtin_service(slug).map(|builtin| builtin.name.to_string())
    }

    async fn list_services(&self) -> Result<Vec<IntegrationServiceInfo>, IntegrationError> {
        {
            let cache = self.catalog_cache.lock().expect("catalog lock");
            if let Some((services, expires_at)) = cache.as_ref()
                && *expires_at > now_ms()
            {
                return Ok(services.clone());
            }
        }
        let cell = self.catalog_cell_get();
        let result = cell
            .get_or_init(|| async { self.fetch_catalog().await })
            .await;
        match result {
            Ok(services) => Ok(services.clone()),
            Err(shared) => {
                let mut guard = self.catalog_cell.lock().expect("catalog cell lock");
                if guard
                    .as_ref()
                    .is_some_and(|current| Arc::ptr_eq(current, &cell))
                {
                    *guard = None;
                }
                Err(shared.clone().into())
            }
        }
    }

    async fn fetch_catalog(&self) -> Result<Vec<IntegrationServiceInfo>, CatalogSharedError> {
        match self.fetch_catalog_inner().await {
            Ok(services) => {
                let mut cache = self.catalog_cache.lock().expect("catalog lock");
                *cache = Some((services.clone(), now_ms() + CATALOG_TTL_MS));
                self.catalog_retry_after_ms.store(0, Ordering::Relaxed);
                Ok(services)
            }
            Err(error) => {
                self.catalog_retry_after_ms
                    .store(now_ms() + CATALOG_RETRY_MS, Ordering::Relaxed);
                Err(map_catalog_error(error))
            }
        }
    }

    async fn fetch_catalog_inner(&self) -> Result<Vec<IntegrationServiceInfo>, CatalogFetchError> {
        let mut services: HashMap<String, IntegrationServiceInfo> = builtin_services()
            .into_iter()
            .map(|service| (service.slug.clone(), service))
            .collect();
        let mut cursors: HashSet<String> = HashSet::new();
        let mut cursor: Option<String> = None;
        loop {
            let page_value = self
                .api
                .toolkits_list(cursor.as_deref())
                .await
                .map_err(CatalogFetchError::Transport)?;
            let (items, next_cursor) =
                parse_catalog_page(&page_value).ok_or(CatalogFetchError::Invalid)?;
            for entry in items {
                let Some(item) = parse_catalog_item(entry) else {
                    continue;
                };
                if item.slug == "notion_mcp" || item.no_auth {
                    continue;
                }
                if let Some(schemes) = &item.auth_schemes
                    && !schemes.is_empty()
                    && schemes.iter().all(|s| s.to_uppercase() == "NO_AUTH")
                {
                    continue;
                }
                let managed = item.managed_schemes.as_ref();
                let managed_ok = managed.is_some_and(|schemes| !schemes.is_empty());
                let dcr_ok = item
                    .auth_schemes
                    .as_ref()
                    .is_some_and(|schemes| schemes.iter().any(|s| s.to_uppercase() == "DCR_OAUTH"));
                if !managed_ok && !dcr_ok && !services.contains_key(&item.slug) {
                    continue;
                }
                let logo_url = item
                    .logo
                    .as_ref()
                    .and_then(Value::as_str)
                    .filter(|logo| valid_catalog_logo(logo))
                    .map(str::to_string);
                let categories = item_categories(item.categories.as_ref());
                services.insert(
                    item.slug.clone(),
                    IntegrationServiceInfo {
                        slug: item.slug,
                        name: item.name,
                        description: item
                            .description
                            .map(|text| utf16_slice(&text, 1000))
                            .unwrap_or_default(),
                        logo_url,
                        categories: (!categories.is_empty()).then_some(categories),
                    },
                );
            }
            cursor = next_cursor;
            if let Some(next) = &cursor {
                if cursors.contains(next) || cursors.len() >= 10 {
                    return Err(CatalogFetchError::Invalid);
                }
                cursors.insert(next.clone());
            } else {
                break;
            }
        }
        let mut result: Vec<IntegrationServiceInfo> = services.into_values().collect();
        result.sort_by(|left, right| left.name.cmp(&right.name));
        Ok(result)
    }

    async fn session_services(&self) -> Vec<String> {
        let mut services = builtin_services();
        if now_ms() < self.catalog_retry_after_ms.load(Ordering::Relaxed) {
            return services.into_iter().map(|service| service.slug).collect();
        }
        if let Ok(listed) = self.list_services().await {
            services = listed;
        }
        services.into_iter().map(|service| service.slug).collect()
    }
}

enum CatalogFetchError {
    Transport(ComposioTransportError),
    Invalid,
}

fn map_catalog_error(error: CatalogFetchError) -> CatalogSharedError {
    let CatalogFetchError::Transport(transport) = error else {
        return CatalogSharedError::Message(
            "The app catalog could not be loaded. Try again later.".to_string(),
        );
    };
    let Some(failure) = proxy_failure(&transport) else {
        return CatalogSharedError::Message(
            "The app catalog could not be loaded. Try again later.".to_string(),
        );
    };
    if failure.reason == ConnectionReason::Permission {
        let code = failure
            .code
            .as_deref()
            .filter(|code| nod_ports::CATALOG_ACCESS_CODES.contains(code));
        return CatalogSharedError::AccessDenied(IntegrationCatalogAccessDenied::new(code));
    }
    let code = failure
        .code
        .as_deref()
        .filter(|code| nod_ports::INTEGRATION_CATALOG_PROXY_ERROR_CODES.contains(code));
    CatalogSharedError::Catalog(IntegrationCatalogFailure::new(
        failure.reason,
        failure.status,
        code,
    ))
}

struct CatalogItem {
    slug: String,
    name: String,
    no_auth: bool,
    description: Option<String>,
    logo: Option<Value>,
    categories: Option<Value>,
    auth_schemes: Option<Vec<String>>,
    managed_schemes: Option<Vec<String>>,
}

fn parse_catalog_page(value: &Value) -> Option<(Vec<&Value>, Option<String>)> {
    let object = value.as_object()?;
    let items = object.get("items")?.as_array()?;
    if items.len() > 1000 {
        return None;
    }
    let next_cursor = match object.get("next_cursor") {
        None | Some(Value::Null) => None,
        Some(Value::String(text)) if utf16_len(text) <= 2048 => Some(text.clone()),
        Some(_) => return None,
    };
    Some((items.iter().collect(), next_cursor))
}

fn parse_scheme_list(value: Option<&Value>) -> Option<Option<Vec<String>>> {
    match value {
        None => Some(None),
        Some(Value::Array(items)) => {
            if items.len() > 30 {
                return None;
            }
            let mut schemes = Vec::new();
            for item in items {
                let text = item.as_str()?;
                if utf16_len(text) > 100 {
                    return None;
                }
                schemes.push(text.to_string());
            }
            Some(Some(schemes))
        }
        Some(_) => None,
    }
}

fn parse_catalog_item(value: &Value) -> Option<CatalogItem> {
    let object = value.as_object()?;
    let slug = object.get("slug")?.as_str().and_then(schema_toolkit)?;
    let name_raw = object.get("name")?.as_str()?;
    let name = name_raw.trim();
    if name.is_empty() || utf16_len(name) > 200 {
        return None;
    }
    let no_auth = match object.get("no_auth") {
        None => false,
        Some(Value::Bool(flag)) => *flag,
        Some(_) => return None,
    };
    // `meta` is catch({}): any invalid shape degrades to empty.
    let meta = object.get("meta").and_then(Value::as_object);
    let description = meta
        .and_then(|meta| meta.get("description"))
        .and_then(Value::as_str)
        .filter(|text| utf16_len(text) <= 10_000)
        .map(str::to_string);
    let logo = meta.and_then(|meta| meta.get("logo")).cloned();
    let categories = meta.and_then(|meta| meta.get("categories")).cloned();
    Some(CatalogItem {
        slug,
        name: name.to_string(),
        no_auth,
        description,
        logo,
        categories,
        auth_schemes: parse_scheme_list(object.get("auth_schemes"))?,
        managed_schemes: parse_scheme_list(object.get("composio_managed_auth_schemes"))?,
    })
}

fn item_categories(raw: Option<&Value>) -> Vec<String> {
    let Some(Value::Array(items)) = raw else {
        return Vec::new();
    };
    let mut out: Vec<String> = Vec::new();
    for entry in items.iter().take(32) {
        let Some(text) = entry.as_str() else {
            continue;
        };
        if let Some(name) = valid_category_name(text)
            && !out.contains(&name)
        {
            out.push(name);
        }
    }
    out.truncate(12);
    out
}

// ---- Account ownership + identity ---------------------------------------------

struct OwnedAccount {
    toolkit_slug: String,
    auth_config_id: String,
    auth_disabled: bool,
}

fn parse_account_routing(value: &Value) -> Option<(String, String, OwnedAccount)> {
    let object = value.as_object()?;
    let id = object.get("id")?.as_str()?;
    if !valid_bounded_id(id) {
        return None;
    }
    let user_id = object.get("user_id")?.as_str()?;
    if !valid_bounded_id(user_id) {
        return None;
    }
    let toolkit_slug = object
        .get("toolkit")?
        .as_object()?
        .get("slug")?
        .as_str()
        .and_then(schema_toolkit)?;
    let auth_config = object.get("auth_config")?.as_object()?;
    let auth_config_id = auth_config.get("id")?.as_str()?;
    if !valid_short_id(auth_config_id) {
        return None;
    }
    let auth_disabled = auth_config.get("is_disabled")?.as_bool()?;
    Some((
        id.to_string(),
        user_id.to_string(),
        OwnedAccount {
            toolkit_slug,
            auth_config_id: auth_config_id.to_string(),
            auth_disabled,
        },
    ))
}

#[derive(Debug, Clone)]
struct IdentityFields {
    account_name: Option<String>,
    account_email: Option<String>,
}

fn identity_fields(value: &Value, service: Option<&str>) -> Option<IdentityFields> {
    let mut data: Map<String, Value> = value.as_object()?.clone();
    fn refused(data: &Map<String, Value>) -> bool {
        data.get("error").is_some_and(|error| !error.is_null())
            || data.get("successful") == Some(&Value::Bool(false))
    }
    for _ in 0..4 {
        if refused(&data) {
            return None;
        }
        if service == Some("slack")
            && (data.get("user").is_some_and(Value::is_string)
                || data.get("team").is_some_and(Value::is_string))
        {
            let name = ["user", "team"]
                .iter()
                .filter_map(|key| data.get(*key).and_then(Value::as_str))
                .filter(|text| !text.trim().is_empty())
                .collect::<Vec<_>>()
                .join(" · ");
            let mut slack = Map::new();
            slack.insert("name".to_string(), Value::String(name));
            data = slack;
            break;
        }
        if let Some(user) = data.get("user").and_then(Value::as_object) {
            data = user.clone();
            break;
        }
        match data.get("data") {
            Some(Value::Object(inner)) => data = inner.clone(),
            _ => break,
        }
    }
    if refused(&data) {
        return None;
    }
    let email_keys: [&str; 3] = if service == Some("outlook") {
        ["mail", "userPrincipalName", ""]
    } else {
        ["email", "emailAddress", "id"]
    };
    let email = email_keys
        .iter()
        .filter(|key| !key.is_empty())
        .filter_map(|key| data.get(*key).filter(|value| !value.is_null()))
        .next()
        .and_then(Value::as_str)
        .filter(|text| utf16_len(text) <= 320 && crate::composio::valid_email(text))
        .map(str::to_string);
    let name = ["name", "displayName", "display_name"]
        .iter()
        .filter_map(|key| data.get(*key).filter(|value| !value.is_null()))
        .next()
        .and_then(Value::as_str)
        .and_then(valid_display_name);
    if email.is_none() && name.is_none() {
        return None;
    }
    Some(IdentityFields {
        account_name: name,
        account_email: email,
    })
}

fn identity_tool(service: &str) -> Option<(&'static str, Value)> {
    match service {
        "gmail" => Some(("GMAIL_GET_PROFILE", json!({ "user_id": "me" }))),
        "slack" => Some(("SLACK_WHO_AM_I", json!({}))),
        "sentry" => Some(("SENTRY_VALIDATE_CREDENTIAL", json!({}))),
        "googlecalendar" => Some(("GOOGLECALENDAR_GET_CURRENT_USER", json!({}))),
        "googledrive" => Some((
            "GOOGLEDRIVE_GET_ABOUT",
            json!({ "fields": "user(displayName,emailAddress)" }),
        )),
        _ => None,
    }
}

fn identity_endpoints(service: &str) -> Vec<&'static str> {
    let mut endpoints: Vec<&'static str> = Vec::new();
    if matches!(
        service,
        "gmail" | "googlecalendar" | "googledrive" | "googledocs" | "googlesheets"
    ) {
        endpoints.push("https://www.googleapis.com/oauth2/v2/userinfo");
    }
    match service {
        "gmail" => endpoints.push("https://gmail.googleapis.com/gmail/v1/users/me/profile"),
        "googlecalendar" => {
            endpoints.push("https://www.googleapis.com/calendar/v3/calendars/primary")
        }
        "googledrive" | "googledocs" | "googlesheets" => endpoints.push(
            "https://www.googleapis.com/drive/v3/about?fields=user(displayName,emailAddress)",
        ),
        "outlook" => endpoints
            .push("https://graph.microsoft.com/v1.0/me?$select=displayName,mail,userPrincipalName"),
        _ => {}
    }
    endpoints
}

fn session_id_of(value: &Value) -> Option<String> {
    value
        .get("sessionId")
        .or_else(|| value.get("session_id"))
        .and_then(Value::as_str)
        .filter(|text| !text.is_empty())
        .map(str::to_string)
}

impl ProviderCore {
    async fn owned_account(
        &self,
        id: &str,
        owner_id: &str,
    ) -> Result<OwnedAccount, IntegrationError> {
        let expected_user_id = self.user_id(owner_id)?;
        let raw = self
            .api
            .connected_account_retrieve(id)
            .await
            .map_err(transport_to_integration)?;
        let Some((account_id, account_user_id, owned)) = parse_account_routing(&raw) else {
            return Err(IntegrationError::message(
                "This connected account is unavailable.",
            ));
        };
        if account_id != id || account_user_id != expected_user_id {
            return Err(IntegrationError::message(
                "This connected account is unavailable.",
            ));
        }
        Ok(owned)
    }

    async fn identity(&self, id: &str, service: &str, owner_id: &str) -> AccountIdentity {
        let key = (owner_id.to_string(), id.to_string());
        {
            let identities = self.identities.lock().expect("identities lock");
            if let Some(saved) = identities.get(&key)
                && saved.expires_at_ms > now_ms()
            {
                return saved.clone();
            }
        }
        let cell = {
            let mut pending = self.pending_identities.lock().expect("pending lock");
            pending
                .entry(key.clone())
                .or_insert_with(|| Arc::new(OnceCell::new()))
                .clone()
        };
        let result = cell
            .get_or_init(|| async { self.fetch_identity(id, service, owner_id).await })
            .await
            .clone();
        self.identities
            .lock()
            .expect("identities lock")
            .insert(key.clone(), result.clone());
        {
            let mut pending = self.pending_identities.lock().expect("pending lock");
            if pending
                .get(&key)
                .is_some_and(|current| Arc::ptr_eq(current, &cell))
            {
                pending.remove(&key);
            }
        }
        result
    }

    async fn fetch_identity(&self, id: &str, service: &str, owner_id: &str) -> AccountIdentity {
        let fallback = || AccountIdentity {
            expires_at_ms: now_ms() + IDENTITY_FAILURE_TTL_MS,
            account_name: None,
            account_email: None,
        };
        if owner_id == self.proxy.owner_id()
            && let Some((action, args)) = identity_tool(service)
            && let Ok(user_id) = self.proxy.user_id()
        {
            let body = json!({
                "toolkits": [service],
                "tools": { service: [action] },
                "connectedAccounts": { service: id },
                "multiAccount": {
                    "enable": true,
                    "maxAccountsPerToolkit": 2,
                    "requireExplicitSelection": true,
                },
                "manageConnections": false,
                "sandbox": { "enable": false },
            });
            if let Ok(created) = self.api.session_create(&user_id, body).await
                && let Some(session_id) = session_id_of(&created)
            {
                let executed = self
                    .api
                    .session_execute(&session_id, action, args, Some(id))
                    .await;
                let fields = executed
                    .ok()
                    .as_ref()
                    .and_then(|response| identity_fields(response, Some(service)));
                let _ = self.api.session_delete(&session_id).await;
                if let Some(fields) = fields {
                    return AccountIdentity {
                        expires_at_ms: now_ms() + IDENTITY_TTL_MS,
                        account_name: fields.account_name,
                        account_email: fields.account_email,
                    };
                }
            }
        }
        for endpoint in identity_endpoints(service) {
            if let Ok(response) = self.api.proxy_execute(id, endpoint, "GET", &[]).await
                && response.status == 200
                && let Some(fields) = identity_fields(&response.data, Some(service))
            {
                return AccountIdentity {
                    expires_at_ms: now_ms() + IDENTITY_TTL_MS,
                    account_name: fields.account_name,
                    account_email: fields.account_email,
                };
            }
        }
        fallback()
    }
}

// ---- Sessions -----------------------------------------------------------------

struct ComposioSession {
    core: Arc<ProviderCore>,
    session_id: String,
    enabled: Vec<String>,
    enabled_by_length: Vec<String>,
}

struct ToolSchemaData {
    tool_slug: String,
    toolkit: String,
    description: Option<String>,
    input_schema: Map<String, Value>,
    output_schema: Option<Map<String, Value>>,
}

fn parse_tool_schema_entry(value: &Value) -> Option<ToolSchemaData> {
    let object = value.as_object()?;
    let tool_slug = object.get("tool_slug")?.as_str()?;
    if !valid_tool_slug(tool_slug) {
        return None;
    }
    let toolkit = object.get("toolkit")?.as_str().and_then(schema_toolkit)?;
    if object.contains_key("schemaRef") {
        return None;
    }
    match object.get("hasFullSchema") {
        None => {}
        Some(Value::Bool(true)) => {}
        Some(_) => return None,
    }
    let description = match object.get("description") {
        None => None,
        Some(Value::String(text)) => Some(text.clone()),
        Some(_) => return None,
    };
    let input_schema = object.get("input_schema")?.as_object()?.clone();
    let output_schema = match object.get("output_schema") {
        None => None,
        Some(Value::Object(inner)) => Some(inner.clone()),
        Some(_) => return None,
    };
    Some(ToolSchemaData {
        tool_slug: tool_slug.to_string(),
        toolkit,
        description,
        input_schema,
        output_schema,
    })
}

fn parse_tool_schemas_result(
    object: &Map<String, Value>,
) -> Option<std::collections::BTreeMap<String, ToolSchemaData>> {
    if object.get("success") != Some(&Value::Bool(true)) {
        return None;
    }
    if object
        .get("successful")
        .is_some_and(|value| value != &Value::Bool(true))
    {
        return None;
    }
    if object.get("error").is_some_and(|value| !value.is_null()) {
        return None;
    }
    if let Some(not_found) = object.get("not_found")
        && !not_found.as_array().is_some_and(|items| items.is_empty())
    {
        return None;
    }
    let schemas = object.get("tool_schemas")?.as_object()?;
    let mut out = std::collections::BTreeMap::new();
    for (slug, raw) in schemas {
        if !valid_tool_slug(slug) {
            return None;
        }
        out.insert(slug.clone(), parse_tool_schema_entry(raw)?);
    }
    Some(out)
}

/// `toolSchemasResponse` (integrations.ts): strict envelope
/// with a nested-data variant.
fn parse_tool_schemas_response(
    value: &Value,
) -> Option<std::collections::BTreeMap<String, ToolSchemaData>> {
    let object = value.as_object()?;
    match object.get("error") {
        Some(Value::Null) => {}
        _ => return None,
    }
    if object
        .get("successful")
        .is_some_and(|successful| successful != &Value::Bool(true))
    {
        return None;
    }
    let data = object.get("data")?.as_object()?;
    if data.get("success") == Some(&Value::Bool(true)) {
        return parse_tool_schemas_result(data);
    }
    if data.get("successful") != Some(&Value::Bool(true)) {
        return None;
    }
    if data.get("error").is_some_and(|error| !error.is_null()) {
        return None;
    }
    let inner = data.get("data")?.as_object()?;
    parse_tool_schemas_result(inner)
}

/// JS `query.toLowerCase().split(/[\s,]+/)` tokenization,
/// including empty edge tokens.
fn js_split_words(query: &str) -> Vec<String> {
    let lowered = query.to_lowercase();
    let mut parts: Vec<String> = Vec::new();
    let mut current = String::new();
    let mut in_delimiter = false;
    for ch in lowered.chars() {
        if ch.is_whitespace() || ch == ',' {
            if !in_delimiter {
                parts.push(std::mem::take(&mut current));
                in_delimiter = true;
            }
        } else {
            in_delimiter = false;
            current.push(ch);
        }
    }
    parts.push(current);
    parts
}

struct SearchEntry {
    slug: String,
    raw: Map<String, Value>,
    toolkit: String,
    has_full_schema: Option<bool>,
    schema_ref: Option<Value>,
    input_ok: bool,
}

impl ComposioSession {
    fn action_toolkit(&self, action: &str) -> Result<String, IntegrationError> {
        if !valid_tool_slug(action) {
            return Err(IntegrationError::message("Invalid action name."));
        }
        for slug in &self.enabled_by_length {
            if action.starts_with(&format!("{}_", slug.to_ascii_uppercase())) {
                return Ok(slug.clone());
            }
        }
        Err(IntegrationError::message(
            "This action is outside the connected apps.",
        ))
    }

    fn search_failure(&self, detail: &str) -> IntegrationError {
        IntegrationError::message(format!(
            "The app tool schemas could not be loaded: {detail}"
        ))
    }

    fn search_error(&self, error: ComposioTransportError) -> IntegrationError {
        if let Some(refusal) = connection_refusal(&error) {
            return refusal;
        }
        self.search_failure(&error.to_string())
    }

    async fn search(&self, query: &str) -> Result<nod_ports::IntegrationSearch, IntegrationError> {
        let fail = |detail: &str| self.search_failure(detail);
        let body = json!({ "query": query, "toolkits": self.enabled });
        let result = self
            .core
            .api
            .session_search(&self.session_id, body)
            .await
            .map_err(|error| self.search_error(error))?;
        let Some(result_obj) = result.as_object() else {
            return Err(fail("invalid response"));
        };
        if result_obj.get("success") != Some(&Value::Bool(true))
            || result_obj
                .get("error")
                .is_some_and(|error| !error.is_null())
        {
            return Err(fail("tool search failed"));
        }
        let Some(schemas_obj) = result_obj
            .get("toolSchemas")
            .or_else(|| result_obj.get("tool_schemas"))
            .and_then(Value::as_object)
        else {
            return Err(fail("invalid response"));
        };
        let mut entries: Vec<SearchEntry> = Vec::new();
        for (slug, raw_value) in schemas_obj {
            let Some(raw) = raw_value.as_object() else {
                return Err(fail("invalid tool schemas"));
            };
            if !valid_tool_slug(slug) {
                return Err(fail("invalid tool schemas"));
            }
            let Some(toolkit) = raw
                .get("toolkit")
                .and_then(Value::as_str)
                .and_then(schema_toolkit)
            else {
                return Err(fail("invalid tool schemas"));
            };
            let advertised_slug = raw
                .get("toolSlug")
                .or_else(|| raw.get("tool_slug"))
                .and_then(Value::as_str);
            if advertised_slug != Some(slug.as_str())
                || !self.enabled.contains(&toolkit)
                || self.action_toolkit(slug).is_err()
                || self.action_toolkit(slug).ok().as_deref() != Some(toolkit.as_str())
            {
                return Err(fail("invalid tool schemas"));
            }
            entries.push(SearchEntry {
                slug: slug.clone(),
                raw: raw.clone(),
                toolkit,
                has_full_schema: raw
                    .get("hasFullSchema")
                    .or_else(|| raw.get("has_full_schema"))
                    .and_then(Value::as_bool),
                schema_ref: raw
                    .get("schemaRef")
                    .or_else(|| raw.get("schema_ref"))
                    .cloned(),
                input_ok: raw
                    .get("inputSchema")
                    .or_else(|| raw.get("input_schema"))
                    .is_some_and(Value::is_object),
            });
        }
        let advertised: HashSet<&str> = entries.iter().map(|entry| entry.slug.as_str()).collect();
        let missing: Vec<usize> = entries
            .iter()
            .enumerate()
            .filter(|(_, entry)| entry.has_full_schema == Some(false) || !entry.input_ok)
            .map(|(index, _)| index)
            .collect();
        for &index in &missing {
            let entry = &entries[index];
            let Some(reference) = entry.schema_ref.as_ref().and_then(Value::as_object) else {
                return Err(fail("invalid tool schemas"));
            };
            if reference.get("tool").and_then(Value::as_str) != Some("COMPOSIO_GET_TOOL_SCHEMAS") {
                return Err(fail("invalid tool schemas"));
            }
            let Some(args) = reference.get("args").and_then(Value::as_object) else {
                return Err(fail("invalid tool schemas"));
            };
            let Some(slug_values) = args
                .get("toolSlugs")
                .or_else(|| args.get("tool_slugs"))
                .and_then(Value::as_array)
            else {
                return Err(fail("invalid tool schemas"));
            };
            let slugs: Vec<&str> = slug_values.iter().filter_map(Value::as_str).collect();
            let unique: HashSet<&str> = slugs.iter().copied().collect();
            if slugs.len() != slug_values.len()
                || !slugs.contains(&entry.slug.as_str())
                || slugs.len() > 20
                || unique.len() != slugs.len()
                || slugs.iter().any(|slug| !advertised.contains(slug))
            {
                return Err(fail("invalid tool schemas"));
            }
        }
        let mut tools: Map<String, Value> = Map::new();
        for entry in &entries {
            let mut tool = entry.raw.clone();
            tool.remove("schemaRef");
            tool.remove("schema_ref");
            normalize_schema_keys(&mut tool, "input_schema", "inputSchema");
            normalize_schema_keys(&mut tool, "output_schema", "outputSchema");
            normalize_schema_keys(&mut tool, "has_full_schema", "hasFullSchema");
            normalize_schema_keys(&mut tool, "tool_slug", "toolSlug");
            tool.insert("toolkit".to_string(), Value::String(entry.toolkit.clone()));
            tools.insert(entry.slug.clone(), Value::Object(tool));
        }
        let requested: HashSet<String> = js_split_words(query).into_iter().collect();
        let exact: Vec<usize> = entries
            .iter()
            .enumerate()
            .filter(|(_, entry)| requested.contains(&entry.slug.to_lowercase()))
            .map(|(index, _)| index)
            .collect();
        let exact_match = exact.len() == requested.len();
        let visible: Vec<usize> = if exact_match {
            exact
        } else {
            (0..entries.len()).collect()
        };
        let full: Vec<usize> = if !exact_match && visible.len() > 6 {
            visible[..3].to_vec()
        } else {
            visible.clone()
        };
        let full_names: HashSet<&str> = full
            .iter()
            .map(|&index| entries[index].slug.as_str())
            .collect();
        let managed_only = !self.enabled.is_empty()
            && self
                .enabled
                .iter()
                .all(|slug| MANAGED_TOOLKITS.contains(&slug.as_str()));
        let hydrate: Vec<usize> = if managed_only {
            missing
                .iter()
                .copied()
                .filter(|&index| full_names.contains(entries[index].slug.as_str()))
                .collect()
        } else {
            missing.clone()
        };
        for chunk in hydrate.chunks(20) {
            let slugs: Vec<String> = chunk
                .iter()
                .map(|&index| entries[index].slug.clone())
                .collect();
            let args = json!({ "tool_slugs": slugs, "include": ["input_schema"] });
            let operation = self.core.api.session_execute_meta(
                &self.session_id,
                "COMPOSIO_GET_TOOL_SCHEMAS",
                args,
            );
            let response = match tokio::time::timeout(Duration::from_secs(15), operation).await {
                Ok(Ok(value)) => value,
                Ok(Err(error)) => return Err(self.search_error(error)),
                Err(_) => return Err(fail("tool schema request timed out")),
            };
            let Some(schemas) = parse_tool_schemas_response(&response) else {
                return Err(fail("invalid tool schemas"));
            };
            if schemas.len() != chunk.len() {
                return Err(fail("invalid tool schemas"));
            }
            for &index in chunk {
                let entry = &entries[index];
                let Some(schema) = schemas.get(&entry.slug) else {
                    return Err(fail("invalid tool schemas"));
                };
                if schema.tool_slug != entry.slug || schema.toolkit != entry.toolkit {
                    return Err(fail("invalid tool schemas"));
                }
                let Some(tool) = tools.get_mut(&entry.slug).and_then(Value::as_object_mut) else {
                    return Err(fail("invalid tool schemas"));
                };
                if let Some(description) = &schema.description {
                    tool.insert(
                        "description".to_string(),
                        Value::String(description.clone()),
                    );
                }
                tool.insert(
                    "inputSchema".to_string(),
                    Value::Object(schema.input_schema.clone()),
                );
                if let Some(output) = &schema.output_schema {
                    tool.insert("outputSchema".to_string(), Value::Object(output.clone()));
                }
                tool.insert("hasFullSchema".to_string(), Value::Bool(true));
            }
        }
        let Some(results) = result_obj.get("results").and_then(Value::as_array) else {
            return Err(fail("invalid response"));
        };
        let mut suggestions = Vec::new();
        for item in results {
            let Some(item_obj) = item.as_object() else {
                return Err(fail("invalid response"));
            };
            let use_case = item_obj
                .get("useCase")
                .or_else(|| item_obj.get("use_case"))
                .and_then(Value::as_str)
                .ok_or_else(|| fail("invalid response"))?;
            let slugs_value = item_obj
                .get("primaryToolSlugs")
                .or_else(|| item_obj.get("primary_tool_slugs"))
                .and_then(Value::as_array)
                .ok_or_else(|| fail("invalid response"))?;
            let mut tool_slugs = Vec::new();
            for slug in slugs_value {
                let Some(text) = slug.as_str() else {
                    return Err(fail("invalid response"));
                };
                tool_slugs.push(text.to_string());
            }
            suggestions.push(nod_ports::SearchSuggestion {
                use_case: use_case.to_string(),
                primary_tool_slugs: tool_slugs,
            });
        }
        Ok(nod_ports::IntegrationSearch {
            tools: Value::Object(tools),
            suggestions,
        })
    }

    async fn offers(&self, action: &str) -> Result<bool, IntegrationError> {
        self.action_toolkit(action)?;
        let args = json!({ "tool_slugs": [action], "include": ["input_schema"] });
        let response = match self
            .core
            .api
            .session_execute_meta(&self.session_id, "COMPOSIO_GET_TOOL_SCHEMAS", args)
            .await
        {
            Ok(value) => value,
            Err(ComposioTransportError::Api {
                status: 404, body, ..
            }) if raw_error_code(&body).as_deref() == Some("not_found")
                || body
                    .get("error")
                    .and_then(Value::as_str)
                    .is_some_and(|code| code == "not_found") =>
            {
                return Ok(false);
            }
            Err(error) => return Err(transport_to_integration(error)),
        };
        let mut not_found: Vec<String> = Vec::new();
        if let Some(data) = response.get("data") {
            collect_not_found(data, &mut not_found);
            if let Some(inner) = data.get("data") {
                collect_not_found(inner, &mut not_found);
            }
        }
        Ok(!not_found.iter().any(|slug| slug == action))
    }

    async fn execute(
        &self,
        action: &str,
        args: &Map<String, Value>,
        account_id: Option<&str>,
    ) -> Result<Value, IntegrationError> {
        let toolkit = self.action_toolkit(action)?;
        let result = self
            .core
            .api
            .session_execute(
                &self.session_id,
                action,
                Value::Object(args.clone()),
                account_id,
            )
            .await
            .map_err(|error| self.execute_error(action, error))?;
        if provider_result_failed(&result, &toolkit) {
            return Err(provider_failure(action, &result));
        }
        Ok(crate::composio_files::rewrite_downloads(&result))
    }

    fn execute_error(&self, action: &str, error: ComposioTransportError) -> IntegrationError {
        if let ComposioTransportError::Api {
            status: 403,
            headers,
            ..
        } = &error
            && let Some(blocked) = blocked_request("app request", 403, headers)
        {
            return IntegrationError::message(blocked.message);
        }
        if let ComposioTransportError::Api { status: 404, .. } = &error {
            return IntegrationError::message(format!(
                "The connection service answered {action} with HTTP 404. \
                 If this action name did not come from SEARCH_TOOLS, \
                 find the exact name there before calling it again."
            ));
        }
        if let Some(refusal) = connection_refusal(&error) {
            return refusal;
        }
        transport_to_integration(error)
    }
}

fn normalize_schema_keys(tool: &mut Map<String, Value>, snake: &str, camel: &str) {
    if let Some(value) = tool.remove(snake)
        && !tool.contains_key(camel)
    {
        tool.insert(camel.to_string(), value);
    }
}

fn raw_error_code(body: &Value) -> Option<String> {
    body.get("error")
        .and_then(|error| error.get("error"))
        .and_then(Value::as_str)
        .map(str::to_string)
}

fn collect_not_found(data: &Value, out: &mut Vec<String>) {
    if let Some(items) = data.get("not_found").and_then(Value::as_array) {
        for item in items {
            if let Some(text) = item.as_str() {
                out.push(text.to_string());
            }
        }
    }
}

fn provider_result_failed(result: &Value, toolkit: &str) -> bool {
    if result.get("error").is_some_and(|error| !error.is_null()) {
        return true;
    }
    // `resultType` is synthesized by the upstream SDK; when
    // the raw transport omits it, its absence alone is not a
    // failure (documented inference divergence).
    if let Some(result_type) = result.get("resultType").and_then(Value::as_str)
        && result_type != "completed"
    {
        return true;
    }
    if let Some(data) = result.get("data").and_then(Value::as_object) {
        if data.get("successful") == Some(&Value::Bool(false)) {
            return true;
        }
        if (toolkit == "slack" || toolkit == "slackbot")
            && data.get("ok") == Some(&Value::Bool(false))
        {
            return true;
        }
    }
    false
}

fn missing_scope(detail: &str) -> bool {
    let lowered = detail.to_lowercase();
    for needle in [
        "missing_scope",
        "insufficient_scope",
        "access_token_scope_insufficient",
    ] {
        let mut start = 0usize;
        while let Some(found) = lowered[start..].find(needle) {
            let at = start + found;
            let before_ok = at == 0
                || !lowered[..at]
                    .chars()
                    .next_back()
                    .is_some_and(|ch| ch.is_ascii_alphanumeric() || ch == '_');
            let after_at = at + needle.len();
            let after_ok = after_at >= lowered.len()
                || !lowered[after_at..]
                    .chars()
                    .next()
                    .is_some_and(|ch| ch.is_ascii_alphanumeric() || ch == '_');
            if before_ok && after_ok {
                return true;
            }
            start = at + 1;
        }
    }
    lowered.contains("insufficient scopes")
        || lowered.contains("insufficient authentication scopes")
}

/// `providerFailure` (integrations.ts): flattens the SDK
/// result envelope into the user-facing error message.
fn provider_failure(action: &str, result: &Value) -> IntegrationError {
    let empty = Map::new();
    let data = result
        .get("data")
        .and_then(Value::as_object)
        .unwrap_or(&empty);
    let mut parts: Vec<String> = Vec::new();
    for candidate in [result.get("error"), data.get("error"), data.get("message")] {
        let Some(value) = candidate.filter(|value| !value.is_null()) else {
            continue;
        };
        let text = match value {
            Value::String(text) => text.clone(),
            other => other.to_string(),
        };
        if !text.is_empty() && !parts.contains(&text) {
            parts.push(text);
        }
    }
    let detail = parts.join("; ");
    let mut texts: Vec<String> = Vec::new();
    for field in ["needed", "provided"] {
        let value = data
            .get(field)
            .filter(|value| !value.is_null())
            .or_else(|| result.get(field));
        if let Some(Value::String(text)) = value
            && !text.is_empty()
        {
            texts.push(format!("{field}: {}", shorten(text, 1000)));
        }
    }
    texts.push(if detail.is_empty() {
        result.to_string()
    } else {
        detail.clone()
    });
    let log = result
        .get("logId")
        .and_then(Value::as_str)
        .map(|log_id| format!(" (Composio log {log_id})"))
        .unwrap_or_default();
    let message = format!(
        "Composio could not complete {action}: {}{log}",
        utf16_slice(&texts.join("; "), 4000)
    );
    if missing_scope(&detail) {
        IntegrationPermissionError(message).into()
    } else {
        IntegrationError::message(message)
    }
}

// ---- Gmail inbox poll -------------------------------------------------------------

#[derive(Debug, Clone, Serialize, serde::Deserialize)]
struct PollState {
    #[serde(rename = "accountId")]
    account_id: String,
    #[serde(rename = "historyId")]
    history_id: String,
    #[serde(rename = "pageToken", default, skip_serializing_if = "Option::is_none")]
    page_token: Option<String>,
    #[serde(default)]
    pending: Vec<String>,
    #[serde(
        rename = "finalHistoryId",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    final_history_id: Option<String>,
}

#[derive(Debug)]
enum PollError {
    Transient(IntegrationInboxTransientError),
    CursorExpired,
    Generic { status: Option<u16> },
}

fn poll_proxy_code(body: &Value) -> Option<&'static str> {
    let detail = body.get("error")?;
    let candidate = if let Some(text) = detail.as_str() {
        text
    } else {
        detail
            .get("code")
            .and_then(Value::as_str)
            .or_else(|| detail.get("error").and_then(Value::as_str))?
    };
    match candidate {
        "installation_busy" => Some("installation_busy"),
        "public_budget_exceeded" => Some("public_budget_exceeded"),
        "rate_limited" => Some("rate_limited"),
        "service_unavailable" => Some("service_unavailable"),
        "security_service_unavailable" => Some("security_service_unavailable"),
        _ => None,
    }
}

fn retryable_status(status: u16) -> bool {
    status == 408 || status == 429 || (500..=599).contains(&status)
}

fn pseudo_random_150() -> i64 {
    let now = now_ms() as u64;
    ((now.wrapping_mul(6364136223846793005) >> 33) % 150) as i64
}

struct PollContext<'a> {
    api: &'a dyn ComposioApi,
    account_id: &'a str,
    retries_remaining: i32,
    started: std::time::Instant,
    phase: &'static str,
    category: &'static str,
    status: Option<u16>,
    retry_delay: Option<Arc<dyn Fn(i32) -> i64 + Send + Sync>>,
}

impl PollContext<'_> {
    fn deadline_passed(&self) -> bool {
        self.started.elapsed() > POLL_DEADLINE
    }

    fn warn(&self, event: &str, category: &str, extra: &[(&str, Value)]) {
        let mut payload = serde_json::Map::new();
        payload.insert("event".to_string(), Value::String(event.to_string()));
        payload.insert(
            "timestamp".to_string(),
            Value::String(crate::composio::iso_timestamp(
                time::OffsetDateTime::now_utc(),
            )),
        );
        payload.insert("phase".to_string(), Value::String(self.phase.to_string()));
        payload.insert("category".to_string(), Value::String(category.to_string()));
        for (key, value) in extra {
            payload.insert((*key).to_string(), value.clone());
        }
        eprintln!(
            "{}",
            serde_json::to_string(&Value::Object(payload)).unwrap_or_default()
        );
    }

    async fn retry_transient(
        &mut self,
        transient: IntegrationInboxTransientError,
        was_typed: bool,
    ) -> Result<(), PollError> {
        let coded_block = transient.code.as_deref() == Some("public_budget_exceeded")
            || (transient.code.is_some() && !was_typed);
        if self.retries_remaining <= 0 || coded_block {
            return Err(PollError::Transient(transient));
        }
        let attempt = 2 - self.retries_remaining;
        self.retries_remaining -= 1;
        let delay_ms = self.retry_delay.as_ref().map_or_else(
            || 350 * (1i64 << attempt) + pseudo_random_150(),
            |delay| delay(attempt),
        );
        let remaining = POLL_DEADLINE.saturating_sub(self.started.elapsed());
        let wait = Duration::from_millis(delay_ms.max(0) as u64).min(remaining);
        tokio::time::sleep(wait).await;
        Ok(())
    }

    async fn get(
        &mut self,
        path: &str,
        parameters: &[(String, Value)],
    ) -> Result<Option<Value>, PollError> {
        loop {
            if self.deadline_passed() {
                return Err(PollError::Generic {
                    status: self.status,
                });
            }
            self.phase = if path == "profile" {
                "baseline"
            } else if path == "history" {
                "history"
            } else {
                "message"
            };
            self.category = "request";
            self.status = None;
            let params: Vec<(String, String, Value)> = parameters
                .iter()
                .map(|(name, value)| ("query".to_string(), name.clone(), value.clone()))
                .collect();
            let endpoint = format!("https://gmail.googleapis.com/gmail/v1/users/me/{path}");
            let outcome = self
                .api
                .proxy_execute(self.account_id, &endpoint, "GET", &params)
                .await;
            let (status, data): (u16, Value) = match outcome {
                Ok(response) => (response.status, response.data),
                Err(ComposioTransportError::Api { status, body, .. }) => (status, body),
                Err(ComposioTransportError::Timeout(_))
                | Err(ComposioTransportError::Unavailable(_)) => {
                    let transient = IntegrationInboxTransientError::new(None, None);
                    match self.retry_transient(transient, false).await {
                        Ok(()) => continue,
                        Err(error) => return Err(error),
                    }
                }
            };
            if self.deadline_passed() {
                self.status = Some(status);
                return Err(PollError::Generic {
                    status: Some(status),
                });
            }
            if status == 404 && path.starts_with("messages/") {
                return Ok(None);
            }
            if status == 404 && path == "history" {
                return Err(PollError::CursorExpired);
            }
            self.status = Some(status);
            if status != 200 {
                self.category = "http";
                if retryable_status(status) {
                    let transient =
                        IntegrationInboxTransientError::new(Some(status), poll_proxy_code(&data));
                    match self.retry_transient(transient, true).await {
                        Ok(()) => continue,
                        Err(error) => return Err(error),
                    }
                }
                return Err(PollError::Generic {
                    status: Some(status),
                });
            }
            self.category = "response_size";
            let serialized = serde_json::to_string(&data).unwrap_or_default();
            if utf16_len(&serialized) > 1_000_000 {
                if path == "history" {
                    return Err(PollError::CursorExpired);
                }
                return Err(PollError::Generic {
                    status: self.status,
                });
            }
            self.category = "response";
            return Ok(Some(data));
        }
    }
}

struct HistoryPage {
    history_id: String,
    next_page_token: Option<String>,
    pending: Vec<String>,
}

fn parse_history_page(value: &Value) -> Option<HistoryPage> {
    let object = value.as_object()?;
    let history_id = object.get("historyId")?.as_str()?;
    if !valid_digits(history_id, 32) {
        return None;
    }
    let next_page_token = match object.get("nextPageToken") {
        None | Some(Value::Null) => None,
        Some(Value::String(text)) if !text.is_empty() && utf16_len(text) <= 2048 => {
            Some(text.clone())
        }
        Some(_) => return None,
    };
    let mut pending: Vec<String> = Vec::new();
    let mut seen: HashSet<String> = HashSet::new();
    match object.get("history") {
        None | Some(Value::Null) => {}
        Some(Value::Array(entries)) => {
            if entries.len() > 20 {
                return None;
            }
            for entry in entries {
                let entry_obj = entry.as_object()?;
                match entry_obj.get("messagesAdded") {
                    None | Some(Value::Null) => {}
                    Some(Value::Array(added)) => {
                        for item in added {
                            let id = item
                                .as_object()?
                                .get("message")?
                                .as_object()?
                                .get("id")?
                                .as_str()?;
                            if !valid_short_id(id) {
                                return None;
                            }
                            if seen.insert(id.to_string()) {
                                pending.push(id.to_string());
                            }
                        }
                    }
                    Some(_) => return None,
                }
            }
        }
        Some(_) => return None,
    }
    Some(HistoryPage {
        history_id: history_id.to_string(),
        next_page_token,
        pending,
    })
}

fn poll_state_valid(state: &PollState) -> bool {
    !state.account_id.is_empty()
        && utf16_len(&state.account_id) <= 200
        && valid_digits(&state.history_id, 32)
        && state
            .page_token
            .as_ref()
            .is_none_or(|token| !token.is_empty() && utf16_len(token) <= 2048)
        && state.pending.len() <= 1000
        && state.pending.iter().all(|id| valid_short_id(id))
        && state
            .final_history_id
            .as_ref()
            .is_none_or(|history| valid_digits(history, 32))
}

fn header_value(headers: &[(String, String)], name: &str) -> String {
    headers
        .iter()
        .find(|(header_name, _)| header_name.eq_ignore_ascii_case(name))
        .map_or_else(String::new, |(_, value)| {
            let cleaned: String = value
                .chars()
                .map(|ch| {
                    if ('\u{0000}'..='\u{001f}').contains(&ch) {
                        ' '
                    } else {
                        ch
                    }
                })
                .collect();
            utf16_slice(&cleaned, 1000)
        })
}

fn iso_from_ms(milliseconds: &str) -> Option<String> {
    let parsed: i64 = milliseconds.parse().ok()?;
    let instant =
        time::OffsetDateTime::from_unix_timestamp_nanos(i128::from(parsed) * 1_000_000).ok()?;
    Some(crate::composio::iso_timestamp(instant))
}

fn poll_result(
    state: PollState,
    retry_after_ms: Option<i64>,
    messages: Vec<nod_ports::InboxPollMessage>,
) -> IntegrationInboxPoll {
    IntegrationInboxPoll {
        has_more: !state.pending.is_empty() || state.page_token.is_some(),
        cursor: serde_json::to_string(&state).unwrap_or_default(),
        retry_after_ms,
        messages,
    }
}

impl ProviderCore {
    async fn poll_inbox(
        &self,
        account_id: &str,
        cursor: Option<String>,
    ) -> Result<IntegrationInboxPoll, IntegrationError> {
        let mut context = PollContext {
            api: self.api.as_ref(),
            account_id,
            retries_remaining: 2,
            started: std::time::Instant::now(),
            phase: "cursor",
            category: "cursor",
            status: None,
            retry_delay: self.inbox_retry_delay.clone(),
        };
        match self.poll_inner(&mut context, account_id, cursor).await {
            Ok(result) => Ok(result),
            Err(PollError::CursorExpired) => {
                context.warn("gmail_inbox_poll_failed", "expired", &[]);
                Err(nod_ports::IntegrationInboxCursorExpired.into())
            }
            Err(PollError::Transient(transient)) => {
                let mut extra = Vec::new();
                if let Some(status) = transient.status {
                    extra.push(("status", json!(status)));
                }
                if let Some(code) = &transient.code {
                    extra.push(("code", json!(code)));
                }
                context.warn("gmail_inbox_poll_failed", "request", &extra);
                Err(transient.into())
            }
            Err(PollError::Generic { status }) => {
                let status = status.or(context.status);
                if context.deadline_passed() {
                    let mut extra = Vec::new();
                    if let Some(status) = status {
                        extra.push(("status", json!(status)));
                    }
                    context.warn("gmail_inbox_poll_failed", "timeout", &extra);
                    return Err(IntegrationInboxTransientError::new(status, None).into());
                }
                let mut extra = Vec::new();
                if let Some(status) = status {
                    extra.push(("status", json!(status)));
                }
                context.warn("gmail_inbox_poll_failed", context.category, &extra);
                Err(IntegrationError::message(
                    "The Gmail inbox could not be checked.",
                ))
            }
        }
    }

    async fn poll_inner(
        &self,
        context: &mut PollContext<'_>,
        account_id: &str,
        cursor: Option<String>,
    ) -> Result<IntegrationInboxPoll, PollError> {
        let generic = |context: &PollContext<'_>| PollError::Generic {
            status: context.status,
        };
        if cursor.is_none() {
            let baseline = context
                .get("profile", &[("fields".to_string(), json!("historyId"))])
                .await?
                .ok_or_else(|| generic(context))?;
            let history_id = baseline
                .get("historyId")
                .and_then(Value::as_str)
                .filter(|text| valid_digits(text, 32))
                .ok_or_else(|| generic(context))?;
            let state = PollState {
                account_id: account_id.to_string(),
                history_id: history_id.to_string(),
                page_token: None,
                pending: Vec::new(),
                final_history_id: None,
            };
            return Ok(poll_result(state, None, Vec::new()));
        }
        let cursor = cursor.expect("checked above");
        if utf16_len(&cursor) > 220_000 {
            return Err(PollError::Generic { status: None });
        }
        let mut state: PollState =
            serde_json::from_str(&cursor).map_err(|_| PollError::Generic { status: None })?;
        if !poll_state_valid(&state) || state.account_id != account_id {
            return Err(PollError::Generic { status: None });
        }
        if state.pending.is_empty() {
            let mut parameters: Vec<(String, Value)> = vec![
                ("startHistoryId".to_string(), json!(state.history_id)),
                ("historyTypes".to_string(), json!("messageAdded")),
                ("labelId".to_string(), json!("INBOX")),
                ("maxResults".to_string(), json!(20)),
                (
                    "fields".to_string(),
                    json!("history/messagesAdded/message/id,historyId,nextPageToken"),
                ),
            ];
            if let Some(token) = &state.page_token {
                parameters.push(("pageToken".to_string(), json!(token)));
            }
            let page_data = context
                .get("history", &parameters)
                .await?
                .ok_or_else(|| generic(context))?;
            let page = parse_history_page(&page_data).ok_or_else(|| generic(context))?;
            if page.pending.len() > 1000 {
                return Err(PollError::CursorExpired);
            }
            state.pending = page.pending;
            state.page_token = page.next_page_token.clone();
            state.final_history_id = page.next_page_token.is_none().then_some(page.history_id);
        }
        let mut messages: Vec<nod_ports::InboxPollMessage> = Vec::new();
        let mut consumed = 0usize;
        let mut retry_after_ms: Option<i64> = None;
        let batch: Vec<String> = state.pending.iter().take(20).cloned().collect();
        for pending_id in &batch {
            let outcome = context
                .get(
                    &format!("messages/{pending_id}"),
                    &[
                        ("format".to_string(), json!("metadata")),
                        (
                            "fields".to_string(),
                            json!("id,threadId,internalDate,labelIds,payload/headers"),
                        ),
                    ],
                )
                .await;
            let raw = match outcome {
                Ok(Some(raw)) => raw,
                Ok(None) => {
                    consumed += 1;
                    continue;
                }
                Err(error) => {
                    if consumed > 0 && context.deadline_passed() {
                        retry_after_ms = Some(60_000);
                        break;
                    }
                    if consumed > 0
                        && let PollError::Transient(transient) = &error
                    {
                        retry_after_ms = Some(transient.retry_after_ms);
                        let mut extra = vec![("consumed", json!(consumed))];
                        if let Some(status) = transient.status {
                            extra.push(("status", json!(status)));
                        }
                        if let Some(code) = &transient.code {
                            extra.push(("code", json!(code)));
                        }
                        context.warn("gmail_inbox_poll_deferred", context.category, &extra);
                        break;
                    }
                    return Err(error);
                }
            };
            let parsed = parse_poll_message(&raw).ok_or_else(|| generic(context))?;
            if parsed.id != *pending_id {
                context.category = "identity";
                return Err(generic(context));
            }
            consumed += 1;
            if !parsed.label_ids.iter().any(|label| label == "INBOX") {
                continue;
            }
            messages.push(nod_ports::InboxPollMessage {
                id: parsed.id,
                thread_id: parsed.thread_id,
                subject: header_value(&parsed.headers, "subject"),
                sender: header_value(&parsed.headers, "from"),
                received_at: parsed.received_at,
            });
        }
        state.pending.drain(..consumed.min(state.pending.len()));
        if state.pending.is_empty()
            && let Some(final_history_id) = state.final_history_id.take()
        {
            state.history_id = final_history_id;
        }
        Ok(poll_result(state, retry_after_ms, messages))
    }
}

struct PollMessage {
    id: String,
    thread_id: String,
    label_ids: Vec<String>,
    headers: Vec<(String, String)>,
    received_at: String,
}

fn parse_poll_message(value: &Value) -> Option<PollMessage> {
    let object = value.as_object()?;
    let id = object.get("id")?.as_str()?;
    if !valid_short_id(id) {
        return None;
    }
    let thread_id = object.get("threadId")?.as_str()?;
    if !valid_short_id(thread_id) {
        return None;
    }
    let internal_date = object.get("internalDate")?.as_str()?;
    if !valid_digits(internal_date, 16) {
        return None;
    }
    let label_ids = match object.get("labelIds") {
        None | Some(Value::Null) => Vec::new(),
        Some(Value::Array(items)) => {
            if items.len() > 100 {
                return None;
            }
            items
                .iter()
                .map(|item| item.as_str().map(str::to_string))
                .collect::<Option<Vec<_>>>()?
        }
        Some(_) => return None,
    };
    let headers = match object
        .get("payload")
        .and_then(|payload| payload.get("headers"))
    {
        None | Some(Value::Null) => Vec::new(),
        Some(Value::Array(items)) => {
            let mut parsed = Vec::new();
            for item in items {
                let item_obj = item.as_object()?;
                let name = item_obj.get("name")?.as_str()?;
                let header = item_obj.get("value")?.as_str()?;
                parsed.push((name.to_string(), header.to_string()));
            }
            parsed
        }
        Some(_) => return None,
    };
    Some(PollMessage {
        id: id.to_string(),
        thread_id: thread_id.to_string(),
        label_ids,
        headers,
        received_at: iso_from_ms(internal_date)?,
    })
}

// ---- Provider trait --------------------------------------------------------------

pub struct ComposioProvider {
    core: Arc<ProviderCore>,
}

impl ComposioProvider {
    /// Provider over the signed HTTP transport.
    pub fn new(proxy: Arc<ComposioProxy>) -> Arc<Self> {
        let api: Arc<dyn ComposioApi> = Arc::new(ComposioHttpTransport::new(proxy.clone()));
        Self::with_options(proxy, api, None)
    }

    /// Provider over an explicit API transport (tests).
    pub fn with_api(proxy: Arc<ComposioProxy>, api: Arc<dyn ComposioApi>) -> Arc<Self> {
        Self::with_options(proxy, api, None)
    }

    pub fn with_options(
        proxy: Arc<ComposioProxy>,
        api: Arc<dyn ComposioApi>,
        inbox_retry_delay: Option<Arc<dyn Fn(i32) -> i64 + Send + Sync>>,
    ) -> Arc<Self> {
        Arc::new(Self {
            core: Arc::new(ProviderCore {
                proxy,
                api,
                catalog_cache: std::sync::Mutex::new(None),
                catalog_cell: std::sync::Mutex::new(None),
                catalog_retry_after_ms: AtomicI64::new(0),
                identities: std::sync::Mutex::new(HashMap::new()),
                pending_identities: std::sync::Mutex::new(HashMap::new()),
                inbox_retry_delay,
            }),
        })
    }
}

#[async_trait::async_trait]
impl nod_ports::IntegrationSession for ComposioSession {
    fn id(&self) -> &str {
        &self.session_id
    }

    async fn authorize(
        &self,
        service: &str,
        callback_url: &str,
    ) -> Result<IntegrationAuthorization, IntegrationError> {
        let slug = schema_toolkit(service)
            .ok_or_else(|| IntegrationError::message("Invalid app slug."))?;
        let available = MANAGED_TOOLKITS.contains(&slug.as_str())
            || self
                .core
                .list_services()
                .await?
                .iter()
                .any(|entry| entry.slug == slug);
        if !self.enabled.contains(&slug) || !available {
            return Err(IntegrationError::message(
                "This app is not available for connection.",
            ));
        }
        self.core
            .proxy
            .authorize(
                &slug,
                callback_url,
                None,
                self.core.service_name(&slug).as_deref(),
            )
            .await
    }

    async fn search(&self, query: &str) -> Result<nod_ports::IntegrationSearch, IntegrationError> {
        ComposioSession::search(self, query).await
    }

    async fn offers(&self, action: &str) -> Result<bool, IntegrationError> {
        ComposioSession::offers(self, action).await
    }

    async fn execute(
        &self,
        action: &str,
        args: &Map<String, Value>,
        account_id: Option<&str>,
    ) -> Result<Value, IntegrationError> {
        ComposioSession::execute(self, action, args, account_id).await
    }

    async fn upload(
        &self,
        action: &str,
        file: IntegrationFile,
        account_id: Option<&str>,
    ) -> Result<Value, IntegrationError> {
        self.action_toolkit(action)?;
        let Some(account_id) = account_id else {
            return Err(IntegrationError::message(
                "Select an account before uploading a file.",
            ));
        };
        self.core
            .proxy
            .upload_file(&self.session_id, action, &file, account_id)
            .await
    }
}

#[async_trait::async_trait]
impl nod_ports::IntegrationProvider for ComposioProvider {
    fn id(&self) -> &str {
        "composio"
    }

    fn configured(&self) -> bool {
        true
    }

    fn configuration_id(&self) -> Option<String> {
        self.core.proxy.configuration_id().ok()
    }

    fn owns_connection_url(&self, url: &str) -> bool {
        self.core.proxy.owns_connection_url(url)
    }

    fn connection_backoff(&self) -> Option<IntegrationBackoff> {
        self.core.proxy.backoff()
    }

    fn supported_services(&self) -> Vec<String> {
        MANAGED_TOOLKITS
            .iter()
            .map(|slug| (*slug).to_string())
            .collect()
    }

    async fn list_services(&self) -> Result<Vec<IntegrationServiceInfo>, IntegrationError> {
        self.core.list_services().await
    }

    fn webhooks_configured(&self) -> bool {
        false
    }

    fn supports_subscriptions(&self) -> Vec<String> {
        Vec::new()
    }

    async fn authorize(
        &self,
        owner_id: &str,
        service: &str,
        callback_url: &str,
    ) -> Result<IntegrationAuthorization, IntegrationError> {
        self.core.user_id(owner_id)?;
        let slug = schema_toolkit(service)
            .ok_or_else(|| IntegrationError::message("Invalid app slug."))?;
        self.core
            .proxy
            .authorize(
                &slug,
                callback_url,
                None,
                self.core.service_name(&slug).as_deref(),
            )
            .await
    }

    async fn connection_status(
        &self,
        owner_id: &str,
        url: &str,
    ) -> Result<nod_ports::ConnectionStatus, IntegrationError> {
        self.core.user_id(owner_id)?;
        self.core.proxy.connection_status(url).await
    }

    async fn create_session(
        &self,
        owner_id: &str,
        accounts: &std::collections::BTreeMap<String, Vec<String>>,
    ) -> Result<Arc<dyn nod_ports::IntegrationSession>, IntegrationError> {
        self.core.user_id(owner_id)?;
        let mut connected_accounts = serde_json::Map::new();
        for (slug, account_ids) in accounts {
            if slug != "notion_mcp" {
                connected_accounts.insert(
                    slug.clone(),
                    Value::Array(
                        account_ids
                            .iter()
                            .map(|account_id| Value::String(account_id.clone()))
                            .collect(),
                    ),
                );
            }
        }
        let mut account_toolkits: Vec<String> = Vec::new();
        for slug in connected_accounts.keys() {
            let parsed = schema_toolkit(slug).ok_or_else(|| {
                IntegrationError::message("Invalid toolkit in account selection.")
            })?;
            if !account_toolkits.contains(&parsed) {
                account_toolkits.push(parsed);
            }
        }
        let selected_toolkits = if account_toolkits.is_empty() {
            self.core.session_services().await
        } else {
            account_toolkits
        };
        let body = json!({
            "toolkits": selected_toolkits,
            "connectedAccounts": connected_accounts,
            "multiAccount": {
                "enable": true,
                "maxAccountsPerToolkit": 10,
                "requireExplicitSelection": true,
            },
            "manageConnections": false,
            "sandbox": { "enable": false },
        });
        let user_id = self.core.user_id(owner_id)?;
        let created = self
            .core
            .api
            .session_create(&user_id, body)
            .await
            .map_err(|error| connection_failure(ConnectionPhase::Session, error))?;
        let Some(session_id) = session_id_of(&created) else {
            return Err(IntegrationError::message(
                "The integration session could not be created.",
            ));
        };
        let mut enabled_by_length = selected_toolkits.clone();
        enabled_by_length.sort_by_key(|slug| std::cmp::Reverse(slug.len()));
        Ok(Arc::new(ComposioSession {
            core: self.core.clone(),
            session_id,
            enabled: selected_toolkits,
            enabled_by_length,
        }))
    }

    async fn delete_session(&self, id: &str) -> Result<(), IntegrationError> {
        self.core
            .api
            .session_delete(id)
            .await
            .map_err(transport_to_integration)
    }

    fn supports_reconnect(&self, service: &str) -> bool {
        matches!(
            service,
            "gmail"
                | "googlecalendar"
                | "googledrive"
                | "googledocs"
                | "googlesheets"
                | "outlook"
                | "sentry"
        )
    }

    async fn reconnect_account(
        &self,
        owner_id: &str,
        service: &str,
        account_id: &str,
        callback_url: &str,
    ) -> Result<ReconnectAuthorization, IntegrationError> {
        let slug = schema_toolkit(service)
            .ok_or_else(|| IntegrationError::message("Invalid app slug."))?;
        let original = self.core.owned_account(account_id, owner_id).await?;
        if original.toolkit_slug != slug || original.auth_disabled {
            return Err(IntegrationError::message(
                "This connection sign-in configuration is unavailable.",
            ));
        }
        let authorization = self
            .core
            .proxy
            .authorize(
                &slug,
                callback_url,
                Some(account_id),
                self.core.service_name(&slug).as_deref(),
            )
            .await?;
        Ok(ReconnectAuthorization {
            account_id: authorization.account_id,
            url: authorization.url,
            verification_secret: authorization.verification_secret,
            auth_config_id: original.auth_config_id,
        })
    }

    async fn inspect_account(
        &self,
        id: &str,
        owner_id: &str,
        verify_owner: bool,
    ) -> Result<nod_ports::InspectOutcome, IntegrationError> {
        self.core.user_id(owner_id)?;
        let routing = if verify_owner {
            Some(self.core.owned_account(id, owner_id).await?)
        } else {
            None
        };
        let raw = self
            .core
            .api
            .connected_account_retrieve(id)
            .await
            .map_err(transport_to_integration)?;
        let Some(object) = raw.as_object() else {
            return Err(IntegrationError::message(
                "This connected account is unavailable.",
            ));
        };
        let service = object
            .get("toolkit")
            .and_then(|toolkit| toolkit.get("slug"))
            .and_then(Value::as_str)
            .map(|slug| slug.to_lowercase())
            .ok_or_else(|| IntegrationError::message("This connected account is unavailable."))?;
        let status = object
            .get("status")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let disabled = object
            .get("isDisabled")
            .or_else(|| object.get("is_disabled"))
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let active = status == "ACTIVE" && !disabled;
        if let Some(routing) = &routing
            && (routing.toolkit_slug != service || routing.auth_disabled)
        {
            return Err(IntegrationError::message(
                "This connected account is unavailable.",
            ));
        }
        let display_name = object
            .get("state")
            .and_then(|state| state.get("val"))
            .and_then(|value| value.get("displayName"))
            .and_then(Value::as_str)
            .and_then(valid_display_name);
        let details = if active {
            Some(self.core.identity(id, &service, owner_id).await)
        } else {
            None
        };
        Ok(nod_ports::InspectOutcome {
            active,
            service,
            account_name: details
                .as_ref()
                .and_then(|identity| identity.account_name.clone())
                .or(if active { display_name } else { None }),
            account_email: details.and_then(|identity| identity.account_email),
            auth_config_id: routing.map(|routing| routing.auth_config_id),
        })
    }

    async fn delete_account(
        &self,
        id: &str,
        owner_id: Option<&str>,
    ) -> Result<(), IntegrationError> {
        if let Some(owner_id) = owner_id {
            self.core.user_id(owner_id)?;
        }
        if ComposioProxy::is_pending_account(id) {
            self.core.proxy.finish_pending_account(id);
            return Ok(());
        }
        if let Some(owner_id) = owner_id {
            self.core.owned_account(id, owner_id).await?;
        }
        self.core
            .api
            .connected_account_delete(id)
            .await
            .map_err(transport_to_integration)?;
        self.core
            .identities
            .lock()
            .expect("identities lock")
            .retain(|(_, account_id), _| account_id != id);
        Ok(())
    }

    async fn sent_emails(
        &self,
        account_id: &str,
    ) -> Result<Vec<nod_ports::SentEmail>, IntegrationError> {
        read_sent_emails(self.core.api.as_ref(), account_id).await
    }

    async fn inbox_snippets(
        &self,
        account_id: &str,
    ) -> Result<Vec<nod_ports::InboxSnippet>, IntegrationError> {
        read_inbox_snippets(self.core.api.as_ref(), account_id).await
    }

    async fn inbox_threads(
        &self,
        account_id: &str,
    ) -> Result<Vec<nod_ports::InboxThread>, IntegrationError> {
        read_inbox_threads(self.core.api.as_ref(), account_id).await
    }

    fn activity(&self, service: &str) -> Option<Arc<dyn nod_ports::ActivityReader>> {
        match service {
            "gmail" => Some(Arc::new(GmailActivityReader::new(self.core.api.clone()))),
            "googlecalendar" => Some(Arc::new(CalendarActivityReader::new(self.core.api.clone()))),
            _ => None,
        }
    }

    async fn poll_inbox(
        &self,
        account_id: &str,
        cursor: Option<String>,
    ) -> Result<IntegrationInboxPoll, IntegrationError> {
        self.core.poll_inbox(account_id, cursor).await
    }

    async fn parse_callback(
        &self,
        query: &Value,
        pending: Option<&nod_ports::PendingCallback>,
    ) -> Result<nod_ports::CallbackOutcome, IntegrationError> {
        self.core.proxy.parse_callback(query, pending).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::composio::ProxyExecuteResponse;
    use crate::key_stores::EnvironmentKeyStore;
    use nod_ports::{IntegrationProvider as _, IntegrationSession as _};
    use std::collections::VecDeque;
    use std::sync::Mutex;

    type TransportResult<T> = Result<T, ComposioTransportError>;

    #[derive(Default)]
    struct FakeApi {
        toolkits: Mutex<VecDeque<TransportResult<Value>>>,
        retrieve: Mutex<VecDeque<TransportResult<Value>>>,
        delete_account: Mutex<VecDeque<TransportResult<()>>>,
        session_create: Mutex<VecDeque<TransportResult<Value>>>,
        session_delete: Mutex<VecDeque<TransportResult<()>>>,
        search: Mutex<VecDeque<TransportResult<Value>>>,
        execute: Mutex<VecDeque<TransportResult<Value>>>,
        execute_meta: Mutex<VecDeque<TransportResult<Value>>>,
        proxy_execute: Mutex<VecDeque<TransportResult<ProxyExecuteResponse>>>,
        calls: Mutex<Vec<String>>,
        create_bodies: Mutex<Vec<Value>>,
    }

    impl FakeApi {
        fn take<T>(queue: &Mutex<VecDeque<TransportResult<T>>>, label: &str) -> TransportResult<T> {
            queue
                .lock()
                .expect("fake lock")
                .pop_front()
                .unwrap_or_else(|| {
                    Err(ComposioTransportError::Unavailable(format!(
                        "not scripted: {label}"
                    )))
                })
        }

        fn note(&self, label: &str) {
            self.calls
                .lock()
                .expect("calls lock")
                .push(label.to_string());
        }

        fn call_count(&self, label: &str) -> usize {
            self.calls
                .lock()
                .expect("calls lock")
                .iter()
                .filter(|entry| entry.as_str() == label)
                .count()
        }
    }

    #[async_trait::async_trait]
    impl ComposioApi for FakeApi {
        async fn toolkits_list(&self, _cursor: Option<&str>) -> TransportResult<Value> {
            self.note("toolkits_list");
            Self::take(&self.toolkits, "toolkits_list")
        }
        async fn connected_account_retrieve(&self, id: &str) -> TransportResult<Value> {
            self.note("retrieve");
            let _ = id;
            Self::take(&self.retrieve, "retrieve")
        }
        async fn connected_account_delete(&self, _id: &str) -> TransportResult<()> {
            self.note("delete_account");
            Self::take(&self.delete_account, "delete_account")
        }
        async fn session_create(&self, _user_id: &str, body: Value) -> TransportResult<Value> {
            self.note("session_create");
            self.create_bodies.lock().expect("bodies lock").push(body);
            Self::take(&self.session_create, "session_create")
        }
        async fn session_delete(&self, _id: &str) -> TransportResult<()> {
            self.note("session_delete");
            Self::take(&self.session_delete, "session_delete")
        }
        async fn session_search(&self, _id: &str, _body: Value) -> TransportResult<Value> {
            self.note("session_search");
            Self::take(&self.search, "session_search")
        }
        async fn session_execute(
            &self,
            _id: &str,
            _slug: &str,
            _arguments: Value,
            _account: Option<&str>,
        ) -> TransportResult<Value> {
            self.note("session_execute");
            Self::take(&self.execute, "session_execute")
        }
        async fn session_execute_meta(
            &self,
            _id: &str,
            _slug: &str,
            _arguments: Value,
        ) -> TransportResult<Value> {
            self.note("session_execute_meta");
            Self::take(&self.execute_meta, "session_execute_meta")
        }
        async fn proxy_execute(
            &self,
            _account_id: &str,
            endpoint: &str,
            _method: &str,
            _parameters: &[(String, String, Value)],
        ) -> TransportResult<ProxyExecuteResponse> {
            self.note(&format!("proxy_execute:{endpoint}"));
            Self::take(&self.proxy_execute, "proxy_execute")
        }
    }

    #[derive(Default)]
    struct FakeCheckpoint {
        stored: std::sync::Mutex<Option<String>>,
    }

    #[async_trait::async_trait]
    impl nod_ports::IntegrationIdentityCheckpoint for FakeCheckpoint {
        async fn read(&self) -> Result<Option<String>, String> {
            Ok(self.stored.lock().expect("checkpoint lock").clone())
        }
        async fn commit(&self, public_key: &str) -> Result<(), String> {
            *self.stored.lock().expect("checkpoint lock") = Some(public_key.to_string());
            Ok(())
        }
    }

    #[derive(Default)]
    struct FakeBrowser {
        opened: std::sync::Mutex<Vec<(String, String, Option<String>)>>,
        finished: std::sync::Mutex<Vec<String>>,
    }

    #[async_trait::async_trait]
    impl nod_ports::IntegrationConnectionBrowser for FakeBrowser {
        async fn open(
            &self,
            id: &str,
            broker_origin: &str,
            _start: Arc<
                dyn Fn(Option<Value>, String, Option<Value>) -> nod_ports::BrowserStartFuture
                    + Send
                    + Sync,
            >,
            app: Option<&str>,
        ) -> Result<String, String> {
            self.opened.lock().expect("browser lock").push((
                id.to_string(),
                broker_origin.to_string(),
                app.map(str::to_string),
            ));
            Ok(format!("https://browser.invalid/{id}"))
        }
        fn owns(&self, url: &str) -> bool {
            url.starts_with("https://browser.invalid/")
        }
        fn remote(&self, _url: &str) -> Option<String> {
            None
        }
        fn finish(&self, id: &str) {
            self.finished
                .lock()
                .expect("browser lock")
                .push(id.to_string());
        }
    }

    fn api_error(status: u16, body: Value) -> ComposioTransportError {
        ComposioTransportError::Api {
            status,
            body,
            headers: Vec::new(),
        }
    }

    fn code_error(status: u16, code: &str) -> ComposioTransportError {
        api_error(status, json!({ "error": { "error": code } }))
    }

    fn proxy_ok(status: u16, data: Value) -> TransportResult<ProxyExecuteResponse> {
        Ok(ProxyExecuteResponse { status, data })
    }

    struct TestRoot(std::path::PathBuf);

    impl Drop for TestRoot {
        fn drop(&mut self) {
            if let Err(error) = std::fs::remove_dir_all(&self.0) {
                eprintln!("could not remove Composio test root {:?}: {error}", self.0);
            }
        }
    }

    struct TestProvider {
        provider: Arc<ComposioProvider>,
        root: TestRoot,
    }

    impl std::ops::Deref for TestProvider {
        type Target = Arc<ComposioProvider>;

        fn deref(&self) -> &Self::Target {
            &self.provider
        }
    }

    async fn make_proxy(
        browser: Option<Arc<dyn nod_ports::IntegrationConnectionBrowser>>,
        initialize: bool,
    ) -> (Arc<ComposioProxy>, TestRoot) {
        let root = std::env::temp_dir().join(format!(
            "nod-composio-provider-test-{}",
            uuid::Uuid::new_v4()
        ));
        std::fs::create_dir(&root).expect("temp root");
        let root = TestRoot(root);
        let key_store: Arc<dyn nod_ports::CredentialKeyStore> = Arc::new(EnvironmentKeyStore::new(
            "test",
            // Canonical base64 of 32 bytes ([7u8; 32]).
            Some("BwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwc="),
        ));
        let checkpoint: Arc<dyn nod_ports::IntegrationIdentityCheckpoint> =
            Arc::new(FakeCheckpoint::default());
        let proxy = Arc::new(
            ComposioProxy::new(
                None,
                "owner-1".to_string(),
                root.0.clone(),
                key_store,
                checkpoint,
                browser,
            )
            .expect("proxy"),
        );
        if initialize {
            proxy.initialize().await.expect("identity initialize");
        }
        (proxy, root)
    }

    async fn make_provider(api: Arc<FakeApi>, initialize: bool) -> TestProvider {
        make_provider_with(api, initialize, None).await
    }

    async fn make_provider_with(
        api: Arc<FakeApi>,
        initialize: bool,
        browser: Option<Arc<FakeBrowser>>,
    ) -> TestProvider {
        let browser: Option<Arc<dyn nod_ports::IntegrationConnectionBrowser>> =
            browser.map(|browser| browser as Arc<dyn nod_ports::IntegrationConnectionBrowser>);
        let (proxy, root) = make_proxy(browser, initialize).await;
        TestProvider {
            provider: ComposioProvider::with_api(proxy, api),
            root,
        }
    }

    fn test_session(provider: &Arc<ComposioProvider>, enabled: &[&str]) -> ComposioSession {
        let enabled: Vec<String> = enabled.iter().map(|slug| (*slug).to_string()).collect();
        let mut enabled_by_length = enabled.clone();
        enabled_by_length.sort_by_key(|slug| std::cmp::Reverse(slug.len()));
        ComposioSession {
            core: provider.core.clone(),
            session_id: "sess-1".to_string(),
            enabled,
            enabled_by_length,
        }
    }

    fn callback_url() -> String {
        format!(
            "http://localhost:4317/api/apps/callback?state={}",
            "a".repeat(43)
        )
    }

    #[tokio::test]
    async fn provider_fixture_removes_its_initialized_root_on_unwind() {
        let fixture = make_provider(Arc::new(FakeApi::default()), true).await;
        let path = fixture.root.0.clone();
        assert!(path.is_dir());
        let unwind = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
            let _fixture = fixture;
            panic!("synthetic fixture failure");
        }));
        assert!(unwind.is_err());
        assert!(!path.try_exists().unwrap(), "{path:?} leaked");
    }

    #[tokio::test]
    async fn catalog_filters_validates_and_sorts() {
        let api = Arc::new(FakeApi::default());
        api.toolkits.lock().expect("lock").push_back(Ok(json!({
            "items": [
                {"slug": "notion_mcp", "name": "Notion MCP", "composio_managed_auth_schemes": ["OAUTH2"]},
                {"slug": "noauthapp", "name": "NoAuth", "no_auth": true, "composio_managed_auth_schemes": ["OAUTH2"]},
                {"slug": "onlynoauth", "name": "OnlyNoAuth", "auth_schemes": ["NO_AUTH"]},
                {"slug": "unmanaged", "name": "Unmanaged", "auth_schemes": ["OAUTH2"]},
                {"slug": "Gmail", "name": "  Gmail Workspace  ", "composio_managed_auth_schemes": ["OAUTH2"],
                 "meta": {"description": "Mail stuff", "logo": "https://logos.composio.dev/api/gmail-logo",
                          "categories": ["Email", " email ", "Email", 42, ""]}},
                {"slug": "linear", "name": "Linear", "auth_schemes": ["dcr_oauth"],
                 "meta": {"description": 12345, "logo": "https://evil.example.com/x.png"}},
                {"slug": "bad slug!", "name": "Broken", "composio_managed_auth_schemes": ["OAUTH2"]}
            ],
            "next_cursor": null
        })));
        let provider = make_provider(api, false).await;
        let services = provider.list_services().await.expect("catalog");
        let names: Vec<&str> = services.iter().map(|s| s.name.as_str()).collect();
        assert_eq!(
            names,
            vec![
                "Gmail Workspace",
                "Google Calendar",
                "Google Docs",
                "Google Drive",
                "Google Sheets",
                "Linear",
                "Outlook",
                "Slack"
            ]
        );
        let gmail = services.iter().find(|s| s.slug == "gmail").expect("gmail");
        assert_eq!(gmail.description, "Mail stuff");
        assert_eq!(
            gmail.logo_url.as_deref(),
            Some("https://logos.composio.dev/api/gmail-logo")
        );
        assert_eq!(
            gmail.categories,
            Some(vec!["Email".to_string(), "email".to_string()])
        );
        let linear = services
            .iter()
            .find(|s| s.slug == "linear")
            .expect("linear");
        assert_eq!(linear.description, "");
        assert_eq!(linear.logo_url, None);
    }

    #[tokio::test]
    async fn catalog_duplicate_cursor_fails() {
        let api = Arc::new(FakeApi::default());
        api.toolkits.lock().expect("lock").push_back(Ok(json!({
            "items": [], "next_cursor": "c1"
        })));
        api.toolkits.lock().expect("lock").push_back(Ok(json!({
            "items": [], "next_cursor": "c1"
        })));
        let provider = make_provider(api, false).await;
        let error = provider.list_services().await.expect_err("must fail");
        assert!(
            error.to_string().contains("could not be loaded"),
            "unexpected: {error}"
        );
    }

    #[tokio::test]
    async fn catalog_permission_maps_to_access_denied() {
        let api = Arc::new(FakeApi::default());
        api.toolkits
            .lock()
            .expect("lock")
            .push_back(Err(code_error(403, "installation_revoked")));
        let provider = make_provider(api, false).await;
        let error = provider.list_services().await.expect_err("must fail");
        assert!(
            matches!(error, IntegrationError::CatalogAccessDenied(_)),
            "unexpected: {error}"
        );
        assert!(
            error
                .to_string()
                .ends_with("Proxy code: installation_revoked. HTTP 403.")
        );
    }

    #[tokio::test]
    async fn catalog_budget_maps_to_failure() {
        let api = Arc::new(FakeApi::default());
        api.toolkits
            .lock()
            .expect("lock")
            .push_back(Err(code_error(429, "public_budget_exceeded")));
        let provider = make_provider(api, false).await;
        let error = provider.list_services().await.expect_err("must fail");
        assert_eq!(error.status_code(), 429);
        assert!(error.to_string().contains("app request limit"));
    }

    fn search_response() -> Value {
        json!({
            "success": true,
            "error": null,
            "toolSchemas": {
                "GMAIL_LIST_MESSAGES": {
                    "toolSlug": "GMAIL_LIST_MESSAGES",
                    "toolkit": "gmail",
                    "inputSchema": {"type": "object", "properties": {}},
                    "hasFullSchema": true
                },
                "GMAIL_GET_PROFILE": {
                    "toolSlug": "GMAIL_GET_PROFILE",
                    "toolkit": "gmail",
                    "inputSchema": {},
                    "hasFullSchema": false,
                    "schemaRef": {
                        "tool": "COMPOSIO_GET_TOOL_SCHEMAS",
                        "args": {"toolSlugs": ["GMAIL_LIST_MESSAGES", "GMAIL_GET_PROFILE"]}
                    }
                }
            },
            "results": [
                {"useCase": "Check your profile", "primaryToolSlugs": ["GMAIL_GET_PROFILE"]}
            ]
        })
    }

    #[tokio::test]
    async fn search_hydrates_missing_schema_for_exact_match() {
        let api = Arc::new(FakeApi::default());
        api.search
            .lock()
            .expect("lock")
            .push_back(Ok(search_response()));
        api.execute_meta.lock().expect("lock").push_back(Ok(json!({
            "error": null,
            "data": {
                "success": true,
                "tool_schemas": {
                    "GMAIL_GET_PROFILE": {
                        "tool_slug": "GMAIL_GET_PROFILE",
                        "toolkit": "Gmail",
                        "description": "Get profile",
                        "input_schema": {"type": "object", "properties": {"user_id": {"type": "string"}}},
                        "output_schema": {"type": "object"}
                    }
                }
            }
        })));
        let provider = make_provider(api.clone(), false).await;
        let session = test_session(&provider, &["gmail"]);
        let found = session
            .search("GMAIL_GET_PROFILE")
            .await
            .expect("search succeeds");
        let profile = &found.tools["GMAIL_GET_PROFILE"];
        assert_eq!(
            profile["inputSchema"]["properties"]["user_id"]["type"],
            "string"
        );
        assert_eq!(profile["description"], "Get profile");
        assert_eq!(profile["hasFullSchema"], true);
        assert!(profile.get("schemaRef").is_none());
        assert!(profile.get("outputSchema").is_some());
        assert_eq!(found.suggestions.len(), 1);
        assert_eq!(found.suggestions[0].use_case, "Check your profile");
        assert_eq!(api.call_count("session_execute_meta"), 1);
    }

    #[tokio::test]
    async fn search_rejects_toolkit_mismatch() {
        let api = Arc::new(FakeApi::default());
        let mut response = search_response();
        response["toolSchemas"]["GMAIL_LIST_MESSAGES"]["toolkit"] = json!("slack");
        api.search.lock().expect("lock").push_back(Ok(response));
        let provider = make_provider(api, false).await;
        let session = test_session(&provider, &["gmail"]);
        let error = session.search("gmail").await.expect_err("must fail");
        assert!(error.to_string().contains("could not be loaded"));
    }

    #[tokio::test]
    async fn offers_reports_not_found_both_ways() {
        let api = Arc::new(FakeApi::default());
        api.execute_meta.lock().expect("lock").push_back(Ok(json!({
            "data": {"not_found": ["GMAIL_NOPE"]}
        })));
        api.execute_meta
            .lock()
            .expect("lock")
            .push_back(Err(code_error(404, "not_found")));
        api.execute_meta.lock().expect("lock").push_back(Ok(json!({
            "data": {"not_found": []}
        })));
        let provider = make_provider(api, false).await;
        let session = test_session(&provider, &["gmail"]);
        assert!(!session.offers("GMAIL_NOPE").await.expect("offers"));
        assert!(!session.offers("GMAIL_GONE").await.expect("offers"));
        assert!(session.offers("GMAIL_LIST_MESSAGES").await.expect("offers"));
    }

    #[tokio::test]
    async fn execute_failure_message_and_permission_classification() {
        let api = Arc::new(FakeApi::default());
        api.execute.lock().expect("lock").push_back(Ok(json!({
            "error": "boom",
            "logId": "log-1",
            "data": {"needed": "scope.read", "messages": []}
        })));
        api.execute.lock().expect("lock").push_back(Ok(json!({
            "error": "missing_scope for gmail.readonly",
            "data": {}
        })));
        let provider = make_provider(api, false).await;
        let session = test_session(&provider, &["gmail"]);
        let error = session
            .execute("GMAIL_LIST_MESSAGES", &Map::new(), None)
            .await
            .expect_err("must fail");
        assert_eq!(
            error.to_string(),
            "Composio could not complete GMAIL_LIST_MESSAGES: needed: scope.read; boom (Composio log log-1)"
        );
        let error = session
            .execute("GMAIL_LIST_MESSAGES", &Map::new(), None)
            .await
            .expect_err("must fail");
        assert!(
            matches!(error, IntegrationError::Permission(_)),
            "unexpected: {error}"
        );
    }

    #[tokio::test]
    async fn execute_slack_ok_false_and_download_rewrite() {
        let api = Arc::new(FakeApi::default());
        api.execute.lock().expect("lock").push_back(Ok(json!({
            "resultType": "completed",
            "data": {"ok": false, "error": "channel_missing"}
        })));
        api.execute.lock().expect("lock").push_back(Ok(json!({
            "resultType": "completed",
            "data": {"files": [{"s3url": "https://files.example.com/x.pdf", "name": "x.pdf"}]}
        })));
        let provider = make_provider(api, false).await;
        let slack = test_session(&provider, &["slack"]);
        let error = slack
            .execute("SLACK_POST_MESSAGE", &Map::new(), None)
            .await
            .expect_err("must fail");
        assert!(error.to_string().contains("channel_missing"));
        let gmail = test_session(&provider, &["gmail"]);
        let value = gmail
            .execute("GMAIL_LIST_MESSAGES", &Map::new(), None)
            .await
            .expect("execute succeeds");
        assert_eq!(value["data"]["files"][0]["$nodDownload"]["name"], "x.pdf");
    }

    #[tokio::test]
    async fn execute_outside_toolkit_never_calls_transport() {
        let api = Arc::new(FakeApi::default());
        let provider = make_provider(api.clone(), false).await;
        let session = test_session(&provider, &["gmail"]);
        let error = session
            .execute("SLACK_POST_MESSAGE", &Map::new(), None)
            .await
            .expect_err("must fail");
        assert!(error.to_string().contains("outside the connected apps"));
        assert_eq!(api.call_count("session_execute"), 0);
    }

    #[tokio::test]
    async fn authorize_flow_and_owner_guard() {
        let api = Arc::new(FakeApi::default());
        let browser = Arc::new(FakeBrowser::default());
        let provider = make_provider_with(api, true, Some(browser.clone())).await;
        let wrong_owner = provider
            .authorize("someone-else", "gmail", &callback_url())
            .await
            .expect_err("must fail");
        assert!(wrong_owner.to_string().contains("owner is unavailable"));
        let authorization = provider
            .authorize("owner-1", "gmail", &callback_url())
            .await
            .expect("authorize succeeds");
        assert_eq!(
            authorization.account_id,
            format!("pending_{}", "a".repeat(43))
        );
        assert!(
            authorization
                .verification_secret
                .is_some_and(|secret| secret.len() == 43)
        );
        let opened = browser.opened.lock().expect("browser lock");
        assert_eq!(opened.len(), 1);
        assert_eq!(opened[0].2.as_deref(), Some("Gmail"));
    }

    #[tokio::test]
    async fn session_authorize_requires_enabled_toolkit() {
        let api = Arc::new(FakeApi::default());
        let provider = make_provider(api, false).await;
        let session = test_session(&provider, &["gmail"]);
        let error = session
            .authorize("slack", &callback_url())
            .await
            .expect_err("must fail");
        assert!(error.to_string().contains("not available for connection"));
    }

    #[tokio::test]
    async fn create_session_uses_selected_accounts() {
        let api = Arc::new(FakeApi::default());
        api.session_create
            .lock()
            .expect("lock")
            .push_back(Ok(json!({ "sessionId": "sess-9" })));
        let provider = make_provider(api.clone(), true).await;
        let mut accounts = std::collections::BTreeMap::new();
        accounts.insert("gmail".to_string(), vec!["acct-1".to_string()]);
        accounts.insert("notion_mcp".to_string(), vec!["acct-2".to_string()]);
        let session = provider
            .create_session("owner-1", &accounts)
            .await
            .expect("session created");
        assert_eq!(session.id(), "sess-9");
        let bodies = api.create_bodies.lock().expect("bodies lock");
        assert_eq!(bodies[0]["toolkits"], json!(["gmail"]));
        assert_eq!(bodies[0]["connectedAccounts"]["gmail"], json!(["acct-1"]));
        assert!(bodies[0]["connectedAccounts"].get("notion_mcp").is_none());
    }

    #[tokio::test]
    async fn reconnect_rejected_when_auth_config_disabled() {
        let api = Arc::new(FakeApi::default());
        let provider = make_provider(api.clone(), true).await;
        let user_id = provider.core.proxy.user_id().expect("user id");
        api.retrieve.lock().expect("lock").push_back(Ok(json!({
            "id": "acct-1",
            "user_id": user_id,
            "toolkit": {"slug": "gmail"},
            "auth_config": {"id": "acfg1", "is_disabled": true}
        })));
        let error = provider
            .reconnect_account("owner-1", "gmail", "acct-1", &callback_url())
            .await
            .expect_err("must fail");
        assert!(
            error
                .to_string()
                .contains("sign-in configuration is unavailable")
        );
    }

    #[tokio::test]
    async fn inspect_inactive_account_skips_identity() {
        let api = Arc::new(FakeApi::default());
        api.retrieve.lock().expect("lock").push_back(Ok(json!({
            "status": "EXPIRED",
            "isDisabled": false,
            "toolkit": {"slug": "GMAIL"}
        })));
        let provider = make_provider(api.clone(), true).await;
        let outcome = provider
            .inspect_account("acct-1", "owner-1", false)
            .await
            .expect("inspect succeeds");
        assert!(!outcome.active);
        assert_eq!(outcome.service, "gmail");
        assert_eq!(outcome.account_name, None);
        assert_eq!(api.call_count("retrieve"), 1);
        assert!(
            !api.calls
                .lock()
                .expect("calls lock")
                .iter()
                .any(|entry| entry.starts_with("proxy_execute"))
        );
    }

    async fn make_poll_provider(api: Arc<FakeApi>) -> TestProvider {
        let (proxy, root) = make_proxy(None, false).await;
        TestProvider {
            provider: ComposioProvider::with_options(proxy, api, Some(Arc::new(|_| 0))),
            root,
        }
    }

    fn gmail_message(id: &str, thread_id: &str) -> Value {
        json!({
            "id": id,
            "threadId": thread_id,
            "internalDate": "1700000000000",
            "labelIds": ["INBOX"],
            "payload": {"headers": [
                {"name": "Subject", "value": "Hi"},
                {"name": "From", "value": "Ada <ada@example.com>"}
            ]}
        })
    }

    #[tokio::test]
    async fn poll_baseline_then_history_flow() {
        let api = Arc::new(FakeApi::default());
        api.proxy_execute
            .lock()
            .expect("lock")
            .push_back(proxy_ok(200, json!({ "historyId": "100" })));
        let provider = make_poll_provider(api.clone()).await;
        let baseline = provider
            .poll_inbox("acct-1", None)
            .await
            .expect("baseline poll");
        assert!(baseline.messages.is_empty());
        assert!(!baseline.has_more);
        let state: Value = serde_json::from_str(&baseline.cursor).expect("cursor json");
        assert_eq!(state["historyId"], "100");
        assert_eq!(state["pending"], json!([]));

        api.proxy_execute.lock().expect("lock").push_back(proxy_ok(
            200,
            json!({
                "historyId": "101",
                "history": [{"messagesAdded": [
                    {"message": {"id": "m1"}},
                    {"message": {"id": "m2"}}
                ]}]
            }),
        ));
        api.proxy_execute
            .lock()
            .expect("lock")
            .push_back(proxy_ok(200, gmail_message("m1", "t1")));
        api.proxy_execute
            .lock()
            .expect("lock")
            .push_back(proxy_ok(404, json!({ "error": "gone" })));
        let polled = provider
            .poll_inbox("acct-1", Some(baseline.cursor))
            .await
            .expect("history poll");
        assert_eq!(polled.messages.len(), 1);
        let message = &polled.messages[0];
        assert_eq!(message.id, "m1");
        assert_eq!(message.thread_id, "t1");
        assert_eq!(message.subject, "Hi");
        assert_eq!(message.sender, "Ada <ada@example.com>");
        assert_eq!(message.received_at, "2023-11-14T22:13:20.000Z");
        assert!(!polled.has_more);
        assert_eq!(polled.retry_after_ms, None);
        let state: Value = serde_json::from_str(&polled.cursor).expect("cursor json");
        assert_eq!(state["historyId"], "101");
        assert_eq!(state["pending"], json!([]));
    }

    #[tokio::test]
    async fn poll_retries_transient_then_succeeds() {
        let api = Arc::new(FakeApi::default());
        for _ in 0..2 {
            api.proxy_execute.lock().expect("lock").push_back(proxy_ok(
                503,
                json!({ "error": { "error": "service_unavailable" } }),
            ));
        }
        api.proxy_execute
            .lock()
            .expect("lock")
            .push_back(proxy_ok(200, json!({ "historyId": "7" })));
        let provider = make_poll_provider(api.clone()).await;
        let baseline = provider
            .poll_inbox("acct-1", None)
            .await
            .expect("baseline after retries");
        let state: Value = serde_json::from_str(&baseline.cursor).expect("cursor json");
        assert_eq!(state["historyId"], "7");
        let calls = api.calls.lock().expect("calls lock");
        assert_eq!(
            calls
                .iter()
                .filter(|entry| entry.starts_with("proxy_execute:"))
                .count(),
            3
        );
    }

    #[tokio::test]
    async fn poll_history_404_expires_cursor() {
        let api = Arc::new(FakeApi::default());
        api.proxy_execute
            .lock()
            .expect("lock")
            .push_back(proxy_ok(404, json!({ "error": "gone" })));
        let provider = make_poll_provider(api).await;
        let cursor = json!({
            "accountId": "acct-1", "historyId": "100", "pending": []
        })
        .to_string();
        let error = provider
            .poll_inbox("acct-1", Some(cursor))
            .await
            .expect_err("must expire");
        assert!(
            matches!(error, IntegrationError::InboxCursorExpired),
            "unexpected: {error}"
        );
    }

    #[tokio::test]
    async fn poll_defers_after_partial_consumption_on_budget() {
        let api = Arc::new(FakeApi::default());
        api.proxy_execute
            .lock()
            .expect("lock")
            .push_back(proxy_ok(200, gmail_message("m1", "t1")));
        api.proxy_execute.lock().expect("lock").push_back(proxy_ok(
            503,
            json!({ "error": { "error": "public_budget_exceeded" } }),
        ));
        let provider = make_poll_provider(api).await;
        let cursor = json!({
            "accountId": "acct-1",
            "historyId": "100",
            "pending": ["m1", "m2"]
        })
        .to_string();
        let polled = provider
            .poll_inbox("acct-1", Some(cursor))
            .await
            .expect("partial poll succeeds");
        assert_eq!(polled.messages.len(), 1);
        assert_eq!(polled.retry_after_ms, Some(300_000));
        assert!(polled.has_more);
        let state: Value = serde_json::from_str(&polled.cursor).expect("cursor json");
        assert_eq!(state["pending"], json!(["m2"]));
        assert_eq!(state["historyId"], "100");
    }

    #[test]
    fn identity_fields_extraction_cases() {
        let slack = identity_fields(&json!({ "user": "bob", "team": "acme" }), Some("slack"))
            .expect("slack identity");
        assert_eq!(slack.account_name.as_deref(), Some("bob · acme"));
        assert_eq!(slack.account_email, None);

        let nested = identity_fields(
            &json!({ "data": { "data": { "emailAddress": "ADA@Example.com", "displayName": "Ada" } } }),
            Some("gmail"),
        )
        .expect("nested identity");
        assert_eq!(nested.account_email.as_deref(), Some("ADA@Example.com"));
        assert_eq!(nested.account_name.as_deref(), Some("Ada"));

        let redacted = identity_fields(
            &json!({ "name": "[redacted]", "email": "a@b.co" }),
            Some("gmail"),
        )
        .expect("email identity");
        assert_eq!(redacted.account_name, None);
        assert_eq!(redacted.account_email.as_deref(), Some("a@b.co"));

        let outlook = identity_fields(
            &json!({ "mail": "o@b.co", "userPrincipalName": "u@b.co" }),
            Some("outlook"),
        )
        .expect("outlook identity");
        assert_eq!(outlook.account_email.as_deref(), Some("o@b.co"));

        assert!(
            identity_fields(&json!({ "error": "x", "email": "a@b.co" }), Some("gmail")).is_none()
        );
        assert!(identity_fields(&json!({ "id": "not-an-email" }), Some("gmail")).is_none());
    }

    #[test]
    fn tokenization_and_validators() {
        assert_eq!(js_split_words(""), vec![""]);
        assert_eq!(js_split_words("a, b"), vec!["a", "b"]);
        assert_eq!(js_split_words(" a "), vec!["", "a", ""]);
        assert_eq!(js_split_words("GMAIL_LIST"), vec!["gmail_list"]);

        assert_eq!(valid_display_name("  Ada  ").as_deref(), Some("Ada"));
        assert_eq!(valid_display_name("***"), None);
        assert_eq!(valid_display_name("<redacted>"), None);
        assert_eq!(valid_display_name("bad\u{200b}name"), None);

        assert!(valid_catalog_logo("https://logos.composio.dev/api/x-1"));
        assert!(valid_catalog_logo(
            "https://assets.composio.dev/logos/my-logo.PNG"
        ));
        assert!(!valid_catalog_logo("http://logos.composio.dev/api/x"));
        assert!(!valid_catalog_logo("https://logos.composio.dev/api/"));
        assert!(!valid_catalog_logo(
            "https://assets.composio.dev/logos/x.exe"
        ));
        assert!(!valid_catalog_logo("https://logos.composio.dev/api/x?y=1"));

        assert_eq!(utf16_slice("aé😀b", 0), "");
        assert_eq!(utf16_slice("aé😀b", 3), "aé");
        assert_eq!(utf16_slice("aé😀b", 4), "aé😀");
        assert_eq!(utf16_len("😀"), 2);
    }

    #[tokio::test]
    async fn poll_rejects_cursor_for_other_account() {
        let api = Arc::new(FakeApi::default());
        let provider = make_poll_provider(api.clone()).await;
        let cursor = json!({
            "accountId": "someone-else", "historyId": "100", "pending": []
        })
        .to_string();
        let error = provider
            .poll_inbox("acct-1", Some(cursor))
            .await
            .expect_err("must fail");
        assert!(error.to_string().contains("could not be checked"));
        assert!(
            !api.calls
                .lock()
                .expect("calls lock")
                .iter()
                .any(|entry| entry.starts_with("proxy_execute"))
        );
    }
}
