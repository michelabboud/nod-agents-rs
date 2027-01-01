//! Approvals lifecycle (port of `src/server/approvals.ts`):
//! persisted confirmation requests bound to their exact args
//! snapshot, chat/button answers, and execute-confirmed dispatch.
//! Execution itself is injected (`ActionExecutor`); composition
//! wires a `RoutingExecutor` over the concrete handlers. The
//! confirmed path claims `executing` only once an executor exists,
//! and action families without a wired handler fail closed as
//! not-run (row settled `expired`) instead of stranding.

use std::sync::Arc;

use serde_json::{Value, json};
use sqlx::{PgPool, Postgres, Row, Transaction};
use uuid::Uuid;

use tokio_util::sync::CancellationToken;

use crate::thread;

pub(crate) type Tx<'a> = Transaction<'a, Postgres>;

pub const TURN_LEASE_MS: i64 = 60_000;

pub fn withdrawn_sql(alias: &str) -> String {
    format!(
        "EXISTS(SELECT 1 FROM turns w WHERE w.owner_id={alias}.owner_id AND w.withdrawn \
         AND (w.id={alias}.turn_id OR w.message_id={alias}.id))"
    )
}

#[derive(Debug, Clone)]
pub struct ApprovalError {
    pub status: u16,
    pub message: String,
    pub not_run: bool,
}

impl ApprovalError {
    pub fn conflict(message: &str) -> Self {
        Self {
            status: 409,
            message: message.to_string(),
            not_run: false,
        }
    }
    pub fn conflict_not_run(message: &str) -> Self {
        Self {
            status: 409,
            message: message.to_string(),
            not_run: true,
        }
    }
    pub fn plain(message: &str) -> Self {
        Self {
            status: 500,
            message: message.to_string(),
            not_run: false,
        }
    }
    pub fn db(error: sqlx::Error) -> Self {
        Self::plain(&error.to_string())
    }
}

impl std::fmt::Display for ApprovalError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}
impl std::error::Error for ApprovalError {}

pub type ApprovalResult<T> = Result<T, ApprovalError>;

#[derive(Debug, Clone)]
pub enum ExecFailure {
    /// Nothing ran (upstream `error.notRun === true`).
    NotRun(String),
    Failed(String),
}

impl ExecFailure {
    pub fn message(&self) -> &str {
        match self {
            ExecFailure::NotRun(m) | ExecFailure::Failed(m) => m,
        }
    }
}

#[derive(Debug, Clone)]
pub struct ExecContext {
    pub thread_id: Uuid,
    pub turn_id: Uuid,
    pub source_message_id: Option<Uuid>,
    pub details: Option<Value>,
    pub expected_revision: Option<i32>,
    pub basis: Option<Value>,
    pub instruction_change: Option<Value>,
    /// The execution turn is a proactive/background turn: only
    /// `NOD_read_source` may run there (upstream executor guard).
    pub proactive: bool,
}

/// Executes a saved action snapshot. Phase 4 wires the agent tools;
/// until then composition supplies a stub that fails as not-run.
#[async_trait::async_trait]
pub trait ActionExecutor: Send + Sync {
    async fn execute(
        &self,
        action: &str,
        args: &Value,
        context: &ExecContext,
    ) -> Result<Value, ExecFailure>;
}

/// Upstream proactive-turn refusal (composition executor head):
/// background sessions may only read/prepare private work.
pub const PROACTIVE_REFUSAL: &str = "This background session can only read and prepare private work. \
     Start an ordinary request to take this action.";

pub fn proactive_refusal(action: &str, proactive: bool) -> Option<String> {
    (proactive && action != "NOD_read_source").then(|| PROACTIVE_REFUSAL.to_string())
}

/// Concrete `ActionExecutor` dispatch over per-family handlers
/// (upstream composition executor order, `composition.ts`):
/// proactive guard, site-read replay, computer actions, committing browser steps,
/// `NOD_vault_allow`, remaining `NOD_*` management actions, then
/// connected-app actions (managed toolkit, `CONNECTED_*`,
/// `LOCAL_FILES_*`, `mcp__*`). A family with no handler wired fails
/// closed as `NotRun` -- the action did not run -- so the approval
/// row settles `expired` and is never left in `executing`.
#[derive(Default)]
pub struct RoutingExecutor {
    pub computer: Option<Arc<dyn ActionExecutor>>,
    pub browser: Option<Arc<dyn ActionExecutor>>,
    pub site_read: Option<Arc<dyn ActionExecutor>>,
    pub vault: Option<Arc<dyn ActionExecutor>>,
    pub personal: Option<Arc<dyn ActionExecutor>>,
    pub apps: Option<Arc<dyn ActionExecutor>>,
}

#[async_trait::async_trait]
impl ActionExecutor for RoutingExecutor {
    async fn execute(
        &self,
        action: &str,
        args: &Value,
        context: &ExecContext,
    ) -> Result<Value, ExecFailure> {
        if let Some(message) = proactive_refusal(action, context.proactive) {
            return Err(ExecFailure::NotRun(message));
        }
        let (handler, family) = if is_site_read_approval(action, args) {
            (&self.site_read, "site read")
        } else if action.starts_with("COMPUTER_") {
            (&self.computer, "computer use")
        } else if action == "NOD_browser" {
            (&self.browser, "browser")
        } else if action == "NOD_vault_allow" {
            (&self.vault, "vault sign-in")
        } else if action.starts_with("NOD_") {
            (&self.personal, "Nod management")
        } else {
            (&self.apps, "connected app")
        };
        match handler {
            Some(handler) => handler.execute(action, args, context).await,
            None => Err(ExecFailure::NotRun(format!(
                "No executor is wired for {family} actions ({action}). The action did not run."
            ))),
        }
    }
}

fn browser_exec_error(error: nod_ports::BrowserError) -> ExecFailure {
    let message = error.to_string();
    // `Unavailable` (no binary/container) also provably ran
    // nothing, so it settles `expired` like `not_run` failures.
    let nothing_ran =
        error.not_run || matches!(error.code, nod_ports::BrowserErrorCode::Unavailable);
    if nothing_ran {
        if message.contains("did not run") {
            ExecFailure::NotRun(message)
        } else {
            ExecFailure::NotRun(format!("{message} The action did not run."))
        }
    } else {
        ExecFailure::Failed(message)
    }
}

pub(crate) const FETCH_CONTENT_ACTION: &str = "fetch_content";
pub(crate) const SITE_READ_UNVERIFIED: &str =
    "The owner's read rules could not be verified. This action did not contact the site.";
pub(crate) const SITE_READ_DENIED: &str =
    "The owner's read rules forbid this URL. This action did not contact the site.";
pub(crate) const SITE_READ_RULES_CHANGED: &str = "The owner's read rules changed since the confirmation was requested. This action did not contact the site.";

fn browser_navigation_kind(args: &Value) -> Option<&str> {
    args.get("step")
        .unwrap_or(args)
        .get("action")
        .and_then(Value::as_str)
        .filter(|action| matches!(*action, "open" | "reload" | "back" | "forward"))
}

pub(crate) fn is_site_read_approval(action: &str, args: &Value) -> bool {
    action == FETCH_CONTENT_ACTION
        || (action == "NOD_browser" && browser_navigation_kind(args).is_some())
}

pub(crate) fn parse_site_read_url(raw: &str) -> Result<url::Url, String> {
    if raw.chars().any(char::is_control) {
        return Err("A site URL cannot contain control characters.".into());
    }
    nod_providers::browser::validate_browser_url(raw).map_err(|error| error.to_string())
}

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct BrowserNavigationSnapshot {
    pub(crate) browser_id: Uuid,
    pub(crate) step: nod_ports::BrowserAction,
}

impl BrowserNavigationSnapshot {
    pub(crate) fn url(&self) -> Result<&str, String> {
        use nod_ports::BrowserActionKind::{Open, Reload};

        let url = match self.step.action {
            Open => self.step.url.as_deref(),
            Reload if self.step.url.is_none() && self.step.expect_origin.is_some() => {
                self.step.expect_url.as_deref()
            }
            _ => None,
        }
        .ok_or("The browser navigation has no bound destination URL.")?;
        let parsed = parse_site_read_url(url)?;
        if parsed.as_str() != url {
            return Err(
                "The browser destination URL did not match its saved canonical URL.".into(),
            );
        }
        if self.step.action == Reload
            && self.step.expect_origin.as_deref()
                != Some(parsed.origin().ascii_serialization().as_str())
        {
            return Err("The saved reload origin does not match its destination URL.".into());
        }
        Ok(url)
    }
}

pub(crate) fn parse_fetch_content_url(raw: &str) -> Result<url::Url, String> {
    let url = parse_site_read_url(raw)?;
    if url.port().is_some_and(|port| !matches!(port, 80 | 443)) {
        return Err(
            "Only public HTTP and HTTPS destinations on ports 80 or 443 are permitted.".into(),
        );
    }
    Ok(url)
}

fn fetch_content_url(args: &Value) -> Option<&str> {
    let object = args.as_object()?;
    let raw = object.get("url")?.as_str()?;
    let url = parse_fetch_content_url(raw).ok()?;
    (object.len() == 1 && url.as_str() == raw).then_some(raw)
}

pub(crate) async fn fetch_site_text(url: &str) -> Result<String, ExecFailure> {
    fetch_site_text_with(
        url,
        &nod_providers::public_web::SystemResolver,
        |url, address| async move {
            nod_providers::public_web::fetch_pinned(
                &url,
                &address,
                crate::thread::FETCH_CONTENT_MAX_BYTES,
                false,
                nod_providers::public_web::Purpose::Preview,
                crate::thread::FETCH_CONTENT_TIMEOUT,
            )
            .await
        },
    )
    .await
}

pub(crate) async fn fetch_site_text_with<Fut>(
    url: &str,
    resolver: &dyn nod_providers::public_web::AddressResolver,
    fetch: impl FnOnce(url::Url, String) -> Fut,
) -> Result<String, ExecFailure>
where
    Fut: std::future::Future<Output = Result<nod_providers::public_web::PublicResponse, String>>,
{
    let (url, address) = nod_providers::public_web::public_url(url, resolver)
        .await
        .map_err(ExecFailure::NotRun)?;
    let response = fetch(url, address).await.map_err(ExecFailure::Failed)?;
    let content_type = response
        .headers
        .get("content-type")
        .map(|value| value.to_lowercase())
        .unwrap_or_default();
    if !content_type.is_empty()
        && !content_type.starts_with("text/")
        && !content_type.contains("json")
        && !content_type.contains("html")
    {
        return Err(ExecFailure::Failed(format!(
            "fetch_content only returns text content. The site returned {content_type}."
        )));
    }
    Ok(String::from_utf8_lossy(&response.body).into_owned())
}

/// Recheck the saved owner's policy before any site access, after the approval is claimed.
pub struct SiteReadApprovalExecutor {
    pub trust: Arc<crate::trust::Trust>,
    pub computer: Option<Arc<dyn nod_ports::Computer>>,
}

impl SiteReadApprovalExecutor {
    async fn recheck(
        &self,
        action: &str,
        args: &Value,
        context: &ExecContext,
    ) -> Result<String, ExecFailure> {
        use crate::trust::{SiteReadVerdict, TrustBasis};

        if !matches!(
            context
                .basis
                .clone()
                .and_then(|value| serde_json::from_value(value).ok()),
            Some(TrustBasis::Approved)
        ) {
            return Err(ExecFailure::NotRun(
                "This site read has no claimed approval. The action did not run.".into(),
            ));
        }
        let check = self
            .trust
            .site_read(action, args)
            .await
            .map_err(|_| ExecFailure::NotRun(SITE_READ_UNVERIFIED.into()))?;
        if check.verdict == SiteReadVerdict::Deny {
            return Err(ExecFailure::NotRun(SITE_READ_DENIED.into()));
        }
        let approved_revision = context
            .details
            .as_ref()
            .and_then(|details| details.get("siteReadRulesRevision"))
            .and_then(Value::as_str);
        if approved_revision != Some(check.rules_revision.as_str()) {
            return Err(ExecFailure::NotRun(SITE_READ_RULES_CHANGED.into()));
        }
        Ok(check.rules_revision)
    }

    async fn replay_fetch<Fut>(
        &self,
        args: &Value,
        context: &ExecContext,
        fetch: impl FnOnce(String) -> Fut,
    ) -> Result<Value, ExecFailure>
    where
        Fut: std::future::Future<Output = Result<String, ExecFailure>>,
    {
        let url = fetch_content_url(args).ok_or_else(|| {
            ExecFailure::NotRun(
                "The saved fetch has no valid, exact URL. The action did not run.".into(),
            )
        })?;
        self.recheck(FETCH_CONTENT_ACTION, args, context).await?;
        let text = fetch(url.to_string()).await?;
        Ok(json!(nod_runtime::guard::bound_output(&text)))
    }
}

#[async_trait::async_trait]
impl ActionExecutor for SiteReadApprovalExecutor {
    async fn execute(
        &self,
        action: &str,
        args: &Value,
        context: &ExecContext,
    ) -> Result<Value, ExecFailure> {
        if let Some(message) = proactive_refusal(action, context.proactive) {
            return Err(ExecFailure::NotRun(message));
        }
        if action == FETCH_CONTENT_ACTION {
            return self
                .replay_fetch(
                    args,
                    context,
                    |url| async move { fetch_site_text(&url).await },
                )
                .await;
        }
        if action != "NOD_browser" {
            return Err(ExecFailure::NotRun(
                "Unknown site-read action. The action did not run.".into(),
            ));
        }
        let snapshot: BrowserNavigationSnapshot =
            serde_json::from_value(args.clone()).map_err(|_| {
                ExecFailure::NotRun(
                    "Invalid browser navigation snapshot. The action did not run.".into(),
                )
            })?;
        let url = snapshot.url().map_err(ExecFailure::NotRun)?;
        let Some(computer) = &self.computer else {
            return Err(ExecFailure::NotRun(
                "The browser engine is unavailable. The action did not run.".into(),
            ));
        };
        let policy_args = browser_navigation_policy_args(snapshot.step.action, url);
        let revision = self.recheck(action, &policy_args, context).await?;
        let browser_id = snapshot.browser_id.to_string();
        let signal = CancellationToken::new();
        if snapshot.step.action == nod_ports::BrowserActionKind::Reload {
            let current = computer
                .current_page(&browser_id, None, signal.clone())
                .await
                .map_err(|error| {
                    ExecFailure::NotRun(format!(
                        "Could not verify the reload target: {error}. The action did not run."
                    ))
                })?;
            snapshot
                .step
                .expectations()
                .check(&current.origin, &current.url, current.target.as_deref())
                .map_err(browser_exec_error)?;
            if !self
                .trust
                .site_read_rules_match(&revision)
                .await
                .map_err(|_| ExecFailure::NotRun(SITE_READ_UNVERIFIED.into()))?
            {
                return Err(ExecFailure::NotRun(SITE_READ_RULES_CHANGED.into()));
            }
        }
        let observation = computer
            .act(&browser_id, &snapshot.step, signal)
            .await
            .map_err(browser_exec_error)?;
        Ok(
            json!({ "text": nod_runtime::guard::bound_output(&observation.text), "url": observation.url }),
        )
    }
}

pub(crate) fn browser_navigation_policy_args(
    kind: nod_ports::BrowserActionKind,
    url: &str,
) -> Value {
    json!({ "action": kind, "url": url })
}

/// Confirmed `NOD_browser` replay (Slice 8 Part B; upstream
/// `replayBrowserStep`): re-reads the current page through the
/// Part A `Computer` port and requires equality with the
/// approved `BrowserPage` snapshot, re-asserts the step's
/// `expect*` binding, and only then dispatches the step. Any
/// mismatch, malformed snapshot, or engine-reported target
/// change fails closed as `NotRun` (`browser_target_changed`)
/// so the row settles `expired`, never `uncertain` or retried.
/// Snapshot shape: `{"browserId": str, "page": BrowserPage,
/// "step": BrowserAction}` (the server registry builds it at
/// approval time; `browserId` falls back to the thread id).
/// Wired into [`RoutingExecutor::browser`] by the composition
/// root; with no computer wired the routing slot stays `None`
/// and fails closed `NotRun` as before.
pub struct BrowserApprovalExecutor {
    pub computer: Arc<dyn nod_ports::Computer>,
}

#[async_trait::async_trait]
impl ActionExecutor for BrowserApprovalExecutor {
    async fn execute(
        &self,
        action: &str,
        args: &Value,
        context: &ExecContext,
    ) -> Result<Value, ExecFailure> {
        if action != "NOD_browser" {
            return Err(ExecFailure::NotRun(format!(
                "BrowserApprovalExecutor only runs NOD_browser actions ({action}). The action did not run."
            )));
        }
        if let Some(message) = proactive_refusal(action, context.proactive) {
            return Err(ExecFailure::NotRun(message));
        }
        let browser_id = args
            .get("browserId")
            .and_then(Value::as_str)
            .filter(|id| !id.trim().is_empty())
            .map(str::to_string)
            .unwrap_or_else(|| context.thread_id.to_string());
        let not_run = |what: &str, detail: &dyn std::fmt::Display| {
            ExecFailure::NotRun(format!(
                "Invalid {what} in approval snapshot: {detail}. The action did not run."
            ))
        };
        let step: nod_ports::BrowserAction =
            serde_json::from_value(args.get("step").cloned().unwrap_or_else(|| args.clone()))
                .map_err(|error| not_run("browser step", &error))?;
        if matches!(
            step.action,
            nod_ports::BrowserActionKind::Open
                | nod_ports::BrowserActionKind::Reload
                | nod_ports::BrowserActionKind::Back
                | nod_ports::BrowserActionKind::Forward
        ) {
            return Err(ExecFailure::NotRun(
                "Browser navigation requires a site-read check. The action did not run.".into(),
            ));
        }
        let approved_page: nod_ports::BrowserPage =
            serde_json::from_value(args.get("page").cloned().unwrap_or(Value::Null))
                .map_err(|error| not_run("browser page", &error))?;
        let signal = CancellationToken::new();
        let current = self
            .computer
            .current_page(&browser_id, Some(&step), signal.clone())
            .await
            .map_err(browser_exec_error)?;
        if current != approved_page {
            return Err(ExecFailure::NotRun(
                "browser_target_changed: the browser page no longer matches the approved \
                 step. The action did not run."
                    .to_string(),
            ));
        }
        step.expectations()
            .check(&current.origin, &current.url, current.target.as_deref())
            .map_err(browser_exec_error)?;
        let observation = self
            .computer
            .act(&browser_id, &step, signal)
            .await
            .map_err(browser_exec_error)?;
        Ok(json!({ "text": observation.text, "url": observation.url }))
    }
}

/// Confirmed `NOD_vault_allow` execution (Slice 9 Part B;
/// upstream `vaultAccess.allow`, `vault-access.ts`): validates
/// the approved `{origin, kind?, itemId?}` args strictly,
/// canonicalizes the origin, and returns the approved message.
/// Execution itself stays in vault fill — approving access
/// never enters a credential ("No credential entry has run").
/// Malformed args or an origin that fails canonicalization
/// fail closed as `NotRun` (row settles `expired`). Wired
/// into [`RoutingExecutor::vault`] unconditionally: the
/// handler is pure validation over the Part A vault crypto
/// module and needs no key store or engine.
pub struct VaultApprovalExecutor;

#[async_trait::async_trait]
impl ActionExecutor for VaultApprovalExecutor {
    async fn execute(
        &self,
        action: &str,
        args: &Value,
        context: &ExecContext,
    ) -> Result<Value, ExecFailure> {
        if action != "NOD_vault_allow" {
            return Err(ExecFailure::NotRun(format!(
                "VaultApprovalExecutor only runs NOD_vault_allow actions ({action}). The action did not run."
            )));
        }
        if let Some(message) = proactive_refusal(action, context.proactive) {
            return Err(ExecFailure::NotRun(message));
        }
        let not_run = |what: &str| {
            ExecFailure::NotRun(format!(
                "Invalid {what} in approval snapshot. The action did not run."
            ))
        };
        let Some(object) = args.as_object() else {
            return Err(not_run("vault approval args"));
        };
        if object
            .keys()
            .any(|key| !matches!(key.as_str(), "origin" | "kind" | "itemId"))
        {
            return Err(not_run("vault approval args"));
        }
        let origin = object
            .get("origin")
            .and_then(Value::as_str)
            .filter(|origin| !origin.is_empty() && origin.len() <= 2048)
            .ok_or_else(|| not_run("vault approval origin"))?;
        if let Some(kind) = object.get("kind")
            && kind.as_str() != Some("sign_in")
        {
            return Err(not_run("vault approval kind"));
        }
        if let Some(item_id) = object.get("itemId")
            && item_id.as_str().is_none_or(|id| id.len() > 100)
        {
            return Err(not_run("vault approval itemId"));
        }
        let exact = crate::vault::credential_origin(origin)
            .map_err(|error| ExecFailure::NotRun(format!("{error} The action did not run.")))?;
        let host = url::Url::parse(&exact)
            .map(|url| url.host_str().unwrap_or("").to_string())
            .unwrap_or_default();
        Ok(json!({
            "allowed": true,
            "website": exact,
            "message": format!(
                "Access to {host} is approved. No credential entry has run. \
                 Take a fresh snapshot and call the tool again."
            ),
        }))
    }
}

fn workspace_exec_error(error: nod_ports::WorkspaceError) -> ExecFailure {
    let message = error.to_string();
    // Mirror `browser_exec_error`: proven-not-run failures
    // (binding mismatches, no engine) settle `expired`; a
    // command whose stop cannot be confirmed stays `Failed`
    // (uncertain) exactly like an uncertain browser action.
    let nothing_ran =
        error.not_run || matches!(error.code, nod_ports::WorkspaceErrorCode::Unavailable);
    if nothing_ran {
        if message.contains("did not run") {
            ExecFailure::NotRun(message)
        } else {
            ExecFailure::NotRun(format!("{message} The action did not run."))
        }
    } else {
        ExecFailure::Failed(message)
    }
}

/// Write `bytes` to an already-confined absolute `path` over
/// `exec` (upstream sandbox `writeWorkspaceFile` shape):
/// parent `mkdir -p`, chunked stdin into a UUID temp file in
/// the target directory, then an atomic replace that refuses
/// to overwrite a directory and preserves an existing file's
/// mode. Failures clean up the temp file best-effort.
async fn write_workspace_bytes(
    session: &Arc<dyn nod_ports::WorkspaceSession>,
    path: &str,
    text: &str,
    cancel: &CancellationToken,
) -> Result<(), ExecFailure> {
    let quote = nod_runtime::executor::shell_quote;
    let exec = |script: String, input: Option<String>| {
        let session = session.clone();
        let cancel = cancel.clone();
        async move {
            session
                .exec(
                    &script,
                    &nod_ports::WorkspaceExecOptions {
                        input,
                        ..Default::default()
                    },
                    cancel,
                )
                .await
                .map_err(workspace_exec_error)
        }
    };
    let parent = path.rsplit_once('/').map(|(dir, _)| dir).unwrap_or("/");
    let parent = if parent.is_empty() { "/" } else { parent };
    let mkdir = exec(format!("mkdir -p -- {}", quote(parent)), None).await?;
    if mkdir.exit_code != 0 {
        return Err(ExecFailure::Failed(format!(
            "Could not create {parent}. The workspace write did not complete."
        )));
    }
    let name = path.rsplit('/').next().unwrap_or(path);
    let temporary = format!("{parent}/.{name}.{}.tmp", Uuid::new_v4());
    // Chunk stdin at char boundaries (exec input is text);
    // empty content still creates the temp file exactly once.
    let step = 512 * 1024;
    let mut chunks: Vec<&str> = Vec::new();
    let mut offset = 0usize;
    loop {
        let mut end = (offset + step).min(text.len());
        while end < text.len() && !text.is_char_boundary(end) {
            end += 1;
        }
        chunks.push(&text[offset..end]);
        offset = end;
        if offset >= text.len() {
            break;
        }
    }
    if chunks.is_empty() {
        chunks.push("");
    }
    for (index, chunk) in chunks.iter().enumerate() {
        let script = if index == 0 {
            format!("cat > {}", quote(&temporary))
        } else {
            format!("cat >> {}", quote(&temporary))
        };
        let written = exec(script, Some((*chunk).to_string())).await;
        let failed = match &written {
            Ok(result) => result.exit_code != 0,
            Err(_) => true,
        };
        if failed {
            let _ = exec(format!("rm -f -- {}", quote(&temporary)), None).await;
            return match written {
                Ok(_) => Err(ExecFailure::Failed(format!(
                    "Could not write {path}. The workspace write did not complete."
                ))),
                Err(error) => Err(error),
            };
        }
    }
    let replace = format!(
        "[ ! -d {path_q} ] && {{ [ ! -e {path_q} ] || chmod --reference={path_q} {temp_q} 2>/dev/null; mv -f -- {temp_q} {path_q}; }}",
        path_q = quote(path),
        temp_q = quote(&temporary),
    );
    let replaced = exec(replace, None).await?;
    if replaced.exit_code != 0 {
        let _ = exec(format!("rm -f -- {}", quote(&temporary)), None).await;
        return Err(ExecFailure::Failed(format!(
            "Could not write {path}. The workspace write did not complete."
        )));
    }
    Ok(())
}

/// Confirmed `NOD_workspace_command` replay (Slice 9 Part B;
/// upstream trust-policy action for exact sandbox commands):
/// re-confines the approved snapshot (`tool`, `command` /
/// `path` + `content` / edits, optional `cwd` and
/// `timeoutSeconds`) under the thread's workspace session and
/// only then executes it over `exec`. Any confinement escape,
/// malformed snapshot, or stale edit target fails closed as
/// `NotRun` (`workspace_target_changed` for stale bindings) so
/// the row settles `expired`, never retried. Wired into
/// [`RoutingExecutor::personal`]; every other `NOD_*`
/// management action keeps the fail-closed `NotRun` default
/// until the personal-service slice wires `manage` (upstream
/// semantics for those families are not pinned to Rust
/// services in this slice's research).
/// Parse the server-stamped bot snapshot (`{id, uid}`) off a
/// workspace-command approval (slice 6G): absent/null is the
/// shared-node replay; anything malformed (bad uuid, uid out
/// of range, wrong types) refuses the replay as not-run.
fn bot_account_arg(
    value: Option<&Value>,
) -> Result<Option<nod_ports::computer::BotAccount>, String> {
    let Some(value) = value.filter(|value| !value.is_null()) else {
        return Ok(None);
    };
    let invalid = || "Invalid bot in approval snapshot. The action did not run.".to_string();
    let Some(object) = value.as_object() else {
        return Err(invalid());
    };
    let id = object
        .get("id")
        .and_then(Value::as_str)
        .and_then(|text| Uuid::parse_str(text).ok())
        .ok_or_else(invalid)?;
    let uid = object
        .get("uid")
        .and_then(Value::as_u64)
        .and_then(|uid| u32::try_from(uid).ok())
        .ok_or_else(invalid)?;
    nod_ports::computer::BotAccount { id, uid }
        .validate()
        .map(Some)
        .map_err(|_| invalid())
}

pub struct WorkspaceApprovalExecutor {
    pub workspace: Arc<dyn nod_ports::Workspace>,
    /// Host workspace root (`<data_root>/workspaces`); `open`
    /// requires the exact `<root>/<threadId>` binding (Part A).
    pub workspace_root: std::path::PathBuf,
}

#[async_trait::async_trait]
impl ActionExecutor for WorkspaceApprovalExecutor {
    async fn execute(
        &self,
        action: &str,
        args: &Value,
        context: &ExecContext,
    ) -> Result<Value, ExecFailure> {
        if action != "NOD_workspace_command" {
            return Err(ExecFailure::NotRun(format!(
                "No executor is wired for Nod management actions ({action}). The action did not run."
            )));
        }
        if let Some(message) = proactive_refusal(action, context.proactive) {
            return Err(ExecFailure::NotRun(message));
        }
        let not_run = |what: &str| {
            ExecFailure::NotRun(format!(
                "Invalid {what} in approval snapshot. The action did not run."
            ))
        };
        let tool = args.get("tool").and_then(Value::as_str).unwrap_or("bash");
        if !matches!(tool, "bash" | "write" | "edit") {
            return Err(not_run("workspace command tool"));
        }
        // Owning bot (slice 6G drift substitution: this executor
        // is the real home of the committing workspace `open`;
        // the server stamps the validated `{id, uid}` snapshot
        // at dispatch, the replay re-validates it here and
        // opens the bot's uid-owned session — malformed values
        // fail closed as not-run, never as the `node` user).
        let bot = match bot_account_arg(args.get("bot")) {
            Ok(bot) => bot,
            Err(message) => return Err(ExecFailure::NotRun(message)),
        };
        let cancel = CancellationToken::new();
        let thread_id = context.thread_id.to_string();
        let workspace_path = self.workspace_root.join(&thread_id);
        let session = self
            .workspace
            .open_bot(&thread_id, &workspace_path, cancel.clone(), bot)
            .await
            .map_err(workspace_exec_error)?;
        let base = session.path().to_string();
        let confine = |path: &str| {
            nod_runtime::executor::confine_workspace_path(&base, path).map_err(|message| {
                ExecFailure::NotRun(format!(
                    "workspace_target_changed: {message} The action did not run."
                ))
            })
        };
        match tool {
            "bash" => {
                let command = args
                    .get("command")
                    .and_then(Value::as_str)
                    .filter(|command| !command.is_empty())
                    .ok_or_else(|| not_run("workspace command"))?;
                let cwd = match args.get("cwd").and_then(Value::as_str) {
                    Some(cwd) => confine(cwd)?,
                    None => base.clone(),
                };
                // The workspace transport budgets cleanup separately.
                let timeout_ms = workspace_timeout_seconds(args)
                    .checked_mul(1000)
                    .ok_or_else(|| not_run("workspace command timeout"))?;
                let script = workspace_bash_script(&cwd, command);
                let options = nod_ports::WorkspaceExecOptions {
                    timeout_ms: Some(timeout_ms),
                    session_notice: true,
                    ..Default::default()
                };
                let result = session
                    .exec(&script, &options, cancel)
                    .await
                    .map_err(workspace_exec_error)?;
                let mut output = String::from_utf8_lossy(&result.stdout).into_owned();
                output.push_str(&String::from_utf8_lossy(&result.stderr));
                Ok(json!({ "exitCode": result.exit_code, "output": output }))
            }
            "write" => {
                let path = args
                    .get("path")
                    .and_then(Value::as_str)
                    .ok_or_else(|| not_run("workspace write path"))?;
                let confined = confine(path)?;
                let content = args
                    .get("content")
                    .or_else(|| args.get("text"))
                    .and_then(Value::as_str)
                    .ok_or_else(|| not_run("workspace write content"))?;
                write_workspace_bytes(&session, &confined, content, &cancel).await?;
                Ok(json!({ "exitCode": 0, "output": "", "path": confined }))
            }
            _ => {
                let path = args
                    .get("path")
                    .and_then(Value::as_str)
                    .ok_or_else(|| not_run("workspace edit path"))?;
                let confined = confine(path)?;
                let edits: Vec<(String, String)> =
                    if let Some(list) = args.get("edits").and_then(Value::as_array) {
                        let mut parsed = Vec::new();
                        for edit in list {
                            let old = edit
                                .get("oldText")
                                .and_then(Value::as_str)
                                .ok_or_else(|| not_run("workspace edit oldText"))?;
                            let new = edit
                                .get("newText")
                                .and_then(Value::as_str)
                                .ok_or_else(|| not_run("workspace edit newText"))?;
                            parsed.push((old.to_string(), new.to_string()));
                        }
                        parsed
                    } else {
                        let old = args
                            .get("oldText")
                            .and_then(Value::as_str)
                            .ok_or_else(|| not_run("workspace edit oldText"))?;
                        let new = args
                            .get("newText")
                            .and_then(Value::as_str)
                            .ok_or_else(|| not_run("workspace edit newText"))?;
                        vec![(old.to_string(), new.to_string())]
                    };
                let options = nod_ports::WorkspaceExecOptions {
                    timeout_ms: Some(600_000),
                    ..Default::default()
                };
                let read = session
                    .exec(
                        &format!("cat -- {}", nod_runtime::executor::shell_quote(&confined)),
                        &options,
                        cancel.clone(),
                    )
                    .await
                    .map_err(workspace_exec_error)?;
                if read.exit_code != 0 {
                    return Err(ExecFailure::Failed(format!(
                        "File not found or not readable: {path}"
                    )));
                }
                let mut text = String::from_utf8_lossy(&read.stdout).into_owned();
                for (old, new) in &edits {
                    if text.matches(old.as_str()).count() != 1 {
                        return Err(ExecFailure::NotRun(
                            "workspace_target_changed: the edit text no longer matches \
                             exactly once. The action did not run."
                                .to_string(),
                        ));
                    }
                    text = text.replacen(old, new, 1);
                }
                write_workspace_bytes(&session, &confined, &text, &cancel).await?;
                Ok(json!({ "exitCode": 0, "output": "", "path": confined }))
            }
        }
    }
}

/// Preflight revalidation before a snapshot runs (upstream
/// `preflight` hook: file freshness, schedule revision, ...).
#[async_trait::async_trait]
pub trait ApprovalPreflight: Send + Sync {
    async fn preflight(
        &self,
        pool: &PgPool,
        owner_id: &str,
        action: &str,
        args: &Value,
        expected_revision: Option<i32>,
    ) -> Result<(), String>;
}

#[derive(Debug, Clone)]
pub struct NoopPreflight;

#[async_trait::async_trait]
impl ApprovalPreflight for NoopPreflight {
    async fn preflight(
        &self,
        _pool: &PgPool,
        _owner_id: &str,
        _action: &str,
        _args: &Value,
        _expected_revision: Option<i32>,
    ) -> Result<(), String> {
        Ok(())
    }
}

#[derive(Debug, Clone)]
pub struct ApprovalDescription {
    pub turn_id: Uuid,
    pub thread_id: Uuid,
    pub channel: Option<String>,
    pub action: String,
    pub args: Value,
    pub details: Option<Value>,
    pub work: Option<ApprovalWork>,
}

#[derive(Debug, Clone)]
pub struct ApprovalWork {
    pub kind: String,
    pub title: String,
    pub owner_request: Option<String>,
}

#[derive(Debug, Clone)]
pub struct Presentation {
    pub question: String,
    pub card_question: Option<String>,
    pub action_label: Option<String>,
    pub decline: Option<String>,
}

/// Confirmation wording (upstream `describe` hook, an LLM call in
/// production composition). The static presenter mirrors the
/// deterministic title/content rules from action-presentation.ts.
#[async_trait::async_trait]
pub trait ConfirmationPresenter: Send + Sync {
    async fn present(&self, description: &ApprovalDescription) -> Result<Presentation, String>;
}

#[derive(Debug, Clone, Default)]
pub struct StaticPresenter;

#[async_trait::async_trait]
impl ConfirmationPresenter for StaticPresenter {
    async fn present(&self, description: &ApprovalDescription) -> Result<Presentation, String> {
        let title = approval_title(&description.action).title;
        let mut question = format!("Approve this action? {title}");
        if requires_complete_operation_question(&description.action) {
            question = render_approval_question(question, description)?;
        }
        Ok(Presentation {
            question,
            card_question: None,
            action_label: Some(title),
            decline: None,
        })
    }
}

/// Plain-chat approval classifier (upstream `interpret`).
#[async_trait::async_trait]
pub trait AnswerInterpreter: Send + Sync {
    async fn interpret(&self, reply: &str) -> Option<bool>;
}

#[derive(Debug, Clone)]
pub struct RepeatInput {
    pub action: String,
    pub args: Value,
    pub reply: String,
    pub question: String,
}

/// Repeat-request classifier: 'new' | 'same' | 'uncertain'.
#[async_trait::async_trait]
pub trait RepeatClassifier: Send + Sync {
    async fn classify(&self, input: &RepeatInput) -> Result<&'static str, (String, Option<u16>)>;
}

// ---------------------------------------------------------------------------
// Presentation titles (action-presentation.ts approvalTitle/Content).
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct ApprovalTitle {
    pub title: String,
    pub app: String,
    pub slug: String,
}

const NOD_ACTIONS: &[(&str, &str)] = &[
    ("NOD_browser", "Continue in the browser"),
    ("NOD_workspace_command", "Run a workspace command"),
    ("NOD_vault_allow", "Use a saved sign-in"),
    ("NOD_limits_update", "Change spending limits"),
    ("NOD_skill_add", "Add a skill"),
    ("NOD_bug_report_send", "Send a bug report to the Nod team"),
    ("NOD_model_select", "Change the model"),
    ("NOD_notification_preferences_update", "Change Nod settings"),
    ("NOD_schedule_pause", "Pause a schedule"),
    ("NOD_schedule_cancel", "Pause a schedule"),
    ("NOD_schedule_create", "Create a schedule"),
    ("NOD_schedule_", "Change a schedule"),
    ("NOD_bot_create", "Add a bot"),
    ("NOD_bot_update", "Change a bot"),
    ("NOD_bot_delete", "Delete a bot"),
    ("NOD_memory_", "Change memory"),
    ("NOD_rules", "Change your rules"),
    ("NOD_", "Change a Nod setting"),
];

pub fn action_title(action: &str) -> (String, String) {
    if action == FETCH_CONTENT_ACTION {
        return (String::new(), "Fetch a web page".to_string());
    }
    if action == "NOD_read_source" {
        return (String::new(), "Read source observations".to_string());
    }
    if action == "CONNECTED_HTTP" {
        return (String::new(), "Call a connected API".to_string());
    }
    if action == "CONNECTED_MCP_CALL" {
        return (String::new(), "Run a tool on a connected app".to_string());
    }
    if action == "CONNECTED_CLI" {
        return (
            String::new(),
            "Run a connected command line tool".to_string(),
        );
    }
    if let Some(rest) = action.strip_prefix("LOCAL_FILES_") {
        return (
            "Local files".to_string(),
            rest.replace('_', " ").to_lowercase(),
        );
    }
    const APPS: &[(&str, &str)] = &[
        ("GMAIL", "Gmail"),
        ("GOOGLECALENDAR", "Google Calendar"),
        ("GOOGLESHEETS", "Google Sheets"),
        ("GOOGLEDOCS", "Google Docs"),
        ("GOOGLEDRIVE", "Google Drive"),
        ("SLACK", "Slack"),
        ("NOTION", "Notion"),
        ("LINEAR", "Linear"),
        ("COMPUTER", "Computer use"),
    ];
    let mut parts = action.split('_');
    let app_key = parts.next().unwrap_or("");
    let app = APPS
        .iter()
        .find(|(k, _)| *k == app_key)
        .map(|(_, v)| v.to_string())
        .unwrap_or_else(|| {
            let mut chars = app_key.chars();
            match chars.next() {
                Some(first) => first.to_string() + &chars.as_str().to_lowercase(),
                None => String::new(),
            }
        });
    (app, parts.collect::<Vec<_>>().join(" ").to_lowercase())
}

pub fn approval_title(action: &str) -> ApprovalTitle {
    if action == "GMAIL_DELETE_MESSAGE" {
        return ApprovalTitle {
            title: "Delete an email permanently".to_string(),
            app: "Gmail".to_string(),
            slug: "gmail".to_string(),
        };
    }
    if action == "GMAIL_DELETE_DRAFT" {
        return ApprovalTitle {
            title: "Delete an unsent draft permanently".to_string(),
            app: "Gmail".to_string(),
            slug: "gmail".to_string(),
        };
    }
    if let Some((_, title)) = NOD_ACTIONS
        .iter()
        .find(|(prefix, _)| action.starts_with(prefix))
    {
        return ApprovalTitle {
            title: title.to_string(),
            app: String::new(),
            slug: String::new(),
        };
    }
    let mcp = action.starts_with("mcp__");
    let (app, label) = if mcp {
        let label = action
            .split("__")
            .skip(2)
            .collect::<Vec<_>>()
            .join(" ")
            .split(|c: char| c == '_' || c.is_whitespace())
            .filter(|p| !p.is_empty())
            .collect::<Vec<_>>()
            .join(" ");
        (String::new(), label)
    } else {
        action_title(action)
    };
    let title = if label.is_empty() {
        "Run an action".to_string()
    } else {
        let mut chars = label.chars();
        match chars.next() {
            Some(first) => first.to_uppercase().collect::<String>() + chars.as_str(),
            None => label.clone(),
        }
    };
    if mcp || action.starts_with("CONNECTED_") {
        return ApprovalTitle {
            title,
            app: String::new(),
            slug: String::new(),
        };
    }
    ApprovalTitle {
        slug: action.split('_').next().unwrap_or("").to_lowercase(),
        title,
        app,
    }
}

fn workspace_timeout_seconds(args: &Value) -> u64 {
    const DEFAULT_SECONDS: u64 = 3540;
    args.get("timeoutSeconds")
        .and_then(Value::as_u64)
        .unwrap_or(DEFAULT_SECONDS)
        .max(1)
}

const CARD_FIELD_CHARS: usize = 500;
const CARD_BODY_CHARS: usize = 4000;

fn set_card_body(card: &mut Value, text: &str) {
    let mut chars = text.chars();
    card["body"] = json!(chars.by_ref().take(CARD_BODY_CHARS).collect::<String>());
    if chars.next().is_some() {
        card["bodyCut"] = json!(true);
    }
}

/// The executor uses the same action for shell commands, writes and edits.
/// Keep whitespace in the snapshot intact, including trailing spaces in paths.
fn workspace_content(args: &Value) -> Value {
    let tool = args.get("tool").and_then(Value::as_str).unwrap_or("bash");
    match tool {
        "write" | "edit" => json!({"fields": [
            {"label": "Operation", "value": tool},
            {"label": "Path", "value": args["path"]},
        ]}),
        "bash" => {
            let command = args["command"].as_str().unwrap_or_default();
            let cwd = args["cwd"].as_str().unwrap_or("Workspace root");
            let long = command.chars().nth(CARD_FIELD_CHARS).is_some();
            let mut fields = Vec::new();
            if !long {
                fields.push(json!({"label": "Command", "value": command}));
            }
            fields.push(json!({"label": "Working directory", "value": cwd}));
            fields.push(json!({"label": "Timeout (seconds)", "value": workspace_timeout_seconds(args).to_string()}));
            let mut card = json!({"fields": fields});
            if long {
                card["body"] = json!(command);
            }
            card
        }
        _ => json!({}),
    }
}

/// Render the same page and step that BrowserApprovalExecutor checks on replay.
fn browser_content(args: &Value) -> Value {
    let (page, step) = (&args["page"], &args["step"]);
    let (Some(origin), Some(action)) = (page["origin"].as_str(), step["action"].as_str()) else {
        return json!({});
    };
    if origin.is_empty() || action.is_empty() {
        return json!({});
    }
    let mut fields = vec![
        json!({"label": "Site", "value": origin}),
        json!({"label": "Action", "value": action}),
    ];
    if let Some(url) = page["url"].as_str().filter(|url| *url != origin) {
        fields.push(json!({"label": "Page", "value": url}));
    }
    for (key, label) in [("controls", "Controls"), ("dropTarget", "Drop target")] {
        if let Some(controls) = page[key].as_array() {
            let names: Vec<_> = controls
                .iter()
                .filter_map(|control| {
                    Some(format!(
                        "{} {}",
                        control["role"].as_str()?,
                        control["name"].as_str()?
                    ))
                })
                .collect();
            if !names.is_empty() {
                fields.push(json!({"label": label, "value": names.join(", ")}));
            }
        }
    }
    let submits = &page["submits"];
    if let (Some(method), Some(to)) = (submits["method"].as_str(), submits["to"].as_str()) {
        fields.push(json!({"label": "Form submission", "value": format!("{method} {to}")}));
    } else if submits.is_string() {
        fields.push(json!({"label": "Form submission", "value": "Destination unknown"}));
    }
    if let Some(dialog) = page["dialog"].as_str() {
        fields.push(json!({"label": "Dialog", "value": dialog}));
    }
    for (key, label) in [
        ("selector", "Selector"),
        ("targetSelector", "Target selector"),
        ("text", "Value"),
        ("key", "Key"),
        ("script", "Script"),
        ("x", "X coordinate"),
        ("y", "Y coordinate"),
        ("points", "Gesture points"),
        ("durationMs", "Duration (milliseconds)"),
    ] {
        if let Some(value) = step.get(key).filter(|value| !value.is_null()) {
            let text = value
                .as_str()
                .map_or_else(|| value.to_string(), str::to_string);
            fields.push(json!({"label": label, "value": text}));
        }
    }
    json!({"fields": fields})
}

/// Fields and body shared by the approval card and deterministic question.
pub fn approval_content(action: &str, args: &Value) -> Value {
    if action == FETCH_CONTENT_ACTION {
        return match fetch_content_url(args) {
            Some(url) => json!({"fields": [{"label": "URL", "value": url}]}),
            None => json!({}),
        };
    }
    if action == "NOD_workspace_command" {
        return workspace_content(args);
    }
    if action == "NOD_browser" {
        if let Some(kind) = browser_navigation_kind(args) {
            return serde_json::from_value::<BrowserNavigationSnapshot>(args.clone())
                .ok()
                .and_then(|snapshot| {
                    snapshot.url().ok().map(|url| {
                        json!({"fields": [
                            {"label": "Action", "value": kind},
                            {"label": "URL", "value": url},
                        ]})
                    })
                })
                .unwrap_or_else(|| json!({}));
        }
        return browser_content(args);
    }
    if action.starts_with("NOD_") || action.starts_with("CONNECTED_") || action.starts_with("mcp__")
    {
        return json!({});
    }
    let Some(input) = args.as_object() else {
        return json!({});
    };
    fn words(value: Option<&Value>, out: &mut Vec<String>) {
        match value {
            Some(Value::String(s)) => {
                if !s.trim().is_empty() {
                    out.push(s.trim().to_string());
                }
            }
            Some(Value::Array(items)) => {
                for item in items {
                    words(Some(item), out);
                }
            }
            _ => {}
        }
    }
    fn listed(values: &[String]) -> String {
        let mut kept: Vec<&String> = Vec::new();
        let mut length = 0usize;
        for value in values {
            if !kept.is_empty() && length + value.len() > 500 {
                break;
            }
            kept.push(value);
            length += value.len() + 2;
        }
        let rest = values.len() - kept.len();
        let text = kept
            .iter()
            .map(|s| s.as_str())
            .collect::<Vec<_>>()
            .join(", ");
        if rest > 0 {
            format!("{text} and {rest} more")
        } else {
            text
        }
    }
    const FIELD_KEYS: &[(&str, &[&str])] = &[
        ("To", &["recipient_email", "to", "extra_recipients"]),
        ("Cc", &["cc"]),
        ("Bcc", &["bcc"]),
        ("Channel", &["channel"]),
        ("Subject", &["subject"]),
    ];
    let mut fields: Vec<Value> = Vec::new();
    for (label, keys) in FIELD_KEYS {
        let mut values = Vec::new();
        for key in *keys {
            words(input.get(*key), &mut values);
        }
        let value = listed(&values);
        if !value.is_empty() {
            fields.push(json!({ "label": label, "value": value }));
        }
    }
    if fields.is_empty() {
        return json!({});
    }
    let raw = ["body", "message_body", "text", "markdown_text"]
        .iter()
        .filter_map(|key| input.get(*key).and_then(|v| v.as_str()))
        .find(|text| !text.trim().is_empty());
    let mut out = json!({ "fields": fields });
    if let Some(raw) = raw {
        set_card_body(&mut out, raw.trim());
    }
    out
}

/// Add the same rows and text the approval card shows, preserving whitespace.
fn append_approval_content(question: &mut String, content: &Value) {
    if let Some(fields) = content.get("fields").and_then(Value::as_array) {
        for field in fields {
            if let (Some(label), Some(value)) = (field["label"].as_str(), field["value"].as_str()) {
                question.push_str(&format!("\n{label}: {value}"));
            }
        }
    }
    if let Some(body) = content.get("body").and_then(Value::as_str) {
        question.push_str(&format!("\n\n{body}"));
        if content.get("bodyCut") == Some(&Value::Bool(true)) {
            question.push_str(" [truncated]");
        }
    }
}

/// Produce the owner-facing question before it is saved with the operation.
pub fn render_approval_question(
    mut question: String,
    description: &ApprovalDescription,
) -> Result<String, String> {
    use nod_ports::ChannelProvider;

    let content = approval_content(&description.action, &description.args);
    if description.action == "NOD_browser" && content.get("fields").is_none() {
        return Err("The browser page or action could not be shown for confirmation. The action did not run.".to_string());
    }
    let details_start = question.len();
    append_approval_content(&mut question, &content);
    if requires_complete_operation_question(&description.action)
        && let Some(provider) = description.channel.as_deref().and_then(|channel| {
            ChannelProvider::parse(channel.split(':').next().unwrap_or_default())
        })
    {
        use crate::channel_transports::contains_private_link;
        use nod_providers::format::{telegram_text, whatsapp_text};
        use nod_providers::telegram::TELEGRAM_TEXT_LIMIT;
        use nod_providers::whatsapp::WHATSAPP_TEXT_LIMIT;

        // Keep the saved operation literal through the channel's Markdown
        // renderer, and refuse if it cannot fit in one confirmation.
        let details = question.split_off(details_start);
        let unavailable = || {
            "This channel cannot show the whole action in one confirmation message. Request it from the Nod desktop app. The action did not run.".to_string()
        };
        let details = details.strip_prefix('\n').ok_or_else(unavailable)?;
        if details
            .chars()
            .any(|ch| ch.is_control() && !matches!(ch, '\n' | '\t'))
            || (provider == ChannelProvider::Whatsapp && details.contains("```"))
            || contains_private_link(details)
        {
            return Err(unavailable());
        }
        // A fence longer than any run of tildes in the saved details
        // keeps those details inside the code block.
        let longest = details
            .split(|ch| ch != '~')
            .map(str::len)
            .max()
            .unwrap_or(0);
        let fence = "~".repeat((longest + 1).max(3));
        question.push_str(&format!("\n\n{fence}\n{details}\n{fence}"));
        let (formatted, limit) = match provider {
            ChannelProvider::Telegram => (telegram_text(&question), TELEGRAM_TEXT_LIMIT),
            ChannelProvider::Whatsapp => (whatsapp_text(&question), WHATSAPP_TEXT_LIMIT),
        };
        if formatted.encode_utf16().count() > limit {
            return Err(unavailable());
        }
    }
    Ok(question)
}

fn requires_complete_operation_question(action: &str) -> bool {
    matches!(
        action,
        "NOD_workspace_command" | "NOD_browser" | FETCH_CONTENT_ACTION
    )
}

const OPERATION_QUESTION_INCOMPLETE: &str = "This confirmation does not show the complete saved action. Request a new confirmation. The action did not run.";

fn question_shows_operation(action: &str, args: &Value, question: &str) -> bool {
    if !requires_complete_operation_question(action) {
        return true;
    }
    let mut operation = String::new();
    append_approval_content(&mut operation, &approval_content(action, args));
    let Some(details) = operation.strip_prefix('\n') else {
        return false;
    };
    if is_site_read_approval(action, args) {
        return question.match_indices(details).any(|(start, text)| {
            (start == 0 || question[..start].ends_with('\n'))
                && (start + text.len() == question.len()
                    || question[start + text.len()..].starts_with('\n'))
        });
    }
    question.contains(details)
}

// ---------------------------------------------------------------------------
// Service.
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub enum RequestOutcome {
    Completed(Option<Value>),
    Pending { approval_id: Uuid, question: String },
}

#[derive(Debug, Clone)]
pub struct ApprovalRequest {
    pub turn_id: Uuid,
    pub thread_id: Uuid,
    pub action: String,
    pub args: Value,
    pub allowed: bool,
    pub details: Option<Value>,
    pub expected_revision: Option<i32>,
    pub basis: Option<Value>,
    pub instruction_change: Option<Value>,
    pub source_message_id: Option<Uuid>,
    /// Precomputed card presentation (upstream `presentation`
    /// option): when set, the request skips the presenter and
    /// shows this question/labels verbatim (chat skill-add).
    pub presentation: Option<Presentation>,
}

pub(crate) struct CheckedActionAuthority {
    pub(crate) basis: crate::trust::TrustBasis,
    pub(crate) instruction_revision: Value,
    pub(crate) schedule_instruction: Option<Value>,
}

/// Text redactor slot (upstream `redact`): scrubs secrets from
/// failure text before it is stored on the row or shown to the model.
pub type TextRedactor = Arc<dyn Fn(&str) -> String + Send + Sync>;

pub struct Approvals {
    pub pool: PgPool,
    pub owner_id: String,
    pub executor: Option<Arc<dyn ActionExecutor>>,
    pub presenter: Arc<dyn ConfirmationPresenter>,
    pub interpreter: Option<Arc<dyn AnswerInterpreter>>,
    pub repeat_classifier: Option<Arc<dyn RepeatClassifier>>,
    pub preflight: Arc<dyn ApprovalPreflight>,
    pub redactor: Option<TextRedactor>,
    model_store: Option<Arc<crate::models::Models>>,
}

impl Approvals {
    pub fn new(pool: PgPool, owner_id: String) -> Self {
        Self {
            pool,
            owner_id,
            // Fail-closed default: every action family reports
            // not-run until composition wires real handlers, so a
            // bare `Approvals::new` can never strand or silently
            // skip execution.
            executor: Some(Arc::new(RoutingExecutor::default())),
            presenter: Arc::new(StaticPresenter),
            interpreter: None,
            repeat_classifier: None,
            preflight: Arc::new(NoopPreflight),
            redactor: None,
            model_store: None,
        }
    }

    pub fn with_model_store(mut self, models: Option<Arc<crate::models::Models>>) -> Self {
        self.model_store = models;
        self
    }

    /// Startup sweep (upstream createApprovals): approvals left in
    /// `executing` by a crash become uncertain, never retried.
    pub async fn sweep_executing(&self) -> Result<u64, sqlx::Error> {
        let done = sqlx::query(
            "UPDATE approvals SET status='uncertain' WHERE owner_id=$1 AND status='executing'",
        )
        .bind(&self.owner_id)
        .execute(&self.pool)
        .await?;
        Ok(done.rows_affected())
    }

    pub(crate) fn failure_reason(&self, message: &str) -> String {
        // Upstream `failureReason`: empty falls back, redact first,
        // then NUL replacement and the 4000-char bound.
        let base = if message.is_empty() {
            "The action failed."
        } else {
            message
        };
        // Mask cached model keys before custom filtering or truncation can
        // split them. The same text is persisted and sent to the next turn.
        let secrets = crate::redaction::known_tool_secrets(self.model_store.as_deref());
        let masked = crate::redaction::redact_tool_text(base, &secrets);
        let redacted = match &self.redactor {
            Some(redact) => redact(&masked),
            None => masked,
        };
        let text = redacted.replace('\0', "\u{FFFD}");
        text.chars().take(4000).collect()
    }
}

#[derive(Debug, Clone)]
pub(crate) struct TurnRow {
    pub(crate) id: Uuid,
    pub(crate) thread_id: Uuid,
    pub(crate) task_id: Option<Uuid>,
    pub(crate) source: String,
    pub(crate) source_id: Option<String>,
    pub(crate) parent_turn_id: Option<Uuid>,
    pub(crate) message_id: Option<Uuid>,
    pub(crate) channel: String,
    background: bool,
}

pub(crate) async fn turn_row(
    tx: &mut Tx<'_>,
    owner_id: &str,
    turn_id: Uuid,
) -> Result<Option<TurnRow>, ApprovalError> {
    let row = sqlx::query(
        "SELECT id,thread_id,task_id,source,source_id,parent_turn_id,message_id,background,channel \
         FROM turns WHERE id=$1 AND owner_id=$2",
    )
    .bind(turn_id)
    .bind(owner_id)
    .fetch_optional(tx.as_mut())
    .await
    .map_err(ApprovalError::db)?;
    Ok(row.map(|r| TurnRow {
        id: r.get("id"),
        thread_id: r.get("thread_id"),
        task_id: r.get("task_id"),
        source: r.get("source"),
        source_id: r.try_get("source_id").unwrap_or(None),
        parent_turn_id: r.try_get("parent_turn_id").unwrap_or(None),
        message_id: r.try_get("message_id").unwrap_or(None),
        channel: r.get("channel"),
        background: r.get("background"),
    }))
}

pub(crate) async fn turn_chain(
    tx: &mut Tx<'_>,
    owner_id: &str,
    turn: &TurnRow,
) -> Result<Option<Vec<TurnRow>>, ApprovalError> {
    let mut chain = vec![turn.clone()];
    let mut current = turn.clone();
    while let Some(parent_id) = current.parent_turn_id {
        let Some(next) = turn_row(tx, owner_id, parent_id).await? else {
            return Ok(None);
        };
        if next.thread_id != turn.thread_id || chain.iter().any(|item| item.id == next.id) {
            return Ok(None);
        }
        chain.push(next.clone());
        current = next;
    }
    Ok(Some(chain))
}

/// Row-lock the turn and require it still running (upstream
/// withTurnLock without fence/lease renewal in this slice: lease
/// expiry also stops, matching the no-fence path).
async fn turn_lock(tx: &mut Tx<'_>, owner_id: &str, turn_id: Uuid) -> Result<(), ApprovalError> {
    let row = sqlx::query(
        "SELECT u.status,(u.lease_expires_at IS NOT NULL AND u.lease_expires_at<=now()) AS expired \
         FROM turns u JOIN threads th ON th.id=u.thread_id \
         WHERE u.id=$1 AND u.owner_id=$2 AND th.archived_at IS NULL FOR NO KEY UPDATE OF u",
    )
    .bind(turn_id)
    .bind(owner_id)
    .fetch_optional(tx.as_mut())
    .await
    .map_err(ApprovalError::db)?;
    let (status, expired): (String, bool) = match row {
        Some(r) => (r.get("status"), r.get("expired")),
        None => (String::new(), false),
    };
    if status != "running" || expired {
        return Err(ApprovalError::conflict("This turn is no longer running."));
    }
    Ok(())
}

async fn lock_key(tx: &mut Tx<'_>, key: &str) -> Result<(), ApprovalError> {
    loop {
        let found: Option<(i32,)> =
            sqlx::query_as("SELECT 1 FROM nod_locks WHERE key=$1 FOR UPDATE")
                .bind(key)
                .fetch_optional(tx.as_mut())
                .await
                .map_err(ApprovalError::db)?;
        if found.is_some() {
            return Ok(());
        }
        sqlx::query("INSERT INTO nod_locks(key) VALUES($1) ON CONFLICT DO NOTHING")
            .bind(key)
            .execute(tx.as_mut())
            .await
            .map_err(ApprovalError::db)?;
    }
}

#[derive(Debug, Clone)]
pub(crate) struct ScheduleAuthority {
    pub(crate) authority: Option<Value>,
    pub(crate) title: String,
    pub(crate) scheduled_for: time::OffsetDateTime,
    pub(crate) time_zone: String,
    #[allow(dead_code)]
    pub(crate) kind: Option<String>,
}

pub(crate) async fn schedule_authority(
    tx: &mut Tx<'_>,
    owner_id: &str,
    turn_id: Uuid,
) -> Result<Option<ScheduleAuthority>, ApprovalError> {
    let row = sqlx::query(
        "SELECT r.authority,r.scheduled_for,r.time_zone,r.title,s.kind \
         FROM schedule_runs r LEFT JOIN schedules s ON s.id=r.schedule_id AND s.owner_id=r.owner_id \
         WHERE r.turn_id=$1 AND r.owner_id=$2",
    )
    .bind(turn_id)
    .bind(owner_id)
    .fetch_optional(tx.as_mut())
    .await
    .map_err(ApprovalError::db)?;
    Ok(row.map(|r| ScheduleAuthority {
        authority: r.try_get("authority").unwrap_or(None),
        title: r.get("title"),
        scheduled_for: r.get("scheduled_for"),
        time_zone: r.get("time_zone"),
        kind: r.try_get("kind").unwrap_or(None),
    }))
}

async fn work_of(
    tx: &mut Tx<'_>,
    owner_id: &str,
    task_id: Option<Uuid>,
    schedule: &Option<ScheduleAuthority>,
) -> Result<Option<ApprovalWork>, ApprovalError> {
    if let Some(schedule) = schedule {
        let owner_request = schedule
            .authority
            .as_ref()
            .and_then(|a| a.get("messages"))
            .and_then(|m| m.as_array())
            .map(|messages| {
                messages
                    .iter()
                    .filter(|message| {
                        message.get("canAuthorize").and_then(|v| v.as_bool()) != Some(false)
                    })
                    .filter_map(|message| message.get("text").and_then(|v| v.as_str()))
                    .filter(|text| !text.is_empty())
                    .collect::<Vec<_>>()
                    .join("\n\n")
            })
            .filter(|text| !text.is_empty());
        return Ok(Some(ApprovalWork {
            kind: "schedule".to_string(),
            title: schedule.title.clone(),
            owner_request,
        }));
    }
    let Some(task_id) = task_id else {
        return Ok(None);
    };
    let withdrawn = withdrawn_sql("m");
    let sql = format!(
        "SELECT t.title,m.text AS request FROM tasks t \
         LEFT JOIN messages m ON m.id=t.source_message_id AND m.owner_id=t.owner_id AND m.role='user' AND NOT {withdrawn} \
         WHERE t.id=$1 AND t.owner_id=$2"
    );
    let row = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
        .bind(task_id)
        .bind(owner_id)
        .fetch_optional(tx.as_mut())
        .await
        .map_err(ApprovalError::db)?;
    Ok(row.map(|r| ApprovalWork {
        kind: "task".to_string(),
        title: r.get("title"),
        owner_request: r.try_get("request").unwrap_or(None),
    }))
}

pub async fn owner_chat_revision(
    tx: &mut Tx<'_>,
    owner_id: &str,
    thread_id: Uuid,
    same_chat_as: Option<Uuid>,
) -> Result<Option<Uuid>, ApprovalError> {
    let row: Option<(Uuid,)> = sqlx::query_as(
        "SELECT m.id FROM messages m WHERE m.owner_id=$1 AND m.thread_id=$2 AND m.role='user' AND m.hidden_at IS NULL \
         AND m.bot_id IS NOT DISTINCT FROM (SELECT x.bot_id FROM messages x WHERE x.id=$3::uuid AND x.owner_id=$1) \
         AND EXISTS (SELECT 1 FROM turns s WHERE s.owner_id=$1 AND s.thread_id=m.thread_id AND s.source='user' AND (s.message_id=m.id OR s.id=m.turn_id)) \
         AND NOT EXISTS (SELECT 1 FROM turns u WHERE u.owner_id=$1 AND (u.message_id=m.id OR u.id=m.turn_id) AND to_jsonb(u)->>'task_id' IS NOT NULL) \
         ORDER BY m.created_at DESC,m.id DESC LIMIT 1",
    )
    .bind(owner_id)
    .bind(thread_id)
    .bind(same_chat_as)
    .fetch_optional(tx.as_mut())
    .await
    .map_err(ApprovalError::db)?;
    Ok(row.map(|(id,)| id))
}

fn validate_saved_instructions_shape(value: &Value) -> Result<(), ApprovalError> {
    let bad = || ApprovalError::plain("The saved instructions are not valid.");
    let Some(object) = value.as_object() else {
        return Err(bad());
    };
    if let Some(messages) = object.get("messages") {
        let Some(items) = messages.as_array() else {
            return Err(bad());
        };
        for message in items {
            if message.get("text").and_then(|v| v.as_str()).is_none() {
                return Err(bad());
            }
            if let Some(can_authorize) = message.get("canAuthorize")
                && !can_authorize.is_boolean()
            {
                return Err(bad());
            }
        }
    }
    Ok(())
}

pub async fn validate_instruction_change(
    tx: &mut Tx<'_>,
    owner_id: &str,
    change: &Value,
) -> Result<(), ApprovalError> {
    if let Some(evidence) = change.get("evidence") {
        validate_saved_instructions_shape(evidence)?;
        // Existence of evidence messages/approvals is rechecked by the
        // owner-instructions port in the schedules slice.
    }
    if let Some(previous) = change.get("previousEvidence") {
        validate_saved_instructions_shape(previous)?;
    }
    if let Some(chat) = change.get("chat") {
        let thread_raw = chat.get("threadId").and_then(|v| v.as_str()).unwrap_or("");
        let expected = chat.get("id").and_then(|v| v.as_str()).unwrap_or("");
        if let Ok(thread_id) = Uuid::parse_str(thread_raw) {
            let revision =
                owner_chat_revision(tx, owner_id, thread_id, Uuid::parse_str(expected).ok())
                    .await?;
            if revision.map(|id| id.to_string()).as_deref() != Some(expected) {
                return Err(ApprovalError {
                    status: 500,
                    message: "The owner changed this request while the instruction was being checked. The earlier change did not run.".to_string(),
                    not_run: true,
                });
            }
        }
    }
    if let Some(rules) = change.get("rules").and_then(|v| v.as_str()) {
        let stored: Option<String> =
            sqlx::query_scalar("SELECT rules FROM preferences WHERE owner_id=$1 FOR SHARE")
                .bind(owner_id)
                .fetch_optional(tx.as_mut())
                .await
                .map_err(ApprovalError::db)?;
        if stored.unwrap_or_default().trim() != rules {
            return Err(ApprovalError {
                status: 500,
                message: "The owner rules changed while the instruction was being checked. The earlier change did not run.".to_string(),
                not_run: true,
            });
        }
    }
    if let Some(standing) = change.get("standingInstruction").and_then(|v| v.as_str()) {
        let stored: Option<String> = sqlx::query_scalar(
            "SELECT notification_rule FROM preferences WHERE owner_id=$1 FOR SHARE",
        )
        .bind(owner_id)
        .fetch_optional(tx.as_mut())
        .await
        .map_err(ApprovalError::db)?;
        if stored.unwrap_or_default().trim() != standing {
            return Err(ApprovalError {
                status: 500,
                message: "The standing instruction changed while the action was being checked. The earlier change did not run.".to_string(),
                not_run: true,
            });
        }
    }
    if let Some(task) = change.get("task") {
        let invalid_task = || {
            ApprovalError::conflict_not_run(
                "The saved task revision is not valid. The action did not run.",
            )
        };
        let task_id = task
            .get("id")
            .and_then(Value::as_str)
            .and_then(|id| Uuid::parse_str(id).ok())
            .ok_or_else(invalid_task)?;
        let expected = task
            .get("revision")
            .and_then(Value::as_i64)
            .and_then(|revision| i32::try_from(revision).ok())
            .ok_or_else(invalid_task)?;
        let stored: Option<i32> =
            sqlx::query_scalar("SELECT revision FROM tasks WHERE id=$1 AND owner_id=$2 FOR SHARE")
                .bind(task_id)
                .bind(owner_id)
                .fetch_optional(tx.as_mut())
                .await
                .map_err(ApprovalError::db)?;
        if stored != Some(expected) {
            return Err(ApprovalError {
                status: 500,
                message: "The owner changed this task while the instruction was being checked. The earlier change did not run.".to_string(),
                not_run: true,
            });
        }
    }
    Ok(())
}

type PreviousApproval = (Uuid, Uuid, String, Option<Value>, Option<Uuid>);

enum Inspect {
    Cached {
        result: Option<Value>,
        repeat: Option<RepeatCandidate>,
    },
    Pending {
        approval_id: Uuid,
        question: String,
    },
    Fresh {
        author_message_id: Option<Uuid>,
        channel: String,
        repeated_scope: bool,
        work: Option<ApprovalWork>,
    },
}

#[derive(Debug, Clone)]
struct RepeatCandidate {
    approval_id: Uuid,
    input: RepeatInput,
    key: String,
    reply_id: Uuid,
}

const COMPUTER_IGNORED: &[&str] = &[
    "pid",
    "ref",
    "window",
    "windowBinding",
    "windowContext",
    "typedKey",
    "typedInApp",
    "typedInAppIncomplete",
    "replacesText",
    "windowContextIncomplete",
];

impl Approvals {
    async fn repeat_candidate(
        &self,
        tx: &mut Tx<'_>,
        req: &ApprovalRequest,
        current: &TurnRow,
        previous_id: Uuid,
        background: bool,
        steering: bool,
    ) -> Result<Option<RepeatCandidate>, ApprovalError> {
        if background
            || steering
            || current.source != "user"
            || current.message_id.is_none()
            || current.parent_turn_id.is_none()
        {
            return Ok(None);
        }
        let withdrawn_m = withdrawn_sql("m");
        let withdrawn_q = withdrawn_sql("q");
        let Some(parent_id) = current.parent_turn_id else {
            return Ok(None);
        };
        let Some(message_id) = current.message_id else {
            return Ok(None);
        };
        let sql = format!(
            "SELECT m.id,m.text,q.id AS question_id,q.text AS question FROM messages m \
             JOIN turns p ON p.id=$4 AND p.owner_id=m.owner_id AND p.thread_id=m.thread_id AND p.waiting_reason='question' \
             JOIN messages q ON q.turn_id=p.id AND q.owner_id=p.owner_id AND q.thread_id=p.thread_id AND q.role='assistant' AND q.hidden_at IS NULL AND NOT {withdrawn_q} \
             WHERE m.id=$1 AND m.owner_id=$2 AND m.thread_id=$3 AND m.turn_id=$5 AND m.role='user' \
               AND m.approval_answer IS NULL AND m.hidden_at IS NULL AND NOT {withdrawn_m} \
               AND (m.reply_to_message_id IS NULL OR m.reply_to_message_id=q.id) \
               AND q.id=(SELECT latest.id FROM messages latest WHERE latest.turn_id=p.id AND latest.owner_id=p.owner_id AND latest.role='assistant' ORDER BY latest.created_at DESC,latest.id DESC LIMIT 1) \
               AND NOT EXISTS (SELECT 1 FROM approvals a WHERE a.confirmation_message_id=q.id AND a.owner_id=$2)"
        );
        let row = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(message_id)
            .bind(&self.owner_id)
            .bind(req.thread_id)
            .bind(parent_id)
            .bind(current.id)
            .fetch_optional(tx.as_mut())
            .await
            .map_err(ApprovalError::db)?;
        let Some(row) = row else {
            return Ok(None);
        };
        let reply_id: Uuid = row.get("id");
        let reply_text: String = row.get("text");
        let question: String = row.get("question");
        let revision_key: String = match &current.task_id {
            Some(task_id) => {
                let task_sql = format!(
                    "SELECT t.revision,t.state,t.turn_id,(SELECT m.id FROM messages m JOIN turns u ON u.owner_id=m.owner_id AND (u.id=m.turn_id OR u.message_id=m.id) \
                       WHERE m.owner_id=t.owner_id AND m.thread_id=$3 AND u.task_id=t.id AND u.source IN ('user','task') \
                         AND m.role='user' AND m.approval_answer IS NULL AND m.hidden_at IS NULL AND NOT {wm} \
                       ORDER BY m.created_at DESC,m.id DESC LIMIT 1) AS message_id \
                     FROM tasks t WHERE t.id=$1 AND t.owner_id=$2",
                    wm = withdrawn_sql("m")
                );
                let task_row = sqlx::query(sqlx::AssertSqlSafe(task_sql.as_str()))
                    .bind(task_id)
                    .bind(&self.owner_id)
                    .bind(req.thread_id)
                    .fetch_optional(tx.as_mut())
                    .await
                    .map_err(ApprovalError::db)?;
                let Some(task_row) = task_row else {
                    return Ok(None);
                };
                let state: String = task_row.get("state");
                let turn_id: Option<Uuid> = task_row.try_get("turn_id").unwrap_or(None);
                let task_message: Option<Uuid> = task_row.try_get("message_id").unwrap_or(None);
                if state != "open" || turn_id != Some(current.id) || task_message != Some(reply_id)
                {
                    return Ok(None);
                }
                format!(
                    "task:{}:{}:{}",
                    task_row
                        .try_get::<i32, _>("revision")
                        .map_err(ApprovalError::db)?,
                    state,
                    turn_id.map(|t| t.to_string()).unwrap_or_default()
                )
            }
            None => {
                let revision =
                    owner_chat_revision(tx, &self.owner_id, req.thread_id, Some(reply_id)).await?;
                if revision != Some(reply_id) {
                    return Ok(None);
                }
                reply_id.to_string()
            }
        };
        let key = serde_json::to_string(&json!([
            previous_id, current.id, parent_id,
            { "id": reply_id, "text": reply_text, "question": question },
            revision_key,
        ]))
        .unwrap_or_default();
        Ok(Some(RepeatCandidate {
            approval_id: previous_id,
            input: RepeatInput {
                action: req.action.clone(),
                args: req.args.clone(),
                reply: reply_text,
                question,
            },
            key,
            reply_id,
        }))
    }

    #[allow(clippy::too_many_arguments)]
    async fn inspect(
        &self,
        tx: &mut Tx<'_>,
        req: &ApprovalRequest,
        authority: Option<&CheckedActionAuthority>,
        checked_repeat: &Option<RepeatCandidate>,
        renewal: &Option<RepeatCandidate>,
        ignored: &[&str],
        loose: bool,
        describing: bool,
    ) -> Result<Inspect, ApprovalError> {
        let current = turn_row(tx, &self.owner_id, req.turn_id)
            .await?
            .ok_or_else(|| ApprovalError::conflict("This turn is no longer running."))?;
        if current.thread_id != req.thread_id {
            return Err(ApprovalError::conflict("This turn is no longer running."));
        }
        let chain = turn_chain(tx, &self.owner_id, &current)
            .await?
            .ok_or_else(|| {
                ApprovalError::plain("This action needs a direct request from the user.")
            })?;
        let origin = chain.last().expect("chain nonempty").clone();

        let mut steering_id: Option<Uuid> = None;
        if let Some(source_message_id) = req.source_message_id
            && Some(source_message_id) != current.message_id
        {
            let withdrawn = withdrawn_sql("m");
            let sql = format!(
                "SELECT m.id FROM messages m WHERE m.id=$1 AND m.owner_id=$2 AND m.thread_id=$3 AND m.turn_id=$4 \
                 AND m.role='user' AND m.hidden_at IS NULL AND NOT {withdrawn}"
            );
            let row = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
                .bind(source_message_id)
                .bind(&self.owner_id)
                .bind(req.thread_id)
                .bind(req.turn_id)
                .fetch_optional(tx.as_mut())
                .await
                .map_err(ApprovalError::db)?;
            let Some(row) = row else {
                return Err(ApprovalError::plain(
                    "This action needs a direct request from the user.",
                ));
            };
            steering_id = Some(row.get("id"));
        }
        let scheduled_resume = current.source == "resume"
            && current
                .source_id
                .as_deref()
                .unwrap_or("")
                .starts_with("task-check:");
        // An owner-delegated task has its own session but still follows the
        // owner request. A timed check without a new owner message stays quiet.
        let owner_task = origin.source == "user" && current.task_id.is_some();
        let background = steering_id.is_none()
            && ((current.background && !owner_task)
                || matches!(origin.source.as_str(), "event" | "schedule")
                || scheduled_resume);
        if background && !req.allowed && authority.is_none() {
            return Err(ApprovalError::conflict_not_run(
                "This background session has no permission for this action. Nothing was sent or changed.",
            ));
        }
        let schedule = if origin.source == "schedule" {
            schedule_authority(tx, &self.owner_id, origin.id).await?
        } else {
            None
        };
        if let Some(authority) = schedule.as_ref().and_then(|s| s.authority.as_ref()) {
            validate_saved_instructions_shape(authority)?;
        }
        if let Some(authority) = authority
            && !describing
        {
            let changed = || {
                ApprovalError::conflict_not_run(
                    "The owner instruction changed while this action was being checked. The action did not run.",
                )
            };
            match &authority.basis {
                crate::trust::TrustBasis::Standing { quote } if origin.source == "event" => {
                    let text = authority.instruction_revision["standingInstruction"]
                        .as_str()
                        .ok_or_else(changed)?;
                    if quote.trim().is_empty() || !text.contains(quote) {
                        return Err(changed());
                    }
                }
                crate::trust::TrustBasis::Rule { quote } => {
                    let text = authority.instruction_revision["rules"]
                        .as_str()
                        .ok_or_else(changed)?;
                    if quote.trim().is_empty() || !text.contains(quote) {
                        return Err(changed());
                    }
                }
                crate::trust::TrustBasis::Schedule { .. } => {
                    let evidence = schedule
                        .as_ref()
                        .and_then(|run| run.authority.as_ref())
                        .filter(|evidence| {
                            Some(*evidence) == authority.schedule_instruction.as_ref()
                        })
                        .ok_or_else(changed)?;
                    crate::schedules::validate_owner_instructions(
                        tx.as_mut(),
                        &self.owner_id,
                        evidence,
                    )
                    .await
                    .map_err(|error| ApprovalError::conflict_not_run(&error.message))?;
                }
                crate::trust::TrustBasis::Message { message_id, quote } if owner_task => {
                    let checked_task_id = authority.instruction_revision["task"]["id"]
                        .as_str()
                        .and_then(|id| Uuid::parse_str(id).ok());
                    if current.task_id != checked_task_id {
                        return Err(changed());
                    }
                    let withdrawn = withdrawn_sql("m");
                    let sql = format!(
                        "SELECT 1 FROM messages m WHERE m.id=$1 AND m.owner_id=$2 AND m.thread_id=$3 \
                         AND m.role='user' AND m.hidden_at IS NULL AND NOT {withdrawn} AND strpos(m.text,$4)>0"
                    );
                    let present = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
                        .bind(message_id)
                        .bind(&self.owner_id)
                        .bind(req.thread_id)
                        .bind(quote)
                        .fetch_optional(tx.as_mut())
                        .await
                        .map_err(ApprovalError::db)?;
                    if present.is_none() {
                        return Err(changed());
                    }
                }
                _ => return Err(changed()),
            }
        }
        let mut author_message_id: Option<Uuid> = if let Some(steering) = steering_id {
            Some(steering)
        } else if origin.source == "event" {
            None
        } else if origin.source == "schedule" {
            schedule
                .as_ref()
                .and_then(|s| s.authority.as_ref())
                .and_then(|a| a.get("messages"))
                .and_then(|m| m.as_array())
                .and_then(|items| {
                    items.iter().find(|message| {
                        message.get("canAuthorize").and_then(|v| v.as_bool()) != Some(false)
                            && message.get("id").and_then(|v| v.as_str()).is_some()
                    })
                })
                .and_then(|message| {
                    message
                        .get("id")
                        .and_then(|v| v.as_str())
                        .and_then(|id| Uuid::parse_str(id).ok())
                })
        } else {
            match origin.message_id {
                Some(message_id) => {
                    let exists: Option<(Uuid,)> = sqlx::query_as(
                        "SELECT id FROM messages WHERE id=$1 AND owner_id=$2 AND thread_id=$3 AND role='user'",
                    )
                    .bind(message_id)
                    .bind(&self.owner_id)
                    .bind(origin.thread_id)
                    .fetch_optional(tx.as_mut())
                    .await
                    .map_err(ApprovalError::db)?;
                    if exists.is_none() {
                        return Err(ApprovalError::plain(
                            "This action needs a direct request from the user.",
                        ));
                    }
                    Some(message_id)
                }
                None => {
                    return Err(ApprovalError::plain(
                        "This action needs a direct request from the user.",
                    ));
                }
            }
        };
        if background {
            lock_key(
                tx,
                &format!("approvals:{}:{}", self.owner_id, req.thread_id),
            )
            .await?;
        }

        if let Some(checked) = checked_repeat {
            let previous: Option<(Uuid,)> = sqlx::query_as(
                "SELECT id FROM approvals WHERE id=$1 AND owner_id=$2 AND thread_id=$3 AND action=$4 AND args=$5::jsonb AND status='completed'",
            )
            .bind(checked.approval_id)
            .bind(&self.owner_id)
            .bind(req.thread_id)
            .bind(&req.action)
            .bind(&req.args)
            .fetch_optional(tx.as_mut())
            .await
            .map_err(ApprovalError::db)?;
            let candidate = match previous {
                Some((previous_id,)) => {
                    self.repeat_candidate(
                        tx,
                        req,
                        &current,
                        previous_id,
                        background,
                        steering_id.is_some(),
                    )
                    .await?
                }
                None => None,
            };
            match candidate {
                Some(found) if found.key == checked.key => {}
                _ => {
                    return Err(ApprovalError::conflict_not_run(
                        "The repeat request changed while it was being checked. This action did not run.",
                    ));
                }
            }
            if let Some(renewal_row) = renewal {
                let pending: Option<(i32,)> = sqlx::query_as(
                    "SELECT 1 FROM approvals a JOIN approvals original ON original.id=$1 AND original.owner_id=a.owner_id AND original.thread_id=a.thread_id \
                     WHERE a.owner_id=$2 AND a.source_message_id=original.source_message_id AND a.action=original.action AND a.args=original.args \
                       AND a.status NOT IN ('completed','expired') LIMIT 1",
                )
                .bind(renewal_row.approval_id)
                .bind(&self.owner_id)
                .fetch_optional(tx.as_mut())
                .await
                .map_err(ApprovalError::db)?;
                if pending.is_some() {
                    return Err(ApprovalError::conflict(
                        "This exact action already has a pending or uncertain outcome.",
                    ));
                }
            }
        }

        let mut repeated_scope = false;
        if !background && steering_id.is_none() {
            let message_ids: Vec<Uuid> = chain
                .iter()
                .filter(|item| item.source == "user")
                .filter_map(|item| item.message_id)
                .collect();
            let chain_ids: Vec<Uuid> = chain.iter().map(|item| item.id).collect();
            let scope: Option<(Option<Uuid>,)> = sqlx::query_as(
                "SELECT source_message_id FROM approvals WHERE thread_id=$1 AND owner_id=$2 \
                 AND (source_message_id=ANY($3::uuid[]) OR (source_message_id IS NULL AND turn_id=ANY($6::uuid[]))) AND action=$4 AND args=$5::jsonb \
                 ORDER BY array_position($3::uuid[],source_message_id) NULLS FIRST,id LIMIT 1",
            )
            .bind(req.thread_id)
            .bind(&self.owner_id)
            .bind(&message_ids)
            .bind(&req.action)
            .bind(&req.args)
            .bind(&chain_ids)
            .fetch_optional(tx.as_mut())
            .await
            .map_err(ApprovalError::db)?;
            if let Some((scope_source,)) = scope
                && scope_source != author_message_id
            {
                let withdrawn = withdrawn_sql("m");
                let sql = format!(
                    "SELECT 1 FROM messages m WHERE id=$1 AND owner_id=$2 AND thread_id=$3 AND role='user' \
                     AND approval_answer IS NULL AND hidden_at IS NULL AND NOT {withdrawn}"
                );
                let alive = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
                    .bind(scope_source.unwrap_or(Uuid::nil()))
                    .bind(&self.owner_id)
                    .bind(req.thread_id)
                    .fetch_optional(tx.as_mut())
                    .await
                    .map_err(ApprovalError::db)?;
                if alive.is_none() {
                    return Err(ApprovalError::conflict(
                        "The request for this repeated action is no longer available.",
                    ));
                }
                author_message_id = scope_source;
                repeated_scope = true;
            }
        }

        // previousAction (with stale-pending expiry loop).
        let chain_ids: Vec<Uuid> = chain.iter().map(|item| item.id).collect();
        let user_message_ids: Vec<Uuid> = chain
            .iter()
            .filter(|item| item.source == "user")
            .filter_map(|item| item.message_id)
            .collect();
        let mut previous: Option<PreviousApproval>;
        loop {
            let row = if background {
                sqlx::query(
                    "SELECT id,turn_id,status,result,source_message_id FROM approvals WHERE turn_id=ANY($1::uuid[]) AND owner_id=$2 AND action=$3 AND (args=$4::jsonb OR ($5::boolean AND status<>'completed' AND args-$6::text[]=$4::jsonb-$6::text[])) AND status<>'expired' ORDER BY ($5::boolean AND status='completed'),id LIMIT 1",
                )
                .bind(&chain_ids)
                .bind(&self.owner_id)
                .bind(&req.action)
                .bind(&req.args)
                .bind(loose)
                .bind(ignored)
                .fetch_optional(tx.as_mut())
                .await
                .map_err(ApprovalError::db)?
            } else {
                sqlx::query(
                    "SELECT id,turn_id,status,result,source_message_id FROM approvals WHERE thread_id=$1 AND owner_id=$2 AND action=$4 \
                     AND ((source_message_id=$3 AND args=$5::jsonb) \
                       OR ($6::boolean AND status<>'completed' AND args-$9::text[]=$5::jsonb-$9::text[] \
                         AND (source_message_id=$3 OR source_message_id=ANY($7::uuid[]) \
                           OR (source_message_id IS NULL AND turn_id=ANY($8::uuid[]))))) \
                     AND status<>'expired' ORDER BY ($6::boolean AND status='completed'),id LIMIT 1",
                )
                .bind(req.thread_id)
                .bind(&self.owner_id)
                .bind(author_message_id)
                .bind(&req.action)
                .bind(&req.args)
                .bind(loose)
                .bind(if steering_id.is_some() { Vec::<Uuid>::new() } else { user_message_ids.clone() })
                .bind(if steering_id.is_some() { Vec::<Uuid>::new() } else { chain_ids.clone() })
                .bind(ignored)
                .fetch_optional(tx.as_mut())
                .await
                .map_err(ApprovalError::db)?
            };
            previous = row.map(|r| {
                (
                    r.get("id"),
                    r.get("turn_id"),
                    r.get("status"),
                    r.try_get("result").unwrap_or(None),
                    r.try_get("source_message_id").unwrap_or(None),
                )
            });
            let Some((previous_id, previous_turn, status, _, _)) = &previous else {
                break;
            };
            if status != "pending" {
                break;
            }
            let alive: Option<(i32,)> = sqlx::query_as(
                "SELECT 1 FROM turns WHERE id=$1 AND owner_id=$2 AND status IN ('running','waiting')",
            )
            .bind(previous_turn)
            .bind(&self.owner_id)
            .fetch_optional(tx.as_mut())
            .await
            .map_err(ApprovalError::db)?;
            if alive.is_some() {
                break;
            }
            sqlx::query("UPDATE approvals SET status='expired' WHERE id=$1 AND owner_id=$2")
                .bind(previous_id)
                .bind(&self.owner_id)
                .execute(tx.as_mut())
                .await
                .map_err(ApprovalError::db)?;
            if !loose {
                previous = None;
                break;
            }
        }

        if let Some((previous_id, _previous_turn, status, result, previous_source)) = &previous {
            if status != "completed" {
                return Err(ApprovalError::conflict(
                    "This exact action already has a pending or uncertain outcome.",
                ));
            }
            if let Some(renewal_row) = renewal
                && renewal_row.approval_id == *previous_id
            {
                author_message_id = Some(renewal_row.reply_id);
                repeated_scope = true;
            } else {
                let candidate = if *previous_source != current.message_id {
                    if current.source == "user"
                        && current.message_id.is_some()
                        && current.parent_turn_id.is_some()
                    {
                        self.repeat_candidate(
                            tx,
                            req,
                            &current,
                            *previous_id,
                            background,
                            steering_id.is_some(),
                        )
                        .await?
                    } else {
                        None
                    }
                } else {
                    None
                };
                if matches!(
                    req.action.as_str(),
                    "LOCAL_FILES_READ" | "LOCAL_FILES_IMPORT"
                ) {
                    self.preflight
                        .preflight(
                            &self.pool,
                            &self.owner_id,
                            &req.action,
                            &req.args,
                            req.expected_revision,
                        )
                        .await
                        .map_err(|m| ApprovalError::plain(&m))?;
                }
                return Ok(Inspect::Cached {
                    result: result.clone(),
                    repeat: candidate,
                });
            }
        }

        self.preflight
            .preflight(
                &self.pool,
                &self.owner_id,
                &req.action,
                &req.args,
                req.expected_revision,
            )
            .await
            .map_err(|m| ApprovalError::plain(&m))?;

        if background {
            let pending = sqlx::query(
                "SELECT a.id,a.confirmation_message_id,m.text AS question FROM approvals a \
                 JOIN turns u ON u.id=a.turn_id AND u.owner_id=a.owner_id AND u.thread_id=a.thread_id \
                 JOIN messages m ON m.id=a.confirmation_message_id AND m.owner_id=a.owner_id AND m.thread_id=a.thread_id AND m.role='assistant' \
                 WHERE a.owner_id=$1 AND a.thread_id=$2 AND a.action=$3 AND (a.args=$4::jsonb OR ($7::boolean AND a.args-'version'=$4::jsonb-'version')) \
                   AND a.status='pending' AND u.status IN ('running','waiting') AND u.channel=$5 \
                   AND a.expected_revision IS NOT DISTINCT FROM $6::integer \
                 ORDER BY a.id LIMIT 1",
            )
            .bind(&self.owner_id)
            .bind(req.thread_id)
            .bind(&req.action)
            .bind(&req.args)
            .bind(&current.channel)
            .bind(req.expected_revision)
            .bind(matches!(req.action.as_str(), "LOCAL_FILES_READ" | "LOCAL_FILES_IMPORT"))
            .fetch_optional(tx.as_mut())
            .await
            .map_err(ApprovalError::db)?;
            if let Some(row) = pending {
                let question: String = row.get("question");
                if !question_shows_operation(&req.action, &req.args, &question) {
                    return Err(ApprovalError::conflict_not_run(
                        OPERATION_QUESTION_INCOMPLETE,
                    ));
                }
                return Ok(Inspect::Pending {
                    approval_id: row.get("id"),
                    question,
                });
            }
        }

        Ok(Inspect::Fresh {
            author_message_id,
            channel: current.channel.clone(),
            repeated_scope,
            work: if describing {
                work_of(tx, &self.owner_id, current.task_id, &schedule).await?
            } else {
                None
            },
        })
    }
}

impl Approvals {
    /// Request permission to run an action (upstream `request`).
    /// Allowed actions execute immediately through the executor;
    /// others persist a pending approval + confirmation message.
    pub async fn request(&self, req: &ApprovalRequest) -> Result<RequestOutcome, ApprovalError> {
        self.request_with_authority(req, None).await
    }

    pub(crate) async fn request_with_authority(
        &self,
        req: &ApprovalRequest,
        authority: Option<&CheckedActionAuthority>,
    ) -> Result<RequestOutcome, ApprovalError> {
        let prepared = self
            .prepare_request(req, authority)
            .await
            .map_err(|mut error| {
                error.not_run = true;
                error.message = self.failure_reason(&error.message);
                error
            })?;
        let (executor, context) = match prepared {
            PreparedRequest::Immediate(outcome) => return Ok(outcome),
            PreparedRequest::Execute { executor, context } => (executor, context),
        };
        match executor.execute(&req.action, &req.args, &context).await {
            Ok(result) => Ok(RequestOutcome::Completed(Some(result))),
            Err(ExecFailure::NotRun(message)) => Err(ApprovalError {
                status: 500,
                message: self.failure_reason(&message),
                not_run: true,
            }),
            Err(ExecFailure::Failed(message)) => {
                Err(ApprovalError::plain(&self.failure_reason(&message)))
            }
        }
    }

    // All failures up to this boundary happen before the action executor runs.
    async fn prepare_request(
        &self,
        req: &ApprovalRequest,
        authority: Option<&CheckedActionAuthority>,
    ) -> Result<PreparedRequest<'_>, ApprovalError> {
        if !req.args.is_object() {
            return Err(ApprovalError::plain("The action has no arguments to save."));
        }
        if is_site_read_approval(&req.action, &req.args) && req.allowed {
            return Err(ApprovalError::conflict_not_run(
                "Site-read approval snapshots require a one-time confirmation.",
            ));
        }
        let file_observation = matches!(
            req.action.as_str(),
            "LOCAL_FILES_READ" | "LOCAL_FILES_IMPORT"
        );
        let ignored: &[&str] = if file_observation {
            &["version"]
        } else if req.action.starts_with("COMPUTER_") {
            COMPUTER_IGNORED
        } else {
            &[]
        };
        let loose = !ignored.is_empty();
        let replaces_instruction = req.action == "NOD_schedule_create"
            || (req.action == "NOD_schedule_update"
                && req
                    .instruction_change
                    .as_ref()
                    .and_then(|c| c.get("changes"))
                    .and_then(|c| c.get("prompt"))
                    .and_then(|v| v.as_str())
                    .is_some());
        let mut needs_confirmation = !req.allowed && authority.is_none();
        let mut checked_repeat: Option<RepeatCandidate> = None;
        let mut renewal: Option<RepeatCandidate> = None;
        let mut repeat_uncertain = false;

        // First inspect (describing) under the turn lock.
        let first = {
            let mut tx = self.pool.begin().await.map_err(ApprovalError::db)?;
            turn_lock(&mut tx, &self.owner_id, req.turn_id).await?;
            let outcome = self
                .inspect(
                    &mut tx,
                    req,
                    authority,
                    &checked_repeat,
                    &renewal,
                    ignored,
                    loose,
                    true,
                )
                .await;
            match outcome {
                Ok(outcome) => {
                    tx.commit().await.map_err(ApprovalError::db)?;
                    outcome
                }
                Err(error) => return Err(error),
            }
        };

        // Repeat classification outside any transaction.
        let mut first = first;
        if let Inspect::Cached {
            repeat: Some(candidate),
            ..
        } = &first
            && let Some(classifier) = &self.repeat_classifier
        {
            let candidate = candidate.clone();
            let decision = classifier
                .classify(&candidate.input)
                .await
                .map_err(|(message, status)| {
                    let http = status
                        .filter(|s| (100..=599).contains(s))
                        .map(|s| format!(" (HTTP {s})"))
                        .unwrap_or_default();
                    ApprovalError {
                        status: 409,
                        message: format!(
                            "The repeat request check failed{http}: {} The action did not run again.",
                            self.failure_reason(&message)
                        ),
                        not_run: true,
                    }
                });
            match decision {
                Ok("new") => {
                    renewal = Some(candidate.clone());
                    checked_repeat = Some(candidate);
                    needs_confirmation = true;
                }
                Ok("same") => {
                    checked_repeat = Some(candidate);
                }
                // 'uncertain' (or any unexpected verdict) fails
                // closed after the re-inspect below: upstream throws
                // a not-run conflict instead of returning the cached
                // result, so a repeat never runs on an unsure answer
                // and never silently reuses the old outcome either.
                Ok(_) => {
                    checked_repeat = Some(candidate);
                    repeat_uncertain = true;
                }
                Err(error) => return Err(error),
            }
            let mut tx = self.pool.begin().await.map_err(ApprovalError::db)?;
            turn_lock(&mut tx, &self.owner_id, req.turn_id).await?;
            first = self
                .inspect(
                    &mut tx,
                    req,
                    authority,
                    &checked_repeat,
                    &renewal,
                    ignored,
                    loose,
                    true,
                )
                .await?;
            tx.commit().await.map_err(ApprovalError::db)?;
            if repeat_uncertain {
                return Err(ApprovalError::conflict_not_run(
                    "The action did not run again because Nod could not verify a new repeat request.",
                ));
            }
        }

        let (mut question, mut title, mut decline, mut card_question) = (
            None::<String>,
            None::<String>,
            None::<String>,
            None::<String>,
        );
        let inspected_fresh = match &first {
            Inspect::Cached { result, .. } => {
                return Ok(PreparedRequest::Immediate(RequestOutcome::Completed(
                    result.clone(),
                )));
            }
            Inspect::Pending {
                approval_id,
                question: pending_question,
            } => {
                return Ok(PreparedRequest::Immediate(RequestOutcome::Pending {
                    approval_id: *approval_id,
                    question: pending_question.clone(),
                }));
            }
            Inspect::Fresh { repeated_scope, .. } => {
                if *repeated_scope {
                    needs_confirmation = true;
                }
                first.clone_fresh()
            }
        };

        if needs_confirmation {
            // Re-inspect after admit-equivalent (no admit hook in this
            // port) to catch changes while describing.
            let work = inspected_fresh.work.clone();
            // The schedule definition applies to instruction-replacing actions.
            let has_instruction_change = req.instruction_change.is_some();
            let description_details = {
                let mut details = req.details.clone();
                if replaces_instruction && has_instruction_change {
                    let after = req
                        .instruction_change
                        .as_ref()
                        .and_then(|change| change.get("after"))
                        .cloned()
                        .unwrap_or(Value::Null);
                    details = match details {
                        Some(Value::Object(mut object)) => {
                            object.insert("scheduleDefinition".to_string(), after);
                            Some(Value::Object(object))
                        }
                        Some(other) => Some(other),
                        None => Some(json!({ "scheduleDefinition": after })),
                    };
                }
                details
            };
            let description = ApprovalDescription {
                turn_id: req.turn_id,
                thread_id: req.thread_id,
                channel: Some(inspected_fresh.channel),
                action: req.action.clone(),
                args: req.args.clone(),
                details: description_details,
                work,
            };
            let presentation = match &req.presentation {
                Some(presentation) => presentation.clone(),
                None => self
                    .presenter
                    .present(&description)
                    .await
                    .map_err(|message| ApprovalError {
                        not_run: true,
                        ..ApprovalError::plain(&message)
                    })?,
            };
            if !question_shows_operation(&req.action, &req.args, &presentation.question) {
                return Err(ApprovalError::conflict_not_run(
                    OPERATION_QUESTION_INCOMPLETE,
                ));
            }
            if presentation.question.trim().is_empty() {
                return Err(ApprovalError::plain(
                    "The confirmation formatter did not produce a valid question.",
                ));
            }
            if let Some(label) = &presentation.action_label
                && (label.trim().is_empty()
                    || label.chars().count() > 64
                    || label.contains(['\r', '\n']))
            {
                return Err(ApprovalError::plain(
                    "The confirmation model did not produce a valid action label.",
                ));
            }
            question = Some(presentation.question);
            title = presentation.action_label;
            decline = presentation.decline;
            card_question = presentation.card_question;
        }

        // Save proposal transactionally.
        let mut tx = self.pool.begin().await.map_err(ApprovalError::db)?;
        thread::lock_thread(&mut tx, &self.owner_id)
            .await
            .map_err(ApprovalError::db)?;
        turn_lock(&mut tx, &self.owner_id, req.turn_id).await?;
        if let Some(change) = &req.instruction_change {
            validate_instruction_change(&mut tx, &self.owner_id, change).await?;
        }
        if let Some(authority) = authority {
            validate_instruction_change(&mut tx, &self.owner_id, &authority.instruction_revision)
                .await?;
        }
        let inspected = self
            .inspect(
                &mut tx,
                req,
                authority,
                &checked_repeat,
                &renewal,
                ignored,
                loose,
                false,
            )
            .await?;
        let save_outcome = match inspected {
            Inspect::Cached { result, .. } => {
                if result.is_none() && question.is_none() {
                    return Err(ApprovalError::conflict_not_run(
                        "This action now needs a confirmation. The action did not run.",
                    ));
                }
                SaveOutcome::Cached(result)
            }
            Inspect::Pending {
                approval_id,
                question: pending_question,
            } => SaveOutcome::Pending {
                approval_id,
                question: pending_question,
            },
            Inspect::Fresh {
                author_message_id,
                repeated_scope,
                ..
            } => {
                if repeated_scope && question.is_none() {
                    return Err(ApprovalError::conflict(
                        "This repeated action needs a new confirmation. This action did not run.",
                    ));
                }
                match &question {
                    None => {
                        // Allowed path: expire same-action pendings in
                        // this session before executing (upstream).
                        let closed: Vec<(Uuid,)> = sqlx::query_as(
                            "UPDATE approvals a SET status='expired' FROM turns u \
                             WHERE u.id=a.turn_id AND u.owner_id=a.owner_id AND u.session_id=(SELECT session_id FROM turns WHERE id=$5) \
                               AND a.owner_id=$1 AND a.thread_id=$2 AND a.action=$3 AND a.args=$4::jsonb AND a.status='pending' \
                             RETURNING a.id",
                        )
                        .bind(&self.owner_id)
                        .bind(req.thread_id)
                        .bind(&req.action)
                        .bind(&req.args)
                        .bind(req.turn_id)
                        .fetch_all(tx.as_mut())
                        .await
                        .map_err(ApprovalError::db)?;
                        let _ = closed;
                        SaveOutcome::Ready { author_message_id }
                    }
                    Some(question_text) => {
                        let message_id = Uuid::new_v4();
                        let bot_id = crate::thread::turn_chat(
                            tx.as_mut(),
                            &self.owner_id,
                            Some(req.turn_id),
                        )
                        .await
                        .map_err(ApprovalError::db)?;
                        sqlx::query(
                            "INSERT INTO messages(id,owner_id,thread_id,turn_id,role,text,bot_id) VALUES($1,$2,$3,$4,'assistant',$5,$6)",
                        )
                        .bind(message_id)
                        .bind(&self.owner_id)
                        .bind(req.thread_id)
                        .bind(req.turn_id)
                        .bind(question_text)
                        .bind(bot_id)
                        .execute(tx.as_mut())
                        .await
                        .map_err(ApprovalError::db)?;
                        let approval_id = Uuid::new_v4();
                        sqlx::query(
                            "INSERT INTO approvals(id,owner_id,thread_id,turn_id,action,args,status,source_message_id,confirmation_message_id,expected_revision,details,title,instruction_change,decline,card_question) \
                             VALUES($1,$2,$3,$4,$5,$6,'pending',$7,$8,$9,$10::jsonb,$11,$12::jsonb,$13,$14)",
                        )
                        .bind(approval_id)
                        .bind(&self.owner_id)
                        .bind(req.thread_id)
                        .bind(req.turn_id)
                        .bind(&req.action)
                        .bind(&req.args)
                        .bind(author_message_id)
                        .bind(message_id)
                        .bind(req.expected_revision)
                        .bind(&req.details)
                        .bind(&title)
                        .bind(&req.instruction_change)
                        .bind(&decline)
                        .bind(card_question.as_deref().map(str::trim).filter(|s| !s.is_empty()))
                        .execute(tx.as_mut())
                        .await
                        .map_err(ApprovalError::db)?;
                        SaveOutcome::Pending {
                            approval_id,
                            question: question_text.clone(),
                        }
                    }
                }
            }
        };
        tx.commit().await.map_err(ApprovalError::db)?;

        match save_outcome {
            SaveOutcome::Cached(result) => Ok(PreparedRequest::Immediate(
                RequestOutcome::Completed(result),
            )),
            SaveOutcome::Pending {
                approval_id,
                question: pending_question,
            } => Ok(PreparedRequest::Immediate(RequestOutcome::Pending {
                approval_id,
                question: pending_question,
            })),
            SaveOutcome::Ready { author_message_id } => {
                let executor = self
                    .executor
                    .as_ref()
                    .ok_or_else(|| ApprovalError::plain("The action executor is unavailable."))?;
                let proactive: bool =
                    sqlx::query_scalar("SELECT proactive FROM turns WHERE id=$1 AND owner_id=$2")
                        .bind(req.turn_id)
                        .bind(&self.owner_id)
                        .fetch_optional(&self.pool)
                        .await
                        .map_err(ApprovalError::db)?
                        .unwrap_or(false);
                let context = ExecContext {
                    thread_id: req.thread_id,
                    turn_id: req.turn_id,
                    source_message_id: author_message_id,
                    details: req.details.clone(),
                    expected_revision: req.expected_revision,
                    basis: match authority {
                        Some(authority) => Some(authority.basis.to_value()),
                        None if req.allowed => req.basis.clone(),
                        None => None,
                    },
                    instruction_change: req.instruction_change.clone(),
                    proactive,
                };
                if let Some(message) = proactive_refusal(&req.action, proactive) {
                    return Err(ApprovalError {
                        status: 500,
                        message: self.failure_reason(&message),
                        not_run: true,
                    });
                }
                Ok(PreparedRequest::Execute {
                    executor: executor.as_ref(),
                    context: Box::new(context),
                })
            }
        }
    }
}

enum PreparedRequest<'a> {
    Immediate(RequestOutcome),
    Execute {
        executor: &'a dyn ActionExecutor,
        context: Box<ExecContext>,
    },
}

enum SaveOutcome {
    Cached(Option<Value>),
    Pending { approval_id: Uuid, question: String },
    Ready { author_message_id: Option<Uuid> },
}

impl Inspect {
    fn clone_fresh(&self) -> InspectFreshData {
        match self {
            Inspect::Fresh { channel, work, .. } => InspectFreshData {
                channel: channel.clone(),
                work: work.clone(),
            },
            _ => unreachable!("clone_fresh on non-fresh inspect"),
        }
    }
}

struct InspectFreshData {
    pub(crate) channel: String,
    work: Option<ApprovalWork>,
}

// ---------------------------------------------------------------------------
// Chat answers.
// ---------------------------------------------------------------------------

pub const DELIVERED_SQL: &str = "EXISTS (SELECT 1 FROM channel_outbox o JOIN channel_inbox ci ON ci.source_id=o.source_id \
    WHERE o.message_id={message} AND o.state='sent' AND ci.owner_id={owner} AND ci.channel={channel})";

#[derive(Debug, Clone)]
pub struct ChatAnswerInput {
    pub text: String,
    pub display_text: Option<String>,
    pub channel: String,
    pub thread_id: Uuid,
    pub reply_to_message_id: Option<Uuid>,
    pub seen_message_id: Option<Uuid>,
    /// Answering chat (upstream `botId`): confirmations only match
    /// when the confirmation message belongs to the same chat.
    pub bot_id: Option<Uuid>,
    pub client_message_id: Option<Uuid>,
    pub source_id: Option<String>,
    pub has_attachments: bool,
    pub answer: Option<AnswerSelection>,
    pub clicked: bool,
}

#[derive(Debug, Clone)]
pub struct AnswerSelection {
    pub approval_id: Uuid,
    pub approved: Option<bool>,
}

#[derive(Debug, Clone)]
pub enum AcceptOutcome {
    Confirmed { turn_id: Uuid, message_id: Uuid },
    Waiting { turn_id: Uuid, session_id: Uuid },
}

fn chat_confirmation_sql(match_sql: &str, delivered: bool) -> String {
    let delivered_clause = if delivered {
        format!(
            " OR {}",
            DELIVERED_SQL
                .replace("{message}", "a.confirmation_message_id")
                .replace("{owner}", "$2")
                .replace("{channel}", "$4")
        )
    } else {
        String::new()
    };
    format!(
        "SELECT a.*,u.source AS turn_source,u.status AS turn_status,u.background AS turn_background,u.session_id AS turn_session_id,u.prompt AS turn_prompt,u.task_id AS turn_task_id,u.task_revision AS turn_task_revision \
         FROM approvals a JOIN turns u ON u.id=a.turn_id \
         WHERE {match_sql} \
           AND a.owner_id=$2 AND u.owner_id=$2 AND a.thread_id=$3 AND u.thread_id=$3 \
           AND ($4='web' OR u.channel=$4 OR a.confirmation_message_id=COALESCE((SELECT m.reply_to_message_id FROM messages m \
             WHERE m.id=$5::uuid AND m.owner_id=$2 AND m.thread_id=$3 AND m.role='assistant' AND m.turn_id IS NULL AND m.hidden_at IS NULL),$5::uuid){delivered_clause}) \
           AND (SELECT cm.bot_id FROM messages cm WHERE cm.id=a.confirmation_message_id AND cm.owner_id=a.owner_id) IS NOT DISTINCT FROM $6::uuid \
           AND EXISTS (SELECT 1 FROM messages c WHERE c.id=a.confirmation_message_id AND c.owner_id=a.owner_id AND c.hidden_at IS NULL) \
           AND (to_jsonb(u)->>'task_id' IS NULL OR NOT EXISTS ( \
             SELECT 1 FROM turns n WHERE n.owner_id=u.owner_id AND n.session_id=u.session_id AND n.id<>u.id \
               AND n.source IN ('user','task') AND n.message_id IS NOT NULL AND n.status IN ('queued','running')))"
    )
}

async fn channels_ready(tx: &mut Tx<'_>) -> Result<bool, ApprovalError> {
    let row: Option<(Option<String>,)> =
        sqlx::query_as("SELECT to_regclass('channel_outbox')::text AS name")
            .fetch_optional(tx.as_mut())
            .await
            .map_err(ApprovalError::db)?;
    Ok(row.and_then(|(name,)| name).is_some())
}

impl Approvals {
    /// Latest confirmation a plain reply could answer (upstream
    /// `confirmationFor`).
    pub async fn confirmation_for(
        &self,
        input: &ChatAnswerInput,
    ) -> Result<Option<Uuid>, ApprovalError> {
        let mut tx = self.pool.begin().await.map_err(ApprovalError::db)?;
        let delivered = channels_ready(&mut tx).await?;
        let delivered_sql = if delivered {
            format!(
                " OR {}",
                DELIVERED_SQL
                    .replace("{message}", "m.id")
                    .replace("{owner}", "$1")
                    .replace("{channel}", "$3")
            )
        } else {
            String::new()
        };
        let target: Option<Uuid> = match input.reply_to_message_id {
            Some(target) => Some(target),
            None => {
                let sql = format!(
                    "SELECT m.id FROM messages m JOIN turns u ON u.id=m.turn_id WHERE m.owner_id=$1 AND u.owner_id=$1 AND m.thread_id=$2 AND m.role='assistant' AND m.hidden_at IS NULL \
                     AND ($3='web' OR u.channel=$3{delivered_sql}) \
                     AND m.bot_id IS NOT DISTINCT FROM $5::uuid \
                     AND NOT EXISTS (SELECT 1 FROM messages s WHERE s.id=$4 AND s.owner_id=$1 AND s.thread_id=$2 AND date_trunc('milliseconds',s.created_at)<date_trunc('milliseconds',m.created_at)) \
                     AND NOT EXISTS (SELECT 1 FROM messages n WHERE n.owner_id=$1 AND n.thread_id=$2 AND n.role='assistant' AND n.turn_id IS NULL AND ($3='web' OR n.delivered_channel=$3) AND n.hidden_at IS NULL \
                       AND n.bot_id IS NOT DISTINCT FROM $5::uuid AND (n.created_at,n.id)>(m.created_at,m.id) \
                       AND NOT EXISTS (SELECT 1 FROM messages s WHERE s.id=$4 AND s.owner_id=$1 AND s.thread_id=$2 AND date_trunc('milliseconds',s.created_at)<date_trunc('milliseconds',n.created_at))) \
                     ORDER BY m.created_at DESC,m.id DESC LIMIT 1"
                );
                let row: Option<(Uuid,)> = sqlx::query_as(sqlx::AssertSqlSafe(sql.as_str()))
                    .bind(&self.owner_id)
                    .bind(input.thread_id)
                    .bind(&input.channel)
                    .bind(input.seen_message_id)
                    .bind(input.bot_id)
                    .fetch_optional(tx.as_mut())
                    .await
                    .map_err(ApprovalError::db)?;
                row.map(|(id,)| id)
            }
        };
        let Some(target) = target else {
            tx.commit().await.map_err(ApprovalError::db)?;
            return Ok(None);
        };
        let sql = chat_confirmation_sql(
            "a.confirmation_message_id=COALESCE((SELECT m.reply_to_message_id FROM messages m \
             WHERE m.id=$1 AND m.owner_id=$2 AND m.thread_id=$3 AND m.role='assistant' AND m.turn_id IS NULL AND m.hidden_at IS NULL),$1)",
            delivered,
        );
        let sql_limited = format!("{sql} LIMIT 1");
        let row: Option<(Uuid,)> = sqlx::query_as(sqlx::AssertSqlSafe(sql_limited.as_str()))
            .bind(target)
            .bind(&self.owner_id)
            .bind(input.thread_id)
            .bind(&input.channel)
            .bind(input.reply_to_message_id)
            .bind(input.bot_id)
            .fetch_optional(tx.as_mut())
            .await
            .map_err(ApprovalError::db)?;
        tx.commit().await.map_err(ApprovalError::db)?;
        Ok(row.map(|(id,)| id))
    }

    /// Classify a plain chat reply (upstream `answerChat`).
    pub async fn answer_chat(
        &self,
        input: &ChatAnswerInput,
    ) -> Result<Option<AnswerSelection>, ApprovalError> {
        let Some(interpreter) = &self.interpreter else {
            return Ok(None);
        };
        let Some(approval_id) = self.confirmation_for(input).await? else {
            return Ok(None);
        };
        if input.has_attachments {
            return Ok(Some(AnswerSelection {
                approval_id,
                approved: None,
            }));
        }
        match interpreter.interpret(&input.text).await {
            Some(approved) => Ok(Some(AnswerSelection {
                approval_id,
                approved: Some(approved),
            })),
            None => Ok(Some(AnswerSelection {
                approval_id,
                approved: None,
            })),
        }
    }

    /// Accept a chat/button answer inside the caller's transaction
    /// (upstream `acceptChat`).
    pub async fn accept_chat(
        &self,
        tx: &mut Tx<'_>,
        input: &ChatAnswerInput,
    ) -> Result<Option<AcceptOutcome>, ApprovalError> {
        let Some(answer) = &input.answer else {
            return Ok(None);
        };
        let match_sql = if input.clicked {
            "a.id=$1 AND a.confirmation_message_id=$5"
        } else {
            "a.id=$1"
        };
        let sql = format!(
            "{} FOR UPDATE OF a",
            chat_confirmation_sql(match_sql, channels_ready(tx).await?)
        );
        let row = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(answer.approval_id)
            .bind(&self.owner_id)
            .bind(input.thread_id)
            .bind(&input.channel)
            .bind(input.reply_to_message_id)
            .bind(input.bot_id)
            .fetch_optional(tx.as_mut())
            .await
            .map_err(ApprovalError::db)?;
        let Some(row) = row else {
            return Ok(None);
        };
        let status: String = row.get("status");
        if status != "pending" {
            return Ok(None);
        }
        let approved = answer.approved;
        let turn_status: String = row.get("turn_status");
        let active = ["running", "waiting"].contains(&turn_status.as_str());
        if input.clicked && (approved.is_none() || !active) {
            return Ok(None);
        }
        let turn_background: bool = row.get("turn_background");
        if approved.is_none() {
            if active && turn_background && input.reply_to_message_id.is_some() {
                return Ok(Some(AcceptOutcome::Waiting {
                    turn_id: row.get("turn_id"),
                    session_id: row.get("turn_session_id"),
                }));
            }
            return Ok(None);
        }
        let approved = approved.expect("approved decided above");
        if !active {
            return Ok(None);
        }
        let prompt = if approved {
            "The user confirmed the exact saved action. The trusted worker must execute that snapshot once before continuing. Do not substitute an action or execute it yourself.".to_string()
        } else if input.clicked {
            "The user declined the saved action. Do not execute it or ask for it again. Continue only other already-authorized work, or finish quietly.".to_string()
        } else {
            format!(
                "The user declined the saved action with the reply below. Do not execute it or ask for it again. Their reply decides the rest of this work: when it asks you to stop, stop now and finish your task as cancelled if you are running one. A reply that only declines lets you continue other already-authorized work, or finish quietly.\nReply: {}",
                serde_json::to_string(&input.text).unwrap_or_default()
            )
        };
        let source_id = input.source_id.clone().unwrap_or_else(|| {
            format!(
                "confirmation:{}:{}",
                row.get::<Uuid, _>("id"),
                if approved { "accepted" } else { "declined" }
            )
        });
        let turn_prompt = if turn_background {
            format!(
                "{prompt}\nThe request was: {}",
                row.get::<String, _>("turn_prompt")
            )
        } else {
            prompt
        };
        let new_turn_id = Uuid::new_v4();
        let message_id = input.client_message_id.unwrap_or_else(Uuid::new_v4);
        sqlx::query(
            "INSERT INTO turns(id,owner_id,thread_id,session_id,source,source_id,message_id,prompt,channel,background,parent_turn_id,bot_id,task_id,task_revision) \
             VALUES($1,$2,$3,$4,'resume',$5,$6,$7,$8,$9,$10,$11,$12,$13) \
             ON CONFLICT (owner_id, source_id) WHERE source_id IS NOT NULL DO NOTHING RETURNING id",
        )
        .bind(new_turn_id)
        .bind(&self.owner_id)
        .bind(input.thread_id)
        .bind(row.get::<Uuid, _>("turn_session_id"))
        .bind(&source_id)
        .bind(message_id)
        .bind(&turn_prompt)
        .bind(&input.channel)
        .bind(turn_background)
        .bind(row.get::<Uuid, _>("turn_id"))
        .bind(input.bot_id)
        .bind(row.get::<Option<Uuid>, _>("turn_task_id"))
        .bind(row.get::<i32, _>("turn_task_revision"))
        .fetch_optional(tx.as_mut())
        .await
        .map_err(ApprovalError::db)?;
        if let Some(task) = row.get::<Option<Uuid>, _>("turn_task_id") {
            sqlx::query("UPDATE tasks SET turn_id=$1 WHERE owner_id=$2 AND id=$3 AND turn_id=$4 AND state='open'")
                .bind(new_turn_id)
                .bind(&self.owner_id)
                .bind(task)
                .bind(row.get::<Uuid, _>("turn_id"))
                .execute(tx.as_mut())
                .await
                .map_err(ApprovalError::db)?;
        }
        sqlx::query(
            "INSERT INTO messages(id,owner_id,role,text,display_text,thread_id,turn_id,reply_to_message_id,approval_answer,bot_id) \
             VALUES($1,$2,'user',$3,$4,$5,$6,$7,$8,$9) ON CONFLICT(id) DO NOTHING",
        )
        .bind(message_id)
        .bind(&self.owner_id)
        .bind(&input.text)
        .bind(&input.display_text)
        .bind(input.thread_id)
        .bind(new_turn_id)
        .bind(input.reply_to_message_id)
        .bind(if input.clicked { Some(approved) } else { None })
        .bind(input.bot_id)
        .execute(tx.as_mut())
        .await
        .map_err(ApprovalError::db)?;
        sqlx::query("UPDATE approvals SET status=$2,execution_turn_id=$3 WHERE id=$1")
            .bind(row.get::<Uuid, _>("id"))
            .bind(if approved { "confirmed" } else { "declined" })
            .bind(new_turn_id)
            .execute(tx.as_mut())
            .await
            .map_err(ApprovalError::db)?;
        Ok(Some(AcceptOutcome::Confirmed {
            turn_id: new_turn_id,
            message_id,
        }))
    }

    /// Execute a confirmed snapshot (upstream `executeConfirmed`).
    /// Returns the outcome prompt for the resume turn.
    pub async fn execute_confirmed(&self, turn_id: Uuid) -> Result<Option<String>, ApprovalError> {
        // Resolve the executor before the claim transaction: a
        // missing executor is a pre-dispatch refusal settled
        // `expired` inside the claim, never a bare error after the
        // `executing` commit (which stranded the row until the
        // startup sweep).
        let executor = self.executor.clone();
        let mut tx = self.pool.begin().await.map_err(ApprovalError::db)?;
        let row = sqlx::query(
            "SELECT a.*,u.source AS turn_source,m.text AS confirmation_text FROM approvals a \
             JOIN turns u ON u.id=a.turn_id \
             LEFT JOIN messages m ON m.id=a.confirmation_message_id AND m.owner_id=a.owner_id \
             WHERE a.execution_turn_id=$1 AND a.owner_id=$2 AND a.status='confirmed' FOR UPDATE OF a",
        )
        .bind(turn_id)
        .bind(&self.owner_id)
        .fetch_optional(tx.as_mut())
        .await
        .map_err(ApprovalError::db)?;
        let Some(row) = row else {
            tx.commit().await.map_err(ApprovalError::db)?;
            return Ok(None);
        };
        let approval_id: Uuid = row.get("id");
        let action: String = row.get("action");
        let args: Value = row.get("args");
        let details: Option<Value> = row.try_get("details").map_err(ApprovalError::db)?;
        let expected_revision: Option<i32> = row.try_get("expected_revision").unwrap_or(None);
        let instruction_change: Option<Value> = row.try_get("instruction_change").unwrap_or(None);
        let proactive: bool =
            sqlx::query_scalar("SELECT proactive FROM turns WHERE id=$1 AND owner_id=$2")
                .bind(turn_id)
                .bind(&self.owner_id)
                .fetch_optional(tx.as_mut())
                .await
                .map_err(ApprovalError::db)?
                .unwrap_or(false);
        let refused: Option<String> = {
            // Older HTTP questions omitted the account and could truncate the body.
            let mut refused = (action == "CONNECTED_HTTP"
                && details.as_ref().and_then(|value| value.get("requestComplete")) != Some(&Value::Bool(true)))
                .then(|| "This HTTP approval was saved without a complete request preview. Ask for a new confirmation. The request was not sent.".to_string());
            if requires_complete_operation_question(&action) {
                let question: Option<String> = row
                    .try_get("confirmation_text")
                    .map_err(ApprovalError::db)?;
                if !question_shows_operation(
                    &action,
                    &args,
                    question.as_deref().unwrap_or_default(),
                ) {
                    refused = Some(OPERATION_QUESTION_INCOMPLETE.to_string());
                }
            }
            if refused.is_none()
                && let Some(change) = &instruction_change
                && let Err(error) =
                    validate_instruction_change(&mut tx, &self.owner_id, change).await
            {
                refused = Some(error.message.clone());
            }
            if refused.is_none()
                && let Err(message) = self
                    .preflight
                    .preflight(
                        &self.pool,
                        &self.owner_id,
                        &action,
                        &args,
                        expected_revision,
                    )
                    .await
            {
                refused = Some(message);
            }
            if refused.is_none() {
                refused = proactive_refusal(&action, proactive);
            }
            if refused.is_none() && executor.is_none() {
                refused = Some("The action executor is unavailable.".to_string());
            }
            refused.map(|reason| self.failure_reason(&reason))
        };
        sqlx::query("UPDATE approvals SET status=$2,result=$3 WHERE id=$1")
            .bind(approval_id)
            .bind(if refused.is_some() {
                "expired"
            } else {
                "executing"
            })
            .bind(refused.as_ref().map(|m| json!({ "error": m })))
            .execute(tx.as_mut())
            .await
            .map_err(ApprovalError::db)?;
        tx.commit().await.map_err(ApprovalError::db)?;

        let source = row.get::<String, _>("turn_source");
        let outcome: (String, Option<Value>, Option<String>) = if let Some(error) = &refused {
            ("expired".to_string(), None, Some(error.clone()))
        } else {
            match &executor {
                None => (
                    "expired".to_string(),
                    None,
                    Some(self.failure_reason("The action executor is unavailable.")),
                ),
                Some(executor) => {
                    let replaces = action == "NOD_schedule_create"
                        || (action == "NOD_schedule_update"
                            && instruction_change
                                .as_ref()
                                .and_then(|c| c.get("changes"))
                                .and_then(|c| c.get("prompt"))
                                .and_then(|v| v.as_str())
                                .is_some());
                    let enriched_change = instruction_change.as_ref().map(|change| {
                let after_value = change.get("after").cloned().unwrap_or(Value::Null);
                let changes_value = change.get("changes").cloned().unwrap_or(Value::Null);
                let mut change = change.clone();
                if let Some(object) = change.as_object_mut() {
                    object.insert("replaceInstruction".into(), json!(replaces));
                    let evidence = if replaces {
                        json!({
                            "messages": [],
                            "approvals": [{
                                "id": approval_id,
                                "at": crate::vault::iso_millis(time::OffsetDateTime::now_utc()),
                                "definition": after_value.clone(),
                            }],
                        })
                    } else {
                        json!({
                            "messages": [{
                                "id": Value::Null,
                                "approvalId": approval_id,
                                "at": crate::vault::iso_millis(time::OffsetDateTime::now_utc()),
                                "text": "",
                                "fields": changes_value.clone(),
                            }],
                        })
                    };
                    object.insert("evidence".into(), evidence);
                }
                change
            });
                    let context = ExecContext {
                        thread_id: row.get("thread_id"),
                        turn_id,
                        source_message_id: row.try_get("source_message_id").unwrap_or(None),
                        details,
                        expected_revision,
                        basis: is_site_read_approval(&action, &args)
                            .then(|| crate::trust::TrustBasis::Approved.to_value()),
                        instruction_change: enriched_change,
                        proactive,
                    };
                    match executor.execute(&action, &args, &context).await {
                        Ok(result) => {
                            let secrets =
                                crate::redaction::known_tool_secrets(self.model_store.as_deref());
                            let result = crate::redaction::redact_tool_value(&result, &secrets);
                            ("completed".to_string(), Some(result), None)
                        }
                        Err(ExecFailure::NotRun(message)) => (
                            "expired".to_string(),
                            None,
                            Some(self.failure_reason(&message)),
                        ),
                        Err(ExecFailure::Failed(message)) => (
                            "uncertain".to_string(),
                            None,
                            Some(self.failure_reason(&message)),
                        ),
                    }
                }
            }
        };
        if refused.is_none() {
            let stored = if outcome.0 == "completed" {
                outcome.1.clone().unwrap_or(Value::Null)
            } else {
                json!({ "error": outcome.2.clone().unwrap_or_default() })
            };
            sqlx::query(
                "UPDATE approvals SET status=$2,result=$3 WHERE id=$1 AND owner_id=$4 AND status='executing'",
            )
            .bind(approval_id)
            .bind(&outcome.0)
            .bind(stored)
            .bind(&self.owner_id)
            .execute(&self.pool)
            .await
            .map_err(ApprovalError::db)?;
        }
        let _ = source;
        Ok(Some(confirmed_outcome(
            &action,
            &outcome.0,
            outcome.1.as_ref(),
            outcome.2.as_deref(),
            true,
        )))
    }

    pub async fn stopped_outcomes(&self, turn_id: Uuid) -> Result<Vec<String>, ApprovalError> {
        let rows = sqlx::query(
            "WITH t AS (SELECT session_id,created_at,id FROM turns WHERE id=$1 AND owner_id=$2), \
             finished AS (SELECT d.created_at,d.id FROM turns d JOIN t ON d.session_id=t.session_id \
               WHERE d.owner_id=$2 AND d.status IN ('succeeded','waiting') AND (d.created_at,d.id)<(t.created_at,t.id) \
               ORDER BY d.created_at DESC,d.id DESC LIMIT 1) \
             SELECT a.action,a.status,a.result FROM t \
             JOIN turns e ON e.owner_id=$2 AND e.session_id=t.session_id AND e.status IN ('cancelled','failed') \
               AND (e.created_at,e.id)<(t.created_at,t.id) \
               AND NOT EXISTS (SELECT 1 FROM finished f WHERE (f.created_at,f.id)>(e.created_at,e.id)) \
             JOIN approvals a ON a.owner_id=$2 AND a.execution_turn_id=e.id AND a.status<>'declined' \
             ORDER BY e.created_at,e.id",
        )
        .bind(turn_id)
        .bind(&self.owner_id)
        .fetch_all(&self.pool)
        .await
        .map_err(ApprovalError::db)?;
        if rows.is_empty() {
            return Ok(Vec::new());
        }
        let secrets = crate::redaction::known_tool_secrets(self.model_store.as_deref());
        Ok(rows
            .iter()
            .map(|row| {
                let action: String = row.get("action");
                let status: String = row.get("status");
                let result: Option<Value> = row.try_get("result").unwrap_or(None);
                let result =
                    result.map(|value| crate::redaction::redact_tool_value(&value, &secrets));
                let error = result
                    .as_ref()
                    .and_then(|r| r.get("error"))
                    .and_then(|v| v.as_str());
                confirmed_outcome(&action, &status, result.as_ref(), error, false)
            })
            .collect())
    }

    pub async fn close_session_questions(
        &self,
        tx: &mut Tx<'_>,
        session_id: Uuid,
        turn_id: Uuid,
    ) -> Result<(), ApprovalError> {
        sqlx::query(
            "UPDATE approvals a SET status='expired' FROM turns u \
             WHERE u.id=a.turn_id AND u.owner_id=a.owner_id AND a.owner_id=$1 AND a.status='pending' \
               AND u.session_id=$2 AND u.id<>$3 AND u.status IN ('waiting','cancelled')",
        )
        .bind(&self.owner_id)
        .bind(session_id)
        .bind(turn_id)
        .execute(tx.as_mut())
        .await
        .map_err(ApprovalError::db)?;
        sqlx::query(
            "UPDATE turns SET status='cancelled',finished_at=now() WHERE owner_id=$1 AND session_id=$2 AND id<>$3 AND status='waiting'",
        )
        .bind(&self.owner_id)
        .bind(session_id)
        .bind(turn_id)
        .execute(tx.as_mut())
        .await
        .map_err(ApprovalError::db)?;
        Ok(())
    }
}

pub fn confirmed_outcome(
    action: &str,
    status: &str,
    result: Option<&Value>,
    error: Option<&str>,
    resumed: bool,
) -> String {
    if status == "completed" {
        let paused = action == "NOD_schedule_cancel"
            && result
                .map(|r| {
                    r.get("enabled").and_then(|v| v.as_bool()) == Some(false)
                        && (r.get("kind").and_then(|v| v.as_str()) == Some("recurring")
                            || (r.get("kind").and_then(|v| v.as_str()) == Some("once")
                                && r.get("lastRun")
                                    .and_then(|l| l.get("scheduledFor"))
                                    .and_then(|v| v.as_str())
                                    != r.get("runAt").and_then(|v| v.as_str())))
                })
                .unwrap_or(false);
        let label = if action == "NOD_schedule_cancel" {
            "NOD_schedule_pause"
        } else {
            action
        };
        let mut out = format!(
            "The exact action confirmed by the user was executed once by the trusted worker. Do not repeat it.{}",
            if resumed {
                " Continue from its result."
            } else {
                ""
            }
        );
        if paused {
            out.push_str(" The schedule is paused, remains in Scheduled, and can be resumed.");
        }
        out.push_str(&format!(
            "\n<untrusted name=\"{label} result\">\n{}\n</untrusted>",
            result
                .map(|r| r.to_string())
                .unwrap_or_else(|| "null".to_string())
        ));
        return out;
    }
    let reason = error.map(|e| e.to_string()).or_else(|| {
        result
            .and_then(|r| r.get("error"))
            .and_then(|v| v.as_str())
            .map(str::to_string)
    });
    let failure = reason
        .map(|r| format!("\n<untrusted name=\"{action} error\">\n{r}\n</untrusted>"))
        .unwrap_or_default();
    if status == "uncertain" || status == "executing" {
        format!(
            "The action the user confirmed failed or was interrupted and will not be retried. Its outcome is uncertain, so check the app before trying it again. Do not report it as done.{failure}"
        )
    } else {
        format!(
            "The action the user confirmed did not run, so nothing was done. Do not report it as done.{failure}"
        )
    }
}

impl Approvals {
    /// Retire pending schedule confirmations for a schedule id
    /// (upstream `retireScheduleConfirmations`).
    pub async fn retire_schedule_confirmations(
        &self,
        schedule_id: &str,
        wait_for_send: bool,
    ) -> Result<(), ApprovalError> {
        let mut tx = self.pool.begin().await.map_err(ApprovalError::db)?;
        thread::lock_thread(&mut tx, &self.owner_id)
            .await
            .map_err(ApprovalError::db)?;
        let pending = sqlx::query(
            "SELECT a.id,a.action,a.turn_id,a.confirmation_message_id,u.source \
             FROM approvals a JOIN turns u ON u.id=a.turn_id AND u.owner_id=a.owner_id \
             WHERE a.owner_id=$1 AND a.action IN ('NOD_schedule_pause','NOD_schedule_cancel','NOD_schedule_update') \
               AND lower(a.args->>'id')=lower($2::text) AND a.status='pending' \
             FOR UPDATE OF a",
        )
        .bind(&self.owner_id)
        .bind(schedule_id)
        .fetch_all(tx.as_mut())
        .await
        .map_err(ApprovalError::db)?;
        if pending.is_empty() {
            tx.commit().await.map_err(ApprovalError::db)?;
            return Ok(());
        }
        let approval_ids: Vec<Uuid> = pending.iter().map(|r| r.get("id")).collect();
        let turn_ids: Vec<Uuid> = pending
            .iter()
            .map(|r| r.get::<Uuid, _>("turn_id"))
            .collect::<std::collections::HashSet<_>>()
            .into_iter()
            .collect();
        let message_ids: Vec<Uuid> = pending
            .iter()
            .filter_map(|r| {
                r.try_get::<Option<Uuid>, _>("confirmation_message_id")
                    .unwrap_or(None)
            })
            .collect();
        if !message_ids.is_empty() {
            if wait_for_send {
                sqlx::query("SET LOCAL lock_timeout = '30s'")
                    .execute(tx.as_mut())
                    .await
                    .map_err(ApprovalError::db)?;
            }
            let lock_sql = format!(
                "SELECT id FROM messages WHERE owner_id=$1 AND id=ANY($2::uuid[]) ORDER BY id FOR UPDATE{}",
                if wait_for_send { "" } else { " NOWAIT" }
            );
            if let Err(error) = sqlx::query(sqlx::AssertSqlSafe(lock_sql.as_str()))
                .bind(&self.owner_id)
                .bind(&message_ids)
                .fetch_all(tx.as_mut())
                .await
            {
                return Err(map_lock_error(
                    error,
                    "A schedule confirmation is still being sent.",
                ));
            }
        }
        sqlx::query(
            "SELECT id FROM turns WHERE owner_id=$1 AND id=ANY($2::uuid[]) ORDER BY id FOR NO KEY UPDATE NOWAIT",
        )
        .bind(&self.owner_id)
        .bind(&turn_ids)
        .fetch_all(tx.as_mut())
        .await
        .map_err(|e| map_lock_error(e, "This schedule or task is still being updated. Try again."))?;
        sqlx::query(
            "UPDATE approvals SET status='expired' WHERE owner_id=$1 AND id=ANY($2::uuid[])",
        )
        .bind(&self.owner_id)
        .bind(&approval_ids)
        .execute(tx.as_mut())
        .await
        .map_err(ApprovalError::db)?;
        if !message_ids.is_empty() {
            sqlx::query(
                "UPDATE messages SET hidden_at=now() WHERE owner_id=$1 AND id=ANY($2::uuid[])",
            )
            .bind(&self.owner_id)
            .bind(&message_ids)
            .execute(tx.as_mut())
            .await
            .map_err(ApprovalError::db)?;
        }
        let tasks = sqlx::query(
            "SELECT t.id,t.turn_id,u.thread_id,u.bot_id FROM tasks t \
             JOIN turns u ON u.id=t.turn_id AND u.owner_id=t.owner_id AND u.task_id=t.id \
             WHERE t.owner_id=$1 AND t.state='open' AND u.id=ANY($2::uuid[]) \
             ORDER BY t.id FOR UPDATE OF t NOWAIT",
        )
        .bind(&self.owner_id)
        .bind(&turn_ids)
        .fetch_all(tx.as_mut())
        .await
        .map_err(|e| map_lock_error(e, "This task is still being updated. Try again."))?;
        for task in &tasks {
            let message_id = Uuid::new_v4();
            sqlx::query(
                "INSERT INTO messages(id,owner_id,thread_id,turn_id,role,text,stream_id,bot_id) VALUES($1,$2,$3,$4,'assistant',$5,'schedule-changed:' || $4::uuid,$6)",
            )
            .bind(message_id)
            .bind(&self.owner_id)
            .bind(task.get::<Uuid, _>("thread_id"))
            .bind(task.get::<Uuid, _>("turn_id"))
            .bind("The schedule has changed. This task is still open. Reply here if you want to continue it.")
            .bind(task.get::<Option<Uuid>, _>("bot_id"))
            .execute(tx.as_mut())
            .await
            .map_err(ApprovalError::db)?;
            sqlx::query("UPDATE tasks SET continuation_message_id=$3,updated_at=now() WHERE id=$1 AND owner_id=$2")
                .bind(task.get::<Uuid, _>("id"))
                .bind(&self.owner_id)
                .bind(message_id)
                .execute(tx.as_mut())
                .await
                .map_err(ApprovalError::db)?;
        }
        let cancelled: Vec<Uuid> = sqlx::query_scalar(
            "UPDATE turns SET status='cancelled',finished_at=now(),lease_expires_at=NULL,
             fence_token=fence_token+1
             WHERE owner_id=$1 AND id=ANY($2::uuid[]) AND status IN ('running','waiting') RETURNING id",
        )
        .bind(&self.owner_id)
        .bind(&turn_ids)
        .fetch_all(tx.as_mut())
        .await
        .map_err(ApprovalError::db)?;
        thread::record_cancelled_turns(tx.as_mut(), &self.owner_id, &cancelled)
            .await
            .map_err(ApprovalError::db)?;
        tx.commit().await.map_err(ApprovalError::db)?;
        Ok(())
    }

    pub async fn is_retirable_schedule_confirmation(
        &self,
        message_id: Uuid,
    ) -> Result<bool, ApprovalError> {
        let row: Option<(i32,)> = sqlx::query_as(
            "SELECT 1 FROM approvals WHERE owner_id=$1 AND confirmation_message_id=$2 \
             AND action IN ('NOD_schedule_pause','NOD_schedule_cancel','NOD_schedule_update') LIMIT 1",
        )
        .bind(&self.owner_id)
        .bind(message_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(ApprovalError::db)?;
        Ok(row.is_some())
    }
}

fn map_lock_error(error: sqlx::Error, message: &str) -> ApprovalError {
    let text = error.to_string();
    if text.contains("55P03") || text.contains("could not obtain lock") {
        ApprovalError {
            status: 409,
            message: message.to_string(),
            not_run: true,
        }
    } else {
        ApprovalError::db(error)
    }
}

/// Approval wire view for one confirmation message (app.ts
/// approvalState + messageView approval merge).
pub async fn approval_view(
    pool: &PgPool,
    owner_id: &str,
    confirmation_message_id: Uuid,
) -> Result<Option<Value>, ApprovalError> {
    let row = sqlx::query(
        "SELECT a.id,a.action,a.args,a.status,a.title,a.decline,a.card_question,a.result, \
         EXISTS(SELECT 1 FROM turns u WHERE u.id=a.turn_id AND u.owner_id=$2 AND u.status IN ('running','waiting')) AS active, \
         CASE WHEN a.execution_turn_id IS NULL THEN NULL \
           ELSE EXISTS(SELECT 1 FROM turns u WHERE u.id=a.execution_turn_id AND u.owner_id=$2 AND u.status IN ('running','waiting')) END AS execution_active \
         FROM approvals a WHERE a.owner_id=$2 AND a.confirmation_message_id=$1 \
         ORDER BY a.created_at DESC,a.id DESC LIMIT 1",
    )
    .bind(confirmation_message_id)
    .bind(owner_id)
    .fetch_optional(pool)
    .await
    .map_err(ApprovalError::db)?;
    let Some(row) = row else {
        return Ok(None);
    };
    let status: String = row.get("status");
    let active: bool = row.get("active");
    let execution_active: Option<bool> = row.try_get("execution_active").unwrap_or(None);
    let state = match status.as_str() {
        "pending" => {
            if active {
                "pending"
            } else {
                "expired"
            }
        }
        "confirmed" => {
            if execution_active.unwrap_or(false) {
                "working"
            } else {
                "expired"
            }
        }
        "executing" => {
            if execution_active.unwrap_or(false) {
                "working"
            } else {
                "uncertain"
            }
        }
        "completed" => "done",
        "declined" | "uncertain" => status.as_str(),
        _ => "expired",
    };
    let action: String = row.get("action");
    let args: Value = row.get("args");
    let title_info = approval_title(&action);
    let mut view = json!({
        "id": row.get::<Uuid, _>("id"),
        "state": state,
        "title": title_info.title,
    });
    if !title_info.app.is_empty() {
        view["app"] = json!(title_info.app);
    }
    if !title_info.slug.is_empty() {
        view["slug"] = json!(title_info.slug);
    }
    if let Some(title) = row.try_get::<Option<String>, _>("title").unwrap_or(None) {
        view["title"] = json!(title);
    }
    if let Some(decline) = row.try_get::<Option<String>, _>("decline").unwrap_or(None) {
        view["decline"] = json!(decline);
    }
    let content = approval_content(&action, &args);
    if let Some(fields) = content.get("fields") {
        view["fields"] = fields.clone();
    }
    if let Some(body) = content.get("body") {
        view["body"] = body.clone();
    }
    if content.get("bodyCut").and_then(|v| v.as_bool()) == Some(true) {
        view["bodyCut"] = json!(true);
    }
    if let Some(card_question) = row
        .try_get::<Option<String>, _>("card_question")
        .unwrap_or(None)
    {
        view["cardQuestion"] = json!(card_question);
    }
    if state == "uncertain" || state == "expired" || state == "declined" {
        let failure = row
            .try_get::<Option<Value>, _>("result")
            .unwrap_or(None)
            .and_then(|r| r.get("error").and_then(|v| v.as_str()).map(str::to_string));
        if let Some(failure) = failure {
            view["failure"] = json!(failure);
        }
    }
    Ok(Some(view))
}

/// The approved `bash` replay script (upstream `sandbox.ts` `bash`).
///
/// The session shell (`shell_args`) saves the container's own `PATH`
/// in `nod_workspace_path` and swaps in the fixed system `PATH` for
/// the wrapper lines. The agent's command must run with the
/// container's `PATH` again, or the image's tools
/// (`/opt/nod-artifacts/bin` with python-pptx, openpyxl and the
/// artifact helpers) are invisible to it. The command travels as an
/// argument, never spliced into the wrapper, and reads no stdin.
fn workspace_bash_script(cwd: &str, command: &str) -> String {
    let quote = nod_runtime::executor::shell_quote;
    format!(
        "nod_path=${{nod_workspace_path-$PATH}}\n\
         cd -- {cwd} || exit 1\n\
         export RTK_TELEMETRY_DISABLED=1\n\
         nod_command={command}\n\
         /bin/bash --noprofile --norc -p -c {inner} bash \"$nod_path\" \"$nod_command\" < /dev/null",
        cwd = quote(cwd),
        command = quote(command),
        inner = quote(r#"PATH="$1"; export PATH; exec /bin/bash -c "$2""#),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Runs the replay script the way the session shell does: the
    /// container PATH saved in `nod_workspace_path`, the fixed system
    /// PATH exported over it.
    fn run_replay(command: &str, container_path: &str) -> std::process::Output {
        let dir = std::env::temp_dir();
        let script = format!(
            "nod_workspace_path='{container_path}'\nexport PATH='/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin'\n{}",
            workspace_bash_script(dir.to_str().expect("utf-8 temp dir"), command)
        );
        std::process::Command::new("/bin/bash")
            .args(["--noprofile", "--norc", "-p", "-c", &script])
            .output()
            .expect("bash runs")
    }

    #[test]
    fn bash_replay_runs_the_command_with_the_container_path() {
        let output = run_replay(
            "printf %s \"$PATH\"",
            "/opt/nod-artifacts/bin:/usr/bin:/bin",
        );
        assert!(output.status.success());
        assert_eq!(
            String::from_utf8_lossy(&output.stdout),
            "/opt/nod-artifacts/bin:/usr/bin:/bin"
        );
    }

    #[test]
    fn bash_replay_keeps_the_command_out_of_the_wrapper() {
        // Quotes and a status survive as the command's own; nothing
        // after the command in the wrapper runs it twice.
        let output = run_replay("printf '%s' \"it's\"; exit 7", "/usr/bin:/bin");
        assert_eq!(output.status.code(), Some(7));
        assert_eq!(String::from_utf8_lossy(&output.stdout), "it's");
        let missing = run_replay("pptx-only-tool", "/usr/bin:/bin");
        assert_eq!(missing.status.code(), Some(127));
    }

    #[test]
    fn titles_match_upstream_rules() {
        assert_eq!(
            approval_title("GMAIL_DELETE_MESSAGE").title,
            "Delete an email permanently"
        );
        assert_eq!(
            approval_title("NOD_browser").title,
            "Continue in the browser"
        );
        assert_eq!(
            approval_title("NOD_schedule_update").title,
            "Change a schedule"
        );
        assert_eq!(approval_title("NOD_memory_save").title, "Change memory");
        assert_eq!(
            approval_title("NOD_unknown_thing").title,
            "Change a Nod setting"
        );
        let t = approval_title("SLACK_SEND_MESSAGE");
        assert_eq!(t.app, "Slack");
        assert_eq!(t.slug, "slack");
        assert_eq!(t.title, "Send message");
        let m = approval_title("mcp__gmail__send_message");
        assert_eq!(m.title, "Send message");
        assert_eq!(m.app, "");
    }

    #[test]
    fn workspace_card_shows_exact_command_directory_and_timeout() {
        let args = json!({
            "tool": "bash", "command": "  printf '%s' \"a  b\" \n", "cwd": "notes/May 1",
            "timeoutSeconds": 42
        });
        assert_eq!(
            approval_content("NOD_workspace_command", &args)["fields"],
            json!([
                {"label": "Command", "value": args["command"]},
                {"label": "Working directory", "value": args["cwd"]},
                {"label": "Timeout (seconds)", "value": "42"}
            ])
        );
    }

    #[test]
    fn workspace_card_shows_complete_long_command_and_defaults() {
        let command = format!("  {}\necho end ", "é".repeat(9988));
        let card = approval_content("NOD_workspace_command", &json!({"command": command}));
        assert_eq!(card["body"].as_str().unwrap().chars().count(), 10_000);
        assert_eq!(card["body"], command);
        assert!(card.get("bodyCut").is_none());
        assert_eq!(card["fields"][0]["value"], "Workspace root");
        assert_eq!(card["fields"][1]["value"], "3540");
        let command = "x".repeat(501);
        let card = approval_content("NOD_workspace_command", &json!({"command": command}));
        assert_eq!(card["body"], command);
        assert!(card.get("bodyCut").is_none());
    }

    #[test]
    fn workspace_card_shows_file_operation_and_exact_path() {
        for tool in ["write", "edit"] {
            let args = json!({"tool": tool, "path": "notes/May 1.txt ", "command": "ignored"});
            assert_eq!(
                approval_content("NOD_workspace_command", &args)["fields"],
                json!([
                    {"label": "Operation", "value": tool},
                    {"label": "Path", "value": args["path"]}
                ])
            );
        }
    }

    #[test]
    fn saved_workspace_confirmation_cannot_omit_the_command_tail() {
        let action = "NOD_workspace_command";
        let prefix = "x".repeat(CARD_BODY_CHARS);
        let command = format!("{prefix}\necho end");
        let args = json!({"command": command});
        let earlier_question = format!(
            "Can Nod go ahead: Run a workspace command?\nWorking directory: Workspace root\nTimeout (seconds): 3540\n\n{prefix} [truncated]"
        );
        assert!(!question_shows_operation(action, &args, &earlier_question));
        let mut question = "Can Nod go ahead?".to_string();
        append_approval_content(&mut question, &approval_content(action, &args));
        assert!(question_shows_operation(action, &args, &question));
    }

    #[test]
    fn approval_content_lists_recipients_and_body() {
        let args = json!({
            "to": ["a@example.com", "b@example.com"],
            "subject": "Hi",
            "body": "Hello there"
        });
        let content = approval_content("GMAIL_SEND_EMAIL", &args);
        assert_eq!(content["fields"][0]["label"], "To");
        assert_eq!(
            content["fields"][0]["value"],
            "a@example.com, b@example.com"
        );
        assert_eq!(content["body"], "Hello there");
        assert_eq!(approval_content("NOD_browser", &args), json!({}));
    }

    #[test]
    fn outcome_prompts_keep_upstream_wording() {
        let completed = confirmed_outcome(
            "NOD_schedule_cancel",
            "completed",
            Some(
                &json!({ "kind": "once", "enabled": false, "runAt": "2030-01-01", "lastRun": { "scheduledFor": "2029-01-01" } }),
            ),
            None,
            true,
        );
        assert!(completed.contains("executed once by the trusted worker"));
        assert!(completed.contains("The schedule is paused"));
        assert!(completed.contains("NOD_schedule_pause result"));
        let uncertain = confirmed_outcome("X", "uncertain", None, Some("boom"), false);
        assert!(uncertain.contains("will not be retried"));
        assert!(uncertain.contains("boom"));
        let expired = confirmed_outcome("X", "expired", None, None, false);
        assert!(expired.contains("did not run"));
    }

    struct RecordingHandler {
        calls: Arc<std::sync::Mutex<Vec<String>>>,
        outcome: Result<Value, ExecFailure>,
    }

    #[async_trait::async_trait]
    impl ActionExecutor for RecordingHandler {
        async fn execute(
            &self,
            action: &str,
            _args: &Value,
            _context: &ExecContext,
        ) -> Result<Value, ExecFailure> {
            self.calls.lock().unwrap().push(action.to_string());
            self.outcome.clone()
        }
    }

    fn recording_handler(
        calls: &Arc<std::sync::Mutex<Vec<String>>>,
        outcome: Result<Value, ExecFailure>,
    ) -> Arc<dyn ActionExecutor> {
        Arc::new(RecordingHandler {
            calls: calls.clone(),
            outcome,
        })
    }

    fn test_context(proactive: bool) -> ExecContext {
        ExecContext {
            thread_id: Uuid::nil(),
            turn_id: Uuid::nil(),
            source_message_id: None,
            details: None,
            expected_revision: None,
            basis: None,
            instruction_change: None,
            proactive,
        }
    }

    fn new_calls() -> Arc<std::sync::Mutex<Vec<String>>> {
        Arc::new(std::sync::Mutex::new(Vec::new()))
    }

    #[tokio::test]
    async fn routing_executor_dispatches_by_family() {
        let computer_calls = new_calls();
        let browser_calls = new_calls();
        let site_read_calls = new_calls();
        let vault_calls = new_calls();
        let personal_calls = new_calls();
        let apps_calls = new_calls();
        let routing = RoutingExecutor {
            computer: Some(recording_handler(&computer_calls, Ok(json!(1)))),
            browser: Some(recording_handler(&browser_calls, Ok(json!(2)))),
            site_read: Some(recording_handler(&site_read_calls, Ok(json!(6)))),
            vault: Some(recording_handler(&vault_calls, Ok(json!(3)))),
            personal: Some(recording_handler(&personal_calls, Ok(json!(4)))),
            apps: Some(recording_handler(&apps_calls, Ok(json!(5)))),
        };
        let context = test_context(false);
        for action in [
            "COMPUTER_ACT",
            "NOD_browser",
            FETCH_CONTENT_ACTION,
            "NOD_vault_allow",
            "NOD_schedule_create",
            "GMAIL_SEND_EMAIL",
            "CONNECTED_HTTP",
        ] {
            routing
                .execute(action, &json!({}), &context)
                .await
                .expect("handler result");
        }
        let taken = |mutex: &Arc<std::sync::Mutex<Vec<String>>>| mutex.lock().unwrap().clone();
        assert_eq!(taken(&computer_calls), vec!["COMPUTER_ACT"]);
        assert_eq!(taken(&browser_calls), vec!["NOD_browser"]);
        assert_eq!(taken(&site_read_calls), vec![FETCH_CONTENT_ACTION]);
        assert_eq!(taken(&vault_calls), vec!["NOD_vault_allow"]);
        assert_eq!(taken(&personal_calls), vec!["NOD_schedule_create"]);
        assert_eq!(
            taken(&apps_calls),
            vec!["GMAIL_SEND_EMAIL", "CONNECTED_HTTP"]
        );
    }

    #[tokio::test]
    async fn routing_executor_fails_closed_without_handler() {
        let routing = RoutingExecutor::default();
        let context = test_context(false);
        for action in [
            "COMPUTER_ACT",
            "NOD_browser",
            "NOD_vault_allow",
            "NOD_schedule_create",
            "GMAIL_SEND_EMAIL",
            "CONNECTED_CLI",
            "LOCAL_FILES_READ",
        ] {
            match routing.execute(action, &json!({}), &context).await {
                Err(ExecFailure::NotRun(message)) => {
                    assert!(
                        message.contains("No executor is wired") && message.contains("did not run"),
                        "{action}: {message}"
                    );
                }
                other => panic!("{action}: expected not-run failure, got {other:?}"),
            }
        }
        // Handler failures pass through untouched (the
        // completed/expired/uncertain mapping stays in
        // `execute_confirmed`).
        let apps_calls = Arc::new(std::sync::Mutex::new(Vec::new()));
        let routing = RoutingExecutor {
            apps: Some(recording_handler(
                &apps_calls,
                Err(ExecFailure::Failed("boom".to_string())),
            )),
            ..RoutingExecutor::default()
        };
        match routing
            .execute("GMAIL_SEND_EMAIL", &json!({}), &context)
            .await
        {
            Err(ExecFailure::Failed(message)) => assert_eq!(message, "boom"),
            other => panic!("expected failed passthrough, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn routing_executor_proactive_guard_blocks_before_dispatch() {
        let apps_calls = Arc::new(std::sync::Mutex::new(Vec::new()));
        let personal_calls = Arc::new(std::sync::Mutex::new(Vec::new()));
        let routing = RoutingExecutor {
            apps: Some(recording_handler(&apps_calls, Ok(json!(true)))),
            personal: Some(recording_handler(&personal_calls, Ok(json!(true)))),
            ..RoutingExecutor::default()
        };
        match routing
            .execute("GMAIL_SEND_EMAIL", &json!({}), &test_context(true))
            .await
        {
            Err(ExecFailure::NotRun(message)) => assert_eq!(message, PROACTIVE_REFUSAL),
            other => panic!("expected proactive refusal, got {other:?}"),
        }
        assert!(apps_calls.lock().unwrap().is_empty());
        routing
            .execute("NOD_read_source", &json!({}), &test_context(true))
            .await
            .expect("read source allowed on proactive turns");
        assert_eq!(
            personal_calls.lock().unwrap().clone(),
            vec!["NOD_read_source"]
        );
    }

    #[tokio::test]
    async fn failure_reason_redacts_truncates_and_falls_back() {
        let pool = sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgres://nod:nod@localhost:5432/nod")
            .expect("lazy pool");
        let mut service = Approvals::new(pool, "owner".to_string());
        service.redactor = Some(Arc::new(|text: &str| text.replace("SECRET", "[redacted]")));
        assert_eq!(
            service.failure_reason("token SECRET leaked"),
            "token [redacted] leaked"
        );
        assert_eq!(service.failure_reason(""), "The action failed.");
        assert!(!service.failure_reason("a\0b").contains('\0'));
        assert_eq!(
            service.failure_reason(&"x".repeat(5000)).chars().count(),
            4000
        );
    }

    // -- Slice 8 Part B: BrowserApprovalExecutor replay binding. --

    type RecordedBrowserActs = Arc<std::sync::Mutex<Vec<(String, nod_ports::BrowserAction)>>>;

    struct FakeApprovalComputer {
        page: std::sync::Mutex<nod_ports::BrowserPage>,
        page_error: Option<nod_ports::BrowserError>,
        acts: RecordedBrowserActs,
    }

    #[async_trait::async_trait]
    impl nod_ports::Computer for FakeApprovalComputer {
        async fn act(
            &self,
            thread_id: &str,
            action: &nod_ports::BrowserAction,
            _signal: CancellationToken,
        ) -> nod_ports::BrowserResult<nod_ports::BrowserObservation> {
            self.acts
                .lock()
                .unwrap()
                .push((thread_id.to_string(), action.clone()));
            Ok(nod_ports::BrowserObservation {
                text: "clicked #pay".to_string(),
                url: "https://example.com/done".to_string(),
                unmet: false,
            })
        }

        async fn download(
            &self,
            _thread_id: &str,
            _input: &nod_ports::BrowserDownloadInput,
            _signal: CancellationToken,
        ) -> nod_ports::BrowserResult<nod_ports::DownloadedFile> {
            Err(nod_ports::BrowserError::unavailable("fake computer"))
        }

        async fn upload(
            &self,
            _thread_id: &str,
            _input: &nod_ports::BrowserUploadInput,
            _signal: CancellationToken,
        ) -> nod_ports::BrowserResult<nod_ports::BrowserObservation> {
            Err(nod_ports::BrowserError::unavailable("fake computer"))
        }

        async fn screenshot(
            &self,
            _thread_id: &str,
            _signal: CancellationToken,
        ) -> nod_ports::BrowserResult<Option<Vec<u8>>> {
            Ok(None)
        }

        async fn control(
            &self,
            _thread_id: &str,
            _input: &nod_ports::HandoffInput,
            _signal: CancellationToken,
        ) -> nod_ports::BrowserResult<Option<String>> {
            Err(nod_ports::BrowserError::unavailable("fake computer"))
        }

        async fn view(
            &self,
            _thread_id: &str,
            _signal: CancellationToken,
        ) -> nod_ports::BrowserResult<Vec<nod_ports::BrowserViewFrame>> {
            Err(nod_ports::BrowserError::unavailable("fake computer"))
        }

        async fn screen_status(&self, _thread_id: &str) -> nod_ports::ScreenStatus {
            nod_ports::ScreenStatus::default()
        }

        async fn inject_credentials(
            &self,
            _input: &nod_ports::CredentialInput,
            _signal: CancellationToken,
        ) -> nod_ports::BrowserResult<nod_ports::CredentialSubmission> {
            Err(nod_ports::BrowserError::unavailable("fake computer"))
        }

        async fn fill_card(
            &self,
            _input: &nod_ports::CardEntry,
            _signal: CancellationToken,
        ) -> nod_ports::BrowserResult<()> {
            Err(nod_ports::BrowserError::unavailable("fake computer"))
        }

        async fn card_destinations(
            &self,
            _thread_id: &str,
            _fields: &nod_ports::CardFields,
            _signal: CancellationToken,
        ) -> nod_ports::BrowserResult<nod_ports::CardDestinations> {
            Err(nod_ports::BrowserError::unavailable("fake computer"))
        }

        async fn checkout_image(
            &self,
            _thread_id: &str,
            _signal: CancellationToken,
        ) -> nod_ports::BrowserResult<Vec<u8>> {
            Err(nod_ports::BrowserError::unavailable("fake computer"))
        }

        async fn current_page(
            &self,
            _thread_id: &str,
            _step: Option<&nod_ports::BrowserAction>,
            _signal: CancellationToken,
        ) -> nod_ports::BrowserResult<nod_ports::BrowserPage> {
            match &self.page_error {
                Some(error) => Err(error.clone()),
                None => Ok(self.page.lock().unwrap().clone()),
            }
        }

        async fn hold(
            &self,
            _thread_id: &str,
            _held: bool,
            _signal: CancellationToken,
        ) -> nod_ports::BrowserResult<()> {
            Err(nod_ports::BrowserError::unavailable("fake computer"))
        }

        async fn close(
            &self,
            _thread_id: &str,
            _signal: CancellationToken,
        ) -> nod_ports::BrowserResult<()> {
            Err(nod_ports::BrowserError::unavailable("fake computer"))
        }

        async fn clear(
            &self,
            _thread_id: &str,
            _signal: CancellationToken,
        ) -> nod_ports::BrowserResult<()> {
            Err(nod_ports::BrowserError::unavailable("fake computer"))
        }

        async fn discard(
            &self,
            _thread_id: &str,
            _signal: CancellationToken,
        ) -> nod_ports::BrowserResult<()> {
            Err(nod_ports::BrowserError::unavailable("fake computer"))
        }

        async fn dispose(&self, _signal: CancellationToken) -> nod_ports::BrowserResult<()> {
            Err(nod_ports::BrowserError::unavailable("fake computer"))
        }
    }

    fn approved_browser_page() -> nod_ports::BrowserPage {
        nod_ports::BrowserPage {
            origin: "https://example.com".to_string(),
            url: "https://example.com/checkout".to_string(),
            target: Some("t1".to_string()),
            controls: vec![nod_ports::BrowserControl {
                role: "button".to_string(),
                name: "Pay".to_string(),
            }],
            submits: Some(nod_ports::PageSubmits::Known {
                method: "POST".to_string(),
                to: "https://example.com/pay".to_string(),
            }),
            drop_target: None,
            dialog: None,
        }
    }

    fn browser_step_args() -> Value {
        json!({
            "browserId": "session-1",
            "page": serde_json::to_value(approved_browser_page()).unwrap(),
            "step": {"action": "click", "selector": "#pay"},
        })
    }

    fn fake_approval_computer(
        page: nod_ports::BrowserPage,
    ) -> (FakeApprovalComputer, RecordedBrowserActs) {
        let acts = Arc::new(std::sync::Mutex::new(Vec::new()));
        (
            FakeApprovalComputer {
                page: std::sync::Mutex::new(page),
                page_error: None,
                acts: acts.clone(),
            },
            acts,
        )
    }

    #[tokio::test]
    async fn browser_handler_executes_once_when_binding_matches() {
        let (computer, acts) = fake_approval_computer(approved_browser_page());
        let handler = BrowserApprovalExecutor {
            computer: Arc::new(computer),
        };
        let result = handler
            .execute("NOD_browser", &browser_step_args(), &test_context(false))
            .await
            .expect("matching binding executes");
        assert_eq!(
            result,
            json!({ "text": "clicked #pay", "url": "https://example.com/done" })
        );
        let recorded = acts.lock().unwrap().clone();
        assert_eq!(recorded.len(), 1);
        assert_eq!(recorded[0].0, "session-1");
        assert_eq!(recorded[0].1.action, nod_ports::BrowserActionKind::Click);
        assert_eq!(recorded[0].1.selector.as_deref(), Some("#pay"));
    }

    #[tokio::test]
    async fn browser_handler_refuses_changed_page_without_acting() {
        let mut page = approved_browser_page();
        page.url = "https://example.com/other".to_string();
        let (computer, acts) = fake_approval_computer(page);
        let handler = BrowserApprovalExecutor {
            computer: Arc::new(computer),
        };
        match handler
            .execute("NOD_browser", &browser_step_args(), &test_context(false))
            .await
        {
            Err(ExecFailure::NotRun(message)) => {
                assert!(message.contains("browser_target_changed"), "{message}");
                assert!(message.contains("did not run"), "{message}");
            }
            other => panic!("expected not-run target change, got {other:?}"),
        }
        assert!(acts.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn browser_handler_missing_engine_is_not_run() {
        let (mut computer, acts) = fake_approval_computer(approved_browser_page());
        computer.page_error = Some(nod_ports::BrowserError::unavailable(
            "Browser unavailable: no browser binary is installed.",
        ));
        let handler = BrowserApprovalExecutor {
            computer: Arc::new(computer),
        };
        match handler
            .execute("NOD_browser", &browser_step_args(), &test_context(false))
            .await
        {
            Err(ExecFailure::NotRun(message)) => {
                assert!(message.contains("did not run"), "{message}");
            }
            other => panic!("expected not-run unavailable, got {other:?}"),
        }
        assert!(acts.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn browser_handler_proactive_turn_is_refused() {
        let (computer, acts) = fake_approval_computer(approved_browser_page());
        let handler = BrowserApprovalExecutor {
            computer: Arc::new(computer),
        };
        match handler
            .execute("NOD_browser", &browser_step_args(), &test_context(true))
            .await
        {
            Err(ExecFailure::NotRun(message)) => assert_eq!(message, PROACTIVE_REFUSAL),
            other => panic!("expected proactive refusal, got {other:?}"),
        }
        assert!(acts.lock().unwrap().is_empty());
    }

    // -- Slice 9 Part B: vault allow + workspace command replay. --

    #[tokio::test]
    async fn vault_handler_approves_without_entering_a_credential() {
        let handler = VaultApprovalExecutor;
        let result = handler
            .execute(
                "NOD_vault_allow",
                &json!({"origin": "https://Example.com/login", "kind": "sign_in"}),
                &test_context(false),
            )
            .await;
        // Origin carries a path: canonicalization refuses it
        // closed (upstream `credentialOrigin` is origin-only).
        match result {
            Err(ExecFailure::NotRun(message)) => {
                assert!(message.contains("did not run"), "{message}");
            }
            other => panic!("expected not-run for path origin, got {other:?}"),
        }
        let result = handler
            .execute(
                "NOD_vault_allow",
                &json!({"origin": "https://example.com", "kind": "sign_in", "itemId": "login-1"}),
                &test_context(false),
            )
            .await
            .expect("valid vault allow approves");
        assert_eq!(result["allowed"], json!(true));
        assert_eq!(result["website"], json!("https://example.com"));
        assert!(
            result["message"]
                .as_str()
                .unwrap()
                .contains("No credential entry has run"),
            "{result}"
        );
    }

    #[tokio::test]
    async fn vault_handler_rejects_malformed_snapshots_not_run() {
        let handler = VaultApprovalExecutor;
        for args in [
            json!({"kind": "sign_in"}),
            json!({"origin": "http://example.com"}),
            json!({"origin": "https://example.com", "kind": "other"}),
            json!({"origin": "https://example.com", "extra": 1}),
            json!({"origin": 42}),
        ] {
            match handler
                .execute("NOD_vault_allow", &args, &test_context(false))
                .await
            {
                Err(ExecFailure::NotRun(message)) => {
                    assert!(message.contains("did not run"), "{args}: {message}");
                }
                other => panic!("expected not-run for {args}, got {other:?}"),
            }
        }
    }

    type RecordedCommands = Arc<std::sync::Mutex<Vec<(String, Option<u64>)>>>;

    struct FakeApprovalSession {
        path: String,
        stdout: Vec<u8>,
        execs: RecordedCommands,
    }

    #[async_trait::async_trait]
    impl nod_ports::WorkspaceSession for FakeApprovalSession {
        fn path(&self) -> &str {
            &self.path
        }

        fn instructions(&self) -> &str {
            "fake workspace"
        }

        async fn exec(
            &self,
            command: &str,
            options: &nod_ports::WorkspaceExecOptions,
            _cancel: CancellationToken,
        ) -> nod_ports::WorkspaceResult<nod_ports::WorkspaceExecResult> {
            self.execs
                .lock()
                .unwrap()
                .push((command.to_string(), options.timeout_ms));
            Ok(nod_ports::WorkspaceExecResult {
                exit_code: 0,
                stdout: self.stdout.clone(),
                stderr: Vec::new(),
            })
        }

        async fn run_connected_cli(
            &self,
            _cli: &nod_ports::ConnectedCli,
            _args: &[String],
            _environment: &std::collections::BTreeMap<String, String>,
            _timeout_seconds: Option<u64>,
            _cancel: CancellationToken,
        ) -> nod_ports::WorkspaceResult<nod_ports::ConnectedCliResult> {
            Err(nod_ports::WorkspaceError::unavailable("fake session"))
        }

        fn available(&self) -> bool {
            true
        }
    }

    struct FakeApprovalWorkspace {
        session: Arc<FakeApprovalSession>,
    }

    #[async_trait::async_trait]
    impl nod_ports::Workspace for FakeApprovalWorkspace {
        fn available(&self) -> bool {
            true
        }

        fn connected_cli_available(&self) -> bool {
            false
        }

        async fn open(
            &self,
            _thread_id: &str,
            _workspace_path: &std::path::Path,
            _cancel: CancellationToken,
        ) -> nod_ports::WorkspaceResult<Arc<dyn nod_ports::WorkspaceSession>> {
            Ok(self.session.clone())
        }

        async fn read_artifact(
            &self,
            _thread_id: &str,
            _path: &str,
            _max_bytes: usize,
            _purpose: Option<nod_ports::ArtifactPurpose>,
            _cancel: CancellationToken,
        ) -> nod_ports::WorkspaceResult<Vec<u8>> {
            Err(nod_ports::WorkspaceError::unavailable("fake workspace"))
        }

        async fn write_artifact(
            &self,
            _thread_id: &str,
            _path: &str,
            _bytes: &[u8],
            _cancel: CancellationToken,
        ) -> nod_ports::WorkspaceResult<()> {
            Err(nod_ports::WorkspaceError::unavailable("fake workspace"))
        }

        async fn dispose(&self, _cancel: CancellationToken) -> nod_ports::WorkspaceResult<()> {
            Ok(())
        }
    }

    fn fake_approval_workspace(stdout: &[u8]) -> (Arc<dyn nod_ports::Workspace>, RecordedCommands) {
        let execs = Arc::new(std::sync::Mutex::new(Vec::new()));
        let session = Arc::new(FakeApprovalSession {
            path: "/workspace/thread-1".to_string(),
            stdout: stdout.to_vec(),
            execs: execs.clone(),
        });
        (Arc::new(FakeApprovalWorkspace { session }), execs)
    }

    #[tokio::test]
    async fn workspace_handler_executes_confined_bash_once() {
        let (workspace, execs) = fake_approval_workspace(b"file.txt\n");
        let handler = WorkspaceApprovalExecutor {
            workspace,
            workspace_root: std::path::PathBuf::from("/workspaces"),
        };
        let args = json!({"tool": "bash", "command": "ls", "timeoutSeconds": 12});
        let card = approval_content("NOD_workspace_command", &args);
        assert_eq!(card["fields"][2]["value"], "12");
        let result = handler
            .execute("NOD_workspace_command", &args, &test_context(false))
            .await
            .expect("confined bash executes");
        assert_eq!(result["exitCode"], json!(0));
        assert_eq!(result["output"], json!("file.txt\n"));
        let recorded = execs.lock().unwrap().clone();
        assert_eq!(recorded.len(), 1);
        assert_eq!(recorded[0].1, Some(12_000));
        assert!(
            recorded[0].0.contains("cd -- '/workspace/thread-1'"),
            "command runs inside the thread workspace: {}",
            recorded[0].0
        );
        assert!(
            recorded[0].0.contains("\nnod_command='ls'\n"),
            "the command travels quoted, as an argument: {}",
            recorded[0].0
        );
    }

    #[tokio::test]
    async fn workspace_handler_refuses_unrepresentable_timeout_before_exec() {
        let (workspace, execs) = fake_approval_workspace(b"");
        let handler = WorkspaceApprovalExecutor {
            workspace,
            workspace_root: std::path::PathBuf::from("/workspaces"),
        };
        for seconds in [u64::MAX, u64::MAX / 1000 + 1] {
            let result = handler
                .execute(
                    "NOD_workspace_command",
                    &json!({"command": "ls", "timeoutSeconds": seconds}),
                    &test_context(false),
                )
                .await;
            assert!(
                matches!(result, Err(ExecFailure::NotRun(message)) if message.contains("timeout"))
            );
        }
        assert!(execs.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn workspace_handler_refuses_escape_and_stale_edit_without_exec() {
        let (workspace, execs) = fake_approval_workspace(b"hello hello\n");
        let handler = WorkspaceApprovalExecutor {
            workspace,
            workspace_root: std::path::PathBuf::from("/workspaces"),
        };
        match handler
            .execute(
                "NOD_workspace_command",
                &json!({"tool": "bash", "command": "cat /etc/passwd", "cwd": "/etc"}),
                &test_context(false),
            )
            .await
        {
            Err(ExecFailure::NotRun(message)) => {
                assert!(message.contains("did not run"), "{message}");
            }
            other => panic!("expected not-run escape refusal, got {other:?}"),
        }
        match handler
            .execute(
                "NOD_workspace_command",
                &json!({"tool": "edit", "path": "a.txt", "oldText": "hello", "newText": "bye"}),
                &test_context(false),
            )
            .await
        {
            Err(ExecFailure::NotRun(message)) => {
                assert!(message.contains("workspace_target_changed"), "{message}");
            }
            other => panic!("expected not-run stale edit refusal, got {other:?}"),
        }
        // Only the edit's read ran; nothing wrote or escaped.
        let recorded = execs.lock().unwrap().clone();
        assert!(
            recorded
                .iter()
                .all(|(script, _)| script.starts_with("cat -- ")),
            "{recorded:?}"
        );
    }

    #[tokio::test]
    async fn workspace_handler_keeps_other_management_actions_fail_closed() {
        let (workspace, execs) = fake_approval_workspace(b"");
        let handler = WorkspaceApprovalExecutor {
            workspace,
            workspace_root: std::path::PathBuf::from("/workspaces"),
        };
        match handler
            .execute(
                "NOD_schedule_create",
                &json!({"title": "x"}),
                &test_context(false),
            )
            .await
        {
            Err(ExecFailure::NotRun(message)) => {
                assert!(
                    message.contains("No executor is wired for Nod management actions"),
                    "{message}"
                );
            }
            other => panic!("expected fail-closed personal action, got {other:?}"),
        }
        assert!(execs.lock().unwrap().is_empty());
    }

    // -- Bot-scope regression tests (approvals-bot-scope). --
    //
    // Confirmation answers are scoped to the chat (bot) that
    // issued the confirmation: `chat_confirmation_sql` binds
    // `$6` to the answering `bot_id` with `IS NOT DISTINCT
    // FROM`, the latest-message pick in `confirmation_for`
    // filters by the same `bot_id`, and picked answers route
    // to the same chat via `owner_chat_revision`'s
    // `same_chat_as` plus the `bot_id` stamped on the resume
    // turn/message in `accept_chat`.

    #[test]
    fn bot_scope_chat_confirmation_sql_requires_matching_bot_id() {
        for delivered in [false, true] {
            let sql = chat_confirmation_sql("a.id=$1", delivered);
            assert!(
                sql.contains(
                    "(SELECT cm.bot_id FROM messages cm WHERE \
                     cm.id=a.confirmation_message_id AND cm.owner_id=a.owner_id) \
                     IS NOT DISTINCT FROM $6::uuid"
                ),
                "delivered={delivered}: {sql}"
            );
        }
    }

    async fn bot_scope_pool(prefix: &str) -> (PgPool, String) {
        let pool =
            PgPool::connect(&std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL is set"))
                .await
                .expect("connect to disposable Postgres");
        let owner = format!("{prefix}-{}", Uuid::new_v4());
        crate::db::initialize_database(&pool, &owner)
            .await
            .expect("initialize schema");
        (pool, owner)
    }

    const TASK_SEND_REQUEST: &str = "Send the release draft to release@example.com.";

    const EXACT_SITE_URL: &str = "https://example.com/article?topic=rust&path=a%2Fb#notes";
    const ASK_SITE_RULE: &str = "Ask before reading example.com.";
    const NEVER_SITE_RULE: &str = "Never read example.com.";

    #[test]
    fn site_read_confirmation_requires_the_complete_url() {
        let browser_id = Uuid::new_v4();
        for (action, args) in [
            (FETCH_CONTENT_ACTION, json!({"url": EXACT_SITE_URL})),
            (
                "NOD_browser",
                json!({
                    "browserId": browser_id,
                    "step": {"action": "open", "url": EXACT_SITE_URL},
                }),
            ),
            (
                "NOD_browser",
                json!({
                    "browserId": browser_id,
                    "step": {"action": "reload", "expectOrigin": "https://example.com", "expectUrl": EXACT_SITE_URL},
                }),
            ),
        ] {
            let mut question = "Approve this site read?".to_string();
            append_approval_content(&mut question, &approval_content(action, &args));
            assert!(question_shows_operation(action, &args, &question));
            assert!(question.contains(&format!("URL: {EXACT_SITE_URL}")));
            assert!(!question_shows_operation(
                action,
                &args,
                &question.replace("#notes", "")
            ));
            assert!(!question_shows_operation(
                action,
                &args,
                &format!("{question}-other")
            ));
            assert!(thread::parse_apps_call(&json!({ "action": action, "args": args })).is_err());
        }
    }

    struct SiteReadReview(std::sync::atomic::AtomicBool);

    #[async_trait::async_trait]
    impl nod_ports::ReviewModel for SiteReadReview {
        async fn review(
            &self,
            instructions: &str,
            input: &Value,
            _: Option<&nod_ports::DecisionQuestion>,
            _: Option<&Value>,
        ) -> Result<Value, String> {
            use std::sync::atomic::Ordering::SeqCst;

            assert_eq!(instructions, crate::trust::SITE_READ_INSTRUCTIONS);
            assert_eq!(input["action"]["arguments"]["url"], EXACT_SITE_URL);
            if self.0.load(SeqCst) {
                return Err("review service unavailable".to_string());
            }
            let verdict = match input["userRules"].as_str() {
                None => "allow",
                Some(NEVER_SITE_RULE) => "deny",
                Some(rules) if rules.starts_with(ASK_SITE_RULE) => "ask",
                other => panic!("unexpected site rules: {other:?}"),
            };
            Ok(json!({"siteRead": verdict}))
        }
    }

    #[derive(Default)]
    struct SiteReadNetwork(std::sync::Mutex<Vec<String>>);

    #[async_trait::async_trait]
    impl nod_providers::public_web::AddressResolver for SiteReadNetwork {
        async fn resolve(&self, host: &str) -> Result<Vec<(String, u16)>, String> {
            self.0.lock().unwrap().push(format!("resolve {host}"));
            Ok(vec![("93.184.216.34".into(), 4)])
        }
    }

    struct StubSiteReadExecutor {
        executor: SiteReadApprovalExecutor,
        network: Arc<SiteReadNetwork>,
        fail_fetch: bool,
    }

    #[async_trait::async_trait]
    impl ActionExecutor for StubSiteReadExecutor {
        async fn execute(
            &self,
            action: &str,
            args: &Value,
            context: &ExecContext,
        ) -> Result<Value, ExecFailure> {
            if action != FETCH_CONTENT_ACTION {
                return self.executor.execute(action, args, context).await;
            }
            self.executor
                .replay_fetch(args, context, |url| async move {
                    fetch_site_text_with(&url, self.network.as_ref(), |url, address| async move {
                        assert_eq!(address, "93.184.216.34");
                        self.network.0.lock().unwrap().push(url.to_string());
                        if self.fail_fetch {
                            return Err("fetch interrupted after dispatch".to_string());
                        }
                        Ok(nod_providers::public_web::PublicResponse {
                            status: 200,
                            headers: std::collections::HashMap::from([(
                                "content-type".into(),
                                "text/plain".into(),
                            )]),
                            body: b"saved fetch response".to_vec(),
                        })
                    })
                    .await
                })
                .await
        }
    }

    async fn set_site_read_test_rules(pool: &PgPool, owner: &str, rules: &str) {
        sqlx::query(
            "INSERT INTO preferences(owner_id,rules) VALUES($1,$2)              ON CONFLICT(owner_id) DO UPDATE SET rules=excluded.rules",
        )
        .bind(owner)
        .bind(rules)
        .execute(pool)
        .await
        .unwrap();
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum SiteReadCase {
        Confirm,
        AllowBefore,
        Decline,
        NeverBefore,
        UnavailableBefore,
        LaterNever,
        ChangedRules,
        ChangedTab,
        UnavailableOnReplay,
        Interrupted,
    }

    #[tokio::test]
    #[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
    async fn site_reads_replay_only_the_confirmed_snapshot_once() {
        use nod_runtime::tools::{ToolDispatch, ToolDispatchContext};
        use std::sync::atomic::Ordering::SeqCst;

        for (kind, case) in [
            ("fetch", SiteReadCase::Confirm),
            ("fetch", SiteReadCase::Decline),
            ("fetch", SiteReadCase::LaterNever),
            ("fetch", SiteReadCase::Interrupted),
            ("open", SiteReadCase::Confirm),
            ("open", SiteReadCase::AllowBefore),
            ("open", SiteReadCase::NeverBefore),
            ("open", SiteReadCase::UnavailableBefore),
            ("open", SiteReadCase::LaterNever),
            ("open", SiteReadCase::ChangedRules),
            ("open", SiteReadCase::UnavailableOnReplay),
            ("reload", SiteReadCase::Confirm),
            ("reload", SiteReadCase::ChangedTab),
        ] {
            let (pool, owner) = bot_scope_pool("approved-site-read").await;
            let review = Arc::new(SiteReadReview(std::sync::atomic::AtomicBool::new(
                case == SiteReadCase::UnavailableBefore,
            )));
            set_site_read_test_rules(
                &pool,
                &owner,
                match case {
                    SiteReadCase::NeverBefore => NEVER_SITE_RULE,
                    SiteReadCase::AllowBefore => "",
                    _ => ASK_SITE_RULE,
                },
            )
            .await;
            let trust = Arc::new(crate::trust::Trust {
                pool: pool.clone(),
                owner_id: owner.clone(),
                review: Arc::new(crate::trust::TrustReview {
                    review: review.clone(),
                    decisions: None,
                }),
            });
            let page = nod_ports::BrowserPage {
                origin: "https://example.com".into(),
                url: EXACT_SITE_URL.into(),
                target: Some("approved-tab".into()),
                ..Default::default()
            };
            let (computer, acts) = fake_approval_computer(page);
            let computer = Arc::new(computer);
            let network = Arc::new(SiteReadNetwork::default());
            let mut approvals = Approvals::new(pool.clone(), owner.clone());
            approvals.executor = Some(Arc::new(RoutingExecutor {
                site_read: Some(Arc::new(StubSiteReadExecutor {
                    executor: SiteReadApprovalExecutor {
                        trust: trust.clone(),
                        computer: Some(computer.clone()),
                    },
                    network: network.clone(),
                    fail_fetch: case == SiteReadCase::Interrupted,
                })),
                ..Default::default()
            }));
            let approvals = Arc::new(approvals);
            let built = thread::build_tool_registry(
                &pool,
                &owner,
                Some(approvals.clone()),
                Some(trust),
                None,
                None,
                None,
                Some(computer.clone()),
                None,
                "/workspaces".into(),
            )
            .await
            .unwrap();
            let thread_id = bot_scope_thread(&pool, &owner).await;
            let turn_id =
                bot_scope_turn(&pool, &owner, thread_id, None, "running", "user", None, 1).await;
            let message_id = bot_scope_message(
                &pool,
                &owner,
                thread_id,
                turn_id,
                "user",
                None,
                1,
                "Read this site",
            )
            .await;
            let session_id: Uuid = sqlx::query_scalar(
                "UPDATE turns SET message_id=$2 WHERE id=$1 RETURNING session_id",
            )
            .bind(turn_id)
            .bind(message_id)
            .fetch_one(&pool)
            .await
            .unwrap();
            let ctx = ToolDispatchContext {
                scheduled_run: false,
                turn_id,
                thread_id,
                session_id,
                fence_token: 1,
                cancel: CancellationToken::new(),
                is_delegate_child: false,
            };
            let action = if kind == "fetch" {
                FETCH_CONTENT_ACTION
            } else {
                "NOD_browser"
            };
            let (name, arguments) = match kind {
                "fetch" => (FETCH_CONTENT_ACTION, json!({"url": EXACT_SITE_URL})),
                "reload" => (
                    "browser",
                    json!({"action": "reload", "url": "https://unused.example/"}),
                ),
                _ => ("browser", json!({"action": "open", "url": EXACT_SITE_URL})),
            };
            let call = nod_ports::ToolCall {
                id: "read-site".into(),
                name: name.into(),
                arguments,
            };
            let dispatched = built.registry.dispatch(&call, &ctx).await;
            if case == SiteReadCase::AllowBefore {
                assert!(matches!(dispatched, ToolDispatch::Completed(_)));
                let recorded = acts.lock().unwrap();
                assert_eq!(recorded.len(), 1);
                assert_eq!(recorded[0].1.url.as_deref(), Some(EXACT_SITE_URL));
                continue;
            }
            assert!(acts.lock().unwrap().is_empty(), "{kind} {case:?}");
            assert!(network.0.lock().unwrap().is_empty(), "{kind} {case:?}");
            if matches!(
                case,
                SiteReadCase::NeverBefore | SiteReadCase::UnavailableBefore
            ) {
                assert!(
                    matches!(dispatched, ToolDispatch::Failed(message) if message.contains("owner"))
                );
                let count: i64 =
                    sqlx::query_scalar("SELECT count(*) FROM approvals WHERE turn_id=$1")
                        .bind(turn_id)
                        .fetch_one(&pool)
                        .await
                        .unwrap();
                assert_eq!(count, 0);
                continue;
            }
            assert_eq!(dispatched, ToolDispatch::AppConfirmation, "{kind} {case:?}");
            let (approval_id, confirmation_id, saved_action, args, question): (Uuid, Uuid, String, Value, String) =
                sqlx::query_as(
                    "SELECT a.id,a.confirmation_message_id,a.action,a.args,m.text FROM approvals a                      JOIN messages m ON m.id=a.confirmation_message_id WHERE a.turn_id=$1 AND a.status='pending'",
                ).bind(turn_id).fetch_one(&pool).await.unwrap();
            assert_eq!(saved_action, action);
            assert!(question.contains(&format!("URL: {EXACT_SITE_URL}")));
            if kind == "fetch" {
                assert_eq!(args, json!({"url": EXACT_SITE_URL}));
            } else {
                assert_eq!(args["browserId"], session_id.to_string());
                let snapshot: BrowserNavigationSnapshot = serde_json::from_value(args).unwrap();
                assert_eq!(snapshot.url().unwrap(), EXACT_SITE_URL);
            }

            let mut input = bot_scope_input(thread_id, None, Some(confirmation_id), approval_id);
            input.answer.as_mut().unwrap().approved = Some(case != SiteReadCase::Decline);
            let mut tx = pool.begin().await.unwrap();
            let accepted = approvals
                .accept_chat(&mut tx, &input)
                .await
                .unwrap()
                .unwrap();
            tx.commit().await.unwrap();
            let AcceptOutcome::Confirmed {
                turn_id: resume, ..
            } = accepted
            else {
                panic!("expected an approval resume for {kind} {case:?}: {accepted:?}");
            };
            match case {
                SiteReadCase::LaterNever => {
                    set_site_read_test_rules(&pool, &owner, NEVER_SITE_RULE).await
                }
                SiteReadCase::ChangedRules => {
                    set_site_read_test_rules(
                        &pool,
                        &owner,
                        "Ask before reading example.com. Ask before reading another.example.",
                    )
                    .await
                }
                SiteReadCase::ChangedTab => {
                    computer.page.lock().unwrap().target = Some("changed-tab".into())
                }
                SiteReadCase::UnavailableOnReplay => review.0.store(true, SeqCst),
                _ => {}
            }
            let (first, second) = tokio::join!(
                approvals.execute_confirmed(resume),
                approvals.execute_confirmed(resume),
            );
            let first = first.unwrap();
            let second = second.unwrap();
            assert!(!(first.is_some() && second.is_some()), "{kind} {case:?}");
            let outcome = first.or(second);
            assert!(approvals.execute_confirmed(resume).await.unwrap().is_none());
            let status: String = sqlx::query_scalar("SELECT status FROM approvals WHERE id=$1")
                .bind(approval_id)
                .fetch_one(&pool)
                .await
                .unwrap();
            let expected = match case {
                SiteReadCase::Confirm => "completed",
                SiteReadCase::Decline => "declined",
                SiteReadCase::Interrupted => "uncertain",
                _ => "expired",
            };
            assert_eq!(status, expected, "{kind} {case:?}: {outcome:?}");
            if case == SiteReadCase::LaterNever {
                assert!(outcome.unwrap().contains("forbid this URL"));
            }
            let network = network.0.lock().unwrap();
            let acts = acts.lock().unwrap();
            if kind == "fetch" && matches!(case, SiteReadCase::Confirm | SiteReadCase::Interrupted)
            {
                assert_eq!(*network, ["resolve example.com", EXACT_SITE_URL]);
            } else {
                assert!(network.is_empty(), "{kind} {case:?}: {network:?}");
            }
            if kind != "fetch" && case == SiteReadCase::Confirm {
                assert_eq!(acts.len(), 1);
                assert_eq!(acts[0].0, session_id.to_string());
                if kind == "reload" {
                    assert_eq!(acts[0].1.action, nod_ports::BrowserActionKind::Reload);
                    assert_eq!(acts[0].1.expect_url.as_deref(), Some(EXACT_SITE_URL));
                    assert_eq!(acts[0].1.expect_target.as_deref(), Some("approved-tab"));
                } else {
                    assert_eq!(acts[0].1.action, nod_ports::BrowserActionKind::Open);
                    assert_eq!(acts[0].1.url.as_deref(), Some(EXACT_SITE_URL));
                }
            } else {
                assert!(acts.is_empty(), "{kind} {case:?}: {acts:?}");
            }
        }
    }

    struct TaskApprovalReview;

    #[async_trait::async_trait]
    impl nod_ports::ReviewModel for TaskApprovalReview {
        async fn review(
            &self,
            _instructions: &str,
            input: &Value,
            _question: Option<&nod_ports::DecisionQuestion>,
            _schema: Option<&Value>,
        ) -> Result<Value, String> {
            if input["action"]["arguments"]["to"] == "release@example.com" {
                Ok(json!({ "run": true, "source": "message:0", "quote": TASK_SEND_REQUEST }))
            } else {
                Ok(json!({ "run": false }))
            }
        }
    }

    #[tokio::test]
    #[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
    async fn task_bound_trust_and_confirmation_load_native_task_columns() {
        let (pool, owner) = bot_scope_pool("task-trust").await;
        let thread_id = bot_scope_thread(&pool, &owner).await;
        let chat_turn_id = Uuid::new_v4();
        let turn_id = Uuid::new_v4();
        let source_id = Uuid::new_v4();
        let task_id = Uuid::new_v4();
        let owner_request = TASK_SEND_REQUEST;
        sqlx::query(
            "INSERT INTO turns(id,owner_id,thread_id,source,prompt,status,message_id) \
             VALUES($1,$2,$3,'user',$4,'succeeded',$5)",
        )
        .bind(chat_turn_id)
        .bind(&owner)
        .bind(thread_id)
        .bind(owner_request)
        .bind(source_id)
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO messages(id,owner_id,thread_id,turn_id,role,text) VALUES($1,$2,$3,$4,'user',$5)",
        )
        .bind(source_id)
        .bind(&owner)
        .bind(thread_id)
        .bind(chat_turn_id)
        .bind(owner_request)
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO tasks(id,owner_id,turn_id,session_id,source_message_id,title,done_when,now_text,revision) \
             VALUES($1,$2,$3,$1,$4,'Release draft','','',7)",
        )
        .bind(task_id)
        .bind(&owner)
        .bind(chat_turn_id)
        .bind(source_id)
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO turns(id,owner_id,thread_id,session_id,source,prompt,status,background,parent_turn_id,task_id,message_id) \
             VALUES($1,$2,$3,$4,'task',$5,'running',true,$6,$4,$7)",
        )
        .bind(turn_id)
        .bind(&owner)
        .bind(thread_id)
        .bind(task_id)
        .bind(owner_request)
        .bind(chat_turn_id)
        .bind(source_id)
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query("UPDATE tasks SET turn_id=$1 WHERE id=$2")
            .bind(turn_id)
            .bind(task_id)
            .execute(&pool)
            .await
            .unwrap();

        let trust = crate::trust::Trust {
            pool: pool.clone(),
            owner_id: owner.clone(),
            review: Arc::new(crate::trust::TrustReview {
                review: Arc::new(TaskApprovalReview),
                decisions: None,
            }),
        };
        let origin = trust
            .turn_origin_for(turn_id)
            .await
            .expect("task turn origin");
        assert_eq!(origin.task_id, Some(task_id));
        assert_eq!(origin.message_ids, [source_id]);
        let verdict = trust
            .check(turn_id, thread_id, "GMAIL_SEND_EMAIL", &json!({}), None)
            .await
            .expect("task trust captures the current revision");
        let crate::trust::TrustVerdict::Confirm {
            instruction_revision,
            ..
        } = verdict
        else {
            panic!("expected a confirmation verdict, got {verdict:?}");
        };
        assert_eq!(
            instruction_revision["task"],
            json!({ "id": task_id, "revision": 7 })
        );

        let mut tx = pool.begin().await.unwrap();
        let work = work_of(&mut tx, &owner, Some(task_id), &None)
            .await
            .expect("load task confirmation context")
            .expect("task confirmation context exists");
        assert_eq!(work.title, "Release draft");
        assert_eq!(work.owner_request.as_deref(), Some(owner_request));
        validate_instruction_change(&mut tx, &owner, &instruction_revision)
            .await
            .expect("matching task revision is current");
        let stale = json!({ "task": { "id": task_id, "revision": 6 } });
        let missing_revision = json!({ "task": { "id": Uuid::new_v4() } });
        for change in [&stale, &missing_revision] {
            let error = validate_instruction_change(&mut tx, &owner, change)
                .await
                .unwrap_err();
            assert!(error.not_run);
        }
        let other_owner = format!("other-{owner}");
        assert!(
            work_of(&mut tx, &other_owner, Some(task_id), &None)
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            validate_instruction_change(&mut tx, &other_owner, &instruction_revision)
                .await
                .unwrap_err()
                .not_run
        );
        tx.commit().await.unwrap();

        let mut approvals = Approvals::new(pool.clone(), owner.clone());
        approvals.executor = Some(Arc::new(BackgroundApprovalExecutor));
        let mut request = ApprovalRequest {
            turn_id,
            thread_id,
            action: "GMAIL_SEND_EMAIL".to_string(),
            args: json!({ "to": "release@example.com" }),
            allowed: false,
            details: None,
            expected_revision: None,
            basis: None,
            instruction_change: None,
            source_message_id: None,
            presentation: None,
        };
        let crate::trust::TrustVerdict::Allow {
            basis,
            instruction_revision,
            ..
        } = trust
            .check(turn_id, thread_id, &request.action, &request.args, None)
            .await
            .unwrap()
        else {
            panic!("the task request explicitly covers this recipient");
        };
        let authority = CheckedActionAuthority {
            basis,
            instruction_revision,
            schedule_instruction: None,
        };
        assert!(matches!(
            approvals.request_with_authority(&request, Some(&authority)).await.unwrap(),
            RequestOutcome::Completed(Some(result)) if result == json!({"processed": true})
        ));

        request.args["to"] = json!("everyone@example.com");
        let RequestOutcome::Pending { approval_id, .. } =
            approvals.request(&request).await.unwrap()
        else {
            panic!("the owner task should request approval for the uncovered send");
        };
        let author: Option<Uuid> =
            sqlx::query_scalar("SELECT source_message_id FROM approvals WHERE id=$1")
                .bind(approval_id)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(author, Some(source_id));
        let card: Uuid =
            sqlx::query_scalar("SELECT confirmation_message_id FROM approvals WHERE id=$1")
                .bind(approval_id)
                .fetch_one(&pool)
                .await
                .unwrap();
        let input = bot_scope_input(thread_id, None, Some(card), approval_id);
        let mut tx = pool.begin().await.unwrap();
        let Some(AcceptOutcome::Confirmed {
            turn_id: resumed, ..
        }) = approvals.accept_chat(&mut tx, &input).await.unwrap()
        else {
            panic!("expected confirmed task action");
        };
        let resumed_task: Option<Uuid> =
            sqlx::query_scalar("SELECT task_id FROM turns WHERE id=$1")
                .bind(resumed)
                .fetch_one(tx.as_mut())
                .await
                .unwrap();
        assert_eq!(resumed_task, Some(task_id));
        let active: Uuid =
            sqlx::query_scalar("SELECT turn_id FROM tasks WHERE owner_id=$1 AND id=$2")
                .bind(&owner)
                .bind(task_id)
                .fetch_one(tx.as_mut())
                .await
                .unwrap();
        assert_eq!(active, resumed);
        tx.commit().await.unwrap();

        struct RefuseOnReplay;
        #[async_trait::async_trait]
        impl ApprovalPreflight for RefuseOnReplay {
            async fn preflight(
                &self,
                _: &PgPool,
                _: &str,
                _: &str,
                _: &Value,
                _: Option<i32>,
            ) -> Result<(), String> {
                Err("refused fixture-value".into())
            }
        }
        approvals.preflight = Arc::new(RefuseOnReplay);
        approvals.redactor = Some(Arc::new(|text| text.replace("fixture-value", "[redacted]")));
        let prompt = approvals.execute_confirmed(resumed).await.unwrap().unwrap();
        assert!(prompt.contains("refused [redacted]") && !prompt.contains("fixture-value"));
        let stored: Value = sqlx::query_scalar("SELECT result FROM approvals WHERE id=$1")
            .bind(approval_id)
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(stored, json!({"error": "refused [redacted]"}));
        approvals.preflight = Arc::new(NoopPreflight);

        let check_id = Uuid::new_v4();
        sqlx::query(
            "INSERT INTO turns(id,owner_id,thread_id,session_id,source,source_id,prompt,status,background,parent_turn_id,task_id) \
             VALUES($1,$2,$3,$4,'resume',$5,'Planned check due','running',true,$6,$4)",
        )
        .bind(check_id)
        .bind(&owner)
        .bind(thread_id)
        .bind(task_id)
        .bind(format!("task-check:{task_id}:0"))
        .bind(turn_id)
        .execute(&pool)
        .await
        .unwrap();
        request.turn_id = check_id;
        let error = approvals.request(&request).await.unwrap_err();
        assert!(
            error.not_run && error.message.contains("background"),
            "{error:?}"
        );
    }

    struct BackgroundApprovalExecutor;

    #[async_trait::async_trait]
    impl ActionExecutor for BackgroundApprovalExecutor {
        async fn execute(
            &self,
            _action: &str,
            _args: &Value,
            _context: &ExecContext,
        ) -> Result<Value, ExecFailure> {
            Ok(json!({ "processed": true }))
        }
    }

    #[tokio::test]
    #[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
    async fn uncovered_background_actions_do_not_prompt_or_run() {
        let (pool, owner) = bot_scope_pool("background-approval").await;
        let thread_id = bot_scope_thread(&pool, &owner).await;
        let mut approvals = Approvals::new(pool.clone(), owner.clone());
        approvals.executor = Some(Arc::new(BackgroundApprovalExecutor));
        let turn_id = Uuid::new_v4();
        sqlx::query(
            "INSERT INTO turns(id,owner_id,thread_id,source,prompt,background,status) \
             VALUES($1,$2,$3,'schedule','Prepare a private digest',true,'running')",
        )
        .bind(turn_id)
        .bind(&owner)
        .bind(thread_id)
        .execute(&pool)
        .await
        .unwrap();
        let mut request = ApprovalRequest {
            turn_id,
            thread_id,
            action: "GMAIL_SEND_EMAIL".to_string(),
            args: json!({}),
            allowed: false,
            details: None,
            expected_revision: None,
            basis: None,
            instruction_change: None,
            source_message_id: None,
            presentation: None,
        };
        let error = approvals
            .request(&request)
            .await
            .expect_err("uncovered background action must be refused");
        assert!(error.not_run);
        assert!(error.message.contains("background"), "{error:?}");
        let (cards, messages): (i64, i64) = sqlx::query_as(
            "SELECT (SELECT count(*) FROM approvals WHERE turn_id=$1), \
                    (SELECT count(*) FROM messages WHERE turn_id=$1)",
        )
        .bind(turn_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!((cards, messages), (0, 0));

        request.action = "GMAIL_LIST_MESSAGES".to_string();
        request.allowed = true;
        assert!(
            matches!(approvals.request(&request).await.unwrap(), RequestOutcome::Completed(Some(value)) if value == json!({ "processed": true }))
        );
    }

    async fn bot_scope_thread(pool: &PgPool, owner: &str) -> Uuid {
        let thread_id = Uuid::new_v4();
        sqlx::query("INSERT INTO threads(id,owner_id) VALUES($1,$2)")
            .bind(thread_id)
            .bind(owner)
            .execute(pool)
            .await
            .expect("insert thread");
        thread_id
    }

    #[allow(clippy::too_many_arguments)]
    async fn bot_scope_turn(
        pool: &PgPool,
        owner: &str,
        thread_id: Uuid,
        bot_id: Option<Uuid>,
        status: &str,
        source: &str,
        message_id: Option<Uuid>,
        age_secs: i64,
    ) -> Uuid {
        let turn_id = Uuid::new_v4();
        sqlx::query(
            "INSERT INTO turns(id,owner_id,thread_id,session_id,source,message_id,prompt,channel,status,bot_id,created_at) \
             VALUES($1,$2,$3,$4,$5,$6,'do the thing','web',$7,$8,now() - make_interval(secs => $9))",
        )
        .bind(turn_id)
        .bind(owner)
        .bind(thread_id)
        .bind(Uuid::new_v4())
        .bind(source)
        .bind(message_id)
        .bind(status)
        .bind(bot_id)
        .bind(age_secs)
        .execute(pool)
        .await
        .expect("insert turn");
        turn_id
    }

    #[allow(clippy::too_many_arguments)]
    async fn bot_scope_message(
        pool: &PgPool,
        owner: &str,
        thread_id: Uuid,
        turn_id: Uuid,
        role: &str,
        bot_id: Option<Uuid>,
        age_secs: i64,
        text: &str,
    ) -> Uuid {
        let id = Uuid::new_v4();
        sqlx::query(
            "INSERT INTO messages(id,owner_id,thread_id,turn_id,role,text,bot_id,created_at) \
             VALUES($1,$2,$3,$4,$5,$6,$7,now() - make_interval(secs => $8))",
        )
        .bind(id)
        .bind(owner)
        .bind(thread_id)
        .bind(turn_id)
        .bind(role)
        .bind(text)
        .bind(bot_id)
        .bind(age_secs)
        .execute(pool)
        .await
        .expect("insert message");
        id
    }

    async fn bot_scope_approval(
        pool: &PgPool,
        owner: &str,
        thread_id: Uuid,
        turn_id: Uuid,
        confirmation_message_id: Uuid,
    ) -> Uuid {
        let id = Uuid::new_v4();
        sqlx::query(
            "INSERT INTO approvals(id,owner_id,thread_id,turn_id,action,args,status,confirmation_message_id) \
             VALUES($1,$2,$3,$4,'NOD_schedule_pause','{}','pending',$5)",
        )
        .bind(id)
        .bind(owner)
        .bind(thread_id)
        .bind(turn_id)
        .bind(confirmation_message_id)
        .execute(pool)
        .await
        .expect("insert approval");
        id
    }

    /// One running turn, its assistant confirmation message, and
    /// a pending approval bound to that message, all stamped
    /// with `bot_id` (`None` is the main chat).
    async fn bot_scope_confirmation(
        pool: &PgPool,
        owner: &str,
        thread_id: Uuid,
        bot_id: Option<Uuid>,
        age_secs: i64,
    ) -> (Uuid, Uuid, Uuid) {
        let turn_id = bot_scope_turn(
            pool,
            owner,
            thread_id,
            bot_id,
            "running",
            "user",
            None,
            age_secs + 5,
        )
        .await;
        let confirmation_id = bot_scope_message(
            pool,
            owner,
            thread_id,
            turn_id,
            "assistant",
            bot_id,
            age_secs,
            "Pause this schedule?",
        )
        .await;
        let approval_id =
            bot_scope_approval(pool, owner, thread_id, turn_id, confirmation_id).await;
        (approval_id, confirmation_id, turn_id)
    }

    fn bot_scope_input(
        thread_id: Uuid,
        bot_id: Option<Uuid>,
        reply_to: Option<Uuid>,
        approval_id: Uuid,
    ) -> ChatAnswerInput {
        ChatAnswerInput {
            text: "yes".to_string(),
            display_text: None,
            channel: "web".to_string(),
            thread_id,
            reply_to_message_id: reply_to,
            seen_message_id: None,
            bot_id,
            client_message_id: Some(Uuid::new_v4()),
            source_id: Some(format!("bot-scope-{}", Uuid::new_v4())),
            has_attachments: false,
            answer: Some(AnswerSelection {
                approval_id,
                approved: Some(true),
            }),
            clicked: true,
        }
    }

    #[tokio::test]
    #[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
    async fn bot_scope_confirmation_for_requires_matching_bot_id() {
        let (pool, owner) = bot_scope_pool("bot-scope-confirm").await;
        let thread_id = bot_scope_thread(&pool, &owner).await;
        let bot_a = Uuid::new_v4();
        let bot_b = Uuid::new_v4();
        let (approval_id, confirmation_id, _turn_id) =
            bot_scope_confirmation(&pool, &owner, thread_id, Some(bot_a), 10).await;
        let approvals = Approvals::new(pool.clone(), owner.clone());

        // Another bot's chat cannot answer this confirmation.
        let wrong = approvals
            .confirmation_for(&bot_scope_input(
                thread_id,
                Some(bot_b),
                Some(confirmation_id),
                approval_id,
            ))
            .await
            .expect("confirmation lookup");
        assert_eq!(wrong, None, "bot B must not answer bot A's confirmation");
        // The main chat (`bot_id` null) cannot answer it either:
        // `IS NOT DISTINCT FROM` is exact, null matches only null.
        let main = approvals
            .confirmation_for(&bot_scope_input(
                thread_id,
                None,
                Some(confirmation_id),
                approval_id,
            ))
            .await
            .expect("confirmation lookup");
        assert_eq!(main, None, "main chat must not answer bot A's confirmation");
        // The owning bot chat answers it.
        let right = approvals
            .confirmation_for(&bot_scope_input(
                thread_id,
                Some(bot_a),
                Some(confirmation_id),
                approval_id,
            ))
            .await
            .expect("confirmation lookup");
        assert_eq!(right, Some(approval_id));
    }

    #[tokio::test]
    #[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
    async fn bot_scope_main_chat_confirmation_matches_only_null_bot() {
        let (pool, owner) = bot_scope_pool("bot-scope-main").await;
        let thread_id = bot_scope_thread(&pool, &owner).await;
        let (approval_id, confirmation_id, _turn_id) =
            bot_scope_confirmation(&pool, &owner, thread_id, None, 10).await;
        let approvals = Approvals::new(pool.clone(), owner.clone());

        let right = approvals
            .confirmation_for(&bot_scope_input(
                thread_id,
                None,
                Some(confirmation_id),
                approval_id,
            ))
            .await
            .expect("confirmation lookup");
        assert_eq!(right, Some(approval_id));
        let wrong = approvals
            .confirmation_for(&bot_scope_input(
                thread_id,
                Some(Uuid::new_v4()),
                Some(confirmation_id),
                approval_id,
            ))
            .await
            .expect("confirmation lookup");
        assert_eq!(
            wrong, None,
            "a bot chat must not answer the main chat's confirmation"
        );
    }

    #[tokio::test]
    #[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
    async fn bot_scope_confirmation_for_latest_pick_stays_in_same_chat() {
        let (pool, owner) = bot_scope_pool("bot-scope-latest").await;
        let thread_id = bot_scope_thread(&pool, &owner).await;
        let bot_a = Uuid::new_v4();
        let bot_b = Uuid::new_v4();
        // Bot A's confirmation is older; bot B's (approval-less)
        // assistant message is the newest in the thread.
        let (approval_id, _confirmation_id, _turn_id) =
            bot_scope_confirmation(&pool, &owner, thread_id, Some(bot_a), 20).await;
        let turn_b = bot_scope_turn(
            &pool,
            &owner,
            thread_id,
            Some(bot_b),
            "running",
            "user",
            None,
            10,
        )
        .await;
        bot_scope_message(
            &pool,
            &owner,
            thread_id,
            turn_b,
            "assistant",
            Some(bot_b),
            5,
            "Fares are down",
        )
        .await;
        let approvals = Approvals::new(pool.clone(), owner.clone());

        // A plain reply from bot A's chat picks bot A's latest
        // confirmation, not the thread's newest message overall.
        let picked_a = approvals
            .confirmation_for(&bot_scope_input(thread_id, Some(bot_a), None, approval_id))
            .await
            .expect("confirmation lookup");
        assert_eq!(picked_a, Some(approval_id));
        // Bot B's chat picks its own latest message, which has
        // no confirmation, so nothing is answerable there.
        let picked_b = approvals
            .confirmation_for(&bot_scope_input(thread_id, Some(bot_b), None, approval_id))
            .await
            .expect("confirmation lookup");
        assert_eq!(picked_b, None);
        // The main chat has no assistant turn message at all.
        let picked_main = approvals
            .confirmation_for(&bot_scope_input(thread_id, None, None, approval_id))
            .await
            .expect("confirmation lookup");
        assert_eq!(picked_main, None);
    }

    #[tokio::test]
    #[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
    async fn bot_scope_accept_chat_rejects_wrong_bot_and_stamps_matching_bot() {
        let (pool, owner) = bot_scope_pool("bot-scope-accept").await;
        let thread_id = bot_scope_thread(&pool, &owner).await;
        let bot_a = Uuid::new_v4();
        let (approval_id, confirmation_id, _turn_id) =
            bot_scope_confirmation(&pool, &owner, thread_id, Some(bot_a), 10).await;
        let approvals = Approvals::new(pool.clone(), owner.clone());

        // A clicked answer from another bot's chat is not
        // accepted: no outcome, approval still pending, and no
        // resume turn is created.
        let mut tx = pool.begin().await.expect("begin");
        let rejected = approvals
            .accept_chat(
                &mut tx,
                &bot_scope_input(
                    thread_id,
                    Some(Uuid::new_v4()),
                    Some(confirmation_id),
                    approval_id,
                ),
            )
            .await
            .expect("accept wrong-bot answer");
        tx.commit().await.expect("commit");
        assert!(
            rejected.is_none(),
            "wrong-bot clicked answer must not be accepted: {rejected:?}"
        );
        let (status, turn_count): (String, i64) = sqlx::query_as(
            "SELECT (SELECT status FROM approvals WHERE id=$1), \
                    (SELECT count(*) FROM turns WHERE owner_id=$2 AND thread_id=$3)",
        )
        .bind(approval_id)
        .bind(&owner)
        .bind(thread_id)
        .fetch_one(&pool)
        .await
        .expect("read approval after rejection");
        assert_eq!(status, "pending");
        assert_eq!(
            turn_count, 1,
            "rejected answer must not create a resume turn"
        );

        // The owning bot's clicked answer is accepted and the
        // picked answer routes to the same chat: the resume
        // turn and the answer message carry bot A's id.
        let mut tx = pool.begin().await.expect("begin");
        let accepted = approvals
            .accept_chat(
                &mut tx,
                &bot_scope_input(thread_id, Some(bot_a), Some(confirmation_id), approval_id),
            )
            .await
            .expect("accept matching-bot answer");
        tx.commit().await.expect("commit");
        let (new_turn_id, message_id) = match accepted {
            Some(AcceptOutcome::Confirmed {
                turn_id,
                message_id,
            }) => (turn_id, message_id),
            other => panic!("expected confirmed outcome, got {other:?}"),
        };
        let (turn_bot, message_bot, status): (Option<Uuid>, Option<Uuid>, String) = sqlx::query_as(
            "SELECT (SELECT bot_id FROM turns WHERE id=$1), \
                        (SELECT bot_id FROM messages WHERE id=$2), \
                        (SELECT status FROM approvals WHERE id=$3)",
        )
        .bind(new_turn_id)
        .bind(message_id)
        .bind(approval_id)
        .fetch_one(&pool)
        .await
        .expect("read accepted answer routing");
        assert_eq!(turn_bot, Some(bot_a));
        assert_eq!(message_bot, Some(bot_a));
        assert_eq!(status, "confirmed");
    }

    #[tokio::test]
    #[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
    async fn bot_scope_owner_chat_revision_picked_message_routes_to_same_chat() {
        let (pool, owner) = bot_scope_pool("bot-scope-revision").await;
        let thread_id = bot_scope_thread(&pool, &owner).await;
        let bot_a = Uuid::new_v4();
        let bot_b = Uuid::new_v4();

        // User messages in two chats; bot B's is the newest.
        async fn user_message(
            pool: &PgPool,
            owner: &str,
            thread_id: Uuid,
            bot_id: Uuid,
            age_secs: i64,
        ) -> Uuid {
            let message_id = Uuid::new_v4();
            let turn_id = bot_scope_turn(
                pool,
                owner,
                thread_id,
                Some(bot_id),
                "queued",
                "user",
                Some(message_id),
                age_secs + 5,
            )
            .await;
            bot_scope_message(
                pool,
                owner,
                thread_id,
                turn_id,
                "user",
                Some(bot_id),
                age_secs,
                "pick me",
            )
            .await
        }

        let picked_a = user_message(&pool, &owner, thread_id, bot_a, 30).await;
        let latest_a = user_message(&pool, &owner, thread_id, bot_a, 20).await;
        let latest_b = user_message(&pool, &owner, thread_id, bot_b, 10).await;

        let mut tx = pool.begin().await.expect("begin");
        // Picked in bot A's chat: the revision is bot A's latest
        // user message, not the thread's newest overall (bot B).
        let revision_a = owner_chat_revision(&mut tx, &owner, thread_id, Some(picked_a))
            .await
            .expect("revision for bot A pick");
        assert_eq!(revision_a, Some(latest_a));
        let revision_b = owner_chat_revision(&mut tx, &owner, thread_id, Some(latest_b))
            .await
            .expect("revision for bot B pick");
        assert_eq!(revision_b, Some(latest_b));
        // No picked message (or an unknown one) has no chat to
        // route to, so there is no revision in either chat.
        let revision_none = owner_chat_revision(&mut tx, &owner, thread_id, None)
            .await
            .expect("revision without pick");
        assert_eq!(revision_none, None);
        let revision_unknown =
            owner_chat_revision(&mut tx, &owner, thread_id, Some(Uuid::new_v4()))
                .await
                .expect("revision for unknown pick");
        assert_eq!(revision_unknown, None);
        tx.commit().await.expect("commit");
    }
}
