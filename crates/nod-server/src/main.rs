//! `nod-server` binary entry point (port of `src/server/index.ts`).

use anyhow::Context;
use nod_server::{AppState, Config};
use sha2::Digest as _;
use sqlx::postgres::PgPoolOptions;
use tracing_subscriber::EnvFilter;

fn build_memory_curator(
    state: &nod_server::AppState,
    pool: sqlx::PgPool,
    owner_id: String,
) -> std::sync::Arc<dyn nod_server::memory::MemoryCurator> {
    std::sync::Arc::new(nod_server::curator::ModelCurator::new(
        state.models.clone().expect("models service"),
        pool,
        owner_id,
        state.traces.clone(),
    ))
}

/// A container name from the environment: the `NOD_` name first,
/// then the upstream name (`BROWSER_CONTAINER`,
/// `WORKSPACE_CONTAINER`) that upstream's compose file and this
/// repo's self-host compose set. Blank values count as unset.
fn container_setting(primary: Option<String>, upstream: Option<String>) -> Option<String> {
    let present = |value: Option<String>| value.filter(|value| !value.trim().is_empty());
    present(primary).or_else(|| present(upstream))
}

/// Construct the browser computer from settings (Phase 4
/// Slice 8 Part B bootstrap): `NOD_BROWSER_CONTAINER` (the
/// `nod-browser[-suffix]` container name; Part A validates
/// the allowlist) selects the Part A container client over
/// the `docker exec` bridge. No container configured, an
/// invalid name, or a bridge that cannot spawn all resolve
/// to `None` (fail-closed default, logged): browser tools
/// and confirmed `NOD_browser` replays then answer
/// unavailable/`NotRun` and nothing touches a page, without
/// blocking server startup.
async fn build_browser_engine(
    data_root: std::path::PathBuf,
) -> Option<std::sync::Arc<dyn nod_ports::Computer>> {
    let container = container_setting(
        std::env::var("NOD_BROWSER_CONTAINER").ok(),
        std::env::var("BROWSER_CONTAINER").ok(),
    );
    let Some(container) = container else {
        tracing::info!(
            event = "browser_engine_unconfigured",
            "no browser container configured (NOD_BROWSER_CONTAINER and BROWSER_CONTAINER unset); browser tools fail closed"
        );
        return None;
    };
    let mut config = nod_providers::browser::ContainerConfig::new(data_root);
    config.container = Some(container.clone());
    match nod_providers::browser::ContainerBridgeClient::from_container_config(Some(config)).await {
        Ok(client) => {
            tracing::info!(
                event = "browser_engine_ready",
                container = %container,
                namespace = client.namespace(),
                "browser container client ready"
            );
            Some(std::sync::Arc::new(client))
        }
        Err(error) => {
            tracing::warn!(
                event = "browser_engine_unavailable",
                container = %container,
                error = %error,
                "browser container client unavailable; browser tools fail closed"
            );
            None
        }
    }
}

/// Construct the workspace from settings (Phase 4 Slice 9
/// Part B bootstrap): `NOD_WORKSPACE_CONTAINER` (falling back
/// to the upstream `WORKSPACE_CONTAINER`; the
/// `nod-workspace[-suffix]` container name, Part A validates
/// the allowlist) selects the Part A docker-exec workspace
/// client. No container configured, an invalid name, or a
/// client that cannot initialize all resolve to `None`
/// (fail-closed default, logged): sandbox `read` and
/// confirmed `NOD_workspace_command` replays then answer
/// unavailable/`NotRun` and nothing executes, without
/// blocking server startup.
async fn build_workspace_engine(
    data_root: std::path::PathBuf,
) -> Option<std::sync::Arc<dyn nod_ports::Workspace>> {
    let container = container_setting(
        std::env::var("NOD_WORKSPACE_CONTAINER").ok(),
        std::env::var("WORKSPACE_CONTAINER").ok(),
    );
    let Some(container) = container else {
        tracing::info!(
            event = "workspace_engine_unconfigured",
            "no workspace container configured (NOD_WORKSPACE_CONTAINER and WORKSPACE_CONTAINER unset); sandbox tools fail closed"
        );
        return None;
    };
    let mut config = nod_providers::workspace::WorkspaceConfig::new(data_root.join("workspaces"));
    config.container = Some(container.clone());
    match nod_providers::workspace::DockerWorkspace::from_config(Some(config)) {
        Ok(client) => {
            tracing::info!(
                event = "workspace_engine_ready",
                container = %container,
                "workspace client ready"
            );
            Some(std::sync::Arc::new(client) as std::sync::Arc<dyn nod_ports::Workspace>)
        }
        Err(error) => {
            tracing::warn!(
                event = "workspace_engine_unavailable",
                container = %container,
                error = %error,
                "workspace client unavailable; sandbox tools fail closed"
            );
            None
        }
    }
}

/// Approvals ports over the real services (Phase 4
/// Slice 3): the integrations executor behind the shared
/// routing executor's `apps` handler, the Slice 8 browser
/// replay handler when an engine is configured, the
/// Slice 9 vault-allow handler (pure validation, always
/// wired), the personal-management executor (workspace
/// replay inside it when an engine is configured; other
/// `NOD_*` writes dispatch to their services), the
/// deterministic presenter, and the trust-backed answer
/// interpreter + repeat classifier over the configured
/// review model.
/// Built after the integrations service exists, mirroring
/// `build_memory_curator`; the caller sweeps interrupted
/// `executing` rows before publishing the `Arc`.
/// `NOD_TRUST_MODEL` selection (upstream composition
/// `trustModel` zod enum, default `selected`): invalid values
/// fail boot, exactly like the upstream parse throw.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TrustModelMode {
    Selected,
    Llm,
    Decision,
}

fn trust_model_mode() -> TrustModelMode {
    match std::env::var("NOD_TRUST_MODEL") {
        Err(_) => TrustModelMode::Selected,
        Ok(value) => match value.as_str() {
            "selected" => TrustModelMode::Selected,
            "llm" => TrustModelMode::Llm,
            "decision" => TrustModelMode::Decision,
            other => {
                panic!("invalid NOD_TRUST_MODEL {other:?}: expected selected, llm or decision")
            }
        },
    }
}

fn build_trust(
    state: &nod_server::AppState,
    pool: sqlx::PgPool,
    owner_id: String,
) -> std::sync::Arc<nod_server::trust::Trust> {
    let models = state.models.clone().expect("models service");
    let typesafe_key = std::env::var("TYPESAFE_API_KEY")
        .ok()
        .map(|key| key.trim().to_string())
        .filter(|key| !key.is_empty());
    // Main decision model (upstream composition `decisions`):
    // feeds the ModelReview bridge in `ModelsReviewModel`.
    let main_decisions: std::sync::Arc<dyn nod_ports::DecisionModel> =
        std::sync::Arc::new(ResolvingDecisionModel::new(
            models.clone(),
            DecisionKind::Main,
            pool.clone(),
            owner_id.clone(),
            typesafe_key.clone(),
        ));
    let review: std::sync::Arc<dyn nod_ports::ReviewModel> =
        std::sync::Arc::new(ModelsReviewModel {
            models: models.clone(),
            decisions: Some(main_decisions),
        });
    // Trust decision model (upstream `trustDecisions`): only
    // `NOD_TRUST_MODEL=decision` puts it on the trust path;
    // `selected`/`llm` keep the LLM review fallback in
    // `TrustReview` (decisions: None), matching composition.
    let trust_decisions: Option<std::sync::Arc<dyn nod_ports::DecisionModel>> =
        if trust_model_mode() == TrustModelMode::Decision {
            Some(std::sync::Arc::new(ResolvingDecisionModel::new(
                models,
                DecisionKind::Trust,
                pool.clone(),
                owner_id.clone(),
                typesafe_key,
            )))
        } else {
            None
        };
    std::sync::Arc::new(nod_server::trust::Trust {
        pool,
        owner_id,
        review: std::sync::Arc::new(nod_server::trust::TrustReview {
            review,
            decisions: trust_decisions,
        }),
    })
}

/// Curator adapter onto the providers mail-check fallback port
/// (Gap-4 row 15): the server `MemoryCurator` behind
/// `mail_check::MailCurator` so `MailCheck` can fall back to the
/// memory curator only when decisions are unconfigured.
struct CuratorMailAdapter(std::sync::Arc<dyn nod_server::memory::MemoryCurator>);

#[async_trait::async_trait]
impl nod_providers::mail_check::MailCurator for CuratorMailAdapter {
    fn configured(&self) -> bool {
        self.0.configured()
    }

    async fn curate(
        &self,
        task: &str,
        instructions: &str,
        input: &serde_json::Value,
    ) -> Result<serde_json::Value, String> {
        self.0.curate(task, instructions, input).await
    }
}

/// Mail-check classifier for observation sanitize (Gap-4 row 15,
/// upstream `createMailCheck` wiring at `composition.ts:904`):
/// main decisions first, memory curator fallback. `None` (no
/// models service) leaves the reader on upstream's `noMailCheck`,
/// which withholds mail unchecked rather than passing it through.
fn build_mail_check(
    state: &nod_server::AppState,
    pool: sqlx::PgPool,
    owner_id: String,
) -> Option<std::sync::Arc<dyn nod_providers::mail_check::MailCheckFn>> {
    let models = state.models.clone()?;
    let typesafe_key = std::env::var("TYPESAFE_API_KEY")
        .ok()
        .map(|key| key.trim().to_string())
        .filter(|key| !key.is_empty());
    let decisions: std::sync::Arc<dyn nod_ports::DecisionModel> =
        std::sync::Arc::new(ResolvingDecisionModel::new(
            models,
            DecisionKind::Main,
            pool.clone(),
            owner_id.clone(),
            typesafe_key,
        ));
    let gate_pool = pool.clone();
    let gate_owner = owner_id.clone();
    let curator: std::sync::Arc<dyn nod_providers::mail_check::MailCurator> = std::sync::Arc::new(
        CuratorMailAdapter(build_memory_curator(state, pool, owner_id)),
    );
    let inner: std::sync::Arc<dyn nod_providers::mail_check::MailCheckFn> = std::sync::Arc::new(
        nod_providers::mail_check::MailCheck::new(Some(decisions), Some(curator)),
    );
    Some(std::sync::Arc::new(ExhaustedGatedMailCheck {
        inner,
        pool: gate_pool,
        owner_id: gate_owner,
    }))
}

/// Automatic-preparation gate for mail checks (upstream
/// `preparationPause()` at the mail-check seam): while the
/// monthly preparation allowance is `exhausted`, mail checks
/// withhold every message unchecked without dispatching.
/// `reached` alone does not pause mail — smaller automatic
/// work keeps running until the allowance itself is used up.
struct ExhaustedGatedMailCheck {
    inner: std::sync::Arc<dyn nod_providers::mail_check::MailCheckFn>,
    pool: sqlx::PgPool,
    owner_id: String,
}

#[async_trait::async_trait]
impl nod_providers::mail_check::MailCheckFn for ExhaustedGatedMailCheck {
    async fn check_mail(
        &self,
        emails: &[nod_providers::mail_check::Mail],
        cancel: tokio_util::sync::CancellationToken,
    ) -> Vec<nod_providers::mail_check::MailVerdict> {
        if preparation_exhausted(&self.pool, &self.owner_id).await {
            return emails
                .iter()
                .map(|_| {
                    nod_providers::mail_check::MailVerdict::Failed(
                        "Automatic preparation is paused until the monthly preparation allowance has room again.".to_string(),
                    )
                })
                .collect();
        }
        self.inner.check_mail(emails, cancel).await
    }
}

/// Local-files service construction (Gap-4 rows 16/17):
/// upstream gates the service on trash presence in desktop
/// mode (`composition.ts:1118`); Rust wires the XDG trash where
/// a home directory resolves (recorded divergence in
/// `nod-ports/trash.rs`) and only then builds the service, so
/// hosted/no-home deployments keep the executor's 503 shape.
/// CLASSIFY rows sharing this composition slot:
/// - computer control: SEAM-EXTERNAL (accessibility helper +
///   overlay do not exist; building them is the desktop D13
///   row, not wiring — no fake code).
/// - keep-awake: CLASSIFY-SEAM pending the owner decision in
///   the desktop decision doc (GPUI has no powerSaveBlocker
///   equivalent in-tree; a vetted inhibitor crate or platform
///   FFI is a new dependency/surface needing vetting first).
async fn build_local_files(
    pool: sqlx::PgPool,
    owner_id: String,
    workspace: Option<std::sync::Arc<dyn nod_ports::Workspace>>,
) -> Option<std::sync::Arc<nod_server::local_files::LocalFilesService>> {
    let trash = std::sync::Arc::new(nod_providers::XdgTrash::new());
    let ready = <nod_providers::XdgTrash as nod_ports::Trash>::ready(trash.as_ref()).await;
    if !ready {
        return None;
    }
    let mut service = nod_server::local_files::LocalFilesService::new(pool, owner_id, trash);
    // Production EXPORT workspace reader: bound over the same
    // slice-9 workspace engine the sandbox tools use, so
    // `LOCAL_FILES_EXPORT` reads through the landed artifact
    // channel. Without an engine (no workspace container
    // configured) no reader is bound and EXPORT keeps the
    // fail-closed 503 "Workspace files are unavailable." shape.
    if let Some(engine) = workspace {
        service = service.with_workspace_read(std::sync::Arc::new(
            nod_server::local_files::WorkspaceArtifactRead::new(engine),
        ));
    }
    Some(std::sync::Arc::new(service))
}

/// Approvals preflight delegating to the integrations check,
/// plus the chat skill-add draft revalidation (upstream
/// composition verify phase: `checkDraft` before `addDraft`
/// runs). The added-skills slot is filled during startup once
/// the memory services exist; until then skill-add preflights
/// fail closed.
struct SkillAddPreflight {
    inner: std::sync::Arc<dyn nod_server::approvals::ApprovalPreflight>,
    added_skills: std::sync::Mutex<Option<std::sync::Arc<nod_server::added_skills::AddedSkills>>>,
}

impl SkillAddPreflight {
    fn new(inner: std::sync::Arc<dyn nod_server::approvals::ApprovalPreflight>) -> Self {
        Self {
            inner,
            added_skills: std::sync::Mutex::new(None),
        }
    }

    fn set_added_skills(&self, added: std::sync::Arc<nod_server::added_skills::AddedSkills>) {
        *self.added_skills.lock().expect("added skills slot lock") = Some(added);
    }
}

#[async_trait::async_trait]
impl nod_server::approvals::ApprovalPreflight for SkillAddPreflight {
    async fn preflight(
        &self,
        pool: &sqlx::PgPool,
        owner_id: &str,
        action: &str,
        args: &serde_json::Value,
        expected_revision: Option<i32>,
    ) -> Result<(), String> {
        if action == "NOD_skill_add" {
            let added = self
                .added_skills
                .lock()
                .expect("added skills slot lock")
                .clone()
                .ok_or_else(|| "Adding skills is unavailable.".to_string())?;
            return added
                .check_draft(args, false)
                .await
                .map(|_| ())
                .map_err(|error| error.message);
        }
        self.inner
            .preflight(pool, owner_id, action, args, expected_revision)
            .await
    }
}

fn build_approvals(
    state: &nod_server::AppState,
    pool: sqlx::PgPool,
    owner_id: String,
    integrations: std::sync::Arc<nod_server::integrations::Integrations>,
    browser_engine: Option<std::sync::Arc<dyn nod_ports::Computer>>,
    personal: std::sync::Arc<PersonalApprovalExecutor>,
) -> (
    nod_server::approvals::Approvals,
    std::sync::Arc<SkillAddPreflight>,
) {
    let trust = build_trust(state, pool.clone(), owner_id.clone());
    let mut service = nod_server::approvals::Approvals::new(pool, owner_id)
        .with_model_store(state.models.clone());
    service.executor = Some(std::sync::Arc::new(
        nod_server::approvals::RoutingExecutor {
            apps: Some(std::sync::Arc::new(
                nod_server::integrations::IntegrationsActionExecutor::new(integrations.clone()),
            )),
            browser: browser_engine.map(|engine| {
                std::sync::Arc::new(nod_server::approvals::BrowserApprovalExecutor {
                    computer: engine,
                }) as std::sync::Arc<dyn nod_server::approvals::ActionExecutor>
            }),
            // Slice 9 Part B: `NOD_vault_allow` upstream
            // `allow()` is pure validation (no credential
            // entry), so the vault slot is always wired.
            vault: Some(std::sync::Arc::new(
                nod_server::approvals::VaultApprovalExecutor,
            )),
            // Phase 5 slice 2 closeout: the personal-management
            // executor is always wired. Confirmed
            // `NOD_workspace_command` replays compose its inner
            // Slice 9 workspace handler when an engine exists;
            // the other `NOD_*` writes dispatch to their real
            // services (`PersonalApprovalExecutor` below).
            personal: Some(personal as std::sync::Arc<dyn nod_server::approvals::ActionExecutor>),
            ..Default::default()
        },
    ));
    service.presenter = std::sync::Arc::new(DeterministicPresenter);
    service.interpreter = Some(std::sync::Arc::new(TrustAnswerInterpreter {
        trust: trust.clone(),
    }));
    service.repeat_classifier = Some(std::sync::Arc::new(TrustRepeatClassifier { trust }));
    let skill_preflight = std::sync::Arc::new(SkillAddPreflight::new(std::sync::Arc::new(
        nod_server::integrations::IntegrationsPreflight::new(integrations),
    )));
    service.preflight = skill_preflight.clone();
    service.redactor = Some(build_env_redactor());
    (service, skill_preflight)
}

fn build_env_redactor() -> std::sync::Arc<dyn Fn(&str) -> String + Send + Sync> {
    nod_server::redaction::create_text_redactor(
        nod_server::redaction::environment_secrets_from_process(),
    )
}

/// Phase 5 slice 1 Part B (bootstrap): verify the web-client
/// root before serving. The directory comes from `NOD_WEB_ROOT`
/// (default `dist/web` relative to the process cwd, matching
/// upstream `webRoot` in `src/server/config.ts`); the SPA shell
/// is `index.html` inside it, served by the static fallback
/// `nod_server::router` mounts last. A missing shell used to
/// fail silently as a blank page for every non-API path, so
/// name the resolved absolute path and the fix here: in
/// desktop mode (the shell passes absolute `NOD_WEB_ROOT` /
/// `NOD_DATA_ROOT` by contract) startup fails hard; otherwise
/// warn and keep serving — the API, `/api/health` included,
/// must work with no client build present.
fn check_web_root(web_root: &std::path::Path, desktop: bool) -> anyhow::Result<()> {
    let index = web_root.join("index.html");
    if index.is_file() {
        tracing::info!(web_root = %index.display(), "web client shell found");
        return Ok(());
    }
    let resolved = if web_root.is_absolute() {
        web_root.to_path_buf()
    } else {
        std::env::current_dir()
            .unwrap_or_else(|_| web_root.to_path_buf())
            .join(web_root)
    };
    let guidance = format!(
        "no index.html under {} — build the web client (Vite build outputs dist/web) \
         and point NOD_WEB_ROOT at its output directory",
        resolved.join("index.html").display()
    );
    if desktop {
        anyhow::bail!("{guidance}");
    }
    tracing::warn!(
        event = "web_root_missing",
        web_root = %resolved.display(),
        "web client shell missing; API still serves, browser pages will not load"
    );
    Ok(())
}

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    if let Err(error) = run().await {
        // Startup failure must reach the operator on stderr with a
        // non-zero exit; nothing is swallowed.
        eprintln!("nod-server failed to start: {error:#}");
        std::process::exit(1);
    }
}

async fn run() -> anyhow::Result<()> {
    // OTLP usage telemetry (Gap-4 row 14, upstream
    // `composition.ts:534`): constructed once at boot from
    // OTEL_EXPORTER_OTLP_ENDPOINT; absent env is a no-op sink and
    // an invalid endpoint fails boot with upstream's text.
    nod_providers::otlp::init_from_env().map_err(|error| anyhow::anyhow!(error))?;
    let config = Config::from_env().context("load server configuration")?;

    // Phase 5 slice 1 Part B: the static mount below serves
    // `config.web_root` (`NOD_WEB_ROOT`, default `dist/web`);
    // fail loudly here instead of serving a blank shell.
    check_web_root(&config.web_root, config.desktop).context("check web root")?;

    // Select the credential key store in the composition root only,
    // mirroring upstream composition.ts: env NOD_VAULT_KEY wins, then
    // desktop (empty env store; the desktop shell injects the key),
    // then the platform store (macOS Keychain on darwin, Linux
    // filesystem, environment elsewhere).
    let has_env_key = config
        .vault_key_env
        .as_deref()
        .is_some_and(|v| !v.trim().is_empty());
    let key_store_id = if has_env_key || config.desktop {
        "environment"
    } else if cfg!(target_os = "macos") {
        "keychain"
    } else if cfg!(target_os = "linux") {
        "filesystem"
    } else {
        "environment"
    };
    if has_env_key {
        tracing::info!(store = key_store_id, "credential key store configured");
    } else {
        tracing::warn!(
            store = key_store_id,
            "no NOD_VAULT_KEY configured; vault key comes from the platform store"
        );
    }

    let pool = match &config.database_url {
        Some(url) => Some(
            PgPoolOptions::new()
                .max_connections(config.pool_max)
                .connect_lazy(url)
                .context("parse DATABASE_URL")?,
        ),
        None => {
            tracing::error!(
                "DATABASE_URL is not set; /api/health will report 503. \
                 Start the bundled Postgres with `docker compose up -d postgres` and set DATABASE_URL."
            );
            None
        }
    };

    // Migrations first: every service composed below assumes its
    // tables exist (models `initialize()` inserts into
    // `model_settings` fail-fast), so a fresh database must be
    // migrated before any of them run. Idempotent and
    // advisory-locked; a `None` pool (unset `DATABASE_URL`) keeps
    // the stays-up 503 path untouched.
    if let Some(pool) = &pool {
        nod_server::db::initialize_database(pool, &config.owner_id)
            .await
            .context("initialize database")?;
    }

    let public_origin = config
        .public_url
        .as_deref()
        .and_then(nod_server::access::normalize_origin);
    let hosts = nod_server::access::allowed_hosts(
        config.port,
        config.desktop,
        config.public_url.as_deref(),
    );
    let access_key = if config.desktop || config.auth_token.is_some() {
        None
    } else {
        Some(
            nod_server::access::ensure_access_key(&config.data_root)
                .context("load or create the local access key")?,
        )
    };
    let mut state = AppState::new(
        pool.clone(),
        config.configuration.clone(),
        config.web_root.clone(),
    );
    state.owner_id.clone_from(&config.owner_id);
    // Approvals are built later, once the integrations
    // service + vault keys exist (`build_approvals` below);
    // nothing reads `state.approvals` before routes serve.
    state.data_root.clone_from(&config.data_root);
    // Kept for the Slice 4 tool registry built beside the worker
    // below: discovered catalog expansion needs the same transport
    // the integrations executor drives.
    let mut discovered_transport_for_tools: Option<
        std::sync::Arc<dyn nod_ports::DiscoveredTransport>,
    > = None;
    // Same pattern for the browser/workspace engines: built in
    // the composition block below, consumed by the tool-registry
    // decorators in the later worker block.
    let mut tool_browser_engine: Option<std::sync::Arc<dyn nod_ports::Computer>> = None;
    let mut tool_workspace_engine: Option<std::sync::Arc<dyn nod_ports::Workspace>> = None;
    // Same pattern for the personal approval executor: built in
    // the first composition block and wired into approvals
    // there; its schedules/tasks/memory slots are filled in the
    // second block below once those services are hoisted above
    // the tool-registry build.
    let mut personal_executor: Option<std::sync::Arc<PersonalApprovalExecutor>> = None;

    if let Some(pool) = &pool {
        let inner: std::sync::Arc<dyn nod_ports::CredentialKeyStore> =
            if has_env_key || config.desktop {
                std::sync::Arc::new(nod_server::vault::EnvKeyStore {
                    value: if has_env_key {
                        config.vault_key_env.clone()
                    } else {
                        None
                    },
                })
            } else if cfg!(target_os = "macos") {
                let can_create = !nod_server::vault::sealed_data_exists(pool)
                    .await
                    .unwrap_or(false);
                std::sync::Arc::new(nod_providers::key_stores::KeychainKeyStore::new(can_create))
            } else if cfg!(target_os = "linux") {
                let can_create = !nod_server::vault::sealed_data_exists(pool)
                    .await
                    .unwrap_or(false);
                std::sync::Arc::new(nod_server::vault::FileKeyStore::new(
                    &config.data_root,
                    can_create,
                ))
            } else {
                std::sync::Arc::new(nod_server::vault::EnvKeyStore {
                    value: if has_env_key {
                        config.vault_key_env.clone()
                    } else {
                        None
                    },
                })
            };
        let inner_for_proxy = inner.clone();
        state.vault_keys = Some(std::sync::Arc::new(
            nod_server::vault::CheckedKeyStore::new(inner, pool.clone(), config.owner_id.clone()),
        ));
        // Model connections (Phase 3a): store/selection/pricing over
        // the stored catalog. Catalog acquisition (key connect,
        // OAuth) lands with the Phase 3b provider clients.
        let models_service = std::sync::Arc::new(nod_server::models::Models::new(
            pool.clone(),
            config.owner_id.clone(),
            state.vault_keys.clone(),
            state.events.clone(),
            config.desktop,
            public_origin
                .clone()
                .unwrap_or_else(|| format!("http://127.0.0.1:{}", config.port)),
        ));
        models_service
            .initialize()
            .await
            .context("initialize models")?;
        // Model-choice changes clear any recorded preparation
        // decline (upstream composition wiring, 4a733329): a
        // differently-priced model must not be held to the old
        // refusal. Registered after initialize, matching the
        // models store's own post-initialization firing guard.
        {
            let pool = pool.clone();
            let owner_id = config.owner_id.clone();
            models_service.set_on_choice_changed(std::sync::Arc::new(move || {
                let pool = pool.clone();
                let owner_id = owner_id.clone();
                tokio::spawn(async move {
                    if let Err(error) =
                        nod_server::ledger::clear_preparation_decline(&pool, &owner_id).await
                    {
                        tracing::warn!(%error, "clearing preparation decline on model choice change failed");
                    }
                });
            }));
        }
        state.models = Some(models_service);
        // Analytics + traces + onboarding updates-email (Phase 3c):
        // Owner directive: nothing is sent to n8n / PostHog from this
        // build, regardless of environment variables or persisted DB
        // flags. Keep the local services constructed with `None`
        // delivery adapters so no outbound telemetry/trace/email
        // network calls can ever fire.
        let env_get = |key: &str| std::env::var(key).ok();
        let app_version = std::env::var("NOD_APP_VERSION").ok();
        let installation = nod_server::analytics::installation_id(
            &config.data_root,
            std::env::var("NOD_ANALYTICS_ID").ok().as_deref(),
        );
        let analytics_service = std::sync::Arc::new(nod_server::analytics::AnalyticsService::new(
            nod_server::analytics::default_provider(false),
            nod_server::analytics::analytics_environment(&env_get, app_version.as_deref()),
            installation,
            app_version.clone(),
        ));
        state.analytics = Some(analytics_service.clone());
        let analytics_sink: std::sync::Arc<nod_server::analytics::AnalyticsSink> =
            std::sync::Arc::new(nod_server::analytics::AnalyticsSink {
                analytics: analytics_service.clone(),
                owner: config.owner_id.clone(),
            });
        let traces_service = std::sync::Arc::new(nod_server::traces::ModelTraces::new(
            None,
            app_version.clone(),
        ));
        match nod_server::traces::trace_key(&config.data_root) {
            Ok(key) => {
                let _ = traces_service.configure(Some(false), None, None, None, Some(key), None);
            }
            Err(_) => tracing::warn!(event = "trace_key_unavailable"),
        }
        state.traces = Some(traces_service);
        state.onboarding_email = None;
        // Link-preview provider (Phase 3d): SSRF-guarded public
        // fetcher behind the site-icon cache.
        state.link_previews = Some(std::sync::Arc::new(
            nod_server::link_previews::CachedIcons::new(std::sync::Arc::new(
                nod_providers::PublicLinkPreview::new(None, None),
            )),
        ));
        // Feedback service (Phase 3e): n8n delivery provider over
        // the submission lifecycle. The technical context comes
        // from the environment (its git probe runs in the process
        // cwd, as upstream's feedbackContext does); the report's
        // provider/model/trust values are live getters over the
        // current model selection (Slice 6), consulted per report
        // so a selection change is reflected without a restart.
        // `with_runtime_getters` takes one
        // `Arc<dyn Fn() -> Option<String>>` per field.
        let feedback_delivery = nod_server::feedback::create_feedback_delivery(&env_get)
            .map_err(anyhow::Error::msg)
            .context("create feedback delivery")?;
        let feedback_cwd = std::env::current_dir().unwrap_or_else(|_| config.data_root.clone());
        let feedback_context =
            nod_server::feedback::feedback_context_from_env(&env_get, &feedback_cwd).await;
        let feedback_models = state.models.clone().expect("models service");
        let feedback_provider_models = feedback_models.clone();
        let feedback_model_models = feedback_models.clone();
        let feedback_trust_models = feedback_models.clone();
        fn current_selection(
            models: &nod_server::models::Models,
        ) -> Option<nod_server::models::Selection> {
            let cache = models.snapshot();
            cache
                .selection
                .clone()
                .or_else(|| models.light_selection_now())
        }
        let feedback_service = std::sync::Arc::new(
            nod_server::feedback::FeedbackService::new(
                pool.clone(),
                config.owner_id.clone(),
                feedback_delivery,
                feedback_context,
            )
            .with_analytics(analytics_service.clone())
            .with_runtime_getters(
                std::sync::Arc::new(move || {
                    let cache = feedback_provider_models.snapshot();
                    let selection = cache
                        .selection
                        .clone()
                        .or_else(|| feedback_provider_models.light_selection_now())?;
                    cache
                        .rows
                        .iter()
                        .find(|row| row.record.id == selection.connection_id)
                        .map(|row| row.record.provider.clone())
                }) as std::sync::Arc<dyn Fn() -> Option<String> + Send + Sync>,
                std::sync::Arc::new(move || {
                    current_selection(&feedback_model_models).map(|selection| selection.model_id)
                }) as std::sync::Arc<dyn Fn() -> Option<String> + Send + Sync>,
                std::sync::Arc::new(move || {
                    current_selection(&feedback_trust_models).map(|_| "selected".to_string())
                }) as std::sync::Arc<dyn Fn() -> Option<String> + Send + Sync>,
            )
            .with_data_root(config.data_root.clone()),
        );
        feedback_service
            .initialize()
            .await
            .context("initialize feedback")?;
        state.feedback = Some(feedback_service);
        // Channel settings (Phase 3e): vault-sealed channel
        // configuration with pairing codes and webhook
        // registration recovery. The apply hook rebuilds the
        // live transport set from the applied environment
        // (Slice 6 rebuild against the port trait; concrete
        // transports land with Slice 7).
        let channel_managed = nod_server::channel_settings::managed_channel_environment(&env_get)
            .map_err(anyhow::Error::msg)
            .context("managed channel environment")?;
        let channel_verifier: std::sync::Arc<dyn nod_ports::ChannelSetupVerifier> =
            std::sync::Arc::new(nod_providers::ChatSdkSetupVerifier::new());
        // Linked WhatsApp hooks (GAP-2 A1/G10 W1c): present
        // only with a vault key configured; otherwise None and
        // settings stay fail-closed PairingUnavailable.
        let link_hooks = nod_server::channel_transports::whatsapp_link_hooks(
            pool.clone(),
            config.owner_id.clone(),
            state.vault_keys.clone(),
            config.data_root.clone(),
        );
        let channel_service = std::sync::Arc::new(
            nod_server::channel_settings::ChannelSettings::new(
                pool.clone(),
                config.owner_id.clone(),
                state.vault_keys.clone(),
                channel_verifier,
                channel_managed,
                std::sync::Arc::new(nod_server::channel_settings::RebuildingApplyHook::new()),
                link_hooks,
            )
            .map_err(|error| anyhow::anyhow!("{error:?}"))
            .context("create channel settings")?,
        );
        channel_service
            .initialize()
            .await
            .context("initialize channel settings")?;
        match channel_service.recover().await {
            Ok(true) => {}
            Ok(false) => {
                tracing::warn!(event = "channel_registration_recovery_incomplete");
            }
            Err(error) => {
                tracing::warn!(event = "channel_registration_recovery_failed", error = ?error);
            }
        }
        state.channel_settings = Some(channel_service);
        // Integrations (Phase 3f): Composio proxy identity
        // (DB checkpoint) + provider + connection service.
        // The hosted connection browser registers its routes
        // in hosted mode only (upstream
        // `createIntegrationBrowser(desktopMode ? undefined :
        // {origin})`); desktop keeps the no-browser error.
        let integration_base_url = config
            .public_url
            .clone()
            .unwrap_or_else(|| format!("http://{}:{}", config.host, config.port));
        let hosted_browser: Option<
            std::sync::Arc<nod_server::integration_browser::HostedIntegrationBrowser>,
        > = if config.desktop {
            None
        } else {
            Some(std::sync::Arc::new(
                nod_server::integration_browser::HostedIntegrationBrowser::new(
                    &integration_base_url,
                ),
            ))
        };
        let proxy_browser: Option<std::sync::Arc<dyn nod_ports::IntegrationConnectionBrowser>> =
            hosted_browser.clone().map(|browser| {
                browser as std::sync::Arc<dyn nod_ports::IntegrationConnectionBrowser>
            });
        let integration_checkpoint =
            nod_server::integration_identity::IntegrationIdentityCheckpointDb::new(
                pool.clone(),
                config.owner_id.clone(),
            );
        let integration_proxy = std::sync::Arc::new(
            nod_providers::composio::ComposioProxy::new(
                std::env::var("NOD_COMPOSIO_PROXY_URL").ok().as_deref(),
                config.owner_id.clone(),
                config.data_root.clone(),
                inner_for_proxy,
                integration_checkpoint,
                proxy_browser,
            )
            .map_err(anyhow::Error::msg)
            .context("create integration proxy")?,
        );
        integration_proxy
            .initialize()
            .await
            .map_err(anyhow::Error::msg)
            .context("initialize integration identity")?;
        let integration_provider: std::sync::Arc<dyn nod_ports::IntegrationProvider> =
            nod_providers::composio_provider::ComposioProvider::new(integration_proxy);
        // Upstream `configuration()` reports `integrationsReady`
        // from the live provider (`adapters.integrations.configured`):
        // without this the client shows "App connections are
        // unavailable" even though the catalog and connects work.
        state.configuration.integrations_ready = integration_provider.configured();
        // Slice 9 workspace engine, built here (before the
        // integrations service) so `build_local_files` below can
        // bind the production EXPORT workspace reader over the
        // same engine; `None` (no container configured) leaves
        // EXPORT on its fail-closed 503 shape. Construction is
        // lazy — nothing spawns until a command runs — and the
        // same handle is consumed again beside the browser
        // engine below.
        let workspace_engine = build_workspace_engine(config.data_root.clone()).await;
        state.workspace = workspace_engine.clone();
        // Discovered transports (Phase 4 Slice 3): the
        // SSRF-safe public fetch behind the remote MCP/HTTP
        // transport and OAuth client the integrations
        // execution adapter drives for `CONNECTED_*`.
        let discovered_fetch =
            std::sync::Arc::new(nod_providers::discovered::SafeRemoteFetch::public(
                std::sync::Arc::new(nod_providers::public_web::SystemResolver),
            ));
        let discovered_transport: std::sync::Arc<dyn nod_ports::DiscoveredTransport> =
            std::sync::Arc::new(nod_providers::discovered::RemoteTransport::new(
                discovered_fetch.clone(),
            ));
        let discovered_oauth: std::sync::Arc<dyn nod_ports::DiscoveredOAuth> = std::sync::Arc::new(
            nod_providers::discovered::RemoteDiscoveredOAuth::new(discovered_fetch),
        );
        let integrations_value = nod_server::integrations::Integrations::new(
            pool.clone(),
            config.owner_id.clone(),
            integration_provider,
            integration_base_url,
            config.desktop,
            state.events.clone(),
            Some(analytics_service.clone()),
            state.vault_keys.clone(),
            state.link_previews.clone(),
        )
        .map_err(|error| anyhow::anyhow!("{error:?}"))
        .context("create integrations")?
        .with_discovered(discovered_transport.clone(), discovered_oauth);
        let local_files_service = build_local_files(
            pool.clone(),
            config.owner_id.clone(),
            workspace_engine.clone(),
        )
        .await;
        let local_files_available = local_files_service.is_some();
        let integrations_value = integrations_value.with_local_files(local_files_service);
        discovered_transport_for_tools = Some(discovered_transport);
        let integrations_service = std::sync::Arc::new(integrations_value);
        // Slice 6 wake wiring (research G6): the drain delivers
        // each claimed event through the triage wake port
        // (proactivity signal + `due()` settle) and the webhook
        // handler kicks one drain pass per event.
        integrations_service.with_wake_port(std::sync::Arc::new(
            nod_server::thread::ProactivityWakePort::new(
                pool.clone(),
                config.owner_id.clone(),
                state.wake.clone(),
            ),
        ));
        integrations_service
            .ready()
            .await
            .map_err(|error| anyhow::anyhow!("{error:?}"))
            .context("initialize integrations")?;
        state.integrations = Some(integrations_service.clone());
        state.integration_browser = hosted_browser;
        // Approvals over the integrations executor (Phase 4
        // Slice 3): sweep rows stranded in `executing` by a
        // previous process before publishing, exactly like
        // the pre-runtime wiring did.
        let browser_engine = build_browser_engine(config.data_root.clone()).await;
        state.browser.clone_from(&browser_engine);
        // Slice 9 Part B: workspace engine beside the browser
        // engine (same fail-closed `None` default), built above
        // so the local-files EXPORT reader could bind it. The
        // engines flow into the approvals slots here and, cloned
        // below, into the browser/sandbox tool decorators
        // composed by `build_tool_registry_with_services` (see
        // that site).
        tool_browser_engine = browser_engine.clone();
        tool_workspace_engine = workspace_engine.clone();
        // Slice 10 closeout: the connected-CLI runner over
        // the same workspace engine (fail-closed `None`
        // keeps the `notRun` 503 arm in `discovered_execute`).
        if let Some(workspace) = &workspace_engine {
            integrations_service
                .with_connected_cli(workspace.clone(), config.data_root.join("workspaces"));
        }
        // Phase 5 slice 2 closeout: the personal-management
        // executor behind the approvals `personal` slot. The
        // models/feedback/pool handles exist here; the
        // schedules/tasks/memory slots are filled below once
        // those services are hoisted above the tool-registry
        // build (and before the worker spawns or routes
        // serve, so no confirmed replay can race an unset
        // slot).
        personal_executor = Some(std::sync::Arc::new(PersonalApprovalExecutor::new(
            pool.clone(),
            config.owner_id.clone(),
            state.models.clone(),
            state.feedback.clone(),
            workspace_engine.clone().map(|engine| {
                nod_server::approvals::WorkspaceApprovalExecutor {
                    workspace: engine,
                    workspace_root: config.data_root.join("workspaces"),
                }
            }),
        )));
        let (approvals_service, skill_preflight) = build_approvals(
            &state,
            pool.clone(),
            config.owner_id.clone(),
            integrations_service.clone(),
            browser_engine.clone(),
            personal_executor
                .clone()
                .expect("personal executor built above"),
        );
        if let Err(error) = approvals_service.sweep_executing().await {
            anyhow::bail!("sweep interrupted approvals: {error}");
        }
        let approvals_arc = std::sync::Arc::new(approvals_service);
        state.approvals = Some(approvals_arc.clone());
        nod_server::analytics::sync_from_settings(
            &analytics_service,
            state.traces.as_deref(),
            pool,
            &config.owner_id,
        )
        .await;
        // Slice 10 closeout: payment browser/present/resume over
        // the real Slice 8 computer engine (the same
        // `browser_engine` the approvals slots use; `None` stays
        // fail-closed — the adapter answers "Payments are
        // unavailable." and nothing touches a page), the
        // deterministic presenter, and `resumeAfterPayment`
        // semantics (`credentials:{turnId}` source id, proactive
        // follow-up) via `resume_turn_on_conn`.
        state.payments = Some(std::sync::Arc::new(nod_server::payments::Payments::new(
            pool.clone(),
            config.owner_id.clone(),
            state.vault_keys.clone(),
            std::sync::Arc::new(nod_server::payments::ComputerPaymentBrowser::new(
                browser_engine.clone(),
            )),
            std::sync::Arc::new(nod_server::payments::DeterministicPaymentPresenter),
            std::sync::Arc::new(nod_server::payments::PaymentResumeAdapter::new(
                config.owner_id.clone(),
            )),
            analytics_sink.clone(),
        )));
        // Shared memory curator over the configured model (Phase
        // 3b): reflection/skill preparation run against the real
        // provider once a connection is selected, and fail closed
        // until then. Overlay validation sees the built-in skill
        // catalog (`learned_skills::BUILT_IN_CATALOG`).
        let memory_service = std::sync::Arc::new(nod_server::memory::MemoryService::new(
            pool.clone(),
            config.owner_id.clone(),
            analytics_sink.clone(),
        ));
        state.memory = Some(memory_service.clone());
        let memory_curator: std::sync::Arc<dyn nod_server::memory::MemoryCurator> =
            std::sync::Arc::new(nod_server::curator::ModelCurator::new(
                state.models.clone().expect("models service"),
                pool.clone(),
                config.owner_id.clone(),
                state.traces.clone(),
            ));
        let env_redactor: std::sync::Arc<dyn Fn(&str) -> String + Send + Sync> =
            nod_server::redaction::create_text_redactor(
                nod_server::redaction::environment_secrets_from_process(),
            );
        let learned_skills_service =
            std::sync::Arc::new(nod_server::learned_skills::LearnedSkills::new(
                memory_service.clone(),
                memory_curator.clone(),
                nod_server::learned_skills::BUILT_IN_CATALOG
                    .iter()
                    .map(|name| name.to_string())
                    .collect(),
                env_redactor.clone(),
            ));
        state.learned_skills = Some(learned_skills_service.clone());
        // Owner-added skills (68e0f988): built-in clash set is
        // the guide catalog plus `nod` (thread.rs serves it as a
        // built-in); local-folder import gates on the local
        // files service like upstream gates on trash presence.
        let mut added_built_in: Vec<String> = nod_server::learned_skills::BUILT_IN_CATALOG
            .iter()
            .map(|name| name.to_string())
            .collect();
        added_built_in.push("nod".to_string());
        let memory_for_names = memory_service.clone();
        let memory_for_analytics = memory_service.clone();
        let added_analytics =
            std::sync::Arc::new(move |kind: &str, operation: &str, actor: &str| {
                memory_for_analytics
                    .analytics()
                    .memory_changed(kind, operation, actor);
            });
        let added_home = if local_files_available {
            std::env::var_os("HOME").map(std::path::PathBuf::from)
        } else {
            None
        };
        let added_skills_service = std::sync::Arc::new(nod_server::added_skills::AddedSkills::new(
            pool.clone(),
            config.owner_id.clone(),
            added_built_in,
            std::sync::Arc::new(nod_server::added_skills::FnLearnedNames {
                provide: move || {
                    let memory = memory_for_names.clone();
                    Box::pin(async move {
                        memory
                            .load_tree()
                            .await
                            .map(|tree| {
                                tree.skills.iter().map(|skill| skill.name.clone()).collect()
                            })
                            .unwrap_or_default()
                    })
                },
            }),
            Some(
                std::sync::Arc::new(nod_providers::PublicLinkPreview::new(None, None))
                    as std::sync::Arc<dyn nod_server::link_previews::SkillTextSource>,
            ),
            added_home,
            Some(added_analytics),
        ));
        if let Err(error) = added_skills_service.ensure_tables().await {
            tracing::error!(error = %error, "added skills table initialization failed");
        }
        learned_skills_service.set_added_skills(added_skills_service.clone());
        memory_service.set_added_skills(added_skills_service.clone());
        state.added_skills = Some(added_skills_service.clone());
        if let Some(personal_executor) = &personal_executor {
            personal_executor.set_added_skills(added_skills_service.clone());
        }
        skill_preflight.set_added_skills(added_skills_service);
        // Onboarding suggestions (upstream
        // `createOnboardingSuggestions` + `initialize()` at
        // boot): an unfinished greeted-but-unposted row
        // resumes delivery.
        let onboarding_suggestions = std::sync::Arc::new(
            nod_server::onboarding_suggestions::OnboardingSuggestions::new(
                pool.clone(),
                config.owner_id.clone(),
                state.events.clone(),
                Some(memory_curator.clone()),
                state.integrations.clone(),
                Some(memory_service),
                state.channel_settings.clone(),
            ),
        );
        state.onboarding_suggestions = Some(onboarding_suggestions.clone());
        tokio::spawn(async move {
            onboarding_suggestions.initialize().await;
        });
    }
    // Speech (checkpoint/1.19.0 Phase 2): vendor providers over
    // the model connections, assembled even without a database or
    // Models so the /api/speech routes are never half-registered;
    // credential getters answer None until connections exist.
    // Slice 7 local speech seam: the sidecar binary is composition
    // input (`NOD_LOCAL_SPEECH_BIN`, absent = no local slot,
    // fail-closed); its cache dir is `<data_root>/speech` per
    // upstream composition wiring.
    let local_speech_bin = std::env::var("NOD_LOCAL_SPEECH_BIN")
        .ok()
        .filter(|value| !value.is_empty())
        .map(std::path::PathBuf::from);
    state.speech = Some(nod_server::speech::build_service_with_local(
        state.models.clone(),
        pool.clone(),
        config.owner_id.clone(),
        local_speech_bin,
        config.data_root.join("speech"),
    ));
    state.burst_coalesce_ms = config.burst_coalesce_ms;
    state.privacy_notice.clone_from(&config.privacy_notice);
    state.rate_limit_enabled = !config.disable_rate_limit;
    state.auth = nod_server::AuthConfig {
        desktop: config.desktop,
        desktop_token: config.desktop_token.clone(),
        auth_token: config.auth_token.clone(),
        access_key: access_key.clone(),
        port: config.port,
        hosts,
        public_origin,
        secure_cookie: config
            .public_url
            .as_deref()
            .is_some_and(|url| url.starts_with("https://")),
    };

    let shutdown = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    // Pre-bind signal watch (3A minor): a signal during the long
    // startup before `TcpListener::bind` cancels the token and
    // sets the flag instead of default-terminating or being
    // lost. Once bound, the serve task's graceful-shutdown
    // future observes the cancelled token and ends promptly;
    // the post-serve cleanup repeats the idempotent stops.
    let early_signal = {
        let early_shutdown = shutdown.clone();
        let early_token = state.shutdown_token.clone();
        tokio::spawn(async move {
            shutdown_signal().await;
            early_token.cancel();
            early_shutdown.store(true, std::sync::atomic::Ordering::SeqCst);
        })
    };
    // Phase 4 Slice 1 turn registry: one `Arc` shared by the drain
    // worker, the lease sweep, and the stop endpoint (`AppState`).
    let mut turn_registry: Option<std::sync::Arc<nod_runtime::registry::TurnRegistry>> = None;
    if let Some(pool) = &pool {
        let registry = std::sync::Arc::new(nod_runtime::registry::TurnRegistry::new());
        state.turn_registry = Some(registry.clone());
        turn_registry = Some(registry.clone());
        // Phase 4 Slice 2: tasks/schedules over the in-schema job
        // store, backed by the real thread-layer runtime on the
        // caller's connection (transactional enqueue with
        // `(owner_id, source_id)` dedupe, registry-backed cancel).
        // One shared `Arc` serves both services, as before.
        // Phase 5 slice 2 closeout hoist: construction moves above
        // the tool-registry build so the same handles wire the
        // runtime-owned `task` / `schedule_list` / delegate arms
        // (the worker spawn stays below the registry build).
        let runtime_registry = turn_registry.clone().expect("turn registry created above");
        let runtime: std::sync::Arc<dyn nod_server::tasks::TaskRuntime> =
            std::sync::Arc::new(nod_server::tasks::ThreadTaskRuntime::new(
                config.owner_id.clone(),
                runtime_registry,
                state.wake.clone(),
                shutdown.clone(),
            ));
        // Slice 6 wake-check host port (research G3): the
        // `file_exists` / `url_change` evaluators below. Without
        // it every checked task degrades to an unconditional
        // resume. `on_task_done` stays unset: the evidence base
        // pins no upstream callback semantics for it, and an
        // invented callback would enqueue wrong follow-up work.
        let mut task_ports = nod_server::tasks::TaskPorts {
            evaluate_wake_check: Some(std::sync::Arc::new(HostWakeCheckPort {
                data_root: config.data_root.clone(),
                fetch: std::sync::Arc::new(nod_providers::discovered::SafeRemoteFetch::public(
                    std::sync::Arc::new(nod_providers::public_web::SystemResolver),
                )),
            })),
            ..Default::default()
        };
        if let Some(models_service) = &state.models {
            let models_for_tasks = models_service.clone();
            task_ports.validate_model = Some(std::sync::Arc::new(move |value| {
                models_for_tasks.validate_choice_now(value)
            }));
        }
        let tasks_service = std::sync::Arc::new(nod_server::tasks::Tasks::with_ports(
            pool.clone(),
            config.owner_id.clone(),
            runtime.clone(),
            state.events.clone(),
            task_ports,
        ));
        state.tasks = Some(tasks_service.clone());
        let mut schedule_ports = nod_server::schedules::SchedulePorts {
            analytics: Some(std::sync::Arc::new(nod_server::analytics::AnalyticsSink {
                analytics: state.analytics.clone().expect("analytics service"),
                owner: config.owner_id.clone(),
            })),
            ..Default::default()
        };
        schedule_ports.approvals.clone_from(&state.approvals);
        if let Some(models_service) = &state.models {
            let models_for_schedules = models_service.clone();
            schedule_ports.validate_model = Some(std::sync::Arc::new(move |value| {
                models_for_schedules.validate_choice_now(value)
            }));
            schedule_ports.work_pricing = Some(std::sync::Arc::new(ModelsWorkPricing(
                models_service.clone(),
            )));
            let ledger_ports = std::sync::Arc::new(LedgerSchedulePorts {
                pool: pool.clone(),
                owner_id: config.owner_id.clone(),
                models: models_service.clone(),
            });
            schedule_ports.session_costs = Some(ledger_ports.clone());
            schedule_ports.session_usage = Some(ledger_ports.clone());
            schedule_ports.recent_usage = Some(ledger_ports);
        }
        // Slice 6 schedule watch port (research G8): the
        // integrations service itself implements `WatchPort`
        // (`watchable` / `watch_state` with forced inline polls
        // and the SHA-256 unchanged marker).
        if let Some(integrations_service) = &state.integrations {
            let watch_port: std::sync::Arc<dyn nod_server::schedules::WatchPort> =
                integrations_service.clone();
            schedule_ports.watch = Some(watch_port);
        }
        let schedules_service = std::sync::Arc::new(nod_server::schedules::Schedules::with_ports(
            pool.clone(),
            config.owner_id.clone(),
            runtime,
            state.events.clone(),
            schedule_ports,
        ));
        state.schedules = Some(schedules_service.clone());
        nod_server::schedules::spawn_awake_ticker();
        schedules_service
            .initialize()
            .await
            .context("initialize schedules")?;
        // Bot retirement startup sweep: bots archived by an
        // earlier DELETE whose retirement was interrupted
        // (crash/kill between archive and stamp) finish here.
        if let Err(error) = nod_server::bots::sweep_pending_retirements(&state).await {
            tracing::warn!(%error, "bot retirement startup sweep failed");
        }
        // Phase 5 slice 2 closeout: fill the personal executor's
        // late slots now that tasks/schedules/memory exist (the
        // executor itself was wired at `build_approvals` above;
        // the worker has not spawned yet, so no replay can race
        // an unset slot).
        if let Some(personal_executor) = &personal_executor {
            personal_executor.set_schedules(schedules_service.clone());
            personal_executor.set_tasks(tasks_service.clone());
            if let Some(memory_service) = &state.memory {
                personal_executor.set_memory(memory_service.clone());
            }
        }
        let agent_factory = nod_server::thread::production_agent_factory(
            state.models.clone(),
            Some((pool.clone(), config.owner_id.clone())),
        );
        // Phase 5 slice 2 closeout: the memory-learning service
        // is shared between the `memory_learn` tool arm and the
        // hourly memory-maintenance job below (one `Arc`, hoisted
        // per the closeout plan instead of a second instance).
        let memory_learning_service = state.memory.as_ref().map(|memory_service| {
            std::sync::Arc::new(nod_server::memory_learning::MemoryLearning::new(
                pool.clone(),
                config.owner_id.clone(),
                memory_service.clone(),
                build_memory_curator(&state, pool.clone(), config.owner_id.clone()),
            ))
        });
        // History search behind the `history_search` memory arm
        // (upstream `createHistorySearch({pool, ownerId})` defaults:
        // `standing=false`, `includeTurns=true`).
        let history_search_service = std::sync::Arc::new(nod_server::history::HistorySearch::new(
            pool.clone(),
            config.owner_id.clone(),
            false,
            true,
        ));
        // Documentation corpus behind `nod` `docs_search` /
        // `docs_read` (upstream `createDocumentation` over the
        // user-docs tree). No corpus is vendored in this repo, so
        // the root is operator-configured via `NOD_DOCS_ROOT`
        // (the `NOD_WEB_ROOT` pattern); unset or unloadable keeps
        // both actions fail-closed unavailable instead of serving
        // an empty or wrong-corpus index.
        let documentation_service = match std::env::var("NOD_DOCS_ROOT") {
            Ok(root) if !root.trim().is_empty() => {
                match nod_server::thread::Documentation::load(std::path::Path::new(&root)) {
                    Ok(documentation) => Some(std::sync::Arc::new(documentation)),
                    Err(error) => {
                        tracing::error!(
                            event = "documentation_load_failed",
                            error = %error,
                            "documentation corpus failed to load; docs_search/docs_read stay unavailable"
                        );
                        None
                    }
                }
            }
            _ => {
                tracing::warn!(
                    event = "documentation_not_configured",
                    "no documentation corpus configured (NOD_DOCS_ROOT unset); docs_search/docs_read fail closed"
                );
                None
            }
        };
        // Phase 4 Slice 4 tool registry: apps/MCP dispatch through
        // the approvals producer onto the integrations execute
        // surface, discovered catalogs expanded over the shared
        // `DiscoveredTransport`, web fetch over `public_web`. A
        // catalog build failure logs and leaves tools unwired
        // (fail-closed unavailable results) instead of blocking
        // startup; the text loop keeps serving.
        // Phase 5 slice 2 closeout: production composition now
        // passes every runtime-owned service (tasks, integrations,
        // memory learning, history search, schedules, models) and
        // the delegate agent factory, so no bound tool definition
        // resolves fail-closed for an unwired slot.
        let built_tools = match nod_server::thread::build_tool_registry_with_services(
            pool,
            &config.owner_id,
            state.approvals.clone(),
            Some(build_trust(&state, pool.clone(), config.owner_id.clone())),
            discovered_transport_for_tools.clone(),
            state.memory.clone(),
            state.learned_skills.clone(),
            tool_browser_engine,
            tool_workspace_engine,
            config.data_root.join("workspaces"),
            state.payments.clone(),
            nod_server::thread::RuntimeToolServices {
                tasks: Some(tasks_service.clone()),
                integrations: state.integrations.clone(),
                memory_learning: memory_learning_service.clone(),
                history_search: Some(history_search_service),
                schedules: Some(schedules_service.clone()),
                models: state.models.clone(),
                agent_factory: Some(agent_factory.clone()),
                documentation: documentation_service,
                feedback: state.feedback.clone(),
                speech: state.speech.clone(),
                // Google Flights provider + production
                // observation reader (Gap §1/§2, Gap-4 rows 1/15):
                // wiring both binds the `flights` def and serves
                // `read_source` over work:tasks plus recorded
                // `connections:*` reads (read_activity passthrough
                // below) with mail-check masking in sanitize.
                flights: Some(std::sync::Arc::new(nod_server::thread::GoogleFlightsPort(
                    nod_providers::google_flights::GoogleFlights::new(),
                ))),
                observation_reader: Some(std::sync::Arc::new(
                    nod_server::thread::ProductionObservationReader::new(
                        pool.clone(),
                        config.owner_id.clone(),
                    )
                    // Gap-4 rows 1/15: recorded-read passthrough
                    // over the same integrations handle + the
                    // decisions-backed mail-check classifier.
                    .with_integrations(state.integrations.clone())
                    .with_mail_check(build_mail_check(
                        &state,
                        pool.clone(),
                        config.owner_id.clone(),
                    )),
                )),
            },
        )
        .await
        {
            Ok(built) => Some(built),
            Err(error) => {
                tracing::error!(
                    event = "tool_registry_build_failed",
                    error = %error,
                    "tool registry build failed; model tools stay unavailable"
                );
                None
            }
        };
        // Phase 4 Slice 5 session runtime: model summarizer plus
        // the primary selection's context window over the same
        // Models handle. Session logs persist as `private_objects`
        // blobs (one per session_id) — no filesystem session dir
        // under data_root, per the Slice 5 store decision.
        let session_runtime = nod_server::thread::production_session_runtime(state.models.clone());
        let worker_shutdown = shutdown.clone();
        tokio::spawn(nod_server::thread::run_worker_with_sessions(
            pool.clone(),
            config.owner_id.clone(),
            state.events.clone(),
            state.wake.clone(),
            worker_shutdown,
            registry.clone(),
            agent_factory,
            state.approvals.clone(),
            built_tools,
            session_runtime,
        ));
        let sweep_shutdown = shutdown.clone();
        tokio::spawn(nod_server::thread::run_sweep_loop(
            pool.clone(),
            config.owner_id.clone(),
            config.desktop,
            state.events.clone(),
            state.wake.clone(),
            sweep_shutdown,
            registry,
        ));
        // Tasks/schedules construction is hoisted above the
        // tool-registry build (Phase 5 slice 2 closeout); the
        // `tasks_service` / `schedules_service` handles remain in
        // scope for the job workers below.
        // Schedule ideas + task classification services (curator and
        // analytics consent ports land with Phases 3-4; both fail
        // closed until then).
        if let Some(memory_service) = &state.memory {
            state.schedule_ideas = Some(std::sync::Arc::new(
                nod_server::schedule_ideas::ScheduleIdeas::new(
                    pool.clone(),
                    config.owner_id.clone(),
                    nod_server::schedule_ideas::ScheduleIdeasPorts {
                        curator: build_memory_curator(
                            &state,
                            pool.clone(),
                            config.owner_id.clone(),
                        ),
                        memory_state: std::sync::Arc::new(IdeasMemoryStateImpl(
                            memory_service.clone(),
                        )),
                        limit_reached: std::sync::Arc::new(PreparationLimitImpl(
                            pool.clone(),
                            config.owner_id.clone(),
                        )),
                        apps: std::sync::Arc::new(IntegrationsAppsPort(
                            state
                                .integrations
                                .clone()
                                .expect("integrations service built above"),
                        )),
                    },
                ),
            ));
        }
        state.task_classification = Some(std::sync::Arc::new(
            nod_server::task_classification::TaskClassification::new(
                pool.clone(),
                config.owner_id.clone(),
                nod_server::task_classification::TaskClassificationPorts {
                    curator: Some(build_memory_curator(
                        &state,
                        pool.clone(),
                        config.owner_id.clone(),
                    )),
                    analytics: std::sync::Arc::new(nod_server::analytics::AnalyticsSink {
                        analytics: state.analytics.clone().expect("analytics service"),
                        owner: config.owner_id.clone(),
                    }),
                    consent: std::sync::Arc::new(nod_server::analytics::AnalyticsSink {
                        analytics: state.analytics.clone().expect("analytics service"),
                        owner: config.owner_id.clone(),
                    }),
                    redact: build_env_redactor(),
                },
            ),
        ));
        // Job queues: schedules dispatch, hourly memory maintenance,
        // and the triage heartbeat (Slice 6 handler below runs the
        // sweep phases; jobs complete instead of deferring).
        {
            let mut conn = pool.acquire().await.context("acquire job connection")?;
            nod_server::jobs::create_queue(
                &mut conn,
                "memory-maintenance",
                nod_server::jobs::QueueDefaults {
                    retry_limit: 0,
                    ..Default::default()
                },
            )
            .await
            .context("create memory-maintenance queue")?;
            nod_server::jobs::create_queue(
                &mut conn,
                "heartbeat",
                nod_server::jobs::QueueDefaults {
                    retry_limit: 0,
                    ..Default::default()
                },
            )
            .await
            .context("create heartbeat queue")?;
        }
        nod_server::jobs::schedule(
            pool.clone(),
            "memory-maintenance",
            "7 * * * *",
            serde_json::json!({}),
            &nod_server::jobs::ScheduleOptions {
                time_zone: "UTC".to_string(),
                ..Default::default()
            },
        )
        .await
        .context("schedule memory maintenance")?;
        let heartbeat_minute = heartbeat_minute_for(&config.owner_id);
        nod_server::jobs::schedule(
            pool.clone(),
            "heartbeat",
            &format!("{heartbeat_minute}-59/5 * * * *"),
            serde_json::json!({}),
            &nod_server::jobs::ScheduleOptions {
                time_zone: "UTC".to_string(),
                ..Default::default()
            },
        )
        .await
        .context("schedule heartbeat")?;
        // Phase 5 slice 2 closeout: reuse the hoisted
        // memory-learning `Arc` (shared with the `memory_learn`
        // tool arm) instead of constructing a second instance.
        if let Some(learning) = &memory_learning_service {
            let handler: std::sync::Arc<dyn nod_server::jobs::JobHandler> =
                std::sync::Arc::new(MemoryLearningJobHandler {
                    learning: learning.clone(),
                    pool: pool.clone(),
                    owner_id: config.owner_id.clone(),
                });
            tokio::spawn(nod_server::jobs::run_worker(
                pool.clone(),
                "memory-maintenance".to_string(),
                None,
                handler,
                shutdown.clone(),
            ));
        }
        // Slice 6 triage heartbeat (research G1/G2): the handler
        // owns phase order and the never-defer contract; this
        // composition root supplies the phases. Sweep resumes due
        // tasks (the turn lease sweep already runs on its own
        // 300 s loop above, so it is not duplicated here); due
        // settles proactivity with an empty catalog (signal-dirty
        // stored sources still come due). Both phases check
        // shutdown before claiming work.
        let sweep_tasks = tasks_service.clone();
        let sweep_shutdown = shutdown.clone();
        let sweep_pool = pool.clone();
        let sweep_owner = config.owner_id.clone();
        let sweep_phase: nod_server::thread::HeartbeatPhase = std::sync::Arc::new(move || {
            let tasks = sweep_tasks.clone();
            let phase_shutdown = sweep_shutdown.clone();
            let phase_pool = sweep_pool.clone();
            let phase_owner = sweep_owner.clone();
            Box::pin(async move {
                if phase_shutdown.load(std::sync::atomic::Ordering::SeqCst) {
                    return;
                }
                // Scheduled artifact sweep (every 5 minutes with the
                // heartbeat): remove expired/deleting unreferenced
                // uploads. A sweep failure is logged and must never
                // abort the task wake below.
                match nod_server::artifacts::sweep_eligible(&phase_pool, &phase_owner).await {
                    Ok(0) => {}
                    Ok(deleted) => {
                        tracing::debug!(
                            event = "artifacts_swept",
                            deleted,
                            "swept expired artifacts"
                        );
                    }
                    Err(error) => {
                        tracing::warn!(event = "artifact_sweep_failed", error = %error, "scheduled artifact sweep failed");
                    }
                }
                if let Err(error) = tasks.wake_due().await {
                    tracing::error!(event = "task_wake_failed", error = %error.message, "heartbeat task wake failed");
                }
            })
        });
        let due_pool = pool.clone();
        let due_owner = config.owner_id.clone();
        let due_wake = state.wake.clone();
        let due_shutdown = shutdown.clone();
        let due_integrations = state.integrations.clone();
        let due_phase: nod_server::thread::HeartbeatPhase = std::sync::Arc::new(move || {
            let phase_pool = due_pool.clone();
            let phase_owner = due_owner.clone();
            let phase_wake = due_wake.clone();
            let phase_shutdown = due_shutdown.clone();
            let phase_integrations = due_integrations.clone();
            Box::pin(async move {
                if phase_shutdown.load(std::sync::atomic::Ordering::SeqCst) {
                    return;
                }
                // Live catalog (upstream `sourceCatalog()`):
                // work:tasks + recorded connection sources, so
                // token-diff/poll due selection and
                // `proactive_sources` rows exist for reads.
                let catalog = nod_server::thread::observation_catalog(
                    &phase_pool,
                    &phase_owner,
                    phase_integrations.as_deref(),
                )
                .await;
                // Model-available check-in gate (upstream
                // `preparationBlocked(true)`): while the
                // preparation allowance is reached, due selection
                // pauses instead of enqueueing observer work.
                if preparation_reached(&phase_pool, &phase_owner).await {
                    // Paused: retry on the next heartbeat phase.
                } else if let Err(error) = nod_server::thread::proactivity_due(
                    &phase_pool,
                    &phase_owner,
                    &catalog,
                    &phase_wake,
                )
                .await
                {
                    tracing::error!(event = "proactive_due", error = %error, "heartbeat proactivity due failed");
                }
            })
        });
        let heartbeat_handler: std::sync::Arc<dyn nod_server::jobs::JobHandler> =
            std::sync::Arc::new(nod_server::thread::TriageHeartbeatHandler::new(
                sweep_phase,
                due_phase,
            ));
        tokio::spawn(nod_server::jobs::run_worker(
            pool.clone(),
            "heartbeat".to_string(),
            None,
            heartbeat_handler,
            shutdown.clone(),
        ));
        let schedule_handler: std::sync::Arc<dyn nod_server::jobs::JobHandler> =
            schedules_service.clone();
        tokio::spawn(nod_server::jobs::run_worker(
            pool.clone(),
            nod_server::schedules::SCHEDULE_QUEUE.to_string(),
            None,
            schedule_handler,
            shutdown.clone(),
        ));
        tokio::spawn(nod_server::jobs::run_maintenance(
            pool.clone(),
            shutdown.clone(),
        ));
        // Slice 6 integrations loops (research G10): one 5 s
        // task beside the job workers (drain -> prune -> sync
        // watches -> inbox poll -> activity poll inside
        // `run_loop`, each phase admission-gated on the shared
        // shutdown flag). The handle is dropped like the other
        // worker spawns; the shutdown flag ends the task.
        if let Some(integrations_service) = &state.integrations {
            drop(
                integrations_service
                    .spawn_loop(nod_server::integrations::LoopGate::new(shutdown.clone())),
            );
        }
        // Slice 7 channel supervision: watches the applied
        // settings environment and (re)spawns the Telegram
        // long-poll loop when polling is configured, cancels it
        // on hot-swap to webhook/disabled, and ticks the outbox
        // drain. Webhook ingress rides the axum routes; both
        // paths share one drain built from the same state fields
        // the handlers use. No settings service (no pool) = no
        // supervisor, fail-closed.
        if let (Some(channel_settings), Some(drain)) = (
            state.channel_settings.clone(),
            nod_server::channels::ChannelDrain::from_state(&state),
        ) {
            tokio::spawn(nod_server::channels::run_supervisor(
                pool.clone(),
                channel_settings,
                drain,
                shutdown.clone(),
            ));
        }
    }
    // Slice 7 audio pause(): keep a handle for shutdown, after
    // `state` moves into the router.
    let speech_service = state.speech.clone();
    // Plan 03 slice 3A: keep the shared shutdown token so the
    // signal task can end SSE/handoff streams immediately.
    let shutdown_token = state.shutdown_token.clone();
    // Phase 5 slice 1 Part B mount: static serving is mounted
    // inside `router()` as its fallback service, last, over
    // `state.web_root` (from `NOD_WEB_ROOT` above) with
    // `index.html` as the SPA fallback. Route matching prefers
    // every `/api/*` handler, and `/api/*` misses answer the
    // JSON 404 inside the router — the fallback only ever
    // serves the shell to non-API paths, unauthenticated, as
    // upstream (shell first, cookie exchange at `/api/access`).
    let app = nod_server::router(state);

    let listener = tokio::net::TcpListener::bind((config.host.as_str(), config.port))
        .await
        .with_context(|| format!("bind {}:{}", config.host, config.port))?;
    let origin = format!("http://{}:{}", config.host, config.port);
    match &access_key {
        Some(key) => println!("Nod is ready at {origin}/#access={key}"),
        None => println!("Nod is ready at {origin}"),
    }
    tracing::info!(%origin, "listening");

    // Bounded graceful shutdown (Plan 03 slice 3A): when the
    // signal arrives, stop streams/loops immediately (token
    // cancel ends SSE/handoff streams, the flag stops workers,
    // speech pauses, turns cancel), then bound axum's drain at
    // 10s — well under docker-compose's 15s stop_grace_period.
    // The post-serve cleanup below repeats these idempotent
    // actions so final cleanup still runs if drain is forced.
    let graceful_token = shutdown_token.clone();
    let server = tokio::spawn(async move {
        axum::serve(listener, app)
            .with_graceful_shutdown(async move { graceful_token.cancelled().await })
            .await
    });
    let on_signal = {
        let signal_shutdown = shutdown.clone();
        let signal_token = shutdown_token.clone();
        let signal_speech = speech_service.clone();
        let signal_registry = turn_registry.clone();
        move || {
            signal_token.cancel();
            signal_shutdown.store(true, std::sync::atomic::Ordering::SeqCst);
            if let Some(speech) = &signal_speech {
                speech.pause();
            }
            if let Some(registry) = &signal_registry {
                registry.cancel_all();
            }
        }
    };
    let served = wait_for_server(
        server,
        shutdown_signal(),
        on_signal,
        std::time::Duration::from_secs(10),
    )
    .await;
    early_signal.abort();
    // Shutdown (plan §3.3, pin 12): signal every loop to stop and
    // cancel all registered turn tokens. An executor that has not
    // settled by process exit is abandoned here and failed as
    // stranded by `fail_stranded_at_startup` on the next boot —
    // the same outcome the pre-runtime loops already had.
    shutdown.store(true, std::sync::atomic::Ordering::SeqCst);
    // Slice 7 audio pause(): in-flight transcriptions cancel and
    // their routes answer 409 instead of writing after shutdown.
    if let Some(speech) = &speech_service {
        speech.pause();
    }
    if let Some(registry) = &turn_registry {
        registry.cancel_all();
    }
    if let Some(result) = served {
        result.context("serve HTTP")?;
    }
    Ok(())
}

async fn shutdown_signal() {
    let ctrl_c = async {
        tokio::signal::ctrl_c()
            .await
            .expect("install Ctrl+C handler");
    };

    #[cfg(unix)]
    let terminate = async {
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("install SIGTERM handler")
            .recv()
            .await;
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => tracing::info!("received Ctrl+C, shutting down"),
        _ = terminate => tracing::info!("received SIGTERM, shutting down"),
    }
}

/// Wait for the spawned serve task or the shutdown signal. The
/// drain timeout starts only when the signal arrives: `on_signal`
/// runs first (cancel the token/streams, stop the workers), then
/// the serve task gets at most `drain` to finish. Returns the
/// serve result, or `None` when the drain was forced.
async fn wait_for_server(
    mut server: tokio::task::JoinHandle<std::io::Result<()>>,
    signal: impl std::future::Future<Output = ()>,
    on_signal: impl FnOnce(),
    drain: std::time::Duration,
) -> Option<std::io::Result<()>> {
    tokio::pin!(signal);
    let mut signalled = false;
    let mut finished: Option<std::io::Result<()>> = None;
    tokio::select! {
        result = &mut server => {
            finished = Some(match result {
                Ok(result) => result,
                Err(error) => Err(std::io::Error::other(error.to_string())),
            });
        }
        _ = &mut signal => {
            signalled = true;
        }
    }
    if !signalled {
        return finished;
    }
    on_signal();
    // A second signal during the drain forces exit immediately
    // instead of waiting out the remaining budget (3A minor):
    // the operator has explicitly asked twice.
    tokio::select! {
        result = tokio::time::timeout(drain, &mut server) => {
            match result {
                Ok(Ok(result)) => Some(result),
                Ok(Err(error)) => Some(Err(std::io::Error::other(error.to_string()))),
                Err(_) => {
                    tracing::warn!(
                        "graceful shutdown drain exceeded {:?}; forcing exit after final cleanup",
                        drain
                    );
                    server.abort();
                    None
                }
            }
        }
        _ = shutdown_signal() => {
            tracing::warn!("second shutdown signal during drain; forcing exit");
            server.abort();
            None
        }
    }
}

/// Hourly memory maintenance job handler (upstream
/// `initializeMemoryLearning` work callback).
struct MemoryLearningJobHandler {
    learning: std::sync::Arc<nod_server::memory_learning::MemoryLearning>,
    pool: sqlx::PgPool,
    owner_id: String,
}

#[async_trait::async_trait]
impl nod_server::jobs::JobHandler for MemoryLearningJobHandler {
    async fn handle(
        &self,
        _job: &nod_server::jobs::Job,
    ) -> Result<(), nod_server::jobs::JobFailure> {
        let result = self
            .learning
            .run()
            .await
            .map_err(|error| nod_server::jobs::JobFailure::Failed(error.to_string()));
        // Hourly session-archive retention for every session of
        // this owner (newest five per session, nothing older than
        // 30 days). Housekeeping only: a pruning failure is logged
        // and retried on the next hourly run, never masking the
        // memory-learning result.
        match nod_server::objects::prune_session_archives(&self.pool, &self.owner_id, None, 5, 30)
            .await
        {
            Ok(0) => {}
            Ok(deleted) => {
                tracing::debug!(
                    event = "session_archives_pruned",
                    deleted,
                    "pruned archived session blobs"
                );
            }
            Err(error) => {
                tracing::warn!(event = "session_archive_pruning_failed", error = %error, "session archive pruning failed");
            }
        }
        result
    }
}

/// Slice 6 `WakeCheckPort` host adapter (research G3; upstream
/// composition evaluators): `file_exists` confined under
/// `workspaces/<thread>/tasks/<task>` below the data root with
/// symlink rejection, and `url_change` as an SSRF-safe GET whose
/// SHA-256 fingerprint (64 KiB cap) is the baseline; a non-2xx
/// status fingerprints as `http:<status>`. A missing stored
/// baseline only establishes it (no wake); the task engine owns
/// unchanged / changed / failure-count / 3-failure semantics.
struct HostWakeCheckPort {
    data_root: std::path::PathBuf,
    fetch: std::sync::Arc<nod_providers::discovered::SafeRemoteFetch>,
}

const WAKE_URL_MAX_BYTES: usize = 64 * 1024;
const WAKE_URL_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

fn wake_baseline_outcome(
    check: &nod_server::tasks::WakeCheck,
    current: String,
    changed_summary: String,
) -> nod_server::tasks::WakeOutcome {
    match &check.baseline {
        None => nod_server::tasks::WakeOutcome {
            changed: false,
            baseline: Some(current),
            summary: None,
        },
        Some(previous) => nod_server::tasks::WakeOutcome {
            changed: previous != &current,
            baseline: Some(current),
            summary: Some(changed_summary),
        },
    }
}

#[async_trait::async_trait]
impl nod_server::tasks::WakeCheckPort for HostWakeCheckPort {
    async fn evaluate(
        &self,
        thread_id: uuid::Uuid,
        task_id: uuid::Uuid,
        check: &nod_server::tasks::WakeCheck,
    ) -> Result<nod_server::tasks::WakeOutcome, String> {
        match check.kind.as_str() {
            "file_exists" => {
                let target = std::path::Path::new(&check.target);
                if target.is_absolute()
                    || target
                        .components()
                        .any(|part| matches!(part, std::path::Component::ParentDir))
                {
                    return Err("wake check target escapes the task workspace".to_string());
                }
                let base = self
                    .data_root
                    .join("workspaces")
                    .join(thread_id.to_string())
                    .join("tasks")
                    .join(task_id.to_string());
                let path = base.join(target);
                let current = match std::fs::symlink_metadata(&path) {
                    Ok(metadata) if metadata.file_type().is_symlink() => {
                        return Err("wake check target is a symlink".to_string());
                    }
                    Ok(metadata) => {
                        if metadata.is_file() {
                            "present"
                        } else {
                            "absent"
                        }
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => "absent",
                    Err(error) => return Err(format!("wake check target unreadable: {error}")),
                };
                let summary = if current == "present" {
                    format!("{} now exists", check.target)
                } else {
                    format!("{} no longer exists", check.target)
                };
                Ok(wake_baseline_outcome(check, current.to_string(), summary))
            }
            "url_change" => {
                let fetched = tokio::time::timeout(
                    WAKE_URL_TIMEOUT,
                    self.fetch
                        .fetch(&check.target, "GET", &[], None, None, false),
                )
                .await
                .map_err(|_| "wake check fetch timed out".to_string())??;
                let status = fetched.status;
                if !(200..300).contains(&status) {
                    let current = format!("http:{status}");
                    return Ok(wake_baseline_outcome(
                        check,
                        current,
                        format!("{} returned HTTP {status}", check.target),
                    ));
                }
                if fetched.body.len() > WAKE_URL_MAX_BYTES {
                    return Err("wake check response exceeds 64 KiB".to_string());
                }
                let digest = sha2::Sha256::digest(&fetched.body);
                let current: String = digest.iter().map(|byte| format!("{byte:02x}")).collect();
                Ok(wake_baseline_outcome(
                    check,
                    current,
                    format!("{} changed", check.target),
                ))
            }
            other => Err(format!("unsupported wake check kind: {other}")),
        }
    }
}

struct IdeasMemoryStateImpl(std::sync::Arc<nod_server::memory::MemoryService>);

#[async_trait::async_trait]
impl nod_server::schedule_ideas::IdeasMemoryState for IdeasMemoryStateImpl {
    async fn state(&self) -> (bool, bool) {
        (
            self.0.enabled().await.unwrap_or(false),
            self.0.sensitive().await.unwrap_or(false),
        )
    }
}

/// Check-in preparation gate (upstream `preparationBlocked(true)`):
/// `reached` — paused while a declined request size still does
/// not fit. Fail-closed: a read that cannot prove headroom also
/// pauses, so check-ins never spend unprovably.
async fn preparation_reached(pool: &sqlx::PgPool, owner_id: &str) -> bool {
    match nod_server::ledger::preparation_limit(pool, owner_id).await {
        Ok(value) => value
            .get("reached")
            .and_then(serde_json::Value::as_bool)
            .unwrap_or(true),
        Err(error) => {
            tracing::error!(event = "preparation_limit_failed", error = %error, "preparation limit check failed");
            true
        }
    }
}

/// Automatic preparation gate (upstream `preparationBlocked(false)`):
/// `exhausted` only — a declined-size refusal does not pause
/// smaller automatic work; each such request is still refused
/// at dispatch by the reserve. Fail-closed like
/// [`preparation_reached`].
async fn preparation_exhausted(pool: &sqlx::PgPool, owner_id: &str) -> bool {
    match nod_server::ledger::preparation_limit(pool, owner_id).await {
        Ok(value) => value
            .get("exhausted")
            .and_then(serde_json::Value::as_bool)
            .unwrap_or(true),
        Err(error) => {
            tracing::error!(event = "preparation_limit_failed", error = %error, "preparation limit check failed");
            true
        }
    }
}

struct PreparationLimitImpl(sqlx::PgPool, String);

#[async_trait::async_trait]
impl nod_server::schedule_ideas::LimitReachedPort for PreparationLimitImpl {
    async fn limit_reached(&self) -> bool {
        preparation_reached(&self.0, &self.1).await
    }
}

/// Schedule-ideas apps over the integrations service (Slice 6):
/// slugs of active, non-revoked managed connections. Failures
/// degrade to no apps (ideas then carry no app slug) instead of
/// failing the curation call.
struct IntegrationsAppsPort(std::sync::Arc<nod_server::integrations::Integrations>);

#[async_trait::async_trait]
impl nod_server::schedule_ideas::AppsPort for IntegrationsAppsPort {
    async fn apps(&self) -> Vec<String> {
        match self.0.analytics_connections().await {
            Ok(slugs) => slugs,
            Err(error) => {
                tracing::error!(event = "schedule_ideas_apps_failed", error = %error.message, "connected-app slugs unavailable");
                Vec::new()
            }
        }
    }
}

/// Schedules pricing port over the Phase 3a model service.
struct ModelsWorkPricing(std::sync::Arc<nod_server::models::Models>);

impl nod_server::schedules::WorkPricingPort for ModelsWorkPricing {
    fn work_pricing(
        &self,
        own: Option<&serde_json::Value>,
    ) -> Option<nod_server::schedules::WorkPrice> {
        let own_selection = own.and_then(nod_server::models::Selection::from_value);
        self.0.pricing_schedule_now(own_selection.as_ref())
    }

    fn model_paused(&self, model: Option<&serde_json::Value>) -> bool {
        let selection = model.and_then(nod_server::models::Selection::from_value);
        self.0.paused_schedule_now(selection.as_ref())
    }
}

/// Ledger-backed schedules cost ports; thresholds come from the
/// stored model catalogs.
struct LedgerSchedulePorts {
    pool: sqlx::PgPool,
    owner_id: String,
    models: std::sync::Arc<nod_server::models::Models>,
}

#[async_trait::async_trait]
impl nod_server::schedules::SessionCostsPort for LedgerSchedulePorts {
    async fn session_costs(
        &self,
        session_ids: &[uuid::Uuid],
    ) -> Result<std::collections::HashMap<String, Option<f64>>, String> {
        nod_server::ledger::session_costs(&self.pool, &self.owner_id, session_ids)
            .await
            .map_err(|error| error.to_string())
    }
}

#[async_trait::async_trait]
impl nod_server::schedules::SessionUsagePort for LedgerSchedulePorts {
    async fn session_usage(
        &self,
        session_ids: &[uuid::Uuid],
    ) -> Result<std::collections::HashMap<String, nod_server::schedules::WorkUsage>, String> {
        nod_server::ledger::session_usage(
            &self.pool,
            &self.owner_id,
            session_ids,
            &self.models.pricing_thresholds().await,
        )
        .await
        .map_err(|error| error.to_string())
    }
}

#[async_trait::async_trait]
impl nod_server::schedules::RecentUsagePort for LedgerSchedulePorts {
    async fn recent_turn_usage(
        &self,
        turn_id: Option<uuid::Uuid>,
        project_at_api_rates: bool,
    ) -> Result<Vec<nod_server::schedules::WorkUsage>, String> {
        nod_server::ledger::recent_turn_usage(
            &self.pool,
            &self.owner_id,
            turn_id,
            project_at_api_rates,
            &self.models.pricing_thresholds().await,
        )
        .await
        .map_err(|error| error.to_string())
    }
}

/// Production `ReviewModel` over the stored model
/// selection (the `ModelCurator` resolution pattern):
/// structured JSON review with a 10 s bound (upstream
/// trust review timeout). Unconfigured models error;
/// `Trust::answer` maps that to "no decision".
/// Which composition decision instance a
/// [`ResolvingDecisionModel`] serves (upstream `decisions` vs
/// `trustDecisions` resolve flows).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DecisionKind {
    Main,
    Trust,
}

/// Whether a composition decision instance runs inside the
/// automatic-preparation scope and so reserves against the
/// monthly preparation allowance: `Main` (the mail check and
/// the review bridge) does; `Trust` (owner-approval trust
/// checks) never does, so an exhausted allowance cannot block
/// the owner's own approval decisions.
fn decision_kind_reserves(kind: DecisionKind) -> bool {
    matches!(kind, DecisionKind::Main)
}

/// Maps a ledger reserve refusal onto the ports refusal: a
/// decline forwards the monthly allowance it did not fit
/// (`limit_usd`) as the ports `maximum_usd` — never the ledger
/// `maximum_usd`, which is the refused estimate itself. Every
/// other failure proves no headroom and records no decline, so
/// it maps to `Unavailable`. (A decline is already durable
/// inside `try_reserve_preparation` before it errors.)
fn preparation_refusal_from_ledger(
    error: nod_server::ledger::PreparationReserveError,
) -> nod_ports::agent::PreparationRefusal {
    use nod_server::ledger::PreparationReserveError;
    match error {
        PreparationReserveError::Declined { limit_usd, .. } => {
            nod_ports::agent::PreparationRefusal::Declined {
                maximum_usd: limit_usd,
            }
        }
        PreparationReserveError::InvalidEstimate => {
            nod_ports::agent::PreparationRefusal::Unavailable(
                "Automatic preparation stopped because this model has no cost estimate."
                    .to_string(),
            )
        }
        PreparationReserveError::Database(error) => {
            nod_ports::agent::PreparationRefusal::Unavailable(error.to_string())
        }
    }
}

/// Stamps the preparation scope keys the ledger reads
/// (`details->>'preparation'`, `details->>'preparationId'`)
/// onto a settled-usage details map. `None` (ungated kinds)
/// stamps nothing.
fn stamp_preparation(
    details: &mut serde_json::Map<String, serde_json::Value>,
    preparation_id: Option<uuid::Uuid>,
) {
    if let Some(id) = preparation_id {
        details.insert("preparation".to_string(), serde_json::json!(true));
        details.insert(
            "preparationId".to_string(),
            serde_json::json!(id.to_string()),
        );
    }
}

/// Ledger-backed preparation gate for one decisions check
/// scope: one `pinned_model` mints one scope id (a fresh
/// `Uuid` per check) and the decisions provider reserves
/// exactly once per check, so the reservation id and the id
/// stamped on the settled usage row agree by construction.
/// Settlement and release stay idempotent per handle.
struct LedgerDecisionReserve {
    pool: sqlx::PgPool,
    owner_id: String,
    scope_id: uuid::Uuid,
}

struct LedgerDecisionReservation {
    pool: sqlx::PgPool,
    owner_id: String,
    granted: nod_server::ledger::PreparationReservation,
    id: String,
    settled: std::sync::atomic::AtomicBool,
    released: std::sync::atomic::AtomicBool,
}

#[async_trait::async_trait]
impl nod_ports::agent::PreparationReservation for LedgerDecisionReservation {
    fn id(&self) -> &str {
        &self.id
    }

    async fn settle(&self, spent_usd: Option<f64>) {
        use std::sync::atomic::Ordering;
        if self
            .settled
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_err()
        {
            return;
        }
        let _ = nod_server::ledger::settle_preparation_reservation(
            &self.pool,
            &self.owner_id,
            &self.granted,
            spent_usd,
        )
        .await;
    }

    async fn release(&self) {
        use std::sync::atomic::Ordering;
        if self
            .released
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_err()
        {
            return;
        }
        let _ = nod_server::ledger::release_preparation_reservation(
            &self.pool,
            &self.owner_id,
            &self.granted,
        )
        .await;
    }
}

#[async_trait::async_trait]
impl nod_ports::agent::PreparationReserve for LedgerDecisionReserve {
    async fn reserve(
        &self,
        estimate_usd: f64,
    ) -> Result<
        std::sync::Arc<dyn nod_ports::agent::PreparationReservation>,
        nod_ports::agent::PreparationRefusal,
    > {
        let granted = nod_server::ledger::try_reserve_preparation(
            &self.pool,
            &self.owner_id,
            self.scope_id,
            Some(estimate_usd),
        )
        .await
        .map_err(preparation_refusal_from_ledger)?;
        Ok(std::sync::Arc::new(LedgerDecisionReservation {
            pool: self.pool.clone(),
            owner_id: self.owner_id.clone(),
            id: granted.id.to_string(),
            granted,
            settled: std::sync::atomic::AtomicBool::new(false),
            released: std::sync::atomic::AtomicBool::new(false),
        }))
    }
}

/// Composition decision model (upstream `createDecisionModel`
/// `resolve`/`configured` closures + the `ledger.decisions`
/// wrapper): resolves the connection per check (or per pinned
/// `select`), enforces the monthly spending limit before
/// dispatch, and records settled usage through
/// `ledger::record_usage` from the provider sink.
struct ResolvingDecisionModel {
    models: std::sync::Arc<nod_server::models::Models>,
    kind: DecisionKind,
    pool: sqlx::PgPool,
    owner_id: String,
    typesafe_key: Option<String>,
    catalog: std::sync::Arc<nod_providers::decisions::OpenRouterDecisionCatalog>,
    pinned: Option<nod_providers::decisions::DecisionConnection>,
}

impl ResolvingDecisionModel {
    fn new(
        models: std::sync::Arc<nod_server::models::Models>,
        kind: DecisionKind,
        pool: sqlx::PgPool,
        owner_id: String,
        typesafe_key: Option<String>,
    ) -> Self {
        Self {
            models,
            kind,
            pool,
            owner_id,
            typesafe_key,
            catalog: std::sync::Arc::new(
                nod_providers::decisions::OpenRouterDecisionCatalog::default(),
            ),
            pinned: None,
        }
    }

    fn type_safe(&self, model: Option<String>) -> nod_providers::decisions::DecisionConnection {
        nod_providers::decisions::DecisionConnection {
            provider: nod_providers::decisions::DecisionProviderKind::TypeSafe,
            key: self.typesafe_key.clone().unwrap_or_default(),
            model,
            region: None,
        }
    }

    fn configured_value(&self) -> Option<bool> {
        if self.typesafe_key.is_some() {
            return Some(true);
        }
        match self.kind {
            DecisionKind::Main => {
                let cache = self.models.snapshot();
                if cache.rows.is_empty() {
                    return Some(false);
                }
                let selected = cache.selection.as_ref().and_then(|selection| {
                    cache
                        .rows
                        .iter()
                        .find(|row| row.record.id == selection.connection_id)
                });
                // Upstream: no selected connection reads as
                // configured (the resolve then yields nothing);
                // subscription/other providers read unconfigured.
                Some(match selected {
                    None => true,
                    Some(row) => {
                        row.record.method != "subscription"
                            && (row.record.provider == "openai"
                                || row.record.provider == "openrouter")
                    }
                })
            }
            DecisionKind::Trust => Some(
                self.models.speech_has_api_key("openrouter")
                    || self.models.speech_has_api_key("openai"),
            ),
        }
    }

    async fn resolve_connection(
        &self,
    ) -> Result<Option<nod_providers::decisions::DecisionConnection>, String> {
        if let Some(existing) = &self.pinned {
            return Ok(Some(existing.clone()));
        }
        if self.typesafe_key.is_some() {
            return Ok(Some(self.type_safe(match self.kind {
                DecisionKind::Main => None,
                DecisionKind::Trust => Some("jev-1.14.0".to_string()),
            })));
        }
        match self.kind {
            DecisionKind::Main => {
                let cache = self.models.snapshot();
                if cache.rows.is_empty() {
                    return Ok(None);
                }
                let Some(selection) = cache.selection.as_ref() else {
                    return Ok(None);
                };
                let Some(row) = cache
                    .rows
                    .iter()
                    .find(|row| row.record.id == selection.connection_id)
                else {
                    return Ok(None);
                };
                if row.record.method == "subscription"
                    || (row.record.provider != "openai" && row.record.provider != "openrouter")
                {
                    return Ok(None);
                }
                let credential = row.record.credential.as_ref();
                if credential
                    .and_then(|c| c.get("type"))
                    .and_then(|t| t.as_str())
                    != Some("api_key")
                {
                    return Err("The model connection is unavailable.".to_string());
                }
                let key = credential
                    .and_then(|c| c.get("key"))
                    .and_then(|k| k.as_str())
                    .filter(|k| !k.is_empty())
                    .ok_or_else(|| "The model connection is unavailable.".to_string())?
                    .to_string();
                let region = credential
                    .and_then(|c| c.get("region"))
                    .and_then(|r| r.as_str())
                    .map(str::to_string);
                Ok(Some(nod_providers::decisions::DecisionConnection {
                    provider: if row.record.provider == "openai" {
                        nod_providers::decisions::DecisionProviderKind::OpenAi
                    } else {
                        nod_providers::decisions::DecisionProviderKind::OpenRouter
                    },
                    key,
                    model: None,
                    region,
                }))
            }
            DecisionKind::Trust => {
                let mut router_key: Option<String> = None;
                let mut available: Option<std::sync::Arc<std::collections::HashSet<String>>> = None;
                if self.models.speech_has_api_key("openrouter") {
                    let key = self
                        .models
                        .speech_api_key("openrouter")
                        .ok_or_else(|| "The trust model connection is unavailable.".to_string())?;
                    let http = nod_providers::decisions::decision_http_client();
                    let models = self.catalog.models(&http, &key).await?;
                    for model in ["typesafe/jev-1.14", "perplexity/pplx-decider-v1.2"] {
                        if models.contains(model) {
                            return Ok(Some(nod_providers::decisions::DecisionConnection {
                                provider:
                                    nod_providers::decisions::DecisionProviderKind::OpenRouter,
                                key,
                                model: Some(model.to_string()),
                                region: None,
                            }));
                        }
                    }
                    router_key = Some(key);
                    available = Some(models);
                }
                if self.models.speech_has_api_key("openai") {
                    let (key, region) = self
                        .models
                        .speech_openai_connection()
                        .ok_or_else(|| "The trust model connection is unavailable.".to_string())?;
                    return Ok(Some(nod_providers::decisions::DecisionConnection {
                        provider: nod_providers::decisions::DecisionProviderKind::OpenAi,
                        key,
                        model: None,
                        region,
                    }));
                }
                if let (Some(key), Some(models)) = (&router_key, &available)
                    && models.contains("openai/gpt-6-luna-decisions")
                {
                    return Ok(Some(nod_providers::decisions::DecisionConnection {
                        provider: nod_providers::decisions::DecisionProviderKind::OpenRouter,
                        key: key.clone(),
                        model: Some("openai/gpt-6-luna-decisions".to_string()),
                        region: None,
                    }));
                }
                Ok(None)
            }
        }
    }

    fn usage_sink(
        &self,
        preparation_id: Option<uuid::Uuid>,
    ) -> std::sync::Arc<dyn Fn(nod_providers::decisions::DecisionUsageReport) + Send + Sync> {
        let pool = self.pool.clone();
        let owner_id = self.owner_id.clone();
        std::sync::Arc::new(move |report| {
            let mut details = serde_json::Map::new();
            let mut put = |key: &str, value: serde_json::Value| {
                details.insert(key.to_string(), value);
            };
            put("provider", serde_json::json!(report.provider));
            put("model", serde_json::json!(report.model));
            put("category", serde_json::json!(report.category));
            put("operation", serde_json::json!(report.operation));
            put("status", serde_json::json!(report.status));
            put("durationMs", serde_json::json!(report.duration_ms));
            if let Some(tokens) = report.input_tokens {
                put("inputTokens", serde_json::json!(tokens));
            }
            if let Some(tokens) = report.cache_read_tokens {
                put("cacheReadTokens", serde_json::json!(tokens));
            }
            if let Some(tokens) = report.cache_write_tokens {
                put("cacheWriteTokens", serde_json::json!(tokens));
            }
            if let Some(tokens) = report.output_tokens {
                put("outputTokens", serde_json::json!(tokens));
            }
            put("pricing", serde_json::json!(report.pricing));
            // Preparation stamping: settled spend carries this
            // check's reservation id so the ledger can net held
            // amounts against tagged usage. The report carries
            // the reservation handle id when gated; the captured
            // scope id is the fallback (they agree by
            // construction: one reserve per Main check). Both
            // keys are the ones the ledger SQL reads
            // (`preparation=true` rows, `preparationId` scope).
            // The provider settles and releases before
            // reporting, so the release's conditional delete
            // no-ops here and the retained row is netted by
            // `preparation_limit` instead. Ungated decisions
            // (owner trust checks) stamp nothing.
            match &report.preparation_id {
                Some(stamped_id) => {
                    put("preparation", serde_json::json!(true));
                    put("preparationId", serde_json::json!(stamped_id));
                }
                None => stamp_preparation(&mut details, preparation_id),
            }
            let usage = nod_server::ledger::UsageEvent {
                id: report.id.clone(),
                turn_id: None,
                cost_usd: report.cost_usd,
                run_id: None,
                parent_run_id: None,
                session_id: None,
                browser_id: None,
                details: serde_json::Value::Object(details),
            };
            let pool = pool.clone();
            let owner_id = owner_id.clone();
            tokio::spawn(async move {
                let _ = nod_server::ledger::record_usage(&pool, &owner_id, &usage).await;
            });
        })
    }

    fn pinned_model(
        &self,
        connection: nod_providers::decisions::DecisionConnection,
    ) -> nod_providers::decisions::HttpDecisionModel {
        // Preparation gate by kind (the only production
        // `HttpDecisionModel` construction, so both `check`
        // and the `select` clone funnel through here): `Main`
        // reserves per check under a fresh scope id and its
        // usage sink stamps that id; `Trust` never reserves.
        // The usage report carries the reservation handle id
        // when gated; the sink stamps it, falling back to the
        // captured scope id, which equals the reservation id
        // by construction (exactly one reserve per check).
        let (preparation_id, reserve) = if decision_kind_reserves(self.kind) {
            let scope_id = uuid::Uuid::new_v4();
            (
                Some(scope_id),
                Some(std::sync::Arc::new(LedgerDecisionReserve {
                    pool: self.pool.clone(),
                    owner_id: self.owner_id.clone(),
                    scope_id,
                })
                    as std::sync::Arc<dyn nod_ports::agent::PreparationReserve>),
            )
        } else {
            (None, None)
        };
        let model = nod_providers::decisions::HttpDecisionModel::new(connection)
            .with_catalog(self.catalog.clone())
            .with_usage_sink(self.usage_sink(preparation_id));
        match reserve {
            Some(reserve) => model.with_preparation_reserve(reserve),
            None => model,
        }
    }
}

#[async_trait::async_trait]
impl nod_ports::DecisionModel for ResolvingDecisionModel {
    fn configured(&self) -> Option<bool> {
        self.configured_value()
    }

    fn has_select(&self) -> bool {
        true
    }

    async fn select(&self) -> Option<std::sync::Arc<dyn nod_ports::DecisionModel>> {
        if self.configured_value() == Some(false) {
            return None;
        }
        let connection = self.resolve_connection().await.ok().flatten()?;
        if self.configured_value() == Some(false) {
            return None;
        }
        Some(std::sync::Arc::new(Self {
            pinned: Some(connection),
            ..Self {
                models: self.models.clone(),
                kind: self.kind,
                pool: self.pool.clone(),
                owner_id: self.owner_id.clone(),
                typesafe_key: self.typesafe_key.clone(),
                catalog: self.catalog.clone(),
                pinned: None,
            }
        }))
    }

    async fn check(
        &self,
        request: nod_ports::DecisionRequest,
        for_model: Option<nod_ports::ForModel>,
    ) -> Result<serde_json::Value, String> {
        if self.configured_value() == Some(false) {
            return Ok(serde_json::Value::Null);
        }
        // Ledger wrapper (upstream `ledger.decisions`): the
        // spending-limit check runs before dispatch; usage
        // settlement rides the provider sink above.
        let limits = nod_server::ledger::limits_view(&self.pool, &self.owner_id)
            .await
            .map_err(|error| error.to_string())?;
        if let Some(monthly) = limits
            .get("limit")
            .and_then(|limit| limit.get("monthlyUsd"))
            && let Some(monthly_usd) = monthly.as_f64()
        {
            let spent = nod_server::ledger::spent_this_month(&self.pool, &self.owner_id)
                .await
                .map_err(|error| error.to_string())?;
            if spent >= monthly_usd {
                return Err(nod_server::ledger::SPENDING_LIMIT_REACHED.to_string());
            }
        }
        let Some(connection) = self.resolve_connection().await? else {
            return Ok(serde_json::Value::Null);
        };
        if self.configured_value() == Some(false) {
            return Ok(serde_json::Value::Null);
        }
        self.pinned_model(connection)
            .check(request, for_model)
            .await
    }
}

struct ModelsReviewModel {
    models: std::sync::Arc<nod_server::models::Models>,
    /// Main decision model behind the question bridge
    /// (upstream composition `ModelReview`): a question check
    /// tries decisions first, then the LLM path below.
    decisions: Option<std::sync::Arc<dyn nod_ports::DecisionModel>>,
}

fn parse_review_json(text: &str) -> Option<serde_json::Value> {
    fn balanced(body: &str) -> Option<serde_json::Value> {
        let start = body.find('{')?;
        let end = body.rfind('}')?;
        if end < start {
            return None;
        }
        serde_json::from_str(&body[start..=end]).ok()
    }
    if let Some(parsed) = balanced(text) {
        return Some(parsed);
    }
    let fenced = text
        .split("```")
        .nth(1)
        .map(|chunk| chunk.strip_prefix("json").unwrap_or(chunk))
        .unwrap_or("");
    balanced(fenced)
}

#[async_trait::async_trait]
impl nod_ports::ReviewModel for ModelsReviewModel {
    async fn review(
        &self,
        instructions: &str,
        input: &serde_json::Value,
        question: Option<&nod_ports::DecisionQuestion>,
        response_schema: Option<&serde_json::Value>,
    ) -> Result<serde_json::Value, String> {
        // Question bridge (upstream composition `ModelReview`):
        // a structured question tries the main decision model
        // first; an unconfigured/absent answer (null) falls
        // through to the LLM path below, errors propagate.
        if let (Some(question), Some(decisions)) = (question, &self.decisions) {
            let request = nod_ports::DecisionRequest {
                instructions: instructions.to_string(),
                input: input.clone(),
                question: question.clone(),
                additional_questions: Vec::new(),
                include_model: false,
            };
            match decisions.check(request, None).await {
                Ok(value) if !value.is_null() => return Ok(value),
                Ok(_) => {}
                Err(message) => return Err(message),
            }
        }
        let cache = self.models.snapshot();
        let selection = cache
            .selection
            .clone()
            .or_else(|| self.models.light_selection_now())
            .ok_or_else(|| "The review model is not configured.".to_string())?;
        let row = cache
            .rows
            .iter()
            .find(|row| row.record.id == selection.connection_id)
            .ok_or_else(|| "The review model is not configured.".to_string())?;
        if row.record.status != "connected" {
            return Err("The review model is not configured.".to_string());
        }
        let definition = row
            .record
            .models
            .iter()
            .find(|model| model.id() == selection.model_id)
            .ok_or_else(|| "The review model is not configured.".to_string())?;
        let credential = row
            .record
            .credential
            .clone()
            .ok_or_else(|| "The review model is not configured.".to_string())?;
        let api_key = credential
            .get("key")
            .and_then(serde_json::Value::as_str)
            .filter(|key| !key.is_empty())
            .or_else(|| credential.get("access").and_then(serde_json::Value::as_str))
            .unwrap_or("")
            .to_string();
        // Keyless local endpoints (type "endpoint") need no key.
        if api_key.is_empty()
            && credential.get("type").and_then(serde_json::Value::as_str) != Some("endpoint")
        {
            return Err("The review model is not configured.".to_string());
        }
        let spec = &definition.spec;
        let api = spec
            .get("api")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("openai-completions")
            .to_string();
        let base_url = spec
            .get("baseUrl")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("")
            .to_string();
        if base_url.is_empty() {
            return Err("The review model is not configured.".to_string());
        }
        let workspace_id = credential
            .get("workspaceId")
            .and_then(serde_json::Value::as_str)
            .map(str::to_string);
        let client = nod_providers::llm::ChatClient::new(&api, &base_url, &api_key, workspace_id)
            .with_provider(row.record.provider.clone());
        let mut prompt = format!("Input:\n{input}");
        if let Some(question) = question {
            let choices: Vec<String> = question
                .choices
                .iter()
                .map(|choice| {
                    format!(
                        "{} ({})",
                        serde_json::to_string(&choice.value).unwrap_or_else(|_| "null".to_string()),
                        choice.description
                    )
                })
                .collect();
            prompt.push_str(&format!(
                "\n\nQuestion \"{}\": choose exactly one of: {}.\nAnswer with JSON only, exactly: {{\"{}\": <choice>, \"probability\": <number from 0 to 1>}}",
                question.name,
                choices.join("; "),
                question.name
            ));
            if let Some(extra) = &question.instructions
                && !extra.is_empty()
            {
                prompt.push_str(&format!("\n{extra}"));
            }
        }
        let request = nod_providers::llm::CompletionRequest {
            system: instructions.to_string(),
            prompt,
            model: definition.id().to_string(),
            schema: response_schema.cloned(),
            images: Vec::new(),
            effort: Some(nod_server::thread::effort_config_for(
                &selection.effort,
                spec,
            )),
            max_tokens: None,
        };
        let response = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            client.complete(&request),
        )
        .await
        .map_err(|_| "The review model timed out.".to_string())?
        .map_err(|error| error.to_string())?;
        parse_review_json(&response.text)
            .ok_or_else(|| "The review model returned no JSON.".to_string())
    }
}

/// Plain-chat approval interpreter over `Trust::answer`
/// (upstream `interpret` slot): reply text only; review
/// failures mean "no decision", matching upstream's
/// swallow-unless-aborted rule (Rust has no signal here).
struct TrustAnswerInterpreter {
    trust: std::sync::Arc<nod_server::trust::Trust>,
}

#[async_trait::async_trait]
impl nod_server::approvals::AnswerInterpreter for TrustAnswerInterpreter {
    async fn interpret(&self, reply: &str) -> Option<bool> {
        self.trust.answer(reply).await.ok().flatten()
    }
}

/// Repeat-action classifier over
/// `Trust::classify_repeated_action` (upstream
/// `classifyRepeat` slot): 'new' | 'same' | 'uncertain'.
struct TrustRepeatClassifier {
    trust: std::sync::Arc<nod_server::trust::Trust>,
}

#[async_trait::async_trait]
impl nod_server::approvals::RepeatClassifier for TrustRepeatClassifier {
    async fn classify(
        &self,
        input: &nod_server::approvals::RepeatInput,
    ) -> Result<&'static str, (String, Option<u16>)> {
        let value = serde_json::json!({
            "action": input.action,
            "args": input.args,
            "reply": input.reply,
            "question": input.question,
        });
        match self.trust.classify_repeated_action(&value).await {
            Ok(decision) if decision == "new" => Ok("new"),
            Ok(decision) if decision == "same" => Ok("same"),
            Ok(_) => Ok("uncertain"),
            Err(error) => Err((error, None)),
        }
    }
}

/// Deterministic confirmation presenter (upstream
/// `communication.describe` fallback + templates): Gmail
/// permanent deletes render their identifying fields with
/// no model call, `CONNECTED_HTTP` renders only the
/// verified request, and everything else uses the upstream
/// fallback wording with the display-safe content preview.
/// Production presenter is deterministic by design (upstream
/// fallback templates); a model-drafted wording variant is
/// not wired, so no question is invented by a model call.
struct DeterministicPresenter;

fn presentation_markdown_value(value: &str) -> String {
    let mut longest = 0usize;
    let mut run = 0usize;
    for ch in value.chars() {
        if ch == '`' {
            run += 1;
            longest = longest.max(run);
        } else {
            run = 0;
        }
    }
    let fence = "`".repeat(longest + 1);
    format!("{fence} {value} {fence}")
}

fn presentation_short_field(value: &str, incomplete: &mut bool) -> String {
    let safe: String = value
        .chars()
        .map(|ch| {
            if ch.is_control() {
                format!("\\u{{{:x}}}", ch as u32)
            } else {
                ch.to_string()
            }
        })
        .collect();
    if safe != value {
        *incomplete = true;
    }
    let text: String = safe.split_whitespace().collect::<Vec<_>>().join(" ");
    if text.chars().count() > 120 {
        *incomplete = true;
        format!("{} [truncated]", text.chars().take(108).collect::<String>())
    } else {
        text
    }
}

fn gmail_delete_presentation(
    description: &nod_server::approvals::ApprovalDescription,
) -> Result<nod_server::approvals::Presentation, String> {
    let details = description
        .details
        .clone()
        .unwrap_or(serde_json::Value::Null);
    let target = details.get("target").filter(|value| value.is_object());
    let mut incomplete = false;
    let mut fields: Vec<String> = Vec::new();
    for field in ["subject", "from", "to", "cc", "bcc"] {
        let raw = target
            .and_then(|target| target.get(field))
            .and_then(serde_json::Value::as_str)
            .unwrap_or_default();
        let value = presentation_short_field(raw, &mut incomplete);
        if !value.is_empty() {
            fields.push(format!("{field} {}", presentation_markdown_value(&value)));
        }
    }
    if fields.is_empty() {
        return Err("Nod could not identify the Gmail deletion target.".to_string());
    }
    let account_raw = details
        .get("account")
        .and_then(|account| account.get("identity"))
        .and_then(serde_json::Value::as_str)
        .or_else(|| {
            details
                .get("account")
                .and_then(|account| account.get("name"))
                .and_then(serde_json::Value::as_str)
        })
        .or_else(|| details.get("account").and_then(serde_json::Value::as_str))
        .unwrap_or_default();
    let account = presentation_short_field(account_raw, &mut incomplete);
    if !account.is_empty() {
        fields.push(format!("account {}", presentation_markdown_value(&account)));
    }
    if let Some(work) = &description.work {
        let title = presentation_short_field(&work.title, &mut incomplete);
        if !title.is_empty() {
            fields.push(format!(
                "{} {}",
                work.kind,
                presentation_markdown_value(&title)
            ));
        }
    }
    let kind = if description.action == "GMAIL_DELETE_DRAFT" {
        "unsent Gmail draft"
    } else {
        "Gmail message"
    };
    let suffix = if incomplete {
        " Some details are hidden, so this description is incomplete."
    } else {
        ""
    };
    Ok(nod_server::approvals::Presentation {
        question: format!(
            "Can I permanently delete the {kind} ({})?{suffix}",
            fields.join("; ")
        ),
        card_question: None,
        action_label: Some(nod_server::approvals::approval_title(&description.action).title),
        decline: None,
    })
}

#[async_trait::async_trait]
impl nod_server::approvals::ConfirmationPresenter for DeterministicPresenter {
    async fn present(
        &self,
        description: &nod_server::approvals::ApprovalDescription,
    ) -> Result<nod_server::approvals::Presentation, String> {
        use nod_server::approvals::{approval_title, render_approval_question};
        if description.action == "CONNECTED_HTTP" {
            use nod_ports::ChannelProvider;
            use nod_providers::format::{telegram_text, whatsapp_text};
            use nod_providers::telegram::TELEGRAM_TEXT_LIMIT;
            use nod_providers::whatsapp::WHATSAPP_TEXT_LIMIT;
            use nod_server::channel_transports::contains_private_link;

            let details = description
                .details
                .as_ref()
                .ok_or("The HTTP confirmation has no verified request details.")?;
            if details
                .get("requestComplete")
                .and_then(serde_json::Value::as_bool)
                != Some(true)
            {
                return Err("Nod cannot show the complete HTTP request with secrets redacted. The request was not sent.".to_string());
            }
            let request = details
                .get("request")
                .filter(|value| value.is_object())
                .ok_or("The HTTP confirmation has no verified request details.")?;
            let method = request
                .get("method")
                .and_then(serde_json::Value::as_str)
                .filter(|method| matches!(*method, "GET" | "POST" | "PUT" | "PATCH" | "DELETE"))
                .ok_or("The verified HTTP request has no supported method.")?;
            let url = request
                .get("url")
                .and_then(serde_json::Value::as_str)
                .filter(|url| !url.is_empty())
                .ok_or("The verified HTTP request has no URL.")?;
            let account = request
                .get("account")
                .and_then(serde_json::Value::as_str)
                .filter(|account| !account.trim().is_empty())
                .ok_or("The verified HTTP request has no connected account.")?;
            let target = presentation_markdown_value(url);
            let account_literal =
                serde_json::to_string(account).map_err(|error| error.to_string())?;
            let account = presentation_markdown_value(&account_literal);
            let mut question = format!("Can Nod call {method} {target} using {account}?");
            if method != "GET"
                && let Some(body) = request.get("body")
            {
                let rendered = serde_json::to_string(body).map_err(|error| error.to_string())?;
                question.push_str(&format!(
                    "\nBody: {}",
                    presentation_markdown_value(&rendered)
                ));
            }
            let provider = description.channel.as_deref().and_then(|channel| {
                let provider = channel
                    .split_once(':')
                    .map_or(channel, |(provider, _)| provider);
                ChannelProvider::parse(provider)
            });
            let chat_message = match provider {
                Some(ChannelProvider::Telegram) => {
                    Some((TELEGRAM_TEXT_LIMIT, telegram_text(&question)))
                }
                Some(ChannelProvider::Whatsapp) => {
                    Some((WHATSAPP_TEXT_LIMIT, whatsapp_text(&question)))
                }
                None => None,
            };
            if let Some((limit, formatted)) = chat_message {
                // Refuse before saving a question the transport cannot deliver whole.
                // `contains_private_link` only matches markers at a delimiter, so
                // also check the request URL's path on its own: an absolute URL's
                // first segment (for example `/approvals/...`) is preceded by the
                // host inside the formatted question and would slip through.
                let url_path = url
                    .split("://")
                    .nth(1)
                    .and_then(|rest| rest.find('/').map(|index| &rest[index..]))
                    .unwrap_or(url);
                if contains_private_link(&question)
                    || contains_private_link(&format!(" {url_path}"))
                {
                    return Err("The HTTP request contains a link that cannot be shown on this channel. Open the Nod desktop app to approve it there. The request was not sent.".to_string());
                }
                if formatted.encode_utf16().count() > limit {
                    return Err("The HTTP request is too long to show in one confirmation message. Open the Nod desktop app to approve it there. The request was not sent.".to_string());
                }
            }
            return Ok(nod_server::approvals::Presentation {
                question,
                card_question: None,
                action_label: Some(approval_title(&description.action).title),
                decline: None,
            });
        }
        if matches!(
            description.action.as_str(),
            "GMAIL_DELETE_DRAFT" | "GMAIL_DELETE_MESSAGE"
        ) {
            return gmail_delete_presentation(description);
        }
        let title = approval_title(&description.action).title;
        let question =
            render_approval_question(format!("Can Nod go ahead: {title}?"), description)?;
        Ok(nod_server::approvals::Presentation {
            question,
            card_question: None,
            action_label: Some(title),
            decline: None,
        })
    }
}

/// Upstream triage heartbeat minute: sha256(ownerId)[0] % 5.
fn heartbeat_minute_for(owner_id: &str) -> u8 {
    use sha2::Digest;
    let digest = sha2::Sha256::digest(owner_id.as_bytes());
    digest[0] % 5
}

/// Phase 5 slice 2 closeout: confirmed personal-management
/// replay (upstream `composition.ts` executor head +
/// `personal.manage`, plan §9). Wired into the approvals
/// routing executor's `personal` slot by `build_approvals`
/// for every `NOD_*` action: `NOD_workspace_command`
/// composes the inner Slice 9 workspace handler when an
/// engine exists; the gated writes dispatch to their real
/// services (`Models::select`/`set_route`,
/// `Schedules::create`/`update`/`set_model`,
/// `Tasks::set_model_on`, `ledger::set_limits`,
/// `MemoryService::forget`/`control`, preferences
/// update, `FeedbackService::send_draft`).
/// Service/validation failures map to `Failed` (the action
/// ran far enough to refuse); only an unwired service or
/// an unknown action maps to `NotRun`, preserving the
/// prior fail-closed settlement for those cases.
/// Schedules/tasks/memory arrive through setters during
/// startup (they are constructed after `build_approvals`
/// in the composition root) and are always set before the
/// worker spawns or routes serve.
struct PersonalApprovalExecutor {
    pool: sqlx::PgPool,
    owner_id: String,
    models: Option<std::sync::Arc<nod_server::models::Models>>,
    feedback: Option<std::sync::Arc<nod_server::feedback::FeedbackService>>,
    workspace: Option<nod_server::approvals::WorkspaceApprovalExecutor>,
    tasks: std::sync::Mutex<Option<std::sync::Arc<nod_server::tasks::Tasks>>>,
    schedules: std::sync::Mutex<Option<std::sync::Arc<nod_server::schedules::Schedules>>>,
    memory: std::sync::Mutex<Option<std::sync::Arc<nod_server::memory::MemoryService>>>,
    added_skills: std::sync::Mutex<Option<std::sync::Arc<nod_server::added_skills::AddedSkills>>>,
}

fn personal_not_wired(action: &str) -> nod_server::approvals::ExecFailure {
    nod_server::approvals::ExecFailure::NotRun(format!(
        "No executor is wired for Nod management actions ({action}). The action did not run."
    ))
}

fn personal_service_failed(
    error: nod_server::schedules::ServiceError,
) -> nod_server::approvals::ExecFailure {
    nod_server::approvals::ExecFailure::Failed(error.message)
}

fn personal_provenance(
    context: &nod_server::approvals::ExecContext,
) -> nod_server::schedules::ScheduleProvenance {
    nod_server::schedules::ScheduleProvenance {
        turn_id: Some(context.turn_id),
        source_message_id: context.source_message_id,
        expected_revision: context.expected_revision,
        instruction_change: context.instruction_change.clone(),
    }
}

impl PersonalApprovalExecutor {
    fn new(
        pool: sqlx::PgPool,
        owner_id: String,
        models: Option<std::sync::Arc<nod_server::models::Models>>,
        feedback: Option<std::sync::Arc<nod_server::feedback::FeedbackService>>,
        workspace: Option<nod_server::approvals::WorkspaceApprovalExecutor>,
    ) -> Self {
        Self {
            pool,
            owner_id,
            models,
            feedback,
            workspace,
            tasks: std::sync::Mutex::new(None),
            schedules: std::sync::Mutex::new(None),
            memory: std::sync::Mutex::new(None),
            added_skills: std::sync::Mutex::new(None),
        }
    }

    fn set_schedules(&self, schedules: std::sync::Arc<nod_server::schedules::Schedules>) {
        *self.schedules.lock().expect("schedules slot lock") = Some(schedules);
    }

    fn set_tasks(&self, tasks: std::sync::Arc<nod_server::tasks::Tasks>) {
        *self.tasks.lock().expect("tasks slot lock") = Some(tasks);
    }

    fn set_memory(&self, memory: std::sync::Arc<nod_server::memory::MemoryService>) {
        *self.memory.lock().expect("memory slot lock") = Some(memory);
    }

    fn schedules(&self) -> Option<std::sync::Arc<nod_server::schedules::Schedules>> {
        self.schedules.lock().expect("schedules slot lock").clone()
    }

    fn tasks(&self) -> Option<std::sync::Arc<nod_server::tasks::Tasks>> {
        self.tasks.lock().expect("tasks slot lock").clone()
    }

    fn memory(&self) -> Option<std::sync::Arc<nod_server::memory::MemoryService>> {
        self.memory.lock().expect("memory slot lock").clone()
    }

    fn set_added_skills(&self, added: std::sync::Arc<nod_server::added_skills::AddedSkills>) {
        *self.added_skills.lock().expect("added skills slot lock") = Some(added);
    }

    fn added_skills(&self) -> Option<std::sync::Arc<nod_server::added_skills::AddedSkills>> {
        self.added_skills
            .lock()
            .expect("added skills slot lock")
            .clone()
    }

    /// `NOD_model_select` replay (upstream `personal.manage`
    /// model_select): scoped chat/schedules/schedule/task
    /// selection with `use: light|same` lane values and a
    /// default-effort resolution from the cached catalog. The
    /// `schedules` scope covers schedules and the work Nod starts
    /// on its own through the one `schedule` lane route (upstream
    /// fe054035); there is no separate `background` scope.
    async fn exec_model_select(
        &self,
        action: &str,
        args: &serde_json::Value,
    ) -> Result<serde_json::Value, nod_server::approvals::ExecFailure> {
        use nod_server::approvals::ExecFailure;
        let failed = |message: &str| ExecFailure::Failed(message.to_string());
        let Some(object) = args.as_object() else {
            return Err(failed(
                "model_select arguments must be a JSON object. The action did not run.",
            ));
        };
        let scope = object
            .get("scope")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("chat");
        if !matches!(scope, "chat" | "schedules" | "schedule" | "task") {
            return Err(ExecFailure::Failed(format!(
                "Unknown model scope '{scope}'. Choose chat, schedules, \
                 schedule or task. The action did not run."
            )));
        }
        let id_text = object
            .get("id")
            .and_then(serde_json::Value::as_str)
            .filter(|text| !text.trim().is_empty());
        let item = matches!(scope, "schedule" | "task");
        if item != id_text.is_some() {
            return Err(failed(if item {
                "Name the schedule or task with id. The action did not run."
            } else {
                "Only a schedule or task takes an id. The action did not run."
            }));
        }
        let use_arg = object
            .get("use")
            .and_then(serde_json::Value::as_str)
            .filter(|text| !text.is_empty());
        let named = ["connectionId", "modelId", "effort"]
            .iter()
            .any(|key| object.get(*key).is_some_and(|value| !value.is_null()));
        if named == use_arg.is_some() {
            return Err(failed(
                "Choose a model with connectionId and modelId, or use light or same. \
                 The action did not run.",
            ));
        }
        if use_arg == Some("light") && scope != "schedules" {
            return Err(failed(
                "The light model is a choice for schedules and background work. \
                 The action did not run.",
            ));
        }
        if use_arg == Some("same") && scope == "chat" {
            return Err(failed(
                "Choose a model for chat with connectionId and modelId. \
                 The action did not run.",
            ));
        }
        let Some(models) = &self.models else {
            return Err(personal_not_wired(action));
        };
        // Lane model value: `use` maps to the route spelling,
        // a named choice carries its resolved effort.
        let (model_value, model_opt): (serde_json::Value, Option<serde_json::Value>) =
            if let Some(use_value) = use_arg {
                match use_value {
                    "light" => (serde_json::Value::String("light".to_string()), None),
                    "same" => (serde_json::Value::Null, None),
                    _ => {
                        return Err(failed("use must be light or same. The action did not run."));
                    }
                }
            } else {
                let unavailable = || {
                    failed(
                        "Choose an available model and effort from models_get. \
                            The action did not run.",
                    )
                };
                let connection_id = object
                    .get("connectionId")
                    .and_then(serde_json::Value::as_str)
                    .and_then(|text| uuid::Uuid::parse_str(text).ok())
                    .ok_or_else(unavailable)?;
                let model_id = object
                    .get("modelId")
                    .and_then(serde_json::Value::as_str)
                    .map(str::trim)
                    .filter(|text| !text.is_empty())
                    .ok_or_else(unavailable)?;
                let cache = models.snapshot();
                let row = cache
                    .rows
                    .iter()
                    .find(|row| row.record.id == connection_id && row.record.status == "connected")
                    .ok_or_else(unavailable)?;
                let definition = row
                    .record
                    .models
                    .iter()
                    .find(|model| model.id() == model_id)
                    .ok_or_else(unavailable)?;
                let effort = object
                    .get("effort")
                    .and_then(serde_json::Value::as_str)
                    .filter(|text| !text.trim().is_empty())
                    .map(str::to_string)
                    .unwrap_or_else(|| nod_server::models::default_effort(definition));
                if !definition.efforts().iter().any(|level| level == &effort) {
                    return Err(unavailable());
                }
                let selection = serde_json::json!({
                    "connectionId": connection_id.to_string(),
                    "modelId": model_id,
                    "effort": effort,
                });
                (selection.clone(), Some(selection))
            };
        let mut out = serde_json::json!({ "scope": scope });
        if let Some(id) = id_text {
            out["id"] = serde_json::json!(id);
        }
        out["model"] = if use_arg == Some("same") {
            serde_json::json!("same")
        } else {
            model_value.clone()
        };
        match scope {
            "chat" => {
                models
                    .select(&model_value)
                    .await
                    .map_err(personal_service_failed)?;
            }
            "schedules" => {
                models
                    .set_route("schedule", &model_value)
                    .await
                    .map_err(personal_service_failed)?;
            }
            "schedule" => {
                let Some(schedules) = self.schedules() else {
                    return Err(personal_not_wired(action));
                };
                let id = id_text
                    .and_then(|text| uuid::Uuid::parse_str(text).ok())
                    .ok_or_else(|| {
                        failed("Name the schedule with its id. The action did not run.")
                    })?;
                let value = schedules
                    .set_model(id, model_opt.as_ref(), "agent")
                    .await
                    .map_err(personal_service_failed)?;
                for key in ["monthlyUsd", "runUsd"] {
                    if let Some(cost) = value.get(key) {
                        out[key] = cost.clone();
                    }
                }
            }
            _ => {
                let Some(tasks) = self.tasks() else {
                    return Err(personal_not_wired(action));
                };
                let id = id_text
                    .and_then(|text| uuid::Uuid::parse_str(text).ok())
                    .ok_or_else(|| failed("Name the task with its id. The action did not run."))?;
                let mut tx = self
                    .pool
                    .begin()
                    .await
                    .map_err(|error| ExecFailure::Failed(error.to_string()))?;
                tasks
                    .set_model_on(tx.as_mut(), id, model_opt.as_ref(), "agent")
                    .await
                    .map_err(personal_service_failed)?;
                tx.commit()
                    .await
                    .map_err(|error| ExecFailure::Failed(error.to_string()))?;
            }
        }
        Ok(out)
    }

    /// Bot model resolution for the `NOD_bot_*` replays (slice
    /// 6G drift substitution: `PersonalApprovalExecutor` in
    /// this composition root is the real home of the confirmed
    /// `NOD_bot_create/update` execution, upstream
    /// `composition.ts` manage arm). An explicit choice is
    /// validated against connected models; absent copies the
    /// current (light) selection like the HTTP create handler.
    async fn bot_selection(
        &self,
        action: &str,
        args: &serde_json::Value,
        default_to_light: bool,
    ) -> Result<Option<nod_server::models::Selection>, nod_server::approvals::ExecFailure> {
        use nod_server::approvals::ExecFailure;
        let model = args.get("model").filter(|model| !model.is_null());
        let Some(model) = model else {
            // Create copies the current model; update with no
            // choice leaves the bot's model untouched (`None`).
            return Ok(if default_to_light {
                self.models
                    .as_ref()
                    .and_then(|models| models.light_selection_now())
            } else {
                None
            });
        };
        let Some(models) = &self.models else {
            return Err(personal_not_wired(action));
        };
        let parsed = models
            .validate_choice(model)
            .await
            .map_err(|error| ExecFailure::Failed(error.message))?;
        nod_server::models::Selection::from_value(&parsed)
            .map(Some)
            .ok_or_else(|| {
                ExecFailure::Failed(
                    "Choose an available model and effort from models_get. The action did not run."
                        .to_string(),
                )
            })
    }

    fn bot_exec_error(error: nod_server::bots::BotError) -> nod_server::approvals::ExecFailure {
        use nod_server::approvals::ExecFailure;
        match error {
            nod_server::bots::BotError::BadRequest(message)
            | nod_server::bots::BotError::NotFound(message) => {
                ExecFailure::NotRun(format!("{message} The action did not run."))
            }
            nod_server::bots::BotError::Conflict(message, _) => {
                ExecFailure::NotRun(format!("{message} The action did not run."))
            }
            nod_server::bots::BotError::Db(error) => ExecFailure::Failed(error.to_string()),
        }
    }

    /// Instruction-conversation guard for bot writes (upstream
    /// `lockThread` provenance check): the confirmed replay
    /// only lands while its turn's thread is still active.
    async fn bot_thread_active(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        context: &nod_server::approvals::ExecContext,
    ) -> Result<(), nod_server::approvals::ExecFailure> {
        use nod_server::approvals::ExecFailure;
        let active = nod_server::thread::active_thread_on_conn(tx.as_mut(), &self.owner_id)
            .await
            .map_err(|error| ExecFailure::Failed(error.to_string()))?;
        if active != context.thread_id {
            return Err(ExecFailure::NotRun(
                "The instruction conversation is no longer active. The action did not run."
                    .to_string(),
            ));
        }
        Ok(())
    }

    async fn exec_bot_create(
        &self,
        action: &str,
        args: &serde_json::Value,
        context: &nod_server::approvals::ExecContext,
    ) -> Result<serde_json::Value, nod_server::approvals::ExecFailure> {
        use nod_server::approvals::ExecFailure;
        let failed = |message: &str| ExecFailure::Failed(message.to_string());
        let Some(object) = args.as_object() else {
            return Err(failed(
                "bot_create arguments must be a JSON object. The action did not run.",
            ));
        };
        let text = |key: &str| {
            object
                .get(key)
                .and_then(serde_json::Value::as_str)
                .map(str::trim)
                .unwrap_or_default()
                .to_string()
        };
        let (name, job, instructions, greeting) = (
            text("name"),
            text("job"),
            text("instructions"),
            text("greeting"),
        );
        if name.is_empty()
            || name.chars().count() > nod_shared::BOT_NAME_LIMIT
            || job.is_empty()
            || job.chars().count() > nod_shared::BOT_JOB_LIMIT
            || instructions.chars().count() > nod_shared::BOT_INSTRUCTIONS_LIMIT
            || greeting.chars().count() > nod_shared::BOT_GREETING_LIMIT
        {
            return Err(failed(
                "Create the bot with a name and job inside the bot limits. The action did not run.",
            ));
        }
        let model = self.bot_selection(action, args, true).await?;
        let Some(model) = model else {
            return Err(ExecFailure::NotRun(
                "Connect a model in Settings before you add a bot. The action did not run."
                    .to_string(),
            ));
        };
        let profile = nod_server::bots::BotProfile {
            name,
            job,
            instructions,
            greeting,
            avatar: None,
            model: Some(model),
        };
        let mut tx = self
            .pool
            .begin()
            .await
            .map_err(|error| ExecFailure::Failed(error.to_string()))?;
        nod_server::thread::lock_thread(&mut tx, &self.owner_id)
            .await
            .map_err(|error| ExecFailure::Failed(error.to_string()))?;
        self.bot_thread_active(&mut tx, context).await?;
        let id = nod_server::bots::create_bot(tx.as_mut(), &self.owner_id, &profile)
            .await
            .map_err(Self::bot_exec_error)?;
        tx.commit()
            .await
            .map_err(|error| ExecFailure::Failed(error.to_string()))?;
        let bot = nod_server::bots::get_bot(&self.pool, &self.owner_id, id)
            .await
            .map_err(|error| ExecFailure::Failed(error.to_string()))?
            .ok_or_else(|| {
                ExecFailure::Failed("The bot was removed. The action did not run.".to_string())
            })?;
        Ok(serde_json::json!({ "id": id, "name": bot.name }))
    }

    async fn exec_bot_update(
        &self,
        action: &str,
        args: &serde_json::Value,
        context: &nod_server::approvals::ExecContext,
    ) -> Result<serde_json::Value, nod_server::approvals::ExecFailure> {
        use nod_server::approvals::ExecFailure;
        let failed = |message: &str| ExecFailure::Failed(message.to_string());
        let Some(object) = args.as_object() else {
            return Err(failed(
                "bot_update arguments must be a JSON object. The action did not run.",
            ));
        };
        let Some(id) = object
            .get("id")
            .and_then(serde_json::Value::as_str)
            .and_then(|text| uuid::Uuid::parse_str(text).ok())
        else {
            return Err(failed(
                "bot_update needs the bot id. The action did not run.",
            ));
        };
        let bounded = |key: &str, limit: usize| -> Result<Option<String>, ExecFailure> {
            match object.get(key).filter(|value| !value.is_null()) {
                None => Ok(None),
                Some(serde_json::Value::String(text)) => {
                    let trimmed = text.trim();
                    if trimmed.is_empty() || trimmed.chars().count() > limit {
                        return Err(failed(
                            "Change the bot with fields inside the bot limits. The action did not run.",
                        ));
                    }
                    Ok(Some(trimmed.to_string()))
                }
                Some(_) => Err(failed(
                    "Change the bot with text fields. The action did not run.",
                )),
            }
        };
        let change = nod_server::bots::BotChange {
            name: bounded("name", nod_shared::BOT_NAME_LIMIT)?,
            job: bounded("job", nod_shared::BOT_JOB_LIMIT)?,
            instructions: bounded("instructions", nod_shared::BOT_INSTRUCTIONS_LIMIT)?,
            avatar: None,
            model: self.bot_selection(action, args, false).await?,
        };
        let mut tx = self
            .pool
            .begin()
            .await
            .map_err(|error| ExecFailure::Failed(error.to_string()))?;
        nod_server::thread::lock_thread(&mut tx, &self.owner_id)
            .await
            .map_err(|error| ExecFailure::Failed(error.to_string()))?;
        self.bot_thread_active(&mut tx, context).await?;
        nod_server::bots::update_bot(tx.as_mut(), &self.owner_id, id, &change)
            .await
            .map_err(Self::bot_exec_error)?;
        tx.commit()
            .await
            .map_err(|error| ExecFailure::Failed(error.to_string()))?;
        let bot = nod_server::bots::get_bot(&self.pool, &self.owner_id, id)
            .await
            .map_err(|error| ExecFailure::Failed(error.to_string()))?
            .ok_or_else(|| {
                ExecFailure::NotRun("This bot was removed. The action did not run.".to_string())
            })?;
        let mut value =
            serde_json::to_value(&bot).map_err(|error| ExecFailure::Failed(error.to_string()))?;
        if let Some(object) = value.as_object_mut() {
            object.remove("avatar");
        }
        Ok(value)
    }

    async fn exec_bot_delete(
        &self,
        action: &str,
        args: &serde_json::Value,
        context: &nod_server::approvals::ExecContext,
    ) -> Result<serde_json::Value, nod_server::approvals::ExecFailure> {
        use nod_server::approvals::ExecFailure;
        let _ = action;
        let failed = |message: &str| ExecFailure::Failed(message.to_string());
        let Some(id) = args
            .get("id")
            .and_then(serde_json::Value::as_str)
            .and_then(|text| uuid::Uuid::parse_str(text).ok())
        else {
            return Err(failed(
                "bot_delete needs the bot id. The action did not run.",
            ));
        };
        let bot = nod_server::bots::get_bot(&self.pool, &self.owner_id, id)
            .await
            .map_err(|error| ExecFailure::Failed(error.to_string()))?
            .ok_or_else(|| {
                ExecFailure::NotRun(
                    "This bot was already removed. The action did not run.".to_string(),
                )
            })?;
        let mut tx = self
            .pool
            .begin()
            .await
            .map_err(|error| ExecFailure::Failed(error.to_string()))?;
        // Serialize with schedule runs touching this bot
        // (upstream `NOD_bot_delete` transaction).
        sqlx::query("SELECT 1 FROM schedules WHERE owner_id=$1 AND bot_id=$2 FOR UPDATE")
            .bind(&self.owner_id)
            .bind(id)
            .execute(tx.as_mut())
            .await
            .map_err(|error| ExecFailure::Failed(error.to_string()))?;
        nod_server::thread::lock_thread(&mut tx, &self.owner_id)
            .await
            .map_err(|error| ExecFailure::Failed(error.to_string()))?;
        self.bot_thread_active(&mut tx, context).await?;
        nod_server::bots::remove_bot(tx.as_mut(), &self.owner_id, id)
            .await
            .map_err(Self::bot_exec_error)?;
        tx.commit()
            .await
            .map_err(|error| ExecFailure::Failed(error.to_string()))?;
        Ok(serde_json::json!({ "id": id, "name": bot.name, "deleted": true }))
    }
}

#[async_trait::async_trait]
impl nod_server::approvals::ActionExecutor for PersonalApprovalExecutor {
    async fn execute(
        &self,
        action: &str,
        args: &serde_json::Value,
        context: &nod_server::approvals::ExecContext,
    ) -> Result<serde_json::Value, nod_server::approvals::ExecFailure> {
        use nod_server::approvals::ExecFailure;
        let failed = |message: String| ExecFailure::Failed(message);
        match action {
            "NOD_workspace_command" => match &self.workspace {
                Some(workspace) => workspace.execute(action, args, context).await,
                None => Err(personal_not_wired(action)),
            },
            "NOD_model_select" => self.exec_model_select(action, args).await,
            "NOD_schedule_create" => {
                let Some(schedules) = self.schedules() else {
                    return Err(personal_not_wired(action));
                };
                schedules
                    .create(args, Some(&personal_provenance(context)))
                    .await
                    .map_err(personal_service_failed)
            }
            "NOD_schedule_update" => {
                let Some(schedules) = self.schedules() else {
                    return Err(personal_not_wired(action));
                };
                let Some(id) = args
                    .get("id")
                    .and_then(serde_json::Value::as_str)
                    .and_then(|text| uuid::Uuid::parse_str(text).ok())
                else {
                    return Err(failed(
                        "schedule_update needs the schedule id. The action did not run."
                            .to_string(),
                    ));
                };
                let mut raw = args.clone();
                if let Some(object) = raw.as_object_mut() {
                    object.remove("id");
                }
                schedules
                    .update(
                        id,
                        &raw,
                        Some(&personal_provenance(context)),
                        context.expected_revision,
                    )
                    .await
                    .map_err(personal_service_failed)
            }
            "NOD_schedule_pause" | "NOD_schedule_cancel" => {
                let Some(schedules) = self.schedules() else {
                    return Err(personal_not_wired(action));
                };
                // Upstream legacy: `schedule_cancel` is a pause
                // (`personal.ts`); pausing disables without
                // deleting the schedule row.
                let Some(id) = args
                    .get("id")
                    .and_then(serde_json::Value::as_str)
                    .and_then(|text| uuid::Uuid::parse_str(text).ok())
                else {
                    return Err(failed(
                        "schedule_pause needs the schedule id. The action did not run.".to_string(),
                    ));
                };
                schedules
                    .update(
                        id,
                        &serde_json::json!({ "enabled": false }),
                        Some(&personal_provenance(context)),
                        context.expected_revision,
                    )
                    .await
                    .map_err(personal_service_failed)
            }
            "NOD_bot_create" => self.exec_bot_create(action, args, context).await,
            "NOD_bot_update" => self.exec_bot_update(action, args, context).await,
            "NOD_bot_delete" => self.exec_bot_delete(action, args, context).await,
            "NOD_skill_add" => {
                let Some(added) = self.added_skills() else {
                    return Err(personal_not_wired(action));
                };
                added
                    .add_draft(args)
                    .await
                    .map_err(|error| failed(error.message))
            }
            "NOD_limits_update" => nod_server::ledger::set_limits(&self.pool, &self.owner_id, args)
                .await
                .map_err(failed),
            "NOD_memory_forget" => {
                let Some(memory) = self.memory() else {
                    return Err(personal_not_wired(action));
                };
                let Some(path) = args
                    .get("path")
                    .and_then(serde_json::Value::as_str)
                    .filter(|path| nod_server::memory_tree::valid_path(path))
                    .map(str::to_string)
                else {
                    return Err(failed(
                        "memory_forget needs the path of a saved note. \
                         The action did not run."
                            .to_string(),
                    ));
                };
                // The review-snapshot note text rides along when
                // the snapshot carries it; the thread dispatch
                // currently snapshots only the path.
                let expected = args
                    .get("note")
                    .and_then(serde_json::Value::as_str)
                    .map(str::to_string);
                // Chat-scoped forget (upstream composition.ts passes
                // `turn.chat`): another chat's note is refused.
                let chat = {
                    let mut conn = self
                        .pool
                        .acquire()
                        .await
                        .map_err(|error| failed(error.to_string()))?;
                    nod_server::thread::turn_chat(&mut conn, &self.owner_id, Some(context.turn_id))
                        .await
                        .map_err(|error| failed(error.to_string()))?
                        .map(|bot| bot.to_string())
                };
                memory
                    .forget_for_chat(&serde_json::Value::String(path), expected.as_deref(), chat)
                    .await
                    .map_err(|error| failed(error.message))
            }
            "NOD_memory_control" => {
                let Some(memory) = self.memory() else {
                    return Err(personal_not_wired(action));
                };
                // Chat-scoped control (upstream `turn.chat`).
                let chat = {
                    let mut conn = self
                        .pool
                        .acquire()
                        .await
                        .map_err(|error| failed(error.to_string()))?;
                    nod_server::thread::turn_chat(&mut conn, &self.owner_id, Some(context.turn_id))
                        .await
                        .map_err(|error| failed(error.to_string()))?
                        .map(|bot| bot.to_string())
                };
                memory
                    .control_for_chat(args, chat)
                    .await
                    .map_err(|error| failed(error.message))
            }
            "NOD_notification_preferences_update" => {
                let next =
                    nod_server::account::update_preferences(&self.pool, &self.owner_id, args)
                        .await
                        .map_err(|error| failed(error.message().to_owned()))?;
                serde_json::to_value(next).map_err(|error| failed(error.to_string()))
            }
            "NOD_bug_report_send" => {
                let Some(feedback) = &self.feedback else {
                    return Err(personal_not_wired(action));
                };
                let no_draft = || {
                    failed(
                        "No unsent bug report is waiting in this conversation. \
                         Draft one with bug_report_draft first."
                            .to_string(),
                    )
                };
                // Upstream resolves the draft the owner replied
                // to (or the latest unsent one) at request time;
                // the snapshot may also carry an explicit id.
                let draft_id = match args
                    .get("draftId")
                    .and_then(serde_json::Value::as_str)
                    .filter(|text| !text.trim().is_empty())
                {
                    Some(id) => id.to_string(),
                    None => {
                        let source = context.source_message_id.map(|id| id.to_string());
                        let draft = feedback
                            .draft_for(&context.thread_id.to_string(), source.as_deref())
                            .await
                            .map_err(personal_service_failed)?;
                        let Some(draft) = draft else {
                            return Err(no_draft());
                        };
                        if let Some(sent) = draft.get("sent").filter(|value| !value.is_null()) {
                            return Ok(serde_json::json!({
                                "status": "already_sent",
                                "receipt": sent,
                            }));
                        }
                        draft
                            .get("id")
                            .and_then(serde_json::Value::as_str)
                            .unwrap_or_default()
                            .to_string()
                    }
                };
                if draft_id.trim().is_empty() {
                    return Err(no_draft());
                }
                feedback
                    .send_draft(&draft_id, None, std::time::Instant::now())
                    .await
                    .map_err(personal_service_failed)
            }
            other => Err(personal_not_wired(other)),
        }
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn container_setting_prefers_nod_name_then_upstream_name() {
        let some = |v: &str| Some(v.to_string());
        // Compose sets only the upstream names (BROWSER_CONTAINER /
        // WORKSPACE_CONTAINER): they must still select the container.
        assert_eq!(
            super::container_setting(None, some("nod-browser-x")),
            some("nod-browser-x")
        );
        assert_eq!(
            super::container_setting(some("nod-browser"), some("nod-browser-x")),
            some("nod-browser")
        );
        // Blank values are unset, so a blank NOD_ name falls through.
        assert_eq!(
            super::container_setting(some("  "), some("nod-workspace")),
            some("nod-workspace")
        );
        assert_eq!(super::container_setting(some(""), some(" ")), None);
        assert_eq!(super::container_setting(None, None), None);
    }

    use super::*;
    use nod_server::approvals::{ActionExecutor, ExecContext};
    use serde_json::json;
    use std::{path::PathBuf, sync::Arc, time::Duration};
    use uuid::Uuid;

    /// Both preparation gates fail closed: a ledger read that
    /// cannot prove headroom pauses check-ins (`reached`) and
    /// automatic preparation (`exhausted`) alike.
    #[tokio::test]
    async fn preparation_gates_fail_closed_on_unprovable_read() {
        let pool = sqlx::PgPool::connect_lazy("postgres://nod:nod-local@127.0.0.1:1/nod").unwrap();
        assert!(preparation_reached(&pool, "owner").await);
        assert!(preparation_exhausted(&pool, "owner").await);
    }

    #[test]
    fn only_main_decision_kind_reserves_preparation() {
        assert!(decision_kind_reserves(DecisionKind::Main));
        assert!(!decision_kind_reserves(DecisionKind::Trust));
    }

    #[test]
    fn declined_refusal_forwards_allowance_not_refused_estimate() {
        // Ledger `Declined.maximum_usd` is the refused estimate
        // (999.0 here); the ports refusal must carry the monthly
        // allowance it did not fit (`limit_usd`, 5.0).
        let refusal = preparation_refusal_from_ledger(
            nod_server::ledger::PreparationReserveError::Declined {
                month: time::OffsetDateTime::UNIX_EPOCH,
                maximum_usd: 999.0,
                limit_usd: 5.0,
            },
        );
        assert_eq!(
            refusal,
            nod_ports::agent::PreparationRefusal::Declined { maximum_usd: 5.0 }
        );
        assert_eq!(
            refusal.to_string(),
            nod_ports::agent::preparation_limit_message(5.0)
        );
    }

    #[test]
    fn invalid_estimate_maps_to_unavailable() {
        let refusal = preparation_refusal_from_ledger(
            nod_server::ledger::PreparationReserveError::InvalidEstimate,
        );
        assert_eq!(
            refusal,
            nod_ports::agent::PreparationRefusal::Unavailable(
                "Automatic preparation stopped because this model has no cost estimate."
                    .to_string()
            )
        );
        assert_eq!(
            refusal.to_string(),
            nod_ports::agent::PREPARATION_UNAVAILABLE_MESSAGE
        );
    }

    #[tokio::test]
    async fn ledger_decision_reserve_invalid_estimate_is_unavailable_without_store() {
        // A non-finite estimate refuses before any store access.
        let pool = sqlx::PgPool::connect_lazy("postgres://nod:nod-local@127.0.0.1:1/nod").unwrap();
        let reserve = LedgerDecisionReserve {
            pool,
            owner_id: "owner".to_string(),
            scope_id: Uuid::new_v4(),
        };
        let refusal = nod_ports::agent::PreparationReserve::reserve(&reserve, f64::NAN)
            .await
            .err()
            .expect("reserve must refuse");
        assert_eq!(
            refusal,
            nod_ports::agent::PreparationRefusal::Unavailable(
                "Automatic preparation stopped because this model has no cost estimate."
                    .to_string()
            )
        );
    }

    #[tokio::test]
    async fn ledger_decision_reserve_unavailable_when_headroom_unprovable() {
        // Database failures fail closed as `Unavailable`.
        let pool = sqlx::PgPool::connect_lazy("postgres://nod:nod-local@127.0.0.1:1/nod").unwrap();
        let reserve = LedgerDecisionReserve {
            pool,
            owner_id: "owner".to_string(),
            scope_id: Uuid::new_v4(),
        };
        let refusal = nod_ports::agent::PreparationReserve::reserve(&reserve, 0.01)
            .await
            .err()
            .expect("reserve must refuse");
        assert!(matches!(
            refusal,
            nod_ports::agent::PreparationRefusal::Unavailable(_)
        ));
    }

    #[tokio::test]
    #[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
    async fn ledger_decision_reserve_settles_stamped_usage_against_allowance() {
        // End-to-end adapter seam in production order: the
        // provider settles and releases before the usage sink
        // records the stamped row, so the release no-ops and
        // the retained row nets to zero reserved once tagged.
        let url = std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL is set");
        let pool = sqlx::pool::PoolOptions::new()
            .connect(&url)
            .await
            .expect("connect to disposable Postgres");
        let owner = format!("decision-preparation-{}", Uuid::new_v4());
        nod_server::db::initialize_database(&pool, &owner)
            .await
            .expect("initialize full schema");
        nod_server::ledger::set_limits(&pool, &owner, &json!({ "preparationUsd": 5 }))
            .await
            .expect("set preparation limit");
        let scope_id = Uuid::new_v4();
        let reserve = LedgerDecisionReserve {
            pool: pool.clone(),
            owner_id: owner.clone(),
            scope_id,
        };
        let refused = nod_ports::agent::PreparationReserve::reserve(&reserve, 6.0)
            .await
            .err()
            .expect("over-allowance reserve must refuse");
        assert_eq!(
            refused,
            nod_ports::agent::PreparationRefusal::Declined { maximum_usd: 5.0 }
        );
        let granted = nod_ports::agent::PreparationReserve::reserve(&reserve, 0.02)
            .await
            .expect("within allowance");
        assert_eq!(granted.id(), scope_id.to_string());
        granted.settle(Some(0.01)).await;
        granted.release().await;
        // Repeated settle/release stay no-ops per handle.
        granted.settle(Some(0.01)).await;
        granted.release().await;
        let mut details = serde_json::Map::new();
        stamp_preparation(&mut details, Some(scope_id));
        nod_server::ledger::record_usage(
            &pool,
            &owner,
            &nod_server::ledger::UsageEvent {
                id: Uuid::new_v4().to_string(),
                turn_id: None,
                cost_usd: Some(0.01),
                run_id: None,
                parent_run_id: None,
                session_id: None,
                browser_id: None,
                details: serde_json::Value::Object(details),
            },
        )
        .await
        .expect("record stamped usage");
        let limit = nod_server::ledger::preparation_limit(&pool, &owner)
            .await
            .expect("limit");
        assert_eq!(limit["spentUsd"], json!(0.01), "{limit}");
        assert_eq!(limit["reservedUsd"], json!(0.0), "{limit}");
    }

    #[test]
    fn stamp_preparation_marks_only_gated_usage() {
        let id = Uuid::new_v4();
        let mut gated = serde_json::Map::new();
        stamp_preparation(&mut gated, Some(id));
        assert_eq!(gated["preparation"], json!(true));
        assert_eq!(gated["preparationId"], json!(id.to_string()));
        let mut plain = serde_json::Map::new();
        stamp_preparation(&mut plain, None);
        assert!(plain.is_empty());
    }

    #[tokio::test]
    async fn drain_timeout_starts_at_signal_not_at_serve_start() {
        // Server finishes at 300ms; signal at 150ms; drain budget
        // 200ms from the signal (deadline 350ms). The finished
        // result must come back, not a forced timeout at 200ms
        // from serve start.
        let server = tokio::spawn(async {
            tokio::time::sleep(Duration::from_millis(300)).await;
            Ok(())
        });
        let signal = async {
            tokio::time::sleep(Duration::from_millis(150)).await;
        };
        let started = std::time::Instant::now();
        let result = wait_for_server(server, signal, || {}, Duration::from_millis(200)).await;
        assert!(matches!(result, Some(Ok(()))), "{result:?}");
        assert!(
            started.elapsed() >= Duration::from_millis(250),
            "returned before the server finished: {:?}",
            started.elapsed()
        );
    }

    #[tokio::test]
    async fn drain_timeout_forces_exit_after_signal() {
        let server = tokio::spawn(std::future::pending::<std::io::Result<()>>());
        let fired = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let flag = fired.clone();
        let started = std::time::Instant::now();
        let result = wait_for_server(
            server,
            async {},
            move || flag.store(true, std::sync::atomic::Ordering::SeqCst),
            Duration::from_millis(100),
        )
        .await;
        assert!(result.is_none());
        assert!(fired.load(std::sync::atomic::Ordering::SeqCst));
        assert!(started.elapsed() < Duration::from_secs(2));
    }

    #[tokio::test]
    async fn browser_form_card_and_question_show_the_replay_snapshot() {
        use nod_server::approvals::{ApprovalDescription, ConfirmationPresenter, approval_content};
        let description = ApprovalDescription {
            turn_id: Uuid::new_v4(),
            thread_id: Uuid::new_v4(),
            channel: None,
            action: "NOD_browser".into(),
            args: json!({
                "website": "stale.example", "control": "Cancel",
                "page": {
                    "origin": "https://store.example", "url": "https://store.example/order",
                    "controls": [{"role":"button", "name":"Place order"}],
                    "submits": {"method":"POST", "to":"https://pay.example/checkout"}
                },
                "step": {"action":"press", "selector":"#submit", "key":"Enter"}
            }),
            details: None,
            work: None,
        };
        let question = DeterministicPresenter
            .present(&description)
            .await
            .unwrap()
            .question;
        let card = approval_content(&description.action, &description.args).to_string();
        for view in [&card, &question] {
            for detail in [
                "https://store.example",
                "Place order",
                "POST",
                "https://pay.example/checkout",
                "press",
                "#submit",
                "Enter",
            ] {
                assert!(view.contains(detail), "missing {detail} in {view}");
            }
            assert!(!view.contains("stale.example") && !view.contains("Cancel"));
        }
    }

    #[tokio::test]
    async fn workspace_question_shows_the_saved_operation() {
        use nod_server::approvals::{ApprovalDescription, ConfirmationPresenter};
        let mut description = ApprovalDescription {
            turn_id: Uuid::new_v4(),
            thread_id: Uuid::new_v4(),
            channel: None,
            action: "NOD_workspace_command".into(),
            args: json!({"tool":"bash", "command":"echo 'two  words'", "cwd":"docs", "timeoutSeconds": 12}),
            details: None,
            work: None,
        };
        let rendered = DeterministicPresenter.present(&description).await.unwrap();
        assert!(
            rendered.question.contains("Command: echo 'two  words'"),
            "{}",
            rendered.question
        );
        assert!(rendered.question.contains("Working directory: docs"));
        assert!(rendered.question.contains("Timeout (seconds): 12"));
        description.args = json!({"tool":"edit", "path":"a b.md"});
        let rendered = DeterministicPresenter.present(&description).await.unwrap();
        assert!(rendered.question.contains("Operation: edit\nPath: a b.md"));
        let command = format!("{}\necho end ", "x".repeat(9990));
        description.args = json!({"command": command});
        let rendered = DeterministicPresenter.present(&description).await.unwrap();
        assert!(rendered.question.ends_with(&command));

        for channel in ["telegram:123", "whatsapp:456"] {
            description.channel = Some(channel.into());
            let error = DeterministicPresenter
                .present(&description)
                .await
                .unwrap_err();
            assert!(error.contains("whole action") && error.contains("did not run"));
        }
    }

    #[tokio::test]
    async fn http_presenter_renders_the_verified_request_and_refuses_missing_method() {
        use nod_server::approvals::{ApprovalDescription, ConfirmationPresenter};
        let mut description = ApprovalDescription {
            turn_id: Uuid::new_v4(),
            thread_id: Uuid::new_v4(),
            channel: None,
            action: "CONNECTED_HTTP".to_string(),
            args: json!({"url": "https://wrong.example"}),
            details: Some(
                json!({"requestComplete": true, "request": {"method": "POST",
                    "url": "https://api.example/v1/items", "account": "Work account",
                    "body": {"title": "Item"}}}),
            ),
            work: None,
        };
        let rendered = DeterministicPresenter.present(&description).await.unwrap();
        assert!(rendered.question.contains("POST"));
        assert!(rendered.question.contains("Work account"));
        assert!(rendered.question.contains("https://api.example/v1/items"));
        assert!(rendered.question.contains(r#""title":"Item""#));
        assert!(!rendered.question.contains("wrong.example"));
        description.details.as_mut().unwrap()["request"]["method"] = serde_json::Value::Null;
        assert_eq!(
            DeterministicPresenter
                .present(&description)
                .await
                .unwrap_err(),
            "The verified HTTP request has no supported method."
        );
    }

    #[tokio::test]
    async fn http_confirmation_limits_chat_messages_and_shows_the_full_desktop_body() {
        use nod_ports::ChannelProvider;
        use nod_providers::{format::telegram_text, telegram::TELEGRAM_TEXT_LIMIT};
        use nod_server::approvals::{ApprovalDescription, ConfirmationPresenter};
        use nod_server::channel_transports::conversation_channel;

        let mut description = ApprovalDescription {
            turn_id: Uuid::new_v4(),
            thread_id: Uuid::new_v4(),
            channel: Some(conversation_channel(
                ChannelProvider::Telegram,
                "bot",
                "owner",
            )),
            action: "CONNECTED_HTTP".to_string(),
            args: json!({}),
            details: Some(json!({
                "requestComplete": true,
                "request": {
                    "method": "PATCH",
                    "url": "https://example.test/resource",
                    "account": "Work account",
                    "body": {"values": ["x".repeat(700), "end-of-body"]}
                }
            })),
            work: None,
        };
        let preview = DeterministicPresenter.present(&description).await.unwrap();
        let telegram = telegram_text(&preview.question);
        assert!(telegram.contains("Work account"), "{telegram}");
        assert!(telegram.contains(&"x".repeat(700)), "{telegram}");
        assert!(telegram.contains("end-of-body"), "{telegram}");
        assert!(telegram.encode_utf16().count() <= TELEGRAM_TEXT_LIMIT);

        let long_body = format!("{}end-of-body", "🐈".repeat(TELEGRAM_TEXT_LIMIT));
        description.details.as_mut().unwrap()["request"]["body"] = json!({"message": &long_body});
        for provider in [ChannelProvider::Telegram, ChannelProvider::Whatsapp] {
            description.channel = Some(conversation_channel(provider, "bot", "owner"));
            let error = DeterministicPresenter
                .present(&description)
                .await
                .unwrap_err();
            assert!(error.contains("too long to show in one confirmation message"));
            assert!(error.contains("desktop app"));
            assert!(error.contains("request was not sent"));
        }

        let url = "https://example.test/approvals/expense-9/approve?state=closed";
        description.channel = Some("web".to_string());
        description.details.as_mut().unwrap()["request"]["url"] = json!(url);
        let desktop = DeterministicPresenter.present(&description).await.unwrap();
        assert_eq!(
            desktop.question,
            format!(
                "Can Nod call PATCH ` {url} ` using ` \"Work account\" `?\nBody: ` {{\"message\":\"{long_body}\"}} `"
            ),
        );

        description.details.as_mut().unwrap()["requestComplete"] = json!(false);
        let error = DeterministicPresenter
            .present(&description)
            .await
            .unwrap_err();
        assert!(error.contains("cannot show the complete HTTP request"));
    }

    #[tokio::test]
    async fn http_confirmation_refuses_questions_blocked_by_the_chat_transport() {
        use nod_ports::ChannelProvider;
        use nod_server::approvals::{ApprovalDescription, ConfirmationPresenter};
        use nod_server::channel_transports::conversation_channel;

        let mut description = ApprovalDescription {
            turn_id: Uuid::new_v4(),
            thread_id: Uuid::new_v4(),
            channel: None,
            action: "CONNECTED_HTTP".to_string(),
            args: json!({}),
            details: Some(json!({
                "requestComplete": true,
                "request": {
                    "method": "POST",
                    "url": "https://example.test/approvals/expense-9/approve",
                    "account": "Work account"
                }
            })),
            work: None,
        };
        for provider in [ChannelProvider::Telegram, ChannelProvider::Whatsapp] {
            description.channel = Some(conversation_channel(provider, "bot", "owner"));
            let error = DeterministicPresenter
                .present(&description)
                .await
                .unwrap_err();
            assert!(error.contains("a link that cannot be shown on this channel"));
            assert!(error.contains("desktop app"));
        }
    }

    #[tokio::test]
    #[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
    async fn heartbeat_artifact_sweep_removes_expired_unreferenced_upload() {
        let pool = sqlx::PgPool::connect(&std::env::var("TEST_DATABASE_URL").unwrap())
            .await
            .unwrap();
        let owner = format!("artifact-sweep-test-{}", Uuid::new_v4());
        nod_server::db::initialize_database(&pool, &owner)
            .await
            .unwrap();

        let stored = std::env::temp_dir().join(format!("nod-sweep-test-{}", Uuid::new_v4()));
        std::fs::write(&stored, b"expired bytes").unwrap();
        let artifact_id = Uuid::new_v4();
        sqlx::query(
            "INSERT INTO artifacts(id,owner_id,name,mime_type,size,storage_path,expires_at,created_at) \
             VALUES($1,$2,'expired.txt','text/plain',13,$3,now() - interval '1 day',now() - interval '1 day')",
        )
        .bind(artifact_id)
        .bind(&owner)
        .bind(stored.to_str().unwrap())
        .execute(&pool)
        .await
        .unwrap();

        // The exact call the heartbeat sweep_phase makes every
        // five minutes.
        assert_eq!(
            nod_server::artifacts::sweep_eligible(&pool, &owner)
                .await
                .unwrap(),
            1
        );
        assert!(!stored.exists(), "swept artifact file must be unlinked");
        let remaining: i64 =
            sqlx::query_scalar("SELECT count(*) FROM artifacts WHERE id = $1 AND owner_id = $2")
                .bind(artifact_id)
                .bind(&owner)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(remaining, 0, "swept artifact row must be deleted");
    }

    #[tokio::test]
    #[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
    async fn preferences_patch_tool_and_keep_out_share_the_owner_lock() {
        use nod_server::account::{patch_preferences, read_preferences};

        let pool = sqlx::PgPool::connect(&std::env::var("TEST_DATABASE_URL").unwrap())
            .await
            .unwrap();
        let owner = format!("preferences-test-{}", Uuid::new_v4());
        nod_server::db::initialize_database(&pool, &owner)
            .await
            .unwrap();
        let mut app = nod_server::AppState::new(
            Some(pool.clone()),
            nod_shared::Configuration::default(),
            PathBuf::from("dist/web"),
        );
        app.owner_id.clone_from(&owner);
        let executor = PersonalApprovalExecutor::new(pool.clone(), owner.clone(), None, None, None);
        let files = nod_server::local_files::LocalFilesService::new(
            pool.clone(),
            owner.clone(),
            Arc::new(nod_providers::XdgTrash::with_root(PathBuf::from(
                "unused-by-keep-out",
            ))),
        );
        let context = ExecContext {
            thread_id: Uuid::nil(),
            turn_id: Uuid::nil(),
            source_message_id: None,
            details: None,
            expected_revision: None,
            basis: None,
            instruction_change: None,
            proactive: false,
        };
        let keep = std::env::temp_dir().join(format!("private-{}", Uuid::new_v4()));
        let keep_path = keep.to_str().unwrap();
        let old_keep = files.keep_out_add(keep_path).await.unwrap().pop().unwrap();
        let add = std::env::temp_dir().join(format!("private-{}", Uuid::new_v4()));
        let add_path = add.to_str().unwrap();

        let mut blocker = pool.begin().await.unwrap();
        sqlx::query("SELECT pg_advisory_xact_lock(hashtext('account:' || $1))")
            .bind(&owner)
            .execute(blocker.as_mut())
            .await
            .unwrap();
        let notification = json!({"notificationRule": "Only urgent updates"});
        let tool = executor.execute(
            "NOD_notification_preferences_update",
            &notification,
            &context,
        );
        let patch = patch_preferences(
            axum::extract::State(app),
            axum::Json(json!({"locale": "fr"})),
        );
        let add = files.keep_out_add(add_path);
        let remove = files.keep_out_remove(&old_keep);
        tokio::pin!(tool, patch, add, remove);
        for (completed_early, name) in [
            (
                tokio::time::timeout(Duration::from_millis(250), tool.as_mut())
                    .await
                    .is_ok(),
                "notification tool",
            ),
            (
                tokio::time::timeout(Duration::from_millis(250), patch.as_mut())
                    .await
                    .is_ok(),
                "locale PATCH",
            ),
            (
                tokio::time::timeout(Duration::from_millis(250), add.as_mut())
                    .await
                    .is_ok(),
                "keep-out addition",
            ),
            (
                tokio::time::timeout(Duration::from_millis(250), remove.as_mut())
                    .await
                    .is_ok(),
                "keep-out removal",
            ),
        ] {
            assert!(!completed_early, "{name} bypassed the owner lock");
        }
        blocker.commit().await.unwrap();

        let (tool, patch, add, remove) = tokio::join!(tool, patch, add, remove);
        tool.unwrap();
        assert!(patch.is_ok());
        let addition = add
            .unwrap()
            .into_iter()
            .find(|path| {
                path.ends_with(
                    std::path::Path::new(add_path)
                        .file_name()
                        .unwrap()
                        .to_str()
                        .unwrap(),
                )
            })
            .unwrap();
        assert!(!remove.unwrap().contains(&old_keep));
        let saved = read_preferences(&pool, &owner).await.unwrap();
        assert_eq!(saved.locale.as_deref(), Some("fr"));
        assert_eq!(saved.notification_rule, "Only urgent updates");
        assert_eq!(saved.local_keep_out, vec![addition]);
    }

    #[allow(clippy::type_complexity)]
    struct RecordingPreflight {
        calls: Arc<std::sync::Mutex<Vec<(usize, String, String, serde_json::Value, Option<i32>)>>>,
        result: Result<(), String>,
    }

    #[async_trait::async_trait]
    impl nod_server::approvals::ApprovalPreflight for RecordingPreflight {
        async fn preflight(
            &self,
            pool: &sqlx::PgPool,
            owner_id: &str,
            action: &str,
            args: &serde_json::Value,
            expected_revision: Option<i32>,
        ) -> Result<(), String> {
            self.calls.lock().unwrap().push((
                pool as *const sqlx::PgPool as usize,
                owner_id.to_string(),
                action.to_string(),
                args.clone(),
                expected_revision,
            ));
            self.result.clone()
        }
    }

    #[allow(clippy::type_complexity)]
    fn skill_add_preflight(
        inner_result: Result<(), String>,
    ) -> (
        SkillAddPreflight,
        Arc<std::sync::Mutex<Vec<(usize, String, String, serde_json::Value, Option<i32>)>>>,
    ) {
        let calls = Arc::new(std::sync::Mutex::new(Vec::new()));
        let preflight = SkillAddPreflight::new(Arc::new(RecordingPreflight {
            calls: calls.clone(),
            result: inner_result,
        }));
        (preflight, calls)
    }

    fn lazy_pool() -> sqlx::PgPool {
        sqlx::PgPool::connect_lazy("postgres://nod:nod@127.0.0.1:1/nod").expect("lazy pool")
    }

    fn added_skills_service(
        pool: sqlx::PgPool,
        owner: &str,
    ) -> Arc<nod_server::added_skills::AddedSkills> {
        Arc::new(nod_server::added_skills::AddedSkills::new(
            pool,
            owner.to_string(),
            vec!["nod".to_string()],
            Arc::new(nod_server::added_skills::FnLearnedNames {
                provide: || Box::pin(async move { Vec::new() }),
            }),
            None,
            None,
            None,
        ))
    }

    #[tokio::test]
    async fn skills_preflight_skill_add_fails_closed_until_added_skills_set() {
        use nod_server::approvals::ApprovalPreflight as _;

        let pool = lazy_pool();
        let (preflight, calls) = skill_add_preflight(Ok(()));
        let error = preflight
            .preflight(
                &pool,
                "owner-1",
                "NOD_skill_add",
                &json!({"draftId": "x", "hash": "y"}),
                None,
            )
            .await
            .unwrap_err();
        assert_eq!(error, "Adding skills is unavailable.");
        assert!(
            calls.lock().unwrap().is_empty(),
            "inner preflight must not run for NOD_skill_add"
        );
    }

    #[tokio::test]
    async fn skills_preflight_other_actions_delegate_to_inner_verbatim() {
        use nod_server::approvals::ApprovalPreflight as _;

        let pool = lazy_pool();

        // The inner error propagates unchanged, with every argument
        // forwarded as-is (same pool object included).
        let (preflight, calls) = skill_add_preflight(Err("inner says no".to_string()));
        let args = json!({"url": "https://example.test", "n": 3});
        let error = preflight
            .preflight(&pool, "owner-1", "CONNECTED_HTTP", &args, Some(7))
            .await
            .unwrap_err();
        assert_eq!(error, "inner says no");
        {
            let recorded = calls.lock().unwrap();
            assert_eq!(recorded.len(), 1);
            assert_eq!(
                recorded[0].0,
                (&pool as *const sqlx::PgPool) as usize,
                "inner must receive the caller's pool object"
            );
            assert_eq!(recorded[0].1, "owner-1");
            assert_eq!(recorded[0].2, "CONNECTED_HTTP");
            assert_eq!(recorded[0].3, args);
            assert_eq!(recorded[0].4, Some(7));
        }

        // Inner success propagates, and the skill branch match is
        // exact: a differently-cased action still delegates.
        let (preflight, calls) = skill_add_preflight(Ok(()));
        preflight
            .preflight(&pool, "owner-2", "nod_skill_add", &json!({}), None)
            .await
            .unwrap();
        assert_eq!(calls.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn skills_preflight_skill_add_with_slot_set_revalidates_draft_without_inner() {
        use nod_server::approvals::ApprovalPreflight as _;

        let pool = lazy_pool();
        let (preflight, calls) = skill_add_preflight(Ok(()));

        // Before the slot is set the same malformed call fails
        // closed with the unavailable message.
        let error = preflight
            .preflight(&pool, "owner-1", "NOD_skill_add", &json!({}), None)
            .await
            .unwrap_err();
        assert_eq!(error, "Adding skills is unavailable.");

        // Once set, the call is revalidated as a draft instead:
        // `check_draft` rejects a malformed draft reference before
        // any query, so this needs no database. The inner preflight
        // still never runs for the skill branch.
        preflight.set_added_skills(added_skills_service(pool.clone(), "owner-1"));
        for args in [json!({}), json!("not-an-object"), json!({"draftId": "x"})] {
            let error = preflight
                .preflight(&pool, "owner-1", "NOD_skill_add", &args, None)
                .await
                .unwrap_err();
            assert_eq!(error, "Invalid skill input.", "args={args}");
        }
        assert!(
            calls.lock().unwrap().is_empty(),
            "inner preflight must not run for NOD_skill_add"
        );
    }

    #[tokio::test]
    #[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
    async fn skills_preflight_does_not_consume_the_draft_it_revalidates() {
        use nod_server::approvals::ApprovalPreflight as _;

        const SAMPLE: &str = "---\nname: Book Flights\ndescription: Use when booking flights cheaply.\n---\n# Book Flights\n\n1. Search fares first\n2. Compare baggage fees\n";

        let pool = sqlx::PgPool::connect(&std::env::var("TEST_DATABASE_URL").unwrap())
            .await
            .unwrap();
        let owner = format!("skill-preflight-test-{}", Uuid::new_v4());
        nod_server::db::initialize_database(&pool, &owner)
            .await
            .unwrap();
        let added = added_skills_service(pool.clone(), &owner);
        added.ensure_tables().await.unwrap();
        let (args, _message) = added
            .draft(&json!({"text": SAMPLE}), Uuid::new_v4())
            .await
            .unwrap();

        let (preflight, calls) = skill_add_preflight(Ok(()));
        preflight.set_added_skills(added.clone());

        // Preflight revalidation passes twice: it must not consume
        // the draft (check_draft with take=false), so the approved
        // insert afterwards still finds it waiting.
        preflight
            .preflight(&pool, &owner, "NOD_skill_add", &args, None)
            .await
            .unwrap();
        preflight
            .preflight(&pool, &owner, "NOD_skill_add", &args, None)
            .await
            .unwrap();
        assert!(calls.lock().unwrap().is_empty());

        added.add_draft(&args).await.unwrap();
        let error = preflight
            .preflight(&pool, &owner, "NOD_skill_add", &args, None)
            .await
            .unwrap_err();
        assert_eq!(error, "This skill is no longer waiting to be added.");
    }

    // 6B guard: there is no `background` model scope (the
    // `schedules` scope covers background work via the one
    // `schedule` lane). `exec_model_select` must reject
    // `scope: "background"` as an unknown scope before any
    // service dispatch, whatever payload shape follows it.
    #[tokio::test]
    async fn guard6b_model_select_rejects_background_scope() {
        use nod_server::approvals::ExecFailure;
        let pool =
            sqlx::PgPool::connect_lazy("postgres://nod:nod@127.0.0.1:1/nod").expect("lazy pool");
        let executor =
            PersonalApprovalExecutor::new(pool, "test-owner".to_string(), None, None, None);
        let context = ExecContext {
            thread_id: Uuid::nil(),
            turn_id: Uuid::nil(),
            source_message_id: None,
            details: None,
            expected_revision: None,
            basis: None,
            instruction_change: None,
            proactive: false,
        };
        let expected = "Unknown model scope 'background'. Choose chat, schedules, \
                        schedule or task. The action did not run.";
        for args in [
            json!({ "scope": "background", "use": "light" }),
            json!({ "scope": "background", "use": "same" }),
            json!({
                "scope": "background",
                "connectionId": Uuid::new_v4().to_string(),
                "modelId": "some-model",
            }),
        ] {
            let error = executor
                .execute("NOD_model_select", &args, &context)
                .await
                .expect_err("background scope rejected");
            assert!(matches!(error, ExecFailure::Failed(_)), "{args}: {error:?}");
            assert_eq!(error.message(), expected, "{args}");
        }
    }
}
