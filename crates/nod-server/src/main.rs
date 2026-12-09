//! `nod-server` binary entry point (port of `src/server/index.ts`).

use anyhow::Context;
use nod_server::{AppState, Config};
use sqlx::postgres::PgPoolOptions;
use tracing_subscriber::EnvFilter;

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
    let config = Config::from_env().context("load server configuration")?;

    // Select the credential key store in the composition root only,
    // mirroring upstream composition.ts: env NOD_VAULT_KEY wins, then
    // desktop (empty env store; the desktop shell injects the key),
    // then the platform store (Linux filesystem here; macOS Keychain
    // arrives with the desktop port in Phase 5).
    let has_env_key = config
        .vault_key_env
        .as_deref()
        .is_some_and(|v| !v.trim().is_empty());
    let key_store_id = if has_env_key || config.desktop {
        "environment"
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
    if let Some(pool) = &pool {
        let service = nod_server::approvals::Approvals::new(pool.clone(), config.owner_id.clone());
        if let Err(error) = service.sweep_executing().await {
            anyhow::bail!("sweep interrupted approvals: {error}");
        }
        state.approvals = Some(std::sync::Arc::new(service));
    }
    state.data_root.clone_from(&config.data_root);
    if let Some(pool) = &pool {
        let inner: std::sync::Arc<dyn nod_ports::CredentialKeyStore> =
            if has_env_key || config.desktop || !cfg!(target_os = "linux") {
                std::sync::Arc::new(nod_server::vault::EnvKeyStore {
                    value: if has_env_key {
                        config.vault_key_env.clone()
                    } else {
                        None
                    },
                })
            } else {
                let can_create = !nod_server::vault::sealed_data_exists(pool)
                    .await
                    .unwrap_or(false);
                std::sync::Arc::new(nod_server::vault::FileKeyStore::new(
                    &config.data_root,
                    can_create,
                ))
            };
        state.vault_keys = Some(std::sync::Arc::new(
            nod_server::vault::CheckedKeyStore::new(inner, pool.clone(), config.owner_id.clone()),
        ));
        // Browser fill/present/resume ports land with the Phase 4
        // computer-use port; until then payment creation and entry
        // fail closed through the unavailable implementations.
        state.payments = Some(std::sync::Arc::new(nod_server::payments::Payments::new(
            pool.clone(),
            config.owner_id.clone(),
            state.vault_keys.clone(),
            std::sync::Arc::new(nod_server::payments::UnavailableBrowser),
            std::sync::Arc::new(nod_server::payments::UnavailablePresenter),
            std::sync::Arc::new(nod_server::payments::UnavailableResume),
            std::sync::Arc::new(nod_server::payments::NoopAnalytics),
        )));
        // Memory curator (LLM) wiring lands with the Phase 3
        // providers; until then reflection/skill preparation fail
        // closed while deterministic memory/skill routes work. The
        // built-in skill catalog lands with the Phase 4 skill
        // library, so overlay validation sees an empty catalog.
        let memory_service = std::sync::Arc::new(nod_server::memory::MemoryService::new(
            pool.clone(),
            config.owner_id.clone(),
            std::sync::Arc::new(nod_server::memory::NoopMemorySink),
        ));
        state.memory = Some(memory_service.clone());
        state.learned_skills = Some(std::sync::Arc::new(
            nod_server::learned_skills::LearnedSkills::new(
                memory_service,
                std::sync::Arc::new(nod_server::memory::UnconfiguredCurator),
                Vec::new(),
                std::sync::Arc::new(|text: &str| text.to_string()),
            ),
        ));
    }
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
    if let Some(pool) = &pool {
        nod_server::db::initialize_database(pool, &config.owner_id)
            .await
            .context("initialize database")?;
        let worker_shutdown = shutdown.clone();
        tokio::spawn(nod_server::thread::run_worker(
            pool.clone(),
            config.owner_id.clone(),
            state.events.clone(),
            state.wake.clone(),
            worker_shutdown,
        ));
        let sweep_shutdown = shutdown.clone();
        tokio::spawn(nod_server::thread::run_sweep_loop(
            pool.clone(),
            config.owner_id.clone(),
            config.desktop,
            state.events.clone(),
            state.wake.clone(),
            sweep_shutdown,
        ));
    }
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

    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await
        .context("serve HTTP")?;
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
