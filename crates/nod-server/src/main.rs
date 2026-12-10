//! `nod-server` binary entry point (port of `src/server/index.ts`).

use anyhow::Context;
use nod_server::{AppState, Config};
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

fn build_env_redactor() -> std::sync::Arc<dyn Fn(&str) -> String + Send + Sync> {
    nod_server::redaction::create_text_redactor(
        nod_server::redaction::environment_secrets_from_process(),
    )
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
    let config = Config::from_env().context("load server configuration")?;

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
        state.models = Some(models_service);
        // Analytics + traces (Phase 3c): the PostHog provider is
        // only constructed when the environment enables analytics;
        // consent/trace enablement syncs from persisted settings.
        let env_get = |key: &str| std::env::var(key).ok();
        let analytics_enabled = nod_server::analytics::analytics_enabled(&env_get);
        let app_version = std::env::var("NOD_APP_VERSION").ok();
        let installation = nod_server::analytics::installation_id(
            &config.data_root,
            std::env::var("NOD_ANALYTICS_ID").ok().as_deref(),
        );
        let analytics_service = std::sync::Arc::new(nod_server::analytics::AnalyticsService::new(
            nod_server::analytics::default_provider(analytics_enabled),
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
        let traces_url = std::env::var("NOD_TRACES_URL")
            .ok()
            .filter(|value| !value.is_empty())
            .unwrap_or_else(|| "https://internal.users.n8n.cloud/webhook/nod/traces".to_string());
        let traces_token = std::env::var("NOD_TRACES_TOKEN")
            .ok()
            .filter(|value| !value.is_empty());
        let traces_deliver: Option<std::sync::Arc<dyn nod_server::traces::TraceDelivery>> =
            match nod_providers::N8nTraces::new(Some(&traces_url), traces_token.as_deref()) {
                Ok(Some(deliver)) => Some(std::sync::Arc::new(deliver)),
                Ok(None) => None,
                Err(error) => {
                    tracing::warn!(event = "traces_unavailable", error = %error);
                    None
                }
            };
        let traces_service = std::sync::Arc::new(nod_server::traces::ModelTraces::new(
            traces_deliver,
            app_version.clone(),
        ));
        match nod_server::traces::trace_key(&config.data_root) {
            Ok(key) => {
                let _ = traces_service.configure(None, None, None, None, Some(key), None);
            }
            Err(_) => tracing::warn!(event = "trace_key_unavailable"),
        }
        state.traces = Some(traces_service);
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
        // provider/model snapshot is captured at startup — live
        // getters land with the Phase 4 runtime wiring.
        let feedback_delivery = nod_server::feedback::create_feedback_delivery(&env_get)
            .map_err(anyhow::Error::msg)
            .context("create feedback delivery")?;
        let feedback_cwd = std::env::current_dir().unwrap_or_else(|_| config.data_root.clone());
        let feedback_context =
            nod_server::feedback::feedback_context_from_env(&env_get, &feedback_cwd).await;
        let feedback_model = state
            .models
            .as_ref()
            .and_then(|models| models.light_selection_now())
            .map(|selection| selection.model_id);
        let feedback_service = std::sync::Arc::new(
            nod_server::feedback::FeedbackService::new(
                pool.clone(),
                config.owner_id.clone(),
                feedback_delivery,
                feedback_context,
            )
            .with_analytics(analytics_service.clone())
            .with_runtime(None, feedback_model, Some("selected".to_string()))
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
        // live transport; that port lands with the Phase 4
        // runtime, so composition wires a no-op for now.
        let channel_managed = nod_server::channel_settings::managed_channel_environment(&env_get)
            .map_err(anyhow::Error::msg)
            .context("managed channel environment")?;
        let channel_verifier: std::sync::Arc<dyn nod_ports::ChannelSetupVerifier> =
            std::sync::Arc::new(nod_providers::ChatSdkSetupVerifier::new());
        let channel_service = std::sync::Arc::new(
            nod_server::channel_settings::ChannelSettings::new(
                pool.clone(),
                config.owner_id.clone(),
                state.vault_keys.clone(),
                channel_verifier,
                channel_managed,
                std::sync::Arc::new(nod_server::channel_settings::NoopApplyHook),
                None,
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
        // The hosted connection browser lands with Phase 5
        // web serving; until then the proxy runs browserless
        // and connect fails with upstream's no-browser error.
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
                None,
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
        let integration_base_url = config
            .public_url
            .clone()
            .unwrap_or_else(|| format!("http://{}:{}", config.host, config.port));
        let integrations_service = std::sync::Arc::new(
            nod_server::integrations::Integrations::new(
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
            .context("create integrations")?,
        );
        integrations_service
            .ready()
            .await
            .map_err(|error| anyhow::anyhow!("{error:?}"))
            .context("initialize integrations")?;
        state.integrations = Some(integrations_service);
        nod_server::analytics::sync_from_settings(
            &analytics_service,
            state.traces.as_deref(),
            pool,
            &config.owner_id,
        )
        .await;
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
            analytics_sink.clone(),
        )));
        // Shared memory curator over the configured model (Phase
        // 3b): reflection/skill preparation run against the real
        // provider once a connection is selected, and fail closed
        // until then. The
        // built-in skill catalog lands with the Phase 4 skill
        // library, so overlay validation sees an empty catalog.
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
        state.learned_skills = Some(std::sync::Arc::new(
            nod_server::learned_skills::LearnedSkills::new(
                memory_service,
                memory_curator.clone(),
                Vec::new(),
                env_redactor.clone(),
            ),
        ));
    }
    // Speech (checkpoint/1.19.0 Phase 2): vendor providers over
    // the model connections, assembled even without a database or
    // Models so the /api/speech routes are never half-registered;
    // credential getters answer None until connections exist.
    state.speech = Some(nod_server::speech::build_service(
        state.models.clone(),
        pool.clone(),
        config.owner_id.clone(),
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
    // Phase 4 Slice 1 turn registry: one `Arc` shared by the drain
    // worker, the lease sweep, and the stop endpoint (`AppState`).
    let mut turn_registry: Option<std::sync::Arc<nod_runtime::registry::TurnRegistry>> = None;
    if let Some(pool) = &pool {
        nod_server::db::initialize_database(pool, &config.owner_id)
            .await
            .context("initialize database")?;
        let registry = std::sync::Arc::new(nod_runtime::registry::TurnRegistry::new());
        state.turn_registry = Some(registry.clone());
        turn_registry = Some(registry.clone());
        let agent_factory = nod_server::thread::production_agent_factory(state.models.clone());
        let worker_shutdown = shutdown.clone();
        tokio::spawn(nod_server::thread::run_worker(
            pool.clone(),
            config.owner_id.clone(),
            state.events.clone(),
            state.wake.clone(),
            worker_shutdown,
            registry.clone(),
            agent_factory,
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
        // Phase 4 Slice 2: tasks/schedules over the in-schema job
        // store, backed by the real thread-layer runtime on the
        // caller's connection (transactional enqueue with
        // `(owner_id, source_id)` dedupe, registry-backed cancel).
        // One shared `Arc` serves both services, as before.
        let runtime_registry = turn_registry.clone().expect("turn registry created above");
        let runtime: std::sync::Arc<dyn nod_server::tasks::TaskRuntime> =
            std::sync::Arc::new(nod_server::tasks::ThreadTaskRuntime::new(
                config.owner_id.clone(),
                runtime_registry,
                state.wake.clone(),
                shutdown.clone(),
            ));
        let mut task_ports = nod_server::tasks::TaskPorts::default();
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
        state.tasks = Some(tasks_service);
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
                        apps: std::sync::Arc::new(NoApps),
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
        // and the triage heartbeat (handler lands with Phase 4
        // triage; jobs defer untouched until then).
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
        if let Some(memory_service) = &state.memory {
            let learning = std::sync::Arc::new(nod_server::memory_learning::MemoryLearning::new(
                pool.clone(),
                config.owner_id.clone(),
                memory_service.clone(),
                build_memory_curator(&state, pool.clone(), config.owner_id.clone()),
            ));
            let handler: std::sync::Arc<dyn nod_server::jobs::JobHandler> =
                std::sync::Arc::new(MemoryLearningJobHandler { learning });
            tokio::spawn(nod_server::jobs::run_worker(
                pool.clone(),
                "memory-maintenance".to_string(),
                None,
                handler,
                shutdown.clone(),
            ));
        }
        let deferred: std::sync::Arc<dyn nod_server::jobs::JobHandler> =
            std::sync::Arc::new(DeferredJobHandler);
        tokio::spawn(nod_server::jobs::run_worker(
            pool.clone(),
            "heartbeat".to_string(),
            None,
            deferred,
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

    let served = axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await;
    // Shutdown (plan §3.3, pin 12): signal every loop to stop and
    // cancel all registered turn tokens. An executor that has not
    // settled by process exit is abandoned here and failed as
    // stranded by `fail_stranded_at_startup` on the next boot —
    // the same outcome the pre-runtime loops already had.
    shutdown.store(true, std::sync::atomic::Ordering::SeqCst);
    if let Some(registry) = &turn_registry {
        registry.cancel_all();
    }
    served.context("serve HTTP")?;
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

/// Hourly memory maintenance job handler (upstream
/// `initializeMemoryLearning` work callback).
struct MemoryLearningJobHandler {
    learning: std::sync::Arc<nod_server::memory_learning::MemoryLearning>,
}

#[async_trait::async_trait]
impl nod_server::jobs::JobHandler for MemoryLearningJobHandler {
    async fn handle(
        &self,
        _job: &nod_server::jobs::Job,
    ) -> Result<(), nod_server::jobs::JobFailure> {
        self.learning
            .run()
            .await
            .map_err(|error| nod_server::jobs::JobFailure::Failed(error.to_string()))
    }
}

/// Placeholder handler for queues whose service lands in Phase 4:
/// jobs defer untouched instead of failing.
struct DeferredJobHandler;

#[async_trait::async_trait]
impl nod_server::jobs::JobHandler for DeferredJobHandler {
    async fn handle(
        &self,
        _job: &nod_server::jobs::Job,
    ) -> Result<(), nod_server::jobs::JobFailure> {
        Err(nod_server::jobs::JobFailure::Defer {
            until: nod_server::jobs::now_plus(300),
            message: "handler not yet ported (Rust migration, Phase 4)".to_string(),
        })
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

struct PreparationLimitImpl(sqlx::PgPool, String);

#[async_trait::async_trait]
impl nod_server::schedule_ideas::LimitReachedPort for PreparationLimitImpl {
    async fn limit_reached(&self) -> bool {
        match nod_server::ledger::preparation_limit(&self.0, &self.1).await {
            Ok(value) => value
                .get("reached")
                .and_then(serde_json::Value::as_bool)
                .unwrap_or(false),
            Err(error) => {
                tracing::error!(event = "preparation_limit_failed", error = %error, "preparation limit check failed");
                false
            }
        }
    }
}

struct NoApps;

#[async_trait::async_trait]
impl nod_server::schedule_ideas::AppsPort for NoApps {
    async fn apps(&self) -> Vec<String> {
        // Connected-app slugs land with the Phase 4 connection port.
        Vec::new()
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

/// Upstream triage heartbeat minute: sha256(ownerId)[0] % 5.
fn heartbeat_minute_for(owner_id: &str) -> u8 {
    use sha2::Digest;
    let digest = sha2::Sha256::digest(owner_id.as_bytes());
    digest[0] % 5
}
