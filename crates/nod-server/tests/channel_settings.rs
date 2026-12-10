//! Phase 3e channel-settings flow test over a disposable
//! Postgres.
//!
//! Ignored by default: needs a throwaway Postgres. Run with:
//! `TEST_DATABASE_URL=postgresql://nod:nod-local@127.0.0.1:54329/nod cargo test -p nod-server --test channel_settings -- --ignored`
//! The setup verifier is a stub — no live Telegram/WhatsApp
//! calls. Synthetic pairing codes only.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use axum::body::Body;
use axum::http::{Request, StatusCode};
use nod_ports::{
    ChannelProvider, ChannelSetupConfiguration, ChannelSetupFailure, ChannelSetupSummary,
    ChannelSetupVerifier,
};
use nod_server::channel_settings::{ChannelApplyHook, ChannelSettings, PairingRequest};
use nod_server::{AppState, router};
use serde_json::{Value, json};
use sqlx::postgres::PgPoolOptions;
use tower::ServiceExt;
use uuid::Uuid;

struct StubVerifier {
    calls: Arc<Mutex<Vec<String>>>,
}

#[async_trait::async_trait]
impl ChannelSetupVerifier for StubVerifier {
    fn supports_register(&self) -> bool {
        true
    }

    async fn verify(
        &self,
        provider: ChannelProvider,
        _input: &Value,
    ) -> Result<ChannelSetupConfiguration, ChannelSetupFailure> {
        self.calls
            .lock()
            .unwrap()
            .push(format!("verify:{provider:?}"));
        let mut environment = BTreeMap::new();
        let mut summary = ChannelSetupSummary::new(provider, true);
        match provider {
            ChannelProvider::Telegram => {
                environment.insert("TELEGRAM_ENABLED".to_string(), "true".to_string());
                environment.insert("TELEGRAM_BOT_TOKEN".to_string(), "123:abc".to_string());
                environment.insert("TELEGRAM_ALLOWED_USER_ID".to_string(), String::new());
                environment.insert(
                    "TELEGRAM_WEBHOOK_SECRET_TOKEN".to_string(),
                    "0123456789abcdef0123456789abcdef0123456789ab".to_string(),
                );
                environment.insert("TELEGRAM_MODE".to_string(), "polling".to_string());
                summary.account_name = Some("Test Bot".to_string());
                summary.account_handle = Some("@testbot".to_string());
                summary.mode = Some("polling".to_string());
            }
            ChannelProvider::Whatsapp => {
                environment.insert("WHATSAPP_ENABLED".to_string(), "true".to_string());
                environment.insert("WHATSAPP_MODE".to_string(), "cloud".to_string());
                environment.insert("WHATSAPP_POLICY_CONFIRMED".to_string(), "true".to_string());
                environment.insert("WHATSAPP_ACCESS_TOKEN".to_string(), "tok".to_string());
                environment.insert("WHATSAPP_APP_SECRET".to_string(), "secret".to_string());
                environment.insert("WHATSAPP_PHONE_NUMBER_ID".to_string(), "109876".to_string());
                environment.insert(
                    "WHATSAPP_ALLOWED_NUMBER".to_string(),
                    "4915112345678".to_string(),
                );
                environment.insert("WHATSAPP_VERIFY_TOKEN".to_string(), "verify".to_string());
                summary.account_handle = Some("+4915112345678".to_string());
                summary.mode = Some("webhook".to_string());
                summary.webhook_status = Some("manual_setup".to_string());
            }
        }
        Ok(ChannelSetupConfiguration {
            environment,
            summary,
        })
    }

    async fn register(
        &self,
        provider: ChannelProvider,
        _configuration: &ChannelSetupConfiguration,
    ) -> Result<(), ChannelSetupFailure> {
        self.calls
            .lock()
            .unwrap()
            .push(format!("register:{provider:?}"));
        Ok(())
    }

    async fn unregister(
        &self,
        provider: ChannelProvider,
        _environment: &BTreeMap<String, String>,
    ) -> Result<(), ChannelSetupFailure> {
        self.calls
            .lock()
            .unwrap()
            .push(format!("unregister:{provider:?}"));
        Ok(())
    }
}

struct RecordingApply {
    envs: Arc<Mutex<Vec<BTreeMap<String, String>>>>,
}

#[async_trait::async_trait]
impl ChannelApplyHook for RecordingApply {
    async fn apply(
        &self,
        environment: BTreeMap<String, String>,
    ) -> Result<(), nod_server::channel_settings::ChannelSettingsError> {
        self.envs.lock().unwrap().push(environment);
        Ok(())
    }
}

async fn request(
    app: &axum::Router,
    method: &str,
    uri: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let mut builder = Request::builder().method(method).uri(uri);
    let payload = match &body {
        Some(value) => {
            builder = builder.header("content-type", "application/json");
            Body::from(value.to_string())
        }
        None => Body::empty(),
    };
    let response = app
        .clone()
        .oneshot(builder.body(payload).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let value: Value = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).unwrap_or(Value::Null)
    };
    (status, value)
}

fn pairing_request(code: &str) -> PairingRequest {
    PairingRequest {
        channel_id: "telegram".to_string(),
        sender_id: "12345".to_string(),
        sender_name: "Ada Lovelace".to_string(),
        sender_username: Some("ada".to_string()),
        account_id: "123".to_string(),
        message_id: "7".to_string(),
        thread_id: "telegram:12345".to_string(),
        code: code.to_string(),
    }
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn channel_settings_lifecycle_and_routes() {
    let url = std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL is set");
    let pool = PgPoolOptions::new()
        .connect(&url)
        .await
        .expect("connect to disposable Postgres");
    let owner = format!("channel-settings-test-{}", Uuid::new_v4());
    nod_server::db::initialize_database(&pool, &owner)
        .await
        .expect("initialize full schema");

    // Fixed env test key, as in phase1: the disposable database
    // already holds rows sealed under it, and the vault key
    // verifier refuses a fresh key while sealed data exists.
    let inner: Arc<dyn nod_ports::CredentialKeyStore> = Arc::new(nod_server::vault::EnvKeyStore {
        value: Some("BwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwc=".to_string()),
    });
    let checked = Arc::new(nod_server::vault::CheckedKeyStore::new(
        inner,
        pool.clone(),
        owner.clone(),
    ));

    let verifier_calls = Arc::new(Mutex::new(Vec::new()));
    let applied_envs = Arc::new(Mutex::new(Vec::new()));
    let service = Arc::new(
        ChannelSettings::new(
            pool.clone(),
            owner.clone(),
            Some(checked),
            Arc::new(StubVerifier {
                calls: verifier_calls.clone(),
            }),
            BTreeMap::new(),
            Arc::new(RecordingApply {
                envs: applied_envs.clone(),
            }),
            None,
        )
        .expect("channel settings service"),
    );
    service
        .initialize()
        .await
        .expect("initialize channel settings");

    let mut state = AppState::new(
        Some(pool.clone()),
        nod_shared::Configuration::default(),
        PathBuf::from("dist/web"),
    );
    state.channel_settings = Some(service.clone());
    let app = router(state);

    // Connect Telegram: pairing is issued because the verified
    // configuration has no allowed user yet.
    let (status, body) = request(
        &app,
        "PUT",
        "/api/channel-settings/telegram",
        Some(json!({ "botToken": "123:abc" })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert_eq!(body["channel"]["mode"], "polling");
    assert!(body["channel"]["pairingExpiresAt"].as_str().is_some());
    let pairing_url = body["pairingUrl"]
        .as_str()
        .expect("pairing url")
        .to_string();
    assert!(
        pairing_url.starts_with("https://t.me/testbot?start="),
        "{pairing_url}"
    );
    let code = pairing_url.rsplit('=').next().unwrap().to_string();
    assert!(!applied_envs.lock().unwrap().is_empty());

    // Wrong code is refused; the issued code pairs the owner.
    assert!(
        !service
            .pair(&pairing_request("wrong-code-wrong-code-1"))
            .await
            .expect("pair attempt")
    );
    assert!(service.pair(&pairing_request(&code)).await.expect("pair"));

    let (status, body) = request(&app, "GET", "/api/channel-settings", None).await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert_eq!(body["ready"], true);
    let telegram = body["channels"]
        .as_array()
        .unwrap()
        .iter()
        .find(|channel| channel["provider"] == "telegram")
        .expect("telegram summary")
        .clone();
    assert_eq!(telegram["allowedUserId"], "12345");
    assert_eq!(telegram["pairedUser"], "Ada Lovelace");
    assert_eq!(telegram["pairedUsername"], "ada");
    assert!(telegram.get("pairingExpiresAt").is_none_or(Value::is_null));

    let environment = service.environment().await.expect("environment");
    assert_eq!(
        environment
            .get("TELEGRAM_ALLOWED_USER_ID")
            .map(String::as_str),
        Some("12345")
    );
    assert!(
        environment.keys().all(|key| !key.contains("_PAIRING_")),
        "pairing keys must be consumed: {environment:?}"
    );

    // WhatsApp cloud summary flows through the same routes.
    let (status, body) = request(
        &app,
        "PUT",
        "/api/channel-settings/whatsapp",
        Some(json!({ "fake": "cloud input" })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert_eq!(body["channel"]["webhookStatus"], "manual_setup");

    // Reconnect on a configured channel succeeds (apply runs).
    let (status, body) = request(
        &app,
        "POST",
        "/api/channel-settings/whatsapp/reconnect",
        Some(json!({})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");

    // Disconnect Telegram: disabled, and the environment
    // reports it disabled.
    let (status, body) = request(&app, "DELETE", "/api/channel-settings/telegram", None).await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert_eq!(body["channel"]["enabled"], false);
    let environment = service.environment().await.expect("environment");
    assert_eq!(
        environment.get("TELEGRAM_ENABLED").map(String::as_str),
        Some("false")
    );
    assert!(
        verifier_calls
            .lock()
            .unwrap()
            .iter()
            .any(|call| call == "unregister:Telegram")
    );

    // Reconnect while disabled is a pairing_unavailable 400.
    let (status, body) = request(
        &app,
        "POST",
        "/api/channel-settings/telegram/reconnect",
        Some(json!({})),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "body: {body}");
    assert!(
        body["error"]
            .as_str()
            .unwrap_or_default()
            .contains("no longer available")
    );

    // Unknown providers are validation failures.
    let (status, _) = request(&app, "PUT", "/api/channel-settings/slack", Some(json!({}))).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // Restarting pairing issues a fresh code.
    let (status, body) = request(
        &app,
        "PUT",
        "/api/channel-settings/telegram",
        Some(json!({ "botToken": "123:abc" })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    let (status, body) = request(
        &app,
        "POST",
        "/api/channel-settings/telegram/pairing",
        Some(json!({})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    let restarted_url = body["pairingUrl"].as_str().expect("restart pairing url");
    assert_ne!(restarted_url, pairing_url);
}
