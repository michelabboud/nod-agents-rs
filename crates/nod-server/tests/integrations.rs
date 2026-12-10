//! Integrations service flow test over a disposable
//! Postgres with a fake Composio provider (no live calls).
//!
//! Ignored by default: needs a throwaway Postgres. Run with:
//! `TEST_DATABASE_URL=postgresql://nod:nod-local@127.0.0.1:54329/nod cargo test -p nod-server --test integrations -- --ignored`

use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use axum::body::Body;
use axum::http::{Request, StatusCode};
use nod_ports::{
    CallbackOutcome, InspectOutcome, IntegrationAuthorization, IntegrationError,
    IntegrationProvider, IntegrationServiceInfo, ReconnectAuthorization,
};
use nod_server::events::EventBus;
use nod_server::integrations::Integrations;
use nod_server::{AppState, router};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use sqlx::PgPool;
use sqlx::postgres::PgPoolOptions;
use tower::ServiceExt;
use uuid::Uuid;

#[derive(Default)]
struct FakeProvider {
    delete_calls: Mutex<Vec<String>>,
    inspect: Mutex<Option<InspectOutcome>>,
    parse_account_id: Mutex<Option<String>>,
}

impl FakeProvider {
    fn default_inspect(&self) -> InspectOutcome {
        self.inspect
            .lock()
            .unwrap()
            .clone()
            .unwrap_or_else(|| InspectOutcome {
                active: true,
                service: "gmail".to_string(),
                account_name: Some("Ada".to_string()),
                account_email: Some("ada@example.com".to_string()),
                auth_config_id: Some("acfg-1".to_string()),
            })
    }
}

#[async_trait::async_trait]
impl IntegrationProvider for FakeProvider {
    fn id(&self) -> &str {
        "composio"
    }
    fn configured(&self) -> bool {
        true
    }
    fn configuration_id(&self) -> Option<String> {
        Some("cfg-1".to_string())
    }
    fn owns_connection_url(&self, url: &str) -> bool {
        url.starts_with("https://provider.example.com/")
    }
    fn supported_services(&self) -> Vec<String> {
        vec!["gmail".to_string(), "slack".to_string()]
    }
    async fn list_services(&self) -> Result<Vec<IntegrationServiceInfo>, IntegrationError> {
        Ok(vec![IntegrationServiceInfo {
            slug: "gmail".to_string(),
            name: "Gmail".to_string(),
            description: "Mail".to_string(),
            logo_url: None,
            categories: None,
        }])
    }
    async fn authorize(
        &self,
        _owner_id: &str,
        _service: &str,
        _callback_url: &str,
    ) -> Result<IntegrationAuthorization, IntegrationError> {
        Ok(IntegrationAuthorization {
            account_id: "pending-1".to_string(),
            url: "https://provider.example.com/auth".to_string(),
            verification_secret: Some("verifier-1".to_string()),
        })
    }
    async fn parse_callback(
        &self,
        query: &Value,
        pending: Option<&nod_ports::PendingCallback>,
    ) -> Result<CallbackOutcome, IntegrationError> {
        let state = query
            .get("state")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        Ok(CallbackOutcome {
            state,
            account_id: self
                .parse_account_id
                .lock()
                .unwrap()
                .clone()
                .unwrap_or_else(|| {
                    query
                        .get("accountId")
                        .and_then(Value::as_str)
                        .unwrap_or("acct-1")
                        .to_string()
                }),
            pending_account_id: pending.and_then(|pending| {
                (!pending.account_id.is_empty()).then(|| pending.account_id.clone())
            }),
            success: match query.get("success") {
                Some(Value::Bool(flag)) => *flag,
                Some(Value::String(text)) => text == "true",
                _ => false,
            },
        })
    }
    async fn inspect_account(
        &self,
        _id: &str,
        _owner_id: &str,
        _verify_owner: bool,
    ) -> Result<InspectOutcome, IntegrationError> {
        Ok(self.default_inspect())
    }
    fn supports_reconnect(&self, service: &str) -> bool {
        service == "gmail"
    }
    async fn reconnect_account(
        &self,
        _owner_id: &str,
        _service: &str,
        _account_id: &str,
        _callback_url: &str,
    ) -> Result<ReconnectAuthorization, IntegrationError> {
        Ok(ReconnectAuthorization {
            account_id: "pending-2".to_string(),
            url: "https://provider.example.com/reauth".to_string(),
            verification_secret: Some("verifier-2".to_string()),
            auth_config_id: "acfg-2".to_string(),
        })
    }
    async fn delete_account(
        &self,
        id: &str,
        _owner_id: Option<&str>,
    ) -> Result<(), IntegrationError> {
        self.delete_calls.lock().unwrap().push(id.to_string());
        Ok(())
    }
}

async fn setup() -> (PgPool, String, Arc<Integrations>, Arc<FakeProvider>) {
    let url = std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL is set");
    let pool = PgPoolOptions::new()
        .connect(&url)
        .await
        .expect("connect to disposable Postgres");
    let owner = format!("integrations-test-{}", Uuid::new_v4());
    nod_server::db::initialize_database(&pool, &owner)
        .await
        .expect("initialize full schema");
    let fake = Arc::new(FakeProvider::default());
    let provider: Arc<dyn IntegrationProvider> = fake.clone();
    let service = Arc::new(
        Integrations::new(
            pool.clone(),
            owner.clone(),
            provider,
            "http://localhost:3000".to_string(),
            false,
            EventBus::new(),
            None,
            None,
            None,
        )
        .expect("integrations service"),
    );
    (pool, owner, service, fake)
}

fn sha256_hex(text: &str) -> String {
    Sha256::digest(text.as_bytes())
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

async fn insert_connected(
    pool: &PgPool,
    owner: &str,
    slug: &str,
    account_id: &str,
    email: Option<&str>,
) -> Uuid {
    sqlx::query_scalar(
        "INSERT INTO app_connections \
         (owner_id,slug,account_id,account_email,account_name,account_active,provider_id,configuration_id) \
         VALUES ($1,$2,$3,$4,'Ada',true,'composio','cfg-1') RETURNING id",
    )
    .bind(owner)
    .bind(slug)
    .bind(account_id)
    .bind(email)
    .fetch_one(pool)
    .await
    .expect("insert connected row")
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn connect_creates_pending_row_and_rejects_while_finishing() {
    let (pool, owner, service, _fake) = setup().await;
    let (url, attempt) = service
        .connect("gmail", "desktop", None, None)
        .await
        .expect("connect");
    assert_eq!(url, "https://provider.example.com/auth");
    let nonce = attempt.expect("desktop attempt returned");
    let pending_account: Option<String> = sqlx::query_scalar(
        "SELECT pending_account_id FROM app_connections WHERE owner_id=$1 AND slug='gmail'",
    )
    .bind(&owner)
    .fetch_one(&pool)
    .await
    .expect("pending row");
    assert_eq!(pending_account.as_deref(), Some("pending-1"));
    let callback_hash: Option<String> = sqlx::query_scalar(
        "SELECT callback_hash FROM app_connections WHERE owner_id=$1 AND slug='gmail'",
    )
    .bind(&owner)
    .fetch_one(&pool)
    .await
    .expect("pending row");
    assert_eq!(callback_hash.as_deref(), Some(sha256_hex(&nonce).as_str()));

    // Claim the callback, then a second connect is rejected.
    sqlx::query(
        "UPDATE app_connections SET callback_claim_id='claim-x' WHERE owner_id=$1 AND slug='gmail'",
    )
    .bind(&owner)
    .execute(&pool)
    .await
    .expect("claim row");
    let error = service
        .connect("gmail", "apps", None, None)
        .await
        .expect_err("finishing connect must fail");
    assert_eq!(error.status_code, 409);
    assert!(error.message.contains("finishing"));
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn disconnect_revokes_calls_provider_and_deletes_row() {
    let (pool, owner, service, fake) = setup().await;
    let id = insert_connected(&pool, &owner, "gmail", "acct-1", Some("ada@example.com")).await;
    service
        .disconnect("gmail", &id.to_string())
        .await
        .expect("disconnect");
    assert!(
        fake.delete_calls
            .lock()
            .unwrap()
            .iter()
            .any(|call| call == "acct-1")
    );
    let remaining: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM app_connections WHERE owner_id=$1 AND slug='gmail'",
    )
    .bind(&owner)
    .fetch_one(&pool)
    .await
    .expect("count rows");
    assert_eq!(remaining, 0);
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn ten_connected_accounts_limit() {
    let (pool, owner, service, _fake) = setup().await;
    for index in 0..10 {
        insert_connected(
            &pool,
            &owner,
            "gmail",
            &format!("acct-{index}"),
            Some("ada@example.com"),
        )
        .await;
    }
    let error = service
        .connect("gmail", "apps", None, None)
        .await
        .expect_err("eleventh account must fail");
    assert_eq!(error.status_code, 409);
    assert!(error.message.contains("ten connected accounts"));
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn retired_notion_mcp_lists_as_reconnect_required() {
    let (pool, owner, service, _fake) = setup().await;
    insert_connected(&pool, &owner, "notion_mcp", "acct-n", None).await;
    let listed = service.list(false).await.expect("list");
    let entry = listed
        .iter()
        .find(|entry| entry.slug == "notion_mcp")
        .expect("retired entry");
    assert_eq!(entry.status, "disconnected");
    assert_eq!(entry.reconnect_required, Some(true));
    let error = service
        .connect("notion_mcp", "apps", None, None)
        .await
        .expect_err("retired connect must fail");
    assert!(error.message.contains("older Notion MCP"));
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn abandon_setup_clears_pending_once() {
    let (pool, owner, service, _fake) = setup().await;
    service
        .connect("gmail", "desktop", None, None)
        .await
        .expect("connect");
    let link_hash: Option<String> = sqlx::query_scalar(
        "SELECT setup_link_hash FROM app_connections WHERE owner_id=$1 AND slug='gmail'",
    )
    .bind(&owner)
    .fetch_one(&pool)
    .await
    .expect("pending row");
    let link_hash = link_hash.expect("link hash saved");
    assert!(
        service
            .abandon_setup(&link_hash, "cancelled")
            .await
            .expect("abandon")
    );
    assert!(
        !service
            .abandon_setup(&link_hash, "cancelled")
            .await
            .expect("abandon again")
    );
    let remaining: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM app_connections WHERE owner_id=$1 AND slug='gmail' AND callback_hash IS NOT NULL",
    )
    .bind(&owner)
    .fetch_one(&pool)
    .await
    .expect("pending rows");
    assert_eq!(remaining, 0);
}

async fn request_json(
    app: &axum::Router,
    method: &str,
    uri: &str,
    body: Option<Value>,
) -> (StatusCode, axum::http::HeaderMap, Value) {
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
    let headers = response.headers().clone();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let value: Value = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).unwrap_or(Value::Null)
    };
    (status, headers, value)
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn callback_route_completes_and_setup_status_reports() {
    let (pool, owner, service, _fake) = setup().await;
    let mut state = AppState::new(
        Some(pool.clone()),
        nod_shared::Configuration::default(),
        PathBuf::from("dist/web"),
    );
    state.owner_id.clone_from(&owner);
    state.integrations = Some(service.clone());
    let app = router(state);

    // Connect through the route (desktop return yields the attempt).
    let (status, _headers, body) = request_json(
        &app,
        "POST",
        "/api/apps/gmail/connect",
        Some(json!({ "returnTo": "desktop" })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "connect body: {body}");
    let nonce = body["attempt"].as_str().expect("attempt").to_string();
    let link_hash_row: Option<String> = sqlx::query_scalar(
        "SELECT setup_link_hash FROM app_connections WHERE owner_id=$1 AND slug='gmail'",
    )
    .bind(&owner)
    .fetch_one(&pool)
    .await
    .expect("pending row");
    let hash = link_hash_row.expect("link hash saved");

    // Setup-status reports the pending app as available.
    let (status, _headers, body) = request_json(
        &app,
        "POST",
        "/api/apps/setup-status",
        Some(json!({ "hashes": [hash] })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "setup-status body: {body}");
    assert_eq!(body["completed"], json!([]));
    assert_eq!(body["apps"][0]["available"], true);
    assert_eq!(body["apps"][0]["slug"], "gmail");

    // Callback completes the connection and redirects.
    let callback_uri = format!("/api/apps/callback?state={nonce}&accountId=acct-1&success=true");
    let (status, headers, _body) = request_json(&app, "GET", &callback_uri, None).await;
    assert_eq!(status, StatusCode::FOUND, "callback status");
    let location = headers
        .get(axum::http::header::LOCATION)
        .expect("location header")
        .to_str()
        .unwrap()
        .to_string();
    assert!(
        location.contains("connection=connected"),
        "location: {location}"
    );
    assert!(location.contains("service=gmail"), "location: {location}");

    // Setup-status now reports the hash completed.
    let (status, _headers, body) = request_json(
        &app,
        "POST",
        "/api/apps/setup-status",
        Some(json!({ "hashes": [hash] })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["completed"], json!([hash]));

    // List shows the connected account.
    let (status, _headers, body) = request_json(&app, "GET", "/api/apps", None).await;
    assert_eq!(status, StatusCode::OK, "list body: {body}");
    let gmail = body
        .as_array()
        .expect("list array")
        .iter()
        .find(|entry| entry["slug"] == "gmail")
        .expect("gmail entry");
    assert_eq!(gmail["status"], "connected");
    assert_eq!(gmail["accountId"], "acct-1");

    // Replaying the callback resolves as expired, not connected.
    let (status, headers, _body) = request_json(&app, "GET", &callback_uri, None).await;
    assert_eq!(status, StatusCode::FOUND);
    let location = headers
        .get(axum::http::header::LOCATION)
        .expect("location header")
        .to_str()
        .unwrap()
        .to_string();
    assert!(
        location.contains("connection=expired"),
        "location: {location}"
    );
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn reconnect_route_completes_with_same_account() {
    let (pool, owner, service, fake) = setup().await;
    let id = insert_connected(&pool, &owner, "gmail", "acct-1", Some("ada@example.com")).await;
    let mut state = AppState::new(
        Some(pool.clone()),
        nod_shared::Configuration::default(),
        PathBuf::from("dist/web"),
    );
    state.owner_id.clone_from(&owner);
    state.integrations = Some(service.clone());
    let app = router(state);

    let (status, _headers, body) = request_json(
        &app,
        "POST",
        "/api/apps/gmail/connect",
        Some(json!({
            "returnTo": "desktop",
            "connectionId": id.to_string(),
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "reconnect body: {body}");
    assert_eq!(body["account"]["email"], "ada@example.com");
    let nonce = body["attempt"].as_str().expect("attempt").to_string();
    *fake.inspect.lock().unwrap() = Some(InspectOutcome {
        active: true,
        service: "gmail".to_string(),
        account_name: Some("Ada".to_string()),
        account_email: Some("ada@example.com".to_string()),
        auth_config_id: Some("acfg-2".to_string()),
    });

    let callback_uri = format!("/api/apps/callback?state={nonce}&accountId=acct-1&success=true");
    let (status, headers, _body) = request_json(&app, "GET", &callback_uri, None).await;
    assert_eq!(status, StatusCode::FOUND);
    let location = headers
        .get(axum::http::header::LOCATION)
        .expect("location header")
        .to_str()
        .unwrap()
        .to_string();
    assert!(
        location.contains("connection=connected"),
        "location: {location}"
    );
    // The reconnect path never deletes the provider account.
    assert!(fake.delete_calls.lock().unwrap().is_empty());
}
