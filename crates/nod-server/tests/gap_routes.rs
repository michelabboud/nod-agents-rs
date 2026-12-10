//! Tier-2 HTTP tests for the remaining server GAP routes
//! (prepared, channels, usage/work, trust/export, and the
//! discovered-connections HTTP surface) over a disposable
//! Postgres. Ignored by default: needs a throwaway Postgres.
//! Run with:
//! `TEST_DATABASE_URL=postgresql://nod:nod-local@127.0.0.1:54329/nod cargo test -p nod-server --test gap_routes -- --ignored`
//! All fixtures are synthetic rows in the test database.

use std::path::PathBuf;
use std::sync::Arc;

use axum::body::Body;
use axum::http::{HeaderMap, Request, StatusCode};
use nod_server::{AppState, EventBus, router};
use serde_json::{Value, json};
use sqlx::PgPool;
use sqlx::postgres::PgPoolOptions;
use tower::ServiceExt;
use uuid::Uuid;

const TEST_KEY: &str = "BwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwc=";

async fn setup(owner_prefix: &str) -> (PgPool, String) {
    let url = std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL is set");
    let pool = PgPoolOptions::new()
        .connect(&url)
        .await
        .expect("connect to disposable Postgres");
    let owner = format!("{owner_prefix}-{}", Uuid::new_v4());
    nod_server::db::initialize_database(&pool, &owner)
        .await
        .expect("initialize schema");
    (pool, owner)
}

fn checked_keys(pool: &PgPool, owner: &str) -> Arc<nod_server::vault::CheckedKeyStore> {
    Arc::new(nod_server::vault::CheckedKeyStore::new(
        Arc::new(nod_server::vault::EnvKeyStore {
            value: Some(TEST_KEY.to_string()),
        }),
        pool.clone(),
        owner.to_string(),
    ))
}

fn bare_state(pool: &PgPool, owner: &str) -> AppState {
    let mut state = AppState::new(
        Some(pool.clone()),
        nod_shared::Configuration::default(),
        PathBuf::from("dist/web"),
    );
    state.owner_id = owner.to_string();
    state.vault_keys = Some(checked_keys(pool, owner));
    state
}

async fn request_raw(
    app: &axum::Router,
    method: &str,
    uri: &str,
    body: Option<Value>,
) -> (StatusCode, HeaderMap, String) {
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
    (status, headers, String::from_utf8_lossy(&bytes).to_string())
}

async fn request_json(
    app: &axum::Router,
    method: &str,
    uri: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let (status, _headers, text) = request_raw(app, method, uri, body).await;
    let value: Value = if text.is_empty() {
        Value::Null
    } else {
        serde_json::from_str(&text).unwrap_or(Value::Null)
    };
    (status, value)
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn prepared_issue_freshness_and_ownership() {
    let (pool, owner) = setup("gap-prepared").await;
    let issue_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO proactive_sources(owner_id,source_id,label,status,revision) \
         VALUES($1,'sr1','Source','ok','rev1')",
    )
    .bind(&owner)
    .execute(&pool)
    .await
    .expect("seed source");
    sqlx::query(
        "INSERT INTO proactive_issues(id,owner_id,identity,proposal,sources,state,policy) \
         VALUES($1,$2,'identity-1',$3,$4,'open','test')",
    )
    .bind(issue_id)
    .bind(&owner)
    .bind(json!({
        "matterKey": "visa", "primary": {"sourceId": "sr1"}, "category": "admin",
        "title": "Renew the permit", "summary": "s", "benefit": "b",
        "delayCost": "d", "draft": "dr", "unknowns": [], "impact": "i",
        "deadline": "2026-01-01",
    }))
    .bind(json!([{ "sourceId": "sr1", "revision": "rev1", "label": "Source" }]))
    .execute(&pool)
    .await
    .expect("seed issue");
    let app = router(bare_state(&pool, &owner));
    let (status, body) =
        request_json(&app, "GET", &format!("/api/prepared/{issue_id}"), None).await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert_eq!(body["title"], "Renew the permit");
    assert_eq!(body["url"], format!("/prepared/{issue_id}"));
    assert_eq!(body["sources"][0]["sourceId"], "sr1");
    assert!(body["sources"][0].get("revision").is_none());
    assert_eq!(body["nextCheck"], Value::Null);

    let (status, _) = request_json(
        &app,
        "GET",
        &format!("/api/prepared/{}", Uuid::new_v4()),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    let (status, _) = request_json(&app, "GET", "/api/prepared/not-a-uuid", None).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // Another owner cannot see the issue.
    let other = router(bare_state(&pool, "gap-prepared-other"));
    let (status, _) = request_json(&other, "GET", &format!("/api/prepared/{issue_id}"), None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    // A bumped source revision makes the row stale.
    sqlx::query("UPDATE proactive_sources SET revision='rev2' WHERE owner_id=$1")
        .bind(&owner)
        .execute(&pool)
        .await
        .expect("bump revision");
    let (status, body) =
        request_json(&app, "GET", &format!("/api/prepared/{issue_id}"), None).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "body: {body}");
    assert_eq!(body["error"], "This prepared work is unavailable.");
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn channels_disabled_with_counts() {
    let (pool, owner) = setup("gap-channels").await;
    let source_id = format!("src-{}", Uuid::new_v4());
    sqlx::query(
        "INSERT INTO channel_inbox(source_id,provider,account_id,sender_id,thread_id,text,received_at,owner_id,channel,state) \
         VALUES($2,'telegram','123','999','t1','hello',now(),$1,'telegram:999','pending')",
    )
    .bind(&owner)
    .bind(&source_id)
    .execute(&pool)
    .await
    .expect("seed inbox");
    sqlx::query("INSERT INTO channel_outbox(message_id,source_id,state) VALUES($1,$2,'sent')")
        .bind(Uuid::new_v4())
        .bind(&source_id)
        .execute(&pool)
        .await
        .expect("seed outbox");
    let app = router(bare_state(&pool, &owner));
    let (status, body) = request_json(&app, "GET", "/api/channels", None).await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert_eq!(body["error"], Value::Null);
    let channels = body["channels"].as_array().expect("channels");
    assert_eq!(channels.len(), 2);
    let telegram = channels
        .iter()
        .find(|c| c["provider"] == "telegram")
        .expect("telegram");
    assert_eq!(telegram["status"], "disabled");
    assert_eq!(telegram["missing"], json!([]));
    assert_eq!(telegram["ownerLinked"], false);
    assert_eq!(telegram["lastMessageAt"], Value::Null);
    assert_eq!(body["inbox"], json!([{ "state": "pending", "count": 1 }]));
    assert_eq!(body["deliveries"], json!([{ "state": "sent", "count": 1 }]));
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn work_usage_chat_lane_within_30_days() {
    let (pool, owner) = setup("gap-usage").await;
    let thread_id = Uuid::new_v4();
    let turn_id = Uuid::new_v4();
    sqlx::query("INSERT INTO threads(id,owner_id) VALUES($1,$2)")
        .bind(thread_id)
        .bind(&owner)
        .execute(&pool)
        .await
        .expect("seed thread");
    sqlx::query(
        "INSERT INTO turns(id,owner_id,thread_id,session_id,source,prompt,status) \
         VALUES($1,$2,$3,$3,'user','hello','succeeded')",
    )
    .bind(turn_id)
    .bind(&owner)
    .bind(thread_id)
    .execute(&pool)
    .await
    .expect("seed turn");
    let details = |input: i64, output: i64| {
        json!({
            "category": "agent", "model": "m1",
            "inputTokens": input, "outputTokens": output,
            "cacheReadTokens": 0, "cacheWriteTokens": 0, "cacheWrite1hTokens": 0,
        })
    };
    sqlx::query(
        "INSERT INTO model_usage(id,owner_id,turn_id,cost_usd,created_at,details) \
         VALUES($4,$1,$2,0.5,now(),$3::jsonb)",
    )
    .bind(&owner)
    .bind(turn_id)
    .bind(details(100, 10))
    .bind(format!("gap-u1-{}", Uuid::new_v4()))
    .execute(&pool)
    .await
    .expect("seed fresh usage");
    sqlx::query(
        "INSERT INTO model_usage(id,owner_id,turn_id,cost_usd,created_at,details) \
         VALUES($4,$1,$2,9.9,now()-interval '31 days',$3::jsonb)",
    )
    .bind(&owner)
    .bind(turn_id)
    .bind(details(999, 999))
    .bind(format!("gap-u2-{}", Uuid::new_v4()))
    .execute(&pool)
    .await
    .expect("seed old usage");
    let app = router(bare_state(&pool, &owner));
    let (status, body) = request_json(&app, "GET", "/api/usage/work", None).await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert_eq!(body["lanes"]["chat"]["input"], 100);
    assert_eq!(body["lanes"]["chat"]["agentUsd"], 0.5);
    assert_eq!(body["lanes"]["schedule"]["input"], 0);
    assert_eq!(body["schedules"], json!({}));
    assert_eq!(body["tasks"], json!({}));
    assert_eq!(body["own"], json!([]));
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn trust_export_csv_with_vault_rows() {
    let (pool, owner) = setup("gap-export").await;
    let thread_id = Uuid::new_v4();
    let turn_id = Uuid::new_v4();
    sqlx::query("INSERT INTO threads(id,owner_id) VALUES($1,$2)")
        .bind(thread_id)
        .bind(&owner)
        .execute(&pool)
        .await
        .expect("seed thread");
    sqlx::query(
        "INSERT INTO turns(id,owner_id,thread_id,session_id,source,prompt,status,finished_at) \
         VALUES($1,$2,$3,$3,'user','Please file my taxes','succeeded',now())",
    )
    .bind(turn_id)
    .bind(&owner)
    .bind(thread_id)
    .execute(&pool)
    .await
    .expect("seed turn");
    sqlx::query(
        "INSERT INTO model_usage(id,owner_id,turn_id,cost_usd,details) \
         VALUES($4,$1,$2,0.25,$3::jsonb)",
    )
    .bind(&owner)
    .bind(turn_id)
    .bind(json!({ "category": "agent", "model": "m1", "inputTokens": 5, "outputTokens": 2 }))
    .bind(format!("gap-exp-1-{}", Uuid::new_v4()))
    .execute(&pool)
    .await
    .expect("seed usage");
    sqlx::query(
        "INSERT INTO vault_activity(id,owner_id,at,action,origin,item_kind,task,reason) \
         VALUES($1,$2,now()-interval '1 hour','reveal','https://www.bank.example.com','login','File taxes','asked')",
    )
    .bind(Uuid::new_v4())
    .bind(&owner)
    .execute(&pool)
    .await
    .expect("seed vault activity");
    let days: (String, String) = sqlx::query_as(
        "SELECT to_char(now()-interval '1 day','YYYY-MM-DD'), to_char(now(),'YYYY-MM-DD')",
    )
    .fetch_one(&pool)
    .await
    .expect("dates");
    let app = router(bare_state(&pool, &owner));
    let uri = format!("/api/trust/export?from={}&to={}", days.0, days.1);
    let (status, headers, text) = request_raw(&app, "GET", &uri, None).await;
    assert_eq!(status, StatusCode::OK, "body: {text}");
    let content_type = headers
        .get("content-type")
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default()
        .to_string();
    assert!(content_type.contains("text/csv"), "{content_type}");
    let disposition = headers
        .get("content-disposition")
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default()
        .to_string();
    assert!(disposition.contains("nod-activity-"), "{disposition}");
    assert!(
        text.starts_with("\u{feff}Time (UTC),Request,Source,Kind,Step,Detail,Allowed by,Cost (USD),Command,Exit code,State,Output\r\n"),
        "unexpected head: {:?}", text.chars().take(120).collect::<String>()
    );
    let vault_at = text
        .find("Revealed a saved value for bank.example.com")
        .expect("vault title row");
    let entry_at = text.find("Please file my taxes").expect("entry row");
    assert!(vault_at < entry_at, "vault row must precede its entry");
    assert!(text.contains("0.250000"), "cost formatted to 6dp: {text}");

    // A session range suppresses vault rows.
    let (status, _, session_text) =
        request_raw(&app, "GET", &format!("{uri}&session={thread_id}"), None).await;
    assert_eq!(status, StatusCode::OK);
    assert!(!session_text.contains("bank.example.com"));

    let (status, _) = request_json(&app, "GET", "/api/trust/export?from=bogus", None).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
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

struct ConfigurableTransport {
    tools: Vec<nod_ports::DiscoveredTool>,
}

#[async_trait::async_trait]
impl nod_ports::DiscoveredTransport for ConfigurableTransport {
    async fn validate_endpoint(&self, endpoint: &str) -> nod_ports::DiscoveredResult<String> {
        Ok(endpoint.to_string())
    }
    async fn http(
        &self,
        _endpoint: &str,
        _headers: &serde_json::Map<String, Value>,
        _method: &str,
        _body: Option<Value>,
        _cancel: Option<tokio_util::sync::CancellationToken>,
    ) -> nod_ports::DiscoveredResult<nod_ports::DiscoveredHttpResponse> {
        Ok(nod_ports::DiscoveredHttpResponse::Body {
            status: 200,
            body: json!({ "ok": true }),
        })
    }
    async fn list_tools(
        &self,
        _endpoint: &str,
        _headers: &serde_json::Map<String, Value>,
        _cancel: Option<tokio_util::sync::CancellationToken>,
    ) -> nod_ports::DiscoveredResult<nod_ports::DiscoveredCatalog> {
        Ok(nod_ports::DiscoveredCatalog {
            tools: self.tools.clone(),
            instructions: None,
        })
    }
    async fn call_tool(
        &self,
        _endpoint: &str,
        _headers: &serde_json::Map<String, Value>,
        _name: &str,
        _input: &serde_json::Map<String, Value>,
        _cancel: Option<tokio_util::sync::CancellationToken>,
    ) -> nod_ports::DiscoveredResult<Value> {
        Ok(json!({ "ok": true }))
    }
}

struct FakeOAuth;

#[async_trait::async_trait]
impl nod_ports::DiscoveredOAuth for FakeOAuth {
    async fn begin(
        &self,
        _endpoint: &str,
        redirect_uri: &str,
        state: &str,
        scope: Option<String>,
        _client_id: Option<String>,
        _metadata: Option<Value>,
    ) -> nod_ports::DiscoveredResult<nod_ports::DiscoveredOAuthBegin> {
        Ok(nod_ports::DiscoveredOAuthBegin {
            url: format!("https://auth.example/authorize?state={state}"),
            saved: nod_ports::DiscoveredOAuthState {
                redirect_uri: redirect_uri.to_string(),
                scope,
                client_information: None,
                tokens: None,
                expires_at: None,
                verifier: Some("verifier".to_string()),
                discovery: None,
            },
        })
    }
    async fn finish(
        &self,
        _endpoint: &str,
        saved: nod_ports::DiscoveredOAuthState,
        _code: &str,
    ) -> nod_ports::DiscoveredResult<nod_ports::DiscoveredOAuthState> {
        Ok(saved)
    }
    async fn refresh(
        &self,
        _endpoint: &str,
        saved: nod_ports::DiscoveredOAuthState,
        _cancel: Option<tokio_util::sync::CancellationToken>,
    ) -> Result<nod_ports::DiscoveredOAuthState, nod_ports::DiscoveredOAuthError> {
        Ok(saved)
    }
}

fn one_tool() -> nod_ports::DiscoveredTool {
    nod_ports::DiscoveredTool {
        name: "read_thing".to_string(),
        description: None,
        input_schema: json!({ "type": "object" }),
        annotations: None,
    }
}

fn integrations_state(
    pool: &PgPool,
    owner: &str,
    tools: Vec<nod_ports::DiscoveredTool>,
) -> AppState {
    let mut state = bare_state(pool, owner);
    let integrations = nod_server::integrations::Integrations::new(
        pool.clone(),
        owner.to_string(),
        Arc::new(StubProvider),
        "http://localhost:4317".to_string(),
        false,
        EventBus::new(),
        None,
        state.vault_keys.clone(),
        None,
    )
    .expect("integrations service")
    .with_discovered(
        Arc::new(ConfigurableTransport { tools }),
        Arc::new(FakeOAuth),
    );
    state.integrations = Some(Arc::new(integrations));
    state
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn discovered_mcp_rename_and_create() {
    let (pool, owner) = setup("gap-disc-mcp").await;
    let app = router(integrations_state(&pool, &owner, vec![one_tool()]));
    let service = format!("mcp-{}", "a".repeat(24));
    sqlx::query(
        "INSERT INTO discovered_connections(id,owner_id,service,name,account_name,paths) \
         VALUES($1,$2,$3,'Mine','acct',$4::jsonb)",
    )
    .bind(Uuid::new_v4())
    .bind(&owner)
    .bind(&service)
    .bind(json!([{ "kind": "mcp", "endpoint": "https://x.example/mcp", "auth": "bearer", "id": Uuid::new_v4().to_string() }]))
    .execute(&pool)
    .await
    .expect("seed connection");
    let (status, body) = request_json(
        &app,
        "PATCH",
        &format!("/api/apps/mcp/{service}"),
        Some(json!({ "name": "Renamed" })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert_eq!(body["name"], "Renamed");
    let display: (Option<String>,) =
        sqlx::query_as("SELECT display_name FROM discovered_connections WHERE owner_id=$1")
            .bind(&owner)
            .fetch_one(&pool)
            .await
            .expect("display name");
    assert_eq!(display.0.as_deref(), Some("Renamed"));

    let (status, _) = request_json(
        &app,
        "PATCH",
        &format!("/api/apps/mcp/{service}"),
        Some(json!({ "name": "x".repeat(81) })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let (status, _) = request_json(
        &app,
        "PATCH",
        "/api/apps/mcp/linear",
        Some(json!({ "name": "Nope" })),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    let (status, body) = request_json(
        &app,
        "POST",
        "/api/apps/mcp",
        Some(json!({ "name": "Mine", "endpoint": "example.com/mcp", "auth": "bearer" })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    let proposal_id = body["id"].as_str().expect("proposal id").to_string();
    let row: (String, Value) =
        sqlx::query_as("SELECT service,paths FROM discovered_connection_proposals WHERE id=$1")
            .bind(Uuid::parse_str(&proposal_id).expect("proposal id uuid"))
            .fetch_one(&pool)
            .await
            .expect("proposal row");
    assert!(row.0.starts_with("mcp-") && row.0.len() == 28, "{}", row.0);
    assert_eq!(row.1[0]["endpoint"], "https://example.com/mcp");

    // clientIdRequired needs oauth.
    let (status, _) = request_json(
        &app,
        "POST",
        "/api/apps/mcp",
        Some(json!({
            "name": "Mine", "endpoint": "https://example.com/mcp",
            "auth": "bearer", "clientIdRequired": true,
        })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // Discovery view for the manual proposal.
    let (status, body) = request_json(
        &app,
        "GET",
        &format!("/api/apps/discovery/{proposal_id}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert_eq!(body["catalogApp"], false);
    assert_eq!(body["paths"][0]["endpoint"], "https://example.com/mcp");
    assert!(body["paths"][0].get("id").is_none());
}

async fn seed_proposal(pool: &PgPool, owner: &str, service: &str, path: Value) -> Uuid {
    let proposal_id = Uuid::new_v4();
    let mut path = path;
    path["id"] = json!(proposal_id.to_string());
    sqlx::query(
        "INSERT INTO discovered_connection_proposals(id,owner_id,service,name,paths) \
         VALUES($1,$2,$3,$4,$5::jsonb)",
    )
    .bind(proposal_id)
    .bind(owner)
    .bind(service)
    .bind("Test App")
    .bind(json!([path]))
    .execute(pool)
    .await
    .expect("seed proposal");
    proposal_id
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn discovered_authorize_reuse_and_restart_guard() {
    let (pool, owner) = setup("gap-disc-auth").await;
    let keys = checked_keys(&pool, &owner);
    let app = router(integrations_state(&pool, &owner, vec![one_tool()]));
    let proposal_id = seed_proposal(
        &pool,
        &owner,
        "manualauth",
        json!({ "kind": "mcp", "endpoint": "https://auth.example/mcp", "auth": "oauth" }),
    )
    .await;
    let (status, body) = request_json(
        &app,
        "POST",
        &format!("/api/apps/discovery/{proposal_id}/authorize"),
        Some(json!({})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    let attempt = body["attempt"].as_str().expect("attempt").to_string();
    assert_eq!(attempt.len(), 43);
    let url = body["url"].as_str().expect("url").to_string();
    let row: (Option<String>, Option<String>) = sqlx::query_as(
        "SELECT oauth_status,oauth_state_hash FROM discovered_connection_proposals WHERE id=$1",
    )
    .bind(proposal_id)
    .fetch_one(&pool)
    .await
    .expect("proposal state");
    assert_eq!(row.0.as_deref(), Some("pending"));
    assert_eq!(row.1.as_ref().map(String::len), Some(64));
    let grant = nod_server::vault::grant_read(&pool, &keys, &owner, &proposal_id.to_string())
        .await
        .expect("grant read")
        .expect("grant present");
    assert!(grant.contains("auth.example/authorize"), "{grant}");

    // Second call without restart reuses the open authorization.
    let (status, reused) = request_json(
        &app,
        "POST",
        &format!("/api/apps/discovery/{proposal_id}/authorize"),
        Some(json!({})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {reused}");
    assert_eq!(reused["url"], url);

    // Discovery view carries the authorization url + attempt.
    let (status, view) = request_json(
        &app,
        "GET",
        &format!("/api/apps/discovery/{proposal_id}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {view}");
    assert_eq!(view["authorizationUrl"], url);
    assert_eq!(view["attempt"], attempt);

    // A restart attempt that does not match the live state is 409.
    let (status, _) = request_json(
        &app,
        "POST",
        &format!("/api/apps/discovery/{proposal_id}/authorize"),
        Some(json!({ "restart": true, "restartAttempt": "A".repeat(43) })),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);

    // Instance route: no bundled instance services exist yet.
    let (status, body) = request_json(
        &app,
        "POST",
        &format!("/api/apps/discovery/{proposal_id}/instance"),
        Some(json!({ "instanceUrl": "https://example.com" })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "body: {body}");
    assert_eq!(body["error"], "This connection does not take an address.");
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn discovered_complete_token_paths() {
    let (pool, owner) = setup("gap-disc-complete").await;
    let keys = checked_keys(&pool, &owner);
    let make_app = |tools: Vec<nod_ports::DiscoveredTool>| {
        let mut state = bare_state(&pool, &owner);
        state.vault_keys = Some(keys.clone());
        let integrations = nod_server::integrations::Integrations::new(
            pool.clone(),
            owner.clone(),
            Arc::new(StubProvider),
            "http://localhost:4317".to_string(),
            false,
            EventBus::new(),
            None,
            Some(keys.clone()),
            None,
        )
        .expect("integrations")
        .with_discovered(
            Arc::new(ConfigurableTransport { tools }),
            Arc::new(FakeOAuth),
        );
        state.integrations = Some(Arc::new(integrations));
        router(state)
    };
    let app = make_app(vec![one_tool()]);
    let proposal_id = seed_proposal(
        &pool,
        &owner,
        "tokentest",
        json!({ "kind": "mcp", "endpoint": "https://api.example/mcp", "auth": "bearer" }),
    )
    .await;
    // OAuth proposals refuse token completion.
    let oauth_id = seed_proposal(
        &pool,
        &owner,
        "oauthtest",
        json!({ "kind": "mcp", "endpoint": "https://auth.example/mcp", "auth": "oauth" }),
    )
    .await;
    let (status, body) = request_json(
        &app,
        "POST",
        &format!("/api/apps/discovery/{oauth_id}/complete"),
        Some(json!({ "token": "secret-token", "accountName": "acct" })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "body: {body}");
    assert_eq!(body["error"], "Use the service sign-in link.");

    let (status, body) = request_json(
        &app,
        "POST",
        &format!("/api/apps/discovery/{proposal_id}/complete"),
        Some(json!({ "token": "secret-token", "accountName": "acct" })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert_eq!(body["ok"], true);
    let connection: (Uuid,) = sqlx::query_as(
        "SELECT id FROM discovered_connections WHERE owner_id=$1 AND service='tokentest'",
    )
    .bind(&owner)
    .fetch_one(&pool)
    .await
    .expect("connection saved");
    let grant = nod_server::vault::grant_read(&pool, &keys, &owner, &connection.0.to_string())
        .await
        .expect("grant read")
        .expect("grant present");
    assert_eq!(grant, "secret-token");
    // Proposal consumed: a second complete is a 404.
    let (status, _) = request_json(
        &app,
        "POST",
        &format!("/api/apps/discovery/{proposal_id}/complete"),
        Some(json!({ "token": "secret-token", "accountName": "acct" })),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    // Empty tool catalog: 409 with the token redacted out.
    let empty_app = make_app(vec![]);
    let empty_id = seed_proposal(
        &pool,
        &owner,
        "emptytest",
        json!({ "kind": "mcp", "endpoint": "https://api.example/mcp", "auth": "bearer" }),
    )
    .await;
    let (status, body) = request_json(
        &empty_app,
        "POST",
        &format!("/api/apps/discovery/{empty_id}/complete"),
        Some(json!({ "token": "secret-token", "accountName": "acct" })),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "body: {body}");
    assert!(
        !body.to_string().contains("secret-token"),
        "token leaked: {body}"
    );
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn onboarding_suggestions_prepare_then_deliver_after_complete() {
    let (pool, owner) = setup("gap-onboarding").await;
    let state = bare_state(&pool, &owner);
    let service = Arc::new(
        nod_server::onboarding_suggestions::OnboardingSuggestions::from_state(&state)
            .expect("service from state"),
    );
    let app = router(state);
    // Strict empty body.
    let (status, _) = request_json(
        &app,
        "POST",
        "/api/onboarding/suggestions",
        Some(json!({ "extra": true })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let (status, body) =
        request_json(&app, "POST", "/api/onboarding/suggestions", Some(json!({}))).await;
    assert_eq!(status, StatusCode::ACCEPTED, "body: {body}");
    assert_eq!(body["ok"], true);
    // The spawned prepare caches fallback suggestions.
    let mut cached = false;
    for _ in 0..50 {
        let row: Option<(bool,)> = sqlx::query_as(
            "SELECT suggestions IS NOT NULL FROM onboarding_suggestions WHERE owner_id=$1",
        )
        .bind(&owner)
        .fetch_optional(&pool)
        .await
        .expect("poll suggestions");
        if row.is_some_and(|(ready,)| ready) {
            cached = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    assert!(cached, "suggestions row cached by prepare");
    // No cards message before complete()/welcome.
    let before: (i64,) = sqlx::query_as(
        "SELECT count(*) FROM messages WHERE owner_id=$1 AND suggestions IS NOT NULL",
    )
    .bind(&owner)
    .fetch_one(&pool)
    .await
    .expect("cards before");
    assert_eq!(before.0, 0);
    service.complete(None).await.expect("complete");
    // Deliver is spawned by complete; poll for the cards row.
    let mut delivered = false;
    for _ in 0..50 {
        let count: (i64,) = sqlx::query_as(
            "SELECT count(*) FROM messages WHERE owner_id=$1 AND suggestions IS NOT NULL",
        )
        .bind(&owner)
        .fetch_one(&pool)
        .await
        .expect("poll cards");
        if count.0 == 1 {
            delivered = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    assert!(delivered, "exactly one cards message after complete");
}

#[tokio::test]
async fn connect_browser_http_flow() {
    use nod_ports::IntegrationConnectionBrowser as _;
    let origin = "http://127.0.0.1:4317";
    let browser = Arc::new(nod_server::integration_browser::HostedIntegrationBrowser::new(origin));
    type StartFn =
        dyn Fn(Option<Value>, String, Option<Value>) -> nod_ports::BrowserStartFuture + Send + Sync;
    let start: Arc<StartFn> = Arc::new(
        |_key: Option<Value>, _origin: String, _extra: Option<Value>| {
            Box::pin(async {
                Ok("https://composio.n8n.cloud/v2/connect/pair?ticket=ticket-1".to_string())
            })
        },
    );
    let attempt_id = "a".repeat(43);
    let url = browser
        .open(
            &attempt_id,
            "https://composio.n8n.cloud",
            start,
            Some("Linear"),
        )
        .await
        .expect("open attempt");
    let capability = url.rsplit('/').next().expect("capability").to_string();
    let mut state = AppState::new(
        None,
        nod_shared::Configuration::default(),
        PathBuf::from("dist/web"),
    );
    state.integration_browser = Some(browser);
    let app = router(state);
    let uri = format!("/api/apps/connect/{capability}");

    async fn call_with(
        app: &axum::Router,
        method: &str,
        uri: &str,
        bridge: Option<&str>,
        body: Option<Value>,
    ) -> (StatusCode, HeaderMap, String) {
        let mut builder = Request::builder()
            .method(method)
            .uri(uri)
            .header("host", "127.0.0.1:4317")
            .header("origin", "http://127.0.0.1:4317");
        if let Some(bridge) = bridge {
            builder = builder.header("x-nod-bridge", bridge);
        }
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
        (status, headers, String::from_utf8_lossy(&bytes).to_string())
    }

    // Unknown capability and POST-before-GET both refuse.
    let (status, _, _) = call_with(&app, "GET", "/api/apps/connect/nope", None, None).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let key_body = json!({
        "browserKey": { "kty": "EC", "crv": "P-256", "x": "b".repeat(43), "y": "c".repeat(43) }
    });
    let (status, _, _) = call_with(&app, "POST", &uri, Some("wrong"), Some(key_body.clone())).await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    // GET serves the proof page with a nonce CSP.
    let (status, headers, page) = call_with(&app, "GET", &uri, None, None).await;
    assert_eq!(status, StatusCode::OK);
    let csp = headers
        .get("content-security-policy")
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default()
        .to_string();
    assert!(csp.contains("default-src 'none'"), "{csp}");
    assert!(csp.contains("script-src 'nonce-"), "{csp}");
    let bridge_marker = "\"bridgeKey\":\"";
    let bridge_start = page.find(bridge_marker).expect("bridge key in page") + bridge_marker.len();
    let bridge_key = page[bridge_start..bridge_start + 43].to_string();

    // Wrong bridge key refuses; the page-issued key starts.
    let (status, _, _) = call_with(
        &app,
        "POST",
        &uri,
        Some(&"z".repeat(43)),
        Some(key_body.clone()),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, _, text) = call_with(&app, "POST", &uri, Some(&bridge_key), Some(key_body)).await;
    assert_eq!(status, StatusCode::OK, "body: {text}");
    let started: Value = serde_json::from_str(&text).expect("start reply");
    assert_eq!(started["id"], attempt_id.as_str());
    assert_eq!(
        started["url"],
        "https://composio.n8n.cloud/v2/connect/pair?ticket=ticket-1"
    );
    assert!(started["expiresAt"].as_i64().is_some_and(|value| value > 0));
}
