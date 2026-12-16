//! Regression tests for the bots HTTP layer (area `bots-http-layer`):
//! `POST/PATCH/DELETE /api/bots`, `GET /api/bots/{id}/messages`,
//! `POST /api/messages` with `botId`, `POST /api/thread/stop`
//! (`{botId}`, `{all}`), and `PATCH /api/account` `botsIntroSeen`.
//!
//! Ignored by default: needs a throwaway Postgres. Run with:
//! `TEST_DATABASE_URL=postgresql://nod:nod-local@127.0.0.1:54329/nod cargo test -p nod-server --test bots_http -- --ignored`
//!
//! Expected behaviour is pinned from the production handlers
//! (`bots.rs`, `lib.rs` `submit_message`/`stop_chat`, `account.rs`
//! `patch_account`) as reviewed at the base commit; each test would
//! fail if that handler regressed.

use std::sync::Arc;

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use nod_server::bots::{BotProfile, create_bot};
use nod_server::{AppState, router};
use serde_json::{Value, json};
use sqlx::PgPool;
use sqlx::postgres::PgPoolOptions;
use tower::ServiceExt;
use uuid::Uuid;

async fn fresh_pool() -> PgPool {
    let url = std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL is set");
    PgPoolOptions::new()
        .connect(&url)
        .await
        .expect("connect to disposable Postgres")
}

/// Build an app whose models service holds one seeded connected
/// test model (the lib.rs pass-test pattern), so `POST /api/bots`
/// can validate an explicit model. Returns the app and the
/// connection id.
async fn seeded_app(pool: PgPool, owner: &str) -> (axum::Router, Uuid) {
    let keys = Arc::new(nod_server::vault::CheckedKeyStore::new(
        Arc::new(nod_server::vault::EnvKeyStore {
            value: Some("BwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwc=".to_string()),
        }),
        pool.clone(),
        owner.to_string(),
    ));
    let models = Arc::new(nod_server::models::Models::new(
        pool.clone(),
        owner.to_string(),
        Some(keys.clone()),
        nod_server::events::EventBus::new(),
        false,
        "http://127.0.0.1:8080".to_string(),
    ));
    models.initialize().await.unwrap();
    let connection_id = Uuid::new_v4();
    let definitions = json!([{
        "choice": {"id":"gpt-test","name":"GPT Test","efforts":["low","medium","high"],"images":true},
        "spec": {"provider":"openai","api":"openai-responses","baseUrl":"https://api.openai.com/v1","cost":{"input":2.5,"output":15,"cacheRead":0.25,"cacheWrite":3}}
    }]);
    sqlx::query(
        "INSERT INTO model_connections(id,owner_id,provider,method,label,status,models,managed) \
         VALUES($1,$2,'openai','api_key','OpenAI','connected',$3,false)",
    )
    .bind(connection_id)
    .bind(owner)
    .bind(definitions)
    .execute(&pool)
    .await
    .unwrap();
    nod_server::vault::grant_put(
        &pool,
        &keys,
        owner,
        &connection_id.to_string(),
        &json!({"type":"api_key","key":"[REDACTED]"}).to_string(),
    )
    .await
    .unwrap();
    models.reload().await.unwrap();
    models
        .select(&json!({
            "connectionId": connection_id.to_string(),
            "modelId": "gpt-test",
            "effort": "high",
        }))
        .await
        .unwrap();
    let mut state = AppState::new(
        Some(pool.clone()),
        nod_shared::Configuration::default(),
        std::path::PathBuf::from("dist/web"),
    );
    state.owner_id = owner.to_string();
    state.models = Some(models);
    (router(state), connection_id)
}

fn app_without_models(pool: PgPool, owner: &str) -> axum::Router {
    let mut state = AppState::new(
        Some(pool),
        nod_shared::Configuration::default(),
        std::path::PathBuf::from("dist/web"),
    );
    state.owner_id = owner.to_string();
    router(state)
}

async fn call(
    app: &axum::Router,
    method: Method,
    uri: &str,
    body: Option<&str>,
) -> (StatusCode, Value) {
    let mut builder = Request::builder().method(method).uri(uri);
    if body.is_some() {
        builder = builder.header("content-type", "application/json");
    }
    let request = builder
        .body(Body::from(body.unwrap_or_default().to_string()))
        .unwrap();
    let response = app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    (status, serde_json::from_slice(&bytes).unwrap_or_default())
}

fn test_profile(name: &str) -> BotProfile {
    BotProfile {
        name: name.to_string(),
        job: "Checks prices.".to_string(),
        model: Some(nod_server::models::Selection {
            connection_id: Uuid::new_v4(),
            model_id: "test-model".to_string(),
            effort: "high".to_string(),
        }),
        ..BotProfile::default()
    }
}

/// Insert a queued turn for the stop scoping matrix. `bot` is the
/// session/bot stamp (`None` = main chat).
async fn insert_queued_turn(
    pool: &PgPool,
    owner: &str,
    thread_id: Uuid,
    bot: Option<Uuid>,
) -> Uuid {
    let turn_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO turns(id,owner_id,thread_id,session_id,source,prompt,status,bot_id) \
         VALUES($1,$2,$3,$4,'user','fixture','queued',$5)",
    )
    .bind(turn_id)
    .bind(owner)
    .bind(thread_id)
    .bind(bot.unwrap_or(thread_id))
    .bind(bot)
    .execute(pool)
    .await
    .unwrap();
    turn_id
}

async fn turn_status(pool: &PgPool, turn_id: Uuid) -> String {
    let (status,): (String,) = sqlx::query_as("SELECT status FROM turns WHERE id=$1")
        .bind(turn_id)
        .fetch_one(pool)
        .await
        .unwrap();
    status
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn http_create_bot_success_and_greeting() {
    let pool = fresh_pool().await;
    let owner = format!("bots-http-create-{}", Uuid::new_v4());
    nod_server::db::initialize_database(&pool, &owner)
        .await
        .unwrap();
    let (app, connection_id) = seeded_app(pool.clone(), &owner).await;

    // Explicit model: validated through the models service.
    let (status, body) = call(
        &app,
        Method::POST,
        "/api/bots",
        Some(
            &json!({
                "name": "Scout",
                "model": {
                    "connectionId": connection_id.to_string(),
                    "modelId": "gpt-test",
                    "effort": "high",
                },
            })
            .to_string(),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["name"], "Scout");
    assert_eq!(body["job"], "");
    assert_eq!(body["instructions"], "");
    assert_eq!(body["status"], "idle");
    assert_eq!(body["model"]["modelId"], "gpt-test");
    let avatar = body["avatar"].as_str().unwrap();
    assert!(avatar.starts_with("clay:"), "default avatar: {avatar}");
    let bot_id = body["id"].as_str().unwrap().to_string();
    assert!(Uuid::parse_str(&bot_id).is_ok(), "{bot_id}");

    // The greeting lands in Scout's bot chat.
    let (status, body) = call(
        &app,
        Method::GET,
        &format!("/api/bots/{bot_id}/messages"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["hasMore"], false);
    let messages = body["messages"].as_array().unwrap();
    assert_eq!(messages.len(), 1, "{body}");
    assert_eq!(messages[0]["role"], "assistant");
    assert_eq!(messages[0]["botId"], bot_id);
    assert!(
        messages[0]["text"].as_str().unwrap().contains("Scout"),
        "{body}"
    );
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn http_create_bot_rejects_bad_bodies() {
    let pool = fresh_pool().await;
    let owner = format!("bots-http-create-err-{}", Uuid::new_v4());
    nod_server::db::initialize_database(&pool, &owner)
        .await
        .unwrap();
    let (app, connection_id) = seeded_app(pool.clone(), &owner).await;
    let model = json!({
        "connectionId": connection_id.to_string(),
        "modelId": "gpt-test",
        "effort": "high",
    });

    // Unknown top-level field: strict body, never silently ignored.
    let (status, body) = call(
        &app,
        Method::POST,
        "/api/bots",
        Some(
            &json!({"name":"Scout","model":model,"job":"sneaky"}).to_string(),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(body["error"], "Invalid bot request.");

    // Invalid avatar shape.
    let (status, body) = call(
        &app,
        Method::POST,
        "/api/bots",
        Some(
            &json!({"name":"Scout","avatar":"not an avatar","model":model})
                .to_string(),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(body["error"], "Choose a valid avatar.");

    // Blank and over-long names (BOT_NAME_LIMIT = 24).
    let long_name = "x".repeat(25);
    for name in ["   ", long_name.as_str()] {
        let (status, body) = call(
            &app,
            Method::POST,
            "/api/bots",
            Some(&json!({"name":name,"model":model}).to_string()),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{name}: {body}");
        assert!(
            body["error"]
                .as_str()
                .unwrap()
                .contains("name needs 1 to 24 characters"),
            "{body}"
        );
    }

    // Unknown model choice is a 400 from model validation.
    let (status, body) = call(
        &app,
        Method::POST,
        "/api/bots",
        Some(
            &json!({"name":"Scout","model":{"connectionId":connection_id.to_string(),"modelId":"nope","effort":"high"}})
                .to_string(),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");

    // With no models service at all, an explicit model cannot be
    // validated (400) and the light fallback finds nothing (409
    // `bot_model_missing`).
    let bare = app_without_models(pool.clone(), &owner);
    let (status, body) = call(
        &bare,
        Method::POST,
        "/api/bots",
        Some(&json!({"name":"Naked","model":model}).to_string()),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(body["error"], "Choose an available text model and effort.");
    let (status, body) = call(
        &bare,
        Method::POST,
        "/api/bots",
        Some(r#"{"name":"Naked"}"#),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["code"], "bot_model_missing");
    assert_eq!(
        body["error"],
        "Connect a model in Settings before you add a bot."
    );
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn http_create_bot_name_conflicts_carry_code() {
    let pool = fresh_pool().await;
    let owner = format!("bots-http-conflict-{}", Uuid::new_v4());
    nod_server::db::initialize_database(&pool, &owner)
        .await
        .unwrap();
    let (app, connection_id) = seeded_app(pool.clone(), &owner).await;
    let model = json!({
        "connectionId": connection_id.to_string(),
        "modelId": "gpt-test",
        "effort": "high",
    });
    let (status, body) = call(
        &app,
        Method::POST,
        "/api/bots",
        Some(&json!({"name":"Scout","model":model}).to_string()),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");

    // Case-insensitive duplicate: 409 with the wire code.
    let (status, body) = call(
        &app,
        Method::POST,
        "/api/bots",
        Some(&json!({"name":"scout","model":model}).to_string()),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["code"], "bot_name_in_use");
    assert!(
        body["error"]
            .as_str()
            .unwrap()
            .contains("is already taken"),
        "{body}"
    );

    // The reserved name "Nod" conflicts in any case.
    for name in ["Nod", "nod"] {
        let (status, body) = call(
            &app,
            Method::POST,
            "/api/bots",
            Some(&json!({"name":name,"model":model}).to_string()),
        )
        .await;
        assert_eq!(status, StatusCode::CONFLICT, "{name}: {body}");
        assert_eq!(body["code"], "bot_name_in_use");
    }
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn http_patch_bot_updates_and_rejects() {
    let pool = fresh_pool().await;
    let owner = format!("bots-http-patch-{}", Uuid::new_v4());
    nod_server::db::initialize_database(&pool, &owner)
        .await
        .unwrap();
    let app = app_without_models(pool.clone(), &owner);
    let mut conn = pool.acquire().await.unwrap();
    let scout = create_bot(&mut conn, &owner, &test_profile("Scout"))
        .await
        .unwrap();
    let penny = create_bot(&mut conn, &owner, &test_profile("Penny"))
        .await
        .unwrap();
    drop(conn);

    // Happy path: rename + job + instructions, trimmed and returned.
    let (status, body) = call(
        &app,
        Method::PATCH,
        &format!("/api/bots/{scout}"),
        Some(r#"{"name":" Atlas ","job":" Watches fares. ","instructions":"Be terse."}"#),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["id"], scout.to_string());
    assert_eq!(body["name"], "Atlas");
    assert_eq!(body["job"], "Watches fares.");
    assert_eq!(body["instructions"], "Be terse.");

    // Renaming onto Penny's taken name conflicts with the wire code.
    let (status, body) = call(
        &app,
        Method::PATCH,
        &format!("/api/bots/{scout}"),
        Some(r#"{"name":"penny"}"#),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["code"], "bot_name_in_use");

    // Keeping its own name (any case) is not a self-conflict.
    let (status, body) = call(
        &app,
        Method::PATCH,
        &format!("/api/bots/{scout}"),
        Some(r#"{"name":"ATLAS"}"#),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");

    // Over-long job (limit 80) and instructions (limit 2000) are 400s
    // naming the field.
    let long_job = "j".repeat(81);
    let (status, body) = call(
        &app,
        Method::PATCH,
        &format!("/api/bots/{scout}"),
        Some(&json!({"job": long_job}).to_string()),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert!(body["error"].as_str().unwrap().contains("Job"), "{body}");
    let long_instructions = "i".repeat(2001);
    let (status, body) = call(
        &app,
        Method::PATCH,
        &format!("/api/bots/{scout}"),
        Some(&json!({"instructions": long_instructions}).to_string()),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert!(
        body["error"].as_str().unwrap().contains("Instructions"),
        "{body}"
    );

    // Invalid avatar, unknown field, bad id, unknown bot.
    let (status, body) = call(
        &app,
        Method::PATCH,
        &format!("/api/bots/{scout}"),
        Some(r#"{"avatar":"nope avatar"}"#),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(body["error"], "Choose a valid avatar.");
    let (status, body) = call(
        &app,
        Method::PATCH,
        &format!("/api/bots/{scout}"),
        Some(r#"{"greeting":"hi"}"#),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(body["error"], "Invalid bot request.");
    let (status, body) = call(
        &app,
        Method::PATCH,
        "/api/bots/not-a-uuid",
        Some(r#"{"name":"Atlas"}"#),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(body["error"], "Invalid bot id.");
    let (status, body) = call(
        &app,
        Method::PATCH,
        &format!("/api/bots/{}", Uuid::new_v4()),
        Some(r#"{"name":"Ghost"}"#),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    assert_eq!(body["error"], "This bot was removed.");

    // Penny is untouched by every rejected patch above.
    let listed = nod_server::bots::get_bot(&pool, &owner, penny)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(listed.name, "Penny");
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn http_delete_bot_archives_cancels_and_404s_twice() {
    let pool = fresh_pool().await;
    let owner = format!("bots-http-delete-{}", Uuid::new_v4());
    nod_server::db::initialize_database(&pool, &owner)
        .await
        .unwrap();
    let app = app_without_models(pool.clone(), &owner);
    let mut conn = pool.acquire().await.unwrap();
    let scout = create_bot(&mut conn, &owner, &test_profile("Scout"))
        .await
        .unwrap();
    let thread_id = nod_server::thread::active_thread_on_conn(&mut conn, &owner)
        .await
        .unwrap();
    drop(conn);
    let turn_id = insert_queued_turn(&pool, &owner, thread_id, Some(scout)).await;

    // Bad id is a 400 before any lookup.
    let (status, body) = call(&app, Method::DELETE, "/api/bots/nope", None).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(body["error"], "Invalid bot id.");

    // Happy path: {ok:true}, turn cancelled, bot archived.
    let (status, body) = call(
        &app,
        Method::DELETE,
        &format!("/api/bots/{scout}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["ok"], true);
    assert_eq!(turn_status(&pool, turn_id).await, "cancelled");
    assert!(
        nod_server::bots::get_bot(&pool, &owner, scout)
            .await
            .unwrap()
            .is_none()
    );

    // Second delete and unknown bot both 404 with the removed text.
    for id in [scout.to_string(), Uuid::new_v4().to_string()] {
        let (status, body) = call(
            &app,
            Method::DELETE,
            &format!("/api/bots/{id}"),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{id}: {body}");
        assert_eq!(body["error"], "This bot was already removed.");
    }

    // The archived bot's chat view is gone too.
    let (status, body) = call(
        &app,
        Method::GET,
        &format!("/api/bots/{scout}/messages"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    assert_eq!(body["error"], "This bot was removed.");
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn http_bot_messages_scopes_orders_and_paginates() {
    let pool = fresh_pool().await;
    let owner = format!("bots-http-messages-{}", Uuid::new_v4());
    nod_server::db::initialize_database(&pool, &owner)
        .await
        .unwrap();
    let app = app_without_models(pool.clone(), &owner);
    let mut conn = pool.acquire().await.unwrap();
    let scout = create_bot(&mut conn, &owner, &test_profile("Scout"))
        .await
        .unwrap();
    let penny = create_bot(&mut conn, &owner, &test_profile("Penny"))
        .await
        .unwrap();
    let thread_id = nod_server::thread::active_thread_on_conn(&mut conn, &owner)
        .await
        .unwrap();
    // 62 sequence-stamped messages in Scout's chat (plus her
    // greeting = 63 rows), one in Penny's chat, one in main.
    for seq in 0..62 {
        sqlx::query(
            "INSERT INTO messages(id,owner_id,role,text,thread_id,bot_id,created_at) \
             VALUES($1,$2,'user',$3,$4,$5, now() - ($6::int * interval '1 second'))",
        )
        .bind(Uuid::new_v4())
        .bind(&owner)
        .bind(format!("seq-{seq:02}"))
        .bind(thread_id)
        .bind(scout)
        .bind(62 - seq)
        .execute(&mut *conn)
        .await
        .unwrap();
    }
    sqlx::query(
        "INSERT INTO messages(id,owner_id,role,text,thread_id,bot_id) \
         VALUES($1,$2,'user','penny only',$3,$4)",
    )
    .bind(Uuid::new_v4())
    .bind(&owner)
    .bind(thread_id)
    .bind(penny)
    .execute(&mut *conn)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO messages(id,owner_id,role,text,thread_id) \
         VALUES($1,$2,'user','main only',$3)",
    )
    .bind(Uuid::new_v4())
    .bind(&owner)
    .bind(thread_id)
    .execute(&mut *conn)
    .await
    .unwrap();
    drop(conn);

    // Page 1: newest 60, chronological, scoped to Scout only.
    let (status, body) = call(
        &app,
        Method::GET,
        &format!("/api/bots/{scout}/messages"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["hasMore"], true);
    let page1 = body["messages"].as_array().unwrap();
    assert_eq!(page1.len(), 60, "{body}");
    let texts: Vec<&str> = page1
        .iter()
        .map(|m| m["text"].as_str().unwrap())
        .collect();
    // The 62 fixtures are all stamped in the past, so the greeting
    // (inserted at create time) is the newest row on the page.
    assert_eq!(texts[0], "seq-03", "{texts:?}");
    assert_eq!(texts[58], "seq-61", "{texts:?}");
    assert!(texts[59].contains("Scout"), "{texts:?}");
    assert!(
        texts[..59].iter().all(|t| t.starts_with("seq-")),
        "{texts:?}"
    );
    assert!(page1.iter().all(|m| m["botId"] == scout.to_string()));

    // Cursor page: strictly older than page 1's first message —
    // seq-00..seq-02, still chronological.
    let cursor = page1[0]["createdAt"].as_str().unwrap().to_string();
    let (status, body) = call(
        &app,
        Method::GET,
        &format!("/api/bots/{scout}/messages?before={cursor}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["hasMore"], false);
    let page2 = body["messages"].as_array().unwrap();
    assert_eq!(page2.len(), 3, "{body}");
    assert_eq!(page2[0]["text"], "seq-00");
    assert_eq!(page2[1]["text"], "seq-01");
    assert_eq!(page2[2]["text"], "seq-02");

    // The `ts|uuid` cursor form pages identically.
    let oldest_id = page1[0]["id"].as_str().unwrap();
    let (status, body) = call(
        &app,
        Method::GET,
        &format!("/api/bots/{scout}/messages?before={cursor}|{oldest_id}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["messages"].as_array().unwrap().len(), 3, "{body}");

    // Malformed cursors are 400s, never a silent first page.
    for bad in [
        "junk".to_string(),
        format!("2026-01-01T00:00:00Z|not-a-uuid"),
        format!("not-a-time|{}", Uuid::new_v4()),
    ] {
        let (status, body) = call(
            &app,
            Method::GET,
            &format!("/api/bots/{scout}/messages?before={bad}"),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{bad}: {body}");
        assert_eq!(body["error"], "Invalid before cursor.");
    }

    // Bad id 400; unknown bot 404.
    let (status, body) = call(&app, Method::GET, "/api/bots/nope/messages", None).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(body["error"], "Invalid bot id.");
    let (status, body) = call(
        &app,
        Method::GET,
        &format!("/api/bots/{}/messages", Uuid::new_v4()),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    assert_eq!(body["error"], "This bot was removed.");
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn http_post_message_with_bot_id_routes_and_refuses() {
    let pool = fresh_pool().await;
    let owner = format!("bots-http-submit-{}", Uuid::new_v4());
    nod_server::db::initialize_database(&pool, &owner)
        .await
        .unwrap();
    let app = app_without_models(pool.clone(), &owner);
    let mut conn = pool.acquire().await.unwrap();
    let scout = create_bot(&mut conn, &owner, &test_profile("Scout"))
        .await
        .unwrap();
    drop(conn);

    // Valid bot submit: 200 ids, turn runs under the bot session.
    let (status, body) = call(
        &app,
        Method::POST,
        "/api/messages",
        Some(&json!({"text":"hello scout http","botId":scout}).to_string()),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let message_id = body["messageId"].as_str().unwrap();
    let turn_id = body["turnId"].as_str().unwrap();
    assert!(Uuid::parse_str(message_id).is_ok(), "{body}");
    assert!(Uuid::parse_str(turn_id).is_ok(), "{body}");
    assert!(body["threadId"].as_str().unwrap().len() > 0, "{body}");
    let (session_id, bot_id): (Uuid, Option<Uuid>) =
        sqlx::query_as("SELECT session_id,bot_id FROM turns WHERE id=$1")
            .bind(Uuid::parse_str(turn_id).unwrap())
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(session_id, scout);
    assert_eq!(bot_id, Some(scout));
    let stamped: Option<Uuid> = sqlx::query_scalar("SELECT bot_id FROM messages WHERE id=$1")
        .bind(Uuid::parse_str(message_id).unwrap())
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(stamped, Some(scout));

    // Unknown bot id: 404 removed.
    let (status, body) = call(
        &app,
        Method::POST,
        "/api/messages",
        Some(
            &json!({"text":"anyone?","botId":Uuid::new_v4()}).to_string(),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    assert_eq!(body["error"], "This bot was removed.");

    // /clear is refused in a bot chat with the documented text.
    let (status, body) = call(
        &app,
        Method::POST,
        "/api/messages",
        Some(&json!({"text":"/clear","botId":scout}).to_string()),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert!(
        body["error"]
            .as_str()
            .unwrap()
            .contains("/clear works in Nod"),
        "{body}"
    );

    // Malformed botId and empty text are 400s.
    let (status, body) = call(
        &app,
        Method::POST,
        "/api/messages",
        Some(r#"{"text":"hi","botId":"not-a-uuid"}"#),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(body["error"], "Invalid message.");
    let (status, body) = call(
        &app,
        Method::POST,
        "/api/messages",
        Some(&json!({"text":"","botId":scout}).to_string()),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(body["error"], "Invalid message.");
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn http_thread_stop_scopes_by_bot_and_all() {
    let pool = fresh_pool().await;

    // Each phase gets a fresh owner: Scout + Penny, one queued main
    // turn and one queued turn per bot.
    async fn fixture(pool: &PgPool) -> (axum::Router, String, Uuid, Uuid, Uuid, Uuid, Uuid, Uuid) {
        let owner = format!("bots-http-stop-{}", Uuid::new_v4());
        nod_server::db::initialize_database(pool, &owner)
            .await
            .unwrap();
        let app = app_without_models(pool.clone(), &owner);
        let mut conn = pool.acquire().await.unwrap();
        let scout = create_bot(&mut conn, &owner, &test_profile("Scout"))
            .await
            .unwrap();
        let penny = create_bot(&mut conn, &owner, &test_profile("Penny"))
            .await
            .unwrap();
        let thread_id = nod_server::thread::active_thread_on_conn(&mut conn, &owner)
            .await
            .unwrap();
        drop(conn);
        let main_turn = insert_queued_turn(pool, &owner, thread_id, None).await;
        let scout_turn = insert_queued_turn(pool, &owner, thread_id, Some(scout)).await;
        let penny_turn = insert_queued_turn(pool, &owner, thread_id, Some(penny)).await;
        (
            app, owner, scout, penny, main_turn, scout_turn, penny_turn, thread_id,
        )
    }

    // {} stops the main chat only; bot turns survive.
    let (app, _owner, _s, _p, main_turn, scout_turn, penny_turn, _t) =
        fixture(&pool).await;
    let (status, body) = call(&app, Method::POST, "/api/thread/stop", Some("{}")).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["cancelled"], 1, "{body}");
    assert_eq!(turn_status(&pool, main_turn).await, "cancelled");
    assert_eq!(turn_status(&pool, scout_turn).await, "queued");
    assert_eq!(turn_status(&pool, penny_turn).await, "queued");

    // No body at all also stops the main chat only.
    let (app, _owner, _s, _p, main_turn, scout_turn, _pt, _t) = fixture(&pool).await;
    let (status, body) = call(&app, Method::POST, "/api/thread/stop", None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["cancelled"], 1, "{body}");
    assert_eq!(turn_status(&pool, main_turn).await, "cancelled");
    assert_eq!(turn_status(&pool, scout_turn).await, "queued");

    // {botId} stops only that bot.
    let (app, _owner, scout, _p, main_turn, scout_turn, penny_turn, _t) =
        fixture(&pool).await;
    let (status, body) = call(
        &app,
        Method::POST,
        "/api/thread/stop",
        Some(&json!({"botId": scout}).to_string()),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["cancelled"], 1, "{body}");
    assert_eq!(turn_status(&pool, main_turn).await, "queued");
    assert_eq!(turn_status(&pool, scout_turn).await, "cancelled");
    assert_eq!(turn_status(&pool, penny_turn).await, "queued");

    // {botId, all:true}: the bot branch wins; all is not widened.
    let (app, _owner, scout, _p, main_turn, scout_turn, penny_turn, _t) =
        fixture(&pool).await;
    let (status, body) = call(
        &app,
        Method::POST,
        "/api/thread/stop",
        Some(&json!({"botId": scout, "all": true}).to_string()),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["cancelled"], 1, "{body}");
    assert_eq!(turn_status(&pool, main_turn).await, "queued");
    assert_eq!(turn_status(&pool, scout_turn).await, "cancelled");
    assert_eq!(turn_status(&pool, penny_turn).await, "queued");

    // {all:true} stops every chat.
    let (app, _owner, _s, _p, main_turn, scout_turn, penny_turn, _t) =
        fixture(&pool).await;
    let (status, body) = call(
        &app,
        Method::POST,
        "/api/thread/stop",
        Some(r#"{"all":true}"#),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["cancelled"], 3, "{body}");
    assert_eq!(turn_status(&pool, main_turn).await, "cancelled");
    assert_eq!(turn_status(&pool, scout_turn).await, "cancelled");
    assert_eq!(turn_status(&pool, penny_turn).await, "cancelled");

    // Refusals: all:false (with or without botId), unknown field,
    // malformed botId, unknown bot.
    let (app, _owner, scout, _p, _m, _s2, _pt, _t) = fixture(&pool).await;
    for (payload, want_status) in [
        (r#"{"all":false}"#.to_string(), StatusCode::BAD_REQUEST),
        (
            json!({"botId": scout, "all": false}).to_string(),
            StatusCode::BAD_REQUEST,
        ),
        (r#"{"everything":true}"#.to_string(), StatusCode::BAD_REQUEST),
        (r#"{"botId":"nope"}"#.to_string(), StatusCode::BAD_REQUEST),
        (
            json!({"botId": Uuid::new_v4()}).to_string(),
            StatusCode::NOT_FOUND,
        ),
    ] {
        let (status, body) = call(
            &app,
            Method::POST,
            "/api/thread/stop",
            Some(&payload),
        )
        .await;
        assert_eq!(status, want_status, "{payload}: {body}");
        if want_status == StatusCode::BAD_REQUEST {
            assert_eq!(body["error"], "Invalid request body.", "{payload}");
        } else {
            assert_eq!(body["error"], "This bot was removed.", "{payload}");
        }
    }
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn http_patch_account_bots_intro_seen_true_only() {
    let pool = fresh_pool().await;
    let owner = format!("bots-http-intro-{}", Uuid::new_v4());
    nod_server::db::initialize_database(&pool, &owner)
        .await
        .unwrap();
    let app = app_without_models(pool.clone(), &owner);

    // Default: the intro has not been seen.
    let (status, body) = call(&app, Method::GET, "/api/session", None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["settings"]["botsIntroSeen"], false, "{body}");

    // true sticks: response, a fresh session read, and the DB row.
    let (status, body) = call(
        &app,
        Method::PATCH,
        "/api/account",
        Some(r#"{"botsIntroSeen":true}"#),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["settings"]["botsIntroSeen"], true, "{body}");
    let (status, body) = call(&app, Method::GET, "/api/session", None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["settings"]["botsIntroSeen"], true, "{body}");
    let (seen,): (bool,) =
        sqlx::query_as("SELECT bots_intro_seen FROM account_settings WHERE owner_id=$1")
            .bind(&owner)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert!(seen);

    // true-only field: false, null, and a string are all 400s naming
    // the field, and none of them clears the stored true.
    for payload in [
        r#"{"botsIntroSeen":false}"#,
        r#"{"botsIntroSeen":null}"#,
        r#"{"botsIntroSeen":"true"}"#,
    ] {
        let (status, body) = call(&app, Method::PATCH, "/api/account", Some(payload)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{payload}: {body}");
        assert!(
            body["error"]
                .as_str()
                .unwrap()
                .contains("botsIntroSeen must be true"),
            "{payload}: {body}"
        );
    }
    // Unknown fields alongside a valid one are refused wholesale.
    let (status, body) = call(
        &app,
        Method::PATCH,
        "/api/account",
        Some(r#"{"botsIntroSeen":true,"teamBots":[]}"#),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(body["error"], "Check the request fields.");
    let (seen,): (bool,) =
        sqlx::query_as("SELECT bots_intro_seen FROM account_settings WHERE owner_id=$1")
            .bind(&owner)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert!(seen, "refused patches must not clear the stored true");
}
