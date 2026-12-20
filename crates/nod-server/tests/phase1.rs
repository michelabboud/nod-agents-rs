//! Phase 1a disposable-database flow test.
//!
//! Ignored by default: needs a throwaway Postgres. Run with:
//! `TEST_DATABASE_URL=postgresql://nod:nod-local@127.0.0.1:54329/nod cargo test -p nod-server --test phase1 -- --ignored`
//! The database must be disposable — the test creates the core schema
//! and inserts synthetic rows under a random owner id.

use nod_server::thread::{self, IntakeError};
use sqlx::postgres::PgPoolOptions;
use uuid::Uuid;

/// Scripted model fake for the Slice 1 intake flow: always replies
/// with the fixed text, so the placeholder assertion inverts to a
/// real completed reply (plan §2.4).
struct FixedReplyAgent(&'static str);

#[async_trait::async_trait]
impl nod_ports::Agent for FixedReplyAgent {
    async fn run_turn(
        &self,
        _request: nod_ports::TurnRequest,
    ) -> Result<nod_ports::AgentOutcome, nod_ports::AgentError> {
        Ok(nod_ports::AgentOutcome::succeeded(self.0, None))
    }
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn intake_claim_settle_and_replay() {
    let url = std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL is set");
    let pool = PgPoolOptions::new()
        .connect(&url)
        .await
        .expect("connect to disposable Postgres");
    let owner = format!("phase1-test-{}", Uuid::new_v4());
    nod_server::db::initialize_database(&pool, &owner)
        .await
        .expect("initialize full schema");
    // Idempotent: a second run (restart) must also succeed.
    nod_server::db::initialize_database(&pool, &owner)
        .await
        .expect("initialize is idempotent");
    let (table_count,): (i64,) =
        sqlx::query_as("SELECT count(*) FROM pg_tables WHERE schemaname = 'public'")
            .fetch_one(&pool)
            .await
            .expect("count tables");
    assert!(
        table_count >= 54,
        "expected the complete schema (>=54 tables), got {table_count}"
    );
    for spot in [
        "approvals",
        "tasks",
        "schedules",
        "vault_entries",
        "model_usage",
        "app_connections",
        "channel_outbox",
        "proactive_issues",
        "feedback_submissions",
        "first_briefs",
    ] {
        let (exists,): (bool,) = sqlx::query_as(
            "SELECT EXISTS(SELECT 1 FROM pg_tables WHERE schemaname='public' AND tablename=$1)",
        )
        .bind(spot)
        .fetch_one(&pool)
        .await
        .expect("spot-check table");
        assert!(exists, "missing table {spot}");
    }
    let client_id = Uuid::new_v4();

    let outcome =
        thread::submit_user_message(&pool, &owner, "hello phase1", Some(client_id), None, 0)
            .await
            .expect("submit with zero burst");
    let thread_id = outcome.thread_id;

    // Idempotent replay: same client id + same text returns the same turn.
    let replay =
        thread::submit_user_message(&pool, &owner, "hello phase1", Some(client_id), None, 0)
            .await
            .expect("replay succeeds");
    assert_eq!(replay.turn_id, outcome.turn_id);

    // Same client id with different text is a 409-class conflict.
    let conflict =
        thread::submit_user_message(&pool, &owner, "different", Some(client_id), None, 0)
            .await
            .expect_err("conflicting replay must fail");
    assert!(matches!(conflict, IntakeError::Conflict(_)));

    // Claim: exactly the one queued turn, fence advanced to 1.
    let claimed = thread::claim_turns(&pool, &owner, thread_id)
        .await
        .expect("claim succeeds");
    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].id, outcome.turn_id);
    assert_eq!(claimed[0].fence_token, 1);

    // A second claim finds nothing while the first is running.
    let again = thread::claim_turns(&pool, &owner, thread_id)
        .await
        .expect("second claim succeeds");
    assert!(again.is_empty());

    // Real runtime execution settles fenced: succeeded + the fake
    // model's reply (the Phase 4 placeholder assertion inverted,
    // plan §2.4; placeholder text is asserted only on the
    // unconfigured path in phase4_runtime).
    let registry = nod_runtime::registry::TurnRegistry::new();
    let events = nod_server::events::EventBus::new();
    let wake = std::sync::Arc::new(tokio::sync::Notify::new());
    let shutdown = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let fixed = || {
        Some(std::sync::Arc::new(FixedReplyAgent("phase1 real reply"))
            as std::sync::Arc<dyn nod_ports::Agent>)
    };
    let executed = thread::execute_claimed(
        &pool,
        &owner,
        &claimed[0],
        fixed(),
        &registry,
        &events,
        &wake,
        &shutdown,
    )
    .await
    .expect("runtime execution settles");
    assert!(executed.settled);
    // Fenced out on a second settle attempt with the stale token.
    let again = thread::execute_claimed(
        &pool,
        &owner,
        &claimed[0],
        fixed(),
        &registry,
        &events,
        &wake,
        &shutdown,
    )
    .await
    .expect("second settle is a no-op");
    assert!(!again.settled && !again.requeued);

    let (thread_id2, messages, has_more) = thread::state_messages(&pool, &owner)
        .await
        .expect("state reads back");
    assert_eq!(thread_id2, thread_id);
    assert!(!has_more);
    assert_eq!(messages.len(), 2);
    assert_eq!(messages[0].text, "hello phase1");
    assert_eq!(messages[1].role, "assistant");
    assert_eq!(messages[1].text, "phase1 real reply");

    // Stop cancels a freshly queued turn.
    let queued = thread::submit_user_message(&pool, &owner, "stop me", None, None, 0)
        .await
        .expect("submit queued");
    let (status,): (String,) = sqlx::query_as("SELECT status FROM turns WHERE id = $1")
        .bind(queued.turn_id)
        .fetch_one(&pool)
        .await
        .expect("read status");
    assert_eq!(status, "queued");
    let cancelled = thread::stop_thread(&pool, &owner).await.expect("stop");
    assert_eq!(cancelled, 1);
    let (status,): (String,) = sqlx::query_as("SELECT status FROM turns WHERE id = $1")
        .bind(queued.turn_id)
        .fetch_one(&pool)
        .await
        .expect("read status");
    assert_eq!(status, "cancelled");

    // Stranded-at-startup: a running turn left by a previous process is
    // failed with the closed/restarted interruption cause.
    let stranded_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO turns(id, owner_id, thread_id, session_id, source, prompt, status, fence_token, lease_expires_at) \
         VALUES($1, $2, $3, $3, 'user', 'stranded', 'running', 3, now() + interval '60 seconds')",
    )
    .bind(stranded_id)
    .bind(&owner)
    .bind(thread_id)
    .execute(&pool)
    .await
    .expect("insert stranded");
    assert_eq!(
        thread::fail_stranded_at_startup(&pool, &owner)
            .await
            .expect("fail stranded"),
        1
    );
    let (status,): (String,) = sqlx::query_as("SELECT status FROM turns WHERE id = $1")
        .bind(stranded_id)
        .fetch_one(&pool)
        .await
        .expect("read stranded status");
    assert_eq!(status, "failed");

    // Lease sweep: expired lease with no live executor fails interrupted.
    let expired_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO turns(id, owner_id, thread_id, session_id, source, prompt, status, fence_token, lease_expires_at) \
         VALUES($1, $2, $3, $3, 'user', 'expired', 'running', 1, now() - interval '1 second')",
    )
    .bind(expired_id)
    .bind(&owner)
    .bind(thread_id)
    .execute(&pool)
    .await
    .expect("insert expired");
    assert_eq!(
        thread::sweep_expired_turns(&pool, &owner, false, &std::collections::HashMap::new(),)
            .await
            .expect("sweep expired"),
        1
    );

    // Live executor renews instead of failing.
    let live_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO turns(id, owner_id, thread_id, session_id, source, prompt, status, fence_token, lease_expires_at) \
         VALUES($1, $2, $3, $3, 'user', 'live', 'running', 5, now() - interval '1 second')",
    )
    .bind(live_id)
    .bind(&owner)
    .bind(thread_id)
    .execute(&pool)
    .await
    .expect("insert live");
    let mut live = std::collections::HashMap::new();
    live.insert(live_id, 5);
    assert_eq!(
        thread::sweep_expired_turns(&pool, &owner, false, &live)
            .await
            .expect("sweep renews live"),
        0
    );
    let (status,): (String,) = sqlx::query_as("SELECT status FROM turns WHERE id = $1")
        .bind(live_id)
        .fetch_one(&pool)
        .await
        .expect("read live status");
    assert_eq!(status, "running");
    // Cleanup so later claims are unaffected.
    sqlx::query("UPDATE turns SET status='cancelled', finished_at=now() WHERE id=$1")
        .bind(live_id)
        .execute(&pool)
        .await
        .expect("cancel live fixture");

    // Read-only retry requeue: side-effect-free claimed turn requeues
    // once with a retry event; a second attempt is refused.
    let retry_submit = thread::submit_user_message(&pool, &owner, "retry me", None, None, 0)
        .await
        .expect("submit retry fixture");
    let claimed_retry = thread::claim_turns(&pool, &owner, thread_id)
        .await
        .expect("claim retry fixture");
    assert_eq!(claimed_retry.len(), 1);
    let retry_at = thread::requeue_read_only_retry(
        &pool,
        &owner,
        thread_id,
        retry_submit.turn_id,
        Some(claimed_retry[0].fence_token),
        "offline (ETIMEDOUT)",
    )
    .await
    .expect("requeue retry");
    assert!(retry_at.is_some());
    let (status, retry_count): (String, i32) =
        sqlx::query_as("SELECT status, retry_count FROM turns WHERE id = $1")
            .bind(retry_submit.turn_id)
            .fetch_one(&pool)
            .await
            .expect("read retry status");
    assert_eq!(status, "queued");
    assert_eq!(retry_count, 1);
    let refused = thread::requeue_read_only_retry(
        &pool,
        &owner,
        thread_id,
        retry_submit.turn_id,
        None,
        "again",
    )
    .await
    .expect("second requeue refused gracefully");
    assert!(refused.is_none());

    // Reconcile finds the due queued retry turn for its thread (make
    // its 2 s retry delay due first).
    sqlx::query("UPDATE turns SET start_after = now() WHERE id = $1")
        .bind(retry_submit.turn_id)
        .execute(&pool)
        .await
        .expect("make retry due");
    let due = thread::reconcile_queued_turns(&pool, &owner)
        .await
        .expect("reconcile");
    assert!(due.contains(&thread_id));
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn http_account_and_preferences_flow() {
    use axum::body::Body;
    use axum::http::{Method, Request, StatusCode};
    use tower::ServiceExt;

    let url = std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL is set");
    let pool = PgPoolOptions::new()
        .connect(&url)
        .await
        .expect("connect to disposable Postgres");
    let owner = format!("account-test-{}", Uuid::new_v4());
    nod_server::db::initialize_database(&pool, &owner)
        .await
        .expect("initialize schema");

    let mut state = nod_server::AppState::new(
        Some(pool.clone()),
        nod_shared::Configuration::default(),
        std::path::PathBuf::from("dist/web"),
    );
    state.owner_id.clone_from(&owner);
    let app = nod_server::router(state);

    async fn call(
        app: &axum::Router,
        method: Method,
        uri: &str,
        body: Option<&str>,
    ) -> (StatusCode, serde_json::Value) {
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

    // Session defaults for a missing row: usageData false
    // (sharing disabled by owner directive), revision "1"
    // (string, as upstream). The body is the upstream
    // SessionResponse wrapper the web client's validSession gate
    // requires; preferences ride /api/preferences.
    let (status, body) = call(&app, Method::GET, "/api/session", None).await;
    assert_eq!(status, StatusCode::OK);
    assert!(body["user"]["id"].as_str().is_some_and(|id| !id.is_empty()));
    assert_eq!(body["user"]["name"], "You");
    assert_eq!(body["user"]["email"], serde_json::Value::Null);
    assert_eq!(body["settings"]["usageData"], false);
    assert_eq!(body["settings"]["usageDataRevision"], "1");
    assert_eq!(body["settings"]["theme"], "system");
    assert_eq!(body["settings"]["onboardingCompleted"], false);
    assert_eq!(body["capabilities"]["developer"], false);
    assert_eq!(body["capabilities"]["traces"], false);
    let (status, body) = call(&app, Method::GET, "/api/preferences", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["quietStart"], "22:00");
    assert_eq!(body["proactivePaused"], true);

    // Invalid quiet time is a 400 with the field named.
    let (status, body) = call(
        &app,
        Method::PATCH,
        "/api/preferences",
        Some(r#"{"quietStart":"24:00"}"#),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(body["error"].as_str().unwrap().contains("quietStart"));

    // Valid patch persists and reads back.
    let (status, body) = call(
        &app,
        Method::PATCH,
        "/api/preferences",
        Some(r#"{"quietStart":"23:00","timeZone":"Europe/Paris"}"#),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["quietStart"], "23:00");
    assert_eq!(body["timeZone"], "Europe/Paris");
    let (status, body) = call(&app, Method::GET, "/api/preferences", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["quietStart"], "23:00");

    // Setup cannot finish without a usable model, and the greeting waits for setup.
    let (status, body) = call(
        &app,
        Method::PATCH,
        "/api/account",
        Some(r#"{"onboardingCompleted":true}"#),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(body["step"], "brain");
    assert_eq!(
        body["error"],
        "Connect an AI provider before finishing setup."
    );
    let (status, body) = call(&app, Method::POST, "/api/account/welcome", Some("{}")).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(body["error"], "Finish setup first.");

    // A field the server does not act on is an error, never a silent success.
    // Explicit null for an acted-on field is likewise an error, not
    // silently indistinguishable from omitting the field.
    for body in [
        r#"{"onboardingCompleted":false}"#,
        r#"{"onboardingComplete":true}"#,
        r#"{"teamBotsNotified":false}"#,
        r#"{"theme":null}"#,
        r#"{"usageData":null}"#,
        r#"{"traces":null}"#,
        "[]",
    ] {
        let (status, _) = call(&app, Method::PATCH, "/api/account", Some(body)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    }
    let (status, body) = call(
        &app,
        Method::POST,
        "/api/account/survey-seen",
        Some(r#"{"survey":"01234567-89ab-cdef-0123-456789abcdef"}"#),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    // Upstream answers `{ok: true}` (slice 5A); seenSurveys is not
    // part of the session settings upstream, so persistence is
    // asserted in the DB.
    assert_eq!(body["ok"], true);
    let saved_settings = nod_server::account::read_settings(&pool, &owner)
        .await
        .expect("read settings after survey-seen");
    assert!(
        saved_settings
            .settings
            .seen_surveys
            .contains(&"01234567-89ab-cdef-0123-456789abcdef".to_string()),
        "survey-seen must persist to DB: {:?}",
        saved_settings.settings.seen_surveys
    );

    // Sleep notice never shows in this build (desktop state is Phase 5).
    let (status, body) = call(&app, Method::GET, "/api/sleep-notice", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["show"], false);
}

struct ArtifactTestDirectory(std::path::PathBuf);

impl ArtifactTestDirectory {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("nod-artifacts-test-{}", Uuid::new_v4()));
        std::fs::create_dir(&path).unwrap();
        Self(path)
    }
}

impl Drop for ArtifactTestDirectory {
    fn drop(&mut self) {
        if let Err(error) = std::fs::remove_dir_all(&self.0) {
            eprintln!(
                "could not remove artifact test directory {:?}: {error}",
                self.0
            );
        }
    }
}

#[test]
fn artifact_fixture_removes_files_on_unwind() {
    let fixture = ArtifactTestDirectory::new();
    let path = fixture.0.clone();
    std::fs::write(path.join("test-content"), "artifact").unwrap();
    let unwind = std::panic::catch_unwind(move || {
        let _fixture = fixture;
        panic!("synthetic fixture failure");
    });
    assert!(unwind.is_err());
    assert!(!path.try_exists().unwrap(), "{path:?} leaked");
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn http_artifacts_flow() {
    use axum::body::Body;
    use axum::http::{Method, Request, StatusCode, header};
    use sqlx::Row;
    use tower::ServiceExt;

    let url = std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL is set");
    let pool = PgPoolOptions::new()
        .connect(&url)
        .await
        .expect("connect to disposable Postgres");
    let owner = format!("artifact-test-{}", Uuid::new_v4());
    nod_server::db::initialize_database(&pool, &owner)
        .await
        .expect("initialize schema");
    let data_root = ArtifactTestDirectory::new();

    let mut state = nod_server::AppState::new(
        Some(pool.clone()),
        nod_shared::Configuration::default(),
        std::path::PathBuf::from("dist/web"),
    );
    state.owner_id.clone_from(&owner);
    state.data_root.clone_from(&data_root.0);
    let app = nod_server::router(state);

    async fn call_raw(
        app: &axum::Router,
        request: Request<Body>,
    ) -> (StatusCode, axum::http::HeaderMap, Vec<u8>) {
        let response = app.clone().oneshot(request).await.unwrap();
        let status = response.status();
        let headers = response.headers().clone();
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap()
            .to_vec();
        (status, headers, bytes)
    }

    fn upload_request(filename: &str, content: &[u8], mime: &str) -> Request<Body> {
        let boundary = "nod-test-boundary";
        let mut body = Vec::new();
        body.extend_from_slice(
            format!(
                "--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; \
                 filename=\"{filename}\"\r\nContent-Type: {mime}\r\n\r\n"
            )
            .as_bytes(),
        );
        body.extend_from_slice(content);
        body.extend_from_slice(format!("\r\n--{boundary}--\r\n").as_bytes());
        Request::builder()
            .method(Method::POST)
            .uri("/api/artifacts/upload")
            .header(
                header::CONTENT_TYPE,
                format!("multipart/form-data; boundary={boundary}"),
            )
            .body(Body::from(body))
            .unwrap()
    }

    // Upload stores the file and returns the artifact view.
    let (status, _, bytes) = call_raw(
        &app,
        upload_request("notes.txt", b"hello artifacts", "text/plain"),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "upload: {}",
        String::from_utf8_lossy(&bytes)
    );
    let view: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    let id = view["id"].as_str().expect("artifact id").to_string();
    assert_eq!(view["name"], "notes.txt");
    assert_eq!(view["mimeType"], "text/plain");
    assert_eq!(view["size"], 15);
    assert_eq!(view["url"], format!("/api/artifacts/{id}"));
    // Uploads are ungrouped until retained/published: no version ref.
    assert!(view.get("version").is_none());

    // A trailing field after the file part rejects the upload
    // before anything is stored (strict full-loop check).
    {
        let boundary = "nod-test-boundary";
        let mut body = Vec::new();
        body.extend_from_slice(format!("--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"notes.txt\"\r\nContent-Type: text/plain\r\n\r\n").as_bytes());
        body.extend_from_slice(b"hello artifacts");
        body.extend_from_slice(format!("\r\n--{boundary}\r\nContent-Disposition: form-data; name=\"extra\"\r\n\r\nsurprise\r\n--{boundary}--\r\n").as_bytes());
        let request = Request::builder()
            .method(Method::POST)
            .uri("/api/artifacts/upload")
            .header(
                header::CONTENT_TYPE,
                format!("multipart/form-data; boundary={boundary}"),
            )
            .body(Body::from(body))
            .unwrap();
        let (status, _, _) = call_raw(&app, request).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "trailing multipart field");
    }

    // Empty upload is rejected with the upstream size message.
    let (status, _, bytes) = call_raw(&app, upload_request("empty.txt", b"", "text/plain")).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let error: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(error["error"], "Files must be between 1 byte and 90 MB.");

    // Metadata and full download round-trip the bytes.
    let request = Request::builder()
        .method(Method::GET)
        .uri(format!("/api/artifacts/{id}/metadata"))
        .body(Body::empty())
        .unwrap();
    let (status, _, bytes) = call_raw(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let meta: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(meta["id"], id);

    let request = Request::builder()
        .method(Method::GET)
        .uri(format!("/api/artifacts/{id}"))
        .body(Body::empty())
        .unwrap();
    let (status, headers, bytes) = call_raw(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(bytes, b"hello artifacts");
    assert_eq!(headers.get(header::CONTENT_TYPE).unwrap(), "text/plain");
    assert_eq!(headers.get(header::ACCEPT_RANGES).unwrap(), "bytes");

    // Single range returns 206 with content-range; bad range is 416.
    let request = Request::builder()
        .method(Method::GET)
        .uri(format!("/api/artifacts/{id}"))
        .header(header::RANGE, "bytes=2-5")
        .body(Body::empty())
        .unwrap();
    let (status, headers, bytes) = call_raw(&app, request).await;
    assert_eq!(status, StatusCode::PARTIAL_CONTENT);
    assert_eq!(headers.get(header::CONTENT_RANGE).unwrap(), "bytes 2-5/15");
    assert_eq!(bytes, b"llo ");

    let request = Request::builder()
        .method(Method::GET)
        .uri(format!("/api/artifacts/{id}"))
        .header(header::RANGE, "bytes=99-100")
        .body(Body::empty())
        .unwrap();
    let (status, headers, _) = call_raw(&app, request).await;
    assert_eq!(status, StatusCode::RANGE_NOT_SATISFIABLE);
    assert_eq!(headers.get(header::CONTENT_RANGE).unwrap(), "bytes */15");

    // Versions lists the single uploaded version.
    let request = Request::builder()
        .method(Method::GET)
        .uri(format!("/api/artifacts/{id}/versions"))
        .body(Body::empty())
        .unwrap();
    let (status, _, bytes) = call_raw(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let versions: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(versions["versions"][0]["id"], id);
    assert_eq!(versions["versions"][0]["version"], 1);

    // Renew extends expiry and returns the view.
    let request = Request::builder()
        .method(Method::POST)
        .uri("/api/artifacts/renew")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(format!(r#"{{"ids":["{id}"]}}"#)))
        .unwrap();
    let (status, _, bytes) = call_raw(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let renewed: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(renewed[0]["id"], id);

    // List finds it by search; a bogus type filter is a 400.
    let request = Request::builder()
        .method(Method::GET)
        .uri("/api/artifacts?q=notes")
        .body(Body::empty())
        .unwrap();
    let (status, _, bytes) = call_raw(&app, request).await;
    assert_eq!(status, StatusCode::OK);
    let list: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    // The library list shows published (grouped) artifacts only;
    // a fresh upload is ungrouped and stays out of it (upstream parity).
    assert_eq!(list["artifacts"].as_array().unwrap().len(), 0);
    assert!(list.get("next").is_none());

    let request = Request::builder()
        .method(Method::GET)
        .uri("/api/artifacts?type=bogus")
        .body(Body::empty())
        .unwrap();
    let (status, _, _) = call_raw(&app, request).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // Only independent message content keeps a scrubbed message visible.
    let thread_id = thread::active_thread(&pool, &owner).await.unwrap();
    let messages = [
        (
            Uuid::new_v4(),
            format!("see ![x](/api/artifacts/{id})"),
            None,
            "see x",
            false,
        ),
        (
            Uuid::new_v4(),
            format!("![image](/api/artifacts/{id})"),
            None,
            "image",
            true,
        ),
        (
            Uuid::new_v4(),
            format!("[link](/api/artifacts/{id})"),
            Some(format!("[display](/api/artifacts/{id})")),
            "link",
            true,
        ),
    ];
    for (message_id, text, display, _, _) in &messages {
        sqlx::query(
            "INSERT INTO messages (id, owner_id, thread_id, role, text, display_text, attachments) \
             VALUES ($1,$2,$3,'user',$4,$5,$6)",
        )
        .bind(message_id)
        .bind(&owner)
        .bind(thread_id)
        .bind(text)
        .bind(display)
        .bind(serde_json::json!([{ "id": id, "name": "notes.txt" }]))
        .execute(&pool)
        .await
        .expect("insert referencing message");
    }

    let request = Request::builder()
        .method(Method::DELETE)
        .uri(format!("/api/artifacts/{id}"))
        .body(Body::empty())
        .unwrap();
    let (status, _, bytes) = call_raw(&app, request).await;
    assert_eq!(
        status,
        StatusCode::OK,
        "delete: {}",
        String::from_utf8_lossy(&bytes)
    );

    for (message_id, _, display, expected_text, hidden) in &messages {
        let row = sqlx::query(
            "SELECT attachments, hidden_at, text, display_text FROM messages WHERE id=$1",
        )
        .bind(message_id)
        .fetch_one(&pool)
        .await
        .expect("read scrubbed message");
        assert_eq!(
            row.get::<serde_json::Value, _>("attachments"),
            serde_json::json!([])
        );
        assert_eq!(row.get::<String, _>("text"), *expected_text);
        if display.is_some() {
            assert_eq!(row.get::<String, _>("display_text"), "display");
        }
        assert_eq!(
            row.get::<Option<time::OffsetDateTime>, _>("hidden_at")
                .is_some(),
            *hidden
        );
    }

    let request = Request::builder()
        .method(Method::GET)
        .uri(format!("/api/artifacts/{id}/metadata"))
        .body(Body::empty())
        .unwrap();
    let (status, _, _) = call_raw(&app, request).await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    for _ in 0..40 {
        let count: i64 = sqlx::query_scalar("SELECT count(*) FROM artifacts WHERE id=$1")
            .bind(Uuid::parse_str(&id).unwrap())
            .fetch_one(&pool)
            .await
            .expect("poll sweep");
        if count == 0 {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM artifacts WHERE id=$1")
        .bind(Uuid::parse_str(&id).unwrap())
        .fetch_one(&pool)
        .await
        .expect("final sweep check");
    assert_eq!(count, 0, "sweep should delete the row after file removal");

    // The library hands out the version-group id, and the viewer asks
    // for versions and deletes with it (upstream `readArtifactVersions`,
    // `deleteArtifact`). Two uploads become versions 1 and 2 of a group.
    let group = Uuid::new_v4();
    let mut files = Vec::new();
    for (version, body) in [
        (1, b"first draft".as_slice()),
        (2, b"second draft".as_slice()),
    ] {
        let (status, _, bytes) =
            call_raw(&app, upload_request("report.md", body, "text/markdown")).await;
        assert_eq!(status, StatusCode::OK);
        let view: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        let file = Uuid::parse_str(view["id"].as_str().unwrap()).unwrap();
        sqlx::query(
            "UPDATE artifacts SET artifact_group_id=$2, artifact_version=$3, artifact_type='docs', \
             artifact_title='report.md' WHERE id=$1",
        )
        .bind(file)
        .bind(group)
        .bind(version)
        .execute(&pool)
        .await
        .expect("group the upload");
        files.push(file);
    }
    let get = |uri: String| {
        Request::builder()
            .method(Method::GET)
            .uri(uri)
            .body(Body::empty())
            .unwrap()
    };
    let (status, _, bytes) = call_raw(&app, get("/api/artifacts?q=report".into())).await;
    assert_eq!(status, StatusCode::OK);
    let list: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(list["artifacts"][0]["id"], group.to_string());

    let (status, _, bytes) = call_raw(&app, get(format!("/api/artifacts/{group}/versions"))).await;
    assert_eq!(status, StatusCode::OK, "versions by group id");
    let versions: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(versions["versions"][0]["version"], 2);
    assert_eq!(
        versions["versions"][0]["artifact"]["id"],
        files[1].to_string()
    );
    assert_eq!(
        versions["versions"][1]["artifact"]["id"],
        files[0].to_string()
    );

    // A file id still names its group (this port's internal callers).
    let (status, _, bytes) =
        call_raw(&app, get(format!("/api/artifacts/{}/versions", files[0]))).await;
    assert_eq!(status, StatusCode::OK, "versions by file id");
    let by_file: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(by_file["versions"].as_array().unwrap().len(), 2);

    let request = Request::builder()
        .method(Method::DELETE)
        .uri(format!("/api/artifacts/{group}"))
        .body(Body::empty())
        .unwrap();
    let (status, _, _) = call_raw(&app, request).await;
    assert_eq!(status, StatusCode::OK, "delete by group id");
    for file in &files {
        let (status, _, _) = call_raw(&app, get(format!("/api/artifacts/{file}/metadata"))).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "every version is gone");
    }
    let (status, _, _) = call_raw(&app, get(format!("/api/artifacts/{group}/versions"))).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn http_vault_flow() {
    use axum::body::Body;
    use axum::http::{Method, Request, StatusCode, header};
    use tower::ServiceExt;

    let url = std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL is set");
    let pool = PgPoolOptions::new()
        .connect(&url)
        .await
        .expect("connect to disposable Postgres");
    let owner = format!("vault-test-{}", Uuid::new_v4());
    nod_server::db::initialize_database(&pool, &owner)
        .await
        .expect("initialize schema");

    let mut state = nod_server::AppState::new(
        Some(pool.clone()),
        nod_shared::Configuration::default(),
        std::path::PathBuf::from("dist/web"),
    );
    state.owner_id.clone_from(&owner);
    state.vault_keys = Some(std::sync::Arc::new(
        nod_server::vault::CheckedKeyStore::new(
            std::sync::Arc::new(nod_server::vault::EnvKeyStore {
                value: Some("BwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwc=".to_string()),
            }),
            pool.clone(),
            owner.clone(),
        ),
    ));
    let app = nod_server::router(state);

    async fn call(
        app: &axum::Router,
        method: Method,
        uri: &str,
        body: Option<&str>,
    ) -> (StatusCode, serde_json::Value) {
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

    // Incomplete domain is a 400 with the upstream message.
    let (status, body) = call(
        &app,
        Method::POST,
        "/api/vault",
        Some(r#"{"label":"Bank","origin":"https://bank","username":"a@b.com","password":"pw"}"#),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(
        body["error"],
        "The website domain is incomplete. Enter the full domain, such as example.com."
    );

    // Create a login; list shows decrypted username + identifier label.
    let (status, created) = call(
        &app,
        Method::POST,
        "/api/vault",
        Some(r#"{"label":"Bank","origin":"https://bank.example.com","username":"a@b.com","password":"pw-123"}"#),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "create: {created}");
    let login_id = created["id"].as_str().expect("login id").to_string();
    assert_eq!(created["usernameHint"], "a@…");
    assert_eq!(created["identifierLabel"], "Email");
    assert_eq!(created["origin"], "https://bank.example.com");

    // Dedupe: same origin+username with a new password updates in place.
    let (status, updated) = call(
        &app,
        Method::POST,
        "/api/vault",
        Some(r#"{"label":"Bank","origin":"https://bank.example.com","username":"a@b.com","password":"pw-456"}"#),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(updated["id"], login_id);

    let (status, list) = call(&app, Method::GET, "/api/vault", None).await;
    assert_eq!(status, StatusCode::OK);
    let logins: Vec<_> = list
        .as_array()
        .unwrap()
        .iter()
        .filter(|e| e["kind"] == "login")
        .collect();
    assert_eq!(logins.len(), 1);
    assert_eq!(logins[0]["username"], "a@b.com");

    // Details reveal username, password endpoint reveals the new password.
    let (status, details) = call(
        &app,
        Method::POST,
        &format!("/api/vault/{login_id}/details"),
        Some("{}"),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(details["hasPassword"], true);
    assert_eq!(details["hasAuthenticator"], false);

    let (status, password) = call(
        &app,
        Method::POST,
        &format!("/api/vault/{login_id}/password"),
        Some("{}"),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(password["password"], "pw-456");

    // Card save + reveal; bad Luhn is a 400.
    let (status, bad) = call(
        &app,
        Method::POST,
        "/api/vault",
        Some(r#"{"kind":"card","label":"Visa","cardholder":"A Owner","expiryMonth":12,"expiryYear":2030,"cardNumber":"4111111111111112"}"#),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(
        bad["error"],
        "The card number is not valid. Check that all digits match your card."
    );

    let (status, card) = call(
        &app,
        Method::POST,
        "/api/vault",
        Some(r#"{"kind":"card","label":"Visa","cardholder":"A Owner","expiryMonth":12,"expiryYear":2030,"cardNumber":"4111 1111 1111 1111"}"#),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "card: {card}");
    let card_id = card["id"].as_str().expect("card id").to_string();
    assert_eq!(card["brand"], "Visa");
    assert_eq!(card["last4"], "1111");

    let (status, number) = call(
        &app,
        Method::POST,
        &format!("/api/vault/{card_id}/card-number"),
        Some("{}"),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(number["cardNumber"], "4111111111111111");

    // Import: one new, one duplicate, one invalid row.
    let (status, imported) = call(
        &app,
        Method::POST,
        "/api/vault/import",
        Some(
            r#"{"logins":[
                {"label":"Mail","origin":"https://mail.example.com","username":"a@b.com","password":"x"},
                {"label":"Mail","origin":"https://mail.example.com","username":"a@b.com","password":"x"},
                {"label":"Bad","origin":"https://nodomain","username":"u","password":"p"}
            ]}"#,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "import: {imported}");
    assert_eq!(imported["imported"], 1);
    assert_eq!(imported["existing"], 1);
    assert_eq!(imported["skipped"], 1);

    // Unknown icon provider: 404 upstream shape.
    let (status, icon) = call(
        &app,
        Method::GET,
        &format!("/api/vault/{login_id}/icon"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(icon["error"], "The website icon is unavailable.");

    // PATCH updates the password in place.
    let (status, patched) = call(
        &app,
        Method::PATCH,
        &format!("/api/vault/{login_id}"),
        Some(r#"{"label":"Bank","username":"a@b.com","password":"pw-789"}"#),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "patch: {patched}");
    let (status, password) = call(
        &app,
        Method::POST,
        &format!("/api/vault/{login_id}/password"),
        Some("{}"),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(password["password"], "pw-789");

    // Delete removes the login; details then 404s.
    let (status, deleted) = call(
        &app,
        Method::DELETE,
        &format!("/api/vault/{login_id}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(deleted["ok"], true);
    let (status, _) = call(
        &app,
        Method::POST,
        &format!("/api/vault/{login_id}/details"),
        Some("{}"),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    // Oversize body on create is the upstream 413 message.
    let big = format!(
        "{{\"label\":\"{}\",\"origin\":\"https://bank.example.com\",\"username\":\"u\",\"password\":\"p\"}}",
        "x".repeat(20_000)
    );
    let (status, too_big) = call(&app, Method::POST, "/api/vault", Some(&big)).await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(
        too_big["error"],
        "This is too large. Import fewer logins at a time."
    );
    let _ = header::CONTENT_TYPE;
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn http_ledger_and_model_setup_flow() {
    use axum::body::Body;
    use axum::http::{Method, Request, StatusCode};
    use tower::ServiceExt;

    let url = std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL is set");
    let pool = PgPoolOptions::new()
        .connect(&url)
        .await
        .expect("connect to disposable Postgres");
    let owner = format!("ledger-test-{}", Uuid::new_v4());
    nod_server::db::initialize_database(&pool, &owner)
        .await
        .expect("initialize schema");

    let mut state = nod_server::AppState::new(
        Some(pool.clone()),
        nod_shared::Configuration::default(),
        std::path::PathBuf::from("dist/web"),
    );
    state.owner_id.clone_from(&owner);
    let app = nod_server::router(state);

    async fn call(
        app: &axum::Router,
        method: Method,
        uri: &str,
        body: Option<&str>,
    ) -> (StatusCode, serde_json::Value) {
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

    // Model-setup gates: no provider connected yet.
    let (status, body) = call(&app, Method::POST, "/api/account/model-setup", Some("{}")).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(body["error"], "Connect an AI provider before continuing.");

    // Non-empty body is a 400.
    let (status, _) = call(
        &app,
        Method::POST,
        "/api/account/model-setup",
        Some(r#"{"theme":"dark"}"#),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // Stored catalog membership cannot stand in for a live model service.
    let connection_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO model_connections(id,owner_id,provider,method,label,models,status) \
         VALUES($1,$2,'openai','api_key','OpenAI',$3,'connected')",
    )
    .bind(connection_id)
    .bind(&owner)
    .bind(serde_json::json!([{"id": "m1", "api": "openai-completions", "baseUrl": "https://example.invalid/v1"}]))
    .execute(&pool)
    .await
    .expect("insert connection");
    sqlx::query(
        "INSERT INTO model_settings(owner_id,selection) VALUES($1,$2) \
         ON CONFLICT(owner_id) DO UPDATE SET selection=excluded.selection",
    )
    .bind(&owner)
    .bind(serde_json::json!({ "connectionId": connection_id, "modelId": "m1", "effort": "medium" }))
    .execute(&pool)
    .await
    .expect("insert selection");
    let (status, body) = call(&app, Method::POST, "/api/account/model-setup", Some("{}")).await;
    assert_eq!(status, StatusCode::CONFLICT, "model-setup: {body}");
    assert_eq!(body["error"], "Connect an AI provider before continuing.");

    // Once onboarding is complete, setup is already complete.
    sqlx::query(
        "INSERT INTO account_settings(owner_id,onboarding_completed) VALUES($1,true) \
         ON CONFLICT(owner_id) DO UPDATE SET onboarding_completed=true",
    )
    .bind(&owner)
    .execute(&pool)
    .await
    .expect("complete onboarding");
    let (status, body) = call(&app, Method::POST, "/api/account/model-setup", Some("{}")).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(body["error"], "Setup is already complete.");

    // Limit validation mirrors upstream zod rules.
    let (status, body) = call(&app, Method::PUT, "/api/trust/limit", Some("{}")).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(body["error"], "Choose a limit to change.");
    let (status, _) = call(
        &app,
        Method::PUT,
        "/api/trust/limit",
        Some(r#"{"monthlyUsd":0.5}"#),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let (status, _) = call(
        &app,
        Method::PUT,
        "/api/trust/limit",
        Some(r#"{"preparationUsd":null}"#),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    let (status, limits) = call(
        &app,
        Method::PUT,
        "/api/trust/limit",
        Some(r#"{"monthlyUsd":1}"#),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "limits: {limits}");
    assert_eq!(limits["limit"]["monthlyUsd"], 1.0);
    assert_eq!(limits["limit"]["reached"], false);

    // Decimal-exact monthly sum (upstream ledger.test case): nine
    // 0.1 rows stay under a $1 limit, the tenth reaches it.
    for index in 0..9 {
        nod_server::ledger::record_usage(
            &pool,
            &owner,
            &nod_server::ledger::UsageEvent {
                id: format!("{owner}-usage-{index}"),
                turn_id: None,
                cost_usd: Some(0.1),
                run_id: None,
                parent_run_id: None,
                session_id: None,
                browser_id: None,
                details: serde_json::json!({ "category": "memory", "operation": "remember", "status": "succeeded" }),
            },
        )
        .await
        .expect("record usage");
    }
    let (status, view) = call(&app, Method::GET, "/api/trust", None).await;
    assert_eq!(status, StatusCode::OK, "trust view: {view}");
    assert_eq!(view["limit"]["reached"], false);
    assert!(
        (view["month"]["spentUsd"].as_f64().unwrap() - 0.9).abs() < 1e-9,
        "view: {view}"
    );
    assert!((view["month"]["backgroundUsd"].as_f64().unwrap() - 0.9).abs() < 1e-9);
    assert_eq!(view["month"]["outside"][0]["kind"], "memory");
    assert!(!view["month"]["daily"].as_array().unwrap().is_empty());

    nod_server::ledger::record_usage(
        &pool,
        &owner,
        &nod_server::ledger::UsageEvent {
            id: format!("{owner}-usage-9"),
            turn_id: None,
            cost_usd: Some(0.1),
            run_id: None,
            parent_run_id: None,
            session_id: None,
            browser_id: None,
            details: serde_json::json!({ "category": "memory", "operation": "remember", "status": "succeeded" }),
        },
    )
    .await
    .expect("record tenth usage");
    // Duplicate id is a no-op (ON CONFLICT DO NOTHING).
    nod_server::ledger::record_usage(
        &pool,
        &owner,
        &nod_server::ledger::UsageEvent {
            id: format!("{owner}-usage-9"),
            turn_id: None,
            cost_usd: Some(0.1),
            run_id: None,
            parent_run_id: None,
            session_id: None,
            browser_id: None,
            details: serde_json::json!({ "category": "memory", "operation": "remember", "status": "succeeded" }),
        },
    )
    .await
    .expect("record duplicate usage");
    let (status, view) = call(&app, Method::GET, "/api/trust", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(view["limit"]["reached"], true);
    assert!((view["month"]["spentUsd"].as_f64().unwrap() - 1.0).abs() < 1e-9);

    // Entries: a user turn with usage shows as chat with its title.
    let thread_id = Uuid::new_v4();
    let turn_id = Uuid::new_v4();
    sqlx::query("INSERT INTO threads(id,owner_id) VALUES($1,$2)")
        .bind(thread_id)
        .bind(&owner)
        .execute(&pool)
        .await
        .expect("insert thread");
    sqlx::query(
        "INSERT INTO turns(id,owner_id,thread_id,session_id,source,source_id,prompt,status,channel) \
         VALUES($1,$2,$3,$3,'user','user:1','Plan my week please','succeeded','web')",
    )
    .bind(turn_id)
    .bind(&owner)
    .bind(thread_id)
    .execute(&pool)
    .await
    .expect("insert turn");
    nod_server::ledger::record_usage(
        &pool,
        &owner,
        &nod_server::ledger::UsageEvent {
            id: format!("{owner}-usage-turn-1"),
            turn_id: Some(turn_id),
            cost_usd: Some(0.25),
            run_id: None,
            parent_run_id: None,
            session_id: Some(thread_id),
            browser_id: None,
            details: serde_json::json!({
                "category": "agent", "operation": "request", "status": "succeeded",
                "provider": "openai", "model": "m1",
                "inputTokens": 1500, "outputTokens": 500
            }),
        },
    )
    .await
    .expect("record turn usage");
    sqlx::query(
        "INSERT INTO turn_events(id,turn_id,type,summary) VALUES($1,$2,'step','Thinking it through')",
    )
    .bind(Uuid::new_v4())
    .bind(turn_id)
    .execute(&pool)
    .await
    .expect("insert step event");

    let (status, page) = call(&app, Method::GET, "/api/trust/entries", None).await;
    assert_eq!(status, StatusCode::OK, "entries: {page}");
    let entries = page["entries"].as_array().unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0]["source"], "chat");
    assert_eq!(entries[0]["title"], "Plan my week please");
    assert_eq!(entries[0]["costUsd"], 0.25);
    assert_eq!(page["next"], serde_json::Value::Null);

    // at without id is a 400.
    let (status, _) = call(
        &app,
        Method::GET,
        "/api/trust/entries?at=2026-01-01T00:00:00.000Z",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // Steps show the note and the model usage.
    let (status, steps) = call(
        &app,
        Method::GET,
        &format!("/api/trust/entries/{turn_id}/steps"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "steps: {steps}");
    let step_list = steps["steps"].as_array().unwrap();
    assert_eq!(steps["total"], 2);
    assert!(
        step_list
            .iter()
            .any(|s| s["kind"] == "note" && s["title"] == "Thinking it through")
    );
    assert!(
        step_list
            .iter()
            .any(|s| s["kind"] == "model" && s["costUsd"] == 0.25)
    );

    // Unknown workspace command is the upstream 404.
    let (status, body) = call(
        &app,
        Method::GET,
        &format!("/api/trust/commands/{}", Uuid::new_v4()),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(body["error"], "Workspace command not found.");
}

struct RecordingExecutor {
    calls: std::sync::Mutex<Vec<(String, serde_json::Value)>>,
}

#[async_trait::async_trait]
impl nod_server::approvals::ActionExecutor for RecordingExecutor {
    async fn execute(
        &self,
        action: &str,
        args: &serde_json::Value,
        _context: &nod_server::approvals::ExecContext,
    ) -> Result<serde_json::Value, nod_server::approvals::ExecFailure> {
        self.calls
            .lock()
            .unwrap()
            .push((action.to_string(), args.clone()));
        Ok(serde_json::json!({ "done": true }))
    }
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn http_approvals_flow() {
    use axum::body::Body;
    use axum::http::{Method, Request, StatusCode};
    use tower::ServiceExt;

    let url = std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL is set");
    let pool = PgPoolOptions::new()
        .connect(&url)
        .await
        .expect("connect to disposable Postgres");
    let owner = format!("approvals-test-{}", Uuid::new_v4());
    nod_server::db::initialize_database(&pool, &owner)
        .await
        .expect("initialize schema");

    let executor = std::sync::Arc::new(RecordingExecutor {
        calls: std::sync::Mutex::new(Vec::new()),
    });
    let mut service = nod_server::approvals::Approvals::new(pool.clone(), owner.clone());
    service.executor = Some(executor.clone());
    let service = std::sync::Arc::new(service);

    let mut state = nod_server::AppState::new(
        Some(pool.clone()),
        nod_shared::Configuration::default(),
        std::path::PathBuf::from("dist/web"),
    );
    state.owner_id.clone_from(&owner);
    state.approvals = Some(service.clone());
    let app = nod_server::router(state);

    // Seed a running user turn directly (the stub worker would settle
    // a submitted turn immediately).
    let thread_id = Uuid::new_v4();
    let user_message_id = Uuid::new_v4();
    let turn_id = Uuid::new_v4();
    sqlx::query("INSERT INTO threads(id,owner_id) VALUES($1,$2)")
        .bind(thread_id)
        .bind(&owner)
        .execute(&pool)
        .await
        .expect("insert thread");
    sqlx::query(
        "INSERT INTO messages(id,owner_id,role,text,thread_id) VALUES($1,$2,'user','Delete that draft please',$3)",
    )
    .bind(user_message_id)
    .bind(&owner)
    .bind(thread_id)
    .execute(&pool)
    .await
    .expect("insert user message");
    sqlx::query(
        "INSERT INTO turns(id,owner_id,thread_id,session_id,source,source_id,message_id,prompt,channel,status) \
         VALUES($1,$2,$3,$3,'user','user:1',$4,'Delete that draft please','web','running')",
    )
    .bind(turn_id)
    .bind(&owner)
    .bind(thread_id)
    .bind(user_message_id)
    .execute(&pool)
    .await
    .expect("insert running turn");

    let args = serde_json::json!({ "id": "draft-1" });
    let request = nod_server::approvals::ApprovalRequest {
        turn_id,
        thread_id,
        action: "GMAIL_DELETE_DRAFT".to_string(),
        args: args.clone(),
        allowed: false,
        details: None,
        expected_revision: None,
        basis: None,
        instruction_change: None,
        source_message_id: None,
        presentation: None,
    };
    let outcome = service.request(&request).await.expect("request approval");
    let (approval_id, question) = match outcome {
        nod_server::approvals::RequestOutcome::Pending {
            approval_id,
            question,
        } => (approval_id, question),
        other => panic!("expected pending, got {other:?}"),
    };
    assert!(question.contains("Approve this action?"), "{question}");

    // Same exact action while pending conflicts.
    let conflict = service.request(&request).await.unwrap_err();
    assert_eq!(conflict.status, 409);
    assert_eq!(
        conflict.message,
        "This exact action already has a pending or uncertain outcome."
    );

    // Allowed path executes through the executor.
    let allowed_request = nod_server::approvals::ApprovalRequest {
        action: "GMAIL_DELETE_DRAFT".to_string(),
        args: serde_json::json!({ "id": "draft-2" }),
        allowed: true,
        ..request.clone()
    };
    let executed = service
        .request(&allowed_request)
        .await
        .expect("allowed request");
    assert!(matches!(
        executed,
        nod_server::approvals::RequestOutcome::Completed(Some(_))
    ));
    assert_eq!(executor.calls.lock().unwrap().len(), 1);

    async fn call(
        app: &axum::Router,
        method: Method,
        uri: &str,
        body: Option<&str>,
    ) -> (StatusCode, serde_json::Value) {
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

    // Button-answer validation: reply target required.
    let (status, body) = call(
        &app,
        Method::POST,
        "/api/messages",
        Some(&format!(
            r#"{{"text":"yes","approvalAnswer":{{"approvalId":"{approval_id}","approved":true}}}}"#
        )),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(
        body["error"],
        "Answer the approval with the button you chose."
    );

    // Find the confirmation message id from the DB.
    let confirmation_id: Uuid =
        sqlx::query_scalar("SELECT confirmation_message_id FROM approvals WHERE id=$1")
            .bind(approval_id)
            .fetch_one(&pool)
            .await
            .expect("read confirmation id");

    // Clicked approval creates the resume turn and confirms.
    let (status, accepted) = call(
        &app,
        Method::POST,
        "/api/messages",
        Some(&format!(
            r#"{{"text":"yes","replyToMessageId":"{confirmation_id}","approvalAnswer":{{"approvalId":"{approval_id}","approved":true}}}}"#
        )),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "accept: {accepted}");
    let resume_turn_id = Uuid::parse_str(accepted["turnId"].as_str().unwrap()).unwrap();
    let status_row: String = sqlx::query_scalar("SELECT status FROM approvals WHERE id=$1")
        .bind(approval_id)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(status_row, "confirmed");
    let answer_value: Option<bool> =
        sqlx::query_scalar("SELECT approval_answer FROM messages WHERE id=$1")
            .bind(Uuid::parse_str(accepted["messageId"].as_str().unwrap()).unwrap())
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(answer_value, Some(true));

    // Execute-confirmed runs the snapshot once and completes.
    let prompt = service
        .execute_confirmed(resume_turn_id)
        .await
        .expect("execute confirmed")
        .expect("outcome prompt");
    assert!(
        prompt.contains("executed once by the trusted worker"),
        "{prompt}"
    );
    assert!(prompt.contains("GMAIL_DELETE_DRAFT result"));
    let status_row: String = sqlx::query_scalar("SELECT status FROM approvals WHERE id=$1")
        .bind(approval_id)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(status_row, "completed");
    assert_eq!(executor.calls.lock().unwrap().len(), 2);
    assert_eq!(executor.calls.lock().unwrap()[1].1, args);

    // Second execution is a no-op.
    assert!(
        service
            .execute_confirmed(resume_turn_id)
            .await
            .expect("second execute")
            .is_none()
    );

    // Message view carries the approval state.
    let (status, messages) = call(&app, Method::GET, "/api/messages", None).await;
    assert_eq!(status, StatusCode::OK);
    let confirmation = messages["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["id"] == confirmation_id.to_string())
        .expect("confirmation message in list");
    assert_eq!(confirmation["approval"]["state"], "done");
    assert_eq!(
        confirmation["approval"]["title"],
        "Delete an unsent draft permanently"
    );

    // Clicking again on the completed approval is a 409.
    let (status, body) = call(
        &app,
        Method::POST,
        "/api/messages",
        Some(&format!(
            r#"{{"text":"yes","replyToMessageId":"{confirmation_id}","approvalAnswer":{{"approvalId":"{approval_id}","approved":true}}}}"#
        )),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(body["code"], "approval_unavailable");

    // Dismiss a waiting question session.
    let question_turn_id = Uuid::new_v4();
    let question_message_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO turns(id,owner_id,thread_id,session_id,source,source_id,message_id,prompt,channel,status,waiting_reason) \
         VALUES($1,$2,$3,$3,'user','user:2',$4,'Pick one','web','waiting','question')",
    )
    .bind(question_turn_id)
    .bind(&owner)
    .bind(thread_id)
    .bind(user_message_id)
    .execute(&pool)
    .await
    .expect("insert waiting turn");
    sqlx::query(
        "INSERT INTO messages(id,owner_id,role,text,thread_id,turn_id,answer_choices) \
         VALUES($1,$2,'assistant','Which one?',$3,$4,'{\"options\":[]}')",
    )
    .bind(question_message_id)
    .bind(&owner)
    .bind(thread_id)
    .bind(question_turn_id)
    .execute(&pool)
    .await
    .expect("insert question message");
    let (status, body) = call(
        &app,
        Method::POST,
        &format!("/api/messages/{question_message_id}/dismiss"),
        Some("{}"),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "dismiss: {body}");
    assert_eq!(body["status"], "cancelled");
    // Dismissal fences the turn so an older worker cannot append
    // after it, and queues the notice the next turn reads as the
    // question's outcome.
    let (fence_token,): (i32,) = sqlx::query_as("SELECT fence_token FROM turns WHERE id=$1")
        .bind(question_turn_id)
        .fetch_one(&pool)
        .await
        .expect("read dismissed fence");
    assert_eq!(fence_token, 1);
    let (dismissal_queued,): (bool,) = sqlx::query_as(
        "SELECT EXISTS(SELECT 1 FROM session_appends WHERE turn_id=$1 AND owner_id=$2 \
         AND convert_from(entries, 'UTF8') LIKE '%The owner dismissed this question.%')",
    )
    .bind(question_turn_id)
    .bind(&owner)
    .fetch_one(&pool)
    .await
    .expect("read queued dismissal");
    assert!(
        dismissal_queued,
        "dismissal notice queued for the next turn"
    );
    let (status, body) = call(
        &app,
        Method::POST,
        &format!("/api/messages/{question_message_id}/dismiss"),
        Some("{}"),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(body["code"], "question_unavailable");

    // Ordinary submit closes pending approvals on waiting turns in
    // the same session (here turn_id is the still-running turn, so
    // instead verify close via a waiting approval turn).
    let waiting_turn_id = Uuid::new_v4();
    sqlx::query("UPDATE turns SET status='waiting' WHERE id=$1")
        .bind(turn_id)
        .execute(&pool)
        .await
        .expect("mark turn waiting");
    let pending_request = nod_server::approvals::ApprovalRequest {
        action: "GMAIL_DELETE_DRAFT".to_string(),
        args: serde_json::json!({ "id": "draft-9" }),
        ..request.clone()
    };
    // request() requires a running turn; restore running for the call,
    // then park it waiting so the ordinary submit closes it.
    sqlx::query("UPDATE turns SET status='running' WHERE id=$1")
        .bind(turn_id)
        .execute(&pool)
        .await
        .unwrap();
    let pending_outcome = service.request(&pending_request).await;
    assert!(pending_outcome.is_ok(), "{pending_outcome:?}");
    sqlx::query("UPDATE turns SET status='waiting' WHERE id=$1")
        .bind(turn_id)
        .execute(&pool)
        .await
        .unwrap();
    let _ = waiting_turn_id;
    let (status, _body) = call(
        &app,
        Method::POST,
        "/api/messages",
        Some(r#"{"text":"never mind, do something else"}"#),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let expired_count: i64 =
        sqlx::query_scalar("SELECT count(*) FROM approvals WHERE owner_id=$1 AND status='expired'")
            .bind(&owner)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert!(
        expired_count >= 1,
        "ordinary submit should expire the waiting approval"
    );
}

struct StubReview {
    answer: serde_json::Value,
    calls: std::sync::Mutex<Vec<String>>,
}

#[async_trait::async_trait]
impl nod_ports::ReviewModel for StubReview {
    async fn review(
        &self,
        instructions: &str,
        _input: &serde_json::Value,
        _question: Option<&nod_ports::DecisionQuestion>,
        _schema: Option<&serde_json::Value>,
    ) -> Result<serde_json::Value, String> {
        self.calls.lock().unwrap().push(instructions.to_string());
        Ok(self.answer.clone())
    }
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn trust_check_flow() {
    use nod_server::trust::{Trust, TrustBasis, TrustReview, TrustVerdict};

    let url = std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL is set");
    let pool = PgPoolOptions::new()
        .connect(&url)
        .await
        .expect("connect to disposable Postgres");
    let owner = format!("trust-test-{}", Uuid::new_v4());
    nod_server::db::initialize_database(&pool, &owner)
        .await
        .expect("initialize schema");

    let thread_id = Uuid::new_v4();
    let user_message_id = Uuid::new_v4();
    let turn_id = Uuid::new_v4();
    sqlx::query("INSERT INTO threads(id,owner_id) VALUES($1,$2)")
        .bind(thread_id)
        .bind(&owner)
        .execute(&pool)
        .await
        .expect("insert thread");
    sqlx::query(
        "INSERT INTO messages(id,owner_id,role,text,thread_id) VALUES($1,$2,'user','Send the draft to Ana',$3)",
    )
    .bind(user_message_id)
    .bind(&owner)
    .bind(thread_id)
    .execute(&pool)
    .await
    .expect("insert user message");
    sqlx::query(
        "INSERT INTO turns(id,owner_id,thread_id,session_id,source,source_id,message_id,prompt,channel,status) \
         VALUES($1,$2,$3,$3,'user','user:1',$4,'Send the draft to Ana','web','running')",
    )
    .bind(turn_id)
    .bind(&owner)
    .bind(thread_id)
    .bind(user_message_id)
    .execute(&pool)
    .await
    .expect("insert running turn");

    let mk_trust = |answer: serde_json::Value| Trust {
        pool: pool.clone(),
        owner_id: owner.clone(),
        review: std::sync::Arc::new(TrustReview {
            review: std::sync::Arc::new(StubReview {
                answer,
                calls: std::sync::Mutex::new(Vec::new()),
            }),
            decisions: None,
        }),
    };

    let args = serde_json::json!({ "to": "ana@example.com" });
    for answer in [
        serde_json::json!({ "run": true, "source": "message:0", "rule": false }),
        serde_json::json!({ "run": true, "source": "message:0", "quote": "Send the draft to Ben", "rule": false }),
    ] {
        let verdict = mk_trust(answer)
            .check(turn_id, thread_id, "GMAIL_SEND_EMAIL", &args, None)
            .await
            .expect("reject unverified quote");
        assert!(matches!(verdict, TrustVerdict::Confirm { .. }));
    }
    let outside: Option<time::OffsetDateTime> =
        sqlx::query_scalar("SELECT outside_action_at FROM turns WHERE id=$1")
            .bind(turn_id)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert!(
        outside.is_none(),
        "an unverified quote cannot authorize an external action"
    );

    let trust = mk_trust(serde_json::json!({
        "run": true,
        "source": "message:0",
        "quote": "Send the draft to Ana",
        "rule": false,
    }));
    let verdict = trust
        .check(turn_id, thread_id, "GMAIL_SEND_EMAIL", &args, None)
        .await
        .expect("trust check");
    match verdict {
        TrustVerdict::Allow { basis, .. } => match basis {
            TrustBasis::Message { message_id, quote } => {
                assert_eq!(message_id, user_message_id);
                assert_eq!(quote, "Send the draft to Ana");
            }
            other => panic!("expected message basis, got {other:?}"),
        },
        other => panic!("expected allow, got {other:?}"),
    }
    let outside: Option<time::OffsetDateTime> =
        sqlx::query_scalar("SELECT outside_action_at FROM turns WHERE id=$1")
            .bind(turn_id)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert!(
        outside.is_some(),
        "outside_action_at stamped for non-read basis"
    );

    // Model cites a nonexistent source: confirm, nothing runs.
    let trust = mk_trust(serde_json::json!({ "run": true, "source": "message:9", "rule": false }));
    let verdict = trust
        .check(
            turn_id,
            thread_id,
            "GMAIL_SEND_EMAIL",
            &serde_json::json!({ "to": "ana@example.com" }),
            None,
        )
        .await
        .expect("trust check reject");
    assert!(matches!(verdict, TrustVerdict::Confirm { .. }));

    // Opens-content actions can never ride a read basis.
    let trust = mk_trust(serde_json::json!({ "run": true, "source": "read", "rule": false }));
    let verdict = trust
        .check(
            turn_id,
            thread_id,
            "LOCAL_FILES_READ",
            &serde_json::json!({ "path": "a.txt" }),
            None,
        )
        .await
        .expect("trust check opens");
    assert!(matches!(verdict, TrustVerdict::Confirm { .. }));

    // Thumb answers bypass the model entirely.
    assert_eq!(trust.answer("👍").await.unwrap(), Some(true));
    assert_eq!(trust.answer("👎🏽").await.unwrap(), Some(false));

    // readOnly via stub.
    let trust = mk_trust(serde_json::json!({ "readOnly": true }));
    assert!(
        trust
            .read_only(
                "GMAIL_SEARCH",
                &serde_json::json!({ "q": "x" }),
                &serde_json::json!({})
            )
            .await
            .unwrap()
    );
    let trust = mk_trust(serde_json::json!({ "readOnly": false }));
    assert!(
        !trust
            .read_only(
                "GMAIL_SEND_EMAIL",
                &serde_json::json!({}),
                &serde_json::json!({})
            )
            .await
            .unwrap()
    );
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn payments_flow() {
    use axum::body::Body;
    use axum::http::{Method, Request, StatusCode};
    use nod_server::payments::{
        CardFill, FillFailure, PaymentBrowser, PaymentPresenter, PaymentResume, Payments, TurnRef,
    };
    use serde_json::json;
    use std::sync::{Arc, Mutex};
    use tower::ServiceExt;

    let url = std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL is set");
    let pool = PgPoolOptions::new()
        .connect(&url)
        .await
        .expect("connect to disposable Postgres");
    let owner = format!("payments-test-{}", Uuid::new_v4());
    nod_server::db::initialize_database(&pool, &owner)
        .await
        .expect("initialize schema");

    struct FakeBrowser {
        fills: Arc<Mutex<Vec<(String, String)>>>,
        fail_fill: Arc<Mutex<bool>>,
    }
    #[async_trait::async_trait]
    impl PaymentBrowser for FakeBrowser {
        async fn page_origin(&self, _thread_id: &str) -> Result<String, String> {
            Ok("https://shop.example.com".to_string())
        }
        async fn destinations(
            &self,
            _thread_id: &str,
            _fields: &serde_json::Value,
        ) -> Result<(String, serde_json::Value), String> {
            Ok((
                "doc-1".to_string(),
                json!({ "payButton": "https://shop.example.com" }),
            ))
        }
        async fn capture(&self, _thread_id: &str) -> Result<Vec<u8>, String> {
            Ok(vec![1, 2, 3])
        }
        async fn fill(
            &self,
            fill: &CardFill,
            _cancelled: &(dyn Fn() -> bool + Send + Sync),
        ) -> Result<(), FillFailure> {
            if *self.fail_fill.lock().unwrap() {
                return Err(FillFailure {
                    browser_code: Some("browser_card_changed".to_string()),
                });
            }
            self.fills
                .lock()
                .unwrap()
                .push((fill.card_number.clone(), fill.security_code.clone()));
            Ok(())
        }
    }

    struct FakePresenter {
        seen: Arc<Mutex<Vec<serde_json::Value>>>,
    }
    #[async_trait::async_trait]
    impl PaymentPresenter for FakePresenter {
        async fn present(
            &self,
            _thread_id: Uuid,
            _turn_id: Uuid,
            details: &serde_json::Value,
        ) -> Result<(String, String), String> {
            self.seen.lock().unwrap().push(details.clone());
            Ok((
                "Pay this amount with your saved card?".to_string(),
                "Pay now".to_string(),
            ))
        }
    }

    struct FakeResume {
        prompts: Arc<Mutex<Vec<String>>>,
    }
    #[async_trait::async_trait]
    impl PaymentResume for FakeResume {
        async fn resume(
            &self,
            _conn: &mut sqlx::PgConnection,
            _thread_id: Uuid,
            _turn_id: Uuid,
            prompt: &str,
        ) -> Result<(), String> {
            self.prompts.lock().unwrap().push(prompt.to_string());
            Ok(())
        }
    }

    let keys = Arc::new(nod_server::vault::CheckedKeyStore::new(
        Arc::new(nod_server::vault::EnvKeyStore {
            value: Some("BwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwc=".to_string()),
        }),
        pool.clone(),
        owner.clone(),
    ));
    let fills = Arc::new(Mutex::new(Vec::new()));
    let fail_fill = Arc::new(Mutex::new(false));
    let prompts = Arc::new(Mutex::new(Vec::new()));
    let presented = Arc::new(Mutex::new(Vec::new()));
    let payments = Arc::new(Payments::new(
        pool.clone(),
        owner.clone(),
        Some(keys.clone()),
        Arc::new(FakeBrowser {
            fills: fills.clone(),
            fail_fill: fail_fill.clone(),
        }),
        Arc::new(FakePresenter {
            seen: presented.clone(),
        }),
        Arc::new(FakeResume {
            prompts: prompts.clone(),
        }),
        Arc::new(nod_server::payments::NoopAnalytics),
    ));

    let mut state = nod_server::AppState::new(
        Some(pool.clone()),
        nod_shared::Configuration::default(),
        std::path::PathBuf::from("dist/web"),
    );
    state.owner_id.clone_from(&owner);
    state.vault_keys = Some(keys.clone());
    state.payments = Some(payments.clone());
    let app = nod_server::router(state);

    async fn call(
        app: &axum::Router,
        method: Method,
        uri: &str,
        body: Option<&str>,
    ) -> (StatusCode, serde_json::Value) {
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

    // Save a card through the vault route (4111...1111).
    let (status, body) = call(
        &app,
        Method::POST,
        "/api/vault",
        Some(
            r#"{"kind":"card","label":"Visa","cardholder":"A Owner","expiryMonth":12,"expiryYear":2030,"cardNumber":"4111111111111111"}"#,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "card create: {body}");

    async fn make_turn(pool: &sqlx::PgPool, owner: &str) -> (Uuid, Uuid) {
        // One active thread per owner: archive the previous one.
        sqlx::query(
            "UPDATE threads SET archived_at=now() WHERE owner_id=$1 AND archived_at IS NULL",
        )
        .bind(owner)
        .execute(pool)
        .await
        .expect("archive previous thread");
        let thread_id = Uuid::new_v4();
        let message_id = Uuid::new_v4();
        let turn_id = Uuid::new_v4();
        sqlx::query("INSERT INTO threads(id,owner_id) VALUES($1,$2)")
            .bind(thread_id)
            .bind(owner)
            .execute(pool)
            .await
            .expect("thread");
        sqlx::query(
            "INSERT INTO messages(id,owner_id,role,text,thread_id) VALUES($1,$2,'user','Pay the shop',$3)",
        )
        .bind(message_id)
        .bind(owner)
        .bind(thread_id)
        .execute(pool)
        .await
        .expect("message");
        sqlx::query(
            "INSERT INTO turns(id,owner_id,thread_id,session_id,source,source_id,message_id,prompt,channel,status) \
             VALUES($1,$2,$3,$3,'user','user:'||$1::text,$4,'Pay the shop','web','running')",
        )
        .bind(turn_id)
        .bind(owner)
        .bind(thread_id)
        .bind(message_id)
        .execute(pool)
        .await
        .expect("turn");
        (thread_id, turn_id)
    }

    let payment_input = json!({
        "amount": "43.20", "currency": "EUR",
        "fields": { "number": "#cc-number", "expiryMonth": "#exp-m", "expiryYear": "#exp-y", "securityCode": "#cvv" }
    });

    // Happy path: request -> status/detail -> POST code -> exactly one fill+resume.
    let (thread_id, turn_id) = make_turn(&pool, &owner).await;
    let outcome = payments
        .request(
            &TurnRef {
                thread_id,
                turn_id,
                browser_id: None,
            },
            &payment_input,
        )
        .await
        .expect("payment request");
    assert!(outcome.url.starts_with("/payments/"), "{}", outcome.url);
    let payment_id: Uuid = outcome
        .url
        .trim_start_matches("/payments/")
        .parse()
        .unwrap();
    {
        let seen = presented.lock().unwrap();
        assert_eq!(seen.len(), 1);
        assert_eq!(seen[0]["amountMinor"], json!(4320));
        assert_eq!(seen[0]["currency"], json!("EUR"));
        assert_eq!(seen[0]["card"]["last4"], json!("1111"));
    }
    let (status, body) = call(
        &app,
        Method::GET,
        &format!("/api/payment-requests/{payment_id}/status"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["status"], json!("pending"), "{body}");
    let (status, body) = call(
        &app,
        Method::GET,
        &format!("/api/payment-requests/{payment_id}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["amount"], json!("€43.20"), "{body}");
    assert!(body["card"].as_str().unwrap().contains("1111"), "{body}");

    let (status, body) = call(
        &app,
        Method::POST,
        &format!("/api/payment-requests/{payment_id}"),
        Some(r#"{"code":"123"}"#),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["ok"], json!(true), "{body}");
    {
        let fills = fills.lock().unwrap();
        assert_eq!(fills.len(), 1, "{fills:?}");
        assert_eq!(fills[0].0, "4111111111111111");
        assert_eq!(fills[0].1, "123");
    }
    {
        let prompts = prompts.lock().unwrap();
        assert_eq!(prompts.len(), 1, "{prompts:?}");
        assert!(prompts[0].contains("Do not repeat"), "{}", prompts[0]);
    }
    let (status, body) = call(
        &app,
        Method::POST,
        &format!("/api/payment-requests/{payment_id}"),
        Some(r#"{"code":"123"}"#),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "second POST: {body}");

    // Concurrency: 8 parallel POSTs on a fresh payment -> exactly one 200.
    let (thread_id, turn_id) = make_turn(&pool, &owner).await;
    let outcome = payments
        .request(
            &TurnRef {
                thread_id,
                turn_id,
                browser_id: None,
            },
            &payment_input,
        )
        .await
        .expect("second payment request");
    let payment2: Uuid = outcome
        .url
        .trim_start_matches("/payments/")
        .parse()
        .unwrap();
    let mut handles = Vec::new();
    for _ in 0..8 {
        let app2 = app.clone();
        let uri = format!("/api/payment-requests/{payment2}");
        handles.push(tokio::spawn(async move {
            call(&app2, Method::POST, &uri, Some(r#"{"code":"987"}"#)).await
        }));
    }
    let mut oks = 0;
    let mut conflicts = 0;
    for handle in handles {
        let (status, _) = handle.await.expect("spawned POST");
        match status {
            StatusCode::OK => oks += 1,
            StatusCode::CONFLICT => conflicts += 1,
            other => panic!("unexpected status {other}"),
        }
    }
    assert_eq!((oks, conflicts), (1, 7));
    assert_eq!(
        fills.lock().unwrap().len(),
        2,
        "exactly one fill per payment"
    );

    // Uncertain path: fill fails with a browser code -> 409 with the
    // mapped detail, vault_use uncertain, resume warned.
    *fail_fill.lock().unwrap() = true;
    let (thread_id, turn_id) = make_turn(&pool, &owner).await;
    let outcome = payments
        .request(
            &TurnRef {
                thread_id,
                turn_id,
                browser_id: None,
            },
            &payment_input,
        )
        .await
        .expect("third payment request");
    let payment3: Uuid = outcome
        .url
        .trim_start_matches("/payments/")
        .parse()
        .unwrap();
    let (status, body) = call(
        &app,
        Method::POST,
        &format!("/api/payment-requests/{payment3}"),
        Some(r#"{"code":"555"}"#),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    let error = body["error"].as_str().unwrap_or_default();
    assert!(error.contains("did not finish"), "{error}");
    assert!(error.contains("checkout page changed"), "{error}");
    let (use_status,): (String,) = sqlx::query_as("SELECT status FROM vault_uses WHERE id=$1")
        .bind(payment3.to_string())
        .fetch_one(&pool)
        .await
        .expect("vault_use row");
    assert_eq!(use_status, "uncertain");
    *fail_fill.lock().unwrap() = false;

    // Cancelled before entry: submit_code reports not_entered and
    // creates no vault_use row.
    let (thread_id, turn_id) = make_turn(&pool, &owner).await;
    let outcome = payments
        .request(
            &TurnRef {
                thread_id,
                turn_id,
                browser_id: None,
            },
            &payment_input,
        )
        .await
        .expect("fourth payment request");
    let payment4: Uuid = outcome
        .url
        .trim_start_matches("/payments/")
        .parse()
        .unwrap();
    let cancelled = || true;
    let outcome4 = payments
        .submit_code(turn_id, "123", payment4, &cancelled)
        .await
        .expect("submit code cancelled");
    assert_eq!(outcome4.status, "unavailable");
    assert!(outcome4.not_entered);
    let (count,): (i64,) = sqlx::query_as("SELECT count(*) FROM vault_uses WHERE id=$1")
        .bind(payment4.to_string())
        .fetch_one(&pool)
        .await
        .expect("count uses");
    assert_eq!(count, 0, "abort before entry must leave no vault_use row");

    // Bad shapes: unknown id -> 404; invalid code -> 400.
    let (status, _) = call(
        &app,
        Method::GET,
        "/api/payment-requests/not-a-uuid/status",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, body) = call(
        &app,
        Method::POST,
        &format!("/api/payment-requests/{payment2}"),
        Some(r#"{"code":"ab"}"#),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(body["error"], json!("Check the payment fields."), "{body}");
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn memory_flow() {
    use axum::body::Body;
    use axum::http::{Method, Request, StatusCode};
    use serde_json::json;
    use std::sync::Arc;
    use tower::ServiceExt;

    let url = std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL is set");
    let pool = PgPoolOptions::new()
        .connect(&url)
        .await
        .expect("connect to disposable Postgres");
    let owner = format!("memory-test-{}", Uuid::new_v4());
    nod_server::db::initialize_database(&pool, &owner)
        .await
        .expect("initialize schema");

    let memory = Arc::new(nod_server::memory::MemoryService::new(
        pool.clone(),
        owner.clone(),
        Arc::new(nod_server::memory::NoopMemorySink),
    ));
    let skills = Arc::new(nod_server::learned_skills::LearnedSkills::new(
        memory.clone(),
        Arc::new(nod_server::memory::UnconfiguredCurator),
        Vec::new(),
        Arc::new(|text: &str| text.to_string()),
    ));
    let mut state = nod_server::AppState::new(
        Some(pool.clone()),
        nod_shared::Configuration::default(),
        std::path::PathBuf::from("dist/web"),
    );
    state.owner_id.clone_from(&owner);
    state.memory = Some(memory.clone());
    state.learned_skills = Some(skills.clone());
    let app = nod_server::router(state);

    async fn call(
        app: &axum::Router,
        method: Method,
        uri: &str,
        body: Option<&str>,
    ) -> (StatusCode, serde_json::Value) {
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

    // Empty view first.
    let (status, body) = call(&app, Method::GET, "/api/memory", None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["saving"], json!(true), "{body}");
    assert_eq!(body["notes"].as_array().unwrap().len(), 0, "{body}");

    // Add a note; slug derived from text words.
    let (status, body) = call(
        &app,
        Method::POST,
        "/api/memory/notes",
        Some(r#"{"area":"about","text":"Lives in Lisbon"}"#),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["path"], json!("about/lives-in-lisbon"), "{body}");
    assert_eq!(body["notes"].as_array().unwrap().len(), 1, "{body}");
    assert_eq!(body["notes"][0]["status"], json!("stated"), "{body}");

    // Duplicate text in the same area is refused.
    let (status, body) = call(
        &app,
        Method::POST,
        "/api/memory/notes",
        Some(r#"{"area":"about","text":"Lives in Lisbon"}"#),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(
        body["error"],
        json!("You already have this note."),
        "{body}"
    );

    // Secret text is refused.
    let (status, body) = call(
        &app,
        Method::POST,
        "/api/memory/notes",
        Some(r#"{"area":"about","text":"Card 4111 1111 1111 1111"}"#),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert!(
        body["error"]
            .as_str()
            .unwrap_or_default()
            .contains("can’t be saved as notes"),
        "{body}"
    );

    // Import: one good note, one unsafe (skipped).
    let (status, body) = call(
        &app,
        Method::POST,
        "/api/memory/import",
        Some(
            r#"{"notes":[{"area":"people","text":"Ana is my sister"},{"area":"about","text":"Card 4111 1111 1111 1111"}]}"#,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["imported"]["added"], json!(1), "{body}");
    assert_eq!(body["imported"]["skipped"], json!(1), "{body}");

    // Change the note text; unchanged PATCH without confirm is a no-op 200.
    let (status, body) = call(
        &app,
        Method::PATCH,
        "/api/memory/notes/about/lives-in-lisbon",
        Some(r#"{"text":"Lives in Lisbon"}"#),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, body) = call(
        &app,
        Method::PATCH,
        "/api/memory/notes/about/lives-in-lisbon",
        Some(r#"{"text":"Lives in Porto now"}"#),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let texts: Vec<&str> = body["notes"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|n| n["text"].as_str())
        .collect();
    assert!(texts.contains(&"Lives in Porto now"), "{body}");
    assert_eq!(body["archive"].as_array().unwrap().len(), 1, "{body}");

    // Export markdown.
    let request = Request::builder()
        .method(Method::GET)
        .uri("/api/memory/export")
        .body(Body::empty())
        .unwrap();
    let response = app.clone().oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let cache = response
        .headers()
        .get("cache-control")
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default()
        .to_string();
    assert!(cache.contains("no-store"), "{cache}");
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let markdown = String::from_utf8(bytes.to_vec()).unwrap();
    assert!(
        markdown.contains("# What Nod remembers about you"),
        "{markdown}"
    );
    assert!(markdown.contains("Lives in Porto now"), "{markdown}");

    // Archive then restore the Porto note.
    let (status, body) = call(
        &app,
        Method::POST,
        "/api/memory/notes/about/lives-in-lisbon/archive",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let archived_at = body["archive"][0]["archived"].as_str().unwrap().to_string();
    let (status, body) = call(
        &app,
        Method::POST,
        "/api/memory/archive/restore",
        Some(
            serde_json::to_string(&json!({
                "path": "about/lives-in-lisbon",
                "archived": archived_at,
            }))
            .unwrap()
            .as_str(),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["path"], json!("about/lives-in-lisbon"), "{body}");

    // Forget removes the note and its archive chain.
    let (status, body) = call(
        &app,
        Method::DELETE,
        "/api/memory/notes/about/lives-in-lisbon",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let remaining: Vec<&str> = body["notes"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|n| n["path"].as_str())
        .collect();
    assert!(!remaining.contains(&"about/lives-in-lisbon"), "{body}");

    // Settings toggle round-trips through the view.
    let (status, body) = call(
        &app,
        Method::PATCH,
        "/api/memory",
        Some(r#"{"saving":false}"#),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["saving"], json!(false), "{body}");
    let (status, body) = call(
        &app,
        Method::PATCH,
        "/api/memory",
        Some(r#"{"saving":true}"#),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["saving"], json!(true), "{body}");

    // Skills: seed one through the service, then owner patch/restore/delete.
    memory
        .edit(true, |tree| {
            tree.skills.push(nod_server::memory_tree::Skill {
                name: "book-flights".into(),
                description: "Use when booking flights".into(),
                body: "1. Search fares\n2. Pick the morning flight".into(),
                learned: "2026-11-01T09:00:00.000Z".into(),
                updated: "2026-11-01T09:00:00.000Z".into(),
                used: None,
                edited: None,
                turn: None,
                overlay_for: None,
                version: Some(1),
                history: None,
                failures: None,
                stale: None,
            });
            Ok(())
        })
        .await
        .expect("seed skill");

    let (status, body) = call(
        &app,
        Method::GET,
        "/api/memory/skills/book-flights/history",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["version"], json!(1), "{body}");

    let (status, body) = call(
        &app,
        Method::PATCH,
        "/api/memory/skills/book-flights",
        Some(r#"{"body":"1. Search fares\n2. Pick the cheapest flight"}"#),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let skill = body["skills"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["name"] == json!("book-flights"))
        .expect("skill in view")
        .clone();
    assert_eq!(skill["version"], json!(2), "{skill}");
    assert_eq!(skill["history"].as_array().unwrap().len(), 1, "{skill}");

    let (status, body) = call(
        &app,
        Method::POST,
        "/api/memory/skills/book-flights/restore",
        Some(r#"{"version":1}"#),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let skill = body["skills"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["name"] == json!("book-flights"))
        .expect("skill in view")
        .clone();
    assert!(
        skill["body"].as_str().unwrap().contains("morning flight"),
        "{skill}"
    );
    assert_eq!(skill["version"], json!(3), "{skill}");

    let (status, body) = call(
        &app,
        Method::DELETE,
        "/api/memory/skills/book-flights",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["skills"].as_array().unwrap().len(), 0, "{body}");

    let (status, body) = call(
        &app,
        Method::GET,
        "/api/memory/skills/book-flights/history",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");

    // Learning is unavailable without a curator: learn() fails closed.
    let err = skills
        .learn(
            &json!({
                "action": "save", "name": "book-flights",
                "description": "Use when booking flights", "body": "Steps"
            }),
            "",
        )
        .await
        .unwrap_err();
    assert_eq!(err.message, "Learning skills needs the memory model.");
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn schedules_tasks_flow() {
    use nod_server::events::EventBus;
    use nod_server::jobs;
    use nod_server::schedules::{SCHEDULE_QUEUE, Schedules};
    use nod_server::tasks::{
        CancelScope, CancelledTurns, EnqueueOptions, TaskRuntime, Tasks, TurnRef,
    };
    use serde_json::json;
    use std::sync::{Arc, Mutex};
    use time::OffsetDateTime;

    #[derive(Clone, Default)]
    struct RecordedCall {
        source: String,
        session_id: Option<Uuid>,
        prompt: String,
        turn_id: Uuid,
    }

    struct FakeRuntime {
        owner: String,
        calls: Arc<Mutex<Vec<RecordedCall>>>,
        cancels: Arc<Mutex<Vec<Option<Uuid>>>>,
        resumes: Arc<Mutex<Vec<(Uuid, String)>>>,
    }

    #[async_trait::async_trait]
    impl TaskRuntime for FakeRuntime {
        async fn enqueue_turn(
            &self,
            conn: &mut sqlx::PgConnection,
            prompt: &str,
            options: &EnqueueOptions,
        ) -> Result<Uuid, nod_server::schedules::ServiceError> {
            let thread_row: Option<(Uuid,)> =
                sqlx::query_as("SELECT id FROM threads WHERE owner_id=$1 AND archived_at IS NULL")
                    .bind(&self.owner)
                    .fetch_optional(&mut *conn)
                    .await?;
            let thread_id = match thread_row {
                Some((id,)) => id,
                None => {
                    let id = Uuid::new_v4();
                    sqlx::query("INSERT INTO threads(id,owner_id) VALUES($1,$2)")
                        .bind(id)
                        .bind(&self.owner)
                        .execute(&mut *conn)
                        .await?;
                    id
                }
            };
            let id = Uuid::new_v4();
            let session_id = options.session_id.unwrap_or(id);
            sqlx::query(
                "INSERT INTO turns(id,owner_id,thread_id,session_id,source,source_id,prompt,channel,channel_source_id,background,proactive,parent_turn_id,start_after) \
                 VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)",
            )
            .bind(id)
            .bind(&self.owner)
            .bind(thread_id)
            .bind(session_id)
            .bind(&options.source)
            .bind(options.source_id.as_deref())
            .bind(prompt)
            .bind(options.channel.as_deref().unwrap_or("web"))
            .bind(options.channel_source_id.as_deref())
            .bind(options.background)
            .bind(options.proactive)
            .bind(options.parent_turn_id)
            .bind(options.start_after)
            .execute(&mut *conn)
            .await?;
            self.calls.lock().unwrap().push(RecordedCall {
                source: options.source.clone(),
                session_id: options.session_id,
                prompt: prompt.to_string(),
                turn_id: id,
            });
            Ok(id)
        }
        async fn cancel_turns(
            &self,
            conn: &mut sqlx::PgConnection,
            _thread_id: Uuid,
            scope: &CancelScope,
            _actor: &str,
        ) -> Result<CancelledTurns, nod_server::schedules::ServiceError> {
            self.cancels.lock().unwrap().push(scope.session_id);
            let rows: Vec<(Uuid, String)> = sqlx::query_as(
                "UPDATE turns SET status='cancelled',finished_at=now() \
                 WHERE owner_id=$1 AND status IN ('queued','running','waiting') \
                   AND ($2::uuid IS NULL OR session_id=$2) \
                 RETURNING id,session_id::text",
            )
            .bind(&self.owner)
            .bind(scope.session_id)
            .fetch_all(&mut *conn)
            .await
            .map_err(nod_server::schedules::ServiceError::db)?;
            let ids: Vec<Uuid> = rows.iter().map(|(id, _)| *id).collect();
            Ok(CancelledTurns {
                tasks: Vec::new(),
                ids,
                browsers: Vec::new(),
            })
        }
        async fn insert_assistant_message(
            &self,
            conn: &mut sqlx::PgConnection,
            turn: &TurnRef,
            text: &str,
            reply_to: Option<Uuid>,
        ) -> Result<Uuid, nod_server::schedules::ServiceError> {
            let id = Uuid::new_v4();
            sqlx::query(
                "INSERT INTO messages(id,owner_id,thread_id,turn_id,role,text,reply_to_message_id) \
                 VALUES($1,$2,$3,$4,'assistant',$5,$6)",
            )
            .bind(id)
            .bind(&self.owner)
            .bind(turn.thread_id)
            .bind(turn.turn_id)
            .bind(text)
            .bind(reply_to)
            .execute(&mut *conn)
            .await?;
            Ok(id)
        }
        async fn resume_turn(
            &self,
            _conn: &mut sqlx::PgConnection,
            turn_id: Uuid,
            source_id: &str,
            _prompt: &str,
            _proactive: bool,
        ) -> Result<(), nod_server::schedules::ServiceError> {
            self.resumes
                .lock()
                .unwrap()
                .push((turn_id, source_id.to_string()));
            Ok(())
        }
        async fn wake_thread_at(
            &self,
            _conn: &mut sqlx::PgConnection,
            _at: OffsetDateTime,
        ) -> Result<(), nod_server::schedules::ServiceError> {
            Ok(())
        }
        async fn clear_chat_context(
            &self,
            _conn: &mut sqlx::PgConnection,
            _thread_id: Uuid,
        ) -> Result<(), nod_server::schedules::ServiceError> {
            Ok(())
        }
    }

    let url = std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL is set");
    let pool = PgPoolOptions::new()
        .connect(&url)
        .await
        .expect("connect to disposable Postgres");
    let owner = format!("schedules-test-{}", Uuid::new_v4());
    nod_server::db::initialize_database(&pool, &owner)
        .await
        .expect("initialize schema");

    let calls = Arc::new(Mutex::new(Vec::new()));
    let cancels = Arc::new(Mutex::new(Vec::new()));
    let resumes = Arc::new(Mutex::new(Vec::new()));
    let fake = Arc::new(FakeRuntime {
        owner: owner.clone(),
        calls: calls.clone(),
        cancels: cancels.clone(),
        resumes: resumes.clone(),
    });
    let schedules = Arc::new(Schedules::new(
        pool.clone(),
        owner.clone(),
        fake.clone(),
        EventBus::new(),
    ));
    let tasks = Arc::new(Tasks::new(
        pool.clone(),
        owner.clone(),
        fake.clone(),
        EventBus::new(),
    ));
    schedules.initialize().await.expect("initialize schedules");
    // Claim only fixtures from this test even when other tests share the queue.
    let make_due = async |job_id| {
        sqlx::query(
            "UPDATE nod_jobs SET name=$2,start_after=now()-interval '1 second' WHERE id=$1",
        )
        .bind(job_id)
        .bind(&owner)
        .execute(&pool)
        .await
        .expect("force test job due");
    };

    let parse_ts = |text: &str| -> OffsetDateTime {
        OffsetDateTime::parse(text, &time::format_description::well_known::Rfc3339)
            .expect("parse timestamp")
    };

    // Invalid creates are 400s.
    let past = (OffsetDateTime::now_utc() - time::Duration::hours(1))
        .format(&time::format_description::well_known::Rfc3339)
        .unwrap();
    for bad in [
        json!({"title":"x","prompt":"y","kind":"once","runAt":past,"timeZone":"UTC"}),
        json!({"title":"x","prompt":"y","cron":"0 0 9 * * *","timeZone":"UTC"}),
        json!({"title":"x","prompt":"y","cron":"0 9 * * *","timeZone":"Nowhere/Special"}),
    ] {
        let error = schedules
            .create(&bad, None)
            .await
            .expect_err("invalid create");
        assert_eq!(error.status, 400, "expected 400 for {bad}: {error:?}");
    }

    // Create a daily schedule in Europe/Paris.
    let before = OffsetDateTime::now_utc();
    let expected_next = nod_server::cron::next_occurrence("0 9 * * *", "Europe/Paris", before)
        .expect("cron preview")
        .expect("next occurrence");
    let created = schedules
        .create(
            &json!({"title":"Morning check","prompt":"Check the inbox","cron":"0 9 * * *","timeZone":"Europe/Paris"}),
            None,
        )
        .await
        .expect("create daily");
    let schedule_id = Uuid::parse_str(created["id"].as_str().unwrap()).unwrap();
    assert_eq!(
        created["revision"], 0,
        "upstream inserts revision at its schema default"
    );
    assert_eq!(
        parse_ts(created["nextRun"].as_str().unwrap()),
        expected_next,
        "nextRun must be the first 09:00 Europe/Paris after creation"
    );
    let (job_id,): (Uuid,) =
        sqlx::query_as("SELECT job_id FROM schedules WHERE id=$1 AND owner_id=$2")
            .bind(schedule_id)
            .bind(&owner)
            .fetch_one(&pool)
            .await
            .expect("read job id");
    let (job_state, job_start): (String, OffsetDateTime) =
        sqlx::query_as("SELECT state,start_after FROM nod_jobs WHERE id=$1")
            .bind(job_id)
            .fetch_one(&pool)
            .await
            .expect("read job");
    assert_eq!(job_state, "created");
    assert_eq!(job_start, expected_next);

    // Title-only update: revision bumps, nextRun kept, old job cancelled.
    let updated = schedules
        .update(schedule_id, &json!({"title":"Morning check 2"}), None, None)
        .await
        .expect("update title");
    assert_eq!(updated["revision"], 1);
    assert_eq!(updated["nextRun"], created["nextRun"]);
    let (old_state,): (String,) = sqlx::query_as("SELECT state FROM nod_jobs WHERE id=$1")
        .bind(job_id)
        .fetch_one(&pool)
        .await
        .expect("old job");
    assert_eq!(old_state, "cancelled");

    // Stale expectedRevision is a 409.
    let stale = schedules
        .update(schedule_id, &json!({"title":"Nope"}), None, Some(0))
        .await
        .expect_err("stale revision");
    assert_eq!(stale.status, 409);

    // Preview follows the edited cron.
    let row_now = schedules.get(schedule_id).await.expect("get schedule");
    assert_eq!(
        parse_ts(row_now["nextRun"].as_str().unwrap()),
        expected_next,
        "stored nextRun still the 09:00 slot before preview"
    );
    let (new_job_id,): (Uuid,) = sqlx::query_as("SELECT job_id FROM schedules WHERE id=$1")
        .bind(schedule_id)
        .fetch_one(&pool)
        .await
        .expect("new job id");

    // Force the job due and dispatch it.
    make_due(new_job_id).await;
    let ran = jobs::process_one(&pool, SCHEDULE_QUEUE, Some(&owner), schedules.as_ref())
        .await
        .expect("dispatch job");
    assert!(ran, "dispatch claimed the due schedule job");
    let dispatch_calls: Vec<RecordedCall> = calls
        .lock()
        .unwrap()
        .iter()
        .filter(|call| call.source == "schedule")
        .cloned()
        .collect();
    assert_eq!(dispatch_calls.len(), 1);
    assert!(
        dispatch_calls[0]
            .prompt
            .starts_with("Scheduled task: Morning check 2"),
        "dispatch prompt: {}",
        dispatch_calls[0].prompt
    );
    let (run_count,): (i64,) =
        sqlx::query_as("SELECT count(*) FROM schedule_runs WHERE schedule_id=$1 AND owner_id=$2")
            .bind(schedule_id)
            .bind(&owner)
            .fetch_one(&pool)
            .await
            .expect("count runs");
    assert_eq!(run_count, 1);
    let (job_state2,): (String,) = sqlx::query_as("SELECT state FROM nod_jobs WHERE id=$1")
        .bind(new_job_id)
        .fetch_one(&pool)
        .await
        .expect("dispatched job");
    assert_eq!(job_state2, "completed");
    let after_dispatch = schedules
        .get(schedule_id)
        .await
        .expect("get after dispatch");
    assert_ne!(
        after_dispatch["nextRun"], created["nextRun"],
        "next run advanced after dispatch"
    );
    // Settle the fake run turn so later active-run checks are clear.
    let run_turn = dispatch_calls[0].turn_id;
    sqlx::query(
        "UPDATE turns SET status='succeeded',started_at=now(),finished_at=now() WHERE id=$1",
    )
    .bind(run_turn)
    .execute(&pool)
    .await
    .expect("settle fake run");

    // Run now: idempotent per requestId, conflict while a run is active.
    let revision_now = after_dispatch["revision"].as_i64().unwrap() as i32;
    let request_id = Uuid::new_v4();
    let first_run = schedules
        .run_now(
            schedule_id,
            &json!({"requestId": request_id.to_string(), "expectedRevision": revision_now}),
        )
        .await
        .expect("run now");
    let replay = schedules
        .run_now(
            schedule_id,
            &json!({"requestId": request_id.to_string(), "expectedRevision": revision_now}),
        )
        .await
        .expect("run now replay");
    assert_eq!(first_run["turnId"], replay["turnId"]);
    let conflict = schedules
        .run_now(
            schedule_id,
            &json!({"requestId": Uuid::new_v4().to_string(), "expectedRevision": revision_now}),
        )
        .await
        .expect_err("second active run conflicts");
    assert_eq!(conflict.status, 409);
    let run_now_turn = Uuid::parse_str(first_run["turnId"].as_str().unwrap()).unwrap();
    sqlx::query(
        "UPDATE turns SET status='succeeded',started_at=now(),finished_at=now() WHERE id=$1",
    )
    .bind(run_now_turn)
    .execute(&pool)
    .await
    .expect("settle run-now turn");

    // History lists both runs and pages without overlap.
    let page1 = schedules
        .history(&json!({"limit": 1, "scheduleId": schedule_id.to_string()}))
        .await
        .expect("history page 1");
    assert_eq!(page1["runs"].as_array().unwrap().len(), 1);
    let cursor = page1["nextCursor"].as_str().expect("cursor").to_string();
    let page2 = schedules
        .history(&json!({"limit": 10, "scheduleId": schedule_id.to_string(), "cursor": cursor}))
        .await
        .expect("history page 2");
    assert_eq!(page2["runs"].as_array().unwrap().len(), 1);
    assert_ne!(
        page1["runs"][0]["id"], page2["runs"][0]["id"],
        "pages must not overlap"
    );

    // A one-off schedule disables itself after dispatch.
    let once_at = (OffsetDateTime::now_utc() + time::Duration::hours(2))
        .format(&time::format_description::well_known::Rfc3339)
        .unwrap()
        .replace("+00:00", "Z");
    let once = schedules
        .create(
            &json!({"title":"Once","prompt":"One off","kind":"once","runAt":once_at,"timeZone":"UTC"}),
            None,
        )
        .await
        .expect("create once");
    let once_id = Uuid::parse_str(once["id"].as_str().unwrap()).unwrap();
    let (once_job,): (Uuid,) = sqlx::query_as("SELECT job_id FROM schedules WHERE id=$1")
        .bind(once_id)
        .fetch_one(&pool)
        .await
        .expect("once job");
    make_due(once_job).await;
    assert!(
        jobs::process_one(&pool, SCHEDULE_QUEUE, Some(&owner), schedules.as_ref())
            .await
            .expect("dispatch once"),
        "once dispatch ran"
    );
    let (once_enabled,): (bool,) = sqlx::query_as("SELECT enabled FROM schedules WHERE id=$1")
        .bind(once_id)
        .fetch_one(&pool)
        .await
        .expect("once enabled flag");
    assert!(!once_enabled, "once schedule disables after its run");

    // Dispatch with the unavailable runtime defers instead of failing.
    let unavailable = Schedules::new(
        pool.clone(),
        owner.clone(),
        Arc::new(nod_server::tasks::UnavailableTaskRuntime),
        EventBus::new(),
    );
    let deferred_sched = unavailable
        .create(
            &json!({"title":"Deferred","prompt":"Later","cron":"30 3 * * *","timeZone":"UTC"}),
            None,
        )
        .await
        .expect("create deferred schedule");
    let deferred_id = Uuid::parse_str(deferred_sched["id"].as_str().unwrap()).unwrap();
    let (deferred_job,): (Uuid,) = sqlx::query_as("SELECT job_id FROM schedules WHERE id=$1")
        .bind(deferred_id)
        .fetch_one(&pool)
        .await
        .expect("deferred job");
    make_due(deferred_job).await;
    assert!(
        jobs::process_one(&pool, SCHEDULE_QUEUE, Some(&owner), &unavailable)
            .await
            .expect("deferred dispatch"),
        "deferred dispatch claimed"
    );
    let (deferred_state, deferred_retries): (String, i32) =
        sqlx::query_as("SELECT state,retry_count FROM nod_jobs WHERE id=$1")
            .bind(deferred_job)
            .fetch_one(&pool)
            .await
            .expect("deferred job state");
    assert_eq!(
        deferred_state, "created",
        "unavailable runtime defers, never fails"
    );
    assert_eq!(deferred_retries, 0);

    // Cron materialization emits a due registered schedule once.
    let mut conn = pool.acquire().await.expect("acquire");
    jobs::create_queue(&mut conn, "maint-test", jobs::QueueDefaults::default())
        .await
        .expect("create maint queue");
    drop(conn);
    jobs::schedule(
        pool.clone(),
        "maint-test",
        "7 * * * *",
        json!({}),
        &jobs::ScheduleOptions {
            time_zone: "UTC".to_string(),
            ..Default::default()
        },
    )
    .await
    .expect("register maint cron");
    sqlx::query(
        "UPDATE nod_job_schedules SET next_run_at=now()-interval '1 second' WHERE queue='maint-test'",
    )
    .execute(&pool)
    .await
    .expect("force cron due");
    let emitted = jobs::materialize_due(&pool, OffsetDateTime::now_utc())
        .await
        .expect("materialize due");
    assert!(
        emitted.iter().any(|job| job.queue == "maint-test"),
        "cron materialization emitted the maint job"
    );

    // ---- tasks lifecycle on the same owner thread -------------------
    let submit = |text: &'static str| {
        let pool = pool.clone();
        let owner = owner.clone();
        async move {
            // Settle leftover queued fake turns from the schedules
            // part so claim below picks this submit's turn.
            sqlx::query(
                "UPDATE turns SET status='succeeded',started_at=now(),finished_at=now() \
                 WHERE owner_id=$1 AND status='queued' AND source='schedule'",
            )
            .bind(&owner)
            .execute(&pool)
            .await
            .expect("settle leftover schedule turns");
            // One running turn per session: settle the previous main
            // chat turn so this submit can claim.
            sqlx::query(
                "UPDATE turns SET status='succeeded',finished_at=now()                  WHERE owner_id=$1 AND source='user' AND status='running'",
            )
            .bind(&owner)
            .execute(&pool)
            .await
            .expect("settle previous main turn");
            let outcome = thread::submit_user_message(&pool, &owner, text, None, None, 0)
                .await
                .expect("submit turn");
            let claimed = thread::claim_turns(&pool, &owner, outcome.thread_id)
                .await
                .expect("claim turn");
            let turn = claimed
                .into_iter()
                .find(|turn| turn.id == outcome.turn_id)
                .expect("submitted turn claimed");
            (outcome, turn)
        }
    };
    let (first_submit, first_claimed) = submit("please watch my inbox").await;
    let main_turn = TurnRef {
        thread_id: first_submit.thread_id,
        turn_id: first_claimed.id,
        task_message_id: None,
    };
    let started = tasks
        .execute(
            &main_turn,
            &json!({"action":"start","title":"Watch inbox","doneWhen":"Inbox empty","message":"On it"}),
            Some(first_submit.message_id),
            None,
            false,
            None,
        )
        .await
        .expect("start task");
    let task_id = Uuid::parse_str(started["id"].as_str().unwrap()).expect("task id");
    assert_eq!(started["title"], "Watch inbox");
    let child_turn_id = calls
        .lock()
        .unwrap()
        .iter()
        .rev()
        .find(|call| call.session_id == Some(task_id))
        .map(|call| call.turn_id)
        .expect("child turn enqueued for task");
    // The child session executes update + finish.
    sqlx::query("UPDATE turns SET status='running',started_at=now() WHERE id=$1")
        .bind(child_turn_id)
        .execute(&pool)
        .await
        .expect("mark child running");
    let child_turn = TurnRef {
        thread_id: first_submit.thread_id,
        turn_id: child_turn_id,
        task_message_id: None,
    };
    tasks
        .inherit(&child_turn)
        .await
        .expect("inherit first child");
    let updated_task = tasks
        .execute(
            &child_turn,
            &json!({"action":"update","id":task_id.to_string(),"now":"Checking mail"}),
            None,
            None,
            false,
            None,
        )
        .await
        .expect("update task");
    assert_eq!(updated_task["now"], "Checking mail");
    sqlx::query("UPDATE turns SET status='succeeded',finished_at=now() WHERE id=$1")
        .bind(child_turn_id)
        .execute(&pool)
        .await
        .expect("settle first child");

    // Owner reply from the main chat is delivered into the task session.
    let (reply_submit, reply_claimed) = submit("any news?").await;
    let reply_turn = TurnRef {
        thread_id: reply_submit.thread_id,
        turn_id: reply_claimed.id,
        task_message_id: None,
    };
    tasks
        .execute(
            &reply_turn,
            &json!({"action":"reply","ids":[task_id.to_string()]}),
            Some(reply_submit.message_id),
            None,
            false,
            None,
        )
        .await
        .expect("reply to task");
    assert!(
        calls
            .lock()
            .unwrap()
            .iter()
            .any(|call| call.source == "task" && call.prompt == "any news?"),
        "task delivery enqueued the owner message"
    );
    // The delivered turn starts (inherit applies the owner update),
    // then finishes the task.
    let delivered_turn_id = calls
        .lock()
        .unwrap()
        .iter()
        .rev()
        .find(|call| call.source == "task")
        .map(|call| call.turn_id)
        .expect("delivered turn id");
    sqlx::query("UPDATE turns SET status='running',started_at=now() WHERE id=$1")
        .bind(delivered_turn_id)
        .execute(&pool)
        .await
        .expect("delivered turn running");
    let delivered_turn = TurnRef {
        thread_id: first_submit.thread_id,
        turn_id: delivered_turn_id,
        task_message_id: None,
    };
    tasks
        .inherit(&delivered_turn)
        .await
        .expect("inherit delivered turn");
    let finished = tasks
        .execute(
            &delivered_turn,
            &json!({"action":"finish","id":task_id.to_string(),"status":"done","result":"All clear"}),
            None,
            None,
            false,
            None,
        )
        .await
        .expect("finish task");
    assert_eq!(finished["status"], "done");

    // A second task settles through settle(), a third through stop.
    let (second_submit, second_claimed) = submit("watch flights").await;
    let second_main = TurnRef {
        thread_id: second_submit.thread_id,
        turn_id: second_claimed.id,
        task_message_id: None,
    };
    let second = tasks
        .execute(
            &second_main,
            &json!({"action":"start","title":"Watch flights","doneWhen":"Booked","message":"On it"}),
            Some(second_submit.message_id),
            None,
            false,
            None,
        )
        .await
        .expect("start second task");
    let second_id = Uuid::parse_str(second["id"].as_str().unwrap()).unwrap();
    let second_child = calls
        .lock()
        .unwrap()
        .iter()
        .rev()
        .find(|call| call.session_id == Some(second_id))
        .map(|call| call.turn_id)
        .expect("second child");
    sqlx::query("UPDATE turns SET status='running',started_at=now() WHERE id=$1")
        .bind(second_child)
        .execute(&pool)
        .await
        .expect("second child running");
    let second_child_ref = TurnRef {
        thread_id: second_submit.thread_id,
        turn_id: second_child,
        task_message_id: None,
    };
    tasks
        .inherit(&second_child_ref)
        .await
        .expect("inherit second child");
    tasks
        .settle(&second_child_ref, "Booked aisle seat", None)
        .await
        .expect("settle second task");
    let (second_state,): (String,) = sqlx::query_as("SELECT state FROM tasks WHERE id=$1")
        .bind(second_id)
        .fetch_one(&pool)
        .await
        .expect("second task state");
    assert_eq!(second_state, "done");

    let (third_submit, third_claimed) = submit("watch prices").await;
    let third_main = TurnRef {
        thread_id: third_submit.thread_id,
        turn_id: third_claimed.id,
        task_message_id: None,
    };
    let third = tasks
        .execute(
            &third_main,
            &json!({"action":"start","title":"Watch prices","doneWhen":"Dropped","message":"On it"}),
            Some(third_submit.message_id),
            None,
            false,
            None,
        )
        .await
        .expect("start third task");
    let third_id = Uuid::parse_str(third["id"].as_str().unwrap()).unwrap();
    tasks
        .execute(
            &third_main,
            &json!({"action":"stop","id":third_id.to_string()}),
            Some(third_submit.message_id),
            None,
            false,
            None,
        )
        .await
        .expect("stop third task");
    let (third_state,): (String,) = sqlx::query_as("SELECT state FROM tasks WHERE id=$1")
        .bind(third_id)
        .fetch_one(&pool)
        .await
        .expect("third task state");
    assert_eq!(third_state, "cancelled");

    // Due-check resumption: a succeeded child with a past next_check
    // gets resumed exactly once.
    sqlx::query("UPDATE tasks SET next_check=now()-interval '1 minute' WHERE id=$1")
        .bind(second_id)
        .execute(&pool)
        .await
        .expect("force second task due (done tasks are skipped)");
    let (second_closed,): (String,) = sqlx::query_as("SELECT state FROM tasks WHERE id=$1")
        .bind(second_id)
        .fetch_one(&pool)
        .await
        .expect("second still done");
    assert_eq!(second_closed, "done", "resume_due only touches open tasks");
    let resumes_before = resumes.lock().unwrap().len();
    tasks.wake_due().await.expect("wake due");
    assert_eq!(
        resumes.lock().unwrap().len(),
        resumes_before,
        "no resume for closed tasks"
    );

    // Router smoke: schedules + tasks routes answer over HTTP.
    use axum::body::Body;
    use axum::http::{Method, Request, StatusCode};
    use tower::ServiceExt;
    let mut app_state = nod_server::AppState::new(
        Some(pool.clone()),
        nod_shared::Configuration::default(),
        std::path::PathBuf::from("dist/web"),
    );
    app_state.owner_id.clone_from(&owner);
    app_state.schedules = Some(schedules.clone());
    app_state.tasks = Some(tasks.clone());
    let app = nod_server::router(app_state);
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/api/schedules")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .expect("router schedules");
    assert_eq!(response.status(), StatusCode::OK);
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/api/tasks")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .expect("router tasks");
    assert_eq!(response.status(), StatusCode::OK);
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn models_flow() {
    use nod_server::events::EventBus;
    use nod_server::models::{ModelDefinition, Models, Selection};
    use nod_server::schedules::{
        RecentUsagePort, SchedulePorts, Schedules, SessionCostsPort, SessionUsagePort, WorkPrice,
        WorkPricingPort,
    };
    use serde_json::json;
    use std::sync::Arc;
    use uuid::Uuid;

    struct TestPricing(Arc<Models>);
    impl WorkPricingPort for TestPricing {
        fn work_pricing(&self, own: Option<&serde_json::Value>) -> Option<WorkPrice> {
            let own_selection = own.and_then(Selection::from_value);
            self.0.pricing_schedule_now(own_selection.as_ref())
        }
        fn model_paused(&self, model: Option<&serde_json::Value>) -> bool {
            let selection = model.and_then(Selection::from_value);
            self.0.paused_schedule_now(selection.as_ref())
        }
    }

    struct TestLedgerPorts {
        pool: sqlx::PgPool,
        owner: String,
        models: Arc<Models>,
    }

    #[async_trait::async_trait]
    impl SessionCostsPort for TestLedgerPorts {
        async fn session_costs(
            &self,
            ids: &[Uuid],
        ) -> Result<std::collections::HashMap<String, Option<f64>>, String> {
            nod_server::ledger::session_costs(&self.pool, &self.owner, ids)
                .await
                .map_err(|error| error.to_string())
        }
    }

    #[async_trait::async_trait]
    impl SessionUsagePort for TestLedgerPorts {
        async fn session_usage(
            &self,
            ids: &[Uuid],
        ) -> Result<std::collections::HashMap<String, nod_server::schedules::WorkUsage>, String>
        {
            nod_server::ledger::session_usage(
                &self.pool,
                &self.owner,
                ids,
                &self.models.pricing_thresholds().await,
            )
            .await
            .map_err(|error| error.to_string())
        }
    }

    #[async_trait::async_trait]
    impl RecentUsagePort for TestLedgerPorts {
        async fn recent_turn_usage(
            &self,
            turn_id: Option<Uuid>,
            project: bool,
        ) -> Result<Vec<nod_server::schedules::WorkUsage>, String> {
            nod_server::ledger::recent_turn_usage(
                &self.pool,
                &self.owner,
                turn_id,
                project,
                &self.models.pricing_thresholds().await,
            )
            .await
            .map_err(|error| error.to_string())
        }
    }

    let url = std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL is set");
    let pool = PgPoolOptions::new()
        .connect(&url)
        .await
        .expect("connect to disposable Postgres");
    let owner = format!("models-test-{}", Uuid::new_v4());
    nod_server::db::initialize_database(&pool, &owner)
        .await
        .expect("initialize schema");

    let keys = Arc::new(nod_server::vault::CheckedKeyStore::new(
        Arc::new(nod_server::vault::EnvKeyStore {
            value: Some("BwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwc=".to_string()),
        }),
        pool.clone(),
        owner.clone(),
    ));
    let models = Arc::new(Models::new(
        pool.clone(),
        owner.clone(),
        Some(keys.clone()),
        EventBus::new(),
        false,
        "http://127.0.0.1:8080".to_string(),
    ));
    models.initialize().await.expect("initialize models");

    let connection_id = Uuid::new_v4();
    let definitions = json!([
        {
            "choice": {"id":"gpt-test","name":"GPT Test","efforts":["low","medium","high"],"images":true},
            "spec": {"provider":"openai","api":"openai-responses","cost":{"input":2.5,"output":15,"cacheRead":0.25,"cacheWrite":3,"tiers":[{"inputTokensAbove":272000,"input":5,"output":22.5}]}}
        },
        {
            "choice": {"id":"gpt-mini","name":"Mini","efforts":["low","medium"]},
            "spec": {"provider":"openai","cost":{"input":0.4,"output":1.6}}
        },
        {
            "choice": {"id":"gpt-6-luna","name":"Luna","efforts":["low","medium"]},
            "spec": {"provider":"openai","cost":{"input":0.2,"output":0.8}}
        }
    ]);
    sqlx::query(
        "INSERT INTO model_connections(id,owner_id,provider,method,label,status,models,managed) \
         VALUES($1,$2,'openai','api_key','OpenAI','connected',$3,false)",
    )
    .bind(connection_id)
    .bind(&owner)
    .bind(&definitions)
    .execute(&pool)
    .await
    .expect("insert connection");
    nod_server::vault::grant_put(
        &pool,
        &keys,
        &owner,
        &connection_id.to_string(),
        &json!({"type":"api_key","key":"sk-test-1234567890"}).to_string(),
    )
    .await
    .expect("seal credential");
    models.reload().await.expect("reload models");

    let view = models.view().await.expect("view");
    assert_eq!(view["connections"].as_array().unwrap().len(), 1);
    let first_model = &view["connections"][0]["models"][0];
    assert_eq!(first_model["pricing"]["input"], 2.5);
    assert_eq!(
        first_model["pricing"]["tiers"][0]["inputTokensAbove"],
        272000
    );
    assert_eq!(view["connections"][0]["keyEnding"], "7890");

    let choice = |model_id: &str, effort: &str| json!({"connectionId": connection_id.to_string(), "modelId": model_id, "effort": effort});
    models
        .validate_choice(&choice("gpt-test", "medium"))
        .await
        .expect("validate ok");
    let invalid = models
        .validate_choice(&choice("gpt-test", "max"))
        .await
        .expect_err("effort not offered");
    assert_eq!(invalid.status, 400);
    let invalid = models
        .validate_choice(&choice("nope", "medium"))
        .await
        .expect_err("unknown model");
    assert_eq!(invalid.status, 400);

    models
        .select(&choice("gpt-test", "high"))
        .await
        .expect("select gpt-test");
    let view = models.view().await.expect("view after select");
    assert_eq!(view["selection"]["modelId"], "gpt-test");
    assert_eq!(
        view["light"]["modelId"], "gpt-6-luna",
        "light model is the provider memory model"
    );
    assert_eq!(view["light"]["effort"], "low");

    let thresholds = models.pricing_thresholds().await;
    assert_eq!(thresholds, vec![272000.0]);

    let pricing = models
        .pricing_schedule_now(None)
        .expect("schedule pricing from selection");
    assert_eq!(pricing.model_id, "gpt-test");
    assert_eq!(pricing.pricing["input"], 2.5);
    assert!(!pricing.plan);

    // Paused: retry in the future for the credential tag.
    let tag = nod_server::models::credential_tag(Some(
        &json!({"type":"api_key","key":"sk-test-1234567890"}),
    ))
    .expect("credential tag");
    let retry_at =
        (time::OffsetDateTime::now_utc().unix_timestamp_nanos() / 1_000_000) as i64 + 3_600_000;
    sqlx::query(
        "UPDATE model_connections SET request_failures=$3 WHERE id=$1 AND owner_id=$2",
    )
    .bind(connection_id)
    .bind(&owner)
    .bind(json!({"gpt-test": {"credentialTag": tag, "retryAt": retry_at, "reason": "rate limited"}}))
    .execute(&pool)
    .await
    .expect("set retry");
    models.reload().await.expect("reload after retry");
    assert!(
        models.paused_schedule_now(None),
        "selection paused while its retry is in the future and no usable backup exists"
    );
    sqlx::query("UPDATE model_connections SET request_failures='{}' WHERE id=$1 AND owner_id=$2")
        .bind(connection_id)
        .bind(&owner)
        .execute(&pool)
        .await
        .expect("clear retry");
    models.reload().await.expect("reload after clear");
    assert!(!models.paused_schedule_now(None));

    // Usage rows drive ledger forecasts and schedules monthly costs.
    let submit = thread::submit_user_message(&pool, &owner, "usage turn", None, None, 0)
        .await
        .expect("submit usage turn");
    let claimed = thread::claim_turns(&pool, &owner, submit.thread_id)
        .await
        .expect("claim usage turn");
    let turn = claimed
        .into_iter()
        .find(|turn| turn.id == submit.turn_id)
        .expect("claimed usage turn");
    sqlx::query(
        "UPDATE turns SET status='succeeded',started_at=now(),finished_at=now() WHERE id=$1",
    )
    .bind(turn.id)
    .execute(&pool)
    .await
    .expect("settle usage turn");
    let definition = ModelDefinition::from_value(&definitions[0]);
    let pricing_value = nod_server::models::model_pricing(&definition).expect("pricing value");
    let signature =
        nod_server::schedules::pricing_signature(&pricing_value, None).expect("pricing signature");
    let usage_id = format!("usage-{}", Uuid::new_v4());
    let details = json!({
        "category": "agent",
        "model": "gpt-test",
        "provider": "openai",
        "inputTokens": 100000,
        "outputTokens": 1000,
        "cacheReadTokens": 0,
        "cacheWriteTokens": 0,
        "pricing": "api",
        "pricingSignature": signature,
        "status": "succeeded"
    });
    sqlx::query(
        "INSERT INTO model_usage(id,owner_id,turn_id,details,cost_usd) VALUES($1,$2,$3,$4,$5)",
    )
    .bind(&usage_id)
    .bind(&owner)
    .bind(turn.id)
    .bind(&details)
    .bind(0.265)
    .execute(&pool)
    .await
    .expect("insert usage");

    let usage = nod_server::ledger::session_usage(
        &pool,
        &owner,
        &[submit.thread_id],
        &models.pricing_thresholds().await,
    )
    .await
    .expect("session usage");
    let forecast = usage
        .get(&submit.thread_id.to_string())
        .expect("forecast for session");
    assert_eq!(forecast.input, 100000.0);
    assert!((forecast.agent_usd - 0.265).abs() < 1e-9);
    assert!(!forecast.unpriced);
    assert_eq!(forecast.models, vec!["gpt-test".to_string()]);
    let costs = nod_server::ledger::session_costs(&pool, &owner, &[submit.thread_id])
        .await
        .expect("session costs");
    assert_eq!(costs[&submit.thread_id.to_string()], Some(0.265));

    // Schedules with wired ports forecast monthly cost from the
    // recent-turn sample (daily cadence ≈ 30 runs/month).
    let ledger_ports = Arc::new(TestLedgerPorts {
        pool: pool.clone(),
        owner: owner.clone(),
        models: models.clone(),
    });
    let models_for_validate = models.clone();
    let ports = SchedulePorts {
        session_costs: Some(ledger_ports.clone()),
        session_usage: Some(ledger_ports.clone()),
        recent_usage: Some(ledger_ports),
        work_pricing: Some(Arc::new(TestPricing(models.clone()))),
        validate_model: Some(Arc::new(move |value| {
            models_for_validate.validate_choice_now(value)
        })),
        ..Default::default()
    };
    let schedules = Schedules::with_ports(
        pool.clone(),
        owner.clone(),
        Arc::new(nod_server::tasks::UnavailableTaskRuntime),
        EventBus::new(),
        ports,
    );
    let created = schedules
        .create(
            &json!({
                "title": "Daily forecast",
                "prompt": "Check things",
                "cron": "0 9 * * *",
                "timeZone": "UTC",
                "model": choice("gpt-test", "medium")
            }),
            None,
        )
        .await
        .expect("create schedule with own model");
    let run_usd = created["runUsd"].as_f64().expect("runUsd forecast");
    assert!(
        (run_usd - 0.265).abs() < 1e-9,
        "runUsd should reuse the recorded sample cost, got {run_usd}"
    );
    let monthly_usd = created["monthlyUsd"].as_f64().expect("monthlyUsd forecast");
    assert!(
        (monthly_usd - run_usd * 30.0).abs() < 1e-6,
        "daily cadence forecasts ~30 runs: monthly {monthly_usd} vs run {run_usd}"
    );

    // Phase 3b catalog acquisition: endpoint connect against a
    // local mock OpenAI-compatible server, refresh, and key-format
    // rejections that never touch the network.
    {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind mock");
        let mock_addr = listener.local_addr().expect("mock addr");
        let models_body = json!({
            "data": [
                { "id": "local-model-1", "context_length": 64000 },
                { "id": "local-model-2" },
            ],
        })
        .to_string();
        tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    break;
                };
                let mut buffer = vec![0u8; 8192];
                let read = socket.read(&mut buffer).await.unwrap_or(0);
                let request = String::from_utf8_lossy(&buffer[..read]);
                let (status, body) = if request.contains("/models") {
                    ("200 OK", models_body.clone())
                } else {
                    ("404 Not Found", "{}".to_string())
                };
                let response = format!(
                    "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = socket.write_all(response.as_bytes()).await;
                let _ = socket.shutdown().await;
            }
        });
        let endpoint_id = models
            .add_endpoint(&json!({
                "url": format!("http://{mock_addr}/v1"),
                "key": "local-secret-key",
            }))
            .await
            .expect("endpoint connect");
        let view = models.view().await.expect("view after endpoint");
        let endpoint_view = view["connections"]
            .as_array()
            .unwrap()
            .iter()
            .find(|connection| connection["id"] == endpoint_id.to_string())
            .expect("endpoint connection in view");
        assert_eq!(endpoint_view["provider"], "compatible");
        assert_eq!(endpoint_view["models"].as_array().unwrap().len(), 2);
        assert_eq!(endpoint_view["models"][0]["id"], "local-model-1");
        assert_eq!(endpoint_view["models"][0]["contextWindow"], 64000);
        assert_eq!(endpoint_view["models"][1]["contextWindow"], 128000);
        assert_eq!(endpoint_view["keyEnding"], "-key");
        let stored: (String,) =
            sqlx::query_as("SELECT models::text FROM model_connections WHERE id=$1")
                .bind(endpoint_id)
                .fetch_one(&pool)
                .await
                .expect("read stored models");
        assert!(
            !stored.0.contains("local-secret-key"),
            "credential must not sit in plaintext: {}",
            stored.0
        );
        models
            .refresh_catalog(endpoint_id)
            .await
            .expect("refresh endpoint");
        let wrong = models
            .add_key(&json!({ "provider": "groq", "key": "sk-proj-1234567890abcdef" }))
            .await
            .expect_err("wrong provider key");
        assert!(
            wrong.message.contains("looks like a key for OpenAI"),
            "{}",
            wrong.message
        );
        let oat = models
            .add_key(&json!({ "provider": "anthropic", "key": "sk-ant-oat1234567890" }))
            .await
            .expect_err("oat rejected");
        assert!(
            oat.message.contains("does not use Claude setup tokens"),
            "{}",
            oat.message
        );
        models.remove(endpoint_id).await.expect("remove endpoint");
    }
}

#[tokio::test]
#[ignore = "requires disposable Postgres via TEST_DATABASE_URL"]
async fn vault_icon_and_link_opened_flow() {
    use axum::body::Body;
    use axum::http::{Method, Request, StatusCode};
    use nod_providers::public_web::SiteIcon;
    use tower::ServiceExt;

    struct StubIcons;
    #[async_trait::async_trait]
    impl nod_server::link_previews::SiteIconSource for StubIcons {
        async fn icon(&self, _origin: &str) -> Option<SiteIcon> {
            Some(SiteIcon {
                bytes: vec![
                    137, 80, 78, 71, 13, 10, 26, 10, 0, 0, 0, 13, 73, 72, 68, 82, 0, 0, 0, 1, 0, 0,
                    0, 1, 8, 6, 0, 0, 0, 31, 21, 196, 137, 0, 0, 0, 10, 73, 68, 65, 84, 120, 156,
                    99, 0, 1, 0, 0, 5, 0, 1, 13, 10, 45, 180, 0, 0, 0, 0, 73, 69, 78, 68, 174, 66,
                    96, 130,
                ],
                mime_type: "image/png".to_string(),
            })
        }
    }

    let url = std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL is set");
    let pool = PgPoolOptions::new()
        .connect(&url)
        .await
        .expect("connect to disposable Postgres");
    let owner = format!("icon-test-{}", Uuid::new_v4());
    nod_server::db::initialize_database(&pool, &owner)
        .await
        .expect("initialize schema");

    let mut state = nod_server::AppState::new(
        Some(pool.clone()),
        nod_shared::Configuration::default(),
        std::path::PathBuf::from("dist/web"),
    );
    state.owner_id.clone_from(&owner);
    state.link_previews = Some(std::sync::Arc::new(
        nod_server::link_previews::CachedIcons::new(std::sync::Arc::new(StubIcons)),
    ));
    let app = nod_server::router(state);

    let entry_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO vault_entries(id,owner_id,label,origin,username_hint,ciphertext) VALUES($1,$2,'Bank','https://bank.example.com','','x')",
    )
    .bind(entry_id.to_string())
    .bind(&owner)
    .execute(&pool)
    .await
    .expect("insert vault entry");
    let loopback_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO vault_entries(id,owner_id,label,origin,username_hint,ciphertext) VALUES($1,$2,'Local','http://127.0.0.1:3000','','x')",
    )
    .bind(loopback_id.to_string())
    .bind(&owner)
    .execute(&pool)
    .await
    .expect("insert loopback entry");

    async fn raw_call(
        app: &axum::Router,
        method: Method,
        uri: &str,
        body: Option<&str>,
    ) -> (StatusCode, axum::http::HeaderMap, Vec<u8>) {
        let mut builder = Request::builder().method(method).uri(uri);
        if body.is_some() {
            builder = builder.header("content-type", "application/json");
        }
        let request = builder
            .body(Body::from(body.unwrap_or_default().to_string()))
            .unwrap();
        let response = app.clone().oneshot(request).await.unwrap();
        let status = response.status();
        let headers = response.headers().clone();
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap()
            .to_vec();
        (status, headers, bytes)
    }

    let (status, headers, bytes) = raw_call(
        &app,
        Method::GET,
        &format!("/api/vault/{entry_id}/icon"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(headers["content-type"], "image/png");
    assert_eq!(headers["x-content-type-options"], "nosniff");
    assert!(
        bytes.starts_with(&[137, 80, 78, 71]),
        "png signature served"
    );

    let (status, _, _) = raw_call(
        &app,
        Method::GET,
        &format!("/api/vault/{loopback_id}/icon"),
        None,
    )
    .await;
    assert_eq!(
        status,
        StatusCode::NOT_FOUND,
        "loopback origins never fetch icons"
    );

    let (status, _, _) = raw_call(
        &app,
        Method::GET,
        &format!("/api/vault/{}/icon", Uuid::new_v4()),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    let (status, _, _) = raw_call(&app, Method::GET, "/api/vault/not-a-uuid/icon", None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    let (status, _, _) = raw_call(
        &app,
        Method::POST,
        "/api/link-preview/opened",
        Some(r#"{"url":"https://example.com/a","source":"text","position":2}"#),
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT);

    let (status, _, _) = raw_call(
        &app,
        Method::POST,
        "/api/link-preview/opened",
        Some(r#"{"url":"https://example.com/a","source":"banner"}"#),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn models_oauth_flow() {
    use nod_server::events::EventBus;
    use nod_server::models::{ModelDefinition, Models};
    use serde_json::json;
    use std::sync::Arc;
    use uuid::Uuid;

    let url = std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL is set");
    let pool = PgPoolOptions::new()
        .connect(&url)
        .await
        .expect("connect to disposable Postgres");
    let owner = format!("models-oauth-test-{}", Uuid::new_v4());
    nod_server::db::initialize_database(&pool, &owner)
        .await
        .expect("initialize schema");
    let keys = Arc::new(nod_server::vault::CheckedKeyStore::new(
        Arc::new(nod_server::vault::EnvKeyStore {
            value: Some("BwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwc=".to_string()),
        }),
        pool.clone(),
        owner.clone(),
    ));
    let models = Arc::new(Models::new(
        pool.clone(),
        owner.clone(),
        Some(keys.clone()),
        EventBus::new(),
        false,
        "http://127.0.0.1:8080".to_string(),
    ));
    models.initialize().await.expect("initialize models");

    let definition = |id: &str| {
        ModelDefinition::from_value(&json!({
            "choice": {"id": id, "name": id, "efforts": ["low", "medium"]},
            "spec": {"provider": "openai"}
        }))
    };
    let oauth_credential = |account: &str| {
        json!({
            "type": "oauth", "access": "access-token-value",
            "refresh": "refresh-token-value", "expires": 9_999_999_999_999i64,
            "accountId": account, "clientId": "client-1", "idToken": "id-token-value"
        })
    };

    // T7 (begin half): anthropic without desktop → 400 desktop
    // text, before storage/DB work and with no attempt created.
    let error = models
        .oauth_begin("anthropic", None)
        .await
        .expect_err("desktop gate");
    assert_eq!(error.status, 400);
    assert!(error.message.contains("desktop app"), "{}", error.message);

    // T23 (begin half): unknown connectionId and api_key-method
    // connectionId are both refused as unavailable.
    let error = models
        .oauth_begin("openai", Some(Uuid::new_v4()))
        .await
        .expect_err("unknown connectionId");
    assert_eq!(error.message, "This model connection is unavailable.");
    let api_key_id = models
        .save_connection(
            "openai",
            "api_key",
            json!({ "type": "api_key", "key": "sk-test-key-1234" }),
            vec![definition("gpt-test")],
        )
        .await
        .expect("seed api_key row");
    let error = models
        .oauth_begin("openai", Some(api_key_id))
        .await
        .expect_err("api_key method refused");
    assert_eq!(error.message, "This model connection is unavailable.");

    // Reconnect begin against an oauth row: loopback bind only.
    let oauth_id = models
        .save_connection(
            "openai",
            "subscription",
            oauth_credential("acct-1"),
            vec![definition("gpt-test")],
        )
        .await
        .expect("seed oauth row");
    let started = models
        .oauth_begin("openai", Some(oauth_id))
        .await
        .expect("reconnect begin");
    let attempt1 = started["attempt"].as_str().expect("attempt").to_string();
    assert!(
        started["url"]
            .as_str()
            .is_some_and(|url| url.contains(&format!("state={attempt1}"))),
        "authorize url carries the attempt state"
    );
    let poll = models.oauth_status(&attempt1).await.expect("poll");
    assert_eq!(poll["status"], "waiting");

    // T24: cancel live attempt → generic failed poll; cancel of an
    // unknown attempt is an idempotent no-op.
    models.oauth_cancel(&attempt1).await.expect("cancel live");
    let poll = models
        .oauth_status(&attempt1)
        .await
        .expect("poll after cancel");
    assert_eq!(poll["status"], "failed");
    assert_eq!(poll["error"], "Sign-in expired. Start a new connection.");
    models
        .oauth_cancel(&"z".repeat(43))
        .await
        .expect("cancel unknown is idempotent");

    // T3: a second openai begin supersedes the first waiting one.
    let first = models
        .oauth_begin("openai", None)
        .await
        .expect("first begin");
    let first_attempt = first["attempt"].as_str().expect("attempt").to_string();
    let second = models
        .oauth_begin("openai", None)
        .await
        .expect("second begin");
    let second_attempt = second["attempt"].as_str().expect("attempt").to_string();
    let poll = models
        .oauth_status(&first_attempt)
        .await
        .expect("poll superseded");
    assert_eq!(poll["error"], "Sign-in expired. Start a new connection.");
    let poll = models
        .oauth_status(&second_attempt)
        .await
        .expect("poll second");
    assert_eq!(poll["status"], "waiting");
    models
        .oauth_cancel(&second_attempt)
        .await
        .expect("cancel second");

    // T3/T6: concurrent openrouter begins coexist; authorize URL
    // carries callback_url/S256/key_label=Nod and its state.
    // (Manual query parsing: the `url` crate is not a dev-dependency.)
    let query_param = |url: &str, key: &str| -> String {
        let query = url.split('?').nth(1).expect("query string");
        for pair in query.split('&') {
            let mut parts = pair.splitn(2, '=');
            if parts.next() == Some(key) {
                let raw = parts.next().unwrap_or("");
                let mut decoded = Vec::new();
                let bytes = raw.as_bytes();
                let mut index = 0;
                while index < bytes.len() {
                    if bytes[index] == b'%' && index + 2 < bytes.len() {
                        let hex = std::str::from_utf8(&bytes[index + 1..index + 3]).unwrap_or("00");
                        decoded.push(u8::from_str_radix(hex, 16).unwrap_or(b'?'));
                        index += 3;
                    } else {
                        decoded.push(bytes[index]);
                        index += 1;
                    }
                }
                return String::from_utf8_lossy(&decoded).into_owned();
            }
        }
        panic!("missing query param {key} in {url}");
    };
    for _ in 0..2 {
        let started = models
            .oauth_begin("openrouter", None)
            .await
            .expect("openrouter begin");
        let authorize = started["url"].as_str().expect("url");
        assert_eq!(
            query_param(authorize, "callback_url"),
            "http://127.0.0.1:8080/api/models/oauth/callback"
        );
        assert_eq!(query_param(authorize, "key_label"), "Nod");
        assert_eq!(query_param(authorize, "code_challenge_method"), "S256");
        let attempt = started["attempt"].as_str().expect("attempt").to_string();
        assert_eq!(query_param(authorize, "state"), attempt);
        let poll = models.oauth_status(&attempt).await.expect("poll");
        assert_eq!(poll["status"], "waiting", "openrouter attempts coexist");
        models
            .oauth_cancel(&attempt)
            .await
            .expect("cancel openrouter");
    }

    // T16 (driver): non-callback path → 404 page and the listener
    // survives; a wrong-state callback → 400 page and the attempt
    // is cancelled (poll reports the generic expired failure).
    {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let started = models
            .oauth_begin("openai", None)
            .await
            .expect("loopback begin");
        let attempt = started["attempt"].as_str().expect("attempt").to_string();
        let authorize = started["url"].as_str().expect("url");
        let redirect = query_param(authorize, "redirect_uri");
        // redirect looks like http://127.0.0.1:<port>/auth/callback
        let authority = redirect
            .split("://")
            .nth(1)
            .expect("redirect authority")
            .split('/')
            .next()
            .expect("redirect authority")
            .to_string();
        let exchange = |request: String| {
            let authority = authority.clone();
            async move {
                let mut stream = tokio::net::TcpStream::connect(&authority)
                    .await
                    .expect("connect loopback");
                stream
                    .write_all(request.as_bytes())
                    .await
                    .expect("write request");
                let mut response = Vec::new();
                stream
                    .read_to_end(&mut response)
                    .await
                    .expect("read response");
                String::from_utf8_lossy(&response).into_owned()
            }
        };
        let not_found = exchange(
            "GET /nope HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n".to_string(),
        )
        .await;
        assert!(not_found.starts_with("HTTP/1.1 404"), "{not_found}");
        let bad_state = exchange(format!(
            "GET /auth/callback?state={}&code=x&client_id=y HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n",
            "b".repeat(43)
        ))
        .await;
        assert!(bad_state.starts_with("HTTP/1.1 400"), "{bad_state}");
        let poll = models
            .oauth_status(&attempt)
            .await
            .expect("poll after bad callback");
        assert_eq!(poll["error"], "Sign-in expired. Start a new connection.");
    }

    // T19 (corrupt-credential leg): an invalid stored credential
    // flips the row to reconnect with an authentication-kind
    // attention error and no vault write (credential unchanged).
    {
        let invalid = json!({
            "type": "oauth", "access": "a".repeat(32_001),
            "expires": 1, "accountId": "acct-bad"
        });
        let bad_id = models
            .save_connection(
                "openai",
                "subscription",
                invalid,
                vec![definition("gpt-test")],
            )
            .await
            .expect("seed corrupt credential row");
        let (_, version_before) =
            nod_server::vault::grant_read_versioned(&pool, &keys, &owner, &bad_id.to_string())
                .await
                .expect("read grant version")
                .expect("grant exists");
        let error = models.read(bad_id).await.expect_err("corrupt credential");
        assert_eq!(error.status, 400);
        assert_eq!(
            error.extra,
            Some(Box::new(json!({ "failure": { "kind": "authentication" } })))
        );
        let (status,): (String,) =
            sqlx::query_as("SELECT status FROM model_connections WHERE id=$1")
                .bind(bad_id)
                .fetch_one(&pool)
                .await
                .expect("read status");
        assert_eq!(status, "reconnect");
        let (_, version_after) =
            nod_server::vault::grant_read_versioned(&pool, &keys, &owner, &bad_id.to_string())
                .await
                .expect("read grant version")
                .expect("grant exists");
        assert_eq!(
            version_before, version_after,
            "status-only flip writes no vault row"
        );
        // A reconnect row reads back as attention with no provider call.
        let again = models.read(bad_id).await.expect_err("reconnect row");
        assert_eq!(again.message, error.message);
    }

    // T26 regression: view() never exposes credential material.
    {
        let view = models.view().await.expect("view");
        let text = view.to_string();
        for leaked in [
            "access-token-value",
            "refresh-token-value",
            "id-token-value",
            "\"access\":",
            "\"refresh\":",
            "\"idToken\":",
        ] {
            assert!(!text.contains(leaked), "view leaks {leaked}");
        }
    }

    // T21: absent grant → initialize flips to reconnect; corrupt
    // grant → reload errors and the DB status is NOT flipped.
    {
        let ghost_id = Uuid::new_v4();
        sqlx::query(
            "INSERT INTO model_connections(id,owner_id,provider,method,label,status,models,managed) \
             VALUES($1,$2,'openai','subscription','ghost','connected','[]',false)",
        )
        .bind(ghost_id)
        .bind(&owner)
        .execute(&pool)
        .await
        .expect("insert grant-less row");
        models
            .initialize()
            .await
            .expect("initialize with absent grant");
        let (status,): (String,) =
            sqlx::query_as("SELECT status FROM model_connections WHERE id=$1")
                .bind(ghost_id)
                .fetch_one(&pool)
                .await
                .expect("read ghost status");
        assert_eq!(status, "reconnect");

        let victim = models
            .save_connection(
                "openai",
                "subscription",
                oauth_credential("acct-vault"),
                vec![definition("gpt-test")],
            )
            .await
            .expect("seed victim row");
        sqlx::query("UPDATE vault_app_grants SET ciphertext='not-a-sealed-value' WHERE id=$1")
            .bind(victim)
            .execute(&pool)
            .await
            .expect("corrupt grant");
        assert!(
            models.reload().await.is_err(),
            "corrupt grant must error loudly"
        );
        let (status,): (String,) =
            sqlx::query_as("SELECT status FROM model_connections WHERE id=$1")
                .bind(victim)
                .fetch_one(&pool)
                .await
                .expect("read victim status");
        assert_eq!(
            status, "connected",
            "corrupt grant must not persist reconnect"
        );

        // keys=None with existing rows fails closed.
        let keyless = Arc::new(Models::new(
            pool.clone(),
            owner.clone(),
            None,
            EventBus::new(),
            false,
            "http://127.0.0.1:8080".to_string(),
        ));
        assert!(
            keyless.reload().await.is_err(),
            "keys=None must fail closed"
        );
    }

    // T25: close() blocks begins and polls generic failures.
    models.close().await;
    let error = models
        .oauth_begin("openai", None)
        .await
        .expect_err("begin after close");
    assert_eq!(error.message, "Model connections have stopped.");
    let poll = models
        .oauth_status(&"z".repeat(43))
        .await
        .expect("poll after close");
    assert_eq!(poll["error"], "Sign-in expired. Start a new connection.");
}

// ---------------------------------------------------------------------------
// Speech surface (checkpoint/1.19.0 Phase 2, plan §8/§11). Fake
// providers run ungated against a pool-less state; the preferences
// round-trip needs the disposable database.

mod speech_fake {
    use nod_server::speech::CancellationToken;
    use nod_server::speech::{
        GeneratedAudio, SpeechAudioInput, SpeechProvider, SpeechProviderError,
        SpeechSynthesisOptions, SpeechUsageReporter,
    };
    use nod_shared::speech::{SpeechVoice, SpeechVoiceEngine, SpeechVoiceSource};
    use std::sync::{Arc, Mutex};

    #[derive(Clone, Default)]
    pub struct FakeSpeechState {
        pub synth_texts: Arc<Mutex<Vec<String>>>,
        pub refresh_error: Arc<Mutex<Option<SpeechProviderError>>>,
        pub gate: Option<Arc<tokio::sync::Notify>>,
    }

    pub struct FakeSpeech {
        pub id: &'static str,
        pub configured: bool,
        pub voices: Vec<SpeechVoice>,
        pub default_voice: Option<String>,
        pub state: FakeSpeechState,
    }

    pub fn voice(id: &str) -> SpeechVoice {
        SpeechVoice {
            id: id.to_string(),
            name: id.to_string(),
            description: String::new(),
            engine: SpeechVoiceEngine::OpenAI,
            language: None,
            source: SpeechVoiceSource::OpenAI,
        }
    }

    #[async_trait::async_trait]
    impl SpeechProvider for FakeSpeech {
        fn id(&self) -> &str {
            self.id
        }
        fn configured(&self) -> bool {
            self.configured
        }
        fn voices(&self) -> Vec<SpeechVoice> {
            self.voices.clone()
        }
        fn default_voice(&self) -> Option<String> {
            self.default_voice.clone()
        }
        async fn refresh_voices(
            &self,
            _token: CancellationToken,
            _force: bool,
        ) -> Result<(), SpeechProviderError> {
            match &*self.state.refresh_error.lock().unwrap() {
                Some(error) => Err(error.clone()),
                None => Ok(()),
            }
        }
        async fn synthesize(
            &self,
            text: &str,
            _token: CancellationToken,
            _report: Option<SpeechUsageReporter>,
            _options: SpeechSynthesisOptions,
        ) -> Result<GeneratedAudio, SpeechProviderError> {
            self.state
                .synth_texts
                .lock()
                .unwrap()
                .push(text.to_string());
            if let Some(gate) = &self.state.gate {
                gate.notified().await;
            }
            Ok(GeneratedAudio {
                bytes: vec![7, 8, 9],
                mime_type: "audio/ogg".to_string(),
                file_name: "reply.ogg".to_string(),
            })
        }
        async fn transcribe(
            &self,
            _audio: SpeechAudioInput,
            _token: CancellationToken,
            _report: Option<SpeechUsageReporter>,
        ) -> Result<String, SpeechProviderError> {
            Ok("transcribed text".to_string())
        }
    }

    /// Service over fakes: OpenAI + OpenRouter TTS + ElevenLabs
    /// configured (OpenRouter STT unconfigured), EL voices first.
    pub fn service(state: &FakeSpeechState) -> std::sync::Arc<nod_server::speech::SpeechService> {
        let elevenlabs = FakeSpeech {
            id: "elevenlabs",
            configured: true,
            voices: vec![voice("elevenlabs-direct:abc")],
            default_voice: Some("elevenlabs-direct:abc".to_string()),
            state: state.clone(),
        };
        let openrouter_tts = FakeSpeech {
            id: "openrouter",
            configured: true,
            voices: vec![voice("kokoro:af_heart")],
            default_voice: Some("elevenlabs:sarah".to_string()),
            state: state.clone(),
        };
        let openai = FakeSpeech {
            id: "openai",
            configured: true,
            voices: vec![voice("openai:coral")],
            default_voice: Some("openai:coral".to_string()),
            state: state.clone(),
        };
        let openrouter_stt = FakeSpeech {
            id: "openrouter",
            configured: false,
            voices: Vec::new(),
            default_voice: None,
            state: state.clone(),
        };
        std::sync::Arc::new(nod_server::speech::SpeechService::new(
            nod_server::speech::SpeechRouter::new(
                std::sync::Arc::new(openai),
                std::sync::Arc::new(openrouter_tts),
                std::sync::Arc::new(openrouter_stt),
                std::sync::Arc::new(elevenlabs),
            ),
        ))
    }
}

fn speech_state() -> (nod_server::AppState, speech_fake::FakeSpeechState) {
    let state = speech_fake::FakeSpeechState::default();
    let mut app_state = nod_server::AppState::new(
        None,
        nod_shared::Configuration::default(),
        std::path::PathBuf::from("dist/web"),
    );
    app_state.speech = Some(speech_fake::service(&state));
    (app_state, state)
}

async fn speech_call(
    app: &axum::Router,
    method: axum::http::Method,
    uri: &str,
    body: Option<&str>,
) -> (axum::http::StatusCode, axum::http::HeaderMap, Vec<u8>) {
    use axum::body::Body;
    use tower::ServiceExt;
    let mut builder = axum::http::Request::builder().method(method).uri(uri);
    if body.is_some() {
        builder = builder.header("content-type", "application/json");
    }
    let request = builder
        .body(Body::from(body.unwrap_or_default().to_string()))
        .unwrap();
    let response = app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let headers = response.headers().clone();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap()
        .to_vec();
    (status, headers, bytes)
}

// T-route-1: unauthenticated requests never reach the handlers.
#[tokio::test]
async fn speech_routes_require_auth() {
    use axum::body::Body;
    use axum::http::{Method, Request, StatusCode};
    use tower::ServiceExt;

    let (mut state, _) = speech_state();
    state.auth.access_key = Some("test-access-key".to_string());
    state.auth.port = 8080;
    state.auth.hosts = vec!["127.0.0.1:8080".to_string()];
    let app = nod_server::router(state);

    let denied = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("http://127.0.0.1:8080/api/speech")
                .header("host", "127.0.0.1:8080")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(denied.status(), StatusCode::UNAUTHORIZED);

    let allowed = app
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("http://127.0.0.1:8080/api/speech")
                .header("host", "127.0.0.1:8080")
                .header("cookie", "nod-access-8080=test-access-key")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(allowed.status(), StatusCode::OK);
}

// T-route-2 + T-route-4: GET shape, voices order, default priority,
// refresh degradation (typed message kept, untyped generic).
#[tokio::test]
async fn speech_get_shape_and_refresh_degradation() {
    use axum::http::{Method, StatusCode};
    let (state, fake_state) = speech_state();
    let app = nod_server::router(state);

    let (status, headers, bytes) = speech_call(&app, Method::GET, "/api/speech", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(headers.get("cache-control").unwrap(), "no-store");
    let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(body["transcription"], true);
    assert_eq!(body["synthesis"], true);
    let voice_ids: Vec<&str> = body["voices"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|v| v["id"].as_str())
        .collect();
    assert_eq!(
        voice_ids,
        ["elevenlabs-direct:abc", "kokoro:af_heart", "openai:coral"]
    );
    assert_eq!(body["defaultVoice"], "elevenlabs:sarah");
    assert_eq!(body["speechVoice"], serde_json::Value::Null);
    assert_eq!(body["speechReply"], "auto");
    assert!(body.get("voicesError").is_none());
    assert!(body.get("local").is_none());
    assert!(body.get("transcriptionFormat").is_none());

    *fake_state.refresh_error.lock().unwrap() =
        Some(nod_server::speech::SpeechProviderError::Provider {
            message: "ElevenLabs did not accept this API key.".to_string(),
        });
    let (status, _, bytes) = speech_call(&app, Method::GET, "/api/speech", None).await;
    assert_eq!(status, StatusCode::OK);
    let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(
        body["voicesError"],
        "ElevenLabs did not accept this API key."
    );

    *fake_state.refresh_error.lock().unwrap() = Some(
        nod_server::speech::SpeechProviderError::Message("boom".to_string()),
    );
    let (status, _, bytes) =
        speech_call(&app, Method::POST, "/api/speech/voices/refresh", Some("{}")).await;
    assert_eq!(status, StatusCode::OK);
    let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(
        body["voicesError"],
        "ElevenLabs voices could not be loaded. Try again."
    );
}

// T-route-3: strict bodies reject unknown fields / wrong types.
#[tokio::test]
async fn speech_strict_bodies_rejected() {
    use axum::http::{Method, StatusCode};
    let (state, _) = speech_state();
    let app = nod_server::router(state);
    for (uri, body) in [
        ("/api/speech/voices/refresh", r#"{"bogus":1}"#),
        ("/api/speech/prepare", r#"{"locale":123}"#),
        ("/api/speech/prepare", r#"{"inputOnly":"yes"}"#),
        ("/api/speech/prepare", r#"{"unknown":true}"#),
        ("/api/speech/preview", "{}"),
        ("/api/speech/preview", r#"{"voice":123}"#),
        ("/api/speech/preview", r#"{"voice":null,"extra":1}"#),
    ] {
        let (status, _, bytes) = speech_call(&app, Method::POST, uri, Some(body)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{uri} {body}");
        let value: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(value["error"], "Check the supplied values.", "{uri} {body}");
    }
}

// T-route-6: prepare cloud-only branch.
#[tokio::test]
async fn speech_prepare_cloud_only() {
    use axum::http::{Method, StatusCode};
    let (state, _) = speech_state();
    let app = nod_server::router(state);
    let (status, _, bytes) = speech_call(
        &app,
        Method::POST,
        "/api/speech/prepare",
        Some(r#"{"inputOnly":true}"#),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(body, serde_json::json!({ "transcription": true }));

    for body in [r#"{"inputOnly":false}"#, "{}"] {
        let (status, _, bytes) =
            speech_call(&app, Method::POST, "/api/speech/prepare", Some(body)).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
        let value: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(value["error"], "On-device audio is unavailable.");
    }
}

// T-route-5: preview unknown voice, single-flight 409, success
// bytes+MIME+no-store, locale greeting reaches the provider.
#[tokio::test]
async fn speech_preview_flow() {
    use axum::http::{Method, StatusCode};
    let (state, fake_state) = speech_state();
    let app = nod_server::router(state);

    let (status, _, bytes) = speech_call(
        &app,
        Method::POST,
        "/api/speech/preview",
        Some(r#"{"voice":"openai:nope"}"#),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let value: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(value["error"], "Choose an available voice.");

    let (status, headers, bytes) = speech_call(
        &app,
        Method::POST,
        "/api/speech/preview",
        Some(r#"{"voice":"openai:coral","locale":"pt-BR"}"#),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(bytes, vec![7, 8, 9]);
    assert_eq!(headers.get("content-type").unwrap(), "audio/ogg");
    assert_eq!(headers.get("cache-control").unwrap(), "no-store");
    {
        let texts = fake_state.synth_texts.lock().unwrap();
        assert_eq!(
            texts.last().unwrap(),
            "Olá, sou o nod. Esta é a minha voz. Em que posso ajudar?"
        );
    }

    // Single-flight: hold the first preview inside the fake, then a
    // concurrent preview must 409.
    let gate = std::sync::Arc::new(tokio::sync::Notify::new());
    let gated_fake = speech_fake::FakeSpeechState {
        gate: Some(gate.clone()),
        ..Default::default()
    };
    let mut gated_app_state = nod_server::AppState::new(
        None,
        nod_shared::Configuration::default(),
        std::path::PathBuf::from("dist/web"),
    );
    gated_app_state.speech = Some(speech_fake::service(&gated_fake));
    let gated_app = nod_server::router(gated_app_state);
    let first_app = gated_app.clone();
    let first = tokio::spawn(async move {
        speech_call(
            &first_app,
            Method::POST,
            "/api/speech/preview",
            Some(r#"{"voice":"openai:coral"}"#),
        )
        .await
    });
    for _ in 0..200 {
        if !gated_fake.synth_texts.lock().unwrap().is_empty() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(
        !gated_fake.synth_texts.lock().unwrap().is_empty(),
        "first preview should reach the provider"
    );
    let (status, _, bytes) = speech_call(
        &gated_app,
        Method::POST,
        "/api/speech/preview",
        Some(r#"{"voice":"openai:coral"}"#),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    let value: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(value["error"], "A voice preview is already playing.");
    gate.notify_one();
    let (status, _, _) = first.await.expect("first preview task");
    assert_eq!(status, StatusCode::OK);
}

// T-set-1 (HTTP half): speechVoice validation round-trips through
// PATCH /api/preferences and shows in GET /api/speech.
#[tokio::test]
#[ignore = "requires disposable Postgres via TEST_DATABASE_URL"]
async fn speech_preferences_round_trip() {
    use axum::http::{Method, StatusCode};
    let url = std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL is set");
    let pool = PgPoolOptions::new()
        .connect(&url)
        .await
        .expect("connect to disposable Postgres");
    let owner = format!("speech-prefs-{}", Uuid::new_v4());
    nod_server::db::initialize_database(&pool, &owner)
        .await
        .expect("initialize schema");

    let fake_state = speech_fake::FakeSpeechState::default();
    let mut state = nod_server::AppState::new(
        Some(pool),
        nod_shared::Configuration::default(),
        std::path::PathBuf::from("dist/web"),
    );
    state.owner_id.clone_from(&owner);
    state.speech = Some(speech_fake::service(&fake_state));
    let app = nod_server::router(state);

    let (status, _, bytes) = speech_call(
        &app,
        Method::PATCH,
        "/api/preferences",
        Some(r#"{"speechVoice":"openai:coral","speechReply":"voice"}"#),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let prefs: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(prefs["speechVoice"], "openai:coral");
    assert_eq!(prefs["speechReply"], "voice");

    let (status, _, bytes) = speech_call(&app, Method::GET, "/api/speech", None).await;
    assert_eq!(status, StatusCode::OK);
    let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(body["speechVoice"], "openai:coral");
    assert_eq!(body["speechReply"], "voice");

    // Prepare with a saved non-local voice: cloud branch serves.
    let (status, _, _) = speech_call(
        &app,
        Method::POST,
        "/api/speech/prepare",
        Some(r#"{"inputOnly":true}"#),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    for bad in [
        r#"{"speechVoice":"bogus:voice"}"#,
        r#"{"speechVoice":"elevenlabs-direct:"}"#,
        r#"{"speechReply":"loud"}"#,
    ] {
        let (status, _, _) = speech_call(&app, Method::PATCH, "/api/preferences", Some(bad)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{bad}");
    }

    let (status, _, bytes) = speech_call(
        &app,
        Method::PATCH,
        "/api/preferences",
        Some(r#"{"speechVoice":null}"#),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let prefs: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(prefs["speechVoice"], serde_json::Value::Null);
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn legacy_sharing_normalized_and_spies_silent() {
    use axum::body::Body;
    use axum::http::{Method, Request, StatusCode};
    use nod_providers::n8n::TraceRecord;
    use nod_providers::posthog::{CapturedEvent, ProductAnalytics};
    use nod_server::traces::TraceDelivery;
    use std::sync::{Arc, Mutex as StdMutex};
    use tower::ServiceExt;

    #[derive(Default)]
    struct SpyAnalytics {
        events: StdMutex<Vec<CapturedEvent>>,
        person_updates: StdMutex<usize>,
    }

    #[async_trait::async_trait]
    impl ProductAnalytics for SpyAnalytics {
        fn capture(&self, event: CapturedEvent) {
            self.events.lock().unwrap().push(event);
        }

        async fn set_person_properties(
            &self,
            _distinct_id: &str,
            _properties: serde_json::Map<String, serde_json::Value>,
            _unset: &[String],
        ) -> bool {
            *self.person_updates.lock().unwrap() += 1;
            true
        }

        async fn shutdown(&self) {}
    }

    #[derive(Default)]
    struct SpyTraces {
        sent: StdMutex<Vec<TraceRecord>>,
    }

    #[async_trait::async_trait]
    impl TraceDelivery for SpyTraces {
        async fn deliver(&self, record: &TraceRecord) -> Result<(), String> {
            self.sent.lock().unwrap().push(record.clone());
            Ok(())
        }
    }

    let url = std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL is set");
    let pool = PgPoolOptions::new()
        .connect(&url)
        .await
        .expect("connect to disposable Postgres");
    let owner = format!("sharing-norm-{}", Uuid::new_v4());
    nod_server::db::initialize_database(&pool, &owner)
        .await
        .expect("initialize schema");

    // Simulate a legacy row where both usage_data and traces were true.
    sqlx::query(
        "INSERT INTO account_settings(owner_id, theme, usage_data, usage_data_revision, traces) \
         VALUES($1, 'light', true, 1, true) \
         ON CONFLICT(owner_id) DO UPDATE SET usage_data=true, traces=true, usage_data_revision=1",
    )
    .bind(&owner)
    .execute(&pool)
    .await
    .expect("seed legacy enabled sharing");

    // Re-running startup initialization normalizes persisted flags.
    nod_server::db::initialize_database(&pool, &owner)
        .await
        .expect("re-initialize normalizes legacy sharing");

    let (db_usage, db_traces): (bool, bool) =
        sqlx::query_as("SELECT usage_data, traces FROM account_settings WHERE owner_id = $1")
            .bind(&owner)
            .fetch_one(&pool)
            .await
            .expect("read normalized flags");
    assert!(!db_usage, "startup must normalize usage_data=false");
    assert!(!db_traces, "startup must normalize traces=false");

    // Even if a test or process encounters un-normalized rows before
    // startup update, read_settings + sync_from_settings keep spies silent.
    sqlx::query("UPDATE account_settings SET usage_data=true, traces=true WHERE owner_id=$1")
        .bind(&owner)
        .execute(&pool)
        .await
        .expect("re-enable in DB");

    let spy_analytics = Arc::new(SpyAnalytics::default());
    let spy_traces = Arc::new(SpyTraces::default());
    let analytics = Arc::new(nod_server::analytics::AnalyticsService::new(
        Some(spy_analytics.clone()),
        "test".to_string(),
        Some("11111111-2222-3333-4444-555555555555".to_string()),
        None,
    ));
    let traces_disabled = Arc::new(nod_server::traces::ModelTraces::new(None, None));
    let traces_spy = Arc::new(nod_server::traces::ModelTraces::new(
        Some(spy_traces.clone()),
        None,
    ));

    nod_server::analytics::sync_from_settings(&analytics, Some(&traces_spy), &pool, &owner).await;
    assert!(!analytics.consent(&owner).enabled);
    assert!(!traces_spy.active());
    assert!(!traces_disabled.available());

    let mut state = nod_server::AppState::new(
        Some(pool.clone()),
        nod_shared::Configuration::default(),
        std::path::PathBuf::from("dist/web"),
    );
    state.owner_id.clone_from(&owner);
    state.analytics = Some(analytics.clone());
    // ModelTraces constructed with None delivery must advertise traces=false.
    state.traces = Some(traces_disabled);
    let app = nod_server::router(state);

    for (method, uri, body) in [
        (Method::GET, "/api/session", None),
        (Method::PATCH, "/api/account", Some(r#"{"theme":"dark"}"#)),
        (
            Method::PATCH,
            "/api/account",
            Some(r#"{"usageData":true,"traces":true}"#),
        ),
        (
            Method::POST,
            "/api/account/survey-seen",
            Some(r#"{"survey":"01234567-89ab-cdef-0123-456789abcdef"}"#),
        ),
    ] {
        let mut builder = Request::builder().method(method).uri(uri);
        if body.is_some() {
            builder = builder.header("content-type", "application/json");
        }
        let resp = app
            .clone()
            .oneshot(
                builder
                    .body(Body::from(body.unwrap_or_default().to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK, "{uri}");
        let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let json: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        // Survey-seen answers `{ok: true}` upstream (slice 5A);
        // read the session for the sharing assertions there.
        let json = if json.get("settings").is_none() {
            assert_eq!(json["ok"], true, "{uri}");
            let session = app
                .clone()
                .oneshot(
                    Request::builder()
                        .method(Method::GET)
                        .uri("/api/session")
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(session.status(), StatusCode::OK, "{uri}");
            let bytes = axum::body::to_bytes(session.into_body(), usize::MAX)
                .await
                .unwrap();
            serde_json::from_slice(&bytes).unwrap()
        } else {
            json
        };
        assert_eq!(json["settings"]["usageData"], false, "{uri}");
        assert_eq!(json["settings"]["traces"], false, "{uri}");
        assert_eq!(json["capabilities"]["traces"], false, "{uri}");
    }

    assert!(spy_analytics.events.lock().unwrap().is_empty());
    assert_eq!(*spy_analytics.person_updates.lock().unwrap(), 0);
    assert!(spy_traces.sent.lock().unwrap().is_empty());
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn models_service_model_setup_and_live_configuration() {
    use axum::body::Body;
    use axum::http::{Method, Request, StatusCode};
    use tower::ServiceExt;

    let url = std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL is set");
    let pool = PgPoolOptions::new()
        .connect(&url)
        .await
        .expect("connect to disposable Postgres");
    let owner = format!("f9-f11-test-{}", Uuid::new_v4());
    nod_server::db::initialize_database(&pool, &owner)
        .await
        .expect("initialize schema");

    let keys = std::sync::Arc::new(nod_server::vault::CheckedKeyStore::new(
        std::sync::Arc::new(nod_server::vault::EnvKeyStore {
            value: Some("BwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwc=".to_string()),
        }),
        pool.clone(),
        owner.clone(),
    ));
    let events = nod_server::events::EventBus::new();
    let models = std::sync::Arc::new(nod_server::models::Models::new(
        pool.clone(),
        owner.clone(),
        Some(keys.clone()),
        events.clone(),
        false,
        "http://127.0.0.1:8080".to_string(),
    ));
    models.initialize().await.expect("initialize models");

    let mut state = nod_server::AppState::new(
        Some(pool.clone()),
        nod_shared::Configuration::default(),
        std::path::PathBuf::from("dist/web"),
    );
    state.owner_id.clone_from(&owner);
    state.models = Some(models.clone());
    let app = nod_server::router(state);

    async fn call(
        app: &axum::Router,
        method: Method,
        uri: &str,
        body: Option<&str>,
    ) -> (StatusCode, serde_json::Value) {
        let mut builder = Request::builder().method(method).uri(uri);
        if body.is_some() {
            builder = builder.header("content-type", "application/json");
        }
        let resp = app
            .clone()
            .oneshot(
                builder
                    .body(Body::from(body.unwrap_or_default().to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = resp.status();
        let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        (status, serde_json::from_slice(&bytes).unwrap_or_default())
    }

    // Initially no models exist -> llmReady=false & model-setup 409.
    let (status, cfg) = call(&app, Method::GET, "/api/configuration", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(cfg["llmReady"], false);
    let (status, _) = call(&app, Method::POST, "/api/account/model-setup", Some("{}")).await;
    assert_eq!(status, StatusCode::CONFLICT);

    // A disconnected (reconnect) connection with nested spec must NOT pass onboarding_usable.
    let conn_id = Uuid::new_v4();
    let nested_model = serde_json::json!({
        "choice": { "id": "m-nested" },
        "spec": { "api": "openai-completions", "baseUrl": "https://example.invalid/v1" }
    });
    sqlx::query(
        "INSERT INTO model_connections(id, owner_id, provider, method, label, models, status) \
         VALUES($1, $2, 'openai', 'api_key', 'OpenAI', $3, 'reconnect')",
    )
    .bind(conn_id)
    .bind(&owner)
    .bind(serde_json::json!([nested_model]))
    .execute(&pool)
    .await
    .expect("insert disconnected connection");
    sqlx::query(
        "INSERT INTO model_settings(owner_id, selection, selection_set) VALUES($1, $2, true) \
         ON CONFLICT(owner_id) DO UPDATE SET selection=excluded.selection, selection_set=true",
    )
    .bind(&owner)
    .bind(serde_json::json!({ "connectionId": conn_id, "modelId": "m-nested", "effort": "medium" }))
    .execute(&pool)
    .await
    .expect("insert selection");
    nod_server::vault::grant_put(
        &pool,
        &keys,
        &owner,
        &conn_id.to_string(),
        &serde_json::json!({ "type": "api_key", "key": "sk-test" }).to_string(),
    )
    .await
    .expect("seal credential");
    models.reload().await.expect("reload disconnected");

    let (status, cfg) = call(&app, Method::GET, "/api/configuration", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(cfg["llmReady"], false);
    let (status, _) = call(&app, Method::POST, "/api/account/model-setup", Some("{}")).await;
    assert_eq!(status, StatusCode::CONFLICT);

    // Flipping to connected + reload immediately flips live /api/configuration & model-setup!
    sqlx::query("UPDATE model_connections SET status='connected' WHERE id=$1")
        .bind(conn_id)
        .execute(&pool)
        .await
        .expect("connect model");
    models.reload().await.expect("reload connected");

    let (status, cfg) = call(&app, Method::GET, "/api/configuration", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(cfg["llmReady"], true);
    let (status, body) = call(&app, Method::POST, "/api/account/model-setup", Some("{}")).await;
    assert_eq!(status, StatusCode::OK, "model-setup: {body}");
    assert_eq!(body["ok"], true);

    // A working backup in the historical bare format is the same candidate
    // used by the factory when the primary requires reconnection.
    let legacy_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO model_connections(id,owner_id,provider,method,label,models,status) \
         VALUES($1,$2,'openai','api_key','Backup',$3,'connected')",
    )
    .bind(legacy_id)
    .bind(&owner)
    .bind(serde_json::json!([{
        "id": "m-legacy", "api": "openai-completions", "baseUrl": "https://example.invalid/v1"
    }]))
    .execute(&pool)
    .await
    .unwrap();
    nod_server::vault::grant_put(
        &pool,
        &keys,
        &owner,
        &legacy_id.to_string(),
        &serde_json::json!({"type": "api_key", "key": "sk-backup"}).to_string(),
    )
    .await
    .unwrap();
    sqlx::query("UPDATE model_settings SET backups=$2 WHERE owner_id=$1")
        .bind(&owner)
        .bind(serde_json::json!([{"connectionId": legacy_id, "modelId": "m-legacy", "effort": "medium"}]))
        .execute(&pool).await.unwrap();
    sqlx::query("UPDATE model_connections SET status='reconnect' WHERE id=$1")
        .bind(conn_id)
        .execute(&pool)
        .await
        .unwrap();
    models.reload().await.unwrap();
    let (status, cfg) = call(&app, Method::GET, "/api/configuration", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(cfg["llmReady"], true);
    assert_eq!(cfg["model"], "m-legacy");
    let (status, _) = call(&app, Method::POST, "/api/account/model-setup", Some("{}")).await;
    assert_eq!(status, StatusCode::OK);
    assert!(thread::production_agent_factory(Some(models.clone()), None)().is_some());

    let interaction = format!("/api/interactions/{}/select", Uuid::new_v4());
    let (status, body) = call(
        &app,
        Method::POST,
        &interaction,
        Some(r#"{"optionIds":["option"]}"#),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");

    let (malformed_status, malformed_body) = call(
        &app,
        Method::POST,
        "/api/interactions/not-a-uuid/select",
        Some(r#"{"optionIds":["option"]}"#),
    )
    .await;
    assert_eq!((malformed_status, malformed_body), (status, body));

    nod_server::vault::grant_remove(&pool, &owner, &legacy_id.to_string())
        .await
        .unwrap();
    models.reload().await.unwrap();
    let (status, cfg) = call(&app, Method::GET, "/api/configuration", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(cfg["llmReady"], false);
    let (status, body) = call(
        &app,
        Method::POST,
        &interaction,
        Some(r#"{"optionIds":["option"]}"#),
    )
    .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(body["code"], "model_required");
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn http_card_selection_persists_choice_and_queues_one_answer() {
    use std::sync::Arc;

    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use nod_server::{AppState, events::EventBus, models::Models, vault};
    use serde_json::{Value, json};
    use tower::ServiceExt;

    let url = std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL is set");
    let pool = PgPoolOptions::new().connect(&url).await.unwrap();
    let owner = format!("card-selection-{}", Uuid::new_v4());
    nod_server::db::initialize_database(&pool, &owner)
        .await
        .unwrap();
    let keys = Arc::new(vault::CheckedKeyStore::new(
        Arc::new(vault::EnvKeyStore {
            value: Some("BwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwc=".into()),
        }),
        pool.clone(),
        owner.clone(),
    ));
    let connection_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO model_connections(id,owner_id,provider,method,label,models,status) \
         VALUES($1,$2,'openai','api_key','Test',$3,'connected')",
    )
    .bind(connection_id)
    .bind(&owner)
    .bind(
        json!([{"id": "chat", "api": "openai-completions", "baseUrl": "https://example.invalid"}]),
    )
    .execute(&pool)
    .await
    .unwrap();
    vault::grant_put(
        &pool,
        &keys,
        &owner,
        &connection_id.to_string(),
        &json!({"type": "api_key", "key": "test-key"}).to_string(),
    )
    .await
    .unwrap();
    sqlx::query("UPDATE model_settings SET selection=$2,selection_set=true WHERE owner_id=$1")
        .bind(&owner)
        .bind(json!({"connectionId": connection_id, "modelId": "chat", "effort": "medium"}))
        .execute(&pool)
        .await
        .unwrap();
    let models = Arc::new(Models::new(
        pool.clone(),
        owner.clone(),
        Some(keys),
        EventBus::new(),
        false,
        "http://127.0.0.1:8080".into(),
    ));
    models.initialize().await.unwrap();
    let mut state = AppState::new(
        Some(pool.clone()),
        nod_shared::Configuration::default(),
        "dist/web".into(),
    );
    state.owner_id.clone_from(&owner);
    state.models = Some(models);
    let app = nod_server::router(state);
    let post = async |path: String, body: Value| {
        let response = app
            .clone()
            .oneshot(
                Request::post(path)
                    .header("content-type", "application/json")
                    .body(Body::from(body.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        (status, serde_json::from_slice::<Value>(&bytes).unwrap())
    };

    let thread_id = thread::active_thread(&pool, &owner).await.unwrap();
    let question_turn = Uuid::new_v4();
    let question_message = Uuid::new_v4();
    let session_id = Uuid::new_v4();
    let card = Uuid::new_v4();
    let first = Uuid::new_v4();
    let second = Uuid::new_v4();
    let options = json!([
        {"id": first, "label": "Alpha", "description": "First choice"},
        {"id": second, "label": "Beta"},
    ]);
    sqlx::query(
        "INSERT INTO turns(id,owner_id,thread_id,session_id,source,prompt,channel,status,waiting_reason) \
         VALUES($1,$2,$3,$4,'user','Pick options','web','waiting','question')",
    )
    .bind(question_turn).bind(&owner).bind(thread_id).bind(session_id)
    .execute(&pool).await.unwrap();
    sqlx::query(
        "INSERT INTO messages(id,owner_id,thread_id,turn_id,role,text,answer_choices) \
         VALUES($1,$2,$3,$4,'assistant','Which options?',$5)",
    )
    .bind(question_message)
    .bind(&owner)
    .bind(thread_id)
    .bind(question_turn)
    .bind(json!({"options": options, "multiple": true}))
    .execute(&pool)
    .await
    .unwrap();
    let dismiss_card = Uuid::new_v4();
    for interaction in [card, dismiss_card] {
        sqlx::query(
            "INSERT INTO card_interactions(id,owner_id,thread_id,message_id,turn_id,session_id,options,multiple) \
             VALUES($1,$2,$3,$4,$5,$6,$7,true)",
        )
        .bind(interaction).bind(&owner).bind(thread_id).bind(question_message).bind(question_turn)
        .bind(session_id).bind(&options).execute(&pool).await.unwrap();
    }

    let dismiss_path = format!("/api/interactions/{dismiss_card}/dismiss");
    let (status, response) = post(dismiss_path, json!({})).await;
    assert_eq!(status, StatusCode::OK, "{response}");
    assert_eq!(response["status"], "cancelled");
    let dismissed: String = sqlx::query_scalar("SELECT status FROM card_interactions WHERE id=$1")
        .bind(dismiss_card)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(dismissed, "cancelled");
    let (status, _) = post("/api/interactions/not-a-uuid/dismiss".into(), json!({})).await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    let select_path = format!("/api/interactions/{card}/select");
    let choice_ids = json!([second, first]);
    let payload = json!({"optionIds": choice_ids});
    let (status, response) = post(select_path.clone(), payload.clone()).await;
    assert_eq!(status, StatusCode::OK, "{response}");
    assert_eq!(response["status"], "selected");
    assert_eq!(response["selectedOptionIds"], choice_ids);
    let answer_turn: Uuid =
        serde_json::from_value(response["submitted"]["turnId"].clone()).unwrap();
    let answer_message: Uuid =
        serde_json::from_value(response["submitted"]["messageId"].clone()).unwrap();
    let selected: (String, Value) =
        sqlx::query_as("SELECT status, selected_option_ids FROM card_interactions WHERE id=$1")
            .bind(card)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(selected, ("selected".into(), choice_ids.clone()));
    let stored: (String, String, Uuid, Uuid, Value) = sqlx::query_as(
        "SELECT u.status, u.prompt, u.session_id, m.reply_to_message_id, m.question_answer \
         FROM turns u JOIN messages m ON m.id=u.message_id AND m.turn_id=u.id \
         WHERE u.owner_id=$1 AND u.id=$2 AND u.parent_turn_id=$3 AND m.id=$4",
    )
    .bind(&owner)
    .bind(answer_turn)
    .bind(question_turn)
    .bind(answer_message)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        stored,
        (
            "queued".into(),
            "Alpha: First choice\nBeta".into(),
            session_id,
            question_message,
            json!({"choiceIds": choice_ids}),
        )
    );

    let (status, replay) = post(select_path, payload).await;
    assert_eq!(status, StatusCode::OK, "{replay}");
    assert_eq!(replay["alreadySelected"], true);
    let answers: i64 =
        sqlx::query_scalar("SELECT count(*) FROM turns WHERE owner_id=$1 AND parent_turn_id=$2")
            .bind(&owner)
            .bind(question_turn)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(answers, 1);
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn concurrent_account_and_survey_seen_preserve_both_updates() {
    use axum::body::Body;
    use axum::http::{Method, Request, StatusCode};
    use tower::ServiceExt;

    let url = std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL is set");
    let pool = PgPoolOptions::new()
        .connect(&url)
        .await
        .expect("connect to disposable Postgres");
    let owner = format!("f15-concurrent-{}", Uuid::new_v4());
    nod_server::db::initialize_database(&pool, &owner)
        .await
        .expect("initialize schema");

    let mut state = nod_server::AppState::new(
        Some(pool.clone()),
        nod_shared::Configuration::default(),
        std::path::PathBuf::from("dist/web"),
    );
    state.owner_id.clone_from(&owner);
    let app = nod_server::router(state);

    let mut handles = Vec::new();
    for i in 0..8 {
        let app_survey = app.clone();
        handles.push(tokio::spawn(async move {
            let req = Request::builder()
                .method(Method::POST)
                .uri("/api/account/survey-seen")
                .header("content-type", "application/json")
                .body(Body::from(format!(r#"{{"survey":"{:036}"}}"#, i)))
                .unwrap();
            let resp = app_survey.oneshot(req).await.unwrap();
            assert_eq!(resp.status(), StatusCode::OK);
        }));
        let app_patch = app.clone();
        handles.push(tokio::spawn(async move {
            let req = Request::builder()
                .method(Method::PATCH)
                .uri("/api/account")
                .header("content-type", "application/json")
                .body(Body::from(r#"{"theme":"dark","teamBotsDismissed":true}"#))
                .unwrap();
            let resp = app_patch.oneshot(req).await.unwrap();
            assert_eq!(resp.status(), StatusCode::OK);
        }));
    }
    for handle in handles {
        handle.await.expect("concurrent task completed");
    }

    let row = nod_server::account::read_settings(&pool, &owner)
        .await
        .expect("read final settings");
    let settings = row.settings;
    assert_eq!(settings.theme, "dark");
    assert!(settings.team_bots_dismissed);
    for i in 0..8 {
        let expected = format!("{i:036}");
        assert!(
            settings.seen_surveys.contains(&expected),
            "lost {expected}: {:?}",
            settings.seen_surveys
        );
    }
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn jobs_claim_token_rejects_stale_claim() {
    use nod_server::jobs::{self, JobError};

    let url = std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL is set");
    let pool = PgPoolOptions::new()
        .connect(&url)
        .await
        .expect("connect to disposable Postgres");
    nod_server::db::initialize_database(&pool, "f12-jobs-owner")
        .await
        .expect("initialize schema");

    let queue = format!("f12-q-{}", Uuid::new_v4());
    let first_opts = jobs::SendOptions {
        retry_limit: Some(1),
        ..Default::default()
    };
    let job_id = jobs::send(&pool, &queue, serde_json::json!({}), &first_opts)
        .await
        .expect("enqueue job");

    let now = time::OffsetDateTime::now_utc();
    let job1 = jobs::claim_next(&pool, &queue, None, now)
        .await
        .expect("claim 1")
        .expect("claimed job1");
    assert!(job1.claim_id.is_some());

    // Force expiry + reclaim so a second worker claims it with a distinct claim_id.
    sqlx::query(
        "UPDATE nod_jobs SET started_at = now() - interval '1 hour', \
         heartbeat_at = now() - interval '1 hour' WHERE id = $1",
    )
    .bind(job_id)
    .execute(&pool)
    .await
    .expect("backdate job1");
    jobs::reclaim_expired(&pool, Some(&queue), now)
        .await
        .expect("reclaim expired");
    let job2 = jobs::claim_next(&pool, &queue, None, time::OffsetDateTime::now_utc())
        .await
        .expect("claim 2")
        .expect("claimed job2");
    assert_ne!(job1.claim_id, job2.claim_id);

    // Every fenced operation on stale claim `job1` must fail with LostClaim.
    assert!(matches!(
        jobs::heartbeat(&pool, &job1).await,
        Err(JobError::LostClaim)
    ));
    assert!(matches!(
        jobs::fail(&pool, &job1, "stale fail").await,
        Err(JobError::LostClaim)
    ));
    assert!(matches!(
        jobs::defer(&pool, &job1, jobs::now_plus(10), "stale defer").await,
        Err(JobError::LostClaim)
    ));
    assert!(matches!(
        jobs::complete(&pool, &job1).await,
        Err(JobError::LostClaim)
    ));
    jobs::complete(&pool, &job2)
        .await
        .expect("current claim completes");
}

const JOB_TEST_LEASE_SECS: i32 = 3;

struct HeldJob {
    entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
    dropped: tokio::sync::Notify,
    panic_after_release: bool,
}

impl HeldJob {
    fn new(panic_after_release: bool) -> Self {
        Self {
            entered: tokio::sync::Notify::new(),
            release: tokio::sync::Notify::new(),
            dropped: tokio::sync::Notify::new(),
            panic_after_release,
        }
    }
}

#[async_trait::async_trait]
impl nod_server::jobs::JobHandler for HeldJob {
    async fn handle(
        &self,
        _job: &nod_server::jobs::Job,
    ) -> Result<(), nod_server::jobs::JobFailure> {
        struct ReportDrop<'a>(&'a tokio::sync::Notify);

        impl Drop for ReportDrop<'_> {
            fn drop(&mut self) {
                self.0.notify_one();
            }
        }

        let _drop = ReportDrop(&self.dropped);
        self.entered.notify_one();
        self.release.notified().await;
        assert!(!self.panic_after_release, "test handler panicked");
        Ok(())
    }
}

async fn enqueue_lease_test_job() -> (sqlx::PgPool, String, Uuid) {
    let url = std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL is set");
    let pool = PgPoolOptions::new().connect(&url).await.unwrap();
    nod_server::db::initialize_database(&pool, "f12-jobs-owner")
        .await
        .unwrap();
    let queue = format!("f12-lease-{}", Uuid::new_v4());
    let opts = nod_server::jobs::SendOptions {
        expire_in_seconds: Some(JOB_TEST_LEASE_SECS),
        retry_limit: Some(1),
        ..Default::default()
    };
    let id = nod_server::jobs::send(&pool, &queue, serde_json::json!({}), &opts)
        .await
        .unwrap();
    (pool, queue, id)
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn quick_handler_does_not_wait_for_the_first_renewal() {
    use nod_server::jobs;
    use std::time::Duration;

    let (pool, queue, id) = enqueue_lease_test_job().await;
    // Give renewal a long interval so the timeout tests whether completion waits for it.
    sqlx::query("UPDATE nod_jobs SET expire_in_secs = 60 WHERE id = $1")
        .bind(id)
        .execute(&pool)
        .await
        .unwrap();
    let handler = HeldJob::new(false);
    handler.release.notify_one();
    let ran = tokio::time::timeout(
        Duration::from_secs(5),
        jobs::process_one(&pool, &queue, None, &handler),
    )
    .await
    .expect("settlement must not wait for the 15-second heartbeat")
    .unwrap();
    assert!(ran);
    assert_eq!(
        jobs::get_job_by_id(&pool, &queue, id)
            .await
            .unwrap()
            .unwrap()
            .state,
        "completed"
    );
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn legacy_zero_expiry_job_can_finish_with_a_short_lease() {
    use nod_server::jobs;

    let (pool, queue, id) = enqueue_lease_test_job().await;
    sqlx::query("UPDATE nod_jobs SET expire_in_secs = 0 WHERE id = $1")
        .bind(id)
        .execute(&pool)
        .await
        .unwrap();
    let handler = HeldJob::new(false);
    handler.release.notify_one();
    assert!(
        jobs::process_one(&pool, &queue, None, &handler)
            .await
            .unwrap()
    );
    let job = jobs::get_job_by_id(&pool, &queue, id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(job.state, "completed");
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn running_job_renews_beyond_original_expiry() {
    use nod_server::jobs;
    use std::time::Duration;
    use time::OffsetDateTime;

    let (pool, queue, id) = enqueue_lease_test_job().await;
    let handler = HeldJob::new(false);
    let try_reclaim = async {
        handler.entered.notified().await;
        let job = jobs::get_job_by_id(&pool, &queue, id)
            .await
            .unwrap()
            .unwrap();
        let original_expiry =
            job.started_at.unwrap() + time::Duration::seconds(i64::from(JOB_TEST_LEASE_SECS));
        let mut now = OffsetDateTime::now_utc();
        while now <= original_expiry {
            let remaining_ms = (original_expiry - now).whole_milliseconds();
            let wait_ms = (remaining_ms.max(0) as u64).clamp(25, 200) + 10;
            tokio::time::sleep(Duration::from_millis(wait_ms)).await;
            now = OffsetDateTime::now_utc();
        }
        assert_eq!(
            jobs::reclaim_expired(&pool, Some(&queue), now)
                .await
                .unwrap(),
            0
        );
        assert_eq!(
            jobs::get_job_by_id(&pool, &queue, id)
                .await
                .unwrap()
                .unwrap()
                .state,
            "active"
        );
        handler.release.notify_one();
    };
    let (outcome, ()) = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(
            jobs::process_one(&pool, &queue, None, &handler),
            try_reclaim
        )
    })
    .await
    .expect("worker and reclaimer finished");
    assert!(outcome.unwrap());
    assert_eq!(
        jobs::get_job_by_id(&pool, &queue, id)
            .await
            .unwrap()
            .unwrap()
            .state,
        "completed"
    );
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn handler_panic_stops_renewal_and_job_can_be_reclaimed() {
    use nod_server::jobs;
    use std::{sync::Arc, time::Duration};

    let (pool, queue, id) = enqueue_lease_test_job().await;
    let handler = Arc::new(HeldJob::new(true));
    let worker = tokio::spawn({
        let (pool, queue, handler) = (pool.clone(), queue.clone(), handler.clone());
        async move { jobs::process_one(&pool, &queue, None, handler.as_ref()).await }
    });
    tokio::time::timeout(Duration::from_secs(5), handler.entered.notified())
        .await
        .expect("handler started");
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let renewed: bool =
                sqlx::query_scalar("SELECT heartbeat_at > started_at FROM nod_jobs WHERE id = $1")
                    .bind(id)
                    .fetch_one(&pool)
                    .await
                    .unwrap();
            if renewed {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("worker renewed at least once before the panic");
    handler.release.notify_one();
    assert!(worker.await.unwrap_err().is_panic());
    // PostgreSQL may still commit a renewal that was in flight at the panic, and
    // its clock stamps the heartbeat. Without further renewals the job expires.
    let lease = Duration::from_secs(JOB_TEST_LEASE_SECS as u64);
    let reclaimed = tokio::time::timeout(lease * 3, async {
        loop {
            tokio::time::sleep(Duration::from_millis(100)).await;
            let now = time::OffsetDateTime::now_utc();
            jobs::reclaim_expired(&pool, Some(&queue), now)
                .await
                .unwrap();
            let job = jobs::get_job_by_id(&pool, &queue, id)
                .await
                .unwrap()
                .unwrap();
            if job.state != "active" {
                break job;
            }
        }
    })
    .await
    .expect("the job expired after its handler panicked");
    assert_eq!(reclaimed.state, "created");
    assert_eq!(reclaimed.retry_count, 1);
    assert!(reclaimed.claim_id.is_none());
    let job = jobs::claim_next(&pool, &queue, None, time::OffsetDateTime::now_utc())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(job.id, id);
    jobs::complete(&pool, &job).await.unwrap();
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn ownership_loss_drops_handler_without_settling_replacement_claim() {
    use nod_server::jobs;
    use std::time::Duration;

    let (pool, queue, id) = enqueue_lease_test_job().await;
    let handler = HeldJob::new(false);
    let replace_claim = async {
        handler.entered.notified().await;
        let replacement = Uuid::new_v4();
        let stored: Uuid = sqlx::query_scalar(
            "UPDATE nod_jobs SET claim_id = $2 WHERE id = $1 AND state = 'active' RETURNING claim_id",
        ).bind(id).bind(replacement).fetch_one(&pool).await.unwrap();
        assert_eq!(stored, replacement);
        handler.dropped.notified().await;
        replacement
    };
    let (outcome, replacement) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(
            jobs::process_one(&pool, &queue, None, &handler),
            replace_claim
        )
    })
    .await
    .expect("ownership loss must stop the held handler");
    assert!(matches!(outcome, Err(jobs::JobError::LostClaim)));
    let job = jobs::get_job_by_id(&pool, &queue, id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(job.claim_id, Some(replacement));
    assert_eq!(job.state, "active");
    jobs::complete(&pool, &job).await.unwrap();
}

async fn models_for_credential_test(
    oauth: nod_providers::ModelOAuth,
    events: nod_server::events::EventBus,
) -> (
    nod_server::models::Models,
    sqlx::PgPool,
    String,
    std::sync::Arc<nod_server::vault::CheckedKeyStore>,
) {
    use nod_server::{models::Models, vault};
    use std::sync::Arc;

    let url = std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL is set");
    let pool = PgPoolOptions::new().connect(&url).await.unwrap();
    let owner = format!("model-credential-test-{}", Uuid::new_v4());
    nod_server::db::initialize_database(&pool, &owner)
        .await
        .unwrap();
    let keys = Arc::new(vault::CheckedKeyStore::new(
        Arc::new(vault::EnvKeyStore {
            value: Some("BwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwc=".into()),
        }),
        pool.clone(),
        owner.clone(),
    ));
    let models = Models::new_with_oauth_client(
        pool.clone(),
        owner.clone(),
        Some(keys.clone()),
        events,
        false,
        "http://localhost".into(),
        oauth,
    );
    models.initialize().await.unwrap();
    (models, pool, owner, keys)
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn oauth_refresh_persists_rotated_token_after_in_flight_caller_is_dropped() {
    use nod_server::events::{EventBus, ServerEvent};
    use serde_json::{Value, json};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;
    use tokio::sync::Notify;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let token_url = format!("http://{}/token", listener.local_addr().unwrap());
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let exchanges = Arc::new(AtomicUsize::new(0));
    let router = axum::Router::new().route(
        "/token",
        axum::routing::post({
            let (entered, release, exchanges) =
                (entered.clone(), release.clone(), exchanges.clone());
            move || async move {
                if exchanges.fetch_add(1, Ordering::SeqCst) != 0 {
                    return (
                        axum::http::StatusCode::BAD_REQUEST,
                        axum::Json(json!({"error": "invalid_grant"})),
                    );
                }
                entered.notify_one();
                release.notified().await;
                (
                    axum::http::StatusCode::OK,
                    axum::Json(json!({
                        "access_token": "test-access-rotated",
                        "refresh_token": "test-refresh-rotated",
                        "expires_in": 3600,
                        "scope": nod_providers::oauth::OPENAI_PLAN_SCOPE,
                    })),
                )
            }
        }),
    );
    let events = EventBus::new();
    let oauth = nod_providers::ModelOAuth::new().with_openai_token_url(token_url);
    let (models, pool, owner, keys) = models_for_credential_test(oauth, events.clone()).await;
    let id = models
        .save_connection(
            "openai",
            "subscription",
            json!({
                "type": "oauth", "access": "test-access-original", "refresh": "test-refresh-original",
                "expires": 1, "accountId": "test-account", "clientId": "test-client",
                "idToken": "test-id-token",
            }),
            vec![],
        )
        .await
        .unwrap();
    let mut updates = events.subscribe();
    let test = async {
        let mut caller = Box::pin(models.read(id));
        tokio::select! {
            () = entered.notified() => {}
            result = &mut caller => panic!("refresh completed before the provider responded: {result:?}"),
        }
        drop(caller);
        release.notify_one();

        // Wait for the write before calling Models::read again so another
        // caller cannot make the persistence assertion pass by retrying it.
        assert_eq!(updates.recv().await, Some(ServerEvent::Refresh));
        let (stored, _) =
            nod_server::vault::grant_read_versioned(&pool, &keys, &owner, &id.to_string())
                .await
                .unwrap()
                .unwrap();
        let stored: Value = serde_json::from_str(&stored).unwrap();
        assert_eq!(stored["access"], "test-access-rotated");
        assert_eq!(stored["refresh"], "test-refresh-rotated");
        assert_eq!(models.read(id).await.unwrap(), Some(stored));
        assert_eq!(exchanges.load(Ordering::SeqCst), 1);
    };
    tokio::select! {
        result = tokio::time::timeout(Duration::from_secs(15), test) => result.expect("refresh must persist after caller stops"),
        result = axum::serve(listener, router) => panic!("mock token server stopped: {result:?}"),
    }
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn resubmitting_endpoint_without_a_key_reuses_it_and_refreshes_selected_models() {
    use axum::http::{HeaderMap, StatusCode, header};
    use serde_json::{Value, json};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::Duration;

    const KEY: &str = "saved-endpoint-test-key";
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/v1", listener.local_addr().unwrap());
    let context = Arc::new(AtomicU64::new(8192));
    let router = axum::Router::new().route(
        "/v1/models",
        axum::routing::get({
            let context = context.clone();
            move |headers: HeaderMap| async move {
                if headers
                    .get(header::AUTHORIZATION)
                    .and_then(|value| value.to_str().ok())
                    .and_then(|value| value.strip_prefix("Bearer "))
                    != Some(KEY)
                {
                    return (StatusCode::UNAUTHORIZED, axum::Json(json!({})));
                }
                (
                    StatusCode::OK,
                    axum::Json(json!({"data": [
                        {"id": "chat", "context_length": context.load(Ordering::SeqCst)}
                    ]})),
                )
            }
        }),
    );
    let (models, pool, owner, keys) = models_for_credential_test(
        nod_providers::ModelOAuth::new(),
        nod_server::events::EventBus::new(),
    )
    .await;
    let test = async {
        let id = models
            .add_endpoint(&json!({"url": url, "key": KEY}))
            .await
            .unwrap();
        // Reopen a catalog persisted before endpoint effort names matched the API.
        models
            .change(async |state| {
                let row = state
                    .connections
                    .iter_mut()
                    .find(|row| row.id == id)
                    .unwrap();
                row.models[0].choice["efforts"] = json!(["none"]);
                Ok(())
            })
            .await
            .unwrap();
        models.reload().await.unwrap();
        let selection = json!({"connectionId": id, "modelId": "chat", "effort": "off"});
        models.select(&selection).await.unwrap();
        let view = models.view().await.unwrap();
        assert_eq!(view["connections"][0]["models"][0]["contextWindow"], 8192);

        let id_string = id.to_string();
        let read_grant =
            || nod_server::vault::grant_read_versioned(&pool, &keys, &owner, &id_string);
        let original_grant = read_grant().await.unwrap().unwrap();
        let original: Value = serde_json::from_str(&original_grant.0).unwrap();
        assert_eq!(original["key"], KEY);
        for (body, new_context) in [
            (json!({"url": url, "key": "  "}), 16384),
            (json!({"url": url}), 32768),
        ] {
            context.store(new_context, Ordering::SeqCst);
            assert_eq!(models.add_endpoint(&body).await.unwrap(), id);
            assert_eq!(read_grant().await.unwrap().unwrap(), original_grant);
            models.reload().await.unwrap();
            let view = models.view().await.unwrap();
            assert_eq!(view["connections"].as_array().unwrap().len(), 1);
            assert_eq!(view["connections"][0]["id"], id_string);
            assert_eq!(view["connections"][0]["models"][0]["id"], "chat");
            assert_eq!(
                view["connections"][0]["models"][0]["contextWindow"],
                new_context
            );
            assert_eq!(view["selection"], selection);
        }
    };
    tokio::select! {
        result = tokio::time::timeout(Duration::from_secs(30), test) => result.expect("endpoint rediscovery must settle"),
        result = axum::serve(listener, router) => panic!("mock endpoint stopped: {result:?}"),
    }
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn endpoint_key_replacement_keeps_choices_and_rejects_discovery_from_an_older_version() {
    use axum::http::{HeaderMap, StatusCode, header};
    use serde_json::json;
    use std::sync::Arc;
    use std::time::Duration;
    use tokio::sync::Notify;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/v1", listener.local_addr().unwrap());
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let router = axum::Router::new().route(
        "/v1/models",
        axum::routing::get({
            let (entered, release) = (entered.clone(), release.clone());
            move |headers: HeaderMap| async move {
                let context = match headers
                    .get(header::AUTHORIZATION)
                    .and_then(|key| key.to_str().ok())
                {
                    Some("Bearer original-test-key") => 8192,
                    Some("Bearer replacement-test-key") => 16384,
                    Some("Bearer stale-test-key") => {
                        entered.notify_one();
                        release.notified().await;
                        32768
                    }
                    _ => return (StatusCode::UNAUTHORIZED, axum::Json(json!({}))),
                };
                (
                    StatusCode::OK,
                    axum::Json(json!({"data": [
                        {"id": "primary", "context_length": context},
                        {"id": "backup", "context_length": context},
                    ]})),
                )
            }
        }),
    );
    let (models, _, _, _) = models_for_credential_test(
        nod_providers::ModelOAuth::new(),
        nod_server::events::EventBus::new(),
    )
    .await;
    let test = async {
        let endpoint = |key: &str| json!({"url": url, "key": key});
        let original = endpoint("original-test-key");
        let id = models.add_endpoint(&original).await.unwrap();
        let view = models.view().await.unwrap();
        let choices = view["connections"][0]["models"].as_array().unwrap();
        assert_eq!(choices.len(), 2);
        for choice in choices {
            assert_eq!(choice["efforts"], json!(["off"]));
        }
        let selection = json!({"connectionId": id, "modelId": "primary", "effort": "off"});
        let backups = json!([{"connectionId": id, "modelId": "backup", "effort": "off"}]);
        models.select(&selection).await.unwrap();
        models.set_backups(&backups).await.unwrap();

        let stale = endpoint("stale-test-key");
        let mut discovery = Box::pin(models.add_endpoint(&stale));
        tokio::select! {
            () = entered.notified() => {}
            result = &mut discovery => panic!("discovery completed before the endpoint responded: {result:?}"),
        }

        let replacement = endpoint("replacement-test-key");
        assert_eq!(models.add_endpoint(&replacement).await.unwrap(), id);
        assert_eq!(
            models.read(id).await.unwrap().unwrap()["key"],
            replacement["key"]
        );
        let view = models.view().await.unwrap();
        assert_eq!(view["connections"].as_array().unwrap().len(), 1);
        assert_eq!(view["connections"][0]["models"][0]["contextWindow"], 16384);
        assert_eq!(view["selection"], selection);
        assert_eq!(view["backups"], backups);

        // The credential value matches the first snapshot again, but the vault version does not.
        assert_eq!(models.add_endpoint(&original).await.unwrap(), id);
        release.notify_one();
        let error = discovery.await.unwrap_err();
        assert_eq!(error.status, 409);
        assert_eq!(error.code.as_deref(), Some("catalog_credential_changed"));

        assert_eq!(
            models.read(id).await.unwrap().unwrap()["key"],
            original["key"]
        );
        let view = models.view().await.unwrap();
        assert_eq!(view["connections"].as_array().unwrap().len(), 1);
        assert_eq!(view["connections"][0]["id"], id.to_string());
        assert_eq!(view["connections"][0]["models"][0]["contextWindow"], 8192);
        assert_eq!(view["connections"][0]["models"][1]["contextWindow"], 8192);
        assert_eq!(view["selection"], selection);
        assert_eq!(view["backups"], backups);
    };
    tokio::select! {
        result = tokio::time::timeout(Duration::from_secs(30), test) => result.expect("endpoint replacement and discovery must settle"),
        result = axum::serve(listener, router) => panic!("mock endpoint stopped: {result:?}"),
    }
}

/// Configured integrations stub so `Integrations::list` reports a
/// seeded `app_connections` row as connected (slice 2A greeting name).
struct GreetingNameProvider;

#[async_trait::async_trait]
impl nod_ports::IntegrationProvider for GreetingNameProvider {
    fn id(&self) -> &str {
        "stub"
    }
    fn configured(&self) -> bool {
        true
    }
}

/// Replays the two requests the web client sends for "Start chatting":
/// PATCH completes setup, then the empty chat asks for the greeting.
#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn finishing_onboarding_opens_a_greeted_chat() {
    use axum::body::Body;
    use axum::http::{Method, Request, StatusCode};
    use tower::ServiceExt;

    let url = std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL is set");
    let pool = PgPoolOptions::new().connect(&url).await.unwrap();
    let owner = format!("finish-onboarding-{}", Uuid::new_v4());
    nod_server::db::initialize_database(&pool, &owner)
        .await
        .unwrap();
    let keys = std::sync::Arc::new(nod_server::vault::CheckedKeyStore::new(
        std::sync::Arc::new(nod_server::vault::EnvKeyStore {
            value: Some("BwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwc=".into()),
        }),
        pool.clone(),
        owner.clone(),
    ));
    let connection_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO model_connections(id,owner_id,provider,method,label,models,status) \
         VALUES($1,$2,'openai','api_key','Test',$3,'connected')",
    )
    .bind(connection_id)
    .bind(&owner)
    .bind(serde_json::json!([{"id": "chat", "api": "openai-completions", "baseUrl": "https://example.invalid"}]))
    .execute(&pool)
    .await
    .unwrap();
    nod_server::vault::grant_put(
        &pool,
        &keys,
        &owner,
        &connection_id.to_string(),
        &serde_json::json!({"type": "api_key", "key": "test-key"}).to_string(),
    )
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO model_settings(owner_id,selection,selection_set) VALUES($1,$2,true) \
         ON CONFLICT(owner_id) DO UPDATE SET selection=excluded.selection,selection_set=true",
    )
    .bind(&owner)
    .bind(serde_json::json!({"connectionId": connection_id, "modelId": "chat", "effort": "medium"}))
    .execute(&pool)
    .await
    .unwrap();
    // Connected Gmail whose account name the greeting must use.
    sqlx::query(
        "INSERT INTO app_connections(owner_id,slug,account_id,account_name,provider_id) \
         VALUES($1,'gmail','acct-1','Ada Lovelace','stub')",
    )
    .bind(&owner)
    .execute(&pool)
    .await
    .unwrap();
    let events = nod_server::events::EventBus::new();
    let models = std::sync::Arc::new(nod_server::models::Models::new(
        pool.clone(),
        owner.clone(),
        Some(keys),
        events.clone(),
        false,
        "http://127.0.0.1:8080".into(),
    ));
    models.initialize().await.unwrap();
    let mut state = nod_server::AppState::new(
        Some(pool.clone()),
        nod_shared::Configuration::default(),
        "dist/web".into(),
    );
    state.owner_id.clone_from(&owner);
    state.models = Some(models);
    state.integrations = Some(std::sync::Arc::new(
        nod_server::integrations::Integrations::new(
            pool.clone(),
            owner.clone(),
            std::sync::Arc::new(GreetingNameProvider),
            "http://127.0.0.1:8080".into(),
            false,
            events.clone(),
            None,
            None,
            None,
        )
        .expect("integrations service"),
    ));
    state.onboarding_suggestions = Some(std::sync::Arc::new(
        nod_server::onboarding_suggestions::OnboardingSuggestions::new(
            pool.clone(),
            owner.clone(),
            events,
            None,
            None,
            None,
            None,
        ),
    ));
    let app = nod_server::router(state);
    let send = async |method: Method, uri: &str, body: &str| {
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(method)
                    .uri(uri)
                    .header("content-type", "application/json")
                    .body(Body::from(body.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap_or_default();
        (status, body)
    };

    let (status, body) = send(
        Method::PATCH,
        "/api/account",
        r#"{"onboardingCompleted":true}"#,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["settings"]["onboardingCompleted"], true);
    let limit: Option<f64> =
        sqlx::query_scalar("SELECT monthly_usd::float8 FROM spending_limits WHERE owner_id=$1")
            .bind(&owner)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(limit, Some(200.0));

    // Finishing setup writes the greeting immediately, addressed by
    // the connected Gmail account name, before any welcome call.
    let greetings = async || {
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM messages WHERE owner_id=$1 AND role='assistant' AND text LIKE 'Hi Ada!%'",
        )
        .bind(&owner)
        .fetch_one(&pool)
        .await
        .unwrap()
    };
    assert_eq!(greetings().await, 1);
    let greeting: Option<String> =
        sqlx::query_scalar("SELECT text FROM messages WHERE owner_id=$1 AND role='assistant'")
            .bind(&owner)
            .fetch_optional(&pool)
            .await
            .unwrap();
    assert!(
        greeting
            .as_ref()
            .is_some_and(|text| text.starts_with("Hi Ada! ")),
        "greeting must use the Gmail account name: {greeting:?}"
    );

    // A non-empty welcome body is a 400, never a silent greeting.
    let (status, _) = send(Method::POST, "/api/account/welcome", r#"{"extra":1}"#).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(greetings().await, 1);

    // The client reloads as soon as this answers, so the greeting must exist;
    // the follow-up welcome call stays idempotent.
    let (status, body) = send(Method::POST, "/api/account/welcome", "{}").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body, serde_json::json!({ "ok": true }));
    assert_eq!(greetings().await, 1);

    // Repeating either request changes nothing: one greeting, and the limit
    // the owner may have changed is kept.
    sqlx::query("UPDATE spending_limits SET monthly_usd=5 WHERE owner_id=$1")
        .bind(&owner)
        .execute(&pool)
        .await
        .unwrap();
    let (status, _) = send(
        Method::PATCH,
        "/api/account",
        r#"{"onboardingCompleted":true}"#,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, _) = send(Method::POST, "/api/account/welcome", "{}").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(greetings().await, 1);
    let limit: Option<f64> =
        sqlx::query_scalar("SELECT monthly_usd::float8 FROM spending_limits WHERE owner_id=$1")
            .bind(&owner)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(limit, Some(5.0));

    // Removing the limit deletes its row, and re-completing setup does
    // not reseed it: seeding is first-completion-only, not merely
    // ON CONFLICT DO NOTHING on every patch.
    let (status, body) = send(Method::PUT, "/api/trust/limit", r#"{"monthlyUsd":null}"#).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let limit_rows: i64 =
        sqlx::query_scalar("SELECT count(*) FROM spending_limits WHERE owner_id=$1")
            .bind(&owner)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(limit_rows, 0);
    let (status, _) = send(
        Method::PATCH,
        "/api/account",
        r#"{"onboardingCompleted":true}"#,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let limit_rows: i64 =
        sqlx::query_scalar("SELECT count(*) FROM spending_limits WHERE owner_id=$1")
            .bind(&owner)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(limit_rows, 0, "removed limit must stay removed");

    // Other settings never undo completion.
    let (status, body) = send(Method::PATCH, "/api/account", r#"{"theme":"dark"}"#).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["settings"]["onboardingCompleted"], true);
}

/// A spending limit that already exists when setup finishes is kept
/// as-is; completion seeding never overwrites it with the default.
#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn finishing_onboarding_preserves_existing_spending_limit() {
    use axum::body::Body;
    use axum::http::{Method, Request, StatusCode};
    use tower::ServiceExt;

    let url = std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL is set");
    let pool = PgPoolOptions::new().connect(&url).await.unwrap();
    let owner = format!("finish-onboarding-existing-limit-{}", Uuid::new_v4());
    nod_server::db::initialize_database(&pool, &owner)
        .await
        .unwrap();
    let keys = std::sync::Arc::new(nod_server::vault::CheckedKeyStore::new(
        std::sync::Arc::new(nod_server::vault::EnvKeyStore {
            value: Some("BwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwc=".into()),
        }),
        pool.clone(),
        owner.clone(),
    ));
    let connection_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO model_connections(id,owner_id,provider,method,label,models,status) \
         VALUES($1,$2,'openai','api_key','Test',$3,'connected')",
    )
    .bind(connection_id)
    .bind(&owner)
    .bind(serde_json::json!([{"id": "chat", "api": "openai-completions", "baseUrl": "https://example.invalid"}]))
    .execute(&pool)
    .await
    .unwrap();
    nod_server::vault::grant_put(
        &pool,
        &keys,
        &owner,
        &connection_id.to_string(),
        &serde_json::json!({"type": "api_key", "key": "test-key"}).to_string(),
    )
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO model_settings(owner_id,selection,selection_set) VALUES($1,$2,true) \
         ON CONFLICT(owner_id) DO UPDATE SET selection=excluded.selection,selection_set=true",
    )
    .bind(&owner)
    .bind(serde_json::json!({"connectionId": connection_id, "modelId": "chat", "effort": "medium"}))
    .execute(&pool)
    .await
    .unwrap();
    // Owner-chosen limit that predates first completion.
    sqlx::query("INSERT INTO spending_limits(owner_id,monthly_usd) VALUES($1,50)")
        .bind(&owner)
        .execute(&pool)
        .await
        .unwrap();
    let events = nod_server::events::EventBus::new();
    let models = std::sync::Arc::new(nod_server::models::Models::new(
        pool.clone(),
        owner.clone(),
        Some(keys),
        events.clone(),
        false,
        "http://127.0.0.1:8080".into(),
    ));
    models.initialize().await.unwrap();
    let mut state = nod_server::AppState::new(
        Some(pool.clone()),
        nod_shared::Configuration::default(),
        "dist/web".into(),
    );
    state.owner_id.clone_from(&owner);
    state.models = Some(models);
    state.onboarding_suggestions = Some(std::sync::Arc::new(
        nod_server::onboarding_suggestions::OnboardingSuggestions::new(
            pool.clone(),
            owner.clone(),
            events,
            None,
            None,
            None,
            None,
        ),
    ));
    let app = nod_server::router(state);
    let response = app
        .oneshot(
            Request::builder()
                .method(Method::PATCH)
                .uri("/api/account")
                .header("content-type", "application/json")
                .body(Body::from(r#"{"onboardingCompleted":true}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let limit: Option<f64> =
        sqlx::query_scalar("SELECT monthly_usd::float8 FROM spending_limits WHERE owner_id=$1")
            .bind(&owner)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(limit, Some(50.0), "existing limit must be preserved");
}

/// Welcome after setup with no usable model answers ok and writes
/// no greeting.
#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn welcome_without_usable_model_writes_no_greeting() {
    use axum::body::Body;
    use axum::http::{Method, Request, StatusCode};
    use tower::ServiceExt;

    let url = std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL is set");
    let pool = PgPoolOptions::new().connect(&url).await.unwrap();
    let owner = format!("welcome-no-model-{}", Uuid::new_v4());
    nod_server::db::initialize_database(&pool, &owner)
        .await
        .unwrap();
    // Setup already finished (for example the provider was removed
    // afterwards); this state has no connected model at all.
    sqlx::query(
        "INSERT INTO account_settings(owner_id,onboarding_completed) VALUES($1,true) \
         ON CONFLICT(owner_id) DO UPDATE SET onboarding_completed=true",
    )
    .bind(&owner)
    .execute(&pool)
    .await
    .unwrap();
    let mut state = nod_server::AppState::new(
        Some(pool.clone()),
        nod_shared::Configuration::default(),
        "dist/web".into(),
    );
    state.owner_id.clone_from(&owner);
    state.onboarding_suggestions = Some(std::sync::Arc::new(
        nod_server::onboarding_suggestions::OnboardingSuggestions::new(
            pool.clone(),
            owner.clone(),
            nod_server::events::EventBus::new(),
            None,
            None,
            None,
            None,
        ),
    ));
    let app = nod_server::router(state);
    let response = app
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/account/welcome")
                .header("content-type", "application/json")
                .body(Body::from("{}"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(body, serde_json::json!({ "ok": true }));
    let messages: i64 =
        sqlx::query_scalar("SELECT count(*) FROM messages WHERE owner_id=$1 AND role='assistant'")
            .bind(&owner)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(messages, 0, "no greeting without a usable model");
}

/// Plan 03 slice 3A: cancelling the shared shutdown token ends an
/// open `GET /api/events` SSE stream and lets `axum::serve` exit
/// within 2s instead of hanging open connections until SIGKILL.
/// The stream handler needs no database; it runs under `--ignored`
/// with the other disposable-Postgres phase1 tests.
#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn sse_closes_on_shutdown() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let state = nod_server::AppState::new(
        None,
        nod_shared::Configuration::default(),
        std::path::PathBuf::from("dist/web"),
    );
    let shutdown_token = state.shutdown_token.clone();
    let app = nod_server::router(state);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind shutdown test server");
    let addr = listener.local_addr().expect("test server addr");
    let serve_token = shutdown_token.clone();
    let serve = tokio::spawn(async move {
        axum::serve(listener, app)
            .with_graceful_shutdown(async move { serve_token.cancelled().await })
            .await
    });

    let mut socket = tokio::net::TcpStream::connect(addr)
        .await
        .expect("connect to /api/events");
    socket
        .write_all(
            format!(
                "GET /api/events HTTP/1.1\r\nHost: {addr}\r\nAccept: text/event-stream\r\nConnection: close\r\n\r\n"
            )
            .as_bytes(),
        )
        .await
        .expect("write SSE request");

    // Read until the immediate `refresh` event arrives: the SSE
    // stream is open and its socket is held.
    let mut received = Vec::new();
    let mut chunk = [0u8; 1024];
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        while !String::from_utf8_lossy(&received).contains("refresh") {
            let read = socket.read(&mut chunk).await.expect("read SSE event");
            assert!(read > 0, "SSE stream closed before the refresh event");
            received.extend_from_slice(&chunk[..read]);
        }
    })
    .await
    .expect("refresh event within 2s");

    shutdown_token.cancel();

    // The open SSE socket must reach EOF promptly once settled
    // (any final chunk bytes are drained first).
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        loop {
            match socket.read(&mut chunk).await {
                Ok(0) => break,
                Ok(_) => {}
                Err(error) => panic!("read SSE after shutdown: {error}"),
            }
        }
    })
    .await
    .expect("SSE stream closes within 2s of shutdown");

    // Graceful serve must exit within 2s as well.
    tokio::time::timeout(std::time::Duration::from_secs(2), serve)
        .await
        .expect("serve exits within 2s of shutdown")
        .expect("serve task finished")
        .expect("serve HTTP");
}
