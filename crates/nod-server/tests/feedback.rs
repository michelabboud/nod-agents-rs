//! Phase 3e feedback flow test over a disposable Postgres.
//!
//! Ignored by default: needs a throwaway Postgres. Run with:
//! `TEST_DATABASE_URL=postgresql://nod:nod-local@127.0.0.1:54329/nod cargo test -p nod-server --test feedback -- --ignored`
//! Delivery is a stub port — no live models, accounts, or network.
//! The database must be disposable: the test creates the full
//! schema and inserts synthetic rows under a random owner id.

use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use nod_server::feedback::{
    FeedbackDeliveryPort, FeedbackService, SubmissionInput, TechnicalContext,
};
use nod_server::{AppState, router};
use serde_json::{Value, json};
use sqlx::postgres::PgPoolOptions;
use tower::ServiceExt;
use uuid::Uuid;

#[derive(Clone)]
struct Stub {
    mode: Arc<Mutex<String>>,
}

impl Stub {
    fn new(mode: &str) -> Self {
        Self {
            mode: Arc::new(Mutex::new(mode.to_string())),
        }
    }

    fn set(&self, mode: &str) {
        *self.mode.lock().unwrap() = mode.to_string();
    }
}

#[async_trait::async_trait]
impl FeedbackDeliveryPort for Stub {
    fn configured(&self) -> bool {
        true
    }

    fn recipient(&self) -> Option<String> {
        Some("stub@example.com".to_string())
    }

    async fn submit(&self, envelope: &Value) -> Value {
        let mode = self.mode.lock().unwrap().clone();
        let action = envelope.get("action").and_then(Value::as_str).unwrap_or("");
        let status = match mode.as_str() {
            "partial" if action != "repair" => "partial",
            "unknown" => "unknown",
            _ => "submitted",
        };
        let mut receipt = json!({
            "submissionId": envelope.get("submissionId").cloned().unwrap_or(Value::Null),
            "status": status,
        });
        if status == "submitted" {
            receipt["issueUrl"] = json!("https://example.invalid/issues/1");
        }
        receipt
    }

    async fn status(&self, submission_id: &str, _payload_hash: &str) -> Value {
        let mode = self.mode.lock().unwrap().clone();
        let status = if mode == "unknown" {
            "unknown"
        } else {
            "submitted"
        };
        json!({ "submissionId": submission_id, "status": status })
    }
}

fn input(id: Uuid, feedback: &str) -> SubmissionInput {
    SubmissionInput {
        submission_id: id.to_string(),
        category: "bug".to_string(),
        feedback: feedback.to_string(),
        tech: TechnicalContext::new(),
        report_id: None,
        attachments: Vec::new(),
    }
}

async fn request(
    app: &axum::Router,
    method: &str,
    uri: &str,
    body: Option<Value>,
) -> (StatusCode, Value, axum::http::HeaderMap) {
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
    (status, value, headers)
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn feedback_lifecycle_and_routes() {
    let url = std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL is set");
    let pool = PgPoolOptions::new()
        .connect(&url)
        .await
        .expect("connect to disposable Postgres");
    let owner = format!("feedback-test-{}", Uuid::new_v4());
    nod_server::db::initialize_database(&pool, &owner)
        .await
        .expect("initialize full schema");

    let stub = Stub::new("submitted");
    let service = Arc::new(FeedbackService::new(
        pool.clone(),
        owner.clone(),
        Arc::new(stub.clone()),
        TechnicalContext::new(),
    ));
    service.initialize().await.expect("initialize feedback");

    // Submit -> submitted; identical resubmit is idempotent;
    // different content under the same id conflicts (409).
    let first = Uuid::new_v4();
    let receipt = service
        .deliver(input(first, "it broke"), Instant::now(), false)
        .await
        .expect("deliver first");
    assert_eq!(receipt["status"], "submitted");
    assert_eq!(receipt["issueUrl"], "https://example.invalid/issues/1");
    let again = service
        .deliver(input(first, "it broke"), Instant::now(), false)
        .await
        .expect("idempotent resubmit");
    assert_eq!(again["status"], "submitted");
    let conflict = service
        .deliver(input(first, "different text"), Instant::now(), false)
        .await
        .expect_err("conflicting content must fail");
    assert_eq!(conflict.status, 409);

    // Unknown deliveries stay unconfirmed inside the 5-minute
    // window, then confirm through the delivery status check.
    stub.set("unknown");
    let second = Uuid::new_v4();
    let receipt = service
        .deliver(input(second, "maybe sent"), Instant::now(), false)
        .await
        .expect("deliver unknown");
    assert_eq!(receipt["status"], "unknown");
    let pending = service
        .status(&second.to_string())
        .await
        .expect("status inside window");
    assert_eq!(pending["status"], "unknown");
    assert!(
        pending["message"]
            .as_str()
            .unwrap_or_default()
            .contains("being confirmed")
    );
    stub.set("submitted");
    sqlx::query(
        "UPDATE feedback_submissions SET created_at = now() - interval '6 minutes' WHERE owner_id = $1 AND id = $2",
    )
    .bind(&owner)
    .bind(second)
    .execute(&pool)
    .await
    .expect("age the unknown row");
    let confirmed = service
        .status(&second.to_string())
        .await
        .expect("status after window");
    assert_eq!(confirmed["status"], "submitted");

    // Partial submissions retain a repair envelope; retrying
    // sends the repair and settles to submitted.
    stub.set("partial");
    let third = Uuid::new_v4();
    let receipt = service
        .deliver(input(third, "with attachment"), Instant::now(), false)
        .await
        .expect("deliver partial");
    assert_eq!(receipt["status"], "partial");
    assert_eq!(receipt["canRetryAttachments"], true);
    stub.set("submitted");
    let repaired = service
        .retry(&third.to_string())
        .await
        .expect("retry partial");
    assert_eq!(repaired["status"], "submitted");
    let retry_again = service
        .retry(&third.to_string())
        .await
        .expect_err("retry after settle must fail");
    assert_eq!(retry_again.status, 409);

    // Diagnostic reports: build, store, attach to a submission;
    // unknown report ids are rejected (410).
    let report = service
        .create_report(Vec::new(), Vec::new(), false, None)
        .await
        .expect("build report");
    assert!(
        report["content"]
            .as_str()
            .unwrap_or_default()
            .contains("nod-feedback-report-v3")
    );
    assert!(
        report["expiresAt"]
            .as_str()
            .is_some_and(|text| !text.is_empty())
    );
    let mut with_report = input(Uuid::new_v4(), "see report");
    with_report.report_id = Some(report["id"].as_str().unwrap().to_string());
    let receipt = service
        .deliver(with_report, Instant::now(), false)
        .await
        .expect("deliver with report");
    assert_eq!(receipt["status"], "submitted");
    let mut stale = input(Uuid::new_v4(), "stale report");
    stale.report_id = Some(Uuid::new_v4().to_string());
    let gone = service
        .deliver(stale, Instant::now(), false)
        .await
        .expect_err("unknown report id must fail");
    assert_eq!(gone.status, 410);

    // Drafts: composer lookup, send, and idempotent re-send.
    let draft_id = Uuid::new_v4();
    let thread_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO feedback_drafts (id, owner_id, thread_id, summary) VALUES ($1, $2, $3, $4)",
    )
    .bind(draft_id)
    .bind(&owner)
    .bind(thread_id)
    .bind("the button froze")
    .execute(&pool)
    .await
    .expect("insert draft");
    let found = service
        .draft_for(&thread_id.to_string(), None)
        .await
        .expect("draft lookup")
        .expect("draft exists");
    assert_eq!(found["summary"], "the button froze");
    assert!(found["sent"].is_null());
    let sent = service
        .send_draft(&draft_id.to_string(), None, Instant::now())
        .await
        .expect("send draft");
    assert_eq!(sent["status"], "submitted");
    let resent = service
        .send_draft(&draft_id.to_string(), None, Instant::now())
        .await
        .expect("re-send draft returns stored receipt");
    assert_eq!(resent["status"], "submitted");

    // HTTP surface over the same service.
    let mut state = AppState::new(
        Some(pool.clone()),
        nod_shared::Configuration::default(),
        PathBuf::from("dist/web"),
    );
    state.feedback = Some(service.clone());
    let app = router(state);

    let (status, body, headers) = request(&app, "GET", "/api/feedback/context", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["enabled"], true);
    assert_eq!(body["recipient"], "stub@example.com");
    assert_eq!(
        headers
            .get("cache-control")
            .and_then(|value| value.to_str().ok()),
        Some("no-store")
    );

    let http_id = Uuid::new_v4();
    let (status, body, _) = request(
        &app,
        "POST",
        "/api/feedback",
        Some(json!({
            "submissionId": http_id.to_string(),
            "category": "bug",
            "feedback": "over http",
            "appVersion": null,
            "appRelease": null,
            "platform": null,
            "development": false,
            "source": "local-web",
            "appModified": null,
            "reportId": null,
            "attachments": [],
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert_eq!(body["status"], "submitted");

    let (status, body, _) = request(
        &app,
        "POST",
        "/api/feedback/report",
        Some(json!({"errorsAvailable": true})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert!(body["id"].as_str().is_some());
    assert!(
        body["content"]
            .as_str()
            .unwrap_or_default()
            .contains("nod-feedback-report-v3")
    );

    let (status, body, _) = request(&app, "GET", &format!("/api/feedback/{http_id}"), None).await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert_eq!(body["status"], "submitted");

    let (status, body, _) = request(&app, "GET", "/api/feedback/drafts/not-a-uuid", None).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "body: {body}");

    let (status, body, _) = request(
        &app,
        "POST",
        &format!("/api/feedback/{http_id}/retry"),
        Some(json!({})),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "body: {body}");
}
