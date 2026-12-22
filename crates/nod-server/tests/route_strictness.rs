//! Route-strictness replay suite (Plan 05 slice 5A, BACKLOG.md:13).
//!
//! Replays real web-client payload shapes for the routes whose
//! request validation was tightened to upstream `.strict()` schemas
//! and verifies `400 Bad Request` on unknown/malformed fields for
//! every tightened mutating route. Ignored by default: needs a
//! throwaway Postgres, like `phase1.rs`. Run with:
//! `TEST_DATABASE_URL=postgresql://nod:nod-local@127.0.0.1:54329/nod cargo test -p nod-server --test route_strictness -- --ignored`

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use sqlx::postgres::PgPoolOptions;
use tower::ServiceExt;
use uuid::Uuid;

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

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn route_strictness_suite() {
    let url = std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL is set");
    let pool = PgPoolOptions::new()
        .connect(&url)
        .await
        .expect("connect to disposable Postgres");
    let owner = format!("strictness-test-{}", Uuid::new_v4());
    nod_server::db::initialize_database(&pool, &owner)
        .await
        .expect("initialize schema");

    let configuration = nod_shared::Configuration {
        conversation_reset_enabled: true,
        ..Default::default()
    };
    let mut state = nod_server::AppState::new(
        Some(pool.clone()),
        configuration,
        std::path::PathBuf::from("dist/web"),
    );
    state.owner_id.clone_from(&owner);
    let app = nod_server::router(state);

    // --- POST /api/messages: web payload replay -------------------
    let seed_client = Uuid::new_v4();
    let (status, seed) = call(
        &app,
        Method::POST,
        "/api/messages",
        Some(&format!(
            r#"{{"text":"seed","clientMessageId":"{seed_client}"}}"#
        )),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "seed submit: {seed}");
    let thread_id = seed["threadId"]
        .as_str()
        .expect("seed threadId")
        .to_string();
    let seed_message_id = seed["messageId"]
        .as_str()
        .expect("seed messageId")
        .to_string();

    let web_client = Uuid::new_v4();
    let (status, body) = call(
        &app,
        Method::POST,
        "/api/messages",
        Some(&format!(
            r#"{{"threadId":"{thread_id}","chatClearedAt":null,"clientMessageId":"{web_client}","text":"hello","displayText":"hello","attachmentIds":[],"seenMessageId":"{seed_message_id}","verificationRequestId":"{}"}}"#,
            Uuid::new_v4()
        )),
    )
    .await;
    // A presented verificationRequestId with no matching waiting
    // request takes upstream's no-match branch (409 from
    // verification.accept), never an ordinary submit.
    assert_eq!(
        status,
        StatusCode::CONFLICT,
        "verificationRequestId no-match conflicts: {body}"
    );

    for (label, payload, want) in [
        (
            "unknown field",
            r#"{"text":"x","bogus":1}"#.to_string(),
            StatusCode::BAD_REQUEST,
        ),
        (
            "legacy sourceId not in upstream schema",
            r#"{"text":"x","sourceId":"abc"}"#.to_string(),
            StatusCode::BAD_REQUEST,
        ),
        (
            "non-uuid attachmentId",
            r#"{"text":"x","attachmentIds":["not-a-uuid"]}"#.to_string(),
            StatusCode::BAD_REQUEST,
        ),
        (
            "unresolvable attachmentId parses then conflicts",
            format!(r#"{{"text":"x","attachmentIds":["{}"]}}"#, Uuid::new_v4()),
            StatusCode::CONFLICT,
        ),
        (
            "legacy attachments alias still parses then conflicts",
            format!(
                r#"{{"text":"x","attachments":[{{"id":"{}"}}]}}"#,
                Uuid::new_v4()
            ),
            StatusCode::CONFLICT,
        ),
        (
            "pinned wrong thread conflicts",
            format!(r#"{{"text":"x","threadId":"{}"}}"#, Uuid::new_v4()),
            StatusCode::CONFLICT,
        ),
        (
            "chatClearedAt instant mismatch conflicts",
            format!(
                r#"{{"text":"x","threadId":"{thread_id}","chatClearedAt":"2026-01-01T00:00:00Z"}}"#
            ),
            StatusCode::CONFLICT,
        ),
        (
            "chatClearedAt malformed is a 400",
            r#"{"text":"x","chatClearedAt":"not-a-date"}"#.to_string(),
            StatusCode::BAD_REQUEST,
        ),
        (
            "cardChoice false is a 400",
            r#"{"text":"x","cardChoice":false}"#.to_string(),
            StatusCode::BAD_REQUEST,
        ),
        (
            "approvalAnswer unknown nested key is a 400",
            format!(
                r#"{{"text":"x","replyToMessageId":"{seed_message_id}","approvalAnswer":{{"approvalId":"{}","approved":true,"extra":1}}}}"#,
                Uuid::new_v4()
            ),
            StatusCode::BAD_REQUEST,
        ),
        (
            "approvalAnswer with verificationRequestId is a 400",
            format!(
                r#"{{"text":"x","replyToMessageId":"{seed_message_id}","approvalAnswer":{{"approvalId":"{}","approved":true}},"verificationRequestId":"{}"}}"#,
                Uuid::new_v4(),
                Uuid::new_v4()
            ),
            StatusCode::BAD_REQUEST,
        ),
        (
            "attachment-only empty text passes refinement then conflicts",
            format!(r#"{{"text":"","attachmentIds":["{}"]}}"#, Uuid::new_v4()),
            StatusCode::CONFLICT,
        ),
        (
            "empty text without attachments is a 400",
            r#"{"text":"   "}"#.to_string(),
            StatusCode::BAD_REQUEST,
        ),
    ] {
        let (status, body) = call(&app, Method::POST, "/api/messages", Some(&payload)).await;
        assert_eq!(status, want, "{label}: {body}");
    }
    let long_quote = format!(r#"{{"text":"x","replyQuote":"{}"}}"#, "q".repeat(4001));
    let (status, _) = call(&app, Method::POST, "/api/messages", Some(&long_quote)).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "replyQuote over 4000");
    // Upstream text/displayText length bounds (UTF-16 units).
    let long_text = format!(r#"{{"text":"{}"}}"#, "x".repeat(100_001));
    let (status, _) = call(&app, Method::POST, "/api/messages", Some(&long_text)).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "text over 100000");
    let long_display = format!(
        r#"{{"text":"x","displayText":"{}"}}"#,
        "x".repeat(1_000_001)
    );
    let (status, _) = call(&app, Method::POST, "/api/messages", Some(&long_display)).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "displayText over 1000000");
    // cardChoice requires a reply target and excludes the other
    // answer kinds (upstream refinement).
    let (status, _) = call(
        &app,
        Method::POST,
        "/api/messages",
        Some(&format!(
            r#"{{"text":"pick","cardChoice":true,"clientMessageId":"{}"}}"#,
            Uuid::new_v4()
        )),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::BAD_REQUEST,
        "cardChoice without replyToMessageId is a 400"
    );
    let (status, _) = call(
        &app,
        Method::POST,
        "/api/messages",
        Some(&format!(
            r#"{{"text":"pick","cardChoice":true,"replyToMessageId":"{seed_message_id}","clientMessageId":"{}"}}"#,
            Uuid::new_v4()
        )),
    )
    .await;
    assert_ne!(
        status,
        StatusCode::BAD_REQUEST,
        "cardChoice with replyToMessageId passes refinements"
    );

    // --- access / reaction / reset / restart-context / select -----
    let (status, _) = call(
        &app,
        Method::POST,
        "/api/access",
        Some(r#"{"key":"x","bogus":1}"#),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "access unknown field");
    let (status, _) = call(&app, Method::POST, "/api/access", Some(r#"{}"#)).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "access missing key");
    let (status, _) = call(&app, Method::POST, "/api/access", Some(r#"{"key":"x"}"#)).await;
    assert_eq!(
        status,
        StatusCode::UNAUTHORIZED,
        "valid access shape reaches the handler"
    );

    let random_id = Uuid::new_v4();
    for (label, payload) in [
        ("reaction missing key", "{}".to_string()),
        ("reaction numeric", r#"{"reaction":123}"#.to_string()),
        (
            "reaction unknown field",
            r#"{"reaction":null,"bogus":1}"#.to_string(),
        ),
    ] {
        let (status, _) = call(
            &app,
            Method::POST,
            &format!("/api/messages/{random_id}/reaction"),
            Some(&payload),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{label}");
    }
    let (status, _) = call(
        &app,
        Method::POST,
        &format!("/api/messages/{random_id}/reaction"),
        Some(r#"{"reaction":null}"#),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::NOT_FOUND,
        "reaction null passes validation, message missing"
    );

    let (status, _) = call(
        &app,
        Method::POST,
        "/api/conversation/reset",
        Some(&format!(r#"{{"threadId":"{}","bogus":1}}"#, Uuid::new_v4())),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "reset unknown field");

    let (status, _) = call(
        &app,
        Method::POST,
        "/api/conversation/restart-context",
        Some(&format!(
            r#"{{"threadId":"{}","turnId":"{}","bogus":1}}"#,
            Uuid::new_v4(),
            Uuid::new_v4()
        )),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::BAD_REQUEST,
        "restart-context unknown field"
    );
    let (status, _) = call(
        &app,
        Method::POST,
        "/api/conversation/restart-context",
        Some(&format!(r#"{{"threadId":"{}"}}"#, Uuid::new_v4())),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::BAD_REQUEST,
        "restart-context missing turnId"
    );

    for (label, payload) in [
        (
            "select unknown field",
            format!(r#"{{"optionIds":["{}"],"bogus":1}}"#, Uuid::new_v4()),
        ),
        (
            "select non-string option",
            r#"{"optionIds":[123]}"#.to_string(),
        ),
        ("select empty options", r#"{"optionIds":[]}"#.to_string()),
        ("select missing options", "{}".to_string()),
    ] {
        let (status, _) = call(
            &app,
            Method::POST,
            &format!("/api/interactions/{random_id}/select"),
            Some(&payload),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{label}");
    }

    // --- onboarding profile ---------------------------------------
    let (status, body) = call(
        &app,
        Method::POST,
        "/api/onboarding/profile",
        Some(
            r#"{"scope":"work","roles":["owner"],"roleText":"studio","whoFor":"me","companySize":"solo","jobs":["email"],"jobsText":"inbox"}"#,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "valid profile: {body}");
    assert_eq!(body["ok"], true);
    assert_eq!(body["shared"], false);
    let (status, _) = call(
        &app,
        Method::POST,
        "/api/onboarding/profile",
        Some(r#"{"roles":[],"jobs":[]}"#),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "minimal profile");
    for (label, payload) in [
        (
            "profile old timeZone shape rejected",
            r#"{"roles":[],"jobs":[],"timeZone":"UTC"}"#,
        ),
        ("profile bogus role", r#"{"roles":["bogus"],"jobs":[]}"#),
        (
            "profile duplicate role",
            r#"{"roles":["owner","owner"],"jobs":[]}"#,
        ),
        (
            "profile student outside personal",
            r#"{"scope":"work","roles":["student"],"jobs":[]}"#,
        ),
        ("profile missing roles and jobs", "{}"),
    ] {
        let (status, _) = call(&app, Method::POST, "/api/onboarding/profile", Some(payload)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{label}");
    }

    // --- phone offer ----------------------------------------------
    let (status, body) = call(
        &app,
        Method::POST,
        "/api/phone-offer",
        Some(r#"{"choice":"telegram"}"#),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "phone-offer telegram: {body}");
    assert_eq!(body["ok"], true);
    let (dismissed, turn): (bool, Option<Uuid>) = sqlx::query_as(
        "SELECT phone_offer_dismissed, phone_offer_turn FROM preferences WHERE owner_id = $1",
    )
    .bind(&owner)
    .fetch_one(&pool)
    .await
    .expect("read phone offer state");
    assert!(!dismissed, "telegram choice does not dismiss");
    assert!(turn.is_none(), "telegram choice clears the offer turn");
    let (status, _) = call(
        &app,
        Method::POST,
        "/api/phone-offer",
        Some(r#"{"choice":"not_now"}"#),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "phone-offer not_now");
    let (dismissed,): (bool,) =
        sqlx::query_as("SELECT phone_offer_dismissed FROM preferences WHERE owner_id = $1")
            .bind(&owner)
            .fetch_one(&pool)
            .await
            .expect("read phone offer dismissal");
    assert!(dismissed, "not_now dismisses the offer");
    for payload in [
        r#"{"choice":"bogus"}"#,
        r#"{"dismissed":true}"#,
        r#"{"choice":"telegram","x":1}"#,
        "{}",
    ] {
        let (status, _) = call(&app, Method::POST, "/api/phone-offer", Some(payload)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "phone-offer {payload}");
    }

    // --- survey-seen ----------------------------------------------
    let survey_id = Uuid::new_v4().to_string();
    let (status, body) = call(
        &app,
        Method::POST,
        "/api/account/survey-seen",
        Some(&format!(r#"{{"survey":"{survey_id}"}}"#)),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "valid survey id: {body}");
    assert_eq!(body["ok"], true);
    for payload in [
        r#"{"survey":"onboarding-v1"}"#.to_string(),
        format!(r#"{{"survey":"{survey_id}","x":1}}"#),
        "{}".to_string(),
        r#"{"survey":123}"#.to_string(),
    ] {
        let (status, _) = call(
            &app,
            Method::POST,
            "/api/account/survey-seen",
            Some(&payload),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "survey-seen {payload}");
    }

    // --- preferences ----------------------------------------------
    for (label, payload, want) in [
        (
            "unknown preference field",
            r#"{"unknownField":1}"#.to_string(),
            StatusCode::BAD_REQUEST,
        ),
        (
            "computerUse not in upstream schema",
            r#"{"computerUse":true}"#.to_string(),
            StatusCode::BAD_REQUEST,
        ),
        (
            "null notificationRule",
            r#"{"notificationRule":null}"#.to_string(),
            StatusCode::BAD_REQUEST,
        ),
        (
            "null speechReply",
            r#"{"speechReply":null}"#.to_string(),
            StatusCode::BAD_REQUEST,
        ),
        (
            "null hourCycle",
            r#"{"hourCycle":null}"#.to_string(),
            StatusCode::BAD_REQUEST,
        ),
        (
            "null timeZone clears",
            r#"{"timeZone":null}"#.to_string(),
            StatusCode::OK,
        ),
        (
            "null speechVoice clears",
            r#"{"speechVoice":null}"#.to_string(),
            StatusCode::OK,
        ),
        (
            "notificationRule 4001 chars",
            format!(r#"{{"notificationRule":"{}"}}"#, "x".repeat(4001)),
            StatusCode::BAD_REQUEST,
        ),
        (
            "notificationRule 4000 chars",
            format!(r#"{{"notificationRule":"{}"}}"#, "x".repeat(4000)),
            StatusCode::OK,
        ),
        (
            "rules 4001 chars",
            format!(r#"{{"rules":"{}"}}"#, "x".repeat(4001)),
            StatusCode::BAD_REQUEST,
        ),
    ] {
        let (status, body) = call(&app, Method::PATCH, "/api/preferences", Some(&payload)).await;
        assert_eq!(status, want, "{label}: {body}");
    }

    // --- updates-email --------------------------------------------
    for (label, payload) in [
        (
            "updates-email unknown top key",
            r#"{"email":"a@b.co","consent":true,"bogus":1}"#.to_string(),
        ),
        (
            "updates-email missing consent",
            r#"{"email":"a@b.co"}"#.to_string(),
        ),
        (
            "updates-email non-object profile",
            r#"{"email":"a@b.co","consent":true,"profile":"x"}"#.to_string(),
        ),
        (
            "updates-email profile unknown key",
            r#"{"email":"a@b.co","consent":true,"profile":{"bogus":1}}"#.to_string(),
        ),
    ] {
        let (status, _) = call(
            &app,
            Method::POST,
            "/api/onboarding/updates-email",
            Some(&payload),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{label}");
    }
    // Valid shapes pass validation and reach the not-configured
    // provider branch (404) in this harness.
    for payload in [
        r#"{"email":"a@b.co","consent":true}"#.to_string(),
        r#"{"email":"a@b.co","consent":true,"profile":{"onboarding_profile_completed":true,"onboarding_scope":"work","onboarding_roles":["owner"],"onboarding_who_for":"me","onboarding_company_size":"solo","onboarding_jobs":["email"]}}"#.to_string(),
    ] {
        let (status, _) = call(
            &app,
            Method::POST,
            "/api/onboarding/updates-email",
            Some(&payload),
        )
        .await;
        assert_eq!(
            status,
            StatusCode::NOT_FOUND,
            "updates-email valid shape reaches provider branch: {payload}"
        );
    }

    // --- channel settings empty-body routes -----------------------
    for (method, uri) in [
        (Method::POST, "/api/channel-settings/telegram/reconnect"),
        (Method::POST, "/api/channel-settings/telegram/pairing"),
        (Method::POST, "/api/channel-settings/whatsapp/phone"),
        (Method::DELETE, "/api/channel-settings/telegram"),
    ] {
        let (status, _) = call(&app, method.clone(), uri, Some(r#"{"x":1}"#)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "channel {uri} fields body");
        let (status, _) = call(&app, method, uri, Some("{}")).await;
        assert_ne!(
            status,
            StatusCode::BAD_REQUEST,
            "channel {uri} empty-object body passes the guard"
        );
    }

    // --- artifacts upload field name ------------------------------
    let multipart = "--BOUNDARY\r\n\
        Content-Disposition: form-data; name=\"document\"; filename=\"a.txt\"\r\n\
        Content-Type: text/plain\r\n\r\nhi\r\n\
        --BOUNDARY--\r\n";
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/artifacts/upload")
                .header("content-type", "multipart/form-data; boundary=BOUNDARY")
                .body(Body::from(multipart))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        response.status(),
        StatusCode::BAD_REQUEST,
        "multipart field other than file is rejected"
    );

    // --- bodyless mutating routes ---------------------------------
    // A body with fields is a 400 from the shared guard before any
    // handler logic; `{}` and empty bodies pass the guard (handler
    // statuses then vary, so only "not 400 from the guard" is
    // asserted, except where the handler answer is pinned).
    let bodyless: &[(Method, String, Option<StatusCode>)] = &[
        (
            Method::POST,
            format!("/api/messages/{random_id}/dismiss"),
            Some(StatusCode::NOT_FOUND),
        ),
        (
            Method::POST,
            format!("/api/interactions/{random_id}/dismiss"),
            Some(StatusCode::NOT_FOUND),
        ),
        (
            Method::POST,
            "/api/thread/stop".to_string(),
            Some(StatusCode::OK),
        ),
        (
            Method::POST,
            "/api/sleep-notice/seen".to_string(),
            Some(StatusCode::OK),
        ),
        (
            Method::POST,
            "/api/sleep-notice".to_string(),
            Some(StatusCode::OK),
        ),
        (Method::DELETE, format!("/api/artifacts/{random_id}"), None),
        (Method::DELETE, format!("/api/vault/{random_id}"), None),
        (Method::POST, format!("/api/tasks/{random_id}/stop"), None),
        (
            Method::POST,
            format!("/api/schedules/{random_id}/runs/{random_id}/stop"),
            None,
        ),
        (Method::DELETE, format!("/api/schedules/{random_id}"), None),
        (
            Method::DELETE,
            format!("/api/models/connections/{random_id}"),
            None,
        ),
        (
            Method::POST,
            format!("/api/models/connections/{random_id}/refresh"),
            None,
        ),
        (
            Method::POST,
            format!("/api/apps/gmail/accounts/{random_id}/disconnect"),
            None,
        ),
        (
            Method::DELETE,
            "/api/memory/notes/about/onboarding".to_string(),
            None,
        ),
        (
            Method::POST,
            "/api/memory/notes/about/onboarding/archive".to_string(),
            None,
        ),
        (
            Method::DELETE,
            "/api/memory/skills/some-skill".to_string(),
            None,
        ),
    ];
    for (method, uri, pinned) in bodyless {
        let (status, _) = call(&app, method.clone(), uri, Some(r#"{"x":1}"#)).await;
        assert_eq!(
            status,
            StatusCode::BAD_REQUEST,
            "bodyless {method} {uri} rejects fields"
        );
        for empty_body in [Some("{}"), None] {
            let (status, _) = call(&app, method.clone(), uri, empty_body).await;
            match pinned {
                Some(want) => assert_eq!(status, *want, "bodyless {method} {uri} handler answer"),
                None => assert_ne!(
                    status,
                    StatusCode::BAD_REQUEST,
                    "bodyless {method} {uri} passes the guard"
                ),
            }
        }
    }
    // Computer-use routes answer the no-desktop 503 before any
    // body validation (upstream checks `!desktop` ahead of the
    // strict parse), so even a fielded body gets 503 here, never
    // the bodyless guard's 400.
    for (method, uri) in [
        (Method::PATCH, "/api/computer-use"),
        (Method::POST, "/api/computer-use/permission"),
        (Method::DELETE, "/api/computer-use/keep-out"),
    ] {
        for body in [
            Some(r#"{"x":1}"#),
            Some(r#"{"enabled":true}"#),
            Some("{}"),
            None,
        ] {
            let (status, _) = call(&app, method.clone(), uri, body).await;
            assert_eq!(
                status,
                StatusCode::SERVICE_UNAVAILABLE,
                "computer-use {method} {uri} answers 503 before validation"
            );
        }
    }

    // OAuth cancel answers its own shape 400s for malformed
    // attempts, so only the guard rejection is pinned here.
    let (status, _) = call(
        &app,
        Method::DELETE,
        "/api/models/oauth/some-attempt",
        Some(r#"{"x":1}"#),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::BAD_REQUEST,
        "oauth cancel rejects fields body"
    );
}

/// Verification accept on `POST /api/messages` (slice verif-submit):
/// a code matched to exactly one waiting payment answers 200 with
/// the masked receipt, stores only masked text plus a fingerprint,
/// and enters the code exactly once. Presented-but-unmatched ids
/// still 409; ordinary text with a presented id 409s and never
/// submits as chat.
#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn verification_accept_match_suite() {
    use nod_server::payments::{
        CardFill, FillFailure, PaymentBrowser, PaymentPresenter, PaymentResume, Payments, TurnRef,
    };
    use serde_json::json;
    use std::sync::{Arc, Mutex};

    let url = std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL is set");
    let pool = PgPoolOptions::new()
        .connect(&url)
        .await
        .expect("connect to disposable Postgres");
    let owner = format!("verif-submit-test-{}", Uuid::new_v4());
    nod_server::db::initialize_database(&pool, &owner)
        .await
        .expect("initialize schema");

    struct FakeBrowser {
        fills: Arc<Mutex<Vec<(String, String)>>>,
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
            self.fills
                .lock()
                .unwrap()
                .push((fill.card_number.clone(), fill.security_code.clone()));
            Ok(())
        }
    }

    struct FakePresenter;
    #[async_trait::async_trait]
    impl PaymentPresenter for FakePresenter {
        async fn present(
            &self,
            _thread_id: Uuid,
            _turn_id: Uuid,
            _details: &serde_json::Value,
        ) -> Result<(String, String), String> {
            Ok((
                "Pay this amount with your saved card?".to_string(),
                "Pay now".to_string(),
            ))
        }
    }

    struct FakeResume;
    #[async_trait::async_trait]
    impl PaymentResume for FakeResume {
        async fn resume(
            &self,
            _conn: &mut sqlx::PgConnection,
            _thread_id: Uuid,
            _turn_id: Uuid,
            _prompt: &str,
        ) -> Result<(), String> {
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
    let payments = Arc::new(Payments::new(
        pool.clone(),
        owner.clone(),
        Some(keys.clone()),
        Arc::new(FakeBrowser {
            fills: fills.clone(),
        }),
        Arc::new(FakePresenter),
        Arc::new(FakeResume),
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

    // Save a card so submit_code can enter the code.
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

    async fn waiting_payment(
        pool: &sqlx::PgPool,
        owner: &str,
        payments: &Payments,
    ) -> (Uuid, Uuid, Uuid) {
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
            "INSERT INTO turns(id,owner_id,thread_id,session_id,source,source_id,message_id,prompt,channel,status,started_at) \
             VALUES($1,$2,$3,$3,'user','user:'||$1::text,$4,'Pay the shop','web','running',now())",
        )
        .bind(turn_id)
        .bind(owner)
        .bind(thread_id)
        .bind(message_id)
        .execute(pool)
        .await
        .expect("turn");
        let outcome = payments
            .request(
                &TurnRef {
                    thread_id,
                    turn_id,
                    browser_id: None,
                },
                &json!({
                    "amount": "43.20", "currency": "EUR",
                    "fields": { "number": "#cc-number", "expiryMonth": "#exp-m", "expiryYear": "#exp-y", "securityCode": "#cvv" }
                }),
            )
            .await
            .expect("payment request");
        let payment_id: Uuid = outcome
            .url
            .trim_start_matches("/payments/")
            .parse()
            .unwrap();
        sqlx::query("UPDATE turns SET status='waiting', waiting_reason='credentials' WHERE id=$1")
            .bind(turn_id)
            .execute(pool)
            .await
            .expect("waiting turn");
        (thread_id, turn_id, payment_id)
    }

    // Explicit-id match: masked receipt, exactly one entry, no
    // plaintext code in the stored message or submission row.
    let (thread_id, turn_id, payment_id) = waiting_payment(&pool, &owner, &payments).await;
    let client_id = Uuid::new_v4();
    let payload = format!(
        r#"{{"text":"1234","clientMessageId":"{client_id}","threadId":"{thread_id}","verificationRequestId":"{payment_id}"}}"#
    );
    let (status, body) = call(&app, Method::POST, "/api/messages", Some(&payload)).await;
    assert_eq!(status, StatusCode::OK, "accept match: {body}");
    assert_eq!(body["verificationStatus"], json!("submitted"), "{body}");
    assert_eq!(
        body["messageText"],
        json!("Security code sent securely."),
        "{body}"
    );
    assert_eq!(body["turnId"], json!(turn_id.to_string()), "{body}");
    assert_eq!(fills.lock().unwrap().len(), 1, "exactly one fill");
    assert_eq!(fills.lock().unwrap()[0].1, "1234");
    let (stored_text,): (String,) = sqlx::query_as("SELECT text FROM messages WHERE id = $1")
        .bind(client_id)
        .fetch_one(&pool)
        .await
        .expect("masked message row");
    assert_eq!(stored_text, "Security code sent securely.");
    assert!(!stored_text.contains("1234"), "code must not be stored");
    let (sub_status, fingerprint): (String, String) = sqlx::query_as(
        "SELECT status, code_fingerprint FROM chat_verification_submissions WHERE message_id = $1",
    )
    .bind(client_id)
    .fetch_one(&pool)
    .await
    .expect("submission row");
    assert_eq!(sub_status, "submitted");
    assert_eq!(fingerprint.len(), 64, "hex HMAC fingerprint: {fingerprint}");
    assert_ne!(fingerprint, "1234");

    // Replay under the same clientMessageId returns the stored
    // receipt without re-entering the code.
    let (status, body) = call(&app, Method::POST, "/api/messages", Some(&payload)).await;
    assert_eq!(status, StatusCode::OK, "accept replay: {body}");
    assert_eq!(body["verificationStatus"], json!("submitted"), "{body}");
    assert_eq!(fills.lock().unwrap().len(), 1, "replay must not re-enter");

    // No-match with a presented id (code text) still conflicts.
    let no_match = format!(
        r#"{{"text":"1234","clientMessageId":"{}","verificationRequestId":"{}"}}"#,
        Uuid::new_v4(),
        Uuid::new_v4()
    );
    let (status, body) = call(&app, Method::POST, "/api/messages", Some(&no_match)).await;
    assert_eq!(
        status,
        StatusCode::CONFLICT,
        "presented id no-match conflicts: {body}"
    );

    // Ordinary text with a presented id conflicts (never ordinary
    // submit, never stored).
    let ordinary = format!(
        r#"{{"text":"hello there","clientMessageId":"{}","verificationRequestId":"{}"}}"#,
        Uuid::new_v4(),
        payment_id
    );
    let (status, body) = call(&app, Method::POST, "/api/messages", Some(&ordinary)).await;
    assert_eq!(
        status,
        StatusCode::CONFLICT,
        "presented id with ordinary text conflicts: {body}"
    );

    // Implicit match: bare code with exactly one waiting payment
    // and no presented id masks and submits.
    let (_t2, _turn2, _p2) = waiting_payment(&pool, &owner, &payments).await;
    let implicit = format!(
        r#"{{"text":"9876","clientMessageId":"{}"}}"#,
        Uuid::new_v4()
    );
    let (status, body) = call(&app, Method::POST, "/api/messages", Some(&implicit)).await;
    assert_eq!(status, StatusCode::OK, "implicit accept match: {body}");
    assert_eq!(body["verificationStatus"], json!("submitted"), "{body}");
    assert_eq!(
        body["messageText"],
        json!("Security code sent securely."),
        "{body}"
    );
    assert_eq!(fills.lock().unwrap().len(), 2, "implicit match enters once");
    assert_eq!(fills.lock().unwrap()[1].1, "9876");
}
