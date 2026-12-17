//! Verification-code acceptance regression suite
//! (`docs/plans/2026-12-15-verification-accept-security-test-design.md`
//! §§3-9).
//!
//! Ignored by default: needs a throwaway Postgres, like
//! `route_strictness.rs`. Run with:
//! `TEST_DATABASE_URL=postgresql://nod:nod-local@127.0.0.1:54329/nod cargo test -p nod-server --test verification_accept -- --ignored`
//!
//! Base-commit adaptation (recorded drift): on `c1b639c` the
//! `chat_verification` service module does not exist yet and
//! `SubmitResponse` has no `messageText`/`verificationStatus`
//! fields, so this suite pins the documented contract at the HTTP
//! level only (`POST /api/messages` through `router(state)` with
//! real `Payments` over a fake `PaymentBrowser`), using only
//! symbols present on this base. The design's service-level cases
//! (fake `submitPayment` closure, deterministic attempt-cap and
//! cancellation) land with the implementing slice; the HTTP cases
//! below assert the same observable outcomes (receipt text/status,
//! replay, 409/503 constants, DB rows, code never persisted).

use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use nod_ports::{CredentialKeyStore, KeyStoreError};
use nod_server::payments::{
    CardFill, DeterministicPaymentPresenter, FillFailure, NoopAnalytics, PaymentBrowser,
    PaymentResumeAdapter, Payments,
};
use nod_server::speech::{
    CancellationToken, GeneratedAudio, SpeechAudioInput, SpeechProvider, SpeechProviderError,
    SpeechRouter, SpeechService, SpeechSynthesisOptions, SpeechUsageReporter,
};
use nod_server::vault::{CheckedKeyStore, EnvKeyStore, save_card};
use serde_json::{Value, json};
use sqlx::PgPool;
use sqlx::postgres::PgPoolOptions;
use tokio::sync::Notify;
use tower::ServiceExt;
use uuid::Uuid;

/// Distinctive code that collides with no amount/date/id in seeds.
const CODE: &str = "7395";
const MASKED: &str = "Security code sent securely.";
const PENDING_TEXT: &str = "Security code received securely.";
const UNAVAILABLE: &str = "This verification request is no longer available.";
const SECURITY_ONLY: &str = "Send just the card's security code.";
const ALREADY_IN_USE: &str = "This message ID is already in use. Send this as a new message.";
const MORE_THAN_ONE: &str = "Reply to the payment request you want to complete.";
const KEY_UNAVAILABLE: &str = "Verification is temporarily unavailable. Try again.";
const KEY_MARKER: &str = "distinctive-key-store-failure-marker";

async fn call(app: &axum::Router, payload: &str) -> (StatusCode, Value, String) {
    let request = Request::builder()
        .method(Method::POST)
        .uri("/api/messages")
        .header("content-type", "application/json")
        .body(Body::from(payload.to_string()))
        .unwrap();
    let response = app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let raw = String::from_utf8_lossy(&bytes).into_owned();
    let value: Value = serde_json::from_slice(&bytes).unwrap_or_default();
    (status, value, raw)
}

fn payload(
    text: &str,
    client_message_id: Uuid,
    request_id: Option<Uuid>,
    thread_id: Option<Uuid>,
    bot_id: Option<Uuid>,
) -> String {
    let mut map = serde_json::Map::new();
    map.insert("text".to_string(), json!(text));
    map.insert(
        "clientMessageId".to_string(),
        json!(client_message_id.to_string()),
    );
    if let Some(id) = request_id {
        map.insert("verificationRequestId".to_string(), json!(id.to_string()));
    }
    if let Some(id) = thread_id {
        map.insert("threadId".to_string(), json!(id.to_string()));
    }
    if let Some(id) = bot_id {
        map.insert("botId".to_string(), json!(id.to_string()));
    }
    Value::Object(map).to_string()
}

fn error_text(body: &Value) -> &str {
    body["error"].as_str().unwrap_or_default()
}

async fn fresh_owner(pool: &PgPool, label: &str) -> String {
    let owner = format!("verif-accept-{label}-{}", Uuid::new_v4());
    nod_server::db::initialize_database(pool, &owner)
        .await
        .expect("initialize schema");
    owner
}

fn good_keys(pool: &PgPool, owner: &str) -> Arc<CheckedKeyStore> {
    Arc::new(CheckedKeyStore::new(
        Arc::new(EnvKeyStore {
            value: Some("BwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwc=".to_string()),
        }),
        pool.clone(),
        owner.to_string(),
    ))
}

struct FailingKeys;

impl CredentialKeyStore for FailingKeys {
    fn id(&self) -> &str {
        "verification-accept-test-failing"
    }

    fn configured(&self) -> bool {
        false
    }

    fn get_key(&self) -> Result<Vec<u8>, KeyStoreError> {
        Err(KeyStoreError::InvalidKey {
            id: self.id().to_string(),
            reason: KEY_MARKER.to_string(),
        })
    }
}

fn failing_keys(pool: &PgPool, owner: &str) -> Arc<CheckedKeyStore> {
    Arc::new(CheckedKeyStore::new(
        Arc::new(FailingKeys),
        pool.clone(),
        owner.to_string(),
    ))
}

struct Hold {
    entered: Notify,
    release: Notify,
}

/// Fake checkout browser: records every entered security code.
/// With a `Hold`, `fill` blocks until released so the in-flight
/// duplicate case (design T1) is deterministic.
struct FakeBrowser {
    codes: Arc<Mutex<Vec<String>>>,
    hold: Option<Arc<Hold>>,
}

impl FakeBrowser {
    fn new() -> (Arc<Self>, Arc<Mutex<Vec<String>>>) {
        let codes = Arc::new(Mutex::new(Vec::new()));
        (
            Arc::new(Self {
                codes: codes.clone(),
                hold: None,
            }),
            codes,
        )
    }

    fn holding() -> (Arc<Self>, Arc<Mutex<Vec<String>>>, Arc<Hold>) {
        let codes = Arc::new(Mutex::new(Vec::new()));
        let hold = Arc::new(Hold {
            entered: Notify::new(),
            release: Notify::new(),
        });
        (
            Arc::new(Self {
                codes: codes.clone(),
                hold: Some(hold.clone()),
            }),
            codes,
            hold,
        )
    }
}

#[async_trait::async_trait]
impl PaymentBrowser for FakeBrowser {
    async fn page_origin(&self, _: &str) -> Result<String, String> {
        Ok("https://shop.example.test".to_string())
    }

    async fn destinations(&self, _: &str, _: &Value) -> Result<(String, Value), String> {
        Ok((
            "checkout".to_string(),
            json!({"payButton": "https://shop.example.test"}),
        ))
    }

    async fn capture(&self, _: &str) -> Result<Vec<u8>, String> {
        Ok(vec![1, 2, 3])
    }

    async fn fill(
        &self,
        fill: &CardFill,
        _: &(dyn Fn() -> bool + Send + Sync),
    ) -> Result<(), FillFailure> {
        self.codes
            .lock()
            .expect("codes lock")
            .push(fill.security_code.clone());
        if let Some(hold) = &self.hold {
            hold.entered.notify_one();
            hold.release.notified().await;
        }
        Ok(())
    }
}

fn wired_app(
    pool: &PgPool,
    owner: &str,
    payments: Arc<Payments>,
    keys: Option<Arc<CheckedKeyStore>>,
) -> axum::Router {
    let mut state = nod_server::AppState::new(
        Some(pool.clone()),
        nod_shared::Configuration::default(),
        PathBuf::from("dist/web"),
    );
    state.owner_id.clone_from(&owner.to_string());
    state.rate_limit_enabled = false;
    state.vault_keys = keys;
    state.payments = Some(payments);
    nod_server::router(state)
}

fn make_app(
    pool: &PgPool,
    owner: &str,
    browser: Arc<FakeBrowser>,
    keys: Arc<CheckedKeyStore>,
) -> axum::Router {
    wired_app(
        pool,
        owner,
        test_payments(pool, owner, browser, &keys),
        Some(keys),
    )
}

fn test_payments(
    pool: &PgPool,
    owner: &str,
    browser: Arc<FakeBrowser>,
    keys: &Arc<CheckedKeyStore>,
) -> Arc<Payments> {
    Arc::new(Payments::new(
        pool.clone(),
        owner.to_string(),
        Some(keys.clone()),
        browser,
        Arc::new(DeterministicPaymentPresenter),
        Arc::new(PaymentResumeAdapter::new(owner.to_string())),
        Arc::new(NoopAnalytics),
    ))
}

struct Seed {
    thread_id: Uuid,
    request_id: Uuid,
}

async fn seed_thread_waiting_turn(
    pool: &PgPool,
    owner: &str,
    bot_id: Option<Uuid>,
) -> (Uuid, Uuid) {
    let thread_id = Uuid::new_v4();
    sqlx::query("INSERT INTO threads(id, owner_id) VALUES($1,$2)")
        .bind(thread_id)
        .bind(owner)
        .execute(pool)
        .await
        .expect("seed thread");
    let turn_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO turns(id, owner_id, thread_id, source, prompt, status, waiting_reason, started_at, bot_id) \
         VALUES($1,$2,$3,'agent',$4,'waiting','credentials', now() - interval '1 minute', $5)",
    )
    .bind(turn_id)
    .bind(owner)
    .bind(thread_id)
    .bind("Please enter the security code for your payment.")
    .bind(bot_id)
    .execute(pool)
    .await
    .expect("seed waiting credentials turn");
    (thread_id, turn_id)
}

async fn insert_payment(
    pool: &PgPool,
    owner: &str,
    thread_id: Uuid,
    turn_id: Uuid,
    card_id: &str,
) -> Uuid {
    let request_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO vault_payments(id, owner_id, thread_id, turn_id, origin, amount_minor, currency, card_id, fields, document, destinations, status) \
         VALUES($1,$2,$3,$4,'https://shop.example.test',4320,'EUR',$5,$6::jsonb,$7,$8::jsonb,'pending')",
    )
    .bind(request_id)
    .bind(owner)
    .bind(thread_id)
    .bind(turn_id)
    .bind(card_id)
    .bind(r##"{"number":"#number","expiryMonth":"#month","expiryYear":"#year","securityCode":"#cvv"}"##)
    .bind("Pay the invoice")
    .bind(r#"{"payButton":"https://shop.example.test"}"#)
    .execute(pool)
    .await
    .expect("seed pending payment");
    request_id
}

/// Seeds thread + waiting credentials turn + one pending payment.
/// With `real_card`, a vault card is saved first and the payment
/// names it; otherwise the payment names a card id that does not
/// exist, so `Payments::submit_code` answers `unavailable` before
/// any entry claim and the payment stays `pending` (design §4,
/// the deterministic non-consuming path the attempt cap binds).
async fn seed_pending(
    pool: &PgPool,
    owner: &str,
    keys: &CheckedKeyStore,
    real_card: bool,
    bot_id: Option<Uuid>,
) -> Seed {
    let (thread_id, turn_id) = seed_thread_waiting_turn(pool, owner, bot_id).await;
    let card_id = if real_card {
        let saved = save_card(
            pool,
            keys,
            owner,
            &json!({
                "kind": "card", "label": "Visa", "cardholder": "Fixture Owner",
                "expiryMonth": 12, "expiryYear": 2030,
                "cardNumber": "4111111111111111",
            }),
        )
        .await
        .expect("seed vault card");
        saved["id"].as_str().expect("saved card id").to_string()
    } else {
        Uuid::new_v4().to_string()
    };
    let request_id = insert_payment(pool, owner, thread_id, turn_id, &card_id).await;
    Seed {
        thread_id,
        request_id,
    }
}

async fn user_texts(pool: &PgPool, owner: &str) -> Vec<String> {
    sqlx::query_scalar::<_, String>(
        "SELECT text FROM messages WHERE owner_id=$1 AND role='user' ORDER BY created_at, id",
    )
    .bind(owner)
    .fetch_all(pool)
    .await
    .expect("read user messages")
}

async fn submission_count(pool: &PgPool, request_id: Uuid) -> i64 {
    sqlx::query_scalar::<_, i64>(
        "SELECT count(*) FROM chat_verification_submissions WHERE request_id=$1",
    )
    .bind(request_id.to_string())
    .fetch_one(pool)
    .await
    .expect("count submissions")
}

async fn submission_field(pool: &PgPool, request_id: Uuid, column: &str) -> String {
    let sql = format!(
        "SELECT {column} FROM chat_verification_submissions WHERE request_id=$1 ORDER BY message_id LIMIT 1"
    );
    sqlx::query_scalar::<_, String>(sqlx::AssertSqlSafe(sql.as_str()))
        .bind(request_id.to_string())
        .fetch_one(pool)
        .await
        .expect("read submission field")
}

async fn payment_status(pool: &PgPool, request_id: Uuid) -> String {
    sqlx::query_scalar::<_, String>("SELECT status FROM vault_payments WHERE id=$1")
        .bind(request_id)
        .fetch_one(pool)
        .await
        .expect("read payment status")
}

fn filled(codes: &Arc<Mutex<Vec<String>>>) -> Vec<String> {
    codes.lock().expect("codes lock").clone()
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn verification_accept_ordinary_when_no_payment_is_waiting() {
    let url = std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL is set");
    let pool = PgPoolOptions::new()
        .connect(&url)
        .await
        .expect("connect to disposable Postgres");
    for text in ["What does HTTP code 404 mean?", "58291", "58291647"] {
        let owner = fresh_owner(&pool, "code-like-ordinary").await;
        let (browser, codes) = FakeBrowser::new();
        let app = make_app(&pool, &owner, browser, good_keys(&pool, &owner));
        let message = payload(text, Uuid::new_v4(), None, None, None);
        for _ in 0..2 {
            let (status, body, _) = call(&app, &message).await;
            assert_eq!(status, StatusCode::OK, "ordinary text {text:?}: {body}");
            assert!(body.get("verificationStatus").is_none(), "{body}");
        }
        assert_eq!(user_texts(&pool, &owner).await, vec![text.to_string()]);
        assert!(filled(&codes).is_empty());
    }
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn verification_accept_recent_payment_uses_turn_lifecycle() {
    let url = std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL is set");
    let pool = PgPoolOptions::new()
        .connect(&url)
        .await
        .expect("connect to disposable Postgres");
    for (turn_status, finished_minutes_ago, expect_conflict) in [
        ("queued", None, true),
        ("running", None, true),
        ("waiting", None, true),
        ("succeeded", Some(2_i32), true),
        ("succeeded", Some(12), false),
    ] {
        let owner = fresh_owner(&pool, "old-payment").await;
        let (thread_id, turn_id) = seed_thread_waiting_turn(&pool, &owner, None).await;
        let request_id = insert_payment(&pool, &owner, thread_id, turn_id, "missing-card").await;
        sqlx::query(
            "UPDATE turns SET status=$2, bot_id=$3, created_at=now()-interval '30 minutes', \
             started_at=now()-interval '30 minutes', \
             finished_at=now()-$4::int*interval '1 minute' WHERE id=$1",
        )
        .bind(turn_id)
        .bind(turn_status)
        .bind(Uuid::new_v4())
        .bind(finished_minutes_ago)
        .execute(&pool)
        .await
        .expect("set turn lifecycle in the other chat");
        sqlx::query("UPDATE vault_payments SET created_at=now()-interval '30 minutes' WHERE id=$1")
            .bind(request_id)
            .execute(&pool)
            .await
            .expect("age the pending payment");
        let (browser, codes) = FakeBrowser::new();
        let app = make_app(&pool, &owner, browser, good_keys(&pool, &owner));
        let (status, body, raw) =
            call(&app, &payload(CODE, Uuid::new_v4(), None, None, None)).await;
        if expect_conflict {
            assert_eq!(status, StatusCode::CONFLICT, "{turn_status}: {body}");
            assert_eq!(error_text(&body), nod_server::chat_verification::WRONG_CHAT);
            assert!(!raw.contains(CODE));
            assert!(user_texts(&pool, &owner).await.is_empty());
        } else {
            assert_eq!(status, StatusCode::OK, "expired turn: {body}");
            assert!(body.get("verificationStatus").is_none(), "{body}");
            assert_eq!(user_texts(&pool, &owner).await, vec![CODE.to_string()]);
        }
        assert!(filled(&codes).is_empty());
        assert_eq!(submission_count(&pool, request_id).await, 0);
    }
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn verification_accept_recent_payment_checks_channel_for_bare_long_numbers() {
    let url = std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL is set");
    let pool = PgPoolOptions::new()
        .connect(&url)
        .await
        .expect("connect to disposable Postgres");
    let owner = fresh_owner(&pool, "recent-channel").await;
    let keys = good_keys(&pool, &owner);
    let seed = seed_pending(&pool, &owner, &keys, false, Some(Uuid::new_v4())).await;
    let never_submit = |_, _, _| -> nod_server::chat_verification::SubmitCodeFuture<'_> {
        panic!("wrong channel must not enter a code")
    };
    for (text, error) in [
        ("58291", None),
        (CODE, Some(nod_server::chat_verification::WRONG_CHANNEL)),
    ] {
        let result = nod_server::chat_verification::accept_verification(
            &pool,
            &keys,
            &never_submit,
            &nod_server::chat_verification::AcceptInput {
                owner_id: &owner,
                channel: "telegram",
                text,
                client_message_id: Some(Uuid::new_v4()),
                thread_id: Some(seed.thread_id),
                reply_to_message_id: None,
                verification_request_id: None,
                bot_id: None,
                has_attachments: false,
                question_answer: None,
                chat_cleared_at: None,
            },
        )
        .await;
        match (error, result) {
            (None, Ok(None)) => {}
            (Some(expected), Err(error)) => assert_eq!(error.message(), expected),
            _ => panic!("unexpected verification gate result"),
        }
    }
    assert!(user_texts(&pool, &owner).await.is_empty());
    assert_eq!(submission_count(&pool, seed.request_id).await, 0);
}

struct AudioTranscript(&'static str);

#[async_trait::async_trait]
impl SpeechProvider for AudioTranscript {
    fn id(&self) -> &str {
        "verification-test-transcriber"
    }

    fn configured(&self) -> bool {
        true
    }

    async fn synthesize(
        &self,
        _: &str,
        _: CancellationToken,
        _: Option<SpeechUsageReporter>,
        _: SpeechSynthesisOptions,
    ) -> Result<GeneratedAudio, SpeechProviderError> {
        panic!("audio verification needs only transcription")
    }

    async fn transcribe(
        &self,
        _: SpeechAudioInput,
        _: CancellationToken,
        _: Option<SpeechUsageReporter>,
    ) -> Result<String, SpeechProviderError> {
        Ok(self.0.to_string())
    }
}

async fn call_audio(app: &axum::Router, thread_id: Uuid, message_id: Uuid) -> (StatusCode, Value) {
    const BOUNDARY: &str = "verification-test-audio";
    let message = json!({ "clientMessageId": message_id, "threadId": thread_id });
    let body = format!(
        "--{BOUNDARY}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"note.ogg\"\r\n\
         Content-Type: audio/ogg\r\n\r\nfixture audio\r\n\
         --{BOUNDARY}\r\nContent-Disposition: form-data; name=\"message\"\r\n\r\n{message}\r\n--{BOUNDARY}--\r\n"
    );
    let request = Request::builder()
        .method(Method::POST)
        .uri("/api/messages/audio")
        .header(
            "content-type",
            format!("multipart/form-data; boundary={BOUNDARY}"),
        )
        .body(Body::from(body))
        .unwrap();
    let response = app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    (status, serde_json::from_slice(&bytes).unwrap())
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn audio_verification_accepts_matched_codes_and_preserves_unmatched_dictation() {
    let url = std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL is set");
    let pool = PgPoolOptions::new()
        .connect(&url)
        .await
        .expect("connect to disposable Postgres");
    for (transcript, pending, expected_status) in [
        ("meet me at gate 1204", false, StatusCode::OK),
        ("pin 7395 thanks", true, StatusCode::CONFLICT),
        (CODE, true, StatusCode::OK),
    ] {
        let owner = fresh_owner(&pool, "audio").await;
        let keys = good_keys(&pool, &owner);
        let seed = if pending {
            Some(seed_pending(&pool, &owner, &keys, true, None).await)
        } else {
            None
        };
        let thread_id = nod_server::thread::active_thread(&pool, &owner)
            .await
            .unwrap();
        let (browser, codes) = FakeBrowser::new();
        let provider = Arc::new(AudioTranscript(transcript));
        let speech = SpeechService::new(SpeechRouter::new(
            provider.clone(),
            provider.clone(),
            provider.clone(),
            provider,
        ));
        let mut state = nod_server::AppState::new(
            Some(pool.clone()),
            nod_shared::Configuration::default(),
            PathBuf::from("dist/web"),
        );
        state.owner_id = owner.clone();
        state.rate_limit_enabled = false;
        state.data_root = std::env::temp_dir().join(format!("nod-{owner}"));
        state.speech = Some(Arc::new(speech));
        state.payments = Some(test_payments(&pool, &owner, browser, &keys));
        state.vault_keys = Some(keys);
        let app = nod_server::router(state);
        let message_id = Uuid::new_v4();
        let (status, body) = call_audio(&app, thread_id, message_id).await;
        assert_eq!(status, expected_status, "{body}");
        if let Some(seed) = seed {
            let artifacts: i64 =
                sqlx::query_scalar("SELECT count(*) FROM artifacts WHERE owner_id=$1")
                    .bind(&owner)
                    .fetch_one(&pool)
                    .await
                    .unwrap();
            assert_eq!(artifacts, 0, "verification recording must not be stored");
            if status == StatusCode::OK {
                assert_eq!(body["verificationStatus"], "submitted");
                assert_eq!(body["messageText"], MASKED);
                assert!(body["displayText"].is_null());
                assert!(body["audioCaption"].is_null());
                assert_eq!(user_texts(&pool, &owner).await, vec![MASKED.to_string()]);
                assert_eq!(submission_count(&pool, seed.request_id).await, 1);
                let (status, replay) = call_audio(&app, thread_id, message_id).await;
                assert_eq!(status, StatusCode::OK);
                assert_eq!(replay, body, "replays the masked audio receipt");
                assert_eq!(filled(&codes), vec![CODE.to_string()]);
            } else {
                assert_eq!(error_text(&body), SECURITY_ONLY);
                assert!(!body.to_string().contains(CODE));
                assert!(user_texts(&pool, &owner).await.is_empty());
                assert_eq!(submission_count(&pool, seed.request_id).await, 0);
                assert!(filled(&codes).is_empty());
            }
        } else {
            assert_eq!(body["messageText"], transcript);
            assert!(body.get("verificationStatus").is_none());
            assert_eq!(
                user_texts(&pool, &owner).await,
                vec![transcript.to_string()]
            );
            assert!(filled(&codes).is_empty());
        }
    }
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn verification_accept_suite() {
    let url = std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL is set");
    let pool = PgPoolOptions::new()
        .connect(&url)
        .await
        .expect("connect to disposable Postgres");
    // Raw accept-case bodies, scanned at the end (design T7).
    let mut evidence_bodies: Vec<String> = Vec::new();

    // --- Unwired services keep today's fail-closed behaviour (§8) --
    {
        let owner = fresh_owner(&pool, "unwired").await;
        let mut state = nod_server::AppState::new(
            Some(pool.clone()),
            nod_shared::Configuration::default(),
            PathBuf::from("dist/web"),
        );
        state.owner_id.clone_from(&owner);
        state.rate_limit_enabled = false;
        let app = nod_server::router(state);
        let (thread_id, turn_id) = seed_thread_waiting_turn(&pool, &owner, None).await;
        let request_id = insert_payment(&pool, &owner, thread_id, turn_id, "missing-card").await;
        let (status, body, raw) = call(
            &app,
            &payload(CODE, Uuid::new_v4(), Some(request_id), None, None),
        )
        .await;
        assert_eq!(status, StatusCode::CONFLICT, "unwired code+id: {body}");
        assert_eq!(error_text(&body), UNAVAILABLE, "unwired keeps stub text");
        assert!(!raw.contains(CODE), "unwired body excludes code: {raw}");
        let (status, body, _) = call(&app, &payload(CODE, Uuid::new_v4(), None, None, None)).await;
        assert_eq!(status, StatusCode::OK, "unwired bare code ordinary: {body}");
        assert!(
            body.get("verificationStatus").is_none(),
            "ordinary shape: {body}"
        );
        assert!(body.get("messageText").is_none(), "ordinary shape: {body}");
    }

    // --- T1 match masks (+ in-flight duplicate), T8 replay ---------
    let (t1_owner, t1_seed, t1_codes, t1_browser, t1_client, t1_first_body) = {
        let owner = fresh_owner(&pool, "match").await;
        let keys = good_keys(&pool, &owner);
        let seed = seed_pending(&pool, &owner, &keys, true, None).await;
        let (browser, codes, hold) = FakeBrowser::holding();
        let app = make_app(&pool, &owner, browser.clone(), keys);
        let client = Uuid::new_v4();
        let first_payload = payload(CODE, client, Some(seed.request_id), None, None);
        let task_app = app.clone();
        let first = tokio::spawn(async move { call(&task_app, &first_payload).await });
        tokio::time::timeout(Duration::from_secs(20), hold.entered.notified())
            .await
            .expect("first submit reaches code entry");
        // Reserve committed, entry in flight: pending constant stored.
        assert_eq!(
            user_texts(&pool, &owner).await,
            vec![PENDING_TEXT.to_string()],
            "in-flight DB text is the pending constant"
        );
        assert_eq!(submission_count(&pool, seed.request_id).await, 1);
        assert_eq!(
            submission_field(&pool, seed.request_id, "status").await,
            "pending"
        );
        let (status, dup_body, dup_raw) = tokio::time::timeout(
            Duration::from_secs(20),
            call(
                &app,
                &payload(CODE, client, Some(seed.request_id), None, None),
            ),
        )
        .await
        .expect("in-flight duplicate returns the pending receipt without waiting for entry");
        evidence_bodies.push(dup_raw);
        assert_eq!(status, StatusCode::OK, "duplicate in flight: {dup_body}");
        assert_eq!(dup_body["verificationStatus"], "pending", "{dup_body}");
        assert_eq!(dup_body["messageText"], PENDING_TEXT, "{dup_body}");
        hold.release.notify_one();
        let (status, first_body, first_raw) = first.await.expect("first submit task");
        evidence_bodies.push(first_raw.clone());
        assert_eq!(
            status,
            StatusCode::OK,
            "matched code accepted: {first_body}"
        );
        assert_eq!(
            first_body["verificationStatus"], "submitted",
            "{first_body}"
        );
        assert_eq!(first_body["messageText"], MASKED, "{first_body}");
        assert_eq!(
            dup_body["messageId"], first_body["messageId"],
            "same receipt"
        );
        assert_eq!(dup_body["turnId"], first_body["turnId"], "same receipt");
        assert_eq!(dup_body["threadId"], first_body["threadId"], "same receipt");
        assert_eq!(
            filled(&codes),
            vec![CODE.to_string()],
            "entered exactly once"
        );
        assert_eq!(user_texts(&pool, &owner).await, vec![MASKED.to_string()]);
        assert_eq!(
            submission_field(&pool, seed.request_id, "status").await,
            "submitted"
        );
        assert_eq!(payment_status(&pool, seed.request_id).await, "consumed");
        (owner, seed, codes, browser, client, first_body)
    };

    // T8: replay after success returns the stored receipt, no re-entry.
    // Same browser instance, so any re-entry would show in `filled`.
    {
        let keys = good_keys(&pool, &t1_owner);
        let app = make_app(&pool, &t1_owner, t1_browser.clone(), keys);
        for replay_text in [CODE, "7395."] {
            let (status, body, raw) = tokio::time::timeout(
                Duration::from_secs(20),
                call(
                    &app,
                    &payload(replay_text, t1_client, Some(t1_seed.request_id), None, None),
                ),
            )
            .await
            .expect("replay returns the stored receipt without re-entering");
            evidence_bodies.push(raw);
            assert_eq!(status, StatusCode::OK, "replay {replay_text}: {body}");
            assert_eq!(body, t1_first_body, "replay deep-equals stored receipt");
        }
        assert_eq!(filled(&t1_codes), vec![CODE.to_string()], "no re-entry");
        assert_eq!(user_texts(&pool, &t1_owner).await.len(), 1);
        assert_eq!(submission_count(&pool, t1_seed.request_id).await, 1);
        // Same clientMessageId, different code: 409 already-in-use.
        let (status, body, raw) = call(
            &app,
            &payload("7396", t1_client, Some(t1_seed.request_id), None, None),
        )
        .await;
        evidence_bodies.push(raw);
        assert_eq!(status, StatusCode::CONFLICT, "mismatched replay: {body}");
        assert_eq!(error_text(&body), ALREADY_IN_USE, "{body}");
        assert_eq!(filled(&t1_codes), vec![CODE.to_string()]);
        assert_eq!(submission_count(&pool, t1_seed.request_id).await, 1);
        assert_eq!(user_texts(&pool, &t1_owner).await.len(), 1);
    }

    // --- T2/T3 attempt cap 3 (design §4) ---------------------------
    // Missing-card payment: every reserve reaches submitPayment,
    // which answers unavailable before any claim, so the count is
    // the only thing that stops a fourth distinct code.
    {
        let owner = fresh_owner(&pool, "cap").await;
        let keys = good_keys(&pool, &owner);
        let seed = seed_pending(&pool, &owner, &keys, false, None).await;
        let (browser, codes) = FakeBrowser::new();
        let app = make_app(&pool, &owner, browser, keys);
        for (attempt, text) in [(1, CODE), (2, "7396"), (3, "7397")] {
            let (status, body, raw) = call(
                &app,
                &payload(text, Uuid::new_v4(), Some(seed.request_id), None, None),
            )
            .await;
            evidence_bodies.push(raw);
            assert_eq!(status, StatusCode::OK, "attempt {attempt}: {body}");
            assert_eq!(body["verificationStatus"], "unavailable", "{body}");
            assert_eq!(body["messageText"], MASKED, "{body}");
            assert_eq!(
                submission_count(&pool, seed.request_id).await,
                attempt,
                "each distinct reserve is one attempt"
            );
            assert!(
                filled(&codes).is_empty(),
                "missing card never reaches entry: {:?}",
                filled(&codes)
            );
            if attempt < 3 {
                assert_eq!(payment_status(&pool, seed.request_id).await, "pending");
            }
        }
        assert_eq!(
            payment_status(&pool, seed.request_id).await,
            "superseded",
            "third non-submitted attempt expires the request"
        );
        let (status, body, raw) = call(
            &app,
            &payload(CODE, Uuid::new_v4(), Some(seed.request_id), None, None),
        )
        .await;
        evidence_bodies.push(raw);
        assert_eq!(
            status,
            StatusCode::CONFLICT,
            "fourth code after cap: {body}"
        );
        assert_eq!(error_text(&body), UNAVAILABLE, "{body}");
        assert_eq!(submission_count(&pool, seed.request_id).await, 3);
        assert!(filled(&codes).is_empty());
    }

    // --- T4 expired requests ----------------------------------------
    // (a) payment superseded.
    {
        let owner = fresh_owner(&pool, "expired-payment").await;
        let keys = good_keys(&pool, &owner);
        let seed = seed_pending(&pool, &owner, &keys, true, None).await;
        sqlx::query("UPDATE vault_payments SET status='superseded' WHERE id=$1")
            .bind(seed.request_id)
            .execute(&pool)
            .await
            .expect("supersede payment");
        let (browser, codes) = FakeBrowser::new();
        let app = make_app(&pool, &owner, browser, keys);
        let (status, body, raw) = call(
            &app,
            &payload(CODE, Uuid::new_v4(), Some(seed.request_id), None, None),
        )
        .await;
        evidence_bodies.push(raw);
        assert_eq!(status, StatusCode::CONFLICT, "superseded payment: {body}");
        assert_eq!(error_text(&body), UNAVAILABLE, "{body}");
        assert!(filled(&codes).is_empty());
        assert_eq!(submission_count(&pool, seed.request_id).await, 0);
        assert!(user_texts(&pool, &owner).await.is_empty());
    }
    // (b) turn superseded by a newer succeeded turn.
    {
        let owner = fresh_owner(&pool, "expired-turn").await;
        let keys = good_keys(&pool, &owner);
        let seed = seed_pending(&pool, &owner, &keys, true, None).await;
        sqlx::query(
            "INSERT INTO turns(id, owner_id, thread_id, source, prompt, status, started_at) \
             VALUES($1,$2,$3,'user','Thanks, all done','succeeded', now() + interval '1 minute')",
        )
        .bind(Uuid::new_v4())
        .bind(&owner)
        .bind(seed.thread_id)
        .execute(&pool)
        .await
        .expect("seed newer succeeded turn");
        let (browser, codes) = FakeBrowser::new();
        let app = make_app(&pool, &owner, browser, keys);
        let (status, body, raw) = call(
            &app,
            &payload(CODE, Uuid::new_v4(), Some(seed.request_id), None, None),
        )
        .await;
        evidence_bodies.push(raw);
        assert_eq!(status, StatusCode::CONFLICT, "superseded turn: {body}");
        assert_eq!(error_text(&body), UNAVAILABLE, "{body}");
        assert!(filled(&codes).is_empty());
        assert_eq!(submission_count(&pool, seed.request_id).await, 0);
        assert!(user_texts(&pool, &owner).await.is_empty());
    }
    // (c) card missing at entry time (design §7/§8 reading: the
    // reserve stands, submitPayment answers unavailable, no fill).
    {
        let owner = fresh_owner(&pool, "expired-card").await;
        let keys = good_keys(&pool, &owner);
        let seed = seed_pending(&pool, &owner, &keys, false, None).await;
        let (browser, codes) = FakeBrowser::new();
        let app = make_app(&pool, &owner, browser, keys);
        let (status, body, raw) = call(
            &app,
            &payload(CODE, Uuid::new_v4(), Some(seed.request_id), None, None),
        )
        .await;
        evidence_bodies.push(raw);
        assert_eq!(
            status,
            StatusCode::OK,
            "missing card reserves then unavailable: {body}"
        );
        assert_eq!(body["verificationStatus"], "unavailable", "{body}");
        assert_eq!(body["messageText"], MASKED, "{body}");
        assert!(filled(&codes).is_empty(), "no entry without a card");
        assert_eq!(submission_count(&pool, seed.request_id).await, 1);
        assert_eq!(payment_status(&pool, seed.request_id).await, "pending");
    }

    // --- T5 other-owner 409, no existence oracle --------------------
    {
        let victim = fresh_owner(&pool, "victim").await;
        let victim_keys = good_keys(&pool, &victim);
        let seed = seed_pending(&pool, &victim, &victim_keys, true, None).await;
        let (victim_browser, victim_codes) = FakeBrowser::new();
        let victim_app = make_app(&pool, &victim, victim_browser, victim_keys);

        let attacker = fresh_owner(&pool, "attacker").await;
        let attacker_keys = good_keys(&pool, &attacker);
        seed_thread_waiting_turn(&pool, &attacker, None).await;
        let (attacker_browser, attacker_codes) = FakeBrowser::new();
        let attacker_app = make_app(&pool, &attacker, attacker_browser, attacker_keys);

        let (status, body, raw) = call(
            &attacker_app,
            &payload(CODE, Uuid::new_v4(), Some(seed.request_id), None, None),
        )
        .await;
        evidence_bodies.push(raw);
        assert_eq!(status, StatusCode::CONFLICT, "cross-owner id: {body}");
        let cross_owner_text = error_text(&body).to_string();
        assert_eq!(cross_owner_text, UNAVAILABLE, "{body}");
        let (status, body, raw) = call(
            &attacker_app,
            &payload(CODE, Uuid::new_v4(), Some(Uuid::new_v4()), None, None),
        )
        .await;
        evidence_bodies.push(raw);
        assert_eq!(status, StatusCode::CONFLICT, "unknown id: {body}");
        assert_eq!(
            error_text(&body),
            cross_owner_text,
            "cross-owner and unknown ids are indistinguishable"
        );
        assert!(filled(&attacker_codes).is_empty());
        assert!(filled(&victim_codes).is_empty());
        assert!(user_texts(&pool, &attacker).await.is_empty());
        assert_eq!(submission_count(&pool, seed.request_id).await, 0);
        assert_eq!(payment_status(&pool, seed.request_id).await, "pending");

        let (status, body, raw) = call(
            &victim_app,
            &payload(CODE, Uuid::new_v4(), Some(seed.request_id), None, None),
        )
        .await;
        evidence_bodies.push(raw);
        assert_eq!(
            status,
            StatusCode::OK,
            "owner completes own request: {body}"
        );
        assert_eq!(body["verificationStatus"], "submitted", "{body}");
        assert_eq!(filled(&victim_codes), vec![CODE.to_string()]);
    }

    // --- T9 cross-thread pin / cross-bot binding --------------------
    {
        let owner = fresh_owner(&pool, "cross-thread").await;
        let keys = good_keys(&pool, &owner);
        let seed = seed_pending(&pool, &owner, &keys, true, None).await;
        let other_thread = Uuid::new_v4();
        sqlx::query("INSERT INTO threads(id, owner_id, archived_at) VALUES($1,$2,now())")
            .bind(other_thread)
            .bind(&owner)
            .execute(&pool)
            .await
            .expect("seed archived other thread");
        let (browser, codes) = FakeBrowser::new();
        let app = make_app(&pool, &owner, browser, keys);
        let (status, body, raw) = call(
            &app,
            &payload(
                CODE,
                Uuid::new_v4(),
                Some(seed.request_id),
                Some(other_thread),
                None,
            ),
        )
        .await;
        evidence_bodies.push(raw.clone());
        assert_eq!(status, StatusCode::CONFLICT, "wrong thread pin: {body}");
        assert!(!raw.contains(CODE), "body excludes code: {raw}");
        assert!(filled(&codes).is_empty());
        assert_eq!(submission_count(&pool, seed.request_id).await, 0);
        assert!(user_texts(&pool, &owner).await.is_empty());
        assert_eq!(payment_status(&pool, seed.request_id).await, "pending");
    }
    {
        let owner = fresh_owner(&pool, "cross-bot").await;
        let keys = good_keys(&pool, &owner);
        let bot_id = Uuid::new_v4();
        sqlx::query("INSERT INTO bots(id, owner_id, name, model, uid) VALUES($1,$2,'Shop bot','{}'::jsonb,200001)")
            .bind(bot_id)
            .bind(&owner)
            .execute(&pool)
            .await
            .expect("seed bot");
        let seed = seed_pending(&pool, &owner, &keys, true, Some(bot_id)).await;
        let (browser, codes) = FakeBrowser::new();
        let app = make_app(&pool, &owner, browser, keys);
        // Presented id but no botId: bot filter excludes the match.
        let (status, body, raw) = call(
            &app,
            &payload(CODE, Uuid::new_v4(), Some(seed.request_id), None, None),
        )
        .await;
        evidence_bodies.push(raw);
        assert_eq!(status, StatusCode::CONFLICT, "wrong bot with id: {body}");
        assert_eq!(error_text(&body), UNAVAILABLE, "{body}");
        assert!(filled(&codes).is_empty());
        assert_eq!(submission_count(&pool, seed.request_id).await, 0);
        // With the asking bot named, the same code completes.
        let (status, body, raw) = call(
            &app,
            &payload(
                CODE,
                Uuid::new_v4(),
                Some(seed.request_id),
                None,
                Some(bot_id),
            ),
        )
        .await;
        evidence_bodies.push(raw);
        assert_eq!(status, StatusCode::OK, "right bot completes: {body}");
        assert_eq!(body["verificationStatus"], "submitted", "{body}");
        assert_eq!(filled(&codes), vec![CODE.to_string()]);
    }
    {
        // Bare code, no id, no botId: a waiting payment exists on
        // another bot, so the code is held back (design §3/§9 T9),
        // never routed ordinary.
        let owner = fresh_owner(&pool, "wrong-bot-bare").await;
        let keys = good_keys(&pool, &owner);
        let bot_id = Uuid::new_v4();
        sqlx::query("INSERT INTO bots(id, owner_id, name, model, uid) VALUES($1,$2,'Shop bot','{}'::jsonb,200002)")
            .bind(bot_id)
            .bind(&owner)
            .execute(&pool)
            .await
            .expect("seed bot");
        let seed = seed_pending(&pool, &owner, &keys, true, Some(bot_id)).await;
        let (browser, codes) = FakeBrowser::new();
        let app = make_app(&pool, &owner, browser, keys);
        let (status, body, raw) =
            call(&app, &payload(CODE, Uuid::new_v4(), None, None, None)).await;
        evidence_bodies.push(raw.clone());
        assert_eq!(status, StatusCode::CONFLICT, "bare code wrong bot: {body}");
        assert!(!raw.contains(CODE), "body excludes code: {raw}");
        assert!(filled(&codes).is_empty());
        assert_eq!(submission_count(&pool, seed.request_id).await, 0);
        assert!(user_texts(&pool, &owner).await.is_empty());
    }

    // --- T10 ambiguous pending ---------------------------------------
    {
        let owner = fresh_owner(&pool, "ambiguous").await;
        let keys = good_keys(&pool, &owner);
        let (thread_id, turn_id) = seed_thread_waiting_turn(&pool, &owner, None).await;
        let first = insert_payment(&pool, &owner, thread_id, turn_id, "missing-card-a").await;
        let second = insert_payment(&pool, &owner, thread_id, turn_id, "missing-card-b").await;
        let (browser, codes) = FakeBrowser::new();
        let app = make_app(&pool, &owner, browser, keys);
        let (status, body, raw) =
            call(&app, &payload(CODE, Uuid::new_v4(), None, None, None)).await;
        evidence_bodies.push(raw);
        assert_eq!(status, StatusCode::CONFLICT, "two pending matches: {body}");
        assert_eq!(error_text(&body), MORE_THAN_ONE, "{body}");
        assert!(filled(&codes).is_empty());
        assert_eq!(submission_count(&pool, first).await, 0);
        assert_eq!(submission_count(&pool, second).await, 0);
        assert!(user_texts(&pool, &owner).await.is_empty());
        // Naming one request disambiguates.
        let (status, body, raw) = call(
            &app,
            &payload(CODE, Uuid::new_v4(), Some(first), None, None),
        )
        .await;
        evidence_bodies.push(raw);
        assert_eq!(status, StatusCode::OK, "named request proceeds: {body}");
        assert_eq!(body["verificationStatus"], "unavailable", "{body}");
        assert_eq!(submission_count(&pool, first).await, 1);
        assert_eq!(submission_count(&pool, second).await, 0);
    }

    // --- T11 fingerprint key unavailable: 503 before any insert -----
    {
        let owner = fresh_owner(&pool, "key-failure").await;
        let keys = good_keys(&pool, &owner);
        let seed = seed_pending(&pool, &owner, &keys, true, None).await;
        let (browser, codes) = FakeBrowser::new();
        let client = Uuid::new_v4();

        let bad_keys = failing_keys(&pool, &owner);
        let bad_payments = Arc::new(Payments::new(
            pool.clone(),
            owner.clone(),
            Some(bad_keys.clone()),
            browser.clone(),
            Arc::new(DeterministicPaymentPresenter),
            Arc::new(PaymentResumeAdapter::new(owner.clone())),
            Arc::new(NoopAnalytics),
        ));
        let bad_app = wired_app(&pool, &owner, bad_payments, Some(bad_keys));
        let (status, body, raw) = call(
            &bad_app,
            &payload(CODE, client, Some(seed.request_id), None, None),
        )
        .await;
        evidence_bodies.push(raw.clone());
        assert_eq!(
            status,
            StatusCode::SERVICE_UNAVAILABLE,
            "key failure: {body}"
        );
        assert_eq!(error_text(&body), KEY_UNAVAILABLE, "{body}");
        assert!(!raw.contains(CODE), "503 body excludes code: {raw}");
        assert!(
            !raw.contains(KEY_MARKER),
            "503 body excludes store error: {raw}"
        );
        assert!(
            user_texts(&pool, &owner).await.is_empty(),
            "no insert before 503"
        );
        assert_eq!(submission_count(&pool, seed.request_id).await, 0);
        assert!(filled(&codes).is_empty());

        // Restored key: the same clientMessageId now succeeds.
        let good_app = make_app(&pool, &owner, browser.clone(), good_keys(&pool, &owner));
        let (status, body, raw) = call(
            &good_app,
            &payload(CODE, client, Some(seed.request_id), None, None),
        )
        .await;
        evidence_bodies.push(raw);
        assert_eq!(status, StatusCode::OK, "restored key succeeds: {body}");
        assert_eq!(body["verificationStatus"], "submitted", "{body}");
        assert_eq!(filled(&codes), vec![CODE.to_string()]);
        assert_eq!(submission_count(&pool, seed.request_id).await, 1);

        // Failing store again on replay: still 503, still no re-entry.
        let bad_keys = failing_keys(&pool, &owner);
        let bad_payments = Arc::new(Payments::new(
            pool.clone(),
            owner.clone(),
            Some(bad_keys.clone()),
            browser.clone(),
            Arc::new(DeterministicPaymentPresenter),
            Arc::new(PaymentResumeAdapter::new(owner.clone())),
            Arc::new(NoopAnalytics),
        ));
        let bad_app = wired_app(&pool, &owner, bad_payments, Some(bad_keys));
        let (status, body, raw) = call(
            &bad_app,
            &payload(CODE, client, Some(seed.request_id), None, None),
        )
        .await;
        evidence_bodies.push(raw);
        assert_eq!(
            status,
            StatusCode::SERVICE_UNAVAILABLE,
            "key failure on replay: {body}"
        );
        assert_eq!(error_text(&body), KEY_UNAVAILABLE, "{body}");
        assert_eq!(filled(&codes), vec![CODE.to_string()], "no re-entry");
        assert_eq!(submission_count(&pool, seed.request_id).await, 1);
        assert_eq!(user_texts(&pool, &owner).await.len(), 1);
    }

    // --- T6/T12 ordinary text preserved, wrapped codes held back ---
    {
        let owner = fresh_owner(&pool, "wrapped").await;
        let keys = good_keys(&pool, &owner);
        let seed = seed_pending(&pool, &owner, &keys, true, None).await;
        let (browser, codes) = FakeBrowser::new();
        let app = make_app(&pool, &owner, browser, keys);

        // Ordinary prose with a real pending id: 409 security-code-only.
        let prose = "Please pay the monthly invoice when you are ready.";
        let (status, body, raw) = call(
            &app,
            &payload(prose, Uuid::new_v4(), Some(seed.request_id), None, None),
        )
        .await;
        evidence_bodies.push(raw);
        assert_eq!(status, StatusCode::CONFLICT, "prose with id: {body}");
        assert_eq!(error_text(&body), SECURITY_ONLY, "{body}");
        // Ordinary prose with a random id stays 409 (route_strictness
        // pin); the exact constant depends on gate ordering, so both
        // documented 409 texts are accepted here and pinned exactly
        // in the prose-with-real-id case above.
        let (status, body, raw) = call(
            &app,
            &payload(prose, Uuid::new_v4(), Some(Uuid::new_v4()), None, None),
        )
        .await;
        evidence_bodies.push(raw);
        assert_eq!(status, StatusCode::CONFLICT, "prose with random id: {body}");
        assert!(
            [SECURITY_ONLY, UNAVAILABLE].contains(&error_text(&body)),
            "documented 409 constant: {body}"
        );
        assert!(filled(&codes).is_empty());
        assert_eq!(submission_count(&pool, seed.request_id).await, 0);
        assert!(user_texts(&pool, &owner).await.is_empty());

        // Wrapped codes are held back, never echoed, never entered.
        for wrapped in ["my code is 7395", "O código é 739"] {
            let (status, body, raw) = call(
                &app,
                &payload(wrapped, Uuid::new_v4(), Some(seed.request_id), None, None),
            )
            .await;
            evidence_bodies.push(raw.clone());
            assert_eq!(status, StatusCode::CONFLICT, "wrapped {wrapped:?}: {body}");
            assert!(
                !raw.contains(wrapped),
                "body excludes submitted text: {raw}"
            );
            assert!(!raw.contains(CODE), "body excludes code: {raw}");
        }
        assert!(filled(&codes).is_empty());
        assert_eq!(submission_count(&pool, seed.request_id).await, 0);
        assert!(user_texts(&pool, &owner).await.is_empty());

        // Unrelated prose without an id submits ordinary, verbatim.
        let (status, body, _) = call(&app, &payload(prose, Uuid::new_v4(), None, None, None)).await;
        assert_eq!(status, StatusCode::OK, "ordinary prose: {body}");
        assert!(
            body.get("verificationStatus").is_none(),
            "ordinary shape: {body}"
        );
        assert!(body.get("messageText").is_none(), "ordinary shape: {body}");
        assert_eq!(user_texts(&pool, &owner).await, vec![prose.to_string()]);
    }
    {
        // Bare code with nothing pending and nothing recent: ordinary.
        let owner = fresh_owner(&pool, "bare-ordinary").await;
        let keys = good_keys(&pool, &owner);
        let (browser, codes) = FakeBrowser::new();
        let app = make_app(&pool, &owner, browser, keys);
        let (status, body, _) = call(&app, &payload(CODE, Uuid::new_v4(), None, None, None)).await;
        assert_eq!(status, StatusCode::OK, "bare code nothing pending: {body}");
        assert!(
            body.get("verificationStatus").is_none(),
            "ordinary shape: {body}"
        );
        assert_eq!(user_texts(&pool, &owner).await, vec![CODE.to_string()]);
        assert!(filled(&codes).is_empty());
    }

    // --- T7 code never stored in messages/turns/activity ------------
    {
        let fingerprint = submission_field(&pool, t1_seed.request_id, "code_fingerprint").await;
        assert_eq!(
            fingerprint.len(),
            64,
            "fingerprint is a hex HMAC: {fingerprint}"
        );
        assert!(
            fingerprint.bytes().all(|b| b.is_ascii_hexdigit()),
            "fingerprint is hex: {fingerprint}"
        );
        assert_ne!(fingerprint, CODE);
        let turn_prompts: Vec<String> =
            sqlx::query_scalar::<_, String>("SELECT prompt FROM turns WHERE owner_id=$1")
                .bind(&t1_owner)
                .fetch_all(&pool)
                .await
                .expect("read turn prompts");
        let event_texts: Vec<String> = sqlx::query_scalar::<_, String>(
            "SELECT coalesce(summary,'') || ' ' || coalesce(detail,'') FROM turn_events WHERE turn_id IN (SELECT id FROM turns WHERE owner_id=$1)",
        )
        .bind(&t1_owner)
        .fetch_all(&pool)
        .await
        .expect("read turn events");
        let payment_texts: Vec<String> = sqlx::query_scalar::<_, String>(
            "SELECT fields::text || ' ' || document FROM vault_payments WHERE owner_id=$1",
        )
        .bind(&t1_owner)
        .fetch_all(&pool)
        .await
        .expect("read payment rows");
        let activity_texts: Vec<String> = sqlx::query_scalar::<_, String>(
            "SELECT task || ' ' || reason FROM vault_activity WHERE owner_id=$1",
        )
        .bind(&t1_owner)
        .fetch_all(&pool)
        .await
        .expect("read vault activity");
        for text in turn_prompts
            .iter()
            .chain(event_texts.iter())
            .chain(payment_texts.iter())
            .chain(activity_texts.iter())
        {
            assert!(!text.contains(CODE), "code persisted in DB text: {text}");
        }
        for raw in &evidence_bodies {
            assert!(!raw.contains(CODE), "code echoed in response body: {raw}");
        }
    }
}
