use super::*;
use crate::{chat_verification, db, payments, vault};

const CODE: &str = "739";

fn channel_fixture(pool: &PgPool, owner: &str) -> (AppState, BTreeMap<String, String>, String) {
    let account_id = (Uuid::new_v4().as_u128() as u64 >> 2).to_string();
    let env = BTreeMap::from([
        ("TELEGRAM_ENABLED".into(), "true".into()),
        ("TELEGRAM_BOT_TOKEN".into(), format!("{account_id}:test")),
        ("TELEGRAM_ALLOWED_USER_ID".into(), "999".into()),
        (
            "TELEGRAM_WEBHOOK_SECRET_TOKEN".into(),
            "fixture-webhook-secret".into(),
        ),
    ]);
    let mut state = AppState::new(
        Some(pool.clone()),
        nod_shared::Configuration::default(),
        "dist/web".into(),
    );
    state.owner_id = owner.into();
    state.channel_settings = Some(Arc::new(
        ChannelSettings::new(
            pool.clone(),
            owner.into(),
            None,
            Arc::new(nod_providers::ChatSdkSetupVerifier::new()),
            BTreeMap::new(),
            Arc::new(crate::channel_settings::RebuildingApplyHook::new()),
            None,
        )
        .unwrap(),
    ));
    (state, env, account_id)
}

fn telegram_message(env: &BTreeMap<String, String>, message_id: i64, text: &str) -> InboundMessage {
    let config = TelegramConfig::from_environment(env).unwrap().unwrap();
    let update = json!({ "message": {
        "message_id": message_id,
        "from": { "id": 999, "is_bot": false, "first_name": "Test" },
        "chat": { "id": 999, "type": "private" },
        "date": 1735689600,
        "text": text
    }});
    let NormalizedUpdate::Message(message) = normalize_telegram_update(&config, &update) else {
        panic!("expected a normalized Telegram message");
    };
    message
}

async fn database_fixture() -> (AppState, BTreeMap<String, String>, String) {
    let url = std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL is set");
    let pool = sqlx::postgres::PgPoolOptions::new()
        .acquire_timeout(Duration::from_secs(5))
        .connect(&url)
        .await
        .expect("connect to disposable Postgres");
    let owner = format!("channel-verification-{}", Uuid::new_v4());
    db::initialize_database(&pool, &owner).await.unwrap();
    channel_fixture(&pool, &owner)
}

async fn pending_payment(state: &mut AppState, channel: &str) -> Uuid {
    let pool = state.pool.as_ref().unwrap();
    let owner = &state.owner_id;
    let keys = Arc::new(vault::CheckedKeyStore::new(
        Arc::new(vault::EnvKeyStore {
            value: Some("BwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwc=".into()),
        }),
        pool.clone(),
        owner.clone(),
    ));
    state.vault_keys = Some(keys.clone());
    state.payments = Some(Arc::new(payments::Payments::new(
        pool.clone(),
        owner.clone(),
        Some(keys),
        Arc::new(payments::ComputerPaymentBrowser::new(None)),
        Arc::new(payments::DeterministicPaymentPresenter),
        Arc::new(payments::PaymentResumeAdapter::new(owner.clone())),
        Arc::new(payments::NoopAnalytics),
    )));

    let thread_id = thread::active_thread(pool, owner).await.unwrap();
    let turn_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO turns(id, owner_id, thread_id, source, prompt, status, waiting_reason, started_at, channel) \
         VALUES($1,$2,$3,'user','Pay the invoice','waiting','credentials',now(),$4)",
    )
    .bind(turn_id)
    .bind(owner)
    .bind(thread_id)
    .bind(channel)
    .execute(pool)
    .await
    .unwrap();
    // A missing card exercises the accept leg and its masked receipt without browser I/O.
    sqlx::query(
        "INSERT INTO vault_payments(id, owner_id, thread_id, turn_id, origin, amount_minor, currency, card_id, fields, document, destinations, status) \
         VALUES($1,$2,$3,$4,'https://shop.example.test',4320,'EUR','missing-card', \
         '{}'::jsonb,'Pay the invoice','{}'::jsonb,'pending')",
    )
    .bind(Uuid::new_v4())
    .bind(owner)
    .bind(thread_id)
    .bind(turn_id)
    .execute(pool)
    .await
    .unwrap();
    turn_id
}

#[tokio::test]
async fn unlinked_whatsapp_verification_never_attempts_inbox_write() {
    let pool = sqlx::postgres::PgPoolOptions::new()
        .connect_lazy("postgresql://localhost/nod")
        .unwrap();
    pool.close().await;
    let (state, _, _) = channel_fixture(&pool, "unlinked-channel-verification-test");
    let drain = ChannelDrain::from_state(&state).unwrap();
    let message = InboundMessage {
        provider: ChannelProvider::Whatsapp,
        account_id: "101".into(),
        sender_id: "4915112345678".into(),
        thread_id: "whatsapp:4915112345678".into(),
        provider_message_id: "wamid.unlinked-test".into(),
        reply_to_provider_id: None,
        text: format!("CVV {CODE}"),
        attachments: Vec::new(),
        sent_at_secs: 1735689600,
    };
    drain
        .accept_message(&BTreeMap::new(), &message)
        .await
        .expect("unlinked codes are dropped before a connection is acquired");
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn telegram_verification_masks_inbox_and_message_without_a_new_turn() {
    let (mut state, env, account_id) = database_fixture().await;
    let channel = conversation_channel(ChannelProvider::Telegram, &account_id, "999");
    let payment_turn = pending_payment(&mut state, &channel).await;
    let drain = ChannelDrain::from_state(&state).unwrap();
    let message = telegram_message(&env, 17, CODE);
    for _ in 0..2 {
        drain.accept_message(&env, &message).await.unwrap();
    }

    let (inbox, text, display_text, existing_turn, inbox_turn, attempts): (
        String,
        String,
        String,
        Uuid,
        Option<Uuid>,
        i64,
    ) = sqlx::query_as(
        "SELECT i.text, m.text, m.display_text, m.turn_id, i.turn_id, \
                (SELECT count(*) FROM chat_verification_submissions s WHERE s.message_id=m.id) \
         FROM channel_inbox i JOIN messages m ON m.id=i.message_id WHERE i.source_id=$1",
    )
    .bind(message.source_id())
    .fetch_one(&drain.pool)
    .await
    .unwrap();
    assert_eq!(inbox, chat_verification::MASKED_TEXT);
    assert_eq!(text, chat_verification::MASKED_TEXT);
    assert_eq!(display_text, chat_verification::MASKED_TEXT);
    assert_eq!(existing_turn, payment_turn);
    assert_eq!(inbox_turn, None);
    assert_eq!(attempts, 1);
    let turns: Vec<Uuid> = sqlx::query_scalar("SELECT id FROM turns WHERE owner_id=$1")
        .bind(&state.owner_id)
        .fetch_all(&drain.pool)
        .await
        .unwrap();
    assert_eq!(turns, vec![payment_turn]);
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn telegram_verification_refusal_queues_code_free_reply_once() {
    let (mut state, env, _) = database_fixture().await;
    // A waiting request in web chat must never be accepted from Telegram.
    pending_payment(&mut state, "web").await;
    let drain = ChannelDrain::from_state(&state).unwrap();
    let message = telegram_message(&env, 18, &format!("security code is {CODE}"));
    for _ in 0..2 {
        drain.accept_message(&env, &message).await.unwrap();
    }

    let replies: Vec<(String, String, Option<Uuid>, Value)> = sqlx::query_as(
        "SELECT i.text, m.text, m.turn_id, o.presentation FROM channel_inbox i \
         JOIN channel_outbox o ON o.source_id=i.source_id JOIN messages m ON m.id=o.message_id \
         WHERE i.source_id=$1 AND i.state='discarded' AND o.state='pending'",
    )
    .bind(message.source_id())
    .fetch_all(&drain.pool)
    .await
    .unwrap();
    let [(inbox, reply, turn, presentation)] = replies.as_slice() else {
        panic!("expected one refusal reply");
    };
    assert!(inbox.is_empty());
    assert!(!reply.is_empty());
    assert!(!reply.contains(CODE));
    assert!(turn.is_none());
    assert_eq!(*presentation, json!({"kind": "verification_refused"}));
    let user_rows: i64 =
        sqlx::query_scalar("SELECT count(*) FROM messages WHERE owner_id=$1 AND role='user'")
            .bind(&state.owner_id)
            .fetch_one(&drain.pool)
            .await
            .unwrap();
    assert_eq!(user_rows, 0);
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn telegram_ordinary_numeric_prose_is_submitted_verbatim() {
    let (state, env, _) = database_fixture().await;
    let drain = ChannelDrain::from_state(&state).unwrap();
    let text = "Compare invoice 1200\nwith the previous invoice.";
    let message = telegram_message(&env, 19, text);
    drain.accept_message(&env, &message).await.unwrap();

    let row: (String, String, String) = sqlx::query_as(
        "SELECT i.text, m.text, t.prompt FROM channel_inbox i \
         JOIN messages m ON m.id=i.message_id JOIN turns t ON t.id=i.turn_id \
         WHERE i.source_id=$1 AND i.state='submitted'",
    )
    .bind(message.source_id())
    .fetch_one(&drain.pool)
    .await
    .unwrap();
    assert_eq!(row, (text.into(), text.into(), text.into()));
}
