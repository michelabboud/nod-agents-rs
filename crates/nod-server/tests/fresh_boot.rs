//! Fresh-database boot regression tests.
//!
//! Ignored by default: needs a Postgres reachable through
//! `TEST_DATABASE_URL` whose role may `CREATE DATABASE`. Run with:
//! `TEST_DATABASE_URL=postgresql://nod:nod-local@127.0.0.1:54329/nod cargo test -p nod-server --test fresh_boot -- --ignored`
//!
//! Unlike the other Tier 2 suites, which share one long-lived
//! database and migrate it by hand before constructing services,
//! these tests start from a genuinely empty database: the binary
//! test spawns `nod-server` the way production does, and the
//! companion test calls `initialize_database` directly. The
//! database named by `TEST_DATABASE_URL` is only used as the
//! connection template (via the `postgres` maintenance database);
//! every probe database created here carries the `nod_freshboot_`
//! prefix and is dropped afterwards.

use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use sqlx::postgres::PgPoolOptions;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use uuid::Uuid;

const DATABASE_PREFIX: &str = "nod_freshboot_";

struct TempDir(std::path::PathBuf);

impl Drop for TempDir {
    fn drop(&mut self) {
        if let Err(error) = std::fs::remove_dir_all(&self.0)
            && error.kind() != std::io::ErrorKind::NotFound
        {
            eprintln!(
                "could not remove test directory {}: {error}",
                self.0.display()
            );
        }
    }
}

/// Replace the database name in a connection URL, preserving any
/// query string.
fn with_database(url: &str, database: &str) -> String {
    let (head, query) = match url.split_once('?') {
        Some((head, query)) => (head, Some(query)),
        None => (url, None),
    };
    let authority_start = head.find("://").map(|index| index + 3).unwrap_or(0);
    let base = match head[authority_start..].find('/') {
        Some(offset) => &head[..authority_start + offset],
        None => head,
    };
    match query {
        Some(query) => format!("{base}/{database}?{query}"),
        None => format!("{base}/{database}"),
    }
}

fn fresh_database_name() -> String {
    let unique = Uuid::new_v4().simple().to_string();
    format!("{DATABASE_PREFIX}{}", &unique[..16])
}

fn guard_probe_name(name: &str) {
    assert!(
        name.starts_with(DATABASE_PREFIX)
            && name
                .chars()
                .all(|ch| ch.is_ascii_lowercase() || ch.is_ascii_digit() || ch == '_'),
        "refusing to touch non-probe database name {name:?}"
    );
}

async fn create_database(base_url: &str, name: &str) {
    guard_probe_name(name);
    let maintenance = with_database(base_url, "postgres");
    let pool = PgPoolOptions::new()
        .connect(&maintenance)
        .await
        .expect("connect to maintenance database");
    // `name` passed `guard_probe_name`: prefix plus lowercase,
    // digits, and underscores only, so it is safe as an identifier.
    let sql = format!("CREATE DATABASE \"{name}\"");
    sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
        .execute(&pool)
        .await
        .expect("create fresh probe database");
}

async fn drop_database(base_url: &str, name: &str) {
    guard_probe_name(name);
    let maintenance = with_database(base_url, "postgres");
    let pool = PgPoolOptions::new()
        .connect(&maintenance)
        .await
        .expect("connect to clean up the probe database");
    let sql = format!("DROP DATABASE IF EXISTS \"{name}\" WITH (FORCE)");
    sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
        .execute(&pool)
        .await
        .expect("drop the disposable probe database");
}

/// The tables/columns whose absence crashed fresh boot: services
/// composed at startup insert into / sweep these before serving.
async fn assert_schema_landed(pool: &sqlx::PgPool) -> Result<(), String> {
    for table in ["model_settings", "preferences"] {
        let (exists,): (bool,) = sqlx::query_as("SELECT to_regclass($1) IS NOT NULL")
            .bind(format!("public.{table}"))
            .fetch_one(pool)
            .await
            .map_err(|error| format!("check table {table}: {error}"))?;
        if !exists {
            return Err(format!("table {table} was not created"));
        }
    }
    let (rules,): (bool,) = sqlx::query_as(
        "SELECT EXISTS(SELECT 1 FROM information_schema.columns \
         WHERE table_schema='public' AND table_name='preferences' AND column_name='rules')",
    )
    .fetch_one(pool)
    .await
    .map_err(|error| format!("check preferences.rules: {error}"))?;
    if !rules {
        return Err("preferences.rules column was not created".to_string());
    }
    Ok(())
}

fn log_tail(path: &std::path::Path) -> String {
    let text = std::fs::read_to_string(path).unwrap_or_default();
    let tail: String = text
        .chars()
        .skip(text.chars().count().saturating_sub(4000))
        .collect();
    if tail.is_empty() {
        "(no server output captured)".to_string()
    } else {
        tail
    }
}

async fn health_ok(port: u16) -> bool {
    let mut stream = match tokio::net::TcpStream::connect(("127.0.0.1", port)).await {
        Ok(stream) => stream,
        Err(_) => return false,
    };
    if stream
        .write_all(b"GET /api/health HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n")
        .await
        .is_err()
    {
        return false;
    }
    let mut response = Vec::new();
    if tokio::time::timeout(Duration::from_secs(2), stream.read_to_end(&mut response))
        .await
        .is_err()
    {
        return false;
    }
    let text = String::from_utf8_lossy(&response);
    let Some((head, body)) = text.split_once("\r\n\r\n") else {
        return false;
    };
    head.lines()
        .next()
        .is_some_and(|line| line.contains(" 200 "))
        && serde_json::from_str::<serde_json::Value>(body)
            .is_ok_and(|value| value["ok"] == serde_json::json!(true))
}

/// Production boot against an empty database: migrations must run
/// before the services that assume their tables exist, and the DDL
/// sequence itself must be fresh-safe. Reaching health-ok with the
/// child still alive is the whole regression.
#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres that may CREATE DATABASE"]
async fn fresh_empty_database_boots_to_health_ok() {
    let base_url = std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL is set");
    let database = fresh_database_name();
    create_database(&base_url, &database).await;

    let temp = TempDir(
        std::env::temp_dir().join(format!("nod-freshboot-test-{}", Uuid::new_v4().simple())),
    );
    let data_root = temp.0.join("data");
    std::fs::create_dir_all(&data_root).expect("create scratch data root");
    let log_path = temp.0.join("server.log");
    let log_file = std::fs::File::create(&log_path).expect("create server log");
    let log_file_err = log_file.try_clone().expect("clone server log handle");

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind scratch port");
    let port = listener.local_addr().expect("scratch port").port();
    drop(listener);

    let probe_url = with_database(&base_url, &database);
    let mut child = Command::new(env!("CARGO_BIN_EXE_nod-server"))
        .current_dir(&temp.0)
        .env("DATABASE_URL", &probe_url)
        .env("PORT", port.to_string())
        .env("NOD_DATA_ROOT", &data_root)
        .env("NOD_WEB_ROOT", temp.0.join("missing-web-root"))
        .env_remove("NOD_VAULT_KEY")
        .env_remove("NOD_DESKTOP")
        .env_remove("NOD_DESKTOP_OWNER_ID")
        .env_remove("NOD_DESKTOP_AUTH_TOKEN")
        .env_remove("NOD_AUTH_TOKEN")
        .env_remove("NOD_PUBLIC_URL")
        .stdin(Stdio::null())
        .stdout(Stdio::from(log_file))
        .stderr(Stdio::from(log_file_err))
        .spawn()
        .expect("spawn nod-server against fresh database");

    let deadline = Instant::now() + Duration::from_secs(30);
    let boot: Result<(), String> = loop {
        match child.try_wait().expect("poll nod-server child") {
            Some(status) => {
                break Err(format!(
                    "nod-server exited before serving (status {status}); log tail:\n{}",
                    log_tail(&log_path)
                ));
            }
            None if health_ok(port).await => {
                // Health answered; the child must still be the
                // process serving it, not a lucky early exit.
                break match child.try_wait().expect("poll nod-server child") {
                    Some(status) => Err(format!(
                        "nod-server exited right after health (status {status}); \
                         log tail:\n{}",
                        log_tail(&log_path)
                    )),
                    None => Ok(()),
                };
            }
            None if Instant::now() >= deadline => {
                break Err(format!(
                    "nod-server did not reach health-ok within 30s; log tail:\n{}",
                    log_tail(&log_path)
                ));
            }
            None => tokio::time::sleep(Duration::from_millis(250)).await,
        }
    };

    let _ = child.kill();
    let _ = child.wait();

    let schema = match PgPoolOptions::new().connect(&probe_url).await {
        Ok(pool) => {
            let result = assert_schema_landed(&pool).await;
            drop(pool);
            result
        }
        Err(error) => Err(format!("connect to probe database: {error}")),
    };

    drop_database(&base_url, &database).await;

    if let Err(error) = boot {
        panic!("fresh-database boot failed: {error}");
    }
    if let Err(error) = schema {
        panic!("fresh-database boot served but schema is incomplete: {error}");
    }
}

/// Companion isolating the DDL-order defect: `initialize_database`
/// alone must succeed, twice, on a genuinely empty database.
#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres that may CREATE DATABASE"]
async fn initialize_database_twice_on_fresh_database() {
    let base_url = std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL is set");
    let database = fresh_database_name();
    create_database(&base_url, &database).await;

    let outcome: Result<(), String> = async {
        let url = with_database(&base_url, &database);
        let pool = PgPoolOptions::new()
            .connect(&url)
            .await
            .map_err(|error| format!("connect to fresh database: {error}"))?;
        let result = async {
            nod_server::db::initialize_database(&pool, "freshboot-test-owner")
                .await
                .map_err(|error| format!("first initialize_database: {error}"))?;
            nod_server::db::initialize_database(&pool, "freshboot-test-owner")
                .await
                .map_err(|error| format!("second initialize_database: {error}"))?;
            assert_schema_landed(&pool).await
        }
        .await;
        drop(pool);
        result
    }
    .await;

    drop_database(&base_url, &database).await;

    if let Err(error) = outcome {
        panic!("initialize_database on a fresh database failed: {error}");
    }
}

async fn initialized_probe<F, Fut>(test: F)
where
    F: FnOnce(sqlx::PgPool) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = ()> + Send + 'static,
{
    let base_url = std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL is set");
    let database = fresh_database_name();
    create_database(&base_url, &database).await;
    let url = with_database(&base_url, &database);
    let result = tokio::spawn(async move {
        let pool = PgPoolOptions::new()
            .connect(&url)
            .await
            .expect("connect to probe");
        nod_server::db::initialize_database(&pool, "brief-probe")
            .await
            .expect("initialize probe");
        test(pool).await;
    })
    .await;
    drop_database(&base_url, &database).await;
    result.expect("database probe");
}

async fn seed_legacy_message(pool: &sqlx::PgPool) -> Uuid {
    let thread_id = Uuid::new_v4();
    sqlx::query("INSERT INTO threads(id, owner_id) VALUES($1, 'legacy-owner')")
        .bind(thread_id)
        .execute(pool)
        .await
        .expect("insert legacy thread");
    sqlx::query(
        "INSERT INTO messages(id, owner_id, thread_id, role, text) VALUES($1, 'legacy-owner', $2, 'user', 'hi')",
    )
    .bind(Uuid::new_v4())
    .bind(thread_id)
    .execute(pool)
    .await
    .expect("insert legacy message");
    thread_id
}

async fn reset_brief_marker(pool: &sqlx::PgPool) {
    sqlx::query("DELETE FROM schema_migrations WHERE name = 'first_briefs_seed_v1'")
        .execute(pool)
        .await
        .expect("remove the marker from the disposable probe");
}

async fn brief_marker(pool: &sqlx::PgPool) -> bool {
    sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM schema_migrations WHERE name = 'first_briefs_seed_v1')",
    )
    .fetch_one(pool)
    .await
    .expect("read brief migration marker")
}

async fn brief_owners(pool: &sqlx::PgPool) -> Vec<String> {
    sqlx::query_scalar("SELECT owner_id FROM first_briefs ORDER BY owner_id")
        .fetch_all(pool)
        .await
        .expect("read brief owners")
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres that may CREATE DATABASE"]
async fn other_schema_does_not_break_approval_upgrade() {
    initialized_probe(|pool| async move {
        seed_legacy_message(&pool).await;
        sqlx::raw_sql(
            "CREATE SCHEMA other;
             CREATE TABLE other.messages (approval_answer jsonb);
             ALTER TABLE messages ALTER COLUMN approval_answer TYPE jsonb USING to_jsonb(approval_answer);
             UPDATE messages SET approval_answer = 'false'::jsonb;",
        )
        .execute(&pool)
        .await
        .unwrap();
        nod_server::db::initialize_database(&pool, "brief-probe").await.unwrap();
        let answer: bool = sqlx::query_scalar("SELECT approval_answer FROM messages")
            .fetch_one(&pool).await.unwrap();
        assert!(!answer);
        sqlx::query("INSERT INTO other.messages VALUES ('{}'::jsonb)")
            .execute(&pool).await.unwrap();
    }).await;
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres that may CREATE DATABASE"]
async fn other_schema_does_not_mask_archive_upgrade() {
    initialized_probe(|pool| async move {
        sqlx::raw_sql(
            "CREATE SCHEMA other;
             ALTER TABLE private_objects SET SCHEMA other;
             CREATE TABLE private_objects (
                owner_id text NOT NULL, object_key text NOT NULL, version text NOT NULL,
                bytes bytea NOT NULL, PRIMARY KEY (owner_id, object_key)
             );
             INSERT INTO private_objects VALUES ('owner', 'archive', 'v1', 'content');",
        )
        .execute(&pool)
        .await
        .unwrap();
        nod_server::db::initialize_database(&pool, "brief-probe")
            .await
            .unwrap();
        let upgraded: bool = sqlx::query_scalar(
            "SELECT created_at IS NOT NULL AND bytes = 'content'::bytea FROM private_objects",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert!(upgraded);
    })
    .await;
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres that may CREATE DATABASE"]
async fn established_unmarked_first_briefs_preserves_rows_without_backfill() {
    initialized_probe(|pool| async move {
        seed_legacy_message(&pool).await;
        sqlx::query("INSERT INTO first_briefs(owner_id, created_at) VALUES('brief-already-sent', '2021-01-01T00:00:00Z')")
            .execute(&pool)
            .await
            .expect("record historical brief");
        reset_brief_marker(&pool).await;

        nod_server::db::initialize_database(&pool, "brief-probe").await.expect("upgrade");
        assert!(brief_marker(&pool).await);
        assert_eq!(brief_owners(&pool).await, ["brief-already-sent"]);
        let preserved: bool = sqlx::query_scalar("SELECT created_at = '2021-01-01T00:00:00Z' FROM first_briefs")
            .fetch_one(&pool)
            .await
            .expect("read historical timestamp");
        assert!(preserved);
    }).await;
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres that may CREATE DATABASE"]
async fn absent_first_briefs_table_is_backfilled_once() {
    initialized_probe(|pool| async move {
        seed_legacy_message(&pool).await;
        reset_brief_marker(&pool).await;
        sqlx::query("DROP TABLE first_briefs")
            .execute(&pool)
            .await
            .expect("simulate pre-table schema");

        nod_server::db::initialize_database(&pool, "brief-probe")
            .await
            .expect("upgrade");
        assert!(brief_marker(&pool).await);
        assert_eq!(brief_owners(&pool).await, ["legacy-owner"]);

        sqlx::query("DELETE FROM first_briefs")
            .execute(&pool)
            .await
            .expect("clear probe rows");
        nod_server::db::initialize_database(&pool, "brief-probe")
            .await
            .expect("restart");
        assert!(brief_owners(&pool).await.is_empty());
    })
    .await;
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres that may CREATE DATABASE"]
async fn interrupted_first_briefs_seed_rolls_back_table_and_retries() {
    initialized_probe(|pool| async move {
        seed_legacy_message(&pool).await;
        reset_brief_marker(&pool).await;
        sqlx::query("DROP TABLE first_briefs").execute(&pool).await.expect("simulate pre-table schema");
        sqlx::query(
            "ALTER TABLE schema_migrations ADD CONSTRAINT interrupt_seed_marker CHECK (name <> 'first_briefs_seed_v1')",
        )
        .execute(&pool)
        .await
        .expect("inject a failure after the backfill");

        let error = nod_server::db::initialize_database(&pool, "brief-probe").await.expect_err("marker write fails");
        assert_eq!(error.as_database_error().and_then(|err| err.constraint()), Some("interrupt_seed_marker"));
        let table_exists: bool = sqlx::query_scalar("SELECT to_regclass('first_briefs') IS NOT NULL")
            .fetch_one(&pool)
            .await
            .expect("check rolled-back table creation");
        assert!(!table_exists);
        assert!(!brief_marker(&pool).await);

        sqlx::query("ALTER TABLE schema_migrations DROP CONSTRAINT interrupt_seed_marker")
            .execute(&pool)
            .await
            .expect("allow marker again");
        nod_server::db::initialize_database(&pool, "brief-probe").await.expect("retry upgrade");
        assert!(brief_marker(&pool).await);
        assert_eq!(brief_owners(&pool).await, ["legacy-owner"]);
    }).await;
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres whose role may create event triggers"]
async fn failed_turn_trigger_replacement_keeps_the_old_trigger() {
    initialized_probe(|pool| async move {
        let thread_id = seed_legacy_message(&pool).await;
        sqlx::raw_sql(
            "CREATE FUNCTION interrupt_trigger_replacement() RETURNS event_trigger LANGUAGE plpgsql AS $$
                 BEGIN RAISE EXCEPTION 'interrupted trigger replacement'; END
             $$;
             CREATE EVENT TRIGGER interrupt_trigger_replacement ON ddl_command_start
             WHEN TAG IN ('CREATE TRIGGER') EXECUTE FUNCTION interrupt_trigger_replacement()",
        )
        .execute(&pool)
        .await
        .expect("interrupt trigger installation after the drop");
        let error = nod_server::db::initialize_database(&pool, "brief-probe").await.expect_err("trigger replacement fails");
        assert!(error.to_string().contains("interrupted trigger replacement"), "{error}");
        let session_id: Uuid = sqlx::query_scalar(
            "INSERT INTO turns(id, owner_id, thread_id, source, prompt) \
             VALUES($1, 'legacy-owner', $2, 'user', 'session filled by trigger') RETURNING session_id",
        )
        .bind(Uuid::new_v4())
        .bind(thread_id)
        .fetch_one(&pool)
        .await
        .expect("old trigger is still present");
        assert_eq!(session_id, thread_id);
    }).await;
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres that may CREATE DATABASE"]
async fn create_audio_reports_unsaved_audio_when_commit_definitely_rolls_back() {
    use nod_ports::speech::{
        GeneratedAudio, SpeechAudioInput, SpeechProvider, SpeechProviderError,
        SpeechSynthesisOptions, SpeechUsageReporter,
    };
    use nod_runtime::tools::{ToolDispatch, ToolDispatchContext};
    use nod_server::{speech, thread};
    use std::sync::Arc;
    use tokio_util::sync::CancellationToken;

    struct FixedSpeech;
    #[async_trait::async_trait]
    impl SpeechProvider for FixedSpeech {
        fn id(&self) -> &str {
            "fixture"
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
            Ok(GeneratedAudio {
                bytes: b"audio fixture".to_vec(),
                mime_type: "audio/mpeg".to_string(),
                file_name: "speech.mp3".to_string(),
            })
        }
        async fn transcribe(
            &self,
            _: SpeechAudioInput,
            _: CancellationToken,
            _: Option<SpeechUsageReporter>,
        ) -> Result<String, SpeechProviderError> {
            Err(SpeechProviderError::message("transcription is unused"))
        }
    }

    initialized_probe(|pool| async move {
        let owner = "audio-commit-probe";
        let temp = TempDir(std::env::temp_dir().join(format!("nod-audio-commit-{}", Uuid::new_v4())));
        let source = thread::submit_user_message(&pool, owner, "Read this aloud", None, None, 0)
            .await.expect("submit");
        let claimed = thread::claim_turns(&pool, owner, source.thread_id)
            .await.expect("claim").remove(0);
        sqlx::raw_sql(
            "CREATE FUNCTION interrupt_audio_commit() RETURNS trigger LANGUAGE plpgsql AS $$
                 BEGIN RAISE EXCEPTION 'audio commit failure' USING ERRCODE = '23514'; END
             $$;
             CREATE CONSTRAINT TRIGGER interrupt_audio_commit AFTER INSERT ON messages
             DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (NEW.role = 'assistant')
             EXECUTE FUNCTION interrupt_audio_commit()",
        )
        .execute(&pool).await.expect("force failure at commit after successful insert");
        let speech = Arc::new(FixedSpeech);
        let built = thread::build_tool_registry_with_services(
            &pool, owner, None, None, None, None, None, None, None, temp.0.join("workspaces"), None,
            thread::RuntimeToolServices {
                speech: Some(Arc::new(speech::SpeechService::new(speech::SpeechRouter::new(
                    speech.clone(), speech.clone(), speech.clone(), speech,
                )))),
                ..Default::default()
            },
        ).await.expect("compose production tool registry");
        let outcome = built.registry.dispatch(
            &nod_ports::ToolCall {
                id: "speak".to_string(),
                name: "create_audio".to_string(),
                arguments: serde_json::json!({"text": "speech fixture"}),
            },
            &ToolDispatchContext {
                scheduled_run: false,
                turn_id: claimed.id,
                thread_id: claimed.thread_id,
                session_id: claimed.session_id,
                fence_token: claimed.fence_token,
                cancel: CancellationToken::new(),
                is_delegate_child: false,
            },
        ).await;
        assert!(matches!(outcome, ToolDispatch::FailedAfterWrite(text) if text.contains("The audio was generated but was not saved.")));
        let messages: i64 = sqlx::query_scalar("SELECT count(*) FROM messages WHERE owner_id = $1 AND role = 'assistant'")
            .bind(owner).fetch_one(&pool).await.expect("read committed rows");
        assert_eq!(messages, 0, "the deferred failure happens at COMMIT");
        let artifacts: i64 = sqlx::query_scalar("SELECT count(*) FROM artifacts WHERE owner_id=$1")
            .bind(owner).fetch_one(&pool).await.expect("read committed artifact rows");
        assert_eq!(artifacts, 0);
        let artifact_dir = nod_server::artifacts::owner_directory(&temp.0, owner);
        assert!(std::fs::read_dir(artifact_dir).expect("read artifact directory").next().is_none());
    }).await;
}
