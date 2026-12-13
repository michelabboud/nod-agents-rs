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
    let Ok(pool) = PgPoolOptions::new().connect(&maintenance).await else {
        return;
    };
    let sql = format!("DROP DATABASE IF EXISTS \"{name}\" WITH (FORCE)");
    let _ = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
        .execute(&pool)
        .await;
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

    let temp = std::env::temp_dir().join(format!("nod-freshboot-test-{}", Uuid::new_v4().simple()));
    let data_root = temp.join("data");
    std::fs::create_dir_all(&data_root).expect("create scratch data root");
    let log_path = temp.join("server.log");
    let log_file = std::fs::File::create(&log_path).expect("create server log");
    let log_file_err = log_file.try_clone().expect("clone server log handle");

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind scratch port");
    let port = listener.local_addr().expect("scratch port").port();
    drop(listener);

    let probe_url = with_database(&base_url, &database);
    let mut child = Command::new(env!("CARGO_BIN_EXE_nod-server"))
        .current_dir(&temp)
        .env("DATABASE_URL", &probe_url)
        .env("PORT", port.to_string())
        .env("NOD_DATA_ROOT", &data_root)
        .env("NOD_WEB_ROOT", temp.join("missing-web-root"))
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
    let _ = std::fs::remove_dir_all(&temp);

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

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres that may CREATE DATABASE"]
async fn first_briefs_seed_runs_once_even_if_cleared() {
    let base_url = std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL is set");
    let database = fresh_database_name();
    create_database(&base_url, &database).await;

    let outcome: Result<(), String> = async {
        let url = with_database(&base_url, &database);
        let pool = PgPoolOptions::new()
            .connect(&url)
            .await
            .map_err(|error| format!("connect to fresh database: {error}"))?;
        let result: Result<(), String> = async {
            nod_server::db::initialize_database(&pool, "seed-once-owner")
                .await
                .map_err(|error| format!("first initialize_database: {error}"))?;
            let (recorded,): (bool,) = sqlx::query_as(
                "SELECT EXISTS(SELECT 1 FROM schema_migrations WHERE name = 'first_briefs_seed_v1')",
            )
            .fetch_one(&pool)
            .await
            .map_err(|e| format!("check schema_migrations: {e}"))?;
            if !recorded {
                return Err("expected first_briefs_seed_v1 migration recorded".to_string());
            }
            // Simulate an existing pre-migration database where messages exist
            // and `first_briefs_seed_v1` has not completed yet.
            let thread_id = Uuid::new_v4();
            let msg_id = Uuid::new_v4();
            sqlx::query("DELETE FROM schema_migrations WHERE name = 'first_briefs_seed_v1'")
                .execute(&pool)
                .await
                .map_err(|e| format!("reset migration marker: {e}"))?;
            sqlx::query("INSERT INTO threads(id, owner_id) VALUES($1, 'legacy-owner')")
                .bind(thread_id)
                .execute(&pool)
                .await
                .map_err(|e| format!("insert legacy thread: {e}"))?;
            sqlx::query(
                "INSERT INTO messages(id, owner_id, thread_id, role, text) VALUES($1, 'legacy-owner', $2, 'user', 'hi')",
            )
            .bind(msg_id)
            .bind(thread_id)
            .execute(&pool)
            .await
            .map_err(|e| format!("insert legacy message: {e}"))?;

            nod_server::db::initialize_database(&pool, "seed-once-owner")
                .await
                .map_err(|error| format!("backfill initialize_database: {error}"))?;
            let (seeded_count,): (i64,) =
                sqlx::query_as("SELECT count(*) FROM first_briefs WHERE owner_id = 'legacy-owner'")
                    .fetch_one(&pool)
                    .await
                    .map_err(|e| format!("count first_briefs: {e}"))?;
            if seeded_count != 1 {
                return Err(format!(
                    "expected legacy-owner backfilled into first_briefs, got {seeded_count}"
                ));
            }
            // Clear first_briefs and re-run startup: migration marker must prevent re-seeding.
            sqlx::query("DELETE FROM first_briefs")
                .execute(&pool)
                .await
                .map_err(|e| format!("clear first_briefs: {e}"))?;
            nod_server::db::initialize_database(&pool, "seed-once-owner")
                .await
                .map_err(|error| format!("second initialize_database: {error}"))?;
            let (after_count,): (i64,) = sqlx::query_as("SELECT count(*) FROM first_briefs")
                .fetch_one(&pool)
                .await
                .map_err(|e| format!("recount first_briefs: {e}"))?;
            if after_count != 0 {
                return Err(format!(
                    "expected cleared first_briefs to remain empty on reboot, got {after_count}"
                ));
            }
            Ok(())
        }
        .await;
        drop(pool);
        result
    }
    .await;

    drop_database(&base_url, &database).await;
    if let Err(error) = outcome {
        panic!("first_briefs seed-once check failed: {error}");
    }
}
