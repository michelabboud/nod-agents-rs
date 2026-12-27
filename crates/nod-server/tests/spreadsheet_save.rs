//! HTTP contract for saving a spreadsheet from the web editor.

use axum::{
    Router,
    body::{Body, to_bytes},
    http::{Request, StatusCode, header},
};
use nod_server::artifacts::{read_artifact_bytes, read_row, store_upload};
use serde_json::Value;
use tower::ServiceExt;
use uuid::Uuid;

struct Fixture(std::path::PathBuf);

impl Drop for Fixture {
    fn drop(&mut self) {
        if let Err(error) = std::fs::remove_dir_all(&self.0) {
            eprintln!("Failed to remove {:?}: {error}", self.0);
        }
    }
}

async fn save(app: &Router, id: Uuid, files: &[&str]) -> (StatusCode, Value) {
    let mut body = String::new();
    for file in files {
        body.push_str("--nod\r\nContent-Disposition: form-data; name=\"file\"; filename=\"other.html\"\r\nContent-Type: text/html\r\n\r\n");
        body.push_str(file);
        body.push_str("\r\n");
    }
    body.push_str("--nod--\r\n");
    let response = app
        .clone()
        .oneshot(
            Request::put(format!("/api/artifacts/{id}"))
                .header(header::CONTENT_TYPE, "multipart/form-data; boundary=nod")
                .body(Body::from(body))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 16384).await.unwrap();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn spreadsheet_save_preserves_history_and_serializes_competing_edits() {
    let pool = sqlx::PgPool::connect(&std::env::var("TEST_DATABASE_URL").unwrap())
        .await
        .unwrap();
    let owner = format!("sheets-{}", Uuid::new_v4());
    nod_server::db::initialize_database(&pool, &owner)
        .await
        .unwrap();
    let root = std::env::temp_dir().join(&owner);
    std::fs::create_dir(&root).unwrap();
    let dir = Fixture(root);
    let mut state =
        nod_server::AppState::new(Some(pool.clone()), Default::default(), "dist/web".into());
    state.data_root.clone_from(&dir.0);
    state.owner_id.clone_from(&owner);
    let app = nod_server::router(state.clone());
    let file = store_upload(
        &pool,
        &dir.0,
        &owner,
        b"a,b",
        "budget.csv",
        Some("text/csv"),
    )
    .await
    .unwrap();
    let id = file.id;
    state.owner_id = Uuid::new_v4().to_string();
    assert_eq!(
        save(&nod_server::router(state), id, &["x"]).await.0,
        StatusCode::NOT_FOUND
    );
    for files in [&[""][..], &["x", "y"], &[]] {
        assert_eq!(save(&app, id, files).await.0, StatusCode::BAD_REQUEST);
    }
    let (status, same) = save(&app, id, &["a,b"]).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(same, serde_json::to_value(file).unwrap());
    let (left, right) = tokio::join!(save(&app, id, &["1,2"]), save(&app, id, &["3,4"]));
    let (winner, loser, expected) = if left.0 == StatusCode::OK {
        (left, right, "1,2")
    } else {
        (right, left, "3,4")
    };
    assert_eq!(winner.0, StatusCode::OK);
    assert_eq!(loser.0, StatusCode::CONFLICT);
    assert_eq!(save(&app, id, &["a,b"]).await.0, StatusCode::CONFLICT);
    let (_, saved) = winner;
    assert_eq!(saved["name"], "budget.csv");
    assert_eq!(saved["mimeType"], "text/csv");
    assert_eq!(saved["version"]["version"], 2);
    assert_eq!(saved["version"]["type"], "data");
    let latest = Uuid::parse_str(saved["id"].as_str().unwrap()).unwrap();
    let (first, bytes) = read_artifact_bytes(&pool, &dir.0, &owner, id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(bytes, b"a,b");
    assert!(first.expires_at.is_none());
    assert_eq!(first.artifact_version, Some(1));
    assert_eq!(
        saved["version"]["id"],
        first.artifact_group_id.unwrap().to_string()
    );
    assert_eq!(
        read_artifact_bytes(&pool, &dir.0, &owner, latest)
            .await
            .unwrap()
            .unwrap()
            .1,
        expected.as_bytes()
    );
    assert_eq!(
        save(&app, latest, &[expected]).await,
        (StatusCode::OK, saved.clone())
    );
    let thread_id = Uuid::new_v4();
    sqlx::query("INSERT INTO threads(id,owner_id,archived_at) VALUES($1,$2,now())")
        .bind(thread_id)
        .bind(&owner)
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("UPDATE artifacts SET thread_id=$1,source_path='budget.csv',artifact_title='Budget' WHERE id=$2")
        .bind(thread_id).bind(latest).execute(&pool).await.unwrap();
    let (status, third) = save(&app, latest, &["5,6"]).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(third["version"]["version"], 3);
    assert_eq!(third["version"]["title"], "Budget");
    let third_id = Uuid::parse_str(third["id"].as_str().unwrap()).unwrap();
    let row = read_row(&pool, &owner, third_id).await.unwrap().unwrap();
    assert_eq!(row.thread_id, Some(thread_id));
    assert_eq!(row.source_path.as_deref(), Some("budget.csv"));
    assert!(row.expires_at.is_none());
    assert_eq!(third["version"]["id"], saved["version"]["id"]);
    assert_eq!(
        read_row(&pool, &owner, latest)
            .await
            .unwrap()
            .unwrap()
            .artifact_version,
        Some(2)
    );
}
