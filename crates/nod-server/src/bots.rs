//! Bots Phase 1 (Plan 06 slice 6E; port of upstream
//! `src/server/bots.ts`): the `bots` table CRUD store and the
//! `/api/bots` routes. A bot is a named helper with its own chat
//! (messages/turns carry `bot_id`), model choice, and workspace uid.
//!
//! Slice scope: schema-driven CRUD, name/uid uniqueness, avatar
//! validation/retention, greeting insertion, and bot archival on
//! delete. Session isolation (bot turns run under `session_id =
//! bot.id`), memory write-ownership, channel non-leakage, and bot
//! retirement cleanup are slice 6F; workspace uid enforcement and
//! the runtime `bots` tool are slice 6G.

use axum::{
    Json,
    extract::{Path, Query, State},
    http::StatusCode,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sqlx::{PgConnection, PgPool, Row};
use time::OffsetDateTime;
use uuid::Uuid;

use nod_shared::{
    BOT_INSTRUCTIONS_LIMIT, BOT_JOB_LIMIT, BOT_NAME_LIMIT, Bot, BotLastMessage, BotLatestReply,
    BotStatus, ModelSelection as SharedModelSelection, avatar_upload_id, bot_name, is_clay_avatar,
    pick_bot_clay_avatar,
};

use crate::{ApiError, ApiResult, AppState};

/// Question preview cap on a bot card (upstream `line(question, 400)`).
pub const BOT_QUESTION_LIMIT: usize = 400;
/// Last-message preview cap on a bot card (upstream `line(text, 200)`).
pub const BOT_LAST_MESSAGE_LIMIT: usize = 200;
/// Bot chat history page size (upstream message page size 60).
pub const BOT_MESSAGES_PAGE: usize = 60;

/// Errors from the bot store, mapped to API responses by handlers.
#[derive(Debug)]
pub enum BotError {
    BadRequest(String),
    /// Message plus wire `code` (upstream `bot_name_in_use`).
    Conflict(String, String),
    NotFound(String),
    Db(sqlx::Error),
}

impl From<sqlx::Error> for BotError {
    fn from(error: sqlx::Error) -> Self {
        BotError::Db(error)
    }
}

impl BotError {
    fn into_api(self) -> ApiError {
        match self {
            BotError::BadRequest(message) => ApiError::new(StatusCode::BAD_REQUEST, &message),
            BotError::Conflict(message, code) => {
                ApiError::with_code(StatusCode::CONFLICT, &message, &code)
            }
            BotError::NotFound(message) => ApiError::new(StatusCode::NOT_FOUND, &message),
            BotError::Db(error) => ApiError::internal("bots", error),
        }
    }
}

fn bad_request(message: &str) -> BotError {
    BotError::BadRequest(message.to_string())
}

/// Collapse whitespace runs and cap at `limit` chars with an ellipsis
/// (upstream `line`).
fn line(text: &str, limit: usize) -> String {
    let flat = text.split_whitespace().collect::<Vec<_>>().join(" ");
    let count = flat.chars().count();
    if count > limit {
        let kept: String = flat.chars().take(limit.saturating_sub(1)).collect();
        format!("{kept}…")
    } else {
        flat
    }
}

fn status_of(status: Option<&str>) -> BotStatus {
    match status {
        Some("queued" | "running") => BotStatus::Working,
        Some("waiting") => BotStatus::NeedsYou,
        Some("failed") => BotStatus::Failed,
        _ => BotStatus::Idle,
    }
}

/// Whether an avatar string is one of the accepted shapes (upstream
/// `botAvatarSchema`): `""`, a clay avatar id, one emoji, or
/// `/api/artifacts/<uuid>`.
pub fn is_valid_bot_avatar(value: &str) -> bool {
    value.is_empty()
        || is_clay_avatar(value)
        || crate::thread::is_message_reaction(value)
        || avatar_upload_id(value).is_some_and(|id| Uuid::parse_str(id).is_ok())
}

/// The profile fields of a bot creation (upstream `create` profile).
#[derive(Debug, Clone, Default)]
pub struct BotProfile {
    pub name: String,
    pub job: String,
    pub instructions: String,
    pub greeting: String,
    pub avatar: Option<String>,
    pub model: Option<crate::models::Selection>,
}

/// The fields of a bot update (upstream `botChange`).
#[derive(Debug, Clone, Default)]
pub struct BotChange {
    pub name: Option<String>,
    pub job: Option<String>,
    pub instructions: Option<String>,
    pub avatar: Option<String>,
    pub model: Option<crate::models::Selection>,
}

fn shared_model(value: &Value) -> SharedModelSelection {
    SharedModelSelection {
        connection_id: value
            .get("connectionId")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string(),
        model_id: value
            .get("modelId")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string(),
        effort: value
            .get("effort")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string(),
    }
}

/// List the owner's active bots (optionally one by id), each with its
/// latest-turn status, waiting question, last message, and latest
/// assistant reply (upstream `list`).
pub async fn list_bots(
    pool: &PgPool,
    owner_id: &str,
    id: Option<Uuid>,
) -> Result<Vec<Bot>, sqlx::Error> {
    let active = crate::history::active_thread_sql("m");
    let sql = format!(
        "SELECT b.id,b.name,b.job,b.instructions,b.avatar,b.model,b.created_at,\
         t.status,q.text AS question,\
         last.role AS last_role,last.text AS last_text,last.created_at AS last_at,\
         latest.id AS latest_id,latest.created_at AS latest_at \
       FROM bots b \
       LEFT JOIN LATERAL (SELECT u.id,u.status FROM turns u WHERE u.owner_id=b.owner_id AND u.bot_id=b.id \
         ORDER BY u.created_at DESC,u.id DESC LIMIT 1) t ON true \
       LEFT JOIN LATERAL (SELECT m.text FROM messages m WHERE t.status='waiting' AND m.owner_id=b.owner_id \
         AND m.turn_id=t.id AND m.role='assistant' AND m.hidden_at IS NULL AND m.text<>'' \
         ORDER BY m.created_at DESC,m.id DESC LIMIT 1) q ON true \
       LEFT JOIN LATERAL (SELECT m.role,m.text,m.created_at FROM messages m WHERE m.owner_id=b.owner_id AND m.bot_id=b.id \
         AND m.hidden_at IS NULL AND m.text<>'' AND {active} \
         ORDER BY m.created_at DESC,m.id DESC LIMIT 1) last ON true \
       LEFT JOIN LATERAL (SELECT m.id,m.created_at FROM messages m WHERE m.owner_id=b.owner_id AND m.bot_id=b.id \
         AND m.role='assistant' AND m.hidden_at IS NULL AND {active} \
         ORDER BY m.created_at DESC,m.id DESC LIMIT 1) latest ON true \
       WHERE b.owner_id=$1 AND b.archived_at IS NULL AND ($2::uuid IS NULL OR b.id=$2) \
       ORDER BY COALESCE(last.created_at,b.created_at) DESC,b.id"
    );
    let rows = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
        .bind(owner_id)
        .bind(id)
        .fetch_all(pool)
        .await?;
    Ok(rows
        .iter()
        .map(|row| {
            let status = status_of(
                row.try_get::<Option<String>, _>("status")
                    .ok()
                    .flatten()
                    .as_deref(),
            );
            let question = if status == BotStatus::NeedsYou {
                row.try_get::<Option<String>, _>("question")
                    .ok()
                    .flatten()
                    .filter(|text| !text.is_empty())
                    .map(|text| line(&text, BOT_QUESTION_LIMIT))
            } else {
                None
            };
            let created_at: OffsetDateTime = row
                .try_get("created_at")
                .unwrap_or(OffsetDateTime::UNIX_EPOCH);
            let last_message = row
                .try_get::<Option<String>, _>("last_text")
                .ok()
                .flatten()
                .filter(|text| !text.is_empty())
                .map(|text| {
                    let at: Option<OffsetDateTime> = row.try_get("last_at").ok().flatten();
                    BotLastMessage {
                        from: if row
                            .try_get::<Option<String>, _>("last_role")
                            .ok()
                            .flatten()
                            .as_deref()
                            == Some("user")
                        {
                            "owner".to_string()
                        } else {
                            "bot".to_string()
                        },
                        text: line(&text, BOT_LAST_MESSAGE_LIMIT),
                        at: crate::vault::iso_millis(at.unwrap_or(created_at)),
                    }
                });
            let latest_reply = match (
                row.try_get::<Option<Uuid>, _>("latest_id").ok().flatten(),
                row.try_get::<Option<OffsetDateTime>, _>("latest_at")
                    .ok()
                    .flatten(),
            ) {
                (Some(latest_id), Some(latest_at)) => Some(BotLatestReply {
                    id: latest_id.to_string(),
                    at: crate::vault::iso_millis(latest_at),
                }),
                _ => None,
            };
            Bot {
                id: row
                    .try_get::<Uuid, _>("id")
                    .map(|id| id.to_string())
                    .unwrap_or_default(),
                name: row.try_get("name").unwrap_or_default(),
                job: row.try_get("job").unwrap_or_default(),
                instructions: row.try_get("instructions").unwrap_or_default(),
                avatar: row.try_get("avatar").unwrap_or_default(),
                model: shared_model(&row.try_get::<Value, _>("model").unwrap_or(Value::Null)),
                created_at: crate::vault::iso_millis(created_at),
                status,
                question,
                last_message,
                latest_reply,
            }
        })
        .collect())
}

/// Fetch one active bot or `None` (the 404 decision stays with callers).
pub async fn get_bot(pool: &PgPool, owner_id: &str, id: Uuid) -> Result<Option<Bot>, sqlx::Error> {
    Ok(list_bots(pool, owner_id, Some(id))
        .await?
        .into_iter()
        .next())
}

/// Whether `id` names an active (non-archived) bot of the owner.
pub async fn active_bot(pool: &PgPool, owner_id: &str, id: Uuid) -> Result<bool, sqlx::Error> {
    let exists: Option<(i32,)> =
        sqlx::query_as("SELECT 1 FROM bots WHERE id=$1 AND owner_id=$2 AND archived_at IS NULL")
            .bind(id)
            .bind(owner_id)
            .fetch_optional(pool)
            .await?;
    Ok(exists.is_some())
}

async fn free_name(
    conn: &mut PgConnection,
    owner_id: &str,
    wanted: &str,
    except: Option<Uuid>,
) -> Result<String, BotError> {
    let name = bot_name(wanted).ok_or_else(|| {
        bad_request(&format!(
            "A bot's name needs 1 to {BOT_NAME_LIMIT} characters."
        ))
    })?;
    let taken: Option<(String,)> = sqlx::query_as(
        "SELECT name FROM bots WHERE owner_id=$1 AND archived_at IS NULL AND lower(name)=lower($2) \
         AND id IS DISTINCT FROM $3::uuid",
    )
    .bind(owner_id)
    .bind(&name)
    .bind(except)
    .fetch_optional(&mut *conn)
    .await?;
    if let Some((taken_name,)) = taken {
        return Err(BotError::Conflict(
            format!("{taken_name} is already taken. Pick another name."),
            "bot_name_in_use".to_string(),
        ));
    }
    if name.eq_ignore_ascii_case("nod") {
        return Err(BotError::Conflict(
            "Nod is already taken. Pick another name.".to_string(),
            "bot_name_in_use".to_string(),
        ));
    }
    Ok(name)
}

/// Validate and retain an uploaded avatar image (upstream
/// `keepAvatar`): the artifact must exist for the owner and be a
/// PNG/JPEG/WebP; retention clears its expiry/deletion marks.
async fn keep_avatar(
    conn: &mut PgConnection,
    owner_id: &str,
    avatar: &str,
) -> Result<(), BotError> {
    let Some(upload) = avatar_upload_id(avatar).and_then(|id| Uuid::parse_str(id).ok()) else {
        return Ok(());
    };
    let image: Option<(String,)> = sqlx::query_as(
        "SELECT mime_type FROM artifacts WHERE id=$1 AND owner_id=$2 AND deleting_at IS NULL",
    )
    .bind(upload)
    .bind(owner_id)
    .fetch_optional(&mut *conn)
    .await?;
    let mime_ok = image
        .as_ref()
        .is_some_and(|(mime,)| ["image/png", "image/jpeg", "image/webp"].contains(&mime.as_str()));
    if !mime_ok {
        return Err(bad_request(
            "Choose a PNG, JPG or WebP image for the avatar.",
        ));
    }
    sqlx::query(
        "UPDATE artifacts SET expires_at=NULL, deleting_at=NULL WHERE id=$1 AND owner_id=$2",
    )
    .bind(upload)
    .bind(owner_id)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

fn greeting_for(name: &str, profile: &BotProfile) -> String {
    let explicit = profile.greeting.trim();
    if !explicit.is_empty() {
        return explicit.to_string();
    }
    let job = profile.job.trim().trim_end_matches(['.', '!', '?']);
    if job.is_empty() {
        format!("Hi, I’m {name}. What can I take off your plate?")
    } else {
        format!("Hi, I’m {name} — {job}. Want me to run a first check or adjust anything?")
    }
}

/// Create a bot on `conn` (the caller holds the thread lock):
/// assigns the next uid, inserts, and posts the greeting into the
/// bot's chat (upstream `create`). Returns the bot id.
pub async fn create_bot(
    conn: &mut PgConnection,
    owner_id: &str,
    profile: &BotProfile,
) -> Result<Uuid, BotError> {
    let name = free_name(conn, owner_id, &profile.name, None).await?;
    let avatar = match &profile.avatar {
        Some(avatar) => {
            if !is_valid_bot_avatar(avatar) {
                return Err(bad_request("Choose a valid avatar."));
            }
            keep_avatar(conn, owner_id, avatar).await?;
            avatar.clone()
        }
        None => {
            let used: Vec<(String,)> =
                sqlx::query_as("SELECT avatar FROM bots WHERE owner_id=$1 AND archived_at IS NULL")
                    .bind(owner_id)
                    .fetch_all(&mut *conn)
                    .await?;
            pick_bot_clay_avatar(&used.into_iter().map(|(avatar,)| avatar).collect::<Vec<_>>())
                .to_string()
        }
    };
    let Some(model) = &profile.model else {
        return Err(BotError::Conflict(
            "Connect a model in Settings before you add a bot.".to_string(),
            "bot_model_missing".to_string(),
        ));
    };
    let id = Uuid::new_v4();
    let inserted = sqlx::query(
        "INSERT INTO bots(id,owner_id,name,job,instructions,avatar,model,uid) \
         VALUES($1,$2,$3,$4,$5,$6,$7,(SELECT COALESCE(max(uid),99999)+1 FROM bots WHERE owner_id=$2))",
    )
    .bind(id)
    .bind(owner_id)
    .bind(&name)
    .bind(profile.job.trim())
    .bind(profile.instructions.trim())
    .bind(&avatar)
    .bind(model.to_value())
    .execute(&mut *conn)
    .await;
    if let Err(error) = inserted {
        if error
            .as_database_error()
            .and_then(|db| db.code())
            .is_some_and(|code| code.as_ref() == "23505")
        {
            return Err(BotError::Conflict(
                format!("{name} is already taken. Pick another name."),
                "bot_name_in_use".to_string(),
            ));
        }
        return Err(BotError::Db(error));
    }
    let thread_id = crate::thread::active_thread_on_conn(conn, owner_id).await?;
    sqlx::query(
        "INSERT INTO messages(id,owner_id,role,text,thread_id,bot_id,created_at) \
         VALUES($1,$2,'assistant',$3,$4,$5,clock_timestamp())",
    )
    .bind(Uuid::new_v4())
    .bind(owner_id)
    .bind(greeting_for(&name, profile))
    .bind(thread_id)
    .bind(id)
    .execute(&mut *conn)
    .await?;
    Ok(id)
}

/// Apply a bot update on `conn` (upstream `update`).
pub async fn update_bot(
    conn: &mut PgConnection,
    owner_id: &str,
    id: Uuid,
    change: &BotChange,
) -> Result<(), BotError> {
    let current: Option<(i32,)> = sqlx::query_as(
        "SELECT 1 FROM bots WHERE id=$1 AND owner_id=$2 AND archived_at IS NULL FOR UPDATE",
    )
    .bind(id)
    .bind(owner_id)
    .fetch_optional(&mut *conn)
    .await?;
    if current.is_none() {
        return Err(BotError::NotFound("This bot was removed.".to_string()));
    }
    let name = match &change.name {
        Some(wanted) => Some(free_name(conn, owner_id, wanted, Some(id)).await?),
        None => None,
    };
    if let Some(avatar) = &change.avatar {
        if !is_valid_bot_avatar(avatar) {
            return Err(bad_request("Choose a valid avatar."));
        }
        if !avatar.is_empty() {
            keep_avatar(conn, owner_id, avatar).await?;
        }
    }
    sqlx::query(
        "UPDATE bots SET name=COALESCE($3,name),job=COALESCE($4,job),\
         instructions=COALESCE($5,instructions),avatar=COALESCE($6,avatar),\
         model=COALESCE($7::jsonb,model),updated_at=now() \
         WHERE id=$1 AND owner_id=$2",
    )
    .bind(id)
    .bind(owner_id)
    .bind(name.as_deref())
    .bind(change.job.as_deref())
    .bind(change.instructions.as_deref())
    .bind(change.avatar.as_deref())
    .bind(change.model.as_ref().map(|model| model.to_value()))
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// Archive a bot on `conn`: cancels its turns, closes its open
/// tasks, disables its schedules, and stamps `archived_at`
/// (upstream `remove` minus retirement, which is slice 6F).
/// Returns the cancelled turn ids for registry aborts.
pub async fn remove_bot(
    conn: &mut PgConnection,
    owner_id: &str,
    id: Uuid,
) -> Result<Vec<Uuid>, BotError> {
    let current: Option<(i32,)> =
        sqlx::query_as("SELECT 1 FROM bots WHERE id=$1 AND owner_id=$2 AND archived_at IS NULL")
            .bind(id)
            .bind(owner_id)
            .fetch_optional(&mut *conn)
            .await?;
    if current.is_none() {
        return Err(BotError::NotFound(
            "This bot was already removed.".to_string(),
        ));
    }
    let cancelled: Vec<Uuid> = sqlx::query_scalar(
        "UPDATE turns SET status='cancelled',finished_at=now(),lease_expires_at=NULL,\
         fence_token=fence_token+1 \
         WHERE owner_id=$1 AND bot_id=$2 AND status IN ('queued','running','waiting') \
         RETURNING id",
    )
    .bind(owner_id)
    .bind(id)
    .fetch_all(&mut *conn)
    .await?;
    crate::thread::record_cancelled_turns(conn, owner_id, &cancelled).await?;
    sqlx::query("UPDATE bots SET archived_at=now(),updated_at=now() WHERE id=$1 AND owner_id=$2")
        .bind(id)
        .bind(owner_id)
        .execute(&mut *conn)
        .await?;
    sqlx::query(
        "UPDATE tasks SET state='cancelled',closed_at=now(),updated_at=now() \
         WHERE bot_id=$1 AND owner_id=$2 AND state='open'",
    )
    .bind(id)
    .bind(owner_id)
    .execute(&mut *conn)
    .await?;
    sqlx::query(
        "UPDATE schedules SET enabled=false,revision=revision+1 WHERE bot_id=$1 AND owner_id=$2",
    )
    .bind(id)
    .bind(owner_id)
    .execute(&mut *conn)
    .await?;
    Ok(cancelled)
}

// ---------------------------------------------------------------------------
// HTTP handlers (registered in lib.rs).
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CreateBotRequest {
    name: String,
    #[serde(default)]
    avatar: Option<String>,
    #[serde(default)]
    model: Option<Value>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct BotChangeRequest {
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    job: Option<String>,
    #[serde(default)]
    instructions: Option<String>,
    #[serde(default)]
    avatar: Option<String>,
    #[serde(default)]
    model: Option<Value>,
}

fn trimmed_max(value: &str, limit: usize, field: &str) -> Result<String, ApiError> {
    let trimmed = value.trim();
    if trimmed.chars().count() > limit {
        return Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            &format!("{field} is too long."),
        ));
    }
    Ok(trimmed.to_string())
}

/// Validate a wire model choice through the models service and
/// convert it to the internal `Selection` (upstream
/// `modelSelectionInput` + `validateModel`).
fn validated_model(state: &AppState, value: &Value) -> Result<crate::models::Selection, ApiError> {
    let Some(models) = &state.models else {
        return Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            "Choose an available text model and effort.",
        ));
    };
    let parsed = models
        .validate_choice_now(value)
        .map_err(|error| ApiError::new(StatusCode::BAD_REQUEST, &error.message))?;
    crate::models::Selection::from_value(&parsed).ok_or_else(|| {
        ApiError::new(
            StatusCode::BAD_REQUEST,
            "Choose an available text model and effort.",
        )
    })
}

/// `POST /api/bots` (upstream bots.ts `registerRoutes`): strict
/// `{name, avatar?, model?}` body; returns the created bot.
pub async fn create_bot_handler(
    State(state): State<AppState>,
    body: Result<Json<CreateBotRequest>, axum::extract::rejection::JsonRejection>,
) -> ApiResult<Bot> {
    let Json(body) =
        body.map_err(|_| ApiError::new(StatusCode::BAD_REQUEST, "Invalid bot request."))?;
    if let Some(avatar) = &body.avatar
        && !is_valid_bot_avatar(avatar)
    {
        return Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            "Choose a valid avatar.",
        ));
    }
    let model = match &body.model {
        Some(value) => Some(validated_model(&state, value)?),
        None => state
            .models
            .as_ref()
            .and_then(|models| models.light_selection_now()),
    };
    let profile = BotProfile {
        name: body.name,
        avatar: body.avatar,
        model,
        ..BotProfile::default()
    };
    let pool = state.require_pool()?.clone();
    let mut tx = pool
        .begin()
        .await
        .map_err(|e| ApiError::internal("bot_create_tx", e))?;
    crate::thread::lock_thread(&mut tx, &state.owner_id)
        .await
        .map_err(|e| ApiError::internal("bot_create_lock", e))?;
    let id = create_bot(tx.as_mut(), &state.owner_id, &profile)
        .await
        .map_err(BotError::into_api)?;
    tx.commit()
        .await
        .map_err(|e| ApiError::internal("bot_create_commit", e))?;
    state.events.refresh();
    // Starter ideas (slice 6H, upstream `offerThemes`): fire-and-
    // forget after commit; the service itself logs and swallows
    // failures, and stays a no-op without a configured curator.
    if let Some(themes) = crate::bot_themes::BotThemes::from_state(&state, &pool) {
        tokio::spawn(async move {
            themes.offer(id).await;
        });
    }
    let bot = get_bot(&pool, &state.owner_id, id)
        .await
        .map_err(|e| ApiError::internal("bot_create_read", e))?
        .ok_or_else(|| ApiError::new(StatusCode::NOT_FOUND, "This bot was removed."))?;
    Ok(Json(bot))
}

/// `PATCH /api/bots/{id}` (upstream bots.ts): strict bot-change
/// body; returns the updated bot.
pub async fn update_bot_handler(
    State(state): State<AppState>,
    Path(raw_id): Path<String>,
    body: Result<Json<BotChangeRequest>, axum::extract::rejection::JsonRejection>,
) -> ApiResult<Bot> {
    let Json(body) =
        body.map_err(|_| ApiError::new(StatusCode::BAD_REQUEST, "Invalid bot request."))?;
    let id = Uuid::parse_str(&raw_id)
        .map_err(|_| ApiError::new(StatusCode::BAD_REQUEST, "Invalid bot id."))?;
    if let Some(avatar) = &body.avatar
        && !is_valid_bot_avatar(avatar)
    {
        return Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            "Choose a valid avatar.",
        ));
    }
    let change = BotChange {
        name: body.name,
        job: match &body.job {
            Some(job) => Some(trimmed_max(job, BOT_JOB_LIMIT, "Job")?),
            None => None,
        },
        instructions: match &body.instructions {
            Some(text) => Some(trimmed_max(text, BOT_INSTRUCTIONS_LIMIT, "Instructions")?),
            None => None,
        },
        avatar: body.avatar,
        model: match &body.model {
            Some(value) => Some(validated_model(&state, value)?),
            None => None,
        },
    };
    let pool = state.require_pool()?.clone();
    let mut tx = pool
        .begin()
        .await
        .map_err(|e| ApiError::internal("bot_update_tx", e))?;
    crate::thread::lock_thread(&mut tx, &state.owner_id)
        .await
        .map_err(|e| ApiError::internal("bot_update_lock", e))?;
    update_bot(tx.as_mut(), &state.owner_id, id, &change)
        .await
        .map_err(BotError::into_api)?;
    tx.commit()
        .await
        .map_err(|e| ApiError::internal("bot_update_commit", e))?;
    state.events.refresh();
    let bot = get_bot(&pool, &state.owner_id, id)
        .await
        .map_err(|e| ApiError::internal("bot_update_read", e))?
        .ok_or_else(|| ApiError::new(StatusCode::NOT_FOUND, "This bot was removed."))?;
    Ok(Json(bot))
}

/// Retirement sweep step (upstream composition.ts `retire()`):
/// for every archived-but-not-retired bot, in archive order —
/// remove its schedules, clear its browser session, then stamp
/// `retired_at`. Hooks are best-effort (upstream logs and carries
/// on); hook failures never block retirement. Runs after every
/// bot DELETE here and once at startup via
/// `sweep_pending_retirements` (composition root in `main.rs`).
/// Best-effort retirement hook (schedule removal / browser
/// clear), fire-and-forget per upstream composition wiring.
pub type RetireHook = std::sync::Arc<
    dyn Fn(Uuid) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> + Send + Sync,
>;

/// Workspace-retirement hook (slice 6G drift substitution:
/// upstream order is schedules -> workspace -> browser ->
/// stamp; the workspace leg needs the bot's assigned uid).
/// Best-effort like the other hooks.
pub type RetireWorkspaceHook = std::sync::Arc<
    dyn Fn(Uuid, u32) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>
        + Send
        + Sync,
>;

pub async fn retire_pending(
    pool: &PgPool,
    owner_id: &str,
    remove_schedule: Option<&RetireHook>,
    retire_workspace: Option<&RetireWorkspaceHook>,
    clear_browser: Option<&RetireHook>,
) -> Result<(), sqlx::Error> {
    let pending: Vec<(Uuid, i32)> = sqlx::query_as(
        "SELECT id,uid FROM bots WHERE owner_id=$1 AND archived_at IS NOT NULL AND retired_at IS NULL \
         ORDER BY archived_at,id",
    )
    .bind(owner_id)
    .fetch_all(pool)
    .await?;
    for (bot_id, uid) in pending {
        if let Some(remove) = remove_schedule {
            let schedule_ids: Vec<(Uuid,)> = sqlx::query_as(
                "SELECT id FROM schedules WHERE owner_id=$1 AND bot_id=$2 ORDER BY created_at,id",
            )
            .bind(owner_id)
            .bind(bot_id)
            .fetch_all(pool)
            .await
            .unwrap_or_default();
            for (schedule_id,) in schedule_ids {
                remove(schedule_id).await;
            }
        }
        if let Some(retire) = retire_workspace {
            retire(bot_id, uid.max(0) as u32).await;
        }
        if let Some(clear) = clear_browser {
            clear(bot_id).await;
        }
        sqlx::query(
            "UPDATE bots SET retired_at=now() WHERE id=$1 AND owner_id=$2 \
             AND archived_at IS NOT NULL AND retired_at IS NULL",
        )
        .bind(bot_id)
        .bind(owner_id)
        .execute(pool)
        .await?;
    }
    Ok(())
}

/// Composition hooks for the retirement sweep, wired from app
/// state: schedule removal, workspace retirement, and browser
/// clear. The workspace leg resolves the bot chat's thread
/// (newest message carrying the bot id; the greeting guarantees
/// one) and retires the bot workspace under that thread root.
fn retire_hooks(
    state: &AppState,
    pool: &PgPool,
) -> (
    Option<RetireHook>,
    Option<RetireWorkspaceHook>,
    Option<RetireHook>,
) {
    let remove_schedule: Option<RetireHook> = state.schedules.as_ref().map(|service| {
        let service = service.clone();
        std::sync::Arc::new(move |schedule_id: Uuid| {
            let service = service.clone();
            Box::pin(async move {
                let _ = service.remove(schedule_id).await;
            }) as std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>
        }) as RetireHook
    });
    let retire_workspace: Option<RetireWorkspaceHook> = state.workspace.as_ref().map(|workspace| {
        let workspace = workspace.clone();
        let pool = pool.clone();
        let owner_id = state.owner_id.clone();
        std::sync::Arc::new(move |bot_id: Uuid, uid: u32| {
            let workspace = workspace.clone();
            let pool = pool.clone();
            let owner_id = owner_id.clone();
            Box::pin(async move {
                let thread_id: Result<Option<(Uuid,)>, sqlx::Error> = sqlx::query_as(
                    "SELECT thread_id FROM messages WHERE owner_id=$1 AND bot_id=$2 \
                     ORDER BY created_at DESC LIMIT 1",
                )
                .bind(&owner_id)
                .bind(bot_id)
                .fetch_optional(&pool)
                .await;
                if let Ok(Some((thread_id,))) = thread_id {
                    let _ = workspace
                        .retire_bot(
                            &thread_id.to_string(),
                            nod_ports::computer::BotAccount { id: bot_id, uid },
                            tokio_util::sync::CancellationToken::new(),
                        )
                        .await;
                }
            }) as std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>
        }) as RetireWorkspaceHook
    });
    let clear_browser: Option<RetireHook> = state.browser.as_ref().map(|computer| {
        let computer = computer.clone();
        let token = state.shutdown_token.clone();
        std::sync::Arc::new(move |bot_id: Uuid| {
            let computer = computer.clone();
            let token = token.clone();
            Box::pin(async move {
                let _ = computer.clear(&bot_id.to_string(), token).await;
            }) as std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>
        }) as RetireHook
    });
    (remove_schedule, retire_workspace, clear_browser)
}

/// Startup retirement sweep (composition root calls this once
/// after services are wired): finishes bots whose post-DELETE
/// retirement was interrupted before `retired_at` was stamped.
pub async fn sweep_pending_retirements(state: &AppState) -> Result<(), sqlx::Error> {
    let Some(pool) = &state.pool else {
        return Ok(());
    };
    let (remove_schedule, retire_workspace, clear_browser) = retire_hooks(state, pool);
    retire_pending(
        pool,
        &state.owner_id,
        remove_schedule.as_ref(),
        retire_workspace.as_ref(),
        clear_browser.as_ref(),
    )
    .await
}

/// `DELETE /api/bots/{id}` (upstream bots.ts): archives the bot,
/// cancels its turns/tasks, disables its schedules, and aborts its
/// in-process executors. Returns `{ok: true}`.
pub async fn remove_bot_handler(
    State(state): State<AppState>,
    Path(raw_id): Path<String>,
) -> ApiResult<Value> {
    let id = Uuid::parse_str(&raw_id)
        .map_err(|_| ApiError::new(StatusCode::BAD_REQUEST, "Invalid bot id."))?;
    let pool = state.require_pool()?.clone();
    let mut tx = pool
        .begin()
        .await
        .map_err(|e| ApiError::internal("bot_remove_tx", e))?;
    // Serialize with schedule runs touching this bot (upstream).
    sqlx::query("SELECT 1 FROM schedules WHERE owner_id=$1 AND bot_id=$2 FOR UPDATE")
        .bind(&state.owner_id)
        .bind(id)
        .execute(tx.as_mut())
        .await
        .map_err(|e| ApiError::internal("bot_remove_lock_schedules", e))?;
    crate::thread::lock_thread(&mut tx, &state.owner_id)
        .await
        .map_err(|e| ApiError::internal("bot_remove_lock", e))?;
    let cancelled = remove_bot(tx.as_mut(), &state.owner_id, id)
        .await
        .map_err(BotError::into_api)?;
    // Partner-task browser sessions of the cancelled bot turns
    // (upstream `clearBrowser` for each, bot session excluded —
    // retirement clears that one below).
    let other_sessions: Vec<(Uuid,)> = sqlx::query_as(
        "SELECT DISTINCT session_id FROM turns WHERE owner_id=$1 AND bot_id=$2 \
         AND session_id<>$2 AND session_id<>thread_id",
    )
    .bind(&state.owner_id)
    .bind(id)
    .fetch_all(tx.as_mut())
    .await
    .map_err(|e| ApiError::internal("bot_remove_sessions", e))?;
    tx.commit()
        .await
        .map_err(|e| ApiError::internal("bot_remove_commit", e))?;
    if let Some(registry) = &state.turn_registry {
        for turn_id in cancelled {
            registry.cancel(turn_id);
        }
    }
    if let Some(browser) = &state.browser {
        for (session_id,) in other_sessions {
            let _ = browser
                .clear(&session_id.to_string(), state.shutdown_token.clone())
                .await;
        }
    }
    // Retirement (upstream `remove` afterCommit): schedules gone,
    // bot browser session cleared, `retired_at` stamped. Failure
    // leaves the bot pending for the next sweep, never fails DELETE.
    {
        let (remove_schedule, retire_workspace, clear_browser) = retire_hooks(&state, &pool);
        if let Err(error) = retire_pending(
            &pool,
            &state.owner_id,
            remove_schedule.as_ref(),
            retire_workspace.as_ref(),
            clear_browser.as_ref(),
        )
        .await
        {
            tracing::warn!(%error, "bot retirement sweep failed; startup sweep will retry");
        }
    }
    state.events.refresh();
    Ok(Json(json!({ "ok": true })))
}

#[derive(Debug, Deserialize)]
pub struct BotMessagesQuery {
    before: Option<String>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BotMessagesResponse {
    pub messages: Vec<crate::thread::MessageView>,
    pub has_more: bool,
}

fn parse_before_cursor(raw: &str) -> Result<(OffsetDateTime, Option<Uuid>), ApiError> {
    let bad = || ApiError::new(StatusCode::BAD_REQUEST, "Invalid before cursor.");
    if let Some((ts_raw, id_raw)) = raw.split_once('|') {
        let ts = OffsetDateTime::parse(ts_raw, &time::format_description::well_known::Rfc3339)
            .map_err(|_| bad())?;
        let id = Uuid::parse_str(id_raw).map_err(|_| bad())?;
        Ok((ts, Some(id)))
    } else {
        let ts = OffsetDateTime::parse(raw, &time::format_description::well_known::Rfc3339)
            .map_err(|_| bad())?;
        Ok((ts, None))
    }
}

/// `GET /api/bots/{id}/messages` (upstream app.ts): one page of the
/// bot's chat in its active thread, newest-first internally,
/// returned chronologically with `hasMore`.
pub async fn bot_messages(
    State(state): State<AppState>,
    Path(raw_id): Path<String>,
    Query(query): Query<BotMessagesQuery>,
) -> ApiResult<BotMessagesResponse> {
    let bot_id = Uuid::parse_str(&raw_id)
        .map_err(|_| ApiError::new(StatusCode::BAD_REQUEST, "Invalid bot id."))?;
    let before = query
        .before
        .as_deref()
        .map(parse_before_cursor)
        .transpose()?;
    let pool = state.require_pool()?;
    if !active_bot(pool, &state.owner_id, bot_id)
        .await
        .map_err(|e| ApiError::internal("bot_messages_active", e))?
    {
        return Err(ApiError::new(
            StatusCode::NOT_FOUND,
            "This bot was removed.",
        ));
    }
    let thread_id = crate::thread::active_thread(pool, &state.owner_id)
        .await
        .map_err(|e| ApiError::internal("bot_messages_thread", e))?;
    let (before_at, before_id) = match before {
        Some((ts, id)) => (Some(ts), id),
        None => (None, None),
    };
    let rows = sqlx::query(
        "SELECT id,role,text,display_text,reply_to_message_id,presentation,attachments,turn_id,created_at,bot_id, \
         (role='assistant' AND presentation->>'type'='pass' AND EXISTS \
           (SELECT 1 FROM turns pt WHERE pt.owner_id=messages.owner_id \
            AND pt.source_id='pass:' || messages.id::text)) AS passed \
         FROM messages \
         WHERE owner_id=$1 AND thread_id=$2 AND bot_id=$3 AND hidden_at IS NULL \
           AND ($4::timestamptz IS NULL OR (created_at,id) < ($4,$5::uuid)) \
         ORDER BY created_at DESC,id DESC LIMIT $6",
    )
    .bind(&state.owner_id)
    .bind(thread_id)
    .bind(bot_id)
    .bind(before_at)
    .bind(before_id)
    .bind((BOT_MESSAGES_PAGE + 1) as i64)
    .fetch_all(pool)
    .await
    .map_err(|e| ApiError::internal("bot_messages_rows", e))?;
    let has_more = rows.len() > BOT_MESSAGES_PAGE;
    let mut views: Vec<crate::thread::MessageView> = rows
        .iter()
        .take(BOT_MESSAGES_PAGE)
        .map(|row| crate::thread::MessageView {
            approval: None,
            id: row.try_get("id").unwrap_or_default(),
            role: row.try_get("role").unwrap_or_default(),
            text: row.try_get("text").unwrap_or_default(),
            display_text: row.try_get("display_text").ok().flatten(),
            reply_to_message_id: row.try_get("reply_to_message_id").ok().flatten(),
            presentation: row.try_get("presentation").ok().flatten(),
            attachments: row
                .try_get::<Value, _>("attachments")
                .ok()
                .and_then(|value| value.as_array().cloned())
                .unwrap_or_default(),
            turn_id: row.try_get("turn_id").ok().flatten(),
            created_at: row
                .try_get::<OffsetDateTime, _>("created_at")
                .map(|at| {
                    at.format(&time::format_description::well_known::Rfc3339)
                        .unwrap_or_default()
                })
                .unwrap_or_default(),
            bot_id: row.try_get("bot_id").ok().flatten(),
            passed: row.try_get("passed").unwrap_or(false),
        })
        .collect();
    views.reverse();
    Ok(Json(BotMessagesResponse {
        messages: views,
        has_more,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn avatar_shapes_are_validated() {
        assert!(is_valid_bot_avatar(""));
        assert!(is_valid_bot_avatar("clay:bear:mint"));
        assert!(is_valid_bot_avatar("🧾"));
        assert!(is_valid_bot_avatar(
            "/api/artifacts/12345678-1234-1234-1234-123456789abc"
        ));
        assert!(!is_valid_bot_avatar("not an avatar"));
        assert!(!is_valid_bot_avatar("clay:bear:mint:h=cap:h=beanie"));
        assert!(!is_valid_bot_avatar("/api/artifacts/not-a-uuid"));
        assert!(!is_valid_bot_avatar("🧾🧾"));
    }

    #[test]
    fn line_collapses_and_caps() {
        assert_eq!(line("  a\n b\tc ", 200), "a b c");
        let capped = line(&"x".repeat(250), 200);
        assert_eq!(capped.chars().count(), 200);
        assert!(capped.ends_with('…'));
    }

    fn test_model() -> crate::models::Selection {
        crate::models::Selection {
            connection_id: Uuid::new_v4(),
            model_id: "test-model".to_string(),
            effort: "high".to_string(),
        }
    }

    fn test_profile(name: &str) -> BotProfile {
        BotProfile {
            name: name.to_string(),
            job: "Checks prices.".to_string(),
            model: Some(test_model()),
            ..BotProfile::default()
        }
    }

    #[tokio::test]
    #[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
    async fn bot_crud_name_uid_uniqueness_and_greeting() {
        let pool = PgPool::connect(&std::env::var("TEST_DATABASE_URL").unwrap())
            .await
            .unwrap();
        let owner = format!("bots-test-{}", Uuid::new_v4());
        crate::db::initialize_database(&pool, &owner).await.unwrap();

        let mut conn = pool.acquire().await.unwrap();
        let first = create_bot(&mut conn, &owner, &test_profile("Scout"))
            .await
            .unwrap();
        let second = create_bot(&mut conn, &owner, &test_profile("Penny"))
            .await
            .unwrap();

        // Uids auto-assign from 100000 upward; avatars default to
        // distinct clay presets.
        let uids: Vec<(Uuid, i32, String)> =
            sqlx::query_as("SELECT id,uid,avatar FROM bots WHERE owner_id=$1 ORDER BY uid")
                .bind(&owner)
                .fetch_all(&mut *conn)
                .await
                .unwrap();
        assert_eq!(uids.len(), 2);
        assert_eq!(uids[0].1, 100_000);
        assert_eq!(uids[1].1, 100_001);
        assert_ne!(uids[0].2, uids[1].2);

        // Duplicate (case-insensitive) and reserved names conflict.
        let duplicate = create_bot(&mut conn, &owner, &test_profile("scout")).await;
        assert!(
            matches!(duplicate, Err(BotError::Conflict(_, _))),
            "{duplicate:?}"
        );
        let reserved = create_bot(&mut conn, &owner, &test_profile("Nod")).await;
        assert!(
            matches!(reserved, Err(BotError::Conflict(_, _))),
            "{reserved:?}"
        );
        let blank = create_bot(&mut conn, &owner, &test_profile("   ")).await;
        assert!(matches!(blank, Err(BotError::BadRequest(_))), "{blank:?}");

        // The greeting lands in the bot's chat with bot_id set.
        let greeting: Option<(String, Option<Uuid>)> = sqlx::query_as(
            "SELECT text,bot_id FROM messages WHERE owner_id=$1 AND bot_id=$2 ORDER BY created_at LIMIT 1",
        )
        .bind(&owner)
        .bind(first)
        .fetch_optional(&mut *conn)
        .await
        .unwrap();
        let (text, bot_id) = greeting.unwrap();
        assert_eq!(bot_id, Some(first));
        assert!(text.contains("Scout"), "{text}");

        // Update: rename frees the old name; job/instructions patch.
        update_bot(
            &mut conn,
            &owner,
            first,
            &BotChange {
                name: Some("Atlas".to_string()),
                job: Some("Watches fares.".to_string()),
                ..BotChange::default()
            },
        )
        .await
        .unwrap();
        let renamed = get_bot(&pool, &owner, first).await.unwrap().unwrap();
        assert_eq!(renamed.name, "Atlas");
        assert_eq!(renamed.job, "Watches fares.");
        assert_eq!(renamed.status, BotStatus::Idle);
        assert!(renamed.avatar.starts_with("clay:"));
        assert_eq!(renamed.model.model_id, "test-model");
        let last = renamed.last_message.expect("greeting is the last message");
        assert_eq!(last.from, "bot");
        assert!(last.text.contains("Atlas") || last.text.contains("Scout"));

        // The freed name can be taken by a new bot; the taken one cannot.
        let third = create_bot(&mut conn, &owner, &test_profile("Scout"))
            .await
            .unwrap();
        assert_ne!(third, first);

        // Archive: list excludes it, name frees again, second delete 404s.
        let cancelled = remove_bot(&mut conn, &owner, second).await.unwrap();
        assert!(cancelled.is_empty());
        assert!(get_bot(&pool, &owner, second).await.unwrap().is_none());
        assert!(!active_bot(&pool, &owner, second).await.unwrap());
        let again = remove_bot(&mut conn, &owner, second).await;
        assert!(matches!(again, Err(BotError::NotFound(_))), "{again:?}");
        let reuse = create_bot(&mut conn, &owner, &test_profile("Penny")).await;
        assert!(reuse.is_ok(), "{reuse:?}");
    }

    #[tokio::test]
    #[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
    async fn triggers_propagate_bot_id_to_turns_and_messages() {
        let pool = PgPool::connect(&std::env::var("TEST_DATABASE_URL").unwrap())
            .await
            .unwrap();
        let owner = format!("bots-trigger-test-{}", Uuid::new_v4());
        crate::db::initialize_database(&pool, &owner).await.unwrap();

        let mut conn = pool.acquire().await.unwrap();
        let bot = create_bot(&mut conn, &owner, &test_profile("Scout"))
            .await
            .unwrap();
        let thread_id = crate::thread::active_thread_on_conn(&mut conn, &owner)
            .await
            .unwrap();

        // A turn whose session is the bot picks up bot_id from the
        // session match; its message inherits bot_id from the turn.
        let turn_id = Uuid::new_v4();
        sqlx::query(
            "INSERT INTO turns(id,owner_id,thread_id,session_id,source,prompt) \
             VALUES($1,$2,$3,$4,'user','check fares')",
        )
        .bind(turn_id)
        .bind(&owner)
        .bind(thread_id)
        .bind(bot)
        .execute(&mut *conn)
        .await
        .unwrap();
        let turn_bot: Option<(Option<Uuid>,)> =
            sqlx::query_as("SELECT bot_id FROM turns WHERE id=$1")
                .bind(turn_id)
                .fetch_optional(&mut *conn)
                .await
                .unwrap();
        assert_eq!(turn_bot.unwrap().0, Some(bot));

        let message_id = Uuid::new_v4();
        sqlx::query(
            "INSERT INTO messages(id,owner_id,role,text,thread_id,turn_id) \
             VALUES($1,$2,'assistant','done', $3,$4)",
        )
        .bind(message_id)
        .bind(&owner)
        .bind(thread_id)
        .bind(turn_id)
        .execute(&mut *conn)
        .await
        .unwrap();
        let message_bot: Option<(Option<Uuid>,)> =
            sqlx::query_as("SELECT bot_id FROM messages WHERE id=$1")
                .bind(message_id)
                .fetch_optional(&mut *conn)
                .await
                .unwrap();
        assert_eq!(message_bot.unwrap().0, Some(bot));

        // A child turn of a bot turn inherits bot_id via its parent
        // even when its session is the main thread.
        let child_id = Uuid::new_v4();
        sqlx::query(
            "INSERT INTO turns(id,owner_id,thread_id,session_id,source,prompt,parent_turn_id,background) \
             VALUES($1,$2,$3,$4,'task','follow up',$5,true)",
        )
        .bind(child_id)
        .bind(&owner)
        .bind(thread_id)
        .bind(thread_id)
        .bind(turn_id)
        .execute(&mut *conn)
        .await
        .unwrap();
        let child_bot: Option<(Option<Uuid>,)> =
            sqlx::query_as("SELECT bot_id FROM turns WHERE id=$1")
                .bind(child_id)
                .fetch_optional(&mut *conn)
                .await
                .unwrap();
        assert_eq!(child_bot.unwrap().0, Some(bot));

        // A waiting bot turn surfaces needs_you plus its question.
        let waiting_id = Uuid::new_v4();
        sqlx::query(
            "INSERT INTO turns(id,owner_id,thread_id,session_id,source,prompt,status,waiting_reason) \
             VALUES($1,$2,$3,$4,'user','which fare?', 'waiting','question')",
        )
        .bind(waiting_id)
        .bind(&owner)
        .bind(thread_id)
        .bind(bot)
        .execute(&mut *conn)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO messages(id,owner_id,role,text,thread_id,turn_id) \
             VALUES($1,$2,'assistant','Which fare should I book?', $3,$4)",
        )
        .bind(Uuid::new_v4())
        .bind(&owner)
        .bind(thread_id)
        .bind(waiting_id)
        .execute(&mut *conn)
        .await
        .unwrap();

        let listed = get_bot(&pool, &owner, bot).await.unwrap().unwrap();
        assert_eq!(listed.status, BotStatus::NeedsYou);
        assert_eq!(
            listed.question.as_deref(),
            Some("Which fare should I book?")
        );
        let latest = listed.latest_reply.expect("assistant reply exists");
        assert!(latest.at.ends_with('Z'));
    }

    #[tokio::test]
    #[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
    async fn state_includes_bots_and_scopes_main_messages() {
        let pool = PgPool::connect(&std::env::var("TEST_DATABASE_URL").unwrap())
            .await
            .unwrap();
        let owner = format!("bots-state-test-{}", Uuid::new_v4());
        crate::db::initialize_database(&pool, &owner).await.unwrap();

        let mut conn = pool.acquire().await.unwrap();
        let bot = create_bot(&mut conn, &owner, &test_profile("Scout"))
            .await
            .unwrap();
        let thread_id = crate::thread::active_thread_on_conn(&mut conn, &owner)
            .await
            .unwrap();
        let main_id = Uuid::new_v4();
        sqlx::query(
            "INSERT INTO messages(id,owner_id,role,text,thread_id) \
             VALUES($1,$2,'assistant','main chat hello',$3)",
        )
        .bind(main_id)
        .bind(&owner)
        .bind(thread_id)
        .execute(&mut *conn)
        .await
        .unwrap();
        drop(conn);

        let mut state = crate::AppState::new(
            Some(pool.clone()),
            nod_shared::Configuration::default(),
            std::path::PathBuf::from("."),
        );
        state.owner_id = owner.clone();
        let response = match crate::chat_state(axum::extract::State(state)).await {
            Ok(Json(response)) => response,
            Err(error) => panic!("chat_state failed: {}", error.message()),
        };
        assert_eq!(response.bots.len(), 1);
        assert_eq!(response.bots[0].id, bot.to_string());
        assert_eq!(response.bots[0].name, "Scout");
        let ids: Vec<Uuid> = response.messages.iter().map(|m| m.id).collect();
        assert!(ids.contains(&main_id), "main message stays in /api/state");
        let greeting_ids: Vec<Uuid> =
            sqlx::query_scalar("SELECT id FROM messages WHERE owner_id=$1 AND bot_id=$2")
                .bind(&owner)
                .bind(bot)
                .fetch_all(&pool)
                .await
                .unwrap();
        assert!(!greeting_ids.is_empty());
        for greeting_id in &greeting_ids {
            assert!(
                !ids.contains(greeting_id),
                "bot messages are scoped out of the main chat state"
            );
        }
    }

    #[tokio::test]
    #[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
    async fn bot_submit_uses_bot_session_and_rejects_cross_chat_replies() {
        let pool = PgPool::connect(&std::env::var("TEST_DATABASE_URL").unwrap())
            .await
            .unwrap();
        let owner = format!("bots-submit-test-{}", Uuid::new_v4());
        crate::db::initialize_database(&pool, &owner).await.unwrap();
        let thread_id = crate::thread::active_thread(&pool, &owner).await.unwrap();

        let mut conn = pool.acquire().await.unwrap();
        let bot_a = create_bot(&mut conn, &owner, &test_profile("Scout"))
            .await
            .unwrap();
        let bot_b = create_bot(&mut conn, &owner, &test_profile("Penny"))
            .await
            .unwrap();
        drop(conn);

        let submit = |_text: &str,
                      bot_id: Option<Uuid>,
                      reply_to: Option<Uuid>|
         -> crate::thread::SubmitUserMessageOptions {
            crate::thread::SubmitUserMessageOptions {
                bot_id,
                reply_to_message_id: reply_to,
                ..Default::default()
            }
        };

        // Main submit: main session, no bot stamp.
        let main = crate::thread::submit_user_message_with_options(
            &pool,
            &owner,
            "hello main",
            &submit("hello main", None, None),
            0,
        )
        .await
        .unwrap();
        let row: (Uuid, Option<Uuid>) =
            sqlx::query_as("SELECT session_id,bot_id FROM turns WHERE id=$1")
                .bind(main.turn_id)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(row, (thread_id, None));

        // Bot submit: session_id = bot.id, bot_id stamped on turn
        // and message (independent session log per chat).
        let bot_msg = crate::thread::submit_user_message_with_options(
            &pool,
            &owner,
            "hello scout",
            &submit("hello scout", Some(bot_a), None),
            900,
        )
        .await
        .unwrap();
        let row: (Uuid, Option<Uuid>) =
            sqlx::query_as("SELECT session_id,bot_id FROM turns WHERE id=$1")
                .bind(bot_msg.turn_id)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(row, (bot_a, Some(bot_a)));
        let stamped: Option<Uuid> = sqlx::query_scalar("SELECT bot_id FROM messages WHERE id=$1")
            .bind(bot_msg.message_id)
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(stamped, Some(bot_a));

        // Cross-chat replies are refused in both directions.
        let greeting: Uuid = sqlx::query_scalar(
            "SELECT id FROM messages WHERE owner_id=$1 AND bot_id=$2 ORDER BY created_at LIMIT 1",
        )
        .bind(&owner)
        .bind(bot_a)
        .fetch_one(&pool)
        .await
        .unwrap();
        let cross = crate::thread::submit_user_message_with_options(
            &pool,
            &owner,
            "wrong chat",
            &submit("wrong chat", Some(bot_b), Some(greeting)),
            0,
        )
        .await;
        assert!(
            matches!(cross, Err(crate::thread::IntakeError::Conflict(_))),
            "{cross:?}"
        );
        let cross_main = crate::thread::submit_user_message_with_options(
            &pool,
            &owner,
            "wrong chat too",
            &submit("wrong chat too", None, Some(greeting)),
            0,
        )
        .await;
        assert!(
            matches!(cross_main, Err(crate::thread::IntakeError::Conflict(_))),
            "{cross_main:?}"
        );

        // Archived bot intake is refused too.
        let mut conn = pool.acquire().await.unwrap();
        remove_bot(&mut conn, &owner, bot_b).await.unwrap();
        drop(conn);
        let gone = crate::thread::submit_user_message_with_options(
            &pool,
            &owner,
            "anyone there?",
            &submit("anyone there?", Some(bot_b), None),
            0,
        )
        .await;
        assert!(
            matches!(gone, Err(crate::thread::IntakeError::Conflict(_))),
            "{gone:?}"
        );
    }

    #[tokio::test]
    #[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
    async fn archived_bot_turn_aborts_at_load() {
        let pool = PgPool::connect(&std::env::var("TEST_DATABASE_URL").unwrap())
            .await
            .unwrap();
        let owner = format!("bots-abort-test-{}", Uuid::new_v4());
        crate::db::initialize_database(&pool, &owner).await.unwrap();
        let thread_id = crate::thread::active_thread(&pool, &owner).await.unwrap();

        let mut conn = pool.acquire().await.unwrap();
        let bot = create_bot(&mut conn, &owner, &test_profile("Scout"))
            .await
            .unwrap();
        drop(conn);

        let outcome = crate::thread::submit_user_message_with_options(
            &pool,
            &owner,
            "run me later",
            &crate::thread::SubmitUserMessageOptions {
                bot_id: Some(bot),
                ..Default::default()
            },
            0,
        )
        .await
        .unwrap();
        // Simulate a claimed (running) turn, then archive the bot
        // out from under it.
        sqlx::query(
            "UPDATE turns SET status='running',fence_token=3,lease_expires_at=now()+interval '1 minute' WHERE id=$1",
        )
        .bind(outcome.turn_id)
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query("UPDATE bots SET archived_at=now() WHERE id=$1 AND owner_id=$2")
            .bind(bot)
            .bind(&owner)
            .execute(&pool)
            .await
            .unwrap();

        let claimed = crate::thread::ClaimedTurn {
            id: outcome.turn_id,
            thread_id,
            session_id: bot,
            fence_token: 3,
            proactive: false,
            background: false,
            task_id: None,
        };
        let loaded = crate::thread::load_turn_context_detailed(&pool, &owner, &claimed, None)
            .await
            .unwrap();
        assert!(loaded.is_none(), "archived bot turn must not run");
        let status: String = sqlx::query_scalar("SELECT status FROM turns WHERE id=$1")
            .bind(outcome.turn_id)
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(status, "cancelled");
    }

    #[tokio::test]
    #[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
    async fn retire_pending_removes_schedules_clears_browser_and_stamps() {
        let pool = PgPool::connect(&std::env::var("TEST_DATABASE_URL").unwrap())
            .await
            .unwrap();
        let owner = format!("bots-retire-test-{}", Uuid::new_v4());
        crate::db::initialize_database(&pool, &owner).await.unwrap();

        let mut conn = pool.acquire().await.unwrap();
        let bot = create_bot(&mut conn, &owner, &test_profile("Scout"))
            .await
            .unwrap();
        let schedule_id = Uuid::new_v4();
        sqlx::query(
            "INSERT INTO schedules(id,owner_id,title,prompt,kind,time_zone,bot_id) \
             VALUES($1,$2,'Prices','Check fares','cron','UTC',$3)",
        )
        .bind(schedule_id)
        .bind(&owner)
        .bind(bot)
        .execute(&mut *conn)
        .await
        .unwrap();
        remove_bot(&mut conn, &owner, bot).await.unwrap();
        drop(conn);

        let removed = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let cleared = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let removed_hook: RetireHook = {
            let removed = removed.clone();
            let delete_pool = pool.clone();
            std::sync::Arc::new(move |id: Uuid| {
                let removed = removed.clone();
                let delete_pool = delete_pool.clone();
                Box::pin(async move {
                    removed.lock().unwrap().push(id);
                    let _ = sqlx::query("DELETE FROM schedules WHERE id=$1")
                        .bind(id)
                        .execute(&delete_pool)
                        .await;
                })
                    as std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>
            })
        };
        let cleared_hook: RetireHook = {
            let cleared = cleared.clone();
            std::sync::Arc::new(move |id: Uuid| {
                cleared.lock().unwrap().push(id);
                Box::pin(async {})
                    as std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>
            })
        };
        // Slice 6G: the workspace hook receives (bot id, uid)
        // between schedule removal and browser clear.
        let retired_ws = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let workspace_hook: RetireWorkspaceHook = {
            let retired_ws = retired_ws.clone();
            std::sync::Arc::new(move |id: Uuid, uid: u32| {
                retired_ws.lock().unwrap().push((id, uid));
                Box::pin(async {})
                    as std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>
            })
        };
        retire_pending(
            &pool,
            &owner,
            Some(&removed_hook),
            Some(&workspace_hook),
            Some(&cleared_hook),
        )
        .await
        .unwrap();

        assert_eq!(*removed.lock().unwrap(), vec![schedule_id]);
        assert_eq!(*retired_ws.lock().unwrap(), vec![(bot, 100_000)]);
        assert_eq!(*cleared.lock().unwrap(), vec![bot]);
        let remaining: i64 = sqlx::query_scalar("SELECT count(*) FROM schedules WHERE id=$1")
            .bind(schedule_id)
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(remaining, 0);
        let retired: Option<time::OffsetDateTime> =
            sqlx::query_scalar("SELECT retired_at FROM bots WHERE id=$1")
                .bind(bot)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert!(retired.is_some(), "retired_at stamped");

        // Second sweep is a no-op: the bot is already retired.
        retire_pending(
            &pool,
            &owner,
            Some(&removed_hook),
            Some(&workspace_hook),
            Some(&cleared_hook),
        )
        .await
        .unwrap();
        assert_eq!(removed.lock().unwrap().len(), 1);
        assert_eq!(retired_ws.lock().unwrap().len(), 1);
        assert_eq!(cleared.lock().unwrap().len(), 1);
    }
}
