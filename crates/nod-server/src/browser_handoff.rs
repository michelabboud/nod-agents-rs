//! Browser-handoff HTTP endpoints (port of the
//! `/api/browser*` routes in upstream `src/server/app.ts`):
//! the owner-facing live view handed over while a turn
//! waits on a browser question (`handoff_browser_id` +
//! `active_handoff_sql`), frame-ack pacing, pointer/key
//! input, the still screen, and the done/navigate resumes.
//!
//! Frames stream as 4-byte big-endian length-prefixed
//! `application/octet-stream` (upstream hijacked reply):
//! with a `view` id the writer pauses per frame until
//! `POST /api/browser-handoff/frame-ack` signals, nudging
//! a zero-length frame every 200 ms so the client can
//! retry the ack. A 1 s poll re-resolves the handoff and
//! aborts the stream when it closes; a producer that ends
//! while the handoff stays open is reopened (upstream
//! loop). First frame must arrive within 10 s (409).
//!
//! Recorded seam: `POST /api/browser-handoff/save-login`
//! answers 404 `Vault is unavailable.` — upstream's own
//! no-`saveLogin` branch. The typed-login capture that
//! feeds it (upstream `typedHandoffLogin` /
//! `savableLogins`) has no vault-save port here yet, so
//! `/done` resumes without a `savableLogin` offer.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::Json;
use axum::Router;
use axum::body::{Body, Bytes};
use axum::extract::{Query, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use nod_ports::computer::{
    BrowserAction, BrowserActionKind, BrowserErrorCode, BrowserViewFrame, BrowserViewSink,
    Computer, HandoffInput, MouseButton, MouseEvent,
};
use serde::Deserialize;
use serde_json::{Value, json};
use sqlx::PgPool;
use tokio::sync::mpsc;
use tokio::sync::oneshot;
use tokio_stream::wrappers::ReceiverStream;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::tasks::active_handoff_sql;
use crate::{ApiError, AppState};

/// Upstream `handoffClosed` text (423 body).
const HANDOFF_CLOSED: &str = "The browser opens here when Nod hands it to you.";
const SCREEN_PAUSED: &str = "Browser observations are paused during credential entry.";
const HANDOFF_PROMPT: &str = "The owner returned control of the browser you handed them. \
     Look at the current page to see what they did there, if anything, then continue the request.";

/// One pending frame ack (upstream `browserFrameAcks` entry):
/// the stream writer registers it per frame under the client
/// `view` id and waits on the oneshot; `frame-ack` resolves it.
pub struct PendingFrameAck {
    pub turn_id: Uuid,
    pub browser_id: String,
    pub origin: Option<String>,
    acknowledge: oneshot::Sender<()>,
}

/// Shared ack map on `AppState` (upstream `browserFrameAcks`).
pub type FrameAcks = Arc<Mutex<HashMap<String, PendingFrameAck>>>;

fn api_error(status: StatusCode, message: &str) -> ApiError {
    ApiError::new(status, message)
}

fn require_pool(state: &AppState) -> Result<PgPool, ApiError> {
    state.pool.clone().ok_or_else(|| {
        api_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "database not configured: set DATABASE_URL (see docker-compose.yaml)",
        )
    })
}

fn require_browser(state: &AppState) -> Result<Arc<dyn Computer>, ApiError> {
    state
        .browser
        .clone()
        .ok_or_else(|| api_error(StatusCode::NOT_FOUND, "The browser is unavailable."))
}

/// Upstream `browserErrorMessage` (`shared/browser-errors.ts`):
/// the pinned user-facing text per browser error code.
/// `cancelled`/`locked`/`unavailable` have no upstream entry.
pub fn browser_error_message(code: BrowserErrorCode) -> Option<&'static str> {
    Some(match code {
        BrowserErrorCode::ClickIntercepted => {
            "The click was not performed because another element covers the target. Inspect the page again and dismiss the covering dialog or choose another visible control before retrying."
        }
        BrowserErrorCode::NavigationFailed => {
            "The website did not load successfully. Open another public page or retry navigation later; taking screenshots cannot recover a failed page."
        }
        BrowserErrorCode::ActionFailed => {
            "The page did not accept that browser action. Take a fresh snapshot and use a current control."
        }
        BrowserErrorCode::DialogOpen => {
            "A JavaScript dialog blocks the page, so the action did not run. Take a snapshot to read it, then use accept_dialog or dismiss_dialog."
        }
        BrowserErrorCode::NotOpen => "No page is open in the browser. Open the website first.",
        BrowserErrorCode::StartFailed => {
            "The workspace browser could not start, so no page opened."
        }
        BrowserErrorCode::Restarted => {
            "The workspace browser stopped answering, so Nod restarted it and no page opened. Open the website again."
        }
        BrowserErrorCode::ObservationFailed => {
            "The browser could not read the updated page. Take a fresh screenshot before requesting another snapshot. Keep the current page open and check its state before repeating any click or submission."
        }
        BrowserErrorCode::SnapshotScopeMissing => {
            "The snapshot selector did not match an element on the current page. Take a snapshot without a selector to read the page, or choose a selector that matches."
        }
        BrowserErrorCode::SnapshotScopeInvalid => {
            "The snapshot selector is not valid CSS. Take a snapshot without a selector to read the page, or use a valid CSS selector."
        }
        BrowserErrorCode::WaitConditionRequired => {
            "The browser wait needs exactly one condition: text, url, or load. Use waitMs to set the timeout for that condition."
        }
        BrowserErrorCode::CardPaused => {
            "A private entry document is still open. Reload it before Pi reads or controls it. Check the result before another attempt."
        }
        BrowserErrorCode::ScriptPaused => {
            "Nod filled a private value on this page, so page scripts are paused here. Use snapshot or screenshot, or reload or move on before running a script."
        }
        BrowserErrorCode::CardReload => {
            "A script ran on this document, so Nod will not enter a saved value on it. Reload the page and take a fresh snapshot before a new private operation."
        }
        BrowserErrorCode::CardField => {
            "Nod could not prepare a field for private entry, so nothing more was entered. Check the result before another attempt."
        }
        BrowserErrorCode::CardDisabled => {
            "The submit control stayed disabled. Nod did not activate it. Check the result before another attempt."
        }
        BrowserErrorCode::CardSite => {
            "The approved card field could not accept the value, so nothing more was entered. Check the result before another attempt."
        }
        BrowserErrorCode::CardTotal => {
            "An amount on the checkout page changed after the payment was approved, so Nod did not submit it. Card details were entered on the page. Check the page and the total before a new approval."
        }
        BrowserErrorCode::CardUnread => {
            "Nod could not read the checkout page text to check its amounts, so it stopped without submitting a payment. Card details may already be on the page. Check the page before another attempt."
        }
        BrowserErrorCode::CardChanged => {
            "The checkout page changed. The operation may have reached the site. Check the result before another attempt."
        }
        BrowserErrorCode::CardFrameMoved => {
            "A payment frame navigated to another site while preparing private entry, so Nod stopped without entering card details. Check the checkout and report that the card form moved before trying again."
        }
        BrowserErrorCode::TargetChanged => {
            "Nod could not confirm it was still on the page and control it checked, so nothing was done. Take a fresh snapshot and choose the control again."
        }
        BrowserErrorCode::ScriptWrites => {
            "This script changes the page, so it needs a check before it runs."
        }
        BrowserErrorCode::DownloadControl => {
            "This control is not a download link. Click it, then download without a selector to save the file it starts."
        }
        BrowserErrorCode::SessionsBusy => {
            "The browser sessions are busy, so no page opened. Finish an open browser task and retry."
        }
        BrowserErrorCode::Cancelled | BrowserErrorCode::Locked | BrowserErrorCode::Unavailable => {
            return None;
        }
    })
}

/// Upstream `handoffBrowser(turnId)`: the live handoff
/// browser id under `activeHandoffSql`, else `None`.
async fn handoff_browser(
    pool: &PgPool,
    owner_id: &str,
    turn_id: Uuid,
) -> Result<Option<String>, sqlx::Error> {
    let sql = format!(
        "SELECT u.handoff_browser_id FROM turns u \
         JOIN threads th ON th.id=u.thread_id AND th.owner_id=u.owner_id \
         WHERE u.owner_id=$1 AND u.id=$2 AND th.archived_at IS NULL AND {}",
        active_handoff_sql()
    );
    sqlx::query_scalar::<_, Option<String>>(sqlx::AssertSqlSafe(sql))
        .bind(owner_id)
        .bind(turn_id)
        .fetch_optional(pool)
        .await
        .map(|row| row.flatten())
}

async fn handoff_still_open(
    pool: &PgPool,
    owner_id: &str,
    turn_id: Uuid,
    browser_id: &str,
) -> bool {
    matches!(handoff_browser(pool, owner_id, turn_id).await, Ok(Some(id)) if id == browser_id)
}

/// Upstream `credentialEntryOpen`: latest non-queued turn
/// for the browser session is waiting on credentials.
async fn credential_entry_open(
    pool: &PgPool,
    owner_id: &str,
    thread_id: Uuid,
    session_id: &str,
) -> Result<bool, sqlx::Error> {
    let row: Option<(String, Option<String>)> = sqlx::query_as(
        "SELECT status,waiting_reason FROM turns \
         WHERE owner_id=$1 AND thread_id=$2 AND session_id=$3 AND status<>'queued' \
         ORDER BY created_at DESC,id DESC LIMIT 1",
    )
    .bind(owner_id)
    .bind(thread_id)
    .bind(session_id)
    .fetch_optional(pool)
    .await?;
    Ok(
        matches!(row, Some((status, Some(reason))) if status == "waiting" && reason == "credentials"),
    )
}

/// Upstream `readCurrentBrowser` row for the active thread.
struct CurrentBrowser {
    browser_id: String,
    title: Option<String>,
    status: String,
    last_activity_at: time::OffsetDateTime,
}

async fn read_current_browser(
    pool: &PgPool,
    owner_id: &str,
    thread_id: Uuid,
) -> Result<Option<CurrentBrowser>, sqlx::Error> {
    let row: Option<(String, Option<String>, String, time::OffsetDateTime)> = sqlx::query_as(
        "SELECT u.session_id,left(COALESCE(m.text,u.prompt),100),u.status, \
         COALESCE(e.created_at,u.created_at) \
         FROM turns u LEFT JOIN messages m ON m.id=u.message_id \
         LEFT JOIN LATERAL (SELECT created_at FROM turn_events WHERE turn_id=u.id \
           AND type IN ('tool_start','tool_complete') \
           AND (summary='browser' OR summary='browser run' OR summary LIKE 'browser %') \
           ORDER BY created_at DESC LIMIT 1) e ON true \
         WHERE u.owner_id=$1 AND u.thread_id=$2 AND e.created_at IS NOT NULL \
         ORDER BY e.created_at IS NULL,COALESCE(e.created_at,u.created_at) DESC LIMIT 1",
    )
    .bind(owner_id)
    .bind(thread_id)
    .fetch_optional(pool)
    .await?;
    Ok(row.map(
        |(browser_id, title, status, last_activity_at)| CurrentBrowser {
            browser_id,
            title,
            status,
            last_activity_at,
        },
    ))
}

async fn current_browser(State(state): State<AppState>) -> Result<Json<Value>, ApiError> {
    let pool = require_pool(&state)?;
    let thread_id = crate::thread::active_thread(&pool, &state.owner_id)
        .await
        .map_err(ApiError::from)?;
    let current = read_current_browser(&pool, &state.owner_id, thread_id)
        .await
        .map_err(ApiError::from)?;
    let value = match current {
        Some(current) => json!({
            "browserId": current.browser_id,
            "title": current.title,
            "status": current.status,
            "lastActivityAt": current
                .last_activity_at
                .format(&time::format_description::well_known::Rfc3339)
                .unwrap_or_default(),
        }),
        None => Value::Null,
    };
    Ok(Json(json!({ "currentBrowser": value })))
}

/// `GET /api/browser/screen` (upstream `readBrowserScreen`).
async fn browser_screen(State(state): State<AppState>) -> Response {
    let pool = match require_pool(&state) {
        Ok(pool) => pool,
        Err(error) => return error.into_response(),
    };
    let thread_id = match crate::thread::active_thread(&pool, &state.owner_id).await {
        Ok(thread_id) => thread_id,
        Err(error) => return ApiError::from(error).into_response(),
    };
    let browser_id = match read_current_browser(&pool, &state.owner_id, thread_id).await {
        Ok(current) => current
            .map(|current| current.browser_id)
            .unwrap_or_else(|| thread_id.to_string()),
        Err(error) => return ApiError::from(error).into_response(),
    };
    match credential_entry_open(&pool, &state.owner_id, thread_id, &browser_id).await {
        Ok(true) => return api_error(StatusCode::LOCKED, SCREEN_PAUSED).into_response(),
        Ok(false) => {}
        Err(error) => return ApiError::from(error).into_response(),
    }
    let Some(browser) = state.browser.clone() else {
        return api_error(StatusCode::NOT_FOUND, "There is no browser screen yet.").into_response();
    };
    let screen = match browser
        .screenshot(&browser_id, CancellationToken::new())
        .await
    {
        Ok(screen) => screen,
        Err(error) if error.is_locked() => {
            return api_error(StatusCode::LOCKED, SCREEN_PAUSED).into_response();
        }
        Err(error) => {
            return match browser_error_message(error.code) {
                Some(message) => {
                    ApiError::with_code(StatusCode::CONFLICT, message, error.code.as_str())
                        .into_response()
                }
                None => ApiError::internal("browser screen", error).into_response(),
            };
        }
    };
    match crate::thread::active_thread(&pool, &state.owner_id).await {
        Ok(current) if current == thread_id => {}
        Ok(_) => {
            return api_error(
                StatusCode::CONFLICT,
                "The browser session changed. Request a new view.",
            )
            .into_response();
        }
        Err(error) => return ApiError::from(error).into_response(),
    }
    match credential_entry_open(&pool, &state.owner_id, thread_id, &browser_id).await {
        Ok(true) => return api_error(StatusCode::LOCKED, SCREEN_PAUSED).into_response(),
        Ok(false) => {}
        Err(error) => return ApiError::from(error).into_response(),
    }
    let Some(screen) = screen else {
        return api_error(StatusCode::NOT_FOUND, "There is no browser screen yet.").into_response();
    };
    let status = browser.screen_status(&browser_id).await;
    let mut headers = HeaderMap::new();
    headers.insert(
        "x-screen-state",
        HeaderValue::from_str(
            &serde_json::to_value(status.state)
                .ok()
                .and_then(|value| value.as_str().map(str::to_string))
                .unwrap_or_else(|| "live".to_string()),
        )
        .unwrap_or_else(|_| HeaderValue::from_static("live")),
    );
    if let Some(captured_at) = status.captured_at
        && let Ok(value) = HeaderValue::from_str(&captured_at)
    {
        headers.insert("x-screen-captured-at", value);
    }
    headers.insert("content-type", HeaderValue::from_static("image/png"));
    (StatusCode::OK, headers, Body::from(screen)).into_response()
}

/// Strict body keys (upstream `.strict()` objects): every
/// required key present, no key outside required + optional.
fn strict_keys(
    object: &serde_json::Map<String, Value>,
    required: &[&str],
    optional: &[&str],
) -> bool {
    required.iter().all(|key| object.contains_key(*key))
        && object
            .keys()
            .all(|key| required.contains(&key.as_str()) || optional.contains(&key.as_str()))
}

fn body_turn_id(body: &Value, required: &[&str]) -> Option<Uuid> {
    let object = body.as_object()?;
    if !strict_keys(object, required, &[]) {
        return None;
    }
    object
        .get("turnId")
        .and_then(Value::as_str)
        .and_then(|value| value.parse::<Uuid>().ok())
}

/// Upstream `browserHandoffInputs` (`shared/browser-handoff.ts`):
/// one strict input with fraction coordinates, non-empty
/// text, and the `^[A-Za-z0-9+]+$` key shape.
fn parse_handoff_input(value: &Value) -> Option<HandoffInput> {
    let object = value.as_object()?;
    match object.get("type").and_then(Value::as_str)? {
        "mouse" => {
            if !strict_keys(object, &["type", "event", "x", "y"], &["button"]) {
                return None;
            }
            let event = match object.get("event").and_then(Value::as_str)? {
                "move" => MouseEvent::Move,
                "down" => MouseEvent::Down,
                "up" => MouseEvent::Up,
                _ => return None,
            };
            let fraction = |key: &str| {
                object
                    .get(key)
                    .and_then(Value::as_f64)
                    .filter(|number| number.is_finite() && (0.0..=1.0).contains(number))
            };
            let button = match object.get("button") {
                None | Some(Value::Null) => None,
                Some(Value::String(text)) => Some(match text.as_str() {
                    "left" => MouseButton::Left,
                    "middle" => MouseButton::Middle,
                    "right" => MouseButton::Right,
                    _ => return None,
                }),
                Some(_) => return None,
            };
            Some(HandoffInput::Mouse {
                event,
                x: fraction("x")?,
                y: fraction("y")?,
                button,
            })
        }
        "wheel" => {
            if !strict_keys(object, &["type", "deltaX", "deltaY"], &[]) {
                return None;
            }
            // Upstream `z.number().int()`: integer storage only.
            let int = |key: &str| {
                let value = object.get(key)?;
                if value.is_i64() || value.is_u64() {
                    value.as_i64()
                } else {
                    None
                }
            };
            Some(HandoffInput::Wheel {
                delta_x: int("deltaX")?,
                delta_y: int("deltaY")?,
            })
        }
        "text" => {
            if !strict_keys(object, &["type", "text"], &[]) {
                return None;
            }
            let text = object.get("text").and_then(Value::as_str)?;
            if text.is_empty() {
                return None;
            }
            Some(HandoffInput::Text {
                text: text.to_string(),
            })
        }
        "copy" => {
            if !strict_keys(object, &["type"], &[]) {
                return None;
            }
            Some(HandoffInput::Copy)
        }
        "key" => {
            if !strict_keys(object, &["type", "key"], &[]) {
                return None;
            }
            let key = object.get("key").and_then(Value::as_str)?;
            if key.is_empty() || !key.chars().all(|c| c.is_ascii_alphanumeric() || c == '+') {
                return None;
            }
            Some(HandoffInput::Key {
                key: key.to_string(),
            })
        }
        _ => None,
    }
}

/// `POST /api/browser-handoff/frame-ack`.
async fn frame_ack(
    State(state): State<AppState>,
    Json(body): Json<Value>,
) -> Result<Json<Value>, ApiError> {
    let object = body
        .as_object()
        .filter(|object| strict_keys(object, &["turnId", "view"], &[]))
        .ok_or_else(|| api_error(StatusCode::BAD_REQUEST, "Choose a browser frame."))?;
    let turn_id = object
        .get("turnId")
        .and_then(Value::as_str)
        .and_then(|value| value.parse::<Uuid>().ok())
        .ok_or_else(|| api_error(StatusCode::BAD_REQUEST, "Choose a browser frame."))?;
    let view = object
        .get("view")
        .and_then(Value::as_str)
        .filter(|view| !view.is_empty() && view.chars().count() <= 120)
        .ok_or_else(|| api_error(StatusCode::BAD_REQUEST, "Choose a browser frame."))?
        .to_string();
    let (browser_id, origin) = {
        let acks = state
            .browser_frame_acks
            .lock()
            .expect("browser frame ack lock");
        let pending = acks.get(&view).filter(|pending| pending.turn_id == turn_id);
        match pending {
            Some(pending) => (pending.browser_id.clone(), pending.origin.clone()),
            None => {
                return Err(api_error(
                    StatusCode::CONFLICT,
                    "The browser frame is no longer waiting.",
                ));
            }
        }
    };
    let pool = require_pool(&state)?;
    if !handoff_still_open(&pool, &state.owner_id, turn_id, &browser_id).await {
        return Err(api_error(StatusCode::LOCKED, HANDOFF_CLOSED));
    }
    if let Some(pending) = state
        .browser_frame_acks
        .lock()
        .expect("browser frame ack lock")
        .remove(&view)
    {
        let _ = pending.acknowledge.send(());
    }
    let mut value = json!({ "ok": true });
    if let Some(origin) = origin.filter(|origin| !origin.is_empty()) {
        value["origin"] = json!(origin);
    }
    Ok(Json(value))
}

/// `POST /api/browser-handoff` (pointer/wheel/key/text/copy).
async fn handoff_input(
    State(state): State<AppState>,
    Json(body): Json<Value>,
) -> Result<Json<Value>, ApiError> {
    let invalid = || {
        api_error(
            StatusCode::BAD_REQUEST,
            "Send pointer, wheel, key, text or copy input.",
        )
    };
    let object = body
        .as_object()
        .filter(|object| strict_keys(object, &["turnId", "inputs"], &[]))
        .ok_or_else(invalid)?;
    let turn_id = object
        .get("turnId")
        .and_then(Value::as_str)
        .and_then(|value| value.parse::<Uuid>().ok())
        .ok_or_else(invalid)?;
    let raw_inputs = object
        .get("inputs")
        .and_then(Value::as_array)
        .filter(|inputs| !inputs.is_empty())
        .ok_or_else(invalid)?;
    let mut inputs = Vec::with_capacity(raw_inputs.len());
    for raw in raw_inputs {
        inputs.push(parse_handoff_input(raw).ok_or_else(invalid)?);
    }
    let browser = require_browser(&state)?;
    let pool = require_pool(&state)?;
    let browser_id = handoff_browser(&pool, &state.owner_id, turn_id)
        .await
        .map_err(ApiError::from)?
        .ok_or_else(|| api_error(StatusCode::LOCKED, HANDOFF_CLOSED))?;
    let mut copied_text: Option<String> = None;
    for input in &inputs {
        if !handoff_still_open(&pool, &state.owner_id, turn_id, &browser_id).await {
            return Err(api_error(StatusCode::LOCKED, HANDOFF_CLOSED));
        }
        match browser
            .control(&browser_id, input, CancellationToken::new())
            .await
        {
            Ok(result) => {
                if matches!(input, HandoffInput::Copy) {
                    copied_text = result;
                }
            }
            Err(error) => {
                return Err(api_error(
                    StatusCode::CONFLICT,
                    browser_error_message(error.code).unwrap_or(
                        "The browser did not finish that input. Check the page before trying again.",
                    ),
                ));
            }
        }
    }
    if !handoff_still_open(&pool, &state.owner_id, turn_id, &browser_id).await {
        return Err(api_error(StatusCode::LOCKED, HANDOFF_CLOSED));
    }
    let mut value = json!({ "ok": true });
    if let Some(text) = copied_text {
        value["copiedText"] = json!(text);
    }
    Ok(Json(value))
}

/// `POST /api/browser-handoff/done` (upstream
/// `resumeAfterHandoff`): resume the handed-over turn.
/// The typed-login `savableLogin` offer is the recorded
/// seam in the module doc.
async fn handoff_done(
    State(state): State<AppState>,
    Json(body): Json<Value>,
) -> Result<Json<Value>, ApiError> {
    let turn_id = body_turn_id(&body, &["turnId"])
        .ok_or_else(|| api_error(StatusCode::BAD_REQUEST, "Choose a browser handoff."))?;
    let pool = require_pool(&state)?;
    let mut tx = pool.begin().await.map_err(ApiError::from)?;
    let open = {
        let sql = format!(
            "SELECT 1 FROM turns u \
             JOIN threads th ON th.id=u.thread_id AND th.owner_id=u.owner_id \
             WHERE u.owner_id=$1 AND u.id=$2 AND th.archived_at IS NULL AND {}",
            active_handoff_sql()
        );
        let row: Option<(i32,)> = sqlx::query_as::<_, (i32,)>(sqlx::AssertSqlSafe(sql))
            .bind(&state.owner_id)
            .bind(turn_id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(ApiError::from)?;
        row.is_some()
    };
    if !open {
        return Err(api_error(StatusCode::LOCKED, HANDOFF_CLOSED));
    }
    crate::thread::resume_turn_on_conn(
        &mut tx,
        &state.owner_id,
        turn_id,
        &format!("handoff:{turn_id}"),
        HANDOFF_PROMPT,
        false,
    )
    .await
    .map_err(|error| ApiError::internal("browser handoff resume", error))?;
    tx.commit().await.map_err(ApiError::from)?;
    state.wake.notify_one();
    Ok(Json(json!({ "ok": true })))
}

/// `POST /api/browser-handoff/navigate` (back / reload).
async fn handoff_navigate(
    State(state): State<AppState>,
    Json(body): Json<Value>,
) -> Result<Json<Value>, ApiError> {
    let invalid = || api_error(StatusCode::BAD_REQUEST, "Choose back or reload.");
    let object = body
        .as_object()
        .filter(|object| strict_keys(object, &["turnId", "action"], &[]))
        .ok_or_else(invalid)?;
    let turn_id = object
        .get("turnId")
        .and_then(Value::as_str)
        .and_then(|value| value.parse::<Uuid>().ok())
        .ok_or_else(invalid)?;
    let action = match object.get("action").and_then(Value::as_str) {
        Some("back") => BrowserActionKind::Back,
        Some("reload") => BrowserActionKind::Reload,
        _ => return Err(invalid()),
    };
    let browser = require_browser(&state)?;
    let pool = require_pool(&state)?;
    let browser_id = handoff_browser(&pool, &state.owner_id, turn_id)
        .await
        .map_err(ApiError::from)?
        .ok_or_else(|| api_error(StatusCode::LOCKED, HANDOFF_CLOSED))?;
    if let Err(error) = browser
        .act(
            &browser_id,
            &BrowserAction::new(action),
            CancellationToken::new(),
        )
        .await
    {
        return Err(api_error(
            StatusCode::CONFLICT,
            browser_error_message(error.code).unwrap_or("The page did not finish loading."),
        ));
    }
    Ok(Json(json!({ "ok": true })))
}

/// `POST /api/browser-handoff/save-login`: recorded seam
/// (see module doc) — upstream's no-`saveLogin` 404.
async fn handoff_save_login(Json(body): Json<Value>) -> Result<Json<Value>, ApiError> {
    body_turn_id(&body, &["turnId"])
        .ok_or_else(|| api_error(StatusCode::BAD_REQUEST, "Choose a browser handoff."))?;
    Err(api_error(StatusCode::NOT_FOUND, "Vault is unavailable."))
}

// ---------------------------------------------------------------------------
// GET /api/browser-handoff/stream
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize)]
struct StreamQuery {
    #[serde(rename = "turnId")]
    turn_id: Uuid,
    view: Option<String>,
}

/// Cancels the view producer when the owning future/task
/// drops (client disconnect before or during the stream).
struct CancelOnDrop(CancellationToken);

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

fn spawn_view_producer(
    browser: Arc<dyn Computer>,
    browser_id: String,
    cancel: CancellationToken,
    frame_tx: mpsc::UnboundedSender<BrowserViewFrame>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let sink: BrowserViewSink = Arc::new(move |frame| {
            let _ = frame_tx.send(frame);
        });
        let _ = browser.view_stream(&browser_id, cancel, sink).await;
    })
}

type OutSender = mpsc::Sender<Result<Bytes, std::convert::Infallible>>;

async fn send_chunk(out_tx: &OutSender, chunk: Bytes, cancel: &CancellationToken) -> bool {
    // Race the send with cancellation: a frozen client that stops
    // reading fills the bounded out channel, and the writer must
    // still end promptly on shutdown instead of pending until the
    // drain abort.
    tokio::select! {
        biased;
        _ = cancel.cancelled() => false,
        result = out_tx.send(Ok(chunk)) => result.is_ok(),
    }
}

fn remove_ack(acks: &FrameAcks, view: &str) {
    let _ = acks.lock().expect("browser frame ack lock").remove(view);
}

/// The stream writer loop (upstream hijacked-stream body):
/// write each frame, pause for the ack when a `view` id is
/// set (200 ms zero-length nudges, 1 s handoff poll),
/// reopen the producer when it ends under a still-open
/// handoff, and end the body when the handoff closes.
#[allow(clippy::too_many_arguments)]
async fn run_handoff_stream(
    pool: PgPool,
    owner_id: String,
    turn_id: Uuid,
    browser: Arc<dyn Computer>,
    browser_id: String,
    view_id: Option<String>,
    acks: FrameAcks,
    cancel: CancellationToken,
    _cancel_guard: CancelOnDrop,
    mut producer: tokio::task::JoinHandle<()>,
    mut frame_rx: mpsc::UnboundedReceiver<BrowserViewFrame>,
    mut current: BrowserViewFrame,
    out_tx: OutSender,
) {
    'outer: loop {
        let len = u32::try_from(current.image.len()).unwrap_or(u32::MAX);
        if !send_chunk(&out_tx, Bytes::copy_from_slice(&len.to_be_bytes()), &cancel).await {
            break;
        }
        if !send_chunk(&out_tx, Bytes::from(current.image.clone()), &cancel).await {
            break;
        }
        if let Some(view) = &view_id {
            let (ack_tx, mut ack_rx) = oneshot::channel::<()>();
            acks.lock().expect("browser frame ack lock").insert(
                view.clone(),
                PendingFrameAck {
                    turn_id,
                    browser_id: browser_id.clone(),
                    origin: current.origin.clone(),
                    acknowledge: ack_tx,
                },
            );
            let mut nudges: u32 = 0;
            loop {
                tokio::select! {
                    _ = &mut ack_rx => break,
                    _ = cancel.cancelled() => {
                        remove_ack(&acks, view);
                        break 'outer;
                    }
                    _ = tokio::time::sleep(Duration::from_millis(200)) => {
                        nudges += 1;
                        if nudges.is_multiple_of(5)
                            && !handoff_still_open(&pool, &owner_id, turn_id, &browser_id)
                                .await
                        {
                            remove_ack(&acks, view);
                            break 'outer;
                        }
                        if !send_chunk(&out_tx, Bytes::from_static(&[0, 0, 0, 0]), &cancel).await {
                            remove_ack(&acks, view);
                            break 'outer;
                        }
                    }
                }
            }
            remove_ack(&acks, view);
        }
        // Next frame, with the 1 s validity poll while waiting.
        let next = loop {
            tokio::select! {
                frame = frame_rx.recv() => break frame,
                _ = cancel.cancelled() => break None,
                _ = tokio::time::sleep(Duration::from_secs(1)) => {
                    if !handoff_still_open(&pool, &owner_id, turn_id, &browser_id).await {
                        break 'outer;
                    }
                }
            }
        };
        match next {
            Some(frame) => current = frame,
            None => {
                if cancel.is_cancelled()
                    || !handoff_still_open(&pool, &owner_id, turn_id, &browser_id).await
                {
                    break;
                }
                // Producer ended under an open handoff: reopen
                // (upstream stream-reopen loop), bounded by the
                // same 10 s first-frame wait.
                let (frame_tx, rx) = mpsc::unbounded_channel::<BrowserViewFrame>();
                producer = spawn_view_producer(
                    browser.clone(),
                    browser_id.clone(),
                    cancel.clone(),
                    frame_tx,
                );
                frame_rx = rx;
                let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
                let reopened = loop {
                    tokio::select! {
                        frame = frame_rx.recv() => break frame,
                        _ = cancel.cancelled() => break None,
                        _ = tokio::time::sleep(Duration::from_secs(1)) => {
                            if tokio::time::Instant::now() >= deadline
                                || !handoff_still_open(&pool, &owner_id, turn_id, &browser_id)
                                    .await
                            {
                                break None;
                            }
                        }
                    }
                };
                match reopened {
                    Some(frame) => current = frame,
                    None => break,
                }
            }
        }
    }
    if let Some(view) = &view_id {
        remove_ack(&acks, view);
    }
    cancel.cancel();
    producer.abort();
}

/// `GET /api/browser-handoff/stream?turnId=&view=`.
async fn handoff_stream(
    State(state): State<AppState>,
    Query(query): Query<StreamQuery>,
) -> Result<Response, ApiError> {
    if query
        .view
        .as_ref()
        .is_some_and(|view| view.is_empty() || view.chars().count() > 120)
    {
        return Err(api_error(
            StatusCode::BAD_REQUEST,
            "Choose a browser handoff view.",
        ));
    }
    let browser = require_browser(&state)?;
    let pool = require_pool(&state)?;
    let turn_id = query.turn_id;
    let browser_id = handoff_browser(&pool, &state.owner_id, turn_id)
        .await
        .map_err(ApiError::from)?
        .ok_or_else(|| api_error(StatusCode::LOCKED, HANDOFF_CLOSED))?;
    // Plan 03 slice 3A: derive from the shared server shutdown
    // token so an active handoff stream stops when the server
    // shuts down; cancelling this child never cancels the parent.
    let cancel = state.shutdown_token.child_token();
    let guard = CancelOnDrop(cancel.clone());
    let (frame_tx, mut frame_rx) = mpsc::unbounded_channel::<BrowserViewFrame>();
    let producer = spawn_view_producer(
        browser.clone(),
        browser_id.clone(),
        cancel.clone(),
        frame_tx,
    );
    enum FirstFrame {
        Frame(BrowserViewFrame),
        Closed,
        Cancelled,
    }
    // Race the first-frame wait with cancellation: a shutdown
    // during this phase must end the handler promptly, not after
    // the full 10 s wait (which would consume the drain budget
    // and only then answer).
    let first = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::select! {
            biased;
            _ = cancel.cancelled() => FirstFrame::Cancelled,
            frame = frame_rx.recv() => match frame {
                Some(frame) => FirstFrame::Frame(frame),
                None => FirstFrame::Closed,
            },
        }
    })
    .await;
    let first = match first {
        Ok(FirstFrame::Frame(frame)) => frame,
        Ok(FirstFrame::Cancelled) => {
            producer.abort();
            return Err(api_error(StatusCode::SERVICE_UNAVAILABLE, HANDOFF_CLOSED));
        }
        Ok(FirstFrame::Closed) => {
            cancel.cancel();
            producer.abort();
            if !handoff_still_open(&pool, &state.owner_id, turn_id, &browser_id).await {
                return Err(api_error(StatusCode::LOCKED, HANDOFF_CLOSED));
            }
            return Err(api_error(
                StatusCode::CONFLICT,
                "Nod's browser is not showing a page.",
            ));
        }
        Err(_) => {
            cancel.cancel();
            producer.abort();
            if !handoff_still_open(&pool, &state.owner_id, turn_id, &browser_id).await {
                return Err(api_error(StatusCode::LOCKED, HANDOFF_CLOSED));
            }
            return Err(api_error(
                StatusCode::CONFLICT,
                "The browser view did not start. Try opening it again.",
            ));
        }
    };
    if !handoff_still_open(&pool, &state.owner_id, turn_id, &browser_id).await {
        cancel.cancel();
        producer.abort();
        return Err(api_error(StatusCode::LOCKED, HANDOFF_CLOSED));
    }
    let (out_tx, out_rx) = mpsc::channel::<Result<Bytes, std::convert::Infallible>>(16);
    tokio::spawn(run_handoff_stream(
        pool,
        state.owner_id.clone(),
        turn_id,
        browser,
        browser_id,
        query.view.clone(),
        state.browser_frame_acks.clone(),
        cancel,
        guard,
        producer,
        frame_rx,
        first,
        out_tx,
    ));
    let mut headers = HeaderMap::new();
    headers.insert(
        "content-type",
        HeaderValue::from_static("application/octet-stream"),
    );
    headers.insert(
        "cache-control",
        HeaderValue::from_static("no-store, no-transform"),
    );
    headers.insert(
        "x-content-type-options",
        HeaderValue::from_static("nosniff"),
    );
    headers.insert("x-accel-buffering", HeaderValue::from_static("no"));
    Ok((
        StatusCode::OK,
        headers,
        Body::from_stream(ReceiverStream::new(out_rx)),
    )
        .into_response())
}

pub fn routes() -> Router<AppState> {
    Router::new()
        .route("/api/browser", get(current_browser))
        .route("/api/browser/screen", get(browser_screen))
        .route("/api/browser-handoff/stream", get(handoff_stream))
        .route("/api/browser-handoff/frame-ack", post(frame_ack))
        .route("/api/browser-handoff", post(handoff_input))
        .route("/api/browser-handoff/done", post(handoff_done))
        .route("/api/browser-handoff/navigate", post(handoff_navigate))
        .route("/api/browser-handoff/save-login", post(handoff_save_login))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn handoff_input_parses_strict_shapes() {
        let mouse = parse_handoff_input(&json!({
            "type": "mouse", "event": "down", "x": 0.25, "y": 1, "button": "left"
        }))
        .expect("mouse");
        assert_eq!(
            mouse,
            HandoffInput::Mouse {
                event: MouseEvent::Down,
                x: 0.25,
                y: 1.0,
                button: Some(MouseButton::Left),
            }
        );
        assert_eq!(
            parse_handoff_input(&json!({ "type": "wheel", "deltaX": -3, "deltaY": 40 })),
            Some(HandoffInput::Wheel {
                delta_x: -3,
                delta_y: 40
            })
        );
        assert_eq!(
            parse_handoff_input(&json!({ "type": "text", "text": "hi" })),
            Some(HandoffInput::Text {
                text: "hi".to_string()
            })
        );
        assert_eq!(
            parse_handoff_input(&json!({ "type": "copy" })),
            Some(HandoffInput::Copy)
        );
        assert_eq!(
            parse_handoff_input(&json!({ "type": "key", "key": "Enter" })),
            Some(HandoffInput::Key {
                key: "Enter".to_string()
            })
        );
    }

    #[test]
    fn handoff_input_rejects_loose_shapes() {
        // Out-of-range fraction, extra key, empty text, bad
        // key characters, non-integer wheel delta, unknown type.
        assert!(
            parse_handoff_input(&json!({ "type": "mouse", "event": "move", "x": 1.5, "y": 0 }))
                .is_none()
        );
        assert!(parse_handoff_input(&json!({ "type": "copy", "extra": true })).is_none());
        assert!(parse_handoff_input(&json!({ "type": "text", "text": "" })).is_none());
        assert!(parse_handoff_input(&json!({ "type": "key", "key": "Enter Key" })).is_none());
        assert!(
            parse_handoff_input(&json!({ "type": "wheel", "deltaX": 1.5, "deltaY": 0 })).is_none()
        );
        assert!(parse_handoff_input(&json!({ "type": "drag" })).is_none());
        assert!(parse_handoff_input(&json!({ "event": "move" })).is_none());
    }

    #[test]
    fn browser_error_messages_match_upstream_codes() {
        assert_eq!(
            browser_error_message(BrowserErrorCode::NotOpen),
            Some("No page is open in the browser. Open the website first.")
        );
        assert_eq!(
            browser_error_message(BrowserErrorCode::TargetChanged),
            Some(
                "Nod could not confirm it was still on the page and control it checked, so nothing was done. Take a fresh snapshot and choose the control again."
            )
        );
        assert_eq!(browser_error_message(BrowserErrorCode::Locked), None);
        assert_eq!(browser_error_message(BrowserErrorCode::Unavailable), None);
        assert_eq!(browser_error_message(BrowserErrorCode::Cancelled), None);
    }
}
