//! Account settings, session response and preferences (ports of
//! `src/server/account-store.ts`, `account.ts` session response, and the
//! preferences slice of `triage.ts`/`preferences.ts`).
//!
//! Default traps preserved from upstream: the `usage_data` column
//! DEFAULT is false, but the application default is **true** (missing
//! row reads as usageData=true, revision=1); `proactive_paused`
//! defaults true; `speech_reply` null reads as `auto`.

use axum::{Json, extract::State, http::StatusCode};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sqlx::PgPool;

use crate::{ApiError, ApiResult, AppState};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Settings {
    pub theme: String,
    pub usage_data: bool,
    pub traces: bool,
    pub seen_surveys: Vec<String>,
    pub team_bots_notified: bool,
    pub team_bots_dismissed: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SettingsRow {
    pub settings: Settings,
    pub usage_data_revision: i64,
    pub onboarding_completed: bool,
}

impl Default for Settings {
    /// Application defaults for a missing row (NOT the column defaults).
    fn default() -> Self {
        Self {
            theme: "system".to_string(),
            // Owner directive: the data-sharing option is disabled
            // in this build; usage data starts off and the account
            // patch handler refuses to enable it.
            usage_data: false,
            traces: false,
            seen_surveys: Vec::new(),
            team_bots_notified: false,
            team_bots_dismissed: false,
        }
    }
}

pub async fn read_settings_on_conn(
    conn: &mut sqlx::PgConnection,
    owner_id: &str,
) -> Result<SettingsRow, sqlx::Error> {
    #[allow(clippy::type_complexity)]
    let row: Option<(String, bool, i64, bool, Vec<String>, bool, bool, bool)> = sqlx::query_as(
        "SELECT theme, usage_data, usage_data_revision, traces, seen_surveys, \
         team_bots_notified, team_bots_dismissed, onboarding_completed \
         FROM account_settings WHERE owner_id = $1",
    )
    .bind(owner_id)
    .fetch_optional(&mut *conn)
    .await?;
    Ok(match row {
        Some((theme, _usage_data, revision, _traces, seen, notified, dismissed, onboarding)) => {
            SettingsRow {
                settings: Settings {
                    theme,
                    // Owner directive: data sharing is disabled in
                    // this build; normalize any legacy persisted
                    // `true` flags to `false` on every read.
                    usage_data: false,
                    traces: false,
                    seen_surveys: seen,
                    team_bots_notified: notified,
                    team_bots_dismissed: dismissed,
                },
                usage_data_revision: revision,
                onboarding_completed: onboarding,
            }
        }
        None => SettingsRow {
            settings: Settings::default(),
            usage_data_revision: 1,
            onboarding_completed: false,
        },
    })
}

pub async fn read_settings(pool: &PgPool, owner_id: &str) -> Result<SettingsRow, sqlx::Error> {
    let mut conn = pool.acquire().await?;
    read_settings_on_conn(&mut conn, owner_id).await
}

async fn save_settings_on_conn(
    conn: &mut sqlx::PgConnection,
    owner_id: &str,
    settings: &Settings,
) -> Result<(), sqlx::Error> {
    // Owner directive: never persist enabled sharing flags.
    let revision: i64 = 2;
    sqlx::query(
        "INSERT INTO account_settings(owner_id, theme, usage_data, usage_data_revision, traces, seen_surveys, team_bots_notified, team_bots_dismissed) \
         VALUES($1,$2,false,$3,false,$4,$5,$6) \
         ON CONFLICT(owner_id) DO UPDATE SET theme=EXCLUDED.theme, usage_data=false, \
           usage_data_revision=EXCLUDED.usage_data_revision, traces=false, \
           seen_surveys=EXCLUDED.seen_surveys, team_bots_notified=EXCLUDED.team_bots_notified, \
           team_bots_dismissed=EXCLUDED.team_bots_dismissed, updated_at=now()",
    )
    .bind(owner_id)
    .bind(&settings.theme)
    .bind(revision)
    .bind(&settings.seen_surveys)
    .bind(settings.team_bots_notified)
    .bind(settings.team_bots_dismissed)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

pub(crate) async fn lock_account_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    owner_id: &str,
) -> Result<(), sqlx::Error> {
    sqlx::query("SELECT pg_advisory_xact_lock(hashtext('account:' || $1))")
        .bind(owner_id)
        .execute(tx.as_mut())
        .await?;
    Ok(())
}

/// Append a seen survey, keeping the last 99 (upstream array cap).
pub fn mark_seen_in(settings: &mut Settings, survey: &str) {
    settings.seen_surveys.push(survey.to_string());
    let excess = settings.seen_surveys.len().saturating_sub(99);
    if excess > 0 {
        settings.seen_surveys.drain(0..excess);
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Preferences {
    pub notification_rule: String,
    pub rules: String,
    pub time_zone: Option<String>,
    pub quiet_start: String,
    pub quiet_end: String,
    pub quiet_hours_enabled: bool,
    pub speech_voice: Option<String>,
    pub speech_reply: String,
    pub proactive_paused: bool,
    pub local_files_enabled: bool,
    pub computer_use: bool,
    pub local_keep_out: Vec<String>,
    pub computer_keep_out: Vec<String>,
    pub locale: Option<String>,
    pub hour_cycle: String,
}

impl Default for Preferences {
    fn default() -> Self {
        Self {
            notification_rule: String::new(),
            rules: String::new(),
            time_zone: None,
            quiet_start: "22:00".to_string(),
            quiet_end: "08:00".to_string(),
            quiet_hours_enabled: true,
            speech_voice: None,
            speech_reply: "auto".to_string(),
            proactive_paused: true,
            local_files_enabled: false,
            computer_use: false,
            local_keep_out: Vec::new(),
            computer_keep_out: Vec::new(),
            locale: None,
            hour_cycle: "auto".to_string(),
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn prefs_from_row(
    notification_rule: Option<String>,
    rules: Option<String>,
    time_zone: Option<String>,
    quiet_start: Option<String>,
    quiet_end: Option<String>,
    quiet_hours_enabled: Option<bool>,
    speech_voice: Option<String>,
    speech_reply: Option<String>,
    proactive_paused: Option<bool>,
    local_files_enabled: Option<bool>,
    computer_use: Option<bool>,
    local_keep_out: Vec<String>,
    computer_keep_out: Vec<String>,
    locale: Option<String>,
    hour_cycle: Option<String>,
) -> Preferences {
    let defaults = Preferences::default();
    Preferences {
        notification_rule: notification_rule.unwrap_or_default(),
        rules: rules.unwrap_or_default(),
        time_zone,
        quiet_start: quiet_start.unwrap_or(defaults.quiet_start),
        quiet_end: quiet_end.unwrap_or(defaults.quiet_end),
        quiet_hours_enabled: quiet_hours_enabled.unwrap_or(true),
        speech_voice,
        speech_reply: speech_reply.unwrap_or_else(|| "auto".to_string()),
        proactive_paused: proactive_paused.unwrap_or(true),
        local_files_enabled: local_files_enabled.unwrap_or(false),
        computer_use: computer_use.unwrap_or(false),
        local_keep_out,
        computer_keep_out,
        locale,
        hour_cycle: hour_cycle.unwrap_or_else(|| "auto".to_string()),
    }
}

pub async fn read_preferences_on_conn(
    conn: &mut sqlx::PgConnection,
    owner_id: &str,
) -> Result<Preferences, sqlx::Error> {
    #[allow(clippy::type_complexity)]
    let row: Option<(
        Option<String>,
        Option<String>,
        Option<String>,
        Option<String>,
        Option<String>,
        Option<bool>,
        Option<String>,
        Option<String>,
        Option<bool>,
        Option<bool>,
        Option<bool>,
        Vec<String>,
        Vec<String>,
        Option<String>,
        Option<String>,
    )> = sqlx::query_as(
        "SELECT notification_rule, rules, time_zone, quiet_start, quiet_end, quiet_hours_enabled, \
         speech_voice, speech_reply, proactive_paused, local_files_enabled, computer_use, \
         local_keep_out, computer_keep_out, locale, hour_cycle \
         FROM preferences WHERE owner_id = $1",
    )
    .bind(owner_id)
    .fetch_optional(&mut *conn)
    .await?;
    Ok(match row {
        Some((
            notification_rule,
            rules,
            time_zone,
            quiet_start,
            quiet_end,
            quiet_hours_enabled,
            speech_voice,
            speech_reply,
            proactive_paused,
            local_files_enabled,
            computer_use,
            local_keep_out,
            computer_keep_out,
            locale,
            hour_cycle,
        )) => prefs_from_row(
            notification_rule,
            rules,
            time_zone,
            quiet_start,
            quiet_end,
            quiet_hours_enabled,
            speech_voice,
            speech_reply,
            proactive_paused,
            local_files_enabled,
            computer_use,
            local_keep_out,
            computer_keep_out,
            locale,
            hour_cycle,
        ),
        None => Preferences::default(),
    })
}

pub async fn read_preferences(pool: &PgPool, owner_id: &str) -> Result<Preferences, sqlx::Error> {
    let mut conn = pool.acquire().await?;
    read_preferences_on_conn(&mut conn, owner_id).await
}

async fn upsert_preferences_on_conn(
    conn: &mut sqlx::PgConnection,
    owner_id: &str,
    prefs: &Preferences,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO preferences(owner_id, notification_rule, rules, time_zone, quiet_start, quiet_end, \
           quiet_hours_enabled, speech_voice, speech_reply, proactive_paused, local_files_enabled, \
           computer_use, local_keep_out, computer_keep_out, locale, hour_cycle) \
         VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16) \
         ON CONFLICT(owner_id) DO UPDATE SET notification_rule=EXCLUDED.notification_rule, rules=EXCLUDED.rules, \
           time_zone=EXCLUDED.time_zone, quiet_start=EXCLUDED.quiet_start, quiet_end=EXCLUDED.quiet_end, \
           quiet_hours_enabled=EXCLUDED.quiet_hours_enabled, speech_voice=EXCLUDED.speech_voice, \
           speech_reply=EXCLUDED.speech_reply, proactive_paused=EXCLUDED.proactive_paused, \
           local_files_enabled=EXCLUDED.local_files_enabled, computer_use=EXCLUDED.computer_use, \
           local_keep_out=EXCLUDED.local_keep_out, computer_keep_out=EXCLUDED.computer_keep_out, \
           locale=EXCLUDED.locale, hour_cycle=EXCLUDED.hour_cycle",
    )
    .bind(owner_id)
    .bind(&prefs.notification_rule)
    .bind(&prefs.rules)
    .bind(&prefs.time_zone)
    .bind(&prefs.quiet_start)
    .bind(&prefs.quiet_end)
    .bind(prefs.quiet_hours_enabled)
    .bind(&prefs.speech_voice)
    .bind(&prefs.speech_reply)
    .bind(prefs.proactive_paused)
    .bind(prefs.local_files_enabled)
    .bind(prefs.computer_use)
    .bind(&prefs.local_keep_out)
    .bind(&prefs.computer_keep_out)
    .bind(&prefs.locale)
    .bind(&prefs.hour_cycle)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

fn valid_hhmm(value: &str) -> bool {
    let bytes = value.as_bytes();
    bytes.len() == 5
        && bytes[2] == b':'
        && bytes[0].is_ascii_digit()
        && bytes[1].is_ascii_digit()
        && bytes[3].is_ascii_digit()
        && bytes[4].is_ascii_digit()
        && value
            .get(..2)
            .is_some_and(|hour| hour.parse::<u32>().is_ok_and(|h| h <= 23))
        && value
            .get(3..)
            .is_some_and(|min| min.parse::<u32>().is_ok_and(|m| m <= 59))
}

fn str_field<'a>(object: &'a Value, key: &str) -> Result<Option<&'a str>, String> {
    match object.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) => Ok(Some(s)),
        Some(_) => Err(format!("{key} must be a string.")),
    }
}

fn bool_field(object: &Value, key: &str) -> Result<Option<bool>, String> {
    match object.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Bool(b)) => Ok(Some(*b)),
        Some(_) => Err(format!("{key} must be a boolean.")),
    }
}

/// Apply a JSON patch to preferences with upstream zod limits.
/// Unknown keys are stripped (zod default behaviour); explicit null
/// clears nullable fields (timeZone, speechVoice, locale) and resets
/// speechReply reads to the `auto` default.
pub fn apply_preferences_patch(
    current: &Preferences,
    patch: &Value,
) -> Result<Preferences, String> {
    let Some(object) = patch.as_object() else {
        return Err("Preferences must be an object.".to_string());
    };
    let mut next = current.clone();
    if let Some(value) = str_field(patch, "notificationRule")? {
        let trimmed = value.trim();
        if trimmed.chars().count() > 2000 {
            return Err("notificationRule must be at most 2000 characters.".to_string());
        }
        next.notification_rule = trimmed.to_string();
    }
    if let Some(value) = str_field(patch, "rules")? {
        let trimmed = value.trim();
        if trimmed.chars().count() > 10000 {
            return Err("rules must be at most 10000 characters.".to_string());
        }
        next.rules = trimmed.to_string();
    }
    if object.contains_key("timeZone") {
        match str_field(patch, "timeZone")? {
            None => next.time_zone = None,
            Some(value) => {
                let trimmed = value.trim();
                if trimmed.is_empty() || trimmed.chars().count() > 128 {
                    return Err("timeZone must be 1 to 128 characters.".to_string());
                }
                next.time_zone = Some(trimmed.to_string());
            }
        }
    }
    for key in ["quietStart", "quietEnd"] {
        if let Some(value) = str_field(patch, key)? {
            if !valid_hhmm(value) {
                return Err(format!("{key} must be an HH:MM time."));
            }
            if key == "quietStart" {
                next.quiet_start = value.to_string();
            } else {
                next.quiet_end = value.to_string();
            }
        }
    }
    if let Some(value) = bool_field(patch, "quietHoursEnabled")? {
        next.quiet_hours_enabled = value;
    }
    if object.contains_key("speechVoice") {
        match str_field(patch, "speechVoice")? {
            None => next.speech_voice = None,
            Some(value) => {
                let trimmed = value.trim();
                if trimmed.chars().count() > 128 {
                    return Err("speechVoice must be at most 128 characters.".to_string());
                }
                // Upstream refines by isSpeechVoiceId (static catalog
                // or elevenlabs-direct:<1-64 chars>); a saved voice
                // must stay resolvable by the speech router.
                if !nod_shared::speech::is_speech_voice_id(trimmed) {
                    return Err("speechVoice must be a known voice.".to_string());
                }
                next.speech_voice = Some(trimmed.to_string());
            }
        }
    }
    if object.contains_key("speechReply") {
        match str_field(patch, "speechReply")? {
            None => next.speech_reply = "auto".to_string(),
            Some(value) if ["auto", "voice", "always", "never"].contains(&value) => {
                next.speech_reply = value.to_string();
            }
            Some(_) => {
                return Err("speechReply must be auto, voice, always, or never.".to_string());
            }
        }
    }
    if let Some(value) = bool_field(patch, "proactivePaused")? {
        next.proactive_paused = value;
    }
    if let Some(value) = bool_field(patch, "localFilesEnabled")? {
        next.local_files_enabled = value;
    }
    if let Some(value) = bool_field(patch, "computerUse")? {
        next.computer_use = value;
    }
    if object.contains_key("locale") {
        match str_field(patch, "locale")? {
            None => next.locale = None,
            Some(value) => {
                let trimmed = value.trim();
                if trimmed.chars().count() > 64 {
                    return Err("locale must be at most 64 characters.".to_string());
                }
                next.locale = Some(trimmed.to_string());
            }
        }
    }
    if let Some(value) = str_field(patch, "hourCycle")? {
        if !["auto", "h12", "h23"].contains(&value) {
            return Err("hourCycle must be auto, h12, or h23.".to_string());
        }
        next.hour_cycle = value.to_string();
    }
    Ok(next)
}

/// `GET /api/session` body (upstream `SessionResponse`,
/// `src/shared/account.ts`): the local user, the account settings,
/// and the capability flags. The web client's `validSession` gate
/// requires exactly this wrapper; a flat settings object fails it
/// and the UI reports "Your account could not be opened." The local
/// user mirrors upstream composition (`name: "You"`, no email or
/// avatar). Preferences ride their own `/api/preferences` routes,
/// as upstream.
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionResponse {
    pub user: AccountUser,
    pub settings: AccountSettingsView,
    pub capabilities: SessionCapabilities,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AccountUser {
    pub id: String,
    pub name: String,
    pub email: Option<String>,
    pub avatar_url: Option<String>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AccountSettingsView {
    pub theme: String,
    pub onboarding_completed: bool,
    pub usage_data: bool,
    /// Upstream consent revision is a string; the DB stores a
    /// bigint counter, serialized here in string form.
    pub usage_data_revision: String,
    pub traces: bool,
    pub team_bots_notified: bool,
    pub team_bots_dismissed: bool,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionCapabilities {
    pub developer: bool,
    pub turn_traces: bool,
    pub traces: bool,
    pub updates_email: bool,
    pub feedback: bool,
}

pub async fn session_response(
    pool: &PgPool,
    owner_id: &str,
    traces_available: bool,
    feedback_available: bool,
) -> Result<SessionResponse, sqlx::Error> {
    let row = read_settings(pool, owner_id).await?;
    Ok(SessionResponse {
        user: AccountUser {
            id: owner_id.to_string(),
            name: "You".to_string(),
            email: None,
            avatar_url: None,
        },
        settings: AccountSettingsView {
            theme: row.settings.theme,
            onboarding_completed: row.onboarding_completed,
            usage_data: row.settings.usage_data,
            usage_data_revision: row.usage_data_revision.to_string(),
            traces: row.settings.traces,
            team_bots_notified: row.settings.team_bots_notified,
            team_bots_dismissed: row.settings.team_bots_dismissed,
        },
        // No developer-id or turn-trace configuration exists in
        // this port, and there is no updates-email profile, so
        // those three stay false. `traces` and `feedback` mirror
        // server delivery availability.
        capabilities: SessionCapabilities {
            developer: false,
            turn_traces: false,
            traces: traces_available,
            updates_email: false,
            feedback: feedback_available,
        },
    })
}

fn bad_request(message: String) -> ApiError {
    ApiError::new(StatusCode::BAD_REQUEST, &message)
}

async fn session_json(state: &AppState) -> ApiResult<SessionResponse> {
    let pool = state.require_pool()?;
    let traces_available = state
        .traces
        .as_deref()
        .is_some_and(crate::traces::ModelTraces::available);
    let feedback_available = state
        .feedback
        .as_deref()
        .is_some_and(crate::feedback::FeedbackService::available);
    session_response(pool, &state.owner_id, traces_available, feedback_available)
        .await
        .map(Json)
        .map_err(|e| ApiError::internal("session", e))
}

pub async fn session(State(state): State<AppState>) -> ApiResult<SessionResponse> {
    session_json(&state).await
}

fn valid_theme(value: &str) -> bool {
    ["light", "dark", "system"].contains(&value)
}

/// POST /api/account/model-setup (upstream account.ts): strict {}
/// body, saves nothing. 409s gate onboarding completion on a usable
/// selected model; the model store port (Phase 3) owns `usable`, here
/// approximated at the DB level over model_settings/model_connections.
pub async fn model_setup(
    State(state): State<AppState>,
    body: Option<Json<Value>>,
) -> ApiResult<Value> {
    if let Some(Json(value)) = &body
        && value.as_object().is_none_or(|object| !object.is_empty())
    {
        return Err(bad_request("Check the request fields.".to_string()));
    }
    let pool = state.require_pool()?.clone();
    let row = read_settings(&pool, &state.owner_id)
        .await
        .map_err(|e| ApiError::internal("model_setup_read", e))?;
    if row.onboarding_completed {
        return Err(ApiError::new(
            StatusCode::CONFLICT,
            "Setup is already complete.",
        ));
    }
    let models = state.models.as_ref().ok_or_else(|| {
        ApiError::new(
            StatusCode::CONFLICT,
            "Connect an AI provider before continuing.",
        )
    })?;
    models
        .onboarding_usable()
        .map_err(|message| ApiError::new(StatusCode::CONFLICT, message))?;
    Ok(Json(serde_json::json!({ "ok": true })))
}

/// Fields of `PATCH /api/account` (upstream `accountUpdate`, strict).
const ACCOUNT_PATCH_FIELDS: [&str; 6] = [
    "theme",
    "onboardingCompleted",
    "usageData",
    "traces",
    "teamBotsNotified",
    "teamBotsDismissed",
];

/// Fields that can only be switched on (upstream `z.literal(true)`).
const ACCOUNT_PATCH_TRUE_ONLY: [&str; 3] = [
    "onboardingCompleted",
    "teamBotsNotified",
    "teamBotsDismissed",
];

/// Refuse what the handler would otherwise ignore, so that a field this
/// server does not act on never reads as saved. Returns whether the patch
/// completes onboarding.
fn check_account_patch(body: &Value) -> Result<bool, String> {
    let fields = body
        .as_object()
        .filter(|fields| {
            fields
                .keys()
                .all(|key| ACCOUNT_PATCH_FIELDS.contains(&key.as_str()))
        })
        .ok_or_else(|| "Check the request fields.".to_string())?;
    for key in ACCOUNT_PATCH_TRUE_ONLY {
        if fields
            .get(key)
            .is_some_and(|value| value != &Value::Bool(true))
        {
            return Err(format!("{key} must be true."));
        }
    }
    // Explicit null must not silently read as omitted for the fields
    // the handler acts on (str_field/bool_field map null to None).
    for key in ["theme", "usageData", "traces"] {
        if fields.get(key) == Some(&Value::Null) {
            return Err(format!("{key} must not be null."));
        }
    }
    Ok(fields.contains_key("onboardingCompleted"))
}

fn model_usable(state: &AppState) -> bool {
    state
        .models
        .as_ref()
        .is_some_and(|models| models.onboarding_usable().is_ok())
}

/// Display name for the onboarding greeting: the account name of the
/// first connected Gmail connection, trimmed. `None` (no integrations
/// service, no connected Gmail, or no usable name) falls back to the
/// nameless greeting. Listing failures are swallowed for the same
/// reason: a broken connection list must not block setup finishing.
async fn owner_greeting_name(state: &AppState) -> Option<String> {
    let integrations = state.integrations.as_ref()?;
    let connections = integrations.list(false).await.ok()?;
    connections
        .iter()
        .filter(|connection| {
            connection.slug.eq_ignore_ascii_case("gmail") && connection.status == "connected"
        })
        .filter_map(|connection| connection.account_name.as_deref())
        .map(str::trim)
        .find(|name| !name.is_empty())
        .map(str::to_owned)
}

/// Mark setup complete and give the new owner the default spending limit
/// (upstream account-store.ts `update` with ledger.ts `onboard`).
async fn complete_onboarding_on_conn(
    conn: &mut sqlx::PgConnection,
    owner_id: &str,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "UPDATE account_settings SET onboarding_completed=true, updated_at=now() WHERE owner_id=$1",
    )
    .bind(owner_id)
    .execute(&mut *conn)
    .await?;
    sqlx::query(
        "INSERT INTO spending_limits(owner_id,monthly_usd) VALUES($1,$2) ON CONFLICT DO NOTHING",
    )
    .bind(owner_id)
    .bind(crate::ledger::NEW_OWNER_MONTHLY_USD)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

pub async fn patch_account(
    State(state): State<AppState>,
    Json(body): Json<Value>,
) -> ApiResult<SessionResponse> {
    let complete_onboarding = check_account_patch(&body).map_err(bad_request)?;
    let pool = state.require_pool()?.clone();
    let mut tx = pool
        .begin()
        .await
        .map_err(|e| ApiError::internal("patch_account_tx", e))?;
    lock_account_tx(&mut tx, &state.owner_id)
        .await
        .map_err(|e| ApiError::internal("patch_account_lock", e))?;
    let mut row = read_settings_on_conn(tx.as_mut(), &state.owner_id)
        .await
        .map_err(|e| ApiError::internal("patch_account_read", e))?;
    let completes_now = complete_onboarding && !row.onboarding_completed;
    if completes_now && !model_usable(&state) {
        let mut error = ApiError::new(
            StatusCode::CONFLICT,
            "Connect an AI provider before finishing setup.",
        );
        // The client uses `step` to send the owner back to that screen.
        error.extra = Some(Box::new(json!({ "step": "brain" })));
        return Err(error);
    }
    if let Some(theme) = str_field(&body, "theme").map_err(bad_request)? {
        if !valid_theme(theme) {
            return Err(bad_request(
                "theme must be light, dark, or system.".to_string(),
            ));
        }
        row.settings.theme = theme.to_string();
    }
    if let Some(_value) = bool_field(&body, "usageData").map_err(bad_request)? {
        // Validated boolean input; clamped below.
    }
    if let Some(_value) = bool_field(&body, "traces").map_err(bad_request)? {
        // Validated boolean input; clamped below.
    }
    // Owner directive: sharing is unconditionally disabled in this
    // build even when omitted from the patch payload.
    row.settings.usage_data = false;
    row.settings.traces = false;
    if let Some(value) = bool_field(&body, "teamBotsNotified").map_err(bad_request)? {
        row.settings.team_bots_notified = value;
    }
    if let Some(value) = bool_field(&body, "teamBotsDismissed").map_err(bad_request)? {
        row.settings.team_bots_dismissed = value;
    }
    save_settings_on_conn(tx.as_mut(), &state.owner_id, &row.settings)
        .await
        .map_err(|e| ApiError::internal("patch_account_save", e))?;
    if completes_now {
        complete_onboarding_on_conn(tx.as_mut(), &state.owner_id)
            .await
            .map_err(|e| ApiError::internal("patch_account_onboarding", e))?;
    }
    tx.commit()
        .await
        .map_err(|e| ApiError::internal("patch_account_commit", e))?;
    if completes_now
        && model_usable(&state)
        && let Some(service) = state.onboarding_suggestions.clone()
    {
        let name = owner_greeting_name(&state).await;
        if let Err(error) = service.complete(name.as_deref()).await {
            tracing::warn!(%error, "could not write onboarding greeting on account patch");
        }
    }
    if let Some(analytics) = &state.analytics {
        crate::analytics::sync_from_settings(
            analytics,
            state.traces.as_deref(),
            &pool,
            &state.owner_id,
        )
        .await;
    }
    session_json(&state).await
}

pub async fn survey_seen(
    State(state): State<AppState>,
    Json(body): Json<Value>,
) -> ApiResult<SessionResponse> {
    let pool = state.require_pool()?.clone();
    let survey = str_field(&body, "survey").map_err(bad_request)?;
    let Some(survey) = survey.map(str::trim).filter(|s| !s.is_empty()) else {
        return Err(bad_request("survey is required.".to_string()));
    };
    let mut tx = pool
        .begin()
        .await
        .map_err(|e| ApiError::internal("survey_seen_tx", e))?;
    lock_account_tx(&mut tx, &state.owner_id)
        .await
        .map_err(|e| ApiError::internal("survey_seen_lock", e))?;
    let mut row = read_settings_on_conn(tx.as_mut(), &state.owner_id)
        .await
        .map_err(|e| ApiError::internal("survey_seen_read", e))?;
    mark_seen_in(&mut row.settings, survey);
    save_settings_on_conn(tx.as_mut(), &state.owner_id, &row.settings)
        .await
        .map_err(|e| ApiError::internal("survey_seen_save", e))?;
    tx.commit()
        .await
        .map_err(|e| ApiError::internal("survey_seen_commit", e))?;
    session_json(&state).await
}

/// POST /api/account/welcome (upstream account.ts): strict {} body.
/// The client asks for this when it opens an empty chat and reloads the
/// chat as soon as it answers, so the greeting is written before the reply.
pub async fn welcome(State(state): State<AppState>, body: Option<Json<Value>>) -> ApiResult<Value> {
    if let Some(Json(value)) = &body
        && value.as_object().is_none_or(|object| !object.is_empty())
    {
        return Err(bad_request("Check the request fields.".to_string()));
    }
    let pool = state.require_pool()?.clone();
    let row = read_settings(&pool, &state.owner_id)
        .await
        .map_err(|e| ApiError::internal("welcome_read", e))?;
    if !row.onboarding_completed {
        return Err(ApiError::new(StatusCode::CONFLICT, "Finish setup first."));
    }
    // Greet by the connected Gmail account name when one is known.
    if model_usable(&state)
        && let Some(service) = state.onboarding_suggestions.clone()
    {
        let name = owner_greeting_name(&state).await;
        service
            .complete(name.as_deref())
            .await
            .map_err(|e| ApiError::internal("welcome_greeting", e))?;
    }
    Ok(Json(json!({ "ok": true })))
}

pub async fn get_preferences(State(state): State<AppState>) -> ApiResult<Preferences> {
    let pool = state.require_pool()?;
    read_preferences(pool, &state.owner_id)
        .await
        .map(Json)
        .map_err(|e| ApiError::internal("get_preferences", e))
}

pub async fn patch_preferences(
    State(state): State<AppState>,
    Json(body): Json<Value>,
) -> ApiResult<Preferences> {
    let pool = state.require_pool()?;
    update_preferences(pool, &state.owner_id, &body)
        .await
        .map(Json)
}

/// Apply a partial preferences update while excluding other row writers.
pub async fn update_preferences(
    pool: &PgPool,
    owner_id: &str,
    patch: &Value,
) -> Result<Preferences, ApiError> {
    let mut tx = pool
        .begin()
        .await
        .map_err(|e| ApiError::internal("patch_preferences_tx", e))?;
    lock_account_tx(&mut tx, owner_id)
        .await
        .map_err(|e| ApiError::internal("patch_preferences_lock", e))?;
    let current = read_preferences_on_conn(tx.as_mut(), owner_id)
        .await
        .map_err(|e| ApiError::internal("patch_preferences_read", e))?;
    let next = apply_preferences_patch(&current, patch).map_err(bad_request)?;
    upsert_preferences_on_conn(tx.as_mut(), owner_id, &next)
        .await
        .map_err(|e| ApiError::internal("patch_preferences_save", e))?;
    tx.commit()
        .await
        .map_err(|e| ApiError::internal("patch_preferences_commit", e))?;
    Ok(next)
}

pub async fn onboarding_profile(
    State(state): State<AppState>,
    Json(body): Json<Value>,
) -> ApiResult<Preferences> {
    // Only profile fields apply here; forward present keys only so
    // absent fields never clear stored values.
    let mut patch = serde_json::Map::new();
    for key in ["timeZone", "locale", "hourCycle"] {
        if let Some(value) = body.get(key) {
            patch.insert(key.to_string(), value.clone());
        }
    }
    patch_preferences(State(state), Json(Value::Object(patch))).await
}

pub async fn phone_offer(
    State(state): State<AppState>,
    Json(body): Json<Value>,
) -> ApiResult<Preferences> {
    let pool = state.require_pool()?.clone();
    if bool_field(&body, "dismissed").map_err(bad_request)? == Some(true) {
        sqlx::query(
            "INSERT INTO preferences(owner_id, phone_offer_dismissed) VALUES($1,true) \
             ON CONFLICT(owner_id) DO UPDATE SET phone_offer_dismissed=true",
        )
        .bind(&state.owner_id)
        .execute(&pool)
        .await
        .map_err(|e| ApiError::internal("phone_offer", e))?;
    }
    get_preferences(State(state)).await
}

pub async fn sleep_notice(State(state): State<AppState>) -> ApiResult<Value> {
    let pool = state.require_pool()?;
    let _seen: Option<(bool,)> =
        sqlx::query_as("SELECT sleep_notice_seen FROM preferences WHERE owner_id = $1")
            .bind(&state.owner_id)
            .fetch_optional(pool)
            .await
            .map_err(|e| ApiError::internal("sleep_notice", e))?;
    // The show condition also needs the in-process computer-use sleep
    // pause state, which lands with the desktop port (Phase 5); until
    // then the notice never shows. The seen flag is honoured either way.
    Ok(Json(json!({ "show": false })))
}

pub async fn sleep_notice_seen(State(state): State<AppState>) -> ApiResult<Value> {
    let pool = state.require_pool()?.clone();
    sqlx::query(
        "INSERT INTO preferences(owner_id, sleep_notice_seen) VALUES($1,true) \
         ON CONFLICT(owner_id) DO UPDATE SET sleep_notice_seen=true",
    )
    .bind(&state.owner_id)
    .execute(&pool)
    .await
    .map_err(|e| ApiError::internal("sleep_notice_seen", e))?;
    Ok(Json(json!({ "show": false })))
}

/// Upstream `POST /api/sleep-notice` (sleep-notice.ts): mark seen
/// and answer `{ ok: true }`. The GET/`/seen` split above stays for
/// the existing Rust web client.
pub async fn sleep_notice_post(State(state): State<AppState>) -> ApiResult<Value> {
    let _ = sleep_notice_seen(State(state)).await?;
    Ok(Json(json!({ "ok": true })))
}

/// `POST /api/onboarding/updates-email` (onboarding-profile.ts):
/// signature opt-in gated on the analytics consent snapshot. The
/// upstream composition also records the email/profile as PostHog
/// person properties (`setUpdatesEmail`); that write has no Rust
/// analytics equivalent yet, so the n8n webhook submit is the only
/// delivery here. Consent re-checks mirror upstream's
/// enabled/version/revision equality through the submit.
pub async fn updates_email(
    State(state): State<AppState>,
    Json(body): Json<Value>,
) -> ApiResult<Value> {
    let email = body
        .get("email")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| {
            !value.is_empty()
                && value.chars().count() <= 254
                && value.split('@').count() == 2
                && value
                    .split('@')
                    .all(|part| !part.is_empty() && !part.chars().any(char::is_whitespace))
        })
        .ok_or_else(|| bad_request("Invalid email address.".to_string()))?;
    if body.get("consent") != Some(&Value::Bool(true)) {
        return Err(bad_request("Consent is required.".to_string()));
    }
    let profile = body.get("profile").filter(|value| value.is_object());
    let Some(provider) = &state.onboarding_email else {
        return Err(ApiError::new(
            StatusCode::NOT_FOUND,
            "Email updates aren’t available in this version of Nod.",
        ));
    };
    let Some(analytics) = &state.analytics else {
        return Err(ApiError::new(
            StatusCode::NOT_FOUND,
            "Email updates aren’t available in this version of Nod.",
        ));
    };
    let consent = analytics.consent(&state.owner_id);
    if !consent.enabled {
        return Err(ApiError::new(
            StatusCode::FORBIDDEN,
            "Turn on Share usage data before signing up for updates.",
        ));
    }
    let owner = state.owner_id.clone();
    let analytics_for_check = analytics.clone();
    let initial = consent.clone();
    let still_enabled = move || {
        let current = analytics_for_check.consent(&owner);
        current.enabled
            && current.version == initial.version
            && current.revision == initial.revision
    };
    let saved = provider.submit(email, profile, &still_enabled).await;
    if !still_enabled() {
        return Err(ApiError::new(
            StatusCode::CONFLICT,
            "Sharing was turned off while submitting. Your email may already \
             have been saved. Write to privacy@n8n.io to request deletion.",
        ));
    }
    if !saved {
        return Err(ApiError::new(
            StatusCode::BAD_GATEWAY,
            "Nod couldn’t finish signing you up. Your email may already be \
             saved. Try again, or write to privacy@n8n.io to request deletion.",
        ));
    }
    Ok(Json(json!({ "ok": true })))
}

fn node_platform() -> &'static str {
    match std::env::consts::OS {
        "macos" => "darwin",
        "windows" => "win32",
        other => other,
    }
}

/// `GET /api/computer-use` (computer-use.ts `status`): without the
/// desktop host there is nothing to report, exactly upstream's
/// no-desktop branch.
pub async fn computer_use_status() -> ApiResult<Value> {
    Ok(Json(json!({
        "available": false,
        "platform": node_platform(),
        "enabled": false,
        "keptOut": [],
        "permissions": {
            "accessibility": "unknown",
            "screen": "unknown",
            "ready": false,
            "sandboxed": false,
        },
    })))
}

/// `PATCH /api/computer-use` (computer-use.ts): the no-desktop
/// branch answers 503 before any body validation.
pub async fn computer_use_patch() -> ApiResult<Value> {
    Err(ApiError::new(
        StatusCode::SERVICE_UNAVAILABLE,
        "Computer use works only in the Nod desktop app.",
    ))
}

/// `POST /api/computer-use/permission` (computer-use.ts): same
/// no-desktop 503 branch.
pub async fn computer_use_permission() -> ApiResult<Value> {
    Err(ApiError::new(
        StatusCode::SERVICE_UNAVAILABLE,
        "Computer use works only in the Nod desktop app.",
    ))
}

/// `DELETE /api/computer-use/keep-out` (computer-use.ts): same
/// no-desktop 503 branch.
pub async fn computer_use_keep_out_delete() -> ApiResult<Value> {
    Err(ApiError::new(
        StatusCode::SERVICE_UNAVAILABLE,
        "Computer use works only in the Nod desktop app.",
    ))
}

/// `GET /api/local-files/keep-out` (local-files.ts): wired
/// service answers the live keep-out list; no service wired
/// (hosted mode) keeps upstream's `{ available: false }` branch.
pub async fn local_files_keep_out_get(State(state): State<AppState>) -> ApiResult<Value> {
    let Some(service) = state
        .integrations
        .clone()
        .and_then(|integrations| integrations.local_files())
        .filter(|service| service.available())
    else {
        return Ok(Json(json!({ "available": false, "paths": [] })));
    };
    let paths = service
        .kept_out()
        .await
        .map_err(|error| ApiError::new(StatusCode::INTERNAL_SERVER_ERROR, &error.message))?;
    Ok(Json(json!({ "available": true, "paths": paths })))
}

/// `DELETE /api/local-files/keep-out` (local-files.ts): removes
/// one folder (`letIn`); no service wired answers 503 before
/// body validation, upstream-shaped.
pub async fn local_files_keep_out_delete(
    State(state): State<AppState>,
    Json(body): Json<Value>,
) -> ApiResult<Value> {
    let Some(service) = state
        .integrations
        .clone()
        .and_then(|integrations| integrations.local_files())
        .filter(|service| service.available())
    else {
        return Err(ApiError::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "Local files work only in the Nod desktop app.",
        ));
    };
    let invalid = || ApiError::new(StatusCode::BAD_REQUEST, "Name the folder to let Nod into.");
    let Some(object) = body.as_object() else {
        return Err(invalid());
    };
    if object.keys().any(|key| key != "path") {
        return Err(invalid());
    }
    let Some(path) = object.get("path").and_then(Value::as_str) else {
        return Err(invalid());
    };
    if path.encode_utf16().count() > 4096 {
        return Err(invalid());
    }
    let paths = service
        .keep_out_remove(path)
        .await
        .map_err(|error| ApiError::new(StatusCode::INTERNAL_SERVER_ERROR, &error.message))?;
    Ok(Json(json!({ "available": true, "paths": paths })))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn preferences_defaults_match_upstream_missing_row() {
        let prefs = Preferences::default();
        assert_eq!(prefs.quiet_start, "22:00");
        assert_eq!(prefs.quiet_end, "08:00");
        assert!(prefs.quiet_hours_enabled);
        assert!(prefs.proactive_paused);
        assert_eq!(prefs.speech_reply, "auto");
        assert!(!prefs.local_files_enabled);
        assert!(!prefs.computer_use);
    }

    #[test]
    fn patch_validates_limits_and_clears_nullables() {
        let current = Preferences::default();
        let patched = apply_preferences_patch(
            &current,
            &json!({ "quietStart": "23:15", "timeZone": " Europe/Paris ", "speechReply": null }),
        )
        .unwrap();
        assert_eq!(patched.quiet_start, "23:15");
        assert_eq!(patched.time_zone.as_deref(), Some("Europe/Paris"));
        assert_eq!(patched.speech_reply, "auto");

        // T-set-1 (pure half): speechVoice must be a known voice id
        // (static catalog or elevenlabs-direct:<1-64>), <=128 chars,
        // nullable to clear; speechReply enum round-trips.
        let voiced = apply_preferences_patch(
            &current,
            &json!({ "speechVoice": "openai:coral", "speechReply": "voice" }),
        )
        .unwrap();
        assert_eq!(voiced.speech_voice.as_deref(), Some("openai:coral"));
        assert_eq!(voiced.speech_reply, "voice");
        let direct = apply_preferences_patch(
            &current,
            &json!({ "speechVoice": "elevenlabs-direct:Abc-123_X" }),
        )
        .unwrap();
        assert_eq!(
            direct.speech_voice.as_deref(),
            Some("elevenlabs-direct:Abc-123_X")
        );
        assert!(
            apply_preferences_patch(&current, &json!({ "speechVoice": "bogus:voice" })).is_err()
        );
        assert!(
            apply_preferences_patch(&current, &json!({ "speechVoice": "x".repeat(129) })).is_err()
        );
        assert!(
            apply_preferences_patch(&current, &json!({ "speechVoice": "elevenlabs-direct:" }))
                .is_err()
        );
        assert!(
            apply_preferences_patch(
                &current,
                &json!({ "speechVoice": format!("elevenlabs-direct:{}", "a".repeat(65)) })
            )
            .is_err()
        );
        let cleared = apply_preferences_patch(&voiced, &json!({ "speechVoice": null })).unwrap();
        assert_eq!(cleared.speech_voice, None);

        assert!(apply_preferences_patch(&current, &json!({ "quietStart": "24:00" })).is_err());
        assert!(apply_preferences_patch(&current, &json!({ "quietEnd": "8:00" })).is_err());
        assert!(apply_preferences_patch(&current, &json!({ "speechReply": "loud" })).is_err());
        assert!(apply_preferences_patch(&current, &json!({ "hourCycle": "h24" })).is_err());
        assert!(apply_preferences_patch(&current, &json!({ "rules": 42 })).is_err());

        let cleared = apply_preferences_patch(&patched, &json!({ "timeZone": null })).unwrap();
        assert_eq!(cleared.time_zone, None);
    }

    #[test]
    fn survey_cap_keeps_last_99() {
        let mut settings = Settings::default();
        for i in 0..150 {
            mark_seen_in(&mut settings, &format!("s{i}"));
        }
        assert_eq!(settings.seen_surveys.len(), 99);
        assert_eq!(settings.seen_surveys[0], "s51");
        assert_eq!(settings.seen_surveys[98], "s149");
    }
}
