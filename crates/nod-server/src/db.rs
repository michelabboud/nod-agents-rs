//! Database initialization: the complete idempotent schema, ported
//! statement-for-statement from the upstream `initialize*` functions
//! (`src/server/db.ts` plus each store's initializer), including the
//! Phase B queued-activity cancellation, the Phase C artifacts
//! migration under an exclusive lock, and the startup recovery updates
//! (channel outbox, discovered proposals, vault uses/grants).
//!
//! Every statement stays `CREATE TABLE/INDEX IF NOT EXISTS` / additive
//! where upstream is, so one database remains shareable with the
//! TypeScript implementation throughout the migration.

use sqlx::{PgConnection, PgPool, Row};
use uuid::Uuid;

/// Shared with tests that need to observe a row lock without concurrent schema changes.
pub const SCHEMA_INITIALIZATION_LOCK: i64 = 727272727;

/// Apply the full schema and startup recoveries for `owner_id`.
/// Idempotent: safe on fresh databases, upgrades, and restarts.
pub async fn initialize_database(pool: &PgPool, owner_id: &str) -> Result<(), sqlx::Error> {
    // Serialize concurrent initializers (parallel tests, overlapping
    // deploys) on one session advisory lock held across the whole DDL
    // sequence. Closing the connection also releases it if startup is cancelled.
    let mut conn = pool.acquire().await?;
    conn.close_on_drop();
    sqlx::query("SELECT pg_advisory_lock($1)")
        .bind(SCHEMA_INITIALIZATION_LOCK)
        .execute(&mut *conn)
        .await?;
    initialize_locked(&mut conn, owner_id).await
}

/// A server-reported constraint or transaction abort proves commit failed.
pub(crate) fn commit_definitely_rolled_back(error: &sqlx::Error) -> bool {
    error
        .as_database_error()
        .and_then(|error| error.code())
        .is_some_and(|code| code.starts_with("23") || matches!(code.as_ref(), "40001" | "40P01"))
}

async fn initialize_locked(
    conn: &mut sqlx::PgConnection,
    owner_id: &str,
) -> Result<(), sqlx::Error> {
    for statement in CORE_STATEMENTS.iter().chain(REMAINING_STATEMENTS.iter()) {
        // Statements are compile-time constants from this module; no
        // external input reaches them.
        sqlx::raw_sql(sqlx::AssertSqlSafe(*statement))
            .execute(&mut *conn)
            .await?;
    }

    // Seed the per-owner model_settings row (model-store.ts:103-106).
    sqlx::query("INSERT INTO model_settings(owner_id) VALUES($1) ON CONFLICT DO NOTHING")
        .bind(owner_id)
        .execute(&mut *conn)
        .await?;

    // An established table already records which owners received a brief.
    // Only creating it licenses a backfill from existing messages.
    let mut seed_tx = sqlx::Connection::begin(&mut *conn).await?;
    sqlx::query(
        "CREATE TABLE IF NOT EXISTS schema_migrations ( \
            name text PRIMARY KEY, \
            applied_at timestamptz NOT NULL DEFAULT now() \
        )",
    )
    .execute(seed_tx.as_mut())
    .await?;
    let exists: bool = sqlx::query_scalar("SELECT to_regclass('first_briefs') IS NOT NULL")
        .fetch_one(seed_tx.as_mut())
        .await?;
    if !exists {
        sqlx::query(
            "CREATE TABLE first_briefs (owner_id text PRIMARY KEY, created_at timestamptz NOT NULL DEFAULT now())",
        )
        .execute(seed_tx.as_mut())
        .await?;
        sqlx::query(
            "INSERT INTO first_briefs(owner_id) SELECT DISTINCT owner_id FROM messages ON CONFLICT DO NOTHING",
        )
        .execute(seed_tx.as_mut())
        .await?;
    }
    sqlx::query(
        "INSERT INTO schema_migrations(name) VALUES('first_briefs_seed_v1') ON CONFLICT DO NOTHING",
    )
    .execute(seed_tx.as_mut())
    .await?;
    seed_tx.commit().await?;

    // Phase B (db.ts:249-253): cancel queued activity-check turns from
    // a previous run; they must not fire after a restart.
    sqlx::query(
        "UPDATE turns SET status='cancelled', finished_at=now() \
         WHERE owner_id=$1 AND source='event' AND starts_with(source_id,'activity-check:') AND status='queued'",
    )
    .bind(owner_id)
    .execute(&mut *conn)
    .await?;

    // Phase C (db.ts:254-282): artifacts migration under ACCESS
    // EXCLUSIVE lock; expire orphan artifacts only on first introduction.
    let mut tx = sqlx::Connection::begin(&mut *conn).await?;
    sqlx::query("LOCK TABLE artifacts IN ACCESS EXCLUSIVE MODE")
        .execute(tx.as_mut())
        .await?;
    let had_expires_at: (bool,) = sqlx::query_as(
        "SELECT EXISTS(SELECT 1 FROM pg_attribute WHERE attrelid='artifacts'::regclass AND attname='expires_at' AND NOT attisdropped)",
    )
    .fetch_one(tx.as_mut())
    .await?;
    for statement in ARTIFACT_PHASE_C {
        sqlx::raw_sql(sqlx::AssertSqlSafe(*statement))
            .execute(tx.as_mut())
            .await?;
    }
    if !had_expires_at.0 {
        sqlx::query(
            "UPDATE artifacts a SET expires_at=clock_timestamp()+interval '24 hours' \
             WHERE a.owner_id=$1 AND a.thread_id IS NULL AND NOT EXISTS \
               (SELECT 1 FROM messages m WHERE m.owner_id=$1 AND m.attachments @> jsonb_build_array(jsonb_build_object('id',a.id::text)))",
        )
        .bind(owner_id)
        .execute(tx.as_mut())
        .await?;
    }
    tx.commit().await?;

    // Startup recoveries (each mirrors its upstream initialize):
    // channel outbox crashed sends become uncertain, never resent blind.
    sqlx::query(
        "UPDATE channel_outbox o SET \
           state=CASE WHEN o.state='sending' THEN 'uncertain' ELSE 'pending' END, \
           reason=CASE WHEN o.state='sending' THEN 'interrupted_send' ELSE NULL END, \
           claim_id=NULL, updated_at=now() \
         FROM channel_inbox i WHERE o.source_id=i.source_id AND i.owner_id=$1 \
           AND o.state IN ('preparing','sending')",
    )
    .bind(owner_id)
    .execute(&mut *conn)
    .await?;
    // Discovered OAuth proposals interrupted mid-completion fail closed.
    // (Per-row grant removal lands with the Phase 2 vault grants port;
    // the status transition itself is applied here.)
    let interrupted: Vec<(uuid::Uuid,)> = sqlx::query_as(
        "UPDATE discovered_connection_proposals SET oauth_status='failed', oauth_state_hash=NULL \
         WHERE owner_id=$1 AND oauth_status='completing' RETURNING id",
    )
    .bind(owner_id)
    .fetch_all(&mut *conn)
    .await?;
    if !interrupted.is_empty() {
        tracing::warn!(
            count = interrupted.len(),
            "failed interrupted discovered-connection proposals at startup"
        );
    }
    // Vault uses interrupted while running become uncertain; expired
    // app grants are deleted (vault-use.ts:86-89, vault-app-grants.ts:23).
    sqlx::query("UPDATE vault_uses SET status='uncertain' WHERE owner_id=$1 AND status='running'")
        .bind(owner_id)
        .execute(&mut *conn)
        .await?;
    // Normalize any legacy persisted data-sharing flags to disabled
    // on startup (owner directive: nothing is sent to n8n).
    sqlx::query(
        "UPDATE account_settings SET usage_data=false, traces=false, \
         usage_data_revision=CASE WHEN usage_data THEN 2 ELSE usage_data_revision END, \
         updated_at=now() \
         WHERE owner_id=$1 AND (usage_data=true OR traces=true)",
    )
    .bind(owner_id)
    .execute(&mut *conn)
    .await?;

    sqlx::query("DELETE FROM vault_app_grants WHERE expires_at<=now()")
        .execute(&mut *conn)
        .await?;
    Ok(())
}

const CORE_STATEMENTS: &[&str] = &[
    "CREATE TABLE IF NOT EXISTS nod_locks (key text PRIMARY KEY)",
    "CREATE TABLE IF NOT EXISTS threads (
        id uuid PRIMARY KEY, owner_id text NOT NULL,
        created_at timestamptz NOT NULL DEFAULT now(), updated_at timestamptz NOT NULL DEFAULT now(),
        archived_at timestamptz
    )",
    "CREATE UNIQUE INDEX IF NOT EXISTS threads_active_owner ON threads(owner_id) WHERE archived_at IS NULL",
    "ALTER TABLE threads ADD COLUMN IF NOT EXISTS observer_session_id uuid NOT NULL DEFAULT gen_random_uuid()",
    "ALTER TABLE threads ADD COLUMN IF NOT EXISTS chat_restarted_at timestamptz",
    "ALTER TABLE threads ADD COLUMN IF NOT EXISTS chat_cleared_at timestamptz",
    // Keep older logs and pending appends on their original restart marker.
    "ALTER TABLE threads ADD COLUMN IF NOT EXISTS main_chat_restarted_at timestamptz",
    "CREATE TABLE IF NOT EXISTS turns (
        id uuid PRIMARY KEY, owner_id text NOT NULL, thread_id uuid NOT NULL REFERENCES threads(id),
        session_id uuid NOT NULL, source text NOT NULL, source_id text, message_id uuid, prompt text NOT NULL,
        channel text NOT NULL DEFAULT 'web', channel_source_id text, status text NOT NULL DEFAULT 'queued', waiting_reason text,
        background boolean NOT NULL DEFAULT false, error text,
        created_at timestamptz NOT NULL DEFAULT now(), started_at timestamptz, finished_at timestamptz
    )",
    "ALTER TABLE turns ADD COLUMN IF NOT EXISTS channel_source_id text",
    "ALTER TABLE turns ADD COLUMN IF NOT EXISTS parent_turn_id uuid",
    "ALTER TABLE turns ADD COLUMN IF NOT EXISTS proactive boolean NOT NULL DEFAULT false",
    "ALTER TABLE turns ADD COLUMN IF NOT EXISTS start_after timestamptz",
    "ALTER TABLE turns ADD COLUMN IF NOT EXISTS withdrawn boolean NOT NULL DEFAULT false",
    "ALTER TABLE turns ADD COLUMN IF NOT EXISTS context_exhausted boolean NOT NULL DEFAULT false",
    "ALTER TABLE turns ADD COLUMN IF NOT EXISTS outside_action_at timestamptz",
    "ALTER TABLE turns ADD COLUMN IF NOT EXISTS lease_expires_at timestamptz",
    "ALTER TABLE turns ADD COLUMN IF NOT EXISTS fence_token integer NOT NULL DEFAULT 0",
    "ALTER TABLE turns ADD COLUMN IF NOT EXISTS retry_count integer NOT NULL DEFAULT 0",
    // turns.task_id / task_revision arrive with the tasks batch in
    // REMAINING_STATEMENTS (upstream order and nullability).
    "CREATE INDEX IF NOT EXISTS turns_running_lease ON turns(owner_id, lease_expires_at) WHERE status = 'running'",
    "ALTER TABLE turns ADD COLUMN IF NOT EXISTS bot_id uuid",
    "CREATE INDEX IF NOT EXISTS turns_session_bot ON turns(session_id) WHERE bot_id IS NOT NULL",
    "CREATE OR REPLACE FUNCTION turns_session() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
        NEW.session_id := COALESCE(NEW.session_id, CASE WHEN NEW.background THEN NEW.id ELSE NEW.thread_id END);
        IF NEW.bot_id IS NULL AND to_regclass('bots') IS NOT NULL THEN
            NEW.bot_id := COALESCE(
                (SELECT p.bot_id FROM turns p WHERE p.id=NEW.parent_turn_id AND p.owner_id=NEW.owner_id),
                (SELECT b.id FROM bots b WHERE b.id=NEW.session_id AND b.owner_id=NEW.owner_id),
                (SELECT s.bot_id FROM turns s WHERE s.session_id=NEW.session_id AND s.owner_id=NEW.owner_id AND s.bot_id IS NOT NULL LIMIT 1));
        END IF;
        RETURN NEW;
    END $$",
    // Keep the replacement atomic on versions without CREATE OR REPLACE TRIGGER.
    "DO $$ BEGIN
        DROP TRIGGER IF EXISTS turns_session ON turns;
        CREATE TRIGGER turns_session BEFORE INSERT ON turns FOR EACH ROW EXECUTE FUNCTION turns_session();
    END $$",
    "CREATE INDEX IF NOT EXISTS turns_session_queue ON turns(session_id, status)",
    "CREATE INDEX IF NOT EXISTS turns_owner_session_time ON turns(owner_id, session_id, created_at DESC, id DESC)",
    "CREATE INDEX IF NOT EXISTS turns_owner_thread_time ON turns(owner_id, thread_id, created_at DESC, id DESC)",
    "CREATE UNIQUE INDEX IF NOT EXISTS turns_owner_source ON turns(owner_id, source_id) WHERE source_id IS NOT NULL",
    "CREATE INDEX IF NOT EXISTS turns_thread_queue ON turns(thread_id, status, created_at, id)",
    "CREATE INDEX IF NOT EXISTS turns_owner_time ON turns(owner_id, created_at, id)",
    "CREATE INDEX IF NOT EXISTS turns_owner_active ON turns(owner_id) WHERE status IN ('queued', 'running', 'waiting')",
    "CREATE TABLE IF NOT EXISTS turn_events (
        id uuid PRIMARY KEY, turn_id uuid NOT NULL REFERENCES turns(id), type text NOT NULL,
        summary text NOT NULL, created_at timestamptz NOT NULL DEFAULT now()
    )",
    "ALTER TABLE turn_events ADD COLUMN IF NOT EXISTS run_id uuid",
    "ALTER TABLE turn_events ADD COLUMN IF NOT EXISTS parent_run_id uuid",
    "ALTER TABLE turn_events ADD COLUMN IF NOT EXISTS session_id uuid",
    "ALTER TABLE turn_events ADD COLUMN IF NOT EXISTS browser_id text",
    "ALTER TABLE turn_events ADD COLUMN IF NOT EXISTS detail text",
    "ALTER TABLE turn_events ADD COLUMN IF NOT EXISTS call_id uuid",
    "ALTER TABLE turn_events ADD COLUMN IF NOT EXISTS site text",
    "ALTER TABLE turn_events ADD COLUMN IF NOT EXISTS command jsonb",
    "CREATE INDEX IF NOT EXISTS turn_events_turn_time ON turn_events(turn_id, created_at)",
    "CREATE TABLE IF NOT EXISTS model_call_traces (
        id uuid PRIMARY KEY, owner_id text NOT NULL, turn_id uuid NOT NULL REFERENCES turns(id) ON DELETE CASCADE,
        call jsonb NOT NULL, created_at timestamptz NOT NULL DEFAULT now()
    )",
    "CREATE INDEX IF NOT EXISTS model_call_traces_turn ON model_call_traces(turn_id, created_at)",
    "CREATE TABLE IF NOT EXISTS messages (
        id uuid PRIMARY KEY, owner_id text NOT NULL, role text NOT NULL, text text NOT NULL,
        display_text text,
        thread_id uuid REFERENCES threads(id), turn_id uuid REFERENCES turns(id),
        attachments jsonb NOT NULL DEFAULT '[]', created_at timestamptz NOT NULL DEFAULT now(),
        stream_id text, reaction text, assistant_reaction text, assistant_reacted_at timestamptz,
        reaction_revision integer NOT NULL DEFAULT 0, reply_to_message_id uuid REFERENCES messages(id),
        hidden_at timestamptz
    )",
    "ALTER TABLE messages ADD COLUMN IF NOT EXISTS reply_quote text",
    "ALTER TABLE messages ADD COLUMN IF NOT EXISTS audio_caption text",
    "ALTER TABLE messages ADD COLUMN IF NOT EXISTS suggestions jsonb",
    "ALTER TABLE messages ADD COLUMN IF NOT EXISTS presentation jsonb",
    "ALTER TABLE messages ADD COLUMN IF NOT EXISTS answer_choices jsonb",
    "ALTER TABLE messages ADD COLUMN IF NOT EXISTS approval_answer boolean",
    "ALTER TABLE messages ADD COLUMN IF NOT EXISTS display_text text",
    "ALTER TABLE messages ADD COLUMN IF NOT EXISTS hidden_at timestamptz",
    "DO $$ BEGIN IF EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid='messages'::regclass AND attname='approval_answer' AND atttypid='jsonb'::regtype AND NOT attisdropped) THEN ALTER TABLE messages ALTER COLUMN approval_answer TYPE boolean USING CASE WHEN approval_answer IS NULL THEN NULL ELSE (approval_answer::text)::boolean END; END IF; END $$",
    "ALTER TABLE messages ADD COLUMN IF NOT EXISTS question_answer jsonb",
    "ALTER TABLE messages ADD COLUMN IF NOT EXISTS card_choice boolean NOT NULL DEFAULT false",
    "CREATE INDEX IF NOT EXISTS messages_owner_time ON messages(owner_id, created_at)",
    "CREATE INDEX IF NOT EXISTS messages_thread_time ON messages(thread_id, created_at)",
    "CREATE INDEX IF NOT EXISTS messages_thread_visible_time ON messages(owner_id, thread_id, created_at, id) WHERE hidden_at IS NULL",
    "CREATE INDEX IF NOT EXISTS messages_turn_time ON messages(turn_id, created_at)",
    "CREATE UNIQUE INDEX IF NOT EXISTS turns_proactive_queued ON turns(owner_id, thread_id) WHERE proactive AND source='event' AND status='queued'",
    "CREATE INDEX IF NOT EXISTS turns_withdrawn_message ON turns(message_id) WHERE withdrawn",
    "CREATE INDEX IF NOT EXISTS turns_reaction_message ON turns(owner_id, message_id) WHERE starts_with(source_id, 'reaction-reply:')",
    "CREATE INDEX IF NOT EXISTS turns_owner_parent ON turns(owner_id, parent_turn_id) WHERE parent_turn_id IS NOT NULL",
    "CREATE INDEX IF NOT EXISTS turns_parent ON turns(owner_id, parent_turn_id) WHERE parent_turn_id IS NOT NULL",
    "CREATE INDEX IF NOT EXISTS turns_owner_started ON turns(owner_id, started_at DESC, id DESC) WHERE started_at IS NOT NULL",
    "CREATE INDEX IF NOT EXISTS turn_events_type_time ON turn_events(type, created_at DESC)",
    "CREATE INDEX IF NOT EXISTS turn_events_progress ON turn_events(turn_id, created_at, id) WHERE type IN ('step', 'steered')",
    "CREATE INDEX IF NOT EXISTS turn_events_call ON turn_events(turn_id, call_id) WHERE call_id IS NOT NULL",
    "CREATE INDEX IF NOT EXISTS model_call_traces_age ON model_call_traces(created_at)",
    "CREATE TABLE IF NOT EXISTS preferences (
        owner_id text PRIMARY KEY, notification_rule text NOT NULL DEFAULT '', rules text NOT NULL DEFAULT '',
        time_zone text, created_at timestamptz NOT NULL DEFAULT now(), updated_at timestamptz NOT NULL DEFAULT now()
    )",
    "ALTER TABLE preferences ADD COLUMN IF NOT EXISTS rules text NOT NULL DEFAULT ''",
    "CREATE TABLE IF NOT EXISTS private_objects (
        owner_id text NOT NULL, object_key text NOT NULL, version text NOT NULL, bytes bytea NOT NULL,
        created_at timestamptz NOT NULL DEFAULT now(),
        PRIMARY KEY (owner_id, object_key)
    )",
    // One-time migration: adding created_at with DEFAULT now() would
    // stamp every pre-existing row identically, and archive pruning
    // would then rank by random object key and could delete the
    // newest archives on upgraded installs. Restamp existing rows
    // in physical (ctid) insertion order, one second apart, so the
    // prune ranking matches true recency. Runs only when the column
    // is first added; fresh tables already carry the column.
    "DO $$ BEGIN \
        IF NOT EXISTS (SELECT 1 FROM pg_attribute \
            WHERE attrelid='private_objects'::regclass AND attname='created_at' AND NOT attisdropped) THEN \
        ALTER TABLE private_objects ADD COLUMN created_at timestamptz NOT NULL DEFAULT now(); \
        UPDATE private_objects p SET created_at = ranked.stamp \
        FROM (SELECT ctid, now() - make_interval(secs => \
            (COUNT(*) OVER () - ROW_NUMBER() OVER (ORDER BY ctid) + 1)::double precision) AS stamp \
            FROM private_objects) ranked \
        WHERE p.ctid = ranked.ctid; \
        END IF; \
    END $$",
    "CREATE TABLE IF NOT EXISTS session_appends (
        id bigserial PRIMARY KEY, owner_id text NOT NULL, session_id uuid NOT NULL,
        turn_id uuid NOT NULL REFERENCES turns(id) ON DELETE CASCADE,
        context_restarted_at timestamptz, entries bytea NOT NULL
    )",
    "CREATE INDEX IF NOT EXISTS session_appends_pending ON session_appends(owner_id, session_id, id)",
    // Browser-cleanup outbox (schedules cancellation): rows are
    // written in the cancellation transaction and deleted only
    // after the browser session clears, so a dropped caller or
    // runtime teardown can retry instead of leaking sessions.
    "CREATE TABLE IF NOT EXISTS browser_cleanup_pending (
        owner_id text NOT NULL, session_id uuid NOT NULL,
        created_at timestamptz NOT NULL DEFAULT now(),
        PRIMARY KEY (owner_id, session_id)
    )",
];

/// Every remaining upstream statement, grouped by owning module in
/// execution order (db.ts remainder, account/model stores, onboarding,
/// classification, integrations, discovered, vault cluster, channels,
/// ledger, tasks, schedules, schedule ideas, proactivity, feedback).
/// Verified against the TypeScript bodies by the Phase 1b workflow.
const REMAINING_STATEMENTS: &[&str] = &[
    // db.ts:149-247 — feedback_drafts, messages/turns alters, approvals,
    // cards, artifacts (base), audio_messages, preferences alters,
    // drops of retired tables, GIN indexes.
    // Bots Phase 1 (db.ts bots block): table, name/uid uniqueness, and
    // the messages.bot_id propagation trigger.
    "CREATE TABLE IF NOT EXISTS bots ( id uuid PRIMARY KEY, owner_id text NOT NULL, name text NOT NULL, job text NOT NULL DEFAULT '', instructions text NOT NULL DEFAULT '', avatar text NOT NULL DEFAULT '', model jsonb NOT NULL, created_at timestamptz NOT NULL DEFAULT now(), updated_at timestamptz NOT NULL DEFAULT now(), uid integer NOT NULL CHECK (uid>=100000), archived_at timestamptz, retired_at timestamptz )",
    "CREATE UNIQUE INDEX IF NOT EXISTS bots_name ON bots(owner_id,lower(name)) WHERE archived_at IS NULL",
    "CREATE UNIQUE INDEX IF NOT EXISTS bots_uid ON bots(owner_id,uid)",
    "ALTER TABLE messages ADD COLUMN IF NOT EXISTS bot_id uuid",
    "CREATE INDEX IF NOT EXISTS messages_bot ON messages(owner_id,bot_id,created_at) WHERE bot_id IS NOT NULL",
    "CREATE OR REPLACE FUNCTION messages_bot() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
        IF NEW.bot_id IS NULL AND NEW.turn_id IS NOT NULL THEN
            SELECT u.bot_id INTO NEW.bot_id FROM turns u WHERE u.id=NEW.turn_id AND u.owner_id=NEW.owner_id;
        END IF;
        RETURN NEW;
    END $$",
    "DO $$ BEGIN DROP TRIGGER IF EXISTS messages_bot ON messages; CREATE TRIGGER messages_bot BEFORE INSERT ON messages FOR EACH ROW EXECUTE FUNCTION messages_bot(); END $$",
    "CREATE TABLE IF NOT EXISTS feedback_drafts ( id uuid PRIMARY KEY, owner_id text NOT NULL, thread_id uuid NOT NULL, summary text NOT NULL, created_at timestamptz NOT NULL DEFAULT now() )",
    "CREATE INDEX IF NOT EXISTS feedback_drafts_thread ON feedback_drafts(owner_id,thread_id,created_at)",
    "CREATE INDEX IF NOT EXISTS messages_task_suggestions ON messages(thread_id) WHERE suggestions IS NOT NULL",
    "CREATE INDEX IF NOT EXISTS messages_question_answer_reply ON messages(reply_to_message_id) WHERE question_answer IS NOT NULL",
    "ALTER TABLE messages ADD COLUMN IF NOT EXISTS delivered_channel text",
    "ALTER TABLE turns ADD COLUMN IF NOT EXISTS handoff_browser_id text",
    "CREATE INDEX IF NOT EXISTS messages_hidden_thread_recent ON messages(owner_id,thread_id,hidden_at DESC,id DESC) WHERE hidden_at IS NOT NULL",
    "DROP INDEX IF EXISTS messages_hidden_thread",
    "DROP INDEX IF EXISTS messages_owner_agent_reaction_time",
    "CREATE TABLE IF NOT EXISTS approvals ( id uuid PRIMARY KEY, owner_id text NOT NULL, thread_id uuid REFERENCES threads(id), turn_id uuid REFERENCES turns(id), execution_turn_id uuid REFERENCES turns(id), action text NOT NULL, args jsonb NOT NULL, status text NOT NULL DEFAULT 'pending', created_at timestamptz NOT NULL DEFAULT now(), source_message_id uuid REFERENCES messages(id) ON DELETE SET NULL, confirmation_message_id uuid REFERENCES messages(id) ON DELETE SET NULL, result jsonb )",
    "ALTER TABLE approvals ADD COLUMN IF NOT EXISTS instruction_change jsonb",
    "ALTER TABLE approvals ADD COLUMN IF NOT EXISTS created_at timestamptz NOT NULL DEFAULT now(), ADD COLUMN IF NOT EXISTS expected_revision integer, ADD COLUMN IF NOT EXISTS details jsonb, ADD COLUMN IF NOT EXISTS title text, ADD COLUMN IF NOT EXISTS decline text, ADD COLUMN IF NOT EXISTS card_question text",
    "CREATE INDEX IF NOT EXISTS approvals_turn ON approvals(turn_id)",
    "CREATE INDEX IF NOT EXISTS approvals_execution_turn ON approvals(execution_turn_id)",
    "CREATE INDEX IF NOT EXISTS approvals_confirmation_message ON approvals(confirmation_message_id)",
    "CREATE INDEX IF NOT EXISTS approvals_memory_save ON approvals(owner_id,source_message_id) WHERE action='NOD_memory_save'",
    "CREATE TABLE IF NOT EXISTS card_offers ( id text NOT NULL, owner_id text NOT NULL, thread_id uuid NOT NULL REFERENCES threads(id), kind text NOT NULL, payload jsonb NOT NULL, valid_until timestamptz, created_at timestamptz NOT NULL DEFAULT now(), PRIMARY KEY(owner_id,thread_id,id) )",
    "CREATE INDEX IF NOT EXISTS card_offers_expiry ON card_offers(valid_until) WHERE valid_until IS NOT NULL",
    "CREATE TABLE IF NOT EXISTS card_interactions ( id uuid PRIMARY KEY, owner_id text NOT NULL, thread_id uuid NOT NULL REFERENCES threads(id), message_id uuid NOT NULL REFERENCES messages(id) ON DELETE CASCADE, turn_id uuid REFERENCES turns(id), session_id uuid NOT NULL, task_id uuid, task_revision integer, options jsonb NOT NULL, multiple boolean NOT NULL DEFAULT false, status text NOT NULL DEFAULT 'open' CHECK (status IN ('open','selected','fulfilled','superseded','expired','cancelled')), selected_option_ids jsonb, valid_until timestamptz, created_at timestamptz NOT NULL DEFAULT now(), updated_at timestamptz NOT NULL DEFAULT now() )",
    "CREATE INDEX IF NOT EXISTS card_interactions_message ON card_interactions(owner_id,message_id)",
    "CREATE INDEX IF NOT EXISTS card_interactions_session_open ON card_interactions(owner_id,session_id) WHERE status='open'",
    "CREATE TABLE IF NOT EXISTS artifacts ( id uuid PRIMARY KEY, owner_id text NOT NULL, thread_id uuid REFERENCES threads(id), name text NOT NULL, mime_type text NOT NULL, size integer NOT NULL, storage_path text NOT NULL, created_at timestamptz NOT NULL DEFAULT now() )",
    "CREATE TABLE IF NOT EXISTS audio_messages ( owner_id text NOT NULL, message_id uuid NOT NULL, thread_id uuid NOT NULL REFERENCES threads(id), fingerprint text NOT NULL, response jsonb, created_at timestamptz NOT NULL DEFAULT now(), PRIMARY KEY(owner_id,message_id) )",
    "CREATE TABLE IF NOT EXISTS preferences ( owner_id text PRIMARY KEY, notification_rule text NOT NULL DEFAULT '', time_zone text, quiet_start text NOT NULL DEFAULT '22:00', quiet_end text NOT NULL DEFAULT '08:00', quiet_hours_enabled boolean NOT NULL DEFAULT true, locale text, hour_cycle text NOT NULL DEFAULT 'auto' CHECK (hour_cycle IN ('auto','h12','h23')) )",
    "ALTER TABLE preferences ADD COLUMN IF NOT EXISTS speech_voice text",
    "ALTER TABLE preferences ADD COLUMN IF NOT EXISTS speech_reply text NOT NULL DEFAULT 'auto' CHECK (speech_reply IN ('auto','voice','always','never'))",
    "ALTER TABLE preferences ADD COLUMN IF NOT EXISTS quiet_start text NOT NULL DEFAULT '22:00'",
    "ALTER TABLE preferences ADD COLUMN IF NOT EXISTS quiet_end text NOT NULL DEFAULT '08:00'",
    "ALTER TABLE preferences ADD COLUMN IF NOT EXISTS quiet_hours_enabled boolean NOT NULL DEFAULT true",
    "ALTER TABLE preferences ADD COLUMN IF NOT EXISTS locale text",
    "ALTER TABLE preferences ADD COLUMN IF NOT EXISTS hour_cycle text NOT NULL DEFAULT 'auto' CHECK (hour_cycle IN ('auto','h12','h23'))",
    "ALTER TABLE preferences ADD COLUMN IF NOT EXISTS proactive_paused boolean NOT NULL DEFAULT true",
    "ALTER TABLE preferences ALTER COLUMN proactive_paused SET DEFAULT true",
    "ALTER TABLE preferences ADD COLUMN IF NOT EXISTS local_keep_out text[] NOT NULL DEFAULT '{}'",
    "ALTER TABLE preferences ADD COLUMN IF NOT EXISTS local_files_enabled boolean NOT NULL DEFAULT false",
    "ALTER TABLE preferences ADD COLUMN IF NOT EXISTS computer_use boolean NOT NULL DEFAULT false",
    "ALTER TABLE preferences ADD COLUMN IF NOT EXISTS computer_keep_out text[] NOT NULL DEFAULT '{}'",
    "ALTER TABLE preferences ADD COLUMN IF NOT EXISTS phone_offer_dismissed boolean NOT NULL DEFAULT false",
    "ALTER TABLE preferences ADD COLUMN IF NOT EXISTS phone_offer_turn uuid REFERENCES turns(id) ON DELETE SET NULL",
    "ALTER TABLE preferences ADD COLUMN IF NOT EXISTS sleep_notice_seen boolean NOT NULL DEFAULT false",
    "CREATE INDEX IF NOT EXISTS messages_thread_visible_owner ON messages(owner_id,thread_id) WHERE hidden_at IS NULL",
    "CREATE INDEX IF NOT EXISTS messages_thread_visible_ms ON messages(owner_id,thread_id,date_trunc('milliseconds',created_at AT TIME ZONE 'UTC') DESC,id DESC) WHERE hidden_at IS NULL",
    "DROP TABLE IF EXISTS draft_instructions",
    "DROP TABLE IF EXISTS browser_connections",
    "DROP TABLE IF EXISTS credential_requests, credential_account_selections, password_manager_accounts",
    "CREATE INDEX IF NOT EXISTS messages_attachments ON messages USING gin (attachments jsonb_path_ops)",
    "CREATE INDEX IF NOT EXISTS messages_text_search ON messages USING gin (to_tsvector('english',text))",
    // account-store.ts — account_settings (column DEFAULTs are NOT the
    // app defaults; read fallbacks live in the account module, Phase 1c).
    "CREATE TABLE IF NOT EXISTS account_settings ( owner_id text PRIMARY KEY, theme text NOT NULL DEFAULT 'system' CHECK (theme IN ('light','dark','system')), onboarding_completed boolean NOT NULL DEFAULT false, updated_at timestamptz NOT NULL DEFAULT now() )",
    "ALTER TABLE account_settings ADD COLUMN IF NOT EXISTS usage_data boolean NOT NULL DEFAULT false",
    "ALTER TABLE account_settings ADD COLUMN IF NOT EXISTS usage_data_revision bigint NOT NULL DEFAULT 0",
    "ALTER TABLE account_settings ADD COLUMN IF NOT EXISTS traces boolean NOT NULL DEFAULT false",
    "ALTER TABLE account_settings ADD COLUMN IF NOT EXISTS seen_surveys text[] NOT NULL DEFAULT '{}'",
    "ALTER TABLE account_settings ADD COLUMN IF NOT EXISTS team_bots_notified boolean NOT NULL DEFAULT false",
    "ALTER TABLE account_settings ADD COLUMN IF NOT EXISTS team_bots_dismissed boolean NOT NULL DEFAULT false",
    "ALTER TABLE account_settings ADD COLUMN IF NOT EXISTS bots_intro_seen boolean NOT NULL DEFAULT false",
    // model-store.ts — model_connections + model_settings.
    "CREATE TABLE IF NOT EXISTS model_connections ( id uuid PRIMARY KEY, owner_id text NOT NULL, provider text NOT NULL, method text NOT NULL, label text NOT NULL, status text NOT NULL DEFAULT 'connected', models jsonb NOT NULL, managed boolean NOT NULL DEFAULT false, created_at timestamptz NOT NULL DEFAULT now() )",
    "CREATE INDEX IF NOT EXISTS model_connections_owner ON model_connections(owner_id)",
    "ALTER TABLE model_connections DROP COLUMN IF EXISTS request_pauses",
    "ALTER TABLE model_connections ADD COLUMN IF NOT EXISTS request_failures jsonb NOT NULL DEFAULT '{}'",
    "CREATE TABLE IF NOT EXISTS model_settings (owner_id text PRIMARY KEY, selection jsonb, selection_set boolean NOT NULL DEFAULT false)",
    "ALTER TABLE model_settings ADD COLUMN IF NOT EXISTS host_id uuid NOT NULL DEFAULT gen_random_uuid()",
    "ALTER TABLE model_settings ADD COLUMN IF NOT EXISTS routes jsonb NOT NULL DEFAULT '{}'",
    "ALTER TABLE model_settings ADD COLUMN IF NOT EXISTS backups jsonb NOT NULL DEFAULT '[]'",
    // onboarding-suggestions.ts + task-classification.ts.
    "CREATE TABLE IF NOT EXISTS onboarding_suggestions ( owner_id text PRIMARY KEY, suggestions jsonb, greeted_at timestamptz, posted_at timestamptz, created_at timestamptz NOT NULL DEFAULT now() )",
    "ALTER TABLE onboarding_suggestions DROP COLUMN IF EXISTS brief, DROP COLUMN IF EXISTS brief_at, DROP COLUMN IF EXISTS greeting_message_id",
    "ALTER TABLE onboarding_suggestions ADD COLUMN IF NOT EXISTS offered_at timestamptz, ADD COLUMN IF NOT EXISTS offer_message_id uuid, ADD COLUMN IF NOT EXISTS offer_answered_at timestamptz",
    "CREATE TABLE IF NOT EXISTS analytics_task_categories ( owner_id text NOT NULL, origin_turn_id uuid NOT NULL REFERENCES turns(id) ON DELETE CASCADE, consent_revision text NOT NULL, taxonomy_version integer NOT NULL, task_type text NOT NULL, classification_status text NOT NULL, PRIMARY KEY(owner_id,origin_turn_id,consent_revision,taxonomy_version) )",
    // integrations.ts — app_connections (backfill after the ALTER batch),
    // setup tables, integration_events.
    "CREATE TABLE IF NOT EXISTS app_connections ( id uuid PRIMARY KEY DEFAULT gen_random_uuid(), owner_id text NOT NULL, slug text NOT NULL, account_id text, pending_account_id text, callback_hash text, callback_expires timestamptz, trigger_id text, triggers_enabled boolean NOT NULL DEFAULT false, revoked boolean NOT NULL DEFAULT false, callback_return_to text NOT NULL DEFAULT 'apps', provider_id text NOT NULL DEFAULT 'composio', turn_id uuid, account_name text, account_email text, account_active boolean NOT NULL DEFAULT true, account_checked_at timestamptz, watch_retry_at timestamptz, watch_attempted_at timestamptz, watch_failures integer NOT NULL DEFAULT 0, watch_requested boolean NOT NULL DEFAULT true, watch_attempted boolean NOT NULL DEFAULT false, watch_revision integer NOT NULL DEFAULT 0 )",
    "CREATE TABLE IF NOT EXISTS app_setup_completions ( owner_id text NOT NULL, link_hash text NOT NULL, PRIMARY KEY (owner_id,link_hash) )",
    "CREATE TABLE IF NOT EXISTS app_setup_links ( owner_id text NOT NULL, link_hash text NOT NULL, slug text NOT NULL, PRIMARY KEY (owner_id,link_hash) )",
    "CREATE TABLE IF NOT EXISTS integration_events ( id text PRIMARY KEY, owner_id text NOT NULL, summary text NOT NULL, state text NOT NULL DEFAULT 'queued', slug text, account_id text, trigger_id text, claimed_at timestamptz, created_at timestamptz NOT NULL DEFAULT now(), provider_id text NOT NULL DEFAULT 'composio' )",
    "CREATE UNIQUE INDEX IF NOT EXISTS app_connections_account_key ON app_connections(owner_id,provider_id,account_id) WHERE account_id IS NOT NULL",
    "ALTER TABLE app_connections ADD COLUMN IF NOT EXISTS inbox_cursor text, ADD COLUMN IF NOT EXISTS created_at timestamptz NOT NULL DEFAULT now(), ADD COLUMN IF NOT EXISTS callback_verifier text, ADD COLUMN IF NOT EXISTS callback_claim_id text, ADD COLUMN IF NOT EXISTS configuration_id text, ADD COLUMN IF NOT EXISTS setup_link_hash text, ADD COLUMN IF NOT EXISTS pending_account_email text, ADD COLUMN IF NOT EXISTS pending_auth_config_id text, ADD COLUMN IF NOT EXISTS replaces_connection_id uuid, ADD COLUMN IF NOT EXISTS inbox_poll_at timestamptz, ADD COLUMN IF NOT EXISTS inbox_claim_id text, ADD COLUMN IF NOT EXISTS inbox_checked_at timestamptz, ADD COLUMN IF NOT EXISTS inbox_failed boolean NOT NULL DEFAULT false, ADD COLUMN IF NOT EXISTS inbox_reconnect_required boolean NOT NULL DEFAULT false, ADD COLUMN IF NOT EXISTS writing_style_pending jsonb, ADD COLUMN IF NOT EXISTS activity_token text, ADD COLUMN IF NOT EXISTS activity_failed boolean NOT NULL DEFAULT false, ADD COLUMN IF NOT EXISTS activity_poll_at timestamptz, ADD COLUMN IF NOT EXISTS activity_claim_id text, ADD COLUMN IF NOT EXISTS callback_timeout_recorded boolean NOT NULL DEFAULT false",
    "INSERT INTO app_setup_links(owner_id,link_hash,slug) SELECT owner_id,setup_link_hash,slug FROM app_connections WHERE setup_link_hash IS NOT NULL ON CONFLICT DO NOTHING",
    "ALTER TABLE integration_events ADD COLUMN IF NOT EXISTS poll_connection_id uuid",
    "CREATE INDEX IF NOT EXISTS integration_events_pending ON integration_events(provider_id,owner_id,created_at) WHERE state IN ('queued','processing')",
    "CREATE INDEX IF NOT EXISTS integration_events_terminal ON integration_events(owner_id,created_at) WHERE state IN ('delivered','discarded')",
    "CREATE INDEX IF NOT EXISTS integration_events_account_slug ON integration_events(owner_id,account_id,slug)",
    "CREATE TABLE IF NOT EXISTS integration_identities (owner_id text PRIMARY KEY, public_key text NOT NULL)",
    // discovered-connections.ts.
    "CREATE TABLE IF NOT EXISTS discovered_connections ( id uuid PRIMARY KEY, owner_id text NOT NULL, service text NOT NULL, name text NOT NULL, account_name text NOT NULL, paths jsonb NOT NULL, created_at timestamptz NOT NULL DEFAULT now() )",
    "CREATE TABLE IF NOT EXISTS discovered_connection_proposals ( id uuid PRIMARY KEY, owner_id text NOT NULL, service text NOT NULL, name text NOT NULL, paths jsonb NOT NULL, connection_id uuid, turn_id uuid, setup_url text, setup_text text, account_name text, oauth_state_hash text, expires_at timestamptz NOT NULL DEFAULT now()+interval '15 minutes' )",
    "ALTER TABLE discovered_connections ADD COLUMN IF NOT EXISTS account_id uuid NOT NULL DEFAULT gen_random_uuid(), ADD COLUMN IF NOT EXISTS reconnect_required boolean NOT NULL DEFAULT false, ADD COLUMN IF NOT EXISTS replaced_at timestamptz, ADD COLUMN IF NOT EXISTS display_name text",
    "ALTER TABLE discovered_connection_proposals ADD COLUMN IF NOT EXISTS oauth_status text, ADD COLUMN IF NOT EXISTS link_hash text, ADD COLUMN IF NOT EXISTS callback_return_to text, ADD COLUMN IF NOT EXISTS oauth_error text, ADD COLUMN IF NOT EXISTS created_at timestamptz NOT NULL DEFAULT now()",
    // Vault cluster (vault.ts, vault-use.ts, vault-access.ts,
    // vault-app-grants.ts, payments.ts, chat-verification.ts).
    "CREATE TABLE IF NOT EXISTS vault_key_check (owner_id text PRIMARY KEY, ciphertext text NOT NULL)",
    "CREATE TABLE IF NOT EXISTS vault_entries (id text PRIMARY KEY, owner_id text NOT NULL, label text NOT NULL, origin text NOT NULL, username_hint text NOT NULL, ciphertext text NOT NULL, updated_at timestamptz NOT NULL DEFAULT now())",
    "CREATE TABLE IF NOT EXISTS vault_cards (id text PRIMARY KEY, owner_id text NOT NULL, label text NOT NULL, brand text NOT NULL, last4 text NOT NULL, expiry_month integer NOT NULL, expiry_year integer NOT NULL, ciphertext text NOT NULL, updated_at timestamptz NOT NULL DEFAULT now())",
    "CREATE INDEX IF NOT EXISTS vault_cards_owner ON vault_cards(owner_id)",
    "CREATE INDEX IF NOT EXISTS vault_cards_owner_updated ON vault_cards(owner_id,updated_at DESC)",
    "CREATE INDEX IF NOT EXISTS vault_entries_owner ON vault_entries(owner_id)",
    "CREATE INDEX IF NOT EXISTS vault_entries_owner_origin ON vault_entries(owner_id,origin)",
    "CREATE INDEX IF NOT EXISTS vault_entries_owner_updated ON vault_entries(owner_id,updated_at DESC)",
    "CREATE TABLE IF NOT EXISTS vault_uses (id text PRIMARY KEY, owner_id text NOT NULL, root_turn_id uuid, origin text NOT NULL, kind text NOT NULL, item_id text, status text NOT NULL, created_at timestamptz NOT NULL DEFAULT now())",
    "ALTER TABLE vault_uses ADD COLUMN IF NOT EXISTS root_turn_id uuid",
    "ALTER TABLE vault_uses ADD COLUMN IF NOT EXISTS turn_id uuid",
    "CREATE INDEX IF NOT EXISTS vault_uses_owner ON vault_uses(owner_id,created_at DESC)",
    "CREATE INDEX IF NOT EXISTS vault_uses_root ON vault_uses(owner_id,root_turn_id,origin,kind,item_id)",
    "CREATE TABLE IF NOT EXISTS vault_activity (id uuid PRIMARY KEY, owner_id text NOT NULL, at timestamptz NOT NULL DEFAULT now(), action text NOT NULL, origin text NOT NULL, item_id uuid, item_kind text, task text NOT NULL DEFAULT '', reason text NOT NULL, payment_id uuid, amount_minor bigint, currency text)",
    "CREATE INDEX IF NOT EXISTS vault_activity_owner_time ON vault_activity(owner_id,at DESC,id DESC)",
    "CREATE UNIQUE INDEX IF NOT EXISTS vault_activity_payment ON vault_activity(owner_id,payment_id,action) WHERE payment_id IS NOT NULL",
    "ALTER TABLE vault_activity ADD COLUMN IF NOT EXISTS basis jsonb",
    "ALTER TABLE vault_activity DROP COLUMN IF EXISTS turn_id, DROP COLUMN IF EXISTS root_turn_id",
    "CREATE TABLE IF NOT EXISTS vault_app_grants (id uuid PRIMARY KEY, owner_id text NOT NULL, ciphertext text NOT NULL, version integer NOT NULL DEFAULT 0, updated_at timestamptz NOT NULL DEFAULT now(), expires_at timestamptz)",
    "CREATE INDEX IF NOT EXISTS vault_app_grants_owner ON vault_app_grants(owner_id)",
    "CREATE TABLE IF NOT EXISTS vault_payments (id uuid PRIMARY KEY, owner_id text NOT NULL, thread_id uuid NOT NULL, turn_id uuid NOT NULL, origin text NOT NULL, amount_minor bigint NOT NULL, currency text NOT NULL, card_id text NOT NULL, fields jsonb NOT NULL, document text NOT NULL, destinations jsonb NOT NULL, status text NOT NULL DEFAULT 'pending', created_at timestamptz NOT NULL DEFAULT now())",
    "ALTER TABLE vault_payments ADD COLUMN IF NOT EXISTS submit_selector text",
    "ALTER TABLE vault_payments ADD COLUMN IF NOT EXISTS card_version text",
    "ALTER TABLE vault_payments ADD COLUMN IF NOT EXISTS browser_id text",
    "CREATE INDEX IF NOT EXISTS vault_payments_owner ON vault_payments(owner_id,created_at DESC)",
    "CREATE INDEX IF NOT EXISTS vault_payments_pending ON vault_payments(owner_id,created_at) WHERE status='pending'",
    "CREATE TABLE IF NOT EXISTS chat_verification_submissions (message_id uuid PRIMARY KEY REFERENCES messages(id) ON DELETE CASCADE, request_id text NOT NULL, status text NOT NULL DEFAULT 'pending', code_fingerprint text NOT NULL)",
    "CREATE TABLE IF NOT EXISTS chat_verification_questions (message_id uuid PRIMARY KEY REFERENCES messages(id) ON DELETE CASCADE, request_id text NOT NULL)",
    "CREATE INDEX IF NOT EXISTS chat_verification_submissions_request ON chat_verification_submissions(request_id)",
    // Channels (channels.ts, channel-settings.ts, channel-session.ts,
    // chat-sdk poll offsets).
    "CREATE TABLE IF NOT EXISTS channel_inbox ( source_id text PRIMARY KEY, provider text NOT NULL, account_id text NOT NULL, sender_id text NOT NULL, thread_id text NOT NULL, text text NOT NULL, received_at timestamptz NOT NULL, turn_id uuid REFERENCES turns(id), state text NOT NULL DEFAULT 'pending', created_at timestamptz NOT NULL DEFAULT now(), message_id uuid, owner_id text NOT NULL, channel text )",
    "CREATE TABLE IF NOT EXISTS channel_outbox ( message_id uuid PRIMARY KEY, source_id text NOT NULL REFERENCES channel_inbox(source_id), state text NOT NULL DEFAULT 'pending', provider_message_id text, reason text, created_at timestamptz NOT NULL DEFAULT now(), updated_at timestamptz NOT NULL DEFAULT now() )",
    "ALTER TABLE channel_inbox ADD COLUMN IF NOT EXISTS provider_reply_id text",
    "ALTER TABLE channel_inbox ADD COLUMN IF NOT EXISTS attachments jsonb NOT NULL DEFAULT '[]'",
    "ALTER TABLE channel_inbox ADD COLUMN IF NOT EXISTS conversation_thread_id uuid",
    "ALTER TABLE channel_inbox ADD COLUMN IF NOT EXISTS media_usage_ids text[] NOT NULL DEFAULT '{}'",
    "ALTER TABLE channel_outbox ADD COLUMN IF NOT EXISTS provider_message_ids text[] NOT NULL DEFAULT '{}'",
    "ALTER TABLE channel_outbox ADD COLUMN IF NOT EXISTS approval_delivery text CHECK (approval_delivery IN ('buttons','written'))",
    "ALTER TABLE channel_outbox ADD COLUMN IF NOT EXISTS presentation jsonb",
    "ALTER TABLE channel_outbox ADD COLUMN IF NOT EXISTS retry_at timestamptz",
    "ALTER TABLE channel_outbox ADD COLUMN IF NOT EXISTS refusals integer NOT NULL DEFAULT 0",
    "ALTER TABLE channel_outbox ADD COLUMN IF NOT EXISTS parts_digest text",
    "ALTER TABLE channel_outbox ADD COLUMN IF NOT EXISTS claim_id uuid",
    "ALTER TABLE channel_outbox ADD COLUMN IF NOT EXISTS live_status text",
    "CREATE INDEX IF NOT EXISTS channel_inbox_pending ON channel_inbox(state,created_at)",
    "CREATE INDEX IF NOT EXISTS channel_outbox_pending ON channel_outbox(state,created_at)",
    "CREATE INDEX IF NOT EXISTS channel_outbox_source ON channel_outbox(source_id)",
    "CREATE INDEX IF NOT EXISTS channel_inbox_turn ON channel_inbox(turn_id)",
    "CREATE INDEX IF NOT EXISTS channel_inbox_channel ON channel_inbox(owner_id,channel,state,received_at DESC)",
    "CREATE TABLE IF NOT EXISTS channel_settings(owner_id text NOT NULL,provider text NOT NULL,enabled boolean NOT NULL,ciphertext text,summary jsonb NOT NULL,updated_at timestamptz NOT NULL DEFAULT now(),PRIMARY KEY(owner_id,provider))",
    "CREATE TABLE IF NOT EXISTS channel_sessions(owner_id text PRIMARY KEY,revision uuid NOT NULL)",
    "CREATE TABLE IF NOT EXISTS channel_session_keys(owner_id text NOT NULL REFERENCES channel_sessions(owner_id),slot text NOT NULL,ciphertext text NOT NULL,PRIMARY KEY(owner_id,slot))",
    "CREATE TABLE IF NOT EXISTS channel_poll_offsets(provider text NOT NULL,account_id text NOT NULL,next_offset bigint NOT NULL,PRIMARY KEY(provider,account_id))",
    "ALTER TABLE channel_poll_offsets ADD COLUMN IF NOT EXISTS updated_at timestamptz",
    // Ledger (ledger.ts; interpolated defaults expanded: task=5, prep=5).
    "CREATE TABLE IF NOT EXISTS model_usage ( id text PRIMARY KEY, owner_id text NOT NULL, turn_id uuid REFERENCES turns(id) ON DELETE SET NULL, cost_usd double precision, created_at timestamptz NOT NULL DEFAULT now() )",
    "ALTER TABLE model_usage ADD COLUMN IF NOT EXISTS run_id uuid",
    "ALTER TABLE model_usage ADD COLUMN IF NOT EXISTS parent_run_id uuid",
    "ALTER TABLE model_usage ADD COLUMN IF NOT EXISTS session_id uuid",
    "ALTER TABLE model_usage ADD COLUMN IF NOT EXISTS browser_id text",
    "ALTER TABLE model_usage ADD COLUMN IF NOT EXISTS details jsonb NOT NULL DEFAULT '{}'",
    "CREATE INDEX IF NOT EXISTS model_usage_owner_time ON model_usage(owner_id,created_at)",
    "CREATE INDEX IF NOT EXISTS model_usage_preparation_scope ON model_usage(owner_id,(details->>'preparationId'),created_at) WHERE details->>'preparationId' IS NOT NULL OR details->>'preparation'='true'",
    "CREATE INDEX IF NOT EXISTS model_usage_turn ON model_usage(turn_id)",
    "CREATE INDEX IF NOT EXISTS model_usage_session_time ON model_usage(session_id,created_at)",
    "CREATE TABLE IF NOT EXISTS app_actions ( id uuid PRIMARY KEY DEFAULT gen_random_uuid(), owner_id text NOT NULL, turn_id uuid NOT NULL REFERENCES turns(id) ON DELETE CASCADE, action text NOT NULL, created_at timestamptz NOT NULL DEFAULT now() )",
    "ALTER TABLE app_actions ADD COLUMN IF NOT EXISTS basis jsonb",
    "ALTER TABLE app_actions ADD COLUMN IF NOT EXISTS target text",
    "ALTER TABLE app_actions ADD COLUMN IF NOT EXISTS parent_run_id uuid",
    "ALTER TABLE app_actions ADD COLUMN IF NOT EXISTS refs text[]",
    "CREATE INDEX IF NOT EXISTS app_actions_owner_time ON app_actions(owner_id,created_at)",
    "CREATE INDEX IF NOT EXISTS app_actions_turn ON app_actions(turn_id)",
    "CREATE INDEX IF NOT EXISTS app_actions_refs ON app_actions USING gin (refs)",
    "CREATE TABLE IF NOT EXISTS spending_limits ( owner_id text PRIMARY KEY, monthly_usd double precision CHECK (monthly_usd > 0) )",
    "ALTER TABLE spending_limits ADD COLUMN IF NOT EXISTS task_usd double precision DEFAULT 5 CHECK (task_usd > 0)",
    "ALTER TABLE spending_limits ADD COLUMN IF NOT EXISTS preparation_usd double precision DEFAULT 5 CHECK (preparation_usd > 0)",
    "CREATE TABLE IF NOT EXISTS preparation_reservations ( owner_id text NOT NULL, id uuid NOT NULL, month timestamptz NOT NULL, maximum_usd numeric NOT NULL CHECK (maximum_usd >= 0), PRIMARY KEY(owner_id,id,month) )",
    "DO $$ BEGIN IF EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid='preparation_reservations'::regclass AND attname='maximum_usd' AND atttypid='double precision'::regtype AND NOT attisdropped) THEN ALTER TABLE preparation_reservations ALTER COLUMN maximum_usd TYPE numeric USING maximum_usd::text::numeric; END IF; END $$",
    // Tasks (tasks.ts:970-1001; turns.task_revision BEFORE session/owner
    // indexes, turns.task_id AFTER — order matters for upgraded DBs).
    "CREATE TABLE IF NOT EXISTS tasks ( id uuid PRIMARY KEY, owner_id text NOT NULL, turn_id uuid REFERENCES turns(id), title text NOT NULL, done_when text NOT NULL, now_text text NOT NULL, waiting_for jsonb NOT NULL DEFAULT '[]', next_check timestamptz, state text NOT NULL DEFAULT 'open' CHECK (state IN ('open','done','cancelled')), result text NOT NULL DEFAULT '', created_at timestamptz NOT NULL DEFAULT now(), updated_at timestamptz NOT NULL DEFAULT now(), closed_at timestamptz )",
    "ALTER TABLE tasks ADD COLUMN IF NOT EXISTS session_id uuid",
    "ALTER TABLE tasks ADD COLUMN IF NOT EXISTS source_message_id uuid REFERENCES messages(id)",
    "ALTER TABLE tasks ADD COLUMN IF NOT EXISTS message_id uuid REFERENCES messages(id)",
    "ALTER TABLE tasks ADD COLUMN IF NOT EXISTS finish_message_id uuid REFERENCES messages(id)",
    "ALTER TABLE tasks ADD COLUMN IF NOT EXISTS continuation_message_id uuid REFERENCES messages(id)",
    "ALTER TABLE tasks ADD COLUMN IF NOT EXISTS brief text NOT NULL DEFAULT ''",
    "ALTER TABLE tasks ADD COLUMN IF NOT EXISTS activity_key text",
    "ALTER TABLE tasks ADD COLUMN IF NOT EXISTS model jsonb",
    "CREATE UNIQUE INDEX IF NOT EXISTS tasks_activity ON tasks(owner_id,activity_key) WHERE activity_key IS NOT NULL",
    "ALTER TABLE tasks ADD COLUMN IF NOT EXISTS steps jsonb NOT NULL DEFAULT '[]'",
    "ALTER TABLE tasks ADD COLUMN IF NOT EXISTS step_index integer NOT NULL DEFAULT 0",
    "ALTER TABLE tasks ADD COLUMN IF NOT EXISTS revision integer NOT NULL DEFAULT 1",
    "ALTER TABLE tasks ADD COLUMN IF NOT EXISTS applied_revision integer NOT NULL DEFAULT 0",
    "ALTER TABLE tasks ADD COLUMN IF NOT EXISTS wake_check jsonb",
    "ALTER TABLE tasks ADD COLUMN IF NOT EXISTS verified_note text",
    "ALTER TABLE tasks ADD COLUMN IF NOT EXISTS bot_id uuid",
    "CREATE INDEX IF NOT EXISTS tasks_bot ON tasks(owner_id,bot_id) WHERE bot_id IS NOT NULL",
    "ALTER TABLE turns ADD COLUMN IF NOT EXISTS task_revision integer NOT NULL DEFAULT 1",
    "CREATE INDEX IF NOT EXISTS tasks_session ON tasks(owner_id,session_id)",
    "CREATE INDEX IF NOT EXISTS tasks_owner ON tasks(owner_id,state,updated_at DESC)",
    "ALTER TABLE turns ADD COLUMN IF NOT EXISTS task_id uuid REFERENCES tasks(id)",
    "CREATE INDEX IF NOT EXISTS turns_task ON turns(task_id) WHERE task_id IS NOT NULL",
    "CREATE INDEX IF NOT EXISTS turns_task_message ON turns(message_id) WHERE task_id IS NOT NULL",
    "CREATE INDEX IF NOT EXISTS tasks_message ON tasks(owner_id,message_id)",
    // Schedules (schedules.ts:723-779). The two authority UPDATEs read
    // legacy columns via to_jsonb so they are no-ops on fresh DBs and
    // migrate pre-existing rows before the legacy columns drop.
    "CREATE TABLE IF NOT EXISTS schedules ( id uuid PRIMARY KEY, owner_id text NOT NULL, title text NOT NULL, prompt text NOT NULL, cron text, time_zone text NOT NULL, enabled boolean NOT NULL DEFAULT true, created_at timestamptz NOT NULL DEFAULT now(), kind text NOT NULL DEFAULT 'recurring', run_at timestamptz, revision integer NOT NULL DEFAULT 0, next_run_at timestamptz, job_id uuid, authority jsonb, baseline_observation jsonb )",
    "CREATE TABLE IF NOT EXISTS schedule_runs ( id uuid PRIMARY KEY, owner_id text NOT NULL, schedule_id uuid NOT NULL, schedule_revision integer NOT NULL, job_id uuid UNIQUE NOT NULL, title text NOT NULL, turn_id uuid REFERENCES turns(id), scheduled_for timestamptz NOT NULL, time_zone text NOT NULL, created_at timestamptz NOT NULL DEFAULT now(), authority jsonb, baseline_observation jsonb, observation jsonb, observed_at timestamptz )",
    "ALTER TABLE schedule_runs DROP CONSTRAINT IF EXISTS schedule_runs_schedule_id_schedule_revision_scheduled_for_key",
    "ALTER TABLE schedules ADD COLUMN IF NOT EXISTS baseline_observation jsonb, ADD COLUMN IF NOT EXISTS authority jsonb",
    "ALTER TABLE schedule_runs ADD COLUMN IF NOT EXISTS authority jsonb, ADD COLUMN IF NOT EXISTS baseline_observation jsonb, ADD COLUMN IF NOT EXISTS observation jsonb, ADD COLUMN IF NOT EXISTS observed_at timestamptz",
    "UPDATE schedules s SET authority=jsonb_build_object('messages',jsonb_build_array(jsonb_build_object('id',to_jsonb(s)->'authority_source_message_id','at',COALESCE((SELECT m.created_at FROM messages m WHERE m.owner_id=s.owner_id AND m.id::text=to_jsonb(s)->>'authority_source_message_id'),s.created_at),'text',to_jsonb(s)->>'authority_instruction')),'requiresReplacement',COALESCE(jsonb_array_length(to_jsonb(s)->'authority_context'->'changes'),0)>0) WHERE authority IS NULL AND to_jsonb(s)->>'authority_instruction' IS NOT NULL",
    "UPDATE schedule_runs s SET authority=jsonb_build_object('messages',jsonb_build_array(jsonb_build_object('id',to_jsonb(s)->'authority_source_message_id','at',COALESCE((SELECT m.created_at FROM messages m WHERE m.owner_id=s.owner_id AND m.id::text=to_jsonb(s)->>'authority_source_message_id'),s.created_at),'text',to_jsonb(s)->>'authority_instruction')),'requiresReplacement',COALESCE(jsonb_array_length(to_jsonb(s)->'authority_context'->'changes'),0)>0) WHERE authority IS NULL AND to_jsonb(s)->>'authority_instruction' IS NOT NULL",
    "ALTER TABLE schedules DROP COLUMN IF EXISTS authority_instruction, DROP COLUMN IF EXISTS authority_source_message_id, DROP COLUMN IF EXISTS authority_context",
    "ALTER TABLE schedule_runs DROP COLUMN IF EXISTS authority_instruction, DROP COLUMN IF EXISTS authority_source_message_id, DROP COLUMN IF EXISTS authority_context",
    "ALTER TABLE schedules ADD COLUMN IF NOT EXISTS watch jsonb, ADD COLUMN IF NOT EXISTS watch_marker text",
    "ALTER TABLE schedules ADD COLUMN IF NOT EXISTS model jsonb",
    "ALTER TABLE schedules ADD COLUMN IF NOT EXISTS default_key text",
    "ALTER TABLE schedules ADD COLUMN IF NOT EXISTS bot_id uuid",
    "CREATE INDEX IF NOT EXISTS schedules_bot ON schedules(owner_id,bot_id) WHERE bot_id IS NOT NULL",
    "ALTER TABLE schedules ADD COLUMN IF NOT EXISTS skipped jsonb NOT NULL DEFAULT '[]'::jsonb",
    "ALTER TABLE schedules DROP COLUMN IF EXISTS delivery_channel, DROP COLUMN IF EXISTS channel_source_id",
    "ALTER TABLE schedule_runs ADD COLUMN IF NOT EXISTS skipped jsonb NOT NULL DEFAULT '[]'::jsonb, ADD COLUMN IF NOT EXISTS notice_shown boolean NOT NULL DEFAULT true, ADD COLUMN IF NOT EXISTS model_failed boolean NOT NULL DEFAULT false",
    "ALTER TABLE schedule_runs ALTER COLUMN notice_shown SET DEFAULT false",
    "CREATE INDEX IF NOT EXISTS schedule_runs_owner_time ON schedule_runs(owner_id,created_at DESC,id DESC)",
    "CREATE INDEX IF NOT EXISTS schedule_runs_schedule ON schedule_runs(owner_id,schedule_id,created_at DESC,id DESC)",
    "CREATE INDEX IF NOT EXISTS schedule_runs_schedule_scheduled ON schedule_runs(owner_id,schedule_id,scheduled_for DESC,created_at DESC,id DESC)",
    "CREATE INDEX IF NOT EXISTS schedule_runs_turn ON schedule_runs(owner_id,turn_id)",
    "CREATE TABLE IF NOT EXISTS schedule_ideas ( owner_id text PRIMARY KEY, ideas jsonb NOT NULL DEFAULT '[]', checked_at timestamptz NOT NULL DEFAULT now(), read_until text )",
    // Proactivity (proactivity.ts:220-261; feedback text is nullable).
    "CREATE TABLE IF NOT EXISTS proactive_issues ( id uuid PRIMARY KEY, owner_id text NOT NULL, identity text NOT NULL, proposal jsonb NOT NULL, sources jsonb NOT NULL, state text NOT NULL DEFAULT 'open', next_check timestamptz, snoozed_until timestamptz, notified_at timestamptz, notified_versions text, pending_delivery text, notified_deadline timestamptz, message_id uuid REFERENCES messages(id) ON DELETE SET NULL, feedback text, policy text NOT NULL, created_at timestamptz NOT NULL DEFAULT now(), updated_at timestamptz NOT NULL DEFAULT now(), UNIQUE(owner_id,identity) )",
    "ALTER TABLE proactive_issues ADD COLUMN IF NOT EXISTS pending_delivery text",
    "CREATE INDEX IF NOT EXISTS proactive_issues_due ON proactive_issues(owner_id,next_check) WHERE state IN ('open','offered')",
    "CREATE TABLE IF NOT EXISTS proactive_closures ( owner_id text NOT NULL, identity text NOT NULL, state text NOT NULL, matter_key text NOT NULL, primary_record jsonb NOT NULL, sources jsonb NOT NULL, updated_at timestamptz NOT NULL, PRIMARY KEY(owner_id,identity) )",
    "CREATE TABLE IF NOT EXISTS proactive_sources ( owner_id text NOT NULL, source_id text NOT NULL, label text NOT NULL, checked_at timestamptz, status text NOT NULL, revision text NOT NULL, policy text, cursor text, scan_since timestamptz, scan_started timestamptz, complete_at timestamptz, next_poll timestamptz, change_token text, failures integer NOT NULL DEFAULT 0, signal_version bigint NOT NULL DEFAULT 0, inspected_signal bigint NOT NULL DEFAULT 0, claimed_signal bigint NOT NULL DEFAULT 0, scan_policy text, scan_token text, scan_signal bigint, claimed_policy text, claimed_token text, scan_turn_id uuid, scan_checkpoint jsonb, events jsonb NOT NULL DEFAULT '[]', PRIMARY KEY(owner_id,source_id) )",
    "CREATE TABLE IF NOT EXISTS proactive_evidence ( owner_id text NOT NULL, source_id text NOT NULL, resource_id text NOT NULL, source_revision text NOT NULL, version text NOT NULL, available boolean, url text, retry_after timestamptz, attempts integer NOT NULL DEFAULT 0, checked_at timestamptz NOT NULL DEFAULT now(), turn_id uuid NOT NULL REFERENCES turns(id), PRIMARY KEY(owner_id,source_id,resource_id) )",
    "ALTER TABLE proactive_sources ADD COLUMN IF NOT EXISTS claimed_turn uuid",
    "ALTER TABLE proactive_sources ADD COLUMN IF NOT EXISTS reads jsonb NOT NULL DEFAULT '[]'",
    "ALTER TABLE proactive_sources ADD COLUMN IF NOT EXISTS reads_turn uuid",
    "ALTER TABLE proactive_sources ADD COLUMN IF NOT EXISTS quiet_checks integer NOT NULL DEFAULT 0",
    "ALTER TABLE proactive_evidence ADD COLUMN IF NOT EXISTS screen_policy text",
    "ALTER TABLE proactive_issues ADD COLUMN IF NOT EXISTS claimed_turn uuid",
    "CREATE INDEX IF NOT EXISTS proactive_closures_source ON proactive_closures(owner_id,(primary_record->>'sourceId'))",
    "CREATE INDEX IF NOT EXISTS proactive_evidence_retry ON proactive_evidence(owner_id,retry_after) WHERE available IS NULL",
    // Feedback (feedback.ts:103-108).
    "CREATE TABLE IF NOT EXISTS feedback_submissions ( owner_id text NOT NULL, id uuid NOT NULL, request_hash text NOT NULL, payload_hash text NOT NULL, status text NOT NULL, issue_url text, created_at timestamptz NOT NULL DEFAULT now(), updated_at timestamptz NOT NULL DEFAULT now(), PRIMARY KEY(owner_id,id) )",
    "ALTER TABLE feedback_submissions ADD COLUMN IF NOT EXISTS attempt integer NOT NULL DEFAULT 0",
    // In-schema job store replacing pg-boss (jobs.rs).
    "CREATE TABLE IF NOT EXISTS nod_job_queues ( name text PRIMARY KEY, retry_limit integer NOT NULL DEFAULT 0, retry_delay_secs integer NOT NULL DEFAULT 0, retry_backoff boolean NOT NULL DEFAULT false, expire_in_secs integer NOT NULL DEFAULT 900, created_at timestamptz NOT NULL DEFAULT now() )",
    "CREATE TABLE IF NOT EXISTS nod_jobs ( id uuid PRIMARY KEY, queue text NOT NULL, name text NOT NULL DEFAULT '', data jsonb NOT NULL DEFAULT '{}'::jsonb, priority integer NOT NULL DEFAULT 0, retry_limit integer NOT NULL DEFAULT 0, retry_delay_secs integer NOT NULL DEFAULT 0, retry_backoff boolean NOT NULL DEFAULT false, expire_in_secs integer NOT NULL DEFAULT 900, heartbeat_in_secs integer, singleton_key text, singleton_on text, state text NOT NULL DEFAULT 'created' CHECK (state IN ('created','active','completed','failed','cancelled')), start_after timestamptz NOT NULL DEFAULT now(), started_at timestamptz, completed_at timestamptz, heartbeat_at timestamptz, retry_count integer NOT NULL DEFAULT 0, last_error text, claim_id uuid, created_at timestamptz NOT NULL DEFAULT now(), updated_at timestamptz NOT NULL DEFAULT now() )",
    "ALTER TABLE nod_jobs ADD COLUMN IF NOT EXISTS claim_id uuid",
    "CREATE INDEX IF NOT EXISTS nod_jobs_ready ON nod_jobs(queue,priority DESC,start_after,created_at) WHERE state='created'",
    "CREATE INDEX IF NOT EXISTS nod_jobs_singleton ON nod_jobs(queue,singleton_key) WHERE singleton_key IS NOT NULL AND state IN ('created','active')",
    "CREATE TABLE IF NOT EXISTS nod_job_schedules ( queue text NOT NULL, name text NOT NULL, cron text NOT NULL, time_zone text NOT NULL DEFAULT 'UTC', data jsonb NOT NULL DEFAULT '{}'::jsonb, key text NOT NULL DEFAULT '', retry_limit integer, retry_delay_secs integer, retry_backoff boolean, expire_in_secs integer, next_run_at timestamptz NOT NULL, created_at timestamptz NOT NULL DEFAULT now(), updated_at timestamptz NOT NULL DEFAULT now(), PRIMARY KEY(queue,name,key) )",
    // added-skills.ts — owner-added skills and their chat drafts.
    "CREATE TABLE IF NOT EXISTS added_skills ( owner_id text NOT NULL, name text NOT NULL, description text NOT NULL, body text NOT NULL, source text NOT NULL, hash text NOT NULL, added_at timestamptz NOT NULL DEFAULT now(), used_at timestamptz, PRIMARY KEY (owner_id, name) )",
    "CREATE TABLE IF NOT EXISTS added_skill_drafts ( owner_id text NOT NULL, id uuid NOT NULL, preview jsonb NOT NULL, created_at timestamptz NOT NULL DEFAULT now(), PRIMARY KEY (owner_id, id) )",
];

/// Artifacts Phase C statements (db.ts:260-272), run under the
/// ACCESS EXCLUSIVE lock inside `initialize_database`.
const ARTIFACT_PHASE_C: &[&str] = &[
    "ALTER TABLE artifacts ADD COLUMN IF NOT EXISTS expires_at timestamptz",
    "ALTER TABLE artifacts ADD COLUMN IF NOT EXISTS deleting_at timestamptz",
    "CREATE INDEX IF NOT EXISTS artifacts_cleanup ON artifacts(owner_id,COALESCE(deleting_at,expires_at),id) WHERE expires_at IS NOT NULL OR deleting_at IS NOT NULL",
    "ALTER TABLE artifacts ADD COLUMN IF NOT EXISTS artifact_group_id uuid",
    "ALTER TABLE artifacts ADD COLUMN IF NOT EXISTS artifact_version integer",
    "ALTER TABLE artifacts ADD COLUMN IF NOT EXISTS artifact_title text",
    "ALTER TABLE artifacts ADD COLUMN IF NOT EXISTS source_path text",
    "ALTER TABLE artifacts ADD COLUMN IF NOT EXISTS artifact_type text",
    "CREATE UNIQUE INDEX IF NOT EXISTS artifacts_versions ON artifacts(owner_id,artifact_group_id,artifact_version) WHERE artifact_group_id IS NOT NULL",
    "CREATE INDEX IF NOT EXISTS artifacts_sources ON artifacts(owner_id,thread_id,source_path) WHERE artifact_group_id IS NOT NULL",
];

// ---------------------------------------------------------------------------
// Chat-verification accept queries (chat-verification.ts). Every query
// is owner-scoped; the code itself is never stored, only its HMAC
// fingerprint. Expiry is derived: a request is live only while its
// payment is pending on a waiting-credentials turn (see
// `WAITING_CREDENTIALS_SQL`, upstream `waitingTurnSql`).
// ---------------------------------------------------------------------------

/// Upstream `waitingTurnSql` fragment for a turn aliased `u` joined
/// to its thread as `th`: waiting on credentials, thread not
/// archived, and not superseded by a newer turn in the same thread
/// (`started_at >=`, so equal starts supersede). Distinct from the
/// payments `CURRENT_TURN_SQL` predicate, which `open()` still uses.
pub(crate) const WAITING_CREDENTIALS_SQL: &str = "u.status='waiting' AND u.waiting_reason='credentials' \
     AND th.archived_at IS NULL AND NOT EXISTS(SELECT 1 FROM turns newer \
     WHERE newer.owner_id=u.owner_id AND newer.thread_id=u.thread_id AND newer.id<>u.id \
     AND newer.started_at >= u.started_at)";

/// One pending payment matched by the accept pending-match query.
#[derive(Debug, Clone)]
pub struct ChatVerificationMatch {
    pub payment_id: Uuid,
    pub turn_id: Uuid,
}

/// A pending payment on an active or recently finished turn, used
/// to direct a reply when no waiting request matches.
#[derive(Debug, Clone)]
pub struct ChatVerificationRecent {
    pub channel: String,
    pub elsewhere: bool,
}

/// A previous message found by `clientMessageId` for replay checks.
/// Submission fields are `None` when the message exists but was not
/// a verification submission.
#[derive(Debug, Clone)]
pub struct ChatVerificationReplay {
    pub message_id: Uuid,
    pub turn_id: Option<Uuid>,
    pub payment_turn_id: Option<Uuid>,
    pub thread_id: Option<Uuid>,
    pub message_text: String,
    pub reply_to_message_id: Option<Uuid>,
    pub has_attachments: bool,
    pub turn_owner_id: Option<String>,
    pub turn_channel: Option<String>,
    pub request_id: Option<String>,
    pub submission_status: Option<String>,
    pub code_fingerprint: Option<String>,
}

/// The request id bound to a question message, owner-scoped through
/// the message row (the questions table carries no owner column).
pub async fn chat_verification_question_request(
    conn: &mut PgConnection,
    owner_id: &str,
    message_id: Uuid,
) -> Result<Option<String>, sqlx::Error> {
    let row: Option<(String,)> = sqlx::query_as(
        "SELECT q.request_id FROM chat_verification_questions q \
         JOIN messages m ON m.id=q.message_id AND m.owner_id=$1 WHERE q.message_id=$2",
    )
    .bind(owner_id)
    .bind(message_id)
    .fetch_optional(&mut *conn)
    .await?;
    Ok(row.map(|(request_id,)| request_id))
}

/// Bind the credentials question `message_id` to the single pending
/// payment on `turn_id` (upstream `bindQuestion`): the message must
/// be the owner's assistant message on the payment thread, the turn
/// must be waiting on credentials, and exactly one payment for the
/// turn may be pending. Returns whether a binding was written.
pub async fn bind_chat_verification_question(
    conn: &mut PgConnection,
    owner_id: &str,
    turn_id: Uuid,
    message_id: Uuid,
) -> Result<bool, sqlx::Error> {
    let sql = format!(
        "SELECT p.id::text AS request_id FROM vault_payments p \
         JOIN turns u ON u.id=p.turn_id AND u.owner_id=p.owner_id \
         JOIN threads th ON th.id=p.thread_id AND th.owner_id=p.owner_id \
         WHERE p.owner_id=$1 AND p.turn_id=$2 AND p.status='pending' AND {WAITING_CREDENTIALS_SQL} \
           AND EXISTS(SELECT 1 FROM messages m WHERE m.id=$3 AND m.owner_id=p.owner_id \
                      AND m.role='assistant' AND m.thread_id=p.thread_id) \
         LIMIT 2"
    );
    let rows: Vec<(String,)> = sqlx::query_as(sqlx::AssertSqlSafe(sql.as_str()))
        .bind(owner_id)
        .bind(turn_id)
        .bind(message_id)
        .fetch_all(&mut *conn)
        .await?;
    let [request_id] = rows.as_slice() else {
        return Ok(false);
    };
    sqlx::query(
        "INSERT INTO chat_verification_questions(message_id, request_id) VALUES($1, $2) \
         ON CONFLICT (message_id) DO NOTHING",
    )
    .bind(message_id)
    .bind(&request_id.0)
    .execute(&mut *conn)
    .await?;
    Ok(true)
}

/// Fetch the message (and submission, if any) recorded under
/// `client_message_id` for the replay fingerprint comparison.
pub async fn find_chat_verification_replay(
    conn: &mut PgConnection,
    owner_id: &str,
    client_message_id: Uuid,
) -> Result<Option<ChatVerificationReplay>, sqlx::Error> {
    let row = sqlx::query(
        "SELECT m.id, m.turn_id, m.thread_id, m.text, m.reply_to_message_id, \
                jsonb_array_length(m.attachments) > 0 AS has_attachments, \
                u.owner_id AS turn_owner_id, u.channel AS turn_channel, \
                s.request_id, s.status AS submission_status, s.code_fingerprint, \
                p.turn_id AS payment_turn_id \
         FROM messages m \
         LEFT JOIN chat_verification_submissions s ON s.message_id=m.id \
         LEFT JOIN turns u ON u.id=m.turn_id AND u.owner_id=m.owner_id \
         LEFT JOIN vault_payments p ON p.id::text=s.request_id AND p.owner_id=m.owner_id \
         WHERE m.id=$1 AND m.owner_id=$2",
    )
    .bind(client_message_id)
    .bind(owner_id)
    .fetch_optional(&mut *conn)
    .await?;
    Ok(row.map(|row| ChatVerificationReplay {
        message_id: row.get("id"),
        turn_id: row.get("turn_id"),
        payment_turn_id: row.get("payment_turn_id"),
        thread_id: row.get("thread_id"),
        message_text: row.get("text"),
        reply_to_message_id: row.get("reply_to_message_id"),
        has_attachments: row.get("has_attachments"),
        turn_owner_id: row.get("turn_owner_id"),
        turn_channel: row.get("turn_channel"),
        request_id: row.get("request_id"),
        submission_status: row.get("submission_status"),
        code_fingerprint: row.get("code_fingerprint"),
    }))
}

/// The reply target's thread/turn/channel, owner-scoped through the
/// message row and its turn.
pub async fn chat_verification_reply_target(
    conn: &mut PgConnection,
    owner_id: &str,
    message_id: Uuid,
) -> Result<Option<(Option<Uuid>, Option<Uuid>, Option<String>)>, sqlx::Error> {
    sqlx::query_as(
        "SELECT m.thread_id, m.turn_id, u.channel FROM messages m \
         LEFT JOIN turns u ON u.id=m.turn_id AND u.owner_id=m.owner_id \
         WHERE m.id=$1 AND m.owner_id=$2",
    )
    .bind(message_id)
    .bind(owner_id)
    .fetch_optional(&mut *conn)
    .await
}

/// Whether any payment row (any status) exists for the turn; an
/// unbound reply target on such a turn cannot accept a code.
pub async fn chat_verification_payment_for_turn(
    conn: &mut PgConnection,
    owner_id: &str,
    turn_id: Uuid,
) -> Result<bool, sqlx::Error> {
    let exists: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM vault_payments WHERE owner_id=$1 AND turn_id=$2)",
    )
    .bind(owner_id)
    .bind(turn_id)
    .fetch_one(&mut *conn)
    .await?;
    Ok(exists)
}

/// Exactly the owner's pending payments on waiting-credentials
/// turns in `thread_id`, filtered by presented request and/or turn
/// and by `bot_id IS NOT DISTINCT FROM` the submitted bot. `LIMIT 2`
/// so ambiguity is detectable. Runs under the caller's thread lock.
pub async fn pending_chat_verification_matches(
    conn: &mut PgConnection,
    owner_id: &str,
    thread_id: Uuid,
    bot_id: Option<Uuid>,
    request_id: Option<Uuid>,
    turn_id: Option<Uuid>,
) -> Result<Vec<ChatVerificationMatch>, sqlx::Error> {
    let sql = format!(
        "SELECT p.id AS payment_id, p.turn_id AS turn_id FROM vault_payments p \
         JOIN turns u ON u.id=p.turn_id AND u.owner_id=p.owner_id \
         JOIN threads th ON th.id=p.thread_id AND th.owner_id=p.owner_id \
         WHERE p.owner_id=$1 AND p.status='pending' AND {WAITING_CREDENTIALS_SQL} \
           AND p.thread_id=$2 AND u.bot_id IS NOT DISTINCT FROM $3 \
           AND ($4::uuid IS NULL OR p.id=$4) AND ($5::uuid IS NULL OR p.turn_id=$5) \
         LIMIT 2"
    );
    let rows = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
        .bind(owner_id)
        .bind(thread_id)
        .bind(bot_id)
        .bind(request_id)
        .bind(turn_id)
        .fetch_all(&mut *conn)
        .await?;
    Ok(rows
        .iter()
        .map(|row| ChatVerificationMatch {
            payment_id: row.get("payment_id"),
            turn_id: row.get("turn_id"),
        })
        .collect())
}

/// Active or recently finished turns can still account for a
/// misdirected reply. Match the upstream channel and supersession
/// checks and prefer the submitted bot when choosing the response.
pub async fn recent_pending_chat_verification(
    conn: &mut PgConnection,
    owner_id: &str,
    channel: &str,
    thread_id: Uuid,
    code_like: bool,
    reply_turn: Option<Uuid>,
    bot_id: Option<Uuid>,
) -> Result<Option<ChatVerificationRecent>, sqlx::Error> {
    let row = sqlx::query(
        "SELECT u.channel, u.bot_id IS DISTINCT FROM $6::uuid AS elsewhere \
         FROM vault_payments p \
         JOIN turns u ON u.id=p.turn_id AND u.owner_id=p.owner_id AND u.thread_id=p.thread_id \
         JOIN threads th ON th.id=p.thread_id AND th.owner_id=p.owner_id \
         WHERE p.owner_id=$1 AND p.status='pending' AND th.archived_at IS NULL \
           AND p.thread_id=$3 \
           AND (u.status IN ('queued','running','waiting') \
                OR COALESCE(u.finished_at,u.created_at)>now()-interval '10 minutes') \
           AND (p.turn_id=$5::uuid OR NOT EXISTS ( \
               SELECT 1 FROM turns newer WHERE newer.owner_id=u.owner_id \
                 AND newer.session_id=u.session_id AND newer.id<>u.id \
                 AND newer.created_at>u.created_at \
                 AND newer.created_at<now()-interval '10 minutes')) \
           AND ($4::boolean OR u.channel=$2) \
         ORDER BY elsewhere,u.created_at DESC,p.id LIMIT 1",
    )
    .bind(owner_id)
    .bind(channel)
    .bind(thread_id)
    .bind(code_like)
    .bind(reply_turn)
    .bind(bot_id)
    .fetch_optional(&mut *conn)
    .await?;
    Ok(row.map(|row| ChatVerificationRecent {
        channel: row.get("channel"),
        elsewhere: row.get("elsewhere"),
    }))
}

/// Distinct reserves recorded for one request (the attempt-cap
/// counter), owner-scoped through the submission's message.
pub async fn chat_verification_attempt_count(
    conn: &mut PgConnection,
    owner_id: &str,
    request_id: &str,
) -> Result<i64, sqlx::Error> {
    let count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM chat_verification_submissions s \
         JOIN messages m ON m.id=s.message_id AND m.owner_id=$1 WHERE s.request_id=$2",
    )
    .bind(owner_id)
    .bind(request_id)
    .fetch_one(&mut *conn)
    .await?;
    Ok(count)
}

/// Reserve step: insert the user message carrying only the pending
/// constant text plus the submission row with the fingerprint.
/// The code itself never reaches the database.
#[allow(clippy::too_many_arguments)]
pub async fn insert_chat_verification_reserve(
    conn: &mut PgConnection,
    owner_id: &str,
    message_id: Uuid,
    thread_id: Uuid,
    turn_id: Uuid,
    reply_to_message_id: Option<Uuid>,
    bot_id: Option<Uuid>,
    request_id: &str,
    code_fingerprint: &str,
    pending_text: &str,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO messages(id, owner_id, role, text, display_text, thread_id, turn_id, \
                               reply_to_message_id, bot_id) \
         VALUES($1, $2, 'user', $3, $3, $4, $5, $6, $7)",
    )
    .bind(message_id)
    .bind(owner_id)
    .bind(pending_text)
    .bind(thread_id)
    .bind(turn_id)
    .bind(reply_to_message_id)
    .bind(bot_id)
    .execute(&mut *conn)
    .await?;
    sqlx::query(
        "INSERT INTO chat_verification_submissions(message_id, request_id, status, code_fingerprint) \
         VALUES($1, $2, 'pending', $3)",
    )
    .bind(message_id)
    .bind(request_id)
    .bind(code_fingerprint)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// Finalize step: set the submission status and the message text to
/// the final constant, and expire the payment when the attempt cap
/// was reached on a non-submitted outcome.
pub async fn finalize_chat_verification(
    conn: &mut PgConnection,
    owner_id: &str,
    message_id: Uuid,
    status: &str,
    final_text: &str,
    expire_payment_id: Option<Uuid>,
) -> Result<(), sqlx::Error> {
    sqlx::query("UPDATE messages SET text=$2, display_text=$2 WHERE id=$1 AND owner_id=$3")
        .bind(message_id)
        .bind(final_text)
        .bind(owner_id)
        .execute(&mut *conn)
        .await?;
    sqlx::query("UPDATE chat_verification_submissions SET status=$2 WHERE message_id=$1")
        .bind(message_id)
        .bind(status)
        .execute(&mut *conn)
        .await?;
    if let Some(payment_id) = expire_payment_id {
        sqlx::query(
            "UPDATE vault_payments SET status='superseded' \
             WHERE id=$1 AND owner_id=$2 AND status='pending'",
        )
        .bind(payment_id)
        .bind(owner_id)
        .execute(&mut *conn)
        .await?;
    }
    Ok(())
}
