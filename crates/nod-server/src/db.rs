//! Database initialization: idempotent core schema, ported from the
//! upstream `initializeDatabase` DDL in `src/server/db.ts`.
//!
//! Phase 1a covers the conversation core (threads, turns, messages,
//! events, traces, preferences, locks, private objects). The remaining
//! domain tables (approvals, cards, artifacts, vault, integrations,
//! channels, models, tasks, schedules, proactivity, feedback) land in
//! Phase 1b–2 with their owning modules, using the same
//! `CREATE TABLE IF NOT EXISTS` + additive-column style so one database
//! stays shareable with the TypeScript implementation throughout.

use sqlx::PgPool;

/// Apply the core schema. Every statement is idempotent, mirroring
/// upstream, so restarts and mixed-version rollouts are safe.
pub async fn initialize_database(pool: &PgPool) -> Result<(), sqlx::Error> {
    for statement in CORE_STATEMENTS {
        // Statements are compile-time constants from this module; no
        // external input reaches them.
        sqlx::raw_sql(sqlx::AssertSqlSafe(*statement))
            .execute(pool)
            .await?;
    }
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
    "ALTER TABLE turns ADD COLUMN IF NOT EXISTS task_id uuid",
    "ALTER TABLE turns ADD COLUMN IF NOT EXISTS task_revision integer",
    "CREATE INDEX IF NOT EXISTS turns_running_lease ON turns(owner_id, lease_expires_at) WHERE status = 'running'",
    "CREATE OR REPLACE FUNCTION turns_session() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
        NEW.session_id := COALESCE(NEW.session_id, CASE WHEN NEW.background THEN NEW.id ELSE NEW.thread_id END);
        RETURN NEW;
    END $$",
    "DROP TRIGGER IF EXISTS turns_session ON turns",
    "CREATE TRIGGER turns_session BEFORE INSERT ON turns FOR EACH ROW EXECUTE FUNCTION turns_session()",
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
    "ALTER TABLE messages ADD COLUMN IF NOT EXISTS approval_answer jsonb",
    "ALTER TABLE messages ADD COLUMN IF NOT EXISTS question_answer jsonb",
    "ALTER TABLE messages ADD COLUMN IF NOT EXISTS card_choice boolean",
    "CREATE INDEX IF NOT EXISTS messages_owner_time ON messages(owner_id, created_at)",
    "CREATE INDEX IF NOT EXISTS messages_thread_time ON messages(thread_id, created_at)",
    "CREATE INDEX IF NOT EXISTS messages_thread_visible_time ON messages(owner_id, thread_id, created_at, id) WHERE hidden_at IS NULL",
    "CREATE INDEX IF NOT EXISTS messages_turn_time ON messages(turn_id, created_at)",
    "CREATE TABLE IF NOT EXISTS preferences (
        owner_id text PRIMARY KEY, notification_rule text NOT NULL DEFAULT '', rules text NOT NULL DEFAULT '',
        time_zone text, created_at timestamptz NOT NULL DEFAULT now(), updated_at timestamptz NOT NULL DEFAULT now()
    )",
    "CREATE TABLE IF NOT EXISTS private_objects (
        owner_id text NOT NULL, object_key text NOT NULL, version text NOT NULL, bytes bytea NOT NULL,
        PRIMARY KEY (owner_id, object_key)
    )",
];
