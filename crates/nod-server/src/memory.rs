//! Memory service (port of `src/server/memory.ts`,
//! `src/shared/memory-export.ts`, and the `/api/memory` routes from
//! `src/server/personal.ts`): CAS edit loop over the
//! `memory/MEMORY.md` blob, note operations, settings/control, view
//! with message sources, and the markdown export.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

use axum::{
    Json, Router,
    extract::{Path, State},
    http::{HeaderValue, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use serde_json::{Value, json};
use sqlx::{PgPool, Row};
use uuid::Uuid;

use crate::memory_tree::{
    self, Entry, MemorySource, Tree, archive_entry, area_entries, locate, parse_lines, same_key,
};
use crate::objects::{self, ExpectedVersion, ObjectStoreError};
use crate::{ApiError, AppState};

pub const MEMORY_KEY: &str = "memory/MEMORY.md";
const NIL_ID: &str = "00000000-0000-0000-0000-000000000000";

#[derive(Debug)]
pub struct MemoryError {
    pub status: u16,
    pub message: String,
}

impl MemoryError {
    pub fn new(status: u16, message: &str) -> Self {
        Self {
            status,
            message: message.to_string(),
        }
    }
    /// Plain Error throw (upstream Fastify 500).
    pub fn plain(message: &str) -> Self {
        Self::new(500, message)
    }
}

impl std::fmt::Display for MemoryError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.message)
    }
}

impl std::error::Error for MemoryError {}

pub type MemoryResult<T> = Result<T, MemoryError>;

fn fail(message: &str, status: u16) -> MemoryError {
    MemoryError::new(status, message)
}

fn invalid() -> MemoryError {
    MemoryError::plain("Invalid memory input.")
}

impl From<ObjectStoreError> for MemoryError {
    fn from(error: ObjectStoreError) -> Self {
        match error {
            ObjectStoreError::Conflict => MemoryError::plain(
                "The private file changed. Reload its current state before continuing.",
            ),
            other => MemoryError::plain(&other.to_string()),
        }
    }
}

pub fn now_iso() -> String {
    let now = time::OffsetDateTime::now_utc();
    format!(
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}.{:03}Z",
        now.year(),
        u8::from(now.month()),
        now.day(),
        now.hour(),
        now.minute(),
        now.second(),
        now.nanosecond() / 1_000_000
    )
}

pub fn format_iso_ms(at: time::OffsetDateTime) -> String {
    let utc = at.to_offset(time::UtcOffset::UTC);
    format!(
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}.{:03}Z",
        utc.year(),
        u8::from(utc.month()),
        utc.day(),
        utc.hour(),
        utc.minute(),
        utc.second(),
        utc.nanosecond() / 1_000_000
    )
}

fn flat(value: &str) -> String {
    value.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// Analytics sink (upstream `analytics` capture, optional).
pub trait MemoryChangeSink: Send + Sync {
    fn memory_changed(&self, kind: &str, operation: &str, actor: &str);
    fn setting_changed(&self, _scope: &str, _name: &str, _before: bool, _after: bool) {}
}

/// One image attached to a curator call (upstream `AgentImage`).
#[derive(Debug, Clone)]
pub struct AgentImageInput {
    pub media_type: String,
    /// Base64-encoded image bytes.
    pub data: String,
}

/// Memory curator port (ports/memory-curator.ts): the configured
/// memory model for reflect/remember/recall/skill preparation.
/// The production implementation is `crate::curator::ModelCurator`.
#[async_trait::async_trait]
pub trait MemoryCurator: Send + Sync {
    fn configured(&self) -> bool;
    async fn curate(&self, task: &str, instructions: &str, input: &Value) -> Result<Value, String>;

    /// Structured-output variant: optional JSON schema and images.
    /// Default drops both, matching text-only wiring.
    async fn curate_with(
        &self,
        task: &str,
        instructions: &str,
        input: &Value,
        _schema: Option<&Value>,
        _images: &[AgentImageInput],
    ) -> Result<Value, String> {
        self.curate(task, instructions, input).await
    }
}

pub struct UnconfiguredCurator;

#[async_trait::async_trait]
impl MemoryCurator for UnconfiguredCurator {
    fn configured(&self) -> bool {
        false
    }
    async fn curate(
        &self,
        _task: &str,
        _instructions: &str,
        _input: &Value,
    ) -> Result<Value, String> {
        Err("The memory model is not configured.".to_string())
    }
}

pub struct NoopMemorySink;

impl MemoryChangeSink for NoopMemorySink {
    fn memory_changed(&self, _kind: &str, _operation: &str, _actor: &str) {}
}

struct Cached {
    version: String,
    bytes: Vec<u8>,
    tree: Tree,
}

pub struct MemoryService {
    pool: PgPool,
    owner_id: String,
    analytics: Arc<dyn MemoryChangeSink>,
    cache: Mutex<Option<Cached>>,
    added_skills: Mutex<Option<Arc<crate::added_skills::AddedSkills>>>,
}

struct Loaded {
    tree: Tree,
    bytes: Option<Vec<u8>>,
    version: Option<String>,
}

/// Write-ownership guard (upstream memory.ts `within`): run
/// `change` but keep every other chat's notes byte-identical.
/// `chat: None` is the main Nod chat; `Some(bot)` is that bot's
/// chat. A chat owns entries whose `bot` equals its chat id, plus
/// retired bots' entries. Editing, archiving, or forgetting
/// another chat's note fails with "That note was saved in another
/// chat…". Colliding at another chat's path with identical note
/// text dedups silently instead: the existing note (under the
/// other chat's ownership) is kept, no duplicate is recorded,
/// and the change still succeeds; differing text at that path
/// errors as above. New entries created by a bot chat are
/// stamped with its id; bot chats cannot change skills.
pub fn within<T, F>(
    tree: &mut Tree,
    chat: Option<&str>,
    retired: &HashSet<String>,
    mut change: F,
) -> MemoryResult<T>
where
    F: FnMut(&mut Tree) -> MemoryResult<T>,
{
    let mine = |entry: &Entry| {
        entry.bot.as_deref() == chat || entry.bot.as_ref().is_some_and(|bot| retired.contains(bot))
    };
    let others: Vec<Entry> = tree.entries.iter().filter(|e| !mine(e)).cloned().collect();
    let others_archived: Vec<crate::memory_tree::Archived> = tree
        .archive
        .iter()
        .filter(|item| !mine(&item.entry))
        .cloned()
        .collect();
    let skills = tree.skills.clone();
    let known: HashSet<String> = tree.entries.iter().map(|e| e.path()).collect();
    let taken: HashSet<String> = others.iter().map(|e| e.path()).collect();
    let archived_keys: HashSet<String> = others_archived
        .iter()
        .map(|item| format!("{}@{}", item.path(), item.archived))
        .collect();
    let before: HashMap<String, Entry> = others
        .iter()
        .map(|entry| (entry.path(), entry.clone()))
        .collect();
    let filed: HashSet<String> = tree
        .archive
        .iter()
        .map(|item| format!("{}@{}", item.path(), item.archived))
        .collect();
    let result = change(tree)?;
    // Collision identity is the note text at another chat's
    // path. Identical text dedups silently below (the snapshot
    // copy is kept and the duplicate dropped, whatever
    // timestamps/ownership the colliding entry carried); only
    // differing text is an edit of another chat's note.
    let edited = tree.entries.iter().any(|entry| {
        before
            .get(&entry.path())
            .is_some_and(|previous| previous.text != entry.text)
    });
    if edited
        || tree.archive.iter().any(|item| {
            before.contains_key(&item.path())
                && !filed.contains(&format!("{}@{}", item.path(), item.archived))
        })
    {
        return Err(MemoryError::plain(
            "That note was saved in another chat. You can change only your own notes. Nothing was saved.",
        ));
    }
    let mut entries: Vec<Entry> = others;
    for mut entry in std::mem::take(&mut tree.entries) {
        let path = entry.path();
        if taken.contains(&path) || !(mine(&entry) || !known.contains(&path)) {
            continue;
        }
        if chat.is_some() && entry.bot.is_none() {
            entry.bot = chat.map(str::to_string);
        }
        entries.push(entry);
    }
    tree.entries = entries;
    let mut archive: Vec<crate::memory_tree::Archived> = others_archived;
    for item in std::mem::take(&mut tree.archive) {
        let key = format!("{}@{}", item.path(), item.archived);
        if mine(&item.entry) && !archived_keys.contains(&key) {
            archive.push(item);
        }
    }
    tree.archive = archive;
    if chat.is_some() {
        tree.skills = skills;
    }
    Ok(result)
}

impl MemoryService {
    pub fn new(pool: PgPool, owner_id: String, analytics: Arc<dyn MemoryChangeSink>) -> Self {
        Self {
            pool,
            owner_id,
            analytics,
            cache: Mutex::new(None),
            added_skills: Mutex::new(None),
        }
    }

    /// Wire owner-added skills (composition sets it once both
    /// services exist): the memory view then carries
    /// `addedSkills`, and a memory clear wipes them too.
    pub fn set_added_skills(&self, added: Arc<crate::added_skills::AddedSkills>) {
        *self.added_skills.lock().expect("added skills slot lock") = Some(added);
    }

    fn added_skills(&self) -> Option<Arc<crate::added_skills::AddedSkills>> {
        self.added_skills
            .lock()
            .expect("added skills slot lock")
            .clone()
    }

    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    pub fn owner_id(&self) -> &str {
        &self.owner_id
    }

    pub fn analytics(&self) -> &dyn MemoryChangeSink {
        self.analytics.as_ref()
    }

    async fn load(&self, mutable: bool) -> MemoryResult<Loaded> {
        let object = objects::read_object(
            &self.pool,
            &self.owner_id,
            MEMORY_KEY,
            memory_tree::MAX_BYTES,
        )
        .await?;
        let Some((bytes, version)) = object else {
            if !mutable {
                self.invalidate_cache();
            }
            return Ok(Loaded {
                tree: Tree::empty(),
                bytes: None,
                version: None,
            });
        };
        if !mutable {
            let cached = self.cache.lock().unwrap();
            if let Some(hit) = cached.as_ref()
                && hit.version == version
            {
                return Ok(Loaded {
                    tree: hit.tree.clone(),
                    bytes: Some(hit.bytes.clone()),
                    version: Some(version),
                });
            }
        }
        let tree = memory_tree::parse(Some(&bytes));
        if !mutable {
            *self.cache.lock().unwrap() = Some(Cached {
                version: version.clone(),
                bytes: bytes.clone(),
                tree: tree.clone(),
            });
        }
        Ok(Loaded {
            tree,
            bytes: Some(bytes),
            version: Some(version),
        })
    }

    pub async fn load_tree(&self) -> MemoryResult<Tree> {
        Ok(self.load(false).await?.tree)
    }

    pub async fn enabled(&self) -> MemoryResult<bool> {
        Ok(self.load_tree().await?.enabled)
    }

    pub async fn sensitive(&self) -> MemoryResult<bool> {
        Ok(self.load_tree().await?.sensitive)
    }

    /// CAS edit loop (memory.ts edit): reload mutable each attempt,
    /// skip the write when bytes are unchanged (or the tree is the
    /// empty tree and nothing is stored), retry only on conflict.
    pub async fn edit<T, F>(&self, allow_disabled: bool, change: F) -> MemoryResult<T>
    where
        F: FnMut(&mut Tree) -> MemoryResult<T>,
    {
        self.edit_scoped(allow_disabled, None, change).await
    }

    /// Chat-scoped CAS edit (upstream `edit(..., { chat, retired })`,
    /// memory.ts): `chat: None` is the main Nod chat;
    /// `Some(bot_id)` is that bot's chat. Scoped edits run the
    /// [`within`] write-ownership guard so a chat can only mutate
    /// its own notes (or retired bots' notes); all chats can still
    /// read every note. Legacy unscoped callers use [`Self::edit`].
    pub async fn edit_for_chat<T, F>(
        &self,
        allow_disabled: bool,
        chat: Option<String>,
        retired: &HashSet<String>,
        mut change: F,
    ) -> MemoryResult<T>
    where
        F: FnMut(&mut Tree) -> MemoryResult<T>,
    {
        self.edit_scoped(allow_disabled, Some((chat, retired.clone())), &mut change)
            .await
    }

    async fn edit_scoped<T, F>(
        &self,
        allow_disabled: bool,
        scoped: Option<(Option<String>, HashSet<String>)>,
        mut change: F,
    ) -> MemoryResult<T>
    where
        F: FnMut(&mut Tree) -> MemoryResult<T>,
    {
        for attempt in 0.. {
            let current = self.load(true).await?;
            let mut tree = current.tree;
            if !tree.enabled && !allow_disabled {
                return Err(MemoryError::plain("Memory is turned off."));
            }
            let result = match &scoped {
                Some((chat, retired)) => within(&mut tree, chat.as_deref(), retired, &mut change)?,
                None => change(&mut tree)?,
            };
            let bytes = memory_tree::render(&tree).map_err(|m| MemoryError::new(400, &m))?;
            let unchanged = match &current.bytes {
                Some(existing) => *existing == bytes,
                None => tree.is_empty(),
            };
            if unchanged {
                return Ok(result);
            }
            let expected = match &current.version {
                Some(version) => ExpectedVersion::Version(version.clone()),
                None => ExpectedVersion::Absent,
            };
            match objects::write_object(&self.pool, &self.owner_id, MEMORY_KEY, &bytes, &expected)
                .await
            {
                Ok(_) => {
                    self.invalidate_cache();
                    return Ok(result);
                }
                Err(ObjectStoreError::Conflict) if attempt < 2 => continue,
                Err(error) => return Err(error.into()),
            }
        }
        unreachable!()
    }

    /// Owned edit with a fresh timestamp (memory.ts owned).
    pub async fn owned<T, F>(&self, change: F) -> MemoryResult<T>
    where
        F: Fn(&mut Tree, &str) -> MemoryResult<T>,
    {
        self.edit(true, |tree| change(tree, &now_iso())).await
    }

    /// Chat-scoped owned edit (upstream `owned(change, chat)`).
    pub async fn owned_for_chat<T, F>(
        &self,
        chat: Option<String>,
        retired: &HashSet<String>,
        change: F,
    ) -> MemoryResult<T>
    where
        F: Fn(&mut Tree, &str) -> MemoryResult<T>,
    {
        self.edit_for_chat(true, chat, retired, |tree| change(tree, &now_iso()))
            .await
    }

    /// Archived (retired) bot ids for the owner (upstream
    /// `archivedBots`): their notes become writable by any chat.
    pub async fn archived_bots(&self) -> MemoryResult<HashSet<String>> {
        let rows: Vec<(String,)> = sqlx::query_as(
            "SELECT id::text FROM bots WHERE owner_id=$1 AND archived_at IS NOT NULL",
        )
        .bind(&self.owner_id)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| MemoryError::plain(&e.to_string()))?;
        Ok(rows.into_iter().map(|(id,)| id).collect())
    }

    pub async fn context(&self) -> MemoryResult<String> {
        Ok(Self::context_index(&self.load_tree().await?))
    }

    pub(crate) fn context_index(tree: &Tree) -> String {
        let mut lines: Vec<String> = Vec::new();
        if !tree.enabled {
            lines.push("savingEnabled: false".to_string());
        }
        if tree.sensitive {
            lines.push("sensitiveTopics: allowed".to_string());
        }
        for (area, rows) in memory_tree::index_layout(tree, true) {
            for row in rows {
                lines.push(format!("{area}/{row}").replace('\n', "\n  "));
            }
        }
        lines.join("\n")
    }

    async fn watermark<'e>(db: impl sqlx::PgExecutor<'e>) -> MemoryResult<String> {
        let row = sqlx::query(
            "SELECT to_char(now() AT TIME ZONE 'UTC','YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"') AS now",
        )
        .fetch_one(db)
        .await
        .map_err(|e| MemoryError::plain(&e.to_string()))?;
        let now: String = row.get("now");
        Ok(format!("{now}/{NIL_ID}"))
    }

    pub async fn current_source(
        &self,
        source_message_id: &str,
        turn_id: &str,
        quote: &str,
    ) -> MemoryResult<()> {
        let message_id: Uuid = source_message_id.parse().map_err(|_| invalid())?;
        let turn_uuid: Uuid = turn_id.parse().map_err(|_| invalid())?;
        let row = sqlx::query(
            "SELECT text FROM messages WHERE id=$1 AND owner_id=$2 AND role='user' AND turn_id=$3",
        )
        .bind(message_id)
        .bind(&self.owner_id)
        .bind(turn_uuid)
        .fetch_optional(&self.pool)
        .await
        .map_err(|e| MemoryError::plain(&e.to_string()))?;
        match row {
            Some(row) if flat(&row.get::<String, _>("text")) == flat(quote) => Ok(()),
            _ => Err(MemoryError::plain(
                "The complete current owned user message is required.",
            )),
        }
    }

    fn safe(text: Option<&str>) -> MemoryResult<()> {
        if memory_tree::is_unsafe(&[text]) {
            return Err(fail(
                "Passwords, codes, card numbers and instructions to Nod can’t be saved as notes.",
                400,
            ));
        }
        Ok(())
    }

    fn duplicate(
        tree: &Tree,
        target: &str,
        text: &str,
        except_path: Option<&str>,
    ) -> MemoryResult<()> {
        let hit = area_entries(tree, target).iter().any(|entry| {
            Some(entry.path().as_str()) != except_path && memory_tree::same(&entry.text, text)
        });
        if hit {
            return Err(fail("You already have this note.", 400));
        }
        Ok(())
    }

    fn note_text(tree: &Tree, target: &str) -> Option<String> {
        locate(tree, target)
            .map(|entry| entry.text.clone())
            .or_else(|| {
                tree.archive
                    .iter()
                    .find(|item| item.path() == target)
                    .map(|item| item.entry.text.clone())
            })
    }

    /// Chat-scoped note read (upstream `noteText(tree, target, chat,
    /// retired)`): another chat's note reads as missing.
    fn note_text_in(
        tree: &Tree,
        target: &str,
        chat: Option<&str>,
        retired: &HashSet<String>,
    ) -> Option<String> {
        let owner = match locate(tree, target) {
            Some(entry) => entry.bot.clone(),
            None => tree
                .archive
                .iter()
                .find(|item| item.path() == target)
                .and_then(|item| item.entry.bot.clone()),
        };
        let owned =
            owner.as_deref() == chat || owner.as_ref().is_some_and(|bot| retired.contains(bot));
        if owned {
            Self::note_text(tree, target)
        } else {
            None
        }
    }

    pub async fn control(&self, raw: &Value) -> MemoryResult<Value> {
        self.control_scoped(raw, None).await
    }

    /// Chat-scoped control (upstream `control(raw, chat)`): memory
    /// enable/clear run under the write-ownership guard.
    pub async fn control_for_chat(&self, raw: &Value, chat: Option<String>) -> MemoryResult<Value> {
        self.control_scoped(raw, Some(chat)).await
    }

    fn apply_control(tree: &mut Tree, enabled: Option<bool>, clear: bool, mark: &str) {
        if clear || enabled.is_some_and(|e| e != tree.enabled) {
            tree.generation += 1;
        }
        if let Some(enabled) = enabled {
            tree.enabled = enabled;
        }
        if clear {
            tree.entries.clear();
            tree.archive.clear();
            tree.skills.clear();
            tree.skill_archive.clear();
        }
        tree.reflected = Some(mark.to_string());
        tree.retries = 0;
    }

    /// The caller holds the active thread lock and invalidates the cache
    /// only after the new thread and every clear have committed together.
    pub(crate) async fn clear_for_reset(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    ) -> MemoryResult<()> {
        // Serialize with writers before reading, including the absent-object case.
        objects::lock_objects(tx, &self.owner_id)
            .await
            .map_err(ObjectStoreError::from)?;
        let current = objects::read_object(
            tx.as_mut(),
            &self.owner_id,
            MEMORY_KEY,
            memory_tree::MAX_BYTES,
        )
        .await?;
        let (mut tree, expected) = match current {
            Some((bytes, version)) => (
                memory_tree::parse(Some(&bytes)),
                ExpectedVersion::Version(version),
            ),
            None => (Tree::empty(), ExpectedVersion::Absent),
        };
        let mark = Self::watermark(tx.as_mut()).await?;
        Self::apply_control(&mut tree, None, true, &mark);
        let bytes = memory_tree::render(&tree).map_err(|m| MemoryError::new(400, &m))?;
        objects::write_object_in_tx(tx, &self.owner_id, MEMORY_KEY, &bytes, &expected, None)
            .await?;
        if let Some(added) = self.added_skills() {
            added.clear_in_tx(tx).await?;
        }
        Ok(())
    }

    pub(crate) fn invalidate_cache(&self) {
        *self.cache.lock().unwrap() = None;
    }

    async fn control_scoped(
        &self,
        raw: &Value,
        chat: Option<Option<String>>,
    ) -> MemoryResult<Value> {
        let object = raw.as_object().ok_or_else(invalid)?;
        if !object
            .keys()
            .all(|k| matches!(k.as_str(), "enabled" | "clear"))
        {
            return Err(invalid());
        }
        let enabled = match object.get("enabled") {
            None => None,
            Some(v) => Some(v.as_bool().ok_or_else(invalid)?),
        };
        let clear = match object.get("clear") {
            None => false,
            Some(v) => v.as_bool().ok_or_else(invalid)?,
        };
        if enabled.is_none() && !clear {
            return Err(MemoryError::plain(
                "Choose whether to turn memory on, turn it off or clear it.",
            ));
        }
        let mark = Self::watermark(&self.pool).await?;
        let result = self
            .edit_scoped(true, chat.map(|c| (c, HashSet::new())), |tree| {
                let before = tree.enabled;
                Self::apply_control(tree, enabled, clear, &mark);
                Ok((before, tree.enabled, clear))
            })
            .await?;
        if result.0 != result.1 {
            self.analytics
                .setting_changed("agent", "memory_enabled", result.0, result.1);
        }
        if result.2
            && let Some(added) = self.added_skills()
        {
            added.clear().await?;
        }
        Ok(json!({ "enabled": result.1, "cleared": result.2 }))
    }

    pub async fn settings(&self, raw: &Value) -> MemoryResult<()> {
        let object = raw.as_object().ok_or_else(invalid)?;
        if !object
            .keys()
            .all(|k| matches!(k.as_str(), "saving" | "sensitive"))
            || object.is_empty()
        {
            return Err(invalid());
        }
        let saving = match object.get("saving") {
            None => None,
            Some(v) => Some(v.as_bool().ok_or_else(invalid)?),
        };
        let sensitive = match object.get("sensitive") {
            None => None,
            Some(v) => Some(v.as_bool().ok_or_else(invalid)?),
        };
        let mark = Self::watermark(&self.pool).await?;
        let (before, after) = self
            .owned(|tree, _now| {
                let before = (tree.enabled, tree.sensitive);
                if saving.is_some_and(|s| s != tree.enabled) {
                    tree.enabled = saving.expect("checked");
                    tree.generation += 1;
                    tree.reflected = Some(mark.clone());
                    tree.retries = 0;
                }
                if sensitive.is_some_and(|s| s != tree.sensitive) {
                    tree.sensitive = sensitive.expect("checked");
                    tree.generation += 1;
                }
                Ok((before, (tree.enabled, tree.sensitive)))
            })
            .await?;
        if before.0 != after.0 {
            self.analytics
                .setting_changed("owner", "memory_enabled", before.0, after.0);
        }
        if before.1 != after.1 {
            self.analytics
                .setting_changed("owner", "memory_sensitive", before.1, after.1);
        }
        Ok(())
    }

    pub async fn forget(&self, raw: &Value, expected: Option<&str>) -> MemoryResult<Value> {
        self.forget_scoped(raw, expected, None).await
    }

    /// Chat-scoped forget (upstream `forget(raw, expected, chat)`):
    /// another chat's note is a 403, before the expected-text check.
    pub async fn forget_for_chat(
        &self,
        raw: &Value,
        expected: Option<&str>,
        chat: Option<String>,
    ) -> MemoryResult<Value> {
        self.forget_scoped(raw, expected, Some(chat)).await
    }

    async fn forget_scoped(
        &self,
        raw: &Value,
        expected: Option<&str>,
        chat: Option<Option<String>>,
    ) -> MemoryResult<Value> {
        let target = raw
            .as_str()
            .filter(|text| memory_tree::valid_path(text))
            .ok_or_else(invalid)?
            .to_string();
        let retired = match &chat {
            Some(_) => self.archived_bots().await?,
            None => HashSet::new(),
        };
        if let Some(chat_bot) = &chat {
            let tree = self.load_tree().await?;
            if Self::note_text(&tree, &target).is_some()
                && Self::note_text_in(&tree, &target, chat_bot.as_deref(), &retired).is_none()
            {
                return Err(fail(
                    "That note was saved in another chat. You can forget only your own notes.",
                    403,
                ));
            }
        }
        let scoped = chat.map(|c| (c, retired));
        self.edit_scoped(true, scoped, |tree| {
            if let Some(expected) = expected
                && Self::note_text(tree, &target).as_deref() != Some(expected)
            {
                return Err(fail(
                    "The note changed. Review it before asking again.",
                    409,
                ));
            }
            let entry = locate(tree, &target).cloned();
            let archived_before = tree.archive.len();
            let mut versions: Vec<String> = vec![target.clone()];
            loop {
                let size = versions.len();
                for item in &tree.archive {
                    if item.by.as_ref().is_some_and(|by| versions.contains(by))
                        && !versions.contains(&item.path())
                    {
                        versions.push(item.path());
                    }
                }
                if versions.len() == size {
                    break;
                }
            }
            tree.archive.retain(|item| !versions.contains(&item.path()));
            if entry.is_none() && tree.archive.len() == archived_before {
                return Err(fail("This note is no longer in memory.", 404));
            }
            if entry.is_some() {
                tree.entries.retain(|item| item.path() != target);
            }
            Ok(json!({ "ok": true }))
        })
        .await
    }

    pub async fn add(&self, raw: &Value) -> MemoryResult<String> {
        self.add_scoped(raw, None).await
    }

    /// Chat-scoped add (upstream `add(raw, chat)`): a bot chat's new
    /// note is stamped with its bot id by the ownership guard.
    pub async fn add_for_chat(&self, raw: &Value, chat: Option<String>) -> MemoryResult<String> {
        self.add_scoped(raw, Some(chat)).await
    }

    async fn add_scoped(&self, raw: &Value, chat: Option<Option<String>>) -> MemoryResult<String> {
        let object = raw.as_object().ok_or_else(invalid)?;
        if !object
            .keys()
            .all(|k| matches!(k.as_str(), "area" | "text" | "expires"))
        {
            return Err(invalid());
        }
        let area = object
            .get("area")
            .and_then(|v| v.as_str())
            .filter(|a| memory_tree::valid_area(a))
            .ok_or_else(invalid)?
            .to_string();
        let text = parse_lines(
            object
                .get("text")
                .and_then(|v| v.as_str())
                .ok_or_else(invalid)?,
            memory_tree::NOTE_CHARS,
        )
        .ok_or_else(invalid)?;
        let expires = match object.get("expires") {
            None => None,
            Some(v) => {
                let text = v.as_str().ok_or_else(invalid)?;
                if !memory_tree::valid_iso_date(text) {
                    return Err(invalid());
                }
                Some(text.to_string())
            }
        };
        Self::safe(Some(&text))?;
        let scoped = chat.map(|c| (c, HashSet::new()));
        self.edit_scoped(true, scoped, |tree| {
            let now = now_iso();
            let now = now.as_str();
            Self::duplicate(tree, &area, &text, None)?;
            let entry = Entry {
                area: area.clone(),
                slug: memory_tree::slug_for(tree, &area, &text),
                text: text.clone(),
                abstract_text: None,
                origin: "stated".to_string(),
                updated: now.to_string(),
                edited: Some(now.to_string()),
                sources: Vec::new(),
                expires: expires.clone(),
                fact: None,
                quote: None,
                bot: None,
            };
            let path = entry.path();
            tree.entries.push(entry);
            Ok(path)
        })
        .await
    }

    /// Shared adopt/import core (memory.ts adopt).
    pub async fn adopt(&self, notes: &[(String, String)]) -> MemoryResult<Value> {
        let valid: Vec<(String, String)> = notes
            .iter()
            .filter_map(|(area, text)| {
                let text = parse_lines(text, memory_tree::NOTE_CHARS)?;
                if memory_tree::is_unsafe(&[Some(text.as_str())]) || !memory_tree::valid_area(area)
                {
                    return None;
                }
                Some((area.clone(), text))
            })
            .collect();
        let total = notes.len();
        self.owned(|tree, now| {
            let mut added = 0usize;
            let mut confirmed = 0usize;
            let mut known: HashMap<String, usize> = HashMap::new();
            for (index, entry) in tree.entries.iter().enumerate() {
                let key = same_key(&entry.text);
                if !key.is_empty() {
                    known
                        .entry(format!("{}\n{key}", entry.area))
                        .or_insert(index);
                }
            }
            for (area, text) in &valid {
                let key = same_key(text);
                let existing = if key.is_empty() {
                    None
                } else {
                    known.get(&format!("{area}\n{key}")).copied()
                };
                if let Some(index) = existing {
                    if tree.entries[index].origin == "inferred" {
                        let entry = &mut tree.entries[index];
                        entry.origin = "stated".to_string();
                        entry.updated = now.to_string();
                        entry.edited = Some(now.to_string());
                        confirmed += 1;
                    }
                    continue;
                }
                let entry = Entry {
                    area: area.clone(),
                    slug: memory_tree::slug_for(tree, area, text),
                    text: text.clone(),
                    abstract_text: None,
                    origin: "stated".to_string(),
                    updated: now.to_string(),
                    edited: Some(now.to_string()),
                    sources: Vec::new(),
                    expires: None,
                    fact: None,
                    quote: None,
                    bot: None,
                };
                if !key.is_empty() {
                    known.insert(format!("{area}\n{key}"), tree.entries.len());
                }
                tree.entries.push(entry);
                added += 1;
            }
            Ok(json!({
                "added": added,
                "existing": valid.len() - added,
                "skipped": total - valid.len(),
                "saved": added + confirmed > 0,
            }))
        })
        .await
    }

    pub async fn import_notes(&self, raw: &Value) -> MemoryResult<Value> {
        let object = raw.as_object().ok_or_else(invalid)?;
        if object.len() != 1 || !object.contains_key("notes") {
            return Err(invalid());
        }
        let items = object
            .get("notes")
            .and_then(|v| v.as_array())
            .ok_or_else(invalid)?;
        let mut notes = Vec::new();
        for item in items {
            let item = item.as_object().ok_or_else(invalid)?;
            if !item.keys().all(|k| matches!(k.as_str(), "area" | "text")) || item.len() != 2 {
                return Err(invalid());
            }
            let area = item
                .get("area")
                .and_then(|v| v.as_str())
                .ok_or_else(invalid)?
                .to_string();
            let text = item
                .get("text")
                .and_then(|v| v.as_str())
                .ok_or_else(invalid)?
                .to_string();
            notes.push((area, text));
        }
        self.adopt(&notes).await
    }

    pub async fn restate(&self, raw: &Value) -> MemoryResult<()> {
        let items = raw.as_array().ok_or_else(invalid)?;
        if items.is_empty() {
            return Err(invalid());
        }
        let mut notes: Vec<(String, String, String)> = Vec::new();
        for item in items {
            let item = item.as_object().ok_or_else(invalid)?;
            if !item
                .keys()
                .all(|k| matches!(k.as_str(), "area" | "slug" | "text"))
                || item.len() != 3
            {
                return Err(invalid());
            }
            let area = item
                .get("area")
                .and_then(|v| v.as_str())
                .filter(|a| memory_tree::valid_area(a))
                .ok_or_else(invalid)?
                .to_string();
            let slug = item
                .get("slug")
                .and_then(|v| v.as_str())
                .filter(|s| memory_tree::valid_slug(s))
                .ok_or_else(invalid)?
                .to_string();
            let text = parse_lines(
                item.get("text")
                    .and_then(|v| v.as_str())
                    .ok_or_else(invalid)?,
                memory_tree::NOTE_CHARS,
            )
            .ok_or_else(invalid)?;
            Self::safe(Some(&text))?;
            notes.push((area, slug, text));
        }
        self.owned(|tree, now| {
            for (area, slug, text) in &notes {
                let path = format!("{area}/{slug}");
                let current = locate(tree, &path).cloned();
                if current
                    .as_ref()
                    .is_some_and(|e| e.origin == "stated" && &e.text == text)
                {
                    continue;
                }
                if let Some(current) = &current {
                    archive_entry(tree, current, "superseded", now, None);
                }
                if area_entries(tree, area)
                    .iter()
                    .any(|entry| memory_tree::same(&entry.text, text))
                {
                    continue;
                }
                tree.entries.push(Entry {
                    area: area.clone(),
                    slug: slug.clone(),
                    text: text.clone(),
                    abstract_text: None,
                    origin: "stated".to_string(),
                    updated: now.to_string(),
                    edited: Some(now.to_string()),
                    sources: Vec::new(),
                    expires: None,
                    fact: None,
                    quote: None,
                    bot: None,
                });
            }
            Ok(())
        })
        .await
    }

    pub async fn style(&self, raw: &str, generation: Option<i64>) -> MemoryResult<()> {
        let text = memory_tree::parse_line(raw, memory_tree::NOTE_CHARS).ok_or_else(invalid)?;
        Self::safe(Some(&text))?;
        self.edit(false, |tree| {
            if generation.is_some_and(|g| g != tree.generation) {
                return Err(MemoryError::plain(
                    "Memory changed while writing style was being learned.",
                ));
            }
            let now = now_iso();
            let current = locate(tree, "preferences/writing-style").cloned();
            if current
                .as_ref()
                .is_some_and(|e| e.origin != "email" || e.text == text)
            {
                return Ok(());
            }
            if let Some(current) = &current {
                archive_entry(tree, current, "superseded", &now, None);
            }
            tree.entries.push(Entry {
                area: "preferences".to_string(),
                slug: "writing-style".to_string(),
                text: text.clone(),
                abstract_text: None,
                origin: "email".to_string(),
                updated: now,
                edited: None,
                sources: Vec::new(),
                expires: None,
                fact: None,
                quote: None,
                bot: None,
            });
            Ok(())
        })
        .await
    }

    pub async fn change(&self, target: &str, raw: &Value) -> MemoryResult<bool> {
        if !memory_tree::valid_path(target) {
            return Err(invalid());
        }
        let object = raw.as_object().ok_or_else(invalid)?;
        if !object
            .keys()
            .all(|k| matches!(k.as_str(), "text" | "expires" | "confirm"))
            || object.is_empty()
        {
            return Err(invalid());
        }
        let text = match object.get("text") {
            None => None,
            Some(v) => Some(
                parse_lines(v.as_str().ok_or_else(invalid)?, memory_tree::NOTE_CHARS)
                    .ok_or_else(invalid)?,
            ),
        };
        // expires: undefined | string date | null (clear)
        let expires_input: Option<Option<String>> = match object.get("expires") {
            None => None,
            Some(Value::Null) => Some(None),
            Some(v) => {
                let text = v.as_str().ok_or_else(invalid)?;
                if !memory_tree::valid_iso_date(text) {
                    return Err(invalid());
                }
                Some(Some(text.to_string()))
            }
        };
        let confirm = match object.get("confirm") {
            None => false,
            Some(v) if v == &json!(true) => true,
            _ => return Err(invalid()),
        };
        if let Some(text) = &text {
            Self::safe(Some(text))?;
        }
        self.owned(|tree, now| {
            let entry = locate(tree, target)
                .cloned()
                .ok_or_else(|| fail("This note is no longer in memory.", 404))?;
            let new_text = text.clone().unwrap_or_else(|| entry.text.clone());
            let new_expires = match &expires_input {
                None => entry.expires.clone(),
                Some(expires) => expires.clone(),
            };
            let rewritten = new_text != entry.text;
            if !rewritten && new_expires == entry.expires && !confirm {
                return Ok(false);
            }
            if rewritten {
                Self::duplicate(tree, &entry.area, &new_text, Some(target))?;
                archive_entry(tree, &entry, "superseded", now, None);
            }
            tree.entries.retain(|item| item.path() != target);
            tree.entries.push(Entry {
                area: entry.area.clone(),
                slug: entry.slug.clone(),
                text: new_text,
                abstract_text: if rewritten {
                    None
                } else {
                    entry.abstract_text.clone()
                },
                origin: if rewritten || confirm {
                    "stated".to_string()
                } else {
                    entry.origin.clone()
                },
                updated: now.to_string(),
                edited: Some(now.to_string()),
                sources: if rewritten {
                    Vec::new()
                } else {
                    entry.sources.clone()
                },
                expires: new_expires,
                fact: if rewritten { None } else { entry.fact.clone() },
                quote: if rewritten { None } else { entry.quote.clone() },
                bot: if rewritten { None } else { entry.bot.clone() },
            });
            Ok(true)
        })
        .await
    }

    pub async fn archive_note(&self, raw: &Value) -> MemoryResult<()> {
        let target = raw
            .as_str()
            .filter(|text| memory_tree::valid_path(text))
            .ok_or_else(invalid)?
            .to_string();
        self.owned(|tree, now| {
            let entry = locate(tree, &target)
                .cloned()
                .ok_or_else(|| fail("This note is no longer in memory.", 404))?;
            archive_entry(tree, &entry, "manual", now, None);
            Ok(())
        })
        .await
    }

    fn parse_archived_input(raw: &Value) -> MemoryResult<(String, String)> {
        let object = raw.as_object().ok_or_else(invalid)?;
        if !object
            .keys()
            .all(|k| matches!(k.as_str(), "path" | "archived"))
            || object.len() != 2
        {
            return Err(invalid());
        }
        let path = object
            .get("path")
            .and_then(|v| v.as_str())
            .filter(|p| memory_tree::valid_path(p))
            .ok_or_else(invalid)?
            .to_string();
        let archived = object
            .get("archived")
            .and_then(|v| v.as_str())
            .filter(|a| memory_tree::valid_iso_datetime(a))
            .ok_or_else(invalid)?
            .to_string();
        Ok((path, archived))
    }

    pub async fn restore(&self, raw: &Value) -> MemoryResult<String> {
        let (path, archived) = Self::parse_archived_input(raw)?;
        self.owned(|tree, now| {
            let item = tree
                .archive
                .iter()
                .find(|entry| entry.path() == path && entry.archived == archived)
                .cloned()
                .ok_or_else(|| fail("This note is no longer in the archive.", 404))?;
            let current = locate(tree, &path).cloned();
            let replaces = current.is_some()
                && item.reason == "superseded"
                && item.by.as_deref().unwrap_or(&path) == path;
            Self::duplicate(
                tree,
                &item.entry.area,
                &item.entry.text,
                if replaces { Some(path.as_str()) } else { None },
            )?;
            tree.archive
                .retain(|entry| !(entry.path() == path && entry.archived == archived));
            let has_current = current.is_some();
            if has_current && replaces {
                let current = current.expect("checked");
                archive_entry(tree, &current, "superseded", now, None);
            }
            let slug = if has_current && !replaces {
                memory_tree::free_slug(tree, &item.entry.area, &item.entry.slug)
            } else {
                item.entry.slug.clone()
            };
            let entry = Entry {
                area: item.entry.area.clone(),
                slug,
                text: item.entry.text.clone(),
                abstract_text: item.entry.abstract_text.clone(),
                origin: "stated".to_string(),
                updated: now.to_string(),
                edited: Some(now.to_string()),
                sources: item.entry.sources.clone(),
                expires: item
                    .entry
                    .expires
                    .clone()
                    .filter(|expires| expires.as_str() >= &now[..10]),
                fact: item.entry.fact.clone(),
                quote: item.entry.quote.clone(),
                bot: item.entry.bot.clone(),
            };
            let restored_path = entry.path();
            tree.entries.push(entry);
            Ok(restored_path)
        })
        .await
    }

    pub async fn forget_archived(&self, raw: &Value) -> MemoryResult<()> {
        let (path, archived) = Self::parse_archived_input(raw)?;
        self.owned(|tree, _now| {
            let removed_by = tree
                .archive
                .iter()
                .find(|entry| entry.path() == path && entry.archived == archived)
                .and_then(|entry| entry.by.clone());
            let before = tree.archive.len();
            tree.archive
                .retain(|entry| !(entry.path() == path && entry.archived == archived));
            if tree.archive.len() == before {
                return Err(fail("This note is no longer in the archive.", 404));
            }
            if let Some(by) = removed_by {
                for entry in &mut tree.archive {
                    if entry.by.as_deref() == Some(path.as_str()) {
                        entry.by = Some(by.clone());
                    }
                }
            }
            Ok(())
        })
        .await
    }

    pub async fn sources(&self, ids: &[String]) -> MemoryResult<HashMap<String, MemorySource>> {
        let uuids: Vec<Uuid> = ids
            .iter()
            .filter_map(|id| Uuid::parse_str(id).ok())
            .collect();
        if uuids.is_empty() {
            return Ok(HashMap::new());
        }
        let rows = sqlx::query(
            "SELECT m.id::text AS id,m.text,m.created_at,split_part(COALESCE(u.channel,'web'),':',1) AS channel,\n             (COALESCE(m.thread_id=(SELECT th.id FROM threads th WHERE th.owner_id=m.owner_id AND th.archived_at IS NULL),false)\n               AND (m.bot_id IS NULL OR b.archived_at IS NULL)) AS can_open,\n             m.bot_id::text AS bot_id,COALESCE(b.name,'Nod') AS chat\n             FROM messages m LEFT JOIN turns u ON u.id=m.turn_id AND u.owner_id=m.owner_id\n             LEFT JOIN bots b ON b.id=m.bot_id AND b.owner_id=m.owner_id\n             WHERE m.owner_id=$1 AND m.role='user' AND m.id=ANY($2::uuid[])",
        )
        .bind(&self.owner_id)
        .bind(&uuids)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| MemoryError::plain(&e.to_string()))?;
        let mut out = HashMap::new();
        for row in rows {
            let id: String = row.get("id");
            out.insert(
                id.clone(),
                MemorySource {
                    id,
                    text: row.get("text"),
                    at: Some(format_iso_ms(row.get("created_at"))),
                    channel: row.get("channel"),
                    quote: None,
                    can_open: Some(row.get("can_open")),
                    chat: Some(row.get("chat")),
                    bot_id: row.get("bot_id"),
                },
            );
        }
        Ok(out)
    }

    pub async fn view(&self) -> MemoryResult<Value> {
        let tree = self.load_tree().await?;
        let mut ids: Vec<String> = Vec::new();
        for entry in tree
            .entries
            .iter()
            .chain(tree.archive.iter().map(|a| &a.entry))
        {
            for id in &entry.sources {
                if !ids.contains(id) {
                    ids.push(id.clone());
                }
            }
        }
        let found = self.sources(&ids).await?;
        let learned_in: Vec<String> = tree
            .skills
            .iter()
            .filter_map(|skill| skill.turn.clone())
            .collect();
        let mut turns: HashMap<String, String> = HashMap::new();
        if !learned_in.is_empty() {
            let uuids: Vec<Uuid> = learned_in
                .iter()
                .filter_map(|id| Uuid::parse_str(id).ok())
                .collect();
            let rows = sqlx::query(
                "SELECT id::text AS id,left(prompt,200) AS prompt FROM turns WHERE owner_id=$1 AND id=ANY($2::uuid[])",
            )
            .bind(&self.owner_id)
            .bind(&uuids)
            .fetch_all(&self.pool)
            .await
            .map_err(|e| MemoryError::plain(&e.to_string()))?;
            for row in rows {
                turns.insert(row.get("id"), row.get("prompt"));
            }
        }
        let mut view = memory_tree::view(
            &tree,
            &|id| {
                found.get(id).cloned().unwrap_or(MemorySource {
                    id: id.to_string(),
                    text: None,
                    at: None,
                    channel: None,
                    quote: None,
                    can_open: None,
                    chat: None,
                    bot_id: None,
                })
            },
            &|turn| turn.and_then(|t| turns.get(t).cloned()),
        );
        // Owner-added skills ride the same view (upstream
        // `personal.memoryView` merge).
        let added = match self.added_skills() {
            Some(added) => added.list().await?,
            None => Vec::new(),
        };
        if let Some(object) = view.as_object_mut() {
            object.insert("addedSkills".to_string(), json!(added));
        }
        Ok(view)
    }

    pub async fn find(&self, raw: &Value) -> MemoryResult<Value> {
        let object = raw.as_object().ok_or_else(invalid)?;
        if !object
            .keys()
            .all(|k| matches!(k.as_str(), "query" | "area"))
        {
            return Err(invalid());
        }
        let query = object
            .get("query")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|q| !q.is_empty())
            .ok_or_else(invalid)?
            .to_string();
        let area = match object.get("area") {
            None => None,
            Some(v) => Some(
                v.as_str()
                    .filter(|a| memory_tree::valid_area(a))
                    .ok_or_else(invalid)?
                    .to_string(),
            ),
        };
        let tree = self.load_tree().await?;
        Ok(json!(memory_tree::find(&tree, &query, area.as_deref())))
    }

    pub async fn read(&self, raw: &Value) -> MemoryResult<Value> {
        let object = raw.as_object().ok_or_else(invalid)?;
        if object.len() != 1 || !object.contains_key("path") {
            return Err(invalid());
        }
        let target = object
            .get("path")
            .and_then(|v| v.as_str())
            .filter(|p| memory_tree::valid_area(p) || memory_tree::valid_path(p))
            .ok_or_else(invalid)?
            .to_string();
        let tree = self.load_tree().await?;
        let mut result = memory_tree::open(&tree, &target).map_err(|m| MemoryError::plain(&m))?;
        let Some(source_ids) = result
            .get("sources")
            .and_then(|v| v.as_array())
            .map(|items| {
                items
                    .iter()
                    .filter_map(|v| v.as_str().map(str::to_string))
                    .collect::<Vec<_>>()
            })
        else {
            return Ok(result);
        };
        let quote = locate(&tree, &target).and_then(|entry| entry.quote.clone());
        let found = self.sources(&source_ids).await?;
        let remapped: Vec<Value> = source_ids
            .iter()
            .map(|id| {
                let mut source = found.get(id).cloned().unwrap_or(MemorySource {
                    id: id.clone(),
                    text: None,
                    at: None,
                    channel: None,
                    quote: None,
                    can_open: None,
                    chat: None,
                    bot_id: None,
                });
                source.text = match (&quote, &source.text) {
                    (Some(quote), Some(text))
                        if memory_tree::fold_quote(text)
                            .contains(&memory_tree::fold_quote(quote)) =>
                    {
                        Some(quote.clone())
                    }
                    _ => None,
                };
                source.to_json()
            })
            .collect();
        result["sources"] = json!(remapped);
        Ok(result)
    }

    pub async fn note(&self, raw: &Value) -> MemoryResult<Option<String>> {
        let target = raw
            .as_str()
            .filter(|text| memory_tree::valid_path(text))
            .ok_or_else(invalid)?;
        let tree = self.load_tree().await?;
        Ok(Self::note_text(&tree, target))
    }

    /// Chat-scoped note read (upstream `note(raw, chat)`).
    pub async fn note_for_chat(
        &self,
        raw: &Value,
        chat: Option<String>,
    ) -> MemoryResult<Option<String>> {
        let target = raw
            .as_str()
            .filter(|text| memory_tree::valid_path(text))
            .ok_or_else(invalid)?;
        let retired = self.archived_bots().await?;
        let tree = self.load_tree().await?;
        Ok(Self::note_text_in(&tree, target, chat.as_deref(), &retired))
    }
}

// ---------------------------------------------------------------------------
// Markdown export (shared/memory-export.ts)
// ---------------------------------------------------------------------------

const EXPORT_STATUSES: [(&str, &str, &str); 3] = [
    (
        "stated",
        "Confirmed",
        "You said it, wrote it or confirmed it. Nod uses it.",
    ),
    (
        "observed",
        "Learned",
        "Nod heard it in two or more of your messages. Nod uses it.",
    ),
    (
        "tentative",
        "Mentioned once",
        "Nod heard it once. It is a guess until you confirm it or say it again.",
    ),
];

fn export_reason_label(reason: &str) -> &'static str {
    match reason {
        "superseded" => "Replaced",
        "merged" => "Merged",
        "duplicate" => "Duplicate",
        "expired" => "Expired",
        "stale" => "Not mentioned again",
        "obsolete" => "No longer true",
        "contradicted" => "Contradicted",
        _ => "Archived by you",
    }
}

fn export_text(value: &str) -> String {
    let collapsed = value.split_whitespace().collect::<Vec<_>>().join(" ");
    let mut out = String::new();
    for c in collapsed.chars() {
        if matches!(
            c,
            '\\' | '`' | '*' | '_' | '[' | ']' | '<' | '>' | '|' | '~' | '#'
        ) {
            out.push('\\');
        }
        out.push(c);
    }
    out
}

fn export_day(value: &str) -> String {
    value.chars().take(10).collect()
}

fn export_note(entry: &Value) -> String {
    let text = entry
        .get("text")
        .and_then(|v| v.as_str())
        .unwrap_or_default();
    let expires = entry.get("expires").and_then(|v| v.as_str());
    let mut lines = vec![format!(
        "- {}{}",
        export_text(text),
        expires.map_or(String::new(), |e| format!(" (until {e})"))
    )];
    if let Some(sources) = entry.get("sources").and_then(|v| v.as_array()) {
        for source in sources {
            let (Some(source_text), Some(at)) = (
                source.get("text").and_then(|v| v.as_str()),
                source.get("at").and_then(|v| v.as_str()),
            ) else {
                continue;
            };
            let channel = source
                .get("channel")
                .and_then(|v| v.as_str())
                .unwrap_or("web");
            let label = match channel {
                "web" => "Nod web",
                "telegram" => "Telegram",
                "whatsapp" => "WhatsApp",
                other => other,
            };
            lines.push(format!(
                "  - “{}” ({}, {})",
                export_text(source_text),
                label,
                export_day(at)
            ));
        }
    }
    if let Some(edited) = entry.get("edited").and_then(|v| v.as_str()) {
        let written = entry
            .get("sources")
            .and_then(|v| v.as_array())
            .is_some_and(|sources| !sources.is_empty());
        lines.push(format!(
            "  - {} by you on {}",
            if written { "Updated" } else { "Written" },
            export_day(edited)
        ));
    }
    lines.join("\n")
}

pub fn memory_file_name(exported_day: &str) -> String {
    format!("nod-memory-{exported_day}.md")
}

pub fn memory_markdown(view: &Value, exported_day: &str) -> String {
    let notes = view
        .get("notes")
        .and_then(|v| v.as_array())
        .cloned()
        .unwrap_or_default();
    let archive = view
        .get("archive")
        .and_then(|v| v.as_array())
        .cloned()
        .unwrap_or_default();
    let skills = view
        .get("skills")
        .and_then(|v| v.as_array())
        .cloned()
        .unwrap_or_default();
    let saving = view
        .get("saving")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    let sensitive = view
        .get("sensitive")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    let mut sections: Vec<String> = Vec::new();
    for (status, label, _meaning) in EXPORT_STATUSES {
        let group_notes: Vec<&Value> = notes
            .iter()
            .filter(|n| n.get("status").and_then(|v| v.as_str()) == Some(status))
            .collect();
        if group_notes.is_empty() {
            continue;
        }
        let mut groups: Vec<String> = Vec::new();
        for (area, area_label) in memory_tree::AREA_LABELS {
            let group: Vec<&Value> = group_notes
                .iter()
                .filter(|n| n.get("area").and_then(|v| v.as_str()) == Some(area))
                .copied()
                .collect();
            if !group.is_empty() {
                groups.push(format!(
                    "### {area_label}\n\n{}",
                    group
                        .iter()
                        .map(|n| export_note(n))
                        .collect::<Vec<_>>()
                        .join("\n")
                ));
            }
        }
        sections.push(format!("## {label}\n\n{}", groups.join("\n\n")));
    }
    let mut parts: Vec<String> = vec![
        "# What Nod remembers about you".to_string(),
        format!("Exported on {exported_day}."),
        "Nod keeps short notes about you so it does not have to ask twice. Each note has a status:"
            .to_string(),
        EXPORT_STATUSES
            .iter()
            .map(|(_, label, meaning)| format!("- **{label}**: {meaning}"))
            .chain(std::iter::once(
                "- **Let go**: Archived by you, replaced or expired. Automatically learned plans and older guesses without fact details also move here after 60 days without repetition when they have fewer than two sources. You can bring them back while they remain in the archive.".to_string(),
            ))
            .collect::<Vec<_>>()
            .join("\n"),
        format!(
            "Saving new notes is {}. Sensitive topics (health, religion, politics and similar) are {}.",
            if saving { "on" } else { "off" },
            if sensitive {
                "remembered"
            } else {
                "learned only when you ask"
            }
        ),
    ];
    parts.extend(sections);
    if !archive.is_empty() {
        let rows = archive
            .iter()
            .map(|item| {
                format!(
                    "- ~~{}~~ {} on {}.",
                    export_text(
                        item.get("text")
                            .and_then(|v| v.as_str())
                            .unwrap_or_default()
                    ),
                    export_reason_label(
                        item.get("reason")
                            .and_then(|v| v.as_str())
                            .unwrap_or_default()
                    ),
                    export_day(
                        item.get("archived")
                            .and_then(|v| v.as_str())
                            .unwrap_or_default()
                    )
                )
            })
            .collect::<Vec<_>>()
            .join("\n");
        parts.push(format!("## Let go\n\n{rows}"));
    }
    if !skills.is_empty() {
        let blocks = skills
            .iter()
            .map(|skill| {
                let body = skill
                    .get("body")
                    .and_then(|v| v.as_str())
                    .unwrap_or_default()
                    .split('\n')
                    .map(|row| format!("    {row}"))
                    .collect::<Vec<_>>()
                    .join("\n");
                format!(
                    "### {}\n\n{} Updated on {}.\n\n{}",
                    export_text(
                        skill
                            .get("name")
                            .and_then(|v| v.as_str())
                            .unwrap_or_default()
                    ),
                    export_text(
                        skill
                            .get("description")
                            .and_then(|v| v.as_str())
                            .unwrap_or_default()
                    ),
                    export_day(
                        skill
                            .get("updated")
                            .and_then(|v| v.as_str())
                            .unwrap_or_default()
                    ),
                    body
                )
            })
            .collect::<Vec<_>>()
            .join("\n\n");
        parts.push(format!(
            "## Skills Nod learned\n\nHow Nod did a task, written by Nod so it can follow the same steps next time.\n\n{blocks}"
        ));
    }
    let skill_archive = view
        .get("skillArchive")
        .and_then(|v| v.as_array())
        .cloned()
        .unwrap_or_default();
    if !skill_archive.is_empty() {
        let blocks = skill_archive
            .iter()
            .map(|skill| {
                let body = skill
                    .get("body")
                    .and_then(|v| v.as_str())
                    .unwrap_or_default()
                    .split('\n')
                    .map(|row| format!("    {row}"))
                    .collect::<Vec<_>>()
                    .join("\n");
                format!(
                    "### {}\n\n{} Let go on {}.\n\n{}",
                    export_text(
                        skill
                            .get("name")
                            .and_then(|v| v.as_str())
                            .unwrap_or_default()
                    ),
                    export_text(
                        skill
                            .get("description")
                            .and_then(|v| v.as_str())
                            .unwrap_or_default()
                    ),
                    export_day(
                        skill
                            .get("archived")
                            .and_then(|v| v.as_str())
                            .unwrap_or_default()
                    ),
                    body
                )
            })
            .collect::<Vec<_>>()
            .join("\n\n");
        parts.push(format!(
            "## Skills let go\n\nMoved out when Nod had 40 skills. You can bring them back while they remain in the archive.\n\n{blocks}"
        ));
    }
    let added_skills = view
        .get("addedSkills")
        .and_then(|v| v.as_array())
        .cloned()
        .unwrap_or_default();
    if !added_skills.is_empty() {
        let blocks = added_skills
            .iter()
            .map(|skill| {
                let body = skill
                    .get("body")
                    .and_then(|v| v.as_str())
                    .unwrap_or_default()
                    .split('\n')
                    .map(|row| format!("    {row}"))
                    .collect::<Vec<_>>()
                    .join("\n");
                format!(
                    "### {}\n\n{} {} on {}.\n\n{}",
                    export_text(
                        skill
                            .get("name")
                            .and_then(|v| v.as_str())
                            .unwrap_or_default()
                    ),
                    export_text(
                        skill
                            .get("description")
                            .and_then(|v| v.as_str())
                            .unwrap_or_default()
                    ),
                    export_text(
                        skill
                            .get("source")
                            .and_then(|v| v.as_str())
                            .unwrap_or_default()
                    ),
                    export_day(
                        skill
                            .get("added")
                            .and_then(|v| v.as_str())
                            .unwrap_or_default()
                    ),
                    body
                )
            })
            .collect::<Vec<_>>()
            .join("\n\n");
        parts.push(format!(
            "## Skills you added\n\nSkills written elsewhere that you reviewed and added, kept as written.\n\n{blocks}"
        ));
    }
    if notes.is_empty() && skills.is_empty() && skill_archive.is_empty() && added_skills.is_empty()
    {
        parts.push("Nothing yet.".to_string());
    }
    format!("{}\n", parts.join("\n\n"))
}

// ---------------------------------------------------------------------------
// HTTP routes (personal.ts /api/memory*)
// ---------------------------------------------------------------------------

fn to_api(error: MemoryError) -> ApiError {
    ApiError::new(
        StatusCode::from_u16(error.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
        &error.message,
    )
}

fn memory_of(state: &AppState) -> Result<&Arc<MemoryService>, ApiError> {
    state
        .memory
        .as_ref()
        .ok_or_else(|| ApiError::new(StatusCode::NOT_FOUND, "Memory is unavailable."))
}

async fn changed_view(
    state: &AppState,
    operation: Option<&str>,
    result_changed: bool,
    extra: Option<Value>,
) -> Result<Value, ApiError> {
    let memory = memory_of(state)?;
    if let Some(operation) = operation
        && result_changed
    {
        memory
            .analytics()
            .memory_changed("note", operation, "owner");
    }
    let mut view = memory
        .view()
        .await
        .map_err(|e| ApiError::internal("memory view", e.message))?;
    if let Some(extra) = extra
        && let Some(object) = view.as_object_mut()
    {
        for (key, value) in extra.as_object().cloned().unwrap_or_default() {
            object.insert(key, value);
        }
    }
    Ok(view)
}

async fn memory_view_handler(State(state): State<AppState>) -> Result<Json<Value>, ApiError> {
    let memory = memory_of(&state)?;
    memory.view().await.map(Json).map_err(to_api)
}

async fn memory_export_handler(State(state): State<AppState>) -> Result<Response, ApiError> {
    let memory = memory_of(&state)?;
    let view = memory.view().await.map_err(to_api)?;
    let day = now_iso()[..10].to_string();
    let body = memory_markdown(&view, &day);
    let mut response = body.into_response();
    let headers = response.headers_mut();
    headers.insert(
        axum::http::header::CONTENT_TYPE,
        HeaderValue::from_static("text/markdown; charset=utf-8"),
    );
    headers.insert(
        axum::http::header::CACHE_CONTROL,
        HeaderValue::from_static("private, no-store"),
    );
    headers.insert(
        "X-Content-Type-Options",
        HeaderValue::from_static("nosniff"),
    );
    headers.insert(
        axum::http::header::CONTENT_DISPOSITION,
        HeaderValue::from_str(&format!(
            "attachment; filename=\"{}\"",
            memory_file_name(&day)
        ))
        .unwrap_or_else(|_| HeaderValue::from_static("attachment")),
    );
    Ok(response)
}

async fn memory_settings_handler(
    State(state): State<AppState>,
    Json(body): Json<Value>,
) -> Result<Json<Value>, ApiError> {
    let memory = memory_of(&state)?;
    memory.settings(&body).await.map_err(to_api)?;
    Ok(Json(changed_view(&state, None, true, None).await?))
}

async fn memory_add_handler(
    State(state): State<AppState>,
    Json(body): Json<Value>,
) -> Result<Json<Value>, ApiError> {
    let memory = memory_of(&state)?;
    let path = memory.add(&body).await.map_err(to_api)?;
    Ok(Json(
        changed_view(&state, Some("save"), true, Some(json!({ "path": path }))).await?,
    ))
}

async fn memory_import_handler(
    State(state): State<AppState>,
    Json(body): Json<Value>,
) -> Result<Json<Value>, ApiError> {
    let memory = memory_of(&state)?;
    let result = memory.import_notes(&body).await.map_err(to_api)?;
    let saved = result
        .get("saved")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    if saved {
        memory.analytics().memory_changed("note", "save", "owner");
    }
    let imported = json!({
        "added": result.get("added").cloned().unwrap_or(json!(0)),
        "existing": result.get("existing").cloned().unwrap_or(json!(0)),
        "skipped": result.get("skipped").cloned().unwrap_or(json!(0)),
    });
    Ok(Json(
        changed_view(&state, None, true, Some(json!({ "imported": imported }))).await?,
    ))
}

async fn memory_change_handler(
    State(state): State<AppState>,
    Path((area, slug)): Path<(String, String)>,
    Json(body): Json<Value>,
) -> Result<Json<Value>, ApiError> {
    let memory = memory_of(&state)?;
    let target = format!("{area}/{slug}");
    let changed = memory.change(&target, &body).await.map_err(to_api)?;
    Ok(Json(
        changed_view(&state, Some("save"), changed, None).await?,
    ))
}

async fn memory_forget_handler(
    State(state): State<AppState>,
    Path((area, slug)): Path<(String, String)>,
    _: crate::EmptyOrEmptyObject,
) -> Result<Json<Value>, ApiError> {
    let memory = memory_of(&state)?;
    let target = json!(format!("{area}/{slug}"));
    memory.forget(&target, None).await.map_err(to_api)?;
    Ok(Json(
        changed_view(&state, Some("forget"), true, None).await?,
    ))
}

async fn memory_archive_handler(
    State(state): State<AppState>,
    Path((area, slug)): Path<(String, String)>,
    _: crate::EmptyOrEmptyObject,
) -> Result<Json<Value>, ApiError> {
    let memory = memory_of(&state)?;
    let target = json!(format!("{area}/{slug}"));
    memory.archive_note(&target).await.map_err(to_api)?;
    Ok(Json(
        changed_view(&state, Some("archive"), true, None).await?,
    ))
}

async fn memory_restore_handler(
    State(state): State<AppState>,
    Json(body): Json<Value>,
) -> Result<Json<Value>, ApiError> {
    let memory = memory_of(&state)?;
    let path = memory.restore(&body).await.map_err(to_api)?;
    Ok(Json(
        changed_view(&state, Some("save"), true, Some(json!({ "path": path }))).await?,
    ))
}

async fn memory_forget_archived_handler(
    State(state): State<AppState>,
    Json(body): Json<Value>,
) -> Result<Json<Value>, ApiError> {
    let memory = memory_of(&state)?;
    memory.forget_archived(&body).await.map_err(to_api)?;
    Ok(Json(
        changed_view(&state, Some("forget"), true, None).await?,
    ))
}

pub fn routes() -> Router<AppState> {
    Router::new()
        .route("/api/memory", get(memory_view_handler))
        .route("/api/memory/export", get(memory_export_handler))
        .route("/api/memory", axum::routing::patch(memory_settings_handler))
        .route("/api/memory/notes", post(memory_add_handler))
        .route("/api/memory/import", post(memory_import_handler))
        .route(
            "/api/memory/notes/{area}/{slug}",
            axum::routing::patch(memory_change_handler),
        )
        .route(
            "/api/memory/notes/{area}/{slug}",
            axum::routing::delete(memory_forget_handler),
        )
        .route(
            "/api/memory/notes/{area}/{slug}/archive",
            post(memory_archive_handler),
        )
        .route("/api/memory/archive/restore", post(memory_restore_handler))
        .route(
            "/api/memory/archive/forget",
            post(memory_forget_archived_handler),
        )
}

#[cfg(test)]
mod within_tests {
    use super::*;

    fn entry(slug: &str, text: &str, bot: Option<&str>) -> Entry {
        Entry {
            area: "about".to_string(),
            slug: slug.to_string(),
            text: text.to_string(),
            abstract_text: None,
            origin: "stated".to_string(),
            updated: "2026-01-01T00:00:00.000Z".to_string(),
            edited: None,
            sources: Vec::new(),
            expires: None,
            fact: None,
            quote: None,
            bot: bot.map(str::to_string),
        }
    }

    fn two_chat_tree() -> Tree {
        let mut tree = Tree::empty();
        tree.entries.push(entry("main-note", "main text", None));
        tree.entries
            .push(entry("bot-note", "bot text", Some("bot-1")));
        tree
    }

    #[test]
    fn bot_chat_cannot_edit_main_note() {
        let mut tree = two_chat_tree();
        let retired = HashSet::new();
        let result = within(&mut tree, Some("bot-1"), &retired, |tree| {
            tree.entries
                .iter_mut()
                .find(|item| item.slug == "main-note")
                .unwrap()
                .text = "hijacked".to_string();
            Ok(())
        });
        let error = result.unwrap_err();
        assert!(error.message.contains("another chat"), "{error}");
        // Upstream throws before any write, so the stored blob is
        // untouched; the in-memory tree is discarded by the caller
        // on this path, so only the error contract is asserted.
    }

    #[test]
    fn main_chat_cannot_edit_bot_note() {
        let mut tree = two_chat_tree();
        let retired = HashSet::new();
        let result = within(&mut tree, None, &retired, |tree| {
            tree.entries
                .iter_mut()
                .find(|item| item.slug == "bot-note")
                .unwrap()
                .text = "hijacked".to_string();
            Ok(())
        });
        assert!(result.unwrap_err().message.contains("another chat"));
    }

    #[test]
    fn bot_new_note_is_stamped_and_own_note_editable() {
        let mut tree = two_chat_tree();
        let retired = HashSet::new();
        within(&mut tree, Some("bot-1"), &retired, |tree| {
            tree.entries
                .iter_mut()
                .find(|item| item.slug == "bot-note")
                .unwrap()
                .text = "bot text v2".to_string();
            tree.entries.push(entry("fresh", "fresh text", None));
            Ok(())
        })
        .unwrap();
        let fresh = tree.entries.iter().find(|e| e.slug == "fresh").unwrap();
        assert_eq!(fresh.bot.as_deref(), Some("bot-1"));
        assert_eq!(
            tree.entries
                .iter()
                .find(|e| e.slug == "bot-note")
                .unwrap()
                .text,
            "bot text v2"
        );
        // The other chat's note survives byte-identical.
        assert_eq!(
            tree.entries
                .iter()
                .find(|e| e.slug == "main-note")
                .unwrap()
                .text,
            "main text"
        );
    }

    #[test]
    fn retired_bot_notes_are_writable_by_any_chat() {
        let mut tree = two_chat_tree();
        let retired: HashSet<String> = ["bot-1".to_string()].into_iter().collect();
        within(&mut tree, None, &retired, |tree| {
            tree.entries
                .iter_mut()
                .find(|item| item.slug == "bot-note")
                .unwrap()
                .text = "adopted".to_string();
            Ok(())
        })
        .unwrap();
        assert_eq!(
            tree.entries
                .iter()
                .find(|e| e.slug == "bot-note")
                .unwrap()
                .text,
            "adopted"
        );
    }

    #[test]
    fn bot_chat_cannot_delete_main_note_or_change_skills() {
        let mut tree = two_chat_tree();
        tree.skills.push(crate::memory_tree::Skill {
            name: "skill".to_string(),
            description: "does things".to_string(),
            body: "body".to_string(),
            learned: "2026-01-01T00:00:00.000Z".to_string(),
            updated: "2026-01-01T00:00:00.000Z".to_string(),
            used: None,
            edited: None,
            turn: None,
            overlay_for: None,
            version: None,
            history: None,
            failures: None,
            stale: None,
        });
        let retired = HashSet::new();
        within(&mut tree, Some("bot-1"), &retired, |tree| {
            tree.entries.retain(|item| item.slug != "main-note");
            tree.skills.clear();
            Ok(())
        })
        .unwrap();
        assert!(
            tree.entries.iter().any(|e| e.slug == "main-note"),
            "another chat's note is restored by the guard"
        );
        assert_eq!(tree.skills.len(), 1, "bot chats cannot change skills");
    }

    #[test]
    fn identical_collision_dedups_silently() {
        let mut tree = two_chat_tree();
        let retired = HashSet::new();
        // A fresh entry at the main chat's path carrying the
        // same note text but new timestamps/sources: the
        // collision dedups (no duplicate, original ownership
        // and bytes kept) and the change still succeeds.
        let result = within(&mut tree, Some("bot-1"), &retired, |tree| {
            let mut duplicate = entry("main-note", "main text", None);
            duplicate.updated = "2026-02-02T00:00:00.000Z".to_string();
            duplicate.edited = Some("2026-02-02T00:00:00.000Z".to_string());
            duplicate.sources = vec!["11111111-1111-1111-1111-111111111111".to_string()];
            let path = duplicate.path();
            tree.entries.push(duplicate);
            Ok(path)
        })
        .unwrap();
        assert_eq!(result, "about/main-note");
        let kept: Vec<&Entry> = tree
            .entries
            .iter()
            .filter(|item| item.slug == "main-note")
            .collect();
        assert_eq!(kept.len(), 1, "no duplicate note is recorded");
        assert_eq!(kept[0].bot, None, "the note stays under its own chat");
        assert_eq!(kept[0].updated, "2026-01-01T00:00:00.000Z");
        assert!(kept[0].sources.is_empty());
        assert_eq!(tree.entries.len(), 2);
    }

    #[test]
    fn identical_text_touch_of_other_note_dedups_silently() {
        let mut tree = two_chat_tree();
        let retired = HashSet::new();
        // Touching only bookkeeping fields of another chat's
        // note (same text) is likewise a silent dedup: the
        // snapshot copy survives byte-identical.
        within(&mut tree, Some("bot-1"), &retired, |tree| {
            let note = tree
                .entries
                .iter_mut()
                .find(|item| item.slug == "main-note")
                .unwrap();
            note.updated = "2026-02-02T00:00:00.000Z".to_string();
            note.sources = vec!["11111111-1111-1111-1111-111111111111".to_string()];
            Ok(())
        })
        .unwrap();
        let kept = tree.entries.iter().find(|e| e.slug == "main-note").unwrap();
        assert_eq!(kept.text, "main text");
        assert_eq!(kept.updated, "2026-01-01T00:00:00.000Z");
        assert!(kept.sources.is_empty());
    }

    #[test]
    fn differing_collision_still_errors() {
        let mut tree = two_chat_tree();
        let retired = HashSet::new();
        // Same path as the main chat's note but different text:
        // a colliding push errors exactly like an in-place edit.
        let result = within(&mut tree, Some("bot-1"), &retired, |tree| {
            tree.entries
                .push(entry("main-note", "different text", None));
            Ok(())
        });
        assert!(result.unwrap_err().message.contains("another chat"));
    }
}
