//! One-shot private-entry machine (port of `src/server/vault-use.ts`
//! and the `lockKey` helper from `locks.ts`).
//!
//! `run` claims the use row exactly once inside the prepare
//! transaction, performs the entry with a cancellation signal, then
//! completes in a second transaction. Aborts before the claim commits
//! roll back with no row (`not_entered` only when the abort lands after
//! the claim commit, upstream vault-use.ts:196); failures during entry
//! or completion mark the row `uncertain` and are never replayed.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use sqlx::{PgPool, Postgres, Row, Transaction};
use uuid::Uuid;

pub type Tx<'a> = Transaction<'a, Postgres>;

/// Advisory row lock on `nod_locks` (locks.ts lockKey).
pub async fn lock_key(tx: &mut Tx<'_>, key: &str) -> Result<(), String> {
    loop {
        let locked = sqlx::query("SELECT 1 FROM nod_locks WHERE key=$1 FOR UPDATE")
            .bind(key)
            .fetch_optional(tx.as_mut())
            .await
            .map_err(|e| e.to_string())?;
        if locked.is_some() {
            return Ok(());
        }
        sqlx::query("INSERT INTO nod_locks(key) VALUES($1) ON CONFLICT DO NOTHING")
            .bind(key)
            .execute(tx.as_mut())
            .await
            .map_err(|e| e.to_string())?;
    }
}

#[derive(Debug)]
pub struct VaultUseError {
    pub message: String,
    pub status: u16,
    pub not_entered: bool,
    pub detail: Option<String>,
}

impl VaultUseError {
    pub fn new(status: u16, message: &str) -> Self {
        Self {
            message: message.to_string(),
            status,
            not_entered: false,
            detail: None,
        }
    }
    fn stopped_before_entry() -> Self {
        Self {
            message:
                "This private step was stopped before entry. No values were entered in this step."
                    .to_string(),
            status: 409,
            not_entered: true,
            detail: None,
        }
    }
    pub fn uncertain_with(detail: Option<String>) -> Self {
        Self::uncertain(detail)
    }

    fn uncertain(detail: Option<String>) -> Self {
        let mut message =
            "The private operation did not finish. It may have reached the website. Check its result before another attempt.".to_string();
        if let Some(detail) = &detail {
            message.push(' ');
            message.push_str(detail);
        }
        Self {
            message,
            status: 502,
            not_entered: false,
            detail,
        }
    }
}

impl std::fmt::Display for VaultUseError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.message)
    }
}

impl std::error::Error for VaultUseError {}

/// Operation stages for one private entry (vault-use.ts operation).
#[async_trait::async_trait]
pub trait VaultUseOperation: Send {
    /// Runs inside the claim transaction. Return `Ok(false)` to skip
    /// the entry entirely (upstream `prepared === false`).
    async fn prepare(
        &mut self,
        tx: &mut Tx<'_>,
    ) -> Result<bool, Box<dyn std::error::Error + Send + Sync>>;
    /// Performs the entry. `cancelled` flips true when the owning
    /// turn is cancelled.
    async fn perform(
        &mut self,
        cancelled: &(dyn Fn() -> bool + Send + Sync),
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>>;
    /// Runs inside the completion transaction (which also flips the
    /// use row to `submitted`).
    async fn complete(
        &mut self,
        tx: &mut Tx<'_>,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>>;
}

pub struct VaultUse {
    pub id: String,
    pub owner_id: String,
    pub root_turn_id: Option<Uuid>,
    pub turn_id: Uuid,
    pub origin: String,
    pub kind: String,
    pub item_id: Option<String>,
}

#[derive(Clone)]
pub struct VaultUses {
    pool: PgPool,
    owner_id: String,
}

impl VaultUses {
    pub fn new(pool: PgPool, owner_id: String) -> Self {
        Self { pool, owner_id }
    }

    /// Startup sweep (vault-use.ts): rows left `running` by a dead
    /// process become `uncertain`. Mirrors db.rs recoveries; kept here
    /// so composition can call it beside the other sweeps.
    pub async fn sweep_running(&self) -> Result<u64, String> {
        let result = sqlx::query(
            "UPDATE vault_uses SET status='uncertain' WHERE owner_id=$1 AND status='running'",
        )
        .bind(&self.owner_id)
        .execute(&self.pool)
        .await
        .map_err(|e| e.to_string())?;
        Ok(result.rows_affected())
    }

    pub async fn with_transaction<T, F, Fut>(&self, work: F) -> Result<T, String>
    where
        F: FnOnce(&mut Tx<'_>) -> Fut,
        Fut: std::future::Future<Output = Result<T, Box<dyn std::error::Error + Send + Sync>>>,
    {
        let mut tx = self.pool.begin().await.map_err(|e| e.to_string())?;
        let value = work(&mut tx).await.map_err(|e| e.to_string())?;
        tx.commit().await.map_err(|e| e.to_string())?;
        Ok(value)
    }

    /// Run one private entry (vault-use.ts run). `on_uncertain` maps
    /// an entry/completion failure to the optional browser-error
    /// detail suffix.
    pub async fn run(
        &self,
        use_row: VaultUse,
        operation: &mut dyn VaultUseOperation,
        cancelled: &(dyn Fn() -> bool + Send + Sync),
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        if use_row.owner_id != self.owner_id {
            return Err(Box::new(VaultUseError::new(
                409,
                "This private operation belongs to another owner.",
            )));
        }
        if cancelled() {
            return Err(Box::new(VaultUseError::stopped_before_entry()));
        }
        let id = if use_row.id.is_empty() {
            Uuid::new_v4().to_string()
        } else {
            use_row.id.clone()
        };
        let claim_started = Arc::new(AtomicBool::new(false));
        let ready = {
            let mut tx = self.pool.begin().await?;
            let outcome = self
                .claim_in_tx(&mut tx, &use_row, &id, operation, cancelled, &claim_started)
                .await;
            match outcome {
                Ok(false) => {
                    tx.rollback().await.ok();
                    return Ok(());
                }
                Ok(true) => match tx.commit().await {
                    Ok(()) => true,
                    Err(error) => match self.mark_uncertain(&id).await {
                        Ok(true) => {
                            return Err(Box::new(VaultUseError::uncertain(None)));
                        }
                        _ => return Err(Box::new(error)),
                    },
                },
                Err(error) => {
                    tx.rollback().await.ok();
                    if error.downcast_ref::<VaultUseError>().is_some() {
                        return Err(error);
                    }
                    if !claim_started.load(Ordering::SeqCst) {
                        return Err(error);
                    }
                    // The row may have committed before the failure:
                    // recover it as uncertain (vault-use.ts catch).
                    match self.mark_uncertain(&id).await {
                        Ok(true) => {
                            return Err(Box::new(VaultUseError::uncertain(None)));
                        }
                        Ok(false) => return Err(error),
                        Err(recovery) => return Err(recovery),
                    }
                }
            }
        };
        if !ready {
            return Ok(());
        }
        // Stage: claim (post-commit abort still counts as not entered).
        if cancelled() {
            return self
                .settle_failure(&id, Box::new(VaultUseError::stopped_before_entry()))
                .await;
        }
        // Stage: entry.
        if let Err(error) = operation.perform(cancelled).await {
            return self.settle_failure(&id, error).await;
        }
        // Stage: completion.
        let completion = async {
            let mut tx = self.pool.begin().await?;
            operation.complete(&mut tx).await?;
            sqlx::query("UPDATE vault_uses SET status='submitted' WHERE id=$1 AND owner_id=$2")
                .bind(&id)
                .bind(&self.owner_id)
                .execute(tx.as_mut())
                .await?;
            tx.commit().await?;
            Ok::<(), Box<dyn std::error::Error + Send + Sync>>(())
        }
        .await;
        if let Err(error) = completion {
            return self.settle_failure(&id, error).await;
        }
        Ok(())
    }

    async fn claim_in_tx(
        &self,
        tx: &mut Tx<'_>,
        use_row: &VaultUse,
        id: &str,
        operation: &mut dyn VaultUseOperation,
        cancelled: &(dyn Fn() -> bool + Send + Sync),
        claim_started: &AtomicBool,
    ) -> Result<bool, Box<dyn std::error::Error + Send + Sync>> {
        let prepared = operation.prepare(tx).await?;
        if cancelled() {
            return Err(Box::new(VaultUseError::stopped_before_entry()));
        }
        if !prepared {
            return Ok(false);
        }
        claim_started.store(true, Ordering::SeqCst);
        let claimed = sqlx::query(
            "INSERT INTO vault_uses(id,owner_id,root_turn_id,turn_id,origin,kind,item_id,status) \
             VALUES($1,$2,$3,$4,$5,$6,$7,'running') ON CONFLICT DO NOTHING RETURNING id",
        )
        .bind(id)
        .bind(&use_row.owner_id)
        .bind(use_row.root_turn_id)
        .bind(use_row.turn_id)
        .bind(&use_row.origin)
        .bind(&use_row.kind)
        .bind(&use_row.item_id)
        .fetch_optional(tx.as_mut())
        .await?;
        if claimed.is_none() {
            return Err(Box::new(VaultUseError::new(
                409,
                "This private operation was already used. Check its result before entering fresh credentials.",
            )));
        }
        if cancelled() {
            return Err(Box::new(VaultUseError::stopped_before_entry()));
        }
        Ok(true)
    }

    async fn mark_uncertain(
        &self,
        id: &str,
    ) -> Result<bool, Box<dyn std::error::Error + Send + Sync>> {
        let recovered = sqlx::query(
            "UPDATE vault_uses SET status='uncertain' WHERE id=$1 AND owner_id=$2 AND status='running' RETURNING id",
        )
        .bind(id)
        .bind(&self.owner_id)
        .fetch_optional(&self.pool)
        .await?;
        Ok(recovered.is_some())
    }

    /// Mark the use row from a post-claim failure (vault-use.ts
    /// catch): not-entered stays not_entered, everything else becomes
    /// uncertain and surfaces as the 502 VaultUseError.
    async fn settle_failure(
        &self,
        id: &str,
        error: Box<dyn std::error::Error + Send + Sync>,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let not_entered = error
            .downcast_ref::<VaultUseError>()
            .is_some_and(|e| e.not_entered);
        let status = if not_entered {
            "not_entered"
        } else {
            "uncertain"
        };
        let _ = sqlx::query("UPDATE vault_uses SET status=$3 WHERE id=$1 AND owner_id=$2")
            .bind(id)
            .bind(&self.owner_id)
            .bind(status)
            .execute(&self.pool)
            .await;
        if not_entered {
            Err(error)
        } else {
            let detail = error
                .downcast_ref::<VaultUseError>()
                .and_then(|e| e.detail.clone());
            Err(Box::new(VaultUseError::uncertain(detail))
                as Box<dyn std::error::Error + Send + Sync>)
        }
    }
}

/// One vault_activity row (vault-access.ts record entry).
pub struct ActivityRecord<'a> {
    pub action: &'a str,
    pub origin: &'a str,
    pub reason: &'a str,
    pub item_id: Option<&'a str>,
    pub item_kind: Option<&'a str>,
    pub task: &'a str,
    pub payment: Option<(Uuid, i64, &'a str)>,
}

/// INSERT a vault_activity row (vault-use.ts uses / vault-access.ts
/// log). Payment rows dedupe on the partial unique index via
/// `ON CONFLICT DO NOTHING`; the caller supplies the chain task title.
pub async fn record_activity(
    conn: &mut sqlx::PgConnection,
    owner_id: &str,
    entry: ActivityRecord<'_>,
) -> Result<(), String> {
    let ActivityRecord {
        action,
        origin,
        reason,
        item_id,
        item_kind,
        task,
        payment,
    } = entry;
    let (payment_id, amount_minor, currency) = match payment {
        Some((id, minor, currency)) => (Some(id), Some(minor), Some(currency.to_string())),
        None => (None, None, None),
    };
    let conflict = if payment_id.is_some() {
        " ON CONFLICT (owner_id,payment_id,action) WHERE payment_id IS NOT NULL DO NOTHING"
    } else {
        ""
    };
    let sql = format!(
        "INSERT INTO vault_activity(id,owner_id,action,origin,item_id,item_kind,task,reason,payment_id,amount_minor,currency,basis) \
         VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,NULL){conflict}"
    );
    sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
        .bind(Uuid::new_v4())
        .bind(owner_id)
        .bind(action)
        .bind(origin)
        .bind(item_id.and_then(|id| Uuid::parse_str(id).ok()))
        .bind(item_kind)
        .bind(task)
        .bind(reason)
        .bind(payment_id)
        .bind(amount_minor)
        .bind(currency)
        .execute(conn)
        .await
        .map_err(|e| e.to_string())?;
    Ok(())
}

/// Root-task title for a turn chain (vault-access.ts root): first
/// line of the root prompt, cleaned and shortened to 120 chars.
pub async fn chain_task_title(
    conn: &mut sqlx::PgConnection,
    owner_id: &str,
    thread_id: Uuid,
    turn_id: Uuid,
) -> Result<String, String> {
    let row = sqlx::query(
        "WITH RECURSIVE chain(id,next,thread_id) AS ( \
           SELECT u.id,u.parent_turn_id,u.thread_id FROM turns u WHERE u.id=$1 AND u.owner_id=$2 AND u.thread_id=$3 \
           UNION \
           SELECT u.id,u.parent_turn_id,u.thread_id FROM chain c \
           JOIN turns u ON u.id=c.next AND u.owner_id=$2 AND u.thread_id=c.thread_id \
         ) \
         SELECT u.prompt FROM chain c JOIN turns u ON u.id=c.id AND u.owner_id=$2 \
         WHERE NOT EXISTS (SELECT 1 FROM chain p WHERE p.id=c.next) LIMIT 1",
    )
    .bind(turn_id)
    .bind(owner_id)
    .bind(thread_id)
    .fetch_optional(conn)
    .await
    .map_err(|e| e.to_string())?;
    let Some(row) = row else {
        return Err("This turn is no longer running.".to_string());
    };
    let prompt: String = row.get("prompt");
    Ok(shorten(&clean_task_title(&prompt), 120))
}

fn clean_task_title(prompt: &str) -> String {
    let first = prompt.lines().next().unwrap_or_default();
    let first = first
        .strip_prefix("Scheduled task:")
        .map_or(first, str::trim_start);
    // Markdown links [text](url) -> text, escaped punctuation,
    // whitespace collapse (vault-access.ts root regexes).
    let mut out = String::new();
    let chars: Vec<char> = first.chars().collect();
    let mut i = 0;
    while i < chars.len() {
        if chars[i] == '[' {
            if let Some(close) = chars[i..].iter().position(|c| *c == ']') {
                let after = i + close + 1;
                if chars.get(after) == Some(&'(') {
                    out.extend(&chars[i + 1..i + close]);
                    if let Some(end) = chars[after..].iter().position(|c| *c == ')') {
                        i = after + end + 1;
                        continue;
                    }
                }
            }
            out.push(chars[i]);
            i += 1;
        } else if chars[i] == '\\'
            && chars.get(i + 1).is_some_and(|c| {
                matches!(
                    c,
                    '\\' | '`'
                        | '*'
                        | '_'
                        | '{'
                        | '}'
                        | '['
                        | ']'
                        | '('
                        | ')'
                        | '#'
                        | '+'
                        | '-'
                        | '.'
                        | '!'
                        | '|'
                )
            })
        {
            out.push(chars[i + 1]);
            i += 2;
        } else {
            out.push(chars[i]);
            i += 1;
        }
    }
    out.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn shorten(text: &str, limit: usize) -> String {
    // Upstream shortens by grapheme segments; chars are the closest
    // dependency-free approximation (vault titles are prompt-first-lines).
    if text.chars().count() <= limit {
        return text.to_string();
    }
    let kept: String = text.chars().take(limit.saturating_sub(1)).collect();
    format!("{}…", kept.trim_end())
}
