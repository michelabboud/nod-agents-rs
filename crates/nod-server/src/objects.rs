//! Private object store (port of `src/server/object-storage.ts` +
//! `src/ports/object-storage*.ts`): versioned blobs in `private_objects`
//! with compare-and-swap writes, strict key/limit/version validation,
//! and non-leaking failures.

use sqlx::{PgPool, Postgres, Transaction};
use thiserror::Error;
use uuid::Uuid;

pub const FILE_BYTES: usize = 90 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExpectedVersion {
    Absent,
    Version(String),
}

#[derive(Debug, Error)]
pub enum ObjectStoreError {
    #[error("The private file changed. Reload its current state before continuing.")]
    Conflict,
    #[error("The private file identifier is invalid.")]
    InvalidKey,
    #[error("The private file size limit is invalid.")]
    InvalidLimit,
    #[error("The private file version is invalid.")]
    InvalidVersion,
    #[error("Private file storage is temporarily unavailable.")]
    Failure,
    #[error(transparent)]
    Db(#[from] sqlx::Error),
}

fn is_uuid_str(value: &str) -> bool {
    Uuid::parse_str(value).is_ok()
}

/// Key grammar: `artifacts/<uuid>` | `sessions/<uuid>.jsonl` |
/// `sessions/<uuid>/<uuid>.jsonl` | `memory/MEMORY.md`.
pub fn valid_object_key(key: &str) -> bool {
    if key == "memory/MEMORY.md" {
        return true;
    }
    if let Some(rest) = key.strip_prefix("artifacts/") {
        return is_uuid_str(rest);
    }
    if let Some(rest) = key.strip_prefix("sessions/") {
        if let Some((session, file)) = rest.split_once('/') {
            return is_uuid_str(session) && file.strip_suffix(".jsonl").is_some_and(is_uuid_str);
        }
        return rest.strip_suffix(".jsonl").is_some_and(is_uuid_str);
    }
    false
}

fn valid_limit(max_bytes: usize) -> bool {
    (1..=FILE_BYTES).contains(&max_bytes)
}

/// Version shape for stored versions (uuid strings) and caller-supplied
/// expected versions (`^[A-Za-z0-9"._=-]{1,200}$` upstream).
fn valid_expected_version(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 200
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'"' | b'.' | b'_' | b'=' | b'-'))
}

fn valid_stored_version(value: &str) -> bool {
    value.len() == 36
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b) || b == b'-')
}

async fn lock_objects(
    tx: &mut Transaction<'_, Postgres>,
    owner_id: &str,
) -> Result<(), sqlx::Error> {
    let key = format!("nod:private-objects:{owner_id}");
    sqlx::query("INSERT INTO nod_locks(key) VALUES($1) ON CONFLICT DO NOTHING")
        .bind(&key)
        .execute(tx.as_mut())
        .await?;
    sqlx::query("SELECT key FROM nod_locks WHERE key = $1 FOR UPDATE")
        .bind(&key)
        .execute(tx.as_mut())
        .await?;
    Ok(())
}

fn check_owner(owner_id: &str) -> Result<(), ObjectStoreError> {
    if owner_id.is_empty() || owner_id.chars().count() > 200 {
        return Err(ObjectStoreError::Failure);
    }
    Ok(())
}

/// Read an object, `None` when absent. Oversize rows and malformed
/// stored versions fail closed as `Failure` (upstream `safe()`).
pub async fn read_object(
    pool: &PgPool,
    owner_id: &str,
    key: &str,
    max_bytes: usize,
) -> Result<Option<(Vec<u8>, String)>, ObjectStoreError> {
    check_owner(owner_id)?;
    if !valid_object_key(key) {
        return Err(ObjectStoreError::InvalidKey);
    }
    if !valid_limit(max_bytes) {
        return Err(ObjectStoreError::InvalidLimit);
    }
    let row: Option<(String, Vec<u8>)> = sqlx::query_as(
        "SELECT version, bytes FROM private_objects WHERE owner_id = $1 AND object_key = $2",
    )
    .bind(owner_id)
    .bind(key)
    .fetch_optional(pool)
    .await?;
    let Some((version, bytes)) = row else {
        return Ok(None);
    };
    if bytes.len() > max_bytes || !valid_stored_version(&version) {
        return Err(ObjectStoreError::Failure);
    }
    Ok(Some((bytes, version)))
}

/// Read only the stored CAS version for an object (even if its payload
/// exceeds `max_bytes`), so callers recovering an oversized blob can
/// replace it under `ExpectedVersion::Version`.
pub async fn read_object_version(
    pool: &PgPool,
    owner_id: &str,
    key: &str,
) -> Result<Option<String>, ObjectStoreError> {
    check_owner(owner_id)?;
    if !valid_object_key(key) {
        return Err(ObjectStoreError::InvalidKey);
    }
    let row: Option<(String,)> = sqlx::query_as(
        "SELECT version FROM private_objects WHERE owner_id = $1 AND object_key = $2",
    )
    .bind(owner_id)
    .bind(key)
    .fetch_optional(pool)
    .await?;
    Ok(row.map(|(version,)| version))
}

/// CAS write. `Absent` inserts only when missing; `Version(v)` updates
/// only when the stored version still equals `v`. Returns the new version.
pub async fn write_object(
    pool: &PgPool,
    owner_id: &str,
    key: &str,
    bytes: &[u8],
    expected: &ExpectedVersion,
) -> Result<String, ObjectStoreError> {
    check_owner(owner_id)?;
    if !valid_object_key(key) {
        return Err(ObjectStoreError::InvalidKey);
    }
    if bytes.len() > FILE_BYTES {
        return Err(ObjectStoreError::Failure);
    }
    if let ExpectedVersion::Version(version) = expected
        && !valid_expected_version(version)
    {
        return Err(ObjectStoreError::InvalidVersion);
    }
    let new_version = Uuid::new_v4().to_string();
    let mut tx = pool.begin().await?;
    lock_objects(&mut tx, owner_id).await?;
    let affected = match expected {
        ExpectedVersion::Absent => sqlx::query(
            "INSERT INTO private_objects(owner_id, object_key, version, bytes) VALUES($1,$2,$3,$4) \
                 ON CONFLICT DO NOTHING",
        )
        .bind(owner_id)
        .bind(key)
        .bind(&new_version)
        .bind(bytes)
        .execute(tx.as_mut())
        .await?
        .rows_affected(),
        ExpectedVersion::Version(version) => sqlx::query(
            "UPDATE private_objects SET bytes = $3, version = $4 \
             WHERE owner_id = $1 AND object_key = $2 AND version = $5",
        )
        .bind(owner_id)
        .bind(key)
        .bind(bytes)
        .bind(&new_version)
        .bind(version)
        .execute(tx.as_mut())
        .await?
        .rows_affected(),
    };
    if affected != 1 {
        return Err(ObjectStoreError::Conflict);
    }
    tx.commit().await?;
    Ok(new_version)
}

/// Remove an object. With `expected`, a version mismatch is a conflict;
/// without, removal is unconditional (upstream semantics).
pub async fn remove_object(
    pool: &PgPool,
    owner_id: &str,
    key: &str,
    expected: Option<&str>,
) -> Result<(), ObjectStoreError> {
    check_owner(owner_id)?;
    if !valid_object_key(key) {
        return Err(ObjectStoreError::InvalidKey);
    }
    if let Some(version) = expected
        && !valid_expected_version(version)
    {
        return Err(ObjectStoreError::InvalidVersion);
    }
    let mut tx = pool.begin().await?;
    lock_objects(&mut tx, owner_id).await?;
    let affected = match expected {
        Some(version) => sqlx::query(
            "DELETE FROM private_objects WHERE owner_id = $1 AND object_key = $2 AND version = $3",
        )
        .bind(owner_id)
        .bind(key)
        .bind(version)
        .execute(tx.as_mut())
        .await?
        .rows_affected(),
        None => sqlx::query("DELETE FROM private_objects WHERE owner_id = $1 AND object_key = $2")
            .bind(owner_id)
            .bind(key)
            .execute(tx.as_mut())
            .await?
            .rows_affected(),
    };
    if expected.is_some() && affected != 1 {
        return Err(ObjectStoreError::Conflict);
    }
    tx.commit().await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn key_grammar_matches_upstream() {
        assert!(valid_object_key("memory/MEMORY.md"));
        assert!(valid_object_key(
            "artifacts/550e8400-e29b-41d4-a716-446655440000"
        ));
        assert!(valid_object_key(
            "sessions/550e8400-e29b-41d4-a716-446655440000.jsonl"
        ));
        assert!(valid_object_key(
            "sessions/550e8400-e29b-41d4-a716-446655440000/550e8400-e29b-41d4-a716-446655440000.jsonl"
        ));
        assert!(!valid_object_key("memory/other.md"));
        assert!(!valid_object_key("artifacts/not-a-uuid"));
        assert!(!valid_object_key("sessions/x.jsonl"));
        assert!(!valid_object_key("../etc/passwd"));
        assert!(!valid_object_key(""));
    }

    #[test]
    fn limits_and_versions_are_validated() {
        assert!(valid_limit(1));
        assert!(valid_limit(FILE_BYTES));
        assert!(!valid_limit(0));
        assert!(!valid_limit(FILE_BYTES + 1));
        assert!(valid_expected_version("abc-DEF_123"));
        assert!(!valid_expected_version(""));
        assert!(!valid_expected_version("has space"));
        assert!(valid_stored_version("550e8400-e29b-41d4-a716-446655440000"));
        assert!(!valid_stored_version(
            "550E8400-E29B-41D4-A716-446655440000"
        ));
    }
}
