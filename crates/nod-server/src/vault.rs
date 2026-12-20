//! Vault: AES-256-GCM sealed credentials (ports of
//! `src/server/vault-crypto.ts`, the key stores under
//! `src/providers/{environment,filesystem,keychain}/key-store.ts`,
//! `src/server/vault.ts` entry/card service, and
//! `src/server/vault-app-grants.ts`).
//!
//! Wire format is byte-compatible with upstream: base64 of
//! `nonce(12) || tag(16) || ciphertext`, with the JSON-stringified
//! binding array as AAD. No version byte exists; versioning lives in
//! the AAD domain strings (`nod-vault-v1`, ...).

use publicsuffix::Psl;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use aes_gcm::{
    Aes256Gcm, KeyInit, Nonce,
    aead::{Aead, Payload},
};
use base64::{Engine as _, engine::general_purpose::STANDARD as B64};
use nod_ports::{CredentialKeyStore, KeyStoreError};
use sha2::{Digest, Sha256};
use sqlx::{PgPool, Row};
use time::OffsetDateTime;
use url::Url;
use uuid::Uuid;

pub const KEY_CHECK_ID: &str = "key-check";
pub const KEY_CHECK_ORIGIN: &str = "nod:vault";

#[derive(Debug, Clone)]
pub struct VaultError {
    pub status: u16,
    pub message: String,
}

impl VaultError {
    pub fn new(status: u16, message: &str) -> Self {
        Self {
            status,
            message: message.to_string(),
        }
    }
    pub fn bad_request(message: &str) -> Self {
        Self::new(400, message)
    }
    pub fn unavailable_key() -> Self {
        Self::new(
            503,
            "Nod can’t open your Vault. Restore the Vault key and restart Nod.",
        )
    }
}

impl std::fmt::Display for VaultError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}
impl std::error::Error for VaultError {}

pub type VaultResult<T> = Result<T, VaultError>;

fn aad(binding: &[String]) -> Vec<u8> {
    serde_json::to_vec(binding).expect("string array serializes")
}

/// Seal raw bytes: base64(nonce12 || tag16 || ciphertext).
pub fn seal_bytes(key: &[u8; 32], binding: &[String], plaintext: &[u8]) -> String {
    let cipher = Aes256Gcm::new_from_slice(key).expect("32-byte key");
    let mut nonce = [0u8; 12];
    getrandom::fill(&mut nonce).expect("OS randomness for vault nonce");
    let encrypted = cipher
        .encrypt(
            &Nonce::from(nonce),
            Payload {
                msg: plaintext,
                aad: &aad(binding),
            },
        )
        .expect("aes-gcm encrypt");
    // encrypted = ciphertext || tag(16); wire order is nonce||tag||ct.
    let (ct, tag) = encrypted.split_at(encrypted.len() - 16);
    let mut blob = Vec::with_capacity(12 + 16 + ct.len());
    blob.extend_from_slice(&nonce);
    blob.extend_from_slice(tag);
    blob.extend_from_slice(ct);
    B64.encode(blob)
}

/// Open a sealed value. Malformed/short input fails with the upstream
/// message; auth failure surfaces as the same error (callers wrap).
pub fn open_bytes(key: &[u8; 32], binding: &[String], stored: &str) -> Result<Vec<u8>, String> {
    let raw = B64
        .decode(stored.trim())
        .map_err(|_| "Invalid encrypted value.".to_string())?;
    if raw.len() < 28 {
        return Err("Invalid encrypted value.".to_string());
    }
    let (nonce_slice, rest) = raw.split_at(12);
    let nonce: [u8; 12] = nonce_slice.try_into().expect("12-byte nonce slice");
    let (tag, ct) = rest.split_at(16);
    let mut combined = Vec::with_capacity(ct.len() + 16);
    combined.extend_from_slice(ct);
    combined.extend_from_slice(tag);
    let cipher = Aes256Gcm::new_from_slice(key).expect("32-byte key");
    cipher
        .decrypt(
            &Nonce::from(nonce),
            Payload {
                msg: &combined,
                aad: &aad(binding),
            },
        )
        .map_err(|_| "Invalid encrypted value.".to_string())
}

pub fn seal_text(key: &[u8; 32], binding: &[String], plaintext: &str) -> String {
    seal_bytes(key, binding, plaintext.as_bytes())
}

pub fn open_text(key: &[u8; 32], binding: &[String], stored: &str) -> Result<String, String> {
    let bytes = open_bytes(key, binding, stored)?;
    String::from_utf8(bytes).map_err(|_| "Invalid encrypted value.".to_string())
}

/// Parse the canonical base64 credential key. The implementation lives
/// in `nod-ports::key_store` so every key store validates identically.
pub fn parse_credential_key(text: &str) -> Result<[u8; 32], String> {
    nod_ports::parse_credential_key(text)
}

/// Environment-backed key store (`NOD_VAULT_KEY`).
#[derive(Debug, Clone)]
pub struct EnvKeyStore {
    pub value: Option<String>,
}

impl CredentialKeyStore for EnvKeyStore {
    fn id(&self) -> &str {
        "environment"
    }
    fn configured(&self) -> bool {
        self.value.is_some()
    }
    fn get_key(&self) -> Result<Vec<u8>, KeyStoreError> {
        match &self.value {
            Some(text) => parse_credential_key(text)
                .map(|k| k.to_vec())
                .map_err(|reason| KeyStoreError::InvalidKey {
                    id: self.id().to_string(),
                    reason,
                }),
            None => Err(KeyStoreError::NotConfigured {
                id: self.id().to_string(),
            }),
        }
    }
}

/// Filesystem key store: `<data_root>/vault/master-key`, base64 of 32
/// random bytes, created 0600 via tmp+hardlink when missing and
/// creation is allowed (no sealed data exists yet).
///
/// Hardened port of upstream `createFilesystemKeyStore`
/// (`src/providers/filesystem/key-store.ts`): directories are created
/// 0700 and checked with lstat semantics (root mask 0o022, vault dir
/// mask 0o077, owned by the current uid); the key file is opened
/// O_NOFOLLOW|O_NONBLOCK and compared against its lstat (dev/ino,
/// uid, mode, size); ancestor directories are fsynced up to the
/// filesystem root (stopping when an ancestor above the data root is
/// not writable); creation goes through a unique tmp file plus a
/// hard link, then re-reads through the hardened path.
#[derive(Debug, Clone)]
pub struct FileKeyStore {
    pub path: PathBuf,
    pub can_create: bool,
}

#[cfg(unix)]
enum KeyRead {
    Found(Vec<u8>),
    Missing,
    Failed(KeyStoreError),
}

impl FileKeyStore {
    pub fn new(data_root: &Path, can_create: bool) -> Self {
        Self {
            path: data_root.join("vault").join("master-key"),
            can_create,
        }
    }

    fn invalid(&self, reason: String) -> KeyStoreError {
        KeyStoreError::InvalidKey {
            id: self.id().to_string(),
            reason,
        }
    }
}

// The hardened key-file code below needs Unix ownership and mode bits.
// `main` only selects this store on Linux (upstream composition.ts:
// Keychain on macOS, filesystem on Linux, environment elsewhere), so
// other platforms compile a `get_key` that refuses instead.
#[cfg(unix)]
impl FileKeyStore {
    fn unsafe_dir(&self) -> KeyStoreError {
        self.invalid("The Vault key directory permissions are unsafe.".to_string())
    }

    fn unsafe_file(&self) -> KeyStoreError {
        self.invalid("The Vault key file permissions are unsafe.".to_string())
    }

    /// Create `dir` (and missing ancestors) with mode 0700, like
    /// upstream `mkdir(path, {recursive: true, mode: 0o700})`. Existing
    /// directories are left untouched; `check_dir` judges them.
    fn ensure_dir_0700(&self, dir: &Path) -> Result<(), KeyStoreError> {
        match std::fs::symlink_metadata(dir) {
            Ok(_) => return Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(self.invalid(e.to_string())),
        }
        if let Some(parent) = dir.parent()
            && !parent.as_os_str().is_empty()
        {
            self.ensure_dir_0700(parent)?;
        }
        use std::os::unix::fs::DirBuilderExt;
        let mut builder = std::fs::DirBuilder::new();
        builder.mode(0o700);
        match builder.create(dir) {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => Ok(()),
            Err(e) => Err(self.invalid(e.to_string())),
        }
    }

    fn check_dir(&self, dir: &Path, mask: u32) -> Result<(), KeyStoreError> {
        use std::os::unix::fs::MetadataExt;
        let meta = std::fs::symlink_metadata(dir).map_err(|e| self.invalid(e.to_string()))?;
        let uid = unsafe { libc::getuid() };
        if !meta.is_dir() || meta.uid() != uid || meta.mode() & mask != 0 {
            return Err(self.unsafe_dir());
        }
        Ok(())
    }

    /// `access(dir, W_OK)`: Ok(true) writable, Ok(false) for
    /// EACCES/EPERM/EROFS (stop ascending), Err otherwise.
    fn access_writable(&self, dir: &Path) -> Result<bool, KeyStoreError> {
        let c_path = std::ffi::CString::new(dir.as_os_str().as_encoded_bytes())
            .map_err(|e| self.invalid(e.to_string()))?;
        let rc = unsafe { libc::access(c_path.as_ptr(), libc::W_OK) };
        if rc == 0 {
            return Ok(true);
        }
        let error = std::io::Error::last_os_error();
        match error.raw_os_error() {
            Some(code) if code == libc::EACCES || code == libc::EPERM || code == libc::EROFS => {
                Ok(false)
            }
            _ => Err(self.invalid(error.to_string())),
        }
    }

    /// Ensure the data root (0700, then realpath) and vault dir
    /// (0700), then apply the directory permission checks. Returns
    /// (root, vault_dir, key_path) with canonical root.
    fn ensure_dirs(&self) -> Result<(PathBuf, PathBuf, PathBuf), KeyStoreError> {
        let vault_dir_src = self
            .path
            .parent()
            .map(|p| p.to_path_buf())
            .unwrap_or_else(|| PathBuf::from("."));
        let root_src = vault_dir_src
            .parent()
            .map(|p| p.to_path_buf())
            .unwrap_or_else(|| PathBuf::from("."));
        self.ensure_dir_0700(&root_src)?;
        let root = std::fs::canonicalize(&root_src).map_err(|e| self.invalid(e.to_string()))?;
        let vault_dir = match vault_dir_src.file_name() {
            Some(name) => root.join(name),
            None => std::fs::canonicalize(&vault_dir_src).unwrap_or_else(|_| root.clone()),
        };
        self.ensure_dir_0700(&vault_dir)?;
        self.check_dir(&root, 0o022)?;
        self.check_dir(&vault_dir, 0o077)?;
        let key_path = vault_dir.join(
            self.path
                .file_name()
                .unwrap_or_else(|| std::ffi::OsStr::new("master-key")),
        );
        Ok((root, vault_dir, key_path))
    }

    /// Hardened read of the key file (upstream inner `read()`).
    fn read_key_file(&self, root: &Path, vault_dir: &Path, key_path: &Path) -> KeyRead {
        use std::io::Read as _;
        use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
        let mut options = std::fs::OpenOptions::new();
        options
            .read(true)
            .custom_flags(libc::O_RDONLY | libc::O_NOFOLLOW | libc::O_NONBLOCK);
        let mut file = match options.open(key_path) {
            Ok(file) => file,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return KeyRead::Missing,
            Err(e) if e.raw_os_error() == Some(libc::ELOOP) => {
                return KeyRead::Failed(self.unsafe_file());
            }
            Err(e) => return KeyRead::Failed(self.invalid(e.to_string())),
        };
        let meta = match file.metadata() {
            Ok(meta) => meta,
            Err(e) => return KeyRead::Failed(self.invalid(e.to_string())),
        };
        let current = match std::fs::symlink_metadata(key_path) {
            Ok(meta) => meta,
            Err(e) => return KeyRead::Failed(self.invalid(e.to_string())),
        };
        let uid = unsafe { libc::getuid() };
        if !meta.is_file()
            || !current.is_file()
            || meta.dev() != current.dev()
            || meta.ino() != current.ino()
            || meta.uid() != uid
            || meta.mode() & 0o077 != 0
            || meta.len() > 128
        {
            return KeyRead::Failed(self.unsafe_file());
        }
        // Fsync ancestor directories from the vault dir up to the
        // filesystem root; above the data root, a non-writable
        // ancestor (EACCES/EPERM/EROFS on access) stops the walk.
        for ancestor in vault_dir.ancestors() {
            if ancestor != vault_dir && ancestor != root {
                match self.access_writable(ancestor) {
                    Ok(true) => {}
                    Ok(false) => break,
                    Err(e) => return KeyRead::Failed(e),
                }
            }
            let mut dir_options = std::fs::OpenOptions::new();
            dir_options
                .read(true)
                .custom_flags(libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW);
            let dir_file = match dir_options.open(ancestor) {
                Ok(file) => file,
                Err(e) => return KeyRead::Failed(self.invalid(e.to_string())),
            };
            if let Err(e) = dir_file.sync_all() {
                return KeyRead::Failed(self.invalid(e.to_string()));
            }
        }
        let mut text = String::new();
        if let Err(e) = file.read_to_string(&mut text) {
            return KeyRead::Failed(self.invalid(e.to_string()));
        }
        match parse_credential_key(&text) {
            Ok(key) => KeyRead::Found(key.to_vec()),
            Err(reason) => KeyRead::Failed(KeyStoreError::InvalidKey {
                id: self.id().to_string(),
                reason,
            }),
        }
    }

    /// Create the key file through a unique tmp file (0600, fsynced),
    /// hard-linked into place, then re-read via the hardened path.
    /// Concurrent creators converge: the loser gets AlreadyExists on
    /// the link and re-reads the winner's key.
    fn create_key_file(
        &self,
        root: &Path,
        vault_dir: &Path,
        key_path: &Path,
    ) -> Result<Vec<u8>, KeyStoreError> {
        use std::io::Write as _;
        use std::os::unix::fs::OpenOptionsExt;
        let mut raw = [0u8; 32];
        getrandom::fill(&mut raw).expect("OS randomness for vault key");
        let key_text = B64.encode(raw);
        let tmp_name = format!(
            "{}.{}.tmp",
            key_path
                .file_name()
                .map(|name| name.to_string_lossy().into_owned())
                .unwrap_or_else(|| "master-key".to_string()),
            Uuid::new_v4()
        );
        let tmp_path = vault_dir.join(tmp_name);
        let create_result = {
            let mut options = std::fs::OpenOptions::new();
            options.write(true).create_new(true).mode(0o600);
            match options.open(&tmp_path) {
                Ok(mut file) => file
                    .write_all(key_text.as_bytes())
                    .and_then(|()| file.sync_all()),
                Err(e) => Err(e),
            }
        };
        if let Err(e) = create_result {
            let _ = std::fs::remove_file(&tmp_path);
            return Err(self.invalid(e.to_string()));
        }
        let link_result = std::fs::hard_link(&tmp_path, key_path);
        let _ = std::fs::remove_file(&tmp_path);
        match link_result {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
            Err(e) => return Err(self.invalid(e.to_string())),
        }
        match self.read_key_file(root, vault_dir, key_path) {
            KeyRead::Found(key) => Ok(key),
            KeyRead::Missing => Err(self.invalid("The Vault key file is missing.".to_string())),
            KeyRead::Failed(e) => Err(e),
        }
    }
}

impl CredentialKeyStore for FileKeyStore {
    fn id(&self) -> &str {
        "filesystem"
    }
    fn configured(&self) -> bool {
        true
    }
    #[cfg(not(unix))]
    fn get_key(&self) -> Result<Vec<u8>, KeyStoreError> {
        // Fail closed: without Unix permissions the key file could not
        // be checked, so never read or create one here.
        Err(self.invalid(
            "The filesystem Vault key store needs Unix file permissions; set NOD_VAULT_KEY on this platform.".to_string(),
        ))
    }
    #[cfg(unix)]
    fn get_key(&self) -> Result<Vec<u8>, KeyStoreError> {
        // No in-process dedupe lock: concurrent creators converge via
        // the unique tmp file + hard-link AlreadyExists path and the
        // hardened re-read in `create_key_file`.
        let (root, vault_dir, key_path) = self.ensure_dirs()?;
        match self.read_key_file(&root, &vault_dir, &key_path) {
            KeyRead::Found(key) => Ok(key),
            KeyRead::Failed(error) => Err(error),
            KeyRead::Missing => {
                if !self.can_create {
                    return Err(self.invalid("The Vault key file is missing.".to_string()));
                }
                self.create_key_file(&root, &vault_dir, &key_path)
            }
        }
    }
}

const SEALED_TABLES: [&str; 5] = [
    "vault_entries",
    "vault_cards",
    "vault_app_grants",
    "channel_settings",
    "channel_session_keys",
];

/// Whether any sealed credential exists anywhere (upstream
/// `sealedDataExists`: deliberately not owner-scoped).
pub async fn sealed_data_exists(pool: &PgPool) -> Result<bool, sqlx::Error> {
    for table in SEALED_TABLES {
        let sql_text = format!(
            "SELECT 1 FROM {table} WHERE ciphertext IS NOT NULL AND ciphertext<>'' LIMIT 1"
        );
        let present: Option<i32> = sqlx::query_scalar(sqlx::AssertSqlSafe(sql_text.as_str()))
            .fetch_optional(pool)
            .await
            .unwrap_or(None);
        // Tables channel_settings/channel_session_keys may not exist in
        // older schemas; initialize_database creates all of them, and a
        // missing table simply contributes no rows.
        if present.is_some() {
            return Ok(true);
        }
    }
    Ok(false)
}

fn login_binding(owner_id: &str, origin: &str, id: &str) -> Vec<String> {
    vec![
        "nod-vault-v1".to_string(),
        owner_id.to_string(),
        origin.to_string(),
        id.to_string(),
    ]
}

fn credential_json(username: &str, password: &str, authenticator: Option<&str>) -> String {
    // Key order matches upstream JSON.stringify of the literal:
    // {username, password[, authenticator]}.
    let mut out = format!(
        "{{\"username\":{},\"password\":{}}}",
        serde_json::to_string(username).expect("string serializes"),
        serde_json::to_string(password).expect("string serializes"),
    );
    out.pop();
    if let Some(secret) = authenticator.filter(|s| !s.is_empty()) {
        out.push_str(&format!(
            ",\"authenticator\":{}",
            serde_json::to_string(secret).expect("string serializes")
        ));
    }
    out.push('}');
    out
}

/// The binding a stored row was sealed under. A column that cannot be read is
/// an error: an empty value would make the right key look wrong.
fn sealed_row_binding(
    table: &str,
    row: &sqlx::postgres::PgRow,
) -> Result<Vec<String>, sqlx::Error> {
    let owner: String = row.try_get("owner_id")?;
    Ok(match table {
        "vault_cards" => card_binding(&owner, row.try_get("id")?),
        // Unlike the other tables, grants have a UUID key.
        "vault_app_grants" => grant_binding(&owner, &row.try_get::<Uuid, _>("id")?.to_string()),
        "channel_settings" => vec![
            "nod-channel-settings-v1".into(),
            owner,
            row.try_get("provider")?,
        ],
        "channel_session_keys" => vec![
            "nod".into(),
            "channel-session".into(),
            owner,
            "whatsapp".into(),
            row.try_get("slot")?,
        ],
        _ => login_binding(&owner, row.try_get("origin")?, row.try_get("id")?),
    })
}

/// Verify a candidate master key against stored data, mirroring
/// upstream `verifyKey` including silent rotation when no sealed data
/// exists yet.
pub async fn verify_key(pool: &PgPool, owner_id: &str, key: &[u8; 32]) -> Result<(), String> {
    let mut tx = pool.begin().await.map_err(|e| e.to_string())?;
    sqlx::query("SELECT pg_advisory_xact_lock(hashtext($1))")
        .bind(format!("nod-vault-key:{owner_id}"))
        .execute(tx.as_mut())
        .await
        .map_err(|e| e.to_string())?;
    let binding = login_binding(owner_id, KEY_CHECK_ORIGIN, KEY_CHECK_ID);
    let row: Option<String> =
        sqlx::query_scalar("SELECT ciphertext FROM vault_key_check WHERE owner_id=$1")
            .bind(owner_id)
            .fetch_optional(tx.as_mut())
            .await
            .map_err(|e| e.to_string())?;
    match &row {
        Some(ciphertext) => {
            if open_text(key, &binding, ciphertext).is_ok() {
                return Ok(());
            }
            let sealed = sealed_data_exists_tx(&mut tx).await?;
            if sealed {
                return Err("The Vault key does not match.".to_string());
            }
            // No sealed data: fall through and rotate the key-check row.
        }
        None => {
            if sealed_data_exists_tx(&mut tx).await? {
                let mut verified = false;
                for table in SEALED_TABLES {
                    let sql_text = format!(
                        "SELECT * FROM {table} WHERE ciphertext IS NOT NULL AND ciphertext<>''"
                    );
                    let rows = sqlx::query(sqlx::AssertSqlSafe(sql_text.as_str()))
                        .fetch_all(tx.as_mut())
                        .await
                        .unwrap_or_default();
                    for entry in &rows {
                        let associated =
                            sealed_row_binding(table, entry).map_err(|error| error.to_string())?;
                        let ciphertext: String = entry
                            .try_get("ciphertext")
                            .map_err(|error| error.to_string())?;
                        if open_bytes(key, &associated, &ciphertext).is_ok() {
                            verified = true;
                        }
                    }
                }
                if !verified {
                    return Err("The Vault key does not match existing data.".to_string());
                }
            }
        }
    }
    let sealed = seal_text(key, &binding, &credential_json("", "", None));
    sqlx::query(
        "INSERT INTO vault_key_check(owner_id,ciphertext) VALUES($1,$2) \
         ON CONFLICT(owner_id) DO UPDATE SET ciphertext=excluded.ciphertext",
    )
    .bind(owner_id)
    .bind(sealed)
    .execute(tx.as_mut())
    .await
    .map_err(|e| e.to_string())?;
    tx.commit().await.map_err(|e| e.to_string())?;
    Ok(())
}

async fn sealed_data_exists_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
) -> Result<bool, String> {
    for table in SEALED_TABLES {
        let sql_text = format!(
            "SELECT 1 FROM {table} WHERE ciphertext IS NOT NULL AND ciphertext<>'' LIMIT 1"
        );
        let present: Option<i32> = sqlx::query_scalar(sqlx::AssertSqlSafe(sql_text.as_str()))
            .fetch_optional(tx.as_mut())
            .await
            .unwrap_or(None);
        if present.is_some() {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Hand-rolled HMAC-SHA256 (no `hmac` crate dependency; shared by
/// the trace pseudonymizer and the chat-verification fingerprint).
pub(crate) fn hmac_sha256(key: &[u8], message: &[u8]) -> Vec<u8> {
    let mut block = [0u8; 64];
    if key.len() > 64 {
        let hashed = Sha256::digest(key);
        block[..32].copy_from_slice(&hashed);
    } else {
        block[..key.len()].copy_from_slice(key);
    }
    let mut inner: Vec<u8> = block.iter().map(|b| b ^ 0x36).collect();
    inner.extend_from_slice(message);
    let inner_hash = Sha256::digest(&inner);
    let mut outer: Vec<u8> = block.iter().map(|b| b ^ 0x5c).collect();
    outer.extend_from_slice(&inner_hash);
    Sha256::digest(&outer).to_vec()
}

/// Key store wrapper that verifies the key once (upstream
/// `checkedKeyStore`); failures reset the cache so a corrected key
/// file is picked up without restart.
pub struct CheckedKeyStore {
    inner: Arc<dyn CredentialKeyStore>,
    pool: PgPool,
    owner_id: String,
    verified: tokio::sync::Mutex<Option<[u8; 32]>>,
}

impl CheckedKeyStore {
    pub fn new(inner: Arc<dyn CredentialKeyStore>, pool: PgPool, owner_id: String) -> Self {
        Self {
            inner,
            pool,
            owner_id,
            verified: tokio::sync::Mutex::new(None),
        }
    }

    pub async fn get_key(&self) -> Result<[u8; 32], String> {
        let mut guard = self.verified.lock().await;
        if let Some(key) = *guard {
            return Ok(key);
        }
        let raw = self.inner.get_key().map_err(|error| match &error {
            KeyStoreError::NotConfigured { .. } => {
                "The credential key is not configured.".to_string()
            }
            KeyStoreError::InvalidKey { reason, .. } => reason.clone(),
        })?;
        let mut key = [0u8; 32];
        if raw.len() != 32 {
            return Err("Invalid credential key.".to_string());
        }
        key.copy_from_slice(&raw);
        verify_key(&self.pool, &self.owner_id, &key).await?;
        *guard = Some(key);
        Ok(key)
    }
}

// ---------------------------------------------------------------------------
// Entries and cards service (vault.ts createVault, owner-facing half).
// The browser sign-in/payment entry half (fill/enter) lands with the
// computer-use port in Phase 4; it shares this module's primitives.
// ---------------------------------------------------------------------------

pub fn iso_millis(value: OffsetDateTime) -> String {
    let format = time::macros::format_description!(
        "[year]-[month]-[day]T[hour]:[minute]:[second].[subsecond digits:3]Z"
    );
    value
        .to_offset(time::UtcOffset::UTC)
        .format(&format)
        .unwrap_or_default()
}

pub fn loopback_host(hostname: &str) -> bool {
    matches!(hostname, "localhost" | "127.0.0.1" | "[::1]" | "::1")
}

fn parse_credential_url(value: &str) -> Result<Url, VaultError> {
    let url = Url::parse(value).map_err(|_| {
        VaultError::bad_request(
            "The website address is not valid. Enter a URL such as https://example.com.",
        )
    })?;
    let https = url.scheme() == "https";
    let http_loopback = url.scheme() == "http" && loopback_host(url.host_str().unwrap_or(""));
    if !https && !http_loopback {
        return Err(VaultError::bad_request(
            "This website address needs HTTPS. Use an address that starts with https://, such as https://example.com.",
        ));
    }
    if !url.username().is_empty() || url.password().is_some() {
        return Err(VaultError::bad_request(
            "Remove the username and password from the website address. Enter them in the login fields.",
        ));
    }
    Ok(url)
}

/// Origin-only normalization (upstream `credentialOrigin`).
pub fn credential_origin(value: &str) -> Result<String, VaultError> {
    let url = parse_credential_url(value)?;
    if url.path() != "/" || url.query().is_some() || url.fragment().is_some() {
        return Err(VaultError::bad_request(
            "Use only the website origin, such as https://example.com. Remove the path, query, and fragment.",
        ));
    }
    Ok(url.origin().ascii_serialization())
}

static PSL: std::sync::LazyLock<publicsuffix::List> = std::sync::LazyLock::new(|| {
    include_str!("../assets/public_suffix_list.dat")
        .parse()
        .expect("vendored public suffix list parses")
});

fn registrable_domain(host: &str) -> bool {
    if loopback_host(host) || host.is_empty() {
        return false;
    }
    match PSL.domain(host.to_lowercase().as_bytes()) {
        Some(domain) => {
            std::str::from_utf8(domain.as_bytes()).ok() == Some(host.to_lowercase().as_str())
        }
        None => false,
    }
}

/// Origin plus its www/apex twin when the host is a registrable
/// ICANN/private domain (upstream `credentialOrigins` via tldts).
pub fn credential_origins(value: &str) -> Result<Vec<String>, VaultError> {
    let origin = credential_origin(value)?;
    let url = Url::parse(&origin).expect("origin parses");
    let host = url.host_str().unwrap_or("").to_string();
    let bare = host.strip_prefix("www.").unwrap_or(&host).to_string();
    let registrable = registrable_domain(&bare);
    if !registrable {
        return Ok(vec![origin]);
    }
    let mut twin = url.clone();
    let twin_host = if host == bare {
        format!("www.{host}")
    } else {
        bare.clone()
    };
    twin.set_host(Some(&twin_host)).map_err(|_| {
        VaultError::bad_request(
            "The website address is not valid. Enter a URL such as https://example.com.",
        )
    })?;
    Ok(vec![origin, twin.origin().ascii_serialization()])
}

fn saved_credential_origin(value: &str) -> Result<String, VaultError> {
    let trimmed = value.trim();
    let has_scheme = trimmed.len() >= 3
        && trimmed.as_bytes()[0].is_ascii_alphabetic()
        && trimmed.find("://").is_some_and(|i| {
            trimmed[..i]
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'-' | b'.'))
        });
    let target = if has_scheme {
        trimmed.to_string()
    } else {
        format!("https://{trimmed}")
    };
    Ok(parse_credential_url(&target)?
        .origin()
        .ascii_serialization())
}

fn require_full_host(origin: &str) -> Result<(), VaultError> {
    let origin = saved_credential_origin(origin)?;
    let url = Url::parse(&origin).expect("origin parses");
    let hostname = url.host_str().unwrap_or("");
    let dotted = hostname.matches('.').count() >= 1
        && hostname.split('.').filter(|part| !part.is_empty()).count() >= 2;
    if !loopback_host(hostname) && !dotted {
        return Err(VaultError::bad_request(
            "The website domain is incomplete. Enter the full domain, such as example.com.",
        ));
    }
    Ok(())
}

const BASE32_ALPHABET: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZ234567";

fn base32_secret(text: &str) -> Option<String> {
    let secret: String = text
        .replace([' ', '-'], "")
        .trim_end_matches('=')
        .to_uppercase();
    let valid_len = [0usize, 2, 4, 5, 7].contains(&(secret.len() % 8));
    if secret.len() < 16
        || secret.len() > 256
        || !valid_len
        || !secret.bytes().all(|b| BASE32_ALPHABET.contains(&b))
    {
        return None;
    }
    Some(secret)
}

/// Normalize an authenticator setup key or otpauth URL to upstream's
/// canonical otpauth string (shared/authenticator-key.ts).
pub fn authenticator_key(value: &str) -> Option<String> {
    let text = value.trim();
    let canonical = |secret: &str, algorithm: &str, digits: u32, period: u32| {
        format!(
            "otpauth://totp/?secret={secret}&algorithm={algorithm}&digits={digits}&period={period}"
        )
    };
    if !text.to_lowercase().starts_with("otpauth://") {
        let secret = base32_secret(text)?;
        return Some(canonical(&secret, "SHA1", 6, 30));
    }
    let url = Url::parse(text).ok()?;
    if url.host_str().map(str::to_lowercase).as_deref() != Some("totp") {
        return None;
    }
    let get = |name: &str| {
        url.query_pairs()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v.into_owned())
    };
    let secret = base32_secret(&get("secret")?)?;
    let algorithm = get("algorithm")
        .unwrap_or_else(|| "SHA1".to_string())
        .to_uppercase();
    if !["SHA1", "SHA256", "SHA512"].contains(&algorithm.as_str()) {
        return None;
    }
    let digits: i64 = get("digits").and_then(|v| v.parse().ok()).unwrap_or(6);
    let period: i64 = get("period").and_then(|v| v.parse().ok()).unwrap_or(30);
    if ![6, 7, 8].contains(&digits) || !(1..=300).contains(&period) {
        return None;
    }
    Some(canonical(&secret, &algorithm, digits as u32, period as u32))
}

fn saved_authenticator(value: Option<&str>) -> Result<Option<String>, VaultError> {
    match value {
        Some(text) if !text.trim().is_empty() => authenticator_key(text).map(Some).ok_or_else(|| {
            VaultError::bad_request(
                "The authenticator key is not valid. Paste the setup key or otpauth:// link from the website.",
            )
        }),
        _ => Ok(None),
    }
}

#[derive(Debug, Clone)]
pub struct LoginSecret {
    pub username: String,
    pub password: String,
    pub authenticator: Option<String>,
}

fn open_credential(
    key: &[u8; 32],
    owner_id: &str,
    origin: &str,
    id: &str,
    ciphertext: &str,
) -> Result<LoginSecret, String> {
    let text = open_text(key, &login_binding(owner_id, origin, id), ciphertext)?;
    let value: serde_json::Value =
        serde_json::from_str(&text).map_err(|_| "Invalid encrypted value.".to_string())?;
    let object = value
        .as_object()
        .ok_or_else(|| "Invalid encrypted value.".to_string())?;
    if object
        .keys()
        .any(|k| !["username", "password", "authenticator"].contains(&k.as_str()))
    {
        return Err("Invalid encrypted value.".to_string());
    }
    let username = object
        .get("username")
        .and_then(|v| v.as_str())
        .ok_or_else(|| "Invalid encrypted value.".to_string())?
        .to_string();
    let password = object
        .get("password")
        .and_then(|v| v.as_str())
        .ok_or_else(|| "Invalid encrypted value.".to_string())?
        .to_string();
    let authenticator = object
        .get("authenticator")
        .and_then(|v| v.as_str())
        .map(str::to_string);
    Ok(LoginSecret {
        username,
        password,
        authenticator,
    })
}

fn seal_credential(
    key: &[u8; 32],
    owner_id: &str,
    origin: &str,
    id: &str,
    secret: &LoginSecret,
) -> String {
    seal_text(
        key,
        &login_binding(owner_id, origin, id),
        &credential_json(
            &secret.username,
            &secret.password,
            secret.authenticator.as_deref(),
        ),
    )
}

fn card_binding(owner_id: &str, id: &str) -> Vec<String> {
    vec![
        "nod-vault-card-v1".to_string(),
        owner_id.to_string(),
        id.to_string(),
    ]
}

#[derive(Debug, Clone)]
pub struct CardSecret {
    pub cardholder: String,
    pub card_number: String,
    pub expiry_month: i32,
    pub expiry_year: i32,
}

fn card_secret_json(secret: &CardSecret) -> String {
    format!(
        "{{\"cardholder\":{},\"cardNumber\":{},\"expiryMonth\":{},\"expiryYear\":{}}}",
        serde_json::to_string(&secret.cardholder).expect("string serializes"),
        serde_json::to_string(&secret.card_number).expect("string serializes"),
        secret.expiry_month,
        secret.expiry_year,
    )
}

fn open_card(
    key: &[u8; 32],
    owner_id: &str,
    id: &str,
    ciphertext: &str,
) -> Result<CardSecret, VaultError> {
    let fail = || VaultError::new(500, "This saved card could not be opened.");
    let text = open_text(key, &card_binding(owner_id, id), ciphertext).map_err(|_| fail())?;
    let value: serde_json::Value = serde_json::from_str(&text).map_err(|_| fail())?;
    let cardholder = value
        .get("cardholder")
        .and_then(|v| v.as_str())
        .ok_or_else(fail)?;
    let number = value
        .get("cardNumber")
        .and_then(|v| v.as_str())
        .ok_or_else(fail)?;
    let month = value
        .get("expiryMonth")
        .and_then(|v| v.as_i64())
        .ok_or_else(fail)?;
    let year = value
        .get("expiryYear")
        .and_then(|v| v.as_i64())
        .ok_or_else(fail)?;
    if !(12..=19).contains(&number.len())
        || !number.bytes().all(|b| b.is_ascii_digit())
        || cardholder.trim().is_empty()
        || cardholder.chars().count() > 200
        || !(1..=12).contains(&month)
        || !(2000..=9999).contains(&year)
    {
        return Err(fail());
    }
    Ok(CardSecret {
        cardholder: cardholder.to_string(),
        card_number: number.to_string(),
        expiry_month: month as i32,
        expiry_year: year as i32,
    })
}

fn seal_card(key: &[u8; 32], owner_id: &str, id: &str, secret: &CardSecret) -> String {
    seal_text(key, &card_binding(owner_id, id), &card_secret_json(secret))
}

fn normalized_card_number(value: &str) -> Result<String, VaultError> {
    let invalid = || {
        VaultError::bad_request(
            "The card number is not valid. Check that all digits match your card.",
        )
    };
    if value.is_empty()
        || !value
            .bytes()
            .all(|b| b.is_ascii_digit() || matches!(b, b' ' | b'-'))
    {
        return Err(invalid());
    }
    let number: String = value.chars().filter(|c| c.is_ascii_digit()).collect();
    if !(12..=19).contains(&number.len()) || number.bytes().all(|b| b == number.as_bytes()[0]) {
        return Err(invalid());
    }
    let mut sum = 0i32;
    let mut doubles = false;
    for digit in number.bytes().rev() {
        let mut d = (digit - b'0') as i32;
        if doubles {
            d *= 2;
            if d > 9 {
                d -= 9;
            }
        }
        sum += d;
        doubles = !doubles;
    }
    if sum % 10 != 0 {
        return Err(invalid());
    }
    Ok(number)
}

fn validate_card_expiry(month: i32, year: i32) -> Result<(), VaultError> {
    let now = OffsetDateTime::now_utc();
    let current_year = now.year();
    if year > current_year + 30 {
        return Err(VaultError::bad_request(
            "The expiry year is too far in the future. Enter the year shown on your card.",
        ));
    }
    let current_month = now.month() as i32;
    if year < current_year || (year == current_year && month < current_month) {
        return Err(VaultError::bad_request(
            "This card has expired. Use a card that has not expired.",
        ));
    }
    Ok(())
}

fn card_brand(number: &str) -> &'static str {
    if number.starts_with('4') {
        return "Visa";
    }
    if number.starts_with("34") || number.starts_with("37") {
        return "American Express";
    }
    let prefix4: i32 = number.get(..4).and_then(|p| p.parse().ok()).unwrap_or(0);
    if (51..=55).contains(&(prefix4 / 100)) || (2221..=2720).contains(&prefix4) {
        return "Mastercard";
    }
    let prefix2: i32 = number.get(..2).and_then(|p| p.parse().ok()).unwrap_or(0);
    let prefix3: i32 = number.get(..3).and_then(|p| p.parse().ok()).unwrap_or(0);
    if number.starts_with("6011") || prefix2 == 65 || (644..=649).contains(&prefix3) {
        return "Discover";
    }
    "Card"
}

async fn vault_key(keys: &CheckedKeyStore) -> VaultResult<[u8; 32]> {
    keys.get_key()
        .await
        .map_err(|_| VaultError::unavailable_key())
}

fn field_error() -> VaultError {
    VaultError::bad_request("Check the credential fields.")
}

fn strict_object(body: &serde_json::Value, allowed: &[&str]) -> Result<(), VaultError> {
    let Some(object) = body.as_object() else {
        return Err(field_error());
    };
    if object.keys().any(|k| !allowed.contains(&k.as_str())) {
        return Err(field_error());
    }
    Ok(())
}

fn str_field<'a>(body: &'a serde_json::Value, name: &str) -> Result<&'a str, VaultError> {
    body.get(name)
        .and_then(|v| v.as_str())
        .ok_or_else(field_error)
}

fn trimmed_len(value: &str, min: usize, max: usize) -> bool {
    let trimmed = value.trim();
    trimmed.chars().count() >= min && trimmed.chars().count() <= max
}

fn identifier_label(username: &str) -> &'static str {
    // zod email approximation: one @, dotted domain, no spaces.
    let parts: Vec<&str> = username.split('@').collect();
    let is_email = parts.len() == 2
        && !parts[0].is_empty()
        && !username.contains(|c: char| c.is_whitespace())
        && parts[1].contains('.')
        && parts[1].split('.').all(|p| !p.is_empty());
    if is_email { "Email" } else { "Username" }
}

fn parse_uuid(raw: &str) -> Result<Uuid, VaultError> {
    Uuid::parse_str(raw).map_err(|_| field_error())
}

struct LoginRow {
    id: String,
    label: String,
    origin: String,
    username_hint: String,
    ciphertext: String,
    updated_at: OffsetDateTime,
}

impl LoginRow {
    fn from_row(row: &sqlx::postgres::PgRow) -> Self {
        Self {
            id: row.get("id"),
            label: row.get("label"),
            origin: row.get("origin"),
            username_hint: row.get("username_hint"),
            ciphertext: row.get("ciphertext"),
            updated_at: row.get("updated_at"),
        }
    }
    fn metadata(&self, username: Option<&str>) -> serde_json::Value {
        let mut value = serde_json::json!({
            "kind": "login",
            "id": self.id,
            "label": self.label,
            "origin": self.origin,
            "usernameHint": self.username_hint,
            "updatedAt": iso_millis(self.updated_at),
        });
        if let Some(name) = username {
            value["identifierLabel"] = serde_json::json!(identifier_label(name));
        }
        value
    }
}

struct CardRow {
    id: String,
    label: String,
    brand: String,
    last4: String,
    expiry_month: i32,
    expiry_year: i32,
    ciphertext: String,
    updated_at: OffsetDateTime,
}

impl CardRow {
    fn from_row(row: &sqlx::postgres::PgRow) -> Self {
        Self {
            id: row.get("id"),
            label: row.get("label"),
            brand: row.get("brand"),
            last4: row.get("last4"),
            expiry_month: row.get("expiry_month"),
            expiry_year: row.get("expiry_year"),
            ciphertext: row.get("ciphertext"),
            updated_at: row.get("updated_at"),
        }
    }
    fn metadata(&self) -> serde_json::Value {
        serde_json::json!({
            "kind": "card",
            "id": self.id,
            "label": self.label,
            "brand": self.brand,
            "last4": self.last4,
            "expiryMonth": self.expiry_month,
            "expiryYear": self.expiry_year,
            "updatedAt": iso_millis(self.updated_at),
        })
    }
}

pub async fn list_entries(
    pool: &PgPool,
    keys: &CheckedKeyStore,
    owner_id: &str,
) -> VaultResult<Vec<serde_json::Value>> {
    let login_rows =
        sqlx::query("SELECT * FROM vault_entries WHERE owner_id=$1 ORDER BY updated_at DESC")
            .bind(owner_id)
            .fetch_all(pool)
            .await
            .map_err(|e| VaultError::new(500, &e.to_string()))?;
    let card_rows =
        sqlx::query("SELECT * FROM vault_cards WHERE owner_id=$1 ORDER BY updated_at DESC")
            .bind(owner_id)
            .fetch_all(pool)
            .await
            .map_err(|e| VaultError::new(500, &e.to_string()))?;
    let mut entries: Vec<serde_json::Value> = Vec::new();
    if !login_rows.is_empty() {
        let key = vault_key(keys).await?;
        for row in &login_rows {
            let entry = LoginRow::from_row(row);
            match open_credential(&key, owner_id, &entry.origin, &entry.id, &entry.ciphertext) {
                Ok(secret) => {
                    let mut view = entry.metadata(Some(&secret.username));
                    view["username"] = serde_json::json!(secret.username);
                    entries.push(view);
                }
                Err(_) => {
                    let mut view = entry.metadata(None);
                    view["username"] = serde_json::json!("");
                    view["unreadable"] = serde_json::json!(true);
                    entries.push(view);
                }
            }
        }
    }
    entries.extend(
        card_rows
            .iter()
            .map(|row| CardRow::from_row(row).metadata()),
    );
    entries.sort_by(|a, b| {
        b.get("updatedAt")
            .and_then(|v| v.as_str())
            .cmp(&a.get("updatedAt").and_then(|v| v.as_str()))
    });
    Ok(entries)
}

async fn owned_login(pool: &PgPool, owner_id: &str, id: &str) -> VaultResult<LoginRow> {
    let row = sqlx::query("SELECT * FROM vault_entries WHERE id=$1 AND owner_id=$2")
        .bind(id)
        .bind(owner_id)
        .fetch_optional(pool)
        .await
        .map_err(|e| VaultError::new(500, &e.to_string()))?;
    row.map(|r| LoginRow::from_row(&r))
        .ok_or_else(|| VaultError::new(404, "This saved login could not be found."))
}

async fn owned_card(pool: &PgPool, owner_id: &str, id: &str) -> VaultResult<CardRow> {
    let row = sqlx::query("SELECT * FROM vault_cards WHERE id=$1 AND owner_id=$2")
        .bind(id)
        .bind(owner_id)
        .fetch_optional(pool)
        .await
        .map_err(|e| VaultError::new(500, &e.to_string()))?;
    row.map(|r| CardRow::from_row(&r))
        .ok_or_else(|| VaultError::new(404, "This saved card could not be found."))
}

async fn lock_tx<'a>(
    pool: &'a PgPool,
    key: &str,
) -> Result<sqlx::Transaction<'a, sqlx::Postgres>, VaultError> {
    let mut tx = pool
        .begin()
        .await
        .map_err(|e| VaultError::new(500, &e.to_string()))?;
    sqlx::query("SELECT pg_advisory_xact_lock(hashtext($1))")
        .bind(key)
        .execute(tx.as_mut())
        .await
        .map_err(|e| VaultError::new(500, &e.to_string()))?;
    Ok(tx)
}

#[derive(Debug, Clone)]
pub struct LoginInput {
    pub label: String,
    pub origin: String,
    pub username: String,
    pub password: String,
    pub authenticator_key: Option<String>,
}

fn parse_login_input(
    body: &serde_json::Value,
    require_password: bool,
) -> Result<LoginInput, VaultError> {
    strict_object(
        body,
        &[
            "kind",
            "label",
            "origin",
            "username",
            "password",
            "authenticatorKey",
        ],
    )?;
    if let Some(kind) = body.get("kind")
        && kind.as_str() != Some("login")
    {
        return Err(field_error());
    }
    let label = str_field(body, "label")?.trim().to_string();
    if !trimmed_len(&label, 1, 100) {
        return Err(field_error());
    }
    let origin = str_field(body, "origin")?;
    if origin.chars().count() > 2048 {
        return Err(field_error());
    }
    let username = body
        .get("username")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();
    let password = body
        .get("password")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();
    if require_password && password.is_empty() {
        return Err(field_error());
    }
    if !require_password && username.trim().is_empty() && password.is_empty() {
        return Err(field_error());
    }
    let authenticator_key = match body.get("authenticatorKey") {
        None | Some(serde_json::Value::Null) => None,
        Some(v) => {
            let text = v.as_str().ok_or_else(field_error)?;
            if text.chars().count() > 2048 {
                return Err(field_error());
            }
            Some(text.to_string())
        }
    };
    Ok(LoginInput {
        label,
        origin: origin.to_string(),
        username,
        password,
        authenticator_key,
    })
}

/// Save a login with upstream dedupe: same origin (www-twin aware)
/// and username updates the existing secret instead of duplicating.
pub async fn save_login(
    pool: &PgPool,
    keys: &CheckedKeyStore,
    owner_id: &str,
    input: &LoginInput,
) -> VaultResult<serde_json::Value> {
    let origin = saved_credential_origin(&input.origin)?;
    let authenticator = saved_authenticator(input.authenticator_key.as_deref())?;
    let key = vault_key(keys).await?;
    let mut tx = lock_tx(pool, &format!("nod-vault-items:{owner_id}")).await?;
    let origins = credential_origins(&origin)?;
    let rows = sqlx::query(
        "SELECT * FROM vault_entries WHERE owner_id=$1 AND origin=ANY($2::text[]) FOR UPDATE",
    )
    .bind(owner_id)
    .bind(&origins)
    .fetch_all(tx.as_mut())
    .await
    .map_err(|e| VaultError::new(500, &e.to_string()))?;
    let mut current: Option<(LoginRow, LoginSecret)> = None;
    for row in &rows {
        let candidate = LoginRow::from_row(row);
        if let Ok(secret) = open_credential(
            &key,
            owner_id,
            &candidate.origin,
            &candidate.id,
            &candidate.ciphertext,
        ) && secret.username == input.username
        {
            let prefer = match &current {
                None => true,
                Some((_, existing)) => existing.password.is_empty() && !secret.password.is_empty(),
            };
            if prefer {
                current = Some((candidate, secret));
            }
        }
    }
    if let Some((entry, secret)) = &current {
        let password = if input.password.is_empty() {
            secret.password.clone()
        } else {
            input.password.clone()
        };
        let merged_auth = authenticator
            .clone()
            .or_else(|| secret.authenticator.clone());
        if password == secret.password && merged_auth == secret.authenticator {
            tx.commit()
                .await
                .map_err(|e| VaultError::new(500, &e.to_string()))?;
            return Ok(entry.metadata(Some(&input.username)));
        }
        let sealed = seal_credential(
            &key,
            owner_id,
            &entry.origin,
            &entry.id,
            &LoginSecret {
                username: input.username.clone(),
                password,
                authenticator: merged_auth,
            },
        );
        let updated = sqlx::query(
            "UPDATE vault_entries SET ciphertext=$3,updated_at=now() \
             WHERE id=$1 AND owner_id=$2 AND ciphertext=$4 RETURNING *",
        )
        .bind(&entry.id)
        .bind(owner_id)
        .bind(&sealed)
        .bind(&entry.ciphertext)
        .fetch_optional(tx.as_mut())
        .await
        .map_err(|e| VaultError::new(500, &e.to_string()))?;
        if let Some(row) = updated {
            let view = LoginRow::from_row(&row).metadata(Some(&input.username));
            tx.commit()
                .await
                .map_err(|e| VaultError::new(500, &e.to_string()))?;
            return Ok(view);
        }
    }
    let id = Uuid::new_v4().to_string();
    let sealed = seal_credential(
        &key,
        owner_id,
        &origin,
        &id,
        &LoginSecret {
            username: input.username.clone(),
            password: input.password.clone(),
            authenticator,
        },
    );
    let hint: String = input.username.chars().take(2).collect::<String>()
        + if input.username.is_empty() { "" } else { "…" };
    let row = sqlx::query(
        "INSERT INTO vault_entries (id, owner_id, label, origin, username_hint, ciphertext) \
         VALUES ($1,$2,$3,$4,$5,$6) RETURNING *",
    )
    .bind(&id)
    .bind(owner_id)
    .bind(&input.label)
    .bind(&origin)
    .bind(&hint)
    .bind(sealed)
    .fetch_one(tx.as_mut())
    .await
    .map_err(|e| VaultError::new(500, &e.to_string()))?;
    let view = LoginRow::from_row(&row).metadata(Some(&input.username));
    tx.commit()
        .await
        .map_err(|e| VaultError::new(500, &e.to_string()))?;
    Ok(view)
}

pub async fn update_login(
    pool: &PgPool,
    keys: &CheckedKeyStore,
    owner_id: &str,
    raw_id: &str,
    body: &serde_json::Value,
) -> VaultResult<serde_json::Value> {
    let id = parse_uuid(raw_id)?;
    strict_object(
        body,
        &["kind", "label", "username", "password", "authenticatorKey"],
    )?;
    if let Some(kind) = body.get("kind")
        && kind.as_str() != Some("login")
    {
        return Err(field_error());
    }
    let label = str_field(body, "label")?.trim().to_string();
    if !trimmed_len(&label, 1, 100) {
        return Err(field_error());
    }
    let username = str_field(body, "username")?.to_string();
    let password = body
        .get("password")
        .and_then(|v| v.as_str())
        .map(str::to_string);
    let authenticator_field: Option<Option<String>> = match body.get("authenticatorKey") {
        None => None,
        Some(v) => {
            let text = v.as_str().ok_or_else(field_error)?;
            Some(saved_authenticator(Some(text))?)
        }
    };
    let _ = owned_login(pool, owner_id, &id.to_string()).await?;
    let key = vault_key(keys).await?;
    let mut tx = pool
        .begin()
        .await
        .map_err(|e| VaultError::new(500, &e.to_string()))?;
    let row = sqlx::query("SELECT * FROM vault_entries WHERE id=$1 AND owner_id=$2 FOR UPDATE")
        .bind(id.to_string())
        .bind(owner_id)
        .fetch_optional(tx.as_mut())
        .await
        .map_err(|e| VaultError::new(500, &e.to_string()))?
        .ok_or_else(|| VaultError::new(404, "This saved login could not be found."))?;
    let entry = LoginRow::from_row(&row);
    let secret = open_credential(&key, owner_id, &entry.origin, &entry.id, &entry.ciphertext)
        .map_err(|_| VaultError::new(500, "This saved login could not be opened."))?;
    if username.trim().is_empty()
        && password.as_deref().unwrap_or("").is_empty()
        && secret.password.is_empty()
    {
        return Err(VaultError::bad_request(
            "Add a username, email or password for this login.",
        ));
    }
    let authenticator = match &authenticator_field {
        None => secret.authenticator.clone(),
        Some(value) => value.clone(),
    };
    let sealed = seal_credential(
        &key,
        owner_id,
        &entry.origin,
        &entry.id,
        &LoginSecret {
            username: username.clone(),
            password: password
                .clone()
                .filter(|p| !p.is_empty())
                .unwrap_or_else(|| secret.password.clone()),
            authenticator,
        },
    );
    let hint: String =
        username.chars().take(2).collect::<String>() + if username.is_empty() { "" } else { "…" };
    let updated = sqlx::query(
        "UPDATE vault_entries SET label=$3,username_hint=$4,ciphertext=$5,updated_at=now() \
         WHERE id=$1 AND owner_id=$2 RETURNING *",
    )
    .bind(id.to_string())
    .bind(owner_id)
    .bind(&label)
    .bind(&hint)
    .bind(sealed)
    .fetch_one(tx.as_mut())
    .await
    .map_err(|e| VaultError::new(500, &e.to_string()))?;
    let view = LoginRow::from_row(&updated).metadata(Some(&username));
    tx.commit()
        .await
        .map_err(|e| VaultError::new(500, &e.to_string()))?;
    Ok(view)
}

#[derive(Debug, Clone)]
pub struct CardInput {
    pub label: String,
    pub cardholder: String,
    pub expiry_month: i32,
    pub expiry_year: i32,
    pub card_number: Option<String>,
}

fn parse_card_input(
    body: &serde_json::Value,
    require_number: bool,
) -> Result<CardInput, VaultError> {
    strict_object(
        body,
        &[
            "kind",
            "label",
            "cardholder",
            "expiryMonth",
            "expiryYear",
            "cardNumber",
        ],
    )?;
    if body.get("kind").and_then(|v| v.as_str()) != Some("card") {
        return Err(field_error());
    }
    let label = str_field(body, "label")?.trim().to_string();
    let cardholder = str_field(body, "cardholder")?.trim().to_string();
    if !trimmed_len(&label, 1, 100) || !trimmed_len(&cardholder, 1, 200) {
        return Err(field_error());
    }
    let int_field = |name: &str, lo: i64, hi: i64| -> Result<i32, VaultError> {
        let value = body
            .get(name)
            .and_then(|v| v.as_i64())
            .filter(|v| *v >= lo && *v <= hi)
            .ok_or_else(field_error)?;
        Ok(value as i32)
    };
    let expiry_month = int_field("expiryMonth", 1, 12)?;
    let expiry_year = int_field("expiryYear", 2000, 9999)?;
    let card_number = match body.get("cardNumber") {
        None | Some(serde_json::Value::Null) => {
            if require_number {
                return Err(field_error());
            }
            None
        }
        Some(v) => {
            let text = v.as_str().ok_or_else(field_error)?;
            if text.chars().count() > 40 {
                return Err(field_error());
            }
            Some(text.to_string())
        }
    };
    Ok(CardInput {
        label,
        cardholder,
        expiry_month,
        expiry_year,
        card_number,
    })
}

pub async fn save_card(
    pool: &PgPool,
    keys: &CheckedKeyStore,
    owner_id: &str,
    body: &serde_json::Value,
) -> VaultResult<serde_json::Value> {
    let input = parse_card_input(body, true)?;
    validate_card_expiry(input.expiry_month, input.expiry_year)?;
    let number = normalized_card_number(input.card_number.as_deref().expect("required"))?;
    let id = Uuid::new_v4().to_string();
    let key = vault_key(keys).await?;
    let sealed = seal_card(
        &key,
        owner_id,
        &id,
        &CardSecret {
            cardholder: input.cardholder.clone(),
            card_number: number.clone(),
            expiry_month: input.expiry_month,
            expiry_year: input.expiry_year,
        },
    );
    let row = sqlx::query(
        "INSERT INTO vault_cards(id,owner_id,label,brand,last4,expiry_month,expiry_year,ciphertext) \
         VALUES($1,$2,$3,$4,$5,$6,$7,$8) RETURNING *",
    )
    .bind(&id)
    .bind(owner_id)
    .bind(&input.label)
    .bind(card_brand(&number))
    .bind(&number[number.len() - 4..])
    .bind(input.expiry_month)
    .bind(input.expiry_year)
    .bind(sealed)
    .fetch_one(pool)
    .await
    .map_err(|e| VaultError::new(500, &e.to_string()))?;
    Ok(CardRow::from_row(&row).metadata())
}

pub async fn update_card(
    pool: &PgPool,
    keys: &CheckedKeyStore,
    owner_id: &str,
    raw_id: &str,
    body: &serde_json::Value,
) -> VaultResult<serde_json::Value> {
    let id = parse_uuid(raw_id)?;
    let input = parse_card_input(body, false)?;
    validate_card_expiry(input.expiry_month, input.expiry_year)?;
    let replacement = match &input.card_number {
        Some(text) => Some(normalized_card_number(text)?),
        None => None,
    };
    let _ = owned_card(pool, owner_id, &id.to_string()).await?;
    let key = vault_key(keys).await?;
    let mut tx = pool
        .begin()
        .await
        .map_err(|e| VaultError::new(500, &e.to_string()))?;
    let row = sqlx::query("SELECT * FROM vault_cards WHERE id=$1 AND owner_id=$2 FOR UPDATE")
        .bind(id.to_string())
        .bind(owner_id)
        .fetch_optional(tx.as_mut())
        .await
        .map_err(|e| VaultError::new(500, &e.to_string()))?
        .ok_or_else(|| VaultError::new(404, "This saved card could not be found."))?;
    let entry = CardRow::from_row(&row);
    let secret = open_card(&key, owner_id, &entry.id, &entry.ciphertext)?;
    let number = replacement.unwrap_or_else(|| secret.card_number.clone());
    let sealed = seal_card(
        &key,
        owner_id,
        &entry.id,
        &CardSecret {
            cardholder: input.cardholder.clone(),
            card_number: number.clone(),
            expiry_month: input.expiry_month,
            expiry_year: input.expiry_year,
        },
    );
    let updated = sqlx::query(
        "UPDATE vault_cards SET label=$3,brand=$4,last4=$5,expiry_month=$6,expiry_year=$7,ciphertext=$8,updated_at=now() \
         WHERE id=$1 AND owner_id=$2 RETURNING *",
    )
    .bind(id.to_string())
    .bind(owner_id)
    .bind(&input.label)
    .bind(card_brand(&number))
    .bind(&number[number.len() - 4..])
    .bind(input.expiry_month)
    .bind(input.expiry_year)
    .bind(sealed)
    .fetch_one(tx.as_mut())
    .await
    .map_err(|e| VaultError::new(500, &e.to_string()))?;
    let view = CardRow::from_row(&updated).metadata();
    tx.commit()
        .await
        .map_err(|e| VaultError::new(500, &e.to_string()))?;
    Ok(view)
}

pub async fn delete_entry(pool: &PgPool, owner_id: &str, raw_id: &str) -> VaultResult<()> {
    let id = parse_uuid(raw_id)?;
    sqlx::query(
        "WITH login AS (DELETE FROM vault_entries WHERE id=$1 AND owner_id=$2 RETURNING id), \
         card AS (DELETE FROM vault_cards WHERE id=$1 AND owner_id=$2 RETURNING id) \
         SELECT 1 FROM login UNION ALL SELECT 1 FROM card",
    )
    .bind(id.to_string())
    .bind(owner_id)
    .fetch_all(pool)
    .await
    .map_err(|e| VaultError::new(500, &e.to_string()))?;
    Ok(())
}

/// Owner reveal details: login details or card details (with holder).
/// The upstream `onOwnerUse` audit hook lands with the ledger slice.
pub async fn entry_details(
    pool: &PgPool,
    keys: &CheckedKeyStore,
    owner_id: &str,
    raw_id: &str,
) -> VaultResult<serde_json::Value> {
    let id = parse_uuid(raw_id)?;
    let id_str = id.to_string();
    if let Ok(card) = owned_card(pool, owner_id, &id_str).await {
        let key = vault_key(keys).await?;
        let secret = open_card(&key, owner_id, &card.id, &card.ciphertext)?;
        let mut view = card.metadata();
        view["cardholder"] = serde_json::json!(secret.cardholder);
        return Ok(view);
    }
    let entry = owned_login(pool, owner_id, &id_str).await?;
    let key = vault_key(keys).await?;
    let secret = open_credential(&key, owner_id, &entry.origin, &entry.id, &entry.ciphertext)
        .map_err(|_| VaultError::new(500, "This saved login could not be opened."))?;
    let mut view = entry.metadata(Some(&secret.username));
    view["username"] = serde_json::json!(secret.username);
    view["hasPassword"] = serde_json::json!(!secret.password.is_empty());
    view["hasAuthenticator"] = serde_json::json!(secret.authenticator.is_some());
    Ok(view)
}

pub async fn entry_password(
    pool: &PgPool,
    keys: &CheckedKeyStore,
    owner_id: &str,
    raw_id: &str,
) -> VaultResult<String> {
    let id = parse_uuid(raw_id)?;
    let entry = owned_login(pool, owner_id, &id.to_string()).await?;
    let key = vault_key(keys).await?;
    let secret = open_credential(&key, owner_id, &entry.origin, &entry.id, &entry.ciphertext)
        .map_err(|_| VaultError::new(500, "This saved login could not be opened."))?;
    Ok(secret.password)
}

pub async fn entry_card_number(
    pool: &PgPool,
    keys: &CheckedKeyStore,
    owner_id: &str,
    raw_id: &str,
) -> VaultResult<String> {
    let id = parse_uuid(raw_id)?;
    let card = owned_card(pool, owner_id, &id.to_string()).await?;
    let key = vault_key(keys).await?;
    Ok(open_card(&key, owner_id, &card.id, &card.ciphertext)?.card_number)
}

/// Card facts safe to show the model (upstream `VaultPaymentCard`).
#[derive(Debug, Clone)]
pub struct PaymentCardInfo {
    pub id: String,
    pub version: String,
    pub label: String,
    pub brand: String,
    pub last4: String,
}

/// Card version binding (upstream vault.ts cardVersion): sha256 hex
/// of the stored ciphertext.
pub fn card_version(ciphertext: &str) -> String {
    use sha2::{Digest, Sha256};
    let digest = Sha256::digest(ciphertext.as_bytes());
    digest.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// Decryptable cards for payment selection, newest first; cards that
/// cannot be opened are skipped (vault.ts paymentCards).
pub async fn payment_cards(
    pool: &PgPool,
    keys: &CheckedKeyStore,
    owner_id: &str,
) -> VaultResult<Vec<PaymentCardInfo>> {
    let rows = sqlx::query("SELECT * FROM vault_cards WHERE owner_id=$1 ORDER BY updated_at DESC")
        .bind(owner_id)
        .fetch_all(pool)
        .await
        .map_err(|e| VaultError::new(500, &e.to_string()))?;
    if rows.is_empty() {
        return Ok(Vec::new());
    }
    let key = vault_key(keys).await?;
    let mut cards = Vec::new();
    for row in &rows {
        let entry = CardRow::from_row(row);
        if open_card(&key, owner_id, &entry.id, &entry.ciphertext).is_ok() {
            cards.push(PaymentCardInfo {
                version: card_version(&entry.ciphertext),
                id: entry.id,
                label: entry.label,
                brand: entry.brand,
                last4: entry.last4,
            });
        }
    }
    Ok(cards)
}

/// Load and decrypt one card inside a transaction, enforcing the
/// version bound at request time (vault.ts paymentCard).
pub async fn payment_card_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    keys: &CheckedKeyStore,
    owner_id: &str,
    id: &str,
    version: Option<&str>,
) -> VaultResult<CardSecret> {
    let row = sqlx::query("SELECT * FROM vault_cards WHERE id=$1 AND owner_id=$2")
        .bind(id)
        .bind(owner_id)
        .fetch_optional(tx.as_mut())
        .await
        .map_err(|e| VaultError::new(500, &e.to_string()))?
        .ok_or_else(|| VaultError::new(404, "This saved card could not be found."))?;
    let entry = CardRow::from_row(&row);
    if let Some(version) = version
        && card_version(&entry.ciphertext) != version
    {
        return Err(VaultError::new(
            409,
            "This card changed. Request a fresh payment approval.",
        ));
    }
    let key = vault_key(keys).await?;
    open_card(&key, owner_id, &entry.id, &entry.ciphertext)
}

pub async fn import_logins(
    pool: &PgPool,
    keys: &CheckedKeyStore,
    owner_id: &str,
    body: &serde_json::Value,
) -> VaultResult<serde_json::Value> {
    strict_object(body, &["logins"])?;
    let logins = body
        .get("logins")
        .and_then(|v| v.as_array())
        .filter(|items| !items.is_empty())
        .ok_or_else(field_error)?;
    let key = vault_key(keys).await?;
    let mut imported = 0i64;
    let mut existing = 0i64;
    let mut skipped = 0i64;
    let mut authenticator_keys = 0i64;
    let mut tx = lock_tx(pool, &format!("nod-vault-items:{owner_id}")).await?;
    let rows = sqlx::query("SELECT * FROM vault_entries WHERE owner_id=$1 FOR UPDATE")
        .bind(owner_id)
        .fetch_all(tx.as_mut())
        .await
        .map_err(|e| VaultError::new(500, &e.to_string()))?;
    // (origin, username) -> (id, origin, secret)
    let mut known: std::collections::HashMap<(String, String), (String, String, LoginSecret)> =
        std::collections::HashMap::new();
    for row in &rows {
        let entry = LoginRow::from_row(row);
        if let Ok(secret) =
            open_credential(&key, owner_id, &entry.origin, &entry.id, &entry.ciphertext)
        {
            known.insert(
                (entry.origin.clone(), secret.username.clone()),
                (entry.id.clone(), entry.origin.clone(), secret),
            );
        }
    }
    for item in logins.clone() {
        let parsed = (|| -> Result<LoginInput, VaultError> {
            strict_object(
                &item,
                &[
                    "label",
                    "origin",
                    "username",
                    "password",
                    "authenticatorKey",
                ],
            )?;
            let origin_text = str_field(&item, "origin")?;
            if origin_text.chars().count() > 2048 {
                return Err(field_error());
            }
            let label = item
                .get("label")
                .and_then(|v| v.as_str())
                .ok_or_else(field_error)?;
            let username = item
                .get("username")
                .and_then(|v| v.as_str())
                .ok_or_else(field_error)?;
            let password = item
                .get("password")
                .and_then(|v| v.as_str())
                .filter(|p| !p.is_empty())
                .ok_or_else(field_error)?;
            let authenticator_key = match item.get("authenticatorKey") {
                None | Some(serde_json::Value::Null) => None,
                Some(v) => Some(v.as_str().ok_or_else(field_error)?.to_string()),
            };
            Ok(LoginInput {
                label: label.to_string(),
                origin: origin_text.to_string(),
                username: username.to_string(),
                password: password.to_string(),
                authenticator_key,
            })
        })();
        let login = match parsed {
            Ok(login) => login,
            Err(_) => {
                skipped += 1;
                continue;
            }
        };
        let origin = match credential_origin(&login.origin)
            .and_then(|o| require_full_host(&o).map(|()| o))
            .and_then(|o| saved_authenticator(login.authenticator_key.as_deref()).map(|a| (o, a)))
        {
            Ok(pair) => pair,
            Err(_) => {
                skipped += 1;
                continue;
            }
        };
        let (origin, authenticator) = origin;
        let account = (origin.clone(), login.username.clone());
        if let Some((entry_id, entry_origin, secret)) = known.get(&account).cloned() {
            existing += 1;
            if authenticator.is_some() && secret.authenticator.is_none() {
                let mut updated_secret = secret.clone();
                updated_secret.authenticator = authenticator.clone();
                sqlx::query(
                    "UPDATE vault_entries SET ciphertext=$3,updated_at=now() WHERE id=$1 AND owner_id=$2",
                )
                .bind(&entry_id)
                .bind(owner_id)
                .bind(seal_credential(&key, owner_id, &entry_origin, &entry_id, &updated_secret))
                .execute(tx.as_mut())
                .await
                .map_err(|e| VaultError::new(500, &e.to_string()))?;
                known.insert(account, (entry_id, entry_origin, updated_secret));
                authenticator_keys += 1;
            }
            continue;
        }
        let id = Uuid::new_v4().to_string();
        let label = if login.label.trim().is_empty() {
            Url::parse(&origin)
                .ok()
                .and_then(|u| {
                    u.host_str()
                        .map(|h| h.strip_prefix("www.").unwrap_or(h).to_string())
                })
                .unwrap_or_default()
        } else {
            login.label.clone()
        };
        let label: String = label.chars().take(100).collect();
        let hint: String = login.username.chars().take(2).collect::<String>()
            + if login.username.is_empty() { "" } else { "…" };
        let secret = LoginSecret {
            username: login.username.clone(),
            password: login.password.clone(),
            authenticator: authenticator.clone(),
        };
        sqlx::query(
            "INSERT INTO vault_entries (id, owner_id, label, origin, username_hint, ciphertext) \
             VALUES ($1,$2,$3,$4,$5,$6)",
        )
        .bind(&id)
        .bind(owner_id)
        .bind(&label)
        .bind(&origin)
        .bind(&hint)
        .bind(seal_credential(&key, owner_id, &origin, &id, &secret))
        .execute(tx.as_mut())
        .await
        .map_err(|e| VaultError::new(500, &e.to_string()))?;
        known.insert(account, (id, origin, secret));
        imported += 1;
        if authenticator.is_some() {
            authenticator_keys += 1;
        }
    }
    tx.commit()
        .await
        .map_err(|e| VaultError::new(500, &e.to_string()))?;
    Ok(serde_json::json!({
        "imported": imported,
        "existing": existing,
        "skipped": skipped,
        "authenticatorKeys": authenticator_keys,
    }))
}

// ---------------------------------------------------------------------------
// App grants (vault-app-grants.ts): sealed JSON/string values keyed by
// id, used for model credentials and discovered-connection tokens.
// ---------------------------------------------------------------------------

fn grant_binding(owner_id: &str, id: &str) -> Vec<String> {
    vec![
        "nod-app-grant-v1".to_string(),
        owner_id.to_string(),
        id.to_string(),
    ]
}

pub async fn grant_put(
    pool: &PgPool,
    keys: &CheckedKeyStore,
    owner_id: &str,
    id: &str,
    value: &str,
) -> VaultResult<()> {
    let mut conn = pool
        .acquire()
        .await
        .map_err(|e| VaultError::new(500, &e.to_string()))?;
    grant_put_on(&mut conn, keys, owner_id, id, value).await
}

pub async fn grant_put_on(
    conn: &mut sqlx::PgConnection,
    keys: &CheckedKeyStore,
    owner_id: &str,
    id: &str,
    value: &str,
) -> VaultResult<()> {
    // Upstream `put` defaults expiresAt to null, so a plain put also
    // clears any existing expiry on conflict.
    grant_put_expiring_on(conn, keys, owner_id, id, value, None).await
}

pub async fn grant_put_expiring(
    pool: &PgPool,
    keys: &CheckedKeyStore,
    owner_id: &str,
    id: &str,
    value: &str,
    expires_at: Option<chrono::DateTime<chrono::Utc>>,
) -> VaultResult<()> {
    let mut conn = pool
        .acquire()
        .await
        .map_err(|e| VaultError::new(500, &e.to_string()))?;
    grant_put_expiring_on(&mut conn, keys, owner_id, id, value, expires_at).await
}

pub async fn grant_put_expiring_on(
    conn: &mut sqlx::PgConnection,
    keys: &CheckedKeyStore,
    owner_id: &str,
    id: &str,
    value: &str,
    expires_at: Option<chrono::DateTime<chrono::Utc>>,
) -> VaultResult<()> {
    let key = vault_key(keys).await?;
    let sealed = seal_text(&key, &grant_binding(owner_id, id), value);
    // sqlx is built without its chrono feature in this workspace, so
    // convert to the `time` type it encodes for timestamptz.
    let expires_at: Option<OffsetDateTime> = expires_at.map(|dt| match dt.timestamp_nanos_opt() {
        Some(nanos) => OffsetDateTime::UNIX_EPOCH + time::Duration::nanoseconds(nanos),
        None => {
            OffsetDateTime::UNIX_EPOCH
                + time::Duration::seconds(dt.timestamp())
                + time::Duration::nanoseconds(dt.timestamp_subsec_nanos() as i64)
        }
    });
    let affected = sqlx::query(
        "INSERT INTO vault_app_grants(id,owner_id,ciphertext,expires_at) VALUES($1::uuid,$2,$3,$4) \
         ON CONFLICT(id) DO UPDATE SET ciphertext=excluded.ciphertext,version=vault_app_grants.version+1,updated_at=now(),expires_at=excluded.expires_at \
         WHERE vault_app_grants.owner_id=$5 RETURNING id",
    )
    .bind(id)
    .bind(owner_id)
    .bind(&sealed)
    .bind(expires_at)
    .bind(owner_id)
    .fetch_optional(&mut *conn)
    .await
    .map_err(|e| VaultError::new(500, &e.to_string()))?;
    if affected.is_none() {
        return Err(VaultError::new(500, "This app grant is unavailable."));
    }
    Ok(())
}

/// Read a grant, purging it first when expired (upstream read path).
pub async fn grant_read(
    pool: &PgPool,
    keys: &CheckedKeyStore,
    owner_id: &str,
    id: &str,
) -> VaultResult<Option<String>> {
    let mut conn = pool
        .acquire()
        .await
        .map_err(|e| VaultError::new(500, &e.to_string()))?;
    grant_read_on(&mut conn, keys, owner_id, id).await
}

pub async fn grant_read_on(
    conn: &mut sqlx::PgConnection,
    keys: &CheckedKeyStore,
    owner_id: &str,
    id: &str,
) -> VaultResult<Option<String>> {
    Ok(grant_read_versioned_on(conn, keys, owner_id, id)
        .await?
        .map(|(value, _version)| value))
}

pub async fn grant_read_versioned(
    pool: &PgPool,
    keys: &CheckedKeyStore,
    owner_id: &str,
    id: &str,
) -> VaultResult<Option<(String, i32)>> {
    let mut conn = pool
        .acquire()
        .await
        .map_err(|e| VaultError::new(500, &e.to_string()))?;
    grant_read_versioned_on(&mut conn, keys, owner_id, id).await
}

/// Read a grant with its version (upstream `read`), purging it first
/// when expired. An open failure is a 500 "Invalid encrypted value.".
pub async fn grant_read_versioned_on(
    conn: &mut sqlx::PgConnection,
    keys: &CheckedKeyStore,
    owner_id: &str,
    id: &str,
) -> VaultResult<Option<(String, i32)>> {
    let key = vault_key(keys).await?;
    let row = sqlx::query(
        "SELECT ciphertext,version FROM vault_app_grants WHERE id=$1::uuid AND owner_id=$2 AND (expires_at IS NULL OR expires_at>now())",
    )
    .bind(id)
    .bind(owner_id)
    .fetch_optional(&mut *conn)
    .await
    .map_err(|e| VaultError::new(500, &e.to_string()))?;
    let Some(row) = row else {
        let _ = sqlx::query(
            "DELETE FROM vault_app_grants WHERE id=$1::uuid AND owner_id=$2 AND expires_at IS NOT NULL AND expires_at<=now()",
        )
        .bind(id)
        .bind(owner_id)
        .execute(&mut *conn)
        .await;
        return Ok(None);
    };
    let ciphertext: String = row.get("ciphertext");
    let version: i32 = row.get("version");
    let value = open_text(&key, &grant_binding(owner_id, id), &ciphertext)
        .map_err(|_| VaultError::new(500, "Invalid encrypted value."))?;
    Ok(Some((value, version)))
}

pub async fn grant_replace(
    pool: &PgPool,
    keys: &CheckedKeyStore,
    owner_id: &str,
    id: &str,
    version: i32,
    value: &str,
) -> VaultResult<bool> {
    let mut conn = pool
        .acquire()
        .await
        .map_err(|e| VaultError::new(500, &e.to_string()))?;
    grant_replace_on(&mut conn, keys, owner_id, id, version, value).await
}

/// Compare-and-swap a grant at `version` (upstream `replace`): bumps
/// the version and leaves `expires_at` untouched. Returns false when
/// the row, owner, or version does not match.
pub async fn grant_replace_on(
    conn: &mut sqlx::PgConnection,
    keys: &CheckedKeyStore,
    owner_id: &str,
    id: &str,
    version: i32,
    value: &str,
) -> VaultResult<bool> {
    let key = vault_key(keys).await?;
    let sealed = seal_text(&key, &grant_binding(owner_id, id), value);
    let result = sqlx::query(
        "UPDATE vault_app_grants SET ciphertext=$4,version=version+1,updated_at=now() \
         WHERE id=$1::uuid AND owner_id=$2 AND version=$3",
    )
    .bind(id)
    .bind(owner_id)
    .bind(version)
    .bind(&sealed)
    .execute(&mut *conn)
    .await
    .map_err(|e| VaultError::new(500, &e.to_string()))?;
    Ok(result.rows_affected() > 0)
}

pub async fn grant_remove(pool: &PgPool, owner_id: &str, id: &str) -> VaultResult<()> {
    let mut conn = pool
        .acquire()
        .await
        .map_err(|e| VaultError::new(500, &e.to_string()))?;
    grant_remove_on(&mut conn, owner_id, id).await
}

pub async fn grant_remove_on(
    conn: &mut sqlx::PgConnection,
    owner_id: &str,
    id: &str,
) -> VaultResult<()> {
    sqlx::query("DELETE FROM vault_app_grants WHERE id=$1::uuid AND owner_id=$2")
        .bind(id)
        .bind(owner_id)
        .execute(&mut *conn)
        .await
        .map_err(|e| VaultError::new(500, &e.to_string()))?;
    Ok(())
}

// ---------------------------------------------------------------------------
// HTTP routes (vault.ts registerRoutes scope).
// ---------------------------------------------------------------------------

use axum::{
    Json as AxumJson,
    extract::{Path as AxumPath, State},
    http::StatusCode,
};

use crate::{ApiError, ApiResult, AppState};

fn vault_api_error(error: VaultError) -> ApiError {
    let status = StatusCode::from_u16(error.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    ApiError::new(status, &error.message)
}

fn require_keys(state: &AppState) -> Result<Arc<CheckedKeyStore>, ApiError> {
    state
        .vault_keys
        .as_ref()
        .cloned()
        .ok_or_else(|| vault_api_error(VaultError::unavailable_key()))
}

fn parse_body(bytes: &[u8]) -> Result<serde_json::Value, ApiError> {
    if bytes.is_empty() {
        return Ok(serde_json::json!({}));
    }
    serde_json::from_slice(bytes).map_err(|_| vault_api_error(field_error()))
}

fn body_rejection(error: axum::extract::rejection::BytesRejection) -> ApiError {
    let status = error.status();
    let message = if status == StatusCode::PAYLOAD_TOO_LARGE {
        "This is too large. Import fewer logins at a time."
    } else {
        "Could not read the Vault request."
    };
    ApiError::new(status, message)
}

pub(crate) const VAULT_BODY_LIMIT: usize = 16_384;
pub(crate) const IMPORT_BODY_LIMIT: usize = 5_000_000;

pub async fn list_handler(State(state): State<AppState>) -> ApiResult<serde_json::Value> {
    let pool = state.require_pool()?.clone();
    // Upstream only touches the key when logins exist; mirror by
    // letting list_entries fail on the key only in that case. With no
    // key store at all, an empty vault still lists fine.
    let keys = match &state.vault_keys {
        Some(keys) => keys.clone(),
        None => {
            let count: i64 =
                sqlx::query_scalar("SELECT count(*) FROM vault_entries WHERE owner_id=$1")
                    .bind(&state.owner_id)
                    .fetch_one(&pool)
                    .await
                    .map_err(|e| ApiError::internal("vault_db", e))?;
            if count > 0 {
                return Err(vault_api_error(VaultError::unavailable_key()));
            }
            let cards: Vec<serde_json::Value> =
                sqlx::query("SELECT * FROM vault_cards WHERE owner_id=$1 ORDER BY updated_at DESC")
                    .bind(&state.owner_id)
                    .fetch_all(&pool)
                    .await
                    .map_err(|e| ApiError::internal("vault_db", e))?
                    .iter()
                    .map(|row| CardRow::from_row(row).metadata())
                    .collect();
            return Ok(AxumJson(serde_json::json!(cards)));
        }
    };
    let entries = list_entries(&pool, &keys, &state.owner_id)
        .await
        .map_err(vault_api_error)?;
    Ok(AxumJson(serde_json::json!(entries)))
}

pub async fn import_handler(
    State(state): State<AppState>,
    body: Result<axum::body::Bytes, axum::extract::rejection::BytesRejection>,
) -> ApiResult<serde_json::Value> {
    let body = body.map_err(body_rejection)?;
    let pool = state.require_pool()?.clone();
    let keys = require_keys(&state)?;
    let parsed = parse_body(&body)?;
    let result = import_logins(&pool, &keys, &state.owner_id, &parsed)
        .await
        .map_err(vault_api_error)?;
    Ok(AxumJson(result))
}

pub async fn create_handler(
    State(state): State<AppState>,
    body: Result<axum::body::Bytes, axum::extract::rejection::BytesRejection>,
) -> ApiResult<serde_json::Value> {
    let body = body.map_err(body_rejection)?;
    let pool = state.require_pool()?.clone();
    let keys = require_keys(&state)?;
    let parsed = parse_body(&body)?;
    if parsed.get("kind").and_then(|v| v.as_str()) == Some("card") {
        let view = save_card(&pool, &keys, &state.owner_id, &parsed)
            .await
            .map_err(vault_api_error)?;
        return Ok(AxumJson(view));
    }
    let origin = parsed
        .get("origin")
        .and_then(|v| v.as_str())
        .ok_or_else(|| vault_api_error(field_error()))?;
    require_full_host(origin).map_err(vault_api_error)?;
    let input = parse_login_input(&parsed, false).map_err(vault_api_error)?;
    let view = save_login(&pool, &keys, &state.owner_id, &input)
        .await
        .map_err(vault_api_error)?;
    Ok(AxumJson(view))
}

pub async fn update_handler(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
    body: Result<axum::body::Bytes, axum::extract::rejection::BytesRejection>,
) -> ApiResult<serde_json::Value> {
    let body = body.map_err(body_rejection)?;
    let pool = state.require_pool()?.clone();
    let keys = require_keys(&state)?;
    let parsed = parse_body(&body)?;
    let view = if parsed.get("kind").and_then(|v| v.as_str()) == Some("card") {
        update_card(&pool, &keys, &state.owner_id, &id, &parsed)
            .await
            .map_err(vault_api_error)?
    } else {
        update_login(&pool, &keys, &state.owner_id, &id, &parsed)
            .await
            .map_err(vault_api_error)?
    };
    Ok(AxumJson(view))
}

pub async fn delete_handler(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
    body: axum::body::Bytes,
) -> ApiResult<serde_json::Value> {
    empty_body(&body)?;
    let pool = state.require_pool()?.clone();
    delete_entry(&pool, &state.owner_id, &id)
        .await
        .map_err(vault_api_error)?;
    Ok(AxumJson(serde_json::json!({ "ok": true })))
}

fn empty_body(bytes: &[u8]) -> Result<(), ApiError> {
    if bytes.is_empty() {
        return Ok(());
    }
    let parsed = parse_body(bytes)?;
    strict_object(&parsed, &[]).map_err(vault_api_error)
}

pub async fn details_handler(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
    body: axum::body::Bytes,
) -> ApiResult<serde_json::Value> {
    empty_body(&body)?;
    let pool = state.require_pool()?.clone();
    let keys = require_keys(&state)?;
    let view = entry_details(&pool, &keys, &state.owner_id, &id)
        .await
        .map_err(vault_api_error)?;
    Ok(AxumJson(view))
}

pub async fn password_handler(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
    body: axum::body::Bytes,
) -> ApiResult<serde_json::Value> {
    empty_body(&body)?;
    let pool = state.require_pool()?.clone();
    let keys = require_keys(&state)?;
    let password = entry_password(&pool, &keys, &state.owner_id, &id)
        .await
        .map_err(vault_api_error)?;
    Ok(AxumJson(serde_json::json!({ "password": password })))
}

pub async fn card_number_handler(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
    body: axum::body::Bytes,
) -> ApiResult<serde_json::Value> {
    empty_body(&body)?;
    let pool = state.require_pool()?.clone();
    let keys = require_keys(&state)?;
    let number = entry_card_number(&pool, &keys, &state.owner_id, &id)
        .await
        .map_err(vault_api_error)?;
    Ok(AxumJson(serde_json::json!({ "cardNumber": number })))
}

fn icon_unavailable() -> axum::response::Response {
    use axum::response::IntoResponse;
    (
        StatusCode::NOT_FOUND,
        axum::Json(serde_json::json!({ "error": "The website icon is unavailable." })),
    )
        .into_response()
}

fn loopback_hostname(hostname: &str) -> bool {
    // Upstream shared/loopback.ts `loopbackHost`.
    matches!(hostname, "localhost" | "127.0.0.1" | "[::1]" | "::1")
}

/// `GET /api/vault/{id}/icon`: serves the entry origin's cached
/// site icon (upstream vault.ts route + `siteIcon` guard).
pub async fn icon_handler(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
) -> axum::response::Response {
    use axum::response::IntoResponse;
    let Some(uuid) = Uuid::parse_str(&id).ok() else {
        return icon_unavailable();
    };
    let Some(pool) = &state.pool else {
        return icon_unavailable();
    };
    let origin: Option<String> =
        sqlx::query_scalar("SELECT origin FROM vault_entries WHERE id=$1 AND owner_id=$2")
            .bind(uuid.to_string())
            .bind(&state.owner_id)
            .fetch_optional(pool)
            .await
            .ok()
            .flatten();
    let Some(origin) = origin else {
        return icon_unavailable();
    };
    let loopback = url::Url::parse(&origin)
        .ok()
        .and_then(|url| url.host_str().map(str::to_string))
        .is_some_and(|host| loopback_hostname(&host));
    if loopback {
        return icon_unavailable();
    }
    let Some(icons) = &state.link_previews else {
        return icon_unavailable();
    };
    let Some(icon) = icons.icon(&origin).await else {
        return icon_unavailable();
    };
    let mut response = axum::body::Body::from(icon.bytes).into_response();
    let headers = response.headers_mut();
    headers.insert(
        axum::http::header::CONTENT_TYPE,
        axum::http::HeaderValue::from_str(&icon.mime_type)
            .unwrap_or(axum::http::HeaderValue::from_static("image/png")),
    );
    headers.insert("x-content-type-options", "nosniff".parse().unwrap());
    headers.insert(
        "content-security-policy",
        "default-src 'none'; sandbox".parse().unwrap(),
    );
    headers.insert(
        "cross-origin-resource-policy",
        "same-origin".parse().unwrap(),
    );
    headers.insert("cache-control", "no-store".parse().unwrap());
    headers.insert("referrer-policy", "no-referrer".parse().unwrap());
    response
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn seal_open_round_trip_and_binding_mismatch_fails() {
        let key = [7u8; 32];
        let binding = vec![
            "nod-vault-v1".to_string(),
            "owner-1".to_string(),
            "https://example.com".to_string(),
            "entry-1".to_string(),
        ];
        let sealed = seal_text(&key, &binding, "{\"username\":\"a\",\"password\":\"b\"}");
        assert_eq!(
            open_text(&key, &binding, &sealed).unwrap(),
            "{\"username\":\"a\",\"password\":\"b\"}"
        );
        let other = vec![
            "nod-vault-v1".to_string(),
            "owner-1".to_string(),
            "https://example.com".to_string(),
            "entry-2".to_string(),
        ];
        assert!(open_text(&key, &other, &sealed).is_err());
        assert_eq!(
            open_text(&key, &binding, "short"),
            Err("Invalid encrypted value.".to_string())
        );
    }

    #[test]
    fn credential_key_parse_requires_canonical_base64_32() {
        let key = [3u8; 32];
        let text = B64.encode(key);
        assert_eq!(parse_credential_key(&text).unwrap(), key);
        assert_eq!(parse_credential_key(&format!("  {text} ")).unwrap(), key);
        assert!(parse_credential_key(&B64.encode([1u8; 31])).is_err());
        assert!(parse_credential_key("not base64!!").is_err());
        assert!(parse_credential_key(text.trim_end_matches('=')).is_err());
    }

    #[test]
    fn origins_normalize_and_twin() {
        assert_eq!(
            credential_origin("https://Example.COM/").unwrap(),
            "https://example.com"
        );
        assert!(credential_origin("https://example.com/path").is_err());
        assert!(credential_origin("http://example.com").is_err());
        assert_eq!(
            credential_origin("http://localhost:8080/").unwrap(),
            "http://localhost:8080"
        );
        assert!(credential_origin("https://user:pw@example.com/").is_err());
        let origins = credential_origins("https://example.com").unwrap();
        assert_eq!(
            origins,
            vec![
                "https://example.com".to_string(),
                "https://www.example.com".to_string()
            ]
        );
        let sub = credential_origins("https://sub.example.com").unwrap();
        assert_eq!(sub.len(), 1);
    }

    #[test]
    fn card_numbers_normalize_with_luhn() {
        assert_eq!(
            normalized_card_number("4111 1111 1111 1111").unwrap(),
            "4111111111111111"
        );
        assert_eq!(
            normalized_card_number("4111-1111-1111-1111").unwrap(),
            "4111111111111111"
        );
        assert!(normalized_card_number("4111111111111112").is_err());
        assert!(normalized_card_number("1111111111111").is_err());
        assert_eq!(card_brand("4111111111111111"), "Visa");
        assert_eq!(card_brand("5500005555555559"), "Mastercard");
        assert_eq!(card_brand("340000000000009"), "American Express");
        assert_eq!(card_brand("6011000000000004"), "Discover");
    }

    #[test]
    fn authenticator_keys_canonicalize() {
        assert_eq!(
            authenticator_key("JBSWY3DPEHPK3PXPJBSWY3DPEHPK3PXP").unwrap(),
            "otpauth://totp/?secret=JBSWY3DPEHPK3PXPJBSWY3DPEHPK3PXP&algorithm=SHA1&digits=6&period=30"
        );
        assert_eq!(
            authenticator_key(
                "otpauth://totp/Example?secret=JBSWY3DPEHPK3PXP&algorithm=SHA256&digits=7&period=60"
            )
            .unwrap(),
            "otpauth://totp/?secret=JBSWY3DPEHPK3PXP&algorithm=SHA256&digits=7&period=60"
        );
        assert!(authenticator_key("short").is_none());
        assert!(authenticator_key("otpauth://hotp/x?secret=JBSWY3DPEHPK3PXP").is_none());
    }

    #[test]
    fn opens_ts_sealed_vector() {
        // Generated by Node with upstream vault-crypto.ts algorithm:
        // key = 32 bytes of 0x07, nonce = 12 bytes of 0x03,
        // binding below, plaintext the login JSON. Cross-decrypt
        // fixture in the TS -> Rust direction (Phase 2 exit).
        let key = [7u8; 32];
        let binding: Vec<String> = ["nod-vault-v1", "owner-x", "https://example.com", "entry-1"]
            .iter()
            .map(|s| s.to_string())
            .collect();
        let sealed = "AwMDAwMDAwMDAwMDJUJOC/gZut3QvlyJuJ//+V7c1nA/WjAjFyVhZsk2v27DX4+Clrm2AE6t9MaMlySai4UNVbbKl3PspGlk+LqPIElQeqfo9lIFDhIMzEpc6R2DiwFXgNIbZTnJiPSx9LZWiZeDN1k0Fx6oAZGfI0sSUp2SFsbABE85FblOZFewVeWrsw0GGP2zepStwegIPneP34je9gNq";
        let opened = open_text(&key, &binding, sealed).unwrap();
        assert_eq!(
            opened,
            "{\"username\":\"a@b.com\",\"password\":\"pw-123\",\"authenticator\":\"otpauth://totp/?secret=JBSWY3DPEHPK3PXP&algorithm=SHA1&digits=6&period=30\"}"
        );
        let secret =
            open_credential(&key, "owner-x", "https://example.com", "entry-1", sealed).unwrap();
        assert_eq!(secret.username, "a@b.com");
        assert_eq!(secret.password, "pw-123");
        assert!(secret.authenticator.is_some());
    }

    #[test]
    fn credential_json_keeps_upstream_key_order() {
        assert_eq!(
            credential_json("u", "p", None),
            "{\"username\":\"u\",\"password\":\"p\"}"
        );
        assert_eq!(
            credential_json(
                "u",
                "p",
                Some("otpauth://totp/?secret=X&algorithm=SHA1&digits=6&period=30")
            ),
            "{\"username\":\"u\",\"password\":\"p\",\"authenticator\":\"otpauth://totp/?secret=X&algorithm=SHA1&digits=6&period=30\"}"
        );
    }

    // Ignored DB tests for the app-grant expiry/version APIs, gated
    // like the integration tests in tests/:
    // `TEST_DATABASE_URL=... cargo test -p nod-server grant_ -- --ignored`

    fn grant_expiry(offset_seconds: i64) -> chrono::DateTime<chrono::Utc> {
        let base = chrono::Utc::now().timestamp() + offset_seconds;
        chrono::DateTime::from_timestamp(base, 0).expect("valid expiry timestamp")
    }

    async fn grant_test_setup() -> (PgPool, Arc<CheckedKeyStore>, String) {
        let url = std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL is set");
        let pool = sqlx::postgres::PgPoolOptions::new()
            .connect(&url)
            .await
            .expect("connect to disposable Postgres");
        let owner = format!("grant-test-{}", Uuid::new_v4());
        crate::db::initialize_database(&pool, &owner)
            .await
            .expect("initialize full schema");
        // Fixed env test key, as in tests/phase1.rs and
        // tests/channel_settings.rs: the disposable database may
        // already hold rows sealed under it.
        let inner: Arc<dyn nod_ports::CredentialKeyStore> = Arc::new(EnvKeyStore {
            value: Some("BwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwc=".to_string()),
        });
        let keys = Arc::new(CheckedKeyStore::new(inner, pool.clone(), owner.clone()));
        (pool, keys, owner)
    }

    async fn grant_expires_at(pool: &PgPool, id: &str) -> Option<OffsetDateTime> {
        sqlx::query_scalar("SELECT expires_at FROM vault_app_grants WHERE id=$1::uuid")
            .bind(id)
            .fetch_one(pool)
            .await
            .expect("grant row")
    }

    #[tokio::test]
    #[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
    async fn a_saved_grant_verifies_the_key_when_the_key_check_is_missing() {
        let (pool, keys, owner) = grant_test_setup().await;
        let id = Uuid::new_v4().to_string();
        grant_put(&pool, &keys, &owner, &id, "sealed value")
            .await
            .expect("save a grant");
        let row = sqlx::query("SELECT * FROM vault_app_grants WHERE id=$1::uuid")
            .bind(&id)
            .fetch_one(&pool)
            .await
            .expect("grant row");
        // Other tests leave rows of every kind, so check this row itself.
        let binding = sealed_row_binding("vault_app_grants", &row).expect("grant binding");
        let key = keys.get_key().await.expect("test key");
        let ciphertext: String = row.get("ciphertext");
        assert!(open_bytes(&key, &binding, &ciphertext).is_ok());
    }

    #[tokio::test]
    #[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
    async fn grant_put_expiring_past_reads_none_and_purges() {
        let (pool, keys, owner) = grant_test_setup().await;
        let id = Uuid::new_v4().to_string();
        grant_put_expiring(
            &pool,
            &keys,
            &owner,
            &id,
            "stale",
            Some(grant_expiry(-3600)),
        )
        .await
        .expect("put expiring in the past");
        assert_eq!(
            grant_read_versioned(&pool, &keys, &owner, &id)
                .await
                .expect("read versioned"),
            None
        );
        let remaining: i64 =
            sqlx::query_scalar("SELECT count(*) FROM vault_app_grants WHERE id=$1::uuid")
                .bind(&id)
                .fetch_one(&pool)
                .await
                .expect("count grant rows");
        assert_eq!(remaining, 0, "expired grant row must be purged on read");
    }

    #[tokio::test]
    #[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
    async fn grant_put_expiring_future_reads_value_and_version() {
        let (pool, keys, owner) = grant_test_setup().await;
        let id = Uuid::new_v4().to_string();
        grant_put_expiring(&pool, &keys, &owner, &id, "fresh", Some(grant_expiry(3600)))
            .await
            .expect("put expiring in the future");
        assert_eq!(
            grant_read_versioned(&pool, &keys, &owner, &id)
                .await
                .expect("read versioned"),
            Some(("fresh".to_string(), 0))
        );
    }

    #[tokio::test]
    #[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
    async fn grant_replace_checks_version_and_keeps_expiry() {
        let (pool, keys, owner) = grant_test_setup().await;
        let id = Uuid::new_v4().to_string();
        grant_put_expiring(&pool, &keys, &owner, &id, "one", Some(grant_expiry(3600)))
            .await
            .expect("put expiring in the future");
        assert!(
            !grant_replace(&pool, &keys, &owner, &id, 99, "two")
                .await
                .expect("replace with wrong version"),
            "wrong version must not replace"
        );
        assert_eq!(
            grant_read_versioned(&pool, &keys, &owner, &id)
                .await
                .expect("read versioned"),
            Some(("one".to_string(), 0))
        );
        assert!(
            grant_replace(&pool, &keys, &owner, &id, 0, "two")
                .await
                .expect("replace with right version")
        );
        assert_eq!(
            grant_read_versioned(&pool, &keys, &owner, &id)
                .await
                .expect("read versioned"),
            Some(("two".to_string(), 1))
        );
        assert!(
            grant_expires_at(&pool, &id).await.is_some(),
            "replace must not touch expires_at"
        );
    }

    #[tokio::test]
    #[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
    async fn grant_plain_put_clears_expiry() {
        let (pool, keys, owner) = grant_test_setup().await;
        let id = Uuid::new_v4().to_string();
        grant_put_expiring(&pool, &keys, &owner, &id, "old", Some(grant_expiry(-3600)))
            .await
            .expect("put expiring in the past");
        grant_put(&pool, &keys, &owner, &id, "new")
            .await
            .expect("plain put");
        assert_eq!(
            grant_read_versioned(&pool, &keys, &owner, &id)
                .await
                .expect("read versioned"),
            Some(("new".to_string(), 1))
        );
        assert_eq!(
            grant_expires_at(&pool, &id).await,
            None,
            "plain put must clear expires_at"
        );
    }
}
