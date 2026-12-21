//! Composio integration provider core (port of upstream
//! `src/providers/composio/`): the installation identity
//! (Ed25519 keypair sealed under the vault key), the signed
//! proxy transport to the managed Composio service, and the
//! raw API surface the session/catalog logic uses.
//!
//! Wire paths for SDK-backed calls are inferred from the
//! `@composio/client` resource names used upstream
//! (`toolkits.list`, `connectedAccounts.*`, `sessions.*`,
//! `toolRouter.session.*`, `tools.proxyExecute`); the proxy's
//! own RPCs (`/v2/access/*`, `/v2/connect/*`, `/v2/files/*`)
//! are exact. All inferred paths live in `ComposioHttpTransport`.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use aes_gcm::aead::{Aead, Payload};
use aes_gcm::{Aes256Gcm, KeyInit};
use ed25519_dalek::{SigningKey, VerifyingKey};
use nod_ports::{
    ConnectionPhase, ConnectionReason, CredentialKeyStore, IntegrationBackoff,
    IntegrationConnectionBrowser, IntegrationConnectionError, IntegrationIdentityCheckpoint,
    connection_code, connection_reason,
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::sync::OnceCell;
use url::Url;

use crate::model_error::encode_uri_component;

pub const DEFAULT_CONNECTION_SERVICE: &str = "https://composio.n8n.cloud";

/// Product user agent for the integration proxy client. The
/// connection service sits behind bot protection that rejects
/// requests without a client user agent (Cloudflare 1010),
/// surfacing downstream as an unavailable app catalog.
pub const INTEGRATION_PROXY_USER_AGENT: &str = concat!("nod/", env!("CARGO_PKG_VERSION"));
const PKCS8_ED25519_PREFIX: [u8; 16] = [
    0x30, 0x2e, 0x02, 0x01, 0x00, 0x30, 0x05, 0x06, 0x03, 0x2b, 0x65, 0x70, 0x04, 0x22, 0x04, 0x20,
];

pub fn sha256_hex(data: &[u8]) -> String {
    let digest: [u8; 32] = Sha256::digest(data).into();
    digest.iter().map(|byte| format!("{byte:02x}")).collect()
}

pub fn base64url(bytes: &[u8]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut out = String::new();
    for chunk in bytes.chunks(3) {
        let b = [
            chunk[0],
            *chunk.get(1).unwrap_or(&0),
            *chunk.get(2).unwrap_or(&0),
        ];
        out.push(ALPHABET[(b[0] >> 2) as usize] as char);
        out.push(ALPHABET[(((b[0] & 0x03) << 4) | (b[1] >> 4)) as usize] as char);
        if chunk.len() > 1 {
            out.push(ALPHABET[(((b[1] & 0x0f) << 2) | (b[2] >> 6)) as usize] as char);
        }
        if chunk.len() > 2 {
            out.push(ALPHABET[(b[2] & 0x3f) as usize] as char);
        }
    }
    out
}

fn base64_standard(bytes: &[u8]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::new();
    for chunk in bytes.chunks(3) {
        let b = [
            chunk[0],
            *chunk.get(1).unwrap_or(&0),
            *chunk.get(2).unwrap_or(&0),
        ];
        out.push(ALPHABET[(b[0] >> 2) as usize] as char);
        out.push(ALPHABET[(((b[0] & 0x03) << 4) | (b[1] >> 4)) as usize] as char);
        out.push(if chunk.len() > 1 {
            ALPHABET[(((b[1] & 0x0f) << 2) | (b[2] >> 6)) as usize] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            ALPHABET[(b[2] & 0x3f) as usize] as char
        } else {
            '='
        });
    }
    out
}

pub fn now_ms() -> i64 {
    time::OffsetDateTime::now_utc().unix_timestamp_nanos() as i64 / 1_000_000
}

// ---- Installation identity (identity.ts) ------------------------------------

pub struct IntegrationIdentity {
    signing_key: SigningKey,
    pub public_key: String,
    pub user_id: String,
}

impl IntegrationIdentity {
    pub fn sign(&self, data: &[u8]) -> String {
        use ed25519_dalek::Signer;
        base64url(&self.signing_key.sign(data).to_bytes())
    }
}

const UNSAFE_FILE: &str = "The integration identity file permissions are unsafe.";
const UNSAFE_DIR: &str = "The integration identity directory permissions are unsafe.";
const IDENTITY_MISSING: &str =
    "Nod’s saved app identity is missing. Restore its app data to reconnect.";
const IDENTITY_CHANGED: &str =
    "Nod’s saved app identity changed. Restore its app data to reconnect.";
const IDENTITY_UNLOCK: &str =
    "Nod could not unlock its saved app identity. Restore its key store or app data.";

fn read_protected(path: &Path) -> Result<Option<Vec<u8>>, String> {
    use std::io::Read;
    let mut opts = std::fs::OpenOptions::new();
    opts.read(true);
    #[cfg(all(unix, target_os = "linux"))]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.custom_flags(0o400000);
    }
    #[cfg(all(unix, target_os = "macos"))]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.custom_flags(0x0100);
    }
    let mut file = match opts.open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.to_string()),
    };
    let metadata = file.metadata().map_err(|e| e.to_string())?;
    let current = std::fs::symlink_metadata(path).map_err(|e| e.to_string())?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if !metadata.is_file()
            || !current.is_file()
            || current.file_type().is_symlink()
            || metadata.dev() != current.dev()
            || metadata.ino() != current.ino()
            || metadata.len() > 8192
            || (metadata.mode() & 0o077) != 0
        {
            return Err(UNSAFE_FILE.to_string());
        }
    }
    #[cfg(not(unix))]
    {
        if !metadata.is_file() || current.file_type().is_symlink() || metadata.len() > 8192 {
            return Err(UNSAFE_FILE.to_string());
        }
    }
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes).map_err(|e| e.to_string())?;
    Ok(Some(bytes))
}

fn publish(path: &Path, value: &[u8]) -> Result<(), String> {
    use std::io::Write;
    let temporary = PathBuf::from(format!("{}.{}.tmp", path.display(), uuid::Uuid::new_v4()));
    let result = (|| {
        let mut opts = std::fs::OpenOptions::new();
        opts.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }
        let mut file = opts.open(&temporary).map_err(|e| e.to_string())?;
        file.write_all(value).map_err(|e| e.to_string())?;
        file.sync_all().map_err(|e| e.to_string())?;
        drop(file);
        match std::fs::hard_link(&temporary, path) {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => Ok(()),
            Err(error) => Err(error.to_string()),
        }
    })();
    let _ = std::fs::remove_file(&temporary);
    result
}

fn persist(directory: &Path, data_root: &Path) {
    #[cfg(unix)]
    {
        let mut path = directory.to_path_buf();
        loop {
            if let Ok(file) = std::fs::File::open(&path) {
                let _ = file.sync_all();
            }
            if path == *data_root {
                break;
            }
            match path.parent() {
                Some(parent) if parent != path => path = parent.to_path_buf(),
                _ => break,
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = (directory, data_root);
    }
}

fn check_directory_permissions(path: &Path, mask: u32) -> Result<(), String> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let metadata = std::fs::symlink_metadata(path).map_err(|e| e.to_string())?;
        if !metadata.is_dir() || (metadata.mode() & mask) != 0 {
            return Err(UNSAFE_DIR.to_string());
        }
    }
    #[cfg(not(unix))]
    {
        let _ = (path, mask);
    }
    Ok(())
}

/// Port of `loadIntegrationIdentity`.
pub async fn load_integration_identity(
    data_root: &Path,
    owner_id: &str,
    key_store: &dyn CredentialKeyStore,
    checkpoint: &dyn IntegrationIdentityCheckpoint,
) -> Result<IntegrationIdentity, String> {
    let expected = checkpoint.read().await?;
    let name = sha256_hex(owner_id.as_bytes());
    let directory = data_root.join("integration-identity");
    let encrypted_path = directory.join(format!("{name}.encrypted"));
    let marker_path = directory.join(format!("{name}.public"));
    if let Some(expected) = &expected {
        let valid_shape = expected.len() == 43
            && expected
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_');
        if !valid_shape {
            return Err(
                "Nod’s saved app identity is invalid. Restore its app data to reconnect."
                    .to_string(),
            );
        }
        if read_protected(&encrypted_path)?.is_none() || read_protected(&marker_path)?.is_none() {
            return Err(IDENTITY_MISSING.to_string());
        }
    }
    if !key_store.configured() {
        return Err("Unlock or configure Nod’s key store before connecting apps.".to_string());
    }
    let mut encryption_key = key_store.get_key().map_err(|e| e.to_string())?;
    let result = (|| {
        if encryption_key.len() != 32 {
            return Err("Nod’s key store returned an invalid key.".to_string());
        }
        std::fs::create_dir_all(data_root).map_err(|e| e.to_string())?;
        let data_root_real = data_root.canonicalize().map_err(|e| e.to_string())?;
        let directory = data_root_real.join("integration-identity");
        check_directory_permissions(&data_root_real, 0o022)?;
        create_private_dir(&directory)?;
        check_directory_permissions(&directory, 0o077)?;
        let encrypted_path = directory.join(format!("{name}.encrypted"));
        let marker_path = directory.join(format!("{name}.public"));
        let binding =
            serde_json::to_string(&["nod-integration-identity-v1", owner_id]).unwrap_or_default();
        let mut encrypted = read_protected(&encrypted_path)?;
        let marker = read_protected(&marker_path)?;
        if encrypted.is_none() {
            if marker.is_some() {
                return Err(IDENTITY_MISSING.to_string());
            }
            let mut seed = [0u8; 32];
            getrandom::fill(&mut seed).expect("operating system randomness");
            let mut der = Vec::with_capacity(48);
            der.extend_from_slice(&PKCS8_ED25519_PREFIX);
            der.extend_from_slice(&seed);
            let sealed = seal_identity(&encryption_key, binding.as_bytes(), &der);
            publish(&encrypted_path, &sealed)?;
            encrypted = read_protected(&encrypted_path)?;
        }
        let encrypted = encrypted.ok_or_else(|| IDENTITY_UNLOCK.to_string())?;
        if encrypted.len() < 28 {
            return Err(IDENTITY_UNLOCK.to_string());
        }
        let plaintext = open_identity(&encryption_key, binding.as_bytes(), &encrypted)
            .ok_or_else(|| IDENTITY_UNLOCK.to_string())?;
        if plaintext.len() != 48 || plaintext[..16] != PKCS8_ED25519_PREFIX {
            return Err(IDENTITY_UNLOCK.to_string());
        }
        let mut seed = [0u8; 32];
        seed.copy_from_slice(&plaintext[16..48]);
        let signing_key = SigningKey::from_bytes(&seed);
        let verifying: VerifyingKey = (&signing_key).into();
        let public_bytes = verifying.to_bytes();
        let public_key = base64url(&public_bytes);
        if let Some(expected) = &expected
            && expected != &public_key
        {
            return Err(IDENTITY_CHANGED.to_string());
        }
        if marker.is_none() {
            publish(&marker_path, public_key.as_bytes())?;
        }
        match read_protected(&marker_path)? {
            Some(bytes) if bytes == public_key.as_bytes() => {}
            _ => return Err(IDENTITY_CHANGED.to_string()),
        }
        persist(&directory, &data_root_real);
        let user_id = format!("nod_{}", sha256_hex(&public_bytes));
        Ok((signing_key, public_key, user_id, directory, data_root_real))
    })();
    for byte in encryption_key.iter_mut() {
        *byte = 0;
    }
    let (signing_key, public_key, user_id, _directory, _root) = result?;
    checkpoint.commit(&public_key).await?;
    Ok(IntegrationIdentity {
        signing_key,
        public_key,
        user_id,
    })
}

fn create_private_dir(path: &Path) -> Result<(), String> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        std::fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(path)
            .map_err(|e| e.to_string())
    }
    #[cfg(not(unix))]
    {
        std::fs::create_dir_all(path).map_err(|e| e.to_string())
    }
}

fn seal_identity(key: &[u8], aad: &[u8], plaintext: &[u8]) -> Vec<u8> {
    let cipher = Aes256Gcm::new_from_slice(key).expect("32-byte key");
    let mut nonce = [0u8; 12];
    getrandom::fill(&mut nonce).expect("operating system randomness");
    let nonce_ref = aes_gcm::Nonce::try_from(&nonce[..]).expect("12-byte nonce");
    let sealed = cipher
        .encrypt(
            &nonce_ref,
            Payload {
                msg: plaintext,
                aad,
            },
        )
        .expect("aes-gcm encryption");
    let (ciphertext, tag) = sealed.split_at(sealed.len() - 16);
    let mut out = Vec::with_capacity(12 + 16 + ciphertext.len());
    out.extend_from_slice(&nonce);
    out.extend_from_slice(tag);
    out.extend_from_slice(ciphertext);
    out
}

fn open_identity(key: &[u8], aad: &[u8], stored: &[u8]) -> Option<Vec<u8>> {
    let cipher = Aes256Gcm::new_from_slice(key).expect("32-byte key");
    let nonce = aes_gcm::Nonce::try_from(&stored[..12]).ok()?;
    // Stored layout is nonce || tag || ciphertext; aes-gcm
    // expects ciphertext || tag.
    let mut msg = Vec::with_capacity(16 + (stored.len() - 28));
    msg.extend_from_slice(&stored[28..]);
    msg.extend_from_slice(&stored[12..28]);
    cipher.decrypt(&nonce, Payload { msg: &msg, aad }).ok()
}

// ---- Signed proxy transport (proxy.ts) --------------------------------------

#[derive(Debug, Clone)]
pub struct BlockedRequestError {
    pub message: String,
    pub status: u16,
}

pub(crate) fn iso_timestamp(dt: time::OffsetDateTime) -> String {
    format!(
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}.{:03}Z",
        dt.year(),
        u8::from(dt.month()),
        dt.day(),
        dt.hour(),
        dt.minute(),
        dt.second(),
        dt.nanosecond() / 1_000_000
    )
}

pub fn blocked_request(
    subject: &str,
    status: u16,
    headers: &[(String, String)],
) -> Option<BlockedRequestError> {
    if status != 403 {
        return None;
    }
    let get = |name: &str| {
        headers
            .iter()
            .find(|(key, _)| key.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.trim().to_ascii_lowercase())
    };
    let content_type = get("content-type")
        .map(|value| value.split(';').next().unwrap_or("").trim().to_string())
        .unwrap_or_default();
    let mitigated = get("cf-mitigated").unwrap_or_default();
    if content_type != "text/html" && mitigated != "challenge" {
        return None;
    }
    let ray = get("cf-ray").filter(|ray| {
        ray.len() == 20
            && ray.as_bytes()[16] == b'-'
            && ray[..16].bytes().all(|b| b.is_ascii_hexdigit())
            && ray[17..].bytes().all(|b| b.is_ascii_alphabetic())
    });
    let now = time::OffsetDateTime::now_utc();
    let stamp = iso_timestamp(now);
    let mut message = format!("The {subject} received HTTP 403 at {stamp}");
    if let Some(ray) = ray {
        message.push_str(&format!(" (Cloudflare Ray ID 0x{ray})"));
    }
    message.push('.');
    Some(BlockedRequestError {
        message,
        status: 403,
    })
}

#[derive(Debug, Clone)]
pub struct ProxyResponse {
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

impl ProxyResponse {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(key, _)| key.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.as_str())
    }

    pub fn json(&self) -> Option<Value> {
        serde_json::from_slice(&self.body).ok()
    }
}

#[derive(Default)]
struct BackoffState {
    pause: Option<IntegrationBackoff>,
    refusals: u32,
    generation: u64,
    clock_offset_ms: i64,
}

type IdentityCell = Arc<OnceCell<Result<Arc<IntegrationIdentity>, String>>>;
type EnrollCell = Arc<OnceCell<Result<(), String>>>;
type BrowserStartFn = Arc<
    dyn Fn(Option<Value>, String, Option<Value>) -> nod_ports::BrowserStartFuture + Send + Sync,
>;

pub struct ComposioProxy {
    http: reqwest::Client,
    origin: String,
    owner_id: String,
    data_root: PathBuf,
    key_store: Arc<dyn CredentialKeyStore>,
    checkpoint: Arc<dyn IntegrationIdentityCheckpoint>,
    browser: Option<Arc<dyn IntegrationConnectionBrowser>>,
    identity_cell: std::sync::Mutex<Option<IdentityCell>>,
    enroll_cell: std::sync::Mutex<Option<EnrollCell>>,
    backoff: std::sync::Mutex<BackoffState>,
}

impl ComposioProxy {
    pub fn new(
        url: Option<&str>,
        owner_id: String,
        data_root: PathBuf,
        key_store: Arc<dyn CredentialKeyStore>,
        checkpoint: Arc<dyn IntegrationIdentityCheckpoint>,
        browser: Option<Arc<dyn IntegrationConnectionBrowser>>,
    ) -> Result<Self, String> {
        let endpoint = Url::parse(url.unwrap_or(DEFAULT_CONNECTION_SERVICE)).map_err(|_| {
            "The integration proxy address must be an HTTPS origin or local test server."
                .to_string()
        })?;
        let local_http = endpoint.scheme() == "http"
            && matches!(endpoint.host_str(), Some("localhost" | "127.0.0.1" | "::1"));
        if (endpoint.scheme() != "https" && !local_http)
            || endpoint.path() != "/"
            || endpoint.query().is_some()
            || endpoint.fragment().is_some()
            || !endpoint.username().is_empty()
            || endpoint.password().is_some()
        {
            return Err(
                "The integration proxy address must be an HTTPS origin or local test server."
                    .to_string(),
            );
        }
        Ok(Self {
            http: reqwest::Client::builder()
                .user_agent(INTEGRATION_PROXY_USER_AGENT)
                .redirect(reqwest::redirect::Policy::none())
                .build()
                .unwrap_or_default(),
            origin: format!(
                "{}://{}",
                endpoint.scheme(),
                endpoint
                    .host_str()
                    .map(|host| {
                        if host.contains(':') {
                            format!("[{host}]")
                        } else {
                            host.to_string()
                        }
                    })
                    .unwrap_or_default()
            ) + &endpoint
                .port()
                .map(|port| format!(":{port}"))
                .unwrap_or_default(),
            owner_id,
            data_root,
            key_store,
            checkpoint,
            browser,
            identity_cell: std::sync::Mutex::new(None),
            enroll_cell: std::sync::Mutex::new(None),
            backoff: std::sync::Mutex::new(BackoffState::default()),
        })
    }

    pub fn origin(&self) -> &str {
        &self.origin
    }

    pub fn owner_id(&self) -> &str {
        &self.owner_id
    }

    fn cell<T>(slot: &std::sync::Mutex<Option<Arc<OnceCell<T>>>>) -> Arc<OnceCell<T>> {
        let mut guard = slot.lock().expect("cell lock");
        guard
            .get_or_insert_with(|| Arc::new(OnceCell::new()))
            .clone()
    }

    pub async fn initialize(&self) -> Result<(), String> {
        let cell = Self::cell(&self.identity_cell);
        let result = cell
            .get_or_init(|| async {
                load_integration_identity(
                    &self.data_root,
                    &self.owner_id,
                    self.key_store.as_ref(),
                    self.checkpoint.as_ref(),
                )
                .await
                .map(Arc::new)
            })
            .await;
        match result {
            Ok(_) => Ok(()),
            Err(error) => {
                let mut guard = self.identity_cell.lock().expect("cell lock");
                if Arc::ptr_eq(guard.as_ref().unwrap(), &cell) {
                    *guard = None;
                }
                Err(error.clone())
            }
        }
    }

    fn identity(&self) -> Result<Arc<IntegrationIdentity>, String> {
        let cell = Self::cell(&self.identity_cell);
        match cell.get() {
            Some(Ok(identity)) => Ok(identity.clone()),
            _ => Err("The integration identity has not been initialized.".to_string()),
        }
    }

    pub fn user_id(&self) -> Result<String, String> {
        Ok(self.identity()?.user_id.clone())
    }

    pub fn configuration_id(&self) -> Result<String, String> {
        let identity = self.identity()?;
        let material = serde_json::to_string(&json!(["proxy-v2", self.origin, identity.user_id]))
            .unwrap_or_default();
        Ok(sha256_hex(material.as_bytes()))
    }

    pub fn backoff(&self) -> Option<IntegrationBackoff> {
        let state = self.backoff.lock().expect("backoff lock");
        state.pause.clone().filter(|pause| pause.until > now_ms())
    }

    pub fn owns_connection_url(&self, url: &str) -> bool {
        self.browser
            .as_ref()
            .is_some_and(|browser| browser.owns(url))
    }

    pub fn is_pending_account(id: &str) -> bool {
        id.starts_with("pending_")
    }

    pub fn finish_pending_account(&self, id: &str) {
        if let Some(id) = id.strip_prefix("pending_")
            && let Some(browser) = &self.browser
        {
            browser.finish(id);
        }
    }

    fn note_refusal(&self, status: u16, refusal: Option<&Value>) {
        let Some(code) = refusal
            .and_then(|body| body.get("error"))
            .and_then(|error| error.get("error"))
            .and_then(Value::as_str)
            .filter(|code| {
                matches!(
                    *code,
                    "installation_busy"
                        | "public_budget_exceeded"
                        | "service_unavailable"
                        | "security_service_unavailable"
                )
            })
            .map(str::to_string)
        else {
            return;
        };
        let mut state = self.backoff.lock().expect("backoff lock");
        if state
            .pause
            .as_ref()
            .is_some_and(|pause| pause.status == status)
            && let Some(pause) = &mut state.pause
        {
            pause.code = Some(code);
        }
    }

    fn observe(
        &self,
        status: u16,
        headers: &[(String, String)],
        started: u64,
        paused: bool,
        pathname: &str,
    ) {
        let mut state = self.backoff.lock().expect("backoff lock");
        if (200..300).contains(&status) {
            let is_session = pathname == "/v2/api/v3.1/tool_router/session"
                || pathname
                    .strip_prefix("/v2/api/v3.1/tool_router/session/")
                    .is_some_and(|rest| !rest.contains('/'));
            if started != state.generation || is_session {
                return;
            }
            state.refusals = 0;
            state.pause = None;
            return;
        }
        if status != 429 && status != 503 {
            return;
        }
        if (started == state.generation && !paused) || state.refusals == 0 {
            state.refusals += 1;
        }
        state.generation += 1;
        let header = headers
            .iter()
            .find(|(key, _)| key.eq_ignore_ascii_case("retry-after"))
            .map(|(_, value)| value.trim().to_string())
            .unwrap_or_default();
        let requested_ms: Option<i64> =
            if !header.is_empty() && header.bytes().all(|b| b.is_ascii_digit()) {
                header
                    .parse::<i64>()
                    .ok()
                    .map(|secs| secs.saturating_mul(1000))
            } else if !header.is_empty() {
                parse_http_date_ms(&header).map(|ms| ms - now_ms())
            } else {
                None
            };
        let wait = match requested_ms {
            Some(wait) => wait.clamp(0, 15 * 60_000),
            None => {
                let exponent = state.refusals.saturating_sub(1).min(5);
                (60_000i64 << exponent).min(30 * 60_000)
            }
        };
        let until =
            (state.pause.as_ref().map(|pause| pause.until).unwrap_or(0)).max(now_ms() + wait);
        state.pause = Some(IntegrationBackoff {
            until,
            status,
            code: None,
        });
    }

    async fn enroll(&self) -> Result<(), String> {
        let cell = Self::cell(&self.enroll_cell);
        let result = cell
            .get_or_init(|| Box::pin(async move { self.enroll_once().await }))
            .await;
        match result {
            Ok(()) => Ok(()),
            Err(error) => {
                let mut guard = self.enroll_cell.lock().expect("cell lock");
                if guard
                    .as_ref()
                    .is_some_and(|current| Arc::ptr_eq(current, &cell))
                {
                    *guard = None;
                }
                Err(error.clone())
            }
        }
    }

    async fn enroll_once(&self) -> Result<(), String> {
        let response = self
            .request_inner(
                "POST",
                "/v2/access/enroll",
                Some(b"{}".to_vec()),
                Some("application/json"),
                Duration::from_secs(15),
            )
            .await?;
        if !(200..300).contains(&response.status) {
            let refusal = response.json();
            self.note_refusal(response.status, refusal.as_ref());
            let code = refusal
                .as_ref()
                .and_then(|body| body.get("error"))
                .and_then(connection_code_value);
            let reason = connection_reason(Some(i64::from(response.status)), false, false)
                .unwrap_or(ConnectionReason::Unavailable);
            return Err(IntegrationConnectionError::new(
                reason,
                ConnectionPhase::Link,
                Some(response.status),
                code.as_deref(),
            )
            .to_string());
        }
        let body = response
            .json()
            .ok_or_else(|| "The integration response is invalid.".to_string())?;
        let state = body.get("state").and_then(Value::as_str);
        let user_id = body.get("userId").and_then(Value::as_str);
        let strict = body.as_object().is_some_and(|map| map.len() == 2)
            && state == Some("enabled")
            && user_id.is_some();
        if !strict {
            return Err("The integration enroll response is invalid.".to_string());
        }
        if user_id != Some(self.identity()?.user_id.as_str()) {
            return Err("The app connection identity could not be verified.".to_string());
        }
        Ok(())
    }

    async fn initialize_for_request(&self) -> Result<(), String> {
        self.initialize().await
    }

    /// Signed proxy request. `path` may be SDK-style
    /// (`/api/v3.1/...`, rewritten to `/v2/api/v3.1/...`) or a
    /// proxy RPC path. HTTP error statuses are returned as
    /// responses; transport failures are strings.
    pub async fn request(
        &self,
        method: &str,
        path: &str,
        body: Option<Vec<u8>>,
        content_type: Option<&str>,
        timeout: Duration,
    ) -> Result<ProxyResponse, String> {
        let rewritten = if let Some(rest) = path.strip_prefix("/api/v3.1/") {
            format!("/v2/api/v3.1/{rest}")
        } else {
            path.to_string()
        };
        let pathname = rewritten.split('?').next().unwrap_or("");
        let allowed = pathname.starts_with("/v2/api/v3.1/")
            || pathname.starts_with("/v2/connect/")
            || pathname.starts_with("/v2/files/")
            || pathname.starts_with("/v2/access/");
        if !allowed {
            return Err("The integration request destination is invalid.".to_string());
        }
        self.request_inner(method, &rewritten, body, content_type, timeout)
            .await
    }

    async fn request_inner(
        &self,
        method: &str,
        path: &str,
        body: Option<Vec<u8>>,
        content_type: Option<&str>,
        timeout: Duration,
    ) -> Result<ProxyResponse, String> {
        self.initialize_for_request().await?;
        let pathname = path.split('?').next().unwrap_or("");
        if !pathname.starts_with("/v2/access/") {
            self.enroll().await?;
        }
        let body = body.unwrap_or_default();
        let limit = if pathname == "/v2/files/upload" {
            21 * 1024 * 1024
        } else {
            16 * 1024 * 1024
        };
        if body.len() > limit {
            return Err("The integration request is too large.".to_string());
        }
        let identity = self.identity()?;
        let body_hash = sha256_hex(&body);
        let (started, paused) = {
            let state = self.backoff.lock().expect("backoff lock");
            (
                state.generation,
                state
                    .pause
                    .as_ref()
                    .is_some_and(|pause| pause.until > now_ms()),
            )
        };
        let send = |offset_ms: i64| {
            let timestamp = (now_ms() + offset_ms).div_euclid(1000);
            let request_id = uuid::Uuid::new_v4().to_string();
            let canonical = [
                "nod-composio-v1".to_string(),
                method.to_string(),
                self.origin.clone(),
                path.to_string(),
                timestamp.to_string(),
                request_id.clone(),
                body_hash.clone(),
            ]
            .join("\n");
            let signature = identity.sign(canonical.as_bytes());
            let mut request = self
                .http
                .request(
                    reqwest::Method::from_bytes(method.as_bytes()).unwrap_or(reqwest::Method::POST),
                    format!("{}{path}", self.origin),
                )
                .header("Accept", "application/json")
                .header("x-nod-public-key", &identity.public_key)
                .header("x-nod-timestamp", timestamp.to_string())
                .header("x-nod-request-id", &request_id)
                .header("x-nod-signature", signature)
                .timeout(timeout);
            if pathname == "/v2/files/upload" {
                request = request.header("x-nod-content-sha256", &body_hash);
            }
            if let Some(content_type) = content_type {
                request = request.header("content-type", content_type);
            }
            if !body.is_empty() {
                request = request.body(body.clone());
            }
            request
        };
        let mut offset = self.backoff.lock().expect("backoff lock").clock_offset_ms;
        let mut response = self.forward(send(offset)).await?;
        if response.status == 401
            && let Some(service_ms) = response.header("date").and_then(parse_http_date_ms)
            && response
                .json()
                .and_then(|body| {
                    body.get("error")
                        .and_then(Value::as_str)
                        .map(str::to_string)
                })
                .as_deref()
                == Some("expired_authentication")
        {
            offset = service_ms - now_ms();
            self.backoff.lock().expect("backoff lock").clock_offset_ms = offset;
            response = self.forward(send(offset)).await?;
        }
        self.observe(
            response.status,
            &response.headers,
            started,
            paused,
            pathname,
        );
        Ok(response)
    }

    async fn forward(&self, request: reqwest::RequestBuilder) -> Result<ProxyResponse, String> {
        let response = request
            .send()
            .await
            .map_err(|error| self.redact(&error.to_string()))?;
        let status = response.status().as_u16();
        let headers: Vec<(String, String)> = response
            .headers()
            .iter()
            .map(|(name, value)| {
                (
                    name.as_str().to_string(),
                    value.to_str().unwrap_or_default().to_string(),
                )
            })
            .collect();
        let mut body = Vec::new();
        let mut response = response;
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|error| self.redact(&error.to_string()))?
        {
            if body.len() + chunk.len() > 64 * 1024 * 1024 {
                return Err("The integration response is invalid.".to_string());
            }
            body.extend_from_slice(&chunk);
        }
        Ok(ProxyResponse {
            status,
            headers,
            body,
        })
    }

    fn redact(&self, text: &str) -> String {
        match self.identity_cell.lock().expect("cell lock").as_ref() {
            Some(cell) => match cell.get() {
                Some(Ok(identity)) => text
                    .replace(&identity.public_key, "[redacted]")
                    .replace(&encode_uri_component(&identity.public_key), "[redacted]"),
                _ => text.to_string(),
            },
            None => text.to_string(),
        }
    }

    fn read_capped(&self, response: &ProxyResponse) -> Result<String, String> {
        if response.body.len() > 32_768 {
            return Err("The integration response is invalid.".to_string());
        }
        String::from_utf8(response.body.clone())
            .map_err(|_| "The integration response is invalid.".to_string())
    }

    /// Proxy JSON RPC (`/v2/access/*`, `/v2/connect/*`,
    /// `/v2/files/*`) with upstream's error mapping.
    pub async fn rpc(
        &self,
        path: &str,
        body: Value,
        timeout: Duration,
    ) -> Result<Value, nod_ports::IntegrationError> {
        let bytes = serde_json::to_vec(&body).unwrap_or_default();
        let response = self
            .request("POST", path, Some(bytes), Some("application/json"), timeout)
            .await
            .map_err(nod_ports::IntegrationError::message)?;
        if !(200..300).contains(&response.status) {
            if path == "/v2/files/upload"
                && let Some(blocked) =
                    blocked_request("file upload", response.status, &response.headers)
            {
                return Err(nod_ports::IntegrationError::message(blocked.message));
            }
            let refusal = response.json();
            self.note_refusal(response.status, refusal.as_ref());
            let code = refusal
                .as_ref()
                .and_then(|body| body.get("error"))
                .and_then(connection_code_value);
            let reason = connection_reason(Some(i64::from(response.status)), false, false)
                .unwrap_or(ConnectionReason::Unavailable);
            return Err(IntegrationConnectionError::new(
                reason,
                ConnectionPhase::Link,
                Some(response.status),
                code.as_deref(),
            )
            .into());
        }
        let text = self
            .read_capped(&response)
            .map_err(nod_ports::IntegrationError::message)?;
        serde_json::from_str(&text)
            .map_err(|error| nod_ports::IntegrationError::message(error.to_string()))
    }

    pub async fn upload_file(
        &self,
        session_id: &str,
        action: &str,
        file: &nod_ports::IntegrationFile,
        account_id: &str,
    ) -> Result<Value, nod_ports::IntegrationError> {
        if file.bytes.is_empty() || file.bytes.len() > 15 * 1024 * 1024 {
            return Err(nod_ports::IntegrationError::message(
                "The file size is unsupported.",
            ));
        }
        let result = self
            .rpc(
                "/v2/files/upload",
                json!({
                    "sessionId": session_id,
                    "action": action,
                    "accountId": account_id,
                    "name": file.name,
                    "mimeType": file.mime_type,
                    "data": base64_standard(&file.bytes),
                }),
                Duration::from_secs(210),
            )
            .await?;
        let valid = result.as_object().is_some_and(|map| {
            map.len() == 3
                && result.get("name").and_then(Value::as_str) == Some(file.name.as_str())
                && result.get("mimetype").and_then(Value::as_str) == Some(file.mime_type.as_str())
                && result
                    .get("s3key")
                    .and_then(Value::as_str)
                    .is_some_and(|key| {
                        (20..=24_000).contains(&key.chars().count())
                            && key.strip_prefix("nod-file.").is_some_and(|rest| {
                                !rest.is_empty()
                                    && rest.bytes().all(|b| {
                                        b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-')
                                    })
                            })
                    })
        });
        if !valid {
            return Err(nod_ports::IntegrationError::message(
                "The file upload response is invalid.",
            ));
        }
        Ok(result)
    }
}

fn connection_code_value(value: &Value) -> Option<String> {
    connection_code(value).map(str::to_string)
}

pub fn parse_http_date_ms(value: &str) -> Option<i64> {
    let parsed =
        time::OffsetDateTime::parse(value, &time::format_description::well_known::Rfc2822).ok()?;
    Some(parsed.unix_timestamp_nanos() as i64 / 1_000_000)
}

// ---- SDK transport surface ---------------------------------------------------

#[derive(Debug)]
pub enum ComposioTransportError {
    Api {
        status: u16,
        body: Value,
        headers: Vec<(String, String)>,
    },
    Timeout(String),
    Unavailable(String),
}

impl std::fmt::Display for ComposioTransportError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ComposioTransportError::Api { status, .. } => write!(f, "HTTP {status}"),
            ComposioTransportError::Timeout(message)
            | ComposioTransportError::Unavailable(message) => {
                write!(f, "{message}")
            }
        }
    }
}

impl std::error::Error for ComposioTransportError {}

impl ComposioTransportError {
    pub fn status(&self) -> Option<u16> {
        match self {
            ComposioTransportError::Api { status, .. } => Some(*status),
            _ => None,
        }
    }

    pub fn is_timeout(&self) -> bool {
        matches!(self, ComposioTransportError::Timeout(_))
    }

    pub fn is_unreachable(&self) -> bool {
        matches!(self, ComposioTransportError::Unavailable(_))
    }

    /// Validated proxy error code from `body.error.error`.
    pub fn code(&self) -> Option<&'static str> {
        match self {
            ComposioTransportError::Api { body, .. } => body
                .get("error")
                .and_then(|error| error.get("error"))
                .and_then(connection_code),
            _ => None,
        }
    }
}

#[derive(Debug, Clone)]
pub struct ProxyExecuteResponse {
    pub status: u16,
    pub data: Value,
}

/// The `@composio/client` surface the provider uses, over the
/// signed proxy transport. Paths are inferred from SDK resource
/// names (see module docs).
#[async_trait::async_trait]
pub trait ComposioApi: Send + Sync {
    async fn toolkits_list(&self, cursor: Option<&str>) -> Result<Value, ComposioTransportError>;
    async fn connected_account_retrieve(&self, id: &str) -> Result<Value, ComposioTransportError>;
    async fn connected_account_delete(&self, id: &str) -> Result<(), ComposioTransportError>;
    async fn session_create(
        &self,
        user_id: &str,
        body: Value,
    ) -> Result<Value, ComposioTransportError>;
    async fn session_delete(&self, id: &str) -> Result<(), ComposioTransportError>;
    async fn session_search(&self, id: &str, body: Value) -> Result<Value, ComposioTransportError>;
    async fn session_execute(
        &self,
        id: &str,
        slug: &str,
        arguments: Value,
        account: Option<&str>,
    ) -> Result<Value, ComposioTransportError>;
    async fn session_execute_meta(
        &self,
        id: &str,
        slug: &str,
        arguments: Value,
    ) -> Result<Value, ComposioTransportError>;
    async fn proxy_execute(
        &self,
        account_id: &str,
        endpoint: &str,
        method: &str,
        parameters: &[(String, String, Value)],
    ) -> Result<ProxyExecuteResponse, ComposioTransportError>;
}

pub struct ComposioHttpTransport {
    proxy: Arc<ComposioProxy>,
}

impl ComposioHttpTransport {
    pub fn new(proxy: Arc<ComposioProxy>) -> Self {
        Self { proxy }
    }

    async fn sdk(
        &self,
        method: &str,
        path: &str,
        body: Option<Value>,
        timeout: Duration,
    ) -> Result<Value, ComposioTransportError> {
        let bytes = body
            .as_ref()
            .map(|value| serde_json::to_vec(value).unwrap_or_default());
        let response = self
            .proxy
            .request(
                method,
                path,
                bytes,
                body.as_ref().map(|_| "application/json"),
                timeout,
            )
            .await
            .map_err(|message| {
                if message.to_ascii_lowercase().contains("timed out")
                    || message.to_ascii_lowercase().contains("timeout")
                {
                    ComposioTransportError::Timeout(message)
                } else {
                    ComposioTransportError::Unavailable(message)
                }
            })?;
        if (200..300).contains(&response.status) {
            response.json().ok_or_else(|| {
                ComposioTransportError::Unavailable(
                    "The integration response is invalid.".to_string(),
                )
            })
        } else {
            Err(ComposioTransportError::Api {
                status: response.status,
                body: response.json().unwrap_or(Value::Null),
                headers: response.headers,
            })
        }
    }
}

fn percent_encode(value: &str) -> String {
    encode_uri_component(value)
}

#[async_trait::async_trait]
impl ComposioApi for ComposioHttpTransport {
    async fn toolkits_list(&self, cursor: Option<&str>) -> Result<Value, ComposioTransportError> {
        let mut path =
            "/api/v3.1/toolkits?type=native&include_deprecated=false&limit=1000".to_string();
        if let Some(cursor) = cursor {
            path.push_str(&format!("&cursor={}", percent_encode(cursor)));
        }
        self.sdk("GET", &path, None, Duration::from_secs(15)).await
    }

    async fn connected_account_retrieve(&self, id: &str) -> Result<Value, ComposioTransportError> {
        self.sdk(
            "GET",
            &format!("/api/v3.1/connected_accounts/{id}"),
            None,
            Duration::from_secs(15),
        )
        .await
    }

    async fn connected_account_delete(&self, id: &str) -> Result<(), ComposioTransportError> {
        self.sdk(
            "DELETE",
            &format!("/api/v3.1/connected_accounts/{id}"),
            None,
            Duration::from_secs(15),
        )
        .await?;
        Ok(())
    }

    async fn session_create(
        &self,
        user_id: &str,
        body: Value,
    ) -> Result<Value, ComposioTransportError> {
        let mut body = body;
        if let Some(map) = body.as_object_mut() {
            map.insert("user_id".to_string(), json!(user_id));
        }
        self.sdk(
            "POST",
            "/api/v3.1/tool_router/session",
            Some(body),
            Duration::from_secs(20),
        )
        .await
    }

    async fn session_delete(&self, id: &str) -> Result<(), ComposioTransportError> {
        self.sdk(
            "DELETE",
            &format!("/api/v3.1/tool_router/session/{id}"),
            None,
            Duration::from_secs(15),
        )
        .await?;
        Ok(())
    }

    async fn session_search(&self, id: &str, body: Value) -> Result<Value, ComposioTransportError> {
        self.sdk(
            "POST",
            &format!("/api/v3.1/tool_router/session/{id}/search"),
            Some(body),
            Duration::from_secs(60),
        )
        .await
    }

    async fn session_execute(
        &self,
        id: &str,
        slug: &str,
        arguments: Value,
        account: Option<&str>,
    ) -> Result<Value, ComposioTransportError> {
        let mut body = json!({ "slug": slug, "arguments": arguments });
        if let Some(account) = account {
            body["account"] = json!(account);
        }
        self.sdk(
            "POST",
            &format!("/api/v3.1/tool_router/session/{id}/execute"),
            Some(body),
            Duration::from_secs(120),
        )
        .await
    }

    async fn session_execute_meta(
        &self,
        id: &str,
        slug: &str,
        arguments: Value,
    ) -> Result<Value, ComposioTransportError> {
        self.sdk(
            "POST",
            &format!("/api/v3.1/tool_router/session/{id}/execute/meta"),
            Some(json!({ "slug": slug, "arguments": arguments })),
            Duration::from_secs(120),
        )
        .await
    }

    async fn proxy_execute(
        &self,
        account_id: &str,
        endpoint: &str,
        method: &str,
        parameters: &[(String, String, Value)],
    ) -> Result<ProxyExecuteResponse, ComposioTransportError> {
        let params: Vec<Value> = parameters
            .iter()
            .map(|(location, name, value)| json!({ "in": location, "name": name, "value": value }))
            .collect();
        let body = self
            .sdk(
                "POST",
                "/api/v3.1/tools/proxy_execute",
                Some(json!({
                    "connected_account_id": account_id,
                    "endpoint": endpoint,
                    "method": method,
                    "parameters": params,
                })),
                Duration::from_secs(60),
            )
            .await?;
        let status = body.get("status").and_then(Value::as_u64).unwrap_or(200) as u16;
        Ok(ProxyExecuteResponse {
            status,
            data: body.get("data").cloned().unwrap_or(Value::Null),
        })
    }
}

// ---- Authorization flows (proxy.ts) ------------------------------------------

fn valid_state(value: &str) -> bool {
    value.len() == 43
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

fn valid_browser_key(value: &Value) -> bool {
    let Some(map) = value.as_object() else {
        return false;
    };
    if map
        .keys()
        .any(|key| !matches!(key.as_str(), "kty" | "crv" | "x" | "y" | "ext" | "key_ops"))
    {
        return false;
    }
    let coord = |key: &str| {
        map.get(key)
            .and_then(Value::as_str)
            .is_some_and(valid_state)
    };
    map.get("kty").and_then(Value::as_str) == Some("EC")
        && map.get("crv").and_then(Value::as_str) == Some("P-256")
        && coord("x")
        && coord("y")
        && map.get("ext").is_none_or(|ext| *ext == Value::Bool(true))
        && map
            .get("key_ops")
            .is_none_or(|ops| ops == &json!(["verify"]))
}

/// Upstream `managedAddressError` (`shared/managed-callback.ts`):
/// the broker loopback address form only covers loopback HTTP
/// and public HTTPS server addresses.
const MANAGED_ADDRESS_ERROR: &str = "Managed app sign-in cannot use this server address. Set NOD_PUBLIC_URL to an HTTPS address with a domain name, such as https://nod.example.com, or use HTTP on localhost with an SSH tunnel. Restart Nod and open that address.";

/// Upstream `managedAddress` loopback host labels: the broker
/// expects `localhost` / `ipv4` / `ipv6`, never the raw address
/// (`127.0.0.1` as a host label is refused with HTTP 400).
fn loopback_host_label(host: &str) -> Option<&'static str> {
    match host {
        "localhost" => Some("localhost"),
        "127.0.0.1" => Some("ipv4"),
        "::1" => Some("ipv6"),
        _ => None,
    }
}

fn ipv4_literal(hostname: &str) -> bool {
    let parts: Vec<&str> = hostname.split('.').collect();
    parts.len() == 4
        && parts
            .iter()
            .all(|part| !part.is_empty() && part.bytes().all(|b| b.is_ascii_digit()))
}

fn validate_callback(value: &str) -> Result<(String, String), String> {
    let invalid = || "The integration callback address is invalid.".to_string();
    let url = Url::parse(value).map_err(|_| invalid())?;
    let params: Vec<(String, String)> = url
        .query_pairs()
        .map(|(k, v)| (k.into_owned(), v.into_owned()))
        .collect();
    if params.len() != 1 || params[0].0 != "state" || !valid_state(&params[0].1) {
        return Err(invalid());
    }
    let hostname = url
        .host_str()
        .unwrap_or("")
        .trim_end_matches('.')
        .to_string();
    let port = url.port().unwrap_or(80);
    let loopback = matches!(hostname.as_str(), "localhost" | "127.0.0.1" | "::1");
    let local = url.scheme() == "http" && loopback && port >= 1;
    let public_https = url.scheme() == "https"
        && hostname != "localhost"
        && !hostname.ends_with(".localhost")
        && hostname.contains('.')
        && !ipv4_literal(&hostname)
        && !hostname.starts_with('[');
    let valid = (local || public_https)
        && url.path() == "/api/apps/callback"
        && url.username().is_empty()
        && url.password().is_none()
        && url.fragment().is_none()
        && value.chars().count() <= 1500;
    if !valid {
        return Err(invalid());
    }
    Ok((params.into_iter().next().unwrap().1, hostname))
}

impl ComposioProxy {
    pub async fn authorize(
        self: &Arc<Self>,
        toolkit: &str,
        callback_url: &str,
        reconnect_account_id: Option<&str>,
        app: Option<&str>,
    ) -> Result<nod_ports::IntegrationAuthorization, nod_ports::IntegrationError> {
        use nod_ports::IntegrationError;
        let invalid = || IntegrationError::message("The integration callback address is invalid.");
        let (_, _hostname) = validate_callback(callback_url).map_err(|_| invalid())?;
        let url_for_state = Url::parse(callback_url).map_err(|_| invalid())?;
        let state = url_for_state
            .query_pairs()
            .find(|(key, _)| key == "state")
            .map(|(_, value)| value.into_owned())
            .ok_or_else(invalid)?;
        let Some(browser) = &self.browser else {
            return Err(IntegrationError::message(
                "Open Nod on this computer to connect an app.",
            ));
        };
        let mut challenge_bytes = [0u8; 32];
        getrandom::fill(&mut challenge_bytes).expect("operating system randomness");
        let challenge = base64url(&challenge_bytes);
        let proxy = self.clone();
        let origin = self.origin.clone();
        let toolkit = toolkit.to_string();
        let callback_href = callback_url.to_string();
        let state_for_start = state.clone();
        let challenge_for_start = challenge.clone();
        let reconnect_for_start = reconnect_account_id.map(str::to_string);
        let start: BrowserStartFn = Arc::new(move |browser_key, ui_origin, native| {
            let proxy = proxy.clone();
            let origin = origin.clone();
            let toolkit = toolkit.clone();
            let callback_href = callback_href.clone();
            let state_owned = state_for_start.clone();
            let challenge_owned = challenge_for_start.clone();
            let reconnect_owned = reconnect_for_start.clone();
            Box::pin(async move {
                let browser_url = Url::parse(&ui_origin)
                    .map_err(|_| "The app sign-in address could not be verified.".to_string())?;
                if let Some(key) = &browser_key
                    && !valid_browser_key(key)
                {
                    return Err("The app sign-in browser key is invalid.".to_string());
                }
                let mut body = serde_json::Map::new();
                body.insert("toolkit".to_string(), Value::String(toolkit));
                let parsed_callback = Url::parse(&callback_href)
                    .map_err(|_| "The integration callback address is invalid.".to_string())?;
                let port = parsed_callback.port().unwrap_or(80);
                if parsed_callback.scheme() == "http" {
                    let host = loopback_host_label(parsed_callback.host_str().unwrap_or(""))
                        .ok_or_else(|| MANAGED_ADDRESS_ERROR.to_string())?;
                    body.insert(
                        "callback".to_string(),
                        json!({ "type": "loopback", "host": host, "port": port }),
                    );
                } else {
                    body.insert(
                        "callback".to_string(),
                        json!({ "type": "https", "url": callback_href }),
                    );
                }
                body.insert(
                    "transactionId".to_string(),
                    Value::String(state_owned.clone()),
                );
                body.insert("challenge".to_string(), Value::String(challenge_owned));
                if let Some(key) = browser_key {
                    body.insert("browserKey".to_string(), key);
                }
                let browser_origin = browser_url.origin().ascii_serialization();
                if browser_url.scheme() == "https" {
                    body.insert(
                        "uiOrigin".to_string(),
                        json!({ "type": "https", "url": browser_origin }),
                    );
                } else {
                    let host = loopback_host_label(browser_url.host_str().unwrap_or_default())
                        .ok_or_else(|| MANAGED_ADDRESS_ERROR.to_string())?;
                    body.insert(
                        "uiOrigin".to_string(),
                        json!({
                            "type": "loopback",
                            "host": host,
                            "port": browser_url.port().unwrap_or(80),
                        }),
                    );
                }
                if let Some(native) = native {
                    body.insert("native".to_string(), native);
                }
                if let Some(reconnect) = reconnect_owned {
                    body.insert("reconnectAccountId".to_string(), Value::String(reconnect));
                }
                let result = proxy
                    .rpc(
                        "/v2/connect/start",
                        Value::Object(body),
                        Duration::from_secs(30),
                    )
                    .await
                    .map_err(|error| error.to_string())?;
                let redirect_url = result
                    .get("redirectUrl")
                    .and_then(Value::as_str)
                    .ok_or_else(|| "The app sign-in address could not be verified.".to_string())?;
                let transaction = result
                    .get("transactionId")
                    .and_then(Value::as_str)
                    .filter(|value| valid_state(value))
                    .ok_or_else(|| "The app sign-in address could not be verified.".to_string())?;
                if transaction != state_owned {
                    return Err("The app sign-in address could not be verified.".to_string());
                }
                let redirect = Url::parse(redirect_url)
                    .map_err(|_| "The app sign-in address could not be verified.".to_string())?;
                if redirect.origin().ascii_serialization() != origin
                    || redirect.path() != "/v2/connect/pair"
                    || !redirect.username().is_empty()
                    || redirect.password().is_some()
                    || redirect.fragment().is_some()
                {
                    return Err("The app sign-in address could not be verified.".to_string());
                }
                let params: Vec<(String, String)> = redirect
                    .query_pairs()
                    .map(|(k, v)| (k.into_owned(), v.into_owned()))
                    .collect();
                if params.len() != 1 || params[0].0 != "ticket" || params[0].1.is_empty() {
                    return Err("The app sign-in address could not be verified.".to_string());
                }
                Ok(redirect.to_string())
            })
        });
        let url = browser
            .open(&state, &self.origin, start, app)
            .await
            .map_err(IntegrationError::message)?;
        Ok(nod_ports::IntegrationAuthorization {
            account_id: format!("pending_{state}"),
            url,
            verification_secret: Some(challenge),
        })
    }

    pub async fn connection_status(
        self: &Arc<Self>,
        url: &str,
    ) -> Result<nod_ports::ConnectionStatus, nod_ports::IntegrationError> {
        use nod_ports::IntegrationError;
        let invalid = || IntegrationError::message("The integration connection link is invalid.");
        let Some(browser) = &self.browser else {
            return Err(invalid());
        };
        if !browser.owns(url) {
            return Err(invalid());
        }
        let Some(remote) = browser.remote(url) else {
            return Ok(nod_ports::ConnectionStatus {
                pairing_confirmed: false,
                failed: None,
            });
        };
        let parsed = Url::parse(&remote).map_err(|_| invalid())?;
        let params: Vec<(String, String)> = parsed
            .query_pairs()
            .map(|(k, v)| (k.into_owned(), v.into_owned()))
            .collect();
        if parsed.origin().ascii_serialization() != self.origin
            || parsed.path() != "/v2/connect/pair"
            || !parsed.username().is_empty()
            || parsed.password().is_some()
            || parsed.fragment().is_some()
            || params.len() != 1
            || params[0].0 != "ticket"
            || params[0].1.is_empty()
            || params[0].1.chars().count() > 16_000
        {
            return Err(invalid());
        }
        let result = self
            .rpc(
                "/v2/connect/status",
                json!({ "ticket": params[0].1 }),
                Duration::from_secs(5),
            )
            .await?;
        let pairing_confirmed = result
            .get("pairingConfirmed")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        Ok(nod_ports::ConnectionStatus {
            pairing_confirmed,
            failed: (result.get("failed") == Some(&Value::Bool(true))).then_some(true),
        })
    }

    pub async fn parse_callback(
        self: &Arc<Self>,
        query: &Value,
        pending: Option<&nod_ports::PendingCallback>,
    ) -> Result<nod_ports::CallbackOutcome, nod_ports::IntegrationError> {
        use nod_ports::IntegrationError;
        let unavailable =
            || IntegrationError::message("This integration connection attempt is unavailable.");
        let state = query
            .get("state")
            .and_then(Value::as_str)
            .filter(|value| valid_state(value))
            .ok_or_else(unavailable)?;
        let completion_token = query
            .get("completion_token")
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty() && value.chars().count() <= 24_000)
            .ok_or_else(unavailable)?;
        let Some(pending) = pending else {
            return Err(unavailable());
        };
        let Some(secret) = &pending.verification_secret else {
            return Err(unavailable());
        };
        if pending.account_id != format!("pending_{state}") {
            return Err(unavailable());
        }
        if let Some(browser) = &self.browser {
            browser.finish(state);
        }
        let result = self
            .rpc(
                "/v2/connect/complete",
                json!({
                    "completionToken": completion_token,
                    "transactionId": state,
                    "challenge": secret,
                }),
                Duration::from_secs(30),
            )
            .await?;
        let account_id = result
            .get("connectedAccountId")
            .and_then(Value::as_str)
            .filter(|value| {
                (1..=200).contains(&value.chars().count())
                    && value
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
            })
            .ok_or_else(|| {
                IntegrationError::message("The integration connection could not be confirmed.")
            })?;
        let toolkit = result
            .get("toolkit")
            .and_then(Value::as_str)
            .ok_or_else(|| {
                IntegrationError::message("The integration connection could not be confirmed.")
            })?;
        if result.get("status").and_then(Value::as_str) != Some("ACTIVE")
            || toolkit != pending.service
        {
            return Err(IntegrationError::message(
                "The connected integration does not match this attempt.",
            ));
        }
        Ok(nod_ports::CallbackOutcome {
            state: state.to_string(),
            account_id: account_id.to_string(),
            pending_account_id: Some(pending.account_id.clone()),
            success: true,
        })
    }
}

// ---- Gmail message port (gmail-message.ts) -----------------------------------

fn without_comments(value: &str) -> String {
    let mut plain = String::new();
    let mut depth = 0i32;
    let mut chars = value.chars().peekable();
    while let Some(ch) = chars.next() {
        match ch {
            '\\' if depth > 0 => {
                chars.next();
            }
            '(' => depth += 1,
            ')' => depth = (depth - 1).max(0),
            _ => {
                if depth == 0 {
                    plain.push(ch);
                }
            }
        }
    }
    plain
}

pub fn valid_email(address: &str) -> bool {
    if address.chars().count() > 320 {
        return false;
    }
    let Some((local, domain)) = address.split_once('@') else {
        return false;
    };
    if domain.contains('@') || local.is_empty() || domain.is_empty() {
        return false;
    }
    let local_ok = local.bytes().all(|b| {
        b.is_ascii_alphanumeric()
            || matches!(
                b,
                b'.' | b'!'
                    | b'#'
                    | b'$'
                    | b'%'
                    | b'&'
                    | b'\''
                    | b'*'
                    | b'+'
                    | b'/'
                    | b'='
                    | b'?'
                    | b'^'
                    | b'_'
                    | b'`'
                    | b'{'
                    | b'|'
                    | b'}'
                    | b'~'
                    | b'-'
            )
    });
    let domain_ok = domain.split('.').all(|label| {
        !label.is_empty()
            && label.len() <= 63
            && label
                .bytes()
                .next()
                .is_some_and(|b| b.is_ascii_alphanumeric())
            && label
                .bytes()
                .last()
                .is_some_and(|b| b.is_ascii_alphanumeric())
            && label
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-')
    });
    local_ok && domain_ok
}

/// Upstream `mailbox`: extract and validate an email address
/// from a header value.
pub fn mailbox(value: &str) -> Option<String> {
    if value
        .chars()
        .any(|ch| matches!(ch, ',' | ';' | '\r' | '\n'))
    {
        return None;
    }
    let plain = without_comments(value);
    let mut bracketed: Vec<String> = Vec::new();
    let mut rest = plain.as_str();
    while let Some(open) = rest.find('<') {
        let after = &rest[open + 1..];
        if let Some(close) = after.find('>') {
            let inside = &after[..close];
            if !inside.is_empty()
                && !inside.chars().any(|ch| ch.is_whitespace())
                && inside.contains('@')
            {
                bracketed.push(inside.to_string());
            }
            rest = &after[close + 1..];
        } else {
            break;
        }
    }
    let address = bracketed
        .last()
        .cloned()
        .unwrap_or(plain)
        .trim()
        .to_ascii_lowercase();
    valid_email(&address).then_some(address)
}

#[derive(Debug, Clone)]
pub struct GmailMessageData {
    pub id: String,
    pub internal_date: String,
    pub label_ids: Vec<String>,
    pub payload: Value,
}

fn valid_gmail_id(value: &str) -> bool {
    (1..=200).contains(&value.chars().count())
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

fn parse_headers(value: &Value) -> Option<Vec<(String, String)>> {
    let items = value.as_array()?;
    if items.len() > 200 {
        return None;
    }
    let mut out = Vec::new();
    for item in items {
        let map = item.as_object()?;
        let name = map.get("name")?.as_str()?;
        let header_value = map.get("value")?.as_str()?;
        if name.chars().count() > 100 || header_value.chars().count() > 8192 {
            return None;
        }
        out.push((name.to_string(), header_value.to_string()));
    }
    Some(out)
}

/// `messageSchema` parse (gmail-message.ts / sent-email.ts).
pub fn parse_gmail_message(value: &Value) -> Option<GmailMessageData> {
    let map = value.as_object()?;
    let id = map.get("id")?.as_str()?;
    if !valid_gmail_id(id) {
        return None;
    }
    let internal_date = map.get("internalDate")?.as_str()?;
    if internal_date.is_empty()
        || internal_date.len() > 16
        || !internal_date.bytes().all(|b| b.is_ascii_digit())
    {
        return None;
    }
    let label_ids = match map.get("labelIds") {
        None => Vec::new(),
        Some(Value::Array(items)) => {
            if items.len() > 100 {
                return None;
            }
            items
                .iter()
                .map(|item| item.as_str().map(str::to_string))
                .collect::<Option<Vec<_>>>()?
        }
        Some(_) => return None,
    };
    let payload = map.get("payload")?;
    let headers = payload.get("headers").unwrap_or(&Value::Null);
    if !headers.is_null() {
        parse_headers(headers)?;
    }
    Some(GmailMessageData {
        id: id.to_string(),
        internal_date: internal_date.to_string(),
        label_ids,
        payload: payload.clone(),
    })
}

pub fn header_values(message: &GmailMessageData, name: &str) -> Vec<String> {
    let Some(headers) = message.payload.get("headers").and_then(parse_headers) else {
        return Vec::new();
    };
    headers
        .into_iter()
        .filter(|(header_name, _)| header_name.eq_ignore_ascii_case(name))
        .map(|(_, value)| value)
        .collect()
}

fn decode_base64url(data: &str) -> Vec<u8> {
    let mut values = Vec::with_capacity(data.len());
    for &b in data.as_bytes() {
        values.push(match b {
            b'A'..=b'Z' => b - b'A',
            b'a'..=b'z' => b - b'a' + 26,
            b'0'..=b'9' => b - b'0' + 52,
            b'-' => 62,
            b'_' => 63,
            b'=' => 64,
            _ => 64,
        });
    }
    let mut out = Vec::new();
    for chunk in values.chunks(4) {
        let mut acc = 0u32;
        let mut count = 0usize;
        for &v in chunk.iter().filter(|&&v| v != 64) {
            acc = (acc << 6) | v as u32;
            count += 1;
        }
        acc <<= 6 * (4 - count);
        let bytes = [(acc >> 16) as u8, (acc >> 8) as u8, acc as u8];
        let emit = match (chunk.len(), count) {
            (_, 4) | (4, _) => 3,
            (3, 3) => 2,
            (2, 2) => 1,
            _ => count.saturating_sub(1).min(3),
        };
        out.extend_from_slice(&bytes[..emit.min(3)]);
    }
    out
}

fn strip_quoted_lines(text: &str) -> String {
    let mut out = String::new();
    for (index, line) in text.split('\n').enumerate() {
        if index > 0 {
            out.push('\n');
        }
        let trimmed = line.trim_start_matches([' ', '\t', '\r']);
        if trimmed.starts_with('>') {
            continue;
        }
        out.push_str(line);
    }
    out
}

struct HtmlNode {
    name: String,
    attrs: Vec<(String, String)>,
    text: Option<String>,
    children: Vec<HtmlNode>,
}

const VOID_ELEMENTS: [&str; 14] = [
    "area", "base", "br", "col", "embed", "hr", "img", "input", "link", "meta", "param", "source",
    "track", "wbr",
];

fn decode_html_entities(text: &str) -> String {
    let mut out = String::new();
    let mut rest = text;
    while let Some(pos) = rest.find('&') {
        out.push_str(&rest[..pos]);
        let semi = rest[pos..].find(';');
        match semi {
            Some(off) if off <= 12 => {
                let entity = &rest[pos + 1..pos + off];
                let decoded: Option<String> = match entity {
                    "amp" => Some("&".to_string()),
                    "lt" => Some("<".to_string()),
                    "gt" => Some(">".to_string()),
                    "quot" => Some("\"".to_string()),
                    "apos" => Some("'".to_string()),
                    "nbsp" => Some("\u{A0}".to_string()),
                    _ if entity.starts_with("#x") || entity.starts_with("#X") => {
                        u32::from_str_radix(&entity[2..], 16)
                            .ok()
                            .and_then(char::from_u32)
                            .map(|ch| ch.to_string())
                    }
                    _ if entity.starts_with('#') => entity[1..]
                        .parse::<u32>()
                        .ok()
                        .and_then(char::from_u32)
                        .map(|ch| ch.to_string()),
                    _ => None,
                };
                match decoded {
                    Some(decoded) => {
                        out.push_str(&decoded);
                        rest = &rest[pos + off + 1..];
                    }
                    None => {
                        out.push('&');
                        rest = &rest[pos + 1..];
                    }
                }
            }
            _ => {
                out.push('&');
                rest = &rest[pos + 1..];
            }
        }
    }
    out.push_str(rest);
    out
}

fn parse_html_fragment(html: &str) -> HtmlNode {
    let mut root = HtmlNode {
        name: "#root".to_string(),
        attrs: Vec::new(),
        text: None,
        children: Vec::new(),
    };
    let mut stack: Vec<HtmlNode> = vec![HtmlNode {
        name: "#document-fragment".to_string(),
        attrs: Vec::new(),
        text: None,
        children: Vec::new(),
    }];
    let bytes = html.as_bytes();
    let mut index = 0usize;
    let push_text = |stack: &mut Vec<HtmlNode>, text: &str| {
        if !text.is_empty() {
            stack.last_mut().unwrap().children.push(HtmlNode {
                name: "#text".to_string(),
                attrs: Vec::new(),
                text: Some(decode_html_entities(text)),
                children: Vec::new(),
            });
        }
    };
    while index < html.len() {
        if bytes[index] == b'<' {
            if html[index..].starts_with("<!--") {
                match html[index + 4..].find("-->") {
                    Some(end) => index += 4 + end + 3,
                    None => break,
                }
                continue;
            }
            let Some(close) = html[index..].find('>') else {
                break;
            };
            let inside = &html[index + 1..index + close];
            index += close + 1;
            if let Some(rest) = inside.strip_prefix('/') {
                let name = rest
                    .split_whitespace()
                    .next()
                    .unwrap_or("")
                    .to_ascii_lowercase();
                // Pop to the matching open element if present.
                if let Some(pos) = stack.iter().rposition(|node| node.name == name)
                    && pos > 0
                {
                    while stack.len() > pos {
                        let finished = stack.pop().unwrap();
                        stack.last_mut().unwrap().children.push(finished);
                    }
                }
                continue;
            }
            if inside.starts_with('!') || inside.starts_with('?') {
                continue;
            }
            let self_closing = inside.trim_end().ends_with('/');
            let mut parts = inside
                .trim_end_matches('/')
                .splitn(2, |ch: char| ch.is_whitespace());
            let name = parts.next().unwrap_or("").to_ascii_lowercase();
            if name.is_empty() {
                continue;
            }
            let attr_source = parts.next().unwrap_or("");
            let mut attrs = Vec::new();
            let mut rest = attr_source;
            loop {
                let trimmed = rest.trim_start();
                if trimmed.is_empty() {
                    break;
                }
                let name_end = trimmed
                    .find(|ch: char| ch.is_whitespace() || ch == '=')
                    .unwrap_or(trimmed.len());
                let attr_name = trimmed[..name_end].to_ascii_lowercase();
                let mut tail = &trimmed[name_end..];
                let mut attr_value = String::new();
                if let Some(after_eq) = tail.trim_start().strip_prefix('=') {
                    let after_eq = after_eq.trim_start();
                    if let Some(stripped) = after_eq
                        .strip_prefix('"')
                        .or_else(|| after_eq.strip_prefix('\''))
                    {
                        let quote = after_eq.chars().next().unwrap();
                        match stripped.find(quote) {
                            Some(end) => {
                                attr_value = stripped[..end].to_string();
                                tail = &stripped[end + 1..];
                            }
                            None => {
                                attr_value = stripped.to_string();
                                tail = "";
                            }
                        }
                    } else {
                        let end = after_eq
                            .find(|ch: char| ch.is_whitespace())
                            .unwrap_or(after_eq.len());
                        attr_value = after_eq[..end].to_string();
                        tail = &after_eq[end..];
                    }
                }
                if !attr_name.is_empty() {
                    attrs.push((attr_name, decode_html_entities(&attr_value)));
                }
                rest = tail;
            }
            let node = HtmlNode {
                name: name.clone(),
                attrs,
                text: None,
                children: Vec::new(),
            };
            if VOID_ELEMENTS.contains(&name.as_str()) || self_closing {
                stack.last_mut().unwrap().children.push(node);
            } else {
                stack.push(node);
            }
        } else {
            let next = html[index..]
                .find('<')
                .map(|off| index + off)
                .unwrap_or(html.len());
            push_text(&mut stack, &html[index..next]);
            index = next;
        }
    }
    while stack.len() > 1 {
        let finished = stack.pop().unwrap();
        stack.last_mut().unwrap().children.push(finished);
    }
    root.children = stack.pop().unwrap().children;
    root
}

fn html_quoted(node: &HtmlNode) -> bool {
    if matches!(
        node.name.as_str(),
        "script" | "style" | "noscript" | "template" | "blockquote"
    ) {
        return true;
    }
    node.attrs.iter().any(|(name, value)| {
        if name == "type" {
            value == "cite"
        } else if name == "class" {
            value
                .split_whitespace()
                .any(|class| matches!(class, "gmail_quote" | "yahoo_quoted" | "protonmail_quote"))
        } else {
            false
        }
    })
}

fn html_text(html: &str) -> Option<String> {
    let document = parse_html_fragment(html);
    let mut output: Vec<String> = Vec::new();
    let mut stack: Vec<&HtmlNode> = vec![&document];
    let mut count = 0usize;
    while let Some(node) = stack.first().copied() {
        stack.remove(0);
        count += 1;
        if count > 3000 {
            return None;
        }
        if html_quoted(node) {
            continue;
        }
        if node.name == "#text" {
            output.push(node.text.clone().unwrap_or_default());
        }
        for (index, child) in node.children.iter().enumerate() {
            stack.insert(index, child);
        }
    }
    Some(output.join(" "))
}

/// Port of `messageText` (gmail-message.ts).
pub fn gmail_message_text(payload: &Value) -> Option<String> {
    use std::collections::VecDeque;
    let mut queue: VecDeque<(Value, i32)> = VecDeque::new();
    queue.push_back((payload.clone(), 0));
    let mut plain: Vec<String> = Vec::new();
    let mut html: Vec<String> = Vec::new();
    let mut size = 0usize;
    let mut visited = 0usize;
    while let Some((value, depth)) = queue.pop_front() {
        visited += 1;
        if visited > 50 {
            return None;
        }
        if !value.is_object() || depth > 8 {
            return None;
        }
        let part = value.as_object().unwrap();
        let headers = match part.get("headers") {
            None => Vec::new(),
            Some(raw) => parse_headers(raw)?,
        };
        let filename = part.get("filename").and_then(Value::as_str).unwrap_or("");
        let mime = part.get("mimeType").and_then(Value::as_str).unwrap_or("");
        let attachment = !filename.is_empty()
            || mime == "message/rfc822"
            || headers.iter().any(|(name, value)| {
                name.eq_ignore_ascii_case("content-disposition") && {
                    let lowered = value.trim_start().to_ascii_lowercase();
                    lowered.starts_with("attachment")
                        && lowered[10..]
                            .chars()
                            .next()
                            .is_none_or(|ch| !ch.is_ascii_alphanumeric() && ch != '_')
                }
            });
        if attachment {
            continue;
        }
        if let Some(Value::Array(parts)) = part.get("parts") {
            if parts.len() > 50 {
                return None;
            }
            for child in parts {
                queue.push_back((child.clone(), depth + 1));
            }
        }
        if mime != "text/plain" && mime != "text/html" {
            continue;
        }
        let Some(data) = part
            .get("body")
            .and_then(|body| body.get("data"))
            .and_then(Value::as_str)
        else {
            continue;
        };
        if data.chars().count() > 100_000
            || !data
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'=' | b'+' | b'/'))
        {
            return None;
        }
        // Upstream restricts to the base64url alphabet
        // (`^[a-zA-Z0-9_=-]*$`); '+'/'/' above are unreachable
        // in practice because the check below mirrors it.
        if !data
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'='))
        {
            return None;
        }
        let decoded = decode_base64url(data);
        let text = String::from_utf8_lossy(&decoded).into_owned();
        size += text.chars().map(char::len_utf16).sum::<usize>();
        if size > 64_000 {
            return None;
        }
        if mime == "text/plain" {
            plain.push(strip_quoted_lines(&text));
        } else {
            html.push(text);
        }
    }
    if !plain.is_empty() {
        return Some(plain.join("\n"));
    }
    if html.is_empty() {
        return None;
    }
    html_text(&html.join("\n"))
}

// ---- Sent/inbox readers (sent-email.ts) ---------------------------------------

async fn gmail_get(
    api: &dyn ComposioApi,
    account_id: &str,
    path: &str,
    parameters: &[(String, Value)],
) -> Result<Option<Value>, ComposioTransportError> {
    let params: Vec<(String, String, Value)> = parameters
        .iter()
        .map(|(name, value)| ("query".to_string(), name.clone(), value.clone()))
        .collect();
    let response = api
        .proxy_execute(
            account_id,
            &format!("https://gmail.googleapis.com/gmail/v1/users/me/{path}"),
            "GET",
            &params,
        )
        .await?;
    if response.status != 200 {
        return Err(ComposioTransportError::Unavailable(
            "Gmail did not answer.".to_string(),
        ));
    }
    let serialized = serde_json::to_string(&response.data).unwrap_or_default();
    if serialized.chars().map(char::len_utf16).sum::<usize>() > 1_000_000 {
        return Ok(None);
    }
    Ok(Some(response.data))
}

fn message_ids(value: Option<&Value>, max: usize) -> Option<Vec<String>> {
    let items = value
        .and_then(|data| data.get("messages"))
        .and_then(Value::as_array);
    let items = items?;
    if items.len() > max {
        return None;
    }
    items
        .iter()
        .map(|item| {
            item.get("id")
                .and_then(Value::as_str)
                .filter(|id| valid_gmail_id(id))
                .map(str::to_string)
        })
        .collect()
}

fn thread_ids(value: Option<&Value>) -> Option<Vec<String>> {
    let items = value
        .and_then(|data| data.get("threads"))
        .and_then(Value::as_array)?;
    if items.len() > 40 {
        return None;
    }
    items
        .iter()
        .map(|item| {
            item.get("id")
                .and_then(Value::as_str)
                .filter(|id| valid_gmail_id(id))
                .map(str::to_string)
        })
        .collect()
}

fn gmail_automated(message: &GmailMessageData) -> bool {
    header_values(message, "auto-submitted")
        .iter()
        .any(|value| {
            !value.trim_start().to_ascii_lowercase().starts_with("no")
                || value
                    .trim_start()
                    .split(|ch: char| !ch.is_ascii_alphanumeric() && ch != '_')
                    .next()
                    .is_none_or(|word| !word.eq_ignore_ascii_case("no"))
        })
        || header_values(message, "precedence").iter().any(|value| {
            let lowered = value.to_ascii_lowercase();
            lowered.contains("bulk") || lowered.contains("list") || lowered.contains("junk")
        })
        || !header_values(message, "list-unsubscribe").is_empty()
}

fn display_name(value: &str) -> String {
    let trimmed = value.trim();
    let Some(open) = trimmed.rfind('<') else {
        return String::new();
    };
    if !trimmed.ends_with('>') {
        return String::new();
    }
    let before = trimmed[..open].trim().trim_matches('"').trim();
    if before.contains('<') {
        return String::new();
    }
    before.to_string()
}

pub async fn read_inbox_snippets(
    api: &dyn ComposioApi,
    account_id: &str,
) -> Result<Vec<nod_ports::InboxSnippet>, nod_ports::IntegrationError> {
    use nod_ports::IntegrationError;
    let list = gmail_get(
        api,
        account_id,
        "messages",
        &[
            (
                "q".to_string(),
                json!(
                    "in:inbox newer_than:14d -category:promotions -category:social -category:forums"
                ),
            ),
            ("maxResults".to_string(), json!(15)),
            ("fields".to_string(), json!("messages/id")),
        ],
    )
    .await
    .map_err(transport_to_integration)?;
    let ids = message_ids(list.as_ref(), 15)
        .ok_or_else(|| IntegrationError::message("The Gmail response was invalid."))?;
    let mut out = Vec::new();
    for id in &ids {
        let Ok(Some(raw)) = gmail_get(
            api,
            account_id,
            &format!("messages/{id}"),
            &[
                ("format".to_string(), json!("metadata")),
                ("metadataHeaders".to_string(), json!("Subject")),
                ("fields".to_string(), json!("snippet,payload/headers")),
            ],
        )
        .await
        else {
            continue;
        };
        let snippet = raw
            .get("snippet")
            .and_then(Value::as_str)
            .filter(|text| text.chars().count() <= 2000)
            .unwrap_or("");
        let headers_valid = raw
            .get("payload")
            .and_then(|payload| payload.get("headers"))
            .is_none_or(|headers| {
                headers.as_array().is_some_and(|items| items.len() <= 50)
                    && parse_headers(&raw["payload"]["headers"])
                        .is_some_and(|parsed| parsed.len() <= 50)
            });
        if !headers_valid {
            continue;
        }
        let subject = raw
            .get("payload")
            .and_then(|payload| payload.get("headers"))
            .and_then(|headers| headers.as_array())
            .and_then(|items| {
                items.iter().find_map(|item| {
                    let name = item.get("name")?.as_str()?;
                    let value = item.get("value")?.as_str()?;
                    name.eq_ignore_ascii_case("subject")
                        .then(|| value.to_string())
                })
            })
            .unwrap_or_default();
        out.push(nod_ports::InboxSnippet {
            subject,
            snippet: snippet.to_string(),
        });
    }
    Ok(out)
}

pub async fn read_inbox_threads(
    api: &dyn ComposioApi,
    account_id: &str,
) -> Result<Vec<nod_ports::InboxThread>, nod_ports::IntegrationError> {
    use nod_ports::IntegrationError;
    let list = gmail_get(
        api,
        account_id,
        "threads",
        &[
            (
                "q".to_string(),
                json!(
                    "in:inbox newer_than:30d -category:promotions -category:social -category:forums"
                ),
            ),
            ("maxResults".to_string(), json!(40)),
            ("fields".to_string(), json!("threads/id")),
        ],
    )
    .await
    .map_err(transport_to_integration)?;
    let ids = thread_ids(list.as_ref())
        .ok_or_else(|| IntegrationError::message("The Gmail response was invalid."))?;
    let mut threads = Vec::new();
    for chunk in ids.chunks(8) {
        for id in chunk {
            let Ok(Some(raw)) = gmail_get(
                api,
                account_id,
                &format!("threads/{id}"),
                &[("format".to_string(), json!("full"))],
            )
            .await
            else {
                continue;
            };
            let Some(messages_raw) = raw.get("messages").and_then(Value::as_array) else {
                continue;
            };
            if messages_raw.is_empty() || messages_raw.len() > 100 {
                continue;
            }
            let parsed: Option<Vec<GmailMessageData>> =
                messages_raw.iter().map(parse_gmail_message).collect();
            let Some(parsed) = parsed else { continue };
            let messages: Vec<GmailMessageData> = parsed
                .into_iter()
                .filter(|message| !message.label_ids.iter().any(|id| id == "DRAFT"))
                .collect();
            let Some(latest) = messages.last() else {
                continue;
            };
            let Some(theirs) = messages
                .iter()
                .rev()
                .find(|message| !message.label_ids.iter().any(|id| id == "SENT"))
            else {
                continue;
            };
            let labels: std::collections::HashSet<&str> = messages
                .iter()
                .flat_map(|message| message.label_ids.iter().map(String::as_str))
                .collect();
            let subject = header_values(&messages[0], "subject")
                .into_iter()
                .next()
                .unwrap_or_default();
            let from_raw = header_values(theirs, "from")
                .into_iter()
                .next()
                .unwrap_or_default();
            threads.push(nod_ports::InboxThread {
                subject,
                from: display_name(&from_raw),
                received: gmail_internal_date_iso(&latest.internal_date),
                messages: messages.len(),
                waiting_on_you: !latest.label_ids.iter().any(|id| id == "SENT"),
                flagged: labels.contains("STARRED") || labels.contains("IMPORTANT"),
                automated: gmail_automated(theirs),
                text: gmail_message_text(&theirs.payload).unwrap_or_default(),
            });
        }
    }
    Ok(threads)
}

pub async fn read_sent_emails(
    api: &dyn ComposioApi,
    account_id: &str,
) -> Result<Vec<nod_ports::SentEmail>, nod_ports::IntegrationError> {
    use nod_ports::IntegrationError;
    let list = gmail_get(
        api,
        account_id,
        "messages",
        &[
            ("q".to_string(), json!("in:sent")),
            ("maxResults".to_string(), json!(30)),
            ("fields".to_string(), json!("messages/id")),
        ],
    )
    .await
    .map_err(transport_to_integration)?;
    let ids = message_ids(list.as_ref(), 30)
        .ok_or_else(|| IntegrationError::message("The Gmail response was invalid."))?;
    let mut emails = Vec::new();
    for id in &ids {
        let Ok(Some(raw)) = gmail_get(
            api,
            account_id,
            &format!("messages/{id}"),
            &[("format".to_string(), json!("full"))],
        )
        .await
        else {
            continue;
        };
        let Some(message) = parse_gmail_message(&raw) else {
            continue;
        };
        if message.label_ids.iter().any(|id| id == "DRAFT") {
            continue;
        }
        let Some(text) = gmail_message_text(&message.payload).filter(|text| !text.is_empty())
        else {
            continue;
        };
        let from = header_values(&message, "from")
            .into_iter()
            .next()
            .and_then(|value| mailbox(&value))
            .unwrap_or_default();
        let mut to = Vec::new();
        for header in ["to", "cc"] {
            for value in header_values(&message, header) {
                for part in value.split(',') {
                    if let Some(address) = mailbox(part) {
                        to.push(address);
                    }
                }
            }
        }
        emails.push(nod_ports::SentEmail {
            from,
            to,
            automated: gmail_automated(&message),
            text,
        });
    }
    Ok(emails)
}

fn gmail_internal_date_iso(internal_date: &str) -> String {
    internal_date
        .parse::<i64>()
        .ok()
        .and_then(|ms| {
            time::OffsetDateTime::from_unix_timestamp_nanos((ms as i128) * 1_000_000).ok()
        })
        .map(iso_timestamp)
        .unwrap_or_default()
}

pub fn transport_to_integration(error: ComposioTransportError) -> nod_ports::IntegrationError {
    match &error {
        ComposioTransportError::Api { status, .. } => {
            nod_ports::IntegrationError::Connection(IntegrationConnectionError::new(
                connection_reason(Some(i64::from(*status)), false, false)
                    .unwrap_or(ConnectionReason::Unavailable),
                ConnectionPhase::Session,
                Some(*status),
                error.code(),
            ))
        }
        ComposioTransportError::Timeout(_) => {
            nod_ports::IntegrationError::Connection(IntegrationConnectionError::new(
                ConnectionReason::Timeout,
                ConnectionPhase::Session,
                None,
                None,
            ))
        }
        ComposioTransportError::Unavailable(message) => {
            nod_ports::IntegrationError::message(message.clone())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn seal_open_identity_roundtrip() {
        let key = [7u8; 32];
        let sealed = seal_identity(&key, b"aad", b"plaintext-data");
        let opened = open_identity(&key, b"aad", &sealed).expect("roundtrip");
        assert_eq!(opened, b"plaintext-data");
        assert!(open_identity(&[9u8; 32], b"aad", &sealed).is_none());
        assert!(open_identity(&key, b"other-aad", &sealed).is_none());
    }

    #[test]
    fn proxy_user_agent_is_versioned_product_id() {
        assert_eq!(
            INTEGRATION_PROXY_USER_AGENT,
            format!("nod/{}", env!("CARGO_PKG_VERSION"))
        );
    }

    #[test]
    fn loopback_host_labels_match_broker_address_form() {
        // The broker's loopback address form takes these labels,
        // never the raw address: `127.0.0.1` is refused (HTTP 400).
        assert_eq!(loopback_host_label("localhost"), Some("localhost"));
        assert_eq!(loopback_host_label("127.0.0.1"), Some("ipv4"));
        assert_eq!(loopback_host_label("::1"), Some("ipv6"));
        assert_eq!(loopback_host_label("example.com"), None);
        assert_eq!(loopback_host_label(""), None);
    }

    struct HeaderKeyStore;

    impl CredentialKeyStore for HeaderKeyStore {
        fn id(&self) -> &str {
            "test"
        }
        fn configured(&self) -> bool {
            true
        }
        fn get_key(&self) -> Result<Vec<u8>, nod_ports::KeyStoreError> {
            Ok(vec![7u8; 32])
        }
    }

    struct HeaderCheckpoint;

    #[async_trait::async_trait]
    impl IntegrationIdentityCheckpoint for HeaderCheckpoint {
        async fn read(&self) -> Result<Option<String>, String> {
            Ok(None)
        }
        async fn commit(&self, _public_key: &str) -> Result<(), String> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn proxy_client_sends_user_agent() {
        use std::sync::Mutex;
        use tokio::io::AsyncWriteExt;

        let root = std::env::temp_dir().join(format!(
            "nod-ua-probe-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("clock")
                .as_nanos()
        ));
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            std::fs::DirBuilder::new()
                .recursive(true)
                .mode(0o700)
                .create(&root)
                .expect("private root");
        }
        #[cfg(not(unix))]
        std::fs::create_dir_all(&root).expect("root");

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let seen: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
        let seen_task = seen.clone();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.expect("accept");
            let mut head = Vec::new();
            let mut chunk = [0u8; 1024];
            loop {
                use tokio::io::AsyncReadExt;
                let read = stream.read(&mut chunk).await.expect("read");
                if read == 0 {
                    break;
                }
                head.extend_from_slice(&chunk[..read]);
                if head.windows(4).any(|w| w == b"\r\n\r\n") {
                    break;
                }
            }
            let text = String::from_utf8_lossy(&head);
            for line in text.lines().skip(1) {
                let line = line.trim_end_matches('\r');
                if let Some(value) = line.strip_prefix("user-agent: ") {
                    *seen_task.lock().expect("lock") = Some(value.to_string());
                } else if let Some(value) = line.strip_prefix("User-Agent: ") {
                    *seen_task.lock().expect("lock") = Some(value.to_string());
                }
            }
            let body = r#"{"state":"enabled","userId":"mismatch"}"#;
            let response = format!(
                "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            );
            stream.write_all(response.as_bytes()).await.expect("write");
        });

        let proxy = ComposioProxy::new(
            Some(&format!("http://127.0.0.1:{port}")),
            "owner-ua-test".to_string(),
            root.clone(),
            Arc::new(HeaderKeyStore),
            Arc::new(HeaderCheckpoint),
            None,
        )
        .expect("proxy");
        proxy.initialize().await.expect("identity");
        let _ = proxy
            .request(
                "POST",
                "/v2/access/enroll",
                Some(b"{}".to_vec()),
                Some("application/json"),
                Duration::from_secs(10),
            )
            .await;
        server.await.expect("server");
        std::fs::remove_dir_all(&root).ok();

        assert_eq!(
            seen.lock().expect("lock").as_deref(),
            Some(INTEGRATION_PROXY_USER_AGENT)
        );
    }
}
