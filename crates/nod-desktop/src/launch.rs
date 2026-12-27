//! Local-mode server process lifecycle (GPUI slice 2, Part A).
//!
//! This module owns everything needed to start the bundled
//! `nod-server` binary exactly the way the upstream Electron shell
//! forks its engine (see `docs/desktop-decision.md` and the slice-2
//! research notes): pick a free loopback port, generate a fresh
//! per-launch desktop token, load-or-create the persisted owner
//! identity, assemble the desktop-mode environment, spawn the
//! binary with piped output, poll `/api/health` until the server
//! answers `ok: true`, and guarantee the child is terminated when
//! the guard is dropped or explicitly shut down.
//!
//! Deliberately no new dependencies: the token bytes come from
//! OS-random-backed UUIDv4 values (the `uuid` crate is already a
//! dependency), the child is a `std::process::Child` (no tokio
//! `process` feature needed), and readiness reuses the existing
//! `client::NodClient::fetch_health` probe — so `client.rs` needs
//! no changes for this slice.
//!
//! Embedded Postgres (desktop D3a, this module's PG section
//! below): when `DATABASE_URL` is not set in the desktop
//! environment, local mode provisions a loopback Postgres from
//! binaries located at runtime — the [`PG_BIN_ENV`] override or
//! `{exe_dir}/postgres/bin` (the staging layout packaging, D9,
//! will produce; this code never bundles binaries into the repo).
//! The `initdb`/`postgres`/`psql` lifecycle mirrors upstream
//! `desktop/runtime/database.mjs` `openDatabase` (same state
//! file, same initdb flags, same URL shape), with two differences.
//! Existing data without PG_VERSION is preserved for recovery.
//! The `postgres` server runs as a direct child
//! owned by the [`PgProcess`] guard (terminated on
//! shutdown/drop, like [`ServerProcess`]) instead of daemonised
//! via `pg_ctl`, so the app lifetime owns it exactly.
//!
//! Integration (Part B, owned by the sibling wiring `main.rs` /
//! `ui.rs`): declare `#[allow(dead_code)] mod launch;` in
//! `main.rs` and drive local mode through [`launch_local`],
//! which returns the [`ServerProcess`] guard plus its
//! authenticated client. Hold the guard in the top-level run
//! frame for the whole app lifetime and call
//! [`ServerProcess::shutdown`] after the GPUI run loop returns
//! (its `Drop` is the panic-path backstop). Never call
//! `std::process::exit` while a guard is alive without shutting
//! it down first: `exit` bypasses `Drop` and would orphan the
//! server.

use std::collections::{BTreeMap, VecDeque};
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use uuid::Uuid;

use crate::client::{Auth, ClientError, NodClient};

/// Environment variable that overrides the server binary location.
pub const SERVER_BIN_ENV: &str = "NOD_SERVER_BIN";

/// Environment variable that overrides the profile directory
/// (`{profile_root}/profiles/local` by default; see
/// [`resolve_profile_root`]). Must be an absolute path.
pub const PROFILE_ROOT_ENV: &str = "NOD_DESKTOP_PROFILE_ROOT";

/// Environment variable that overrides the embedded Postgres
/// binary directory (desktop D3a). Must name the directory
/// containing `initdb`, `postgres`, and `psql`. When unset, the
/// sibling layout `{exe_dir}/postgres/bin` is used — the same
/// place packaging (D9) stages the binaries beside `nod-server`.
pub const PG_BIN_ENV: &str = "NOD_POSTGRES_BIN";

/// How long [`PgProcess`] waits for the `postgres` child to
/// accept loopback connections after spawn.
const PG_READY_TIMEOUT: Duration = Duration::from_secs(30);

/// How long the `CREATE DATABASE` step retries while a freshly
/// started server finishes accepting connections.
const PG_CREATE_DB_TIMEOUT: Duration = Duration::from_secs(15);

/// Default readiness deadline for [`ServerProcess::wait_ready`].
/// Upstream allows up to 600 s for a cold engine load; a native
/// binary that has not answered health within this window is
/// wedged, not slow.
pub const DEFAULT_READY_TIMEOUT: Duration = Duration::from_secs(30);

/// Interval between `/api/health` polls while the server boots
/// (upstream polls every 300 ms).
const READY_POLL_INTERVAL: Duration = Duration::from_millis(300);

/// Grace period between SIGTERM and SIGKILL on explicit shutdown.
const SHUTDOWN_GRACE: Duration = Duration::from_secs(5);

/// Grace period on the drop path. Shorter than the explicit
/// shutdown grace because `Drop` also runs on panic unwinding.
const DROP_GRACE: Duration = Duration::from_secs(2);

/// Bounded output retained for error reporting: the most recent
/// lines of the child's stdout/stderr, each truncated.
const TAIL_MAX_LINES: usize = 64;
const TAIL_LINE_MAX_CHARS: usize = 200;

/// The exact environment keys that make up the desktop launch
/// contract. Keys in this list that are absent from the assembled
/// environment are explicitly removed from the child environment
/// so a stray parent value (notably a developer's `DATABASE_URL`
/// or `.env`-style override) cannot leak into the child.
const CONTRACT_KEYS: [&str; 10] = [
    "DATABASE_URL",
    "PORT",
    "NOD_HOST",
    "NOD_DESKTOP",
    "NOD_DESKTOP_OWNER_ID",
    "NOD_DESKTOP_AUTH_TOKEN",
    "NOD_PUBLIC_URL",
    "NOD_DATA_ROOT",
    "NOD_WEB_ROOT",
    "NODE_ENV",
];

/// Failures from local-mode server launch and lifecycle.
#[derive(Debug, thiserror::Error)]
pub enum LaunchError {
    /// Neither the `NOD_SERVER_BIN` override nor the exe-sibling
    /// default named an existing file.
    #[error(
        "Nod server binary not found at {tried}; set {SERVER_BIN_ENV} to the nod-server \
         binary path or place nod-server beside nod-desktop"
    )]
    BinaryNotFound { tried: PathBuf },
    /// The resolved binary exists but is not executable (Unix).
    #[error("Nod server binary at {path} is not executable")]
    BinaryNotExecutable { path: PathBuf },
    /// Inspecting the resolved binary path failed for a reason
    /// other than "not found".
    #[error("could not inspect Nod server binary at {path}: {source}")]
    BinaryIo {
        path: PathBuf,
        #[source]
        source: io::Error,
    },
    /// `NOD_WEB_ROOT/index.html` is missing. The server refuses
    /// to start in desktop mode without its web shell, so the
    /// launcher fails first with a precise path.
    #[error(
        "Nod server web root is missing {path}; stage dist/web beside the server \
         binary or fix the web root"
    )]
    WebRootMissing { path: PathBuf },
    /// A root that the desktop contract requires to be absolute
    /// (`NOD_DATA_ROOT` / `NOD_WEB_ROOT`) was relative.
    #[error("{key} must be an absolute path in local desktop mode, got {path}")]
    RelativeRootPath { key: &'static str, path: PathBuf },
    /// Binding `127.0.0.1:0` failed, so no free port could be picked.
    #[error("could not pick a free loopback port: {source}")]
    PortUnavailable {
        #[source]
        source: io::Error,
    },
    /// Spawning the server binary failed (missing interpreter,
    /// permission denied, ...).
    #[error("failed to start Nod server binary {binary}: {source}")]
    SpawnFailed {
        binary: PathBuf,
        #[source]
        source: io::Error,
    },
    /// Reading or atomically creating the persisted credential
    /// vault key (`{profile_root}/vault-key`) failed.
    #[error("could not read or create the credential vault key at {path}: {source}")]
    VaultKeyIo {
        path: PathBuf,
        #[source]
        source: io::Error,
    },
    /// The persisted vault key exists but is not a valid key. It is
    /// never replaced automatically: credentials sealed under it
    /// would become unreadable.
    #[error(
        "the credential vault key at {path} is invalid ({reason}); restore it from a backup. \
         Replacing it makes every saved credential unreadable"
    )]
    VaultKeyInvalid { path: PathBuf, reason: String },
    /// Reading or atomically creating the persisted owner
    /// identity (`{profile_root}/profile.json`) failed.
    #[error("could not read or create the desktop owner identity at {path}: {source}")]
    ProfileIo {
        path: PathBuf,
        #[source]
        source: io::Error,
    },
    /// The child exited before `/api/health` answered `ok: true`.
    #[error(
        "Nod server exited before becoming ready (status: {status}); \
         last server output:\n{stderr_tail}"
    )]
    EarlyExit {
        status: ExitStatus,
        stderr_tail: String,
    },
    /// The readiness deadline elapsed. The child has been
    /// terminated before this error is returned.
    #[error(
        "Nod server did not become ready within {timeout:?} (last probe: {last_probe}); \
         last server output:\n{stderr_tail}"
    )]
    ReadyTimeout {
        timeout: Duration,
        last_probe: String,
        stderr_tail: String,
    },
    /// A process operation after spawn (termination/shutdown)
    /// failed at the OS level.
    #[error("Nod server process operation failed for {binary}: {source}")]
    ProcessIo {
        binary: PathBuf,
        #[source]
        source: io::Error,
    },
    /// Building a [`NodClient`] from the launch parameters failed.
    #[error(transparent)]
    Client(#[from] ClientError),
    /// The embedded Postgres binary directory (override or
    /// exe-sibling `postgres/bin`) did not contain every required
    /// tool. Names the directory tried, never any secret.
    #[error(
        "embedded Postgres binaries not found at {tried} (need initdb, postgres, and psql there); \
         set {PG_BIN_ENV} to the Postgres bin directory, stage postgres/bin beside \
         nod-desktop, or set DATABASE_URL to use an external database"
    )]
    PgBinNotFound { tried: PathBuf },
    /// An embedded Postgres setup step failed (`initdb`, start,
    /// `CREATE DATABASE`, state I/O). `message` is a bounded tail
    /// of the tool's own output; it never contains the database
    /// password.
    #[error("embedded Postgres setup failed during {step}: {message}")]
    PgSetup { step: &'static str, message: String },
    /// No platform data directory or `HOME` was available to
    /// derive the default profile root from.
    #[error(
        "could not resolve the desktop profile directory; set {PROFILE_ROOT_ENV} \
         to an absolute path"
    )]
    NoProfileRoot,
}

/// Picks a currently-free loopback TCP port by binding
/// `127.0.0.1:0`, reading the assigned port, and closing the
/// listener (the same probe-then-close approach upstream uses).
/// The port is never `0`: a server told `PORT=0` binds an
/// OS-chosen port that the printed ready line does not reveal,
/// so callers must always pass a concrete probed port.
pub fn pick_free_port() -> Result<u16, LaunchError> {
    pick_free_port_with_preferred(0)
}

/// Like [`pick_free_port`], but first tries to reuse `preferred`
/// (upstream reuses the pre-update port when possible). Falls
/// back to an OS-assigned free port when `preferred` is `0` or
/// already taken. The probe-then-close race is inherent: another
/// process can claim the port before the server binds it, which
/// surfaces as [`LaunchError::EarlyExit`] and can be retried by
/// the caller with a fresh spec.
pub fn pick_free_port_with_preferred(preferred: u16) -> Result<u16, LaunchError> {
    choose_free_port(preferred, |port| {
        TcpListener::bind(("127.0.0.1", port))?
            .local_addr()
            .map(|addr| addr.port())
    })
}

fn choose_free_port(
    preferred: u16,
    bind: impl Fn(u16) -> io::Result<u16>,
) -> Result<u16, LaunchError> {
    if preferred != 0
        && let Ok(port) = bind(preferred)
    {
        return Ok(port);
    }
    bind(0).map_err(|source| LaunchError::PortUnavailable { source })
}

/// Generates a per-launch desktop auth token: 32 bytes of entropy
/// encoded as unpadded base64url, exactly 43 characters from
/// `[A-Za-z0-9_-]` — the shape the server requires for
/// `NOD_DESKTOP_AUTH_TOKEN` in desktop mode. The token is
/// per-launch and memory-only: never persisted and never logged
/// (see the redacting `Debug` impls in this module).
///
/// The entropy source is two OS-random-backed UUIDv4 values (the
/// crate's existing `uuid` dependency), avoiding a new RNG
/// dependency for this slice.
pub fn generate_desktop_token() -> String {
    let mut bytes = [0u8; 32];
    bytes[..16].copy_from_slice(Uuid::new_v4().as_bytes());
    bytes[16..].copy_from_slice(Uuid::new_v4().as_bytes());
    base64url_encode(&bytes)
}

/// Unpadded base64url encoding (RFC 4648 §5). Kept local so the
/// launch path needs no `base64` dependency; correctness is
/// pinned by known-vector unit tests.
fn base64url_encode(data: &[u8]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut out = String::with_capacity(data.len().div_ceil(3) * 4);
    for chunk in data.chunks(3) {
        let padded = [
            chunk[0],
            *chunk.get(1).unwrap_or(&0),
            *chunk.get(2).unwrap_or(&0),
        ];
        let n = u32::from_be_bytes([0, padded[0], padded[1], padded[2]]);
        out.push(ALPHABET[(n >> 18) as usize & 63] as char);
        out.push(ALPHABET[(n >> 12) as usize & 63] as char);
        if chunk.len() > 1 {
            out.push(ALPHABET[(n >> 6) as usize & 63] as char);
        }
        if chunk.len() > 2 {
            out.push(ALPHABET[n as usize & 63] as char);
        }
    }
    out
}

/// Creates `profile_root` (mode `0700` on Unix) when missing.
/// An existing directory is left untouched, permissions included.
fn ensure_profile_root(profile_root: &Path) -> Result<(), LaunchError> {
    if profile_root.exists() {
        return Ok(());
    }
    fs::create_dir_all(profile_root).map_err(|source| LaunchError::ProfileIo {
        path: profile_root.to_path_buf(),
        source,
    })?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = fs::set_permissions(profile_root, fs::Permissions::from_mode(0o700));
    }
    Ok(())
}

fn parse_owner_id(raw: &str) -> Option<Uuid> {
    let value: serde_json::Value = serde_json::from_str(raw).ok()?;
    let owner = value.get("ownerId")?.as_str()?;
    Uuid::parse_str(owner).ok()
}

#[derive(Clone, Copy)]
enum StateFileWrite {
    Create,
    Replace,
}

const ATOMIC_WRITE_TEMP_PREFIX: &str = ".write-";

/// Replaces the file with complete, synced bytes in both Unix and Windows.
pub(crate) fn replace_bytes_atomic_0600(path: &Path, body: &[u8]) -> io::Result<()> {
    publish_bytes_atomic_0600(path, body, StateFileWrite::Replace)
}

/// Atomically writes `body` to `path`: temp file in the same
/// directory (mode `0600` on Unix), `sync_all`, publish, then
/// directory sync. Shared by the owner identity and the embedded
/// Postgres state (both hold secrets in dedicated profile dirs).
fn write_bytes_atomic_0600(path: &Path, body: &[u8], mode: StateFileWrite) -> io::Result<()> {
    publish_bytes_atomic_0600(path, body, mode)?;
    #[cfg(unix)]
    {
        let dir = path.parent().unwrap_or_else(|| Path::new("."));
        if matches!(mode, StateFileWrite::Create) {
            File::open(dir)?.sync_all()?;
        } else if let Ok(dir_file) = File::open(dir) {
            let _ = dir_file.sync_all();
        }
    }
    Ok(())
}

fn publish_bytes_atomic_0600(path: &Path, body: &[u8], mode: StateFileWrite) -> io::Result<()> {
    let dir = path.parent().unwrap_or_else(|| Path::new("."));
    let tmp = dir.join(format!("{ATOMIC_WRITE_TEMP_PREFIX}{}", Uuid::new_v4()));
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(&tmp)?;
    let write_result = (|| {
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            file.set_permissions(fs::Permissions::from_mode(0o600))?;
        }
        file.write_all(body)?;
        file.flush()?;
        file.sync_all()
    })();
    drop(file);

    let result = write_result.and_then(|()| match mode {
        StateFileWrite::Create => {
            // Publish complete bytes without replacing a concurrent creator's state.
            fs::hard_link(&tmp, path)?;
            fs::remove_file(&tmp)
        }
        // This replaces an existing file on Windows as well as Unix.
        StateFileWrite::Replace => fs::rename(&tmp, path),
    });
    if let Err(error) = &result
        && let Err(cleanup) = fs::remove_file(&tmp)
        && cleanup.kind() != io::ErrorKind::NotFound
    {
        return Err(io::Error::new(
            error.kind(),
            format!(
                "{error}. Failed to remove temporary file {}: {cleanup}",
                tmp.display()
            ),
        ));
    }
    result
}

/// Atomically writes `{"ownerId": ...}` to `profile.json` —
/// the upstream `profileOwner` write protocol.
fn write_owner_atomic(profile_root: &Path, owner: Uuid) -> Result<(), LaunchError> {
    let path = profile_root.join("profile.json");
    let body = serde_json::json!({ "ownerId": owner }).to_string();
    write_bytes_atomic_0600(&path, body.as_bytes(), StateFileWrite::Replace).map_err(|source| {
        LaunchError::ProfileIo {
            path: path.clone(),
            source,
        }
    })
}

/// Returns the persisted owner identity for `profile_root`,
/// creating `{profile_root}/profile.json` (`{"ownerId": "<uuid>"}`,
/// mode `0600`, atomic rename) on first use. The owner scopes
/// every server-side row, so it must be stable across launches:
/// a present, parseable UUID is always reused. A missing **or
/// corrupt** file is (re)created with a fresh UUID — callers
/// must therefore keep `profile_root` dedicated to this install
/// and backed up like any other profile data.
pub fn load_or_create_owner_id(profile_root: &Path) -> Result<Uuid, LaunchError> {
    ensure_profile_root(profile_root)?;
    let path = profile_root.join("profile.json");
    if let Ok(raw) = fs::read_to_string(&path)
        && let Some(owner) = parse_owner_id(&raw)
    {
        return Ok(owner);
    }
    let owner = Uuid::new_v4();
    write_owner_atomic(profile_root, owner)?;
    Ok(owner)
}

/// File (inside the profile root) holding the local server's
/// credential-vault master key.
pub const VAULT_KEY_FILE: &str = "vault-key";

/// Returns the persisted credential-vault key for the local
/// server, creating `{profile_root}/vault-key` (standard base64 of
/// 32 OS-random bytes, mode `0600`, atomic create) on first use.
///
/// The desktop server runs with the environment key store, so the
/// shell must inject `NOD_VAULT_KEY` (upstream
/// `settings.mjs environment()`); without it the server refuses to
/// boot ("Unlock or configure Nod's key store"). Upstream seals
/// the key with Electron `safeStorage`; here it is an owner-only
/// file in the owner-only profile directory, the same protection
/// the server's own Linux `filesystem` key store gives. OS keychain
/// sealing is a recorded follow-up.
///
/// Unlike the owner id, a present but **invalid** key is an error,
/// never silently replaced: every credential sealed under the old
/// key would become unreadable.
pub fn load_or_create_vault_key(profile_root: &Path) -> Result<String, LaunchError> {
    ensure_profile_root(profile_root)?;
    let path = profile_root.join(VAULT_KEY_FILE);
    match fs::read_to_string(&path) {
        Ok(raw) => {
            let key = raw.trim().to_string();
            nod_ports::parse_credential_key(&key)
                .map_err(|reason| LaunchError::VaultKeyInvalid { path, reason })?;
            return Ok(key);
        }
        Err(source) if source.kind() == io::ErrorKind::NotFound => {}
        Err(source) => return Err(LaunchError::VaultKeyIo { path, source }),
    }
    let mut bytes = [0u8; 32];
    getrandom::fill(&mut bytes).map_err(|error| LaunchError::VaultKeyIo {
        path: path.clone(),
        source: io::Error::other(format!("no OS randomness for the vault key: {error}")),
    })?;
    let key = {
        use base64::Engine as _;
        base64::engine::general_purpose::STANDARD.encode(bytes)
    };
    match write_bytes_atomic_0600(&path, key.as_bytes(), StateFileWrite::Create) {
        Ok(()) => Ok(key),
        // Lost a creation race with another launcher: use theirs.
        Err(source) if source.kind() == io::ErrorKind::AlreadyExists => {
            load_or_create_vault_key(profile_root)
        }
        Err(source) => Err(LaunchError::VaultKeyIo { path, source }),
    }
}

fn check_server_binary(path: PathBuf) -> Result<PathBuf, LaunchError> {
    match fs::metadata(&path) {
        Ok(metadata) => {
            if !metadata.is_file() {
                return Err(LaunchError::BinaryNotFound { tried: path });
            }
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                if metadata.permissions().mode() & 0o111 == 0 {
                    return Err(LaunchError::BinaryNotExecutable { path });
                }
            }
            Ok(path)
        }
        Err(source) if source.kind() == io::ErrorKind::NotFound => {
            Err(LaunchError::BinaryNotFound { tried: path })
        }
        Err(source) => Err(LaunchError::BinaryIo { path, source }),
    }
}

/// Resolves the `nod-server` binary path. A non-empty
/// `override_env` (the `NOD_SERVER_BIN` value) wins; otherwise
/// the binary is expected beside the desktop executable as
/// `{exe_dir}/nod-server` (`nod-server.exe` on Windows). The
/// result must exist and be a regular file (executable on Unix),
/// otherwise a typed error names the path tried. Parameters are
/// injected so tests never mutate process environment.
pub fn resolve_server_binary(
    exe_dir: &Path,
    override_env: Option<&str>,
) -> Result<PathBuf, LaunchError> {
    if let Some(raw) = override_env {
        let trimmed = raw.trim();
        if !trimmed.is_empty() {
            return check_server_binary(PathBuf::from(trimmed));
        }
    }
    check_server_binary(exe_dir.join(format!("nod-server{}", std::env::consts::EXE_SUFFIX)))
}

/// [`resolve_server_binary`] against the real process
/// environment: `NOD_SERVER_BIN` override, else the directory
/// containing the running `nod-desktop` executable. Under
/// `cargo run` both binaries land in the same target directory,
/// so the sibling rule works unmodified in development.
pub fn resolve_server_binary_from_env() -> Result<PathBuf, LaunchError> {
    let exe_dir = std::env::current_exe()
        .ok()
        .and_then(|exe| exe.parent().map(Path::to_path_buf));
    let Some(exe_dir) = exe_dir else {
        return Err(LaunchError::BinaryNotFound {
            tried: PathBuf::from(format!("nod-server{}", std::env::consts::EXE_SUFFIX)),
        });
    };
    let override_env = std::env::var(SERVER_BIN_ENV).ok();
    resolve_server_binary(&exe_dir, override_env.as_deref())
}

/// Everything needed to spawn one local `nod-server` process.
///
/// `profile_root` becomes `NOD_DATA_ROOT` and `web_root` becomes
/// `NOD_WEB_ROOT`; both must be absolute (validated at spawn).
/// `database_url` is supplied by whoever provisions the
/// database for this slice: when `None` the key is omitted and
/// the server's `/api/health` will answer `ok: false` forever,
/// so local mode without a database cannot become ready.
#[derive(Clone)]
pub struct LaunchSpec {
    /// Path to the `nod-server` binary.
    pub binary: PathBuf,
    /// Concrete loopback port picked before spawn (never `0`).
    pub port: u16,
    /// Per-launch desktop token (secret; see the redacting
    /// `Debug` impl — never log this value).
    pub token: String,
    /// Persisted owner UUID scoping all server-side rows.
    pub owner_id: Uuid,
    /// Absolute profile directory (`NOD_DATA_ROOT`).
    pub profile_root: PathBuf,
    /// Absolute web-shell directory containing `index.html`.
    pub web_root: PathBuf,
    /// Database connection URL, when provisioned.
    pub database_url: Option<String>,
    /// Extra environment for the child (provider/vault keys,
    /// test switches). Contract keys assembled by
    /// [`LaunchSpec::build_env`] always win over entries here.
    pub extra_env: BTreeMap<String, String>,
}

impl std::fmt::Debug for LaunchSpec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LaunchSpec")
            .field("binary", &self.binary)
            .field("port", &self.port)
            .field("token", &"<redacted>")
            .field("owner_id", &self.owner_id)
            .field("profile_root", &self.profile_root)
            .field("web_root", &self.web_root)
            .field(
                "database_url",
                &self.database_url.as_ref().map(|_| "<redacted>"),
            )
            .field("extra_env_keys", &self.extra_env.keys().collect::<Vec<_>>())
            .finish()
    }
}

impl LaunchSpec {
    /// Builds a spec with a freshly probed free port and a
    /// freshly generated per-launch token.
    pub fn new(
        binary: PathBuf,
        profile_root: PathBuf,
        web_root: PathBuf,
        owner_id: Uuid,
    ) -> Result<Self, LaunchError> {
        Ok(Self {
            binary,
            port: pick_free_port()?,
            token: generate_desktop_token(),
            owner_id,
            profile_root,
            web_root,
            database_url: None,
            extra_env: BTreeMap::new(),
        })
    }

    /// Re-picks the port, preferring `preferred` (upstream
    /// resume-port behaviour) and falling back to a free port.
    pub fn with_resume_port(mut self, preferred: u16) -> Result<Self, LaunchError> {
        self.port = pick_free_port_with_preferred(preferred)?;
        Ok(self)
    }

    /// Sets the database URL the child will use.
    pub fn with_database_url(mut self, url: impl Into<String>) -> Self {
        self.database_url = Some(url.into());
        self
    }

    /// Adds one passthrough environment entry for the child.
    /// Contract keys override this value when they collide.
    pub fn with_extra_env(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.extra_env.insert(key.into(), value.into());
        self
    }

    /// Loopback origin of the server once spawned.
    pub fn base_url(&self) -> String {
        format!("http://127.0.0.1:{}", self.port)
    }

    /// Assembles the exact child environment (pure): caller
    /// extras first, then every desktop-contract key. When
    /// `database_url` is `None`, `DATABASE_URL` is removed even
    /// from extras so the contract surface stays exact.
    pub fn build_env(&self) -> BTreeMap<String, String> {
        let mut env = self.extra_env.clone();
        match &self.database_url {
            Some(url) => {
                env.insert("DATABASE_URL".to_string(), url.clone());
            }
            None => {
                env.remove("DATABASE_URL");
            }
        }
        env.insert("PORT".to_string(), self.port.to_string());
        env.insert("NOD_HOST".to_string(), "127.0.0.1".to_string());
        env.insert("NOD_DESKTOP".to_string(), "true".to_string());
        env.insert(
            "NOD_DESKTOP_OWNER_ID".to_string(),
            self.owner_id.to_string(),
        );
        env.insert("NOD_DESKTOP_AUTH_TOKEN".to_string(), self.token.clone());
        env.insert("NOD_PUBLIC_URL".to_string(), self.base_url());
        env.insert(
            "NOD_DATA_ROOT".to_string(),
            self.profile_root.display().to_string(),
        );
        env.insert(
            "NOD_WEB_ROOT".to_string(),
            self.web_root.display().to_string(),
        );
        env.insert("NODE_ENV".to_string(), "production".to_string());
        env
    }
}

/// Bounded tail of the child's stdout/stderr, retained so a
/// failed launch can surface the server's own last words (the
/// real server reports startup failures on stderr and exits 1).
#[derive(Default)]
struct OutputTail {
    lines: VecDeque<String>,
}

impl OutputTail {
    fn push(&mut self, line: &str) {
        let truncated: String = line.chars().take(TAIL_LINE_MAX_CHARS).collect();
        self.lines.push_back(truncated);
        while self.lines.len() > TAIL_MAX_LINES {
            self.lines.pop_front();
        }
    }

    fn render(&self) -> String {
        if self.lines.is_empty() {
            "(no server output captured)".to_string()
        } else {
            self.lines.iter().cloned().collect::<Vec<_>>().join("\n")
        }
    }
}

/// Drains one piped child stream into the shared tail on a
/// detached thread. The thread ends at EOF (child exit closes
/// its end). Handles are intentionally not joined: a grandchild
/// inheriting the pipe could otherwise block shutdown forever.
/// The tail is therefore a best-effort snapshot, which is all
/// error reporting needs.
fn spawn_drain<R>(reader: R, tail: Arc<Mutex<OutputTail>>)
where
    R: Read + Send + 'static,
{
    std::thread::spawn(move || {
        let mut buffered = BufReader::new(reader);
        let mut line = String::new();
        loop {
            line.clear();
            match buffered.read_line(&mut line) {
                Ok(0) | Err(_) => break,
                Ok(_) => {
                    if let Ok(mut guard) = tail.lock() {
                        guard.push(line.trim_end_matches(['\n', '\r']));
                    }
                }
            }
        }
    });
}

/// Owner of one spawned local `nod-server` child process.
///
/// Dropping the guard terminates the child (SIGTERM with a
/// bounded grace on Unix, then SIGKILL) and reaps it, including
/// on panic unwinding. Explicit [`ServerProcess::shutdown`] on
/// the normal quit path is preferred: it waits deterministically
/// and is idempotent. The guard is `Send`-friendly by
/// construction (`std::process::Child` is `Send`) so the sibling
/// wiring can hold it across GPUI's run loop.
///
/// The per-launch token lives here in memory only. `Debug`
/// redacts it; error messages from this module never include it.
pub struct ServerProcess {
    child: Option<Child>,
    exit_status: Option<ExitStatus>,
    binary: PathBuf,
    port: u16,
    base_url: String,
    token: String,
    output_tail: Arc<Mutex<OutputTail>>,
}

impl std::fmt::Debug for ServerProcess {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ServerProcess")
            .field("binary", &self.binary)
            .field("port", &self.port)
            .field("base_url", &self.base_url)
            .field("token", &"<redacted>")
            .field("running", &self.child.is_some())
            .finish()
    }
}

impl ServerProcess {
    /// Validates the spec, spawns the binary with the contract
    /// environment, and starts capturing its output.
    ///
    /// Validation, in order: both roots absolute, web root
    /// contains `index.html` (the server hard-fails desktop
    /// startup without it), profile root creatable. The child
    /// runs with `cwd = profile_root` deliberately: the server
    /// loads a `.env` file from its working directory, and the
    /// dedicated profile directory keeps a stray developer
    /// `.env` out of the launch. Contract keys absent from the
    /// environment are removed from the inherited environment,
    /// and a stray parent `NOD_AUTH_TOKEN` is always removed so
    /// remote-mode credentials cannot leak into local mode.
    pub fn spawn(spec: LaunchSpec) -> Result<Self, LaunchError> {
        if !spec.profile_root.is_absolute() {
            return Err(LaunchError::RelativeRootPath {
                key: "NOD_DATA_ROOT",
                path: spec.profile_root.clone(),
            });
        }
        if !spec.web_root.is_absolute() {
            return Err(LaunchError::RelativeRootPath {
                key: "NOD_WEB_ROOT",
                path: spec.web_root.clone(),
            });
        }
        let index_html = spec.web_root.join("index.html");
        if !index_html.is_file() {
            return Err(LaunchError::WebRootMissing { path: index_html });
        }
        fs::create_dir_all(&spec.profile_root).map_err(|source| LaunchError::ProfileIo {
            path: spec.profile_root.clone(),
            source,
        })?;

        let env = spec.build_env();
        let mut command = Command::new(&spec.binary);
        command
            .current_dir(&spec.profile_root)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        for key in CONTRACT_KEYS {
            if !env.contains_key(key) {
                command.env_remove(key);
            }
        }
        command.env_remove("NOD_AUTH_TOKEN");
        for (key, value) in &env {
            command.env(key, value);
        }
        let mut child = command.spawn().map_err(|source| LaunchError::SpawnFailed {
            binary: spec.binary.clone(),
            source,
        })?;

        let output_tail = Arc::new(Mutex::new(OutputTail::default()));
        if let Some(stdout) = child.stdout.take() {
            spawn_drain(stdout, Arc::clone(&output_tail));
        }
        if let Some(stderr) = child.stderr.take() {
            spawn_drain(stderr, Arc::clone(&output_tail));
        }

        let base_url = spec.base_url();
        Ok(Self {
            child: Some(child),
            exit_status: None,
            binary: spec.binary,
            port: spec.port,
            base_url,
            token: spec.token,
            output_tail,
        })
    }

    /// Loopback base URL of the spawned server.
    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    /// Concrete port the server was told to bind.
    pub fn port(&self) -> u16 {
        self.port
    }

    /// The per-launch desktop token (secret). Prefer
    /// [`ServerProcess::client`]; this accessor exists for
    /// callers that construct their own client. Never log it,
    /// never put it in a URL or persistent storage.
    pub fn auth_token(&self) -> &str {
        &self.token
    }

    /// Builds the authenticated client for this server:
    /// `Auth::DesktopToken`, so every request carries
    /// `x-nod-desktop-token` and no `Origin` header.
    pub fn client(&self) -> Result<NodClient, LaunchError> {
        Ok(NodClient::new(
            &self.base_url,
            Auth::DesktopToken(self.token.clone()),
        )?)
    }

    /// Snapshot of the child's captured output tail.
    pub fn stderr_tail(&self) -> String {
        match self.output_tail.lock() {
            Ok(guard) => guard.render(),
            Err(_) => "(server output unavailable)".to_string(),
        }
    }

    /// Non-blocking exit check. Once the child has exited, the
    /// status is cached and the child handle dropped (already
    /// reaped by `try_wait`).
    pub fn poll_exit(&mut self) -> Option<ExitStatus> {
        if let Some(status) = self.exit_status {
            return Some(status);
        }
        let exited = match self.child.as_mut() {
            Some(child) => child.try_wait().ok().flatten(),
            None => None,
        };
        if let Some(status) = exited {
            self.exit_status = Some(status);
            self.child = None;
        }
        self.exit_status
    }

    /// True while the child is believed to be running.
    pub fn is_running(&mut self) -> bool {
        self.child.is_some() && self.poll_exit().is_none()
    }

    /// Polls `GET /api/health` until the server answers
    /// `ok: true`, the child exits, or `timeout` elapses.
    ///
    /// `ok: true` is the readiness bar: the server only answers
    /// it once its database pool answers `SELECT 1`, so a
    /// listening-but-broken server (or one launched without
    /// `DATABASE_URL`) keeps this waiting until the deadline,
    /// exactly like the upstream health poll. A transport error
    /// (not listening yet) and `ok: false` are both ordinary
    /// not-ready states. Child exit aborts the poll immediately
    /// with the captured output tail. On timeout the child is
    /// shut down before the error is returned, so a failed
    /// launch never orphans a server.
    pub async fn wait_ready(&mut self, timeout: Duration) -> Result<(), LaunchError> {
        let probe = self.client()?;
        let deadline = tokio::time::Instant::now() + timeout;
        let mut last_probe: String;
        loop {
            if let Some(status) = self.poll_exit() {
                return Err(LaunchError::EarlyExit {
                    status,
                    stderr_tail: self.stderr_tail(),
                });
            }
            match probe.fetch_health().await {
                Ok(health) if health.ok => return Ok(()),
                Ok(health) => {
                    last_probe = match health.error {
                        Some(error) => format!("health ok=false: {error}"),
                        None => "health ok=false".to_string(),
                    };
                }
                Err(error) => {
                    last_probe = error.to_string();
                }
            }
            if let Some(status) = self.poll_exit() {
                return Err(LaunchError::EarlyExit {
                    status,
                    stderr_tail: self.stderr_tail(),
                });
            }
            let now = tokio::time::Instant::now();
            if now >= deadline {
                let _ = self.shutdown();
                return Err(LaunchError::ReadyTimeout {
                    timeout,
                    last_probe,
                    stderr_tail: self.stderr_tail(),
                });
            }
            let remaining = deadline - now;
            tokio::time::sleep(READY_POLL_INTERVAL.min(remaining)).await;
        }
    }

    /// Terminates the child and waits for it: SIGTERM with
    /// [`SHUTDOWN_GRACE`] on Unix, then SIGKILL. Idempotent —
    /// repeat calls return the cached exit status. Synchronous
    /// by design so the quit path can call it after the GPUI
    /// run loop returns, without a runtime.
    pub fn shutdown(&mut self) -> Result<Option<ExitStatus>, LaunchError> {
        if let Some(status) = self.exit_status {
            return Ok(Some(status));
        }
        let Some(mut child) = self.child.take() else {
            return Ok(None);
        };
        let status = terminate_with_grace(&mut child, SHUTDOWN_GRACE).map_err(|source| {
            LaunchError::ProcessIo {
                binary: self.binary.clone(),
                source,
            }
        })?;
        self.exit_status = Some(status);
        Ok(Some(status))
    }
}

impl Drop for ServerProcess {
    /// Last-resort cleanup (panic unwinding, forgotten guard):
    /// best-effort SIGTERM with [`DROP_GRACE`], then SIGKILL,
    /// then reap. Bounded so dropping never hangs the process.
    /// Errors are unobservable here by definition; the explicit
    /// [`ServerProcess::shutdown`] path reports them instead.
    fn drop(&mut self) {
        if self.exit_status.is_none()
            && let Some(mut child) = self.child.take()
        {
            let _ = terminate_with_grace(&mut child, DROP_GRACE);
        }
    }
}

/// Best-effort SIGTERM on Unix via the `kill` utility (the
/// standard library exposes no signal sending, and this slice
/// adds no signal dependency). Returns true only when the
/// signal was delivered successfully, so callers only spend
/// grace time when the child actually had a chance to exit
/// gracefully. Non-Unix platforms skip straight to SIGKILL
/// (`Child::kill`).
#[cfg(unix)]
fn signal_term(pid: u32) -> bool {
    Command::new("kill")
        .args(["-TERM", &pid.to_string()])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|status| status.success())
}

/// Terminates `child` with a bounded grace period, then kills
/// and reaps it. Always reaps before returning (unless the
/// child ignores SIGKILL, which processes cannot do).
fn terminate_with_grace(child: &mut Child, grace: Duration) -> io::Result<ExitStatus> {
    if let Some(status) = child.try_wait()? {
        return Ok(status);
    }
    #[cfg(unix)]
    let termed = signal_term(child.id());
    #[cfg(not(unix))]
    let termed = false;
    if termed {
        let deadline = Instant::now() + grace;
        loop {
            if let Some(status) = child.try_wait()? {
                return Ok(status);
            }
            if Instant::now() >= deadline {
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
    }
    // Already-exited races surface as an error here; the wait
    // below still reaps the child either way.
    let _ = child.kill();
    let kill_deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if let Some(status) = child.try_wait()? {
            return Ok(status);
        }
        if Instant::now() >= kill_deadline {
            return child.wait();
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn env_path(name: &str) -> Option<PathBuf> {
    std::env::var_os(name)
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
}

/// Default profile root under the platform data directory:
/// `$XDG_DATA_HOME` or `$HOME/.local/share` on Linux,
/// `$HOME/Library/Application Support` on macOS, `%LOCALAPPDATA%`
/// (falling back to `%APPDATA%`) on Windows — each joined with
/// `nod/profiles/local`, mirroring the upstream
/// `{userData}/profiles/local` layout.
fn default_profile_root() -> Result<PathBuf, LaunchError> {
    #[cfg(target_os = "windows")]
    {
        if let Some(base) = env_path("LOCALAPPDATA").or_else(|| env_path("APPDATA")) {
            return Ok(base.join("nod").join("profiles").join("local"));
        }
    }
    #[cfg(target_os = "macos")]
    {
        if let Some(home) = env_path("HOME") {
            return Ok(home
                .join("Library")
                .join("Application Support")
                .join("nod")
                .join("profiles")
                .join("local"));
        }
    }
    #[cfg(not(any(target_os = "windows", target_os = "macos")))]
    {
        if let Some(data) = env_path("XDG_DATA_HOME") {
            return Ok(data.join("nod").join("profiles").join("local"));
        }
        if let Some(home) = env_path("HOME") {
            return Ok(home
                .join(".local")
                .join("share")
                .join("nod")
                .join("profiles")
                .join("local"));
        }
    }
    Err(LaunchError::NoProfileRoot)
}

/// Parses the [`PROFILE_ROOT_ENV`] override. Unset, empty, and
/// whitespace-only values mean "no override"; a relative value
/// is an error rather than a silent cwd-relative path.
fn profile_root_from_override(override_env: Option<&str>) -> Result<Option<PathBuf>, LaunchError> {
    let Some(raw) = override_env else {
        return Ok(None);
    };
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    let path = PathBuf::from(trimmed);
    if !path.is_absolute() {
        return Err(LaunchError::RelativeRootPath {
            key: "NOD_DATA_ROOT",
            path,
        });
    }
    Ok(Some(path))
}

/// Explicit environment overrides take precedence over saved local setup.
fn selected_profile_root(
    environment: Option<&str>,
    saved: Option<PathBuf>,
) -> Result<PathBuf, LaunchError> {
    if let Some(root) = profile_root_from_override(environment)? {
        return Ok(root);
    }
    match saved {
        Some(path) if !path.is_absolute() => Err(LaunchError::RelativeRootPath {
            key: "computerDirectory",
            path,
        }),
        Some(path) => Ok(path),
        None => default_profile_root(),
    }
}

/// Web root staged beside the server binary:
/// `{binary_dir}/dist/web` (upstream stages `dist/web` in the
/// engine root next to the server entrypoint). Spawn validates
/// that `index.html` exists there.
pub fn web_root_for_binary(binary: &Path) -> PathBuf {
    match binary.parent() {
        Some(dir) => dir.join("dist").join("web"),
        None => PathBuf::from("dist").join("web"),
    }
}

// ---------------------------------------------------------------------
// Embedded Postgres (desktop D3a). Port of upstream
// `desktop/runtime/database.mjs` `openDatabase`, narrowed to the
// parent task's contract: locate binaries from env-configured or
// exe-sibling paths (never bundled in-repo), initdb once, spawn
// `postgres` as an owned child, ensure the `nod` database, hand
// the server a `postgresql://nod:<pw>@127.0.0.1:<port>/nod` URL.
// State lives at `{profile_root}/database/state.json`
// (`{version:1, password:<64 hex>, ready}`), written atomically
// 0600 like upstream. Upstream's 5s watchdog restart and
// `pg_ctl` daemon ownership are deliberately not ported: the
// direct-child guard below is stopped on app quit, and a server
// whose database dies fails its health poll visibly instead of
// being silently restarted around the app's lifetime.
// ---------------------------------------------------------------------

/// Required Postgres tools, in check order.
const PG_TOOLS: [&str; 3] = ["initdb", "postgres", "psql"];

fn pg_tool(bin_dir: &Path, name: &str) -> PathBuf {
    bin_dir.join(format!("{name}{}", std::env::consts::EXE_SUFFIX))
}

/// Validates one candidate Postgres bin directory: it must exist
/// and contain executable `initdb`, `postgres`, and `psql`.
fn check_pg_bin_dir(dir: PathBuf) -> Result<PathBuf, LaunchError> {
    for tool in PG_TOOLS {
        let path = pg_tool(&dir, tool);
        let ok = match fs::metadata(&path) {
            Ok(metadata) if metadata.is_file() => {
                #[cfg(unix)]
                {
                    use std::os::unix::fs::PermissionsExt;
                    metadata.permissions().mode() & 0o111 != 0
                }
                #[cfg(not(unix))]
                {
                    true
                }
            }
            _ => false,
        };
        if !ok {
            return Err(LaunchError::PgBinNotFound { tried: dir });
        }
    }
    Ok(dir)
}

/// Resolves the Postgres bin directory: a non-empty
/// [`PG_BIN_ENV`] override wins, otherwise
/// `{exe_dir}/postgres/bin`. Injected parameters keep tests free
/// of process-env mutation (mirrors [`resolve_server_binary`]).
pub fn resolve_postgres_bin(
    exe_dir: &Path,
    override_env: Option<&str>,
) -> Result<PathBuf, LaunchError> {
    if let Some(raw) = override_env {
        let trimmed = raw.trim();
        if !trimmed.is_empty() {
            return check_pg_bin_dir(PathBuf::from(trimmed));
        }
    }
    check_pg_bin_dir(exe_dir.join("postgres").join("bin"))
}

/// [`resolve_postgres_bin`] against the real environment.
pub fn resolve_postgres_bin_from_env() -> Result<PathBuf, LaunchError> {
    let exe_dir = std::env::current_exe()
        .ok()
        .and_then(|exe| exe.parent().map(Path::to_path_buf));
    let Some(exe_dir) = exe_dir else {
        return Err(LaunchError::PgBinNotFound {
            tried: PathBuf::from("postgres").join("bin"),
        });
    };
    let override_env = std::env::var(PG_BIN_ENV).ok();
    resolve_postgres_bin(&exe_dir, override_env.as_deref())
}

/// On-disk embedded-Postgres state (upstream `state.json` shape).
/// `password` is a secret: `Debug` redacts it and errors never
/// include it. `ready` flips true once the data directory exists.
#[derive(Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
struct PgState {
    version: u32,
    password: String,
    ready: bool,
}

impl std::fmt::Debug for PgState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PgState")
            .field("version", &self.version)
            .field("password", &"<redacted>")
            .field("ready", &self.ready)
            .finish()
    }
}

/// 64-hex-char database password from OS-random UUIDv4 bytes
/// (same no-new-dependency entropy source as the desktop token).
fn pg_password() -> String {
    let mut bytes = [0u8; 32];
    bytes[..16].copy_from_slice(Uuid::new_v4().as_bytes());
    bytes[16..].copy_from_slice(Uuid::new_v4().as_bytes());
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn parse_pg_state(raw: &str) -> Option<PgState> {
    let state: PgState = serde_json::from_str(raw).ok()?;
    let password_ok = state.version == 1
        && state.password.len() == 64
        && state.password.bytes().all(|b| b.is_ascii_hexdigit());
    password_ok.then_some(state)
}

fn write_pg_state(
    db_root: &Path,
    state: &PgState,
    mode: StateFileWrite,
) -> Result<(), LaunchError> {
    let path = db_root.join("state.json");
    let body = serde_json::to_string_pretty(state).map_err(|e| LaunchError::PgSetup {
        step: "database state",
        message: format!("could not encode {}: {e}", path.display()),
    })?;
    write_bytes_atomic_0600(&path, body.as_bytes(), mode).map_err(|source| LaunchError::PgSetup {
        step: "database state",
        message: format!("Could not save {}: {source}. Check the state file and its directory permissions before retrying.", path.display()),
    })
}

/// Creates credentials only for a fresh database directory. A leftover
/// atomic-write file can predate state publication and cluster initialization.
fn load_or_create_pg_state(db_root: &Path) -> Result<PgState, LaunchError> {
    let path = db_root.join("state.json");
    let inspect_error = |source: io::Error| LaunchError::PgSetup {
        step: "database state",
        message: format!(
            "Could not verify database state at {}: {source}. Restore the original state file or fix its permissions and the permissions on {} before retrying.",
            path.display(),
            db_root.display()
        ),
    };
    match fs::symlink_metadata(&path) {
        Ok(metadata) => {
            if !metadata.is_file() {
                return Err(LaunchError::PgSetup {
                    step: "database state",
                    message: format!(
                        "{} must be a regular file. Restore the original state file before retrying.",
                        path.display()
                    ),
                });
            }
            let raw = fs::read_to_string(&path).map_err(inspect_error)?;
            return parse_pg_state(&raw).ok_or_else(|| LaunchError::PgSetup {
                step: "database state",
                message: format!(
                    "Could not parse {}. Restore the original state file before retrying.",
                    path.display()
                ),
            });
        }
        Err(source) if source.kind() == io::ErrorKind::NotFound => {}
        Err(source) => return Err(inspect_error(source)),
    }

    for entry in fs::read_dir(db_root).map_err(inspect_error)? {
        let entry = entry.map_err(inspect_error)?;
        let name = entry.file_name();
        if let Some(suffix) = name
            .to_str()
            .and_then(|name| name.strip_prefix(ATOMIC_WRITE_TEMP_PREFIX))
            && let Ok(id) = Uuid::parse_str(suffix)
            && id.get_version() == Some(uuid::Version::Random)
            && id.get_variant() == uuid::Variant::RFC4122
            && id.hyphenated().to_string() == suffix
            && entry.file_type().map_err(inspect_error)?.is_file()
        {
            continue;
        }
        return Err(LaunchError::PgSetup {
            step: "database state",
            message: format!(
                "Database profile contains {} but its state could not be loaded. Restore the original {} or fix its permissions before retrying.",
                entry.path().display(),
                path.display()
            ),
        });
    }
    let state = PgState {
        version: 1,
        password: pg_password(),
        ready: false,
    };
    write_pg_state(db_root, &state, StateFileWrite::Create)?;
    Ok(state)
}

/// Last few lines of a tool's combined output, bounded — for
/// error messages only (never contains the password: tools are
/// never handed it on argv, only via the 0600 pwfile / env).
fn pg_output_tail(text: &str) -> String {
    let lines: Vec<&str> = text.lines().filter(|l| !l.trim().is_empty()).collect();
    let start = lines.len().saturating_sub(6);
    let joined = lines[start..].join("\n");
    joined.chars().take(600).collect()
}

/// Runs `initdb` into a temp sibling then renames it to
/// `{db_root}/data` (upstream protocol), appending the loopback
/// config. No-op when the cluster's `PG_VERSION` file already exists.
fn ensure_pg_data(bin_dir: &Path, db_root: &Path, state: &PgState) -> Result<PathBuf, LaunchError> {
    let data = db_root.join("data");
    let version = data.join("PG_VERSION");
    match fs::symlink_metadata(&version) {
        Ok(metadata) if metadata.is_file() => return Ok(data),
        Ok(_) => {
            return Err(LaunchError::PgSetup {
                step: "database data",
                message: format!("{} must be a regular file.", version.display()),
            });
        }
        Err(source) if source.kind() == io::ErrorKind::NotFound => {}
        Err(source) => {
            return Err(LaunchError::PgSetup {
                step: "database data",
                message: format!("Could not inspect {}: {source}", version.display()),
            });
        }
    }
    // New clusters are staged in a sibling. A pre-existing data path
    // never belongs to this initialization, even after an interrupted setup.
    match fs::symlink_metadata(&data) {
        Err(error) if error.kind() == io::ErrorKind::NotFound && !state.ready => {}
        Err(error) if error.kind() != io::ErrorKind::NotFound => {
            return Err(LaunchError::PgSetup {
                step: "database data",
                message: format!("Could not inspect {}: {error}", data.display()),
            });
        }
        _ => {
            return Err(LaunchError::PgSetup {
                step: "database data",
                message: format!(
                    "Missing {}. Restore the original database directory before retrying. Existing files were left untouched.",
                    version.display()
                ),
            });
        }
    }
    let suffix_full = Uuid::new_v4().simple().to_string();
    let suffix = &suffix_full[..12];
    let temporary = db_root.join(format!("data.{suffix}.tmp"));
    let pwfile = db_root.join(format!("state.{suffix}.password"));
    let pwfile_result = (|| -> io::Result<()> {
        let mut options = OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut file = options.open(&pwfile)?;
        file.write_all(state.password.as_bytes())?;
        file.write_all(b"\n")?;
        file.sync_all()
    })();
    if let Err(source) = pwfile_result {
        return Err(LaunchError::PgSetup {
            step: "initdb",
            message: format!(
                "could not write password file {}: {source}",
                pwfile.display()
            ),
        });
    }
    let temporary_arg = temporary.to_string_lossy().into_owned();
    let pwfile_arg = pwfile.to_string_lossy().into_owned();
    let run = (|| -> Result<(), LaunchError> {
        let output = Command::new(pg_tool(bin_dir, "initdb"))
            .args([
                "--pgdata",
                temporary_arg.as_str(),
                "--username",
                "nod",
                "--auth",
                "scram-sha-256",
                "--pwfile",
                pwfile_arg.as_str(),
                "--encoding",
                "UTF8",
                "--no-locale",
                "--locale-provider",
                "builtin",
                "--builtin-locale",
                "C.UTF-8",
                "--no-instructions",
            ])
            .output()
            .map_err(|source| LaunchError::PgSetup {
                step: "initdb",
                message: format!(
                    "could not run initdb at {}: {source}",
                    pg_tool(bin_dir, "initdb").display()
                ),
            })?;
        if !output.status.success() {
            let mut text = String::from_utf8_lossy(&output.stdout).into_owned();
            text.push_str(&String::from_utf8_lossy(&output.stderr));
            return Err(LaunchError::PgSetup {
                step: "initdb",
                message: format!(
                    "initdb exited ({}): {}",
                    output.status,
                    pg_output_tail(&text)
                ),
            });
        }
        let mut conf = OpenOptions::new()
            .append(true)
            .open(temporary.join("postgresql.conf"))
            .map_err(|source| LaunchError::PgSetup {
                step: "initdb",
                message: format!("could not append loopback config: {source}"),
            })?;
        conf.write_all(b"\nlisten_addresses = '127.0.0.1'\nunix_socket_directories = ''\ntimezone = 'UTC'\nlog_timezone = 'UTC'\n")
            .map_err(|source| LaunchError::PgSetup {
                step: "initdb",
                message: format!("could not append loopback config: {source}"),
            })?;
        fs::rename(&temporary, &data).map_err(|source| LaunchError::PgSetup {
            step: "initdb",
            message: format!("could not install data dir {}: {source}", data.display()),
        })?;
        Ok(())
    })();
    let _ = fs::remove_file(&pwfile);
    if run.is_err() {
        let _ = fs::remove_dir_all(&temporary);
    }
    run?;
    Ok(data)
}

/// Owner of one embedded `postgres` child (desktop D3a).
///
/// Dropping the guard terminates the child (bounded SIGTERM
/// grace, then SIGKILL — the `pg_ctl stop --mode fast`
/// equivalent for a direct child); [`PgProcess::shutdown`] is
/// the deterministic quit-path spelling. The database password
/// and URL live here in memory only: `Debug` redacts both and
/// no error message in this section includes either.
pub struct PgProcess {
    child: Option<Child>,
    bin_dir: PathBuf,
    port: u16,
    /// Connection URL carrying the database password (secret);
    /// the password itself is not stored separately.
    url: String,
    output_tail: Arc<Mutex<OutputTail>>,
}

impl std::fmt::Debug for PgProcess {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PgProcess")
            .field("bin_dir", &self.bin_dir)
            .field("port", &self.port)
            .field("url", &"<redacted>")
            .field("running", &self.child.is_some())
            .finish()
    }
}

impl PgProcess {
    /// `postgresql://nod:<pw>@127.0.0.1:<port>/nod` — secret;
    /// pass straight to [`LaunchSpec::with_database_url`], never
    /// log it.
    pub fn url(&self) -> &str {
        &self.url
    }

    /// Concrete loopback port the server was told to bind.
    pub fn port(&self) -> u16 {
        self.port
    }

    /// True while the `postgres` child is believed to be running.
    pub fn is_running(&mut self) -> bool {
        match self.child.as_mut() {
            Some(child) => child.try_wait().is_ok_and(|status| status.is_none()),
            None => false,
        }
    }

    /// Terminates the child and waits for it (bounded grace,
    /// then kill). Idempotent: repeat calls are no-ops.
    pub fn shutdown(&mut self) -> Result<(), LaunchError> {
        if let Some(mut child) = self.child.take() {
            terminate_with_grace(&mut child, SHUTDOWN_GRACE).map_err(|source| {
                LaunchError::PgSetup {
                    step: "stop",
                    message: format!(
                        "could not stop embedded Postgres at {}: {source}",
                        self.bin_dir.display()
                    ),
                }
            })?;
        }
        Ok(())
    }

    fn stderr_tail(&self) -> String {
        match self.output_tail.lock() {
            Ok(guard) => guard.render(),
            Err(_) => "(postgres output unavailable)".to_string(),
        }
    }
}

impl Drop for PgProcess {
    /// Panic-path backstop: bounded terminate, then reap.
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = terminate_with_grace(&mut child, DROP_GRACE);
        }
    }
}

/// Ensures the `nod` database exists via the bundled `psql`
/// (avoids a new async pg driver dependency). Retries briefly
/// while a fresh server finishes starting; an "already exists"
/// answer is success. The password travels only in the
/// `PGPASSWORD` environment, never on argv or in errors.
fn ensure_pg_database(bin_dir: &Path, port: u16, password: &str) -> Result<(), LaunchError> {
    let deadline = Instant::now() + PG_CREATE_DB_TIMEOUT;
    let mut last_message: String;
    loop {
        let output = Command::new(pg_tool(bin_dir, "psql"))
            .args([
                "-h",
                "127.0.0.1",
                "-p",
                &port.to_string(),
                "-U",
                "nod",
                "-d",
                "postgres",
                "-v",
                "ON_ERROR_STOP=1",
                "-c",
                "CREATE DATABASE nod",
            ])
            .env("PGPASSWORD", password)
            .stdin(Stdio::null())
            .output();
        match output {
            Ok(output) if output.status.success() => return Ok(()),
            Ok(output) => {
                let mut text = String::from_utf8_lossy(&output.stdout).into_owned();
                text.push_str(&String::from_utf8_lossy(&output.stderr));
                if text.contains("already exists") {
                    return Ok(());
                }
                last_message =
                    format!("psql exited ({}): {}", output.status, pg_output_tail(&text));
            }
            Err(source) => {
                last_message = format!(
                    "could not run psql at {}: {source}",
                    pg_tool(bin_dir, "psql").display()
                );
            }
        }
        if Instant::now() >= deadline {
            return Err(LaunchError::PgSetup {
                step: "create database",
                message: last_message,
            });
        }
        std::thread::sleep(Duration::from_millis(200));
    }
}

/// Opens (provisioning on first use) the embedded Postgres for
/// `profile_root` using binaries from an already-resolved
/// `bin_dir` (see [`resolve_postgres_bin`]). Synchronous by
/// design: `launch_local` already blocks a background thread
/// for spawn/readiness, and `initdb` has no async form here.
///
/// On any failure after the child spawns, the child is stopped
/// before the error returns — a failed open never orphans a
/// server. A fresh profile gets a new password. A corrupt state
/// file or missing state for an existing cluster requires restoring
/// the original state. Keep `profile_root` dedicated to this install.
pub fn open_embedded_postgres_with_bin(
    profile_root: &Path,
    bin_dir: &Path,
) -> Result<PgProcess, LaunchError> {
    ensure_profile_root(profile_root)?;
    let db_root = profile_root.join("database");
    fs::create_dir_all(&db_root).map_err(|source| LaunchError::PgSetup {
        step: "database state",
        message: format!("could not create {}: {source}", db_root.display()),
    })?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = fs::set_permissions(&db_root, fs::Permissions::from_mode(0o700));
    }
    let mut state = load_or_create_pg_state(&db_root)?;
    let data_dir = ensure_pg_data(bin_dir, &db_root, &state)?;
    if !state.ready {
        state.ready = true;
        write_pg_state(&db_root, &state, StateFileWrite::Replace)?;
    }

    let port = pick_free_port()?;
    let output_tail = Arc::new(Mutex::new(OutputTail::default()));
    let spawn_result = Command::new(pg_tool(bin_dir, "postgres"))
        .args([
            "-D",
            &data_dir.to_string_lossy(),
            "-p",
            &port.to_string(),
            "-h",
            "127.0.0.1",
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn();
    let mut child = spawn_result.map_err(|source| LaunchError::PgSetup {
        step: "start",
        message: format!(
            "could not start embedded Postgres at {}: {source}",
            pg_tool(bin_dir, "postgres").display()
        ),
    })?;
    if let Some(stdout) = child.stdout.take() {
        spawn_drain(stdout, Arc::clone(&output_tail));
    }
    if let Some(stderr) = child.stderr.take() {
        spawn_drain(stderr, Arc::clone(&output_tail));
    }
    let mut process = PgProcess {
        child: Some(child),
        bin_dir: bin_dir.to_path_buf(),
        port,
        url: format!("postgresql://nod:{}@127.0.0.1:{port}/nod", state.password),
        output_tail,
    };

    // Readiness: loopback listener accepts, child still alive.
    let deadline = Instant::now() + PG_READY_TIMEOUT;
    loop {
        if !process.is_running() {
            let tail = process.stderr_tail();
            return Err(LaunchError::PgSetup {
                step: "start",
                message: format!(
                    "embedded Postgres exited before accepting connections; last output:\n{tail}"
                ),
            });
        }
        if std::net::TcpStream::connect(("127.0.0.1", port)).is_ok() {
            break;
        }
        if Instant::now() >= deadline {
            let tail = process.stderr_tail();
            let _ = process.shutdown();
            return Err(LaunchError::PgSetup {
                step: "start",
                message: format!(
                    "embedded Postgres did not accept connections within {PG_READY_TIMEOUT:?}; last output:\n{tail}"
                ),
            });
        }
        std::thread::sleep(Duration::from_millis(100));
    }

    if let Err(error) = ensure_pg_database(bin_dir, port, &state.password) {
        let _ = process.shutdown();
        return Err(error);
    }
    Ok(process)
}

/// Opens the embedded Postgres for `profile_root`, resolving
/// the binary directory from [`PG_BIN_ENV`] or the exe-sibling
/// `postgres/bin` layout (see [`resolve_postgres_bin_from_env`]).
pub fn open_embedded_postgres(profile_root: &Path) -> Result<PgProcess, LaunchError> {
    let bin_dir = resolve_postgres_bin_from_env()?;
    open_embedded_postgres_with_bin(profile_root, &bin_dir)
}

/// Result of a successful local launch: the owned child process
/// (hold it for the app lifetime; dropping it stops the server)
/// and the authenticated client to talk to it.
pub struct LaunchedServer {
    pub process: ServerProcess,
    pub client: NodClient,
    /// Embedded Postgres guard when this launch provisioned its
    /// own database (`DATABASE_URL` unset). `None` on the
    /// `DATABASE_URL` passthrough path. Hold for the app
    /// lifetime beside `process`; dropping it stops Postgres.
    /// On any launch failure after provisioning, the guard is
    /// dropped (and Postgres stopped) before the error returns.
    pub pg: Option<PgProcess>,
}

/// Full local-mode launch against the real environment: resolve
/// the server binary ([`SERVER_BIN_ENV`] override or exe
/// sibling), resolve the profile root ([`PROFILE_ROOT_ENV`] or
/// platform default), load-or-create the owner identity, stage
/// the web root beside the binary, spawn, and poll health until
/// ready ([`DEFAULT_READY_TIMEOUT`]).
///
/// Database selection (desktop D3a): a non-empty
/// `DATABASE_URL` in this process's environment is passed
/// through unchanged (dev-compose compatibility, previous
/// behaviour); when unset, an embedded Postgres is opened
/// under the profile root (binaries from [`PG_BIN_ENV`] or the
/// exe-sibling `postgres/bin` — see [`open_embedded_postgres`])
/// and its URL handed to the server. Missing binaries fail
/// fast with [`LaunchError::PgBinNotFound`] naming the tried
/// path and both remedies, instead of the old behaviour (no
/// `DATABASE_URL`, health `ok: false` until `ReadyTimeout`).
pub async fn launch_local(saved: Option<PathBuf>) -> Result<LaunchedServer, LaunchError> {
    let binary = resolve_server_binary_from_env()?;
    let profile_root =
        selected_profile_root(std::env::var(PROFILE_ROOT_ENV).ok().as_deref(), saved)?;
    let owner_id = load_or_create_owner_id(&profile_root)?;
    let web_root = web_root_for_binary(&binary);

    let env_database_url = std::env::var("DATABASE_URL")
        .ok()
        .filter(|url| !url.trim().is_empty())
        .map(|url| url.trim().to_string());
    let mut pg = None;
    let database_url = match env_database_url {
        Some(url) => url,
        None => {
            let process = open_embedded_postgres(&profile_root)?;
            let url = process.url().to_string();
            pg = Some(process);
            url
        }
    };

    let vault_key = load_or_create_vault_key(&profile_root)?;
    let mut spec = LaunchSpec::new(binary, profile_root, web_root, owner_id)?;
    spec = spec
        .with_database_url(database_url)
        .with_extra_env("NOD_VAULT_KEY", vault_key);
    let mut process = ServerProcess::spawn(spec)?;
    process.wait_ready(DEFAULT_READY_TIMEOUT).await?;
    let client = process.client()?;
    Ok(LaunchedServer {
        process,
        client,
        pg,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    /// Unique temp directory removed on drop (including test
    /// panic paths), so stub launches never leak state.
    struct TestDir(PathBuf);

    impl TestDir {
        fn new(label: &str) -> Self {
            let path = std::env::temp_dir().join(format!(
                "nod-launch-{}-{}-{}",
                label,
                std::process::id(),
                Uuid::new_v4()
            ));
            fs::create_dir_all(&path).unwrap();
            Self(path)
        }

        fn path(&self) -> &Path {
            &self.0
        }
    }

    impl Drop for TestDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn make_executable(path: &Path) {
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
        }
        #[cfg(not(unix))]
        {
            let _ = path;
        }
    }

    /// The server's desktop token shape rule, reimplemented
    /// here (nod-desktop must not depend on nod-server):
    /// at least 43 bytes, all `[A-Za-z0-9_-]`.
    fn server_token_shape_ok(token: &str) -> bool {
        token.len() >= 43
            && token
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
    }

    #[test]
    fn token_is_43_char_base64url_and_unique() {
        let mut seen = HashSet::new();
        for _ in 0..100 {
            let token = generate_desktop_token();
            assert_eq!(token.len(), 43, "token: {token}");
            assert!(server_token_shape_ok(&token), "token: {token}");
            assert!(seen.insert(token), "duplicate token generated");
        }
    }

    #[test]
    fn base64url_encoder_known_vectors() {
        assert_eq!(base64url_encode(b""), "");
        assert_eq!(base64url_encode(b"f"), "Zg");
        assert_eq!(base64url_encode(b"fo"), "Zm8");
        assert_eq!(base64url_encode(b"foo"), "Zm9v");
        assert_eq!(base64url_encode(b"hello"), "aGVsbG8");
        let all_ff = base64url_encode(&[0xff; 32]);
        assert_eq!(all_ff.len(), 43);
        assert_eq!(all_ff, format!("{}__8", "_".repeat(40)));
    }

    #[test]
    fn pick_free_port_falls_back_when_preferred_is_taken() {
        let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let preferred = listener.local_addr().unwrap().port();
        let picked = pick_free_port_with_preferred(preferred).unwrap();
        assert_ne!(picked, 0);
        assert_ne!(picked, preferred);
    }

    #[test]
    fn pick_free_port_respects_available_preferred() {
        // Put availability under the test's control instead of releasing a port and racing to bind it again.
        let preferred = 4310;
        let picked = choose_free_port(preferred, |port| {
            assert_eq!(
                port, preferred,
                "the first bind must try the requested port"
            );
            Ok(preferred)
        })
        .unwrap();
        assert_eq!(picked, preferred);
    }

    #[test]
    fn binary_resolution_prefers_env_override() {
        let dir = TestDir::new("bin-override");
        let sibling = dir
            .path()
            .join(format!("nod-server{}", std::env::consts::EXE_SUFFIX));
        fs::write(&sibling, "sibling").unwrap();
        make_executable(&sibling);
        let override_path = dir.path().join("elsewhere").join("custom-server");
        fs::create_dir_all(override_path.parent().unwrap()).unwrap();
        fs::write(&override_path, "override").unwrap();
        make_executable(&override_path);

        let resolved =
            resolve_server_binary(dir.path(), Some(override_path.to_str().unwrap())).unwrap();
        assert_eq!(resolved, override_path);
    }

    #[test]
    fn binary_resolution_falls_back_to_exe_sibling() {
        let dir = TestDir::new("bin-sibling");
        let sibling = dir
            .path()
            .join(format!("nod-server{}", std::env::consts::EXE_SUFFIX));
        fs::write(&sibling, "sibling").unwrap();
        make_executable(&sibling);

        // Unset, empty, and whitespace overrides all fall back.
        for override_env in [None, Some(""), Some("   ")] {
            let resolved = resolve_server_binary(dir.path(), override_env).unwrap();
            assert_eq!(resolved, sibling);
        }
    }

    #[test]
    fn binary_resolution_missing_is_typed_error() {
        let dir = TestDir::new("bin-missing");
        let err = resolve_server_binary(dir.path(), None).unwrap_err();
        match err {
            LaunchError::BinaryNotFound { tried } => {
                assert!(tried.ends_with(format!("nod-server{}", std::env::consts::EXE_SUFFIX)));
            }
            other => panic!("expected BinaryNotFound, got {other:?}"),
        }
    }

    #[cfg(unix)]
    #[test]
    fn binary_resolution_non_executable_is_typed_error() {
        let dir = TestDir::new("bin-nonexec");
        let sibling = dir.path().join("nod-server");
        fs::write(&sibling, "not executable").unwrap();
        // Fresh files are mode 0644 under a typical umask; make
        // the precondition explicit rather than assumed.
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&sibling, fs::Permissions::from_mode(0o644)).unwrap();

        let err = resolve_server_binary(dir.path(), None).unwrap_err();
        assert!(
            matches!(err, LaunchError::BinaryNotExecutable { .. }),
            "got {err:?}"
        );
    }

    fn fake_spec() -> LaunchSpec {
        LaunchSpec {
            binary: PathBuf::from("/fake/nod-server"),
            port: 49152,
            token: "t".repeat(43),
            owner_id: Uuid::parse_str("123e4567-e89b-42d3-a456-426614174000").unwrap(),
            profile_root: PathBuf::from("/fake/profile"),
            web_root: PathBuf::from("/fake/dist/web"),
            database_url: Some("postgresql://nod:secret@127.0.0.1:5432/nod".to_string()),
            extra_env: BTreeMap::from([
                // Contract keys must win over extras.
                ("PORT".to_string(), "9999".to_string()),
                (
                    "CUSTOM_PROVIDER_KEY".to_string(),
                    "custom-value".to_string(),
                ),
            ]),
        }
    }

    #[test]
    fn launch_env_satisfies_server_contract() {
        let spec = fake_spec().with_extra_env("ANOTHER_EXTRA", "x");
        let env = spec.build_env();

        let mut expected = BTreeMap::new();
        expected.insert(
            "DATABASE_URL".to_string(),
            "postgresql://nod:secret@127.0.0.1:5432/nod".to_string(),
        );
        expected.insert("PORT".to_string(), "49152".to_string());
        expected.insert("NOD_HOST".to_string(), "127.0.0.1".to_string());
        expected.insert("NOD_DESKTOP".to_string(), "true".to_string());
        expected.insert(
            "NOD_DESKTOP_OWNER_ID".to_string(),
            "123e4567-e89b-42d3-a456-426614174000".to_string(),
        );
        expected.insert("NOD_DESKTOP_AUTH_TOKEN".to_string(), "t".repeat(43));
        expected.insert(
            "NOD_PUBLIC_URL".to_string(),
            "http://127.0.0.1:49152".to_string(),
        );
        expected.insert("NOD_DATA_ROOT".to_string(), "/fake/profile".to_string());
        expected.insert("NOD_WEB_ROOT".to_string(), "/fake/dist/web".to_string());
        expected.insert("NODE_ENV".to_string(), "production".to_string());
        expected.insert(
            "CUSTOM_PROVIDER_KEY".to_string(),
            "custom-value".to_string(),
        );
        expected.insert("ANOTHER_EXTRA".to_string(), "x".to_string());
        assert_eq!(env, expected);

        // The assembled owner and token satisfy the server's
        // desktop-mode validation rules.
        assert!(Uuid::parse_str(&env["NOD_DESKTOP_OWNER_ID"]).is_ok());
        assert!(server_token_shape_ok(&env["NOD_DESKTOP_AUTH_TOKEN"]));
    }

    #[test]
    fn launch_env_omits_database_url_when_not_provisioned() {
        let mut spec = fake_spec();
        spec.database_url = None;
        spec.extra_env
            .insert("DATABASE_URL".to_string(), "postgresql://stray".to_string());
        let env = spec.build_env();
        assert!(!env.contains_key("DATABASE_URL"));
    }

    #[test]
    fn spec_debug_redacts_secrets() {
        let spec = fake_spec();
        let rendered = format!("{spec:?}");
        assert!(!rendered.contains(&spec.token), "token leaked: {rendered}");
        assert!(
            !rendered.contains("nod:secret"),
            "database password leaked: {rendered}"
        );
        assert!(rendered.contains("<redacted>"));
    }

    #[test]
    fn owner_id_persists_across_calls() {
        let dir = TestDir::new("owner");
        let profile = dir.path().join("profiles").join("local");

        let first = load_or_create_owner_id(&profile).unwrap();
        assert_eq!(first.get_version(), Some(uuid::Version::Random));
        let second = load_or_create_owner_id(&profile).unwrap();
        assert_eq!(first, second);

        let raw = fs::read_to_string(profile.join("profile.json")).unwrap();
        let parsed: serde_json::Value = serde_json::from_str(&raw).unwrap();
        assert_eq!(parsed["ownerId"], first.to_string());

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let file_mode = fs::metadata(profile.join("profile.json"))
                .unwrap()
                .permissions()
                .mode();
            assert_eq!(file_mode & 0o777, 0o600);
            let dir_mode = fs::metadata(&profile).unwrap().permissions().mode();
            assert_eq!(dir_mode & 0o777, 0o700);
        }
    }

    #[test]
    fn owner_id_regenerated_when_corrupt() {
        let dir = TestDir::new("owner-corrupt");
        let profile = dir.path().join("profile");
        fs::create_dir_all(&profile).unwrap();
        fs::write(profile.join("profile.json"), "not json at all").unwrap();

        let regenerated = load_or_create_owner_id(&profile).unwrap();
        let stable = load_or_create_owner_id(&profile).unwrap();
        assert_eq!(regenerated, stable);
    }

    /// Regression (live launch 2026-12-18): local mode never gave
    /// its server `NOD_VAULT_KEY`, so the desktop-mode server (which
    /// uses the environment key store) exited with "Unlock or
    /// configure Nod's key store". The key must exist, be a valid
    /// credential key the server accepts, be owner-only, and stay
    /// the same across launches (sealed credentials depend on it).
    #[test]
    fn vault_key_created_valid_private_and_stable() {
        let dir = TestDir::new("vault-key");
        let profile = dir.path().join("profile");

        let first = load_or_create_vault_key(&profile).unwrap();
        nod_ports::parse_credential_key(&first).expect("server must accept the key");
        let second = load_or_create_vault_key(&profile).unwrap();
        assert_eq!(first, second, "key must be stable across launches");

        let other = TestDir::new("vault-key-other");
        let fresh = load_or_create_vault_key(&other.path().join("profile")).unwrap();
        assert_ne!(first, fresh, "each profile gets its own random key");

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = fs::metadata(profile.join(VAULT_KEY_FILE))
                .unwrap()
                .permissions()
                .mode();
            assert_eq!(mode & 0o777, 0o600);
        }
    }

    #[test]
    fn vault_key_invalid_is_reported_not_replaced() {
        let dir = TestDir::new("vault-key-bad");
        let profile = dir.path().join("profile");
        fs::create_dir_all(&profile).unwrap();
        let path = profile.join(VAULT_KEY_FILE);
        fs::write(&path, "too-short").unwrap();

        let error = load_or_create_vault_key(&profile).unwrap_err();
        assert!(
            matches!(error, LaunchError::VaultKeyInvalid { .. }),
            "{error}"
        );
        assert!(
            !error.to_string().contains("too-short"),
            "error must not echo key material: {error}"
        );
        assert_eq!(fs::read_to_string(&path).unwrap(), "too-short");
    }

    #[test]
    fn launch_spec_debug_hides_vault_key() {
        let dir = TestDir::new("vault-key-debug");
        let spec = LaunchSpec::new(
            PathBuf::from("/bin/true"),
            dir.path().join("profile"),
            dir.path().join("web"),
            Uuid::new_v4(),
        )
        .unwrap()
        .with_extra_env("NOD_VAULT_KEY", "c2VjcmV0LXZhdWx0LWtleS12YWx1ZQ==");
        let rendered = format!("{spec:?}");
        assert!(
            !rendered.contains("c2VjcmV0"),
            "vault key leaked: {rendered}"
        );
        assert_eq!(
            spec.build_env().get("NOD_VAULT_KEY").map(String::as_str),
            Some("c2VjcmV0LXZhdWx0LWtleS12YWx1ZQ==")
        );
    }

    #[cfg(unix)]
    fn write_pg_stub_tools(bin_dir: &Path) {
        fs::create_dir_all(bin_dir).unwrap();
        for tool in PG_TOOLS {
            let path = bin_dir.join(tool);
            fs::write(&path, "#!/bin/sh\nexit 0\n").unwrap();
            make_executable(&path);
        }
    }

    #[cfg(unix)]
    #[test]
    fn pg_bin_resolution_prefers_override_then_sibling() {
        let dir = TestDir::new("pg-bin");
        let sibling_bin = dir.path().join("postgres").join("bin");
        write_pg_stub_tools(&sibling_bin);
        let override_bin = dir.path().join("custom-pg");
        write_pg_stub_tools(&override_bin);

        assert_eq!(
            resolve_postgres_bin(dir.path(), Some(override_bin.to_str().unwrap())).unwrap(),
            override_bin
        );
        // Unset/blank overrides fall back to the sibling layout.
        for override_env in [None, Some(""), Some("   ")] {
            assert_eq!(
                resolve_postgres_bin(dir.path(), override_env).unwrap(),
                sibling_bin
            );
        }
    }

    #[cfg(unix)]
    #[test]
    fn pg_bin_resolution_missing_or_incomplete_is_typed_error() {
        let dir = TestDir::new("pg-bin-missing");
        let err = resolve_postgres_bin(dir.path(), None).unwrap_err();
        let message = err.to_string();
        match err {
            LaunchError::PgBinNotFound { tried } => {
                assert_eq!(tried, dir.path().join("postgres").join("bin"));
                assert!(
                    message.contains(PG_BIN_ENV),
                    "error must name the remedy env var: {message}"
                );
            }
            other => panic!("expected PgBinNotFound, got {other:?}"),
        }

        // A directory missing one tool is still not found.
        let partial = dir.path().join("partial");
        fs::create_dir_all(&partial).unwrap();
        for tool in ["initdb", "postgres"] {
            let path = partial.join(tool);
            fs::write(&path, "#!/bin/sh\n").unwrap();
            make_executable(&path);
        }
        assert!(matches!(
            resolve_postgres_bin(dir.path(), Some(partial.to_str().unwrap())),
            Err(LaunchError::PgBinNotFound { .. })
        ));
    }

    #[test]
    fn pg_state_persists_refuses_corrupt_state_and_redacts() {
        let dir = TestDir::new("pg-state");
        let db_root = dir.path().join("database");
        fs::create_dir_all(&db_root).unwrap();

        let first = load_or_create_pg_state(&db_root).unwrap();
        assert_eq!(first.version, 1);
        assert!(!first.ready);
        assert_eq!(first.password.len(), 64);
        assert!(first.password.bytes().all(|b| b.is_ascii_hexdigit()));
        let second = load_or_create_pg_state(&db_root).unwrap();
        assert_eq!(first, second, "state must persist across calls");

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = fs::metadata(db_root.join("state.json"))
                .unwrap()
                .permissions()
                .mode();
            assert_eq!(mode & 0o777, 0o600, "pg state must be 0600");
        }
        let shown = format!("{first:?}");
        assert!(shown.contains("<redacted>"));
        assert!(!shown.contains(&first.password));

        fs::write(db_root.join("state.json"), "{corrupt").unwrap();
        let corrupt_err = load_or_create_pg_state(&db_root).unwrap_err();
        assert!(
            corrupt_err
                .to_string()
                .contains("Restore the original state file")
        );
        assert!(
            matches!(
                corrupt_err,
                LaunchError::PgSetup {
                    step: "database state",
                    ..
                }
            ),
            "corrupt state.json must refuse overwrite: {corrupt_err:?}"
        );
        assert_eq!(
            fs::read_to_string(db_root.join("state.json")).unwrap(),
            "{corrupt",
            "corrupt state.json must not be clobbered"
        );

        fs::remove_file(db_root.join("state.json")).unwrap();
        fs::create_dir_all(db_root.join("data")).unwrap();
        fs::write(db_root.join("data/PG_VERSION"), "16\n").unwrap();
        let existing_data_err = load_or_create_pg_state(&db_root).unwrap_err();
        assert!(
            matches!(
                existing_data_err,
                LaunchError::PgSetup {
                    step: "database state",
                    ..
                }
            ),
            "existing PG_VERSION without state.json must refuse fresh state creation: {existing_data_err:?}"
        );
        assert!(!db_root.join("state.json").exists());
    }

    #[test]
    fn pg_state_allows_an_abandoned_atomic_write_in_a_fresh_profile() {
        let dir = TestDir::new("pg-state-interrupted-write");
        let leftover = dir
            .path()
            .join(format!("{ATOMIC_WRITE_TEMP_PREFIX}{}", Uuid::new_v4()));
        fs::write(&leftover, "partial state").unwrap();

        let created = load_or_create_pg_state(dir.path()).unwrap();
        assert!(!created.ready);
        assert_eq!(load_or_create_pg_state(dir.path()).unwrap(), created);
        assert_eq!(fs::read_to_string(leftover).unwrap(), "partial state");
    }

    #[test]
    fn pg_state_refuses_temp_like_entries_that_the_atomic_writer_cannot_create() {
        let malformed = TestDir::new("pg-state-malformed-temp");
        for name in [
            ".write-not-a-uuid",
            ".write-00000000-0000-4000-0000-000000000000",
        ] {
            let path = malformed.path().join(name);
            fs::write(&path, "data").unwrap();
            assert!(load_or_create_pg_state(malformed.path()).is_err());
            assert!(!malformed.path().join("state.json").exists());
            fs::remove_file(path).unwrap();
        }

        let directory = TestDir::new("pg-state-temp-directory");
        fs::create_dir(directory.path().join(format!(".write-{}", Uuid::new_v4()))).unwrap();
        assert!(load_or_create_pg_state(directory.path()).is_err());
        assert!(!directory.path().join("state.json").exists());

        #[cfg(unix)]
        {
            let symlink = TestDir::new("pg-state-temp-symlink");
            std::os::unix::fs::symlink(
                "missing",
                symlink.path().join(format!(".write-{}", Uuid::new_v4())),
            )
            .unwrap();
            assert!(load_or_create_pg_state(symlink.path()).is_err());
            assert!(!symlink.path().join("state.json").exists());
        }
    }

    #[test]
    fn missing_cluster_marker_refuses_reinitialization() {
        for (ready, existing) in [(true, true), (false, true), (true, false)] {
            let dir = TestDir::new("pg-missing-marker");
            let root = dir.path().join("database");
            fs::create_dir(&root).unwrap();
            let mut state = load_or_create_pg_state(&root).unwrap();
            state.ready = ready;
            write_pg_state(&root, &state, StateFileWrite::Replace).unwrap();
            let data = root.join("data");
            if existing {
                fs::create_dir(&data).unwrap();
                fs::write(data.join("sentinel"), "preserve").unwrap();
            }
            let error = open_embedded_postgres_with_bin(dir.path(), dir.path()).unwrap_err();
            assert!(
                matches!(
                    error,
                    LaunchError::PgSetup {
                        step: "database data",
                        ..
                    }
                ),
                "{error:?}"
            );
            if existing {
                assert_eq!(
                    fs::read_to_string(data.join("sentinel")).unwrap(),
                    "preserve"
                );
            } else {
                assert!(!data.exists());
            }
        }
    }

    #[test]
    fn ensure_pg_data_reports_version_metadata_failure_before_initdb() {
        let dir = TestDir::new("pg-data-obstructed");
        let state = load_or_create_pg_state(dir.path()).unwrap();
        let data = dir.path().join("data");
        fs::write(&data, "existing entry").unwrap();

        let error = ensure_pg_data(dir.path(), dir.path(), &state).unwrap_err();
        assert!(
            matches!(
                error,
                LaunchError::PgSetup { step: "database data", ref message }
                    if message.contains("PG_VERSION")
            ),
            "{error:?}"
        );
        assert_eq!(fs::read_to_string(data).unwrap(), "existing entry");
    }

    #[test]
    fn pg_state_refuses_creation_when_cluster_path_is_obstructed() {
        let dir = TestDir::new("pg-state-obstructed");
        fs::write(dir.path().join("data"), "existing data entry").unwrap();

        let error = load_or_create_pg_state(dir.path()).unwrap_err().to_string();
        assert!(error.contains("Restore the original"), "{error}");
        assert!(error.contains("state.json"), "{error}");
        assert!(!dir.path().join("state.json").exists());
    }

    #[cfg(unix)]
    #[test]
    fn pg_state_preserves_dangling_state_link_and_reports_metadata_errors() {
        use std::os::unix::fs::symlink;

        let dir = TestDir::new("pg-state-links");
        let state = dir.path().join("state.json");
        symlink("backup.json", &state).unwrap();
        assert!(load_or_create_pg_state(dir.path()).is_err());
        assert_eq!(fs::read_link(&state).unwrap(), Path::new("backup.json"));

        let looping_root = dir.path().join("looping-root");
        symlink("looping-root", &looping_root).unwrap();
        let error = load_or_create_pg_state(&looping_root)
            .unwrap_err()
            .to_string();
        assert!(error.contains("Could not verify database state"), "{error}");
        assert!(error.contains("permissions"), "{error}");
    }

    #[test]
    fn pg_state_initial_write_is_exclusive() {
        let dir = TestDir::new("pg-state-exclusive");
        let state = load_or_create_pg_state(dir.path()).unwrap();
        let conflicting = PgState {
            version: 1,
            password: pg_password(),
            ready: true,
        };
        assert!(write_pg_state(dir.path(), &conflicting, StateFileWrite::Create).is_err());
        assert_eq!(load_or_create_pg_state(dir.path()).unwrap(), state);
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);
    }

    /// Stub `postgres` binary: binds the `-p` port and sleeps, so
    /// the readiness probe sees a listener. `initdb` stub creates
    /// `PG_VERSION` + config in the `--pgdata` dir; `psql` stub
    /// just succeeds. Mirrors the python stub-server tests.
    #[cfg(unix)]
    const PG_STUB_PY: &str = r#"import socket
import sys
import time

port = int(sys.argv[sys.argv.index("-p") + 1])
sock = socket.socket()
sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
sock.bind(("127.0.0.1", port))
sock.listen(1)
while True:
    time.sleep(30)
"#;

    #[cfg(unix)]
    #[test]
    fn embedded_postgres_opens_against_stub_binaries() {
        require_python3();
        let dir = TestDir::new("pg-stub");
        let bin_dir = dir.path().join("pgbin");
        fs::create_dir_all(&bin_dir).unwrap();

        let initdb = bin_dir.join("initdb");
        fs::write(
            &initdb,
            "#!/bin/sh\nprev=\"\"\nfor a in \"$@\"; do\n  if [ \"$prev\" = \"--pgdata\" ]; then pgdata=\"$a\"; fi\n  prev=\"$a\"\ndone\nmkdir -p \"$pgdata\"\n: > \"$pgdata/PG_VERSION\"\n: > \"$pgdata/postgresql.conf\"\n",
        )
        .unwrap();
        make_executable(&initdb);

        let py = dir.path().join("pgstub.py");
        fs::write(&py, PG_STUB_PY).unwrap();
        let postgres = bin_dir.join("postgres");
        fs::write(
            &postgres,
            format!("#!/bin/sh\nexec python3 '{}' \"$@\"\n", py.display()),
        )
        .unwrap();
        make_executable(&postgres);

        let psql = bin_dir.join("psql");
        fs::write(&psql, "#!/bin/sh\nexit 0\n").unwrap();
        make_executable(&psql);

        let profile = dir.path().join("profile");
        let mut process = open_embedded_postgres_with_bin(&profile, &bin_dir).unwrap();

        let state_path = profile.join("database").join("state.json");
        let state = parse_pg_state(&fs::read_to_string(&state_path).unwrap()).unwrap();
        assert!(state.ready, "successful open marks state ready");
        assert_eq!(
            process.url(),
            format!(
                "postgresql://nod:{}@127.0.0.1:{}/nod",
                state.password,
                process.port()
            )
        );
        assert!(process.is_running());
        let data_dir = profile.join("database").join("data");
        assert!(data_dir.join("PG_VERSION").is_file());
        let conf = fs::read_to_string(data_dir.join("postgresql.conf")).unwrap();
        assert!(
            conf.contains("listen_addresses = '127.0.0.1'"),
            "conf: {conf}"
        );
        let shown = format!("{process:?}");
        assert!(
            !shown.contains(&state.password),
            "Debug must redact: {shown}"
        );

        process.shutdown().unwrap();
        assert!(!process.is_running());
        // Idempotent shutdown.
        process.shutdown().unwrap();

        // Second open reuses the initialized data directory.
        let mut reopened = open_embedded_postgres_with_bin(&profile, &bin_dir).unwrap();
        assert!(reopened.url().rsplit('@').next().unwrap().ends_with("/nod"));
        reopened.shutdown().unwrap();
    }

    #[test]
    fn spawn_rejects_relative_roots() {
        let dir = TestDir::new("spawn-relative");
        let web = dir.path().join("web");
        fs::create_dir_all(&web).unwrap();
        fs::write(web.join("index.html"), "<!doctype html>").unwrap();

        let mut spec = fake_spec();
        spec.profile_root = PathBuf::from("relative/profile");
        spec.web_root = web;
        let err = ServerProcess::spawn(spec).unwrap_err();
        assert!(
            matches!(
                err,
                LaunchError::RelativeRootPath {
                    key: "NOD_DATA_ROOT",
                    ..
                }
            ),
            "got {err:?}"
        );

        let mut spec = fake_spec();
        spec.web_root = PathBuf::from("relative/web");
        let err = ServerProcess::spawn(spec).unwrap_err();
        assert!(
            matches!(
                err,
                LaunchError::RelativeRootPath {
                    key: "NOD_WEB_ROOT",
                    ..
                }
            ),
            "got {err:?}"
        );
    }

    #[test]
    fn spawn_rejects_web_root_without_index_html() {
        let dir = TestDir::new("spawn-webroot");
        let mut spec = fake_spec();
        spec.web_root = dir.path().join("empty-web");
        fs::create_dir_all(&spec.web_root).unwrap();
        spec.profile_root = dir.path().join("profile");

        let err = ServerProcess::spawn(spec).unwrap_err();
        match err {
            LaunchError::WebRootMissing { path } => {
                assert!(path.ends_with("index.html"), "path: {}", path.display());
            }
            other => panic!("expected WebRootMissing, got {other:?}"),
        }
    }

    /// Python stub server speaking just enough of the server
    /// contract: binds `PORT`, serves `/api/health`,
    /// `/api/session`, and `/api/state`, validating the
    /// `x-nod-desktop-token` header against its environment.
    /// Behaviour switch: `NOD_STUB_MODE` = `ok` (default),
    /// `never-ready` (health stays 503), or `exit-early`
    /// (stderr marker, then exit 3). Written to a temp dir by
    /// the tests below — no extra repo files or dependencies.
    #[cfg(unix)]
    const STUB_PY: &str = r#"import json
import os
import sys
from http.server import BaseHTTPRequestHandler, HTTPServer

mode = os.environ.get("NOD_STUB_MODE", "ok")
token = os.environ.get("NOD_DESKTOP_AUTH_TOKEN", "")

if mode == "exit-early":
    print("stub-marker: deliberately failing", file=sys.stderr, flush=True)
    sys.exit(3)


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.0"

    def log_message(self, *args):
        pass

    def reply(self, code, payload):
        body = json.dumps(payload).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def authed(self):
        return self.headers.get("x-nod-desktop-token") == token

    def do_GET(self):
        if self.path == "/api/health":
            if mode == "never-ready":
                self.reply(503, {"ok": False, "error": "stub not ready"})
            else:
                self.reply(200, {"ok": True})
        elif self.path == "/api/session":
            if not self.authed():
                self.reply(401, {"error": "bad token"})
            else:
                self.reply(200, {"user": {"id": "local-development", "name": "You", "email": None, "avatarUrl": None}, "settings": {"theme": "system", "onboardingCompleted": True}, "capabilities": {"developer": False, "turnTraces": False, "traces": False, "updatesEmail": False}})
        elif self.path == "/api/state":
            if not self.authed():
                self.reply(401, {"error": "bad token"})
            else:
                self.reply(200, {
                    "threadId": "00000000-0000-4000-8000-000000000001",
                    "messages": [],
                })
        else:
            self.reply(404, {"error": "not found"})


port = int(os.environ["PORT"])
HTTPServer(("127.0.0.1", port), Handler).serve_forever()
"#;

    #[cfg(unix)]
    fn python3_available() -> bool {
        Command::new("python3")
            .arg("--version")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .is_ok_and(|status| status.success())
    }

    #[cfg(unix)]
    fn require_python3() {
        assert!(
            python3_available(),
            "python3 prerequisite missing for Unix stub-server tests"
        );
    }

    #[cfg(unix)]
    fn write_stub_server(dir: &Path) -> PathBuf {
        let py = dir.join("stub.py");
        fs::write(&py, STUB_PY).unwrap();
        let sh = dir.join("nod-stub-server");
        fs::write(&sh, format!("#!/bin/sh\nexec python3 '{}'\n", py.display())).unwrap();
        make_executable(&sh);
        sh
    }

    #[cfg(unix)]
    fn stub_spec(dir: &TestDir, mode: &str) -> LaunchSpec {
        let profile = dir.path().join("profiles").join("local");
        let owner = load_or_create_owner_id(&profile).unwrap();
        let web = dir.path().join("dist").join("web");
        fs::create_dir_all(&web).unwrap();
        fs::write(web.join("index.html"), "<!doctype html>").unwrap();
        LaunchSpec::new(write_stub_server(dir.path()), profile, web, owner)
            .unwrap()
            .with_extra_env("NOD_STUB_MODE", mode)
    }

    #[cfg(unix)]
    async fn assert_port_refused(port: u16) {
        use std::net::TcpStream;
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            if TcpStream::connect(("127.0.0.1", port)).is_err() {
                return;
            }
            assert!(Instant::now() < deadline, "port {port} still accepts");
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }

    #[cfg(unix)]
    async fn assert_port_rebindable(port: u16) {
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            if TcpListener::bind(("127.0.0.1", port)).is_ok() {
                return;
            }
            assert!(Instant::now() < deadline, "port {port} still bound");
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn launch_against_stub_becomes_ready() {
        require_python3();
        let dir = TestDir::new("stub-ok");
        let mut process = ServerProcess::spawn(stub_spec(&dir, "ok")).unwrap();
        process.wait_ready(Duration::from_secs(15)).await.unwrap();

        let client = process.client().unwrap();
        let session = client.fetch_session().await.unwrap();
        assert!(session.settings.onboarding_completed);
        let state = client.fetch_state().await.unwrap();
        assert!(state.messages.is_empty());

        let wrong = NodClient::new(
            process.base_url(),
            Auth::DesktopToken("wrong-token-value-that-is-long-enough".to_string()),
        )
        .unwrap();
        let err = wrong.fetch_session().await.unwrap_err();
        assert!(err.is_unauthorized(), "expected 401, got {err}");

        let rendered = format!("{process:?}");
        assert!(
            !rendered.contains(process.auth_token()),
            "token leaked in Debug: {rendered}"
        );

        let port = process.port();
        let first = process.shutdown().unwrap();
        assert!(first.is_some());
        let second = process.shutdown().unwrap();
        assert_eq!(second.and_then(|s| s.code()), first.and_then(|s| s.code()));
        assert_port_refused(port).await;
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn never_ready_times_out_and_kills_child() {
        require_python3();
        let dir = TestDir::new("stub-never-ready");
        let mut process = ServerProcess::spawn(stub_spec(&dir, "never-ready")).unwrap();
        let port = process.port();

        let started = Instant::now();
        let err = process
            .wait_ready(Duration::from_millis(900))
            .await
            .unwrap_err();
        let elapsed = started.elapsed();

        assert!(
            matches!(err, LaunchError::ReadyTimeout { .. }),
            "got {err:?}"
        );
        assert!(
            elapsed >= Duration::from_millis(900),
            "elapsed: {elapsed:?}"
        );
        assert!(elapsed < Duration::from_secs(10), "elapsed: {elapsed:?}");
        assert!(!process.is_running());
        assert_port_rebindable(port).await;
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn early_exit_surfaces_stderr_tail_promptly() {
        require_python3();
        let dir = TestDir::new("stub-exit-early");
        let mut process = ServerProcess::spawn(stub_spec(&dir, "exit-early")).unwrap();

        let started = Instant::now();
        let err = process
            .wait_ready(Duration::from_secs(15))
            .await
            .unwrap_err();
        let elapsed = started.elapsed();

        match err {
            LaunchError::EarlyExit {
                status,
                stderr_tail,
            } => {
                assert_eq!(status.code(), Some(3));
                assert!(
                    stderr_tail.contains("stub-marker"),
                    "stderr tail missing marker: {stderr_tail}"
                );
            }
            other => panic!("expected EarlyExit, got {other:?}"),
        }
        assert!(elapsed < Duration::from_secs(10), "elapsed: {elapsed:?}");
        assert!(!process.is_running());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn dropping_guard_kills_child() {
        require_python3();
        let dir = TestDir::new("stub-drop");
        let port = {
            let mut process = ServerProcess::spawn(stub_spec(&dir, "ok")).unwrap();
            process.wait_ready(Duration::from_secs(15)).await.unwrap();
            process.port()
            // `process` drops here: Drop must terminate the stub.
        };
        assert_port_refused(port).await;
    }

    #[test]
    fn web_root_is_staged_beside_the_binary() {
        assert_eq!(
            web_root_for_binary(Path::new("/opt/nod/nod-server")),
            PathBuf::from("/opt/nod/dist/web")
        );
        assert_eq!(
            web_root_for_binary(Path::new("nod-server")),
            PathBuf::from("dist/web")
        );
    }

    #[test]
    fn profile_root_override_parsing() {
        let saved = std::env::temp_dir().join("saved-profile");
        assert_eq!(
            selected_profile_root(None, Some(saved.clone())).unwrap(),
            saved
        );
        let forced = std::env::temp_dir().join("forced-profile");
        assert_eq!(
            selected_profile_root(forced.to_str(), Some(saved)).unwrap(),
            forced
        );
        assert!(selected_profile_root(None, Some("relative".into())).is_err());
        assert_eq!(profile_root_from_override(None).unwrap(), None);
        assert_eq!(profile_root_from_override(Some("")).unwrap(), None);
        assert_eq!(profile_root_from_override(Some("   ")).unwrap(), None);
        let abs = std::env::temp_dir();
        let abs_string = abs.display().to_string();
        assert_eq!(
            profile_root_from_override(Some(abs_string.as_str())).unwrap(),
            Some(abs)
        );
        let err = profile_root_from_override(Some("relative/profile")).unwrap_err();
        assert!(
            matches!(
                err,
                LaunchError::RelativeRootPath {
                    key: "NOD_DATA_ROOT",
                    ..
                }
            ),
            "got {err:?}"
        );
    }
}
