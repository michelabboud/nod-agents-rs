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
    if preferred != 0
        && let Ok(listener) = TcpListener::bind(("127.0.0.1", preferred))
        && let Ok(addr) = listener.local_addr()
    {
        return Ok(addr.port());
    }
    let listener = TcpListener::bind(("127.0.0.1", 0))
        .map_err(|source| LaunchError::PortUnavailable { source })?;
    listener
        .local_addr()
        .map(|addr| addr.port())
        .map_err(|source| LaunchError::PortUnavailable { source })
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

/// Atomically writes `{"ownerId": ...}` to `profile.json`:
/// temp file in the same directory (mode `0600` on Unix),
/// `sync_all`, rename, then directory sync — the upstream
/// `profileOwner` write protocol.
fn write_owner_atomic(profile_root: &Path, owner: Uuid) -> Result<(), LaunchError> {
    let path = profile_root.join("profile.json");
    let tmp = profile_root.join(format!(".profile-{}", Uuid::new_v4()));
    let body = serde_json::json!({ "ownerId": owner }).to_string();
    let write_result = (|| -> io::Result<()> {
        let mut options = OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut file = options.open(&tmp)?;
        file.write_all(body.as_bytes())?;
        file.sync_all()?;
        drop(file);
        fs::rename(&tmp, &path)?;
        #[cfg(unix)]
        {
            if let Ok(dir) = File::open(profile_root) {
                let _ = dir.sync_all();
            }
        }
        Ok(())
    })();
    if write_result.is_err() {
        let _ = fs::remove_file(&tmp);
    }
    write_result.map_err(|source| LaunchError::ProfileIo { path, source })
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

/// Resolves the profile root for local mode: the
/// [`PROFILE_ROOT_ENV`] override when set, otherwise the
/// platform default from [`default_profile_root`].
pub fn resolve_profile_root() -> Result<PathBuf, LaunchError> {
    if let Some(profile_root) =
        profile_root_from_override(std::env::var(PROFILE_ROOT_ENV).ok().as_deref())?
    {
        return Ok(profile_root);
    }
    default_profile_root()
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

/// Result of a successful local launch: the owned child process
/// (hold it for the app lifetime; dropping it stops the server)
/// and the authenticated client to talk to it.
pub struct LaunchedServer {
    pub process: ServerProcess,
    pub client: NodClient,
}

/// Full local-mode launch against the real environment: resolve
/// the server binary ([`SERVER_BIN_ENV`] override or exe
/// sibling), resolve the profile root ([`PROFILE_ROOT_ENV`] or
/// platform default), load-or-create the owner identity, stage
/// the web root beside the binary, spawn, and poll health until
/// ready ([`DEFAULT_READY_TIMEOUT`]).
///
/// `DATABASE_URL` is passed through from this process's
/// environment when set: whoever provisions the database for
/// the slice (today the developer compose Postgres; bundled
/// embedded Postgres is a separate decision) owns that value.
/// Without it the server answers health `ok: false` forever
/// and this returns [`LaunchError::ReadyTimeout`] after killing
/// the child.
pub async fn launch_local() -> Result<LaunchedServer, LaunchError> {
    let binary = resolve_server_binary_from_env()?;
    let profile_root = resolve_profile_root()?;
    let owner_id = load_or_create_owner_id(&profile_root)?;
    let web_root = web_root_for_binary(&binary);
    let mut spec = LaunchSpec::new(binary, profile_root, web_root, owner_id)?;
    if let Ok(url) = std::env::var("DATABASE_URL") {
        let url = url.trim();
        if !url.is_empty() {
            spec = spec.with_database_url(url.to_string());
        }
    }
    let mut process = ServerProcess::spawn(spec)?;
    process.wait_ready(DEFAULT_READY_TIMEOUT).await?;
    let client = process.client()?;
    Ok(LaunchedServer { process, client })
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
    fn pick_free_port_is_nonzero_and_rebindable() {
        let port = pick_free_port().unwrap();
        assert_ne!(port, 0);
        let listener = TcpListener::bind(("127.0.0.1", port)).unwrap();
        assert_eq!(listener.local_addr().unwrap().port(), port);
    }

    #[test]
    fn pick_free_port_respects_available_preferred() {
        let free = pick_free_port().unwrap();
        let picked = pick_free_port_with_preferred(free).unwrap();
        assert_eq!(picked, free);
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
                self.reply(200, {"theme": "system", "onboardingCompleted": True})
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
        if !python3_available() {
            return;
        }
        let dir = TestDir::new("stub-ok");
        let mut process = ServerProcess::spawn(stub_spec(&dir, "ok")).unwrap();
        process.wait_ready(Duration::from_secs(15)).await.unwrap();

        let client = process.client().unwrap();
        let session = client.fetch_session().await.unwrap();
        assert!(session.onboarding_completed);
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
        if !python3_available() {
            return;
        }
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
        if !python3_available() {
            return;
        }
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
        if !python3_available() {
            return;
        }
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
