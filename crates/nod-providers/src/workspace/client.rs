//! Docker workspace client: the `Workspace` port over per-command
//! `docker exec` supervisor processes (upstream
//! `src/providers/docker/index.ts` + `command.ts`).
//!
//! Semantics carried over from upstream:
//! - one long-lived operator-owned container, reused for every
//!   command; app code never creates/stops/removes it (`dispose`
//!   only poisons this in-process handle);
//! - host driver: byte caps on both sides, cancel frame, SIGTERM
//!   (supervisor) escalating to SIGKILL, descendant-tree kill, and
//!   exactly-one-exit-frame confirmation — anything else is
//!   uncertain and triggers the stop-check recovery;
//! - unprovable death latches the workspace unavailable for the
//!   process lifetime (never cleared in-process);
//! - daemon-outage retry on the stop-check (15 s, 250 ms doubling
//!   to 1 s) when a `ready` gate is wired;
//! - artifact channel via the container `O_NOFOLLOW` programs with
//!   identity-pinned chunked reads and atomic chunked writes.
//!
//! Transport decision (plan gate): `docker exec` subprocesses, no
//! Bollard — see `transport` module docs.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use base64::Engine;
use base64::engine::general_purpose::STANDARD as B64;
use serde_json::{Value, json};
use tokio::sync::Mutex as TokioMutex;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use nod_ports::computer::{
    ARTIFACT_CHUNK_BYTES, ARTIFACT_WRITE_CHUNK_BYTES, ArtifactPurpose, BotAccount,
    CLI_INSTALL_TIMEOUT_MS, CONNECTED_CLI_DEFAULT_TIMEOUT_SECONDS, ConnectedCli,
    ConnectedCliResult, WORKSPACE_DEFAULT_MAX_BYTES, WORKSPACE_DEFAULT_TIMEOUT_MS,
    WORKSPACE_MIN_TIMEOUT_MS, Workspace, WorkspaceDataSink, WorkspaceError, WorkspaceErrorCode,
    WorkspaceExecOptions, WorkspaceExecResult, WorkspaceResult, WorkspaceSession,
};

use crate::workspace::artifacts::{artifact_failure, check_identity_header};
use crate::workspace::programs::{
    ARTIFACT_READ_PROGRAM, ARTIFACT_WRITE_PROGRAM, COMMAND_STOP_PROGRAM, workspace_command_program,
};
use crate::workspace::protocol::{
    CANCEL_LINE, ExitReason, MAX_PARTIAL_LINE_BYTES, SupervisorFrame, absolutize_lexical,
    bot_environment, bot_home, bot_user, bot_workspace_path, byte_size, connected_user,
    container_workspace_path, encode_request, parse_frame, request_value, valid_environment_name,
    valid_thread_id, valid_workspace_container_name, workspace_relative,
};
use crate::workspace::transport::{
    DockerExecTransportFactory, FailClosedTransportFactory, TransportSpec, WorkspaceTransport,
    WorkspaceTransportFactory,
};

/// Upstream session instructions (`createDockerWorkspace`).
pub const DEFAULT_INSTRUCTIONS: &str = "Installed: Node, Python (pypdf, pdfplumber, pillow_heif, openpyxl, python-docx, python-pptx), LibreOffice (soffice), ffmpeg, yt-dlp, poppler-utils, qpdf, Ghostscript, Tesseract OCR, git, curl, ripgrep, jq and pipx. Install trusted Python libraries with pip install <package>, trusted CLIs with npm install -g <package> or pipx install <package>; /home/node persists across tasks and restarts. You have no sudo or display, so use a CLI or a web app in the browser, and IPv4 for internet access. Keep outputs in this workspace and never install on the owner’s device.";

/// Daemon liveness gate (upstream composition `ready`/`available`
/// from the container-browser adapter). When wired, every command
/// awaits `ready` first and the stop-check retries through daemon
/// outages; when absent, commands spawn directly.
#[async_trait]
pub trait DaemonReady: Send + Sync {
    async fn ready(&self, signal: CancellationToken) -> WorkspaceResult<()>;
    fn available(&self) -> bool {
        true
    }
}

/// Host-side workspace configuration. `container: None` disables
/// the workspace fail-closed: every operation returns
/// `Unavailable` and nothing is spawned.
#[derive(Clone)]
pub struct WorkspaceConfig {
    /// Validated `nod-workspace[-suffix]` container name.
    pub container: Option<String>,
    /// Host root under which `<threadId>` workspace dirs live;
    /// `open` requires an exact match (upstream binding check).
    pub workspace_root: PathBuf,
    pub instructions: String,
    pub daemon_ready: Option<Arc<dyn DaemonReady>>,
    /// Stop-check daemon-outage retry budget (upstream 15 s).
    pub recovery_timeout: Duration,
    /// First daemon-outage retry delay (upstream 250 ms, doubling
    /// to a 1 s cap).
    pub recovery_interval: Duration,
    /// Host drain after cancel before declaring unconfirmed
    /// (upstream 8 s).
    pub drain_timeout: Duration,
    /// Transport grace added to the hard timer (upstream 0 off
    /// Windows, 15 s on Windows).
    pub transport_grace: Duration,
}

impl WorkspaceConfig {
    pub fn new(workspace_root: impl Into<PathBuf>) -> Self {
        Self {
            container: None,
            workspace_root: workspace_root.into(),
            instructions: DEFAULT_INSTRUCTIONS.to_string(),
            daemon_ready: None,
            recovery_timeout: Duration::from_secs(15),
            recovery_interval: Duration::from_millis(250),
            drain_timeout: Duration::from_secs(8),
            transport_grace: Duration::ZERO,
        }
    }

    pub fn validate(&self) -> WorkspaceResult<()> {
        if let Some(container) = &self.container
            && !valid_workspace_container_name(container)
        {
            return Err(WorkspaceError::unavailable(format!(
                "invalid workspace container name: {container}"
            )));
        }
        Ok(())
    }
}

/// One supervised command's collected result.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommandResult {
    pub stdout: Vec<u8>,
    pub stderr: Vec<u8>,
    pub exit_code: i32,
}

/// Internal failure split: certain errors propagate unchanged;
/// uncertain errors carry the stop-check identity (the supervisor
/// was running as `node`, `<uid>:1002`, or a bot's `<uid>:1003`
/// with its `docker exec --env` entries — the stop-check must
/// replay the exact launch shape the proxy allowlists).
enum CommandFailure {
    Certain(WorkspaceError),
    Uncertain {
        message: String,
        user: String,
        env: Vec<String>,
    },
}

/// Raw one-shot command parameters for the host driver.
struct RawCommand {
    args: Vec<String>,
    input: String,
    environment: BTreeMap<String, String>,
    cli: Option<ConnectedCli>,
    /// `KEY=value` entries for `docker exec --env` (bot sessions
    /// only; empty otherwise, upstream `botEnvironment`).
    env: Vec<String>,
    timeout_ms: u64,
    max_bytes: usize,
    on_data: Option<WorkspaceDataSink>,
}

#[derive(Default)]
struct Supervision {
    unavailable: Option<String>,
    disposed: bool,
}

struct Inner {
    config: WorkspaceConfig,
    factory: Arc<dyn WorkspaceTransportFactory>,
    container: String,
    connected_cli: bool,
    fail_closed: bool,
    state: std::sync::Mutex<Supervision>,
    lifecycle: std::sync::Mutex<CancellationToken>,
    shutdown: CancellationToken,
    recovery_gate: TokioMutex<()>,
    pending: std::sync::atomic::AtomicUsize,
}

impl Inner {
    fn available(&self) -> bool {
        let state = self.state.lock().expect("workspace supervision lock");
        !state.disposed
            && state.unavailable.is_none()
            && self
                .config
                .daemon_ready
                .as_ref()
                .map(|ready| ready.available())
                .unwrap_or(true)
    }

    fn lifecycle_token(&self) -> CancellationToken {
        self.lifecycle
            .lock()
            .expect("workspace lifecycle lock")
            .clone()
    }
}

/// The docker-exec `Workspace`. Thread-safe; commands are driven
/// per-transport-process, supervision state is shared.
pub struct DockerWorkspace {
    inner: Arc<Inner>,
}

impl DockerWorkspace {
    fn build(
        config: WorkspaceConfig,
        factory: Arc<dyn WorkspaceTransportFactory>,
        connected_cli: bool,
        fail_closed: bool,
    ) -> Self {
        let container = config.container.clone().unwrap_or_default();
        Self {
            inner: Arc::new(Inner {
                config,
                factory,
                container,
                connected_cli,
                fail_closed,
                state: std::sync::Mutex::new(Supervision::default()),
                lifecycle: std::sync::Mutex::new(CancellationToken::new()),
                shutdown: CancellationToken::new(),
                recovery_gate: TokioMutex::new(()),
                pending: std::sync::atomic::AtomicUsize::new(0),
            }),
        }
    }

    /// Production constructor over an explicit factory (tests and
    /// alternate launchers inject here).
    pub fn with_factory(
        config: WorkspaceConfig,
        factory: Arc<dyn WorkspaceTransportFactory>,
        connected_cli_available: bool,
    ) -> WorkspaceResult<Self> {
        config.validate()?;
        let mut config = config;
        if config.container.is_none() {
            config.container = Some("nod-workspace".to_string());
        }
        Ok(Self::build(config, factory, connected_cli_available, false))
    }

    /// Production constructor from config: `None` config, or a
    /// config without a container name, yields the fail-closed
    /// workspace; a named container uses real `docker exec`.
    pub fn from_config(config: Option<WorkspaceConfig>) -> WorkspaceResult<Self> {
        let Some(config) = config else {
            return Ok(Self::unavailable(
                "workspace container is not configured",
                ".local",
            ));
        };
        config.validate()?;
        if config.container.is_none() {
            let root = config.workspace_root.clone();
            return Ok(Self::unavailable(
                "workspace container is not configured",
                root,
            ));
        }
        Ok(Self::build(
            config,
            Arc::new(DockerExecTransportFactory),
            true,
            false,
        ))
    }

    /// Fail-closed workspace: no spawn, every call `Unavailable`.
    pub fn unavailable(reason: impl Into<String>, workspace_root: impl Into<PathBuf>) -> Self {
        let mut config = WorkspaceConfig::new(workspace_root);
        config.container = None;
        Self::build(
            config,
            Arc::new(FailClosedTransportFactory::new(reason)),
            false,
            true,
        )
    }
}

fn secs_display(ms: u64) -> String {
    if ms.is_multiple_of(1000) {
        format!("{}", ms / 1000)
    } else {
        format!("{}", ms as f64 / 1000.0)
    }
}

impl Inner {
    /// Host driver for one supervised command (upstream
    /// `runSupervisedCommand`): write the request line, stream
    /// frames under the byte cap, cancel via the cancel frame,
    /// require exactly one exit frame and a clean process close.
    async fn run_supervised(
        &self,
        user: &str,
        workdir: &str,
        cmd: RawCommand,
        signals: &[CancellationToken],
    ) -> Result<CommandResult, CommandFailure> {
        if signals.iter().any(|t| t.is_cancelled()) {
            return Err(CommandFailure::Certain(WorkspaceError::cancelled(
                "Task cancelled.",
            )));
        }
        let timeout_ms = cmd.timeout_ms.max(1);
        let max_bytes = cmd.max_bytes.max(1);
        let arg_refs: Vec<&str> = cmd.args.iter().map(String::as_str).collect();
        let request = request_value(
            &arg_refs,
            &cmd.input,
            &cmd.environment,
            timeout_ms,
            max_bytes,
            cmd.cli.as_ref(),
        )
        .and_then(|frame| encode_request(&frame))
        .map_err(CommandFailure::Certain)?;
        let spec = TransportSpec {
            container: self.container.clone(),
            user: user.to_string(),
            workdir: workdir.to_string(),
            program: workspace_command_program().to_string(),
            env: cmd.env.clone(),
        };
        let transport: Arc<dyn WorkspaceTransport> = match self.factory.spawn(&spec).await {
            Ok(transport) => transport,
            Err(err) => {
                return Err(if self.fail_closed {
                    CommandFailure::Certain(err)
                } else {
                    // Upstream: launch failure is uncertain — the
                    // stop-check decides whether anything survived.
                    CommandFailure::Uncertain {
                        message:
                            "The workspace is unavailable. Start its container and restart Nod."
                                .to_string(),
                        user: user.to_string(),
                        env: cmd.env.clone(),
                    }
                });
            }
        };
        let uncertain = |message: String| CommandFailure::Uncertain {
            message,
            user: user.to_string(),
            env: cmd.env.clone(),
        };
        if let Err(err) = transport.send_line(&request).await {
            transport.kill().await;
            return Err(uncertain(format!(
                "The workspace command did not stop safely: its command stream failed ({}).",
                err.detail.as_deref().unwrap_or("write failed")
            )));
        }
        let hard_deadline = std::time::Instant::now()
            + self.config.transport_grace
            + Duration::from_millis(timeout_ms)
            + Duration::from_millis(if cmd.cli.is_some() {
                CLI_INSTALL_TIMEOUT_MS
            } else {
                0
            })
            + Duration::from_secs(1);
        let mut stdout: Vec<u8> = Vec::new();
        let mut stderr: Vec<u8> = Vec::new();
        let mut size: usize = 0;
        let mut response: Option<(i32, Option<ExitReason>)> = None;
        let mut exceeded: Option<ExitReason> = None;
        let mut cancelling = false;
        let mut drain_deadline: Option<std::time::Instant> = None;
        let mut recv = transport.recv_line();
        'drive: loop {
            tokio::select! {
                line = &mut recv => {
                    let line = match line {
                        Ok(Some(line)) => line,
                        Ok(None) => { break 'drive; }
                        Err(err) => {
                            transport.kill().await;
                            let tail = transport.stderr_tail().await;
                            let detail = format!(
                                "its command stream failed ({})",
                                err.detail.as_deref().unwrap_or("read failed")
                            );
                            let detail = if tail.is_empty() { detail } else { format!("{detail} ({tail})") };
                            return Err(uncertain(format!(
                                "The workspace command did not stop safely: {detail}."
                            )));
                        }
                    };
                    if line.len() > MAX_PARTIAL_LINE_BYTES || response.is_some() {
                        transport.kill().await;
                        return Err(uncertain(
                            "The workspace command did not stop safely: its supervisor sent an invalid response.".to_string(),
                        ));
                    }
                    match parse_frame(&line) {
                        None => {
                            transport.kill().await;
                            let tail = transport.stderr_tail().await;
                            let detail = if tail.is_empty() {
                                "its supervisor sent an invalid response".to_string()
                            } else {
                                format!("its supervisor sent an invalid response ({tail})")
                            };
                            return Err(uncertain(format!(
                                "The workspace command did not stop safely: {detail}."
                            )));
                        }
                        Some(SupervisorFrame::Error { reason, detail }) => {
                            transport.kill().await;
                            let detail = if reason == "stop_timeout" {
                                "its command did not stop within 6 seconds after cancellation".to_string()
                            } else {
                                match detail {
                                    Some(token) => format!("its supervisor rejected the command request ({reason}: {token})"),
                                    None => format!("its supervisor rejected the command request ({reason})"),
                                }
                            };
                            return Err(uncertain(format!(
                                "The workspace command did not stop safely: {detail}."
                            )));
                        }
                        Some(SupervisorFrame::Exit { code, reason }) => {
                            response = Some((code, reason));
                        }
                        Some(SupervisorFrame::Stdout(bytes)) => {
                            size += bytes.len();
                            if size > max_bytes {
                                exceeded.get_or_insert(ExitReason::Limit);
                                if !cancelling {
                                    cancelling = true;
                                    drain_deadline = Some(std::time::Instant::now() + self.config.drain_timeout);
                                    let _ = transport.send_line(CANCEL_LINE).await;
                                }
                            } else {
                                if let Some(cb) = &cmd.on_data { cb(&bytes); }
                                stdout.extend_from_slice(&bytes);
                            }
                        }
                        Some(SupervisorFrame::Stderr(bytes)) => {
                            size += bytes.len();
                            if size > max_bytes {
                                exceeded.get_or_insert(ExitReason::Limit);
                                if !cancelling {
                                    cancelling = true;
                                    drain_deadline = Some(std::time::Instant::now() + self.config.drain_timeout);
                                    let _ = transport.send_line(CANCEL_LINE).await;
                                }
                            } else {
                                if let Some(cb) = &cmd.on_data { cb(&bytes); }
                                stderr.extend_from_slice(&bytes);
                            }
                        }
                    }
                    recv = transport.recv_line();
                }
                _ = tokio::time::sleep(Duration::from_millis(25)) => {
                    let now = std::time::Instant::now();
                    if !cancelling {
                        let by_deadline = now >= hard_deadline;
                        if by_deadline || signals.iter().any(|t| t.is_cancelled()) {
                            if by_deadline { exceeded.get_or_insert(ExitReason::Timeout); }
                            cancelling = true;
                            drain_deadline = Some(now + self.config.drain_timeout);
                            if response.is_none() {
                                let _ = transport.send_line(CANCEL_LINE).await;
                            }
                        }
                    } else if drain_deadline.is_some_and(|d| now >= d) {
                        transport.kill().await;
                        let tail = transport.stderr_tail().await;
                        let secs = secs_display(self.config.drain_timeout.as_millis() as u64);
                        let detail = if tail.is_empty() {
                            format!("it did not confirm it stopped within {secs} seconds")
                        } else {
                            format!("it did not confirm it stopped within {secs} seconds ({tail})")
                        };
                        return Err(uncertain(format!(
                            "The workspace command did not stop safely: {detail}."
                        )));
                    }
                }
            }
        }
        let Some((code, response_reason)) = response else {
            transport.kill().await;
            return Err(uncertain(
                "The workspace command did not stop safely: its command stream closed before the command confirmed it finished."
                    .to_string(),
            ));
        };
        let wait_budget = self.config.drain_timeout + Duration::from_secs(5);
        let exit_status = tokio::time::timeout(wait_budget, transport.exit_code()).await;
        match exit_status {
            Ok(Some(0)) => {}
            Ok(other) => {
                let detail = match other {
                    Some(code) => format!("exit code {code}"),
                    None => String::new(),
                };
                let tail = transport.stderr_tail().await;
                let detail = [detail, tail]
                    .into_iter()
                    .filter(|s| !s.is_empty())
                    .collect::<Vec<_>>()
                    .join(": ");
                let detail = if detail.is_empty() {
                    "its command stream closed before the command confirmed it finished".to_string()
                } else {
                    format!(
                        "its command stream closed before the command confirmed it finished ({detail})"
                    )
                };
                return Err(uncertain(format!(
                    "The workspace command did not stop safely: {detail}."
                )));
            }
            Err(_) => {
                transport.kill().await;
                return Err(uncertain(
                    "The workspace command did not stop safely: its command stream closed before the command confirmed it finished."
                        .to_string(),
                ));
            }
        }
        transport.close().await;
        let reason = match response_reason {
            Some(r) if r != ExitReason::Cancelled => Some(r),
            other => exceeded.or(other),
        };
        if signals.iter().any(|t| t.is_cancelled()) || reason == Some(ExitReason::Cancelled) {
            return Err(CommandFailure::Certain(WorkspaceError::cancelled(
                "Task cancelled.",
            )));
        }
        match reason {
            Some(ExitReason::Timeout) => Err(CommandFailure::Certain(WorkspaceError::with_detail(
                WorkspaceErrorCode::Timeout,
                format!(
                    "Workspace command ran longer than its {}-second limit.",
                    secs_display(timeout_ms)
                ),
            ))),
            Some(ExitReason::Install) => Err(CommandFailure::Certain(WorkspaceError::with_detail(
                WorkspaceErrorCode::InstallTimeout,
                format!(
                    "The connected CLI install ran longer than its {}-second limit.",
                    secs_display(CLI_INSTALL_TIMEOUT_MS)
                ),
            ))),
            Some(ExitReason::Limit) => Err(CommandFailure::Certain(WorkspaceError::with_detail(
                WorkspaceErrorCode::OutputLimit,
                format!(
                    "Workspace command output passed its {} limit.",
                    byte_size(max_bytes)
                ),
            ))),
            Some(ExitReason::Connection) => {
                Err(CommandFailure::Certain(WorkspaceError::with_detail(
                    WorkspaceErrorCode::ConnectionClosed,
                    "Workspace command stopped because its connection to Nod closed.",
                )))
            }
            Some(ExitReason::Cancelled) => Err(CommandFailure::Certain(WorkspaceError::cancelled(
                "Task cancelled.",
            ))),
            None => Ok(CommandResult {
                stdout,
                stderr,
                exit_code: code,
            }),
        }
    }
}

fn daemon_unavailable(message: &str) -> bool {
    let lower = message.to_lowercase();
    [
        "cannot connect to the docker daemon",
        "is the docker daemon running",
        "error during connect",
        "write eof",
        "connection refused",
        "is not running",
        "no such container",
        "is restarting",
    ]
    .iter()
    .any(|needle| lower.contains(needle))
}

impl Inner {
    async fn ready_gate(&self, signal: &CancellationToken) -> WorkspaceResult<()> {
        if let Some(ready) = &self.config.daemon_ready {
            ready.ready(signal.clone()).await.map_err(|err| {
                let fallback = err.to_string();
                WorkspaceError::with_detail(
                    WorkspaceErrorCode::Failed,
                    err.detail.unwrap_or(fallback),
                )
            })?;
        }
        Ok(())
    }

    /// Supervision wrapper (upstream `supervise`/`recover`): wait
    /// out any in-flight recovery, refuse when disposed/latched,
    /// run under lifecycle+caller signals, and on uncertain
    /// failure run recovery before deciding the error text.
    async fn supervise(
        &self,
        user: &str,
        workdir: &str,
        cmd: RawCommand,
        base_signals: Vec<CancellationToken>,
    ) -> WorkspaceResult<CommandResult> {
        {
            // Briefly taking the gate waits out an in-flight
            // recovery (upstream `while (recovery) await recovery`).
            let _gate = self.recovery_gate.lock().await;
        }
        {
            let state = self.state.lock().expect("workspace supervision lock");
            if state.disposed {
                return Err(WorkspaceError::not_run(
                    WorkspaceErrorCode::Failed,
                    "The workspace is unavailable. Restart Nod before continuing.",
                ));
            }
            if let Some(message) = &state.unavailable {
                return Err(WorkspaceError::not_run(
                    WorkspaceErrorCode::Failed,
                    message.clone(),
                ));
            }
        }
        let mut signals = base_signals;
        signals.push(self.lifecycle_token());
        self.pending
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let result = self.run_supervised(user, workdir, cmd, &signals).await;
        self.pending
            .fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
        match result {
            Ok(ok) => Ok(ok),
            Err(CommandFailure::Certain(err)) => Err(err),
            Err(CommandFailure::Uncertain { message, user, env }) => {
                match self.recover(message.clone(), &user, &env).await {
                    Some(latch) => Err(WorkspaceError {
                        code: WorkspaceErrorCode::Uncertain,
                        detail: Some(latch),
                        not_run: false,
                        uncertain: true,
                    }),
                    None => Err(WorkspaceError {
                        code: WorkspaceErrorCode::Uncertain,
                        detail: Some(format!(
                            "{message} Its processes are confirmed stopped and its result is unknown. The workspace is available."
                        )),
                        not_run: false,
                        uncertain: true,
                    }),
                }
            }
        }
    }

    /// Recovery (upstream `recover`): abort the lifecycle, drain
    /// pending operations, run the stop-check, then either install
    /// a fresh lifecycle or latch unavailable forever.
    async fn recover(&self, message: String, user: &str, env: &[String]) -> Option<String> {
        let _gate = self.recovery_gate.lock().await;
        if let Some(existing) = self
            .state
            .lock()
            .expect("workspace supervision lock")
            .unavailable
            .clone()
        {
            return Some(existing);
        }
        self.lifecycle_token().cancel();
        while self.pending.load(std::sync::atomic::Ordering::SeqCst) > 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        match self.stop_check_with_retry(user, env).await {
            Ok(()) => {
                *self.lifecycle.lock().expect("workspace lifecycle lock") =
                    CancellationToken::new();
                None
            }
            Err(cause) => {
                let latch = format!(
                    "{message} Nod could not confirm that its processes stopped: {cause} Restart Nod before continuing."
                );
                self.state
                    .lock()
                    .expect("workspace supervision lock")
                    .unavailable = Some(latch.clone());
                Some(latch)
            }
        }
    }

    async fn stop_check_with_retry(&self, user: &str, env: &[String]) -> Result<(), String> {
        let deadline = std::time::Instant::now() + self.config.recovery_timeout;
        let mut wait = self.config.recovery_interval;
        loop {
            match self.run_stop_check(user, env).await {
                Ok(()) => return Ok(()),
                Err(cause) => {
                    if self.shutdown.is_cancelled()
                        || std::time::Instant::now() >= deadline
                        || !daemon_unavailable(&cause)
                    {
                        return Err(cause);
                    }
                    if let Some(ready) = &self.config.daemon_ready
                        && let Err(err) = ready.ready(self.shutdown.clone()).await
                    {
                        let fallback = err.to_string();
                        return Err(err.detail.unwrap_or(fallback));
                    }
                    let remaining = deadline.saturating_duration_since(std::time::Instant::now());
                    let sleep_for = wait.min(remaining);
                    if !sleep_for.is_zero() {
                        tokio::select! {
                            _ = tokio::time::sleep(sleep_for) => {}
                            _ = self.shutdown.cancelled() => {
                                return Err(cause);
                            }
                        }
                    }
                    let cap = self.config.recovery_interval.max(Duration::from_secs(1));
                    wait = (wait * 2).min(cap);
                }
            }
        }
    }

    async fn run_stop_check(&self, user: &str, env: &[String]) -> Result<(), String> {
        let cmd = RawCommand {
            args: vec![
                "/usr/bin/python3".to_string(),
                "-I".to_string(),
                "-c".to_string(),
                COMMAND_STOP_PROGRAM.to_string(),
                "/proc".to_string(),
            ],
            input: String::new(),
            environment: BTreeMap::new(),
            cli: None,
            env: env.to_vec(),
            timeout_ms: 30_000,
            max_bytes: 4096,
            on_data: None,
        };
        match self
            .run_supervised(user, "/var/tmp", cmd, std::slice::from_ref(&self.shutdown))
            .await
        {
            Ok(result) if result.exit_code == 0 => Ok(()),
            Ok(result) => {
                let text = String::from_utf8_lossy(&result.stderr).trim().to_string();
                Err(if text.is_empty() {
                    format!("The process check exited with code {}.", result.exit_code)
                } else {
                    text
                })
            }
            Err(CommandFailure::Certain(err)) => {
                let fallback = err.to_string();
                Err(err.detail.unwrap_or(fallback))
            }
            Err(CommandFailure::Uncertain { message, .. }) => Err(message),
        }
    }

    /// Artifact helper runner (upstream `helper`): JSON request on
    /// stdin to a container Python program; non-zero exit maps the
    /// stderr token through `artifact_failure`.
    async fn helper(
        &self,
        thread_id: &str,
        program: &str,
        request: Value,
        max_bytes: usize,
        signal: CancellationToken,
    ) -> WorkspaceResult<CommandResult> {
        self.ready_gate(&signal).await?;
        let workdir = container_workspace_path(thread_id)?;
        let input = serde_json::to_string(&request).map_err(|err| {
            WorkspaceError::with_detail(
                WorkspaceErrorCode::Failed,
                format!("artifact request serialization failed: {err}"),
            )
        })?;
        let cmd = RawCommand {
            args: vec![
                "/usr/bin/python3".to_string(),
                "-I".to_string(),
                "-c".to_string(),
                program.to_string(),
            ],
            input,
            environment: BTreeMap::new(),
            cli: None,
            env: Vec::new(),
            timeout_ms: WORKSPACE_DEFAULT_TIMEOUT_MS,
            max_bytes,
            on_data: None,
        };
        let result = self.supervise("node", &workdir, cmd, vec![signal]).await?;
        if result.exit_code != 0 {
            let token = String::from_utf8_lossy(&result.stderr).trim().to_string();
            return Err(artifact_failure(&token));
        }
        Ok(result)
    }

    async fn read_artifact_inner(
        &self,
        thread_id: &str,
        path: &str,
        max_bytes: usize,
        signal: CancellationToken,
    ) -> WorkspaceResult<Vec<u8>> {
        if !valid_thread_id(thread_id) {
            return Err(WorkspaceError::not_run(
                WorkspaceErrorCode::InvalidThread,
                "Invalid thread identifier.",
            ));
        }
        if max_bytes < 1 {
            return Err(WorkspaceError::not_run(
                WorkspaceErrorCode::Failed,
                "The artifact size limit is invalid.",
            ));
        }
        let base = container_workspace_path(thread_id)?;
        let target = workspace_relative(thread_id, path)?;
        let mut chunks: Vec<Vec<u8>> = Vec::new();
        let mut identity: Option<String> = None;
        let mut offset: usize = 0;
        let mut size: usize;
        loop {
            let request = json!({
                "base": base,
                "path": target,
                "maxBytes": max_bytes,
                "offset": offset,
                "identity": identity,
            });
            let result = self
                .helper(
                    thread_id,
                    ARTIFACT_READ_PROGRAM,
                    request,
                    ARTIFACT_CHUNK_BYTES + 1024,
                    signal.clone(),
                )
                .await?;
            let stdout = &result.stdout;
            let Some(newline) = stdout.iter().position(|b| *b == 10) else {
                return Err(WorkspaceError::with_detail(
                    WorkspaceErrorCode::Changed,
                    "The workspace file changed while it was read.",
                ));
            };
            if newline > 1024 {
                return Err(WorkspaceError::with_detail(
                    WorkspaceErrorCode::Changed,
                    "The workspace file changed while it was read.",
                ));
            }
            let header = String::from_utf8_lossy(&stdout[..newline]).to_string();
            size = check_identity_header(&header, identity.as_deref(), max_bytes)?;
            identity = Some(header);
            if offset > size {
                return Err(WorkspaceError::with_detail(
                    WorkspaceErrorCode::Failed,
                    "The workspace file operation failed.",
                ));
            }
            let data = &stdout[newline + 1..];
            let allowed = ARTIFACT_CHUNK_BYTES
                .min(size - offset)
                .min(max_bytes - offset);
            if data.len() > allowed || (data.is_empty() && offset < size) {
                return Err(WorkspaceError::with_detail(
                    WorkspaceErrorCode::Failed,
                    "The workspace file operation failed.",
                ));
            }
            chunks.push(data.to_vec());
            offset += data.len();
            if offset >= size {
                break;
            }
        }
        if offset != size {
            return Err(WorkspaceError::with_detail(
                WorkspaceErrorCode::Failed,
                "The workspace file operation failed.",
            ));
        }
        Ok(chunks.concat())
    }

    async fn write_artifact_inner(
        &self,
        thread_id: &str,
        path: &str,
        bytes: &[u8],
        signal: CancellationToken,
    ) -> WorkspaceResult<()> {
        if !valid_thread_id(thread_id) {
            return Err(WorkspaceError::not_run(
                WorkspaceErrorCode::InvalidThread,
                "Invalid thread identifier.",
            ));
        }
        if bytes.is_empty() {
            return Err(WorkspaceError::not_run(
                WorkspaceErrorCode::InvalidPath,
                "A file needs at least one byte.",
            ));
        }
        let base = container_workspace_path(thread_id)?;
        let target = workspace_relative(thread_id, path)?;
        let temporary = format!(".nod-upload-{}", Uuid::new_v4());
        let mut offset: usize = 0;
        let attempt: WorkspaceResult<()> = async {
            loop {
                let end = (offset + ARTIFACT_WRITE_CHUNK_BYTES).min(bytes.len());
                let chunk = &bytes[offset..end];
                let request = json!({
                    "base": base,
                    "path": target,
                    "temporary": temporary,
                    "offset": offset,
                    "data": B64.encode(chunk),
                    "done": end == bytes.len(),
                });
                self.helper(
                    thread_id,
                    ARTIFACT_WRITE_PROGRAM,
                    request,
                    1024,
                    signal.clone(),
                )
                .await?;
                offset = end;
                if end >= bytes.len() {
                    break;
                }
            }
            WorkspaceResult::Ok(())
        }
        .await;
        if let Err(err) = attempt {
            let cleanup = json!({
                "base": base,
                "path": target,
                "temporary": temporary,
                "remove": true,
            });
            let _ = self
                .helper(
                    thread_id,
                    ARTIFACT_WRITE_PROGRAM,
                    cleanup,
                    1024,
                    CancellationToken::new(),
                )
                .await;
            return Err(err);
        }
        Ok(())
    }
}

/// Session shell argv (upstream `exec`): bash with the fixed
/// system PATH prefix, script appended verbatim.
fn shell_args(script: &str) -> Vec<String> {
    vec![
        "/bin/bash".to_string(),
        "--noprofile".to_string(),
        "--norc".to_string(),
        "-p".to_string(),
        "-c".to_string(),
        format!(
            "nod_workspace_path=$PATH\nexport PATH='/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin'\n{script}"
        ),
    ]
}

/// Connected-CLI host precheck (fail-closed before spawn; the
/// supervisor re-validates in-container): id is `[0-9a-f-]{36}`,
/// command is `[A-Za-z][A-Za-z0-9_-]{0,63}`, argv has no NUL, and
/// the vault environment is present with valid names/values.
fn validate_connected_cli_host(
    cli: &ConnectedCli,
    args: &[String],
    environment: &BTreeMap<String, String>,
) -> WorkspaceResult<()> {
    let invalid = |detail: &str| {
        WorkspaceError::not_run(WorkspaceErrorCode::InvalidRequest, detail.to_string())
    };
    if cli.id.len() != 36 || !cli.id.chars().all(|c| c.is_ascii_hexdigit() || c == '-') {
        return Err(invalid("invalid connected CLI id"));
    }
    let command_ok = !cli.command.is_empty()
        && cli.command.len() <= 64
        && cli
            .command
            .chars()
            .next()
            .is_some_and(|c| c.is_ascii_alphabetic())
        && cli
            .command
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-');
    if !command_ok {
        return Err(invalid("invalid connected CLI command"));
    }
    if args.iter().any(|arg| arg.contains('\0')) {
        return Err(invalid("invalid connected CLI arguments"));
    }
    if environment.is_empty()
        || !environment
            .iter()
            .all(|(k, v)| valid_environment_name(k) && !v.is_empty() && !v.contains('\0'))
    {
        return Err(invalid("invalid connected CLI environment"));
    }
    Ok(())
}

type PrepareCell = std::sync::Mutex<Option<Arc<tokio::sync::OnceCell<Result<(), String>>>>>;

struct DockerWorkspaceSession {
    inner: Arc<Inner>,
    thread_id: String,
    path: String,
    open_signal: CancellationToken,
    /// Owning bot for bot sessions (upstream `input.bot`):
    /// exec runs as `<uid>:1003` in `bots/<botId>/` with the
    /// isolated-home env; `None` keeps the shared `node` shape.
    bot: Option<BotAccount>,
    /// Memoized folder preparation (upstream `ready` promise):
    /// the in-flight cell is shared by concurrent first execs
    /// and cleared on failure so the next exec retries.
    prepare_cell: PrepareCell,
}

impl DockerWorkspaceSession {
    fn bot_env(&self) -> Vec<String> {
        match self.bot {
            Some(bot) => match bot_home(&self.thread_id, bot) {
                Ok(home) => bot_environment(&home),
                Err(_) => Vec::new(),
            },
            None => Vec::new(),
        }
    }

    fn exec_user(&self) -> String {
        match self.bot {
            Some(bot) => bot_user(bot),
            None => "node".to_string(),
        }
    }

    /// One prepare step as `node` or as the bot (upstream
    /// `step`): a non-zero exit fails the whole preparation
    /// with the stderr tail, never a half-prepared folder.
    async fn prepare_step(&self, script: String, as_bot: bool) -> Result<(), String> {
        let (user, env) = if as_bot {
            (self.exec_user(), self.bot_env())
        } else {
            ("node".to_string(), Vec::new())
        };
        let root = container_workspace_path(&self.thread_id).map_err(|error| error.to_string())?;
        let cmd = RawCommand {
            args: vec!["/bin/sh".to_string(), "-c".to_string(), script],
            input: String::new(),
            environment: BTreeMap::new(),
            cli: None,
            env,
            timeout_ms: 30_000,
            max_bytes: WORKSPACE_DEFAULT_MAX_BYTES,
            on_data: None,
        };
        let result = self
            .inner
            .supervise(&user, &root, cmd, vec![self.open_signal.clone()])
            .await
            .map_err(|error| error.to_string())?;
        if result.exit_code != 0 {
            let stderr = String::from_utf8_lossy(&result.stderr).trim().to_string();
            return Err(format!(
                "The bot folders could not be prepared: {}",
                if stderr.is_empty() {
                    format!("exit code {}", result.exit_code)
                } else {
                    stderr
                }
            ));
        }
        Ok(())
    }

    /// Prepare the shared/team layout (upstream `prepare`):
    /// thread root `755`, `team/` + `bots/` `1777` (sticky,
    /// group-writable), any foreign-owned bot folder or team
    /// note moved aside as `.taken-*` under a node-owned
    /// `700` `.nod-quarantine/` at the thread root, then the
    /// bot's own folder home with the `team/` symlink —
    /// verified owned by the bot uid before linking.
    /// Divergence from upstream (deliberately narrow): the
    /// bot folder is pinned `755` and `.home` is pinned `700`
    /// bot-owned, so the bot's private home is unreadable by
    /// every other uid while the folder root outside `.home`
    /// stays the documented shared sync area (team notes and
    /// staged attachments under the thread root keep their
    /// `1777`/`755`/`644` readability). Quarantined
    /// `.taken-*` entries keep their original modes, so the
    /// `700` node-owned ancestor — not a `chmod` the node
    /// step cannot perform on a foreign-owned entry — is
    /// what makes them unreadable by bot uids; the node
    /// owner retains recovery access.
    async fn prepare_inner(&self) -> Result<(), String> {
        let Some(bot) = self.bot else {
            return Ok(());
        };
        let root = container_workspace_path(&self.thread_id).map_err(|error| error.to_string())?;
        let path = self.path.clone();
        self.prepare_step(
            format!(
                "chmod 755 {root} && mkdir -p {root}/team {root}/bots && chmod 1777 {root}/team {root}/bots && mkdir -p {root}/.nod-quarantine && chmod 700 {root}/.nod-quarantine && cd {root} && for p in bots/{bot_id} team/{bot_id}.md; do if [ -e \"$p\" ] || [ -L \"$p\" ]; then [ \"$(stat -c %u \"$p\")\" = {uid} ] || mv -- \"$p\" \"{root}/.nod-quarantine/.taken-$(date +%s%N)-$(basename \"$p\")\"; fi; done",
                bot_id = bot.id,
                uid = bot.uid,
            ),
            false,
        )
        .await?;
        self.prepare_step(
            format!(
                "mkdir -p {path}/.home && chmod 700 {path}/.home && chmod 755 {path} && [ \"$(stat -c %u {path})\" = \"$(id -u)\" ] && ln -sfn ../../team {path}/team"
            ),
            true,
        )
        .await
    }

    async fn prepare(&self) -> WorkspaceResult<()> {
        if self.bot.is_none() {
            return Ok(());
        }
        let cell = {
            let mut guard = self.prepare_cell.lock().expect("bot prepare cell lock");
            guard
                .get_or_insert_with(|| Arc::new(tokio::sync::OnceCell::new()))
                .clone()
        };
        let result = cell
            .get_or_init(|| async { self.prepare_inner().await })
            .await;
        match result {
            Ok(()) => Ok(()),
            Err(detail) => {
                let mut guard = self.prepare_cell.lock().expect("bot prepare cell lock");
                if guard
                    .as_ref()
                    .is_some_and(|current| Arc::ptr_eq(current, &cell))
                {
                    *guard = None;
                }
                Err(WorkspaceError::with_detail(
                    WorkspaceErrorCode::Failed,
                    detail.clone(),
                ))
            }
        }
    }
}

#[async_trait]
impl WorkspaceSession for DockerWorkspaceSession {
    fn path(&self) -> &str {
        &self.path
    }

    fn instructions(&self) -> &str {
        &self.inner.config.instructions
    }

    fn available(&self) -> bool {
        self.inner.available()
    }

    async fn exec(
        &self,
        script: &str,
        options: &WorkspaceExecOptions,
        signal: CancellationToken,
    ) -> WorkspaceResult<WorkspaceExecResult> {
        self.inner.ready_gate(&signal).await?;
        // Bot sessions prepare their folders on first exec
        // (upstream memoized `prepare()`), then run as the bot
        // uid with the isolated-home env in the bot folder.
        self.prepare().await?;
        let timeout_ms = options
            .timeout_ms
            .unwrap_or(WORKSPACE_DEFAULT_TIMEOUT_MS)
            .max(WORKSPACE_MIN_TIMEOUT_MS);
        let cmd = RawCommand {
            args: shell_args(script),
            input: options.input.clone().unwrap_or_default(),
            environment: BTreeMap::new(),
            cli: None,
            env: self.bot_env(),
            timeout_ms,
            max_bytes: options.max_bytes.unwrap_or(WORKSPACE_DEFAULT_MAX_BYTES),
            on_data: options.on_data.clone(),
        };
        let user = self.exec_user();
        // Upstream launcher parity: bot commands also launch
        // with the THREAD root as workdir (the session path is
        // the bot folder for confined absolute paths and the
        // approvals `cd` default); the self-host docker proxy
        // allowlists exactly root-or-/var/tmp for bot users.
        let workdir = if self.bot.is_some() {
            container_workspace_path(&self.thread_id)?
        } else {
            self.path.clone()
        };
        let result = self
            .inner
            .supervise(&user, &workdir, cmd, vec![signal, self.open_signal.clone()])
            .await?;
        Ok(WorkspaceExecResult {
            exit_code: result.exit_code,
            stdout: result.stdout,
            stderr: result.stderr,
        })
    }

    async fn run_connected_cli(
        &self,
        cli: &ConnectedCli,
        args: &[String],
        environment: &BTreeMap<String, String>,
        timeout_seconds: Option<u64>,
        signal: CancellationToken,
    ) -> WorkspaceResult<ConnectedCliResult> {
        if !self.inner.connected_cli {
            return Err(WorkspaceError::unavailable(
                "connected CLIs are not available in this workspace",
            ));
        }
        validate_connected_cli_host(cli, args, environment)?;
        self.inner.ready_gate(&signal).await?;
        let seconds = timeout_seconds.unwrap_or(CONNECTED_CLI_DEFAULT_TIMEOUT_SECONDS);
        let timeout_ms = seconds.max(1).saturating_mul(1000);
        let user = format!("{}:1002", connected_user(&cli.id));
        let cmd = RawCommand {
            args: args.to_vec(),
            input: String::new(),
            environment: environment.clone(),
            cli: Some(cli.clone()),
            env: Vec::new(),
            timeout_ms,
            max_bytes: WORKSPACE_DEFAULT_MAX_BYTES,
            on_data: None,
        };
        let result = self
            .inner
            .supervise(
                &user,
                "/var/tmp",
                cmd,
                vec![signal, self.open_signal.clone()],
            )
            .await?;
        let stdout = String::from_utf8_lossy(&result.stdout).to_string();
        let stderr = String::from_utf8_lossy(&result.stderr).to_string();
        Ok(ConnectedCliResult {
            exit_code: result.exit_code,
            output: format!("{stdout}{stderr}"),
            stdout: Some(stdout),
            stderr: Some(stderr),
        })
    }
}

/// Create the thread's folder on the host side of the workspace mount
/// (`<workspace_root>/<threadId>`, owner-only), like upstream's
/// runtime does before every turn (`mkdir(workspacePath, {recursive:
/// true, mode: 0o700})`). Every command runs with `--workdir
/// /workspace/<threadId>`, and docker refuses to start a process in a
/// folder that does not exist, so without this the first command of a
/// new thread failed as an invalid supervisor response.
async fn ensure_thread_folder(path: &Path) -> WorkspaceResult<()> {
    let mut builder = tokio::fs::DirBuilder::new();
    builder.recursive(true);
    #[cfg(unix)]
    builder.mode(0o700);
    builder.create(path).await.map_err(|error| {
        WorkspaceError::not_run(
            WorkspaceErrorCode::Failed,
            format!("The task workspace folder could not be created ({error})."),
        )
    })
}

#[async_trait]
impl Workspace for DockerWorkspace {
    fn connected_cli_available(&self) -> bool {
        self.inner.connected_cli
    }

    fn available(&self) -> bool {
        self.inner.available()
    }

    async fn open(
        &self,
        thread_id: &str,
        workspace_path: &Path,
        signal: CancellationToken,
    ) -> WorkspaceResult<Arc<dyn WorkspaceSession>> {
        if !valid_thread_id(thread_id) {
            return Err(WorkspaceError::not_run(
                WorkspaceErrorCode::InvalidThread,
                "Invalid thread identifier.",
            ));
        }
        let expected = absolutize_lexical(&self.inner.config.workspace_root.join(thread_id));
        if absolutize_lexical(workspace_path) != expected {
            return Err(WorkspaceError::not_run(
                WorkspaceErrorCode::Failed,
                "The task workspace does not match its configured root.",
            ));
        }
        ensure_thread_folder(&expected).await?;
        Ok(Arc::new(DockerWorkspaceSession {
            inner: Arc::clone(&self.inner),
            thread_id: thread_id.to_string(),
            path: container_workspace_path(thread_id)?,
            open_signal: signal,
            bot: None,
            prepare_cell: std::sync::Mutex::new(None),
        }))
    }

    async fn open_bot(
        &self,
        thread_id: &str,
        workspace_path: &Path,
        signal: CancellationToken,
        bot: Option<BotAccount>,
    ) -> WorkspaceResult<Arc<dyn WorkspaceSession>> {
        let Some(bot) = bot else {
            return self.open(thread_id, workspace_path, signal).await;
        };
        if !valid_thread_id(thread_id) {
            return Err(WorkspaceError::not_run(
                WorkspaceErrorCode::InvalidThread,
                "Invalid thread identifier.",
            ));
        }
        let bot = bot.validate()?;
        let expected = absolutize_lexical(&self.inner.config.workspace_root.join(thread_id));
        if absolutize_lexical(workspace_path) != expected {
            return Err(WorkspaceError::not_run(
                WorkspaceErrorCode::Failed,
                "The task workspace does not match its configured root.",
            ));
        }
        ensure_thread_folder(&expected).await?;
        Ok(Arc::new(DockerWorkspaceSession {
            inner: Arc::clone(&self.inner),
            thread_id: thread_id.to_string(),
            path: bot_workspace_path(thread_id, bot)?,
            open_signal: signal,
            bot: Some(bot),
            prepare_cell: std::sync::Mutex::new(None),
        }))
    }

    async fn retire_bot(
        &self,
        thread_id: &str,
        bot: BotAccount,
        signal: CancellationToken,
    ) -> WorkspaceResult<()> {
        if !valid_thread_id(thread_id) {
            return Err(WorkspaceError::not_run(
                WorkspaceErrorCode::InvalidThread,
                "Invalid thread identifier.",
            ));
        }
        let bot = bot.validate()?;
        self.inner.ready_gate(&signal).await?;
        // Upstream `retireWorkspaceBot`: stop the bot user's
        // processes first (stop-check as `<uid>:1003` with the
        // bot env), then remove the team note as `node`.
        let home = bot_home(thread_id, bot)?;
        let env = bot_environment(&home);
        self.inner
            .run_stop_check(&bot_user(bot), &env)
            .await
            .map_err(|cause| WorkspaceError::with_detail(WorkspaceErrorCode::Failed, cause))?;
        let note = format!("/workspace/{thread_id}/team/{}.md", bot.id);
        let cmd = RawCommand {
            args: vec![
                "/bin/rm".to_string(),
                "-f".to_string(),
                "--".to_string(),
                note,
            ],
            input: String::new(),
            environment: BTreeMap::new(),
            cli: None,
            env: Vec::new(),
            timeout_ms: 30_000,
            max_bytes: 4096,
            on_data: None,
        };
        let result = self
            .inner
            .supervise("node", "/var/tmp", cmd, vec![signal])
            .await?;
        if result.exit_code != 0 {
            let stderr = String::from_utf8_lossy(&result.stderr).trim().to_string();
            return Err(WorkspaceError::with_detail(
                WorkspaceErrorCode::Failed,
                format!(
                    "The bot's team note could not be removed: {}",
                    if stderr.is_empty() {
                        format!("exit code {}", result.exit_code)
                    } else {
                        stderr
                    }
                ),
            ));
        }
        Ok(())
    }

    async fn read_artifact(
        &self,
        thread_id: &str,
        path: &str,
        max_bytes: usize,
        _purpose: Option<ArtifactPurpose>,
        signal: CancellationToken,
    ) -> WorkspaceResult<Vec<u8>> {
        self.inner
            .read_artifact_inner(thread_id, path, max_bytes, signal)
            .await
    }

    async fn write_artifact(
        &self,
        thread_id: &str,
        path: &str,
        bytes: &[u8],
        signal: CancellationToken,
    ) -> WorkspaceResult<()> {
        self.inner
            .write_artifact_inner(thread_id, path, bytes, signal)
            .await
    }

    async fn dispose(&self, _signal: CancellationToken) -> WorkspaceResult<()> {
        {
            let mut state = self.inner.state.lock().expect("workspace supervision lock");
            state.disposed = true;
        }
        self.inner.shutdown.cancel();
        self.inner.lifecycle_token().cancel();
        while self.inner.pending.load(std::sync::atomic::Ordering::SeqCst) > 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use nod_ports::computer::CliSource;
    use std::collections::VecDeque;

    /// Scripted per-command transport: records sent lines, answers
    /// from a queued frame list, optionally hangs receives until a
    /// cancel frame arrives (supervisor-like), and reports a
    /// scripted process exit code.
    struct FakeTransport {
        sent: std::sync::Mutex<Vec<String>>,
        queue: std::sync::Mutex<VecDeque<String>>,
        hang_until_cancel: std::sync::atomic::AtomicBool,
        cancel_seen: std::sync::atomic::AtomicBool,
        exit_code: Option<i32>,
    }

    impl FakeTransport {
        fn new(lines: Vec<String>) -> Arc<Self> {
            Arc::new(Self {
                sent: std::sync::Mutex::new(Vec::new()),
                queue: std::sync::Mutex::new(lines.into()),
                hang_until_cancel: std::sync::atomic::AtomicBool::new(false),
                cancel_seen: std::sync::atomic::AtomicBool::new(false),
                exit_code: Some(0),
            })
        }

        fn hanging(lines: Vec<String>) -> Arc<Self> {
            let fake = Self::new(lines);
            fake.hang_until_cancel
                .store(true, std::sync::atomic::Ordering::SeqCst);
            fake
        }

        fn sent_json(&self) -> Vec<Value> {
            self.sent
                .lock()
                .unwrap()
                .iter()
                .map(|line| serde_json::from_str(line).unwrap())
                .collect()
        }

        fn sent_contains_cancel(&self) -> bool {
            self.sent
                .lock()
                .unwrap()
                .iter()
                .any(|l| l.contains("cancel"))
        }
    }

    #[async_trait]
    impl WorkspaceTransport for FakeTransport {
        async fn send_line(&self, line: &str) -> WorkspaceResult<()> {
            if line.contains("cancel") {
                self.cancel_seen
                    .store(true, std::sync::atomic::Ordering::SeqCst);
            }
            self.sent.lock().unwrap().push(line.to_string());
            Ok(())
        }

        async fn recv_line(&self) -> WorkspaceResult<Option<String>> {
            if self
                .hang_until_cancel
                .swap(false, std::sync::atomic::Ordering::SeqCst)
            {
                while !self.cancel_seen.load(std::sync::atomic::Ordering::SeqCst) {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }
            Ok(self.queue.lock().unwrap().pop_front())
        }

        async fn kill(&self) {}

        async fn exit_code(&self) -> Option<i32> {
            self.exit_code
        }
    }

    struct FakeFactory {
        scripts: std::sync::Mutex<VecDeque<Arc<FakeTransport>>>,
        spawned: std::sync::Mutex<Vec<TransportSpec>>,
    }

    #[async_trait]
    impl WorkspaceTransportFactory for FakeFactory {
        async fn spawn(
            &self,
            spec: &TransportSpec,
        ) -> WorkspaceResult<Arc<dyn WorkspaceTransport>> {
            self.spawned.lock().unwrap().push(spec.clone());
            let fake = self
                .scripts
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or_else(|| FakeTransport::new(vec![]));
            let transport: Arc<dyn WorkspaceTransport> = fake;
            Ok(transport)
        }
    }

    fn out_frame(kind: &str, data: &[u8]) -> String {
        json!({ "type": kind, "data": B64.encode(data) }).to_string()
    }

    fn exit_frame(code: i32, reason: Option<&str>) -> String {
        json!({ "type": "exit", "code": code, "reason": reason }).to_string()
    }

    fn test_workspace(scripts: Vec<Arc<FakeTransport>>) -> (DockerWorkspace, Arc<FakeFactory>) {
        let factory = Arc::new(FakeFactory {
            scripts: std::sync::Mutex::new(scripts.into()),
            spawned: std::sync::Mutex::new(Vec::new()),
        });
        let mut config = WorkspaceConfig::new("/tmp/nod-ws-root");
        config.container = Some("nod-workspace".to_string());
        config.drain_timeout = Duration::from_millis(500);
        config.recovery_timeout = Duration::from_secs(2);
        let workspace = DockerWorkspace::with_factory(config, factory.clone(), true).unwrap();
        (workspace, factory)
    }

    async fn open_session(workspace: &DockerWorkspace) -> Arc<dyn WorkspaceSession> {
        workspace
            .open(
                "t1",
                Path::new("/tmp/nod-ws-root/t1"),
                CancellationToken::new(),
            )
            .await
            .unwrap()
    }

    fn token() -> CancellationToken {
        CancellationToken::new()
    }

    #[tokio::test]
    async fn exec_roundtrip_streams_and_collects() {
        let fake = FakeTransport::new(vec![
            out_frame("stdout", b"hello "),
            out_frame("stderr", b"oops"),
            exit_frame(3, None),
        ]);
        let (workspace, factory) = test_workspace(vec![fake.clone()]);
        let session = open_session(&workspace).await;
        assert_eq!(session.path(), "/workspace/t1");
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen2 = Arc::clone(&seen);
        let options = WorkspaceExecOptions {
            on_data: Some(Arc::new(move |bytes: &[u8]| {
                seen2.lock().unwrap().extend_from_slice(bytes);
            })),
            ..WorkspaceExecOptions::default()
        };
        let result = session.exec("echo hi", &options, token()).await.unwrap();
        assert_eq!(result.exit_code, 3);
        assert_eq!(result.stdout, b"hello ");
        assert_eq!(result.stderr, b"oops");
        assert_eq!(*seen.lock().unwrap(), b"hello oops");
        let specs = factory.spawned.lock().unwrap();
        assert_eq!(specs[0].user, "node");
        assert_eq!(specs[0].workdir, "/workspace/t1");
        let sent = fake.sent_json();
        assert_eq!(sent[0]["args"][0], "/bin/bash");
        assert_eq!(sent[0]["timeoutMs"], 600_000);
        assert!(sent[0]["args"][5].as_str().unwrap().contains("echo hi"));
    }

    #[tokio::test]
    async fn byte_cap_cancels_with_output_limit() {
        let fake = FakeTransport::new(vec![
            out_frame("stdout", b"0123456789"),
            exit_frame(-15, Some("cancelled")),
        ]);
        let (workspace, _factory) = test_workspace(vec![fake.clone()]);
        let session = open_session(&workspace).await;
        let options = WorkspaceExecOptions {
            max_bytes: Some(4),
            ..WorkspaceExecOptions::default()
        };
        let err = session.exec("big", &options, token()).await.unwrap_err();
        assert_eq!(err.code, WorkspaceErrorCode::OutputLimit);
        assert!(fake.sent_contains_cancel());
    }

    #[tokio::test]
    async fn caller_cancel_sends_cancel_frame() {
        let fake = FakeTransport::hanging(vec![exit_frame(-15, Some("cancelled"))]);
        let (workspace, _factory) = test_workspace(vec![fake.clone()]);
        let session = open_session(&workspace).await;
        let cancel = token();
        let task = {
            let session = Arc::clone(&session);
            let cancel = cancel.clone();
            let options = WorkspaceExecOptions::default();
            tokio::spawn(async move { session.exec("sleep 30", &options, cancel).await })
        };
        tokio::time::sleep(Duration::from_millis(120)).await;
        cancel.cancel();
        let err = task.await.unwrap().unwrap_err();
        assert_eq!(err.code, WorkspaceErrorCode::Cancelled);
        assert!(fake.sent_contains_cancel());
    }

    #[tokio::test]
    async fn hard_timeout_maps_to_timeout_error() {
        let fake = FakeTransport::hanging(vec![exit_frame(-15, Some("timeout"))]);
        let (workspace, _factory) = test_workspace(vec![fake.clone()]);
        let session = open_session(&workspace).await;
        let options = WorkspaceExecOptions {
            timeout_ms: Some(1000),
            ..WorkspaceExecOptions::default()
        };
        let err = session
            .exec("sleep 30", &options, token())
            .await
            .unwrap_err();
        assert_eq!(err.code, WorkspaceErrorCode::Timeout);
        assert!(
            err.detail
                .as_deref()
                .unwrap_or("")
                .contains("1-second limit")
        );
        assert!(fake.sent_contains_cancel());
    }

    #[tokio::test]
    async fn unprovable_death_recovers_via_stop_check() {
        let eof_fake = FakeTransport::new(vec![]);
        let stop_fake = FakeTransport::new(vec![exit_frame(0, None)]);
        let ok_fake = FakeTransport::new(vec![exit_frame(0, None)]);
        let (workspace, factory) = test_workspace(vec![eof_fake, stop_fake.clone(), ok_fake]);
        let session = open_session(&workspace).await;
        let err = session
            .exec("boom", &WorkspaceExecOptions::default(), token())
            .await
            .unwrap_err();
        assert!(err.uncertain);
        assert!(
            err.detail
                .as_deref()
                .unwrap_or("")
                .contains("confirmed stopped")
        );
        {
            let specs = factory.spawned.lock().unwrap();
            assert_eq!(specs.len(), 2);
            assert_eq!(specs[1].workdir, "/var/tmp");
        }
        let stop_sent = stop_fake.sent_json();
        assert_eq!(stop_sent[0]["args"][3], COMMAND_STOP_PROGRAM);
        let ok = session
            .exec("again", &WorkspaceExecOptions::default(), token())
            .await
            .unwrap();
        assert_eq!(ok.exit_code, 0);
    }

    #[tokio::test]
    async fn unprovable_death_latches_when_stop_check_fails() {
        let eof_fake = FakeTransport::new(vec![]);
        let stop_fake = FakeTransport::new(vec![
            out_frame(
                "stderr",
                b"2 workspace processes are still running (states: D=2)",
            ),
            exit_frame(1, None),
        ]);
        let (workspace, factory) = test_workspace(vec![eof_fake, stop_fake]);
        let session = open_session(&workspace).await;
        let err = session
            .exec("boom", &WorkspaceExecOptions::default(), token())
            .await
            .unwrap_err();
        assert!(err.uncertain);
        assert!(
            err.detail
                .as_deref()
                .unwrap_or("")
                .contains("could not confirm")
        );
        assert!(!workspace.available());
        let spawned_before = factory.spawned.lock().unwrap().len();
        let err2 = session
            .exec("again", &WorkspaceExecOptions::default(), token())
            .await
            .unwrap_err();
        assert!(err2.not_run);
        assert_eq!(factory.spawned.lock().unwrap().len(), spawned_before);
    }

    #[tokio::test]
    async fn garbled_frame_is_uncertain_then_recovers() {
        let bad = FakeTransport::new(vec!["not json".to_string()]);
        let stop_fake = FakeTransport::new(vec![exit_frame(0, None)]);
        let (workspace, _factory) = test_workspace(vec![bad, stop_fake]);
        let session = open_session(&workspace).await;
        let err = session
            .exec("boom", &WorkspaceExecOptions::default(), token())
            .await
            .unwrap_err();
        assert!(err.uncertain);
        assert!(
            err.detail
                .as_deref()
                .unwrap_or("")
                .contains("confirmed stopped")
        );
    }

    #[tokio::test]
    async fn fail_closed_workspace_never_spawns() {
        let workspace = DockerWorkspace::unavailable("off", "/tmp/nod-ws-root");
        assert!(!workspace.connected_cli_available());
        let session = open_session(&workspace).await;
        let err = session
            .exec("echo", &WorkspaceExecOptions::default(), token())
            .await
            .unwrap_err();
        assert_eq!(err.code, WorkspaceErrorCode::Unavailable);
        assert!(err.not_run);
        let cli = ConnectedCli {
            id: "123e4567-e89b-12d3-a456-426614174000".into(),
            command: "mycli".into(),
            source: CliSource::Npm { npm: "pkg".into() },
        };
        let env = BTreeMap::from([("API_TOKEN".to_string(), "s".to_string())]);
        let err = session
            .run_connected_cli(&cli, &["--version".into()], &env, None, token())
            .await
            .unwrap_err();
        assert_eq!(err.code, WorkspaceErrorCode::Unavailable);
    }

    #[tokio::test]
    async fn open_rejects_mismatched_workspace_path() {
        let (workspace, factory) = test_workspace(vec![]);
        let err = workspace
            .open("t1", Path::new("/tmp/other/t1"), token())
            .await
            .err()
            .expect("open must fail");
        assert!(err.not_run);
        assert_eq!(factory.spawned.lock().unwrap().len(), 0);
    }

    #[tokio::test]
    async fn artifact_read_roundtrip_and_identity_drift() {
        let fake = FakeTransport::new(vec![
            out_frame("stdout", b"2049:99:5:1:1\nhello"),
            exit_frame(0, None),
        ]);
        let (workspace, _factory) = test_workspace(vec![fake]);
        let bytes = workspace
            .read_artifact("t1", "a.txt", 100, None, token())
            .await
            .unwrap();
        assert_eq!(bytes, b"hello");

        let first = FakeTransport::new(vec![
            out_frame("stdout", b"1:1:5:1:1\nhe"),
            exit_frame(0, None),
        ]);
        let second = FakeTransport::new(vec![
            out_frame("stdout", b"1:1:5:1:2\nllo"),
            exit_frame(0, None),
        ]);
        let (workspace, _factory) = test_workspace(vec![first, second]);
        let err = workspace
            .read_artifact("t1", "a.txt", 100, None, token())
            .await
            .unwrap_err();
        assert_eq!(err.code, WorkspaceErrorCode::Changed);
    }

    #[tokio::test]
    async fn artifact_write_chunks_and_cleans_up_on_failure() {
        let one = FakeTransport::new(vec![exit_frame(0, None)]);
        let two = FakeTransport::new(vec![exit_frame(0, None)]);
        let (workspace, _factory) = test_workspace(vec![one.clone(), two.clone()]);
        let bytes = vec![7u8; ARTIFACT_WRITE_CHUNK_BYTES + 10];
        workspace
            .write_artifact("t1", "dir/a.bin", &bytes, token())
            .await
            .unwrap();
        let first_input: Value =
            serde_json::from_str(one.sent_json()[0]["input"].as_str().unwrap()).unwrap();
        let second_input: Value =
            serde_json::from_str(two.sent_json()[0]["input"].as_str().unwrap()).unwrap();
        assert_eq!(first_input["offset"], 0);
        assert_eq!(first_input["done"], false);
        assert_eq!(second_input["offset"], ARTIFACT_WRITE_CHUNK_BYTES);
        assert_eq!(second_input["done"], true);
        assert!(
            first_input["temporary"]
                .as_str()
                .unwrap()
                .starts_with(".nod-upload-")
        );

        let failing =
            FakeTransport::new(vec![out_frame("stderr", b"no_space"), exit_frame(1, None)]);
        let cleanup = FakeTransport::new(vec![exit_frame(0, None)]);
        let (workspace, _factory) = test_workspace(vec![failing, cleanup.clone()]);
        let err = workspace
            .write_artifact("t1", "a.bin", b"data", token())
            .await
            .unwrap_err();
        assert_eq!(err.code, WorkspaceErrorCode::NoSpace);
        let cleanup_input: Value =
            serde_json::from_str(cleanup.sent_json()[0]["input"].as_str().unwrap()).unwrap();
        assert_eq!(cleanup_input["remove"], true);
    }

    #[tokio::test]
    async fn escapes_rejected_before_spawn() {
        let (workspace, factory) = test_workspace(vec![]);
        let err = workspace
            .read_artifact("t1", "../secret", 100, None, token())
            .await
            .unwrap_err();
        assert_eq!(err.code, WorkspaceErrorCode::PathEscapes);
        assert!(err.not_run);
        let err = workspace
            .write_artifact("t1", "a.txt", b"", token())
            .await
            .unwrap_err();
        assert_eq!(err.code, WorkspaceErrorCode::InvalidPath);
        assert_eq!(factory.spawned.lock().unwrap().len(), 0);
    }

    #[tokio::test]
    async fn connected_cli_runs_as_separate_user() {
        let fake = FakeTransport::new(vec![
            out_frame("stdout", b"out"),
            out_frame("stderr", b"err"),
            exit_frame(0, None),
        ]);
        let (workspace, factory) = test_workspace(vec![fake.clone()]);
        let session = open_session(&workspace).await;
        let cli = ConnectedCli {
            id: "123e4567-e89b-12d3-a456-426614174000".into(),
            command: "mycli".into(),
            source: CliSource::Npm {
                npm: "pkg@1".into(),
            },
        };
        let env = BTreeMap::from([("API_TOKEN".to_string(), "secret".to_string())]);
        let result = session
            .run_connected_cli(&cli, &["--version".into()], &env, None, token())
            .await
            .unwrap();
        assert_eq!(result.exit_code, 0);
        assert_eq!(result.output, "outerr");
        assert_eq!(result.stdout.as_deref(), Some("out"));
        {
            let specs = factory.spawned.lock().unwrap();
            assert_eq!(specs[0].user, format!("{}:1002", connected_user(&cli.id)));
            assert_eq!(specs[0].workdir, "/var/tmp");
        }
        let sent = fake.sent_json();
        assert_eq!(sent[0]["cli"]["id"], cli.id);
        assert_eq!(sent[0]["installTimeoutMs"], 600_000);
        assert_eq!(sent[0]["environment"]["API_TOKEN"], "secret");

        let err = session
            .run_connected_cli(&cli, &["x".into()], &BTreeMap::new(), None, token())
            .await
            .unwrap_err();
        assert_eq!(err.code, WorkspaceErrorCode::InvalidRequest);
        assert!(err.not_run);
    }

    fn test_bot() -> BotAccount {
        BotAccount {
            id: Uuid::from_u128(0x12345678_9abc_def0_1234_56789abcdef0),
            uid: 100_000,
        }
    }

    #[tokio::test]
    async fn bot_session_prepares_folders_then_execs_as_bot_user() {
        let step1 = FakeTransport::new(vec![exit_frame(0, None)]);
        let step2 = FakeTransport::new(vec![exit_frame(0, None)]);
        let exec = FakeTransport::new(vec![out_frame("stdout", b"done"), exit_frame(0, None)]);
        let (workspace, factory) = test_workspace(vec![step1.clone(), step2.clone(), exec.clone()]);
        let bot = test_bot();
        let session = workspace
            .open_bot(
                "t1",
                Path::new("/tmp/nod-ws-root/t1"),
                CancellationToken::new(),
                Some(bot),
            )
            .await
            .unwrap();
        assert_eq!(
            session.path(),
            "/workspace/t1/bots/12345678-9abc-def0-1234-56789abcdef0"
        );
        let result = session
            .exec("pwd", &WorkspaceExecOptions::default(), token())
            .await
            .unwrap();
        assert_eq!(result.stdout, b"done");
        {
            let specs = factory.spawned.lock().unwrap();
            assert_eq!(specs.len(), 3, "prepare x2 + exec");
            // Step 1 (node): shared layout at the thread root.
            assert_eq!(specs[0].user, "node");
            assert_eq!(specs[0].workdir, "/workspace/t1");
            assert!(specs[0].env.is_empty());
            let step1_sent = step1.sent_json();
            let script1 = step1_sent[0]["args"][2].as_str().unwrap();
            assert!(script1.contains("chmod 755 /workspace/t1"), "{script1}");
            assert!(
                script1.contains("chmod 1777 /workspace/t1/team /workspace/t1/bots"),
                "{script1}"
            );
            assert!(
                script1.contains("bots/12345678-9abc-def0-1234-56789abcdef0"),
                "{script1}"
            );
            assert!(
                script1.contains("team/12345678-9abc-def0-1234-56789abcdef0.md"),
                "{script1}"
            );
            assert!(script1.contains(".taken-"), "{script1}");
            // Moved-aside foreign entries keep their modes, so
            // they land under a node-owned 700 quarantine at
            // the thread root: bot uids cannot traverse into
            // another bot's taken folder/note, while the
            // shared layout itself stays readable (team notes
            // readable by every bot and by the node helper).
            assert!(
                script1.contains(
                    "mkdir -p /workspace/t1/.nod-quarantine && chmod 700 /workspace/t1/.nod-quarantine"
                ),
                "{script1}"
            );
            assert!(
                script1.contains("/workspace/t1/.nod-quarantine/.taken-"),
                "{script1}"
            );
            assert!(
                !script1.contains("\"$(dirname \"$p\")/.taken-"),
                "{script1}"
            );
            // Step 2 (bot): home inside its own folder + team symlink.
            assert_eq!(specs[1].user, "100000:1003");
            assert_eq!(specs[1].env.len(), 5);
            let step2_sent = step2.sent_json();
            let script2 = step2_sent[0]["args"][2].as_str().unwrap();
            // Private home: `.home` pinned 700 immediately after
            // creation (ancestor gate for HOME/npm/pipx content
            // below it), folder itself pinned 755 so the shared
            // sync area outside `.home` stays traversable.
            assert!(
                script2.contains(
                    "mkdir -p /workspace/t1/bots/12345678-9abc-def0-1234-56789abcdef0/.home && chmod 700 /workspace/t1/bots/12345678-9abc-def0-1234-56789abcdef0/.home && chmod 755 /workspace/t1/bots/12345678-9abc-def0-1234-56789abcdef0 && [ \"$(stat -c %u /workspace/t1/bots/12345678-9abc-def0-1234-56789abcdef0)\" = \"$(id -u)\" ]"
                ),
                "{script2}"
            );
            // Never folder-wide 700: that would break node-uid
            // reads of bot-published folder files.
            assert!(
                !script2
                    .contains("chmod 700 /workspace/t1/bots/12345678-9abc-def0-1234-56789abcdef0 "),
                "{script2}"
            );
            assert!(script2.contains("ln -sfn ../../team"), "{script2}");
            // Exec: bot user, bot env, thread-root workdir
            // (upstream launcher + docker-proxy parity).
            assert_eq!(specs[2].user, "100000:1003");
            assert_eq!(specs[2].workdir, "/workspace/t1");
            let home = "/workspace/t1/bots/12345678-9abc-def0-1234-56789abcdef0/.home";
            assert_eq!(
                specs[2].env,
                vec![
                    format!("HOME={home}"),
                    format!("NPM_CONFIG_PREFIX={home}/.local"),
                    format!("PIPX_HOME={home}/.local/pipx"),
                    format!("PIPX_BIN_DIR={home}/.local/bin"),
                    format!(
                        "PATH={home}/.local/bin:/opt/nod-artifacts/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"
                    ),
                ]
            );
        }
        // Second exec reuses the memoized preparation (no new
        // prepare spawns): one more spawn for the exec itself.
        let exec2 = FakeTransport::new(vec![exit_frame(0, None)]);
        {
            let mut scripts = factory.scripts.lock().unwrap();
            scripts.push_back(exec2);
        }
        session
            .exec("true", &WorkspaceExecOptions::default(), token())
            .await
            .unwrap();
        assert_eq!(factory.spawned.lock().unwrap().len(), 4);
    }

    #[tokio::test]
    async fn bot_open_rejects_invalid_uid_before_spawn() {
        let (workspace, factory) = test_workspace(vec![]);
        let bad = BotAccount {
            uid: 99_999,
            ..test_bot()
        };
        let err = match workspace
            .open_bot(
                "t1",
                Path::new("/tmp/nod-ws-root/t1"),
                CancellationToken::new(),
                Some(bad),
            )
            .await
        {
            Ok(_) => panic!("invalid bot uid must be rejected"),
            Err(error) => error,
        };
        assert_eq!(err.code, WorkspaceErrorCode::InvalidRequest);
        assert!(factory.spawned.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn retire_bot_stops_bot_user_then_removes_team_note() {
        let stop = FakeTransport::new(vec![exit_frame(0, None)]);
        let rm = FakeTransport::new(vec![exit_frame(0, None)]);
        let (workspace, factory) = test_workspace(vec![stop.clone(), rm.clone()]);
        workspace
            .retire_bot("t1", test_bot(), token())
            .await
            .unwrap();
        let specs = factory.spawned.lock().unwrap();
        assert_eq!(specs.len(), 2);
        // Stop-check runs as the bot user with the bot env.
        assert_eq!(specs[0].user, "100000:1003");
        assert_eq!(specs[0].workdir, "/var/tmp");
        assert_eq!(specs[0].env.len(), 5);
        // Team-note removal runs as node from /var/tmp.
        assert_eq!(specs[1].user, "node");
        assert_eq!(specs[1].workdir, "/var/tmp");
        assert!(specs[1].env.is_empty());
        drop(specs);
        let sent = rm.sent_json();
        assert_eq!(sent[0]["args"][0], "/bin/rm");
        assert_eq!(
            sent[0]["args"][3],
            "/workspace/t1/team/12345678-9abc-def0-1234-56789abcdef0.md"
        );
    }
}
