//! Per-command exec transport (upstream `runWorkspaceCommand`
//! launch + `WorkspaceCommandLauncher` seam): every command is a
//! fresh `docker exec -i --user <user> --workdir <dir> <container>
//! /usr/bin/python3 -I -u -c <supervisor>` process speaking
//! newline-JSON over stdio. The factory trait is the fakeable
//! seam — Tier 1 tests inject scripted transports, never Docker.
//! Bollard is deliberately not adopted (plan transport gate):
//! streaming, cancel, and kill-tree are all supervisor-side, and
//! the `docker exec` CLI flags used here are exactly upstream's.

use std::sync::Arc;

use async_trait::async_trait;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStderr, ChildStdin, ChildStdout, Command};
use tokio::sync::Mutex;

use nod_ports::computer::{WorkspaceError, WorkspaceResult};

use crate::workspace::protocol::service_environment;

/// What one `docker exec` spawn needs. `user` is `node` normally,
/// `<uid>:1002` for a connected CLI, or `<uid>:1003` for a bot
/// (slice 6G); `workdir` is `/workspace/<threadId>` (the bot
/// folder for bot sessions), `/var/tmp` for CLIs and the
/// stop-check. `env` carries whole `KEY=value` entries passed as
/// `docker exec --env` flags (upstream `botEnvironment`): empty
/// for every non-bot command, in which case no `--env` flag is
/// emitted and the spawn is byte-identical to before.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct TransportSpec {
    pub container: String,
    pub user: String,
    pub workdir: String,
    pub program: String,
    pub env: Vec<String>,
}

/// One command process's stdio lines (without trailing newlines).
/// `recv_line` returns `None` at EOF; a trailing partial line at
/// EOF is an error, mirroring upstream's unconfirmed-close rule.
#[async_trait]
pub trait WorkspaceTransport: Send + Sync {
    async fn send_line(&self, line: &str) -> WorkspaceResult<()>;
    async fn recv_line(&self) -> WorkspaceResult<Option<String>>;
    /// Hard-kill the `docker exec` child (host-side last resort;
    /// normal cancel goes through the supervisor cancel frame).
    async fn kill(&self);
    /// Wait for the child and return its exit code, if any.
    async fn exit_code(&self) -> Option<i32>;
    /// Bounded tail of the child's own stderr (supervisor crash
    /// diagnostics), upstream's `transportError` slice.
    async fn stderr_tail(&self) -> String {
        String::new()
    }
    async fn close(&self) {}
}

/// Creates one command transport per call (upstream `launch`).
#[async_trait]
pub trait WorkspaceTransportFactory: Send + Sync {
    async fn spawn(&self, spec: &TransportSpec) -> WorkspaceResult<Arc<dyn WorkspaceTransport>>;
}

/// Fail-closed factory: the no-container floor. Nothing is spawned.
#[derive(Debug)]
pub struct FailClosedTransportFactory {
    reason: String,
}

impl FailClosedTransportFactory {
    pub fn new(reason: impl Into<String>) -> Self {
        Self {
            reason: reason.into(),
        }
    }
}

#[async_trait]
impl WorkspaceTransportFactory for FailClosedTransportFactory {
    async fn spawn(&self, _spec: &TransportSpec) -> WorkspaceResult<Arc<dyn WorkspaceTransport>> {
        Err(WorkspaceError::unavailable(self.reason.clone()))
    }
}

/// Real factory: `docker exec` subprocesses with the upstream
/// `serviceEnvironment()` allowlist and no shell.
#[derive(Debug, Clone)]
pub struct DockerExecTransportFactory;

#[async_trait]
impl WorkspaceTransportFactory for DockerExecTransportFactory {
    async fn spawn(&self, spec: &TransportSpec) -> WorkspaceResult<Arc<dyn WorkspaceTransport>> {
        let transport = DockerExecWorkspaceTransport::spawn(spec).await?;
        Ok(Arc::new(transport))
    }
}

/// `docker exec` command transport. Buffers a partial stdout line
/// across reads so an EOF mid-line surfaces as an error instead of
/// a truncated frame.
pub struct DockerExecWorkspaceTransport {
    stdin: Mutex<Option<ChildStdin>>,
    stdout: Mutex<BufReader<ChildStdout>>,
    partial: Mutex<String>,
    child: Mutex<Option<Child>>,
    stderr_tail: Arc<Mutex<String>>,
    stderr_task: Mutex<Option<tokio::task::JoinHandle<()>>>,
}

impl DockerExecWorkspaceTransport {
    pub async fn spawn(spec: &TransportSpec) -> WorkspaceResult<Self> {
        let mut command = Command::new("docker");
        // Upstream flag order: `--user`, bot `--env` entries,
        // `--workdir`, container (b75a6e00 proxy allowlist keys
        // on this exact shape).
        let mut argv: Vec<&str> = vec!["exec", "-i", "--user", spec.user.as_str()];
        for entry in &spec.env {
            argv.push("--env");
            argv.push(entry.as_str());
        }
        argv.extend([
            "--workdir",
            spec.workdir.as_str(),
            spec.container.as_str(),
            "/usr/bin/python3",
            "-I",
            "-u",
            "-c",
            spec.program.as_str(),
        ]);
        command
            .args(&argv)
            .env_clear()
            .envs(service_environment())
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .kill_on_drop(true);
        let mut child = command.spawn().map_err(|err| {
            WorkspaceError::unavailable(format!("cannot start the workspace command: {err}"))
        })?;
        let stdin = child
            .stdin
            .take()
            .ok_or_else(|| WorkspaceError::unavailable("workspace command stdin was not piped"))?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| WorkspaceError::unavailable("workspace command stdout was not piped"))?;
        let stderr = child
            .stderr
            .take()
            .ok_or_else(|| WorkspaceError::unavailable("workspace command stderr was not piped"))?;
        let stderr_tail = Arc::new(Mutex::new(String::new()));
        let tail = Arc::clone(&stderr_tail);
        let stderr_task = tokio::spawn(async move {
            drain_stderr(stderr, tail).await;
        });
        Ok(Self {
            stdin: Mutex::new(Some(stdin)),
            stdout: Mutex::new(BufReader::new(stdout)),
            partial: Mutex::new(String::new()),
            child: Mutex::new(Some(child)),
            stderr_tail,
            stderr_task: Mutex::new(Some(stderr_task)),
        })
    }
}

async fn drain_stderr(stderr: ChildStderr, tail: Arc<Mutex<String>>) {
    let mut reader = BufReader::new(stderr);
    let mut chunk = String::new();
    loop {
        chunk.clear();
        match reader.read_line(&mut chunk).await {
            Ok(0) | Err(_) => return,
            Ok(_) => {
                let mut tail = tail.lock().await;
                tail.push_str(&chunk);
                if tail.len() > 500 {
                    let cut = tail.len() - 500;
                    // Keep the last 500 bytes (upstream slices the
                    // last 500 chars of accumulated stderr text).
                    let cut = tail
                        .char_indices()
                        .map(|(index, _)| index)
                        .find(|index| *index >= cut)
                        .unwrap_or(0);
                    tail.drain(..cut);
                }
            }
        }
    }
}

#[async_trait]
impl WorkspaceTransport for DockerExecWorkspaceTransport {
    async fn send_line(&self, line: &str) -> WorkspaceResult<()> {
        let mut stdin = self.stdin.lock().await;
        let Some(stdin) = stdin.as_mut() else {
            return Err(WorkspaceError::unavailable("workspace command is closed"));
        };
        let write = async {
            stdin.write_all(line.as_bytes()).await?;
            stdin.write_all(b"\n").await?;
            stdin.flush().await
        };
        write.await.map_err(|err| {
            WorkspaceError::unavailable(format!("cannot write to the workspace command: {err}"))
        })
    }

    async fn recv_line(&self) -> WorkspaceResult<Option<String>> {
        let mut stdout = self.stdout.lock().await;
        let mut partial = self.partial.lock().await;
        loop {
            if let Some(newline) = partial.find('\n') {
                let line: String = partial.drain(..=newline).collect();
                return Ok(Some(line.trim_end_matches(['\n', '\r']).to_string()));
            }
            if partial.len() > crate::workspace::protocol::MAX_PARTIAL_LINE_BYTES {
                return Err(WorkspaceError::unavailable(
                    "its supervisor sent an invalid response",
                ));
            }
            let mut chunk = String::new();
            let read = stdout.read_line(&mut chunk).await.map_err(|err| {
                WorkspaceError::unavailable(format!(
                    "cannot read from the workspace command: {err}"
                ))
            })?;
            if read == 0 {
                if partial.is_empty() {
                    return Ok(None);
                }
                return Err(WorkspaceError::unavailable(
                    "its command stream closed before the command confirmed it finished",
                ));
            }
            partial.push_str(&chunk);
        }
    }

    async fn kill(&self) {
        let _ = self.stdin.lock().await.take();
        if let Some(mut child) = self.child.lock().await.take() {
            let _ = child.start_kill();
        }
        if let Some(task) = self.stderr_task.lock().await.take() {
            task.abort();
        }
    }

    async fn exit_code(&self) -> Option<i32> {
        let child = self.child.lock().await.take()?;
        let mut child = child;
        match child.wait().await {
            Ok(status) => status.code(),
            Err(_) => None,
        }
    }

    async fn stderr_tail(&self) -> String {
        self.stderr_tail.lock().await.trim().to_string()
    }

    async fn close(&self) {
        let _ = self.stdin.lock().await.take();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn fail_closed_factory_spawns_nothing() {
        let factory = FailClosedTransportFactory::new("no container configured");
        let spec = TransportSpec {
            container: "nod-workspace".into(),
            user: "node".into(),
            workdir: "/workspace/t1".into(),
            program: "pass".into(),
            env: Vec::new(),
        };
        let err = factory.spawn(&spec).await.err().expect("spawn must fail");
        assert_eq!(
            err.code,
            nod_ports::computer::WorkspaceErrorCode::Unavailable
        );
        assert!(err.not_run);
    }
}
