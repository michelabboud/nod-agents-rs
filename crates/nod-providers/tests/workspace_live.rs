//! Live workspace checks against a real `nod-workspace[-suffix]`
//! container. They are skipped (pass without doing anything) unless
//! `NOD_TEST_WORKSPACE_CONTAINER` names a running workspace and
//! `NOD_TEST_WORKSPACE_ROOT` is the host folder mounted at its
//! `/workspace` (local development: `docker compose up -d workspace`
//! starts `nod-workspace-local` over `<NOD_DATA_ROOT>/workspaces`).
//!
//! Every unit test of the client runs over a fake transport, so a
//! mismatch between the client and the real container (the frames the
//! supervisor really sends, the session preparation it really runs)
//! can only show here. That is how file writes broke unnoticed.

use std::path::{Path, PathBuf};

use nod_ports::{Workspace, WorkspaceExecOptions};
use nod_providers::workspace::{DockerWorkspace, WorkspaceConfig};
use tokio_util::sync::CancellationToken;

fn live() -> Option<(String, PathBuf)> {
    let container = std::env::var("NOD_TEST_WORKSPACE_CONTAINER").ok()?;
    let root = std::env::var("NOD_TEST_WORKSPACE_ROOT").ok()?;
    Some((container, PathBuf::from(root)))
}

fn workspace(container: &str, root: &Path) -> DockerWorkspace {
    let mut config = WorkspaceConfig::new(root.to_path_buf());
    config.container = Some(container.to_string());
    DockerWorkspace::from_config(Some(config)).expect("workspace client")
}

#[tokio::test]
async fn live_workspace_runs_a_command_and_writes_a_file() {
    let Some((container, root)) = live() else {
        eprintln!("skipped: NOD_TEST_WORKSPACE_CONTAINER / NOD_TEST_WORKSPACE_ROOT unset");
        return;
    };
    let workspace = workspace(&container, &root);
    let thread_id = uuid::Uuid::new_v4().to_string();
    let session = workspace
        .open(&thread_id, &root.join(&thread_id), CancellationToken::new())
        .await
        .expect("open session");
    let options = WorkspaceExecOptions {
        timeout_ms: Some(60_000),
        ..Default::default()
    };
    let result = session
        .exec(
            "printf 'live check' > live-check.md && cat live-check.md && pwd",
            &options,
            CancellationToken::new(),
        )
        .await
        .expect("exec in the workspace");
    let stdout = String::from_utf8_lossy(&result.stdout);
    assert_eq!(result.exit_code, 0, "stdout {stdout:?}");
    assert!(stdout.contains("live check"), "stdout {stdout:?}");
    assert!(
        stdout.contains(&thread_id),
        "runs in the thread folder: {stdout:?}"
    );
    // The server reads shared files from the host side of the mount.
    let host = std::fs::read_to_string(root.join(&thread_id).join("live-check.md"))
        .expect("file visible on the host side");
    assert_eq!(host, "live check");
}

/// Runs everywhere: opening a session creates the thread's host
/// folder, owner-only, so docker can start commands in it.
#[tokio::test]
async fn opening_a_session_creates_the_private_thread_folder() {
    let root = std::env::temp_dir().join(format!("nod-ws-open-{}", uuid::Uuid::new_v4()));
    let workspace = workspace("nod-workspace", &root);
    let thread_id = uuid::Uuid::new_v4().to_string();
    let folder = root.join(&thread_id);
    assert!(!folder.exists());
    workspace
        .open(&thread_id, &folder, CancellationToken::new())
        .await
        .expect("open session");
    assert!(folder.is_dir(), "open must create {folder:?}");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(&folder).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o700);
    }
    // Opening again is fine (the folder already exists).
    workspace
        .open(&thread_id, &folder, CancellationToken::new())
        .await
        .expect("reopen session");
    // A path outside the configured root is still refused, and creates nothing.
    let stray = std::env::temp_dir().join(format!("nod-ws-stray-{}", uuid::Uuid::new_v4()));
    assert!(
        workspace
            .open(&thread_id, &stray, CancellationToken::new())
            .await
            .is_err()
    );
    assert!(!stray.exists());
    std::fs::remove_dir_all(&root).expect("remove test root");
}

/// A command whose output spans many supervisor chunks (the four
/// `nod-artifacts schema` calls an agent ran printed 45 KB) must come
/// back whole, not as "its supervisor sent an invalid response".
#[tokio::test]
async fn live_workspace_returns_a_large_output_whole() {
    let Some((container, root)) = live() else {
        eprintln!("skipped: NOD_TEST_WORKSPACE_CONTAINER / NOD_TEST_WORKSPACE_ROOT unset");
        return;
    };
    let workspace = workspace(&container, &root);
    let thread_id = uuid::Uuid::new_v4().to_string();
    let session = workspace
        .open(&thread_id, &root.join(&thread_id), CancellationToken::new())
        .await
        .expect("open session");
    let options = WorkspaceExecOptions {
        timeout_ms: Some(60_000),
        ..Default::default()
    };
    let result = session
        .exec(
            "yes 'a line of output to fill several frames' | head -c 200000",
            &options,
            CancellationToken::new(),
        )
        .await
        .expect("exec with a large output");
    assert_eq!(result.exit_code, 0);
    assert_eq!(result.stdout.len(), 200_000);
}
