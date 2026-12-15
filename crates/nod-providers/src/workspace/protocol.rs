//! Workspace supervisor wire protocol (upstream
//! `src/providers/docker/command.ts` host side): one JSON request
//! line in, base64 `stdout`/`stderr` chunk frames out, exactly one
//! terminal `exit` (or `error`) frame, and a `{"type":"cancel"}`
//! frame host->supervisor. This module owns frame shapes, the
//! container-name allowlist, in-container path confinement
//! (`workspaceFile`), the per-CLI Unix uid derivation, environment
//! name validation, and the `docker` child environment allowlist.
//! Transport lifecycle lives in `transport`/`client`.

use std::collections::BTreeMap;
use std::path::{Component, Path, PathBuf};

use base64::Engine;
use base64::engine::general_purpose::STANDARD as B64;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use nod_ports::computer::{
    BOT_GROUP, BotAccount, CLI_INSTALL_TIMEOUT_MS, WORKSPACE_REQUEST_BYTES, WorkspaceError,
    WorkspaceErrorCode, WorkspaceResult,
};

/// Host rejects chunk frames whose base64 `data` is longer than
/// this (upstream `command.ts` frame guard).
pub const MAX_FRAME_DATA_CHARS: usize = 22_000;
/// Host rejects a buffered partial line longer than this
/// (upstream 32 KiB buffered-line guard).
pub const MAX_PARTIAL_LINE_BYTES: usize = 32 * 1024;
/// Supervisor request line cap: 1 MiB.
const REQUEST_CAP: usize = WORKSPACE_REQUEST_BYTES;

/// Container name allowlist: `nod-workspace` with an optional
/// `-<suffix>` (upstream `command.ts` launch guard). This never
/// creates a container — app code only validates the name of the
/// operator/compose-owned long-lived container it execs into.
pub fn valid_workspace_container_name(name: &str) -> bool {
    let Some(rest) = name.strip_prefix("nod-workspace") else {
        return false;
    };
    rest.is_empty()
        || rest.strip_prefix('-').is_some_and(|suffix| {
            !suffix.is_empty()
                && suffix
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
        })
}

/// Thread id shape: `^[a-zA-Z0-9_-]{1,100}$` (upstream
/// `threadIdentity`). Kept module-local so the workspace protocol
/// does not fuse with the browser protocol's identical guard.
pub fn valid_thread_id(thread_id: &str) -> bool {
    !thread_id.is_empty()
        && thread_id.len() <= 100
        && thread_id
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
}

/// In-container absolute workspace path for a thread:
/// `/workspace/<threadId>`.
pub fn container_workspace_path(thread_id: &str) -> WorkspaceResult<String> {
    if !valid_thread_id(thread_id) {
        return Err(WorkspaceError::not_run(
            WorkspaceErrorCode::InvalidThread,
            "Invalid thread identifier.",
        ));
    }
    Ok(format!("/workspace/{thread_id}"))
}

/// In-container bot workspace path: `/workspace/<threadId>/bots/<botId>`
/// (upstream session `path` for a bot session). The bot owns this
/// folder as its uid; `team/` is symlinked inside it at prepare
/// time so the shared notes stay readable.
pub fn bot_workspace_path(thread_id: &str, bot: BotAccount) -> WorkspaceResult<String> {
    let root = container_workspace_path(thread_id)?;
    Ok(format!("{root}/bots/{}", bot.id))
}

/// The bot's isolated home inside its folder
/// (`/workspace/<threadId>/bots/<botId>/.home`, upstream
/// `botEnvironment` base): npm/pipx installs land under it so
/// they never touch the shared `node` home.
pub fn bot_home(thread_id: &str, bot: BotAccount) -> WorkspaceResult<String> {
    Ok(format!("{}/.home", bot_workspace_path(thread_id, bot)?))
}

/// The exact `docker exec --env` entries for a bot command
/// (upstream `botEnvironment` in `command.ts`): isolated
/// `HOME`/`NPM_CONFIG_PREFIX`/`PIPX_HOME`/`PIPX_BIN_DIR` under the
/// bot home plus the fixed PATH. The self-host docker proxy
/// allowlists precisely this shape (b75a6e00).
pub fn bot_environment(home: &str) -> Vec<String> {
    vec![
        format!("HOME={home}"),
        format!("NPM_CONFIG_PREFIX={home}/.local"),
        format!("PIPX_HOME={home}/.local/pipx"),
        format!("PIPX_BIN_DIR={home}/.local/bin"),
        format!(
            "PATH={home}/.local/bin:/opt/nod-artifacts/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"
        ),
    ]
}

/// The bot's `docker exec --user` value (`<uid>:1003`).
pub fn bot_user(bot: BotAccount) -> String {
    format!("{}:{BOT_GROUP}", bot.uid)
}

/// Host-side confinement (upstream `workspaceFile`): reject empty,
/// NUL, or backslash paths, then lexically resolve against
/// `/workspace/<id>` (POSIX semantics) and require the result to
/// stay at or under the base. Absolute paths *inside* the base
/// resolve to themselves and pass, exactly as upstream. The
/// container-side artifact programs re-validate independently with
/// `O_NOFOLLOW` dir-walks.
pub fn workspace_file(thread_id: &str, path: &str) -> WorkspaceResult<String> {
    let base = container_workspace_path(thread_id)?;
    if path.is_empty() || path.contains('\0') || path.contains('\\') {
        return Err(WorkspaceError::not_run(
            WorkspaceErrorCode::InvalidPath,
            "A workspace file path is required.",
        ));
    }
    let resolved = posix_resolve(&base, path);
    if resolved != base && !resolved.starts_with(&format!("{base}/")) {
        return Err(WorkspaceError::not_run(
            WorkspaceErrorCode::PathEscapes,
            "Files must stay within the task workspace.",
        ));
    }
    Ok(resolved)
}

/// The artifact-relative target: `workspace_file` result stripped
/// of its `/workspace/<id>/` prefix (upstream `posix.relative`).
/// Returns the empty-relative failure for the base itself only via
/// the caller's component validation (a bare base path has no file
/// component and the container program rejects it).
pub fn workspace_relative(thread_id: &str, path: &str) -> WorkspaceResult<String> {
    let base = container_workspace_path(thread_id)?;
    let full = workspace_file(thread_id, path)?;
    let prefix = format!("{base}/");
    match full.strip_prefix(&prefix) {
        Some(rel) if !rel.is_empty() => Ok(rel.to_string()),
        _ => Err(WorkspaceError::not_run(
            WorkspaceErrorCode::InvalidPath,
            "A workspace file path is required.",
        )),
    }
}

/// Lexical POSIX `resolve(base, path)`: absolute `path` replaces
/// the base; `.` drops; `..` pops one component (clamped at `/`).
fn posix_resolve(base: &str, path: &str) -> String {
    let combined = if path.starts_with('/') {
        path.to_string()
    } else {
        format!("{base}/{path}")
    };
    let mut parts: Vec<&str> = Vec::new();
    for part in combined.split('/') {
        match part {
            "" | "." => {}
            ".." => {
                parts.pop();
            }
            other => parts.push(other),
        }
    }
    format!("/{}", parts.join("/"))
}

/// Lexically absolutize a host path without touching the
/// filesystem (upstream `resolve`): relative paths join the
/// current directory, `.`/`..` collapse lexically.
pub fn absolutize_lexical(path: &Path) -> PathBuf {
    let absolute = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()
            .map(|cwd| cwd.join(path))
            .unwrap_or_else(|_| path.to_path_buf())
    };
    let mut out = PathBuf::from("/");
    for component in absolute.components() {
        match component {
            Component::RootDir | Component::CurDir => {}
            Component::ParentDir => {
                out.pop();
            }
            Component::Normal(part) => out.push(part),
            Component::Prefix(prefix) => out.push(prefix.as_os_str()),
        }
    }
    out
}

/// Per-CLI Unix uid (upstream `connectedUser`):
/// `20000 + (sha256(cli.id)[0..4] big-endian mod 40000)`, so every
/// connected CLI runs as its own user in `[20000, 60000)`.
pub fn connected_user(cli_id: &str) -> u32 {
    let digest = Sha256::digest(cli_id.as_bytes());
    let head = u32::from_be_bytes([digest[0], digest[1], digest[2], digest[3]]);
    20_000 + (head % 40_000)
}

/// Process environment name gate (upstream
/// `appEnvironmentNamePattern`, max length 64): `^[A-Z][A-Z0-9_]*$`
/// with a lookahead requiring one of the suffixes TOKEN, KEY,
/// SECRET, PASSWORD, _ID, _SID, USERNAME, USER, EMAIL, URL.
pub fn valid_environment_name(name: &str) -> bool {
    if name.is_empty() || name.len() > 64 {
        return false;
    }
    let mut chars = name.chars();
    match chars.next() {
        Some(first) if first.is_ascii_uppercase() => {}
        _ => return false,
    }
    if !chars.all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_') {
        return false;
    }
    [
        "TOKEN", "KEY", "SECRET", "PASSWORD", "_ID", "_SID", "USERNAME", "USER", "EMAIL", "URL",
    ]
    .iter()
    .any(|suffix| name.ends_with(suffix))
}

/// Environment values must additionally be non-empty strings
/// (supervisor re-validates; this keeps bad shapes fail-closed
/// host-side before any spawn).
pub fn environment_is_valid(environment: &BTreeMap<String, String>) -> bool {
    environment
        .iter()
        .all(|(key, value)| valid_environment_name(key) && !value.is_empty())
}

/// The environment handed to the `docker` child (upstream
/// `serviceEnvironment` allowlist): only these host variables may
/// cross into the exec transport. No other host env leaks.
const SERVICE_ENV_KEYS: [&str; 12] = [
    "PATH",
    "TMPDIR",
    "LANG",
    "DOCKER_HOST",
    "DOCKER_CONTEXT",
    "DOCKER_CONFIG",
    "SYSTEMROOT",
    "USERPROFILE",
    "LOCALAPPDATA",
    "TEMP",
    "TMP",
    "NOD_WSL_DISTRIBUTION",
];

pub fn service_environment() -> Vec<(String, String)> {
    SERVICE_ENV_KEYS
        .iter()
        .filter_map(|key| {
            std::env::var(key)
                .ok()
                .filter(|v| !v.is_empty())
                .map(|v| (key.to_string(), v))
        })
        .collect()
}

/// Upstream `byteSize`: whole MiB, else whole KiB, else raw bytes.
pub fn byte_size(bytes: usize) -> String {
    if bytes.is_multiple_of(1024 * 1024) {
        format!("{} MB", bytes / (1024 * 1024))
    } else if bytes.is_multiple_of(1024) {
        format!("{} KB", bytes / 1024)
    } else {
        format!("{bytes}-byte")
    }
}

// ---- Host -> supervisor frames --------------------------------------------

/// The one request line (plus trailing newline handled by the
/// transport's `send_line`): `{args, input, environment, timeoutMs,
/// maxBytes[, cli, installTimeoutMs]}`.
pub fn request_value(
    args: &[&str],
    input: &str,
    environment: &BTreeMap<String, String>,
    timeout_ms: u64,
    max_bytes: usize,
    cli: Option<&nod_ports::computer::ConnectedCli>,
) -> WorkspaceResult<Value> {
    let mut frame = json!({
        "args": args,
        "input": input,
        "environment": environment,
        "timeoutMs": timeout_ms,
        "maxBytes": max_bytes,
    });
    if let Some(cli) = cli {
        frame["cli"] = serde_json::to_value(cli).map_err(|err| {
            WorkspaceError::with_detail(
                WorkspaceErrorCode::Failed,
                format!("connected CLI serialization failed: {err}"),
            )
        })?;
        frame["installTimeoutMs"] = json!(CLI_INSTALL_TIMEOUT_MS);
    }
    Ok(frame)
}

/// Serialize and cap-check the request line (1 MiB) before spawn.
pub fn encode_request(frame: &Value) -> WorkspaceResult<String> {
    let line = serde_json::to_string(frame).map_err(|err| {
        WorkspaceError::with_detail(
            WorkspaceErrorCode::Failed,
            format!("workspace request serialization failed: {err}"),
        )
    })?;
    if line.len() > REQUEST_CAP {
        return Err(WorkspaceError::with_detail(
            WorkspaceErrorCode::Failed,
            "The workspace command is too large.",
        ));
    }
    Ok(line)
}

/// Cancel frame written to supervisor stdin on cancel/timeout.
pub const CANCEL_LINE: &str = r#"{"type":"cancel"}"#;

// ---- Supervisor -> host frames ---------------------------------------------

/// Terminal exit reasons (upstream frame vocabulary).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExitReason {
    Cancelled,
    Timeout,
    Install,
    Limit,
    Connection,
}

impl ExitReason {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Cancelled => "cancelled",
            Self::Timeout => "timeout",
            Self::Install => "install",
            Self::Limit => "limit",
            Self::Connection => "connection",
        }
    }

    pub fn from_wire_str(value: &str) -> Option<Self> {
        Some(match value {
            "cancelled" => Self::Cancelled,
            "timeout" => Self::Timeout,
            "install" => Self::Install,
            "limit" => Self::Limit,
            "connection" => Self::Connection,
            _ => return None,
        })
    }
}

/// One parsed supervisor->host line. Parse failures are transport
/// failures (the caller maps them to uncertain), matching upstream.
#[derive(Debug, Clone, PartialEq)]
pub enum SupervisorFrame {
    Stdout(Vec<u8>),
    Stderr(Vec<u8>),
    Exit {
        code: i32,
        reason: Option<ExitReason>,
    },
    Error {
        reason: String,
        detail: Option<String>,
    },
}

fn valid_detail_token(detail: &str) -> bool {
    !detail.is_empty()
        && detail.len() <= 64
        && detail
            .chars()
            .next()
            .is_some_and(|c| c.is_ascii_alphabetic())
        && detail
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_')
}

fn decode_frame_data(data: &str) -> Option<Vec<u8>> {
    if data.len() > MAX_FRAME_DATA_CHARS {
        return None;
    }
    if !data
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '+' || c == '/' || c == '=')
    {
        return None;
    }
    B64.decode(data).ok()
}

/// Parse one supervisor line. Returns `None` for anything upstream
/// treats as an invalid response: malformed JSON, unknown type,
/// non-integer exit code, unknown exit reason, oversized or
/// non-base64 chunk data, or an error frame outside the
/// `invalid_request`/`stop_timeout` vocabulary.
pub fn parse_frame(line: &str) -> Option<SupervisorFrame> {
    let value: Value = serde_json::from_str(line).ok()?;
    match value.get("type")?.as_str()? {
        "stdout" | "stderr" => {
            let kind = value["type"].as_str().unwrap();
            let data = decode_frame_data(value.get("data")?.as_str()?)?;
            Some(if kind == "stdout" {
                SupervisorFrame::Stdout(data)
            } else {
                SupervisorFrame::Stderr(data)
            })
        }
        "exit" => {
            let code = value.get("code")?.as_i64()?;
            let code = i32::try_from(code).ok()?;
            let reason = match value.get("reason")? {
                Value::Null => None,
                Value::String(text) => Some(ExitReason::from_wire_str(text)?),
                _ => return None,
            };
            Some(SupervisorFrame::Exit { code, reason })
        }
        "error" => {
            let reason = value.get("reason")?.as_str()?;
            if !matches!(reason, "invalid_request" | "stop_timeout") {
                return None;
            }
            let detail = value
                .get("detail")
                .and_then(Value::as_str)
                .filter(|text| valid_detail_token(text))
                .map(str::to_string);
            Some(SupervisorFrame::Error {
                reason: reason.to_string(),
                detail,
            })
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use nod_ports::computer::{BOT_UID_MAX, BOT_UID_MIN};

    use super::*;

    #[test]
    fn container_name_truth_table() {
        for valid in ["nod-workspace", "nod-workspace-1", "nod-workspace-a_b-2"] {
            assert!(valid_workspace_container_name(valid), "{valid}");
        }
        for invalid in [
            "",
            "nod-browser",
            "nod-workspace-",
            "nod-workspaces",
            "nod-workspace/x",
            "../nod-workspace",
            "nod-workspace;rm",
            "nod-workspace --user root",
        ] {
            assert!(!valid_workspace_container_name(invalid), "{invalid}");
        }
    }

    #[test]
    fn workspace_file_confinement() {
        assert_eq!(
            workspace_file("t1", "a/b.txt").unwrap(),
            "/workspace/t1/a/b.txt"
        );
        assert_eq!(
            workspace_file("t1", "/workspace/t1/a.txt").unwrap(),
            "/workspace/t1/a.txt"
        );
        assert_eq!(
            workspace_file("t1", "./a/../b.txt").unwrap(),
            "/workspace/t1/b.txt"
        );
        for escape in [
            "../x",
            "a/../../x",
            "/etc/passwd",
            "/workspace/other/x",
            "..",
            "/",
        ] {
            assert!(
                workspace_file("t1", escape).is_err(),
                "must reject {escape}"
            );
        }
        for bad in ["", "a\\b", "a\0b"] {
            assert!(workspace_file("t1", bad).is_err(), "must reject {bad:?}");
        }
        assert!(workspace_file("bad id!", "a.txt").is_err());
        assert_eq!(workspace_relative("t1", "a/b.txt").unwrap(), "a/b.txt");
        assert!(workspace_relative("t1", "/workspace/t1").is_err());
    }

    #[test]
    fn connected_user_in_range_and_stable() {
        for id in [
            "123e4567-e89b-12d3-a456-426614174000",
            "00000000-0000-0000-0000-000000000000",
            "ffffffff-ffff-ffff-ffff-ffffffffffff",
        ] {
            let uid = connected_user(id);
            assert!((20_000..60_000).contains(&uid), "{uid}");
            assert_eq!(uid, connected_user(id));
        }
        assert_ne!(
            connected_user("123e4567-e89b-12d3-a456-426614174000"),
            connected_user("123e4567-e89b-12d3-a456-426614174001")
        );
    }

    #[test]
    fn environment_name_truth_table() {
        for valid in [
            "API_TOKEN",
            "MY_KEY",
            "USER",
            "APP_USER",
            "X_ID",
            "DB_PASSWORD",
            "A_URL",
        ] {
            assert!(valid_environment_name(valid), "{valid}");
        }
        for invalid in [
            "", "token", "PATH", "FOO", "1_TOKEN", "MY-TOKEN", "MY TOKEN",
        ] {
            assert!(!valid_environment_name(invalid), "{invalid}");
        }
        let long = format!("{}_TOKEN", "A".repeat(64));
        assert!(!valid_environment_name(&long));
    }

    #[test]
    fn frame_parse_round_trips_and_rejects() {
        let chunk = B64.encode(b"hello");
        assert_eq!(
            parse_frame(&format!(r#"{{"type":"stdout","data":"{chunk}"}}"#)),
            Some(SupervisorFrame::Stdout(b"hello".to_vec()))
        );
        assert_eq!(
            parse_frame(r#"{"type":"exit","code":3,"reason":null}"#),
            Some(SupervisorFrame::Exit {
                code: 3,
                reason: None
            })
        );
        assert_eq!(
            parse_frame(r#"{"type":"exit","code":-15,"reason":"cancelled"}"#),
            Some(SupervisorFrame::Exit {
                code: -15,
                reason: Some(ExitReason::Cancelled)
            })
        );
        assert_eq!(
            parse_frame(r#"{"type":"error","reason":"invalid_request","detail":"bad_env"}"#),
            Some(SupervisorFrame::Error {
                reason: "invalid_request".into(),
                detail: Some("bad_env".into())
            })
        );
        for invalid in [
            "not json",
            r#"{"type":"nope"}"#,
            r#"{"type":"exit","code":"0","reason":null}"#,
            r#"{"type":"exit","code":0,"reason":"bogus"}"#,
            r#"{"type":"stdout","data":"!!not-base64!!"}"#,
            r#"{"type":"error","reason":"other"}"#,
        ] {
            assert_eq!(parse_frame(invalid), None, "{invalid}");
        }
        let oversized = "A".repeat(MAX_FRAME_DATA_CHARS + 1);
        let line = format!(r#"{{"type":"stdout","data":"{oversized}"}}"#);
        assert_eq!(parse_frame(&line), None);
    }

    #[test]
    fn byte_size_matches_upstream() {
        assert_eq!(byte_size(2 * 1024 * 1024), "2 MB");
        assert_eq!(byte_size(3 * 1024), "3 KB");
        assert_eq!(byte_size(7), "7-byte");
    }

    #[test]
    fn bot_paths_environment_and_user_match_upstream() {
        let bot = BotAccount {
            id: uuid::Uuid::from_u128(0x12345678_9abc_def0_1234_56789abcdef0),
            uid: 100_000,
        };
        let thread = "12345678-1234-1234-1234-123456789abc";
        assert_eq!(
            bot_workspace_path(thread, bot).expect("bot path"),
            "/workspace/12345678-1234-1234-1234-123456789abc/bots/12345678-9abc-def0-1234-56789abcdef0"
        );
        let home = bot_home(thread, bot).expect("bot home");
        assert_eq!(
            home,
            "/workspace/12345678-1234-1234-1234-123456789abc/bots/12345678-9abc-def0-1234-56789abcdef0/.home"
        );
        assert_eq!(
            bot_environment(&home),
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
        assert_eq!(bot_user(bot), "100000:1003");
        assert_eq!(bot.user(), "100000:1003");
        // Invalid thread ids stay rejected for bot paths too.
        assert!(bot_workspace_path("bad/thread", bot).is_err());
        assert!(bot_home("", bot).is_err());
    }

    #[test]
    fn bot_account_uid_bounds_match_upstream() {
        let id = uuid::Uuid::nil();
        for uid in [BOT_UID_MIN, 100_001, BOT_UID_MAX] {
            assert!(
                BotAccount { id, uid }.validate().is_ok(),
                "uid {uid} must validate"
            );
        }
        for uid in [0, BOT_UID_MIN - 1, BOT_UID_MAX + 1, u32::MAX] {
            let err = BotAccount { id, uid }.validate().expect_err("must reject");
            assert!(err.not_run, "uid {uid} rejection is not-run");
            assert_eq!(err.code, WorkspaceErrorCode::InvalidRequest);
        }
    }
}
