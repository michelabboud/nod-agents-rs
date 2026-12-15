//! Local-files service (upstream `src/server/local-files.ts`
//! plus `keep-out.ts`): keep-out registry over
//!   `preferences.local_keep_out`, the enabled gate the executor
//!   consults, and every file action (`LIST`/`READ`/`IMPORT`/
//!   `CREATE_FOLDER`/`MOVE`/`TRASH`/`WRITE`/`EDIT`/`EXPORT`, plus
//!   the composition-intercepted `LOCAL_FILES_KEEP_OUT`) over the
//!   confined host filesystem. Composition builds this service
//!   only when a trash resolves (upstream `available:
//!   Boolean(trash)`, composition.ts:1396-1400); without it the
//!   executor keeps the hosted-mode 503 shape.
//!
//! Confinement is upstream's `localFileRules` (:173-233) ported
//! verbatim in structure: anchored roots (home, `/Volumes`
//! drives, `/media` + `/run/media` mounts, non-system Windows
//! drives), private names (dotfiles, `library`/`appdata`/
//! `backups.backupdb`, secret-file patterns), Nod's own data
//! root, per-platform program extensions, and the keep-out
//! list — checked lexically first and again on the realpath,
//! so symlinks cannot escape. Writes additionally refuse
//! ancestors of the data root and of keep-out entries.
//! Destructive replaces trash the previous version first
//! (upstream `replace` :495-560); deletes go through the
//! `Trash` port.
//!
//! Approval gating stays where upstream puts it: these
//! actions run under the existing approvals chain
//! (`thread.rs dispatch_files` -> `dispatch_through_approvals`
//! -> trust verdict -> confirmation -> integrations executor
//! `prepare`/`execute_approved` -> this service). Upstream's
//! owner-started lineage check (`integrations.ts:1654,1916`)
//! needs turn context the executor signatures here do not
//! carry; it is not enforced in this service (recorded
//! leftover, executor wiring owned outside this file).
//!
//! Recorded divergences: zod `prettifyError` detail text is
//! summarized (the `Invalid <ACTION> arguments: ...` wrapper
//! and `Nothing was changed.` suffix are verbatim); the
//! cross-device directory copy does not preserve timestamps;
//! `IMPORT` bytes ride as a JSON number array, the same
//! shape discovered-connection files use in this codebase
//! (upstream saves them to the workspace artifact store in
//! the integrations layer, which has no Rust port here).

use std::io::{Read, Write};
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;

use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use sqlx::PgPool;
use tokio_util::sync::CancellationToken;

use crate::integration_connection::IntegrationError;

const UNAVAILABLE: &str = "Local files work only in the Nod desktop app.";
const DISABLED: &str = "Local file access is off. Request localFilesEnabled: true with notification_preferences_update to ask the owner to turn it on in chat.";
const KEEP_OUT_LIMIT: usize = 100;
const READ_BYTES: usize = nod_ports::LOCAL_FILES_READ_BYTES;
const WRITE_BYTES: usize = nod_ports::LOCAL_FILES_WRITE_BYTES;
const BATCH_LIMIT: usize = nod_ports::LOCAL_FILES_BATCH;
const LIST_LIMIT: usize = 500;
const STAT_BATCH: usize = 100;
const EDIT_LIMIT: usize = 50;
/// Upstream `fileBytes` (shared/files.ts:1): import/export cap.
const FILE_BYTES: usize = 90 * 1024 * 1024;
const TRASH_UNAVAILABLE: &str =
    "This computer has no Trash Nod can use, so it didn't trash, replace or edit anything.";

fn unavailable() -> IntegrationError {
    IntegrationError::new(503, UNAVAILABLE)
}

fn internal(error: impl std::fmt::Display) -> IntegrationError {
    IntegrationError::new(500, error.to_string())
}

/// Upstream raw-throw shape: plain message, default 400 status.
fn plain(error: impl std::fmt::Display) -> IntegrationError {
    IntegrationError::new(400, error.to_string())
}

fn io_plain(error: &std::io::Error) -> IntegrationError {
    plain(error)
}

fn not_run(mut error: IntegrationError) -> IntegrationError {
    error.not_run = true;
    error
}

fn utf16_len(text: &str) -> usize {
    text.encode_utf16().count()
}

fn default_home() -> PathBuf {
    for var in ["HOME", "USERPROFILE"] {
        if let Ok(value) = std::env::var(var)
            && !value.is_empty()
        {
            return PathBuf::from(value);
        }
    }
    PathBuf::from("/")
}

fn absolutize(path: &Path) -> PathBuf {
    if path.is_absolute() {
        return path.to_path_buf();
    }
    std::env::current_dir()
        .unwrap_or_else(|_| PathBuf::from("/"))
        .join(path)
}

fn default_data_root() -> PathBuf {
    match std::env::var("NOD_DATA_ROOT") {
        Ok(value) if !value.is_empty() => absolutize(Path::new(&value)),
        // composition.rs default `.local`, absolutized.
        _ => absolutize(Path::new(".local")),
    }
}

/// Upstream `absolutePath` preprocess: expand a leading `~`
/// (whole string or followed by a separator) against home.
fn expand_home(value: &str, home: &Path) -> String {
    let Some(rest) = value.strip_prefix('~') else {
        return value.to_string();
    };
    let windows_sep = std::env::consts::OS == "windows" && rest.starts_with('\\');
    if !rest.is_empty() && !rest.starts_with('/') && !windows_sep {
        return value.to_string();
    }
    let home_text = home.to_string_lossy().into_owned();
    if rest.is_empty() {
        home_text
    } else {
        format!("{home_text}{rest}")
    }
}

/// `nodePath.resolve`: absolutize against the cwd and collapse
/// `.`/`..` lexically, without touching the filesystem.
fn lexical_resolve(path: &Path) -> PathBuf {
    let absolute = absolutize(path);
    let mut out = PathBuf::new();
    for component in absolute.components() {
        match component {
            Component::RootDir => out.push(Path::new("/")),
            Component::Prefix(prefix) => out.push(prefix.as_os_str()),
            Component::CurDir => {}
            Component::ParentDir => {
                out.pop();
            }
            Component::Normal(part) => out.push(part),
        }
    }
    if out.as_os_str().is_empty() {
        out.push("/");
    }
    out
}

/// Resolve a path as far as it exists (upstream
/// `resolvedAsFarAsItExists`): canonicalize the deepest existing
/// ancestor, then re-append the missing tail.
fn resolved_as_far_as_exists(path: &Path) -> PathBuf {
    let mut current = path.to_path_buf();
    let mut missing: Vec<std::ffi::OsString> = Vec::new();
    loop {
        if let Ok(real) = std::fs::canonicalize(&current) {
            let mut out = real;
            for part in missing.iter().rev() {
                out.push(part);
            }
            return out;
        }
        match current.parent() {
            Some(parent) => {
                if let Some(name) = current.file_name() {
                    missing.push(name.to_os_string());
                }
                current = parent.to_path_buf();
            }
            None => return path.to_path_buf(),
        }
    }
}

/// Path-component containment of `real` under any keep-out entry.
fn contained(real: &Path, keep: &[String]) -> bool {
    keep.iter().any(|entry| real.starts_with(Path::new(entry)))
}

fn invalid(action: &str, detail: impl std::fmt::Display) -> IntegrationError {
    IntegrationError::new(
        400,
        format!("Invalid {action} arguments: {detail}. Nothing was changed."),
    )
}

/// Upstream `absolute` refine (post tilde expansion): 1..=4096
/// UTF-16 units and absolute (plus the Windows drive rule).
fn absolute_string(value: &str, field: &str, home: &Path) -> Result<String, String> {
    let expanded = expand_home(value, home);
    let len = utf16_len(&expanded);
    if !(1..=4096).contains(&len) {
        return Err(format!("{field}: must be 1 to 4096 characters"));
    }
    let mut valid = Path::new(&expanded).is_absolute();
    if valid && std::env::consts::OS == "windows" {
        valid = expanded.get(2..).is_none_or(|rest| !rest.contains(':'));
    }
    if !valid {
        return Err(format!("{field}: Use an absolute path."));
    }
    Ok(expanded)
}

fn validate_trash_paths(args: &Value, home: &Path) -> Result<Vec<String>, IntegrationError> {
    let invalid = || {
        IntegrationError::new(
            400,
            "Invalid LOCAL_FILES_TRASH arguments: paths must be 1 to 200 absolute paths. Nothing was changed.",
        )
    };
    let Some(paths) = args.get("paths").and_then(Value::as_array) else {
        return Err(invalid());
    };
    if paths.is_empty() || paths.len() > BATCH_LIMIT {
        return Err(invalid());
    }
    let mut out = Vec::with_capacity(paths.len());
    for path in paths {
        let Some(text) = path.as_str() else {
            return Err(invalid());
        };
        match absolute_string(text, "paths", home) {
            Ok(expanded) => out.push(expanded),
            Err(_) => return Err(invalid()),
        }
    }
    Ok(out)
}

fn is_hex64(text: &str) -> bool {
    text.len() == 64
        && text
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

fn valid_mime_type(text: &str) -> bool {
    let Some((kind, subtype)) = text.split_once('/') else {
        return false;
    };
    let part = |part: &str| {
        !part.is_empty()
            && part.bytes().all(|byte| {
                byte.is_ascii_alphanumeric()
                    || matches!(
                        byte,
                        b'!' | b'#' | b'$' | b'&' | b'^' | b'_' | b'.' | b'+' | b'-'
                    )
            })
    };
    part(kind) && part(subtype)
}

/// Upstream `workspaceFileReference` (integration-files.ts:22):
/// strict object, `name` trimmed, optional size/sha256 pin.
fn validate_workspace_file(value: &Value, action: &str) -> Result<Value, IntegrationError> {
    let bad = |detail: String| invalid(action, detail);
    let Some(map) = value.as_object() else {
        return Err(bad("file: must be an object".to_string()));
    };
    for key in map.keys() {
        if !["workspaceFile", "mimeType", "name", "size", "sha256"].contains(&key.as_str()) {
            return Err(bad(format!("file: unexpected field \"{key}\"")));
        }
    }
    let reference = map
        .get("workspaceFile")
        .and_then(Value::as_str)
        .ok_or_else(|| bad("file.workspaceFile: required".to_string()))?;
    let reference_len = utf16_len(reference);
    if !(1..=4096).contains(&reference_len) {
        return Err(bad(
            "file.workspaceFile: must be 1 to 4096 characters".to_string()
        ));
    }
    let mime = map
        .get("mimeType")
        .and_then(Value::as_str)
        .ok_or_else(|| bad("file.mimeType: required".to_string()))?;
    if !valid_mime_type(mime) {
        return Err(bad("file.mimeType: invalid mime type".to_string()));
    }
    let mut out = map.clone();
    if let Some(name) = map.get("name") {
        let Some(name) = name.as_str() else {
            return Err(bad("file.name: must be a string".to_string()));
        };
        let trimmed = name.trim();
        if trimmed.is_empty()
            || trimmed
                .chars()
                .any(|c| c == '/' || c == '\\' || (c as u32) < 0x20 || c as u32 == 0x7f)
        {
            return Err(bad("file.name: invalid name".to_string()));
        }
        out.insert("name".to_string(), json!(trimmed));
    }
    if let Some(size) = map.get("size")
        && size.as_u64().is_none()
    {
        return Err(bad("file.size: must be a nonnegative integer".to_string()));
    }
    if let Some(digest) = map.get("sha256") {
        let Some(digest) = digest.as_str() else {
            return Err(bad("file.sha256: must be a string".to_string()));
        };
        if !is_hex64(digest) {
            return Err(bad(
                "file.sha256: must be a 64-character lowercase hex digest".to_string(),
            ));
        }
    }
    Ok(Value::Object(out))
}

/// Validated executor input (upstream `Input` at :631-640).
struct Parsed {
    path: Option<String>,
    version: Option<String>,
    moves: Option<Vec<(String, String)>>,
    paths: Option<Vec<String>>,
    text: Option<String>,
    overwrite: Option<bool>,
    edits: Option<Vec<(String, String)>>,
    file: Option<Value>,
}

fn strict_object<'a>(
    args: &'a Value,
    action: &str,
    allowed: &[&str],
) -> Result<&'a Map<String, Value>, IntegrationError> {
    let Some(map) = args.as_object() else {
        return Err(invalid(action, "arguments must be an object"));
    };
    for key in map.keys() {
        if !allowed.contains(&key.as_str()) {
            return Err(invalid(action, format!("unexpected field \"{key}\"")));
        }
    }
    Ok(map)
}

fn string_field(map: &Map<String, Value>, field: &str) -> Result<String, String> {
    match map.get(field) {
        None => Err("required".to_string()),
        Some(Value::String(text)) => Ok(text.clone()),
        Some(_) => Err("must be a string".to_string()),
    }
}

fn required_string(
    map: &Map<String, Value>,
    field: &str,
    action: &str,
) -> Result<String, IntegrationError> {
    string_field(map, field).map_err(|detail| invalid(action, format!("{field}: {detail}")))
}

fn absolute_field(
    map: &Map<String, Value>,
    field: &str,
    action: &str,
    home: &Path,
) -> Result<String, IntegrationError> {
    let raw = required_string(map, field, action)?;
    absolute_string(&raw, field, home).map_err(|detail| invalid(action, detail))
}

fn optional_bool(
    map: &Map<String, Value>,
    field: &str,
    action: &str,
) -> Result<Option<bool>, IntegrationError> {
    match map.get(field) {
        None => Ok(None),
        Some(Value::Bool(flag)) => Ok(Some(*flag)),
        Some(_) => Err(invalid(action, format!("{field}: must be a boolean"))),
    }
}

/// Upstream `validate` (:642-649) over `localFileSchemas`
/// (:59-101): strict shapes, tilde-expanded absolute paths.
fn validate(action: &str, args: &Value, home: &Path) -> Result<Parsed, IntegrationError> {
    let mut parsed = Parsed {
        path: None,
        version: None,
        moves: None,
        paths: None,
        text: None,
        overwrite: None,
        edits: None,
        file: None,
    };
    match action {
        "LOCAL_FILES_LIST" | "LOCAL_FILES_CREATE_FOLDER" => {
            let map = strict_object(args, action, &["path"])?;
            parsed.path = Some(absolute_field(map, "path", action, home)?);
        }
        "LOCAL_FILES_READ" | "LOCAL_FILES_IMPORT" => {
            let map = strict_object(args, action, &["path", "version"])?;
            parsed.path = Some(absolute_field(map, "path", action, home)?);
            if let Some(version) = map.get("version") {
                let Some(version) = version.as_str() else {
                    return Err(invalid(action, "version: must be a string"));
                };
                if !is_hex64(version) {
                    return Err(invalid(
                        action,
                        "version: must be a 64-character lowercase hex digest",
                    ));
                }
                parsed.version = Some(version.to_string());
            }
        }
        "LOCAL_FILES_MOVE" => {
            let map = strict_object(args, action, &["moves"])?;
            let Some(items) = map.get("moves").and_then(Value::as_array) else {
                return Err(invalid(action, "moves: required array"));
            };
            if items.is_empty() || items.len() > BATCH_LIMIT {
                return Err(invalid(
                    action,
                    format!("moves: must contain 1 to {BATCH_LIMIT} entries"),
                ));
            }
            let mut moves = Vec::with_capacity(items.len());
            for (index, item) in items.iter().enumerate() {
                let item = strict_object(item, action, &["from", "to"])?;
                let from_raw = string_field(item, "from")
                    .map_err(|detail| invalid(action, format!("moves[{index}].from: {detail}")))?;
                let from = absolute_string(&from_raw, "from", home)
                    .map_err(|e| invalid(action, format!("moves[{index}]: {e}")))?;
                let to_raw = string_field(item, "to")
                    .map_err(|detail| invalid(action, format!("moves[{index}].to: {detail}")))?;
                let to = absolute_string(&to_raw, "to", home)
                    .map_err(|e| invalid(action, format!("moves[{index}]: {e}")))?;
                moves.push((from, to));
            }
            parsed.moves = Some(moves);
        }
        "LOCAL_FILES_TRASH" => {
            // Strict top-level shape; path detail text is the
            // landed slice's (kept verbatim above).
            strict_object(args, action, &["paths"])?;
            parsed.paths = Some(validate_trash_paths(args, home)?);
        }
        "LOCAL_FILES_WRITE" => {
            let map = strict_object(args, action, &["path", "text", "overwrite"])?;
            parsed.path = Some(absolute_field(map, "path", action, home)?);
            let text = required_string(map, "text", action)?;
            if utf16_len(&text) > WRITE_BYTES {
                return Err(invalid(
                    action,
                    format!("text: must be at most {WRITE_BYTES} characters"),
                ));
            }
            parsed.text = Some(text);
            parsed.overwrite = optional_bool(map, "overwrite", action)?;
        }
        "LOCAL_FILES_EDIT" => {
            let map = strict_object(args, action, &["path", "edits"])?;
            parsed.path = Some(absolute_field(map, "path", action, home)?);
            let Some(items) = map.get("edits").and_then(Value::as_array) else {
                return Err(invalid(action, "edits: required array"));
            };
            if items.is_empty() || items.len() > EDIT_LIMIT {
                return Err(invalid(
                    action,
                    format!("edits: must contain 1 to {EDIT_LIMIT} entries"),
                ));
            }
            let mut edits = Vec::with_capacity(items.len());
            for (index, item) in items.iter().enumerate() {
                let item = strict_object(item, action, &["oldText", "newText"])?;
                let old_text = string_field(item, "oldText").map_err(|detail| {
                    invalid(action, format!("edits[{index}].oldText: {detail}"))
                })?;
                if old_text.is_empty() {
                    return Err(invalid(
                        action,
                        format!("edits[{index}].oldText: must not be empty"),
                    ));
                }
                let new_text = string_field(item, "newText").map_err(|detail| {
                    invalid(action, format!("edits[{index}].newText: {detail}"))
                })?;
                edits.push((old_text, new_text));
            }
            parsed.edits = Some(edits);
        }
        "LOCAL_FILES_EXPORT" => {
            let map = strict_object(args, action, &["file", "path", "overwrite"])?;
            parsed.path = Some(absolute_field(map, "path", action, home)?);
            let Some(file) = map.get("file") else {
                return Err(invalid(action, "file: required"));
            };
            parsed.file = Some(validate_workspace_file(file, action)?);
            parsed.overwrite = optional_bool(map, "overwrite", action)?;
        }
        _ => return Err(invalid(action, "unknown action")),
    }
    Ok(parsed)
}

fn sha256_hex(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    digest.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// Upstream `fileVersion` (:130-133): sha256 of
/// `dev:ino:size:mtimeNs:ctimeNs` from bigint stat fields.
fn file_version(info: &std::fs::Metadata) -> String {
    sha256_hex(version_stamp(info).as_bytes())
}

#[cfg(unix)]
fn version_stamp(info: &std::fs::Metadata) -> String {
    use std::os::unix::fs::MetadataExt;
    format!(
        "{}:{}:{}:{}:{}",
        info.dev(),
        info.ino(),
        info.size(),
        info.mtime() as i128 * 1_000_000_000 + info.mtime_nsec() as i128,
        info.ctime() as i128 * 1_000_000_000 + info.ctime_nsec() as i128
    )
}

#[cfg(not(unix))]
fn version_stamp(info: &std::fs::Metadata) -> String {
    let nanos = info
        .modified()
        .ok()
        .and_then(|time| time.duration_since(std::time::UNIX_EPOCH).ok())
        .map(|elapsed| elapsed.as_nanos())
        .unwrap_or(0);
    format!("0:0:{}:{nanos}", info.len())
}

/// Upstream `fileMimeType` (shared/files.ts:51-55).
fn file_mime_type(name: &str) -> &'static str {
    const TYPES: &[(&str, &str)] = &[
        (".txt", "text/plain"),
        (".md", "text/markdown"),
        (".csv", "text/csv"),
        (".json", "application/json"),
        (".vcf", "text/vcard"),
        (".pdf", "application/pdf"),
        (".png", "image/png"),
        (".jpg", "image/jpeg"),
        (".jpeg", "image/jpeg"),
        (".webp", "image/webp"),
        (".gif", "image/gif"),
        (".avif", "image/avif"),
        (".bmp", "image/bmp"),
        (".svg", "image/svg+xml"),
        (".mp3", "audio/mpeg"),
        (".wav", "audio/wav"),
        (".webm", "audio/webm"),
        (".ogg", "audio/ogg"),
        (".m4a", "audio/mp4"),
        (".aac", "audio/aac"),
        (".flac", "audio/flac"),
        (".mp4", "video/mp4"),
        (".ogv", "video/ogg"),
        (".html", "text/html"),
        (".htm", "text/html"),
        (
            ".xlsx",
            "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        ),
        (
            ".docx",
            "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
        ),
        (
            ".pptx",
            "application/vnd.openxmlformats-officedocument.presentationml.presentation",
        ),
    ];
    match name.rfind('.') {
        Some(dot) => {
            let ext = name[dot..].to_lowercase();
            TYPES
                .iter()
                .find(|(suffix, _)| *suffix == ext)
                .map(|(_, mime)| *mime)
                .unwrap_or("application/octet-stream")
        }
        None => "application/octet-stream",
    }
}

fn iso_millis(time: std::time::SystemTime) -> String {
    let datetime = chrono::DateTime::<chrono::Utc>::from(time);
    datetime.format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string()
}

fn permission_message(path: &str) -> String {
    if std::env::consts::OS == "macos" {
        format!(
            "Nod can't open {path}. Allow Nod in System Settings, Privacy & Security, Files and Folders (or Full Disk Access), then try again."
        )
    } else {
        format!("Nod can't open {path}.")
    }
}

fn denied(error: &std::io::Error) -> bool {
    if error.kind() == std::io::ErrorKind::PermissionDenied {
        return true;
    }
    #[cfg(unix)]
    {
        matches!(error.raw_os_error(), Some(1) | Some(13))
    }
    #[cfg(not(unix))]
    {
        false
    }
}

/// Upstream `localFileRules` (:173-233) over the realpath'd
/// home and data root. `fold` lowercases off Linux; `inside`
/// is component containment (upstream's string relative check
/// differs only for `..`-prefixed file names under a root).
struct Rules {
    home: PathBuf,
    data_root: PathBuf,
}

impl Rules {
    fn platform(&self) -> &'static str {
        std::env::consts::OS
    }

    fn fold(&self, path: &Path) -> PathBuf {
        if self.platform() == "linux" {
            path.to_path_buf()
        } else {
            PathBuf::from(path.to_string_lossy().to_lowercase())
        }
    }

    fn inside(&self, root: &Path, target: &Path) -> bool {
        let root = self.fold(root);
        let target = self.fold(target);
        target == root || target.starts_with(&root)
    }

    fn same(&self, left: &Path, right: &Path) -> bool {
        if self.platform() == "linux" {
            left == right
        } else {
            left.to_string_lossy().to_lowercase() == right.to_string_lossy().to_lowercase()
        }
    }

    fn private_name(&self, name: &str) -> bool {
        const WINDOWS_HIDDEN: &[&str] = &[
            "desktop.ini",
            "thumbs.db",
            "$recycle.bin",
            "system volume information",
        ];
        const PRIVATE_FOLDERS: &[&str] = &["library", "appdata", "backups.backupdb"];
        const SECRET_EXTS: &[&str] = &[
            "pem",
            "p12",
            "pfx",
            "ppk",
            "kdbx",
            "kdb",
            "keychain",
            "keychain-db",
            "ovpn",
            "gpg",
            "asc",
            "tfstate",
            "1pux",
            "1pif",
            "env",
        ];
        let lower = name.to_lowercase();
        if name.starts_with('.') {
            return true;
        }
        if self.platform() == "windows" && WINDOWS_HIDDEN.contains(&lower.as_str()) {
            return true;
        }
        if PRIVATE_FOLDERS.contains(&lower.as_str()) {
            return true;
        }
        if let Some(dot) = lower.rfind('.')
            && SECRET_EXTS.contains(&&lower[dot + 1..])
        {
            return true;
        }
        if ["id_rsa", "id_dsa", "id_ecdsa", "id_ed25519"]
            .iter()
            .any(|prefix| lower.starts_with(prefix))
        {
            return true;
        }
        lower == "wallet.dat"
            || lower.starts_with("ntuser.dat")
            || (lower.contains("credentials") && lower.ends_with(".csv"))
            || (lower.starts_with("service-account") && lower.ends_with(".json"))
            || lower.starts_with("bitwarden_export")
    }

    fn anchor(&self, target: &Path) -> Option<PathBuf> {
        if self.inside(&self.home, target) {
            return Some(self.home.clone());
        }
        if self.platform() == "macos"
            && self.fold(target) != Path::new("/volumes")
            && self.inside(Path::new("/Volumes"), target)
            && let Some(drive) = target.components().nth(2)
        {
            return Some(Path::new("/Volumes").join(drive.as_os_str()));
        }
        if self.platform() == "windows" {
            let text = target.to_string_lossy();
            let bytes = text.as_bytes();
            let system_drive = std::env::var("SystemDrive").unwrap_or_else(|_| "C:".to_string());
            let drive_key = |key: &str| key.to_lowercase();
            if bytes.len() >= 3
                && bytes[0].is_ascii_alphabetic()
                && bytes[1] == b':'
                && (bytes[2] == b'\\' || bytes[2] == b'/')
                && drive_key(&text[..2]) != drive_key(&system_drive)
            {
                return Some(PathBuf::from(&text[..3]));
            }
        }
        if self.platform() == "linux" {
            for mount in ["/media", "/run/media"] {
                let mount_path = Path::new(mount);
                if !self.inside(mount_path, target) {
                    continue;
                }
                if let Ok(relative) = target.strip_prefix(mount_path) {
                    let mut parts = relative.components();
                    let user = parts.next();
                    let drive = parts.next();
                    if let (Some(user), Some(drive)) = (user, drive) {
                        return Some(mount_path.join(user.as_os_str()).join(drive.as_os_str()));
                    }
                }
            }
        }
        None
    }

    fn holds_data(&self, target: &Path) -> bool {
        self.inside(target, &self.data_root)
    }

    fn root(&self, target: &Path) -> bool {
        self.anchor(target)
            .is_some_and(|base| self.inside(target, &base))
    }

    fn private_path(&self, target: &Path) -> bool {
        let Some(base) = self.anchor(target) else {
            return true;
        };
        if self.inside(&self.data_root, target) {
            return true;
        }
        let skip = base
            .components()
            .filter(|c| matches!(c, Component::Normal(_)))
            .count();
        target
            .components()
            .filter_map(|component| match component {
                Component::Normal(part) => Some(part.to_string_lossy().into_owned()),
                _ => None,
            })
            .skip(skip)
            .any(|name| self.private_name(&name))
    }

    fn program(&self, name: &str) -> bool {
        const WIN: &[&str] = &[
            ".exe",
            ".com",
            ".bat",
            ".cmd",
            ".ps1",
            ".psm1",
            ".vbs",
            ".vbe",
            ".js",
            ".jse",
            ".wsf",
            ".wsh",
            ".msi",
            ".msp",
            ".msc",
            ".msix",
            ".msixbundle",
            ".appx",
            ".appxbundle",
            ".appinstaller",
            ".application",
            ".lnk",
            ".pif",
            ".scr",
            ".cpl",
            ".hta",
            ".reg",
            ".dll",
            ".xll",
            ".inf",
            ".sct",
            ".url",
            ".appref-ms",
            ".jar",
            ".chm",
            ".scf",
            ".iso",
            ".img",
            ".vhd",
            ".vhdx",
            ".library-ms",
            ".searchconnector-ms",
            ".settingcontent-ms",
        ];
        const MAC: &[&str] = &[
            ".command",
            ".tool",
            ".terminal",
            ".app",
            ".pkg",
            ".mpkg",
            ".dmg",
            ".mobileconfig",
            ".workflow",
            ".scpt",
            ".scptd",
            ".applescript",
            ".sh",
            ".bash",
            ".zsh",
            ".jar",
            ".webloc",
            ".inetloc",
            ".fileloc",
        ];
        const LINUX: &[&str] = &[
            ".sh",
            ".bash",
            ".desktop",
            ".run",
            ".appimage",
            ".jar",
            ".flatpak",
            ".flatpakref",
            ".flatpakrepo",
        ];
        let Some(dot) = name.rfind('.') else {
            return false;
        };
        let ext = name[dot..].to_lowercase();
        match self.platform() {
            "windows" => WIN.contains(&ext.as_str()),
            "macos" => MAC.contains(&ext.as_str()),
            "linux" => LINUX.contains(&ext.as_str()),
            _ => false,
        }
    }

    fn executable(&self, name: &str, mode: u32) -> bool {
        self.program(name) || (self.platform() != "windows" && mode & 0o111 != 0)
    }
}

/// Workspace bytes source for `LOCAL_FILES_EXPORT` (upstream
/// integrations-layer `readWorkspaceFile` + `workspaceBytes`
/// pin checks). Absent, EXPORT answers upstream's 503
/// `Workspace files are unavailable.`
#[async_trait::async_trait]
pub trait LocalWorkspaceRead: Send + Sync {
    async fn read_workspace_file(
        &self,
        file: &Value,
        cancel: Option<CancellationToken>,
    ) -> Result<Vec<u8>, IntegrationError>;
}

/// Production `LocalWorkspaceRead` over the slice-9 workspace
/// artifact channel (upstream integrations-layer
/// `readWorkspaceFile`): the `workspaceFile` reference names
/// `<threadId>/<relative path>` (optionally in the container
/// absolute form `/workspace/<threadId>/<relative path>`), and
/// the bytes come from `Workspace::read_artifact`, so
/// confinement is the landed artifact rules by construction —
/// lexical escape rejection host-side (`workspace_relative`)
/// plus the container `O_NOFOLLOW` dir-walk — with size and
/// identity drift failing closed in the substrate before the
/// caller's pin check runs.
pub struct WorkspaceArtifactRead {
    workspace: Arc<dyn nod_ports::Workspace>,
}

impl WorkspaceArtifactRead {
    pub fn new(workspace: Arc<dyn nod_ports::Workspace>) -> Self {
        Self { workspace }
    }
}

/// Split a `workspaceFile` reference into `(thread_id, relative
/// path)`; fail closed (plain raw-throw shape) on anything that
/// cannot name a file inside a thread workspace. Lexical
/// confinement of the relative path itself stays with the
/// artifact substrate (`workspace_relative`).
fn workspace_reference(reference: &str) -> Result<(String, String), IntegrationError> {
    let bad = || {
        plain(format!(
            "The workspace file reference '{reference}' does not name a file in a task workspace."
        ))
    };
    let rest = reference.strip_prefix("/workspace/").unwrap_or(reference);
    let Some((thread_id, path)) = rest.split_once('/') else {
        return Err(bad());
    };
    if path.is_empty() || !nod_providers::workspace::protocol::valid_thread_id(thread_id) {
        return Err(bad());
    }
    Ok((thread_id.to_string(), path.to_string()))
}

/// Map an artifact-channel failure onto the executor's raw-throw
/// shapes: missing files surface the substrate's verbatim
/// upstream detail at 404, an unavailable workspace stays the
/// fail-closed 503, cancellation mirrors the service's own
/// cancelled shape, and everything else is a plain 400. The
/// integrations caller marks every local-files error `notRun`.
fn workspace_read_error(error: nod_ports::WorkspaceError) -> IntegrationError {
    let code = error.code;
    let message = error.detail.clone().unwrap_or_else(|| error.to_string());
    match code {
        nod_ports::WorkspaceErrorCode::Missing => IntegrationError::new(404, message),
        nod_ports::WorkspaceErrorCode::Unavailable => IntegrationError::new(503, message),
        nod_ports::WorkspaceErrorCode::Cancelled => {
            IntegrationError::new(502, "The connected request was cancelled.")
        }
        _ => plain(message),
    }
}

#[async_trait::async_trait]
impl LocalWorkspaceRead for WorkspaceArtifactRead {
    async fn read_workspace_file(
        &self,
        file: &Value,
        cancel: Option<CancellationToken>,
    ) -> Result<Vec<u8>, IntegrationError> {
        let reference = file
            .get("workspaceFile")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let (thread_id, path) = workspace_reference(reference)?;
        let signal = cancel.unwrap_or_default();
        self.workspace
            .read_artifact(&thread_id, &path, FILE_BYTES, None, signal)
            .await
            .map_err(workspace_read_error)
    }
}

/// The local-files service (upstream `createLocalFiles`).
pub struct LocalFilesService {
    pool: PgPool,
    owner_id: String,
    trash: Arc<dyn nod_ports::Trash>,
    available: bool,
    home: PathBuf,
    data_root: PathBuf,
    workspace_read: Option<Arc<dyn LocalWorkspaceRead>>,
}

impl LocalFilesService {
    pub fn new(pool: PgPool, owner_id: String, trash: Arc<dyn nod_ports::Trash>) -> Self {
        Self {
            pool,
            owner_id,
            trash,
            available: true,
            home: default_home(),
            data_root: default_data_root(),
            workspace_read: None,
        }
    }

    /// Test/host seam for upstream's `available` option.
    pub fn with_availability(mut self, available: bool) -> Self {
        self.available = available;
        self
    }

    /// Override the home directory (upstream `options.home`):
    /// tilde expansion base.
    pub fn with_home(mut self, home: PathBuf) -> Self {
        self.home = home;
        self
    }

    /// Override Nod's data root (upstream `options.dataRoot`).
    pub fn with_data_root(mut self, data_root: PathBuf) -> Self {
        self.data_root = data_root;
        self
    }

    /// Wire the workspace reader `LOCAL_FILES_EXPORT` needs.
    pub fn with_workspace_read(mut self, reader: Arc<dyn LocalWorkspaceRead>) -> Self {
        self.workspace_read = Some(reader);
        self
    }

    pub fn available(&self) -> bool {
        self.available
    }

    fn rules(&self) -> Rules {
        Rules {
            home: std::fs::canonicalize(&self.home).unwrap_or_else(|_| self.home.clone()),
            data_root: std::fs::canonicalize(&self.data_root)
                .unwrap_or_else(|_| self.data_root.clone()),
        }
    }

    pub async fn enabled(&self) -> Result<bool, IntegrationError> {
        if !self.available {
            return Ok(false);
        }
        let prefs = crate::account::read_preferences(&self.pool, &self.owner_id)
            .await
            .map_err(internal)?;
        Ok(prefs.local_files_enabled)
    }

    async fn assert_enabled(&self) -> Result<(), IntegrationError> {
        if !self.available {
            return Err(unavailable());
        }
        if !self.enabled().await? {
            return Err(IntegrationError::new(403, DISABLED));
        }
        Ok(())
    }

    /// Current keep-out list (upstream `keptOut`).
    pub async fn kept_out(&self) -> Result<Vec<String>, IntegrationError> {
        let prefs = crate::account::read_preferences(&self.pool, &self.owner_id)
            .await
            .map_err(internal)?;
        Ok(prefs.local_keep_out)
    }

    /// Add one folder to the keep-out list (upstream `keepOut` +
    /// `addKeepOut`, limit 100): absolute path in, resolved
    /// as-far-as-exists, deduped with the upstream 409 text.
    pub async fn keep_out_add(&self, path: &str) -> Result<Vec<String>, IntegrationError> {
        if !self.available {
            return Err(unavailable());
        }
        let input = absolute_string(path.trim(), "path", &self.home).map_err(|_| {
            IntegrationError::new(400, "Name the absolute path to keep Nod out of.")
        })?;
        let real = resolved_as_far_as_exists(&lexical_resolve(Path::new(&input)))
            .to_string_lossy()
            .into_owned();
        let mut tx = self.pool.begin().await.map_err(internal)?;
        crate::account::lock_account_tx(&mut tx, &self.owner_id)
            .await
            .map_err(internal)?;
        let row: Option<(Vec<String>,)> = sqlx::query_as(
            "INSERT INTO preferences(owner_id,local_keep_out) VALUES($1,ARRAY[$2::text]) \
             ON CONFLICT(owner_id) DO UPDATE SET local_keep_out=CASE \
               WHEN $2::text=ANY(preferences.local_keep_out) THEN preferences.local_keep_out \
               ELSE array_append(preferences.local_keep_out,$2::text) END \
             WHERE $2::text=ANY(preferences.local_keep_out) \
                OR cardinality(preferences.local_keep_out) < $3::int \
             RETURNING local_keep_out AS list",
        )
        .bind(&self.owner_id)
        .bind(&real)
        .bind(KEEP_OUT_LIMIT as i32)
        .fetch_optional(tx.as_mut())
        .await
        .map_err(internal)?;
        tx.commit().await.map_err(internal)?;
        row.map(|(list,)| list).ok_or_else(|| {
            IntegrationError::new(
                409,
                format!(
                    "The keep-out list already has {KEEP_OUT_LIMIT} folders. The owner can remove some in Settings."
                ),
            )
        })
    }

    /// Remove one folder from the keep-out list (upstream
    /// `letIn`/`removeKeepOut`): exact-entry removal, returning
    /// the remaining list (empty when no preferences row exists).
    pub async fn keep_out_remove(&self, path: &str) -> Result<Vec<String>, IntegrationError> {
        if !self.available {
            return Err(unavailable());
        }
        let mut tx = self.pool.begin().await.map_err(internal)?;
        crate::account::lock_account_tx(&mut tx, &self.owner_id)
            .await
            .map_err(internal)?;
        let row: Option<(Vec<String>,)> = sqlx::query_as(
            "UPDATE preferences SET local_keep_out=array_remove(local_keep_out,$2) \
             WHERE owner_id=$1 RETURNING local_keep_out AS list",
        )
        .bind(&self.owner_id)
        .bind(path)
        .fetch_optional(tx.as_mut())
        .await
        .map_err(internal)?;
        tx.commit().await.map_err(internal)?;
        Ok(row.map(|(list,)| list).unwrap_or_default())
    }
}

fn outside_error(shown: &str) -> IntegrationError {
    IntegrationError::new(
        403,
        format!(
            "{shown} is outside your home folder and drives, private (hidden, a secret or Nod's own data), or the root of a drive."
        ),
    )
}

fn kept_error(shown: &str) -> IntegrationError {
    IntegrationError::new(
        403,
        format!("The owner told Nod to keep out of {shown}. Nothing was changed."),
    )
}

fn maybe_lstat(path: &Path) -> Option<std::fs::Metadata> {
    std::fs::symlink_metadata(path).ok()
}

/// Upstream `contained` (:327-344).
fn contained_checked(
    rules: &Rules,
    real: &Path,
    keep: &[String],
    allow_root: bool,
    shown: &str,
    write: bool,
) -> Result<PathBuf, IntegrationError> {
    if rules.private_path(real)
        || (!allow_root && rules.root(real))
        || (write && rules.holds_data(real))
    {
        return Err(outside_error(shown));
    }
    if contained(real, keep)
        || (write
            && keep
                .iter()
                .any(|entry| rules.inside(real, Path::new(entry))))
    {
        return Err(kept_error(shown));
    }
    Ok(real.to_path_buf())
}

/// Upstream `existing` (:346-364): lexical confine first, then
/// the realpath confine (symlink escapes land here).
fn existing_checked(
    rules: &Rules,
    path: &str,
    keep: &[String],
    allow_root: bool,
    write: bool,
    shown: &str,
) -> Result<PathBuf, IntegrationError> {
    let lexical = lexical_resolve(Path::new(path));
    if rules.private_path(&lexical) {
        return Err(outside_error(shown));
    }
    if contained(&lexical, keep) {
        return Err(kept_error(shown));
    }
    match std::fs::canonicalize(&lexical) {
        Ok(real) => contained_checked(rules, &real, keep, allow_root, shown, write),
        Err(error) => {
            if denied(&error) {
                Err(IntegrationError::new(403, permission_message(path)))
            } else {
                Err(IntegrationError::new(
                    404,
                    format!("{path} does not exist."),
                ))
            }
        }
    }
}

/// Upstream `entry` (:366-382): confine the parent as existing,
/// then the final component as a write target.
fn entry_checked(rules: &Rules, path: &str, keep: &[String]) -> Result<PathBuf, IntegrationError> {
    let resolved = lexical_resolve(Path::new(path));
    let parent = resolved
        .parent()
        .map(|parent| parent.to_path_buf())
        .unwrap_or_else(|| PathBuf::from("/"));
    let name = resolved
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_default();
    let parent = existing_checked(rules, &parent.to_string_lossy(), keep, true, false, path)?;
    #[cfg(target_os = "windows")]
    {
        if maybe_lstat(&parent.join(&name)).is_some()
            && let Ok(entries) = std::fs::read_dir(&parent)
            && !entries.flatten().any(|entry| {
                entry.file_name().to_string_lossy().to_lowercase() == name.to_lowercase()
            })
        {
            return Err(outside_error(path));
        }
    }
    contained_checked(rules, &parent.join(&name), keep, false, path, true)
}

/// Upstream `resolver` (:384-388).
fn resolver_checked(
    rules: &Rules,
    action: &str,
    keep: &[String],
    path: &str,
) -> Result<PathBuf, IntegrationError> {
    match action {
        "LOCAL_FILES_LIST" => existing_checked(rules, path, keep, true, false, path),
        "LOCAL_FILES_READ" | "LOCAL_FILES_IMPORT" => {
            existing_checked(rules, path, keep, false, false, path)
        }
        _ => entry_checked(rules, path, keep),
    }
}

/// Upstream `present` (:390-394).
fn present_checked(
    rules: &Rules,
    path: &str,
    keep: &[String],
) -> Result<PathBuf, IntegrationError> {
    let source = entry_checked(rules, path, keep)?;
    if maybe_lstat(&source).is_none() {
        return Err(IntegrationError::new(
            404,
            format!("{path} does not exist."),
        ));
    }
    Ok(source)
}

/// Upstream `unchanged` (:396-399).
fn unchanged_checked(
    rules: &Rules,
    target: &Path,
    keep: &[String],
) -> Result<(), IntegrationError> {
    let shown = target.to_string_lossy().into_owned();
    let resolved = entry_checked(rules, &shown, keep)?;
    if !rules.same(&resolved, target) {
        return Err(IntegrationError::new(
            409,
            format!("The folder of {shown} changed. Nothing was changed."),
        ));
    }
    Ok(())
}

/// Upstream `bound` (:688-695).
fn bound_checked(
    rules: &Rules,
    resolved: &Path,
    requested: &str,
) -> Result<PathBuf, IntegrationError> {
    if !rules.same(resolved, Path::new(requested)) {
        return Err(IntegrationError::new(
            409,
            format!(
                "{requested} now leads somewhere else than when this action was checked. Nothing was changed."
            ),
        ));
    }
    Ok(resolved.to_path_buf())
}

/// Upstream `target` (:696-706): resolve + bind, with read
/// failures marked notRun.
fn target_checked(
    rules: &Rules,
    action: &str,
    keep: &[String],
    path: &str,
) -> Result<PathBuf, IntegrationError> {
    let result = resolver_checked(rules, action, keep, path)
        .and_then(|resolved| bound_checked(rules, &resolved, path));
    match result {
        Err(error) if matches!(action, "LOCAL_FILES_READ" | "LOCAL_FILES_IMPORT") => {
            Err(not_run(error))
        }
        other => other,
    }
}

fn extension_with_dot(path: &Path) -> String {
    path.extension()
        .map(|ext| format!(".{}", ext.to_string_lossy().to_lowercase()))
        .unwrap_or_default()
}

/// Upstream `destination` (:714-728): target plus the
/// program/shortcut refusal for new names.
fn destination_checked(
    rules: &Rules,
    action: &str,
    keep: &[String],
    path: &str,
    source: Option<&Path>,
) -> Result<PathBuf, IntegrationError> {
    let resolved = target_checked(rules, action, keep, path)?;
    let shown = resolved.to_string_lossy().into_owned();
    let same_ext =
        source.is_some_and(|source| extension_with_dot(source) == extension_with_dot(&resolved));
    let trailing_bad =
        std::env::consts::OS == "windows" && (shown.ends_with('.') || shown.ends_with(' '));
    if (rules.program(&shown) && !same_ext) || trailing_bad {
        return Err(IntegrationError::new(
            400,
            format!("{path} would be a program or shortcut. Nod only creates plain files."),
        ));
    }
    Ok(resolved)
}

fn taken_error(target: &str) -> IntegrationError {
    IntegrationError::new(409, format!("{target} already exists."))
}

fn place_fail(error: &std::io::Error, target: &str) -> IntegrationError {
    if error.kind() == std::io::ErrorKind::AlreadyExists {
        taken_error(target)
    } else {
        io_plain(error)
    }
}

fn is_exdev(error: &std::io::Error) -> bool {
    #[cfg(unix)]
    {
        error.raw_os_error() == Some(libc::EXDEV)
    }
    #[cfg(windows)]
    {
        error.raw_os_error() == Some(17)
    }
    #[cfg(not(any(unix, windows)))]
    {
        false
    }
}

fn symlink_create(original: &Path, link: &Path) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(original, link)
    }
    #[cfg(windows)]
    {
        std::os::windows::fs::symlink_file(original, link)
    }
    #[cfg(not(any(unix, windows)))]
    {
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "symlinks unsupported",
        ))
    }
}

fn copy_exclusive(source: &Path, target: &Path) -> Result<(), IntegrationError> {
    let shown = target.to_string_lossy().into_owned();
    let mut dest = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(target)
        .map_err(|error| place_fail(&error, &shown))?;
    let mut src = std::fs::File::open(source).map_err(|error| io_plain(&error))?;
    std::io::copy(&mut src, &mut dest).map_err(|error| io_plain(&error))?;
    Ok(())
}

fn copy_dir_exclusive(source: &Path, target: &Path) -> Result<(), IntegrationError> {
    let shown = target.to_string_lossy().into_owned();
    for entry in std::fs::read_dir(source).map_err(|error| io_plain(&error))? {
        let entry = entry.map_err(|error| io_plain(&error))?;
        let from = entry.path();
        let to = target.join(entry.file_name());
        let info = std::fs::symlink_metadata(&from).map_err(|error| io_plain(&error))?;
        if info.is_dir() {
            std::fs::create_dir(&to).map_err(|error| place_fail(&error, &shown))?;
            copy_dir_exclusive(&from, &to)?;
        } else if info.file_type().is_symlink() {
            let pointer = std::fs::read_link(&from).map_err(|error| io_plain(&error))?;
            symlink_create(&pointer, &to).map_err(|error| place_fail(&error, &shown))?;
        } else if info.is_file() {
            copy_exclusive(&from, &to)?;
        } else {
            return Err(plain(format!(
                "{} is not a file, folder or link.",
                from.to_string_lossy()
            )));
        }
    }
    Ok(())
}

/// Upstream `removeCopied` (:144-152): delete the copied
/// source tree bottom-up after a cross-device copy.
fn remove_copied(source: &Path, copy: &Path) -> Result<(), IntegrationError> {
    for entry in std::fs::read_dir(copy).map_err(|error| io_plain(&error))? {
        let entry = entry.map_err(|error| io_plain(&error))?;
        let copied = entry.path();
        let original = source.join(entry.file_name());
        let info = std::fs::symlink_metadata(&copied).map_err(|error| io_plain(&error))?;
        if info.is_dir() {
            remove_copied(&original, &copied)?;
        } else {
            std::fs::remove_file(&original).map_err(|error| io_plain(&error))?;
        }
    }
    std::fs::remove_dir(source).map_err(|error| io_plain(&error))
}

/// Upstream `place` (:418-485): move without overwriting,
/// link-then-copy for files, rename with an EXDEV copy
/// fallback for folders, verbatim relative links rejected
/// across folders.
fn place_checked(
    rules: &Rules,
    source: &Path,
    target: &Path,
    keep: &[String],
) -> Result<(), IntegrationError> {
    unchanged_checked(rules, target, keep)?;
    let shown = target.to_string_lossy().into_owned();
    let info = std::fs::symlink_metadata(source).map_err(|error| io_plain(&error))?;
    let current = maybe_lstat(target);
    #[cfg(unix)]
    {
        if std::env::consts::OS != "linux"
            && let Some(current) = &current
        {
            use std::os::unix::fs::MetadataExt;
            if info.ino() != 0
                && info.ino() == current.ino()
                && info.dev() == current.dev()
                && source != target
                && source.to_string_lossy().to_lowercase()
                    == target.to_string_lossy().to_lowercase()
            {
                return std::fs::rename(source, target).map_err(|error| io_plain(&error));
            }
        }
    }
    if current.is_some() {
        return Err(taken_error(&shown));
    }
    if info.is_file() {
        let linked = match std::fs::hard_link(source, target) {
            Ok(()) => true,
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                return Err(place_fail(&error, &shown));
            }
            Err(_) => false,
        };
        if !linked {
            copy_exclusive(source, target)?;
        }
        return std::fs::remove_file(source).map_err(|error| {
            let _ = std::fs::remove_file(target);
            io_plain(&error)
        });
    }
    if info.is_dir() {
        let windows = std::env::consts::OS == "windows";
        if !windows {
            std::fs::create_dir(target).map_err(|error| place_fail(&error, &shown))?;
        }
        return match std::fs::rename(source, target) {
            Ok(()) => Ok(()),
            Err(error) if !is_exdev(&error) => {
                if !windows {
                    let _ = std::fs::remove_dir(target);
                }
                Err(place_fail(&error, &shown))
            }
            Err(_) => {
                if windows {
                    std::fs::create_dir(target).map_err(|error| place_fail(&error, &shown))?;
                }
                if let Err(copy_error) = copy_dir_exclusive(source, target) {
                    let _ = std::fs::remove_dir_all(target);
                    return Err(copy_error);
                }
                remove_copied(source, target)
            }
        };
    }
    if info.file_type().is_symlink() {
        let pointer = std::fs::read_link(source).map_err(|error| io_plain(&error))?;
        if !pointer.is_absolute() && source.parent() != target.parent() {
            return Err(plain(format!(
                "{} is a relative link, so moving it to another folder would change where it points.",
                source.to_string_lossy()
            )));
        }
        symlink_create(&pointer, target).map_err(|error| place_fail(&error, &shown))?;
        return std::fs::remove_file(source).map_err(|error| {
            let _ = std::fs::remove_file(target);
            io_plain(&error)
        });
    }
    Err(plain(format!(
        "{} is not a file, folder or link.",
        source.to_string_lossy()
    )))
}

/// Upstream `regularFile` (:487-493).
fn regular_file_checked(
    rules: &Rules,
    path: &Path,
) -> Result<Option<std::fs::Metadata>, IntegrationError> {
    let shown = path.to_string_lossy().into_owned();
    let Some(info) = maybe_lstat(path) else {
        return Ok(None);
    };
    if !info.is_file() {
        return Err(plain(format!("{shown} is not a regular file.")));
    }
    #[cfg(unix)]
    let mode = {
        use std::os::unix::fs::MetadataExt;
        info.mode()
    };
    #[cfg(not(unix))]
    let mode = 0;
    if rules.executable(&shown, mode) {
        return Err(plain(format!(
            "{shown} is executable. Nod only changes plain files."
        )));
    }
    Ok(Some(info))
}

/// Upstream `quarantine` (:562-572), best-effort. Linux: no-op.
fn quarantine(path: &Path) {
    #[cfg(target_os = "windows")]
    {
        let zone = format!("{}:Zone.Identifier", path.to_string_lossy());
        let _ = std::fs::write(zone, "[ZoneTransfer]\r\nZoneId=3\r\n");
    }
    #[cfg(target_os = "macos")]
    {
        let stamp = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|elapsed| elapsed.as_secs())
            .unwrap_or(0);
        let _ = std::process::Command::new("/usr/bin/xattr")
            .args([
                "-w",
                "com.apple.quarantine",
                &format!("0081;{stamp:x};Nod;"),
                &path.to_string_lossy(),
            ])
            .status();
    }
    #[cfg(not(any(target_os = "windows", target_os = "macos")))]
    {
        let _ = path;
    }
}

/// Upstream `changedRead` (:134-141).
fn changed_read(path: &str, reason: Option<String>) -> IntegrationError {
    let suffix = reason
        .map(|reason| format!(" {reason}"))
        .unwrap_or_default();
    not_run(IntegrationError::new(
        409,
        format!("{path} changed after this file read was checked.{suffix}"),
    ))
}

fn check_read_version(
    path: &Path,
    file: &std::fs::File,
    version: Option<&str>,
) -> Result<(), IntegrationError> {
    let Some(version) = version else {
        return Ok(());
    };
    let shown = path.to_string_lossy().into_owned();
    let opened = file.metadata().map_err(|error| io_plain(&error))?;
    if file_version(&opened) != version {
        return Err(changed_read(&shown, None));
    }
    match std::fs::symlink_metadata(path) {
        Ok(current) => {
            if file_version(&current) != version {
                return Err(changed_read(&shown, None));
            }
            Ok(())
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            Err(changed_read(&shown, Some(error.to_string())))
        }
        Err(error) => Err(io_plain(&error)),
    }
}

/// Upstream `readFile` (:574-615): lstat, no-follow open,
/// dev/ino identity, version checks around the read. Errors
/// before the read starts are marked notRun.
fn read_local_file(
    path: &Path,
    limit: usize,
    version: Option<&str>,
    complete: bool,
) -> Result<(u64, Vec<u8>), IntegrationError> {
    let shown = path.to_string_lossy().into_owned();
    let checked = std::fs::symlink_metadata(path).map_err(|error| not_run(io_plain(&error)))?;
    if !checked.is_file() {
        return Err(not_run(plain(format!("{shown} is not a file."))));
    }
    let mut options = std::fs::OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    }
    let file = options
        .open(path)
        .map_err(|error| not_run(io_plain(&error)))?;
    let mut read_started = false;
    let outcome: Result<(u64, Vec<u8>), IntegrationError> = (|| {
        let opened = file.metadata().map_err(|error| io_plain(&error))?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            if opened.dev() != checked.dev() || opened.ino() != checked.ino() {
                return Err(plain(format!("{shown} changed while Nod was opening it.")));
            }
        }
        check_read_version(path, &file, version)?;
        let size = opened.len();
        if complete && size > limit as u64 {
            return Err(not_run(plain(format!(
                "Files up to {} MB can be copied.",
                limit / 1024 / 1024
            ))));
        }
        let want = size.min(limit as u64) as usize;
        read_started = true;
        let mut buffer = vec![0u8; want];
        let mut filled = 0usize;
        let mut reader = &file;
        while filled < want {
            match reader.read(&mut buffer[filled..]) {
                Ok(0) => break,
                Ok(read) => filled += read,
                Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(error) => return Err(io_plain(&error)),
            }
        }
        buffer.truncate(filled);
        check_read_version(path, &file, version)?;
        Ok((size, buffer))
    })();
    match outcome {
        Ok(value) => Ok(value),
        Err(error) => {
            if read_started {
                Err(error)
            } else {
                Err(not_run(error))
            }
        }
    }
}

impl LocalFilesService {
    /// Upstream `trashReady` (:401-407).
    async fn trash_ready(&self) -> Result<(), IntegrationError> {
        if !self.trash.ready().await {
            return Err(IntegrationError::new(503, TRASH_UNAVAILABLE));
        }
        Ok(())
    }

    /// Upstream `toTrash` (:409-412).
    async fn to_trash(
        &self,
        source: &Path,
        cancel: &Option<CancellationToken>,
    ) -> Result<(), IntegrationError> {
        if cancel.as_ref().is_some_and(|token| token.is_cancelled()) {
            return Err(not_run(Self::cancelled()));
        }
        self.trash_ready().await.map_err(not_run)?;
        self.trash.put(source).await.map_err(plain)
    }
}

/// Write `data` to a fresh temp path (`wx`), upstream
/// `writeFile(temporary, {flag: 'wx'})`.
fn write_new_file(path: &Path, data: &[u8]) -> Result<(), IntegrationError> {
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
        .map_err(|error| io_plain(&error))?;
    match file.write_all(data) {
        Ok(()) => Ok(()),
        Err(error) => {
            drop(file);
            let _ = std::fs::remove_file(path);
            Err(io_plain(&error))
        }
    }
}

fn mkdtemp_folder(folder: &Path) -> Result<PathBuf, IntegrationError> {
    let mut last = std::io::Error::from(std::io::ErrorKind::AlreadyExists);
    for _ in 0..16 {
        let candidate = folder.join(format!(".nod-{}", uuid::Uuid::new_v4()));
        match std::fs::create_dir(&candidate) {
            Ok(()) => return Ok(candidate),
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                last = error;
            }
            Err(error) => return Err(io_plain(&error)),
        }
    }
    Err(io_plain(&last))
}

impl LocalFilesService {
    /// Upstream `replace` (:495-560): stage the new bytes in a
    /// temp sibling, back the previous version up under a hard
    /// link, trash the original, then place the temp. Returns
    /// `Some("moved to the Trash")` when a previous version was
    /// replaced.
    #[allow(clippy::too_many_arguments)]
    async fn replace(
        &self,
        rules: &Rules,
        path: &Path,
        data: &[u8],
        is_text: bool,
        previous: Option<&std::fs::Metadata>,
        keep: &[String],
        cancel: &Option<CancellationToken>,
    ) -> Result<Option<&'static str>, IntegrationError> {
        if is_text && data.len() > WRITE_BYTES {
            return Err(not_run(plain(
                "The file text must be at most 1 MB. Nothing was changed.",
            )));
        }
        if previous.is_some() {
            self.trash_ready().await.map_err(not_run)?;
        }
        let folder = path.parent().unwrap_or(Path::new("/")).to_path_buf();
        let temporary = folder.join(format!(".nod-{}.tmp", uuid::Uuid::new_v4()));
        write_new_file(&temporary, data).map_err(not_run)?;
        let Some(previous) = previous else {
            return place_checked(rules, &temporary, path, keep)
                .inspect_err(|_error| {
                    let _ = std::fs::remove_file(&temporary);
                })
                .map(|()| None);
        };
        let mut backup_folder = PathBuf::new();
        let mut backup: Option<PathBuf> = None;
        let mut step: Result<(), IntegrationError> = (|| {
            let folder_created = mkdtemp_folder(&folder)?;
            backup_folder = folder_created;
            let basename = path
                .file_name()
                .map(|name| name.to_string_lossy().into_owned())
                .unwrap_or_default();
            backup = Some(backup_folder.join(&basename));
            Ok(())
        })();
        if step.is_ok() {
            step = (|| {
                #[cfg(unix)]
                {
                    use std::os::unix::fs::{MetadataExt, PermissionsExt};
                    std::fs::set_permissions(
                        &temporary,
                        std::fs::Permissions::from_mode(previous.mode() & 0o7777),
                    )
                    .map_err(|error| io_plain(&error))?;
                }
                let backup_path = backup.as_deref().ok_or_else(|| {
                    io_plain(&std::io::Error::new(
                        std::io::ErrorKind::InvalidInput,
                        "backup folder missing",
                    ))
                })?;
                if std::fs::hard_link(path, backup_path).is_err() {
                    std::fs::copy(path, backup_path).map_err(|error| io_plain(&error))?;
                }
                unchanged_checked(rules, path, keep)?;
                Ok(())
            })();
        }
        if step.is_ok() {
            step = self.to_trash(path, cancel).await;
        } else {
            step = step.map_err(not_run);
        }
        if let Err(error) = step {
            let _ = std::fs::remove_file(&temporary);
            let lost = backup.is_some()
                && maybe_lstat(path).is_none()
                && backup
                    .as_deref()
                    .is_some_and(|candidate| maybe_lstat(candidate).is_some());
            let restored = lost
                && backup
                    .as_deref()
                    .is_some_and(|candidate| place_checked(rules, candidate, path, keep).is_ok());
            if !backup_folder.as_os_str().is_empty() {
                let _ = std::fs::remove_dir_all(&backup_folder);
            }
            if lost {
                let shown = path.to_string_lossy().into_owned();
                return Err(IntegrationError::new(
                    409,
                    if restored {
                        format!(
                            "{shown} is unchanged. The Trash answered too late, so a copy of it may also be in the Trash."
                        )
                    } else {
                        format!(
                            "{shown} went to the Trash, but its new version wasn't saved. It can be restored from the Trash."
                        )
                    },
                ));
            }
            return Err(error);
        }
        if let Err(_place_error) = place_checked(rules, &temporary, path, keep) {
            let _ = std::fs::remove_file(&temporary);
            let restored = backup
                .as_deref()
                .is_some_and(|candidate| place_checked(rules, candidate, path, keep).is_ok());
            let _ = std::fs::remove_dir_all(&backup_folder);
            let shown = path.to_string_lossy().into_owned();
            return Err(IntegrationError::new(
                409,
                if restored {
                    format!(
                        "{shown} was not replaced and is unchanged. A copy of it is in the Trash."
                    )
                } else {
                    format!("{shown} was not replaced. Its previous version is in the Trash.")
                },
            ));
        }
        let _ = std::fs::remove_dir_all(&backup_folder);
        Ok(Some("moved to the Trash"))
    }
}

impl LocalFilesService {
    /// Keep-out path validation shared by prepare/execute
    /// (upstream `keepOut` parse): trimmed absolute string or
    /// the upstream 400 text; returns the expanded string.
    fn keep_out_path(&self, args: &Value) -> Result<String, IntegrationError> {
        let bad = || IntegrationError::new(400, "Name the absolute path to keep Nod out of.");
        let Some(raw) = args.get("path").and_then(Value::as_str) else {
            return Err(bad());
        };
        let Some(object) = args.as_object() else {
            return Err(bad());
        };
        if object.keys().any(|key| key != "path") {
            return Err(bad());
        }
        absolute_string(raw.trim(), "path", &self.home).map_err(|_| bad())
    }

    /// Upstream `prepare` (:651-674) over a supplied keep-out
    /// list (the public wrapper reads it from preferences).
    async fn prepare_with(
        &self,
        action: &str,
        args: &Value,
        keep: &[String],
    ) -> Result<Value, IntegrationError> {
        if action == "LOCAL_FILES_KEEP_OUT" {
            let input = self.keep_out_path(args)?;
            let resolved = resolved_as_far_as_exists(&lexical_resolve(Path::new(&input)));
            return Ok(json!({
                "path": resolved.to_string_lossy().into_owned(),
            }));
        }
        let parsed = validate(action, args, &self.home)?;
        let rules = self.rules();
        let resolved_text = |path: &Path| path.to_string_lossy().into_owned();
        if let Some(moves) = &parsed.moves {
            let mut out = Vec::with_capacity(moves.len());
            for (from, to) in moves {
                let from = resolver_checked(&rules, action, keep, from)?;
                let to = resolver_checked(&rules, action, keep, to)?;
                out.push(json!({
                    "from": resolved_text(&from),
                    "to": resolved_text(&to),
                }));
            }
            return Ok(json!({ "moves": out }));
        }
        if let Some(paths) = &parsed.paths {
            let mut out = Vec::with_capacity(paths.len());
            for path in paths {
                out.push(resolved_text(&resolver_checked(
                    &rules, action, keep, path,
                )?));
            }
            return Ok(json!({ "paths": out }));
        }
        let requested = parsed.path.as_deref().unwrap_or_default();
        let resolved = resolver_checked(&rules, action, keep, requested)?;
        if matches!(action, "LOCAL_FILES_READ" | "LOCAL_FILES_IMPORT") {
            let shown = resolved_text(&resolved);
            let info = std::fs::symlink_metadata(&resolved).map_err(|error| {
                if error.kind() == std::io::ErrorKind::NotFound {
                    changed_read(&shown, Some(error.to_string()))
                } else {
                    io_plain(&error)
                }
            })?;
            let version = file_version(&info);
            if let Some(wanted) = &parsed.version
                && wanted != &version
            {
                return Err(changed_read(&shown, None));
            }
            return Ok(json!({ "path": shown, "version": version }));
        }
        let mut out = args.as_object().cloned().unwrap_or_default();
        out.insert("path".to_string(), json!(resolved_text(&resolved)));
        Ok(Value::Object(out))
    }

    /// Executor prepare (upstream `prepare` via integrations):
    /// enabled gate, then resolution/version pinning. The
    /// keep-out action skips the enabled gate, matching
    /// upstream `keepOut` (available + owner-started only).
    pub async fn prepare(&self, action: &str, args: &Value) -> Result<Value, IntegrationError> {
        if action == "LOCAL_FILES_KEEP_OUT" {
            if !self.available {
                return Err(unavailable());
            }
            return self.prepare_with(action, args, &[]).await;
        }
        self.assert_enabled().await?;
        let keep = self.kept_out().await?;
        self.prepare_with(action, args, &keep).await
    }
}

impl LocalFilesService {
    fn cancelled() -> IntegrationError {
        IntegrationError::new(502, "The connected request was cancelled.")
    }

    /// Upstream `execute` (:676-855) over a supplied keep-out
    /// list; the public wrapper applies the enabled gate and
    /// reads the list from preferences.
    async fn execute_with(
        &self,
        action: &str,
        args: &Value,
        keep: &[String],
        cancel: &Option<CancellationToken>,
    ) -> Result<Value, IntegrationError> {
        if action == "LOCAL_FILES_KEEP_OUT" {
            return Err(invalid(action, "unknown action"));
        }
        let parsed = validate(action, args, &self.home).map_err(not_run)?;
        if cancel.as_ref().is_some_and(|token| token.is_cancelled()) {
            return Err(not_run(Self::cancelled()));
        }
        let rules = self.rules();
        let text_of = |path: &Path| path.to_string_lossy().into_owned();
        if matches!(action, "LOCAL_FILES_READ" | "LOCAL_FILES_IMPORT") && parsed.version.is_none() {
            let requested = parsed.path.as_deref().unwrap_or_default();
            target_checked(&rules, action, keep, requested)?;
            return Err(not_run(IntegrationError::new(
                409,
                "This file read has no checked version. Request a new read.",
            )));
        }
        match action {
            "LOCAL_FILES_LIST" => {
                let requested = parsed.path.as_deref().unwrap_or_default();
                let path = target_checked(&rules, action, keep, requested)?;
                let mut names: Vec<(String, Option<std::fs::FileType>)> = Vec::new();
                for entry in std::fs::read_dir(&path).map_err(|error| io_plain(&error))? {
                    let entry = entry.map_err(|error| io_plain(&error))?;
                    let name = entry.file_name().to_string_lossy().into_owned();
                    if rules.private_name(&name) {
                        continue;
                    }
                    if keep
                        .iter()
                        .any(|item| rules.inside(Path::new(item), &path.join(&name)))
                    {
                        continue;
                    }
                    names.push((name, entry.file_type().ok()));
                }
                let total = names.len();
                let mut entries: Vec<(Value, String)> = Vec::new();
                for chunk in names.chunks(STAT_BATCH) {
                    if cancel.as_ref().is_some_and(|token| token.is_cancelled()) {
                        return Err(Self::cancelled());
                    }
                    for (name, dirent_type) in chunk {
                        let info = maybe_lstat(&path.join(name));
                        let is_directory = match &info {
                            Some(info) => info.is_dir(),
                            None => dirent_type.is_some_and(|kind| kind.is_dir()),
                        };
                        let is_link = match &info {
                            Some(info) => info.file_type().is_symlink(),
                            None => dirent_type.is_some_and(|kind| kind.is_symlink()),
                        };
                        let kind = if is_directory {
                            "folder"
                        } else if is_link {
                            "link"
                        } else {
                            "file"
                        };
                        let mut object = Map::new();
                        object.insert("name".to_string(), json!(name));
                        object.insert("kind".to_string(), json!(kind));
                        if let Some(info) = &info {
                            object.insert("size".to_string(), json!(info.len()));
                            if let Ok(modified) = info.modified() {
                                object.insert("modified".to_string(), json!(iso_millis(modified)));
                            }
                        }
                        let modified = object
                            .get("modified")
                            .and_then(Value::as_str)
                            .unwrap_or_default()
                            .to_string();
                        entries.push((Value::Object(object), modified));
                    }
                }
                entries.sort_by(|left, right| right.1.cmp(&left.1));
                let slice: Vec<Value> = entries
                    .into_iter()
                    .take(LIST_LIMIT)
                    .map(|(value, _)| value)
                    .collect();
                let mut out = Map::new();
                out.insert("path".to_string(), json!(text_of(&path)));
                out.insert("total".to_string(), json!(total));
                out.insert("entries".to_string(), Value::Array(slice));
                if total > LIST_LIMIT {
                    out.insert("truncated".to_string(), json!(true));
                }
                Ok(Value::Object(out))
            }
            "LOCAL_FILES_READ" => {
                let requested = parsed.path.as_deref().unwrap_or_default();
                let path = target_checked(&rules, action, keep, requested)?;
                let (size, bytes) =
                    read_local_file(&path, READ_BYTES, parsed.version.as_deref(), false)?;
                if bytes.contains(&0) {
                    return Ok(json!({
                        "path": text_of(&path),
                        "size": size,
                        "binary": true,
                    }));
                }
                let mut out = Map::new();
                out.insert("path".to_string(), json!(text_of(&path)));
                out.insert("size".to_string(), json!(size));
                out.insert(
                    "text".to_string(),
                    json!(String::from_utf8_lossy(&bytes).into_owned()),
                );
                if size > READ_BYTES as u64 {
                    out.insert("truncated".to_string(), json!(true));
                }
                Ok(Value::Object(out))
            }
            "LOCAL_FILES_IMPORT" => {
                let requested = parsed.path.as_deref().unwrap_or_default();
                let path = target_checked(&rules, action, keep, requested)?;
                let (size, bytes) =
                    read_local_file(&path, FILE_BYTES, parsed.version.as_deref(), true)?;
                let name = path
                    .file_name()
                    .map(|name| name.to_string_lossy().into_owned())
                    .unwrap_or_default();
                Ok(json!({
                    "path": text_of(&path),
                    "size": size,
                    "file": {
                        "name": name,
                        "mimeType": file_mime_type(&name),
                        "bytes": bytes,
                    },
                }))
            }
            "LOCAL_FILES_CREATE_FOLDER" => {
                let requested = parsed.path.as_deref().unwrap_or_default();
                let path =
                    destination_checked(&rules, action, keep, requested, None).map_err(not_run)?;
                let shown = text_of(&path);
                std::fs::create_dir(&path).map_err(|error| not_run(place_fail(&error, &shown)))?;
                Ok(json!({ "created": shown }))
            }
            "LOCAL_FILES_WRITE" | "LOCAL_FILES_EXPORT" => {
                let requested = parsed.path.as_deref().unwrap_or_default();
                let path =
                    destination_checked(&rules, action, keep, requested, None).map_err(not_run)?;
                let shown = text_of(&path);
                let previous = regular_file_checked(&rules, &path).map_err(not_run)?;
                if previous.is_some() && parsed.overwrite != Some(true) {
                    return Err(not_run(IntegrationError::new(
                        409,
                        format!("{shown} already exists. Set overwrite to replace it."),
                    )));
                }
                let (data, is_text): (Vec<u8>, bool) = if action == "LOCAL_FILES_WRITE" {
                    (
                        parsed
                            .text
                            .as_deref()
                            .unwrap_or_default()
                            .as_bytes()
                            .to_vec(),
                        true,
                    )
                } else {
                    let file = parsed.file.clone().unwrap_or(Value::Null);
                    let Some(reader) = &self.workspace_read else {
                        return Err(not_run(IntegrationError::new(
                            503,
                            "Workspace files are unavailable.",
                        )));
                    };
                    let bytes = reader
                        .read_workspace_file(&file, cancel.clone())
                        .await
                        .map_err(not_run)?;
                    if bytes.is_empty() || bytes.len() > FILE_BYTES {
                        return Err(not_run(plain(format!(
                            "The file must be between 1 byte and {} MB.",
                            FILE_BYTES / 1024 / 1024
                        ))));
                    }
                    if let Some(pin) = file.get("sha256").and_then(Value::as_str) {
                        let size_ok =
                            file.get("size").and_then(Value::as_u64) == Some(bytes.len() as u64);
                        if !size_ok || sha256_hex(&bytes) != pin {
                            let reference = file
                                .get("workspaceFile")
                                .and_then(Value::as_str)
                                .unwrap_or_default();
                            return Err(not_run(IntegrationError::new(
                                409,
                                format!(
                                    "{reference} changed after this action was confirmed, so nothing was written."
                                ),
                            )));
                        }
                    }
                    (bytes, false)
                };
                let previous_version = self
                    .replace(
                        &rules,
                        &path,
                        &data,
                        is_text,
                        previous.as_ref(),
                        keep,
                        cancel,
                    )
                    .await?;
                quarantine(&path);
                let mut out = Map::new();
                out.insert("written".to_string(), json!(shown));
                if let Some(version) = previous_version {
                    out.insert("previousVersion".to_string(), json!(version));
                }
                Ok(Value::Object(out))
            }
            "LOCAL_FILES_EDIT" => {
                let requested = parsed.path.as_deref().unwrap_or_default();
                let path = target_checked(&rules, action, keep, requested).map_err(not_run)?;
                let shown = text_of(&path);
                let Some(info) = regular_file_checked(&rules, &path).map_err(not_run)? else {
                    return Err(not_run(IntegrationError::new(
                        404,
                        format!("{shown} does not exist."),
                    )));
                };
                if info.len() > WRITE_BYTES as u64 {
                    return Err(not_run(plain("Only files up to 1 MB can be edited.")));
                }
                let (_size, bytes) =
                    read_local_file(&path, WRITE_BYTES, None, false).map_err(not_run)?;
                if bytes.contains(&0) {
                    return Err(not_run(plain(format!(
                        "{shown} is not a UTF-8 text file. Nothing was changed."
                    ))));
                }
                let mut text = match String::from_utf8(bytes) {
                    Ok(text) => text,
                    Err(_) => {
                        return Err(not_run(plain(format!(
                            "{shown} is not a UTF-8 text file. Nothing was changed."
                        ))));
                    }
                };
                for (old_text, new_text) in parsed.edits.as_deref().unwrap_or(&[]) {
                    let first = text.find(old_text.as_str());
                    let second = first.and_then(|at| {
                        text.get(at + 1..)
                            .and_then(|rest| rest.find(old_text.as_str()).map(|i| at + 1 + i))
                    });
                    let Some(at) = first.filter(|_| second.is_none()) else {
                        return Err(not_run(plain(format!(
                            "Each oldText must appear exactly once in {shown}. Nothing was changed."
                        ))));
                    };
                    text.replace_range(at..at + old_text.len(), new_text);
                }
                let previous_version = self
                    .replace(
                        &rules,
                        &path,
                        text.as_bytes(),
                        true,
                        Some(&info),
                        keep,
                        cancel,
                    )
                    .await?;
                quarantine(&path);
                Ok(json!({
                    "edited": shown,
                    "previousVersion": previous_version.unwrap_or("moved to the Trash"),
                }))
            }
            "LOCAL_FILES_MOVE" => {
                let mut done: Vec<Value> = Vec::new();
                let mut failed: Vec<Value> = Vec::new();
                for (from, to) in parsed.moves.as_deref().unwrap_or(&[]) {
                    if cancel.as_ref().is_some_and(|token| token.is_cancelled()) {
                        return Err(Self::cancelled());
                    }
                    let attempt = present_checked(&rules, from, keep)
                        .and_then(|present| bound_checked(&rules, &present, from))
                        .and_then(|checked| {
                            let moved =
                                destination_checked(&rules, action, keep, to, Some(&checked))?;
                            let source = present_checked(&rules, from, keep)
                                .and_then(|present| bound_checked(&rules, &present, from))?;
                            place_checked(&rules, &source, &moved, keep)?;
                            Ok(json!({
                                "from": text_of(&source),
                                "to": text_of(&moved),
                            }))
                        });
                    match attempt {
                        Ok(value) => done.push(value),
                        Err(error) => failed.push(json!({
                            "item": { "from": from, "to": to },
                            "error": error.message,
                        })),
                    }
                }
                Ok(json!({ "moved": done, "failed": failed }))
            }
            "LOCAL_FILES_TRASH" => {
                let mut done: Vec<Value> = Vec::new();
                let mut failed: Vec<Value> = Vec::new();
                for requested in parsed.paths.as_deref().unwrap_or(&[]) {
                    if cancel.as_ref().is_some_and(|token| token.is_cancelled()) {
                        return Err(Self::cancelled());
                    }
                    let resolved = present_checked(&rules, requested, keep)
                        .and_then(|present| bound_checked(&rules, &present, requested));
                    let outcome = match resolved {
                        Ok(source) => match self.to_trash(&source, cancel).await {
                            Ok(()) => Ok(json!(text_of(&source))),
                            Err(error) => Err(error),
                        },
                        Err(error) => Err(error),
                    };
                    match outcome {
                        Ok(value) => done.push(value),
                        Err(error) => failed.push(json!({
                            "item": requested,
                            "error": error.message,
                        })),
                    }
                }
                Ok(json!({ "trashed": done, "failed": failed }))
            }
            _ => Err(invalid(action, "unknown action")),
        }
    }
}

impl LocalFilesService {
    /// Executor execute (upstream `execute` via integrations):
    /// enabled gate, then the action. The keep-out action
    /// skips the enabled gate (upstream `keepOut` checks only
    /// availability + owner-started) and adds the folder,
    /// returning `{keptOut}` like composition's intercept.
    pub async fn execute(
        &self,
        action: &str,
        args: &Value,
        cancel: Option<CancellationToken>,
    ) -> Result<Value, IntegrationError> {
        if action == "LOCAL_FILES_KEEP_OUT" {
            if !self.available {
                return Err(not_run(unavailable()));
            }
            let input = self.keep_out_path(args).map_err(not_run)?;
            let list = self.keep_out_add(&input).await?;
            return Ok(json!({ "keptOut": list }));
        }
        self.assert_enabled().await.map_err(not_run)?;
        let keep = self.kept_out().await.map_err(not_run)?;
        self.execute_with(action, args, &keep, &cancel).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    static COUNTER: AtomicUsize = AtomicUsize::new(0);

    #[test]
    fn workspace_reference_parsing() {
        assert_eq!(
            workspace_reference("thread-1/out/report.txt").expect("relative form"),
            ("thread-1".to_string(), "out/report.txt".to_string())
        );
        assert_eq!(
            workspace_reference("/workspace/thread-1/out/report.txt")
                .expect("container absolute form"),
            ("thread-1".to_string(), "out/report.txt".to_string())
        );
        // No thread segment, a bare thread dir, an invalid thread
        // id, and a parent escape in the thread slot all fail
        // closed before any read is attempted.
        for bad in [
            "a.txt",
            "thread-1",
            "/workspace/thread-1",
            "../secret.txt",
            "",
        ] {
            let error = workspace_reference(bad).expect_err("reference must fail closed");
            assert_eq!(error.status_code, 400, "{bad}");
        }
        // An escape in the relative part parses here and is
        // rejected by the artifact substrate's confinement.
        assert_eq!(
            workspace_reference("thread-1/../secret.txt").expect("relative escape parses"),
            ("thread-1".to_string(), "../secret.txt".to_string())
        );
    }

    #[test]
    fn workspace_read_error_mapping() {
        let missing = workspace_read_error(nod_providers::workspace::artifacts::artifact_failure(
            "missing",
        ));
        assert_eq!(missing.status_code, 404);
        assert_eq!(missing.message, "No file exists at that workspace path.");

        let unavailable = workspace_read_error(nod_ports::WorkspaceError::unavailable("off"));
        assert_eq!(unavailable.status_code, 503);
        assert_eq!(unavailable.message, "off");

        let cancelled = workspace_read_error(nod_ports::WorkspaceError::with_detail(
            nod_ports::WorkspaceErrorCode::Cancelled,
            "cancelled",
        ));
        assert_eq!(cancelled.status_code, 502);
        assert_eq!(cancelled.message, "The connected request was cancelled.");

        let escapes = workspace_read_error(nod_ports::WorkspaceError::not_run(
            nod_ports::WorkspaceErrorCode::PathEscapes,
            "Files must stay within the task workspace.",
        ));
        assert_eq!(escapes.status_code, 400);
        assert_eq!(
            escapes.message,
            "Files must stay within the task workspace."
        );
    }

    struct FakeWorkspaceRead(Vec<u8>);

    #[async_trait::async_trait]
    impl LocalWorkspaceRead for FakeWorkspaceRead {
        async fn read_workspace_file(
            &self,
            _file: &Value,
            _cancel: Option<CancellationToken>,
        ) -> Result<Vec<u8>, IntegrationError> {
            Ok(self.0.clone())
        }
    }

    struct FixtureDir(PathBuf);

    impl Drop for FixtureDir {
        fn drop(&mut self) {
            if let Err(error) = std::fs::remove_dir_all(&self.0) {
                eprintln!("could not remove fixture {}: {error}", self.0.display());
            }
        }
    }

    struct Fixture {
        root: FixtureDir,
        home: PathBuf,
        data: PathBuf,
        xdg: PathBuf,
        service: LocalFilesService,
    }

    fn make_fixture(tag: &str, reader: Option<Vec<u8>>) -> Fixture {
        let serial = COUNTER.fetch_add(1, Ordering::SeqCst);
        let raw_root = std::env::temp_dir().join(format!(
            "nod-local-files-{tag}-{}-{serial}",
            std::process::id()
        ));
        std::fs::create_dir(&raw_root).expect("mkdir fixture");
        let root = FixtureDir(raw_root);
        std::fs::create_dir_all(root.0.join("home/docs")).expect("mkdir home");
        std::fs::create_dir(root.0.join("data")).expect("mkdir data");
        let canonical = std::fs::canonicalize(&root.0).expect("canonical root");
        let home = canonical.join("home");
        let data = canonical.join("data");
        let xdg = canonical.join("xdg");
        let pool =
            sqlx::PgPool::connect_lazy("postgres://nod:nod@127.0.0.1:1/nod").expect("lazy pool");
        let trash = Arc::new(nod_providers::XdgTrash::with_root(xdg.clone()));
        let mut service = LocalFilesService::new(pool, "owner-test".to_string(), trash)
            .with_home(home.clone())
            .with_data_root(data.clone());
        if let Some(bytes) = reader {
            service = service.with_workspace_read(Arc::new(FakeWorkspaceRead(bytes)));
        }
        Fixture {
            root,
            home,
            data,
            xdg,
            service,
        }
    }

    fn text(path: &Path) -> String {
        path.to_string_lossy().into_owned()
    }

    fn write(path: &Path, contents: impl AsRef<[u8]>) {
        std::fs::write(path, contents).expect("write fixture file");
    }

    #[test]
    fn trash_path_validation_boundaries() {
        let home = Path::new("/home/testowner");
        let valid = json!({ "paths": ["/tmp/a", "/tmp/b"] });
        assert_eq!(
            validate_trash_paths(&valid, home).expect("valid"),
            vec!["/tmp/a".to_string(), "/tmp/b".to_string()]
        );
        for bad in [
            json!({ "paths": [] }),
            json!({ "paths": ["relative/path"] }),
            json!({ "paths": [""] }),
            json!({ "paths": [42] }),
            json!({}),
            json!({ "paths": vec!["/tmp/x"; 201] }),
        ] {
            let error = validate_trash_paths(&bad, home).expect_err("invalid");
            assert_eq!(error.status_code, 400, "{bad}");
            assert!(
                error.message.starts_with("Invalid LOCAL_FILES_TRASH"),
                "{error:?}"
            );
        }
    }

    #[test]
    fn contained_uses_path_components() {
        let keep = vec!["/home/owner/private".to_string()];
        assert!(contained(Path::new("/home/owner/private"), &keep));
        assert!(contained(Path::new("/home/owner/private/doc.txt"), &keep));
        assert!(!contained(Path::new("/home/owner/private2"), &keep));
        assert!(!contained(Path::new("/home/owner/public"), &keep));
    }

    #[test]
    fn resolved_as_far_as_exists_appends_missing_tail() {
        let base =
            std::env::temp_dir().join(format!("nod-local-files-test-{}", std::process::id()));
        std::fs::create_dir_all(&base).expect("mkdir");
        let missing = base.join("nope").join("deep.txt");
        let resolved = resolved_as_far_as_exists(&missing);
        assert!(resolved.ends_with("deep.txt"), "{resolved:?}");
        assert!(resolved.starts_with(&base), "{resolved:?} vs {base:?}");
        let _ = std::fs::remove_dir_all(&base);
    }
    #[tokio::test]
    async fn list_read_import_and_version_pin() {
        let fixture = make_fixture("list", None);
        let docs = fixture.home.join("docs");
        write(&docs.join("a.txt"), "alpha");
        write(&docs.join("b.txt"), "beta");
        std::fs::create_dir_all(docs.join("sub")).expect("subdir");
        write(&docs.join(".hidden"), "secret");
        write(&docs.join("key.pem"), "pem");
        symlink_create(Path::new("a.txt"), &docs.join("link.txt")).expect("symlink");

        let listed = fixture
            .service
            .execute_with(
                "LOCAL_FILES_LIST",
                &json!({ "path": text(&docs) }),
                &[],
                &None,
            )
            .await
            .expect("list");
        assert_eq!(listed["total"], json!(4), "{listed}");
        let names: Vec<&str> = listed["entries"]
            .as_array()
            .expect("entries")
            .iter()
            .filter_map(|entry| entry["name"].as_str())
            .collect();
        for expected in ["a.txt", "b.txt", "sub", "link.txt"] {
            assert!(names.contains(&expected), "{expected} in {names:?}");
        }
        assert!(!names.contains(&".hidden"), "{names:?}");
        assert!(!names.contains(&"key.pem"), "{names:?}");
        let a_entry = listed["entries"]
            .as_array()
            .expect("entries")
            .iter()
            .find(|entry| entry["name"] == "a.txt")
            .expect("a entry");
        assert_eq!(a_entry["kind"], json!("file"));
        assert_eq!(a_entry["size"], json!(5));
        assert!(
            a_entry["modified"]
                .as_str()
                .is_some_and(|stamp| stamp.contains('T')),
            "{a_entry}"
        );
        let link_entry = listed["entries"]
            .as_array()
            .expect("entries")
            .iter()
            .find(|entry| entry["name"] == "link.txt")
            .expect("link entry");
        assert_eq!(link_entry["kind"], json!("link"));

        let prepared = fixture
            .service
            .prepare_with(
                "LOCAL_FILES_READ",
                &json!({ "path": text(&docs.join("a.txt")) }),
                &[],
            )
            .await
            .expect("prepare read");
        assert!(is_hex64(prepared["version"].as_str().expect("version")));
        let read = fixture
            .service
            .execute_with("LOCAL_FILES_READ", &prepared, &[], &None)
            .await
            .expect("read");
        assert_eq!(read["text"], json!("alpha"));
        assert_eq!(read["size"], json!(5));
        assert!(read.get("truncated").is_none(), "{read}");

        let unchecked = fixture
            .service
            .execute_with(
                "LOCAL_FILES_READ",
                &json!({ "path": text(&docs.join("a.txt")) }),
                &[],
                &None,
            )
            .await
            .expect_err("unchecked read");
        assert_eq!(unchecked.status_code, 409);
        assert!(unchecked.not_run, "{unchecked:?}");
        assert!(
            unchecked.message.contains("no checked version"),
            "{unchecked}"
        );

        write(&docs.join("a.txt"), "alpha-changed");
        let stale = fixture
            .service
            .execute_with("LOCAL_FILES_READ", &prepared, &[], &None)
            .await
            .expect_err("stale read");
        assert_eq!(stale.status_code, 409);
        assert!(stale.not_run, "{stale:?}");
        assert!(
            stale
                .message
                .contains("changed after this file read was checked"),
            "{stale}"
        );

        write(&docs.join("a.txt"), "alpha");
        let prepared_import = fixture
            .service
            .prepare_with(
                "LOCAL_FILES_IMPORT",
                &json!({ "path": "~/docs/a.txt" }),
                &[],
            )
            .await
            .expect("prepare import via tilde");
        let imported = fixture
            .service
            .execute_with("LOCAL_FILES_IMPORT", &prepared_import, &[], &None)
            .await
            .expect("import");
        assert_eq!(imported["file"]["name"], json!("a.txt"));
        assert_eq!(imported["file"]["mimeType"], json!("text/plain"));
        assert_eq!(
            imported["file"]["bytes"],
            json!([b'a', b'l', b'p', b'h', b'a'])
        );

        write(&docs.join("bin.dat"), [1u8, 0, 2]);
        let prepared_bin = fixture
            .service
            .prepare_with(
                "LOCAL_FILES_READ",
                &json!({ "path": text(&docs.join("bin.dat")) }),
                &[],
            )
            .await
            .expect("prepare binary");
        let binary = fixture
            .service
            .execute_with("LOCAL_FILES_READ", &prepared_bin, &[], &None)
            .await
            .expect("binary read");
        assert_eq!(binary["binary"], json!(true));
        assert!(binary.get("text").is_none(), "{binary}");
    }
    #[tokio::test]
    async fn editing_a_missing_file_is_not_run() {
        let fixture = make_fixture("missing-edit", None);
        let path = fixture.home.join("docs/missing.txt");
        let error = fixture
            .service
            .execute_with(
                "LOCAL_FILES_EDIT",
                &json!({
                    "path": text(&path),
                    "edits": [{ "oldText": "before", "newText": "after" }],
                }),
                &[],
                &None,
            )
            .await
            .unwrap_err();

        assert_eq!(error.status_code, 404);
        assert_eq!(error.message, format!("{} does not exist.", path.display()));
        assert!(error.not_run);
        assert!(!path.exists());
    }

    #[tokio::test]
    async fn create_dir_os_failure_is_not_run() {
        let fixture = make_fixture("create-dir-error", None);
        let parent = fixture.home.join("docs/file.txt");
        write(&parent, "still a file");
        let path = parent.join("child");
        let prepared = fixture
            .service
            .prepare_with(
                "LOCAL_FILES_CREATE_FOLDER",
                &json!({ "path": text(&path) }),
                &[],
            )
            .await
            .expect("parent resolves before the mkdir system call");
        let expected = std::fs::create_dir(&path).unwrap_err();

        let error = fixture
            .service
            .execute_with("LOCAL_FILES_CREATE_FOLDER", &prepared, &[], &None)
            .await
            .unwrap_err();
        assert_eq!(error.message, expected.to_string());
        assert!(error.not_run);
        assert_eq!(std::fs::read_to_string(parent).unwrap(), "still a file");
    }

    #[tokio::test]
    async fn write_edit_create_folder_and_move() {
        let fixture = make_fixture("write", None);
        let docs = fixture.home.join("docs");

        let created = fixture
            .service
            .execute_with(
                "LOCAL_FILES_CREATE_FOLDER",
                &json!({ "path": text(&docs.join("newdir")) }),
                &[],
                &None,
            )
            .await
            .expect("create folder");
        assert!(
            created["created"]
                .as_str()
                .expect("created")
                .ends_with("newdir")
        );
        assert!(docs.join("newdir").is_dir());
        let again = fixture
            .service
            .execute_with(
                "LOCAL_FILES_CREATE_FOLDER",
                &json!({ "path": text(&docs.join("newdir")) }),
                &[],
                &None,
            )
            .await
            .expect_err("create existing folder");
        assert_eq!(again.status_code, 409, "{again}");

        let written = fixture
            .service
            .execute_with(
                "LOCAL_FILES_WRITE",
                &json!({ "path": text(&docs.join("new.txt")), "text": "hello" }),
                &[],
                &None,
            )
            .await
            .expect("write new");
        assert!(
            written["written"]
                .as_str()
                .expect("written")
                .ends_with("new.txt")
        );
        assert!(written.get("previousVersion").is_none(), "{written}");
        assert_eq!(
            std::fs::read_to_string(docs.join("new.txt")).expect("read back"),
            "hello"
        );

        let refused = fixture
            .service
            .execute_with(
                "LOCAL_FILES_WRITE",
                &json!({ "path": text(&docs.join("new.txt")), "text": "bye" }),
                &[],
                &None,
            )
            .await
            .expect_err("write without overwrite");
        assert_eq!(refused.status_code, 409);
        assert!(
            refused.message.contains("already exists. Set overwrite"),
            "{refused}"
        );

        let replaced = fixture
            .service
            .execute_with(
                "LOCAL_FILES_WRITE",
                &json!({
                    "path": text(&docs.join("new.txt")),
                    "text": "bye",
                    "overwrite": true,
                }),
                &[],
                &None,
            )
            .await
            .expect("write overwrite");
        assert_eq!(
            replaced["previousVersion"],
            json!("moved to the Trash"),
            "{replaced}"
        );
        assert_eq!(
            std::fs::read_to_string(docs.join("new.txt")).expect("read replaced"),
            "bye"
        );
        assert_eq!(
            std::fs::read_to_string(fixture.xdg.join("Trash").join("files").join("new.txt"))
                .expect("previous version in trash"),
            "hello"
        );

        let edited = fixture
            .service
            .execute_with(
                "LOCAL_FILES_EDIT",
                &json!({
                    "path": text(&docs.join("new.txt")),
                    "edits": [{ "oldText": "bye", "newText": "ciao" }],
                }),
                &[],
                &None,
            )
            .await
            .expect("edit once");
        assert_eq!(edited["previousVersion"], json!("moved to the Trash"));
        assert_eq!(
            std::fs::read_to_string(docs.join("new.txt")).expect("read edited"),
            "ciao"
        );

        write(&docs.join("dup.txt"), "x x");
        let duplicate = fixture
            .service
            .execute_with(
                "LOCAL_FILES_EDIT",
                &json!({
                    "path": text(&docs.join("dup.txt")),
                    "edits": [{ "oldText": "x", "newText": "y" }],
                }),
                &[],
                &None,
            )
            .await
            .expect_err("edit duplicate");
        assert!(duplicate.message.contains("exactly once"), "{duplicate}");
        assert_eq!(
            std::fs::read_to_string(docs.join("dup.txt")).expect("dup unchanged"),
            "x x"
        );

        let moved = fixture
            .service
            .execute_with(
                "LOCAL_FILES_MOVE",
                &json!({
                    "moves": [{
                        "from": text(&docs.join("new.txt")),
                        "to": text(&docs.join("moved.txt")),
                    }],
                }),
                &[],
                &None,
            )
            .await
            .expect("move");
        assert_eq!(
            moved["moved"].as_array().expect("moved").len(),
            1,
            "{moved}"
        );
        assert_eq!(moved["failed"].as_array().expect("failed").len(), 0);
        assert!(!docs.join("new.txt").exists());
        assert_eq!(
            std::fs::read_to_string(docs.join("moved.txt")).expect("moved content"),
            "ciao"
        );

        write(&docs.join("exists.txt"), "taken");
        let blocked = fixture
            .service
            .execute_with(
                "LOCAL_FILES_MOVE",
                &json!({
                    "moves": [{
                        "from": text(&docs.join("moved.txt")),
                        "to": text(&docs.join("exists.txt")),
                    }],
                }),
                &[],
                &None,
            )
            .await
            .expect("move onto existing collects failure");
        assert_eq!(blocked["moved"].as_array().expect("moved").len(), 0);
        let failures = blocked["failed"].as_array().expect("failed");
        assert_eq!(failures.len(), 1);
        assert!(
            failures[0]["error"]
                .as_str()
                .is_some_and(|message| message.contains("already exists")),
            "{blocked}"
        );

        let program = fixture
            .service
            .execute_with(
                "LOCAL_FILES_WRITE",
                &json!({ "path": text(&docs.join("run.sh")), "text": "echo hi" }),
                &[],
                &None,
            )
            .await
            .expect_err("write program name");
        assert!(program.message.contains("would be a program"), "{program}");
        assert!(!docs.join("run.sh").exists());
    }
    #[tokio::test]
    async fn trash_round_trip_and_confinement_rejections() {
        let fixture = make_fixture("trash", None);
        let docs = fixture.home.join("docs");
        fixture
            .service
            .execute_with(
                "LOCAL_FILES_WRITE",
                &json!({
                    "path": text(&docs.join("victim.txt")),
                    "text": "trash me",
                }),
                &[],
                &None,
            )
            .await
            .expect("write victim");

        let trashed = fixture
            .service
            .execute_with(
                "LOCAL_FILES_TRASH",
                &json!({ "paths": [text(&docs.join("victim.txt"))] }),
                &[],
                &None,
            )
            .await
            .expect("trash");
        assert_eq!(
            trashed["trashed"].as_array().expect("trashed").len(),
            1,
            "{trashed}"
        );
        assert!(!docs.join("victim.txt").exists());
        assert_eq!(
            std::fs::read_to_string(fixture.xdg.join("Trash").join("files").join("victim.txt"))
                .expect("trashed copy"),
            "trash me"
        );

        let missing = fixture
            .service
            .execute_with(
                "LOCAL_FILES_TRASH",
                &json!({ "paths": [text(&docs.join("nope.txt"))] }),
                &[],
                &None,
            )
            .await
            .expect("trash missing collects failure");
        assert_eq!(missing["trashed"].as_array().expect("trashed").len(), 0);
        assert!(
            missing["failed"][0]["error"]
                .as_str()
                .is_some_and(|message| message.contains("does not exist")),
            "{missing}"
        );

        let outside = fixture
            .service
            .prepare_with("LOCAL_FILES_READ", &json!({ "path": "/etc/passwd" }), &[])
            .await
            .expect_err("system path");
        assert_eq!(outside.status_code, 403, "{outside}");
        assert!(outside.message.contains("outside your home"), "{outside}");

        write(&docs.join(".hidden.txt"), "hidden");
        let hidden = fixture
            .service
            .prepare_with(
                "LOCAL_FILES_READ",
                &json!({ "path": text(&docs.join(".hidden.txt")) }),
                &[],
            )
            .await
            .expect_err("dotfile");
        assert_eq!(hidden.status_code, 403, "{hidden}");

        let outside_file = fixture.root.0.join("outside.txt");
        write(&outside_file, "outside");
        symlink_create(&outside_file, &docs.join("escape.txt")).expect("escape link");
        let escaped = fixture
            .service
            .prepare_with(
                "LOCAL_FILES_READ",
                &json!({ "path": text(&docs.join("escape.txt")) }),
                &[],
            )
            .await
            .expect_err("symlink escape");
        assert_eq!(escaped.status_code, 403, "{escaped}");
        assert!(escaped.message.contains("outside your home"), "{escaped}");

        let rooted = fixture
            .service
            .prepare_with(
                "LOCAL_FILES_READ",
                &json!({ "path": text(&fixture.home) }),
                &[],
            )
            .await
            .expect_err("home root read");
        assert_eq!(rooted.status_code, 403, "{rooted}");

        write(&fixture.data.join("secret.txt"), "data");
        let data_read = fixture
            .service
            .prepare_with(
                "LOCAL_FILES_READ",
                &json!({ "path": text(&fixture.data.join("secret.txt")) }),
                &[],
            )
            .await
            .expect_err("data root read");
        assert_eq!(data_read.status_code, 403, "{data_read}");

        let relative = fixture
            .service
            .execute_with(
                "LOCAL_FILES_READ",
                &json!({ "path": "docs/a.txt" }),
                &[],
                &None,
            )
            .await
            .expect_err("relative path");
        assert_eq!(relative.status_code, 400);
        assert!(
            relative
                .message
                .starts_with("Invalid LOCAL_FILES_READ arguments:"),
            "{relative}"
        );
        assert!(
            relative.message.ends_with("Nothing was changed."),
            "{relative}"
        );

        write(&docs.join("tool.sh"), "echo hi");
        let executable = fixture
            .service
            .execute_with(
                "LOCAL_FILES_EDIT",
                &json!({
                    "path": text(&docs.join("tool.sh")),
                    "edits": [{ "oldText": "echo", "newText": "say" }],
                }),
                &[],
                &None,
            )
            .await
            .expect_err("edit executable name");
        assert!(executable.message.contains("executable"), "{executable}");

        let private = fixture.home.join("private");
        std::fs::create_dir_all(&private).expect("private dir");
        write(&private.join("doc.txt"), "private");
        let keep = vec![text(&private)];
        let kept_read = fixture
            .service
            .prepare_with(
                "LOCAL_FILES_READ",
                &json!({ "path": text(&private.join("doc.txt")) }),
                &keep,
            )
            .await
            .expect_err("kept-out read");
        assert_eq!(kept_read.status_code, 403, "{kept_read}");
        assert!(kept_read.message.contains("keep out of"), "{kept_read}");

        let kept_write = fixture
            .service
            .execute_with(
                "LOCAL_FILES_WRITE",
                &json!({ "path": text(&private.join("new.txt")), "text": "x" }),
                &keep,
                &None,
            )
            .await
            .expect_err("kept-out write");
        assert_eq!(kept_write.status_code, 403, "{kept_write}");

        let kept_trash = fixture
            .service
            .execute_with(
                "LOCAL_FILES_TRASH",
                &json!({ "paths": [text(&private.join("doc.txt"))] }),
                &keep,
                &None,
            )
            .await
            .expect("kept-out trash collects failure");
        assert_eq!(kept_trash["trashed"].as_array().expect("trashed").len(), 0);
        assert!(
            kept_trash["failed"][0]["error"]
                .as_str()
                .is_some_and(|message| message.contains("keep out of")),
            "{kept_trash}"
        );
        assert!(private.join("doc.txt").exists());

        let listed = fixture
            .service
            .execute_with(
                "LOCAL_FILES_LIST",
                &json!({ "path": text(&fixture.home) }),
                &keep,
                &None,
            )
            .await
            .expect("list with keep-out");
        let names: Vec<&str> = listed["entries"]
            .as_array()
            .expect("entries")
            .iter()
            .filter_map(|entry| entry["name"].as_str())
            .collect();
        assert!(!names.contains(&"private"), "{names:?}");
    }

    #[tokio::test]
    async fn export_with_workspace_reader() {
        let payload = b"exported-bytes".to_vec();
        let fixture = make_fixture("export", Some(payload.clone()));
        let docs = fixture.home.join("docs");
        let digest = sha256_hex(&payload);
        let exported = fixture
            .service
            .execute_with(
                "LOCAL_FILES_EXPORT",
                &json!({
                    "file": {
                        "workspaceFile": "ws/out.txt",
                        "mimeType": "text/plain",
                        "size": payload.len(),
                        "sha256": digest,
                    },
                    "path": text(&docs.join("out.txt")),
                }),
                &[],
                &None,
            )
            .await
            .expect("export");
        assert!(
            exported["written"]
                .as_str()
                .expect("written")
                .ends_with("out.txt")
        );
        assert_eq!(
            std::fs::read(docs.join("out.txt")).expect("exported bytes"),
            payload
        );

        let stale = fixture
            .service
            .execute_with(
                "LOCAL_FILES_EXPORT",
                &json!({
                    "file": {
                        "workspaceFile": "ws/out.txt",
                        "mimeType": "text/plain",
                        "size": payload.len(),
                        "sha256": sha256_hex(b"something else"),
                    },
                    "path": text(&docs.join("out2.txt")),
                }),
                &[],
                &None,
            )
            .await
            .expect_err("export pin mismatch");
        assert_eq!(stale.status_code, 409, "{stale}");
        assert!(
            stale
                .message
                .contains("changed after this action was confirmed"),
            "{stale}"
        );
        assert!(!docs.join("out2.txt").exists());

        let bare = make_fixture("export-bare", None);
        let unavailable = bare
            .service
            .execute_with(
                "LOCAL_FILES_EXPORT",
                &json!({
                    "file": {
                        "workspaceFile": "ws/out.txt",
                        "mimeType": "text/plain",
                    },
                    "path": text(&bare.home.join("docs").join("out.txt")),
                }),
                &[],
                &None,
            )
            .await
            .expect_err("export without reader");
        assert_eq!(unavailable.status_code, 503, "{unavailable}");
        assert_eq!(unavailable.message, "Workspace files are unavailable.");
    }

    /// A failed `write_all` must remove the partially written temp
    /// file instead of leaking `.nod-*.tmp` litter. A FIFO whose
    /// reader opens and immediately closes makes the 1 MiB write
    /// fail deterministically with a broken pipe: no reader drains
    /// the pipe, so the write cannot complete.
    #[test]
    #[cfg(unix)]
    fn failed_write_new_file_leaves_no_temp_file() {
        let serial = COUNTER.fetch_add(1, Ordering::SeqCst);
        let dir = std::env::temp_dir().join(format!(
            "nod-write-new-file-{}-{serial}",
            std::process::id()
        ));
        std::fs::create_dir(&dir).expect("mkdir fixture");
        let path = dir.join(".nod-write-fails.tmp");
        let c_path = std::ffi::CString::new(path.to_str().expect("UTF-8 fixture path"))
            .expect("path without NUL");
        assert_eq!(
            unsafe { libc::mkfifo(c_path.as_ptr(), 0o600) },
            0,
            "mkfifo {}: {}",
            path.display(),
            std::io::Error::last_os_error()
        );

        let reader_path = path.clone();
        let reader = std::thread::spawn(move || {
            // Nonblocking open: a blocking read open would wait
            // forever for a writer that never comes, because
            // write_new_file's create_new fails with EEXIST on
            // the existing FIFO before any write happens.
            use std::os::unix::fs::OpenOptionsExt;
            let _ = std::fs::OpenOptions::new()
                .read(true)
                .custom_flags(libc::O_NONBLOCK)
                .open(&reader_path);
        });
        let result = write_new_file(&path, &vec![0u8; 1024 * 1024]);
        reader.join().expect("reader thread");
        assert!(result.is_err(), "write to a readerless FIFO must fail");

        let leftovers: Vec<String> = std::fs::read_dir(&dir)
            .expect("read fixture dir")
            .filter_map(Result::ok)
            .map(|entry| entry.file_name().to_string_lossy().into_owned())
            .filter(|name| {
                name.starts_with(".nod-")
                    && name.ends_with(".tmp")
                    && name != ".nod-write-fails.tmp"
            })
            .collect();
        assert!(
            leftovers.is_empty(),
            "failed write_new_file left temp files behind: {leftovers:?}"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}
