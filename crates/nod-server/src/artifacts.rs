//! Artifacts: local file storage + metadata (ports of
//! `src/server/artifacts.ts`, `src/shared/files.ts`,
//! `src/shared/attachment-kind.ts` classification, and the artifact
//! routes in `app.ts`).
//!
//! Files live at `{data_root}/artifacts/{sha256(owner_id)}/{id}` with
//! 0700 directory / 0600 file modes, written before the metadata row
//! (wx flag) so a row never points at a missing file. Uploads expire
//! after 24 hours until retained by a submitted message.

use std::borrow::Cow;
use std::path::{Path, PathBuf};
use std::sync::LazyLock;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::{PgPool, Row};
use thiserror::Error;
use time::OffsetDateTime;
use uuid::Uuid;

use crate::objects::FILE_BYTES;

#[derive(Debug, Error)]
pub enum ArtifactError {
    #[error("{0}")]
    BadRequest(String),
    #[error("{0}")]
    NotFound(String),
    #[error("An attachment is unavailable.")]
    Unavailable,
    #[error("artifact storage failed: {0}")]
    Db(#[from] sqlx::Error),
    #[error("artifact storage failed: {0}")]
    Io(#[from] std::io::Error),
}

const NAME_BYTES: usize = 218;

pub fn file_name(name: &str) -> String {
    if name.len() <= NAME_BYTES && name.is_ascii() {
        return name.to_string();
    }
    if name.len() <= NAME_BYTES {
        return name.to_string();
    }
    let dot = name.rfind('.');
    let extension: &str = match dot {
        Some(index) if index > 0 && name[index..].chars().count() <= 16 => &name[index..],
        _ => "",
    };
    let stem_source = &name[..name.len() - extension.len()];
    let mut room: i64 = NAME_BYTES as i64 - extension.len() as i64;
    let mut stem = String::new();
    for character in stem_source.chars() {
        room -= character.len_utf8() as i64;
        if room < 0 {
            break;
        }
        stem.push(character);
    }
    format!("{stem}{extension}")
}

pub fn file_mime_type(name: &str) -> &'static str {
    let lower = name.to_ascii_lowercase();
    let ext = lower.rsplit_once('.').map(|(_, e)| format!(".{e}"));
    match ext.as_deref() {
        Some(".txt") => "text/plain",
        Some(".md") => "text/markdown",
        Some(".csv") => "text/csv",
        Some(".json") => "application/json",
        Some(".vcf") => "text/vcard",
        Some(".pdf") => "application/pdf",
        Some(".png") => "image/png",
        Some(".jpg") | Some(".jpeg") => "image/jpeg",
        Some(".webp") => "image/webp",
        Some(".gif") => "image/gif",
        Some(".avif") => "image/avif",
        Some(".bmp") => "image/bmp",
        Some(".svg") => "image/svg+xml",
        Some(".mp3") => "audio/mpeg",
        Some(".wav") => "audio/wav",
        Some(".webm") => "audio/webm",
        Some(".ogg") => "audio/ogg",
        Some(".m4a") => "audio/mp4",
        Some(".aac") => "audio/aac",
        Some(".flac") => "audio/flac",
        Some(".mp4") => "video/mp4",
        Some(".ogv") => "video/ogg",
        Some(".html") | Some(".htm") => "text/html",
        Some(".xlsx") => "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        Some(".docx") => "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
        Some(".pptx") => {
            "application/vnd.openxmlformats-officedocument.presentationml.presentation"
        }
        _ => "application/octet-stream",
    }
}

pub const ARTIFACT_TYPES: &[&str] = &["docs", "slides", "data", "images", "files"];
pub const ARTIFACT_SORTS: &[&str] = &["newest", "oldest", "title"];

pub fn stored_type(value: Option<&str>) -> &'static str {
    match value {
        Some(value) if ARTIFACT_TYPES.contains(&value) => match value {
            "docs" => "docs",
            "slides" => "slides",
            "data" => "data",
            "images" => "images",
            _ => "files",
        },
        _ => "docs",
    }
}

/// Classification (attachment-kind.ts): extension kind wins, except an
/// audio-declared mime with a video extension stays audio (files here).
pub fn artifact_type(name: &str, mime: &str) -> Option<&'static str> {
    let lower = name.to_ascii_lowercase();
    if mime == "text/vcard" || lower.ends_with(".vcf") || lower.ends_with("location.json") {
        return None;
    }
    let ext = lower.rsplit_once('.').map(|(_, e)| e).unwrap_or("");
    let by_ext = match ext {
        "png" | "jpg" | "jpeg" | "webp" | "gif" | "avif" | "bmp" | "svg" => Some("images"),
        "pptx" => Some("slides"),
        "csv" | "xlsx" => Some("data"),
        "html" | "htm" | "pdf" | "md" | "docx" | "txt" => Some("docs"),
        _ => None,
    };
    if by_ext.is_some() {
        return by_ext;
    }
    let mime_main = mime.split(';').next().unwrap_or(mime).trim();
    if mime_main.starts_with("image/") {
        Some("images")
    } else if mime_main.contains("presentation") {
        Some("slides")
    } else if mime_main == "text/csv" || mime_main.contains("spreadsheet") {
        Some("data")
    } else if mime_main.starts_with("text/")
        || mime_main == "application/pdf"
        || mime_main.contains("document")
    {
        Some("docs")
    } else {
        Some("files")
    }
}

/// Longest library title, in characters (upstream `artifactTitle`).
pub const ARTIFACT_TITLE_LIMIT: usize = 200;

/// Library title for a published file (upstream `artifactTitle`). An HTML
/// page (`page` holds its bytes) is titled by its `<title>` element first;
/// otherwise, or when that is empty, the title is the stored name without
/// its extension, so the viewer's "title (version N).ext" names carry the
/// extension once. A name that is only an extension (`.bashrc`) keeps
/// itself.
pub fn artifact_title(file_name: &str, page: Option<&[u8]>) -> String {
    if let Some(title) = page.and_then(page_title) {
        return crate::schedules::shorten(&title, ARTIFACT_TITLE_LIMIT);
    }
    let stored = stored_name(file_name);
    let stem = strip_title_extension(&stored);
    crate::schedules::shorten(
        if stem.is_empty() { &stored } else { stem },
        ARTIFACT_TITLE_LIMIT,
    )
}

/// Bytes of a page read for its title (upstream `pageTitle` parses the
/// first 8 KiB). The page is agent-written and may be hostile, so the
/// parser also gets a hard memory cap; lol_html's default is unlimited.
pub const PAGE_TITLE_SCAN_BYTES: usize = 8192;
/// Most memory the title parser may hold. Far above what 8 KiB of input
/// needs, so hitting it means a pathological page, which falls back to the
/// file name.
const PAGE_TITLE_PARSER_MEMORY: usize = 256 * 1024;
const HTML_NAMESPACE: &str = "http://www.w3.org/1999/xhtml";

/// Text of the first HTML-namespace `<title>` in the first
/// [`PAGE_TITLE_SCAN_BYTES`] of `bytes`, whitespace collapsed; `None` when
/// there is none or it is blank. An SVG or MathML `<title>` does not count,
/// as upstream.
fn page_title(bytes: &[u8]) -> Option<String> {
    use std::cell::RefCell;
    use std::rc::Rc;

    use lol_html::html_content::{Element, TextChunk};
    use lol_html::{HtmlRewriter, MemorySettings, Settings, element, text};

    #[derive(Default)]
    struct State {
        seen: bool,
        foreign: bool,
        capturing: bool,
        text: String,
    }
    let head = String::from_utf8_lossy(&bytes[..bytes.len().min(PAGE_TITLE_SCAN_BYTES)]);
    let state = Rc::new(RefCell::new(State::default()));
    let on_foreign = Rc::clone(&state);
    let on_element = Rc::clone(&state);
    let on_text = Rc::clone(&state);
    let on_end = Rc::clone(&state);
    // lol_html reports an SVG `<title>` in the HTML namespace (it is an
    // HTML integration point, whose children are HTML), so foreign titles
    // are marked by ancestry. Handlers for one element run in the order
    // they are registered, so the mark is set before the `title` handler.
    let settings = Settings::new()
        .append_element_content_handler(element!(
            "svg title, math title",
            move |_: &mut Element| {
                on_foreign.borrow_mut().foreign = true;
                Ok(())
            }
        ))
        .append_element_content_handler(element!("title", move |el: &mut Element| {
            let mut state = on_element.borrow_mut();
            if std::mem::take(&mut state.foreign) {
                return Ok(());
            }
            if !state.seen && el.namespace_uri() == HTML_NAMESPACE {
                state.seen = true;
                state.capturing = true;
                // Capture ends with this element, so an empty first title
                // (no text chunk to end it) never captures a later one.
                let on_end = Rc::clone(&on_end);
                if let Some(handlers) = el.end_tag_handlers() {
                    handlers.push(Box::new(move |_| {
                        on_end.borrow_mut().capturing = false;
                        Ok(())
                    }));
                }
            }
            Ok(())
        }))
        .append_element_content_handler(text!("title", move |chunk: &mut TextChunk| {
            let mut state = on_text.borrow_mut();
            if state.capturing {
                state.text.push_str(chunk.as_str());
                if chunk.last_in_text_node() {
                    state.capturing = false;
                }
            }
            Ok(())
        }))
        .with_memory_settings(
            MemorySettings::new().with_max_allowed_memory_usage(PAGE_TITLE_PARSER_MEMORY),
        );
    let mut rewriter = HtmlRewriter::new(settings, |_: &[u8]| {});
    let parsed = rewriter
        .write(head.as_bytes())
        .and_then(|()| rewriter.end());
    if let Err(error) = parsed {
        tracing::debug!(%error, "page title not read; using the file name");
        return None;
    }
    let raw = std::mem::take(&mut state.borrow_mut().text);
    // lol_html passes text through undecoded; a title is RCDATA, whose
    // character references the browser decodes (`&amp;` -> `&`).
    let text = htmlize::unescape(raw);
    let collapsed = text.split_whitespace().collect::<Vec<_>>().join(" ");
    (!collapsed.is_empty()).then_some(collapsed)
}

/// Upstream's `/(?:\.n8n\.json|\.tar\.gz|\.[a-z0-9]{1,10})$/i`.
fn strip_title_extension(name: &str) -> &str {
    let lower = name.to_ascii_lowercase();
    for compound in [".n8n.json", ".tar.gz"] {
        if lower.ends_with(compound) {
            return &name[..name.len() - compound.len()];
        }
    }
    match name.rfind('.') {
        Some(dot)
            if (1..=10).contains(&(name.len() - dot - 1))
                && name[dot + 1..].bytes().all(|b| b.is_ascii_alphanumeric()) =>
        {
            &name[..dot]
        }
        _ => name,
    }
}

pub fn stored_name(raw: &str) -> String {
    let base = raw
        .rsplit(['/', '\\'])
        .next()
        .unwrap_or(raw)
        .chars()
        .filter(|c| !c.is_control())
        .collect::<String>();
    let cleaned = file_name(&base);
    if cleaned.is_empty() {
        "file".to_string()
    } else {
        cleaned
    }
}

#[derive(Debug, Clone)]
pub struct ArtifactRow {
    pub id: Uuid,
    pub owner_id: String,
    pub thread_id: Option<Uuid>,
    pub name: String,
    pub mime_type: String,
    pub size: i32,
    pub storage_path: String,
    pub created_at: OffsetDateTime,
    pub expires_at: Option<OffsetDateTime>,
    pub deleting_at: Option<OffsetDateTime>,
    pub artifact_group_id: Option<Uuid>,
    pub artifact_version: Option<i32>,
    pub artifact_title: Option<String>,
    pub source_path: Option<String>,
    pub artifact_type: Option<String>,
}

impl ArtifactRow {
    pub fn from_pgrow(row: &sqlx::postgres::PgRow) -> Self {
        Self {
            id: row.get("id"),
            owner_id: row.get("owner_id"),
            thread_id: row.get("thread_id"),
            name: row.get("name"),
            mime_type: row.get("mime_type"),
            size: row.get("size"),
            storage_path: row.get("storage_path"),
            created_at: row.get("created_at"),
            expires_at: row.get("expires_at"),
            deleting_at: row.get("deleting_at"),
            artifact_group_id: row.get("artifact_group_id"),
            artifact_version: row.get("artifact_version"),
            artifact_title: row.get("artifact_title"),
            source_path: row.get("source_path"),
            artifact_type: row.get("artifact_type"),
        }
    }

    pub fn title(&self) -> String {
        self.artifact_title
            .clone()
            .unwrap_or_else(|| self.name.clone())
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct VersionRef {
    pub id: Uuid,
    pub version: i32,
    pub title: String,
    pub r#type: String,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ArtifactView {
    pub id: Uuid,
    pub name: String,
    pub mime_type: String,
    pub size: i32,
    pub url: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub version: Option<VersionRef>,
}

pub fn artifact_view(row: &ArtifactRow) -> ArtifactView {
    ArtifactView {
        id: row.id,
        name: row.name.clone(),
        mime_type: row.mime_type.clone(),
        size: row.size,
        url: format!("/api/artifacts/{}", row.id),
        version: row.artifact_group_id.map(|group| VersionRef {
            id: group,
            version: row.artifact_version.unwrap_or(1),
            title: row.title(),
            r#type: stored_type(row.artifact_type.as_deref()).to_string(),
        }),
    }
}

pub fn owner_directory(data_root: &Path, owner_id: &str) -> PathBuf {
    let mut hasher = Sha256::new();
    hasher.update(owner_id.as_bytes());
    let digest = hasher.finalize();
    let hex: String = digest.iter().map(|byte| format!("{byte:02x}")).collect();
    data_root.join("artifacts").join(hex)
}

fn check_file(path: &Path, size: i32) -> bool {
    match std::fs::metadata(path) {
        Ok(meta) => meta.is_file() && meta.len() == size as u64,
        Err(_) => false,
    }
}

async fn ensure_directory(data_root: &Path, owner_id: &str) -> Result<PathBuf, ArtifactError> {
    let directory = owner_directory(data_root, owner_id);
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        std::fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(&directory)?;
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(&directory, std::fs::Permissions::from_mode(0o700));
    }
    #[cfg(not(unix))]
    std::fs::create_dir_all(&directory)?;
    match std::fs::metadata(&directory) {
        Ok(meta) if meta.is_dir() => Ok(directory),
        _ => Err(ArtifactError::Unavailable),
    }
}

/// Store a temporary upload (24 h expiry, no thread), exactly the
/// upstream `storeUpload` behaviour.
pub async fn store_upload(
    pool: &PgPool,
    data_root: &Path,
    owner_id: &str,
    bytes: &[u8],
    filename: &str,
    declared_mime: Option<&str>,
) -> Result<ArtifactView, ArtifactError> {
    if bytes.is_empty() || bytes.len() > FILE_BYTES {
        return Err(ArtifactError::BadRequest(
            "Files must be between 1 byte and 90 MB.".to_string(),
        ));
    }
    let name = stored_name(filename);
    let mime = declared_mime
        .map(|m| m.split(';').next().unwrap_or(m).trim().to_string())
        .filter(|m| !m.is_empty())
        .unwrap_or_else(|| file_mime_type(&name).to_string());
    let id = Uuid::new_v4();
    let directory = ensure_directory(data_root, owner_id).await?;
    let location = directory.join(id.to_string());
    write_new_file(&location, bytes)?;

    let mut tx = pool.begin().await?;
    sqlx::query("SELECT pg_advisory_xact_lock(hashtext($1))")
        .bind(format!("artifact:{owner_id}:{id}"))
        .execute(tx.as_mut())
        .await?;
    let row = sqlx::query(
        "INSERT INTO artifacts(id, owner_id, thread_id, name, mime_type, size, storage_path, expires_at) \
         VALUES($1,$2,NULL,$3,$4,$5,$6, clock_timestamp()+interval '24 hours') RETURNING *",
    )
    .bind(id)
    .bind(owner_id)
    .bind(&name)
    .bind(&mime)
    .bind(bytes.len() as i32)
    .bind(location.to_string_lossy().as_ref())
    .fetch_one(tx.as_mut())
    .await;
    let row = match row {
        Ok(row) => row,
        Err(error) => {
            let _ = std::fs::remove_file(&location);
            return Err(error.into());
        }
    };
    tx.commit().await?;
    Ok(artifact_view(&ArtifactRow::from_pgrow(&row)))
}

fn write_new_file(location: &Path, bytes: &[u8]) -> Result<(), ArtifactError> {
    use std::io::Write;
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(location)?;
    if let Err(error) = file.write_all(bytes) {
        drop(file);
        if let Err(cleanup) = std::fs::remove_file(location) {
            tracing::warn!(event = "artifact_write_cleanup_failed", %cleanup);
        }
        return Err(error.into());
    }
    Ok(())
}

pub async fn read_row(
    pool: &PgPool,
    owner_id: &str,
    id: Uuid,
) -> Result<Option<ArtifactRow>, ArtifactError> {
    let row =
        sqlx::query("SELECT * FROM artifacts WHERE id=$1 AND owner_id=$2 AND deleting_at IS NULL")
            .bind(id)
            .bind(owner_id)
            .fetch_optional(pool)
            .await?;
    Ok(row.map(|r| ArtifactRow::from_pgrow(&r)))
}

pub async fn read_artifact_bytes(
    pool: &PgPool,
    data_root: &Path,
    owner_id: &str,
    id: Uuid,
) -> Result<Option<(ArtifactRow, Vec<u8>)>, ArtifactError> {
    let Some(row) = read_row(pool, owner_id, id).await? else {
        return Ok(None);
    };
    let path = PathBuf::from(&row.storage_path);
    if !check_file(&path, row.size) {
        return Err(ArtifactError::Unavailable);
    }
    let bytes = std::fs::read(&path)?;
    if bytes.len() != row.size as usize {
        return Err(ArtifactError::Unavailable);
    }
    let _ = data_root;
    Ok(Some((row, bytes)))
}

/// Extend temporary uploads by 24 h (upstream `renewUploads`).
pub async fn renew_uploads(
    pool: &PgPool,
    data_root: &Path,
    owner_id: &str,
    ids: &[Uuid],
) -> Result<Vec<ArtifactView>, ArtifactError> {
    let mut unique: Vec<Uuid> = ids.to_vec();
    unique.sort_by_key(|id| id.to_string());
    unique.dedup();
    if unique.is_empty() {
        return Ok(Vec::new());
    }
    let mut tx = pool.begin().await?;
    let rows = sqlx::query(
        "SELECT * FROM artifacts WHERE id = ANY($1) AND owner_id=$2 AND deleting_at IS NULL FOR UPDATE",
    )
    .bind(&unique)
    .bind(owner_id)
    .fetch_all(tx.as_mut())
    .await?;
    let mut kept: Vec<ArtifactRow> = rows
        .iter()
        .map(ArtifactRow::from_pgrow)
        .filter(|row| {
            check_file(
                &owner_directory(data_root, owner_id).join(row.id.to_string()),
                row.size,
            ) || check_file(Path::new(&row.storage_path), row.size)
        })
        .collect();
    let kept_ids: Vec<Uuid> = kept.iter().map(|row| row.id).collect();
    if !kept_ids.is_empty() {
        sqlx::query(
            "UPDATE artifacts SET expires_at=clock_timestamp()+interval '24 hours' \
             WHERE id = ANY($1) AND owner_id=$2 AND expires_at IS NOT NULL",
        )
        .bind(&kept_ids)
        .bind(owner_id)
        .execute(tx.as_mut())
        .await?;
    }
    tx.commit().await?;
    kept.sort_by_key(|row| row.id.to_string());
    Ok(kept.iter().map(artifact_view).collect())
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ArtifactEntry {
    pub id: Uuid,
    pub version: i32,
    pub created_at: String,
    pub title: String,
    pub r#type: String,
    pub artifact: ArtifactView,
}

fn rfc3339(value: OffsetDateTime) -> String {
    value
        .format(&time::format_description::well_known::Rfc3339)
        .unwrap_or_default()
}

/// The live row an artifact API id names. Upstream's `/api/artifacts`
/// list hands out the version-group id, and its versions and delete
/// routes take that id (`readArtifactVersions`, `deleteArtifact`), so
/// the group is tried first: newest version. This port's internal
/// callers and ungrouped uploads hold a file id, which still resolves
/// when no group carries the id.
async fn read_group_or_file(
    pool: &PgPool,
    owner_id: &str,
    id: Uuid,
) -> Result<Option<ArtifactRow>, ArtifactError> {
    let grouped = sqlx::query(
        "SELECT * FROM artifacts WHERE owner_id=$1 AND artifact_group_id=$2 AND deleting_at IS NULL \
         ORDER BY artifact_version DESC LIMIT 1",
    )
    .bind(owner_id)
    .bind(id)
    .fetch_optional(pool)
    .await?;
    match grouped {
        Some(row) => Ok(Some(ArtifactRow::from_pgrow(&row))),
        None => read_row(pool, owner_id, id).await,
    }
}

pub async fn read_versions(
    pool: &PgPool,
    owner_id: &str,
    id: Uuid,
) -> Result<Vec<ArtifactEntry>, ArtifactError> {
    let Some(first) = read_group_or_file(pool, owner_id, id).await? else {
        return Ok(Vec::new());
    };
    let rows = match first.artifact_group_id {
        Some(group) => sqlx::query(
            "SELECT * FROM artifacts WHERE owner_id=$1 AND artifact_group_id=$2 AND deleting_at IS NULL \
             ORDER BY artifact_version DESC",
        )
        .bind(owner_id)
        .bind(group)
        .fetch_all(pool)
        .await?,
        None => sqlx::query(
            "SELECT * FROM artifacts WHERE id=$1 AND owner_id=$2 AND deleting_at IS NULL",
        )
        .bind(id)
        .bind(owner_id)
        .fetch_all(pool)
        .await?,
    };
    Ok(rows
        .iter()
        .map(ArtifactRow::from_pgrow)
        .map(|row| ArtifactEntry {
            id: row.id,
            version: row.artifact_version.unwrap_or(1),
            created_at: rfc3339(row.created_at),
            title: row.title(),
            r#type: stored_type(row.artifact_type.as_deref()).to_string(),
            artifact: artifact_view(&row),
        })
        .collect())
}

// The label survives in the text, but only content outside a removed
// reference can keep an otherwise empty message visible.
fn scrub_artifact_links<'a>(text: &'a str, deleted: &[Uuid]) -> (Cow<'a, str>, bool) {
    static TOKENS: LazyLock<regex::Regex> = LazyLock::new(|| {
        regex::Regex::new(
            r#"\\[[:punct:]]|!?\[|\](?:\([ \t]*(?:/api/artifacts/([0-9a-fA-F-]+)|</api/artifacts/([0-9a-fA-F-]+)>)(?:[ \t]+(?:"[^"\r\n]*"|'[^'\r\n]*'|\([^\r\n)]*\)))?[ \t]*\))?"#,
        )
        .expect("artifact link token pattern")
    });
    let mut brackets = Vec::new();
    let mut links = Vec::new();
    for captures in TOKENS.captures_iter(text) {
        let token = captures.get(0).expect("whole token");
        match token.as_str().as_bytes()[0] {
            b'[' | b'!' => brackets.push((token.start(), token.end())),
            b']' => {
                if let Some((start, label_start)) = brackets.pop()
                    && let Some(id) = captures.get(1).or_else(|| captures.get(2))
                    && let Ok(id) = Uuid::parse_str(id.as_str())
                    && deleted.contains(&id)
                {
                    links.push((start, label_start, token.start(), token.end()));
                }
            }
            _ => {}
        }
    }
    if links.is_empty() {
        return (Cow::Borrowed(text), !text.trim().is_empty());
    }

    links.sort_unstable();
    let mut delimiters = Vec::with_capacity(2 * links.len());
    let mut covered = 0;
    let mut has_body = false;
    for (start, label_start, label_end, end) in links {
        if start >= covered {
            has_body |= !text[covered..start].trim().is_empty();
        }
        covered = covered.max(end);
        delimiters.extend([(start, label_start), (label_end, end)]);
    }
    has_body |= !text[covered..].trim().is_empty();

    // Removing just the delimiters also preserves labels in nested images.
    delimiters.sort_unstable();
    let mut scrubbed = String::with_capacity(text.len());
    let mut cursor = 0;
    for (start, end) in delimiters {
        scrubbed.push_str(&text[cursor..start]);
        cursor = end;
    }
    scrubbed.push_str(&text[cursor..]);
    (Cow::Owned(scrubbed), has_body)
}

// Temporary uploads have no group yet. Serialize the first edit and deletion
// on the file ID, then recheck for promotion while waiting. Once published,
// use the same group lock as the agent's file publication path.
async fn lock_group(
    conn: &mut sqlx::PgConnection,
    first: &ArtifactRow,
) -> Result<Option<Uuid>, sqlx::Error> {
    let owner = &first.owner_id;
    let key = first.artifact_group_id.unwrap_or(first.id);
    sqlx::query("SELECT pg_advisory_xact_lock(hashtext($1))")
        .bind(format!("artifact-group:{owner}:{key}"))
        .execute(&mut *conn)
        .await?;
    if first.artifact_group_id.is_some() {
        return Ok(first.artifact_group_id);
    }
    let promoted: Option<Uuid> = sqlx::query_scalar(
        "SELECT artifact_group_id FROM artifacts WHERE owner_id=$1 AND id=$2 AND deleting_at IS NULL",
    )
    .bind(owner)
    .bind(first.id)
    .fetch_optional(&mut *conn)
    .await?
    .flatten();
    if let Some(group) = promoted {
        sqlx::query("SELECT pg_advisory_xact_lock(hashtext($1))")
            .bind(format!("artifact-group:{owner}:{group}"))
            .execute(conn)
            .await?;
    }
    Ok(promoted)
}

/// Mark a whole version group deleting, scrub message references, and
/// hide messages emptied by the scrub (upstream `deleteArtifact` DB
/// half; file unlinking happens in the sweep).
pub async fn delete_artifact(
    pool: &PgPool,
    owner_id: &str,
    id: Uuid,
) -> Result<bool, ArtifactError> {
    let Some(first) = read_group_or_file(pool, owner_id, id).await? else {
        return Ok(false);
    };
    let mut tx = pool.begin().await?;
    let group = lock_group(tx.as_mut(), &first).await?;
    let deleted: Vec<Uuid> = sqlx::query_scalar(
        "WITH targets AS (SELECT id FROM artifacts WHERE owner_id=$1 \
             AND (artifact_group_id=$2 OR id=$3) AND deleting_at IS NULL ORDER BY id FOR UPDATE) \
         UPDATE artifacts a SET deleting_at=now(), thread_id=NULL \
         FROM targets WHERE a.id=targets.id RETURNING a.id",
    )
    .bind(owner_id)
    .bind(group)
    .bind(id)
    .fetch_all(tx.as_mut())
    .await?;
    if deleted.is_empty() {
        tx.commit().await?;
        return Ok(false);
    }
    let deleted_ids: Vec<_> = deleted.iter().map(Uuid::to_string).collect();
    let candidates: Vec<(Uuid, String, Option<String>, serde_json::Value)> = sqlx::query_as(
        "SELECT id, text, display_text, attachments FROM messages m WHERE owner_id=$1 \
         AND EXISTS(SELECT 1 FROM unnest($2::text[]) AS gone(id) \
                    WHERE m.attachments @> jsonb_build_array(jsonb_build_object('id', gone.id))) \
         ORDER BY id FOR UPDATE",
    )
    .bind(owner_id)
    .bind(&deleted_ids)
    .fetch_all(tx.as_mut())
    .await?;
    for (message_id, text, display_text, attachments) in candidates {
        let Some(items) = attachments.as_array() else {
            continue;
        };
        let kept: Vec<_> = items
            .iter()
            .filter(|item| {
                item.get("id")
                    .and_then(serde_json::Value::as_str)
                    .is_none_or(|id| !deleted_ids.iter().any(|gone| gone == id))
            })
            .cloned()
            .collect();
        let (text, has_text) = scrub_artifact_links(&text, &deleted);
        let display = display_text
            .as_deref()
            .map(|text| scrub_artifact_links(text, &deleted));
        let has_visible_text = has_text || display.as_ref().is_some_and(|(_, has_body)| *has_body);
        sqlx::query(
            "UPDATE messages SET attachments=$3, text=$4, display_text=$5, \
               hidden_at=CASE WHEN hidden_at IS NULL AND jsonb_array_length($3::jsonb)=0 \
                 AND NOT $6 \
                 AND COALESCE(audio_caption,'') !~ '[^[:space:]]' AND COALESCE(reply_quote,'') !~ '[^[:space:]]' \
                 AND COALESCE(presentation,'null'::jsonb) = 'null'::jsonb \
                 AND COALESCE(answer_choices,'null'::jsonb) IN ('null'::jsonb,'[]'::jsonb) \
                 AND COALESCE(suggestions,'null'::jsonb) IN ('null'::jsonb,'[]'::jsonb) \
                 AND COALESCE(question_answer,'null'::jsonb) = 'null'::jsonb \
                 AND approval_answer IS NULL AND NOT card_choice \
                 AND reaction IS NULL AND assistant_reaction IS NULL \
                 AND NOT EXISTS (SELECT 1 FROM card_interactions c WHERE c.message_id=$1 AND c.owner_id=$2) \
                 AND NOT EXISTS (SELECT 1 FROM approvals a WHERE a.confirmation_message_id=$1 AND a.owner_id=$2) \
                 THEN now() ELSE hidden_at END \
             WHERE id=$1 AND owner_id=$2",
        )
        .bind(message_id)
        .bind(owner_id)
        .bind(serde_json::Value::Array(kept))
        .bind(text.as_ref())
        .bind(display.as_ref().map(|(text, _)| text.as_ref()))
        .bind(has_visible_text)
        .execute(tx.as_mut())
        .await?;
    }
    tx.commit().await?;
    Ok(true)
}

/// Delete files+rows for expired/deleting unreferenced artifacts
/// (upstream sweep eligibility, simplified to one bounded pass).
pub async fn sweep_eligible(pool: &PgPool, owner_id: &str) -> Result<u64, ArtifactError> {
    let ids: Vec<Uuid> = sqlx::query_scalar(
        "SELECT a.id FROM artifacts a WHERE a.owner_id=$1 AND a.thread_id IS NULL \
           AND (a.deleting_at IS NOT NULL OR a.expires_at<=now()) \
           AND NOT EXISTS (SELECT 1 FROM messages m WHERE m.owner_id=a.owner_id \
             AND m.attachments @> jsonb_build_array(jsonb_build_object('id',a.id::text))) \
         ORDER BY a.created_at, a.id LIMIT 100",
    )
    .bind(owner_id)
    .fetch_all(pool)
    .await?;
    let mut removed = 0;
    let mut unlink_error = None;
    for id in ids {
        let mut tx = pool.begin().await?;
        let path: Option<String> = sqlx::query_scalar(
            "UPDATE artifacts a SET deleting_at=COALESCE(a.deleting_at,now()) \
             WHERE a.id=$1 AND a.owner_id=$2 AND a.thread_id IS NULL \
               AND (a.deleting_at IS NOT NULL OR a.expires_at<=now()) \
               AND NOT EXISTS (SELECT 1 FROM messages m WHERE m.owner_id=a.owner_id \
                 AND m.attachments @> jsonb_build_array(jsonb_build_object('id',a.id::text))) \
             RETURNING a.storage_path",
        )
        .bind(id)
        .bind(owner_id)
        .fetch_optional(tx.as_mut())
        .await?;
        if let Some(path) = path {
            // Hold the row lock through removal so competing sweeps can't unlink it.
            if let Err(error) = tokio::fs::remove_file(path).await
                && error.kind() != std::io::ErrorKind::NotFound
            {
                tracing::warn!(event = "artifact_unlink_failed", artifact_id = %id, %error);
                unlink_error.get_or_insert(error);
                tx.rollback().await?;
                continue;
            }
            let done = sqlx::query("DELETE FROM artifacts WHERE id=$1 AND owner_id=$2")
                .bind(id)
                .bind(owner_id)
                .execute(tx.as_mut())
                .await?;
            removed += done.rows_affected();
        }
        tx.commit().await?;
    }
    unlink_error.map_or(Ok(removed), |error| Err(error.into()))
}

/// Keep only attachments whose live rows and stored files are present.
/// The caller holds these locks until the message transaction commits.
pub(crate) async fn lock_publishable_attachments(
    conn: &mut sqlx::PgConnection,
    owner_id: &str,
    staged: &[serde_json::Value],
) -> Result<Vec<serde_json::Value>, sqlx::Error> {
    if staged.is_empty() {
        return Ok(Vec::new());
    }
    let attachment_id = |item: &serde_json::Value| Uuid::parse_str(item.get("id")?.as_str()?).ok();
    let ids: Vec<_> = staged.iter().filter_map(attachment_id).collect();
    let rows: Vec<(Uuid, String, i32)> = sqlx::query_as(
        "SELECT id, storage_path, size FROM artifacts WHERE id=ANY($1) AND owner_id=$2 \
         AND deleting_at IS NULL ORDER BY id FOR UPDATE",
    )
    .bind(ids)
    .bind(owner_id)
    .fetch_all(conn)
    .await?;
    let mut available = std::collections::HashSet::new();
    for (id, path, size) in rows {
        match tokio::fs::metadata(path).await {
            Ok(metadata) if metadata.is_file() && metadata.len() == size as u64 => {
                available.insert(id);
            }
            Ok(_) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => {
                tracing::warn!(event = "staged_artifact_metadata_failed", artifact_id = %id, %error);
            }
        }
    }
    Ok(staged
        .iter()
        .filter(|item| attachment_id(item).is_some_and(|id| available.contains(&id)))
        .cloned()
        .collect())
}

use axum::{
    Json,
    extract::{Multipart, Path as AxumPath, Query, State},
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
};

use crate::{ApiError, ApiResult, AppState};

fn artifact_error(error: ArtifactError) -> ApiError {
    match &error {
        ArtifactError::BadRequest(message) => ApiError::new(StatusCode::BAD_REQUEST, message),
        ArtifactError::NotFound(message) => ApiError::new(StatusCode::NOT_FOUND, message),
        ArtifactError::Unavailable => {
            ApiError::new(StatusCode::BAD_REQUEST, "An attachment is unavailable.")
        }
        ArtifactError::Db(db) => ApiError::internal("artifact_db", db),
        ArtifactError::Io(io) => ApiError::internal("artifact_io", io),
    }
}

async fn upload_parts(
    mut multipart: Multipart,
) -> Result<(Vec<u8>, Option<String>, Option<String>), ApiError> {
    if let Some(mut field) = multipart
        .next_field()
        .await
        .map_err(|_| ApiError::new(StatusCode::BAD_REQUEST, "Invalid upload."))?
    {
        if field.name() != Some("file") {
            return Err(ApiError::new(StatusCode::BAD_REQUEST, "Invalid upload."));
        }
        let filename = field.file_name().map(str::to_string);
        let declared = field.content_type().map(str::to_string);
        let mut bytes: Vec<u8> = Vec::new();
        let mut oversize = false;
        loop {
            match field.chunk().await {
                Ok(Some(chunk)) => {
                    if bytes.len() + chunk.len() > FILE_BYTES {
                        oversize = true;
                        break;
                    }
                    bytes.extend_from_slice(&chunk);
                }
                Ok(None) => break,
                Err(_) => {
                    return Err(ApiError::new(StatusCode::BAD_REQUEST, "Invalid upload."));
                }
            }
        }
        if oversize {
            return Err(artifact_error(ArtifactError::BadRequest(
                "Files must be between 1 byte and 90 MB.".to_string(),
            )));
        }
        // Strict: the file field is the only field allowed; any
        // trailing field (including a second file) rejects the
        // upload before anything is stored.
        // Drop the consumed field first: axum's Multipart keeps
        // its receiver locked while a Field is alive, so the
        // trailing-field probe below would otherwise always fail.
        drop(field);
        if multipart
            .next_field()
            .await
            .map_err(|_| ApiError::new(StatusCode::BAD_REQUEST, "Invalid upload."))?
            .is_some()
        {
            return Err(ApiError::new(StatusCode::BAD_REQUEST, "Invalid upload."));
        }
        if bytes.is_empty() {
            return Err(ApiError::new(
                StatusCode::BAD_REQUEST,
                "Files must be between 1 byte and 90 MB.",
            ));
        }
        return Ok((bytes, filename, declared));
    }
    Err(ApiError::new(
        StatusCode::BAD_REQUEST,
        "Choose a file to upload.",
    ))
}

pub async fn upload(
    State(state): State<AppState>,
    multipart: Multipart,
) -> ApiResult<ArtifactView> {
    let pool = state.require_pool()?;
    let (bytes, filename, declared) = upload_parts(multipart).await?;
    let view = store_upload(
        pool,
        &state.data_root,
        &state.owner_id,
        &bytes,
        filename.as_deref().unwrap_or("file"),
        declared.as_deref(),
    )
    .await
    .map_err(artifact_error)?;
    Ok(Json(view))
}

pub async fn save(
    State(state): State<AppState>,
    AxumPath(raw_id): AxumPath<String>,
    multipart: Multipart,
) -> ApiResult<ArtifactView> {
    let pool = state.require_pool()?;
    let id = parse_uuid_param(&raw_id)?;
    let (bytes, filename, _) = upload_parts(multipart).await?;
    if filename.is_none_or(|name| name.is_empty()) {
        return Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            "Choose a file to save.",
        ));
    }
    let owner = &state.owner_id;
    let missing = || ApiError::new(StatusCode::NOT_FOUND, "File not found.");
    let initial = read_row(pool, owner, id)
        .await
        .map_err(artifact_error)?
        .ok_or_else(missing)?;
    let mut tx = pool.begin().await?;
    let current_group = lock_group(tx.as_mut(), &initial).await?;
    let row = sqlx::query(
        "SELECT * FROM artifacts WHERE owner_id=$1 AND id=$2 AND deleting_at IS NULL FOR UPDATE",
    )
    .bind(owner)
    .bind(id)
    .fetch_optional(tx.as_mut())
    .await?
    .ok_or_else(missing)?;
    let current = ArtifactRow::from_pgrow(&row);
    if let Some(group) = current_group {
        let latest: Option<Uuid> = sqlx::query_scalar(
            "SELECT id FROM artifacts WHERE owner_id=$1 AND artifact_group_id=$2 \
             AND deleting_at IS NULL ORDER BY artifact_version DESC LIMIT 1",
        )
        .bind(owner)
        .bind(group)
        .fetch_optional(tx.as_mut())
        .await?;
        if latest != Some(id) {
            return Err(ApiError::new(
                StatusCode::CONFLICT,
                "A newer version of this file exists. Open the latest version before saving.",
            ));
        }
    }

    // Only the file contents come from the form. Name, MIME type, thread and
    // history belong to the original row. Never promote an unavailable upload.
    let directory = owner_directory(&state.data_root, owner);
    let source = directory.join(id.to_string());
    let metadata = tokio::fs::symlink_metadata(&source)
        .await
        .map_err(|_| artifact_error(ArtifactError::Unavailable))?;
    if Path::new(&current.storage_path) != source
        || !metadata.is_file()
        || metadata.len() != current.size as u64
    {
        return Err(artifact_error(ArtifactError::Unavailable));
    }
    if current.size as usize == bytes.len()
        && tokio::fs::read(source)
            .await
            .map_err(|error| ApiError::internal("artifact_read", error))?
            == bytes
    {
        tx.commit().await?;
        return Ok(Json(artifact_view(&current)));
    }

    let group = current_group.unwrap_or_else(Uuid::new_v4);
    let title = current
        .artifact_title
        .clone()
        .unwrap_or_else(|| artifact_title(&current.name, None));
    let kind = match current.artifact_type.as_deref() {
        Some(value) => stored_type(Some(value)),
        None => artifact_type(&current.name, &current.mime_type).unwrap_or("files"),
    };
    if current_group.is_none() {
        sqlx::query(
            "UPDATE artifacts SET artifact_group_id=$1, artifact_version=1, artifact_title=$2, \
             artifact_type=$3, expires_at=NULL WHERE owner_id=$4 AND id=$5",
        )
        .bind(group)
        .bind(&title)
        .bind(kind)
        .bind(owner)
        .bind(id)
        .execute(tx.as_mut())
        .await?;
    }
    let version = current
        .artifact_version
        .unwrap_or(1)
        .checked_add(1)
        .ok_or_else(|| ApiError::new(StatusCode::CONFLICT, "Version limit reached."))?;
    let new_id = Uuid::new_v4();
    let location = directory.join(new_id.to_string());
    let inserted = sqlx::query(
        "INSERT INTO artifacts(id,owner_id,thread_id,name,mime_type,size,storage_path,expires_at, \
         artifact_group_id,artifact_version,artifact_title,source_path,artifact_type) \
         VALUES($1,$2,$3,$4,$5,$6,$7,NULL,$8,$9,$10,$11,$12) RETURNING *",
    )
    .bind(new_id)
    .bind(owner)
    .bind(current.thread_id)
    .bind(&current.name)
    .bind(&current.mime_type)
    .bind(bytes.len() as i32)
    .bind(location.to_string_lossy().as_ref())
    .bind(group)
    .bind(version)
    .bind(title)
    .bind(current.source_path.as_deref().unwrap_or_default())
    .bind(kind)
    .fetch_one(tx.as_mut())
    .await?;
    // The new row is invisible until commit. Preserve the file on an ambiguous
    // commit error because PostgreSQL may already have made the row visible.
    tokio::task::spawn_blocking(move || write_new_file(&location, &bytes))
        .await
        .map_err(|error| ApiError::internal("artifact_write", error))?
        .map_err(artifact_error)?;
    tx.commit().await?;
    state.events.refresh();
    Ok(Json(artifact_view(&ArtifactRow::from_pgrow(&inserted))))
}

pub async fn renew(
    State(state): State<AppState>,
    Json(body): Json<serde_json::Value>,
) -> ApiResult<Vec<ArtifactView>> {
    let pool = state.require_pool()?.clone();
    let Some(object) = body.as_object() else {
        return Err(ApiError::new(StatusCode::BAD_REQUEST, "Invalid request."));
    };
    if object.keys().any(|key| key != "ids") {
        return Err(ApiError::new(StatusCode::BAD_REQUEST, "Invalid request."));
    }
    let Some(ids) = object.get("ids").and_then(|v| v.as_array()) else {
        return Err(ApiError::new(StatusCode::BAD_REQUEST, "Invalid request."));
    };
    if ids.len() > 100 {
        return Err(ApiError::new(StatusCode::BAD_REQUEST, "Invalid request."));
    }
    let mut parsed = Vec::new();
    for value in ids {
        let Some(text) = value.as_str() else {
            return Err(ApiError::new(StatusCode::BAD_REQUEST, "Invalid request."));
        };
        parsed.push(
            Uuid::parse_str(text)
                .map_err(|_| ApiError::new(StatusCode::BAD_REQUEST, "Invalid request."))?,
        );
    }
    let views = renew_uploads(&pool, &state.data_root, &state.owner_id, &parsed)
        .await
        .map_err(artifact_error)?;
    Ok(Json(views))
}

#[derive(Debug, Deserialize)]
pub struct ListQuery {
    pub before: Option<String>,
    pub q: Option<String>,
    pub r#type: Option<String>,
    pub sort: Option<String>,
}

fn parse_cursor(before: &str, sort: &str) -> Result<(String, Uuid), String> {
    let Some(split) = before.rfind('_') else {
        return Err("Invalid artifacts cursor.".to_string());
    };
    let group = Uuid::parse_str(&before[split + 1..])
        .map_err(|_| "Invalid artifacts cursor.".to_string())?;
    let key = &before[..split];
    if sort != "title"
        && OffsetDateTime::parse(key, &time::format_description::well_known::Rfc3339).is_err()
    {
        return Err("Invalid artifacts cursor.".to_string());
    }
    Ok((key.to_string(), group))
}

pub async fn list(
    State(state): State<AppState>,
    Query(query): Query<ListQuery>,
) -> ApiResult<serde_json::Value> {
    let pool = state.require_pool()?.clone();
    let sort = query.sort.as_deref().unwrap_or("newest");
    if !ARTIFACT_SORTS.contains(&sort) {
        return Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            "Invalid artifacts query.",
        ));
    }
    if let Some(kind) = &query.r#type
        && !ARTIFACT_TYPES.contains(&kind.as_str())
    {
        return Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            "Invalid artifacts query.",
        ));
    }
    let q = query.q.as_deref().map(str::trim).filter(|v| !v.is_empty());
    if q.is_some_and(|v| v.chars().count() > 200) {
        return Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            "Invalid artifacts query.",
        ));
    }
    let cursor = match &query.before {
        Some(before) => Some(
            parse_cursor(before, sort).map_err(|m| ApiError::new(StatusCode::BAD_REQUEST, &m))?,
        ),
        None => None,
    };
    let (rows, next) = list_rows(
        &pool,
        &state.owner_id,
        cursor.as_ref(),
        q,
        query.r#type.as_deref(),
        sort,
    )
    .await
    .map_err(artifact_error)?;
    let items: Vec<ArtifactEntry> = rows
        .iter()
        .map(|row| ArtifactEntry {
            id: row.artifact_group_id.expect("grouped list row"),
            version: row.artifact_version.unwrap_or(1),
            created_at: rfc3339(row.created_at),
            title: row.title(),
            r#type: stored_type(row.artifact_type.as_deref()).to_string(),
            artifact: artifact_view(row),
        })
        .collect();
    let mut body = serde_json::json!({ "artifacts": items });
    if let Some(next) = next {
        body["next"] = serde_json::json!(next);
    }
    Ok(Json(body))
}

async fn list_rows(
    pool: &PgPool,
    owner_id: &str,
    cursor: Option<&(String, Uuid)>,
    q: Option<&str>,
    kind: Option<&str>,
    sort: &str,
) -> Result<(Vec<ArtifactRow>, Option<String>), ArtifactError> {
    // Keyset over DISTINCT ON latest-version rows (upstream listArtifacts).
    let base = "WITH latest AS (SELECT DISTINCT ON (artifact_group_id) * FROM artifacts \
                WHERE owner_id=$1 AND artifact_group_id IS NOT NULL AND deleting_at IS NULL \
                ORDER BY artifact_group_id, artifact_version DESC, created_at DESC, id DESC) \
                SELECT * FROM latest \
                WHERE ($2::text IS NULL OR strpos(lower(COALESCE(artifact_title,name)), lower($2))>0) \
                  AND ($3::text IS NULL OR COALESCE(artifact_type,'docs')=$3) ";
    let (key_expr, cmp, order) = match sort {
        "title" => (
            "lower(COALESCE(artifact_title,name))",
            ">",
            "lower(COALESCE(artifact_title,name)) ASC, artifact_group_id ASC",
        ),
        "oldest" => (
            "date_trunc('milliseconds',created_at AT TIME ZONE 'UTC')",
            ">",
            "date_trunc('milliseconds',created_at AT TIME ZONE 'UTC') ASC, artifact_group_id ASC",
        ),
        _ => (
            "date_trunc('milliseconds',created_at AT TIME ZONE 'UTC')",
            "<",
            "date_trunc('milliseconds',created_at AT TIME ZONE 'UTC') DESC, artifact_group_id DESC",
        ),
    };
    let predicate = if cursor.is_some() {
        format!("AND (({key_expr}), artifact_group_id) {cmp} ($4,$5) ")
    } else {
        String::new()
    };
    let sql_text = format!("{base}{predicate}ORDER BY {order} LIMIT 51");
    let mut query = sqlx::query(sqlx::AssertSqlSafe(sql_text.as_str()))
        .bind(owner_id)
        .bind(q)
        .bind(kind);
    if let Some((key, group)) = cursor {
        if sort == "title" {
            query = query.bind(key.clone()).bind(*group);
        } else {
            let parsed =
                OffsetDateTime::parse(key, &time::format_description::well_known::Rfc3339).ok();
            query = query.bind(parsed).bind(*group);
        }
    }
    let rows = query.fetch_all(pool).await?;
    let mut rows: Vec<ArtifactRow> = rows.iter().map(ArtifactRow::from_pgrow).collect();
    let next = if rows.len() > 50 {
        let last = rows.pop().expect("51st row");
        let key = if sort == "title" {
            last.title().to_lowercase()
        } else {
            rfc3339(last.created_at)
        };
        Some(format!(
            "{}_{}",
            key,
            last.artifact_group_id.expect("grouped")
        ))
    } else {
        None
    };
    Ok((rows, next))
}

fn inline_mime(mime: &str) -> bool {
    let main = mime.split(';').next().unwrap_or(mime).trim();
    if main == "application/pdf" {
        return true;
    }
    let Some((main_type, sub)) = main.split_once('/') else {
        return false;
    };
    match main_type {
        "image" => matches!(
            sub,
            "png" | "jpeg" | "webp" | "gif" | "avif" | "bmp" | "svg+xml"
        ),
        "audio" => matches!(
            sub,
            "mpeg" | "wav" | "x-wav" | "webm" | "ogg" | "mp4" | "aac" | "flac"
        ),
        "video" => matches!(sub, "mp4" | "webm" | "ogg"),
        _ => false,
    }
}

/// Percent-encode like JS `encodeURIComponent` (for Content-Disposition).
fn encode_uri_component(value: &str) -> String {
    let mut out = String::new();
    for byte in value.bytes() {
        match byte {
            b'A'..=b'Z'
            | b'a'..=b'z'
            | b'0'..=b'9'
            | b'-'
            | b'_'
            | b'.'
            | b'!'
            | b'~'
            | b'*'
            | b'\''
            | b'('
            | b')' => out.push(byte as char),
            _ => out.push_str(&format!("%{byte:02X}")),
        }
    }
    out
}

fn parse_uuid_param(raw: &str) -> Result<Uuid, ApiError> {
    Uuid::parse_str(raw).map_err(|_| ApiError::new(StatusCode::BAD_REQUEST, "Invalid artifact ID."))
}

pub async fn versions(
    State(state): State<AppState>,
    AxumPath(raw_id): AxumPath<String>,
) -> ApiResult<serde_json::Value> {
    let pool = state.require_pool()?.clone();
    let id = parse_uuid_param(&raw_id)?;
    let entries = read_versions(&pool, &state.owner_id, id)
        .await
        .map_err(artifact_error)?;
    if entries.is_empty() {
        return Err(ApiError::new(StatusCode::NOT_FOUND, "Artifact not found."));
    }
    Ok(Json(serde_json::json!({ "versions": entries })))
}

pub async fn metadata(
    State(state): State<AppState>,
    AxumPath(raw_id): AxumPath<String>,
) -> ApiResult<ArtifactView> {
    let pool = state.require_pool()?.clone();
    let id = parse_uuid_param(&raw_id)?;
    let Some(row) = read_row(&pool, &state.owner_id, id)
        .await
        .map_err(artifact_error)?
    else {
        return Err(ApiError::new(StatusCode::NOT_FOUND, "File not found."));
    };
    Ok(Json(artifact_view(&row)))
}

pub async fn remove(
    State(state): State<AppState>,
    AxumPath(raw_id): AxumPath<String>,
    _: crate::EmptyOrEmptyObject,
) -> ApiResult<serde_json::Value> {
    let pool = state.require_pool()?.clone();
    let id = parse_uuid_param(&raw_id)?;
    let deleted = delete_artifact(&pool, &state.owner_id, id)
        .await
        .map_err(artifact_error)?;
    if !deleted {
        return Err(ApiError::new(StatusCode::NOT_FOUND, "Artifact not found."));
    }
    state.events.refresh();
    let sweep_pool = pool.clone();
    let sweep_owner = state.owner_id.clone();
    tokio::spawn(async move {
        if let Err(error) = sweep_eligible(&sweep_pool, &sweep_owner).await {
            tracing::error!(event = "artifact_sweep_failed", error = %error, "artifact sweep failed");
        }
    });
    Ok(Json(serde_json::json!({ "ok": true })))
}

pub async fn download(
    State(state): State<AppState>,
    AxumPath(raw_id): AxumPath<String>,
    headers: HeaderMap,
) -> Response {
    let id = match parse_uuid_param(&raw_id) {
        Ok(id) => id,
        Err(error) => return error.into_response(),
    };
    let Some(pool) = state.pool.clone() else {
        return ApiError::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "database not configured: set DATABASE_URL (see docker-compose.yaml)",
        )
        .into_response();
    };
    let found = match read_artifact_bytes(&pool, &state.data_root, &state.owner_id, id).await {
        Ok(found) => found,
        Err(error) => return artifact_error(error).into_response(),
    };
    let Some((row, bytes)) = found else {
        return ApiError::new(StatusCode::NOT_FOUND, "File not found.").into_response();
    };
    let size = row.size as i64;
    let inline = inline_mime(&row.mime_type);
    let disposition = format!(
        "{}; filename*=UTF-8''{}",
        if inline { "inline" } else { "attachment" },
        encode_uri_component(&row.name)
    );
    let base_headers = |builder: axum::http::response::Builder| {
        builder
            .header(header::CONTENT_TYPE, &row.mime_type)
            .header(header::CACHE_CONTROL, "private, no-store")
            .header("x-content-type-options", "nosniff")
            .header(header::ACCEPT_RANGES, "bytes")
            .header(header::CONTENT_DISPOSITION, &disposition)
            .header(
                header::CONTENT_SECURITY_POLICY,
                "default-src 'none'; sandbox",
            )
    };
    if let Some(range) = headers.get(header::RANGE).and_then(|v| v.to_str().ok()) {
        let parsed = parse_single_range(range, size);
        return match parsed {
            Some((start, end)) => {
                let slice = bytes[start as usize..=(end as usize)].to_vec();
                base_headers(axum::http::Response::builder())
                    .status(StatusCode::PARTIAL_CONTENT)
                    .header(header::CONTENT_RANGE, format!("bytes {start}-{end}/{size}"))
                    .header(header::CONTENT_LENGTH, (end - start + 1).to_string())
                    .body(axum::body::Body::from(slice))
                    .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
            }
            None => base_headers(axum::http::Response::builder())
                .status(StatusCode::RANGE_NOT_SATISFIABLE)
                .header(header::CONTENT_RANGE, format!("bytes */{size}"))
                .body(axum::body::Body::empty())
                .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response()),
        };
    }
    base_headers(axum::http::Response::builder())
        .status(StatusCode::OK)
        .header(header::CONTENT_LENGTH, size.to_string())
        .body(axum::body::Body::from(bytes))
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

/// Single-range parser matching upstream `^bytes=(\d*)-(\d*)$` rules.
fn parse_single_range(range: &str, size: i64) -> Option<(i64, i64)> {
    let spec = range.strip_prefix("bytes=")?;
    let (a, b) = spec.split_once('-')?;
    if a.is_empty() && b.is_empty() {
        return None;
    }
    if !a.bytes().all(|c| c.is_ascii_digit()) || !b.bytes().all(|c| c.is_ascii_digit()) {
        return None;
    }
    let start: i64 = if !a.is_empty() {
        a.parse().ok()?
    } else {
        let suffix: i64 = b.parse().ok()?;
        (size - suffix).max(0)
    };
    let end: i64 = if !a.is_empty() && !b.is_empty() {
        b.parse::<i64>().ok()?.min(size - 1)
    } else {
        size - 1
    };
    if start < 0 || start > end || start >= size {
        return None;
    }
    Some((start, end))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_html_page_is_titled_by_its_title_element() {
        let page = |html: &str| artifact_title("report.html", Some(html.as_bytes()));
        assert_eq!(
            page("<html><head><title>\n  Q4   sales &amp; costs </title></head></html>"),
            "Q4 sales & costs"
        );
        // An SVG title is not the page's title; the HTML one after it is.
        assert_eq!(
            page("<body><svg><title>icon</title></svg><title>Real</title></body>"),
            "Real"
        );
        // Blank, missing, or past the first 8 KiB: the file name. An empty
        // first title is the page's title (browsers show none), so a later
        // title, SVG or HTML, never takes its place.
        assert_eq!(page("<title>   </title>"), "report");
        assert_eq!(
            page("<title></title><svg><title>Evil</title></svg>"),
            "report"
        );
        assert_eq!(page("<title></title><title>Second</title>"), "report");
        assert_eq!(page("<p>no title</p>"), "report");
        let late = format!(
            "<!--{}--><title>Late</title>",
            "x".repeat(PAGE_TITLE_SCAN_BYTES)
        );
        assert_eq!(page(&late), "report");
        // Markup inside a title is text (RCDATA), and long titles are cut.
        assert_eq!(page("<title><b>x</b></title>"), "<b>x</b>");
        assert_eq!(
            page("<title>A &mdash; B &#x26; C</title>"),
            "A \u{2014} B & C"
        );
        let long = format!("<title>{}</title>", "a".repeat(500));
        assert_eq!(page(&long).chars().count(), ARTIFACT_TITLE_LIMIT);
        // Not a page: the file name, even when the bytes hold a title.
        assert_eq!(artifact_title("notes.txt", None), "notes");
        // Invalid UTF-8 and a cut-off end tag do not fail; per the HTML
        // spec (and parse5 upstream) the unfinished `</title` is text.
        assert_eq!(
            artifact_title("x.html", Some(b"<title>caf\xff</title")),
            "caf\u{fffd}</title"
        );
    }

    #[test]
    fn artifact_title_drops_one_extension_like_upstream() {
        assert_eq!(
            artifact_title("nod-test-slides.pptx", None),
            "nod-test-slides"
        );
        assert_eq!(
            artifact_title("/workspace/t/Report.Final.MD", None),
            "Report.Final"
        );
        assert_eq!(artifact_title("backup.tar.gz", None), "backup");
        assert_eq!(artifact_title("flow.N8N.json", None), "flow");
        assert_eq!(artifact_title(".bashrc", None), ".bashrc");
        assert_eq!(artifact_title("notes", None), "notes");
        // Not an extension: too long, or not alphanumeric.
        assert_eq!(artifact_title("a.abcdefghijk", None), "a.abcdefghijk");
        assert_eq!(artifact_title("v1.2-beta", None), "v1.2-beta");
        assert_eq!(artifact_title("café.été", None), "café.été");
        let long = format!("{}.md", "x".repeat(250));
        let title = artifact_title(&long, None);
        assert_eq!(title.chars().count(), ARTIFACT_TITLE_LIMIT);
        assert!(title.ends_with('…'));
    }

    #[test]
    fn artifact_scrub_keeps_labels_and_detects_independent_text() {
        let removed = Uuid::new_v4();
        let remaining = Uuid::new_v4();
        let bare = format!("/api/artifacts/{removed}");
        let kept = format!("[keep](/api/artifacts/{remaining})");
        let text =
            format!(r#"See ![report [draft]]({bare}) and [notes](<{bare}> "title") with {kept}."#);
        assert_eq!(
            scrub_artifact_links(&text, &[removed]),
            (
                Cow::Owned(format!("See report [draft] and notes with {kept}.")),
                true
            ),
        );

        let labels_only = format!(" ![image]({bare})\n[download]({bare}) ");
        assert_eq!(
            scrub_artifact_links(&labels_only, &[removed]),
            (Cow::Borrowed(" image\ndownload "), false),
        );
        let nested = format!("[![image]({bare})]({bare})");
        assert_eq!(
            scrub_artifact_links(&nested, &[removed]),
            (Cow::Borrowed("image"), false),
        );
        let escaped = format!(r"\[literal]({bare})");
        assert_eq!(
            scrub_artifact_links(&escaped, &[removed]),
            (Cow::Borrowed(escaped.as_str()), true)
        );
    }

    #[test]
    fn file_name_truncates_by_utf8_bytes_keeping_short_extension() {
        let long = format!("{}.{}", "a".repeat(300), "txt");
        let shortened = file_name(&long);
        assert_eq!(shortened.len(), 218);
        assert!(shortened.ends_with(".txt"));
        assert_eq!(file_name("short.txt"), "short.txt");
        let unicode = format!("{}tail", "\u{00e9}".repeat(200));
        assert!(file_name(&unicode).len() <= 218);
    }

    #[test]
    fn mime_and_type_classification_match_upstream_maps() {
        assert_eq!(
            file_mime_type("Report.XLSX"),
            "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
        );
        assert_eq!(file_mime_type("photo.JPG"), "image/jpeg");
        assert_eq!(file_mime_type("mystery.bin"), "application/octet-stream");
        assert_eq!(
            artifact_type("deck.pptx", "application/octet-stream"),
            Some("slides")
        );
        assert_eq!(artifact_type("sheet.csv", "text/csv"), Some("data"));
        assert_eq!(artifact_type("page.html", "text/html"), Some("docs"));
        assert_eq!(artifact_type("card.vcf", "text/vcard"), None);
        assert_eq!(artifact_type("photo.png", "image/png"), Some("images"));
        assert_eq!(stored_name("/a/b/My\nFile.txt"), "MyFile.txt");
        assert_eq!(stored_name(""), "file");
        assert_eq!(stored_type(Some("bogus")), "docs");
    }

    #[test]
    fn ranges_follow_upstream_single_range_rules() {
        assert_eq!(parse_single_range("bytes=2-5", 10), Some((2, 5)));
        assert_eq!(parse_single_range("bytes=5-", 10), Some((5, 9)));
        assert_eq!(parse_single_range("bytes=-3", 10), Some((7, 9)));
        assert_eq!(parse_single_range("bytes=-99", 10), Some((0, 9)));
        assert_eq!(parse_single_range("bytes=8-99", 10), Some((8, 9)));
        assert_eq!(parse_single_range("bytes=10-11", 10), None);
        assert_eq!(parse_single_range("bytes=-", 10), None);
        assert_eq!(parse_single_range("bytes=1-2,3-4", 10), None);
        assert_eq!(parse_single_range("items=0-1", 10), None);
    }

    #[test]
    fn inline_mime_list_matches_upstream() {
        assert!(inline_mime("image/svg+xml"));
        assert!(inline_mime("application/pdf"));
        assert!(inline_mime("audio/flac"));
        assert!(!inline_mime("text/html"));
        assert!(!inline_mime("application/octet-stream"));
    }
}
