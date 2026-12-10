//! Tool-result file downloads (port of upstream
//! `src/providers/composio/downloads.ts` + `src/app-files.ts`
//! and `src/shared/files.ts` validators).
//!
//! Upstream defers downloads behind lazy closures; this port
//! rewrites `s3url` records into explicit
//! [`IntegrationDownload`] markers and fetches on demand
//! through the SSRF-guarded public fetch.

use std::time::Duration;

use nod_ports::{IntegrationDownload, IntegrationFile};
use serde_json::{Map, Value};
use url::Url;

use crate::public_web::{Purpose, SystemResolver, fetch_pinned, public_url};

pub const FILE_BYTES: usize = 90 * 1024 * 1024;
const DOWNLOAD_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_REDIRECTS: usize = 3;

const KNOWN_EXTENSIONS: [&str; 21] = [
    "pdf", "png", "jpg", "jpeg", "gif", "webp", "svg", "mp3", "wav", "mp4", "mov", "webm", "zip",
    "json", "csv", "txt", "md", "html", "xml", "docx", "xlsx",
];

fn file_name(name: &str) -> String {
    let name = name.trim();
    let dot = name.rfind('.');
    let extension = match dot {
        Some(index) if index > 0 && name.len() - index <= 16 => name[index..].to_string(),
        _ => String::new(),
    };
    if name.len() <= 218 {
        return name.to_string();
    }
    let room = 218usize.saturating_sub(extension.len());
    let mut truncated = String::new();
    let mut used = 0usize;
    for ch in name.chars() {
        let len = ch.len_utf8();
        if used + len > room {
            break;
        }
        used += len;
        truncated.push(ch);
    }
    format!("{truncated}{extension}")
}

fn file_title(name: &str) -> String {
    let base = name
        .rsplit(['/', '\\'])
        .next()
        .unwrap_or(name)
        .chars()
        .filter(|ch| !ch.is_control())
        .collect::<String>();
    let trimmed = base.trim();
    if trimmed.is_empty() || trimmed == "." || trimmed == ".." {
        "file".to_string()
    } else {
        trimmed.to_string()
    }
}

fn safe_mime_type(mime_type: Option<&str>) -> String {
    let candidate = mime_type
        .unwrap_or("")
        .split(';')
        .next()
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    let valid = {
        let parts: Vec<&str> = candidate.splitn(2, '/').collect();
        parts.len() == 2
            && parts.iter().all(|part| {
                !part.is_empty()
                    && part
                        .chars()
                        .next()
                        .is_some_and(|ch| ch.is_ascii_alphanumeric())
                    && part.chars().all(|ch| {
                        ch.is_ascii_alphanumeric()
                            || matches!(ch, '!' | '#' | '$' | '&' | '^' | '_' | '.' | '+' | '-')
                    })
            })
    };
    if valid {
        candidate
    } else {
        "application/octet-stream".to_string()
    }
}

/// Port of `appFile` (app-files.ts).
pub fn app_file(
    name: Option<&str>,
    mime_type: Option<&str>,
    bytes: Vec<u8>,
) -> Result<IntegrationFile, String> {
    if bytes.is_empty() || bytes.len() > FILE_BYTES {
        return Err("The file size is unsupported.".to_string());
    }
    let mime_type = safe_mime_type(mime_type);
    let title = name.map(file_title).unwrap_or_else(|| "file".to_string());
    let mut name = file_name(&title);
    let has_known_extension = name
        .rsplit_once('.')
        .is_some_and(|(_, ext)| KNOWN_EXTENSIONS.contains(&ext.to_ascii_lowercase().as_str()));
    if !has_known_extension
        && let Some(suffix) = mime_type.split('/').nth(1)
        && KNOWN_EXTENSIONS.contains(&suffix)
    {
        name = format!("{name}.{suffix}");
        name = file_name(&name);
    }
    Ok(IntegrationFile {
        name,
        mime_type,
        bytes,
    })
}

/// Marker key replacing lazy download objects in rewritten
/// results.
pub const DOWNLOAD_MARKER: &str = "$nodDownload";

fn visit(value: &Value) -> Value {
    match value {
        Value::Array(items) => Value::Array(items.iter().map(visit).collect()),
        Value::Object(map) => {
            if let Some(url) = map.get("s3url").and_then(Value::as_str) {
                let name = map
                    .get("name")
                    .and_then(Value::as_str)
                    .map(str::to_string)
                    .unwrap_or_else(|| {
                        let base = Url::parse("https://invalid.local/").expect("base url");
                        Url::options()
                            .base_url(Some(&base))
                            .parse(url)
                            .map(|parsed| parsed.path().to_string())
                            .unwrap_or_else(|_| url.to_string())
                    });
                let mime_type = map
                    .get("mimetype")
                    .or_else(|| map.get("mimeType"))
                    .and_then(Value::as_str)
                    .map(str::to_string);
                let mut marker = Map::new();
                marker.insert(
                    DOWNLOAD_MARKER.to_string(),
                    serde_json::to_value(IntegrationDownload {
                        name,
                        mime_type,
                        url: url.to_string(),
                    })
                    .unwrap_or(Value::Null),
                );
                return Value::Object(marker);
            }
            Value::Object(
                map.iter()
                    .map(|(key, item)| (key.clone(), visit(item)))
                    .collect(),
            )
        }
        other => other.clone(),
    }
}

/// Port of `createComposioFiles().downloads`: the envelope
/// unwrap plus the `s3url` rewrite (lazy fetch deferred to
/// [`fetch_download`]).
pub fn rewrite_downloads(result: &Value) -> Value {
    let mut result = result.clone();
    if let Some(response) = result.get("data").and_then(|data| data.get("response"))
        && let Some(text) = response.as_str()
        && text.contains("\"s3url\"")
        && let Ok(parsed) = serde_json::from_str::<Value>(text)
    {
        result["data"]["response"] = parsed;
    }
    visit(&result)
}

/// SSRF-guarded download of a marked file (upstream
/// `requestPublicPreview` loop: https only, ≤3 redirects,
/// `fileBytes` cap).
pub async fn fetch_download(download: &IntegrationDownload) -> Result<IntegrationFile, String> {
    let mut current = download.url.clone();
    for _ in 0..=MAX_REDIRECTS {
        let parsed =
            Url::parse(&current).map_err(|_| "The file address is invalid.".to_string())?;
        if parsed.scheme() != "https" {
            return Err("The file address is invalid.".to_string());
        }
        let (url, address) = public_url(&current, &SystemResolver).await?;
        let response = fetch_pinned(
            &url,
            &address,
            FILE_BYTES,
            false,
            Purpose::Download,
            DOWNLOAD_TIMEOUT,
        )
        .await?;
        if matches!(response.status, 301 | 302 | 303 | 307 | 308) {
            let Some(location) = response.headers.get("location") else {
                return Err(format!(
                    "The file response is unavailable (HTTP {}).",
                    response.status
                ));
            };
            current = url
                .join(location)
                .map_err(|_| "The file address is invalid.".to_string())?
                .to_string();
            continue;
        }
        if response.status != 200 {
            return Err(format!(
                "The file response is unavailable (HTTP {}).",
                response.status
            ));
        }
        return app_file(
            Some(&download.name),
            download.mime_type.as_deref(),
            response.body,
        );
    }
    Err("Too many file redirects.".to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn app_file_validation_and_naming() {
        let file = app_file(
            Some("a/b\\../x.PDF"),
            Some("application/PDF; charset=binary"),
            vec![1, 2],
        )
        .unwrap();
        assert_eq!(file.name, "x.PDF");
        assert_eq!(file.mime_type, "application/pdf");
        assert!(app_file(Some("x"), None, Vec::new()).is_err());
        let no_ext = app_file(Some("notes"), Some("text/plain"), vec![1]).unwrap();
        assert_eq!(no_ext.name, "notes");
        let with_mime_ext = app_file(Some("photo"), Some("image/png"), vec![1]).unwrap();
        assert_eq!(with_mime_ext.name, "photo.png");
        let bad_mime = app_file(Some("blob"), Some("not a mime"), vec![1]).unwrap();
        assert_eq!(bad_mime.mime_type, "application/octet-stream");
        let long = app_file(Some(&"a".repeat(300)), Some("text/plain"), vec![1]).unwrap();
        assert!(long.name.len() <= 218, "len {}", long.name.len());
    }

    #[test]
    fn downloads_rewrite_envelope_and_records() {
        let result = json!({
            "success": true,
            "data": { "response": "{\"s3url\":\"https://files.example.com/a/report.pdf\",\"name\":\"report.pdf\",\"mimetype\":\"application/pdf\"}" }
        });
        let rewritten = rewrite_downloads(&result);
        let marker = &rewritten["data"]["response"][DOWNLOAD_MARKER];
        assert_eq!(marker["name"], "report.pdf");
        assert_eq!(marker["mimeType"], "application/pdf");
        assert_eq!(marker["url"], "https://files.example.com/a/report.pdf");

        let nested = json!({ "files": [{ "s3url": "https://x.co/f.zip" }, { "keep": 1 }] });
        let rewritten = rewrite_downloads(&nested);
        assert!(rewritten["files"][0].get(DOWNLOAD_MARKER).is_some());
        assert_eq!(rewritten["files"][1]["keep"], 1);
    }
}
