//! Download guards (host-side mirror of upstream
//! `providers/agent-browser/downloads.ts`): the 90 MiB file cap,
//! `%PDF-` sniffing, declared-MIME validation, filename
//! sanitisation, and symlink-safe capture directories. The
//! in-container worker re-checks identity after read (TOCTOU);
//! these host guards bound what the client accepts back and
//! where a later slice may stage files.

use std::fs;
use std::path::{Path, PathBuf};

use nod_ports::computer::{BROWSER_FILE_BYTES, BrowserError, BrowserErrorCode, DownloadedFile};

/// True when the bytes start with the PDF magic (`%PDF-`).
pub fn sniff_pdf(bytes: &[u8]) -> bool {
    bytes.starts_with(b"%PDF-")
}

/// Reduce a suggested name to a bare filename: final path
/// component across `/` and `\`, control/NUL characters removed,
/// edge dots trimmed, length capped at 255 chars. Empty results
/// fall back to `"download"`.
pub fn sanitize_download_name(name: &str) -> String {
    let tail = name.rsplit(['/', '\\']).next().unwrap_or(name);
    let cleaned: String = tail
        .chars()
        .filter(|c| !c.is_control() && *c != '\u{7f}')
        .collect();
    let trimmed = cleaned.trim().trim_matches('.').trim();
    let capped: String = trimmed.chars().take(255).collect();
    if capped.is_empty() {
        "download".to_string()
    } else {
        capped
    }
}

/// Validate a declared MIME type as `token/token` (upstream
/// rule). Returns the lowercased type when valid.
pub fn validate_mime(declared: &str) -> Option<String> {
    let declared = declared.trim();
    if declared.is_empty() || declared.len() > 127 {
        return None;
    }
    let (kind, subtype) = declared.split_once('/')?;
    let token_ok = |part: &str| {
        !part.is_empty()
            && part
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || "!#$&^_.+-".contains(c))
    };
    if token_ok(kind) && token_ok(subtype) {
        Some(declared.to_ascii_lowercase())
    } else {
        None
    }
}

/// Apply every download guard: non-empty and at most
/// `BROWSER_FILE_BYTES`, PDF sniffing overrides the declared
/// MIME, invalid declared MIME falls back to
/// `application/octet-stream`, and the name is sanitised.
pub fn finalize_download(
    suggested_name: &str,
    declared_mime: &str,
    bytes: Vec<u8>,
) -> Result<DownloadedFile, BrowserError> {
    if bytes.is_empty() {
        return Err(BrowserError::with_detail(
            BrowserErrorCode::ActionFailed,
            "downloaded file is empty",
        ));
    }
    if bytes.len() > BROWSER_FILE_BYTES {
        return Err(BrowserError::with_detail(
            BrowserErrorCode::ActionFailed,
            format!(
                "downloaded file is {} bytes, over the {BROWSER_FILE_BYTES} byte cap",
                bytes.len()
            ),
        ));
    }
    let mime_type = if sniff_pdf(&bytes) {
        "application/pdf".to_string()
    } else {
        validate_mime(declared_mime).unwrap_or_else(|| "application/octet-stream".to_string())
    };
    Ok(DownloadedFile {
        bytes,
        name: sanitize_download_name(suggested_name),
        mime_type,
    })
}

/// Require `dir` to be an existing real directory (not a symlink
/// component at the final path). Returns the canonicalised form
/// for the caller to join names under.
pub fn ensure_real_dir(dir: &Path) -> Result<PathBuf, BrowserError> {
    let metadata = fs::symlink_metadata(dir).map_err(|err| {
        BrowserError::with_detail(
            BrowserErrorCode::ActionFailed,
            format!(
                "download directory {} is not readable: {err}",
                dir.display()
            ),
        )
    })?;
    if metadata.file_type().is_symlink() || !metadata.is_dir() {
        return Err(BrowserError::with_detail(
            BrowserErrorCode::ActionFailed,
            format!(
                "download directory {} is not a real directory",
                dir.display()
            ),
        ));
    }
    fs::canonicalize(dir).map_err(|err| {
        BrowserError::with_detail(
            BrowserErrorCode::ActionFailed,
            format!(
                "download directory {} cannot be resolved: {err}",
                dir.display()
            ),
        )
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pdf_sniff_and_mime_rules() {
        assert!(sniff_pdf(b"%PDF-1.7 body"));
        assert!(!sniff_pdf(b"%PD"));
        assert!(!sniff_pdf(b""));
        assert_eq!(
            validate_mime("Application/PDF").as_deref(),
            Some("application/pdf")
        );
        assert_eq!(validate_mime("text/plain").as_deref(), Some("text/plain"));
        for bad in [
            "",
            "text",
            "/plain",
            "text/",
            "te xt/plain",
            "text/pl ain",
            "a/b/c",
        ] {
            assert_eq!(validate_mime(bad), None, "accepted {bad:?}");
        }
    }

    #[test]
    fn finalize_applies_size_sniff_and_sanitize() {
        let pdf =
            finalize_download("../../evil.PDF", "text/plain", b"%PDF-1.7 x".to_vec()).unwrap();
        assert_eq!(pdf.mime_type, "application/pdf");
        assert_eq!(pdf.name, "evil.PDF");

        let bin = finalize_download("a/b\\c.bin", "nope", vec![1, 2, 3]).unwrap();
        assert_eq!(bin.mime_type, "application/octet-stream");
        assert_eq!(bin.name, "c.bin");

        let named = finalize_download("", "text/plain", b"hi".to_vec()).unwrap();
        assert_eq!(named.name, "download");

        assert!(finalize_download("x", "text/plain", Vec::new()).is_err());
        let oversize = vec![0u8; BROWSER_FILE_BYTES + 1];
        assert!(finalize_download("x", "text/plain", oversize).is_err());
        // Exactly at the cap is accepted.
        let at_cap = vec![0u8; BROWSER_FILE_BYTES];
        assert!(finalize_download("x", "application/octet-stream", at_cap).is_ok());
    }

    #[test]
    fn sanitize_strips_paths_controls_and_dots() {
        assert_eq!(sanitize_download_name("/etc/passwd"), "passwd");
        assert_eq!(sanitize_download_name("..\\..\\win.txt"), "win.txt");
        assert_eq!(sanitize_download_name("...hidden..."), "hidden");
        assert_eq!(sanitize_download_name("a\u{0}b\u{7f}c.txt"), "abc.txt");
        assert_eq!(sanitize_download_name("///"), "download");
        let long = "x".repeat(300);
        assert_eq!(sanitize_download_name(&long).chars().count(), 255);
    }

    #[test]
    fn real_dir_required() {
        let root =
            std::env::temp_dir().join(format!("nod-browser-download-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root).unwrap();
        let real = root.join("real");
        fs::create_dir(&real).unwrap();
        assert!(ensure_real_dir(&real).is_ok());

        let file = root.join("file.txt");
        fs::write(&file, b"x").unwrap();
        assert!(ensure_real_dir(&file).is_err());
        assert!(ensure_real_dir(&root.join("missing")).is_err());

        #[cfg(unix)]
        {
            let link = root.join("link");
            std::os::unix::fs::symlink(&real, &link).unwrap();
            assert!(ensure_real_dir(&link).is_err());
        }
        let _ = fs::remove_dir_all(&root);
    }
}
