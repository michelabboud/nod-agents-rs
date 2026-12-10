//! Host-side artifact channel helpers (upstream
//! `providers/docker/index.ts` `artifactReadFailures` plus the
//! read-loop header checks). The container-side `O_NOFOLLOW`
//! dir-walk programs live in `programs`; the chunked read/write
//! loops that drive them live in `client`. Semantics pinned here:
//! stderr tokens map to the exact upstream operator messages,
//! identity headers are `dev:ino:size:mtime_ns:ctime_ns`, and any
//! identity/size drift mid-read fails `Changed`.

use nod_ports::computer::{WorkspaceError, WorkspaceErrorCode};

/// Map a container helper's stderr token to the typed failure
/// (upstream `artifactReadFailures`). Unknown tokens (including
/// exit-1 with no token) collapse to the generic failure.
pub fn artifact_failure(token: &str) -> WorkspaceError {
    let (code, message) = match token.trim() {
        "missing" => (
            WorkspaceErrorCode::Missing,
            "No file exists at that workspace path.",
        ),
        "not_file" => (
            WorkspaceErrorCode::NotFile,
            "That workspace path is not a regular file.",
        ),
        "too_large" => (
            WorkspaceErrorCode::TooLarge,
            "The workspace file is larger than the allowed size.",
        ),
        "no_space" => (
            WorkspaceErrorCode::NoSpace,
            "The workspace file operation failed (out of disk space).",
        ),
        "permission" => (
            WorkspaceErrorCode::Permission,
            "The workspace file operation failed (permission denied).",
        ),
        "read_only" => (
            WorkspaceErrorCode::ReadOnly,
            "The workspace file operation failed (read-only filesystem).",
        ),
        "name_too_long" => (
            WorkspaceErrorCode::NameTooLong,
            "The workspace file operation failed (filename too long).",
        ),
        "is_directory" => (
            WorkspaceErrorCode::IsDirectory,
            "The workspace file operation failed (path is a directory).",
        ),
        "not_directory" => (
            WorkspaceErrorCode::NotDirectory,
            "The workspace file operation failed (parent path is not a directory).",
        ),
        "symlink" => (
            WorkspaceErrorCode::Symlink,
            "The workspace file operation failed (symlink blocked).",
        ),
        "missing_base" => (
            WorkspaceErrorCode::MissingBase,
            "The workspace file operation failed (workspace directory missing).",
        ),
        _ => (
            WorkspaceErrorCode::Failed,
            "The workspace file operation failed.",
        ),
    };
    WorkspaceError::with_detail(code, message)
}

/// Size field (index 2) of an artifact identity header, if the
/// header is well-formed enough to carry one.
pub fn identity_size(header: &str) -> Option<usize> {
    header.split(':').nth(2)?.parse().ok()
}

/// Header validity for one read chunk: present within the first
/// 1024 bytes, size fits the caller's cap, and (after the first
/// chunk) identical to the pinned identity. Any failure is the
/// upstream "changed while it was read" error.
pub fn check_identity_header(
    header: &str,
    pinned: Option<&str>,
    max_bytes: usize,
) -> Result<usize, WorkspaceError> {
    let changed = || {
        WorkspaceError::with_detail(
            WorkspaceErrorCode::Changed,
            "The workspace file changed while it was read.",
        )
    };
    if pinned.is_some_and(|identity| identity != header) {
        return Err(changed());
    }
    identity_size(header)
        .filter(|size| *size <= max_bytes)
        .ok_or_else(changed)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn failure_token_table() {
        assert_eq!(
            artifact_failure("missing").code,
            WorkspaceErrorCode::Missing
        );
        assert_eq!(
            artifact_failure(" symlink\n").code,
            WorkspaceErrorCode::Symlink
        );
        assert_eq!(
            artifact_failure("no_space").code,
            WorkspaceErrorCode::NoSpace
        );
        assert_eq!(artifact_failure("garbage").code, WorkspaceErrorCode::Failed);
        assert_eq!(artifact_failure("").code, WorkspaceErrorCode::Failed);
        assert!(
            artifact_failure("missing")
                .detail
                .as_deref()
                .is_some_and(|m| m.contains("No file exists"))
        );
    }

    #[test]
    fn identity_header_checks() {
        let header = "2049:12345:11:1700000000:1700000001";
        assert_eq!(identity_size(header), Some(11));
        assert_eq!(check_identity_header(header, None, 100).unwrap(), 11);
        assert!(check_identity_header(header, Some(header), 100).is_ok());
        assert_eq!(
            check_identity_header(header, Some("1:2:3:4:5"), 100)
                .unwrap_err()
                .code,
            WorkspaceErrorCode::Changed
        );
        assert!(check_identity_header(header, None, 10).is_err());
        assert!(check_identity_header("garbage", None, 100).is_err());
    }
}
