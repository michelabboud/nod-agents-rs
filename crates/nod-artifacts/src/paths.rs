//! Path confinement. Every path in a spec is relative to the working folder
//! (the folder the tool runs in, the task folder under `/workspace`), may not
//! climb out of it, and is checked again after symlinks are resolved. The spec
//! is model output, so a path in it is untrusted.

use std::fs;
use std::io::Write;
use std::path::{Component, Path, PathBuf};

use crate::error::{ArtifactError, Result};

/// Longest path accepted in a spec, in bytes.
pub const MAX_PATH_BYTES: usize = 1024;

/// The working folder every spec path is confined to.
#[derive(Debug, Clone)]
pub struct Root {
    /// Canonical absolute path of the working folder.
    base: PathBuf,
    /// Resolved output of the current artifact, when making a file.
    output: Option<PathBuf>,
}

impl Root {
    pub fn new(base: &Path) -> Result<Self> {
        let base = base
            .canonicalize()
            .map_err(|error| ArtifactError::path(base.display().to_string(), error.to_string()))?;
        Ok(Self { base, output: None })
    }

    pub fn base(&self) -> &Path {
        &self.base
    }

    pub(crate) fn with_output(&self, output: &Path) -> Self {
        Self {
            base: self.base.clone(),
            output: Some(output.to_path_buf()),
        }
    }

    /// Checks the shape of a relative spec path: not empty, not absolute,
    /// no `..`, no NUL, not too long. Returns the path joined to the base.
    fn lexical(&self, raw: &str) -> Result<PathBuf> {
        if raw.is_empty() {
            return Err(ArtifactError::path(raw, "the path is empty"));
        }
        if raw.len() > MAX_PATH_BYTES {
            let head: String = raw.chars().take(64).collect();
            return Err(ArtifactError::path(
                head,
                format!("the path is longer than {MAX_PATH_BYTES} bytes"),
            ));
        }
        if raw.contains('\0') {
            return Err(ArtifactError::path(raw, "the path contains a NUL byte"));
        }
        let candidate = Path::new(raw);
        let mut clean = PathBuf::new();
        for component in candidate.components() {
            match component {
                Component::Normal(part) => clean.push(part),
                Component::CurDir => {}
                Component::ParentDir => {
                    return Err(ArtifactError::path(raw, "the path may not contain `..`"));
                }
                Component::RootDir | Component::Prefix(_) => {
                    return Err(ArtifactError::path(
                        raw,
                        "use a path relative to the working folder, not an absolute path",
                    ));
                }
            }
        }
        if clean.as_os_str().is_empty() {
            return Err(ArtifactError::path(raw, "the path names no file"));
        }
        Ok(self.base.join(clean))
    }

    /// Resolves a path that must exist and be a regular file inside the
    /// working folder after following symlinks. Refuses the current artifact's
    /// output as an input.
    pub fn input(&self, raw: &str) -> Result<PathBuf> {
        let joined = self.lexical(raw)?;
        let real = joined
            .canonicalize()
            .map_err(|_| ArtifactError::path(raw, "no such file in the working folder"))?;
        if !real.starts_with(&self.base) {
            return Err(ArtifactError::path(
                raw,
                "the file resolves outside the working folder",
            ));
        }
        if !real.is_file() {
            return Err(ArtifactError::path(raw, "not a regular file"));
        }
        self.check_input(&real, raw)?;
        Ok(real)
    }

    /// Applies the output check to an input a kind has already resolved.
    pub(crate) fn check_input(&self, path: &Path, raw: &str) -> Result<()> {
        if let Some(output) = &self.output
            && matches_output_file(path, output).map_err(|error| {
                ArtifactError::failed(format!(
                    "could not compare `{raw}` with the output: {error}"
                ))
            })?
        {
            return Err(ArtifactError::path(
                raw,
                "the output would overwrite this input",
            ));
        }
        Ok(())
    }

    /// Resolves an output path: its extension must be one of `extensions`
    /// (lower case, without the dot), its parent folders are created inside
    /// the working folder, and an existing output must not be a symlink or a
    /// folder.
    pub fn output(&self, raw: &str, extensions: &[&str]) -> Result<PathBuf> {
        let joined = self.lexical(raw)?;
        let extension = joined
            .extension()
            .and_then(|e| e.to_str())
            .map(str::to_ascii_lowercase)
            .unwrap_or_default();
        if !extensions.contains(&extension.as_str()) {
            return Err(ArtifactError::path(
                raw,
                format!("the output must end in .{}", extensions.join(", .")),
            ));
        }
        let parent = joined
            .parent()
            .ok_or_else(|| ArtifactError::path(raw, "the path names no file"))?;
        // Check the deepest folder that already exists before creating any:
        // a symlinked folder (`.nod -> /elsewhere`) must not get new
        // folders made through it.
        let mut existing = parent;
        while !existing.exists() {
            existing = existing
                .parent()
                .ok_or_else(|| ArtifactError::path(raw, "the path names no folder"))?;
        }
        let real_existing = existing
            .canonicalize()
            .map_err(|error| ArtifactError::path(raw, error.to_string()))?;
        if !real_existing.starts_with(&self.base) {
            return Err(ArtifactError::path(
                raw,
                "the folder resolves outside the working folder",
            ));
        }
        fs::create_dir_all(parent).map_err(|error| ArtifactError::path(raw, error.to_string()))?;
        let real_parent = parent
            .canonicalize()
            .map_err(|error| ArtifactError::path(raw, error.to_string()))?;
        if !real_parent.starts_with(&self.base) {
            return Err(ArtifactError::path(
                raw,
                "the folder resolves outside the working folder",
            ));
        }
        let file_name = joined
            .file_name()
            .ok_or_else(|| ArtifactError::path(raw, "the path names no file"))?;
        let target = real_parent.join(file_name);
        if let Ok(meta) = fs::symlink_metadata(&target) {
            if meta.file_type().is_symlink() {
                return Err(ArtifactError::path(raw, "the output is a symlink"));
            }
            if meta.is_dir() {
                return Err(ArtifactError::path(raw, "the output is a folder"));
            }
        }
        Ok(target)
    }
}

fn matches_output_file(input: &Path, output: &Path) -> std::io::Result<bool> {
    if input == output {
        return Ok(true);
    }
    let output_meta = match fs::metadata(output) {
        Ok(meta) => meta,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(error),
    };
    if !output_meta.is_file() {
        return Ok(false);
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let input_meta = fs::metadata(input)?;
        Ok(input_meta.dev() == output_meta.dev() && input_meta.ino() == output_meta.ino())
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        use windows_sys::Win32::Storage::FileSystem::FILE_READ_ATTRIBUTES;

        let mut options = fs::OpenOptions::new();
        options.access_mode(FILE_READ_ATTRIBUTES);
        let input = options.open(input)?;
        let output = options.open(output)?;
        Ok(windows_file_id(&input)? == windows_file_id(&output)?)
    }
    #[cfg(not(any(unix, windows)))]
    Ok(false)
}

#[cfg(windows)]
fn windows_file_id(file: &fs::File) -> std::io::Result<(u64, [u8; 16])> {
    use std::os::windows::io::AsRawHandle;
    use windows_sys::Win32::Storage::FileSystem::{
        FILE_ID_INFO, FileIdInfo, GetFileInformationByHandleEx,
    };

    let mut info = FILE_ID_INFO::default();
    // SAFETY: The file owns a live handle, and the buffer has the type and
    // byte size required by FileIdInfo.
    let success = unsafe {
        GetFileInformationByHandleEx(
            file.as_raw_handle(),
            FileIdInfo,
            std::ptr::from_mut(&mut info).cast(),
            size_of::<FILE_ID_INFO>() as u32,
        )
    };
    if success == 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok((info.VolumeSerialNumber, info.FileId.Identifier))
}

/// Writes `bytes` to `target` atomically: a temporary file in the same
/// folder, flushed to disk, then renamed over the target.
pub fn write_atomic(target: &Path, bytes: &[u8]) -> Result<()> {
    let temp = temp_sibling(target);
    let result = (|| -> std::io::Result<()> {
        let mut file = fs::File::create_new(&temp)?;
        file.write_all(bytes)?;
        file.sync_all()?;
        fs::rename(&temp, target)
    })();
    if result.is_err() {
        let _ = fs::remove_file(&temp);
    }
    result.map_err(ArtifactError::from)
}

/// A hidden temporary path next to `target`, for producers that must write a
/// file themselves (SQLite); the caller renames it with [`commit_temp`].
pub fn temp_sibling(target: &Path) -> PathBuf {
    let name = target
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_default();
    target.with_file_name(format!(".{name}.nod-artifacts-{}.tmp", std::process::id()))
}

/// Renames a finished temporary file over the target.
pub fn commit_temp(temp: &Path, target: &Path) -> Result<()> {
    fs::rename(temp, target).map_err(|error| {
        let _ = fs::remove_file(temp);
        ArtifactError::from(error)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn root() -> (tempfile::TempDir, Root) {
        let dir = tempfile::tempdir().unwrap();
        let root = Root::new(dir.path()).unwrap();
        (dir, root)
    }

    #[test]
    fn output_paths_stay_inside_the_working_folder() {
        let (_dir, root) = root();
        let ok = root.output("reports/q4.pdf", &["pdf"]).unwrap();
        assert!(ok.starts_with(root.base()));
        assert!(ok.ends_with("reports/q4.pdf"));
        for bad in ["../x.pdf", "/etc/x.pdf", "a/../../x.pdf", "", "."] {
            assert!(root.output(bad, &["pdf"]).is_err(), "{bad} accepted");
        }
    }

    #[test]
    fn output_extension_must_match_the_kind() {
        let (_dir, root) = root();
        let error = root.output("q4.exe", &["pdf"]).unwrap_err();
        assert!(error.to_string().contains(".pdf"));
        assert!(root.output("Q4.PDF", &["pdf"]).is_ok());
    }

    #[cfg(unix)]
    #[test]
    fn symlinks_cannot_escape_the_working_folder() {
        let (dir, root) = root();
        let outside = tempfile::tempdir().unwrap();
        std::fs::write(outside.path().join("secret.txt"), "x").unwrap();
        std::os::unix::fs::symlink(outside.path(), dir.path().join("link")).unwrap();
        std::os::unix::fs::symlink(
            outside.path().join("secret.txt"),
            dir.path().join("secret.txt"),
        )
        .unwrap();
        assert!(root.input("link/secret.txt").is_err());
        assert!(root.input("secret.txt").is_err());
        assert!(root.output("link/out.pdf", &["pdf"]).is_err());
        assert!(root.output("secret.txt", &["txt"]).is_err());
    }

    #[test]
    fn inputs_must_exist_and_be_files() {
        let (dir, root) = root();
        std::fs::write(dir.path().join("a.png"), "x").unwrap();
        std::fs::create_dir(dir.path().join("d")).unwrap();
        assert!(root.input("a.png").is_ok());
        assert!(root.input("missing.png").is_err());
        assert!(root.input("d").is_err());
    }

    #[test]
    fn atomic_write_replaces_the_target_and_leaves_no_temp() {
        let (dir, root) = root();
        let target = root.output("out.txt", &["txt"]).unwrap();
        write_atomic(&target, b"one").unwrap();
        write_atomic(&target, b"two").unwrap();
        assert_eq!(std::fs::read(&target).unwrap(), b"two");
        let leftovers: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .filter_map(|e| e.ok())
            .filter(|e| e.file_name().to_string_lossy().ends_with(".tmp"))
            .collect();
        assert!(leftovers.is_empty());
    }
}
