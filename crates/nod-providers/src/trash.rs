//! Freedesktop XDG trash implementation of the `Trash` port
//! (upstream `src/providers/trash.ts` desktop IPC impl; the
//! Rust server has no desktop host to IPC to).
//!
//! std-only: moves the target under
//! `$XDG_DATA_HOME/Trash/files` (or `~/.local/share/Trash`)
//! with a sibling `.trashinfo` in `Trash/info` per the
//! freedesktop spec, so the owner's file manager can restore
//! it. Divergence from the spec: `DeletionDate` is stamped in
//! UTC when no local offset resolves (the spec asks for local
//! time); names collide as `<name>`, `<name>.1`, `<name>.2`, …

use std::path::{Path, PathBuf};

use nod_ports::Trash;

/// XDG trash rooted at an explicit data home (tests) or the
/// resolved `$XDG_DATA_HOME` / `~/.local/share` (production).
#[derive(Debug, Clone)]
pub struct XdgTrash {
    root: Option<PathBuf>,
}

impl Default for XdgTrash {
    fn default() -> Self {
        Self::new()
    }
}

impl XdgTrash {
    pub fn new() -> Self {
        Self { root: data_home() }
    }

    pub fn with_root(root: PathBuf) -> Self {
        Self { root: Some(root) }
    }

    fn trash_dir(&self) -> Option<PathBuf> {
        self.root.as_ref().map(|root| root.join("Trash"))
    }
}

fn data_home() -> Option<PathBuf> {
    if let Ok(xdg) = std::env::var("XDG_DATA_HOME")
        && !xdg.is_empty()
    {
        let path = PathBuf::from(xdg);
        if path.is_absolute() {
            return Some(path);
        }
    }
    let home = std::env::var_os("HOME")?;
    if home.is_empty() {
        return None;
    }
    Some(PathBuf::from(home).join(".local").join("share"))
}

fn percent_encode_path(path: &Path) -> String {
    let mut out = String::new();
    for byte in path.to_string_lossy().bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' | b'/' => {
                out.push(byte as char)
            }
            other => out.push_str(&format!("%{other:02X}")),
        }
    }
    out
}

fn deletion_date() -> String {
    let now = time::OffsetDateTime::now_local().unwrap_or_else(|_| time::OffsetDateTime::now_utc());
    let (year, month, day) = (now.year(), u8::from(now.month()), now.day());
    let (hour, minute, second) = (now.hour(), now.minute(), now.second());
    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}")
}

#[async_trait::async_trait]
impl Trash for XdgTrash {
    async fn ready(&self) -> bool {
        self.trash_dir().is_some()
    }

    async fn put(&self, path: &Path) -> Result<(), String> {
        let Some(trash_dir) = self.trash_dir() else {
            return Err("Trash is unavailable: no data home resolves.".to_string());
        };
        let absolute = if path.is_absolute() {
            path.to_path_buf()
        } else {
            std::env::current_dir()
                .map_err(|error| error.to_string())?
                .join(path)
        };
        let name = absolute
            .file_name()
            .ok_or_else(|| "Cannot trash a path without a file name.".to_string())?
            .to_string_lossy()
            .into_owned();
        let files_dir = trash_dir.join("files");
        let info_dir = trash_dir.join("info");
        std::fs::create_dir_all(&files_dir).map_err(|error| error.to_string())?;
        std::fs::create_dir_all(&info_dir).map_err(|error| error.to_string())?;
        for attempt in 0u32.. {
            let candidate = if attempt == 0 {
                name.clone()
            } else {
                format!("{name}.{attempt}")
            };
            let dest = files_dir.join(&candidate);
            if dest.exists() {
                continue;
            }
            let info_path = info_dir.join(format!("{candidate}.trashinfo"));
            let info = format!(
                "[Trash Info]\nPath={}\nDeletionDate={}\n",
                percent_encode_path(&absolute),
                deletion_date()
            );
            std::fs::write(&info_path, info).map_err(|error| error.to_string())?;
            match std::fs::rename(&absolute, &dest) {
                Ok(()) => return Ok(()),
                Err(rename_error) => {
                    // Cross-device fallback: copy (files) or
                    // recursive copy (directories), then remove.
                    let copied = if absolute.is_dir() {
                        copy_dir_all(&absolute, &dest)
                    } else {
                        std::fs::copy(&absolute, &dest)
                            .map(|_| ())
                            .map_err(|e| e.to_string())
                    };
                    if let Err(copy_error) = copied {
                        let _ = std::fs::remove_file(&info_path);
                        return Err(format!(
                            "{rename_error}; copy fallback failed: {copy_error}"
                        ));
                    }
                    let removed = if absolute.is_dir() {
                        std::fs::remove_dir_all(&absolute)
                    } else {
                        std::fs::remove_file(&absolute)
                    };
                    if let Err(error) = removed {
                        let _ = std::fs::remove_file(&info_path);
                        return Err(error.to_string());
                    }
                    return Ok(());
                }
            }
        }
        Err("Trash is unavailable.".to_string())
    }
}

fn copy_dir_all(from: &Path, to: &Path) -> Result<(), String> {
    std::fs::create_dir_all(to).map_err(|error| error.to_string())?;
    for entry in std::fs::read_dir(from).map_err(|error| error.to_string())? {
        let entry = entry.map_err(|error| error.to_string())?;
        let dest = to.join(entry.file_name());
        let source = entry.path();
        if source.is_dir() {
            copy_dir_all(&source, &dest)?;
        } else {
            std::fs::copy(&source, &dest).map_err(|error| error.to_string())?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn put_moves_file_with_trashinfo() {
        let root = std::env::temp_dir().join(format!("nod-trash-test-{}", std::process::id()));
        let home = root.join("data-home");
        let work = root.join("work");
        std::fs::create_dir_all(&work).unwrap();
        let file = work.join("note.txt");
        std::fs::write(&file, "hello").unwrap();
        let trash = XdgTrash::with_root(home.clone());
        assert!(trash.ready().await);
        trash.put(&file).await.unwrap();
        assert!(!file.exists());
        let trashed = home.join("Trash").join("files").join("note.txt");
        assert_eq!(std::fs::read_to_string(&trashed).unwrap(), "hello");
        let info =
            std::fs::read_to_string(home.join("Trash").join("info").join("note.txt.trashinfo"))
                .unwrap();
        assert!(info.starts_with("[Trash Info]\nPath="), "{info}");
        assert!(info.contains("DeletionDate="), "{info}");
        let _ = std::fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn put_suffixes_name_collisions() {
        let root = std::env::temp_dir().join(format!("nod-trash-collide-{}", std::process::id()));
        let home = root.join("data-home");
        let work = root.join("work");
        std::fs::create_dir_all(&work).unwrap();
        let trash = XdgTrash::with_root(home.clone());
        for body in ["one", "two"] {
            let file = work.join("dup.txt");
            std::fs::write(&file, body).unwrap();
            trash.put(&file).await.unwrap();
        }
        let files = home.join("Trash").join("files");
        assert!(files.join("dup.txt").exists());
        assert!(files.join("dup.txt.1").exists());
        let _ = std::fs::remove_dir_all(&root);
    }
}
