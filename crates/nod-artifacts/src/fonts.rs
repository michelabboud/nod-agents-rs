//! Where fonts come from. The container ships Noto (Latin, CJK, colour emoji)
//! and Liberation under `/usr/share/fonts`; `NOD_ARTIFACTS_FONT_DIRS` (a
//! `:`-separated list) overrides that. Engines also load the fonts bundled
//! with the binary (Typst's defaults), so output never depends on what the
//! host happens to have, and no engine reads system font configuration.

use std::path::PathBuf;

/// Font folders used when `NOD_ARTIFACTS_FONT_DIRS` is unset.
pub const DEFAULT_FONT_DIRS: &[&str] = &["/usr/share/fonts"];
/// Most font files loaded from disk, to bound start-up time and memory.
pub const MAX_FONT_FILES: usize = 2_000;
/// Largest font file loaded (Noto CJK collections are about 20 MB each).
pub const MAX_FONT_BYTES: u64 = 64 * 1024 * 1024;

/// The configured font folders that exist.
pub fn font_dirs() -> Vec<PathBuf> {
    let configured = std::env::var("NOD_ARTIFACTS_FONT_DIRS").ok();
    let dirs: Vec<PathBuf> = match configured.as_deref() {
        Some(list) if !list.trim().is_empty() => list
            .split(':')
            .filter(|part| !part.trim().is_empty())
            .map(PathBuf::from)
            .collect(),
        _ => DEFAULT_FONT_DIRS.iter().map(PathBuf::from).collect(),
    };
    dirs.into_iter().filter(|dir| dir.is_dir()).collect()
}

/// Every font file (`.ttf`, `.otf`, `.ttc`, `.otc`) under the font folders,
/// sorted for a stable load order, within the file-count and size caps.
pub fn font_files() -> Vec<PathBuf> {
    let mut files = Vec::new();
    let mut stack = font_dirs();
    while let Some(dir) = stack.pop() {
        let Ok(entries) = std::fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            let Ok(meta) = std::fs::metadata(&path) else {
                continue;
            };
            if meta.is_dir() {
                stack.push(path);
            } else if is_font(&path) && meta.len() <= MAX_FONT_BYTES {
                files.push(path);
            }
        }
    }
    files.sort();
    files.truncate(MAX_FONT_FILES);
    files
}

fn is_font(path: &std::path::Path) -> bool {
    let extension = path
        .extension()
        .and_then(|e| e.to_str())
        .map(str::to_ascii_lowercase);
    matches!(extension.as_deref(), Some("ttf" | "otf" | "ttc" | "otc"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_font_files_are_collected() {
        assert!(is_font(std::path::Path::new("a/NotoSans.TTF")));
        assert!(is_font(std::path::Path::new("NotoSansCJK.ttc")));
        assert!(!is_font(std::path::Path::new("fonts.conf")));
    }
}
