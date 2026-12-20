//! `archive`: a .zip or .tar.gz (.tgz) of files and folders from the working
//! folder.
//!
//! Every path goes through the working-folder confinement, symlinks are
//! refused rather than followed (a link could point at anything the agent
//! should not ship), entries are written in name order with one fixed
//! timestamp and plain `0644` permissions, so the same inputs always make the
//! same bytes. The archive is streamed to a temporary file next to the
//! output, so a large archive never has to fit in memory.

use std::collections::BTreeMap;
use std::fs;
use std::io::{BufWriter, Read, Write};
use std::path::{Component, Path, PathBuf};

use schemars::JsonSchema;
use serde::Deserialize;

use crate::error::{ArtifactError, Result};
use crate::kind::{Ctx, Kind, Produced};
use crate::limits;
use crate::paths::{self, MAX_PATH_BYTES};

/// Most entries (files) in one archive.
pub const MAX_ENTRIES: usize = 10_000;
/// Most bytes of file content in one archive, before compression.
pub const MAX_TOTAL_BYTES: u64 = 1024 * 1024 * 1024;
/// Deepest folder nesting walked under one `folders` entry.
pub const MAX_DEPTH: usize = 32;
/// Permissions every entry gets: owner read/write, everyone else read.
pub const ENTRY_MODE: u32 = 0o644;
/// Timestamp used when the spec gives none: the earliest a ZIP can store.
pub const DEFAULT_TIMESTAMP: &str = "1980-01-01T00:00:00";

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Spec {
    /// Files to include, each a path relative to the working folder,
    /// optionally renamed inside the archive.
    #[serde(default)]
    pub files: Vec<FileEntry>,
    /// Folders to include with everything under them, each a path relative
    /// to the working folder (for example "report/images"). Entries keep
    /// that path inside the archive ("report/images/a.png"). Empty folders
    /// are not stored.
    #[serde(default)]
    pub folders: Vec<String>,
    /// Modification time stamped on every entry, as "YYYY-MM-DDTHH:MM:SS" or
    /// "YYYY-MM-DD" (read as UTC), between 1980 and 2107. Default
    /// "1980-01-01T00:00:00", so the same files always give the same archive.
    #[serde(default)]
    pub timestamp: Option<String>,
}

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct FileEntry {
    /// Path of the file, relative to the working folder.
    pub path: String,
    /// Name inside the archive, with forward slashes for folders (for
    /// example "docs/readme.txt"). Default: `path` as given.
    #[serde(default)]
    pub name_in_archive: Option<String>,
}

pub struct Archive;

impl Kind for Archive {
    const NAME: &'static str = "archive";
    const SUMMARY: &'static str =
        "A .zip or .tar.gz of files and folders from the working folder (symlinks refused).";
    const EXTENSIONS: &'static [&'static str] = &["zip", "tgz", "gz"];
    type Spec = Spec;

    fn make(spec: Spec, ctx: &Ctx<'_>) -> Result<Produced> {
        let format = format_of(ctx.output)?;
        let stamp = Stamp::parse(spec.timestamp.as_deref().unwrap_or(DEFAULT_TIMESTAMP))?;
        let entries = collect(&spec, ctx)?;
        let temp = paths::temp_sibling(ctx.output);
        let written = write_archive(&temp, format, &entries, &stamp);
        match written {
            Ok(()) => Ok(Produced::TempFile(temp)),
            Err(error) => {
                let _ = fs::remove_file(&temp);
                Err(error)
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Format {
    Zip,
    TarGz,
}

fn format_of(output: &Path) -> Result<Format> {
    let name = output
        .file_name()
        .map(|n| n.to_string_lossy().to_ascii_lowercase())
        .unwrap_or_default();
    if name.ends_with(".zip") {
        Ok(Format::Zip)
    } else if name.ends_with(".tar.gz") || name.ends_with(".tgz") {
        Ok(Format::TarGz)
    } else {
        Err(ArtifactError::path(
            name,
            "the output must end in .zip, .tar.gz or .tgz",
        ))
    }
}

/// The fixed modification time of every entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Stamp {
    year: u16,
    month: u8,
    day: u8,
    hour: u8,
    minute: u8,
    second: u8,
}

impl Stamp {
    fn parse(raw: &str) -> Result<Self> {
        let bad = || {
            ArtifactError::spec(
                "timestamp",
                format!(
                    "`{raw}` is not \"YYYY-MM-DDTHH:MM:SS\" or \"YYYY-MM-DD\" between 1980 and 2107"
                ),
            )
        };
        let (date, time) = match raw.split_once(['T', ' ']) {
            Some((date, time)) => (date, Some(time.trim_end_matches('Z'))),
            None => (raw, None),
        };
        let mut date_parts = date.split('-');
        let year: u16 = number(date_parts.next()).ok_or_else(bad)?;
        let month: u8 = number(date_parts.next()).ok_or_else(bad)?;
        let day: u8 = number(date_parts.next()).ok_or_else(bad)?;
        if date_parts.next().is_some() {
            return Err(bad());
        }
        let (hour, minute, second) = match time {
            None => (0, 0, 0),
            Some(time) => {
                let mut parts = time.split(':');
                let hour: u8 = number(parts.next()).ok_or_else(bad)?;
                let minute: u8 = number(parts.next()).ok_or_else(bad)?;
                let second: u8 = match parts.next() {
                    Some(s) => number(Some(s)).ok_or_else(bad)?,
                    None => 0,
                };
                if parts.next().is_some() {
                    return Err(bad());
                }
                (hour, minute, second)
            }
        };
        let valid = (1980..=2107).contains(&year)
            && (1..=12).contains(&month)
            && day >= 1
            && day <= days_in_month(year, month)
            && hour <= 23
            && minute <= 59
            && second <= 59;
        if !valid {
            return Err(bad());
        }
        Ok(Self {
            year,
            month,
            day,
            hour,
            minute,
            second,
        })
    }

    /// Seconds since 1970-01-01T00:00:00 UTC.
    fn unix_seconds(self) -> u64 {
        let days = days_from_civil(i64::from(self.year), self.month, self.day);
        let seconds = days * 86_400
            + i64::from(self.hour) * 3600
            + i64::from(self.minute) * 60
            + i64::from(self.second);
        u64::try_from(seconds).unwrap_or(0)
    }

    fn zip(self) -> Result<zip::DateTime> {
        zip::DateTime::from_date_and_time(
            self.year,
            self.month,
            self.day,
            self.hour,
            self.minute,
            self.second,
        )
        .map_err(|_| ArtifactError::spec("timestamp", "outside the range a ZIP can store"))
    }
}

fn number<T: std::str::FromStr>(part: Option<&str>) -> Option<T> {
    let part = part?;
    if part.is_empty() || !part.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    part.parse().ok()
}

fn days_in_month(year: u16, month: u8) -> u8 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if (year.is_multiple_of(4) && !year.is_multiple_of(100)) || year.is_multiple_of(400) => {
            29
        }
        2 => 28,
        _ => 0,
    }
}

/// Days since 1970-01-01 of a proleptic Gregorian date (Howard Hinnant's
/// algorithm).
fn days_from_civil(year: i64, month: u8, day: u8) -> i64 {
    let year = if month <= 2 { year - 1 } else { year };
    let era = year.div_euclid(400);
    let year_of_era = year - era * 400;
    let month = i64::from(month);
    let day_of_year =
        (153 * (if month > 2 { month - 3 } else { month + 9 }) + 2) / 5 + i64::from(day) - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    era * 146_097 + day_of_era - 719_468
}

/// One file to store: where it is on disk and its name in the archive.
#[derive(Debug)]
struct Entry {
    source: PathBuf,
    size: u64,
}

/// Resolves every spec path into a name-ordered list of entries, checking
/// confinement, symlinks, names and the caps before anything is written.
fn collect(spec: &Spec, ctx: &Ctx<'_>) -> Result<BTreeMap<String, Entry>> {
    if spec.files.is_empty() && spec.folders.is_empty() {
        return Err(ArtifactError::spec(
            "files",
            "give at least one file in `files` or one folder in `folders`",
        ));
    }
    let base = ctx.root.base();
    let mut entries = BTreeMap::new();
    let mut total: u64 = 0;
    for (index, file) in spec.files.iter().enumerate() {
        let field = format!("files[{index}]");
        let relative = relative_path(&file.path)?;
        refuse_symlinks(base, &relative, &file.path)?;
        if base.join(&relative) == ctx.output {
            return Err(ArtifactError::path(
                &file.path,
                "the archive cannot contain itself",
            ));
        }
        let real = ctx.root.input(&file.path)?;
        let name = match &file.name_in_archive {
            Some(name) => archive_name(name, &format!("{field}.name_in_archive"))?,
            None => archive_name(&slash_path(&relative), &format!("{field}.path"))?,
        };
        add(&mut entries, &mut total, name, real, &field)?;
    }
    for (index, folder) in spec.folders.iter().enumerate() {
        let field = format!("folders[{index}]");
        let relative = relative_path(folder)?;
        refuse_symlinks(base, &relative, folder)?;
        let start = base.join(&relative);
        let meta = fs::symlink_metadata(&start)
            .map_err(|_| ArtifactError::path(folder, "no such folder in the working folder"))?;
        if !meta.is_dir() {
            return Err(ArtifactError::path(folder, "not a folder"));
        }
        walk(&start, &relative, 0, ctx, &field, &mut entries, &mut total)?;
    }
    if entries.is_empty() {
        return Err(ArtifactError::spec(
            "folders",
            "the folders hold no files; nothing to archive",
        ));
    }
    Ok(entries)
}

fn add(
    entries: &mut BTreeMap<String, Entry>,
    total: &mut u64,
    name: String,
    source: PathBuf,
    field: &str,
) -> Result<()> {
    limits::check_size(&source, limits::MAX_INPUT_BYTES, &format!("`{name}`"))?;
    let size = fs::metadata(&source)?.len();
    *total = total.saturating_add(size);
    if *total > MAX_TOTAL_BYTES {
        return Err(ArtifactError::limit(format!(
            "the files add up to more than {MAX_TOTAL_BYTES} bytes"
        )));
    }
    if entries.len() >= MAX_ENTRIES {
        return Err(ArtifactError::limit(format!(
            "more than {MAX_ENTRIES} files in one archive"
        )));
    }
    if entries.contains_key(&name) {
        return Err(ArtifactError::spec(
            field,
            format!("`{name}` is already in the archive; give it another name_in_archive"),
        ));
    }
    entries.insert(name, Entry { source, size });
    Ok(())
}

/// Walks a folder without following symlinks. A symlink anywhere below is
/// refused by name; so is anything that is neither a file nor a folder.
fn walk(
    dir: &Path,
    relative: &Path,
    depth: usize,
    ctx: &Ctx<'_>,
    field: &str,
    entries: &mut BTreeMap<String, Entry>,
    total: &mut u64,
) -> Result<()> {
    if depth > MAX_DEPTH {
        return Err(ArtifactError::limit(format!(
            "`{}` is nested more than {MAX_DEPTH} folders deep",
            slash_path(relative)
        )));
    }
    let mut children: Vec<_> = fs::read_dir(dir)?
        .collect::<std::io::Result<Vec<_>>>()?
        .into_iter()
        .map(|entry| entry.file_name())
        .collect();
    children.sort();
    for child in children {
        let path = dir.join(&child);
        let child_relative = relative.join(&child);
        let shown = slash_path(&child_relative);
        let meta = fs::symlink_metadata(&path)?;
        let kind = meta.file_type();
        if kind.is_symlink() {
            return Err(ArtifactError::path(
                shown,
                "is a symlink; archives never follow links. Remove it or list the real files instead",
            ));
        }
        if kind.is_dir() {
            walk(
                &path,
                &child_relative,
                depth + 1,
                ctx,
                field,
                entries,
                total,
            )?;
        } else if kind.is_file() {
            if path == ctx.output {
                continue;
            }
            ctx.root.check_input(&path, &shown)?;
            let name = archive_name(&shown, field)?;
            add(entries, total, name, path, field)?;
        } else {
            return Err(ArtifactError::path(
                shown,
                "is not a regular file (a pipe, socket or device); it cannot be archived",
            ));
        }
    }
    Ok(())
}

/// The path as relative components, refusing `..`, absolute paths and an
/// empty path (the confinement in `paths` does the same; this keeps the
/// component list for naming).
fn relative_path(raw: &str) -> Result<PathBuf> {
    if raw.len() > MAX_PATH_BYTES || raw.contains('\0') {
        return Err(ArtifactError::path(
            raw.chars().take(64).collect::<String>(),
            "not a usable path",
        ));
    }
    let mut clean = PathBuf::new();
    for component in Path::new(raw).components() {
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
        return Err(ArtifactError::path(raw, "the path names nothing"));
    }
    Ok(clean)
}

/// Refuses a path if any of its components, from the working folder down,
/// is a symlink, naming the first one found.
fn refuse_symlinks(base: &Path, relative: &Path, raw: &str) -> Result<()> {
    let mut current = base.to_path_buf();
    let mut shown = PathBuf::new();
    for component in relative.components() {
        current.push(component);
        shown.push(component);
        match fs::symlink_metadata(&current) {
            Ok(meta) if meta.file_type().is_symlink() => {
                return Err(ArtifactError::path(
                    raw,
                    format!(
                        "`{}` is a symlink; archives never follow links",
                        slash_path(&shown)
                    ),
                ));
            }
            Ok(_) => {}
            Err(_) => {
                return Err(ArtifactError::path(
                    raw,
                    "no such path in the working folder",
                ));
            }
        }
    }
    Ok(())
}

fn slash_path(path: &Path) -> String {
    path.components()
        .map(|c| c.as_os_str().to_string_lossy())
        .collect::<Vec<_>>()
        .join("/")
}

/// Checks a name for inside the archive: relative, forward slashes, no `.`
/// or `..` parts, no empty parts, no control characters or backslashes.
fn archive_name(name: &str, field: &str) -> Result<String> {
    let refuse = |why: &str| Err(ArtifactError::spec(field, format!("`{name}`: {why}")));
    if name.is_empty() {
        return refuse("the name is empty");
    }
    if name.len() > MAX_PATH_BYTES {
        return refuse("the name is too long");
    }
    if name.chars().any(char::is_control) {
        return refuse("the name contains a control character");
    }
    if name.contains('\\') {
        return refuse("use forward slashes `/` between folders, not backslashes");
    }
    if name.starts_with('/') {
        return refuse("the name must be relative (no leading `/`)");
    }
    for part in name.split('/') {
        match part {
            "" => return refuse("the name has an empty part (`//` or a trailing `/`)"),
            "." | ".." => return refuse("the name may not contain `.` or `..` parts"),
            _ => {}
        }
    }
    Ok(name.to_string())
}

fn write_archive(
    temp: &Path,
    format: Format,
    entries: &BTreeMap<String, Entry>,
    stamp: &Stamp,
) -> Result<()> {
    let file = fs::File::create_new(temp)?;
    match format {
        Format::Zip => {
            let options = zip::write::SimpleFileOptions::default()
                .compression_method(zip::CompressionMethod::Deflated)
                .last_modified_time(stamp.zip()?)
                .unix_permissions(ENTRY_MODE)
                .large_file(entries.values().any(|e| e.size >= u64::from(u32::MAX)));
            let mut writer = zip::ZipWriter::new(BufWriter::new(file));
            for (name, entry) in entries {
                writer
                    .start_file(name.as_str(), options)
                    .map_err(|error| ArtifactError::failed(format!("zip `{name}`: {error}")))?;
                copy_exact(entry, &mut writer, name)?;
            }
            let inner = writer
                .finish()
                .map_err(|error| ArtifactError::failed(format!("zip: {error}")))?;
            let file = inner
                .into_inner()
                .map_err(|error| ArtifactError::failed(error.to_string()))?;
            file.sync_all()?;
        }
        Format::TarGz => {
            let gzip =
                flate2::write::GzEncoder::new(BufWriter::new(file), flate2::Compression::default());
            let mut builder = tar::Builder::new(gzip);
            let mtime = stamp.unix_seconds();
            for (name, entry) in entries {
                let mut header = tar::Header::new_gnu();
                header.set_entry_type(tar::EntryType::Regular);
                header.set_size(entry.size);
                header.set_mode(ENTRY_MODE);
                header.set_mtime(mtime);
                header.set_uid(0);
                header.set_gid(0);
                let reader = open_exact(entry, name)?;
                builder
                    .append_data(&mut header, name, reader)
                    .map_err(|error| ArtifactError::failed(format!("tar `{name}`: {error}")))?;
            }
            let gzip = builder.into_inner()?;
            let buffered = gzip.finish()?;
            let file = buffered
                .into_inner()
                .map_err(|error| ArtifactError::failed(error.to_string()))?;
            file.sync_all()?;
        }
    }
    Ok(())
}

/// Opens a file for exactly the size measured when it was listed, so a file
/// that grows while it is being archived cannot push past the caps.
fn open_exact(entry: &Entry, name: &str) -> Result<ExactReader> {
    let file = fs::File::open(&entry.source)?;
    Ok(ExactReader {
        inner: file.take(entry.size),
        remaining: entry.size,
        name: name.to_string(),
    })
}

fn copy_exact(entry: &Entry, out: &mut impl Write, name: &str) -> Result<()> {
    let mut reader = open_exact(entry, name)?;
    std::io::copy(&mut reader, out)?;
    Ok(())
}

/// Reads exactly `remaining` bytes, failing if the file shrank meanwhile
/// (a tar header has already promised the size).
struct ExactReader {
    inner: std::io::Take<fs::File>,
    remaining: u64,
    name: String,
}

impl Read for ExactReader {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let read = self.inner.read(buf)?;
        if read == 0 && self.remaining > 0 && !buf.is_empty() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                format!("`{}` changed while it was being archived", self.name),
            ));
        }
        self.remaining -= read as u64;
        Ok(read)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::paths::Root;

    struct Fixture {
        _dir: tempfile::TempDir,
        root: Root,
    }

    impl Fixture {
        fn new() -> Self {
            let dir = tempfile::tempdir().unwrap();
            let root = Root::new(dir.path()).unwrap();
            Self { _dir: dir, root }
        }

        fn write(&self, relative: &str, bytes: &[u8]) {
            let path = self.root.base().join(relative);
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(path, bytes).unwrap();
        }

        /// Runs the kind through the registry, as the binary does, and
        /// returns the archive's bytes.
        fn make(&self, output: &str, spec: serde_json::Value) -> Result<Vec<u8>> {
            let mut document = spec;
            document["kind"] = "archive".into();
            document["output"] = output.into();
            crate::registry::make(document, &self.root)?;
            Ok(fs::read(self.root.base().join(output)).unwrap())
        }
    }

    fn read_zip(bytes: Vec<u8>) -> Vec<(String, Vec<u8>, Option<u32>)> {
        let mut archive = zip::ZipArchive::new(std::io::Cursor::new(bytes)).unwrap();
        (0..archive.len())
            .map(|index| {
                let mut file = archive.by_index(index).unwrap();
                let name = file.name().unwrap().to_string();
                let mode = file.unix_mode();
                let mut contents = Vec::new();
                file.read_to_end(&mut contents).unwrap();
                (name, contents, mode)
            })
            .collect()
    }

    fn read_tar_gz(bytes: Vec<u8>) -> Vec<(String, Vec<u8>, u32, u64)> {
        let gzip = flate2::read::GzDecoder::new(std::io::Cursor::new(bytes));
        let mut archive = tar::Archive::new(gzip);
        archive
            .entries()
            .unwrap()
            .map(|entry| {
                let mut entry = entry.unwrap();
                let name = entry.path().unwrap().to_string_lossy().into_owned();
                let mode = entry.header().mode().unwrap();
                let mtime = entry.header().mtime().unwrap();
                let mut contents = Vec::new();
                entry.read_to_end(&mut contents).unwrap();
                (name, contents, mode, mtime)
            })
            .collect()
    }

    #[test]
    fn zip_holds_files_and_folders_in_name_order_with_plain_permissions() {
        let fx = Fixture::new();
        fx.write("notes.txt", b"hello");
        fx.write("site/index.html", b"<p>hi</p>");
        fx.write("site/img/logo.svg", b"<svg/>");
        let bytes = fx
            .make(
                "out/bundle.zip",
                serde_json::json!({
                    "files": [{ "path": "notes.txt", "name_in_archive": "docs/readme.txt" }],
                    "folders": ["site"],
                }),
            )
            .unwrap();
        let entries = read_zip(bytes);
        let names: Vec<_> = entries.iter().map(|e| e.0.as_str()).collect();
        assert_eq!(
            names,
            ["docs/readme.txt", "site/img/logo.svg", "site/index.html"]
        );
        assert_eq!(entries[0].1, b"hello");
        assert_eq!(entries[2].1, b"<p>hi</p>");
        for entry in &entries {
            assert_eq!(entry.2.map(|m| m & 0o7777), Some(0o644), "{}", entry.0);
        }
    }

    #[test]
    fn tar_gz_and_tgz_hold_the_files_with_the_given_timestamp() {
        let fx = Fixture::new();
        fx.write("data/a.csv", b"x,y\n1,2\n");
        fx.write("data/deep/b.txt", b"b");
        for output in ["out.tar.gz", "out.tgz"] {
            let bytes = fx
                .make(
                    output,
                    serde_json::json!({
                        "folders": ["data"],
                        "timestamp": "2026-12-24T18:00:00",
                    }),
                )
                .unwrap();
            let entries = read_tar_gz(bytes);
            let names: Vec<_> = entries.iter().map(|e| e.0.as_str()).collect();
            assert_eq!(names, ["data/a.csv", "data/deep/b.txt"]);
            assert_eq!(entries[0].1, b"x,y\n1,2\n");
            // 2026-12-24T18:00:00Z
            assert!(entries.iter().all(|e| e.2 == 0o644 && e.3 == 1_798_135_200));
        }
    }

    #[test]
    fn the_same_inputs_make_the_same_bytes() {
        let fx = Fixture::new();
        fx.write("a.txt", b"a");
        fx.write("b.txt", b"b");
        let spec = serde_json::json!({ "files": [{ "path": "b.txt" }, { "path": "a.txt" }] });
        for output in ["x.zip", "x.tar.gz"] {
            let first = fx.make(output, spec.clone()).unwrap();
            std::thread::sleep(std::time::Duration::from_millis(1100));
            let second = fx.make(output, spec.clone()).unwrap();
            assert_eq!(first, second, "{output}");
        }
    }

    #[test]
    fn a_folder_archived_into_itself_skips_the_output() {
        let fx = Fixture::new();
        fx.write("work/a.txt", b"a");
        fx.write("work/old.zip", b"stale");
        let bytes = fx
            .make("work/old.zip", serde_json::json!({ "folders": ["work"] }))
            .unwrap();
        let names: Vec<_> = read_zip(bytes).into_iter().map(|e| e.0).collect();
        assert_eq!(names, ["work/a.txt"]);
        let error = fx
            .make(
                "work/old.zip",
                serde_json::json!({ "files": [{ "path": "work/old.zip" }] }),
            )
            .unwrap_err();
        assert!(error.to_string().contains("itself"), "{error}");
    }

    #[cfg(unix)]
    #[test]
    fn symlinks_are_refused_by_name() {
        let fx = Fixture::new();
        fx.write("site/index.html", b"x");
        fx.write("real.txt", b"r");
        std::os::unix::fs::symlink(
            fx.root.base().join("real.txt"),
            fx.root.base().join("site/link.txt"),
        )
        .unwrap();
        let error = fx
            .make("a.zip", serde_json::json!({ "folders": ["site"] }))
            .unwrap_err();
        assert!(error.to_string().contains("site/link.txt"), "{error}");
        assert!(error.to_string().contains("symlink"), "{error}");

        let error = fx
            .make(
                "a.zip",
                serde_json::json!({ "files": [{ "path": "site/link.txt" }] }),
            )
            .unwrap_err();
        assert!(error.to_string().contains("symlink"), "{error}");

        std::os::unix::fs::symlink(fx.root.base().join("site"), fx.root.base().join("alias"))
            .unwrap();
        let error = fx
            .make("a.zip", serde_json::json!({ "folders": ["alias"] }))
            .unwrap_err();
        assert!(
            error.to_string().contains("`alias` is a symlink"),
            "{error}"
        );
        assert!(!fx.root.base().join("a.zip").exists());
    }

    #[test]
    fn paths_outside_the_working_folder_are_refused() {
        let fx = Fixture::new();
        for spec in [
            serde_json::json!({ "files": [{ "path": "../etc/passwd" }] }),
            serde_json::json!({ "files": [{ "path": "/etc/passwd" }] }),
            serde_json::json!({ "folders": [".."] }),
            serde_json::json!({ "folders": ["/etc"] }),
        ] {
            assert!(fx.make("a.zip", spec.clone()).is_err(), "{spec}");
        }
    }

    #[test]
    fn unsafe_names_inside_the_archive_are_refused() {
        let fx = Fixture::new();
        fx.write("a.txt", b"a");
        for name in [
            "../escape.txt",
            "/abs.txt",
            "a/../../b",
            "a\\b.txt",
            "",
            "a//b",
            "dir/",
            "bad\nname",
        ] {
            let error = fx
                .make(
                    "a.zip",
                    serde_json::json!({ "files": [{ "path": "a.txt", "name_in_archive": name }] }),
                )
                .unwrap_err();
            assert!(
                error.to_string().contains("files[0].name_in_archive"),
                "{name:?}: {error}"
            );
        }
    }

    #[test]
    fn duplicate_names_and_empty_specs_are_refused() {
        let fx = Fixture::new();
        fx.write("a.txt", b"a");
        fx.write("b.txt", b"b");
        let error = fx
            .make(
                "a.zip",
                serde_json::json!({ "files": [
                    { "path": "a.txt", "name_in_archive": "x.txt" },
                    { "path": "b.txt", "name_in_archive": "x.txt" },
                ] }),
            )
            .unwrap_err();
        assert!(
            error.to_string().contains("already in the archive"),
            "{error}"
        );
        assert!(fx.make("a.zip", serde_json::json!({})).is_err());
        fs::create_dir(fx.root.base().join("empty")).unwrap();
        assert!(
            fx.make("a.zip", serde_json::json!({ "folders": ["empty"] }))
                .is_err()
        );
    }

    #[test]
    fn archive_refuses_an_output_hard_linked_to_a_file_in_a_folder() {
        let fx = Fixture::new();
        fx.write("source/file.txt", b"original bytes");
        let input = fx.root.base().join("source/file.txt");
        let output = fx.root.base().join("output.zip");
        fs::hard_link(&input, &output).unwrap();

        let error = fx
            .make("output.zip", serde_json::json!({ "folders": ["source"] }))
            .unwrap_err();
        assert!(error.to_string().contains("overwrite"), "{error}");
        assert_eq!(fs::read(input).unwrap(), b"original bytes");
        assert_eq!(fs::read(output).unwrap(), b"original bytes");
    }

    #[test]
    fn bad_timestamps_and_extensions_are_refused() {
        let fx = Fixture::new();
        fx.write("a.txt", b"a");
        for stamp in ["1970-01-01", "2026-02-30", "2026-12-24T25:00", "yesterday"] {
            let error = fx
                .make(
                    "a.zip",
                    serde_json::json!({ "files": [{ "path": "a.txt" }], "timestamp": stamp }),
                )
                .unwrap_err();
            assert!(error.to_string().contains("timestamp"), "{stamp}: {error}");
        }
        let error = fx
            .make(
                "a.gz",
                serde_json::json!({ "files": [{ "path": "a.txt" }] }),
            )
            .unwrap_err();
        assert!(error.to_string().contains(".tar.gz"), "{error}");
    }

    #[test]
    fn the_entry_cap_is_enforced() {
        let mut entries = BTreeMap::new();
        let mut total = 0;
        let fx = Fixture::new();
        fx.write("a.txt", b"a");
        let source = fx.root.base().join("a.txt");
        for index in 0..MAX_ENTRIES {
            add(
                &mut entries,
                &mut total,
                format!("{index}"),
                source.clone(),
                "f",
            )
            .unwrap();
        }
        let error = add(&mut entries, &mut total, "over".into(), source, "f").unwrap_err();
        assert!(matches!(error, ArtifactError::Limit { .. }), "{error}");
    }

    #[test]
    fn the_total_size_cap_is_enforced() {
        let fx = Fixture::new();
        fx.write("a.txt", b"abc");
        let mut entries = BTreeMap::new();
        let mut total = MAX_TOTAL_BYTES - 2;
        let error = add(
            &mut entries,
            &mut total,
            "a.txt".into(),
            fx.root.base().join("a.txt"),
            "f",
        )
        .unwrap_err();
        assert!(matches!(error, ArtifactError::Limit { .. }), "{error}");
    }
}
