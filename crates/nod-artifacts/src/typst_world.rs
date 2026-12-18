//! Typst embedded as a library: a sealed [`World`] that compiles one of the
//! tool's own templates against JSON data and returns a PDF.
//!
//! Security model. The spec is model output, so nothing in it ever becomes
//! Typst code: the templates are fixed files shipped inside the binary
//! (`assets/typst/`), and the spec reaches them only as data, a JSON file the
//! template reads with `json(..)`, whose strings Typst shows as text. The
//! world serves exactly the virtual files a job registers (the templates,
//! `/data.json` and the images the spec names, read through the working-folder
//! confinement by the caller); every other path is "not found". There are no
//! packages, no network, no system font configuration and no clock: fonts are
//! Typst's bundled ones plus the files [`crate::fonts::font_files`] lists, and
//! `today()` is a date the caller gives or none.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{LazyLock, OnceLock, mpsc};
use std::time::Duration as StdDuration;

use typst::diag::{FileError, FileResult, Severity, SourceDiagnostic};
use typst::foundations::{Bytes, Datetime, Duration};
use typst::syntax::{FileId, RootedPath, Source, VirtualPath, VirtualRoot};
use typst::text::{Font, FontBook, FontInfo};
use typst::utils::LazyHash;
use typst::{Library, LibraryExt, World};
use typst_pdf::PdfOptions;

use crate::error::{ArtifactError, Result};

/// Longest a single compilation may run before the tool gives up on it.
/// The process CPU cap in `limits` is the hard stop behind this.
pub const COMPILE_TIMEOUT: StdDuration = StdDuration::from_secs(120);
/// Stack for the compiler thread: deeply nested content recurses deeply.
pub const COMPILE_STACK_BYTES: usize = 64 * 1024 * 1024;
/// Most diagnostics quoted in an error message.
pub const MAX_REPORTED_DIAGNOSTICS: usize = 5;
/// Most faces read from one font collection file.
pub const MAX_FACES_PER_FILE: u32 = 64;

/// Path of the main template inside the virtual file system.
pub const MAIN_PATH: &str = "/main.typ";
/// Path of the JSON data every template reads.
pub const DATA_PATH: &str = "/data.json";

/// Shared Typst helpers every template imports as `/common.typ`.
pub const COMMON_TEMPLATE: &str = include_str!("../assets/typst/common.typ");

/// One compilation: a template, its data and the files it may read.
pub struct Job {
    /// The main template's Typst source (one of the bundled assets).
    pub template: &'static str,
    /// The data the template reads from [`DATA_PATH`].
    pub data: serde_json::Value,
    /// Extra virtual files (images), by absolute virtual path such as
    /// `/images/0.png`.
    pub files: Vec<(String, Vec<u8>)>,
    /// The date `datetime.today()` returns, if any.
    pub today: Option<(i32, u8, u8)>,
}

/// Compiles a job to PDF bytes, within [`COMPILE_TIMEOUT`].
pub fn compile_pdf(job: Job) -> Result<Vec<u8>> {
    let world = SealedWorld::new(job)?;
    let (sender, receiver) = mpsc::channel();
    std::thread::Builder::new()
        .name("typst-compile".into())
        .stack_size(COMPILE_STACK_BYTES)
        .spawn(move || {
            let result = compile_in(&world);
            // The receiver may have timed out and gone; nothing to do then.
            let _ = sender.send(result);
        })
        .map_err(|error| ArtifactError::failed(format!("could not start Typst: {error}")))?;
    match receiver.recv_timeout(COMPILE_TIMEOUT) {
        Ok(result) => result,
        // The compiler thread cannot be cancelled; the short-lived process
        // exits right after this error and takes the thread with it.
        Err(mpsc::RecvTimeoutError::Timeout) => Err(ArtifactError::limit(format!(
            "the document took longer than {} seconds to lay out; make it smaller",
            COMPILE_TIMEOUT.as_secs()
        ))),
        Err(mpsc::RecvTimeoutError::Disconnected) => Err(ArtifactError::failed(
            "the Typst compiler stopped unexpectedly",
        )),
    }
}

fn compile_in(world: &SealedWorld) -> Result<Vec<u8>> {
    let warned = typst::compile(world);
    let document = warned.output.map_err(|errors| diagnostics_error(&errors))?;
    typst_pdf::pdf(&document, &PdfOptions::default()).map_err(|errors| diagnostics_error(&errors))
}

/// Turns Typst diagnostics into one readable error. Templates are ours, so a
/// failure means the data did not fit (a broken image, for example); the
/// message names what Typst reported, not template internals.
fn diagnostics_error(errors: &[SourceDiagnostic]) -> ArtifactError {
    let mut lines: Vec<String> = errors
        .iter()
        .filter(|diag| diag.severity == Severity::Error)
        .take(MAX_REPORTED_DIAGNOSTICS)
        .map(|diag| {
            let mut line = diag.message.to_string();
            for hint in &diag.hints {
                line.push_str(&format!(" (hint: {})", hint.v));
            }
            line
        })
        .collect();
    if lines.is_empty() {
        lines.push("unknown Typst error".into());
    }
    ArtifactError::failed(format!(
        "Typst could not lay out the document: {}",
        lines.join("; ")
    ))
}

/// The world a job compiles in: only its own files, only the known fonts.
struct SealedWorld {
    library: LazyHash<Library>,
    main: FileId,
    sources: HashMap<FileId, Source>,
    files: HashMap<FileId, Bytes>,
    today: Option<Datetime>,
}

fn file_id(path: &str) -> Result<FileId> {
    let vpath = VirtualPath::new(path)
        .map_err(|_| ArtifactError::failed(format!("bad virtual path {path}")))?;
    Ok(RootedPath::new(VirtualRoot::Project, vpath).intern())
}

impl SealedWorld {
    fn new(job: Job) -> Result<Self> {
        let main = file_id(MAIN_PATH)?;
        let common = file_id("/common.typ")?;
        let mut sources = HashMap::new();
        sources.insert(main, Source::new(main, job.template.to_string()));
        sources.insert(common, Source::new(common, COMMON_TEMPLATE.to_string()));
        let mut files = HashMap::new();
        let data = serde_json::to_vec(&job.data)
            .map_err(|error| ArtifactError::failed(format!("could not encode data: {error}")))?;
        files.insert(file_id(DATA_PATH)?, Bytes::new(data));
        for (path, bytes) in job.files {
            files.insert(file_id(&path)?, Bytes::new(bytes));
        }
        let today = match job.today {
            Some((year, month, day)) => Some(
                Datetime::from_ymd(year, month, day)
                    .ok_or_else(|| ArtifactError::spec("date", "not a real calendar date"))?,
            ),
            None => None,
        };
        Ok(Self {
            library: LazyHash::new(Library::builder().build()),
            main,
            sources,
            files,
            today,
        })
    }
}

impl World for SealedWorld {
    fn library(&self) -> &LazyHash<Library> {
        &self.library
    }

    fn book(&self) -> &LazyHash<FontBook> {
        &FONTS.book
    }

    fn main(&self) -> FileId {
        self.main
    }

    fn source(&self, id: FileId) -> FileResult<Source> {
        self.sources.get(&id).cloned().ok_or_else(|| not_found(id))
    }

    fn file(&self, id: FileId) -> FileResult<Bytes> {
        if let Some(source) = self.sources.get(&id) {
            return Ok(Bytes::from_string(source.clone()));
        }
        self.files.get(&id).cloned().ok_or_else(|| not_found(id))
    }

    fn font(&self, index: usize) -> Option<Font> {
        FONTS.font(index)
    }

    fn today(&self, _offset: Option<Duration>) -> Option<Datetime> {
        self.today
    }
}

fn not_found(id: FileId) -> FileError {
    // Packages and every unregistered path end here: the world has no disk,
    // no package cache and no network behind it.
    FileError::NotFound(PathBuf::from(id.vpath().get_with_slash()))
}

/// Every font the compiler may use, loaded once per process: Typst's bundled
/// fonts plus the files under the configured font folders. Font files are
/// read once to index them and again, lazily, only when a face is used.
struct FontSet {
    book: LazyHash<FontBook>,
    slots: Vec<Slot>,
    files: Vec<(PathBuf, OnceLock<Option<Bytes>>)>,
}

struct Slot {
    source: SlotSource,
    index: u32,
    font: OnceLock<Option<Font>>,
}

enum SlotSource {
    Embedded(&'static [u8]),
    File(usize),
}

static FONTS: LazyLock<FontSet> = LazyLock::new(FontSet::load);

impl FontSet {
    fn load() -> Self {
        let mut book = FontBook::new();
        let mut slots = Vec::new();
        for data in typst_assets::fonts() {
            for index in 0..face_count(data) {
                if let Some(info) = FontInfo::new(data, index) {
                    book.push(info);
                    slots.push(Slot {
                        source: SlotSource::Embedded(data),
                        index,
                        font: OnceLock::new(),
                    });
                }
            }
        }
        let mut files = Vec::new();
        for path in crate::fonts::font_files() {
            let Ok(data) = std::fs::read(&path) else {
                continue;
            };
            let file = files.len();
            let mut any = false;
            for index in 0..face_count(&data) {
                if let Some(info) = FontInfo::new(&data, index) {
                    book.push(info);
                    slots.push(Slot {
                        source: SlotSource::File(file),
                        index,
                        font: OnceLock::new(),
                    });
                    any = true;
                }
            }
            if any {
                files.push((path, OnceLock::new()));
            }
        }
        Self {
            book: LazyHash::new(book),
            slots,
            files,
        }
    }

    fn font(&self, index: usize) -> Option<Font> {
        let slot = self.slots.get(index)?;
        slot.font
            .get_or_init(|| {
                let bytes = match slot.source {
                    SlotSource::Embedded(data) => Bytes::new(data),
                    SlotSource::File(file) => {
                        let (path, cell) = self.files.get(file)?;
                        cell.get_or_init(|| std::fs::read(path).ok().map(Bytes::new))
                            .clone()?
                    }
                };
                Font::new(bytes, slot.index)
            })
            .clone()
    }
}

/// Number of faces in a font file: a TrueType/OpenType collection (`ttcf`)
/// declares it in its header; any other file holds one face.
fn face_count(data: &[u8]) -> u32 {
    if data.get(0..4) == Some(b"ttcf".as_slice())
        && let Some(raw) = data.get(8..12)
        && let Ok(bytes) = <[u8; 4]>::try_from(raw)
    {
        return u32::from_be_bytes(bytes).min(MAX_FACES_PER_FILE);
    }
    1
}

/// Splits a `YYYY-MM-DD` date into its parts, for [`Job::today`].
pub fn parse_iso_date(text: &str) -> Option<(i32, u8, u8)> {
    let mut parts = text.trim().splitn(3, '-');
    let year = parts.next()?.parse::<i32>().ok()?;
    let month = parts.next()?.parse::<u8>().ok()?;
    let day = parts.next()?.parse::<u8>().ok()?;
    Datetime::from_ymd(year, month, day).map(|_| (year, month, day))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn job(template: &'static str, data: serde_json::Value) -> Job {
        Job {
            template,
            data,
            files: Vec::new(),
            today: None,
        }
    }

    #[test]
    fn compiles_a_template_that_reads_its_json_data() {
        let pdf = compile_pdf(job(
            "#let d = json(\"/data.json\")\n#d.greeting",
            serde_json::json!({ "greeting": "hello from data" }),
        ))
        .unwrap();
        let doc = lopdf::Document::load_mem(&pdf).unwrap();
        let text = doc.extract_text(&[1]).unwrap();
        assert!(text.contains("hello"), "{text}");
    }

    #[test]
    fn files_outside_the_registered_set_are_not_found() {
        for template in [
            "#read(\"/etc/passwd\")",
            "#read(\"../../../etc/passwd\")",
            "#image(\"/home/secret.png\")",
            "#import \"@preview/cetz:0.3.0\": *",
        ] {
            let error = compile_pdf(job(template, serde_json::json!({}))).unwrap_err();
            let text = error.to_string();
            assert!(
                matches!(error, ArtifactError::Failed { .. }),
                "{template}: {text}"
            );
            assert!(!text.contains("root:"), "{template}: {text}");
        }
    }

    #[test]
    fn today_is_fixed_by_the_job_or_absent() {
        let template = "#datetime.today().display(\"[year]-[month]-[day]\")";
        let mut with_date = job(template, serde_json::json!({}));
        with_date.today = Some((2026, 12, 18));
        let pdf = compile_pdf(with_date).unwrap();
        let text = lopdf::Document::load_mem(&pdf)
            .unwrap()
            .extract_text(&[1])
            .unwrap();
        assert!(text.contains("2026"), "{text}");
        assert!(compile_pdf(job(template, serde_json::json!({}))).is_err());
    }

    #[test]
    fn typst_errors_become_clean_failures() {
        let error = compile_pdf(job("#panic(\"boom\")", serde_json::json!({}))).unwrap_err();
        assert!(error.to_string().contains("boom"), "{error}");
    }

    #[test]
    fn dates_parse_only_when_real() {
        assert_eq!(parse_iso_date("2026-02-28"), Some((2026, 2, 28)));
        assert_eq!(parse_iso_date("2026-02-30"), None);
        assert_eq!(parse_iso_date("next tuesday"), None);
    }

    #[test]
    fn collection_headers_give_the_face_count() {
        let mut ttc = b"ttcf\0\x01\0\0\0\0\0\x03".to_vec();
        ttc.extend_from_slice(&[0; 16]);
        assert_eq!(face_count(&ttc), 3);
        assert_eq!(face_count(b"\0\x01\0\0"), 1);
        assert_eq!(face_count(b""), 1);
    }
}
