//! `nod-artifacts inspect FILE`: what the agent checks before it shares a
//! file — page count, text, sheets, slides, image size — and optional page
//! previews it can look at.
//!
//! Files here may come from the owner or the web, so every format path is
//! bounded in this module, not only by the process limits: every returned
//! string is cut, sampled rows and columns are capped, Office archives are
//! checked against declared sizes before any part is read (zip 9 refuses
//! data beyond a part's declared size), spreadsheets are read as a stream of
//! cells instead of a dense grid, and a preview's pixel count is fixed
//! before rendering. What remains is held only by the memory and CPU caps
//! of `limits.rs`: hayro decodes a PDF's streams — cross-reference and
//! object streams when the file is opened, page content and images (JPEG up
//! to 65535 px a side) when a preview renders — without an output limit, so
//! a compression bomb or a giant embedded image can end the process by
//! signal. The caller (and the skill text) treats a signal death as "file
//! rejected". Nothing is ever extracted to disk except the preview PNGs.

use std::io::Read;
use std::path::Path;

use serde_json::{Value, json};

use crate::error::{ArtifactError, Result};
use crate::limits;
use crate::paths::{self, Root};

/// Most characters of document text returned for one file.
pub const MAX_TEXT_CHARS: usize = 20_000;
/// Most characters of one cell, field, title, author or sheet name.
pub const MAX_CELL_CHARS: usize = 200;
/// Most PDF pages whose text is extracted.
pub const MAX_TEXT_PAGES: u32 = 20;
/// Most decompressed bytes lopdf may produce for one stream or one page.
pub const MAX_PDF_DECOMPRESSED: usize = 64 * 1024 * 1024;
/// Most preview pages rendered in one call.
pub const MAX_PREVIEW_PAGES: usize = 10;
/// Preview scale (1.0 = 72 dpi); 2.0 gives a readable ~150 dpi page.
pub const PREVIEW_SCALE: f32 = 2.0;
/// Most pixels in one preview (40 megapixels, 160 MB of RGBA); a larger
/// page is rendered at a lower scale, reported with the preview.
pub const MAX_PREVIEW_PIXELS: f32 = 40_000_000.0;
/// Longest file-name stem kept in a preview's name, in bytes: with the tag,
/// page suffix and the atomic writer's temporary name it stays well under
/// the 255-byte file-name limit.
const MAX_PREVIEW_STEM_BYTES: usize = 160;
/// Most rows and columns sampled per sheet or CSV.
pub const MAX_SAMPLE_ROWS: usize = 10;
pub const MAX_SAMPLE_COLUMNS: usize = 30;
/// Most cells read per sheet; the rest are counted as not scanned.
pub const MAX_SHEET_CELLS: u64 = 2_000_000;
/// Most sheets described.
pub const MAX_SHEETS: usize = 64;
/// Most bytes one part of an Office file may declare.
pub const MAX_PART_BYTES: u64 = 32 * 1024 * 1024;
/// Most bytes all parts of an Office file may declare together.
pub const MAX_UNPACKED_BYTES: u64 = 256 * 1024 * 1024;
/// Most entries in an Office file. zip parses the whole central directory
/// before this can be checked; its cost is bounded by the input size cap.
pub const MAX_ZIP_ENTRIES: usize = 10_000;
/// Folder the previews are written to, inside the working folder.
pub const PREVIEW_DIR: &str = ".nod/preview";

/// Pages to preview, 1-based.
pub fn parse_pages(raw: &str) -> Result<Vec<u32>> {
    let mut pages = Vec::new();
    for part in raw.split(',').map(str::trim).filter(|p| !p.is_empty()) {
        let (from, to) = match part.split_once('-') {
            Some((a, b)) => (a.trim(), b.trim()),
            None => (part, part),
        };
        let parse = |text: &str| {
            text.parse::<u32>().ok().filter(|n| *n >= 1).ok_or_else(|| {
                ArtifactError::spec("pages", format!("`{part}` is not a page or range"))
            })
        };
        let (from, to) = (parse(from)?, parse(to)?);
        if to < from {
            return Err(ArtifactError::spec(
                "pages",
                format!("`{part}` runs backwards"),
            ));
        }
        for page in from..=to {
            pages.push(page);
            if pages.len() > MAX_PREVIEW_PAGES {
                return Err(ArtifactError::limit(format!(
                    "at most {MAX_PREVIEW_PAGES} preview pages at a time"
                )));
            }
        }
    }
    if pages.is_empty() {
        return Err(ArtifactError::spec(
            "pages",
            "no pages given; use a list such as 1,3-4",
        ));
    }
    Ok(pages)
}

/// Inspects one file in the working folder; `preview` lists PDF pages to
/// render as PNG under [`PREVIEW_DIR`].
pub fn inspect(raw: &str, root: &Root, preview: &[u32]) -> Result<Value> {
    let path = root.input(raw)?;
    limits::check_size(&path, limits::MAX_INPUT_BYTES, "the file")?;
    let bytes = std::fs::metadata(&path)?.len();
    let extension = path
        .extension()
        .and_then(|e| e.to_str())
        .map(str::to_ascii_lowercase)
        .unwrap_or_default();
    if !preview.is_empty() && extension != "pdf" {
        return Err(ArtifactError::spec(
            "pages",
            "page previews are for PDF files; convert other documents to PDF first",
        ));
    }
    let details = match extension.as_str() {
        "pdf" => pdf(&path, raw, root, preview)?,
        "xlsx" | "xlsm" => xlsx(&path)?,
        "xlsb" => xlsb(&path)?,
        "xls" | "ods" => json!({
            "note": "this format can only be read by building every cell in memory, which a \
                     hostile file can abuse; convert it first \
                     (`soffice --headless --convert-to xlsx FILE`) and inspect the .xlsx"
        }),
        "csv" | "tsv" => csv_file(&path, extension == "tsv")?,
        "docx" => docx(&path)?,
        "pptx" => pptx(&path)?,
        "png" | "jpg" | "jpeg" | "gif" | "webp" => image_file(&path)?,
        "md" | "txt" | "html" | "htm" | "svg" | "json" | "xml" | "ics" | "vcf" | "srt" | "vtt"
        | "eml" | "geojson" | "gpx" | "kml" | "ipynb" | "rss" | "atom" => text_file(&path)?,
        _ => json!({ "note": "no inspector for this file type; size only" }),
    };
    let mut out = json!({ "ok": true, "file": raw, "bytes": bytes, "type": extension });
    if let (Value::Object(out), Value::Object(details)) = (&mut out, details) {
        out.extend(details);
    }
    Ok(out)
}

/// Cuts `text` to `max` characters, marking a cut with `…`.
fn clip(text: &str, max: usize) -> String {
    let mut chars = text.char_indices();
    match chars.nth(max) {
        None => text.to_string(),
        Some((end, _)) => format!("{}…", &text[..end]),
    }
}

/// Decodes bytes that may end mid-character (a capped read) or hold
/// invalid UTF-8: a cut final character is dropped, invalid bytes become
/// U+FFFD.
fn decode_prefix(bytes: &[u8]) -> String {
    match std::str::from_utf8(bytes) {
        Ok(text) => text.to_string(),
        Err(error) if error.error_len().is_none() => {
            String::from_utf8_lossy(&bytes[..error.valid_up_to()]).into_owned()
        }
        Err(_) => String::from_utf8_lossy(bytes).into_owned(),
    }
}

fn meta(bytes: Option<&[u8]>) -> Option<String> {
    bytes.map(|b| {
        clip(
            &decode_prefix(&b[..b.len().min(MAX_CELL_CHARS * 4)]),
            MAX_CELL_CHARS,
        )
    })
}

/// A short, stable tag of the inspected path, so `a/report.pdf` and
/// `b/report.pdf` get different preview names (FNV-1a, 32 bits).
fn path_tag(raw: &str) -> String {
    let hash = raw.bytes().fold(0x811c_9dc5_u32, |hash, byte| {
        (hash ^ u32::from(byte)).wrapping_mul(0x0100_0193)
    });
    format!("{hash:08x}")
}

/// Render scale for a `width` × `height` point page: [`PREVIEW_SCALE`],
/// lowered so the image stays within [`MAX_PREVIEW_PIXELS`] and each side
/// within the renderer's 16-bit size (hayro casts with saturation, so an
/// unchecked huge page would ask for a 65535² pixmap).
fn preview_scale(width: f32, height: f32) -> Result<f32> {
    if !(width.is_finite() && height.is_finite() && width >= 1.0 && height >= 1.0) {
        return Err(ArtifactError::failed("the page has no usable size"));
    }
    let side = f32::from(u16::MAX - 1);
    let budget = (MAX_PREVIEW_PIXELS / (width * height)).sqrt();
    let scale = PREVIEW_SCALE
        .min(budget)
        .min(side / width)
        .min(side / height);
    if width * scale < 1.0 || height * scale < 1.0 {
        return Err(ArtifactError::limit(
            "the page is too elongated to preview at a readable size",
        ));
    }
    Ok(scale)
}

fn pdf(path: &Path, raw: &str, root: &Root, preview: &[u32]) -> Result<Value> {
    let data = std::fs::read(path)?;
    let document = hayro::hayro_syntax::Pdf::new(data.clone())
        .map_err(|error| ArtifactError::failed(format!("not a readable PDF: {error:?}")))?;
    let pages = document.pages();
    let page_count = pages.len();
    for &number in preview {
        if number == 0 || number as usize > page_count {
            return Err(ArtifactError::spec(
                "pages",
                format!("page {number} does not exist; the PDF has {page_count} pages"),
            ));
        }
    }
    let metadata = document.metadata();

    let options = lopdf::LoadOptions::with_max_decompressed_size(MAX_PDF_DECOMPRESSED);
    let (text, text_pages, text_error) =
        match lopdf::Document::load_mem_with_options(&data, options) {
            Ok(parsed) => {
                let numbers: Vec<u32> = parsed
                    .get_pages()
                    .keys()
                    .copied()
                    .take(MAX_TEXT_PAGES as usize)
                    .collect();
                let mut text = String::new();
                let mut errors = 0usize;
                for chunk in parsed.extract_text_chunks_with_limit(&numbers, MAX_PDF_DECOMPRESSED) {
                    match chunk {
                        Ok(part) if text.len() <= MAX_TEXT_CHARS * 4 => text.push_str(&part),
                        Ok(_) => {}
                        Err(_) => errors += 1,
                    }
                }
                let error = (errors > 0).then(|| {
                    format!("text could not be read from {errors} part(s) of the first pages")
                });
                (text, numbers.len(), error)
            }
            Err(error) => (
                String::new(),
                0,
                Some(format!("no text extracted: {error}")),
            ),
        };
    drop(data);
    let truncated = text.chars().count() > MAX_TEXT_CHARS;
    let text = clip(&text, MAX_TEXT_CHARS);

    let mut previews = Vec::new();
    if !preview.is_empty() {
        let stem = Path::new(raw)
            .file_stem()
            .and_then(|s| s.to_str())
            .map(|s| {
                let mut end = s.len().min(MAX_PREVIEW_STEM_BYTES);
                while !s.is_char_boundary(end) {
                    end -= 1;
                }
                s[..end].to_string()
            })
            .filter(|s| !s.is_empty() && s != "." && s != "..")
            .unwrap_or_else(|| "page".to_string());
        let tag = path_tag(raw);
        let cache = hayro::RenderCache::new();
        let settings = hayro::hayro_interpret::InterpreterSettings::default();
        let render = hayro::RenderSettings::default();
        for &number in preview {
            let Some(page) = (number as usize).checked_sub(1).and_then(|i| pages.get(i)) else {
                continue; // checked above
            };
            let (width, height) = page.render_dimensions();
            let scale = preview_scale(width, height)?;
            let pixmap = hayro::PixmapSettings {
                x_scale: scale,
                y_scale: scale,
                bg_color: hayro::vello_cpu::color::palette::css::WHITE,
            };
            let image = hayro::render(page, &cache, &settings, &render, &pixmap);
            let png = image.into_png().map_err(|error| {
                ArtifactError::failed(format!("preview encoding failed: {error:?}"))
            })?;
            let relative = format!("{PREVIEW_DIR}/{stem}-{tag}-page-{number}.png");
            let target = root.output(&relative, &["png"])?;
            paths::write_atomic(&target, &png)?;
            previews.push(json!({ "page": number, "file": relative, "scale": scale }));
        }
    }

    Ok(json!({
        "pages": page_count,
        "title": meta(metadata.title.as_deref()),
        "author": meta(metadata.author.as_deref()),
        "text": text,
        "text_truncated": truncated,
        "text_pages": text_pages,
        "text_error": text_error,
        "previews": previews,
    }))
}

/// One sheet read as a stream of cells: its extent, counts and the top-left
/// corner as sample rows, never a dense grid.
#[derive(Default)]
struct SheetScan {
    cells: u64,
    formulas: u64,
    last_row: Option<u32>,
    last_column: Option<u32>,
    sample: Vec<Vec<String>>,
    truncated: bool,
}

impl SheetScan {
    /// Adds one cell; returns false once [`MAX_SHEET_CELLS`] are read.
    fn add(
        &mut self,
        (row, column): (u32, u32),
        value: &calamine::DataRef<'_>,
        formula: bool,
    ) -> bool {
        self.cells += 1;
        self.formulas += u64::from(formula);
        self.last_row = self.last_row.max(Some(row));
        self.last_column = self.last_column.max(Some(column));
        let (r, c) = (row as usize, column as usize);
        if r < MAX_SAMPLE_ROWS && c < MAX_SAMPLE_COLUMNS {
            if self.sample.len() <= r {
                self.sample.resize_with(r + 1, Vec::new);
            }
            let line = &mut self.sample[r];
            if line.len() <= c {
                line.resize(c + 1, String::new());
            }
            line[c] = cell_text(value);
        }
        if self.cells >= MAX_SHEET_CELLS {
            self.truncated = true;
            return false;
        }
        true
    }

    fn json(self, name: &str, formulas: bool) -> Value {
        json!({
            "name": clip(name, MAX_CELL_CHARS),
            "rows": self.last_row.map_or(0, |r| u64::from(r) + 1),
            "columns": self.last_column.map_or(0, |c| u64::from(c) + 1),
            "cells": self.cells,
            "formulas": formulas.then_some(self.formulas),
            "cells_not_scanned": self.truncated,
            "first_rows": self.sample,
        })
    }
}

fn cell_text(value: &calamine::DataRef<'_>) -> String {
    use calamine::DataRef;
    match value {
        DataRef::Int(n) => n.to_string(),
        DataRef::Float(f) => f.to_string(),
        DataRef::String(s) | DataRef::DateTimeIso(s) | DataRef::DurationIso(s) => {
            clip(s, MAX_CELL_CHARS)
        }
        DataRef::SharedString(s) => clip(s, MAX_CELL_CHARS),
        DataRef::Bool(b) => b.to_string(),
        DataRef::DateTime(d) => d.to_string(),
        DataRef::Error(e) => format!("#{e}"),
        DataRef::Empty => String::new(),
    }
}

const SPREADSHEET_NOTE: &str = "values are as last saved; this tool does not recalculate";

fn xlsx(path: &Path) -> Result<Value> {
    check_archive(path)?;
    let mut book: calamine::Xlsx<_> = calamine::open_workbook(path)
        .map_err(|error| ArtifactError::failed(format!("not a readable spreadsheet: {error}")))?;
    let names = calamine::Reader::sheet_names(&book);
    let mut sheets = Vec::new();
    for name in names.iter().take(MAX_SHEETS) {
        let mut reader = book.worksheet_cells_reader(name).map_err(|error| {
            ArtifactError::failed(format!("sheet `{}`: {error}", clip(name, MAX_CELL_CHARS)))
        })?;
        let mut scan = SheetScan::default();
        while let Some(cell) = reader.next_cell_with_formula().map_err(|error| {
            ArtifactError::failed(format!("sheet `{}`: {error}", clip(name, MAX_CELL_CHARS)))
        })? {
            if !scan.add(cell.pos, &cell.value, cell.formula.is_some()) {
                break;
            }
        }
        sheets.push(scan.json(name, true));
    }
    Ok(json!({ "sheet_count": names.len(), "sheets": sheets, "note": SPREADSHEET_NOTE }))
}

fn xlsb(path: &Path) -> Result<Value> {
    check_archive(path)?;
    let mut book: calamine::Xlsb<_> = calamine::open_workbook(path)
        .map_err(|error| ArtifactError::failed(format!("not a readable spreadsheet: {error}")))?;
    let names = calamine::Reader::sheet_names(&book);
    let mut sheets = Vec::new();
    for name in names.iter().take(MAX_SHEETS) {
        let mut reader = book.worksheet_cells_reader(name).map_err(|error| {
            ArtifactError::failed(format!("sheet `{}`: {error}", clip(name, MAX_CELL_CHARS)))
        })?;
        let mut scan = SheetScan::default();
        while let Some(cell) = reader.next_cell().map_err(|error| {
            ArtifactError::failed(format!("sheet `{}`: {error}", clip(name, MAX_CELL_CHARS)))
        })? {
            if !scan.add(cell.get_position(), cell.get_value(), false) {
                break;
            }
        }
        sheets.push(scan.json(name, false));
    }
    Ok(json!({ "sheet_count": names.len(), "sheets": sheets, "note": SPREADSHEET_NOTE }))
}

fn csv_file(path: &Path, tabs: bool) -> Result<Value> {
    let mut reader = csv::ReaderBuilder::new()
        .has_headers(false)
        .flexible(true)
        .delimiter(if tabs { b'\t' } else { b',' })
        .from_path(path)
        .map_err(|error| ArtifactError::failed(error.to_string()))?;
    let mut record = csv::ByteRecord::new();
    let mut rows = 0u64;
    let mut widest = 0usize;
    let mut sample = Vec::new();
    loop {
        match reader.read_byte_record(&mut record) {
            Ok(false) => break,
            Ok(true) => {}
            Err(error) => {
                return Err(ArtifactError::failed(format!("row {}: {error}", rows + 1)));
            }
        }
        widest = widest.max(record.len());
        if sample.len() < MAX_SAMPLE_ROWS {
            sample.push(
                record
                    .iter()
                    .take(MAX_SAMPLE_COLUMNS)
                    .map(|field| {
                        clip(
                            &decode_prefix(&field[..field.len().min(MAX_CELL_CHARS * 4)]),
                            MAX_CELL_CHARS,
                        )
                    })
                    .collect::<Vec<_>>(),
            );
        }
        rows += 1;
    }
    Ok(json!({ "rows": rows, "columns": widest, "first_rows": sample }))
}

type Archive = zip::ZipArchive<std::fs::File>;

/// Opens an Office file as a zip and checks, before any part is read, the
/// entry count and the declared sizes; zip 9 refuses to inflate a part
/// beyond its declared size, so these checks bound what is decompressed.
fn check_archive(path: &Path) -> Result<Archive> {
    let mut archive = zip::ZipArchive::new(std::fs::File::open(path)?)
        .map_err(|error| ArtifactError::failed(format!("not a readable Office file: {error}")))?;
    if archive.len() > MAX_ZIP_ENTRIES {
        return Err(ArtifactError::limit(format!(
            "the file holds more than {MAX_ZIP_ENTRIES} parts"
        )));
    }
    let mut total = 0u64;
    for index in 0..archive.len() {
        let entry = archive.by_index_raw(index).map_err(|error| {
            ArtifactError::failed(format!("not a readable Office file: {error}"))
        })?;
        if entry.size() > MAX_PART_BYTES {
            return Err(ArtifactError::limit(format!(
                "the part `{}` unpacks to more than {MAX_PART_BYTES} bytes",
                clip(&entry.name().unwrap_or_default(), MAX_CELL_CHARS)
            )));
        }
        total = total.saturating_add(entry.size());
    }
    if total > MAX_UNPACKED_BYTES {
        return Err(ArtifactError::limit(format!(
            "the file unpacks to more than {MAX_UNPACKED_BYTES} bytes"
        )));
    }
    Ok(archive)
}

/// Part names of an archive (folders left out).
fn part_names(archive: &Archive) -> Vec<String> {
    (0..archive.len())
        .filter_map(|i| {
            archive
                .name_for_index(i)?
                .ok()
                .map(|name| name.into_owned())
        })
        .filter(|name| !name.ends_with('/'))
        .collect()
}

/// Reads one part; its size was checked by [`check_archive`].
fn read_part(archive: &mut Archive, name: &str) -> Result<Option<String>> {
    let entry = match archive.by_name(name) {
        Ok(entry) => entry,
        Err(zip::result::ZipError::FileNotFound) => return Ok(None),
        Err(error) => return Err(ArtifactError::failed(format!("{name}: {error}"))),
    };
    let mut bytes = Vec::new();
    entry
        .take(MAX_PART_BYTES)
        .read_to_end(&mut bytes)
        .map_err(|error| ArtifactError::failed(format!("{name}: {error}")))?;
    Ok(Some(decode_prefix(&bytes)))
}

/// What an Office XML part holds: its text (cut at a cap; counting goes on
/// to the end), paragraphs, tables and tracked deletions.
#[derive(Default)]
struct XmlStats {
    text: String,
    paragraphs: usize,
    tables: usize,
    deletions: usize,
}

fn xml_stats(xml: &str) -> Result<XmlStats> {
    use quick_xml::events::Event;
    let mut reader = quick_xml::Reader::from_str(xml);
    let mut stats = XmlStats::default();
    let mut inside = false;
    let full = |stats: &XmlStats| stats.text.len() > MAX_TEXT_CHARS * 4;
    loop {
        match reader.read_event() {
            Ok(Event::Start(tag)) => match tag.local_name().as_ref() {
                "t" => inside = true,
                "tbl" => stats.tables += 1,
                "delText" => stats.deletions += 1,
                _ => {}
            },
            Ok(Event::Empty(tag)) => match tag.local_name().as_ref() {
                "p" => stats.paragraphs += 1,
                "tbl" => stats.tables += 1,
                _ => {}
            },
            Ok(Event::End(tag)) => match tag.local_name().as_ref() {
                "t" => inside = false,
                "p" => {
                    stats.paragraphs += 1;
                    if !stats.text.is_empty() && !stats.text.ends_with('\n') && !full(&stats) {
                        stats.text.push('\n');
                    }
                }
                _ => {}
            },
            Ok(Event::Text(text)) if inside && !full(&stats) => {
                stats.text.push_str(&text.xml10_content());
            }
            Ok(Event::GeneralRef(reference)) if inside && !full(&stats) => {
                if let Ok(Some(character)) = reference.resolve_char_ref() {
                    stats.text.push(character);
                } else {
                    // Office XML only uses the five predefined entities;
                    // anything else is dropped rather than guessed.
                    let resolved = match reference.xml10_content().as_ref() {
                        "amp" => "&",
                        "lt" => "<",
                        "gt" => ">",
                        "quot" => "\"",
                        "apos" => "'",
                        _ => "",
                    };
                    stats.text.push_str(resolved);
                }
            }
            Ok(Event::Eof) => break,
            Ok(_) => {}
            Err(error) => return Err(ArtifactError::failed(format!("bad XML: {error}"))),
        }
    }
    Ok(stats)
}

fn docx(path: &Path) -> Result<Value> {
    let mut archive = check_archive(path)?;
    let names = part_names(&archive);
    let xml = read_part(&mut archive, "word/document.xml")?.ok_or_else(|| {
        ArtifactError::failed("not a Word document: word/document.xml is missing")
    })?;
    let stats = xml_stats(&xml)?;
    let images = names
        .iter()
        .filter(|n| n.starts_with("word/media/"))
        .count();
    let mut hidden = Vec::new();
    if stats.deletions > 0 {
        hidden.push("tracked_deletions");
    }
    if names.iter().any(|n| n == "word/comments.xml") {
        hidden.push("comments");
    }
    if names.iter().any(|n| n.starts_with("word/header")) {
        hidden.push("headers");
    }
    if names.iter().any(|n| n.starts_with("word/footer")) {
        hidden.push("footers");
    }
    let truncated = stats.text.chars().count() > MAX_TEXT_CHARS;
    Ok(json!({
        "paragraphs": stats.paragraphs,
        "tables": stats.tables,
        "images": images,
        "text": clip(&stats.text, MAX_TEXT_CHARS),
        "text_truncated": truncated,
        "not_in_text": hidden,
    }))
}

/// The slide number of a part name `ppt/slides/slideN.xml` (N written
/// without sign or leading zero, as PowerPoint writes it).
fn slide_number(name: &str) -> Option<u32> {
    let digits = name
        .strip_prefix("ppt/slides/slide")?
        .strip_suffix(".xml")?;
    if digits.is_empty() || digits.starts_with('0') || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    digits.parse().ok()
}

fn pptx(path: &Path) -> Result<Value> {
    let mut archive = check_archive(path)?;
    let names = part_names(&archive);
    let mut numbers: Vec<u32> = names.iter().filter_map(|n| slide_number(n)).collect();
    numbers.sort_unstable();
    numbers.dedup();
    let mut slides = Vec::new();
    let mut total = 0usize;
    for number in &numbers {
        let name = format!("ppt/slides/slide{number}.xml");
        let xml = read_part(&mut archive, &name)?.unwrap_or_default();
        let text = xml_stats(&xml)?.text;
        let text = text.trim();
        let room = MAX_TEXT_CHARS.saturating_sub(total);
        if room == 0 {
            slides.push(json!({ "slide": number, "text": "…" }));
            break;
        }
        total += text.chars().count().min(room);
        slides.push(json!({ "slide": number, "text": clip(text, room) }));
    }
    let mut hidden = Vec::new();
    if names.iter().any(|n| n.starts_with("ppt/notesSlides/")) {
        hidden.push("speaker_notes");
    }
    if names.iter().any(|n| n.starts_with("ppt/comments/")) {
        hidden.push("comments");
    }
    Ok(json!({
        "slide_count": numbers.len(),
        "slides": slides,
        "note": "slides are listed by part name, which matches the show order unless slides were reordered",
        "not_in_text": hidden,
    }))
}

fn image_file(path: &Path) -> Result<Value> {
    // Only the header is read for the size, so no decoding limits are
    // needed and a picture too large to edit can still be measured.
    let reader = image::ImageReader::open(path)?
        .with_guessed_format()
        .map_err(|error| ArtifactError::failed(error.to_string()))?;
    let format = reader
        .format()
        .map(|f| format!("{f:?}").to_ascii_lowercase());
    let (width, height) = reader
        .into_dimensions()
        .map_err(|error| ArtifactError::failed(format!("not a readable image: {error}")))?;
    Ok(json!({ "format": format, "width": width, "height": height }))
}

fn text_file(path: &Path) -> Result<Value> {
    let mut bytes = Vec::new();
    std::fs::File::open(path)?
        .take(MAX_TEXT_CHARS as u64 * 4)
        .read_to_end(&mut bytes)?;
    let text = decode_prefix(&bytes);
    let lines = text.lines().count();
    let truncated = (bytes.len() as u64) < std::fs::metadata(path)?.len()
        || text.chars().count() > MAX_TEXT_CHARS;
    Ok(json!({
        "lines_read": lines,
        "text": clip(&text, MAX_TEXT_CHARS),
        "text_truncated": truncated,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn root() -> (tempfile::TempDir, Root) {
        let dir = tempfile::tempdir().unwrap();
        let root = Root::new(dir.path()).unwrap();
        (dir, root)
    }

    fn zip_file(path: &Path, parts: &[(&str, &[u8])]) {
        let file = std::fs::File::create(path).unwrap();
        let mut zip = zip::ZipWriter::new(file);
        for (name, body) in parts {
            zip.start_file(*name, zip::write::SimpleFileOptions::default())
                .unwrap();
            std::io::Write::write_all(&mut zip, body).unwrap();
        }
        zip.finish().unwrap();
    }

    #[test]
    fn page_lists_parse_and_are_capped() {
        assert_eq!(parse_pages("1,3-4").unwrap(), vec![1, 3, 4]);
        assert!(parse_pages("0").is_err());
        assert!(parse_pages("4-2").is_err());
        assert!(parse_pages("1-50").is_err());
        assert!(parse_pages("x").is_err());
        assert!(parse_pages(",").is_err());
    }

    #[test]
    fn clipping_and_decoding_respect_characters() {
        assert_eq!(clip("héllo", 2), "hé…");
        assert_eq!(clip("hé", 2), "hé");
        // A capped read that ends inside "é" drops the half character.
        assert_eq!(decode_prefix(&"aé".as_bytes()[..2]), "a");
        assert_eq!(decode_prefix(b"a\xffb"), "a\u{fffd}b");
    }

    #[test]
    fn preview_scale_keeps_pages_inside_the_pixel_budget() {
        assert_eq!(preview_scale(612.0, 792.0).unwrap(), PREVIEW_SCALE);
        // A 100000-point page (hostile MediaBox) is scaled far down.
        let scale = preview_scale(100_000.0, 100_000.0).unwrap();
        assert!(100_000.0 * scale * 100_000.0 * scale <= MAX_PREVIEW_PIXELS * 1.001);
        // A long strip is bounded by the 16-bit side, not only the budget.
        let scale = preview_scale(14_400.0, 50.0).unwrap();
        assert!(14_400.0 * scale <= f32::from(u16::MAX));
        assert!(preview_scale(f32::NAN, 10.0).is_err());
        assert!(preview_scale(1.0e9, 1.0).is_err());
    }

    #[test]
    fn csv_and_text_are_summarised_and_capped() {
        let (dir, root) = root();
        std::fs::write(dir.path().join("a.csv"), "h1,h2\n1,2\n3,4,5\n").unwrap();
        let out = inspect("a.csv", &root, &[]).unwrap();
        assert_eq!(out["rows"], 3);
        assert_eq!(out["columns"], 3);
        // An unclosed quote makes the rest of the file one field: it is cut.
        let flood = format!("\"{}", "x".repeat(1_000_000));
        std::fs::write(dir.path().join("q.csv"), flood).unwrap();
        let out = inspect("q.csv", &root, &[]).unwrap();
        assert!(out.to_string().len() < 2_000, "{}", out.to_string().len());
        // A very wide row is counted, not sampled whole.
        std::fs::write(dir.path().join("w.csv"), ",".repeat(100_000)).unwrap();
        let out = inspect("w.csv", &root, &[]).unwrap();
        assert_eq!(out["columns"], 100_001);
        assert_eq!(
            out["first_rows"][0].as_array().unwrap().len(),
            MAX_SAMPLE_COLUMNS
        );
        // Long non-ASCII text cut mid-character still reads.
        let long = format!("a{}", "é".repeat(60_000));
        std::fs::write(dir.path().join("n.md"), long).unwrap();
        let out = inspect("n.md", &root, &[]).unwrap();
        assert_eq!(out["text_truncated"], true);
    }

    #[test]
    fn an_image_reports_its_size() {
        let (dir, root) = root();
        image::RgbImage::new(7, 5)
            .save(dir.path().join("p.png"))
            .unwrap();
        let out = inspect("p.png", &root, &[]).unwrap();
        assert_eq!(
            (out["width"].as_u64(), out["height"].as_u64()),
            (Some(7), Some(5))
        );
    }

    #[test]
    fn corrupt_files_fail_cleanly() {
        let (dir, root) = root();
        for name in [
            "bad.pdf", "bad.xlsx", "bad.docx", "bad.pptx", "bad.png", "bad.xlsb",
        ] {
            std::fs::write(dir.path().join(name), b"\x00\x01not really").unwrap();
            let error = inspect(name, &root, &[]).unwrap_err();
            assert!(
                matches!(error, ArtifactError::Failed { .. }),
                "{name}: {error}"
            );
        }
    }

    #[test]
    fn legacy_spreadsheets_are_not_parsed() {
        let (dir, root) = root();
        std::fs::write(dir.path().join("old.xls"), b"whatever").unwrap();
        let out = inspect("old.xls", &root, &[]).unwrap();
        assert!(out["note"].as_str().unwrap().contains("convert"));
    }

    #[test]
    fn a_docx_is_read_without_extraction_and_hidden_parts_are_named() {
        let (dir, root) = root();
        zip_file(
            &dir.path().join("d.docx"),
            &[
                (
                    "word/document.xml",
                    br#"<w:document xmlns:w="w"><w:body><w:p><w:r><w:t>Hello &amp; bye</w:t></w:r></w:p><w:p/><w:tbl></w:tbl><w:p><w:del><w:r><w:delText>secret</w:delText></w:r></w:del></w:p></w:body></w:document>"#,
                ),
                ("word/comments.xml", b"<c/>"),
                ("word/media/", b""),
                ("word/media/a.png", b"x"),
            ],
        );
        let out = inspect("d.docx", &root, &[]).unwrap();
        assert_eq!(out["paragraphs"], 3, "{out}");
        assert_eq!(out["tables"], 1);
        assert_eq!(out["images"], 1);
        let text = out["text"].as_str().unwrap();
        assert!(
            text.contains("Hello & bye") && !text.contains("secret"),
            "{out}"
        );
        assert_eq!(out["not_in_text"], json!(["tracked_deletions", "comments"]));
    }

    #[test]
    fn a_pptx_lists_slides_in_number_order() {
        let (dir, root) = root();
        let slide = |t: &str| {
            format!(
                r#"<p:sld xmlns:a="a" xmlns:p="p"><a:p><a:r><a:t>{t}</a:t></a:r></a:p></p:sld>"#
            )
        };
        let (s1, s2, s10) = (slide("one"), slide("two"), slide("ten"));
        zip_file(
            &dir.path().join("s.pptx"),
            &[
                ("ppt/slides/slide10.xml", s10.as_bytes()),
                ("ppt/slides/slide2.xml", s2.as_bytes()),
                ("ppt/slides/slide1.xml", s1.as_bytes()),
                ("ppt/slides/slide01.xml", s1.as_bytes()),
                ("ppt/notesSlides/notesSlide1.xml", b"<n/>"),
            ],
        );
        let out = inspect("s.pptx", &root, &[]).unwrap();
        assert_eq!(out["slide_count"], 3, "{out}");
        let texts: Vec<_> = out["slides"]
            .as_array()
            .unwrap()
            .iter()
            .map(|s| s["text"].as_str().unwrap().to_string())
            .collect();
        assert_eq!(texts, ["one", "two", "ten"]);
        assert_eq!(out["not_in_text"], json!(["speaker_notes"]));
    }

    #[test]
    fn an_office_file_declaring_too_much_is_refused_before_reading() {
        let (dir, root) = root();
        let big = vec![b' '; (MAX_PART_BYTES + 1) as usize];
        zip_file(&dir.path().join("big.docx"), &[("word/document.xml", &big)]);
        let error = inspect("big.docx", &root, &[]).unwrap_err();
        assert!(matches!(error, ArtifactError::Limit { .. }), "{error}");
    }

    fn xlsx_with_cells(path: &Path, cells: &[(u32, u16, &str)]) {
        let mut book = rust_xlsxwriter::Workbook::new();
        let sheet = book.add_worksheet();
        sheet.set_name("Data").unwrap();
        for (row, column, text) in cells {
            if let Some(formula) = text.strip_prefix('=') {
                sheet
                    .write_formula(*row, *column, format!("={formula}").as_str())
                    .unwrap();
            } else {
                sheet.write_string(*row, *column, *text).unwrap();
            }
        }
        book.save(path).unwrap();
    }

    #[test]
    fn a_spreadsheet_is_streamed_not_expanded() {
        let (dir, root) = root();
        let long = "y".repeat(5_000);
        xlsx_with_cells(
            &dir.path().join("s.xlsx"),
            &[
                (0, 0, "Name"),
                (0, 1, &long),
                (1, 0, "=1+1"),
                (6102, 16383, "far"),
            ],
        );
        let out = inspect("s.xlsx", &root, &[]).unwrap();
        let sheet = &out["sheets"][0];
        assert_eq!(sheet["name"], "Data", "{out}");
        // A cell at XFD6103 is described by its extent; nothing dense is built.
        assert_eq!(
            (sheet["rows"].as_u64(), sheet["columns"].as_u64()),
            (Some(6103), Some(16384))
        );
        assert_eq!(sheet["cells"], 4);
        assert_eq!(sheet["formulas"], 1);
        assert_eq!(sheet["first_rows"][0][0], "Name");
        assert!(sheet["first_rows"][0][1].as_str().unwrap().chars().count() <= MAX_CELL_CHARS + 1);
    }

    /// A one-page PDF with the text "Hello inspect", built with lopdf.
    fn tiny_pdf(media_box: [i64; 4]) -> Vec<u8> {
        use lopdf::content::{Content, Operation};
        use lopdf::{Document, Object, Stream, dictionary};
        let mut doc = Document::with_version("1.5");
        let pages_id = doc.new_object_id();
        let font_id = doc.add_object(dictionary! {
            "Type" => "Font", "Subtype" => "Type1", "BaseFont" => "Helvetica",
        });
        let resources_id = doc.add_object(dictionary! {
            "Font" => dictionary! { "F1" => font_id },
        });
        let content = Content {
            operations: vec![
                Operation::new("BT", vec![]),
                Operation::new("Tf", vec!["F1".into(), 24.into()]),
                Operation::new("Td", vec![72.into(), 720.into()]),
                Operation::new("Tj", vec![Object::string_literal("Hello inspect")]),
                Operation::new("ET", vec![]),
            ],
        };
        let content_id = doc.add_object(Stream::new(dictionary! {}, content.encode().unwrap()));
        let page_id = doc.add_object(dictionary! {
            "Type" => "Page", "Parent" => pages_id, "Contents" => content_id,
            "Resources" => resources_id,
            "MediaBox" => media_box.iter().map(|&n| Object::from(n)).collect::<Vec<_>>(),
        });
        doc.objects.insert(
            pages_id,
            Object::Dictionary(dictionary! {
                "Type" => "Pages", "Kids" => vec![page_id.into()], "Count" => 1,
            }),
        );
        let catalog_id = doc.add_object(dictionary! { "Type" => "Catalog", "Pages" => pages_id });
        doc.trailer.set("Root", catalog_id);
        let mut bytes = Vec::new();
        doc.save_to(&mut bytes).unwrap();
        bytes
    }

    #[test]
    fn a_pdf_reports_pages_text_and_renders_a_preview() {
        let (dir, root) = root();
        std::fs::write(dir.path().join("t.pdf"), tiny_pdf([0, 0, 612, 792])).unwrap();
        let out = inspect("t.pdf", &root, &[1]).unwrap();
        assert_eq!(out["pages"], 1, "{out}");
        assert!(
            out["text"].as_str().unwrap().contains("Hello inspect"),
            "{out}"
        );
        assert_eq!(out["text_error"], Value::Null);
        let preview = out["previews"][0]["file"].as_str().unwrap();
        assert!(preview.starts_with(".nod/preview/t-") && preview.ends_with("-page-1.png"));
        let png = image::open(dir.path().join(preview)).unwrap();
        // US Letter at scale 2 is 1224 x 1584.
        assert_eq!((png.width(), png.height()), (1224, 1584));
        // A missing page is refused before anything is rendered.
        std::fs::remove_dir_all(dir.path().join(".nod")).unwrap();
        let error = inspect("t.pdf", &root, &[1, 2]).unwrap_err();
        assert!(matches!(error, ArtifactError::Spec { .. }), "{error}");
        assert!(!dir.path().join(".nod").exists());
    }

    #[test]
    fn a_huge_page_is_previewed_within_the_pixel_budget() {
        let (dir, root) = root();
        std::fs::write(dir.path().join("h.pdf"), tiny_pdf([0, 0, 100_000, 100_000])).unwrap();
        let out = inspect("h.pdf", &root, &[1]).unwrap();
        let png = image::open(
            dir.path()
                .join(out["previews"][0]["file"].as_str().unwrap()),
        )
        .unwrap();
        assert!(
            f64::from(png.width()) * f64::from(png.height())
                <= f64::from(MAX_PREVIEW_PIXELS) * 1.01
        );
    }

    #[test]
    fn a_long_multibyte_name_still_gets_a_preview() {
        let (dir, root) = root();
        let name = format!("{}.pdf", "\u{1F642}".repeat(60));
        std::fs::write(dir.path().join(&name), tiny_pdf([0, 0, 612, 792])).unwrap();
        let out = inspect(&name, &root, &[1]).unwrap();
        let file = out["previews"][0]["file"].as_str().unwrap();
        assert!(Path::new(file).file_name().unwrap().len() < 200, "{file}");
    }

    #[test]
    fn previews_are_only_for_pdfs() {
        let (dir, root) = root();
        std::fs::write(dir.path().join("a.csv"), "1\n").unwrap();
        assert!(matches!(
            inspect("a.csv", &root, &[1]),
            Err(ArtifactError::Spec { .. })
        ));
    }

    #[cfg(unix)]
    #[test]
    fn a_symlinked_preview_folder_creates_nothing_outside() {
        let (dir, root) = root();
        let outside = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("t.pdf"), tiny_pdf([0, 0, 612, 792])).unwrap();
        std::os::unix::fs::symlink(outside.path(), dir.path().join(".nod")).unwrap();
        let error = inspect("t.pdf", &root, &[1]).unwrap_err();
        assert!(matches!(error, ArtifactError::Path { .. }), "{error}");
        assert!(!outside.path().join("preview").exists());
    }
}
