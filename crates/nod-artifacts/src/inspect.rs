//! `nod-artifacts inspect FILE`: what the agent checks before it shares a
//! file — page count, text, sheets, slides, image size — and optional page
//! previews it can look at. Files here may come from the owner or the web,
//! so every parser runs under the process limits from `limits.rs`, reads are
//! capped, and nothing is ever extracted to disk except the preview PNGs.

use std::io::Read;
use std::path::Path;

use serde_json::{Value, json};

use crate::error::{ArtifactError, Result};
use crate::limits;
use crate::paths::{self, Root};

/// Most characters of text returned for one file.
pub const MAX_TEXT_CHARS: usize = 20_000;
/// Most PDF pages whose text is extracted.
pub const MAX_TEXT_PAGES: u32 = 20;
/// Most decompressed bytes lopdf may produce while extracting text.
pub const MAX_PDF_DECOMPRESSED: usize = 64 * 1024 * 1024;
/// Most preview pages rendered in one call.
pub const MAX_PREVIEW_PAGES: usize = 10;
/// Preview scale (1.0 = 72 dpi); 2.0 gives a readable ~150 dpi page.
pub const PREVIEW_SCALE: f32 = 2.0;
/// Most rows sampled per sheet or CSV.
pub const MAX_SAMPLE_ROWS: usize = 10;
/// Most bytes read from one part inside an Office file.
pub const MAX_PART_BYTES: u64 = 32 * 1024 * 1024;
/// Most entries looked at inside an Office file.
pub const MAX_ZIP_ENTRIES: usize = 10_000;
/// Largest image (pixels per side, and total bytes) decoded for its size.
pub const MAX_IMAGE_SIDE: u32 = 20_000;
pub const MAX_IMAGE_ALLOC: u64 = 512 * 1024 * 1024;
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
    let details = match extension.as_str() {
        "pdf" => pdf(&path, raw, root, preview)?,
        "xlsx" | "xlsm" | "xls" | "xlsb" | "ods" => spreadsheet(&path)?,
        "csv" | "tsv" => csv_file(&path, extension == "tsv")?,
        "docx" => docx(&path)?,
        "pptx" => pptx(&path)?,
        "png" | "jpg" | "jpeg" | "gif" | "webp" => image_file(&path)?,
        "md" | "txt" | "html" | "htm" | "svg" | "json" | "xml" | "ics" | "vcf" | "srt" | "vtt"
        | "eml" | "geojson" | "gpx" | "kml" | "ipynb" | "rss" | "atom" => text_file(&path)?,
        _ => json!({ "note": "no inspector for this file type; size only" }),
    };
    if !preview.is_empty() && extension != "pdf" {
        return Err(ArtifactError::spec(
            "pages",
            "page previews are for PDF files; convert other documents to PDF first",
        ));
    }
    let mut out = json!({ "ok": true, "file": raw, "bytes": bytes, "type": extension });
    if let (Value::Object(out), Value::Object(details)) = (&mut out, details) {
        out.extend(details);
    }
    Ok(out)
}

fn truncate(text: &str) -> (String, bool) {
    let mut out: String = text.chars().take(MAX_TEXT_CHARS).collect();
    let cut = out.len() < text.len();
    if cut {
        out.push('…');
    }
    (out, cut)
}

fn lossy(bytes: Option<&[u8]>) -> Option<String> {
    bytes.map(|b| String::from_utf8_lossy(b).into_owned())
}

fn pdf(path: &Path, raw: &str, root: &Root, preview: &[u32]) -> Result<Value> {
    let data = std::fs::read(path)?;
    let document = hayro::hayro_syntax::Pdf::new(data.clone())
        .map_err(|error| ArtifactError::failed(format!("not a readable PDF: {error:?}")))?;
    let pages = document.pages();
    let page_count = pages.len();
    let metadata = document.metadata();

    let text = match lopdf::Document::load_mem(&data) {
        Ok(parsed) => {
            let numbers: Vec<u32> = (1..=(page_count as u32).min(MAX_TEXT_PAGES)).collect();
            parsed
                .extract_text_with_limit(&numbers, MAX_PDF_DECOMPRESSED)
                .unwrap_or_default()
        }
        Err(_) => String::new(),
    };
    let (text, truncated) = truncate(&text);

    let mut previews = Vec::new();
    if !preview.is_empty() {
        let stem = Path::new(raw)
            .file_stem()
            .and_then(|s| s.to_str())
            .unwrap_or("page")
            .to_string();
        let cache = hayro::RenderCache::new();
        let settings = hayro::hayro_interpret::InterpreterSettings::default();
        let render = hayro::RenderSettings::default();
        let pixmap = hayro::PixmapSettings {
            x_scale: PREVIEW_SCALE,
            y_scale: PREVIEW_SCALE,
            bg_color: hayro::vello_cpu::color::palette::css::WHITE,
        };
        for &number in preview {
            let Some(page) = pages.get(number as usize - 1) else {
                return Err(ArtifactError::spec(
                    "pages",
                    format!("page {number} does not exist; the PDF has {page_count} pages"),
                ));
            };
            let image = hayro::render(page, &cache, &settings, &render, &pixmap);
            let png = image.into_png().map_err(|error| {
                ArtifactError::failed(format!("preview encoding failed: {error:?}"))
            })?;
            let relative = format!("{PREVIEW_DIR}/{stem}-page-{number}.png");
            let target = root.output(&relative, &["png"])?;
            paths::write_atomic(&target, &png)?;
            previews.push(relative);
        }
    }

    Ok(json!({
        "pages": page_count,
        "title": lossy(metadata.title.as_deref()),
        "author": lossy(metadata.author.as_deref()),
        "text": text,
        "text_truncated": truncated,
        "text_pages": (page_count as u32).min(MAX_TEXT_PAGES),
        "previews": previews,
    }))
}

fn spreadsheet(path: &Path) -> Result<Value> {
    use calamine::Reader;
    let mut workbook = calamine::open_workbook_auto(path)
        .map_err(|error| ArtifactError::failed(format!("not a readable spreadsheet: {error}")))?;
    let mut sheets = Vec::new();
    for name in workbook.sheet_names() {
        let range = workbook
            .worksheet_range(&name)
            .map_err(|error| ArtifactError::failed(format!("sheet `{name}`: {error}")))?;
        let (rows, columns) = range.get_size();
        let sample: Vec<Vec<String>> = range
            .rows()
            .take(MAX_SAMPLE_ROWS)
            .map(|row| row.iter().map(|cell| cell.to_string()).collect())
            .collect();
        let formulas = workbook
            .worksheet_formula(&name)
            .map(|f| {
                f.used_cells()
                    .filter(|(_, _, text)| !text.is_empty())
                    .count()
            })
            .unwrap_or(0);
        sheets.push(json!({
            "name": name, "rows": rows, "columns": columns,
            "formulas": formulas, "first_rows": sample,
        }));
    }
    Ok(
        json!({ "sheets": sheets, "note": "formula results are as last saved; this tool does not recalculate" }),
    )
}

fn csv_file(path: &Path, tabs: bool) -> Result<Value> {
    let mut reader = csv::ReaderBuilder::new()
        .has_headers(false)
        .flexible(true)
        .delimiter(if tabs { b'\t' } else { b',' })
        .from_path(path)
        .map_err(|error| ArtifactError::failed(error.to_string()))?;
    let mut rows = 0usize;
    let mut widest = 0usize;
    let mut sample = Vec::new();
    for record in reader.records() {
        let record =
            record.map_err(|error| ArtifactError::failed(format!("row {}: {error}", rows + 1)))?;
        widest = widest.max(record.len());
        if sample.len() < MAX_SAMPLE_ROWS {
            sample.push(record.iter().map(str::to_string).collect::<Vec<_>>());
        }
        rows += 1;
    }
    Ok(json!({ "rows": rows, "columns": widest, "first_rows": sample }))
}

/// Opens an Office file as a zip without extracting anything.
fn open_zip(path: &Path) -> Result<zip::ZipArchive<std::fs::File>> {
    let archive = zip::ZipArchive::new(std::fs::File::open(path)?)
        .map_err(|error| ArtifactError::failed(format!("not a readable Office file: {error}")))?;
    if archive.len() > MAX_ZIP_ENTRIES {
        return Err(ArtifactError::limit(format!(
            "the file holds more than {MAX_ZIP_ENTRIES} parts"
        )));
    }
    Ok(archive)
}

/// Reads one part, refusing more than [`MAX_PART_BYTES`] of decompressed data
/// whatever size the archive declares.
fn read_part(archive: &mut zip::ZipArchive<std::fs::File>, name: &str) -> Result<Option<String>> {
    let entry = match archive.by_name(name) {
        Ok(entry) => entry,
        Err(zip::result::ZipError::FileNotFound) => return Ok(None),
        Err(error) => return Err(ArtifactError::failed(format!("{name}: {error}"))),
    };
    let mut text = String::new();
    let read = entry
        .take(MAX_PART_BYTES + 1)
        .read_to_string(&mut text)
        .map_err(|error| ArtifactError::failed(format!("{name}: {error}")))?;
    if read as u64 > MAX_PART_BYTES {
        return Err(ArtifactError::limit(format!(
            "{name} is larger than {MAX_PART_BYTES} bytes"
        )));
    }
    Ok(Some(text))
}

/// Text of an Office XML part: the content of `text_tag` elements, with a
/// line break after each `block_tag` element.
fn xml_text(xml: &str, text_tag: &str, block_tag: &str) -> Result<(String, usize)> {
    use quick_xml::events::Event;
    let mut reader = quick_xml::Reader::from_str(xml);
    let mut out = String::new();
    let mut inside = false;
    let mut blocks = 0usize;
    loop {
        match reader.read_event() {
            Ok(Event::Start(tag)) if tag.local_name().as_ref() == text_tag => inside = true,
            Ok(Event::End(tag)) if tag.local_name().as_ref() == text_tag => inside = false,
            Ok(Event::End(tag)) if tag.local_name().as_ref() == block_tag => {
                blocks += 1;
                if !out.ends_with('\n') && !out.is_empty() {
                    out.push('\n');
                }
            }
            Ok(Event::Text(text)) if inside => out.push_str(&text.xml10_content()),
            Ok(Event::GeneralRef(reference)) if inside => {
                if let Ok(Some(character)) = reference.resolve_char_ref() {
                    out.push(character);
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
                    out.push_str(resolved);
                }
            }
            Ok(Event::Eof) => break,
            Ok(_) => {}
            Err(error) => return Err(ArtifactError::failed(format!("bad XML: {error}"))),
        }
        if out.len() > MAX_TEXT_CHARS * 4 {
            break;
        }
    }
    Ok((out, blocks))
}

fn docx(path: &Path) -> Result<Value> {
    let mut archive = open_zip(path)?;
    let xml = read_part(&mut archive, "word/document.xml")?.ok_or_else(|| {
        ArtifactError::failed("not a Word document: word/document.xml is missing")
    })?;
    let (text, paragraphs) = xml_text(&xml, "t", "p")?;
    let tables = xml.matches("<w:tbl>").count() + xml.matches("<w:tbl ").count();
    let images = (0..archive.len())
        .filter_map(|i| {
            archive
                .name_for_index(i)?
                .ok()
                .map(|name| name.into_owned())
        })
        .filter(|name| name.starts_with("word/media/"))
        .count();
    let (text, truncated) = truncate(&text);
    Ok(json!({
        "paragraphs": paragraphs, "tables": tables, "images": images,
        "text": text, "text_truncated": truncated,
    }))
}

fn pptx(path: &Path) -> Result<Value> {
    let mut archive = open_zip(path)?;
    let mut numbers: Vec<u32> = (0..archive.len())
        .filter_map(|i| {
            archive
                .name_for_index(i)?
                .ok()
                .map(|name| name.into_owned())
        })
        .filter_map(|name| {
            name.strip_prefix("ppt/slides/slide")?
                .strip_suffix(".xml")?
                .parse::<u32>()
                .ok()
        })
        .collect();
    numbers.sort_unstable();
    let mut slides = Vec::new();
    let mut total = 0usize;
    for number in &numbers {
        let name = format!("ppt/slides/slide{number}.xml");
        let xml = read_part(&mut archive, &name)?.unwrap_or_default();
        let (text, _) = xml_text(&xml, "t", "p")?;
        total += text.len();
        if total > MAX_TEXT_CHARS {
            slides.push(json!({ "slide": number, "text": "…" }));
            break;
        }
        slides.push(json!({ "slide": number, "text": text.trim() }));
    }
    Ok(json!({ "slide_count": numbers.len(), "slides": slides }))
}

fn image_file(path: &Path) -> Result<Value> {
    let mut reader = image::ImageReader::open(path)?
        .with_guessed_format()
        .map_err(|error| ArtifactError::failed(error.to_string()))?;
    let mut limits = image::Limits::default();
    limits.max_image_width = Some(MAX_IMAGE_SIDE);
    limits.max_image_height = Some(MAX_IMAGE_SIDE);
    limits.max_alloc = Some(MAX_IMAGE_ALLOC);
    reader.limits(limits);
    let format = reader
        .format()
        .map(|f| format!("{f:?}").to_ascii_lowercase());
    let (width, height) = reader
        .into_dimensions()
        .map_err(|error| ArtifactError::failed(format!("not a readable image: {error}")))?;
    Ok(json!({ "format": format, "width": width, "height": height }))
}

fn text_file(path: &Path) -> Result<Value> {
    let mut text = String::new();
    std::fs::File::open(path)?
        .take(MAX_TEXT_CHARS as u64 * 4)
        .read_to_string(&mut text)
        .map_err(|error| ArtifactError::failed(format!("not UTF-8 text: {error}")))?;
    let lines = text.lines().count();
    let (text, truncated) = truncate(&text);
    Ok(json!({ "lines_read": lines, "text": text, "text_truncated": truncated }))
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
    fn page_lists_parse_and_are_capped() {
        assert_eq!(parse_pages("1,3-4").unwrap(), vec![1, 3, 4]);
        assert!(parse_pages("0").is_err());
        assert!(parse_pages("4-2").is_err());
        assert!(parse_pages("1-50").is_err());
        assert!(parse_pages("x").is_err());
    }

    #[test]
    fn csv_and_text_are_summarised() {
        let (dir, root) = root();
        std::fs::write(dir.path().join("a.csv"), "h1,h2\n1,2\n3,4,5\n").unwrap();
        let out = inspect("a.csv", &root, &[]).unwrap();
        assert_eq!(out["rows"], 3);
        assert_eq!(out["columns"], 3);
        std::fs::write(dir.path().join("n.md"), "# Hi\n\ntext\n").unwrap();
        let out = inspect("n.md", &root, &[]).unwrap();
        assert!(out["text"].as_str().unwrap().contains("Hi"));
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
        for name in ["bad.pdf", "bad.xlsx", "bad.docx", "bad.pptx", "bad.png"] {
            std::fs::write(dir.path().join(name), b"\x00\x01not really").unwrap();
            let error = inspect(name, &root, &[]).unwrap_err();
            assert!(
                matches!(error, ArtifactError::Failed { .. }),
                "{name}: {error}"
            );
        }
    }

    #[test]
    fn a_docx_part_is_read_without_extraction() {
        let (dir, root) = root();
        let file = std::fs::File::create(dir.path().join("d.docx")).unwrap();
        let mut zip = zip::ZipWriter::new(file);
        zip.start_file(
            "word/document.xml",
            zip::write::SimpleFileOptions::default(),
        )
        .unwrap();
        std::io::Write::write_all(
            &mut zip,
            br#"<w:document xmlns:w="w"><w:body><w:p><w:r><w:t>Hello &amp; bye</w:t></w:r></w:p><w:tbl></w:tbl></w:body></w:document>"#,
        )
        .unwrap();
        zip.finish().unwrap();
        let out = inspect("d.docx", &root, &[]).unwrap();
        assert_eq!(out["paragraphs"], 1);
        assert_eq!(out["tables"], 1);
        assert!(
            out["text"].as_str().unwrap().contains("Hello & bye"),
            "{out}"
        );
    }

    /// A one-page PDF with the text "Hello inspect", built with lopdf.
    fn tiny_pdf() -> Vec<u8> {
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
            "MediaBox" => vec![0.into(), 0.into(), 612.into(), 792.into()],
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
        std::fs::write(dir.path().join("t.pdf"), tiny_pdf()).unwrap();
        let out = inspect("t.pdf", &root, &[1]).unwrap();
        assert_eq!(out["pages"], 1, "{out}");
        assert!(
            out["text"].as_str().unwrap().contains("Hello inspect"),
            "{out}"
        );
        let preview = out["previews"][0].as_str().unwrap();
        let png = image::open(dir.path().join(preview)).unwrap();
        // US Letter at scale 2 is 1224 x 1584.
        assert_eq!((png.width(), png.height()), (1224, 1584));
        let error = inspect("t.pdf", &root, &[2]).unwrap_err();
        assert!(matches!(error, ArtifactError::Spec { .. }), "{error}");
    }

    #[test]
    fn previews_are_only_for_pdfs() {
        let (dir, root) = root();
        std::fs::write(dir.path().join("a.csv"), "1\n").unwrap();
        assert!(inspect("a.csv", &root, &[1]).is_err());
    }
}
