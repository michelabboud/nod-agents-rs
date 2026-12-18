//! `pdf`: a laid-out PDF from the shared document model, typeset by Typst.
//!
//! The spec's blocks are turned into JSON and read by the fixed template
//! `assets/typst/document.typ`; no spec string is ever written into Typst
//! source, so text such as `#import` or `$x$` prints as itself.

use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::{Value, json};

use crate::doc::{self, Block, ListItem};
use crate::error::{ArtifactError, Result};
use crate::kind::{Ctx, Kind, Produced};
use crate::limits;
use crate::typst_world::{self, Job};

/// The template this kind renders.
const TEMPLATE: &str = include_str!("../../assets/typst/document.typ");

/// Most images in one document.
pub const MAX_IMAGES: usize = 500;
/// Largest raster image accepted, in pixels (width × height); Typst decodes
/// every image into memory.
pub const MAX_IMAGE_PIXELS: u64 = 50_000_000;
/// Most bytes of images in one document.
pub const MAX_TOTAL_IMAGE_BYTES: u64 = 400 * 1024 * 1024;

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Spec {
    /// Document title, shown at the top and stored as the PDF's title
    /// (inline Markdown allowed).
    #[serde(default)]
    pub title: Option<String>,
    /// Line under the title (inline Markdown allowed).
    #[serde(default)]
    pub subtitle: Option<String>,
    /// Author, shown under the title and stored in the PDF's metadata.
    #[serde(default)]
    pub author: Option<String>,
    /// Date shown under the title, as written (for example "18 December 2026").
    #[serde(default)]
    pub date: Option<String>,
    /// The content, top to bottom: heading, paragraph, list, table, image,
    /// quote, code, divider, page_break or markdown blocks.
    pub blocks: Vec<Block>,
    /// Paper size: "a4" (default), "letter", "a5" or "legal".
    #[serde(default)]
    pub paper: Paper,
    /// "portrait" (default) or "landscape".
    #[serde(default)]
    pub orientation: Orientation,
    /// Typeface: "sans" (default, Noto Sans), "serif" (Noto Serif) or "mono".
    /// Chinese, Japanese, Korean, Arabic, Hebrew and emoji fall back to
    /// matching Noto fonts automatically.
    #[serde(default)]
    pub font: FontChoice,
    /// Put a table of contents (built from the headings) before the content.
    #[serde(default)]
    pub table_of_contents: bool,
    /// Number the pages at the bottom (default true).
    #[serde(default = "yes")]
    pub page_numbers: bool,
    /// Language of the text as an ISO 639 code ("en" default, "de", "fr",
    /// "ar", "he", "ja", "zh", "ko", ...). Sets hyphenation, quotes and the
    /// writing direction ("ar", "he", "fa" and "ur" run right to left).
    #[serde(default = "english")]
    pub language: String,
}

fn yes() -> bool {
    true
}

fn english() -> String {
    "en".into()
}

/// Paper size.
#[derive(Debug, Default, Clone, Copy, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum Paper {
    #[default]
    A4,
    Letter,
    A5,
    Legal,
}

impl Paper {
    pub(crate) fn typst_name(self) -> &'static str {
        match self {
            Self::A4 => "a4",
            Self::Letter => "us-letter",
            Self::A5 => "a5",
            Self::Legal => "us-legal",
        }
    }
}

/// Page orientation.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum Orientation {
    #[default]
    Portrait,
    Landscape,
}

/// Typeface family.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum FontChoice {
    #[default]
    Sans,
    Serif,
    Mono,
}

pub struct Pdf;

impl Kind for Pdf {
    const NAME: &'static str = "pdf";
    const SUMMARY: &'static str = "A typeset PDF document from blocks (headings, paragraphs with inline Markdown, lists, tables, images, code, page breaks) or whole Markdown; CJK, right-to-left and emoji supported.";
    const EXTENSIONS: &'static [&'static str] = &["pdf"];
    type Spec = Spec;

    fn make(spec: Spec, ctx: &Ctx<'_>) -> Result<Produced> {
        let job = job(spec, ctx)?;
        Ok(Produced::Bytes(typst_world::compile_pdf(job)?))
    }
}

fn job(spec: Spec, ctx: &Ctx<'_>) -> Result<Job> {
    let language = check_language(&spec.language)?;
    let blocks = doc::expand(spec.blocks)?;
    if blocks.is_empty() && spec.title.is_none() {
        return Err(ArtifactError::spec(
            "blocks",
            "the document is empty; add blocks or a title",
        ));
    }
    let mut images = Images::default();
    let mut out = Vec::with_capacity(blocks.len());
    for (index, block) in blocks.iter().enumerate() {
        out.push(block_json(block, index, ctx, &mut images)?);
    }
    let data = json!({
        "title": spec.title.as_deref().map(runs),
        "meta_title": spec.title.as_deref().map(doc::plain),
        "subtitle": spec.subtitle.as_deref().map(runs),
        "author": spec.author,
        "date": spec.date,
        "paper": spec.paper.typst_name(),
        "flipped": spec.orientation == Orientation::Landscape,
        "fonts": font_stack(spec.font, &language),
        "mono_fonts": font_stack(FontChoice::Mono, &language),
        "justify": true,
        "toc": spec.table_of_contents,
        "page_numbers": spec.page_numbers,
        "lang": language,
        "blocks": out,
    });
    Ok(Job {
        template: TEMPLATE,
        data,
        files: images.files,
        today: None,
    })
}

/// Checks an ISO 639 language code and returns it in lower case.
pub(crate) fn check_language(code: &str) -> Result<String> {
    let lower = code.trim().to_ascii_lowercase();
    let valid = (2..=3).contains(&lower.len()) && lower.bytes().all(|b| b.is_ascii_lowercase());
    if valid {
        Ok(lower)
    } else {
        Err(ArtifactError::spec(
            "language",
            "must be a two- or three-letter ISO 639 code such as \"en\", \"ar\" or \"ja\"",
        ))
    }
}

/// The font families for a choice, best first. Typst falls back through the
/// list per character, so CJK, Arabic, Hebrew and emoji find a face.
pub(crate) fn font_stack(choice: FontChoice, language: &str) -> Vec<&'static str> {
    let (cjk_sans, cjk_serif) = match language {
        "ja" => ("Noto Sans CJK JP", "Noto Serif CJK JP"),
        "ko" => ("Noto Sans CJK KR", "Noto Serif CJK KR"),
        _ => ("Noto Sans CJK SC", "Noto Serif CJK SC"),
    };
    let mut stack = match choice {
        FontChoice::Sans => vec!["Noto Sans", "Liberation Sans", "DejaVu Sans", cjk_sans],
        FontChoice::Serif => vec![
            "Noto Serif",
            "Liberation Serif",
            "Libertinus Serif",
            cjk_serif,
            cjk_sans,
        ],
        FontChoice::Mono => vec![
            "DejaVu Sans Mono",
            "Noto Sans Mono",
            "Liberation Mono",
            cjk_sans,
        ],
    };
    stack.extend([
        "Noto Sans Arabic",
        "Noto Naskh Arabic",
        "Noto Sans Hebrew",
        "DejaVu Sans",
        "Droid Sans Fallback",
        "Noto Color Emoji",
        "Libertinus Serif",
    ]);
    stack
}

/// Inline Markdown as the runs the templates render.
pub(crate) fn runs(text: &str) -> Value {
    Value::Array(
        doc::spans(text)
            .into_iter()
            .map(|span| {
                json!({
                    "text": span.text,
                    "bold": span.bold,
                    "italic": span.italic,
                    "strike": span.strike,
                    "code": span.code,
                    "link": span.link,
                })
            })
            .collect(),
    )
}

fn list_json(items: &[ListItem]) -> Value {
    Value::Array(
        items
            .iter()
            .map(|item| json!({ "runs": runs(item.text()), "items": list_json(item.children()) }))
            .collect(),
    )
}

fn block_json(block: &Block, index: usize, ctx: &Ctx<'_>, images: &mut Images) -> Result<Value> {
    Ok(match block {
        Block::Heading { level, text } => {
            json!({ "type": "heading", "level": level, "runs": runs(text) })
        }
        Block::Paragraph { text } => json!({ "type": "paragraph", "runs": runs(text) }),
        Block::List { items, ordered } => {
            json!({ "type": "list", "ordered": ordered, "items": list_json(items) })
        }
        Block::Table {
            header,
            rows,
            caption,
        } => {
            let columns = rows
                .iter()
                .map(Vec::len)
                .chain(std::iter::once(header.len()))
                .max()
                .unwrap_or(0)
                .max(1);
            let pad = |cells: &[String]| -> Value {
                Value::Array(
                    (0..columns)
                        .map(|i| runs(cells.get(i).map(String::as_str).unwrap_or("")))
                        .collect(),
                )
            };
            json!({
                "type": "table",
                "columns": columns,
                "header": if header.is_empty() { json!([]) } else { pad(header) },
                "rows": rows.iter().map(|row| pad(row)).collect::<Vec<_>>(),
                "caption": caption.as_deref().map(runs),
            })
        }
        Block::Image {
            path,
            caption,
            width_percent,
        } => {
            let file = images.add(ctx, path, &format!("blocks[{index}].path"))?;
            json!({
                "type": "image",
                "file": file,
                "caption": caption.as_deref().map(runs),
                "width": f64::from(width_percent.unwrap_or(100)) / 100.0,
            })
        }
        Block::Quote { text } => json!({ "type": "quote", "runs": runs(text) }),
        Block::Code { text, language } => json!({
            "type": "code",
            "text": text,
            "lang": language.as_deref().and_then(code_language),
        }),
        Block::Divider => json!({ "type": "divider" }),
        Block::PageBreak => json!({ "type": "page_break" }),
        // `doc::expand` has already replaced every Markdown block.
        Block::Markdown { text } => json!({ "type": "paragraph", "runs": runs(text) }),
    })
}

/// A code language name, kept only when it is a plain identifier.
fn code_language(name: &str) -> Option<String> {
    let name = name.trim();
    let ok = !name.is_empty()
        && name.len() <= 32
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '_' | '#' | '.'));
    ok.then(|| name.to_ascii_lowercase())
}

/// The images a document embeds, as virtual files for the Typst world.
#[derive(Default)]
pub(crate) struct Images {
    pub(crate) files: Vec<(String, Vec<u8>)>,
    total: u64,
}

impl Images {
    /// Reads an image from the working folder (confined, size-capped,
    /// dimension-checked) and returns the virtual path the template uses.
    pub(crate) fn add(&mut self, ctx: &Ctx<'_>, path: &str, field: &str) -> Result<String> {
        if self.files.len() >= MAX_IMAGES {
            return Err(ArtifactError::limit(format!(
                "more than {MAX_IMAGES} images"
            )));
        }
        let extension = std::path::Path::new(path)
            .extension()
            .and_then(|e| e.to_str())
            .map(str::to_ascii_lowercase)
            .unwrap_or_default();
        let extension = match extension.as_str() {
            "png" | "gif" | "webp" | "svg" => extension,
            "jpg" | "jpeg" => "jpg".to_string(),
            _ => {
                return Err(ArtifactError::spec(
                    field,
                    "the image must be a .png, .jpg, .jpeg, .gif, .webp or .svg file",
                ));
            }
        };
        let real = ctx.root.input(path)?;
        limits::check_size(&real, limits::MAX_INPUT_BYTES, path)?;
        let bytes =
            std::fs::read(&real).map_err(|error| ArtifactError::path(path, error.to_string()))?;
        self.total += bytes.len() as u64;
        if self.total > MAX_TOTAL_IMAGE_BYTES {
            return Err(ArtifactError::limit(format!(
                "the images add up to more than {MAX_TOTAL_IMAGE_BYTES} bytes"
            )));
        }
        if extension != "svg" {
            check_raster(&bytes, path)?;
        }
        let virtual_path = format!("/images/{}.{extension}", self.files.len());
        self.files.push((virtual_path.clone(), bytes));
        Ok(virtual_path)
    }
}

/// Checks a raster image's header and pixel count without decoding it, and
/// returns its width and height in pixels.
pub(crate) fn check_raster(bytes: &[u8], path: &str) -> Result<(u32, u32)> {
    let reader = image::ImageReader::new(std::io::Cursor::new(bytes))
        .with_guessed_format()
        .map_err(|error| ArtifactError::path(path, error.to_string()))?;
    let (width, height) = reader
        .into_dimensions()
        .map_err(|error| ArtifactError::path(path, format!("not a readable image: {error}")))?;
    let pixels = u64::from(width) * u64::from(height);
    if pixels > MAX_IMAGE_PIXELS {
        return Err(ArtifactError::limit(format!(
            "{path} is {width}×{height} pixels; the limit is {MAX_IMAGE_PIXELS} pixels"
        )));
    }
    Ok((width, height))
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::paths::Root;

    /// The text of every page, whitespace removed, and the page count.
    pub(crate) fn read_pdf(bytes: &[u8]) -> (usize, String) {
        let doc = lopdf::Document::load_mem(bytes).expect("valid PDF");
        let pages: Vec<u32> = doc.get_pages().keys().copied().collect();
        let mut text = String::new();
        for page in &pages {
            text.push_str(&doc.extract_text(&[*page]).unwrap_or_default());
            text.push('\u{1}');
        }
        let compact: String = text.chars().filter(|c| !c.is_whitespace()).collect();
        (pages.len(), compact)
    }

    /// The PDF's document-information title, decoded.
    pub(crate) fn pdf_title(bytes: &[u8]) -> Option<String> {
        let doc = lopdf::Document::load_mem(bytes).ok()?;
        let info = doc.trailer.get(b"Info").ok()?;
        let info = doc.get_dictionary(info.as_reference().ok()?).ok()?;
        let raw = info.get(b"Title").ok()?.as_str().ok()?;
        Some(decode_pdf_string(raw))
    }

    pub(crate) fn decode_pdf_string(raw: &[u8]) -> String {
        if let Some(rest) = raw.strip_prefix(&[0xFE, 0xFF]) {
            let units: Vec<u16> = rest
                .as_chunks::<2>()
                .0
                .iter()
                .map(|pair| u16::from_be_bytes(*pair))
                .collect();
            String::from_utf16_lossy(&units)
        } else {
            raw.iter().map(|&b| char::from(b)).collect()
        }
    }

    pub(crate) fn compact(text: &str) -> String {
        text.chars().filter(|c| !c.is_whitespace()).collect()
    }

    fn make(spec: serde_json::Value, dir: &std::path::Path) -> Result<Vec<u8>> {
        let root = Root::new(dir).unwrap();
        let spec: Spec = crate::kind::parse_spec(spec)?;
        let output = root.output("out.pdf", &["pdf"]).unwrap();
        let ctx = Ctx {
            root: &root,
            output: &output,
            extension: "pdf",
        };
        match Pdf::make(spec, &ctx)? {
            Produced::Bytes(bytes) => Ok(bytes),
            Produced::TempFile(_) => panic!("pdf writes bytes"),
        }
    }

    fn write_png(path: &std::path::Path, width: u32, height: u32) {
        let image = image::RgbImage::from_pixel(width, height, image::Rgb([200, 40, 40]));
        image
            .save_with_format(path, image::ImageFormat::Png)
            .unwrap();
    }

    #[test]
    fn document_text_metadata_cjk_and_emoji_read_back() {
        let dir = tempfile::tempdir().unwrap();
        let pdf = make(
            serde_json::json!({
                "title": "Quarterly **report**",
                "author": "Ada Lovelace",
                "date": "18 December 2026",
                "blocks": [
                    { "type": "heading", "level": 1, "text": "Overview" },
                    { "type": "paragraph", "text": "Revenue grew *strongly* this quarter." },
                    { "type": "paragraph", "text": "中文测试 and 日本語テキスト" },
                    { "type": "paragraph", "text": "Launch 🚀 succeeded" },
                    { "type": "list", "items": ["alpha", { "text": "beta", "items": ["gamma"] }] },
                    { "type": "code", "text": "fn main() {}", "language": "rust" },
                ]
            }),
            dir.path(),
        )
        .unwrap();
        let (pages, text) = read_pdf(&pdf);
        assert_eq!(pages, 1);
        for needle in [
            "Quarterlyreport",
            "AdaLovelace",
            "Overview",
            "Revenuegrewstronglythisquarter.",
            "中文测试",
            "日本語テキスト",
            "Launch",
            "succeeded",
            "gamma",
            "fnmain(){}",
        ] {
            assert!(text.contains(needle), "missing {needle} in {text}");
        }
        assert_eq!(pdf_title(&pdf).as_deref(), Some("Quarterly report"));
    }

    #[test]
    fn page_breaks_make_pages_and_tables_and_images_render() {
        let dir = tempfile::tempdir().unwrap();
        write_png(&dir.path().join("chart.png"), 40, 20);
        let pdf = make(
            serde_json::json!({
                "page_numbers": false,
                "blocks": [
                    { "type": "paragraph", "text": "first page" },
                    { "type": "page_break" },
                    { "type": "table", "header": ["Name", "Qty"],
                      "rows": [["Widget", "3"], ["Gadget"]], "caption": "Stock table" },
                    { "type": "image", "path": "chart.png", "caption": "A chart", "width_percent": 50 },
                    { "type": "page_break" },
                    { "type": "markdown", "text": "## From markdown\n\n| a | b |\n|---|---|\n| x1 | y1 |\n" },
                ]
            }),
            dir.path(),
        )
        .unwrap();
        let (pages, text) = read_pdf(&pdf);
        assert_eq!(pages, 3, "{text}");
        for needle in [
            "firstpage",
            "Widget",
            "Gadget",
            "Stocktable",
            "Achart",
            "Frommarkdown",
            "x1",
            "y1",
        ] {
            assert!(text.contains(needle), "missing {needle} in {text}");
        }
        let doc = lopdf::Document::load_mem(&pdf).unwrap();
        let has_image = doc.objects.values().any(|object| {
            object
                .as_stream()
                .ok()
                .and_then(|stream| stream.dict.get(b"Subtype").ok())
                .and_then(|subtype| subtype.as_name().ok())
                == Some(b"Image".as_slice())
        });
        assert!(has_image, "no image XObject in the PDF");
    }

    #[test]
    fn hostile_strings_print_literally() {
        let dir = tempfile::tempdir().unwrap();
        let hostile = [
            "#import \"/etc/passwd\"",
            "#read(\"/etc/passwd\")",
            "]#panic(\"x\")[",
            "$x^2$",
            "@label <ref>",
            "back\\slash \\\\ #set page(paper: \"a6\")",
            "{ } // /* comment */",
        ];
        let blocks: Vec<_> = hostile
            .iter()
            .map(|text| serde_json::json!({ "type": "code", "text": text }))
            .chain(
                hostile
                    .iter()
                    .map(|text| serde_json::json!({ "type": "table", "rows": [[text]] })),
            )
            .collect();
        let pdf = make(
            serde_json::json!({ "title": "#panic(\"title\")", "author": "]#x[", "blocks": blocks }),
            dir.path(),
        )
        .unwrap();
        let (_, text) = read_pdf(&pdf);
        for needle in hostile.iter().chain(["#panic(\"title\")"].iter()) {
            assert!(
                text.contains(&compact(needle)),
                "missing {needle} in {text}"
            );
        }
        assert_eq!(pdf_title(&pdf).as_deref(), Some("#panic(\"title\")"));
    }

    #[test]
    fn paragraph_markup_from_the_spec_is_inline_markdown_only() {
        let dir = tempfile::tempdir().unwrap();
        let pdf = make(
            serde_json::json!({ "blocks": [
                { "type": "paragraph", "text": "cost $5 and #hash and @user and <tag>" },
            ]}),
            dir.path(),
        )
        .unwrap();
        let (_, text) = read_pdf(&pdf);
        assert!(text.contains("cost$5and#hashand@userand<tag>"), "{text}");
    }

    #[test]
    fn right_to_left_toc_and_page_options_compile() {
        let dir = tempfile::tempdir().unwrap();
        let pdf = make(
            serde_json::json!({
                "title": "שלום",
                "language": "he",
                "font": "serif",
                "paper": "letter",
                "orientation": "landscape",
                "table_of_contents": true,
                "blocks": [
                    { "type": "heading", "level": 1, "text": "פרק ראשון" },
                    { "type": "paragraph", "text": "שלום עולם" },
                    { "type": "heading", "level": 1, "text": "مرحبا" },
                    { "type": "paragraph", "text": "مرحبا بالعالم" },
                ]
            }),
            dir.path(),
        )
        .unwrap();
        let doc = lopdf::Document::load_mem(&pdf).unwrap();
        // The table of contents takes a page of its own.
        assert_eq!(doc.get_pages().len(), 2);
        let first = doc.get_pages().values().next().copied().unwrap();
        let media = doc
            .get_dictionary(first)
            .unwrap()
            .get(b"MediaBox")
            .unwrap()
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_float().unwrap_or_else(|_| v.as_i64().unwrap() as f32))
            .collect::<Vec<_>>();
        // US Letter landscape: 792 × 612 points.
        assert!(
            (media[2] - 792.0).abs() < 1.0 && (media[3] - 612.0).abs() < 1.0,
            "{media:?}"
        );
        let (_, text) = read_pdf(&pdf);
        // Hebrew letters come back (extraction order may follow the visual line).
        assert!(
            text.contains('ש') && text.contains('ל') && text.contains('ם'),
            "{text}"
        );
    }

    #[test]
    fn bad_specs_are_refused_with_their_field() {
        let dir = tempfile::tempdir().unwrap();
        let cases = [
            (serde_json::json!({ "blocks": [] }), "blocks"),
            (
                serde_json::json!({ "blocks": [{ "type": "paragraph", "text": "x" }], "language": "english" }),
                "language",
            ),
            (serde_json::json!({ "blocks": [], "paper": "a3" }), "paper"),
            (
                serde_json::json!({ "blocks": [], "colour": "red" }),
                "colour",
            ),
            (
                serde_json::json!({ "blocks": [{ "type": "image", "path": "missing.png" }] }),
                "missing.png",
            ),
            (
                serde_json::json!({ "blocks": [{ "type": "image", "path": "../x.png" }] }),
                "../x.png",
            ),
            (
                serde_json::json!({ "blocks": [{ "type": "image", "path": "notes.txt" }] }),
                "blocks[0].path",
            ),
        ];
        for (spec, field) in cases {
            let error = make(spec.clone(), dir.path()).unwrap_err();
            assert!(error.to_string().contains(field), "{spec}: {error}");
        }
    }

    #[test]
    fn broken_and_oversized_images_fail_cleanly() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("broken.png"), b"not a png at all").unwrap();
        let error = make(
            serde_json::json!({ "blocks": [{ "type": "image", "path": "broken.png" }] }),
            dir.path(),
        )
        .unwrap_err();
        assert!(error.to_string().contains("broken.png"), "{error}");
        // A PNG header declaring 20000 × 20000 pixels is refused before decoding.
        let mut chunk = b"IHDR".to_vec();
        chunk.extend_from_slice(&20_000u32.to_be_bytes());
        chunk.extend_from_slice(&20_000u32.to_be_bytes());
        chunk.extend_from_slice(&[8, 2, 0, 0, 0]);
        let mut crc = flate2::Crc::new();
        crc.update(&chunk);
        let mut huge = b"\x89PNG\r\n\x1a\n\0\0\0\x0d".to_vec();
        huge.extend_from_slice(&chunk);
        huge.extend_from_slice(&crc.sum().to_be_bytes());
        let mut crc = flate2::Crc::new();
        crc.update(b"IDAT");
        huge.extend_from_slice(b"\0\0\0\0IDAT");
        huge.extend_from_slice(&crc.sum().to_be_bytes());
        std::fs::write(dir.path().join("huge.png"), huge).unwrap();
        let error = make(
            serde_json::json!({ "blocks": [{ "type": "image", "path": "huge.png" }] }),
            dir.path(),
        )
        .unwrap_err();
        assert!(matches!(error, ArtifactError::Limit { .. }), "{error}");
    }

    #[test]
    fn output_is_deterministic() {
        let dir = tempfile::tempdir().unwrap();
        let spec = serde_json::json!({ "title": "Same", "blocks": [{ "type": "paragraph", "text": "twice" }] });
        assert_eq!(
            make(spec.clone(), dir.path()).unwrap(),
            make(spec, dir.path()).unwrap()
        );
    }
}
