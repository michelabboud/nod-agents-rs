//! `epub`: an EPUB 3 e-book from the shared document model, written here on
//! top of the `zip` crate. `epub-builder` was dropped on purpose: it pins a
//! `zip` with open advisories (dependency-pins report).
//!
//! Layout: `mimetype` first and stored, `META-INF/container.xml`, then under
//! `OEBPS/` the package document, an EPUB 3 navigation document, an EPUB 2
//! `toc.ncx` for older readers, a style sheet, an optional cover and title
//! page, one XHTML file per chapter and the embedded images. Every spec
//! string goes through the escaping XML writer; links keep only http(s) and
//! mailto targets (`doc::safe_link`).

use std::collections::HashMap;
use std::io::{Cursor, Write};

use schemars::JsonSchema;
use serde::Deserialize;
use zip::write::SimpleFileOptions;
use zip::{CompressionMethod, ZipWriter};

use super::rfc3339::Timestamp;
use super::xml_util::XmlWriter;
use crate::doc::{self, Block, ListItem};
use crate::error::{ArtifactError, Result};
use crate::kind::{Ctx, Kind, Produced};
use crate::limits;

/// Most chapters in one book.
pub const MAX_CHAPTERS: usize = 2_000;
/// Largest single image embedded in the book.
pub const MAX_IMAGE_BYTES: u64 = 50 * 1024 * 1024;
/// Largest total of all embedded images.
pub const MAX_TOTAL_IMAGE_BYTES: u64 = 200 * 1024 * 1024;
/// Longest language tag (BCP 47 tags are short; 35 covers real ones).
pub const MAX_LANGUAGE_LEN: usize = 35;
/// `dcterms:modified` when the spec gives no parseable date, so the same spec
/// always makes the same file.
pub const FIXED_MODIFIED: &str = "2000-01-01T00:00:00Z";

const MIMETYPE: &str = "application/epub+zip";
const XHTML_TYPE: &str = "application/xhtml+xml";
const XHTML_NS: &str = "http://www.w3.org/1999/xhtml";
const OPS_NS: &str = "http://www.idpf.org/2007/ops";

const STYLE: &str = "body { font-family: serif; line-height: 1.5; margin: 0 5%; }
h1, h2, h3, h4, h5, h6 { font-family: sans-serif; line-height: 1.2; }
pre { white-space: pre-wrap; font-family: monospace; font-size: 0.9em; background: #f4f4f4; padding: 0.5em; }
code { font-family: monospace; }
blockquote { margin: 1em 2em; font-style: italic; }
table { border-collapse: collapse; margin: 1em 0; }
th, td { border: 1px solid #999; padding: 0.25em 0.5em; vertical-align: top; }
figure { margin: 1em 0; text-align: center; }
figure img { max-width: 100%; }
figcaption { font-size: 0.9em; font-style: italic; }
.title-page { text-align: center; margin-top: 20%; }
.subtitle { font-size: 1.2em; }
.cover { text-align: center; }
.cover img { max-width: 100%; max-height: 100%; }
.page-break { page-break-after: always; break-after: page; }
";

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Spec {
    /// Book title (dc:title); shown on a title page. Default "Untitled".
    #[serde(default)]
    pub title: Option<String>,
    /// Line under the title on the title page.
    #[serde(default)]
    pub subtitle: Option<String>,
    /// Author (dc:creator), shown on the title page.
    #[serde(default)]
    pub author: Option<String>,
    /// Date shown on the title page, as written. When it is an RFC 3339 date
    /// or time ("2026-12-18" or "2026-12-18T09:30:00Z") it is also stored as
    /// the book's publication and modification date.
    #[serde(default)]
    pub date: Option<String>,
    /// The content, top to bottom: the same blocks as the `pdf` and `docx`
    /// kinds. Chapters start at headings (see `chapter_level`).
    pub blocks: Vec<Block>,
    /// Language of the book as a BCP 47 tag, for example "en", "fr",
    /// "pt-BR". Default "en".
    #[serde(default)]
    pub language: Option<String>,
    /// Cover image file in the working folder (PNG, JPEG, GIF, WebP or SVG).
    #[serde(default)]
    pub cover: Option<String>,
    /// A heading of this level or higher (1 to 6) starts a new chapter.
    /// Default 1: every level-1 heading starts a chapter.
    #[serde(default)]
    pub chapter_level: Option<u8>,
}

pub struct Epub;

impl Kind for Epub {
    const NAME: &'static str = "epub";
    const SUMMARY: &'static str = "An EPUB 3 e-book from document blocks (headings, paragraphs, lists, tables, images), split into chapters at headings, with optional cover.";
    const EXTENSIONS: &'static [&'static str] = &["epub"];
    type Spec = Spec;

    fn make(spec: Spec, ctx: &Ctx<'_>) -> Result<Produced> {
        Ok(Produced::Bytes(build(spec, ctx)?))
    }
}

/// An image to embed, stored once however often it is used.
struct Image {
    id: String,
    href: String,
    media_type: &'static str,
    bytes: Vec<u8>,
}

/// Reads and checks every image the book uses.
struct Images<'a> {
    ctx: &'a Ctx<'a>,
    by_path: HashMap<String, usize>,
    list: Vec<Image>,
    total: u64,
}

impl<'a> Images<'a> {
    fn new(ctx: &'a Ctx<'a>) -> Self {
        Self {
            ctx,
            by_path: HashMap::new(),
            list: Vec::new(),
            total: 0,
        }
    }

    /// Returns the image's href (relative to `OEBPS/`), reading it on first use.
    fn add(&mut self, path: &str, field: &str, id: Option<&str>) -> Result<String> {
        if let Some(index) = self.by_path.get(path)
            && let Some(image) = self.list.get(*index)
        {
            return Ok(image.href.clone());
        }
        let real = self.ctx.root.input(path)?;
        limits::check_size(&real, MAX_IMAGE_BYTES, path)?;
        let bytes =
            std::fs::read(&real).map_err(|error| ArtifactError::path(path, error.to_string()))?;
        self.total = self.total.saturating_add(bytes.len() as u64);
        if self.total > MAX_TOTAL_IMAGE_BYTES {
            return Err(ArtifactError::limit(format!(
                "the images add up to more than {MAX_TOTAL_IMAGE_BYTES} bytes"
            )));
        }
        let (media_type, extension) = sniff(&bytes, field)?;
        let number = self.list.len() + 1;
        let id = id.map_or_else(|| format!("image-{number:03}"), str::to_string);
        let href = format!("images/{id}.{extension}");
        self.by_path.insert(path.to_string(), self.list.len());
        self.list.push(Image {
            id,
            href: href.clone(),
            media_type,
            bytes,
        });
        Ok(href)
    }
}

/// The media type and file extension of an image, from its content. SVG is
/// accepted only when it parses as XML and holds no script, event handler,
/// `foreignObject` or `javascript:` link.
fn sniff(bytes: &[u8], field: &str) -> Result<(&'static str, &'static str)> {
    if bytes.starts_with(b"\x89PNG\r\n\x1a\n") {
        return Ok(("image/png", "png"));
    }
    if bytes.starts_with(&[0xFF, 0xD8, 0xFF]) {
        return Ok(("image/jpeg", "jpg"));
    }
    if bytes.starts_with(b"GIF87a") || bytes.starts_with(b"GIF89a") {
        return Ok(("image/gif", "gif"));
    }
    if bytes.len() >= 12 && bytes.starts_with(b"RIFF") && bytes.get(8..12) == Some(b"WEBP") {
        return Ok(("image/webp", "webp"));
    }
    if let Ok(text) = std::str::from_utf8(bytes) {
        let options = resvg::usvg::roxmltree::ParsingOptions {
            allow_dtd: false,
            ..Default::default()
        };
        if let Ok(svg) = resvg::usvg::roxmltree::Document::parse_with_options(text, options)
            && svg.root_element().tag_name().name() == "svg"
        {
            let unsafe_svg = svg.descendants().any(|node| {
                let name = node.tag_name().name().to_ascii_lowercase();
                name == "script"
                    || name == "foreignobject"
                    || node.attributes().any(|a| {
                        a.name().to_ascii_lowercase().starts_with("on")
                            || a.value()
                                .trim()
                                .to_ascii_lowercase()
                                .starts_with("javascript:")
                    })
            });
            if unsafe_svg {
                return Err(ArtifactError::spec(
                    field,
                    "the SVG holds a script, an event handler, foreignObject or a javascript: link; remove them",
                ));
            }
            return Ok(("image/svg+xml", "svg"));
        }
    }
    Err(ArtifactError::spec(
        field,
        "the image is not PNG, JPEG, GIF, WebP or SVG",
    ))
}

/// One XHTML chapter.
struct Chapter {
    id: String,
    href: String,
    title: String,
    xhtml: String,
}

/// Whether `tag` has the shape of a BCP 47 language tag: a 2 to 8 letter
/// primary subtag, then `-`-separated subtags of 1 to 8 letters or digits.
pub(super) fn is_language_tag(tag: &str) -> bool {
    tag.len() <= MAX_LANGUAGE_LEN
        && tag.split('-').enumerate().all(|(i, part)| {
            (1..=8).contains(&part.len())
                && part.bytes().all(|b| b.is_ascii_alphanumeric())
                && (i > 0 || (part.len() >= 2 && part.bytes().all(|b| b.is_ascii_alphabetic())))
        })
}

fn check(spec: &Spec) -> Result<(String, u8)> {
    let language = spec.language.clone().unwrap_or_else(|| "en".to_string());
    if !is_language_tag(&language) {
        return Err(ArtifactError::spec(
            "language",
            format!("`{language}` is not a BCP 47 language tag such as \"en\" or \"pt-BR\""),
        ));
    }
    let level = spec.chapter_level.unwrap_or(1);
    if !(1..=6).contains(&level) {
        return Err(ArtifactError::spec("chapter_level", "must be 1 to 6"));
    }
    if spec.blocks.is_empty() {
        return Err(ArtifactError::spec("blocks", "needs at least one block"));
    }
    Ok((language, level))
}

fn build(spec: Spec, ctx: &Ctx<'_>) -> Result<Vec<u8>> {
    let (language, chapter_level) = check(&spec)?;
    let title = spec
        .title
        .clone()
        .filter(|t| !t.trim().is_empty())
        .unwrap_or_else(|| "Untitled".to_string());
    let blocks = doc::expand(spec.blocks.clone())?;
    let mut images = Images::new(ctx);

    let cover_href = match &spec.cover {
        Some(path) => Some(images.add(path, "cover", Some("cover-image"))?),
        None => None,
    };

    // Split the blocks into chapters at headings of `chapter_level` or above.
    let mut groups: Vec<Vec<Block>> = Vec::new();
    for block in blocks {
        let starts = matches!(&block, Block::Heading { level, .. } if *level <= chapter_level);
        match groups.last_mut() {
            Some(group) if !starts || group.is_empty() => group.push(block),
            _ => groups.push(vec![block]),
        }
    }
    if groups.len() > MAX_CHAPTERS {
        return Err(ArtifactError::limit(format!(
            "more than {MAX_CHAPTERS} chapters; use a smaller chapter_level so fewer headings start one"
        )));
    }

    let mut chapters = Vec::with_capacity(groups.len());
    for (index, group) in groups.iter().enumerate() {
        let number = index + 1;
        let chapter_title = match group.first() {
            Some(Block::Heading { text, .. }) => doc::plain(text),
            _ => title.clone(),
        };
        let xhtml = page(&chapter_title, &language, |xml| {
            for block in group {
                block_xhtml(xml, block, &mut images)?;
            }
            Ok(())
        })?;
        chapters.push(Chapter {
            id: format!("chapter-{number:03}"),
            href: format!("chapter-{number:03}.xhtml"),
            title: chapter_title,
            xhtml,
        });
    }

    let has_title_page = spec.title.is_some()
        || spec.subtitle.is_some()
        || spec.author.is_some()
        || spec.date.is_some();
    let title_page = if has_title_page {
        Some(page(&title, &language, |xml| {
            xml.open(
                "section",
                &[("class", "title-page"), ("epub:type", "titlepage")],
            );
            xml.element("h1", &[], &title);
            if let Some(subtitle) = &spec.subtitle {
                xml.element("p", &[("class", "subtitle")], subtitle);
            }
            if let Some(author) = &spec.author {
                xml.element("p", &[("class", "author")], author);
            }
            if let Some(date) = &spec.date {
                xml.element("p", &[("class", "date")], date);
            }
            xml.close();
            Ok(())
        })?)
    } else {
        None
    };
    let cover_page = match &cover_href {
        Some(href) => Some(page(&title, &language, |xml| {
            xml.open("section", &[("class", "cover"), ("epub:type", "cover")]);
            xml.empty("img", &[("src", href), ("alt", &title)]);
            xml.close();
            Ok(())
        })?),
        None => None,
    };

    let date = spec.date.as_deref().and_then(Timestamp::parse);
    let modified = date
        .as_ref()
        .map_or_else(|| FIXED_MODIFIED.to_string(), Timestamp::rfc3339_seconds);

    // A deterministic identifier: the same content gives the same id.
    let mut hash = Fnv128::new();
    for part in [
        title.as_str(),
        spec.author.as_deref().unwrap_or(""),
        language.as_str(),
        modified.as_str(),
    ] {
        hash.write(part.as_bytes());
        hash.write(&[0]);
    }
    for chapter in &chapters {
        hash.write(chapter.xhtml.as_bytes());
    }
    for image in &images.list {
        hash.write(&image.bytes);
    }
    let identifier = format!("urn:uuid:{}", hash.uuid());

    let nav = nav_xhtml(&title, &language, &chapters)?;
    let ncx = toc_ncx(&title, &identifier, &chapters);
    let opf = package(&PackageInfo {
        title: &title,
        author: spec.author.as_deref(),
        language: &language,
        identifier: &identifier,
        date: date.as_ref(),
        modified: &modified,
        chapters: &chapters,
        images: &images.list,
        has_cover_page: cover_page.is_some(),
        has_title_page: title_page.is_some(),
    });

    let mut zip = Zip::new();
    zip.stored("mimetype", MIMETYPE.as_bytes())?;
    zip.deflated("META-INF/container.xml", container().as_bytes())?;
    zip.deflated("OEBPS/content.opf", opf.as_bytes())?;
    zip.deflated("OEBPS/nav.xhtml", nav.as_bytes())?;
    zip.deflated("OEBPS/toc.ncx", ncx.as_bytes())?;
    zip.deflated("OEBPS/style.css", STYLE.as_bytes())?;
    if let Some(cover) = &cover_page {
        zip.deflated("OEBPS/cover.xhtml", cover.as_bytes())?;
    }
    if let Some(title_page) = &title_page {
        zip.deflated("OEBPS/title.xhtml", title_page.as_bytes())?;
    }
    for chapter in &chapters {
        zip.deflated(&format!("OEBPS/{}", chapter.href), chapter.xhtml.as_bytes())?;
    }
    for image in &images.list {
        // Compressed images gain nothing from deflate.
        if image.media_type == "image/svg+xml" {
            zip.deflated(&format!("OEBPS/{}", image.href), &image.bytes)?;
        } else {
            zip.stored(&format!("OEBPS/{}", image.href), &image.bytes)?;
        }
    }
    zip.finish()
}

/// A minimal zip writer with fixed timestamps (1980-01-01), so the same spec
/// makes byte-identical files.
struct Zip(ZipWriter<Cursor<Vec<u8>>>);

fn zip_error(error: impl std::fmt::Display) -> ArtifactError {
    ArtifactError::failed(format!("writing the EPUB archive failed: {error}"))
}

impl Zip {
    fn new() -> Self {
        Self(ZipWriter::new(Cursor::new(Vec::new())))
    }

    fn entry(&mut self, name: &str, bytes: &[u8], method: CompressionMethod) -> Result<()> {
        let options = SimpleFileOptions::DEFAULT.compression_method(method);
        self.0.start_file(name, options).map_err(zip_error)?;
        self.0.write_all(bytes).map_err(zip_error)
    }

    fn stored(&mut self, name: &str, bytes: &[u8]) -> Result<()> {
        self.entry(name, bytes, CompressionMethod::Stored)
    }

    fn deflated(&mut self, name: &str, bytes: &[u8]) -> Result<()> {
        self.entry(name, bytes, CompressionMethod::Deflated)
    }

    fn finish(self) -> Result<Vec<u8>> {
        Ok(self.0.finish().map_err(zip_error)?.into_inner())
    }
}

/// FNV-1a with 128-bit state: a stable, dependency-free content hash for the
/// book identifier (not a security boundary).
struct Fnv128(u128);

impl Fnv128 {
    const OFFSET: u128 = 0x6c62_272e_07bb_0142_62b8_2175_6295_c58d;
    const PRIME: u128 = 0x0000_0000_0100_0000_0000_0000_0000_013b;

    fn new() -> Self {
        Self(Self::OFFSET)
    }

    fn write(&mut self, bytes: &[u8]) {
        for byte in bytes {
            self.0 ^= u128::from(*byte);
            self.0 = self.0.wrapping_mul(Self::PRIME);
        }
    }

    /// The hash as an RFC 9562 version-8 (custom) UUID.
    fn uuid(&self) -> String {
        let mut value = self.0;
        value = (value & !(0xF << 76)) | (0x8 << 76);
        value = (value & !(0x3 << 62)) | (0x2 << 62);
        let hex = format!("{value:032x}");
        format!(
            "{}-{}-{}-{}-{}",
            hex.get(0..8).unwrap_or_default(),
            hex.get(8..12).unwrap_or_default(),
            hex.get(12..16).unwrap_or_default(),
            hex.get(16..20).unwrap_or_default(),
            hex.get(20..32).unwrap_or_default()
        )
    }
}

fn container() -> String {
    let mut xml = XmlWriter::new(true);
    xml.open(
        "container",
        &[
            ("version", "1.0"),
            ("xmlns", "urn:oasis:names:tc:opendocument:xmlns:container"),
        ],
    );
    xml.open("rootfiles", &[]);
    xml.empty(
        "rootfile",
        &[
            ("full-path", "OEBPS/content.opf"),
            ("media-type", "application/oebps-package+xml"),
        ],
    );
    xml.finish()
}

/// An XHTML page around `body`.
fn page(
    title: &str,
    language: &str,
    body: impl FnOnce(&mut XmlWriter) -> Result<()>,
) -> Result<String> {
    let mut xml = XmlWriter::new(false);
    xml.raw_static("<!DOCTYPE html>\n");
    xml.open(
        "html",
        &[
            ("xmlns", XHTML_NS),
            ("xmlns:epub", OPS_NS),
            ("xml:lang", language),
            ("lang", language),
        ],
    );
    xml.line_break();
    xml.open("head", &[]);
    xml.empty("meta", &[("charset", "UTF-8")]);
    xml.element("title", &[], title);
    xml.empty(
        "link",
        &[
            ("rel", "stylesheet"),
            ("type", "text/css"),
            ("href", "style.css"),
        ],
    );
    xml.close();
    xml.line_break();
    xml.open("body", &[]);
    xml.line_break();
    body(&mut xml)?;
    Ok(xml.finish())
}

/// Inline Markdown as XHTML: strong, em, del, code and safe links.
fn inline(xml: &mut XmlWriter, text: &str) {
    let spans = doc::spans(text);
    // `doc::spans` drops text that Markdown reads as an HTML block (a cell
    // or paragraph that starts with `<script>` or `<div>`); show such text
    // literally rather than lose it.
    if spans.iter().all(|span| span.text.trim().is_empty()) && !text.trim().is_empty() {
        xml.text(text);
        return;
    }
    for span in spans {
        let mut opened = 0;
        if let Some(link) = &span.link {
            xml.open("a", &[("href", link)]);
            opened += 1;
        }
        for (on, tag) in [
            (span.bold, "strong"),
            (span.italic, "em"),
            (span.strike, "del"),
            (span.code, "code"),
        ] {
            if on {
                xml.open(tag, &[]);
                opened += 1;
            }
        }
        for (i, part) in span.text.split('\n').enumerate() {
            if i > 0 {
                xml.empty("br", &[]);
            }
            xml.text(part);
        }
        for _ in 0..opened {
            xml.close();
        }
    }
}

fn inline_element(xml: &mut XmlWriter, tag: &'static str, text: &str) {
    xml.open(tag, &[]);
    inline(xml, text);
    xml.close();
}

fn list_xhtml(xml: &mut XmlWriter, items: &[ListItem], ordered: bool) {
    xml.open(if ordered { "ol" } else { "ul" }, &[]);
    for item in items {
        xml.open("li", &[]);
        inline(xml, item.text());
        if !item.children().is_empty() {
            list_xhtml(xml, item.children(), ordered);
        }
        xml.close();
    }
    xml.close();
}

fn block_xhtml(xml: &mut XmlWriter, block: &Block, images: &mut Images<'_>) -> Result<()> {
    match block {
        Block::Heading { level, text } => {
            let tag = match level {
                1 => "h1",
                2 => "h2",
                3 => "h3",
                4 => "h4",
                5 => "h5",
                _ => "h6",
            };
            inline_element(xml, tag, text);
        }
        Block::Paragraph { text } => inline_element(xml, "p", text),
        Block::List { items, ordered } => list_xhtml(xml, items, *ordered),
        Block::Table {
            header,
            rows,
            caption,
        } => {
            xml.open("table", &[]);
            if let Some(caption) = caption {
                inline_element(xml, "caption", caption);
            }
            if !header.is_empty() {
                xml.open("thead", &[]);
                xml.open("tr", &[]);
                for cell in header {
                    inline_element(xml, "th", cell);
                }
                xml.close();
                xml.close();
            }
            if !rows.is_empty() {
                xml.open("tbody", &[]);
                for row in rows {
                    xml.open("tr", &[]);
                    for cell in row {
                        inline_element(xml, "td", cell);
                    }
                    xml.close();
                }
                xml.close();
            }
            xml.close();
        }
        Block::Image {
            path,
            caption,
            width_percent,
        } => {
            let href = images.add(path, &format!("image `{path}`"), None)?;
            let alt = caption.as_deref().map(doc::plain).unwrap_or_default();
            let style = width_percent.map(|w| format!("width: {w}%"));
            xml.open("figure", &[]);
            match &style {
                Some(style) => xml.empty("img", &[("src", &href), ("alt", &alt), ("style", style)]),
                None => xml.empty("img", &[("src", &href), ("alt", &alt)]),
            }
            if let Some(caption) = caption {
                inline_element(xml, "figcaption", caption);
            }
            xml.close();
        }
        Block::Quote { text } => {
            xml.open("blockquote", &[]);
            for paragraph in text.split("\n\n").filter(|p| !p.trim().is_empty()) {
                inline_element(xml, "p", paragraph);
            }
            xml.close();
        }
        Block::Code { text, .. } => {
            xml.open("pre", &[]);
            xml.open("code", &[]);
            xml.text(text);
            xml.close();
            xml.close();
        }
        Block::Divider => xml.empty("hr", &[]),
        Block::PageBreak => xml.empty("div", &[("class", "page-break")]),
        // `doc::expand` replaces Markdown blocks before this runs; kept for
        // completeness so no block is ever silently dropped.
        Block::Markdown { text } => {
            for inner in doc::markdown_blocks(text) {
                block_xhtml(xml, &inner, images)?;
            }
        }
    }
    xml.line_break();
    Ok(())
}

fn nav_xhtml(title: &str, language: &str, chapters: &[Chapter]) -> Result<String> {
    page(title, language, |xml| {
        xml.open("nav", &[("epub:type", "toc"), ("id", "toc")]);
        xml.element("h1", &[], "Contents");
        xml.open("ol", &[]);
        for chapter in chapters {
            xml.open("li", &[]);
            xml.element("a", &[("href", &chapter.href)], &chapter.title);
            xml.close();
        }
        xml.close();
        xml.close();
        Ok(())
    })
}

fn toc_ncx(title: &str, identifier: &str, chapters: &[Chapter]) -> String {
    let mut xml = XmlWriter::new(true);
    xml.open(
        "ncx",
        &[
            ("xmlns", "http://www.daisy.org/z3986/2005/ncx/"),
            ("version", "2005-1"),
        ],
    );
    xml.open("head", &[]);
    xml.empty("meta", &[("name", "dtb:uid"), ("content", identifier)]);
    xml.empty("meta", &[("name", "dtb:depth"), ("content", "1")]);
    xml.empty("meta", &[("name", "dtb:totalPageCount"), ("content", "0")]);
    xml.empty("meta", &[("name", "dtb:maxPageNumber"), ("content", "0")]);
    xml.close();
    xml.open("docTitle", &[]);
    xml.element("text", &[], title);
    xml.close();
    xml.open("navMap", &[]);
    for (index, chapter) in chapters.iter().enumerate() {
        let order = (index + 1).to_string();
        let id = format!("nav-{order}");
        xml.open("navPoint", &[("id", &id), ("playOrder", &order)]);
        xml.open("navLabel", &[]);
        xml.element("text", &[], &chapter.title);
        xml.close();
        xml.empty("content", &[("src", &chapter.href)]);
        xml.close();
    }
    xml.finish()
}

struct PackageInfo<'a> {
    title: &'a str,
    author: Option<&'a str>,
    language: &'a str,
    identifier: &'a str,
    date: Option<&'a Timestamp>,
    modified: &'a str,
    chapters: &'a [Chapter],
    images: &'a [Image],
    has_cover_page: bool,
    has_title_page: bool,
}

fn package(info: &PackageInfo<'_>) -> String {
    let mut xml = XmlWriter::new(true);
    xml.open(
        "package",
        &[
            ("xmlns", "http://www.idpf.org/2007/opf"),
            ("version", "3.0"),
            ("unique-identifier", "book-id"),
            ("xml:lang", info.language),
        ],
    );
    xml.open(
        "metadata",
        &[("xmlns:dc", "http://purl.org/dc/elements/1.1/")],
    );
    xml.element("dc:identifier", &[("id", "book-id")], info.identifier);
    xml.element("dc:title", &[], info.title);
    xml.element("dc:language", &[], info.language);
    if let Some(author) = info.author {
        xml.element("dc:creator", &[], author);
    }
    if let Some(date) = info.date {
        xml.element("dc:date", &[], &date.rfc3339_seconds());
    }
    xml.element("meta", &[("property", "dcterms:modified")], info.modified);
    let has_cover_image = info.images.iter().any(|i| i.id == "cover-image");
    if has_cover_image {
        xml.empty("meta", &[("name", "cover"), ("content", "cover-image")]);
    }
    xml.close();

    xml.open("manifest", &[]);
    xml.empty(
        "item",
        &[
            ("id", "nav"),
            ("href", "nav.xhtml"),
            ("media-type", XHTML_TYPE),
            ("properties", "nav"),
        ],
    );
    xml.empty(
        "item",
        &[
            ("id", "ncx"),
            ("href", "toc.ncx"),
            ("media-type", "application/x-dtbncx+xml"),
        ],
    );
    xml.empty(
        "item",
        &[
            ("id", "css"),
            ("href", "style.css"),
            ("media-type", "text/css"),
        ],
    );
    if info.has_cover_page {
        xml.empty(
            "item",
            &[
                ("id", "cover"),
                ("href", "cover.xhtml"),
                ("media-type", XHTML_TYPE),
            ],
        );
    }
    if info.has_title_page {
        xml.empty(
            "item",
            &[
                ("id", "title-page"),
                ("href", "title.xhtml"),
                ("media-type", XHTML_TYPE),
            ],
        );
    }
    for chapter in info.chapters {
        xml.empty(
            "item",
            &[
                ("id", &chapter.id),
                ("href", &chapter.href),
                ("media-type", XHTML_TYPE),
            ],
        );
    }
    for image in info.images {
        if image.id == "cover-image" {
            xml.empty(
                "item",
                &[
                    ("id", &image.id),
                    ("href", &image.href),
                    ("media-type", image.media_type),
                    ("properties", "cover-image"),
                ],
            );
        } else {
            xml.empty(
                "item",
                &[
                    ("id", &image.id),
                    ("href", &image.href),
                    ("media-type", image.media_type),
                ],
            );
        }
    }
    xml.close();

    xml.open("spine", &[("toc", "ncx")]);
    if info.has_cover_page {
        xml.empty("itemref", &[("idref", "cover")]);
    }
    if info.has_title_page {
        xml.empty("itemref", &[("idref", "title-page")]);
    }
    for chapter in info.chapters {
        xml.empty("itemref", &[("idref", &chapter.id)]);
    }
    xml.finish()
}

#[cfg(test)]
mod tests {
    use super::super::xml_util::parse;
    use super::*;
    use crate::paths::Root;
    use std::io::Read;

    const HOSTILE: &str = "Say <script>alert('x')</script> & </p> ]]>";

    fn png() -> Vec<u8> {
        let mut out = Cursor::new(Vec::new());
        image::DynamicImage::ImageRgb8(image::RgbImage::new(2, 2))
            .write_to(&mut out, image::ImageFormat::Png)
            .unwrap();
        out.into_inner()
    }

    fn make(value: serde_json::Value, setup: impl FnOnce(&std::path::Path)) -> Result<Vec<u8>> {
        let dir = tempfile::tempdir().unwrap();
        setup(dir.path());
        let root = Root::new(dir.path()).unwrap();
        let output = root.output("book.epub", &["epub"]).unwrap();
        let ctx = Ctx {
            root: &root,
            output: &output,
            extension: "epub",
        };
        let spec: Spec = crate::kind::parse_spec(value)?;
        build(spec, &ctx)
    }

    fn read(bytes: &[u8]) -> zip::ZipArchive<Cursor<Vec<u8>>> {
        zip::ZipArchive::new(Cursor::new(bytes.to_vec())).unwrap()
    }

    fn entry(archive: &mut zip::ZipArchive<Cursor<Vec<u8>>>, name: &str) -> String {
        let mut text = String::new();
        archive
            .by_name(name)
            .unwrap_or_else(|_| panic!("missing {name}"))
            .read_to_string(&mut text)
            .unwrap();
        text
    }

    fn sample() -> serde_json::Value {
        serde_json::json!({
            "title": "A <Book>",
            "author": "Ann & Bob",
            "date": "2026-12-18",
            "language": "fr",
            "cover": "cover.png",
            "blocks": [
                { "type": "paragraph", "text": "Before the first chapter." },
                { "type": "heading", "level": 1, "text": "One" },
                { "type": "paragraph", "text": HOSTILE },
                { "type": "paragraph", "text": "**bold** [ok](https://example.org) [bad](javascript:alert(1))" },
                { "type": "image", "path": "pic.png", "caption": "A picture", "width_percent": 50 },
                { "type": "heading", "level": 2, "text": "One point one" },
                { "type": "table", "header": ["a"], "rows": [["1"]] },
                { "type": "markdown", "text": "# Two\n\n- x\n- y\n\n```\ncode <here>\n```" }
            ]
        })
    }

    fn sample_files(dir: &std::path::Path) {
        std::fs::write(dir.join("cover.png"), png()).unwrap();
        std::fs::write(dir.join("pic.png"), png()).unwrap();
    }

    #[test]
    fn mimetype_is_first_stored_and_exact() {
        let bytes = make(sample(), sample_files).unwrap();
        // The OCF rule readers check byte-wise: local header, name, content.
        assert_eq!(&bytes[0..4], b"PK\x03\x04");
        assert_eq!(&bytes[30..38], b"mimetype");
        assert_eq!(&bytes[38..58], MIMETYPE.as_bytes());
        let mut archive = read(&bytes);
        let first = archive.by_index(0).unwrap();
        assert_eq!(first.name().unwrap(), "mimetype");
        assert_eq!(first.compression(), CompressionMethod::Stored);
    }

    #[test]
    fn every_manifest_item_exists_and_every_page_is_well_formed() {
        let bytes = make(sample(), sample_files).unwrap();
        let mut archive = read(&bytes);
        let container = entry(&mut archive, "META-INF/container.xml");
        let container = parse(&container);
        let opf_path = container
            .descendants()
            .find(|n| n.has_tag_name("rootfile"))
            .and_then(|n| n.attribute("full-path"))
            .unwrap()
            .to_string();
        let opf_text = entry(&mut archive, &opf_path);
        let opf = parse(&opf_text);
        let mut ids = Vec::new();
        for item in opf.descendants().filter(|n| n.has_tag_name("item")) {
            let href = item.attribute("href").unwrap();
            let name = format!("OEBPS/{href}");
            assert!(archive.by_name(&name).is_ok(), "{name} missing");
            if item.attribute("media-type") == Some(XHTML_TYPE) {
                parse(&entry(&mut archive, &name));
            }
            ids.push(item.attribute("id").unwrap().to_string());
        }
        for itemref in opf.descendants().filter(|n| n.has_tag_name("itemref")) {
            assert!(
                ids.iter()
                    .any(|id| Some(id.as_str()) == itemref.attribute("idref"))
            );
        }
        parse(&entry(&mut archive, "OEBPS/toc.ncx"));
        let identifier = opf
            .descendants()
            .find(|n| n.has_tag_name("identifier"))
            .and_then(|n| n.text())
            .unwrap();
        assert!(identifier.starts_with("urn:uuid:"));
        assert!(opf_text.contains("<dc:title>A &lt;Book&gt;</dc:title>"));
        assert!(opf_text.contains("2026-12-18T00:00:00Z"));
        assert!(opf_text.contains("properties=\"cover-image\""));
        // Same spec, same bytes.
        assert_eq!(bytes, make(sample(), sample_files).unwrap());
    }

    #[test]
    fn hostile_text_stays_text_and_unsafe_links_are_dropped() {
        let bytes = make(sample(), sample_files).unwrap();
        let mut archive = read(&bytes);
        let chapter = entry(&mut archive, "OEBPS/chapter-002.xhtml");
        let document = parse(&chapter);
        assert!(!document.descendants().any(|n| n.has_tag_name("script")));
        let text: String = document
            .descendants()
            .filter(|n| n.is_text())
            .filter_map(|n| n.text())
            .collect();
        assert!(text.contains(HOSTILE), "{text}");
        let links: Vec<_> = document
            .descendants()
            .filter(|n| n.has_tag_name("a"))
            .filter_map(|n| n.attribute("href"))
            .collect();
        assert_eq!(links, ["https://example.org"]);
        assert!(document.descendants().any(|n| n.has_tag_name("strong")));
        let img = document
            .descendants()
            .find(|n| n.has_tag_name("img"))
            .unwrap();
        assert_eq!(img.attribute("style"), Some("width: 50%"));
    }

    #[test]
    fn text_markdown_reads_as_an_html_block_is_kept_literally() {
        let raw = "<script>alert(1)</script> & more";
        let bytes = make(
            serde_json::json!({ "blocks": [{ "type": "paragraph", "text": raw }] }),
            |_| {},
        )
        .unwrap();
        let mut archive = read(&bytes);
        let chapter = entry(&mut archive, "OEBPS/chapter-001.xhtml");
        let document = parse(&chapter);
        assert!(!document.descendants().any(|n| n.has_tag_name("script")));
        let paragraph = document
            .descendants()
            .find(|n| n.has_tag_name("p"))
            .unwrap();
        assert_eq!(paragraph.text(), Some(raw));
    }

    #[test]
    fn chapters_split_at_the_chosen_heading_level() {
        let chapters = |level: u8| {
            let mut value = sample();
            value["chapter_level"] = level.into();
            let bytes = make(value, sample_files).unwrap();
            let mut archive = read(&bytes);
            let nav = entry(&mut archive, "OEBPS/nav.xhtml");
            let titles: Vec<String> = parse(&nav)
                .descendants()
                .filter(|n| n.has_tag_name("a"))
                .filter_map(|n| n.text().map(str::to_string))
                .collect();
            titles
        };
        // Leading content becomes a chapter named after the book.
        assert_eq!(chapters(1), ["A <Book>", "One", "Two"]);
        assert_eq!(chapters(2), ["A <Book>", "One", "One point one", "Two"]);
    }

    #[test]
    fn bad_specs_and_unsafe_images_are_refused() {
        let with = |field: &str, value: serde_json::Value| {
            let mut spec = sample();
            spec[field] = value;
            make(spec, sample_files).unwrap_err().to_string()
        };
        assert!(with("chapter_level", 7.into()).contains("chapter_level"));
        assert!(with("language", "english please".into()).contains("language"));
        assert!(with("cover", "missing.png".into()).contains("missing.png"));
        assert!(with("blocks", serde_json::json!([])).contains("blocks"));
        let script_svg = make(
            serde_json::json!({ "cover": "c.svg", "blocks": [{ "type": "divider" }] }),
            |dir| {
                std::fs::write(
                    dir.join("c.svg"),
                    r#"<svg xmlns="http://www.w3.org/2000/svg"><script>alert(1)</script></svg>"#,
                )
                .unwrap();
            },
        )
        .unwrap_err();
        assert!(script_svg.to_string().contains("script"), "{script_svg}");
        let not_image = make(
            serde_json::json!({ "cover": "c.png", "blocks": [{ "type": "divider" }] }),
            |dir| std::fs::write(dir.join("c.png"), "not an image").unwrap(),
        )
        .unwrap_err();
        assert!(not_image.to_string().contains("not PNG"), "{not_image}");
    }

    #[test]
    fn a_clean_svg_cover_is_embedded() {
        let bytes = make(
            serde_json::json!({ "cover": "c.svg", "blocks": [{ "type": "paragraph", "text": "x" }] }),
            |dir| {
                std::fs::write(
                    dir.join("c.svg"),
                    r#"<svg xmlns="http://www.w3.org/2000/svg" width="10" height="10"><rect width="5" height="5"/></svg>"#,
                )
                .unwrap();
            },
        )
        .unwrap();
        let mut archive = read(&bytes);
        assert!(archive.by_name("OEBPS/images/cover-image.svg").is_ok());
        let opf = entry(&mut archive, "OEBPS/content.opf");
        assert!(opf.contains("image/svg+xml"));
        assert!(opf.contains(FIXED_MODIFIED));
    }
}
