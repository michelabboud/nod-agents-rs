//! `docx`: a Word document from the shared document model, written by
//! `docx-rs` (write path only: the crate's reader is never called; see
//! `deny.toml`).
//!
//! Headings use Word's built-in "heading N" styles so the navigation pane and
//! a table of contents find them; lists use real numbering definitions; links
//! are real hyperlinks. `docx-rs` 0.4.22 cannot set the title or author in
//! the core properties and stores every part uncompressed, so the package is
//! rewritten once after it is built: `docProps/core.xml` is replaced with one
//! carrying the title and author, every part is deflated, and every entry gets
//! the same fixed timestamp so the same spec makes the same file.

use std::io::{Cursor, Read, Write};

use docx_rs::{
    AbstractNumbering, AlignmentType, BorderType, BreakType, Docx, Hyperlink, HyperlinkType,
    IndentLevel, Level, LevelJc, LevelText, LineSpacing, LineSpacingType, NumberFormat, Numbering,
    NumberingId, PageMargin, PageOrientationType, Paragraph, ParagraphBorder,
    ParagraphBorderPosition, Pic, Run, RunFonts, Shading, ShdType, SpecialIndentType, Start, Style,
    StyleType, Table, TableCell, TableRow, WidthType,
};
use schemars::JsonSchema;
use serde::Deserialize;

use crate::doc::{self, Block, ListItem, Span};
use crate::error::{ArtifactError, Result};
use crate::kind::{Ctx, Kind, Produced};
use crate::limits;

/// Most images in one document.
pub const MAX_IMAGES: usize = 200;
/// Largest image accepted for decoding, in pixels per side.
pub const MAX_IMAGE_SIDE: u32 = 20_000;
/// Most memory the image decoder may allocate for one image, in bytes.
pub const MAX_IMAGE_ALLOC: u64 = 512 * 1024 * 1024;
/// Images are scaled down so their longest side is at most this many pixels
/// (300 dpi across a full A4 or Letter page); smaller ones are kept as is.
pub const MAX_EMBED_SIDE: u32 = 2_480;
/// Word's limit on columns in one table.
pub const MAX_TABLE_COLUMNS: usize = 63;
/// Smallest and largest base font size, in points.
pub const FONT_POINTS: std::ops::RangeInclusive<f32> = 8.0..=28.0;
/// Default base font size, in points.
pub const DEFAULT_FONT_POINTS: f32 = 11.0;
/// Longest title or author stored in the file properties, in characters.
pub const MAX_PROPERTY_CHARS: usize = 1_000;
/// Monospaced font for code (Liberation Mono is its metric twin on Linux).
pub const MONO_FONT: &str = "Courier New";
/// Fixed timestamp of every entry in the package (the ZIP epoch).
const ZIP_EPOCH: zip::DateTime = zip::DateTime::DEFAULT;

/// Twips (1/20 point) per inch.
const TWIPS_PER_INCH: u32 = 1_440;
/// EMUs per twip.
const EMU_PER_TWIP: u64 = 635;
/// EMUs per pixel at 96 dpi.
const EMU_PER_PIXEL: u64 = 9_525;
/// Indent added per list level, in twips (half an inch).
const LIST_INDENT: i32 = 720;
/// Hanging indent of a list marker, in twips.
const LIST_HANGING: i32 = 360;
/// Abstract numbering and numbering id of every bulleted list. `docx-rs`
/// always writes its own decimal definition under id 1, so ours start at 2.
const BULLET_NUMBERING: usize = 2;

/// A Word document.
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Spec {
    /// Document title, shown at the top in Word's Title style and stored as
    /// the file's title.
    #[serde(default)]
    pub title: Option<String>,
    /// Line under the title, in Word's Subtitle style.
    #[serde(default)]
    pub subtitle: Option<String>,
    /// Author, shown under the title and stored as the file's author.
    #[serde(default)]
    pub author: Option<String>,
    /// Date shown under the title, as written (for example "18 December 2026").
    #[serde(default)]
    pub date: Option<String>,
    /// The content, top to bottom: headings, paragraphs, lists, tables,
    /// images, quotes, code, dividers, page breaks, or whole Markdown.
    pub blocks: Vec<Block>,
    /// Paper, orientation and margins. Default: A4, portrait, normal margins.
    #[serde(default)]
    pub page: Page,
    /// Body font. Default: Arial 11 pt.
    #[serde(default)]
    pub font: Font,
}

/// Page setup.
#[derive(Debug, Default, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Page {
    /// Paper size: "a4" (default) or "letter".
    #[serde(default)]
    pub paper: Paper,
    /// "portrait" (default) or "landscape".
    #[serde(default)]
    pub orientation: Orientation,
    /// Margins: "normal" (1 inch, default), "narrow" (0.5 inch) or "wide"
    /// (1 inch top and bottom, 2 inches left and right).
    #[serde(default)]
    pub margins: Margins,
}

/// Paper sizes.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum Paper {
    /// 210 x 297 mm.
    #[default]
    A4,
    /// 8.5 x 11 inches.
    Letter,
}

/// Page orientation.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum Orientation {
    #[default]
    Portrait,
    Landscape,
}

/// Margin presets.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum Margins {
    #[default]
    Normal,
    Narrow,
    Wide,
}

/// Body font.
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Font {
    /// Font family. Default "Arial".
    #[serde(default)]
    pub family: Family,
    /// Body size in points, 8 to 28 (default 11). Headings scale from it.
    #[serde(default = "default_points")]
    pub size: f32,
}

impl Default for Font {
    fn default() -> Self {
        Self {
            family: Family::default(),
            size: DEFAULT_FONT_POINTS,
        }
    }
}

fn default_points() -> f32 {
    DEFAULT_FONT_POINTS
}

/// Font families that render the same in Word and in LibreOffice on Linux
/// (each has a metric-compatible or identical font there).
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
pub enum Family {
    #[default]
    #[serde(rename = "Arial")]
    Arial,
    #[serde(rename = "Times New Roman")]
    TimesNewRoman,
    #[serde(rename = "Calibri")]
    Calibri,
    #[serde(rename = "Cambria")]
    Cambria,
    #[serde(rename = "Liberation Sans")]
    LiberationSans,
    #[serde(rename = "Liberation Serif")]
    LiberationSerif,
    #[serde(rename = "Noto Sans")]
    NotoSans,
    #[serde(rename = "Noto Serif")]
    NotoSerif,
}

impl Family {
    fn name(self) -> &'static str {
        match self {
            Self::Arial => "Arial",
            Self::TimesNewRoman => "Times New Roman",
            Self::Calibri => "Calibri",
            Self::Cambria => "Cambria",
            Self::LiberationSans => "Liberation Sans",
            Self::LiberationSerif => "Liberation Serif",
            Self::NotoSans => "Noto Sans",
            Self::NotoSerif => "Noto Serif",
        }
    }
}

pub struct DocxKind;

impl Kind for DocxKind {
    const NAME: &'static str = "docx";
    const SUMMARY: &'static str = "Word document (.docx) from the shared document model: headings, styled text, links, numbered and bulleted lists, tables, images, quotes, code.";
    const EXTENSIONS: &'static [&'static str] = &["docx"];
    type Spec = Spec;

    fn make(spec: Spec, ctx: &Ctx<'_>) -> Result<Produced> {
        Ok(Produced::Bytes(render(spec, &|path| {
            read_image(ctx, path)
        })?))
    }
}

/// An image ready to embed: PNG bytes and pixel size.
struct Image {
    png: Vec<u8>,
    width: u32,
    height: u32,
}

/// Loads an image named in the spec through the working-folder confinement
/// and size check, then decodes it under limits.
fn read_image(ctx: &Ctx<'_>, raw: &str) -> Result<Image> {
    let path = ctx.root.input(raw)?;
    limits::check_size(&path, limits::MAX_INPUT_BYTES, raw)?;
    let bytes = std::fs::read(&path)?;
    decode_image(&bytes, raw)
}

/// Decodes PNG, JPEG, GIF (first frame) or WebP, scales it down when it is
/// larger than [`MAX_EMBED_SIDE`], and encodes it as PNG (the only image
/// type `docx-rs` packages).
fn decode_image(bytes: &[u8], label: &str) -> Result<Image> {
    use image::ImageFormat;
    let bad = |message: String| ArtifactError::spec(label.to_string(), message);
    let mut reader = image::ImageReader::new(Cursor::new(bytes))
        .with_guessed_format()
        .map_err(|error| bad(format!("cannot read the image: {error}")))?;
    match reader.format() {
        Some(ImageFormat::Png | ImageFormat::Jpeg | ImageFormat::Gif | ImageFormat::WebP) => {}
        _ => {
            return Err(bad(
                "only PNG, JPEG, GIF and WebP images can go in a .docx (convert SVG to PNG first)"
                    .into(),
            ));
        }
    }
    let mut limits = image::Limits::default();
    limits.max_image_width = Some(MAX_IMAGE_SIDE);
    limits.max_image_height = Some(MAX_IMAGE_SIDE);
    limits.max_alloc = Some(MAX_IMAGE_ALLOC);
    reader.limits(limits);
    let mut picture = reader
        .decode()
        .map_err(|error| bad(format!("cannot decode the image: {error}")))?;
    if picture.width() == 0 || picture.height() == 0 {
        return Err(bad("the image is empty".into()));
    }
    if picture.width().max(picture.height()) > MAX_EMBED_SIDE {
        picture = picture.resize(
            MAX_EMBED_SIDE,
            MAX_EMBED_SIDE,
            image::imageops::FilterType::Triangle,
        );
    }
    let mut png = Cursor::new(Vec::new());
    picture
        .write_to(&mut png, ImageFormat::Png)
        .map_err(|error| {
            ArtifactError::failed(format!("encoding {label} as PNG failed: {error}"))
        })?;
    Ok(Image {
        png: png.into_inner(),
        width: picture.width(),
        height: picture.height(),
    })
}

/// Removes characters XML 1.0 cannot carry (C0 controls other than tab and
/// newline, and the non-characters U+FFFE / U+FFFF). `docx-rs` escapes markup
/// characters but passes these through, which makes Word refuse the file.
fn xml_safe(text: &str) -> String {
    text.chars()
        .filter(|c| {
            !matches!(c, '\u{0}'..='\u{8}' | '\u{B}' | '\u{C}' | '\u{E}'..='\u{1F}' | '\u{FFFE}' | '\u{FFFF}')
        })
        .collect()
}

/// Page geometry in twips.
struct Geometry {
    width: u32,
    height: u32,
    margin_x: u32,
    margin_y: u32,
}

impl Geometry {
    fn new(page: &Page) -> Self {
        let (short, long) = match page.paper {
            Paper::A4 => (11_906, 16_838),
            Paper::Letter => (12_240, 15_840),
        };
        let (width, height) = match page.orientation {
            Orientation::Portrait => (short, long),
            Orientation::Landscape => (long, short),
        };
        let (margin_x, margin_y) = match page.margins {
            Margins::Normal => (TWIPS_PER_INCH, TWIPS_PER_INCH),
            Margins::Narrow => (TWIPS_PER_INCH / 2, TWIPS_PER_INCH / 2),
            Margins::Wide => (TWIPS_PER_INCH * 2, TWIPS_PER_INCH),
        };
        Self {
            width,
            height,
            margin_x,
            margin_y,
        }
    }

    fn text_width(&self) -> u32 {
        self.width.saturating_sub(2 * self.margin_x)
    }

    fn text_height(&self) -> u32 {
        self.height.saturating_sub(2 * self.margin_y)
    }
}

/// Builds the document. `load` reads an image named in a block.
fn render(spec: Spec, load: &dyn Fn(&str) -> Result<Image>) -> Result<Vec<u8>> {
    validate(&spec)?;
    let blocks = doc::expand(spec.blocks)?;
    let images = blocks
        .iter()
        .filter(|b| matches!(b, Block::Image { .. }))
        .count();
    if images > MAX_IMAGES {
        return Err(ArtifactError::limit(format!(
            "more than {MAX_IMAGES} images"
        )));
    }
    let geometry = Geometry::new(&spec.page);
    let half_points = (spec.font.size * 2.0).round() as usize;
    let family = spec.font.family.name();

    let mut docx = Docx::new()
        .page_size(geometry.width, geometry.height)
        .page_margin(PageMargin {
            top: geometry.margin_y as i32,
            bottom: geometry.margin_y as i32,
            left: geometry.margin_x as i32,
            right: geometry.margin_x as i32,
            header: (TWIPS_PER_INCH / 2) as i32,
            footer: (TWIPS_PER_INCH / 2) as i32,
            gutter: 0,
        })
        .page_orient(match spec.page.orientation {
            Orientation::Portrait => PageOrientationType::Portrait,
            Orientation::Landscape => PageOrientationType::Landscape,
        })
        .default_fonts(fonts(family))
        .default_size(half_points);
    for style in styles(half_points) {
        docx = docx.add_style(style);
    }
    docx = docx
        .add_abstract_numbering(list_definition(BULLET_NUMBERING, false))
        .add_numbering(Numbering::new(BULLET_NUMBERING, BULLET_NUMBERING));

    let mut writer = Writer {
        docx,
        geometry,
        next_numbering: BULLET_NUMBERING + 1,
    };
    writer.front_matter(&spec.title, &spec.subtitle, &spec.author, &spec.date);
    for (index, block) in blocks.iter().enumerate() {
        writer.block(block, index, load)?;
    }
    let mut built = Cursor::new(Vec::new());
    writer
        .docx
        .build()
        .pack(&mut built)
        .map_err(|error| ArtifactError::failed(format!("writing the document failed: {error}")))?;
    repack(
        &built.into_inner(),
        &core_properties(spec.title.as_deref(), spec.author.as_deref()),
    )
}

fn validate(spec: &Spec) -> Result<()> {
    if !FONT_POINTS.contains(&spec.font.size) {
        return Err(ArtifactError::spec("font.size", "must be 8 to 28 points"));
    }
    for (field, value) in [("title", &spec.title), ("author", &spec.author)] {
        if let Some(value) = value
            && value.chars().count() > MAX_PROPERTY_CHARS
        {
            return Err(ArtifactError::spec(
                field,
                format!("is longer than {MAX_PROPERTY_CHARS} characters"),
            ));
        }
    }
    if spec.blocks.is_empty() && spec.title.is_none() {
        return Err(ArtifactError::spec("blocks", "the document is empty"));
    }
    Ok(())
}

fn fonts(family: &str) -> RunFonts {
    RunFonts::new()
        .ascii(family)
        .hi_ansi(family)
        .cs(family)
        .east_asia(family)
}

/// Word's built-in style ids and names, so Word treats them as its own
/// (headings appear in the navigation pane, Title in the properties).
fn styles(body: usize) -> Vec<Style> {
    let spacing = |before: u32, after: u32| LineSpacing::new().before(before).after(after);
    let mut styles = vec![
        Style::new("Normal", StyleType::Paragraph)
            .name("Normal")
            .q_format(true)
            .line_spacing(spacing(0, 160).line(264).line_rule(LineSpacingType::Auto)),
        Style::new("Title", StyleType::Paragraph)
            .name("Title")
            .based_on("Normal")
            .next("Normal")
            .q_format(true)
            .size(body * 26 / 11)
            .bold()
            .line_spacing(spacing(0, 80)),
        Style::new("Subtitle", StyleType::Paragraph)
            .name("Subtitle")
            .based_on("Normal")
            .next("Normal")
            .q_format(true)
            .size(body * 15 / 11)
            .color("595959")
            .line_spacing(spacing(0, 160)),
        Style::new("Quote", StyleType::Paragraph)
            .name("Quote")
            .based_on("Normal")
            .next("Normal")
            .q_format(true)
            .italic()
            .color("404040")
            .indent(Some(LIST_INDENT), None, Some(LIST_INDENT), None),
        Style::new("Caption", StyleType::Paragraph)
            .name("caption")
            .based_on("Normal")
            .next("Normal")
            .q_format(true)
            .italic()
            .size(body.saturating_sub(2).max(14))
            .color("44546A")
            .align(AlignmentType::Center),
        Style::new("SourceCode", StyleType::Paragraph)
            .name("Source Code")
            .based_on("Normal")
            .fonts(fonts(MONO_FONT))
            .size(body.saturating_sub(2).max(14))
            .line_spacing(spacing(0, 160).line(240).line_rule(LineSpacingType::Auto)),
        Style::new("Hyperlink", StyleType::Character)
            .name("Hyperlink")
            .color("0563C1")
            .underline("single"),
        Style::new("VerbatimChar", StyleType::Character)
            .name("Verbatim Char")
            .fonts(fonts(MONO_FONT)),
    ];
    if let Some(quote) = styles.iter_mut().find(|s| s.style_id == "Quote") {
        quote.paragraph_property = quote.paragraph_property.clone().set_border(
            ParagraphBorder::new(ParagraphBorderPosition::Left)
                .val(BorderType::Single)
                .size(18)
                .space(8)
                .color("A6A6A6"),
        );
    }
    if let Some(code) = styles.iter_mut().find(|s| s.style_id == "SourceCode") {
        code.paragraph_property = code.paragraph_property.clone().shading(shading("F2F2F2"));
    }
    // Heading sizes relative to the body: 20, 16, 14, 12, 11, 11 pt at 11 pt.
    let scale = [20, 16, 14, 12, 11, 11];
    for (index, numerator) in scale.iter().enumerate() {
        let level = index + 1;
        let mut style = Style::new(format!("Heading{level}"), StyleType::Paragraph)
            .name(format!("heading {level}"))
            .based_on("Normal")
            .next("Normal")
            .q_format(true)
            .bold()
            .size(body * numerator / 11)
            .color("1F3864")
            .outline_lvl(index)
            .line_spacing(spacing(if level <= 2 { 360 } else { 240 }, 120));
        if level >= 5 {
            style = style.italic();
        }
        style.paragraph_property = style.paragraph_property.keep_next(true);
        styles.push(style);
    }
    styles
}

fn shading(fill: &str) -> Shading {
    Shading::new()
        .shd_type(ShdType::Clear)
        .color("auto")
        .fill(fill)
}

/// A list definition with nine levels: bullets cycle • ◦ ▪, numbers cycle
/// 1. a. i.
fn list_definition(id: usize, ordered: bool) -> AbstractNumbering {
    let mut definition = AbstractNumbering::new(id);
    for level in 0..9usize {
        let (format, text) = if ordered {
            let format = ["decimal", "lowerLetter", "lowerRoman"]
                .get(level % 3)
                .copied()
                .unwrap_or("decimal");
            (format.to_string(), format!("%{}.", level + 1))
        } else {
            let bullet = ["•", "◦", "▪"].get(level % 3).copied().unwrap_or("•");
            ("bullet".to_string(), bullet.to_string())
        };
        let left = LIST_INDENT * (level as i32 + 1);
        definition = definition.add_level(
            Level::new(
                level,
                Start::new(1),
                NumberFormat::new(format),
                LevelText::new(text),
                LevelJc::new("left"),
            )
            .indent(
                Some(left),
                Some(SpecialIndentType::Hanging(LIST_HANGING)),
                None,
                None,
            ),
        );
    }
    definition
}

struct Writer {
    docx: Docx,
    geometry: Geometry,
    next_numbering: usize,
}

impl Writer {
    fn paragraph(&mut self, paragraph: Paragraph) {
        self.docx = std::mem::take(&mut self.docx).add_paragraph(paragraph);
    }

    fn front_matter(
        &mut self,
        title: &Option<String>,
        subtitle: &Option<String>,
        author: &Option<String>,
        date: &Option<String>,
    ) {
        if let Some(title) = title {
            self.paragraph(styled(title, Paragraph::new().style("Title")));
        }
        if let Some(subtitle) = subtitle {
            self.paragraph(styled(subtitle, Paragraph::new().style("Subtitle")));
        }
        let byline: Vec<&str> = [author, date]
            .into_iter()
            .flatten()
            .map(String::as_str)
            .filter(|s| !s.trim().is_empty())
            .collect();
        if !byline.is_empty() {
            let run = Run::new()
                .add_text(xml_safe(&byline.join(" · ")))
                .color("595959");
            self.paragraph(Paragraph::new().add_run(run));
        }
    }

    fn block(
        &mut self,
        block: &Block,
        index: usize,
        load: &dyn Fn(&str) -> Result<Image>,
    ) -> Result<()> {
        match block {
            Block::Heading { level, text } => {
                let style = format!("Heading{}", (*level).clamp(1, 6));
                self.paragraph(styled(text, Paragraph::new().style(&style)));
            }
            Block::Paragraph { text } => self.paragraph(styled(text, Paragraph::new())),
            Block::Quote { text } => self.paragraph(styled(text, Paragraph::new().style("Quote"))),
            Block::List { items, ordered } => {
                let id = if *ordered {
                    let id = self.next_numbering;
                    self.next_numbering += 1;
                    self.docx = std::mem::take(&mut self.docx)
                        .add_abstract_numbering(list_definition(id, true))
                        .add_numbering(Numbering::new(id, id));
                    id
                } else {
                    BULLET_NUMBERING
                };
                self.list(items, id, 0);
            }
            Block::Table {
                header,
                rows,
                caption,
            } => {
                self.table(header, rows, index)?;
                if let Some(caption) = caption {
                    self.paragraph(styled(caption, Paragraph::new().style("Caption")));
                }
            }
            Block::Image {
                path,
                caption,
                width_percent,
            } => {
                let image = load(path).map_err(|error| match error {
                    ArtifactError::Spec { message, .. } => {
                        ArtifactError::spec(format!("blocks[{index}].path"), message)
                    }
                    other => other,
                })?;
                let (width, height) = self.image_size(&image, *width_percent);
                let pic = Pic::new_with_dimensions(image.png, image.width, image.height)
                    .size(width, height);
                self.paragraph(
                    Paragraph::new()
                        .align(AlignmentType::Center)
                        .keep_next(caption.is_some())
                        .add_run(Run::new().add_image(pic)),
                );
                if let Some(caption) = caption {
                    self.paragraph(styled(caption, Paragraph::new().style("Caption")));
                }
            }
            Block::Code { text, .. } => {
                let mut run = Run::new();
                for (line_index, line) in
                    xml_safe(text).replace('\t', "    ").split('\n').enumerate()
                {
                    if line_index > 0 {
                        run = run.add_break(BreakType::TextWrapping);
                    }
                    run = run.add_text(line.trim_end_matches('\r'));
                }
                self.paragraph(Paragraph::new().style("SourceCode").add_run(run));
            }
            Block::Divider => {
                let mut paragraph = Paragraph::new();
                paragraph.property = paragraph.property.set_border(
                    ParagraphBorder::new(ParagraphBorderPosition::Bottom)
                        .val(BorderType::Single)
                        .size(6)
                        .space(1)
                        .color("A6A6A6"),
                );
                self.paragraph(paragraph);
            }
            Block::PageBreak => {
                self.paragraph(Paragraph::new().add_run(Run::new().add_break(BreakType::Page)));
            }
            // `doc::expand` has already replaced every Markdown block.
            Block::Markdown { text } => {
                for block in doc::markdown_blocks(text) {
                    self.block(&block, index, load)?;
                }
            }
        }
        Ok(())
    }

    fn list(&mut self, items: &[ListItem], id: usize, level: usize) {
        for item in items {
            let paragraph = Paragraph::new()
                .style("Normal")
                .numbering(NumberingId::new(id), IndentLevel::new(level.min(8)));
            self.paragraph(styled(item.text(), paragraph));
            self.list(item.children(), id, level + 1);
        }
    }

    fn table(&mut self, header: &[String], rows: &[Vec<String>], index: usize) -> Result<()> {
        let columns = rows
            .iter()
            .map(Vec::len)
            .max()
            .unwrap_or(0)
            .max(header.len());
        if columns == 0 {
            return Err(ArtifactError::spec(
                format!("blocks[{index}].rows"),
                "the table is empty",
            ));
        }
        if columns > MAX_TABLE_COLUMNS {
            return Err(ArtifactError::limit(format!(
                "blocks[{index}] has more than {MAX_TABLE_COLUMNS} columns (Word's limit)"
            )));
        }
        let column_width = (self.geometry.text_width() as usize) / columns;
        let cell = |text: &str, head: bool| {
            let mut paragraph = styled(text, Paragraph::new());
            paragraph.property = paragraph.property.line_spacing(LineSpacing::new().after(0));
            if head {
                bold_runs(&mut paragraph);
            }
            let mut cell = TableCell::new()
                .width(column_width, WidthType::Dxa)
                .add_paragraph(paragraph);
            if head {
                cell = cell.shading(shading("D9E2F3"));
            }
            cell
        };
        let mut table_rows = Vec::with_capacity(rows.len() + 1);
        if !header.is_empty() {
            table_rows.push(TableRow::new(
                (0..columns)
                    .map(|c| cell(header.get(c).map_or("", String::as_str), true))
                    .collect(),
            ));
        }
        for row in rows {
            table_rows.push(TableRow::new(
                (0..columns)
                    .map(|c| cell(row.get(c).map_or("", String::as_str), false))
                    .collect(),
            ));
        }
        let table = Table::new(table_rows)
            .set_grid(vec![column_width; columns])
            .width(self.geometry.text_width() as usize, WidthType::Dxa);
        self.docx = std::mem::take(&mut self.docx).add_table(table);
        // An empty paragraph keeps two adjacent tables from merging in Word.
        self.paragraph(Paragraph::new());
        Ok(())
    }

    /// Image size in EMUs: `width_percent` of the text width when given,
    /// otherwise the natural size at 96 dpi; never wider than the text or
    /// taller than the page's text area, aspect ratio kept.
    fn image_size(&self, image: &Image, width_percent: Option<u8>) -> (u32, u32) {
        let max_width = u64::from(self.geometry.text_width()) * EMU_PER_TWIP;
        let max_height = u64::from(self.geometry.text_height()) * EMU_PER_TWIP * 9 / 10;
        let natural_width = u64::from(image.width) * EMU_PER_PIXEL;
        let mut width = match width_percent {
            Some(percent) => max_width * u64::from(percent.clamp(1, 100)) / 100,
            None => natural_width.min(max_width),
        };
        let aspect = |w: u64| w * u64::from(image.height) / u64::from(image.width.max(1));
        let mut height = aspect(width);
        if height > max_height {
            width = width * max_height / height.max(1);
            height = max_height;
        }
        (
            u32::try_from(width.max(1)).unwrap_or(u32::MAX),
            u32::try_from(height.max(1)).unwrap_or(u32::MAX),
        )
    }
}

/// Makes every run in a paragraph bold (header cells).
fn bold_runs(paragraph: &mut Paragraph) {
    for child in &mut paragraph.children {
        if let docx_rs::ParagraphChild::Run(run) = child {
            let taken = std::mem::take(run.as_mut());
            **run = taken.bold();
        }
    }
}

/// A paragraph holding inline Markdown as styled runs and real hyperlinks.
fn styled(text: &str, mut paragraph: Paragraph) -> Paragraph {
    for span in doc::spans(text) {
        let run = span_run(&span);
        paragraph = match &span.link {
            Some(url) => paragraph.add_hyperlink(
                Hyperlink::new(xml_safe(url), HyperlinkType::External)
                    .add_run(run.style("Hyperlink")),
            ),
            None => paragraph.add_run(run),
        };
    }
    paragraph
}

fn span_run(span: &Span) -> Run {
    let mut run = Run::new();
    for (index, line) in xml_safe(&span.text).split('\n').enumerate() {
        if index > 0 {
            run = run.add_break(BreakType::TextWrapping);
        }
        if !line.is_empty() {
            run = run.add_text(line);
        }
    }
    if span.bold {
        run = run.bold();
    }
    if span.italic {
        run = run.italic();
    }
    if span.strike {
        run = run.strike();
    }
    if span.code {
        run = run.fonts(fonts(MONO_FONT)).shading(shading("F2F2F2"));
    }
    run
}

fn escape_xml(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for c in xml_safe(text).chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&apos;"),
            other => out.push(other),
        }
    }
    out
}

/// `docProps/core.xml` with the title and author; no dates, so the file does
/// not claim a creation time the spec never gave.
fn core_properties(title: Option<&str>, author: Option<&str>) -> String {
    let mut xml = String::from(
        r#"<?xml version="1.0" encoding="UTF-8" standalone="yes"?><cp:coreProperties xmlns:cp="http://schemas.openxmlformats.org/package/2006/metadata/core-properties" xmlns:dc="http://purl.org/dc/elements/1.1/" xmlns:dcterms="http://purl.org/dc/terms/" xmlns:dcmitype="http://purl.org/dc/dcmitype/" xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance">"#,
    );
    if let Some(title) = title {
        xml.push_str(&format!("<dc:title>{}</dc:title>", escape_xml(title)));
    }
    if let Some(author) = author {
        let author = escape_xml(author);
        xml.push_str(&format!(
            "<dc:creator>{author}</dc:creator><cp:lastModifiedBy>{author}</cp:lastModifiedBy>"
        ));
    }
    xml.push_str("<cp:revision>1</cp:revision></cp:coreProperties>");
    xml
}

/// Rewrites the package `docx-rs` produced: replaces `docProps/core.xml`,
/// deflates every part, drops directory entries (OPC packages have none) and
/// stamps every entry with the same time. The archive read here is the one
/// this process just wrote, never an input file.
fn repack(built: &[u8], core: &str) -> Result<Vec<u8>> {
    let failed = |error: zip::result::ZipError| {
        ArtifactError::failed(format!("rewriting the document package failed: {error}"))
    };
    let mut archive = zip::ZipArchive::new(Cursor::new(built)).map_err(failed)?;
    let options = zip::write::SimpleFileOptions::default()
        .compression_method(zip::CompressionMethod::Deflated)
        .last_modified_time(ZIP_EPOCH);
    let mut out = zip::ZipWriter::new(Cursor::new(Vec::new()));
    for index in 0..archive.len() {
        let mut entry = archive.by_index(index).map_err(failed)?;
        if entry.is_dir() {
            continue;
        }
        let name = entry.name().map_err(failed)?.into_owned();
        let mut bytes = Vec::new();
        entry.read_to_end(&mut bytes)?;
        out.start_file(name.as_str(), options).map_err(failed)?;
        if name == "docProps/core.xml" {
            out.write_all(core.as_bytes())?;
        } else if name == "word/_rels/document.xml.rels" {
            out.write_all(sort_relationships(&String::from_utf8_lossy(&bytes)).as_bytes())?;
        } else if name == "word/styles.xml" {
            out.write_all(fix_styles(&String::from_utf8_lossy(&bytes)).as_bytes())?;
        } else {
            out.write_all(&bytes)?;
        }
    }
    Ok(out.finish().map_err(failed)?.into_inner())
}

/// `docx-rs` collects hyperlink relationships in a hash set, so their order
/// changes from run to run. Relationship order carries no meaning, so they
/// are sorted to make the same spec produce the same bytes. When the part does
/// not have the expected shape it is left as it is.
fn sort_relationships(xml: &str) -> String {
    const OPEN: &str = "<Relationship ";
    const CLOSE: &str = "</Relationships>";
    let (Some(first), Some(end)) = (xml.find(OPEN), xml.rfind(CLOSE)) else {
        return xml.to_string();
    };
    let Some(body) = xml.get(first..end) else {
        return xml.to_string();
    };
    let mut items: Vec<&str> = body.split(OPEN).filter(|item| !item.is_empty()).collect();
    if !items.iter().all(|item| item.trim_end().ends_with("/>")) {
        return xml.to_string();
    }
    items.sort_unstable();
    let mut out = String::with_capacity(xml.len());
    out.push_str(xml.get(..first).unwrap_or_default());
    for item in items {
        out.push_str(OPEN);
        out.push_str(item);
    }
    out.push_str(xml.get(end..).unwrap_or_default());
    out
}

const NORMAL_OPEN: &str = r#"<w:style w:type="paragraph" w:styleId="Normal">"#;
const NORMAL_DEFAULT_OPEN: &str =
    r#"<w:style w:type="paragraph" w:default="1" w:styleId="Normal">"#;

/// `docx-rs` always writes an empty "Normal" style ahead of the document's
/// own styles, so the document's Normal (with its spacing) would be a second
/// style with the same id. The empty one is dropped, and the remaining Normal
/// is marked as the default paragraph style, which Word, LibreOffice and
/// python-docx use for paragraphs without a style of their own. When the
/// text does not have that shape the part is left as it is.
fn fix_styles(xml: &str) -> String {
    let starts: Vec<usize> = xml.match_indices(NORMAL_OPEN).map(|(i, _)| i).collect();
    let mut xml = xml.to_string();
    if let [first, _second] = starts.as_slice()
        && let Some(length) = xml
            .get(*first..)
            .and_then(|rest| rest.find("</w:style>"))
            .map(|end| end + "</w:style>".len())
    {
        xml.replace_range(*first..*first + length, "");
    }
    xml.replacen(NORMAL_OPEN, NORMAL_DEFAULT_OPEN, 1)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn spec(value: serde_json::Value) -> Spec {
        crate::kind::parse_spec(value).unwrap()
    }

    fn no_images(path: &str) -> Result<Image> {
        Err(ArtifactError::path(path, "no images in this test"))
    }

    fn png(width: u32, height: u32) -> Vec<u8> {
        let picture = image::RgbImage::from_pixel(width, height, image::Rgb([200, 30, 30]));
        let mut out = Cursor::new(Vec::new());
        image::DynamicImage::ImageRgb8(picture)
            .write_to(&mut out, image::ImageFormat::Png)
            .unwrap();
        out.into_inner()
    }

    fn parts(bytes: &[u8]) -> std::collections::BTreeMap<String, String> {
        let mut archive = zip::ZipArchive::new(Cursor::new(bytes)).unwrap();
        let mut out = std::collections::BTreeMap::new();
        for index in 0..archive.len() {
            let mut entry = archive.by_index(index).unwrap();
            let name = entry.name().unwrap().into_owned();
            let mut data = Vec::new();
            entry.read_to_end(&mut data).unwrap();
            out.insert(name, String::from_utf8_lossy(&data).into_owned());
        }
        out
    }

    fn full_spec() -> serde_json::Value {
        serde_json::json!({
            "title": "Report <&> \"quoted\"",
            "subtitle": "Second line",
            "author": "Nod & Co",
            "date": "18 December 2026",
            "page": { "paper": "letter", "orientation": "landscape", "margins": "narrow" },
            "font": { "family": "Noto Serif", "size": 12 },
            "blocks": [
                { "type": "heading", "level": 1, "text": "Intro" },
                { "type": "paragraph", "text": "Plain **bold** *it* ~~gone~~ `code` [site](https://example.org/?a=1&b=2) <w:p>raw</w:p> \u{1}" },
                { "type": "list", "items": ["one", { "text": "two", "items": ["two-a"] }] },
                { "type": "list", "ordered": true, "items": ["first", "second"] },
                { "type": "table", "header": ["Name", "Value"], "rows": [["a", "1"], ["b"]], "caption": "Table caption" },
                { "type": "image", "path": "pic.png", "width_percent": 50, "caption": "A red box" },
                { "type": "quote", "text": "Quoted *words*" },
                { "type": "code", "text": "fn main() {\n\tprintln!(\"<hi>\");\n}", "language": "rust" },
                { "type": "divider" },
                { "type": "page_break" },
                { "type": "markdown", "text": "## From markdown\n\n1. x\n2. y\n" }
            ]
        })
    }

    #[test]
    fn document_parts_carry_text_styles_numbering_image_and_properties() {
        let bytes = render(spec(full_spec()), &|path| {
            assert_eq!(path, "pic.png");
            decode_image(&png(40, 20), path)
        })
        .unwrap();
        let parts = parts(&bytes);
        let document = parts.get("word/document.xml").unwrap();
        assert!(document.contains("Intro"));
        assert!(
            document.contains(r#"<w:pStyle w:val="Heading1" />"#)
                || document.contains(r#"<w:pStyle w:val="Heading1"/>"#),
            "{document}"
        );
        assert!(
            document.contains("&lt;w:p&gt;raw&lt;/w:p&gt;"),
            "markup in text stays literal"
        );
        assert!(!document.contains("<w:p>raw"));
        assert!(
            !document.contains('\u{1}'),
            "control characters are removed"
        );
        assert!(document.contains("Report &lt;&amp;&gt;"), "{document}");
        assert!(document.contains("<w:hyperlink"));
        assert!(document.contains("<w:numPr>"));
        assert!(document.contains("<w:tbl>"));
        assert!(document.contains("<w:drawing>"));
        assert!(document.contains(r#"w:type="page""#));
        assert!(document.contains("From markdown"));
        assert!(document.contains("SourceCode"));
        let styles = parts.get("word/styles.xml").unwrap();
        for wanted in [
            "heading 1",
            "heading 6",
            "Title",
            "Quote",
            "Hyperlink",
            "Noto Serif",
            "Courier New",
        ] {
            assert!(styles.contains(wanted), "{wanted} missing from styles");
        }
        assert!(
            styles.contains("w:outlineLvl"),
            "headings carry outline levels"
        );
        let numbering = parts.get("word/numbering.xml").unwrap();
        assert!(numbering.contains("bullet") && numbering.contains("decimal"));
        assert!(
            numbering.contains(r#"<w:num w:numId="2"><w:abstractNumId w:val="2" />"#)
                || numbering.contains(r#"w:numId="2""#),
            "{numbering}"
        );
        assert!(
            document.contains(r#"<w:numId w:val="2" />"#),
            "bullets use our definition, not docx-rs's id 1"
        );
        assert!(
            parts.keys().any(|name| name.starts_with("word/media/")),
            "{:?}",
            parts.keys()
        );
        let rels = parts.get("word/_rels/document.xml.rels").unwrap();
        assert!(rels.contains("https://example.org/?a=1&amp;b=2"), "{rels}");
        assert!(rels.contains("TargetMode=\"External\""));
        let core = parts.get("docProps/core.xml").unwrap();
        assert!(
            core.contains("<dc:title>Report &lt;&amp;&gt; &quot;quoted&quot;</dc:title>"),
            "{core}"
        );
        assert!(core.contains("<dc:creator>Nod &amp; Co</dc:creator>"));
        // Landscape Letter: 15840 x 12240 twips.
        assert!(
            document.contains(r#"w:w="15840""#) && document.contains(r#"w:h="12240""#),
            "page size"
        );
    }

    #[test]
    fn relationships_are_sorted_so_output_is_stable() {
        let xml = r#"<?xml version="1.0"?><Relationships xmlns="x"><Relationship Id="rIdHyperlink2" Target="b" /><Relationship Id="rIdHyperlink1" Target="a&amp;b" /></Relationships>"#;
        let sorted = sort_relationships(xml);
        assert_eq!(
            sorted,
            r#"<?xml version="1.0"?><Relationships xmlns="x"><Relationship Id="rIdHyperlink1" Target="a&amp;b" /><Relationship Id="rIdHyperlink2" Target="b" /></Relationships>"#
        );
        assert_eq!(sort_relationships("<other/>"), "<other/>");
    }

    #[test]
    fn rendering_twice_gives_the_same_parts() {
        let value = serde_json::json!({ "title": "T", "blocks": [
            { "type": "paragraph", "text": "[a](https://a.org) [b](https://b.org) [c](https://c.org)" },
            { "type": "list", "ordered": true, "items": ["x"] }
        ] });
        // Relationship ids come from process-wide counters in docx-rs, so
        // within one test process two renders differ in those numbers only;
        // a fresh process (the CLI) starts the counters at the same value.
        let strip = |bytes: &[u8]| {
            parts(bytes)
                .into_iter()
                .map(|(name, text)| (name, text.replace(char::is_numeric, "")))
                .collect::<Vec<_>>()
        };
        let first = render(spec(value.clone()), &no_images).unwrap();
        let second = render(spec(value), &no_images).unwrap();
        assert_eq!(strip(&first), strip(&second));
        let rels = parts(&first)
            .remove("word/_rels/document.xml.rels")
            .unwrap();
        let a = rels.find("https://a.org").unwrap();
        let c = rels.find("https://c.org").unwrap();
        assert!(a < c, "hyperlink relationships are in id order: {rels}");
    }

    #[test]
    fn bad_specs_and_images_are_refused() {
        let error = render(
            spec(serde_json::json!({ "blocks": [{ "type": "image", "path": "x.png" }] })),
            &|path| decode_image(b"not an image", path),
        )
        .unwrap_err();
        assert!(error.to_string().contains("blocks[0].path"), "{error}");
        let svg = render(
            spec(serde_json::json!({ "blocks": [{ "type": "image", "path": "x.svg" }] })),
            &|path| decode_image(b"<svg xmlns='http://www.w3.org/2000/svg'/>", path),
        )
        .unwrap_err();
        assert!(svg.to_string().contains("PNG"), "{svg}");
        let error = render(
            spec(serde_json::json!({ "blocks": [], "font": { "size": 3 } })),
            &no_images,
        )
        .unwrap_err();
        assert!(error.to_string().contains("font.size"));
        assert!(render(spec(serde_json::json!({ "blocks": [] })), &no_images).is_err());
        let error = crate::kind::parse_spec::<Spec>(
            serde_json::json!({ "blocks": [], "font": { "family": "Comic Sans" } }),
        )
        .unwrap_err();
        assert!(error.to_string().contains("font.family"), "{error}");
        let wide = vec!["x"; MAX_TABLE_COLUMNS + 1];
        let error = render(
            spec(serde_json::json!({ "blocks": [{ "type": "table", "rows": [wide] }] })),
            &no_images,
        )
        .unwrap_err();
        assert!(error.to_string().contains("columns"), "{error}");
    }

    #[test]
    fn large_images_are_scaled_and_fit_the_text_width() {
        let image = decode_image(&png(MAX_EMBED_SIDE + 500, 100), "big.png").unwrap();
        assert_eq!(image.width, MAX_EMBED_SIDE);
        let writer = Writer {
            docx: Docx::new(),
            geometry: Geometry::new(&Page::default()),
            next_numbering: 2,
        };
        let (width, _) = writer.image_size(&image, None);
        assert_eq!(
            u64::from(width),
            u64::from(writer.geometry.text_width()) * EMU_PER_TWIP
        );
        let small = decode_image(&png(96, 48), "small.png").unwrap();
        assert_eq!(writer.image_size(&small, None), (96 * 9_525, 48 * 9_525));
        let (half, _) = writer.image_size(&small, Some(50));
        assert_eq!(
            u64::from(half),
            u64::from(writer.geometry.text_width()) * EMU_PER_TWIP / 2
        );
    }
}
