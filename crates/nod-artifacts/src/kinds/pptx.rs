//! `pptx`: a PowerPoint deck built with `rpptx` on its bundled 16:9 template
//! (derived from python-pptx's default template).
//!
//! Chosen after a spike on 2026-12-18 against `ppt-rs` 0.2.39: decks from
//! `rpptx` opened, converted with LibreOffice and read back with python-pptx
//! with every slide, table, picture, chart and note intact, while `ppt-rs`
//! rewrote literal text (`snake_case` lost its underscores, `*12%*` its
//! asterisks), dropped a title-slide subtitle and a table, and does not
//! build without its PDF feature.
//!
//! `rpptx` writes every string through its XML model (escaped, invalid XML
//! characters refused), and spec strings never become markup: inline
//! Markdown is parsed into runs by [`doc::spans`] and each run is set as text.

use schemars::JsonSchema;
use serde::Deserialize;

use rpptx::{
    ChartData, ChartFont, ChartKind, ChartSeries, ColorChoice, CoreProperties, Emu, Fill,
    Presentation, RgbColor, SolidFill, TextFont, TextStrike,
};

use crate::doc::{self, ListItem, Span};
use crate::error::{ArtifactError, Result};
use crate::kind::{Ctx, Kind, Produced};
use crate::kinds::pdf;
use crate::limits;

/// Most slides in one deck.
pub const MAX_SLIDES: usize = 300;
/// Most bullet lines on one slide (nested lines included).
pub const MAX_BULLETS: usize = 60;
/// Deepest bullet nesting on a slide (PowerPoint shows 9 levels; 5 stay legible).
pub const MAX_BULLET_DEPTH: usize = 5;
/// Most table rows on one slide, header included.
pub const MAX_TABLE_ROWS: usize = 30;
/// Most table columns.
pub const MAX_TABLE_COLUMNS: usize = 12;
/// Most chart categories.
pub const MAX_CHART_CATEGORIES: usize = 100;
/// Most chart series.
pub const MAX_CHART_SERIES: usize = 12;
/// Most bytes of images in one deck.
pub const MAX_TOTAL_IMAGE_BYTES: u64 = 400 * 1024 * 1024;

// Layout indices in rpptx's bundled template (python-pptx's default).
const LAYOUT_TITLE: usize = 0;
const LAYOUT_CONTENT: usize = 1;
const LAYOUT_SECTION: usize = 2;
const LAYOUT_TWO_CONTENT: usize = 3;
const LAYOUT_TITLE_ONLY: usize = 5;
const LAYOUT_BLANK: usize = 6;

// The content area below a title on the 13.333 × 7.5 inch slide, in inches.
const AREA_LEFT: f64 = 0.6;
const AREA_TOP: f64 = 1.7;
const AREA_WIDTH: f64 = 12.13;
const AREA_HEIGHT: f64 = 5.3;
/// Space kept under a picture for its caption, in inches.
const CAPTION_HEIGHT: f64 = 0.5;
/// Series colours, readable on every theme's background.
const SERIES_COLORS: [(u8, u8, u8); 6] = [
    (0x3B, 0x82, 0xF6),
    (0xF5, 0x9E, 0x0B),
    (0x10, 0xB9, 0x81),
    (0xEF, 0x44, 0x44),
    (0x8B, 0x5C, 0xF6),
    (0x14, 0xB8, 0xA6),
];
/// Size of chart labels and legend, in points.
const CHART_FONT_PT: f64 = 14.0;
/// Stack for the thread that builds the deck.
pub const BUILD_STACK_BYTES: usize = 64 * 1024 * 1024;
/// Font for code runs.
const CODE_FONT: &str = "Consolas";

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Spec {
    /// Deck title, stored in the file's properties (the slides show their own titles).
    pub title: String,
    /// Author stored in the file's properties.
    #[serde(default)]
    pub author: Option<String>,
    /// Colour palette: "light" (default, white), "dark" (charcoal) or "ocean" (deep blue).
    #[serde(default)]
    pub theme: Theme,
    /// The slides, in order (at most 300).
    pub slides: Vec<Slide>,
}

/// One slide. Which fields apply depends on `layout`.
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Slide {
    /// "title" (title + subtitle), "bullets" (default; title + `bullets`),
    /// "two_column" (title + `left` and `right` bullets), "table" (title + `table`),
    /// "image" (title + `image`, optional `caption`), "chart" (title + `chart`)
    /// or "section" (a divider with title + subtitle).
    #[serde(default)]
    pub layout: Layout,
    /// Slide title (inline Markdown allowed; styles are dropped in titles).
    #[serde(default)]
    pub title: Option<String>,
    /// Line under the title on "title" and "section" slides.
    #[serde(default)]
    pub subtitle: Option<String>,
    /// Bullet points for "bullets": strings, or {"text", "items"} for nested
    /// points. Inline Markdown (**bold**, *italic*, ~~strike~~, `code`) is styled.
    #[serde(default)]
    pub bullets: Vec<ListItem>,
    /// Left column bullets for "two_column".
    #[serde(default)]
    pub left: Vec<ListItem>,
    /// Right column bullets for "two_column".
    #[serde(default)]
    pub right: Vec<ListItem>,
    /// Table for "table": header row plus rows, at most 30 rows and 12 columns.
    #[serde(default)]
    pub table: Option<TableSpec>,
    /// Image for "image": a PNG, JPEG, GIF or WebP file in the working folder,
    /// scaled to fit below the title.
    #[serde(default)]
    pub image: Option<String>,
    /// Caption under the image on "image" slides.
    #[serde(default)]
    pub caption: Option<String>,
    /// Chart for "chart": an editable PowerPoint chart.
    #[serde(default)]
    pub chart: Option<ChartSpec>,
    /// Speaker notes (plain text; line breaks kept).
    #[serde(default)]
    pub notes: Option<String>,
}

/// Slide layout.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum Layout {
    Title,
    #[default]
    Bullets,
    TwoColumn,
    Table,
    Image,
    Chart,
    Section,
}

/// Colour palette.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum Theme {
    #[default]
    Light,
    Dark,
    Ocean,
}

/// A table on a slide.
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct TableSpec {
    /// Header cells, shown bold on the accent colour; may be empty.
    #[serde(default)]
    pub header: Vec<String>,
    /// Body rows; cells accept inline Markdown. Short rows are padded.
    pub rows: Vec<Vec<String>>,
}

/// An editable chart on a slide.
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ChartSpec {
    /// "bar" (default, vertical columns), "line" or "pie".
    #[serde(default)]
    pub kind: ChartType,
    /// Category labels along the axis (or pie slices), at most 100.
    pub categories: Vec<String>,
    /// Data series, at most 12; each has one value per category. A pie uses the first series.
    pub series: Vec<SeriesSpec>,
}

/// Chart type.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ChartType {
    #[default]
    Bar,
    Line,
    Pie,
}

/// One data series.
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SeriesSpec {
    /// Series name, shown in the legend.
    pub name: String,
    /// One finite number per category.
    pub values: Vec<f64>,
}

/// Colours of a theme.
struct Palette {
    background: RgbColor,
    title: RgbColor,
    text: RgbColor,
    accent: RgbColor,
    on_accent: RgbColor,
    band: RgbColor,
    band_alt: RgbColor,
}

impl Theme {
    fn palette(self) -> Palette {
        match self {
            Self::Light => Palette {
                background: RgbColor::new(0xFF, 0xFF, 0xFF),
                title: RgbColor::new(0x1F, 0x29, 0x37),
                text: RgbColor::new(0x37, 0x41, 0x51),
                accent: RgbColor::new(0x25, 0x63, 0xEB),
                on_accent: RgbColor::new(0xFF, 0xFF, 0xFF),
                band: RgbColor::new(0xF3, 0xF4, 0xF6),
                band_alt: RgbColor::new(0xFF, 0xFF, 0xFF),
            },
            Self::Dark => Palette {
                background: RgbColor::new(0x11, 0x18, 0x27),
                title: RgbColor::new(0xF9, 0xFA, 0xFB),
                text: RgbColor::new(0xE5, 0xE7, 0xEB),
                accent: RgbColor::new(0x60, 0xA5, 0xFA),
                on_accent: RgbColor::new(0x11, 0x18, 0x27),
                band: RgbColor::new(0x1F, 0x29, 0x37),
                band_alt: RgbColor::new(0x37, 0x41, 0x51),
            },
            Self::Ocean => Palette {
                background: RgbColor::new(0x0B, 0x39, 0x54),
                title: RgbColor::new(0xFF, 0xFF, 0xFF),
                text: RgbColor::new(0xE0, 0xF2, 0xFE),
                accent: RgbColor::new(0x38, 0xBD, 0xF8),
                on_accent: RgbColor::new(0x0B, 0x39, 0x54),
                band: RgbColor::new(0x0E, 0x4A, 0x6B),
                band_alt: RgbColor::new(0x13, 0x5A, 0x80),
            },
        }
    }
}

pub struct Pptx;

impl Kind for Pptx {
    const NAME: &'static str = "pptx";
    const SUMMARY: &'static str = "A PowerPoint deck (.pptx): title, bullet, two-column, table, image, chart and section slides with speaker notes and a colour theme.";
    const EXTENSIONS: &'static [&'static str] = &["pptx"];
    type Spec = Spec;

    fn make(spec: Spec, ctx: &Ctx<'_>) -> Result<Produced> {
        // rpptx stages every edit on a cloned model and recurses through
        // deep XML trees; its frames are large, so it gets a thread with a
        // stack of its own rather than whatever the caller's thread has.
        std::thread::scope(|scope| {
            std::thread::Builder::new()
                .name("pptx-build".into())
                .stack_size(BUILD_STACK_BYTES)
                .spawn_scoped(scope, || build(spec, ctx))
                .map_err(|error| {
                    ArtifactError::failed(format!("could not start the PowerPoint writer: {error}"))
                })?
                .join()
                .map_err(|_| ArtifactError::failed("the PowerPoint writer stopped unexpectedly"))?
        })
        .map(Produced::Bytes)
    }
}

fn engine(operation: &str, error: impl std::fmt::Display) -> ArtifactError {
    ArtifactError::failed(format!("PowerPoint writer could not {operation}: {error}"))
}

/// Removes characters XML 1.0 cannot carry (control characters other than
/// tab and line breaks), so a stray byte in model output cannot break the file.
fn clean(text: &str) -> String {
    text.chars()
        .filter(|&c| {
            !(c.is_control() && !matches!(c, '\t' | '\n' | '\r'))
                && !matches!(c, '\u{FFFE}' | '\u{FFFF}')
        })
        .collect::<String>()
        .replace("\r\n", "\n")
        .replace('\r', "\n")
}

/// Inline Markdown as runs, line breaks folded to spaces (runs cannot hold one).
fn runs(text: &str) -> Vec<Span> {
    doc::spans(&clean(text))
        .into_iter()
        .map(|span| Span {
            text: span.text.replace('\n', " "),
            ..span
        })
        .filter(|span| !span.text.is_empty())
        .collect()
}

fn solid(color: RgbColor) -> Fill {
    let mut fill = SolidFill::default();
    fill.color = Some(ColorChoice::srgb(color));
    Fill::Solid(fill)
}

fn build(spec: Spec, ctx: &Ctx<'_>) -> Result<Vec<u8>> {
    if spec.title.trim().is_empty() {
        return Err(ArtifactError::spec("title", "must not be empty"));
    }
    if spec.slides.is_empty() {
        return Err(ArtifactError::spec("slides", "needs at least one slide"));
    }
    if spec.slides.len() > MAX_SLIDES {
        return Err(ArtifactError::limit(format!(
            "more than {MAX_SLIDES} slides"
        )));
    }
    for (index, slide) in spec.slides.iter().enumerate() {
        validate(slide, index)?;
    }
    let palette = spec.theme.palette();
    let mut deck = Presentation::new().map_err(|e| engine("start a deck", e))?;
    let properties = CoreProperties {
        title: Some(clean(&spec.title)),
        creator: spec.author.as_deref().map(clean),
        created: Some("2000-01-01T00:00:00Z".into()),
        modified: Some("2000-01-01T00:00:00Z".into()),
        ..CoreProperties::default()
    };
    deck.set_core_properties(properties)
        .map_err(|e| engine("set the deck properties", e))?;
    let mut image_bytes = 0u64;
    for (index, slide) in spec.slides.iter().enumerate() {
        add_slide(&mut deck, index, slide, &palette, ctx, &mut image_bytes)?;
    }
    deck.to_bytes().map_err(|e| engine("write the deck", e))
}

fn validate(slide: &Slide, index: usize) -> Result<()> {
    let at = |field: &str| format!("slides[{index}].{field}");
    let unused = |present: bool, field: &str| -> Result<()> {
        if present {
            Err(ArtifactError::spec(
                at(field),
                format!("is not used by the {:?} layout", slide.layout).to_lowercase(),
            ))
        } else {
            Ok(())
        }
    };
    let layout = slide.layout;
    unused(
        slide.subtitle.is_some() && !matches!(layout, Layout::Title | Layout::Section),
        "subtitle",
    )?;
    unused(
        !slide.bullets.is_empty() && layout != Layout::Bullets,
        "bullets",
    )?;
    unused(
        (!slide.left.is_empty() || !slide.right.is_empty()) && layout != Layout::TwoColumn,
        "left",
    )?;
    unused(slide.table.is_some() && layout != Layout::Table, "table")?;
    unused(
        (slide.image.is_some() || slide.caption.is_some()) && layout != Layout::Image,
        "image",
    )?;
    unused(slide.chart.is_some() && layout != Layout::Chart, "chart")?;
    let has_title = slide.title.as_deref().is_some_and(|t| !t.trim().is_empty());
    match layout {
        Layout::Title | Layout::Section if !has_title => Err(ArtifactError::spec(
            at("title"),
            "is required on this layout",
        )),
        Layout::Bullets => check_bullets(&slide.bullets, &at("bullets")),
        Layout::TwoColumn => {
            check_bullets(&slide.left, &at("left"))?;
            check_bullets(&slide.right, &at("right"))
        }
        Layout::Table => {
            let table = slide
                .table
                .as_ref()
                .ok_or_else(|| ArtifactError::spec(at("table"), "is required on a table slide"))?;
            let columns = table_columns(table);
            let rows = table.rows.len() + usize::from(!table.header.is_empty());
            if rows == 0 {
                return Err(ArtifactError::spec(at("table.rows"), "the table is empty"));
            }
            if rows > MAX_TABLE_ROWS || columns > MAX_TABLE_COLUMNS {
                return Err(ArtifactError::limit(format!(
                    "{} has {rows} rows and {columns} columns; a slide holds at most {MAX_TABLE_ROWS} rows and {MAX_TABLE_COLUMNS} columns (split it across slides)",
                    at("table")
                )));
            }
            Ok(())
        }
        Layout::Image if slide.image.is_none() => Err(ArtifactError::spec(
            at("image"),
            "is required on an image slide",
        )),
        Layout::Chart => {
            let chart = slide
                .chart
                .as_ref()
                .ok_or_else(|| ArtifactError::spec(at("chart"), "is required on a chart slide"))?;
            check_chart(chart, &at("chart"))
        }
        _ => Ok(()),
    }
}

fn check_bullets(items: &[ListItem], at: &str) -> Result<()> {
    fn walk(items: &[ListItem], depth: usize, count: &mut usize, at: &str) -> Result<()> {
        if depth > MAX_BULLET_DEPTH {
            return Err(ArtifactError::limit(format!(
                "{at} nests deeper than {MAX_BULLET_DEPTH} levels"
            )));
        }
        for item in items {
            *count += 1;
            walk(item.children(), depth + 1, count, at)?;
        }
        Ok(())
    }
    let mut count = 0;
    walk(items, 1, &mut count, at)?;
    if count > MAX_BULLETS {
        return Err(ArtifactError::limit(format!(
            "{at} has {count} lines; a slide holds at most {MAX_BULLETS}"
        )));
    }
    Ok(())
}

fn check_chart(chart: &ChartSpec, at: &str) -> Result<()> {
    if chart.categories.is_empty() || chart.categories.len() > MAX_CHART_CATEGORIES {
        return Err(ArtifactError::spec(
            format!("{at}.categories"),
            format!("needs 1 to {MAX_CHART_CATEGORIES} categories"),
        ));
    }
    if chart.series.is_empty() || chart.series.len() > MAX_CHART_SERIES {
        return Err(ArtifactError::spec(
            format!("{at}.series"),
            format!("needs 1 to {MAX_CHART_SERIES} series"),
        ));
    }
    for (index, series) in chart.series.iter().enumerate() {
        if series.values.len() != chart.categories.len() {
            return Err(ArtifactError::spec(
                format!("{at}.series[{index}].values"),
                format!(
                    "has {} values for {} categories",
                    series.values.len(),
                    chart.categories.len()
                ),
            ));
        }
        if series.values.iter().any(|v| !v.is_finite()) {
            return Err(ArtifactError::spec(
                format!("{at}.series[{index}].values"),
                "every value must be a finite number",
            ));
        }
        if chart.kind == ChartType::Pie && series.values.iter().any(|v| *v < 0.0) {
            return Err(ArtifactError::spec(
                format!("{at}.series[{index}].values"),
                "a pie chart cannot show negative values",
            ));
        }
    }
    Ok(())
}

fn table_columns(table: &TableSpec) -> usize {
    table
        .rows
        .iter()
        .map(Vec::len)
        .chain(std::iter::once(table.header.len()))
        .max()
        .unwrap_or(0)
        .max(1)
}

fn add_slide(
    deck: &mut Presentation,
    index: usize,
    slide: &Slide,
    palette: &Palette,
    ctx: &Ctx<'_>,
    image_bytes: &mut u64,
) -> Result<()> {
    let has_title = slide.title.as_deref().is_some_and(|t| !t.trim().is_empty());
    let layout = match slide.layout {
        Layout::Title => LAYOUT_TITLE,
        Layout::Bullets => LAYOUT_CONTENT,
        Layout::TwoColumn => LAYOUT_TWO_CONTENT,
        Layout::Section => LAYOUT_SECTION,
        Layout::Table | Layout::Image | Layout::Chart if has_title => LAYOUT_TITLE_ONLY,
        Layout::Table | Layout::Image | Layout::Chart => LAYOUT_BLANK,
    };
    deck.add_slide(layout)
        .map_err(|e| engine("add a slide", e))?;
    deck.slide_mut(index)
        .ok_or_else(|| engine("find the new slide", "missing"))?
        .set_background(solid(palette.background))
        .map_err(|e| engine("set the background", e))?;
    if let Some(title) = slide.title.as_deref().filter(|t| !t.trim().is_empty()) {
        let size = matches!(slide.layout, Layout::Title).then_some(4400);
        let plain = vec![Span {
            text: doc::plain(&clean(title)).replace('\n', " "),
            ..Span::default()
        }];
        fill_placeholder(
            deck,
            index,
            Target::Title,
            &[(0, plain)],
            palette.title,
            size,
            true,
        )?;
    }
    match slide.layout {
        Layout::Title | Layout::Section => {
            if let Some(subtitle) = slide.subtitle.as_deref() {
                let target = if slide.layout == Layout::Title {
                    Target::Subtitle
                } else {
                    Target::Body(1)
                };
                fill_placeholder(
                    deck,
                    index,
                    target,
                    &[(0, runs(subtitle))],
                    palette.text,
                    None,
                    false,
                )?;
            }
        }
        Layout::Bullets => {
            let lines = flatten(&slide.bullets);
            fill_placeholder(
                deck,
                index,
                Target::Body(1),
                &lines,
                palette.text,
                None,
                false,
            )?;
        }
        Layout::TwoColumn => {
            fill_placeholder(
                deck,
                index,
                Target::Body(1),
                &flatten(&slide.left),
                palette.text,
                None,
                false,
            )?;
            fill_placeholder(
                deck,
                index,
                Target::Body(2),
                &flatten(&slide.right),
                palette.text,
                None,
                false,
            )?;
        }
        Layout::Table => {
            if let Some(table) = &slide.table {
                add_table(deck, index, table, palette, has_title)?;
            }
        }
        Layout::Image => {
            if let Some(path) = &slide.image {
                add_image(
                    deck,
                    index,
                    slide,
                    path,
                    palette,
                    ctx,
                    has_title,
                    image_bytes,
                )?;
            }
        }
        Layout::Chart => {
            if let Some(chart) = &slide.chart {
                add_chart(deck, index, chart, palette, has_title)?;
            }
        }
    }
    if let Some(notes) = slide.notes.as_deref().filter(|n| !n.trim().is_empty()) {
        deck.set_notes_text(index, &clean(notes))
            .map_err(|e| engine("write the speaker notes", e))?;
    }
    Ok(())
}

/// Bullet lines in order, with their nesting level.
fn flatten(items: &[ListItem]) -> Vec<(u8, Vec<Span>)> {
    fn walk(items: &[ListItem], level: u8, out: &mut Vec<(u8, Vec<Span>)>) {
        for item in items {
            out.push((level, runs(item.text())));
            walk(item.children(), level.saturating_add(1), out);
        }
    }
    let mut out = Vec::new();
    walk(items, 0, &mut out);
    out
}

/// Which placeholder of the layout to fill.
#[derive(Clone, Copy)]
enum Target {
    Title,
    Subtitle,
    /// A body or content placeholder by its OOXML `idx`.
    Body(u32),
}

fn placeholder_index(deck: &Presentation, slide: usize, target: Target) -> Option<usize> {
    let slide = deck.slide(slide)?;
    slide.shapes().enumerate().find_map(|(position, shape)| {
        let kind = shape.placeholder_type();
        let hit = match target {
            Target::Title => matches!(kind, Some("title" | "ctrTitle")),
            Target::Subtitle => kind == Some("subTitle"),
            Target::Body(idx) => {
                shape.placeholder_idx() == Some(idx) && matches!(kind, None | Some("body" | "obj"))
            }
        };
        hit.then_some(position)
    })
}

/// Replaces a placeholder's text with styled lines.
fn fill_placeholder(
    deck: &mut Presentation,
    slide: usize,
    target: Target,
    lines: &[(u8, Vec<Span>)],
    color: RgbColor,
    size: Option<i32>,
    bold: bool,
) -> Result<()> {
    let position = placeholder_index(deck, slide, target)
        .ok_or_else(|| engine("find a text placeholder", "the layout has none"))?;
    let mut slide_mut = deck
        .slide_mut(slide)
        .ok_or_else(|| engine("find the slide", "missing"))?;
    let mut shape = slide_mut
        .shape_mut(position)
        .ok_or_else(|| engine("find the placeholder", "missing"))?;
    shape
        .set_text("")
        .map_err(|e| engine("clear a placeholder", e))?;
    let mut frame = shape
        .text_frame()
        .ok_or_else(|| engine("open a text frame", "missing"))?;
    write_lines(&mut frame, lines, color, size, bold)
}

fn write_lines(
    frame: &mut rpptx::TextFrame<'_>,
    lines: &[(u8, Vec<Span>)],
    color: RgbColor,
    size: Option<i32>,
    bold: bool,
) -> Result<()> {
    for (number, (level, spans)) in lines.iter().enumerate() {
        let mut paragraph = if number == 0 {
            match frame.paragraph_mut(0) {
                Some(paragraph) => paragraph,
                None => frame.add_paragraph(),
            }
        } else {
            frame.add_paragraph()
        };
        if *level > 0 {
            paragraph.set_level(*level);
        }
        for span in spans {
            let mut run = paragraph
                .try_add_run(&span.text)
                .map_err(|e| engine("add text", e))?;
            let mut properties = run.properties().cloned().unwrap_or_default();
            properties.fill = Some(solid(color));
            properties.font_size = size;
            if span.bold || bold {
                properties.bold = Some(true);
            }
            if span.italic {
                properties.italic = Some(true);
            }
            if span.strike {
                properties.strike = Some(TextStrike::Single);
            }
            if span.code {
                properties.latin =
                    Some(TextFont::new(CODE_FONT).map_err(|e| engine("set a font", e))?);
            }
            run.set_properties(properties);
        }
    }
    Ok(())
}

fn area(has_title: bool) -> (f64, f64, f64, f64) {
    if has_title {
        (AREA_LEFT, AREA_TOP, AREA_WIDTH, AREA_HEIGHT)
    } else {
        (AREA_LEFT, 0.6, AREA_WIDTH, AREA_HEIGHT + AREA_TOP - 0.6)
    }
}

fn add_table(
    deck: &mut Presentation,
    index: usize,
    table: &TableSpec,
    palette: &Palette,
    has_title: bool,
) -> Result<()> {
    let columns = table_columns(table);
    let mut rows: Vec<(bool, &[String])> = Vec::new();
    if !table.header.is_empty() {
        rows.push((true, &table.header));
    }
    rows.extend(table.rows.iter().map(|row| (false, row.as_slice())));
    let (left, top, width, height) = area(has_title);
    // Rows of about 0.45 inch, shrunk to fit when there are many.
    let row_height = (height / rows.len() as f64).min(0.45);
    let font_size = if rows.len() > 15 || columns > 8 {
        1400
    } else {
        1800
    };
    let mut slide = deck
        .slide_mut(index)
        .ok_or_else(|| engine("find the slide", "missing"))?;
    let mut shape = slide
        .add_table(
            rows.len(),
            columns,
            Emu::from_inches(left),
            Emu::from_inches(top),
            Emu::from_inches(width),
            Emu::from_inches(row_height * rows.len() as f64),
        )
        .map_err(|e| engine("add a table", e))?;
    let mut grid = shape
        .table_mut()
        .ok_or_else(|| engine("open the table", "missing"))?;
    for (row_index, (is_header, cells)) in rows.iter().enumerate() {
        let (fill, color) = if *is_header {
            (palette.accent, palette.on_accent)
        } else if row_index % 2 == 0 {
            (palette.band, palette.text)
        } else {
            (palette.band_alt, palette.text)
        };
        for column in 0..columns {
            let text = cells.get(column).map(String::as_str).unwrap_or("");
            let mut cell = grid
                .cell_mut(row_index, column)
                .ok_or_else(|| engine("open a table cell", "missing"))?;
            cell.set_fill(Some(solid(fill)));
            cell.set_text("");
            let mut frame = cell.text_frame();
            write_lines(
                &mut frame,
                &[(0, runs(text))],
                color,
                Some(font_size),
                *is_header,
            )?;
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn add_image(
    deck: &mut Presentation,
    index: usize,
    slide: &Slide,
    path: &str,
    palette: &Palette,
    ctx: &Ctx<'_>,
    has_title: bool,
    image_bytes: &mut u64,
) -> Result<()> {
    let field = format!("slides[{index}].image");
    let extension = std::path::Path::new(path)
        .extension()
        .and_then(|e| e.to_str())
        .map(str::to_ascii_lowercase)
        .unwrap_or_default();
    if !matches!(extension.as_str(), "png" | "jpg" | "jpeg" | "gif" | "webp") {
        return Err(ArtifactError::spec(
            field,
            "the image must be a .png, .jpg, .jpeg, .gif or .webp file",
        ));
    }
    let real = ctx.root.input(path)?;
    limits::check_size(&real, limits::MAX_INPUT_BYTES, path)?;
    let mut bytes =
        std::fs::read(&real).map_err(|error| ArtifactError::path(path, error.to_string()))?;
    let (pixels_wide, pixels_high) = pdf::check_raster(&bytes, path)?;
    let mut name = format!("image{index}.{extension}");
    // The part's name and content type come from the extension, so the
    // bytes must be that format. PowerPoint does not read WebP everywhere,
    // and a file whose bytes are another format than its name says (a JPEG
    // saved as .png) would be stored mislabelled: both become PNG.
    let sniffed = image::guess_format(&bytes).ok();
    let named = image::ImageFormat::from_extension(&extension);
    if extension == "webp" || sniffed != named {
        let decoded = image::load_from_memory(&bytes)
            .map_err(|error| ArtifactError::path(path, format!("not a readable image: {error}")))?;
        let mut png = Vec::new();
        decoded
            .write_to(&mut std::io::Cursor::new(&mut png), image::ImageFormat::Png)
            .map_err(|error| ArtifactError::failed(format!("could not convert {path}: {error}")))?;
        bytes = png;
        name = format!("image{index}.png");
    }
    // Counted as stored: a WebP photo can be ten times larger as PNG.
    *image_bytes += bytes.len() as u64;
    if *image_bytes > MAX_TOTAL_IMAGE_BYTES {
        return Err(ArtifactError::limit(format!(
            "the images add up to more than {MAX_TOTAL_IMAGE_BYTES} bytes once stored in the deck"
        )));
    }
    let (left, top, width, mut height) = area(has_title);
    let caption = slide.caption.as_deref().map(runs).filter(|r| !r.is_empty());
    if caption.is_some() {
        height -= CAPTION_HEIGHT;
    }
    // Fit inside the area, keep the aspect ratio, centre horizontally.
    let aspect = f64::from(pixels_wide.max(1)) / f64::from(pixels_high.max(1));
    let (fit_width, fit_height) = if width / height > aspect {
        (height * aspect, height)
    } else {
        (width, width / aspect)
    };
    let x = left + (width - fit_width) / 2.0;
    deck.add_picture(
        index,
        &bytes,
        &name,
        Emu::from_inches(x),
        Emu::from_inches(top),
        Some(Emu::from_inches(fit_width)),
        Some(Emu::from_inches(fit_height)),
    )
    .map_err(|e| engine("add the picture", e))?;
    if let Some(caption) = caption {
        let mut slide_mut = deck
            .slide_mut(index)
            .ok_or_else(|| engine("find the slide", "missing"))?;
        let mut shape = slide_mut
            .add_textbox(
                Emu::from_inches(left),
                Emu::from_inches(top + fit_height + 0.1),
                Emu::from_inches(width),
                Emu::from_inches(CAPTION_HEIGHT - 0.1),
            )
            .map_err(|e| engine("add the caption", e))?;
        shape
            .set_text("")
            .map_err(|e| engine("clear the caption", e))?;
        let mut frame = shape
            .text_frame()
            .ok_or_else(|| engine("open the caption", "missing"))?;
        write_lines(&mut frame, &[(0, caption)], palette.text, Some(1400), false)?;
    }
    Ok(())
}

fn add_chart(
    deck: &mut Presentation,
    index: usize,
    chart: &ChartSpec,
    palette: &Palette,
    has_title: bool,
) -> Result<()> {
    let kind = match chart.kind {
        ChartType::Bar => ChartKind::Bar,
        ChartType::Line => ChartKind::Line,
        ChartType::Pie => ChartKind::Pie,
    };
    let series_count = if chart.kind == ChartType::Pie {
        1
    } else {
        chart.series.len()
    };
    let data = ChartData {
        categories: chart.categories.iter().map(|c| clean(c)).collect(),
        series: chart
            .series
            .iter()
            .take(series_count)
            .map(|s| ChartSeries::new(clean(&s.name), s.values.clone()))
            .collect(),
        number_format: None,
        category_axis_title: None,
        value_axis_title: None,
        palette: SERIES_COLORS
            .iter()
            .map(|&(r, g, b)| RgbColor::new(r, g, b))
            .collect(),
        x_log_base: None,
        y_log_base: None,
        crosses_x_axis: None,
        rounded_corners: None,
        axis_title_font: Some(chart_font(palette.text)),
        tick_label_font: Some(chart_font(palette.text)),
        legend_font: Some(chart_font(palette.text)),
        legend_position: None,
    };
    let (left, top, width, height) = area(has_title);
    deck.add_chart(
        index,
        kind,
        Emu::from_inches(left),
        Emu::from_inches(top),
        Emu::from_inches(width),
        Emu::from_inches(height),
        &data,
    )
    .map_err(|e| engine("add the chart", e))?;
    Ok(())
}

fn chart_font(color: RgbColor) -> ChartFont {
    ChartFont {
        name: None,
        size_pt: Some(CHART_FONT_PT),
        color: Some(color),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::paths::Root;
    use std::io::Read;

    fn make_in(spec: serde_json::Value, dir: &std::path::Path) -> Result<Vec<u8>> {
        let root = Root::new(dir).unwrap();
        let spec: Spec = crate::kind::parse_spec(spec)?;
        let output = root.output("deck.pptx", &["pptx"]).unwrap();
        let ctx = Ctx {
            root: &root,
            output: &output,
            extension: "pptx",
        };
        match Pptx::make(spec, &ctx)? {
            Produced::Bytes(bytes) => Ok(bytes),
            Produced::TempFile(_) => panic!("pptx writes bytes"),
        }
    }

    fn make(spec: serde_json::Value) -> Result<Vec<u8>> {
        let dir = tempfile::tempdir().unwrap();
        make_in(spec, dir.path())
    }

    fn entry_names(bytes: &[u8]) -> Vec<String> {
        let archive = zip::ZipArchive::new(std::io::Cursor::new(bytes)).unwrap();
        archive
            .file_names()
            .filter_map(|name| name.ok().map(|n| n.into_owned()))
            .collect()
    }

    /// Text of each slide part, read straight from the zip with an XML parser
    /// independent of the writer.
    fn slide_texts(bytes: &[u8]) -> Vec<String> {
        let mut archive = zip::ZipArchive::new(std::io::Cursor::new(bytes)).unwrap();
        let mut names: Vec<String> = entry_names(bytes)
            .into_iter()
            .filter(|n| n.starts_with("ppt/slides/slide") && n.ends_with(".xml"))
            .collect();
        names.sort_by_key(|n| {
            n.trim_start_matches("ppt/slides/slide")
                .trim_end_matches(".xml")
                .parse::<u32>()
                .unwrap_or(0)
        });
        assert!(Presentation::from_bytes(bytes).is_ok());
        names
            .iter()
            .map(|name| {
                let mut xml = String::new();
                archive
                    .by_name(name)
                    .unwrap()
                    .read_to_string(&mut xml)
                    .unwrap();
                text_of(&xml)
            })
            .collect()
    }

    /// Concatenated `<a:t>` text, entities decoded.
    fn text_of(xml: &str) -> String {
        // Runs join within a paragraph; each paragraph ends a line. `<a:t>`
        // may carry `xml:space="preserve"`.
        let mut out = String::new();
        let mut rest = xml;
        loop {
            let run = rest
                .find("<a:t>")
                .into_iter()
                .chain(rest.find("<a:t "))
                .min();
            let paragraph_end = rest.find("</a:p>");
            match (run, paragraph_end) {
                (Some(r), Some(p)) if p < r => {
                    out.push('\n');
                    rest = &rest[p + 6..];
                }
                (Some(r), _) => {
                    let open_end = rest[r..].find('>').unwrap() + r + 1;
                    let close = rest[open_end..].find("</a:t>").unwrap() + open_end;
                    out.push_str(
                        &rest[open_end..close]
                            .replace("&lt;", "<")
                            .replace("&gt;", ">")
                            .replace("&quot;", "\"")
                            .replace("&apos;", "'")
                            .replace("&amp;", "&"),
                    );
                    rest = &rest[close + 6..];
                }
                (None, Some(p)) => {
                    out.push('\n');
                    rest = &rest[p + 6..];
                }
                (None, None) => break,
            }
        }
        out
    }

    fn full_deck() -> serde_json::Value {
        serde_json::json!({
            "title": "Quarterly review",
            "author": "Ada",
            "theme": "dark",
            "slides": [
                { "layout": "title", "title": "Q4 review", "subtitle": "Prepared for the **board**" },
                { "title": "Highlights", "bullets": ["Revenue up **12%**", { "text": "Regions", "items": ["EMEA", "APAC"] }], "notes": "Mention the APAC launch" },
                { "layout": "two_column", "title": "Compare", "left": ["Before"], "right": ["After"] },
                { "layout": "table", "title": "Stock", "table": { "header": ["Item", "Qty"], "rows": [["Widget", "3"], ["Gadget"]] } },
                { "layout": "chart", "title": "Sales", "chart": { "kind": "bar", "categories": ["Q1", "Q2"], "series": [{ "name": "2026", "values": [1.5, 2] }] } },
                { "layout": "section", "title": "Appendix" },
            ]
        })
    }

    #[test]
    fn a_full_deck_reopens_with_every_slide_and_its_text() {
        let bytes = make(full_deck()).unwrap();
        let deck = Presentation::from_bytes(&bytes).unwrap();
        assert_eq!(deck.slides().len(), 6);
        let texts = slide_texts(&bytes);
        assert_eq!(texts.len(), 6);
        assert!(
            texts[0].contains("Q4 review") && texts[0].contains("board"),
            "{}",
            texts[0]
        );
        for needle in ["Highlights", "Revenue up 12%", "Regions", "EMEA", "APAC"] {
            assert!(texts[1].contains(needle), "{needle}: {}", texts[1]);
        }
        assert!(texts[2].contains("Before") && texts[2].contains("After"));
        for needle in ["Item", "Qty", "Widget", "3", "Gadget"] {
            assert!(texts[3].contains(needle), "{needle}: {}", texts[3]);
        }
        assert!(texts[5].contains("Appendix"));
        let notes = deck.slide(1).unwrap().notes_text();
        assert_eq!(
            notes.as_deref().map(str::trim),
            Some("Mention the APAC launch")
        );
        assert_eq!(
            deck.core_properties().and_then(|p| p.title.as_deref()),
            Some("Quarterly review")
        );
        // The chart is an editable chart part with its workbook.
        let names = entry_names(&bytes);
        assert!(names.iter().any(|n| n.starts_with("ppt/charts/chart")));
        assert!(names.iter().any(|n| n.starts_with("ppt/embeddings/")));
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("deck.pptx");
        std::fs::write(&file, &bytes).unwrap();
        let issues = rpptx::validate_presentation_file(&file).unwrap();
        assert!(issues.is_empty(), "{issues:?}");
    }

    #[test]
    fn bold_runs_are_styled_and_literal_text_is_kept() {
        let bytes = make(serde_json::json!({
            "title": "T",
            "slides": [{ "title": "snake_case_name & <b>x</b>", "bullets": [
                "Revenue **up** snake_case_name a_b_c 2*3*4",
                "run <script>alert(1)</script> &amp; \"q\" #import $x$ </p:txBody>",
            ]}]
        }))
        .unwrap();
        let texts = slide_texts(&bytes);
        assert!(
            texts[0].contains("snake_case_name & <b>x</b>"),
            "{}",
            texts[0]
        );
        // Inline Markdown applies (`*3*` is italic), underscores inside words stay.
        assert!(
            texts[0].contains("Revenue up snake_case_name a_b_c 234"),
            "{}",
            texts[0]
        );
        assert!(
            texts[0].contains("run <script>alert(1)</script> & \"q\" #import $x$ </p:txBody>"),
            "{}",
            texts[0]
        );
        let mut archive = zip::ZipArchive::new(std::io::Cursor::new(&bytes)).unwrap();
        let mut xml = String::new();
        archive
            .by_name("ppt/slides/slide1.xml")
            .unwrap()
            .read_to_string(&mut xml)
            .unwrap();
        assert!(!xml.contains("<script>"), "raw markup leaked into the XML");
        assert!(xml.contains(r#"b="1""#), "no bold run: {xml}");
        assert!(xml.contains(r#"i="1""#), "no italic run: {xml}");
    }

    #[test]
    fn images_are_fitted_and_webp_is_stored_as_png() {
        let dir = tempfile::tempdir().unwrap();
        image::RgbImage::from_pixel(400, 100, image::Rgb([10, 20, 30]))
            .save_with_format(dir.path().join("wide.png"), image::ImageFormat::Png)
            .unwrap();
        image::RgbaImage::from_pixel(50, 50, image::Rgba([10, 20, 30, 255]))
            .save_with_format(dir.path().join("square.webp"), image::ImageFormat::WebP)
            .unwrap();
        let bytes = make_in(
            serde_json::json!({ "title": "T", "slides": [
                { "layout": "image", "title": "Wide", "image": "wide.png", "caption": "A *wide* picture" },
                { "layout": "image", "image": "square.webp" },
            ]}),
            dir.path(),
        )
        .unwrap();
        let media: Vec<String> = entry_names(&bytes)
            .into_iter()
            .filter(|n| n.starts_with("ppt/media/"))
            .collect();
        assert_eq!(media.len(), 2, "{media:?}");
        assert!(media.iter().all(|n| n.ends_with(".png")), "{media:?}");
        let texts = slide_texts(&bytes);
        assert!(texts[0].contains("A wide picture"), "{}", texts[0]);
    }

    #[test]
    fn a_picture_named_for_another_format_is_stored_as_png() {
        let dir = tempfile::tempdir().unwrap();
        // JPEG bytes under a .png name.
        image::RgbImage::from_pixel(40, 30, image::Rgb([200, 20, 30]))
            .save_with_format(dir.path().join("photo.png"), image::ImageFormat::Jpeg)
            .unwrap();
        let bytes = make_in(
            serde_json::json!({ "title": "T", "slides": [
                { "layout": "image", "image": "photo.png" },
            ]}),
            dir.path(),
        )
        .unwrap();
        let name = entry_names(&bytes)
            .into_iter()
            .find(|n| n.starts_with("ppt/media/"))
            .unwrap();
        let mut archive = zip::ZipArchive::new(std::io::Cursor::new(bytes)).unwrap();
        let mut stored = Vec::new();
        std::io::Read::read_to_end(&mut archive.by_name(&name).unwrap(), &mut stored).unwrap();
        assert!(name.ends_with(".png"), "{name}");
        assert_eq!(
            image::guess_format(&stored).unwrap(),
            image::ImageFormat::Png
        );
    }

    #[test]
    fn output_is_deterministic() {
        assert_eq!(make(full_deck()).unwrap(), make(full_deck()).unwrap());
    }

    #[test]
    fn bad_slides_are_refused_with_their_field() {
        let cases = [
            (serde_json::json!({ "title": "T", "slides": [] }), "slides"),
            (
                serde_json::json!({ "title": " ", "slides": [{ "title": "x" }] }),
                "title",
            ),
            (
                serde_json::json!({ "title": "T", "slides": [{ "layout": "table", "title": "x" }] }),
                "slides[0].table",
            ),
            (
                serde_json::json!({ "title": "T", "slides": [{ "layout": "title" }] }),
                "slides[0].title",
            ),
            (
                serde_json::json!({ "title": "T", "slides": [{ "layout": "table", "bullets": ["a"], "table": { "rows": [["a"]] } }] }),
                "slides[0].bullets",
            ),
            (
                serde_json::json!({ "title": "T", "slides": [{ "layout": "chart", "chart": { "categories": ["a", "b"], "series": [{ "name": "s", "values": [1] }] } }] }),
                "slides[0].chart.series[0].values",
            ),
            (
                serde_json::json!({ "title": "T", "slides": [{ "layout": "image", "image": "../x.png" }] }),
                "../x.png",
            ),
            (
                serde_json::json!({ "title": "T", "slides": [{ "layout": "image", "image": "x.svg" }] }),
                "slides[0].image",
            ),
            (
                serde_json::json!({ "title": "T", "slides": [{ "layout": "pie" }] }),
                "slides[0].layout",
            ),
            (
                serde_json::json!({ "title": "T", "slides": [{ "title": "x", "colour": "red" }] }),
                "colour",
            ),
        ];
        for (spec, field) in cases {
            let error = make(spec.clone()).unwrap_err();
            assert!(error.to_string().contains(field), "{spec}: {error}");
        }
        let rows: Vec<Vec<String>> = (0..40).map(|i| vec![i.to_string()]).collect();
        let error = make(serde_json::json!({ "title": "T", "slides": [{ "layout": "table", "table": { "rows": rows } }] }))
            .unwrap_err();
        assert!(matches!(error, ArtifactError::Limit { .. }), "{error}");
    }

    #[test]
    fn control_characters_cannot_break_the_xml() {
        let bytes = make(serde_json::json!({
            "title": "T\u{0001}",
            "slides": [{ "title": "a\u{0008}b", "bullets": ["c\u{000B}d"], "notes": "n\u{0000}o" }]
        }))
        .unwrap();
        let texts = slide_texts(&bytes);
        assert!(
            texts[0].contains("ab") && texts[0].contains("cd"),
            "{}",
            texts[0]
        );
    }
}
