//! `html`: one self-contained HTML file, an article page or a dashboard,
//! from the shared document model ([`crate::doc`]).
//!
//! Everything the page needs is inside the file: inline CSS (light and dark
//! through `prefers-color-scheme`, print-friendly), charts as inline SVG
//! (the `chart` kind's renderer), and images as `data:` URIs. There is no
//! `<script>`, and a Content-Security-Policy meta tag forbids loading
//! anything, so the page cannot run code or reach the network even if a
//! string slipped through. Every spec string goes through maud, which
//! escapes it; links keep only `http`, `https` and `mailto` targets.

use maud::{DOCTYPE, Html, html};
use schemars::JsonSchema;
use serde::Deserialize;

use crate::doc::{self, Block, ListItem, Span};
use crate::error::{ArtifactError, Result};
use crate::kind::{Ctx, Kind, Produced};
use crate::kinds::chart;
use crate::limits;
use crate::render;

/// Most KPI cards on a dashboard.
pub const MAX_CARDS: usize = 100;
/// Most charts on one page.
pub const MAX_CHARTS: usize = 50;
/// Largest single embedded image, in bytes.
pub const MAX_IMAGE_BYTES: u64 = 25 * 1024 * 1024;
/// Most image bytes embedded in one page.
pub const MAX_TOTAL_IMAGE_BYTES: u64 = 100 * 1024 * 1024;
/// Most columns in the dashboard's chart grid.
pub const MAX_COLUMNS: u8 = 4;
/// Default columns in the dashboard's chart grid.
pub const DEFAULT_COLUMNS: u8 = 2;
/// Longest `lang` value (a BCP 47 tag).
pub const MAX_LANG_CHARS: usize = 35;
/// How far into a file an SVG's `<svg` tag is looked for.
pub const SVG_SNIFF_BYTES: usize = 4096;

/// The page's policy: nothing may load except inline styles and `data:`
/// images.
pub const CSP: &str = "default-src 'none'; img-src data:; style-src 'unsafe-inline'";

#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Spec {
    /// "page" (default): an article, the blocks top to bottom.
    /// "dashboard": KPI `cards` and a grid of `charts` above the blocks.
    #[serde(default)]
    pub layout: Layout,
    /// Page title, shown at the top and in the browser tab.
    #[serde(default)]
    pub title: Option<String>,
    /// Line under the title.
    #[serde(default)]
    pub subtitle: Option<String>,
    /// Author, shown under the title and stored in the page's metadata.
    #[serde(default)]
    pub author: Option<String>,
    /// Date shown under the title, as written (for example "18 December 2026").
    #[serde(default)]
    pub date: Option<String>,
    /// Language of the text as a BCP 47 tag ("en", "fr", "ar", "zh-Hans").
    #[serde(default)]
    pub lang: Option<String>,
    /// "auto" (default) follows the reader's light or dark setting;
    /// "light" or "dark" fixes it.
    #[serde(default)]
    pub theme: PageTheme,
    /// The content, top to bottom: the same blocks as the pdf, docx and
    /// markdown kinds (heading, paragraph, list, table, image, quote, code,
    /// divider, page_break, markdown). Text accepts inline Markdown.
    #[serde(default)]
    pub blocks: Vec<Block>,
    /// Dashboard only: KPI tiles shown in a row at the top.
    #[serde(default)]
    pub cards: Vec<Card>,
    /// Dashboard only: charts, each exactly the spec of the `chart` kind
    /// (type, labels, series, title, ...), drawn inline as SVG.
    #[serde(default)]
    pub charts: Vec<chart::Spec>,
    /// Dashboard only: columns of the chart grid, 1 to 4 (default 2); it
    /// collapses to one column on narrow screens.
    #[serde(default)]
    pub columns: Option<u8>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum Layout {
    #[default]
    Page,
    Dashboard,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum PageTheme {
    #[default]
    Auto,
    Light,
    Dark,
}

/// One KPI tile.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Card {
    /// What is measured, for example "Revenue".
    pub label: String,
    /// The figure: a number (shown with thousands separators) or text such
    /// as "$1.2M" or "98.5%".
    pub value: Scalar,
    /// Change against a previous period: a number (+ and − are added) or
    /// text such as "+12%". Up is shown green and down red, unless
    /// `lower_is_better`.
    #[serde(default)]
    pub delta: Option<Scalar>,
    /// Small text under the value, for example "vs last quarter".
    #[serde(default)]
    pub note: Option<String>,
    /// True when a fall is good news (costs, latency, churn).
    #[serde(default)]
    pub lower_is_better: bool,
}

/// A number or a piece of text.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(untagged)]
pub enum Scalar {
    Number(f64),
    Text(String),
}

pub struct HtmlPage;

impl Kind for HtmlPage {
    const NAME: &'static str = "html";
    const SUMMARY: &'static str = "A self-contained .html page (article) or dashboard (KPI cards + charts) from document blocks; no scripts, no external files.";
    const EXTENSIONS: &'static [&'static str] = &["html", "htm"];
    type Spec = Spec;

    fn make(spec: Spec, ctx: &Ctx<'_>) -> Result<Produced> {
        Ok(Produced::Bytes(render_page(spec, ctx.root)?.into_bytes()))
    }
}

/// Puts `prefix` in front of the field of a spec error, so an error inside
/// `charts[2]` names `charts[2].series`.
fn prefixed(error: ArtifactError, prefix: &str) -> ArtifactError {
    match error {
        ArtifactError::Spec { field, message } => {
            let field = if field.is_empty() {
                prefix.to_string()
            } else {
                format!("{prefix}.{field}")
            };
            ArtifactError::Spec { field, message }
        }
        other => other,
    }
}

fn validate(spec: &Spec) -> Result<()> {
    if spec.layout == Layout::Page {
        for (field, used) in [
            ("cards", !spec.cards.is_empty()),
            ("charts", !spec.charts.is_empty()),
            ("columns", spec.columns.is_some()),
        ] {
            if used {
                return Err(ArtifactError::spec(
                    field,
                    "is only used with \"layout\": \"dashboard\"",
                ));
            }
        }
    }
    if spec.cards.len() > MAX_CARDS {
        return Err(ArtifactError::limit(format!("more than {MAX_CARDS} cards")));
    }
    if spec.charts.len() > MAX_CHARTS {
        return Err(ArtifactError::limit(format!(
            "more than {MAX_CHARTS} charts"
        )));
    }
    if let Some(columns) = spec.columns
        && !(1..=MAX_COLUMNS).contains(&columns)
    {
        return Err(ArtifactError::spec(
            "columns",
            format!("must be 1 to {MAX_COLUMNS}"),
        ));
    }
    if let Some(lang) = &spec.lang {
        let valid = !lang.is_empty()
            && lang.chars().count() <= MAX_LANG_CHARS
            && lang.chars().all(|c| c.is_ascii_alphanumeric() || c == '-');
        if !valid {
            return Err(ArtifactError::spec(
                "lang",
                "must be a language tag such as \"en\" or \"pt-BR\"",
            ));
        }
    }
    for (index, card) in spec.cards.iter().enumerate() {
        let numbers = [Some(&card.value), card.delta.as_ref()];
        if numbers
            .into_iter()
            .flatten()
            .any(|v| matches!(v, Scalar::Number(n) if !n.is_finite()))
        {
            return Err(ArtifactError::spec(
                format!("cards[{index}]"),
                "numbers must be finite",
            ));
        }
    }
    if spec.layout == Layout::Dashboard
        && spec.cards.is_empty()
        && spec.charts.is_empty()
        && spec.blocks.is_empty()
    {
        return Err(ArtifactError::spec(
            "cards",
            "a dashboard needs cards, charts or blocks",
        ));
    }
    if spec.layout == Layout::Page && spec.blocks.is_empty() {
        return Err(ArtifactError::spec("blocks", "the page has no blocks"));
    }
    Ok(())
}

/// Renders the whole page.
pub fn render_page(spec: Spec, root: &crate::paths::Root) -> Result<String> {
    validate(&spec)?;
    let blocks = doc::expand(spec.blocks.clone())?;
    let mut charts = Vec::with_capacity(spec.charts.len());
    for (index, chart_spec) in spec.charts.iter().enumerate() {
        let mut chart_spec = chart_spec.clone();
        if spec.theme == PageTheme::Dark && chart_spec.theme.is_none() {
            chart_spec.theme = Some(chart::Theme::Dark);
        }
        let svg =
            chart::render_svg(&chart_spec).map_err(|e| prefixed(e, &format!("charts[{index}]")))?;
        charts.push(inline_svg(svg)?);
    }
    let mut images = Images::new(root);
    let body = render_blocks(&blocks, &mut images)?;
    let columns = spec.columns.unwrap_or(DEFAULT_COLUMNS);
    let color_scheme = match spec.theme {
        PageTheme::Auto => "light dark",
        PageTheme::Light => "light",
        PageTheme::Dark => "dark",
    };
    let theme_class = match spec.theme {
        PageTheme::Auto => "theme-auto",
        PageTheme::Light => "theme-light",
        PageTheme::Dark => "theme-dark",
    };
    let layout_class = match spec.layout {
        Layout::Page => "page",
        Layout::Dashboard => "dashboard",
    };
    let byline: Vec<&str> = [spec.author.as_deref(), spec.date.as_deref()]
        .into_iter()
        .flatten()
        .filter(|s| !s.trim().is_empty())
        .collect();
    let page = html! {
        (DOCTYPE)
        html lang=[spec.lang.as_deref()] {
            head {
                meta charset="utf-8";
                meta http-equiv="Content-Security-Policy" content=(CSP);
                meta name="viewport" content="width=device-width, initial-scale=1";
                meta name="color-scheme" content=(color_scheme);
                @if let Some(author) = &spec.author {
                    meta name="author" content=(author);
                }
                title { (spec.title.as_deref().map(doc::plain).unwrap_or_else(|| "Document".to_string())) }
                // XSS-SAFETY: a constant of this module; no spec data.
                style { (Html::from_already_escaped_const(CSS)) }
            }
            body class=(theme_class) {
                main class=(layout_class) {
                    @if spec.title.is_some() || spec.subtitle.is_some() || !byline.is_empty() {
                        header class="masthead" {
                            @if let Some(title) = &spec.title { h1 { (inline(title)) } }
                            @if let Some(subtitle) = &spec.subtitle { p class="subtitle" { (inline(subtitle)) } }
                            @if !byline.is_empty() { p class="byline" { (byline.join(" · ")) } }
                        }
                    }
                    @if !spec.cards.is_empty() {
                        section class="cards" aria-label="Key figures" {
                            @for card in &spec.cards { (render_card(card)) }
                        }
                    }
                    @if !charts.is_empty() {
                        section class=(format!("charts cols-{columns}")) aria-label="Charts" {
                            @for svg in &charts {
                                figure class="chart" { (svg) }
                            }
                        }
                    }
                    @if !blocks.is_empty() {
                        article class="content" { (body) }
                    }
                }
            }
        }
    };
    Ok(page.into_string())
}

/// Wraps a chart's SVG for inline use, after checking once more that it
/// holds nothing active.
fn inline_svg(svg: String) -> Result<Html> {
    let lower = svg.to_ascii_lowercase();
    if lower.contains("<script")
        || lower.contains("<foreignobject")
        || lower.contains("javascript:")
    {
        return Err(ArtifactError::failed(
            "a chart's SVG held active content and was refused",
        ));
    }
    // XSS-SAFETY: charts-rs escapes every text it writes (checked by the
    // chart kind's tests), and the SVG was checked above for anything active.
    Ok(Html::from_already_escaped(svg))
}

fn format_number(value: f64) -> String {
    let text = format!("{value}");
    let (sign, digits) = text
        .strip_prefix('-')
        .map_or(("", text.as_str()), |rest| ("-", rest));
    let (integer, fraction) = digits
        .split_once('.')
        .map_or((digits, None), |(i, f)| (i, Some(f)));
    if !integer.chars().all(|c| c.is_ascii_digit()) {
        return text; // "inf", exponent forms: shown as written
    }
    let mut grouped = String::new();
    for (index, c) in integer.chars().enumerate() {
        if index > 0 && (integer.len() - index) % 3 == 0 {
            grouped.push(',');
        }
        grouped.push(c);
    }
    match fraction {
        Some(fraction) => format!("{sign}{grouped}.{fraction}"),
        None => format!("{sign}{grouped}"),
    }
}

fn render_card(card: &Card) -> Html {
    let value = match &card.value {
        Scalar::Number(n) => format_number(*n),
        Scalar::Text(t) => t.clone(),
    };
    let delta = card.delta.as_ref().map(|delta| {
        let (text, direction) = match delta {
            Scalar::Number(n) if *n > 0.0 => (format!("+{}", format_number(*n)), 1),
            Scalar::Number(n) if *n < 0.0 => (format!("−{}", format_number(n.abs())), -1),
            Scalar::Number(n) => (format_number(*n), 0),
            Scalar::Text(t) => {
                let trimmed = t.trim_start();
                let direction = if trimmed.starts_with(['+', '▲', '↑']) {
                    1
                } else if trimmed.starts_with(['-', '−', '▼', '↓']) {
                    -1
                } else {
                    0
                };
                (t.clone(), direction)
            }
        };
        let good = match direction {
            0 => "flat",
            d if (d > 0) != card.lower_is_better => "good",
            _ => "bad",
        };
        let arrow = match direction {
            1 => "▲ ",
            -1 => "▼ ",
            _ => "",
        };
        (format!("{arrow}{text}"), good)
    });
    html! {
        div class="card" {
            div class="card-label" { (card.label) }
            div class="card-value" { (value) }
            @if let Some((text, class)) = &delta {
                div class=(format!("card-delta {class}")) { (text) }
            }
            @if let Some(note) = &card.note {
                div class="card-note" { (note) }
            }
        }
    }
}

/// Inline Markdown as escaped HTML.
fn inline(text: &str) -> Html {
    let spans = doc::spans(text);
    html! { @for span in &spans { (render_span(span)) } }
}

fn render_span(span: &Span) -> Html {
    let lines = html! {
        @for (index, line) in span.text.split('\n').enumerate() {
            @if index > 0 { br; }
            (line)
        }
    };
    let mut out = if span.code {
        html! { code { (lines) } }
    } else {
        lines
    };
    if span.strike {
        out = html! { s { (out) } };
    }
    if span.italic {
        out = html! { em { (out) } };
    }
    if span.bold {
        out = html! { strong { (out) } };
    }
    if let Some(link) = &span.link {
        // `doc::spans` keeps only http, https and mailto targets.
        out = html! { a href=(link) rel="noopener noreferrer" { (out) } };
    }
    out
}

fn render_list(items: &[ListItem], ordered: bool) -> Html {
    let body = html! {
        @for item in items {
            li {
                (inline(item.text()))
                @if !item.children().is_empty() { (render_list(item.children(), ordered)) }
            }
        }
    };
    if ordered {
        html! { ol { (body) } }
    } else {
        html! { ul { (body) } }
    }
}

fn render_blocks(blocks: &[Block], images: &mut Images<'_>) -> Result<Html> {
    let mut parts = Vec::with_capacity(blocks.len());
    for (index, block) in blocks.iter().enumerate() {
        let part = match block {
            Block::Heading { level, text } => {
                let text = inline(text);
                match level {
                    1 => html! { h1 { (text) } },
                    2 => html! { h2 { (text) } },
                    3 => html! { h3 { (text) } },
                    4 => html! { h4 { (text) } },
                    5 => html! { h5 { (text) } },
                    _ => html! { h6 { (text) } },
                }
            }
            Block::Paragraph { text } => html! { p dir="auto" { (inline(text)) } },
            Block::List { items, ordered } => render_list(items, *ordered),
            Block::Table {
                header,
                rows,
                caption,
            } => html! {
                div class="table-wrap" {
                    table {
                        @if let Some(caption) = caption { caption { (inline(caption)) } }
                        @if !header.is_empty() {
                            thead { tr { @for cell in header { th { (inline(cell)) } } } }
                        }
                        tbody {
                            @for row in rows {
                                tr { @for cell in row { td { (inline(cell)) } } }
                            }
                        }
                    }
                }
            },
            Block::Image {
                path,
                caption,
                width_percent,
            } => {
                let uri = images
                    .data_uri(path)
                    .map_err(|e| prefixed(e, &format!("blocks[{index}].path")))?;
                let style = width_percent.map(|w| format!("width:{w}%"));
                html! {
                    figure class="image" {
                        img src=(uri) alt=(caption.as_deref().map(doc::plain).unwrap_or_default()) style=[style];
                        @if let Some(caption) = caption { figcaption { (inline(caption)) } }
                    }
                }
            }
            Block::Quote { text } => html! { blockquote dir="auto" { (inline(text)) } },
            Block::Code { text, language } => {
                let class = language.as_deref().map(|l| {
                    let clean: String = l
                        .chars()
                        .filter(|c| {
                            c.is_ascii_alphanumeric() || matches!(c, '+' | '#' | '-' | '_' | '.')
                        })
                        .take(32)
                        .collect();
                    format!("language-{clean}")
                });
                html! { pre { code class=[class] { (text) } } }
            }
            Block::Divider => html! { hr; },
            Block::PageBreak => html! { div class="page-break" {} },
            // `doc::expand` has already replaced every markdown block.
            Block::Markdown { text } => html! { p { (text) } },
        };
        parts.push(part);
    }
    Ok(html! { @for part in &parts { (part) } })
}

/// Reads images from the working folder and turns them into `data:` URIs,
/// within the per-image and per-page caps.
struct Images<'a> {
    root: &'a crate::paths::Root,
    total: u64,
}

impl<'a> Images<'a> {
    fn new(root: &'a crate::paths::Root) -> Self {
        Self { root, total: 0 }
    }

    fn data_uri(&mut self, path: &str) -> Result<String> {
        let real = self.root.input(path)?;
        limits::check_size(
            &real,
            limits::MAX_INPUT_BYTES.min(MAX_IMAGE_BYTES),
            "the image",
        )?;
        let bytes = std::fs::read(&real).map_err(|e| ArtifactError::path(path, e.to_string()))?;
        self.total += bytes.len() as u64;
        if self.total > MAX_TOTAL_IMAGE_BYTES {
            return Err(ArtifactError::limit(format!(
                "the images add up to more than {MAX_TOTAL_IMAGE_BYTES} bytes"
            )));
        }
        let mime = sniff(&bytes)
            .ok_or_else(|| ArtifactError::spec("", "not a PNG, JPEG, GIF, WebP or SVG image"))?;
        Ok(format!("data:{mime};base64,{}", render::base64(&bytes)))
    }
}

/// The MIME type of an image from its first bytes (never from its name).
fn sniff(bytes: &[u8]) -> Option<&'static str> {
    if bytes.starts_with(b"\x89PNG\r\n\x1a\n") {
        Some("image/png")
    } else if bytes.starts_with(&[0xFF, 0xD8, 0xFF]) {
        Some("image/jpeg")
    } else if bytes.starts_with(b"GIF87a") || bytes.starts_with(b"GIF89a") {
        Some("image/gif")
    } else if bytes.len() >= 12 && bytes.starts_with(b"RIFF") && bytes.get(8..12) == Some(b"WEBP") {
        Some("image/webp")
    } else {
        // An SVG is UTF-8 text with an <svg element near the top. Shown
        // through <img>, it cannot run scripts or load anything.
        let head = &bytes[..bytes.len().min(SVG_SNIFF_BYTES)];
        let text = match std::str::from_utf8(head) {
            Ok(text) => text,
            Err(error) => std::str::from_utf8(&head[..error.valid_up_to()]).ok()?,
        };
        let full_utf8 = std::str::from_utf8(bytes).is_ok();
        (full_utf8 && text.trim_start().starts_with('<') && text.contains("<svg"))
            .then_some("image/svg+xml")
    }
}

/// The page's stylesheet: system font stacks led by the container's Noto,
/// light and dark colours, a card grid and a chart grid, and print rules.
const CSS: &str = r#"
:root{--bg:#ffffff;--fg:#1d2330;--muted:#5d6676;--line:#e2e6ee;--panel:#f6f8fb;--accent:#2f6fde;--good:#16803c;--bad:#c62828;--code:#f2f4f8;
font-family:"Noto Sans","Noto Sans CJK SC","Liberation Sans",system-ui,-apple-system,"Segoe UI",Roboto,Arial,"Noto Color Emoji",sans-serif;}
.theme-dark{--bg:#14171c;--fg:#e7eaf0;--muted:#a3abb9;--line:#2c323c;--panel:#1c2027;--accent:#7aa7ff;--good:#4cc47a;--bad:#ff6b6b;--code:#1f242c;}
@media (prefers-color-scheme:dark){.theme-auto{--bg:#14171c;--fg:#e7eaf0;--muted:#a3abb9;--line:#2c323c;--panel:#1c2027;--accent:#7aa7ff;--good:#4cc47a;--bad:#ff6b6b;--code:#1f242c;}}
*{box-sizing:border-box}
html{-webkit-text-size-adjust:100%}
body{margin:0;background:var(--bg);color:var(--fg);font-size:17px;line-height:1.6}
main{margin:0 auto;padding:2.5rem 1.25rem 4rem}
main.page{max-width:46rem}
main.dashboard{max-width:80rem}
.masthead{margin-bottom:2rem;border-bottom:1px solid var(--line);padding-bottom:1.25rem}
.masthead h1{font-size:2.1rem;line-height:1.2;margin:0 0 .35rem}
.subtitle{font-size:1.2rem;color:var(--muted);margin:0 0 .5rem}
.byline{color:var(--muted);font-size:.95rem;margin:0}
h1,h2,h3,h4,h5,h6{line-height:1.25;margin:2rem 0 .75rem}
h1{font-size:1.9rem}h2{font-size:1.5rem}h3{font-size:1.25rem}h4{font-size:1.1rem}h5,h6{font-size:1rem}
p,ul,ol,blockquote,pre,figure,.table-wrap{margin:0 0 1.1rem}
a{color:var(--accent);text-underline-offset:2px}
blockquote{border-left:4px solid var(--accent);padding:.25rem 0 .25rem 1rem;color:var(--muted)}
code{font-family:"Noto Sans Mono","Liberation Mono",ui-monospace,SFMono-Regular,Menlo,Consolas,monospace;font-size:.9em;background:var(--code);padding:.1em .35em;border-radius:4px}
pre{background:var(--code);padding:1rem;border-radius:8px;overflow-x:auto;line-height:1.45}
pre code{background:none;padding:0;font-size:.88rem}
hr{border:0;border-top:1px solid var(--line);margin:2rem 0}
.table-wrap{overflow-x:auto}
table{border-collapse:collapse;width:100%;font-size:.95rem}
caption{caption-side:bottom;color:var(--muted);font-size:.9rem;padding-top:.5rem;text-align:left}
th,td{border-bottom:1px solid var(--line);padding:.5rem .65rem;text-align:left;vertical-align:top}
th{background:var(--panel);font-weight:600}
figure{margin-left:0;margin-right:0}
figure.image img{display:block;max-width:100%;height:auto;margin:0 auto;border-radius:6px}
figcaption{color:var(--muted);font-size:.9rem;text-align:center;margin-top:.5rem}
.cards{display:grid;grid-template-columns:repeat(auto-fill,minmax(13rem,1fr));gap:1rem;margin-bottom:1.5rem}
.card{background:var(--panel);border:1px solid var(--line);border-radius:12px;padding:1rem 1.15rem}
.card-label{color:var(--muted);font-size:.9rem;font-weight:600;text-transform:uppercase;letter-spacing:.03em}
.card-value{font-size:2rem;font-weight:700;line-height:1.2;margin:.3rem 0;font-variant-numeric:tabular-nums}
.card-delta{font-weight:600;font-size:.95rem}
.card-delta.good{color:var(--good)}.card-delta.bad{color:var(--bad)}.card-delta.flat{color:var(--muted)}
.card-note{color:var(--muted);font-size:.85rem;margin-top:.2rem}
.charts{display:grid;gap:1rem;margin-bottom:1.5rem}
.charts.cols-1{grid-template-columns:1fr}
.charts.cols-2{grid-template-columns:repeat(2,minmax(0,1fr))}
.charts.cols-3{grid-template-columns:repeat(3,minmax(0,1fr))}
.charts.cols-4{grid-template-columns:repeat(4,minmax(0,1fr))}
@media (max-width:760px){.charts.cols-2,.charts.cols-3,.charts.cols-4{grid-template-columns:1fr}}
figure.chart{margin:0;border:1px solid var(--line);border-radius:12px;overflow:hidden;background:var(--panel)}
figure.chart svg{display:block;width:100%;height:auto}
main.dashboard .content{max-width:52rem}
.page-break{height:0}
@media print{
body{background:#fff;color:#000;font-size:11pt}
:root,.theme-dark,.theme-auto{--bg:#fff;--fg:#000;--muted:#444;--line:#bbb;--panel:#fff;--code:#f3f3f3}
main{max-width:none;padding:0}
a{color:#000}
.page-break{break-after:page}
figure,table,.card,figure.chart{break-inside:avoid}
.charts{grid-template-columns:1fr 1fr}
}
"#;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::paths::Root;
    use serde_json::{Value, json};

    fn make(dir: &tempfile::TempDir, value: Value) -> Result<String> {
        let root = Root::new(dir.path()).unwrap();
        let mut document = value;
        document["kind"] = json!("html");
        document["output"] = json!("out.html");
        crate::registry::make(document, &root)?;
        Ok(std::fs::read_to_string(dir.path().join("out.html")).unwrap())
    }

    /// The value of every `src="..."` and `href="..."` attribute.
    fn attribute_values<'a>(html: &'a str, name: &str) -> Vec<&'a str> {
        let needle = format!(" {name}=\"");
        html.match_indices(&needle)
            .filter_map(|(at, _)| {
                let rest = &html[at + needle.len()..];
                rest.find('"').map(|end| &rest[..end])
            })
            .collect()
    }

    fn png_bytes() -> Vec<u8> {
        let mut image = image::RgbaImage::new(3, 2);
        for pixel in image.pixels_mut() {
            *pixel = image::Rgba([10, 200, 30, 255]);
        }
        let mut out = std::io::Cursor::new(Vec::new());
        image.write_to(&mut out, image::ImageFormat::Png).unwrap();
        out.into_inner()
    }

    #[test]
    fn a_page_renders_every_block_type_with_its_image_embedded() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("logo.png"), png_bytes()).unwrap();
        let html = make(&dir, json!({
            "title": "Report", "subtitle": "Q4", "author": "Nod", "date": "18 December 2026", "lang": "en",
            "blocks": [
                { "type": "heading", "level": 2, "text": "Intro" },
                { "type": "paragraph", "text": "Plain **bold** *it* `code` [site](https://example.org)" },
                { "type": "list", "items": ["a", { "text": "b", "items": ["c"] }], "ordered": true },
                { "type": "table", "header": ["k", "v"], "rows": [["x", "1"]], "caption": "Numbers" },
                { "type": "image", "path": "logo.png", "caption": "Logo", "width_percent": 50 },
                { "type": "quote", "text": "quoted" },
                { "type": "code", "text": "fn main() {}", "language": "rust" },
                { "type": "divider" },
                { "type": "page_break" },
                { "type": "markdown", "text": "## From markdown\n\n- one\n- two" }
            ]
        })).unwrap();
        assert!(html.starts_with("<!DOCTYPE html>"));
        assert!(html.contains(r#"<meta http-equiv="Content-Security-Policy" content="default-src 'none'; img-src data:; style-src 'unsafe-inline'">"#));
        for fragment in [
            "<title>Report</title>",
            "<h2>Intro</h2>",
            "<strong>bold</strong>",
            "<em>it</em>",
            "<code>code</code>",
            r#"<a href="https://example.org" rel="noopener noreferrer">site</a>"#,
            "<ol>",
            "<th>k</th>",
            "<caption>Numbers</caption>",
            "<blockquote",
            "language-rust",
            "<hr>",
            "page-break",
            "<h2>From markdown</h2>",
            "18 December 2026",
            r#"lang="en""#,
            "width:50%",
        ] {
            assert!(html.contains(fragment), "missing {fragment}");
        }
        // The embedded image decodes back to the same pixels.
        let src = attribute_values(&html, "src");
        assert_eq!(src.len(), 1);
        let encoded = src[0].strip_prefix("data:image/png;base64,").unwrap();
        assert_eq!(encoded, render::base64(&png_bytes()));
        assert!(!html.contains("<script"));
    }

    #[test]
    fn a_dashboard_renders_cards_and_chart_svg() {
        let dir = tempfile::tempdir().unwrap();
        let html = make(&dir, json!({
            "layout": "dashboard", "title": "Ops", "columns": 3, "theme": "dark",
            "cards": [
                { "label": "Revenue", "value": 1234567.5, "delta": 12.5, "note": "vs Q3" },
                { "label": "Latency", "value": "182 ms", "delta": "+8%", "lower_is_better": true },
                { "label": "Users", "value": 900, "delta": -3 }
            ],
            "charts": [
                { "type": "bar", "title": "Sales", "labels": ["a", "b"], "series": [{ "name": "s", "values": [1, 2] }] },
                { "type": "pie", "labels": ["x", "y"], "series": [{ "name": "p", "values": [3, 4] }] }
            ],
            "blocks": [{ "type": "paragraph", "text": "Notes" }]
        })).unwrap();
        assert!(html.contains("1,234,567.5"));
        assert!(html.contains("▲ +12.5"));
        assert!(html.contains("card-delta bad")); // latency up is bad
        assert!(html.contains("▼ −3"));
        assert!(html.contains("cols-3"));
        assert!(html.contains("theme-dark"));
        // On a dark page, charts without a theme of their own are dark too.
        assert!(!html.contains(r##"fill="#FFF""##));
        // Each inline chart is a whole SVG that a real parser accepts.
        let mut count = 0;
        let mut rest = html.as_str();
        while let Some(start) = rest.find("<svg") {
            let end = rest[start..].find("</svg>").unwrap() + start + "</svg>".len();
            render::parse_svg(&rest[start..end]).unwrap();
            count += 1;
            rest = &rest[end..];
        }
        assert_eq!(count, 2);
        assert!(html.contains("Sales"));
        assert!(!html.contains("<script"));
    }

    #[test]
    fn hostile_strings_are_escaped_and_no_external_url_appears() {
        let dir = tempfile::tempdir().unwrap();
        let html = make(&dir, json!({
            "layout": "dashboard",
            "title": "Q4 <script>alert(1)</script>",
            "author": "\"><img src=https://evil.example/x.png>",
            "cards": [{ "label": "<b>x</b>", "value": "</div><script>alert(2)</script>" }],
            "charts": [{ "type": "bar", "title": "</svg><script>alert(3)</script>", "labels": ["<img src=x onerror=alert(4)>"], "series": [{ "name": "s", "values": [1] }] }],
            "blocks": [
                { "type": "paragraph", "text": "<iframe src=\"https://evil.example\"></iframe> [bad](javascript:alert(5)) ![x](https://evil.example/y.png)" },
                { "type": "code", "text": "</code></pre><script>alert(6)</script>", "language": "\"><script>" },
                { "type": "markdown", "text": "<script>alert(7)</script>\n\n[ok](https://fine.example)" }
            ]
        })).unwrap();
        assert!(!html.to_ascii_lowercase().contains("<script"), "{html}");
        assert!(!html.contains("<iframe"));
        assert!(!html.contains("<img src=x"));
        // The paragraph reads as an HTML block, so it is shown as escaped
        // text (not dropped); `javascript:` may appear as words, never as a
        // link or source.
        assert!(html.contains("&lt;iframe"), "{html}");
        for attribute in ["href", "src"] {
            assert!(
                attribute_values(&html, attribute)
                    .iter()
                    .all(|v| !v.trim().to_ascii_lowercase().starts_with("javascript:")),
                "{html}"
            );
        }
        assert!(html.contains("&lt;script&gt;alert(1)&lt;/script&gt;"));
        for src in attribute_values(&html, "src") {
            assert!(src.starts_with("data:"), "external src {src}");
        }
        for href in attribute_values(&html, "href") {
            assert!(
                href.starts_with("https://") || href.starts_with("mailto:"),
                "href {href}"
            );
        }
        assert!(attribute_values(&html, "href").contains(&"https://fine.example"));
    }

    #[test]
    fn bad_specs_and_bad_images_are_refused() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("fake.png"), b"#!/bin/sh\necho not an image").unwrap();
        let cases = [
            (json!({ "blocks": [] }), "blocks"),
            (
                json!({ "blocks": [{ "type": "paragraph", "text": "x" }], "cards": [{ "label": "a", "value": 1 }] }),
                "cards",
            ),
            (json!({ "layout": "dashboard" }), "cards"),
            (
                json!({ "layout": "dashboard", "columns": 9, "blocks": [{ "type": "divider" }] }),
                "columns",
            ),
            (
                json!({ "lang": "en\"><x", "blocks": [{ "type": "divider" }] }),
                "lang",
            ),
            (
                json!({ "layout": "dashboard", "charts": [{ "type": "bar", "labels": ["a"], "series": [{ "name": "s", "values": [1, 2] }] }] }),
                "charts[0].series[0].values",
            ),
            (
                json!({ "blocks": [{ "type": "image", "path": "fake.png" }] }),
                "blocks[0].path",
            ),
        ];
        for (value, field) in cases {
            match make(&dir, value.clone()) {
                Err(ArtifactError::Spec { field: got, .. }) => assert_eq!(got, field, "{value}"),
                other => panic!("{value}: {other:?}"),
            }
        }
        // A path outside the working folder is a path error.
        let error = make(
            &dir,
            json!({ "blocks": [{ "type": "image", "path": "../etc/passwd" }] }),
        )
        .unwrap_err();
        assert!(matches!(error, ArtifactError::Path { .. }), "{error:?}");
    }

    #[test]
    fn image_types_are_sniffed_from_content() {
        assert_eq!(sniff(&png_bytes()), Some("image/png"));
        assert_eq!(sniff(&[0xFF, 0xD8, 0xFF, 0xE0]), Some("image/jpeg"));
        assert_eq!(sniff(b"GIF89a...."), Some("image/gif"));
        assert_eq!(sniff(b"RIFF\0\0\0\0WEBPVP8 "), Some("image/webp"));
        assert_eq!(
            sniff(b"<?xml version=\"1.0\"?>\n<svg xmlns=\"http://www.w3.org/2000/svg\"/>"),
            Some("image/svg+xml")
        );
        assert_eq!(sniff(b"<html><body>no</body></html>"), None);
        assert_eq!(sniff(b"plain text"), None);
    }

    #[test]
    fn numbers_get_thousands_separators() {
        assert_eq!(format_number(1234567.0), "1,234,567");
        assert_eq!(format_number(-9876.25), "-9,876.25");
        assert_eq!(format_number(12.0), "12");
        assert_eq!(format_number(0.5), "0.5");
    }
}
