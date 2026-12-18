//! `chart`: a data chart as SVG or PNG, drawn by charts-rs.
//!
//! The spec is a small shape an AI writes reliably (a type, category labels
//! and named series of numbers); this module translates it to charts-rs's own
//! JSON and renders it with charts-rs's resource limits. PNGs go through the
//! shared rasteriser ([`crate::render`]) so every PNG the tool writes uses the
//! same fonts. The translation layer is deliberately thin so another engine
//! could take over behind the same spec.

use std::sync::OnceLock;

use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::{Map, Value, json};

use crate::error::{ArtifactError, Result};
use crate::kind::{Ctx, Kind, Produced};
use crate::render;

/// Most series in one chart.
pub const MAX_SERIES: usize = 50;
/// Most category labels (and values per series).
pub const MAX_LABELS: usize = 5_000;
/// Most points in one scatter series.
pub const MAX_POINTS: usize = 10_000;
/// Most numbers in the whole chart.
pub const MAX_TOTAL_VALUES: usize = 100_000;
/// Longest title, label or series name, in characters.
pub const MAX_TEXT_CHARS: usize = 500;
/// Smallest and largest canvas side, in pixels.
pub const MIN_SIDE: u32 = 100;
pub const MAX_SIDE: u32 = 4096;
/// Default canvas size, in pixels.
pub const DEFAULT_WIDTH: u32 = 800;
pub const DEFAULT_HEIGHT: u32 = 480;
/// PNG pixel density: 1 to 4 PNG pixels per canvas pixel (default 2).
pub const MAX_SCALE: u32 = 4;
pub const DEFAULT_SCALE: u32 = 2;
/// Most digits after the decimal point on the value axis.
pub const MAX_DECIMALS: u8 = 6;

/// What the font-family of the SVG says after the measurement family: the
/// container's families first, then the generic name, so the SVG also
/// renders sensibly in a browser that has none of them.
pub const FONT_STACK: &str = "'Noto Sans', 'Noto Sans CJK SC', 'Liberation Sans', 'DejaVu Sans', 'Noto Color Emoji', sans-serif";

#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Spec {
    /// The chart type. `bar` (vertical bars), `horizontal_bar`, `line`,
    /// `area` (line with the area under it filled), `pie`, `donut`,
    /// `scatter` (series give `points`), `radar` (one axis per label).
    #[serde(rename = "type")]
    pub chart_type: ChartType,
    /// Title shown at the top.
    #[serde(default)]
    pub title: Option<String>,
    /// Smaller line under the title.
    #[serde(default)]
    pub subtitle: Option<String>,
    /// The categories: x-axis labels for bar/line/area, bar names for
    /// horizontal_bar, slice names for pie/donut, axis names for radar.
    /// Not used by scatter. Example: ["Jan", "Feb", "Mar"].
    #[serde(default, alias = "x_labels", alias = "categories")]
    pub labels: Vec<String>,
    /// The data. Every series except scatter has one value per label, in
    /// label order (null for a missing value). Pie and donut take exactly one
    /// series whose values are the slices.
    pub series: Vec<Series>,
    /// Canvas width in pixels, 100 to 4096 (default 800).
    #[serde(default)]
    pub width: Option<u32>,
    /// Canvas height in pixels, 100 to 4096 (default 480).
    #[serde(default)]
    pub height: Option<u32>,
    /// PNG only: PNG pixels per canvas pixel, 1 to 4 (default 2, sharp on
    /// high-density screens). A 800×480 chart at scale 2 is 1600×960.
    #[serde(default)]
    pub scale: Option<u32>,
    /// Colour theme (default light; on a dark HTML dashboard, dark).
    #[serde(default)]
    pub theme: Option<Theme>,
    /// Show the legend. Default: shown when there is more than one series,
    /// and always for pie and donut.
    #[serde(default)]
    pub legend: Option<bool>,
    /// Write each value on its bar, point or slice (default false).
    #[serde(default)]
    pub show_values: bool,
    /// Stack the series on top of each other (bar, horizontal_bar, line,
    /// area). Default false.
    #[serde(default)]
    pub stacked: bool,
    /// Draw lines as smooth curves (line, area). Default false.
    #[serde(default)]
    pub smooth: bool,
    /// Title of the category (x) axis, for example "Month".
    #[serde(default)]
    pub x_axis_title: Option<String>,
    /// Value-axis settings (bar, horizontal_bar, line, area, scatter): the
    /// vertical axis, or the horizontal one of a horizontal_bar.
    #[serde(default)]
    pub y_axis: Option<Axis>,
    /// Scatter only: the horizontal value axis, with the same settings as
    /// `y_axis` (for example `{"min": 150, "title": "Height (cm)"}`).
    #[serde(default)]
    pub x_axis: Option<Axis>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ChartType {
    Bar,
    HorizontalBar,
    Line,
    Area,
    Pie,
    Donut,
    Scatter,
    Radar,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum Theme {
    #[default]
    Light,
    Dark,
    Grafana,
    Ant,
    Vintage,
    Walden,
    Westeros,
    Chalk,
    Shine,
    Shadcn,
}

impl Theme {
    fn name(self) -> &'static str {
        match self {
            Self::Light => "light",
            Self::Dark => "dark",
            Self::Grafana => "grafana",
            Self::Ant => "ant",
            Self::Vintage => "vintage",
            Self::Walden => "walden",
            Self::Westeros => "westeros",
            Self::Chalk => "chalk",
            Self::Shine => "shine",
            Self::Shadcn => "shadcn",
        }
    }
}

#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Series {
    /// Series name, shown in the legend.
    pub name: String,
    /// One number per label (null for a missing value). Not used by scatter.
    #[serde(default)]
    pub values: Vec<Option<f64>>,
    /// Scatter only: the points as [x, y] pairs, for example [[1.5, 3], [2, 4.2]].
    #[serde(default)]
    pub points: Vec<[f64; 2]>,
    /// Bar charts only: draw this series as a line over the bars ("line") or
    /// as bars ("bar", the default), for a combined bar-and-line chart.
    #[serde(default)]
    pub draw_as: Option<DrawAs>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum DrawAs {
    Bar,
    Line,
}

#[derive(Debug, Clone, Default, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Axis {
    /// Lowest value shown (default: chosen from the data).
    #[serde(default)]
    pub min: Option<f64>,
    /// Highest value shown (default: chosen from the data).
    #[serde(default)]
    pub max: Option<f64>,
    /// Axis title, for example "Revenue (USD)".
    #[serde(default)]
    pub title: Option<String>,
    /// Text before each tick value, for example "$".
    #[serde(default)]
    pub prefix: Option<String>,
    /// Text after each tick value, for example " ms" or "%".
    #[serde(default)]
    pub suffix: Option<String>,
    /// Group thousands in tick values (12,500 instead of 12500). Default false.
    #[serde(default)]
    pub thousands: bool,
    /// Digits after the decimal point on tick values, 0 to 6.
    #[serde(default)]
    pub decimals: Option<u8>,
}

pub struct Chart;

impl Kind for Chart {
    const NAME: &'static str = "chart";
    const SUMMARY: &'static str = "A data chart (bar, horizontal_bar, line, area, pie, donut, scatter, radar) as .svg or .png from labels and named series.";
    const EXTENSIONS: &'static [&'static str] = &["svg", "png"];
    type Spec = Spec;

    fn make(spec: Spec, ctx: &Ctx<'_>) -> Result<Produced> {
        let svg = render_svg(&spec)?;
        if ctx.extension == "png" {
            let scale = spec.scale.unwrap_or(DEFAULT_SCALE);
            if !(1..=MAX_SCALE).contains(&scale) {
                return Err(ArtifactError::spec(
                    "scale",
                    format!("must be 1 to {MAX_SCALE}"),
                ));
            }
            let width = spec.width.unwrap_or(DEFAULT_WIDTH) * scale;
            Ok(Produced::Bytes(render::svg_to_png(&svg, Some(width))?))
        } else {
            Ok(Produced::Bytes(svg.into_bytes()))
        }
    }
}

/// Validates the spec and renders it to SVG text. Other kinds (the HTML
/// dashboard) call this to embed a chart.
pub fn render_svg(spec: &Spec) -> Result<String> {
    validate(spec)?;
    let family = measurement_family(spec);
    let (chart_type, options) = charts_options(spec, &family);
    let mut limits = charts_rs::RenderLimits::default();
    limits.max_canvas_side = MAX_SIDE as f32;
    limits.max_data_points = MAX_TOTAL_VALUES * 2 + 1_000;
    let svg = charts_rs::render_chart_from_value_with_limits(chart_type, &options, &limits)
        .map_err(|error| match error {
            charts_rs::Error::LimitExceeded { .. } => ArtifactError::limit(error.to_string()),
            other => ArtifactError::failed(format!("charts-rs could not draw the chart: {other}")),
        })?;
    // The family charts-rs measured with becomes the head of a full stack.
    let measured = format!("font-family=\"{family}\"");
    let stack = format!("font-family=\"{family}, {FONT_STACK}\"");
    Ok(svg.replace(&measured, &stack))
}

fn check_text(field: &str, text: &str) -> Result<()> {
    if text.chars().count() > MAX_TEXT_CHARS {
        return Err(ArtifactError::spec(
            field,
            format!("is longer than {MAX_TEXT_CHARS} characters"),
        ));
    }
    Ok(())
}

fn validate(spec: &Spec) -> Result<()> {
    let t = spec.chart_type;
    for (field, value) in [
        ("title", &spec.title),
        ("subtitle", &spec.subtitle),
        ("x_axis_title", &spec.x_axis_title),
    ] {
        if let Some(text) = value {
            check_text(field, text)?;
        }
    }
    for (field, value) in [("width", spec.width), ("height", spec.height)] {
        if let Some(side) = value
            && !(MIN_SIDE..=MAX_SIDE).contains(&side)
        {
            return Err(ArtifactError::spec(
                field,
                format!("must be {MIN_SIDE} to {MAX_SIDE} pixels"),
            ));
        }
    }
    if let Some(scale) = spec.scale
        && !(1..=MAX_SCALE).contains(&scale)
    {
        return Err(ArtifactError::spec(
            "scale",
            format!("must be 1 to {MAX_SCALE}"),
        ));
    }
    if spec.labels.len() > MAX_LABELS {
        return Err(ArtifactError::limit(format!(
            "labels has more than {MAX_LABELS} entries"
        )));
    }
    for (index, label) in spec.labels.iter().enumerate() {
        check_text(&format!("labels[{index}]"), label)?;
    }
    if spec.series.is_empty() {
        return Err(ArtifactError::spec("series", "needs at least one series"));
    }
    if spec.series.len() > MAX_SERIES {
        return Err(ArtifactError::limit(format!(
            "series has more than {MAX_SERIES} entries"
        )));
    }
    let mut total = 0usize;
    for (index, series) in spec.series.iter().enumerate() {
        let at = |field: &str| format!("series[{index}].{field}");
        check_text(&at("name"), &series.name)?;
        if series.draw_as.is_some() && t != ChartType::Bar {
            return Err(ArtifactError::spec(
                at("draw_as"),
                "is only used by bar charts",
            ));
        }
        if t == ChartType::Scatter {
            if series.points.is_empty() {
                return Err(ArtifactError::spec(
                    at("points"),
                    "a scatter series needs points as [x, y] pairs",
                ));
            }
            if !series.values.is_empty() {
                return Err(ArtifactError::spec(
                    at("values"),
                    "scatter series take points, not values",
                ));
            }
            if series.points.len() > MAX_POINTS {
                return Err(ArtifactError::limit(format!(
                    "{} has more than {MAX_POINTS} points",
                    at("points")
                )));
            }
            if let Some(i) = series
                .points
                .iter()
                .position(|[x, y]| !x.is_finite() || !y.is_finite())
            {
                return Err(ArtifactError::spec(
                    at(&format!("points[{i}]")),
                    "must be finite numbers",
                ));
            }
            total += series.points.len() * 2;
        } else {
            if !series.points.is_empty() {
                return Err(ArtifactError::spec(
                    at("points"),
                    "points are only used by scatter charts; use values",
                ));
            }
            if series.values.len() != spec.labels.len() {
                return Err(ArtifactError::spec(
                    at("values"),
                    format!(
                        "has {} values but there are {} labels; give one value per label",
                        series.values.len(),
                        spec.labels.len()
                    ),
                ));
            }
            if let Some(i) = series
                .values
                .iter()
                .position(|v| v.is_some_and(|v| !v.is_finite()))
            {
                return Err(ArtifactError::spec(
                    at(&format!("values[{i}]")),
                    "must be a finite number or null",
                ));
            }
            total += series.values.len();
        }
        if total > MAX_TOTAL_VALUES {
            return Err(ArtifactError::limit(format!(
                "the chart has more than {MAX_TOTAL_VALUES} numbers"
            )));
        }
    }
    if t != ChartType::Scatter && spec.labels.is_empty() {
        return Err(ArtifactError::spec(
            "labels",
            "needs at least one label (one per value)",
        ));
    }
    if matches!(t, ChartType::Pie | ChartType::Donut) {
        if spec.series.len() != 1 {
            return Err(ArtifactError::spec(
                "series",
                "a pie or donut takes exactly one series; its values are the slices",
            ));
        }
        if let Some(series) = spec.series.first() {
            if let Some(i) = series
                .values
                .iter()
                .position(|v| v.is_some_and(|v| v < 0.0))
            {
                return Err(ArtifactError::spec(
                    format!("series[0].values[{i}]"),
                    "pie and donut slices cannot be negative",
                ));
            }
            if !series.values.iter().any(|v| v.is_some_and(|v| v > 0.0)) {
                return Err(ArtifactError::spec(
                    "series[0].values",
                    "needs at least one value above 0",
                ));
            }
        }
    }
    if t == ChartType::Radar && spec.labels.len() < 3 {
        return Err(ArtifactError::spec(
            "labels",
            "a radar chart needs at least 3 labels (one axis each)",
        ));
    }
    if spec.y_axis.is_some() && matches!(t, ChartType::Pie | ChartType::Donut | ChartType::Radar) {
        return Err(ArtifactError::spec(
            "y_axis",
            "is not used by pie, donut or radar charts",
        ));
    }
    if spec.x_axis.is_some() && t != ChartType::Scatter {
        return Err(ArtifactError::spec(
            "x_axis",
            "is only used by scatter charts; use x_axis_title for a title",
        ));
    }
    for (name, axis) in [("y_axis", &spec.y_axis), ("x_axis", &spec.x_axis)] {
        if let Some(axis) = axis {
            validate_axis(name, axis)?;
        }
    }
    Ok(())
}

fn validate_axis(name: &str, axis: &Axis) -> Result<()> {
    let at = |field: &str| format!("{name}.{field}");
    for (field, value) in [
        ("title", &axis.title),
        ("prefix", &axis.prefix),
        ("suffix", &axis.suffix),
    ] {
        if let Some(text) = value {
            check_text(&at(field), text)?;
        }
    }
    for (field, value) in [("min", axis.min), ("max", axis.max)] {
        if value.is_some_and(|v| !v.is_finite()) {
            return Err(ArtifactError::spec(at(field), "must be a finite number"));
        }
    }
    if let (Some(min), Some(max)) = (axis.min, axis.max)
        && min >= max
    {
        return Err(ArtifactError::spec(
            at("max"),
            format!("must be above {name}.min"),
        ));
    }
    if axis.decimals.is_some_and(|d| d > MAX_DECIMALS) {
        return Err(ArtifactError::spec(
            at("decimals"),
            format!("must be 0 to {MAX_DECIMALS}"),
        ));
    }
    Ok(())
}

/// Whether text needs a CJK font to be measured: Han, kana, Hangul and the
/// CJK punctuation and full-width forms.
fn is_cjk(c: char) -> bool {
    matches!(u32::from(c),
        0x1100..=0x11FF | 0x2E80..=0x2FDF | 0x3000..=0x30FF | 0x3100..=0x31FF
        | 0x3200..=0x4DBF | 0x4E00..=0x9FFF | 0xA960..=0xA97F | 0xAC00..=0xD7FF
        | 0xF900..=0xFAFF | 0xFE30..=0xFE4F | 0xFF00..=0xFFEF | 0x20000..=0x3FFFF)
}

fn spec_texts(spec: &Spec) -> impl Iterator<Item = &str> {
    spec.title
        .iter()
        .chain(&spec.subtitle)
        .chain(&spec.x_axis_title)
        .map(String::as_str)
        .chain(spec.labels.iter().map(String::as_str))
        .chain(spec.series.iter().map(|s| s.name.as_str()))
        .chain(spec.y_axis.iter().chain(&spec.x_axis).flat_map(|a| {
            a.title
                .iter()
                .chain(&a.prefix)
                .chain(&a.suffix)
                .map(String::as_str)
        }))
}

/// The family charts-rs measures text with, registered with it once per
/// process: Noto Sans CJK when the chart has CJK text (its widths are those
/// of the rendered glyphs), else Noto Sans, else charts-rs's own Roboto.
fn measurement_family(spec: &Spec) -> String {
    static LATIN: OnceLock<Option<String>> = OnceLock::new();
    static CJK: OnceLock<Option<String>> = OnceLock::new();
    let wants_cjk = spec_texts(spec).any(|text| text.chars().any(is_cjk));
    let cjk = || {
        CJK.get_or_init(|| {
            register(
                &[
                    "NotoSansCJK-Regular.ttc",
                    "NotoSansCJKsc-Regular.otf",
                    "NotoSansSC-Regular.otf",
                ],
                "Noto Sans CJK SC",
            )
        })
        .clone()
    };
    let latin = || {
        LATIN
            .get_or_init(|| register(&["NotoSans-Regular.ttf"], "Noto Sans"))
            .clone()
    };
    let chosen = if wants_cjk {
        cjk().or_else(latin)
    } else {
        latin()
    };
    chosen.unwrap_or_else(|| charts_rs::DEFAULT_FONT_FAMILY.to_string())
}

/// Registers the first font file named in `files` with charts-rs and returns
/// `family` when charts-rs then knows it.
fn register(files: &[&str], family: &str) -> Option<String> {
    let path = crate::fonts::font_files().into_iter().find(|path| {
        path.file_name()
            .and_then(|n| n.to_str())
            .is_some_and(|name| files.iter().any(|f| f.eq_ignore_ascii_case(name)))
    })?;
    charts_rs::add_font_files([path]).ok()?;
    charts_rs::get_font_families()
        .ok()?
        .iter()
        .any(|f| f == family)
        .then(|| family.to_string())
}

fn values_json(values: &[Option<f64>]) -> Value {
    Value::Array(
        values
            .iter()
            .map(|v| v.map_or(Value::Null, |v| json!(v)))
            .collect(),
    )
}

/// The charts-rs chart type and options for a validated spec.
fn charts_options(spec: &Spec, family: &str) -> (&'static str, Value) {
    let t = spec.chart_type;
    let mut o = Map::new();
    o.insert("theme".into(), json!(spec.theme.unwrap_or_default().name()));
    o.insert("font_family".into(), json!(family));
    o.insert(
        "width".into(),
        json!(spec.width.unwrap_or(DEFAULT_WIDTH) as f32),
    );
    o.insert(
        "height".into(),
        json!(spec.height.unwrap_or(DEFAULT_HEIGHT) as f32),
    );
    o.insert("animation".into(), json!(false));
    if let Some(title) = &spec.title {
        o.insert("title_text".into(), json!(title));
    }
    if let Some(subtitle) = &spec.subtitle {
        o.insert("sub_title_text".into(), json!(subtitle));
    }
    let pie = matches!(t, ChartType::Pie | ChartType::Donut);
    let legend = spec.legend.unwrap_or(pie || spec.series.len() > 1);
    o.insert("legend_show".into(), json!(legend));
    if let Some(title) = &spec.x_axis_title {
        o.insert("x_axis_title".into(), json!(title));
    }
    if let Some(axis) = &spec.y_axis {
        o.insert("y_axis_configs".into(), json!([axis_json(axis)]));
    }
    if let Some(axis) = &spec.x_axis {
        let mut config = axis_json(axis);
        if let Some(title) = config.remove("axis_title") {
            o.insert("x_axis_title".into(), title);
        }
        o.insert("x_axis_config".into(), Value::Object(config));
    }

    let chart_type = match t {
        ChartType::Pie | ChartType::Donut => {
            let values = spec.series.first().map_or(&[][..], |s| &s.values[..]);
            let slices: Vec<Value> = spec
                .labels
                .iter()
                .zip(values)
                .map(|(label, value)| {
                    json!({
                        "name": label,
                        "data": [value.unwrap_or(0.0)],
                        "label_show": spec.show_values,
                    })
                })
                .collect();
            o.insert("series_list".into(), Value::Array(slices));
            let side = spec
                .width
                .unwrap_or(DEFAULT_WIDTH)
                .min(spec.height.unwrap_or(DEFAULT_HEIGHT)) as f32;
            let radius = (side * 0.3).max(30.0);
            o.insert("radius".into(), json!(radius));
            if t == ChartType::Donut {
                o.insert("inner_radius".into(), json!(radius * 0.55));
            }
            "pie"
        }
        ChartType::Scatter => {
            o.insert(
                "series_list".into(),
                Value::Array(
                    spec.series
                        .iter()
                        .map(|s| {
                            json!({
                                "name": s.name,
                                "data": s.points.iter().flatten().collect::<Vec<_>>(),
                                "label_show": spec.show_values,
                            })
                        })
                        .collect(),
                ),
            );
            "scatter"
        }
        ChartType::Radar => {
            let indicators: Vec<Value> = spec
                .labels
                .iter()
                .enumerate()
                .map(|(i, label)| {
                    let max = spec
                        .series
                        .iter()
                        .filter_map(|s| s.values.get(i).copied().flatten())
                        .fold(0.0_f64, f64::max);
                    let max = if max > 0.0 { max * 1.1 } else { 1.0 };
                    json!({ "name": label, "max": max })
                })
                .collect();
            o.insert("indicators".into(), Value::Array(indicators));
            o.insert("series_list".into(), series_json(spec, false));
            "radar"
        }
        ChartType::Bar | ChartType::HorizontalBar | ChartType::Line | ChartType::Area => {
            o.insert("x_axis_data".into(), json!(spec.labels));
            o.insert(
                "series_list".into(),
                series_json(spec, t == ChartType::Area),
            );
            if matches!(t, ChartType::Line | ChartType::Area) && spec.smooth {
                o.insert("series_smooth".into(), json!(true));
            }
            match t {
                ChartType::Bar => "bar",
                ChartType::HorizontalBar => "horizontal_bar",
                _ => "line",
            }
        }
    };
    (chart_type, Value::Object(o))
}

/// One charts-rs axis configuration (`y_axis_configs[]`, `x_axis_config`).
fn axis_json(axis: &Axis) -> Map<String, Value> {
    let mut y = Map::new();
    if let Some(min) = axis.min {
        y.insert("axis_min".into(), json!(min));
    }
    if let Some(max) = axis.max {
        y.insert("axis_max".into(), json!(max));
    }
    if let Some(title) = &axis.title {
        y.insert("axis_title".into(), json!(title));
    }
    if let Some(decimals) = axis.decimals {
        y.insert("axis_precision".into(), json!(decimals));
    }
    if axis.prefix.is_some() || axis.suffix.is_some() || axis.thousands {
        let placeholder = if axis.thousands { "{t}" } else { "{c}" };
        y.insert(
            "axis_formatter".into(),
            json!(format!(
                "{}{placeholder}{}",
                axis.prefix.as_deref().unwrap_or(""),
                axis.suffix.as_deref().unwrap_or("")
            )),
        );
    }
    y
}

fn series_json(spec: &Spec, fill: bool) -> Value {
    let stackable = !matches!(spec.chart_type, ChartType::Radar);
    Value::Array(
        spec.series
            .iter()
            .map(|s| {
                let mut item = Map::new();
                item.insert("name".into(), json!(s.name));
                item.insert("data".into(), values_json(&s.values));
                item.insert("label_show".into(), json!(spec.show_values));
                if fill {
                    item.insert("fill".into(), json!(true));
                }
                if spec.stacked && stackable {
                    item.insert("stack".into(), json!("total"));
                }
                if let Some(draw_as) = s.draw_as {
                    let category = match draw_as {
                        DrawAs::Bar => "bar",
                        DrawAs::Line => "line",
                    };
                    item.insert("category".into(), json!(category));
                }
                Value::Object(item)
            })
            .collect(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::paths::Root;

    fn spec(value: Value) -> Spec {
        crate::kind::parse_spec(value).unwrap()
    }

    fn make(value: Value, output: &str) -> Vec<u8> {
        let dir = tempfile::tempdir().unwrap();
        let root = Root::new(dir.path()).unwrap();
        let mut document = value;
        document["kind"] = json!("chart");
        document["output"] = json!(output);
        crate::registry::make(document, &root).unwrap();
        std::fs::read(dir.path().join(output)).unwrap()
    }

    fn parses_as_svg(svg: &str) -> resvg::usvg::Tree {
        render::parse_svg(svg).unwrap()
    }

    fn sales(chart_type: &str) -> Value {
        json!({
            "type": chart_type,
            "title": "Quarterly sales",
            "subtitle": "2026",
            "labels": ["Q1", "Q2", "Q3", "Q4"],
            "series": [
                { "name": "North", "values": [120, 132, 101, 134] },
                { "name": "South", "values": [220, null, 191, 234] }
            ],
            "y_axis": { "prefix": "$", "thousands": true, "title": "USD" }
        })
    }

    #[test]
    fn every_chart_type_renders_valid_svg_and_png() {
        let cases = [
            ("bar", sales("bar")),
            ("horizontal_bar", sales("horizontal_bar")),
            ("line", sales("line")),
            (
                "area",
                json!({
                    "type": "area", "stacked": true, "smooth": true,
                    "labels": ["a", "b", "c"],
                    "series": [{ "name": "x", "values": [1, 2, 3] }, { "name": "y", "values": [3, 2, 1] }]
                }),
            ),
            (
                "pie",
                json!({
                    "type": "pie", "show_values": true, "labels": ["Rent", "Food", "Fun"],
                    "series": [{ "name": "Budget", "values": [1200, 400, 150] }]
                }),
            ),
            (
                "donut",
                json!({
                    "type": "donut", "labels": ["A", "B"],
                    "series": [{ "name": "Share", "values": [60, 40] }]
                }),
            ),
            (
                "scatter",
                json!({
                    "type": "scatter", "x_axis": { "min": 150, "max": 200, "title": "Height", "suffix": " cm" },
                    "series": [{ "name": "Sample", "points": [[161.2, 51.6], [167.5, 59], [159.5, 49.2]] }]
                }),
            ),
            (
                "radar",
                json!({
                    "type": "radar", "labels": ["Speed", "Power", "Range", "Cost"],
                    "series": [{ "name": "Model A", "values": [80, 60, 70, 40] }, { "name": "Model B", "values": [50, 90, 40, 70] }]
                }),
            ),
            (
                "combo",
                json!({
                    "type": "bar", "labels": ["Jan", "Feb", "Mar"],
                    "series": [
                        { "name": "Revenue", "values": [10, 12, 14] },
                        { "name": "Trend", "values": [9, 12, 15], "draw_as": "line" }
                    ]
                }),
            ),
        ];
        for (name, value) in cases {
            let svg = String::from_utf8(make(value.clone(), "c.svg")).unwrap();
            let tree = parses_as_svg(&svg);
            assert!(tree.size().width() > 0.0, "{name}");
            assert!(!svg.contains("<script"), "{name}");
            let png = make(value, "c.png");
            let image = image::load_from_memory_with_format(&png, image::ImageFormat::Png)
                .unwrap_or_else(|e| panic!("{name}: {e}"));
            assert_eq!(
                (image.width(), image.height()),
                (
                    DEFAULT_WIDTH * DEFAULT_SCALE,
                    DEFAULT_HEIGHT * DEFAULT_SCALE
                ),
                "{name}"
            );
        }
    }

    #[test]
    fn size_scale_theme_and_text_reach_the_output() {
        let mut value = sales("bar");
        value["width"] = json!(600);
        value["height"] = json!(300);
        value["scale"] = json!(1);
        value["theme"] = json!("dark");
        let png = make(value.clone(), "c.png");
        let image = image::load_from_memory(&png).unwrap().to_rgba8();
        assert_eq!(image.dimensions(), (600, 300));
        // The dark theme paints a dark background.
        let corner = image.get_pixel(2, 2).0;
        assert!(
            corner[0] < 80 && corner[1] < 80 && corner[2] < 80,
            "{corner:?}"
        );
        let svg = String::from_utf8(make(value, "c.svg")).unwrap();
        for text in ["Quarterly sales", "Q3", "North", "USD"] {
            assert!(svg.contains(text), "missing {text}");
        }
        assert!(svg.contains("sans-serif"), "no font stack");
    }

    #[test]
    fn hostile_text_is_escaped() {
        let value = json!({
            "type": "bar",
            "title": "</text><script>alert(1)</script>",
            "labels": ["<b>&\"x\"</b>"],
            "series": [{ "name": "a\" onload=\"alert(2)", "values": [1] }]
        });
        let svg = String::from_utf8(make(value, "c.svg")).unwrap();
        assert!(!svg.contains("<script"));
        assert!(!svg.contains("<b>"));
        assert!(svg.contains("&lt;script&gt;"));
        // Still well-formed XML.
        parses_as_svg(&svg);
        roxmltree_parse(&svg);
    }

    fn roxmltree_parse(svg: &str) {
        resvg::usvg::roxmltree::Document::parse(svg).unwrap();
    }

    #[test]
    fn cjk_and_emoji_labels_draw_ink() {
        let value = json!({
            "type": "bar", "width": 400, "height": 200, "scale": 1, "legend": false,
            "labels": ["東京", "서울", "🚀"],
            "series": [{ "name": "人口", "values": [0, 0, 0] }],
            "y_axis": { "min": 0, "max": 1 }
        });
        let svg = String::from_utf8(make(value.clone(), "c.svg")).unwrap();
        assert!(svg.contains("東京") && svg.contains("🚀"));
        let png = make(value, "c.png");
        assert!(image::load_from_memory(&png).is_ok());
    }

    #[test]
    fn mismatched_and_bad_data_are_spec_errors() {
        let cases = [
            (
                json!({ "type": "bar", "labels": ["a", "b"], "series": [{ "name": "s", "values": [1] }] }),
                "series[0].values",
            ),
            (
                json!({ "type": "bar", "labels": ["a"], "series": [] }),
                "series",
            ),
            (
                json!({ "type": "line", "labels": [], "series": [{ "name": "s", "values": [] }] }),
                "labels",
            ),
            (
                json!({ "type": "pie", "labels": ["a"], "series": [{ "name": "s", "values": [-1] }] }),
                "series[0].values[0]",
            ),
            (
                json!({ "type": "pie", "labels": ["a"], "series": [{ "name": "s", "values": [1] }, { "name": "t", "values": [1] }] }),
                "series",
            ),
            (
                json!({ "type": "scatter", "series": [{ "name": "s", "values": [1] }] }),
                "series[0].points",
            ),
            (
                json!({ "type": "bar", "labels": ["a"], "series": [{ "name": "s", "points": [[1, 2]], "values": [1] }] }),
                "series[0].points",
            ),
            (
                json!({ "type": "radar", "labels": ["a", "b"], "series": [{ "name": "s", "values": [1, 2] }] }),
                "labels",
            ),
            (
                json!({ "type": "line", "labels": ["a"], "series": [{ "name": "s", "values": [1], "draw_as": "bar" }] }),
                "series[0].draw_as",
            ),
            (
                json!({ "type": "bar", "width": 50000, "labels": ["a"], "series": [{ "name": "s", "values": [1] }] }),
                "width",
            ),
            (
                json!({ "type": "bar", "labels": ["a"], "series": [{ "name": "s", "values": [1] }], "y_axis": { "min": 5, "max": 1 } }),
                "y_axis.max",
            ),
            (
                json!({ "type": "pie", "labels": ["a"], "series": [{ "name": "s", "values": [1] }], "y_axis": {} }),
                "y_axis",
            ),
            (
                json!({ "type": "bar", "labels": ["a"], "series": [{ "name": "s", "values": [1] }], "x_axis": {} }),
                "x_axis",
            ),
            (
                json!({ "type": "scatter", "series": [{ "name": "s", "points": [[1, 2]] }], "x_axis": { "decimals": 9 } }),
                "x_axis.decimals",
            ),
        ];
        for (value, field) in cases {
            match render_svg(&spec(value.clone())) {
                Err(ArtifactError::Spec { field: got, .. }) => assert_eq!(got, field, "{value}"),
                other => panic!("{value}: {other:?}"),
            }
        }
        let unknown =
            crate::kind::parse_spec::<Spec>(json!({ "type": "bar", "series": [], "colour": 1 }));
        assert!(unknown.is_err());
        let bad_type = crate::kind::parse_spec::<Spec>(json!({ "type": "pyramid", "series": [] }));
        assert!(bad_type.is_err());
    }

    #[test]
    fn too_much_data_is_a_limit_error() {
        let labels: Vec<String> = (0..MAX_LABELS + 1).map(|i| i.to_string()).collect();
        let value =
            json!({ "type": "bar", "labels": labels, "series": [{ "name": "s", "values": [] }] });
        assert!(matches!(
            render_svg(&spec(value)),
            Err(ArtifactError::Limit { .. })
        ));
        let series: Vec<Value> = (0..MAX_SERIES + 1)
            .map(|i| json!({ "name": i.to_string(), "values": [1] }))
            .collect();
        let value = json!({ "type": "bar", "labels": ["a"], "series": series });
        assert!(matches!(
            render_svg(&spec(value)),
            Err(ArtifactError::Limit { .. })
        ));
    }

    #[test]
    fn png_scale_out_of_range_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let root = Root::new(dir.path()).unwrap();
        let mut value = sales("bar");
        value["kind"] = json!("chart");
        value["output"] = json!("c.png");
        value["scale"] = json!(9);
        let error = crate::registry::make(value, &root).unwrap_err();
        assert!(error.to_string().contains("scale"), "{error}");
    }
}
