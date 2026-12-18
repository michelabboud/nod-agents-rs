//! `xlsx`: an Excel workbook with sheets, typed cells, formulas, number
//! formats, tables and native Excel charts, written by `rust_xlsxwriter`.
//!
//! A plain JSON string that starts with `=` is a formula; everything else is
//! stored as data. Literal text that starts with `=` goes through an object
//! cell (`{"text": "=..."}`), which is stored as a string with Excel's quote
//! prefix so the cell stays text even after someone edits it.

use std::collections::HashMap;

use rust_xlsxwriter::{
    Chart, ChartType, DocProperties, ExcelDateTime, Format, Formula, Table, TableColumn,
    TableStyle, Url, Workbook, Worksheet, XlsxError,
};
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::Value;

use crate::doc::safe_link;
use crate::error::{ArtifactError, Result};
use crate::kind::{Ctx, Kind, Produced};

/// Most sheets in one workbook.
pub const MAX_SHEETS: usize = 200;
/// Most cells in one workbook, across every sheet (header cells included).
pub const MAX_CELLS: usize = 2_000_000;
/// Excel's row limit per sheet.
pub const EXCEL_MAX_ROWS: usize = 1_048_576;
/// Excel's column limit per sheet.
pub const EXCEL_MAX_COLUMNS: usize = 16_384;
/// Excel's limit on the characters in one cell (UTF-16 units).
pub const EXCEL_MAX_TEXT_CHARS: usize = 32_767;
/// Excel's limit on the characters in one formula.
pub const EXCEL_MAX_FORMULA_CHARS: usize = 8_192;
/// Excel's limit on the characters in a sheet name.
pub const EXCEL_MAX_SHEET_NAME_CHARS: usize = 31;
/// Excel's limit on hyperlinks in one sheet.
pub const EXCEL_MAX_LINKS_PER_SHEET: usize = 65_530;
/// Excel's widest column, in character units.
pub const EXCEL_MAX_COLUMN_WIDTH: f64 = 255.0;
/// Longest number format string.
pub const MAX_NUMBER_FORMAT_CHARS: usize = 255;
/// Most distinct cell styles in one workbook (Excel allows about 64,000; a
/// spec that needs more is almost certainly generated wrongly).
pub const MAX_DISTINCT_FORMATS: usize = 4_000;
/// Most charts on one sheet.
pub const MAX_CHARTS_PER_SHEET: usize = 50;
/// Most series in one chart.
pub const MAX_SERIES_PER_CHART: usize = 50;
/// Smallest and largest chart side, in pixels.
pub const CHART_PIXELS: std::ops::RangeInclusive<u32> = 50..=4000;
/// Default chart size, in pixels (Excel's own default).
pub const DEFAULT_CHART_SIZE: (u32, u32) = (480, 288);
/// Longest workbook property (title, author), in characters.
pub const MAX_PROPERTY_CHARS: usize = 1_000;
/// Longest chart or axis title, in characters.
pub const MAX_CHART_TITLE_CHARS: usize = 255;
/// Automatic column widths stop at this many pixels (about 55 characters).
pub const AUTOFIT_MAX_PIXELS: u32 = 400;
/// Automatic column widths look at this many rows.
pub const AUTOFIT_MAX_ROWS: u32 = 2_000;
/// Default table style.
pub const DEFAULT_TABLE_STYLE: &str = "Medium9";
/// Fixed creation date stored in the file when the spec gives none, so the
/// same spec makes the same file.
pub const DEFAULT_CREATED: &str = "2000-01-01";

/// An Excel workbook.
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Spec {
    /// Workbook title, stored in the file properties (File > Info in Excel).
    #[serde(default)]
    pub title: Option<String>,
    /// Author, stored in the file properties.
    #[serde(default)]
    pub author: Option<String>,
    /// Creation date stored in the file properties, "YYYY-MM-DD". When absent
    /// a fixed date is stored so the same spec always makes the same file.
    #[serde(default)]
    pub created: Option<String>,
    /// The sheets, in tab order. At least one.
    pub sheets: Vec<Sheet>,
}

/// One worksheet.
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Sheet {
    /// Tab name: 1 to 31 characters, none of `[ ] : * ? / \`, not starting or
    /// ending with an apostrophe, unique in the workbook (case-insensitive),
    /// and not "History".
    pub name: String,
    /// Column settings, left to right (column A first). When any column has a
    /// `header`, row 1 is a bold header row and `rows` start on row 2.
    #[serde(default)]
    pub columns: Vec<Column>,
    /// The data, top to bottom; each row is a list of cells, left to right.
    /// A cell is a string, a number, true/false, null (empty), or an object
    /// (see the cell object). A string starting with "=" is a formula, for
    /// example "=SUM(B2:B9)"; to store literal text that starts with "=", use
    /// {"text": "=..."}.
    #[serde(default)]
    #[schemars(with = "Vec<Vec<Option<CellSchema>>>")]
    pub rows: Vec<Vec<Cell>>,
    /// Keep the header row visible while scrolling. Default: true when there
    /// is a header row.
    #[serde(default)]
    pub freeze_header: Option<bool>,
    /// Add filter buttons to the header row. Needs a header row; not used
    /// together with `table` (a table has its own filter buttons).
    #[serde(default)]
    pub autofilter: bool,
    /// Format the header row and the rows as an Excel table (banded rows,
    /// filter buttons). Needs a header row with unique, non-empty headers for
    /// every column that has data, and at least one data row.
    #[serde(default)]
    pub table: Option<TableSpec>,
    /// Native Excel charts drawn from ranges of this workbook.
    #[serde(default)]
    pub charts: Vec<ChartSpec>,
}

/// Settings for one column.
#[derive(Debug, Default, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Column {
    /// Header text shown in row 1 (bold). Empty for no header in this column.
    #[serde(default)]
    pub header: String,
    /// Column width in Excel character units, 1 to 255. Default: fitted to
    /// the content (up to about 55 characters).
    #[serde(default)]
    pub width: Option<f64>,
    /// Excel number format for the data cells of this column that have none
    /// of their own, for example "#,##0.00", "0.0%", "yyyy-mm-dd",
    /// "$#,##0".
    #[serde(default)]
    pub number_format: Option<String>,
}

/// Table settings.
#[derive(Debug, Default, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct TableSpec {
    /// Excel table style name: "Light1" to "Light21", "Medium1" to
    /// "Medium28", "Dark1" to "Dark11", or "None". Default "Medium9" (Excel's
    /// default blue).
    #[serde(default)]
    pub style: Option<String>,
}

/// Chart types.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ChartKind {
    /// Vertical bars.
    Column,
    /// Horizontal bars.
    Bar,
    /// Lines through the points.
    Line,
    /// One series as slices of a circle.
    Pie,
    /// Points at (x, y); `categories` are the x values and are required.
    Scatter,
    /// Filled area under a line.
    Area,
}

/// A native Excel chart.
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ChartSpec {
    /// Chart type.
    #[serde(rename = "type")]
    pub kind: ChartKind,
    /// Chart title.
    #[serde(default)]
    pub title: Option<String>,
    /// Range holding the category labels (x axis), for example "A2:A9".
    /// Ranges refer to this sheet; prefix another sheet's name to use it, for
    /// example "'Raw data'!A2:A9". Required for scatter charts.
    #[serde(default)]
    pub categories: Option<String>,
    /// One range per series, for example ["B2:B9", "C2:C9"]. A pie chart
    /// takes exactly one.
    pub values: Vec<String>,
    /// Legend name for each series, in the order of `values`.
    #[serde(default)]
    pub series_names: Vec<String>,
    /// Top-left cell the chart is drawn over, for example "E2".
    pub anchor: String,
    /// Chart size in pixels; default 480 x 288.
    #[serde(default)]
    pub size: Option<ChartSize>,
    /// Title of the horizontal axis (not used by pie charts).
    #[serde(default)]
    pub x_title: Option<String>,
    /// Title of the vertical axis (not used by pie charts).
    #[serde(default)]
    pub y_title: Option<String>,
}

/// Chart size in pixels.
#[derive(Debug, Clone, Copy, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ChartSize {
    /// Width in pixels, 50 to 4000.
    pub width: u32,
    /// Height in pixels, 50 to 4000.
    pub height: u32,
}

/// The shape a cell may take in the spec (used for the JSON Schema only;
/// cells are parsed by [`Cell`]).
#[derive(JsonSchema)]
#[serde(untagged)]
#[expect(dead_code, reason = "describes the cell shapes for the JSON Schema")]
enum CellSchema {
    /// Text; a string starting with "=" is a formula, such as "=A2*B2".
    Text(String),
    /// A number.
    Number(f64),
    /// TRUE or FALSE.
    Bool(bool),
    /// A cell with an explicit type or format.
    Object(CellObject),
}

/// A cell with an explicit type. Give exactly one of `text`, `value`,
/// `formula`, `date` or `link` (`link` may also have `text`).
#[derive(Debug, Default, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct CellObject {
    /// Literal text, never a formula, even when it starts with "=". With
    /// `link`, the text shown for the link.
    #[serde(default)]
    text: Option<String>,
    /// A number, usually with a `format`, for example {"value": 0.25,
    /// "format": "0%"}.
    #[serde(default)]
    value: Option<f64>,
    /// A formula, with or without the leading "=", for example "=SUM(B2:B9)".
    #[serde(default)]
    formula: Option<String>,
    /// A date "YYYY-MM-DD" or date and time "YYYY-MM-DDTHH:MM[:SS]", stored
    /// as a real Excel date. Default format "yyyy-mm-dd" (or with the time).
    #[serde(default)]
    date: Option<String>,
    /// A hyperlink: an https://, http:// or mailto: address.
    #[serde(default)]
    link: Option<String>,
    /// Excel number format for this cell, for example "0.0%", "#,##0.00",
    /// "dd/mm/yyyy". Not used with `text` or `link`.
    #[serde(default)]
    format: Option<String>,
    /// Bold. Not used with `link`.
    #[serde(default)]
    bold: bool,
}

/// How a cell is styled.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Style {
    pub format: Option<String>,
    pub bold: bool,
}

/// A parsed cell.
#[derive(Debug, Clone, PartialEq)]
pub enum Cell {
    Blank,
    Bool(bool, Style),
    Number(f64, Style),
    /// Text from a plain string (written as is).
    Text(String, Style),
    /// Text from `{"text": ...}`: written with the quote prefix when it
    /// starts with a character Excel would read as a formula.
    Literal(String, Style),
    /// Formula text without the leading `=`.
    Formula(String, Style),
    /// Date: year, month, day, and optional hour, minute, second.
    Date(DateParts, Style),
    Link {
        url: String,
        text: Option<String>,
    },
}

/// A calendar date with an optional time of day.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct DateParts {
    pub year: u16,
    pub month: u8,
    pub day: u8,
    pub time: Option<(u8, u8, u8)>,
}

impl<'de> Deserialize<'de> for Cell {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        let value = Value::deserialize(deserializer)?;
        Cell::from_value(value).map_err(serde::de::Error::custom)
    }
}

impl Cell {
    fn from_value(value: Value) -> std::result::Result<Self, String> {
        Ok(match value {
            Value::Null => Cell::Blank,
            Value::Bool(flag) => Cell::Bool(flag, Style::default()),
            Value::Number(number) => Cell::Number(
                number
                    .as_f64()
                    .ok_or_else(|| "the number is out of range".to_string())?,
                Style::default(),
            ),
            Value::String(text) => match text.strip_prefix('=') {
                Some(formula) if !formula.trim().is_empty() => {
                    Cell::Formula(formula.to_string(), Style::default())
                }
                _ => Cell::Text(text, Style::default()),
            },
            Value::Array(_) => {
                return Err(
                    "a cell is a string, number, boolean, null or object, not a list".into(),
                );
            }
            object @ Value::Object(_) => {
                let object: CellObject = serde_json::from_value(object)
                    .map_err(|error| format!("bad cell object: {error}"))?;
                object.into_cell()?
            }
        })
    }
}

impl CellObject {
    fn into_cell(self) -> std::result::Result<Cell, String> {
        let style = Style {
            format: self.format,
            bold: self.bold,
        };
        let kinds = [
            self.text.is_some() && self.link.is_none(),
            self.value.is_some(),
            self.formula.is_some(),
            self.date.is_some(),
            self.link.is_some(),
        ];
        if kinds.iter().filter(|set| **set).count() != 1 {
            return Err(
                "give exactly one of `text`, `value`, `formula`, `date` or `link` (with `link`, `text` is the shown text)"
                    .into(),
            );
        }
        if let Some(url) = self.link {
            if style.format.is_some() || style.bold {
                return Err("`format` and `bold` are not used with `link`".into());
            }
            return Ok(Cell::Link {
                url,
                text: self.text,
            });
        }
        if let Some(text) = self.text {
            if style.format.is_some() {
                return Err("`format` is not used with `text`".into());
            }
            return Ok(Cell::Literal(text, style));
        }
        if let Some(value) = self.value {
            return Ok(Cell::Number(value, style));
        }
        if let Some(formula) = self.formula {
            let formula = formula.strip_prefix('=').unwrap_or(&formula).to_string();
            if formula.trim().is_empty() {
                return Err("`formula` is empty".into());
            }
            return Ok(Cell::Formula(formula, style));
        }
        match self.date {
            Some(date) => Ok(Cell::Date(parse_date(&date)?, style)),
            None => Err("the cell object is empty".into()),
        }
    }
}

/// Parses "YYYY-MM-DD" with an optional "THH:MM" or "THH:MM:SS" (a space
/// may replace the `T`).
fn parse_date(raw: &str) -> std::result::Result<DateParts, String> {
    let bad = || format!("`{raw}` is not a date like 2026-12-18 or 2026-12-18T09:30");
    let raw = raw.trim();
    let (date, time) = match raw.split_once(['T', ' ']) {
        Some((date, time)) => (date, Some(time)),
        None => (raw, None),
    };
    let mut parts = date.split('-');
    let (Some(year), Some(month), Some(day), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return Err(bad());
    };
    if year.len() != 4 || month.len() != 2 || day.len() != 2 {
        return Err(bad());
    }
    let year: u16 = year.parse().map_err(|_| bad())?;
    let month: u8 = month.parse().map_err(|_| bad())?;
    let day: u8 = day.parse().map_err(|_| bad())?;
    let time = match time {
        None => None,
        Some(time) => {
            let mut parts = time.split(':');
            let hour: u8 = parts.next().ok_or_else(bad)?.parse().map_err(|_| bad())?;
            let minute: u8 = parts.next().ok_or_else(bad)?.parse().map_err(|_| bad())?;
            let second: u8 = match parts.next() {
                Some(second) => second.parse().map_err(|_| bad())?,
                None => 0,
            };
            if parts.next().is_some() || hour > 23 || minute > 59 || second > 59 {
                return Err(bad());
            }
            Some((hour, minute, second))
        }
    };
    let parts = DateParts {
        year,
        month,
        day,
        time,
    };
    // Validates the calendar (month length, leap years, Excel's 1900..9999).
    excel_date(&parts).map_err(|error| format!("{}: {error}", bad()))?;
    Ok(parts)
}

fn excel_date(parts: &DateParts) -> std::result::Result<ExcelDateTime, XlsxError> {
    let date = ExcelDateTime::from_ymd(parts.year, parts.month, parts.day)?;
    match parts.time {
        Some((hour, minute, second)) => date.and_hms(u16::from(hour), minute, second),
        None => Ok(date),
    }
}

pub struct Xlsx;

impl Kind for Xlsx {
    const NAME: &'static str = "xlsx";
    const SUMMARY: &'static str = "Excel workbook (.xlsx): sheets of typed cells, formulas, number formats, tables, native charts.";
    const EXTENSIONS: &'static [&'static str] = &["xlsx"];
    type Spec = Spec;

    fn make(spec: Spec, _ctx: &Ctx<'_>) -> Result<Produced> {
        Ok(Produced::Bytes(render(&spec)?))
    }
}

fn utf16_len(text: &str) -> usize {
    text.encode_utf16().count()
}

fn char_limit(field: &str, text: &str, max: usize) -> Result<()> {
    if utf16_len(text) > max {
        return Err(ArtifactError::spec(
            field,
            format!("is longer than {max} characters"),
        ));
    }
    Ok(())
}

/// The sheet-name rules Excel enforces.
fn check_sheet_name(field: &str, name: &str) -> Result<()> {
    let problem = if name.trim().is_empty() {
        Some("is empty")
    } else if utf16_len(name) > EXCEL_MAX_SHEET_NAME_CHARS {
        Some("is longer than 31 characters")
    } else if name.contains(['[', ']', ':', '*', '?', '/', '\\']) {
        Some("contains one of [ ] : * ? / \\")
    } else if name.chars().any(char::is_control) {
        Some("contains a control character")
    } else if name.starts_with('\'') || name.ends_with('\'') {
        Some("starts or ends with an apostrophe")
    } else if name.eq_ignore_ascii_case("history") {
        Some("\"History\" is reserved by Excel")
    } else {
        None
    };
    match problem {
        Some(problem) => Err(ArtifactError::spec(field, problem)),
        None => Ok(()),
    }
}

/// A cell address `A1` (dollar signs allowed) as zero-based (row, column).
fn parse_cell_ref(raw: &str) -> Option<(u32, u16)> {
    let clean: String = raw.trim().chars().filter(|c| *c != '$').collect();
    let split = clean.find(|c: char| c.is_ascii_digit())?;
    let (letters, digits) = clean.split_at(split);
    if letters.is_empty() || letters.len() > 3 || !letters.chars().all(|c| c.is_ascii_alphabetic())
    {
        return None;
    }
    if digits.is_empty() || digits.len() > 7 || !digits.chars().all(|c| c.is_ascii_digit()) {
        return None;
    }
    let mut column: usize = 0;
    for letter in letters.chars() {
        column = column * 26 + (letter.to_ascii_uppercase() as usize - 'A' as usize + 1);
    }
    let row: usize = digits.parse().ok()?;
    if row == 0 || row > EXCEL_MAX_ROWS || column == 0 || column > EXCEL_MAX_COLUMNS {
        return None;
    }
    Some((
        u32::try_from(row - 1).ok()?,
        u16::try_from(column - 1).ok()?,
    ))
}

/// A range in a chart: the sheet it is on and its corners.
#[derive(Debug, Clone, PartialEq, Eq)]
struct SheetRange {
    sheet: String,
    first: (u32, u16),
    last: (u32, u16),
}

/// Parses `A2:A9`, `$A$2:$A$9`, `B3` or `Sheet name!A2:A9` /
/// `'Sheet name'!A2:A9`. The sheet must be one of `sheets`.
fn parse_range(
    raw: &str,
    current: &str,
    sheets: &[&str],
) -> std::result::Result<SheetRange, String> {
    let raw = raw.trim();
    let (sheet, cells) = match raw.rsplit_once('!') {
        Some((sheet, cells)) => {
            let sheet = sheet
                .strip_prefix('\'')
                .and_then(|s| s.strip_suffix('\''))
                .map(|s| s.replace("''", "'"))
                .unwrap_or_else(|| sheet.to_string());
            let Some(found) = sheets.iter().find(|name| name.eq_ignore_ascii_case(&sheet)) else {
                return Err(format!("no sheet named `{sheet}` in this workbook"));
            };
            (found.to_string(), cells)
        }
        None => (current.to_string(), raw),
    };
    let (first, last) = match cells.split_once(':') {
        Some((first, last)) => (first, last),
        None => (cells, cells),
    };
    let bad = || format!("`{raw}` is not a range like A2:A9");
    let first = parse_cell_ref(first).ok_or_else(bad)?;
    let last = parse_cell_ref(last).ok_or_else(bad)?;
    if first.0 > last.0 || first.1 > last.1 {
        return Err(format!(
            "`{raw}`: the first cell must be above and left of the last"
        ));
    }
    Ok(SheetRange { sheet, first, last })
}

/// Every table style name Excel knows, with its `rust_xlsxwriter` value.
fn table_style(name: &str) -> Option<TableStyle> {
    use TableStyle::*;
    const STYLES: [TableStyle; 61] = [
        None, Light1, Light2, Light3, Light4, Light5, Light6, Light7, Light8, Light9, Light10,
        Light11, Light12, Light13, Light14, Light15, Light16, Light17, Light18, Light19, Light20,
        Light21, Medium1, Medium2, Medium3, Medium4, Medium5, Medium6, Medium7, Medium8, Medium9,
        Medium10, Medium11, Medium12, Medium13, Medium14, Medium15, Medium16, Medium17, Medium18,
        Medium19, Medium20, Medium21, Medium22, Medium23, Medium24, Medium25, Medium26, Medium27,
        Medium28, Dark1, Dark2, Dark3, Dark4, Dark5, Dark6, Dark7, Dark8, Dark9, Dark10, Dark11,
    ];
    let wanted = name.trim();
    let wanted = wanted
        .strip_prefix("TableStyle")
        .unwrap_or(wanted)
        .to_ascii_lowercase();
    STYLES.into_iter().find(|style| {
        let shown = style.to_string();
        let shown = shown.strip_prefix("TableStyle").unwrap_or(&shown);
        shown.to_ascii_lowercase() == wanted || (wanted == "none" && *style == None)
    })
}

/// Formats are created once per distinct style and reused.
struct Formats {
    cache: HashMap<(Option<String>, bool, bool), Format>,
}

impl Formats {
    fn new() -> Self {
        Self {
            cache: HashMap::new(),
        }
    }

    fn get(
        &mut self,
        number_format: Option<&str>,
        bold: bool,
        quote: bool,
    ) -> Result<Option<Format>> {
        if number_format.is_none() && !bold && !quote {
            return Ok(None);
        }
        let key = (number_format.map(str::to_string), bold, quote);
        if let Some(format) = self.cache.get(&key) {
            return Ok(Some(format.clone()));
        }
        if self.cache.len() >= MAX_DISTINCT_FORMATS {
            return Err(ArtifactError::limit(format!(
                "more than {MAX_DISTINCT_FORMATS} distinct cell formats"
            )));
        }
        let mut format = Format::new();
        if let Some(number_format) = number_format {
            format = format.set_num_format(number_format);
        }
        if bold {
            format = format.set_bold();
        }
        if quote {
            format = format.set_quote_prefix();
        }
        self.cache.insert(key, format.clone());
        Ok(Some(format))
    }
}

/// Maps a writer error at a spec location.
fn at(field: impl Into<String>) -> impl FnOnce(XlsxError) -> ArtifactError {
    let field = field.into();
    move |error| ArtifactError::spec(field, error.to_string())
}

fn validate(spec: &Spec) -> Result<()> {
    if spec.sheets.is_empty() {
        return Err(ArtifactError::spec("sheets", "needs at least one sheet"));
    }
    if spec.sheets.len() > MAX_SHEETS {
        return Err(ArtifactError::limit(format!(
            "more than {MAX_SHEETS} sheets"
        )));
    }
    for (field, value) in [("title", &spec.title), ("author", &spec.author)] {
        if let Some(value) = value {
            char_limit(field, value, MAX_PROPERTY_CHARS)?;
        }
    }
    if let Some(created) = &spec.created {
        parse_date(created).map_err(|message| ArtifactError::spec("created", message))?;
    }
    let mut seen: Vec<String> = Vec::new();
    let mut cells = 0usize;
    for (index, sheet) in spec.sheets.iter().enumerate() {
        let base = format!("sheets[{index}]");
        check_sheet_name(&format!("{base}.name"), &sheet.name)?;
        let lower = sheet.name.to_lowercase();
        if seen.contains(&lower) {
            return Err(ArtifactError::spec(
                format!("{base}.name"),
                format!(
                    "`{}` is used by another sheet (names are case-insensitive)",
                    sheet.name
                ),
            ));
        }
        seen.push(lower);
        cells = cells.saturating_add(validate_sheet(sheet, &base)?);
        if cells > MAX_CELLS {
            return Err(ArtifactError::limit(format!(
                "more than {MAX_CELLS} cells in the workbook"
            )));
        }
    }
    let names: Vec<&str> = spec.sheets.iter().map(|s| s.name.as_str()).collect();
    for (index, sheet) in spec.sheets.iter().enumerate() {
        validate_charts(sheet, &format!("sheets[{index}]"), &names)?;
    }
    Ok(())
}

fn has_header(sheet: &Sheet) -> bool {
    sheet.columns.iter().any(|c| !c.header.is_empty())
}

/// Checks one sheet's columns, cells and table; returns its cell count.
fn validate_sheet(sheet: &Sheet, base: &str) -> Result<usize> {
    if sheet.columns.len() > EXCEL_MAX_COLUMNS {
        return Err(ArtifactError::limit(format!(
            "{base}.columns has more than {EXCEL_MAX_COLUMNS} columns (Excel's limit)"
        )));
    }
    for (index, column) in sheet.columns.iter().enumerate() {
        let field = format!("{base}.columns[{index}]");
        char_limit(
            &format!("{field}.header"),
            &column.header,
            EXCEL_MAX_TEXT_CHARS,
        )?;
        if let Some(width) = column.width
            && !(1.0..=EXCEL_MAX_COLUMN_WIDTH).contains(&width)
        {
            return Err(ArtifactError::spec(
                format!("{field}.width"),
                "must be 1 to 255",
            ));
        }
        if let Some(format) = &column.number_format {
            check_number_format(&format!("{field}.number_format"), format)?;
        }
    }
    let header_rows = usize::from(has_header(sheet));
    if sheet.rows.len() + header_rows > EXCEL_MAX_ROWS {
        return Err(ArtifactError::limit(format!(
            "{base}.rows has more rows than Excel's limit of {EXCEL_MAX_ROWS}"
        )));
    }
    let mut cells = sheet.columns.len();
    let mut links = 0usize;
    for (r, row) in sheet.rows.iter().enumerate() {
        if row.len() > EXCEL_MAX_COLUMNS {
            return Err(ArtifactError::limit(format!(
                "{base}.rows[{r}] has more than {EXCEL_MAX_COLUMNS} cells (Excel's limit)"
            )));
        }
        cells = cells.saturating_add(row.len());
        if cells > MAX_CELLS {
            return Err(ArtifactError::limit(format!("more than {MAX_CELLS} cells")));
        }
        for (c, cell) in row.iter().enumerate() {
            let field = format!("{base}.rows[{r}][{c}]");
            validate_cell(cell, &field)?;
            if matches!(cell, Cell::Link { .. }) {
                links += 1;
                if links > EXCEL_MAX_LINKS_PER_SHEET {
                    return Err(ArtifactError::limit(format!(
                        "{base} has more than {EXCEL_MAX_LINKS_PER_SHEET} links (Excel's limit)"
                    )));
                }
            }
        }
    }
    if sheet.table.is_some() || sheet.autofilter {
        let what = if sheet.table.is_some() {
            "table"
        } else {
            "autofilter"
        };
        if !has_header(sheet) {
            return Err(ArtifactError::spec(
                format!("{base}.{what}"),
                "needs a header row: give `columns` with `header` texts",
            ));
        }
        if sheet.rows.is_empty() {
            return Err(ArtifactError::spec(
                format!("{base}.{what}"),
                "needs at least one data row",
            ));
        }
    }
    if sheet.table.is_some() && sheet.autofilter {
        return Err(ArtifactError::spec(
            format!("{base}.autofilter"),
            "a table has its own filter buttons; drop `autofilter`",
        ));
    }
    if let Some(table) = &sheet.table {
        let width = data_width(sheet);
        let mut headers: Vec<String> = Vec::new();
        for index in 0..width {
            let header = sheet
                .columns
                .get(index)
                .map(|c| c.header.trim())
                .unwrap_or("");
            if header.is_empty() {
                return Err(ArtifactError::spec(
                    format!("{base}.columns[{index}].header"),
                    "a table needs a non-empty header for every column that has data",
                ));
            }
            let lower = header.to_lowercase();
            if headers.contains(&lower) {
                return Err(ArtifactError::spec(
                    format!("{base}.columns[{index}].header"),
                    "table headers must be unique (case-insensitive)",
                ));
            }
            headers.push(lower);
        }
        if let Some(style) = &table.style
            && table_style(style).is_none()
        {
            return Err(ArtifactError::spec(
                format!("{base}.table.style"),
                "must be Light1..Light21, Medium1..Medium28, Dark1..Dark11 or None",
            ));
        }
    }
    if sheet.charts.len() > MAX_CHARTS_PER_SHEET {
        return Err(ArtifactError::limit(format!(
            "{base}.charts has more than {MAX_CHARTS_PER_SHEET} charts"
        )));
    }
    Ok(cells)
}

fn check_number_format(field: &str, format: &str) -> Result<()> {
    if format.trim().is_empty() {
        return Err(ArtifactError::spec(field, "is empty"));
    }
    if format.chars().any(char::is_control) {
        return Err(ArtifactError::spec(field, "contains a control character"));
    }
    char_limit(field, format, MAX_NUMBER_FORMAT_CHARS)
}

fn validate_cell(cell: &Cell, field: &str) -> Result<()> {
    let style = match cell {
        Cell::Blank => return Ok(()),
        Cell::Bool(_, style) | Cell::Date(_, style) => style,
        Cell::Number(value, style) => {
            if !value.is_finite() {
                return Err(ArtifactError::spec(field, "the number is not finite"));
            }
            style
        }
        Cell::Text(text, style) | Cell::Literal(text, style) => {
            char_limit(field, text, EXCEL_MAX_TEXT_CHARS)?;
            style
        }
        Cell::Formula(formula, style) => {
            // +1: Excel's limit counts the leading `=`.
            if utf16_len(formula) + 1 > EXCEL_MAX_FORMULA_CHARS {
                return Err(ArtifactError::spec(
                    field,
                    format!(
                        "the formula is longer than {EXCEL_MAX_FORMULA_CHARS} characters (Excel's limit)"
                    ),
                ));
            }
            style
        }
        Cell::Link { url, text } => {
            if safe_link(url).is_none() {
                return Err(ArtifactError::spec(
                    format!("{field}.link"),
                    "only https://, http:// and mailto: links are allowed",
                ));
            }
            if let Some(text) = text {
                char_limit(&format!("{field}.text"), text, EXCEL_MAX_TEXT_CHARS)?;
            }
            return Ok(());
        }
    };
    if let Some(format) = &style.format {
        check_number_format(&format!("{field}.format"), format)?;
    }
    Ok(())
}

/// Columns that hold data: the widest row, or the column settings when wider.
fn data_width(sheet: &Sheet) -> usize {
    let widest = sheet.rows.iter().map(Vec::len).max().unwrap_or(0);
    let headers = sheet
        .columns
        .iter()
        .rposition(|c| !c.header.is_empty())
        .map_or(0, |i| i + 1);
    widest.max(headers)
}

fn validate_charts(sheet: &Sheet, base: &str, names: &[&str]) -> Result<()> {
    for (index, chart) in sheet.charts.iter().enumerate() {
        let field = format!("{base}.charts[{index}]");
        if chart.values.is_empty() {
            return Err(ArtifactError::spec(
                format!("{field}.values"),
                "needs at least one range",
            ));
        }
        if chart.values.len() > MAX_SERIES_PER_CHART {
            return Err(ArtifactError::limit(format!(
                "{field}.values has more than {MAX_SERIES_PER_CHART} series"
            )));
        }
        if chart.kind == ChartKind::Pie && chart.values.len() != 1 {
            return Err(ArtifactError::spec(
                format!("{field}.values"),
                "a pie chart takes exactly one range",
            ));
        }
        if chart.kind == ChartKind::Scatter && chart.categories.is_none() {
            return Err(ArtifactError::spec(
                format!("{field}.categories"),
                "a scatter chart needs `categories` (the x values)",
            ));
        }
        if chart.series_names.len() > chart.values.len() {
            return Err(ArtifactError::spec(
                format!("{field}.series_names"),
                "has more names than `values` has ranges",
            ));
        }
        for (name_index, name) in chart.series_names.iter().enumerate() {
            char_limit(
                &format!("{field}.series_names[{name_index}]"),
                name,
                MAX_CHART_TITLE_CHARS,
            )?;
        }
        for (key, value) in [
            ("title", &chart.title),
            ("x_title", &chart.x_title),
            ("y_title", &chart.y_title),
        ] {
            if let Some(value) = value {
                char_limit(&format!("{field}.{key}"), value, MAX_CHART_TITLE_CHARS)?;
            }
        }
        if let Some(categories) = &chart.categories {
            parse_range(categories, &sheet.name, names)
                .map_err(|m| ArtifactError::spec(format!("{field}.categories"), m))?;
        }
        for (value_index, values) in chart.values.iter().enumerate() {
            parse_range(values, &sheet.name, names)
                .map_err(|m| ArtifactError::spec(format!("{field}.values[{value_index}]"), m))?;
        }
        if parse_cell_ref(&chart.anchor).is_none() {
            return Err(ArtifactError::spec(
                format!("{field}.anchor"),
                "must be a cell like E2",
            ));
        }
        if let Some(size) = chart.size
            && (!CHART_PIXELS.contains(&size.width) || !CHART_PIXELS.contains(&size.height))
        {
            return Err(ArtifactError::spec(
                format!("{field}.size"),
                "width and height must be 50 to 4000 pixels",
            ));
        }
    }
    Ok(())
}

fn render(spec: &Spec) -> Result<Vec<u8>> {
    validate(spec)?;
    let mut workbook = Workbook::new();
    let created = match &spec.created {
        Some(created) => parse_date(created).map_err(|m| ArtifactError::spec("created", m))?,
        None => parse_date(DEFAULT_CREATED).map_err(ArtifactError::failed)?,
    };
    let created = excel_date(&created).map_err(at("created"))?;
    let mut properties = DocProperties::new().set_creation_datetime(&created);
    if let Some(title) = &spec.title {
        properties = properties.set_title(title);
    }
    if let Some(author) = &spec.author {
        properties = properties.set_author(author);
    }
    workbook.set_properties(&properties);

    let mut formats = Formats::new();
    let names: Vec<&str> = spec.sheets.iter().map(|s| s.name.as_str()).collect();
    for (index, sheet) in spec.sheets.iter().enumerate() {
        let worksheet = workbook.add_worksheet();
        write_sheet(
            worksheet,
            sheet,
            &names,
            &format!("sheets[{index}]"),
            &mut formats,
        )?;
    }
    workbook
        .save_to_buffer()
        .map_err(|error| ArtifactError::failed(format!("writing the workbook failed: {error}")))
}

fn write_sheet(
    worksheet: &mut Worksheet,
    sheet: &Sheet,
    names: &[&str],
    base: &str,
    formats: &mut Formats,
) -> Result<()> {
    // An empty cached result makes LibreOffice and other viewers compute
    // formulas on load instead of showing 0 (Excel always recalculates).
    worksheet.set_formula_result_default("");
    worksheet
        .set_name(&sheet.name)
        .map_err(at(format!("{base}.name")))?;
    let header = has_header(sheet);
    let first_data_row: u32 = u32::from(header);
    let bold = formats.get(None, true, false)?;

    if header && sheet.table.is_none() {
        for (c, column) in sheet.columns.iter().enumerate() {
            if column.header.is_empty() {
                continue;
            }
            let col = col_num(c)?;
            let field = format!("{base}.columns[{c}].header");
            match &bold {
                Some(bold) => worksheet.write_string_with_format(0, col, &column.header, bold),
                None => worksheet.write_string(0, col, &column.header),
            }
            .map_err(at(field))?;
        }
    }

    for (r, row) in sheet.rows.iter().enumerate() {
        let row_num = u32::try_from(r)
            .ok()
            .and_then(|r| r.checked_add(first_data_row))
            .ok_or_else(|| ArtifactError::limit("too many rows"))?;
        for (c, cell) in row.iter().enumerate() {
            let column_format = sheet
                .columns
                .get(c)
                .and_then(|col| col.number_format.as_deref());
            write_cell(
                worksheet,
                row_num,
                col_num(c)?,
                cell,
                column_format,
                formats,
            )
            .map_err(at(format!("{base}.rows[{r}][{c}]")))?;
        }
    }

    let width = data_width(sheet);
    if let Some(table) = &sheet.table {
        let columns: Vec<TableColumn> = (0..width)
            .map(|c| {
                TableColumn::new()
                    .set_header(sheet.columns.get(c).map_or("", |col| col.header.trim()))
            })
            .collect();
        let style = table
            .style
            .as_deref()
            .and_then(table_style)
            .or_else(|| table_style(DEFAULT_TABLE_STYLE))
            .unwrap_or(TableStyle::Medium9);
        let table = Table::new().set_columns(&columns).set_style(style);
        let last_row = last_row_num(sheet, first_data_row)?;
        worksheet
            .add_table(0, 0, last_row, col_num(width.saturating_sub(1))?, &table)
            .map_err(at(format!("{base}.table")))?;
    } else if sheet.autofilter {
        let last_row = last_row_num(sheet, first_data_row)?;
        worksheet
            .autofilter(0, 0, last_row, col_num(width.saturating_sub(1))?)
            .map_err(at(format!("{base}.autofilter")))?;
    }

    if header && sheet.freeze_header.unwrap_or(true) {
        worksheet
            .set_freeze_panes(1, 0)
            .map_err(at(format!("{base}.freeze_header")))?;
    }

    worksheet
        .set_autofit_max_width(AUTOFIT_MAX_PIXELS)
        .set_autofit_max_row(AUTOFIT_MAX_ROWS)
        .autofit();
    for (c, column) in sheet.columns.iter().enumerate() {
        if let Some(width) = column.width {
            worksheet
                .set_column_width(col_num(c)?, width)
                .map_err(at(format!("{base}.columns[{c}].width")))?;
        }
    }

    for (index, chart) in sheet.charts.iter().enumerate() {
        insert_chart(
            worksheet,
            sheet,
            names,
            chart,
            &format!("{base}.charts[{index}]"),
        )?;
    }
    Ok(())
}

fn last_row_num(sheet: &Sheet, first_data_row: u32) -> Result<u32> {
    u32::try_from(sheet.rows.len())
        .ok()
        .and_then(|rows| rows.checked_add(first_data_row))
        .and_then(|end| end.checked_sub(1))
        .ok_or_else(|| ArtifactError::limit("too many rows"))
}

fn col_num(index: usize) -> Result<u16> {
    u16::try_from(index)
        .ok()
        .filter(|c| usize::from(*c) < EXCEL_MAX_COLUMNS)
        .ok_or_else(|| ArtifactError::limit(format!("more than {EXCEL_MAX_COLUMNS} columns")))
}

/// Characters Excel reads as the start of a formula when someone types them.
fn looks_like_formula(text: &str) -> bool {
    text.starts_with(['=', '+', '-', '@'])
}

fn write_cell(
    worksheet: &mut Worksheet,
    row: u32,
    col: u16,
    cell: &Cell,
    column_format: Option<&str>,
    formats: &mut Formats,
) -> std::result::Result<(), XlsxError> {
    // A format-cache limit is reported as a writer parameter error at the cell.
    let mut format = |number_format: Option<&str>, bold: bool, quote: bool| {
        formats
            .get(number_format, bold, quote)
            .map_err(|error| XlsxError::ParameterError(error.to_string()))
    };
    match cell {
        Cell::Blank => {}
        Cell::Bool(flag, style) => match format(style.format.as_deref(), style.bold, false)? {
            Some(f) => {
                worksheet.write_boolean_with_format(row, col, *flag, &f)?;
            }
            None => {
                worksheet.write_boolean(row, col, *flag)?;
            }
        },
        Cell::Number(number, style) => {
            let number_format = style.format.as_deref().or(column_format);
            match format(number_format, style.bold, false)? {
                Some(f) => worksheet.write_number_with_format(row, col, *number, &f)?,
                None => worksheet.write_number(row, col, *number)?,
            };
        }
        Cell::Text(text, style) => match format(None, style.bold, false)? {
            Some(f) => {
                worksheet.write_string_with_format(row, col, text, &f)?;
            }
            None => {
                worksheet.write_string(row, col, text)?;
            }
        },
        Cell::Literal(text, style) => {
            match format(None, style.bold, looks_like_formula(text))? {
                Some(f) => worksheet.write_string_with_format(row, col, text, &f)?,
                None => worksheet.write_string(row, col, text)?,
            };
        }
        Cell::Formula(formula, style) => {
            let number_format = style.format.as_deref().or(column_format);
            let formula = Formula::new(formula);
            match format(number_format, style.bold, false)? {
                Some(f) => worksheet.write_formula_with_format(row, col, formula, &f)?,
                None => worksheet.write_formula(row, col, formula)?,
            };
        }
        Cell::Date(parts, style) => {
            let default = if parts.time.is_some() {
                "yyyy-mm-dd hh:mm:ss"
            } else {
                "yyyy-mm-dd"
            };
            let number_format = style.format.as_deref().or(column_format).unwrap_or(default);
            let date = excel_date(parts)?;
            if let Some(f) = format(Some(number_format), style.bold, false)? {
                worksheet.write_datetime_with_format(row, col, &date, &f)?;
            }
        }
        Cell::Link { url, text } => {
            let shown = text.clone().unwrap_or_else(|| url.clone());
            worksheet.write_url_with_text(row, col, Url::new(url.trim()), shown)?;
        }
    }
    Ok(())
}

fn insert_chart(
    worksheet: &mut Worksheet,
    sheet: &Sheet,
    names: &[&str],
    spec: &ChartSpec,
    field: &str,
) -> Result<()> {
    let range = |raw: &str, name: &str| -> Result<SheetRange> {
        parse_range(raw, &sheet.name, names).map_err(|m| ArtifactError::spec(name, m))
    };
    let mut chart = Chart::new(match spec.kind {
        ChartKind::Column => ChartType::Column,
        ChartKind::Bar => ChartType::Bar,
        ChartKind::Line => ChartType::Line,
        ChartKind::Pie => ChartType::Pie,
        ChartKind::Scatter => ChartType::Scatter,
        ChartKind::Area => ChartType::Area,
    });
    let categories = match &spec.categories {
        Some(raw) => Some(range(raw, &format!("{field}.categories"))?),
        None => None,
    };
    for (index, raw) in spec.values.iter().enumerate() {
        let values = range(raw, &format!("{field}.values[{index}]"))?;
        let series = chart.add_series();
        series.set_values((
            values.sheet.as_str(),
            values.first.0,
            values.first.1,
            values.last.0,
            values.last.1,
        ));
        if let Some(categories) = &categories {
            series.set_categories((
                categories.sheet.as_str(),
                categories.first.0,
                categories.first.1,
                categories.last.0,
                categories.last.1,
            ));
        }
        if let Some(name) = spec.series_names.get(index) {
            series.set_name(literal_chart_text(name).as_str());
        }
    }
    if let Some(title) = &spec.title {
        chart.title().set_name(literal_chart_text(title).as_str());
    }
    if spec.kind != ChartKind::Pie {
        if let Some(title) = &spec.x_title {
            chart.x_axis().set_name(literal_chart_text(title).as_str());
        }
        if let Some(title) = &spec.y_title {
            chart.y_axis().set_name(literal_chart_text(title).as_str());
        }
    }
    let (width, height) = spec
        .size
        .map_or(DEFAULT_CHART_SIZE, |size| (size.width, size.height));
    chart.set_width(width).set_height(height);
    let (row, col) = parse_cell_ref(&spec.anchor)
        .ok_or_else(|| ArtifactError::spec(format!("{field}.anchor"), "must be a cell like E2"))?;
    worksheet
        .insert_chart(row, col, &chart)
        .map_err(at(format!("{field}.anchor")))?;
    Ok(())
}

/// A chart title or series name is text, never a cell reference. The writer
/// reads a string that parses as `Sheet!A1` as a reference to that cell, so
/// in such text the `!` is swapped for the look-alike `ǃ` (U+01C3) and a
/// leading `=` is dropped.
fn literal_chart_text(text: &str) -> String {
    let text = text.trim_start_matches('=');
    if text.contains('!') {
        let (_, cells) = text.rsplit_once('!').unwrap_or(("", text));
        let cells_only = cells.split(':').all(|part| parse_cell_ref(part).is_some());
        if cells_only {
            return text.replace('!', "\u{01C3}");
        }
    }
    text.to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use calamine::{Data, Reader, Xlsx as XlsxReader, open_workbook_from_rs};
    use std::io::Cursor;

    fn spec(value: Value) -> Spec {
        crate::kind::parse_spec(value).unwrap()
    }

    fn open(bytes: Vec<u8>) -> XlsxReader<Cursor<Vec<u8>>> {
        open_workbook_from_rs(Cursor::new(bytes)).unwrap()
    }

    fn zip_part(bytes: &[u8], name: &str) -> String {
        let mut archive = zip::ZipArchive::new(Cursor::new(bytes)).unwrap();
        let mut file = archive.by_name(name).unwrap();
        let mut out = String::new();
        std::io::Read::read_to_string(&mut file, &mut out).unwrap();
        out
    }

    #[test]
    fn writes_typed_cells_formulas_and_headers_that_read_back() {
        let bytes = render(&spec(serde_json::json!({
            "title": "Sales",
            "author": "Nod",
            "sheets": [{
                "name": "Q4 sales",
                "columns": [
                    { "header": "Region" },
                    { "header": "Revenue", "number_format": "#,##0.00", "width": 14 },
                    { "header": "Share" },
                    { "header": "Day" },
                    { "header": "Ok" }
                ],
                "rows": [
                    ["North", 1200.5, { "value": 0.25, "format": "0%" }, { "date": "2026-12-18" }, true],
                    ["South", 800, { "value": 0.75, "format": "0%" }, { "date": "2026-12-19T09:30" }, false],
                    [{ "text": "Total", "bold": true }, "=SUM(B2:B3)", null, null, null],
                    [{ "link": "https://example.org/x", "text": "site" }]
                ]
            }]
        })))
        .unwrap();
        let mut book = open(bytes.clone());
        assert_eq!(book.sheet_names(), vec!["Q4 sales".to_string()]);
        let range = book.worksheet_range("Q4 sales").unwrap();
        assert_eq!(range.get((0, 1)), Some(&Data::String("Revenue".into())));
        assert_eq!(range.get((1, 0)), Some(&Data::String("North".into())));
        assert_eq!(range.get((1, 1)), Some(&Data::Float(1200.5)));
        assert_eq!(range.get((1, 4)), Some(&Data::Bool(true)));
        assert!(
            matches!(range.get((1, 3)), Some(Data::DateTime(_))),
            "{:?}",
            range.get((1, 3))
        );
        assert_eq!(range.get((4, 0)), Some(&Data::String("site".into())));
        let formulas = book.worksheet_formula("Q4 sales").unwrap();
        let sum = formulas
            .cells()
            .find(|(_, _, f)| !f.is_empty())
            .map(|(_, _, f)| f.clone());
        assert_eq!(sum.as_deref(), Some("SUM(B2:B3)"));
        let core = zip_part(&bytes, "docProps/core.xml");
        assert!(core.contains("<dc:title>Sales</dc:title>"), "{core}");
        assert!(core.contains("<dc:creator>Nod</dc:creator>"), "{core}");
        let sheet = zip_part(&bytes, "xl/worksheets/sheet1.xml");
        assert!(sheet.contains("<pane"), "header is frozen");
        assert!(
            sheet.contains("<f>SUM(B2:B3)</f><v></v>"),
            "no stale cached result, so viewers recalculate: {sheet}"
        );
        let rels = zip_part(&bytes, "xl/worksheets/_rels/sheet1.xml.rels");
        assert!(rels.contains("https://example.org/x"));
    }

    #[test]
    fn literal_text_starting_with_equals_stays_text() {
        let bytes = render(&spec(serde_json::json!({
            "sheets": [{
                "name": "S",
                "rows": [[
                    { "text": "=not a formula" },
                    { "text": "=HYPERLINK(\"http://evil.example\",\"click\")" },
                    "<b>&amp; \u{1} 'quoted'"
                ]]
            }]
        })))
        .unwrap();
        let mut book = open(bytes.clone());
        let range = book.worksheet_range("S").unwrap();
        assert_eq!(
            range.get((0, 0)),
            Some(&Data::String("=not a formula".into()))
        );
        assert_eq!(
            range.get((0, 1)),
            Some(&Data::String(
                "=HYPERLINK(\"http://evil.example\",\"click\")".into()
            ))
        );
        assert_eq!(
            range.get((0, 2)),
            Some(&Data::String("<b>&amp; \u{1} 'quoted'".into()))
        );
        let formulas = book.worksheet_formula("S").unwrap();
        assert!(
            formulas.cells().all(|(_, _, f)| f.is_empty()),
            "no formula was stored"
        );
        let sheet = zip_part(&bytes, "xl/worksheets/sheet1.xml");
        assert!(!sheet.contains("<f>"));
        assert!(!sheet.contains("<hyperlink"));
        let styles = zip_part(&bytes, "xl/styles.xml");
        assert!(
            styles.contains("quotePrefix=\"1\""),
            "literal = text keeps Excel's quote prefix"
        );
    }

    #[test]
    fn table_and_charts_are_native_excel_parts() {
        let bytes = render(&spec(serde_json::json!({
            "sheets": [
                {
                    "name": "Data",
                    "columns": [{ "header": "Month" }, { "header": "A" }, { "header": "B" }],
                    "rows": [["Jan", 1, 2], ["Feb", 3, 4], ["Mar", 5, 6]],
                    "table": { "style": "Medium2" },
                    "charts": [
                        { "type": "column", "title": "By month", "categories": "A2:A4",
                          "values": ["B2:B4", "$C$2:$C$4"], "series_names": ["A", "B"], "anchor": "E2",
                          "x_title": "Month", "y_title": "Units" },
                        { "type": "pie", "categories": "A2:A4", "values": ["B2:B4"], "anchor": "E20",
                          "size": { "width": 300, "height": 300 } }
                    ]
                },
                {
                    "name": "Other view",
                    "charts": [{ "type": "line", "values": ["Data!B2:B4"], "categories": "'Data'!A2:A4", "anchor": "A1" }]
                }
            ]
        })))
        .unwrap();
        let mut book = open(bytes.clone());
        assert_eq!(
            book.sheet_names(),
            vec!["Data".to_string(), "Other view".to_string()]
        );
        let range = book.worksheet_range("Data").unwrap();
        assert_eq!(range.get((0, 0)), Some(&Data::String("Month".into())));
        assert_eq!(range.get((3, 2)), Some(&Data::Float(6.0)));
        let table = zip_part(&bytes, "xl/tables/table1.xml");
        assert!(table.contains("ref=\"A1:C4\""), "{table}");
        assert!(table.contains("TableStyleMedium2"));
        let chart = zip_part(&bytes, "xl/charts/chart1.xml");
        assert!(chart.contains("<c:barChart>"));
        assert!(chart.contains("Data!$C$2:$C$4"), "{chart}");
        assert!(chart.contains("By month"));
        let pie = zip_part(&bytes, "xl/charts/chart2.xml");
        assert!(pie.contains("<c:pieChart>"));
        let line = zip_part(&bytes, "xl/charts/chart3.xml");
        assert!(line.contains("<c:lineChart>"));
        assert!(line.contains("Data!$B$2:$B$4"), "{line}");
    }

    #[test]
    fn same_spec_makes_the_same_bytes() {
        let value = serde_json::json!({ "sheets": [{ "name": "S", "rows": [[1, "a"]] }] });
        assert_eq!(
            render(&spec(value.clone())).unwrap(),
            render(&spec(value)).unwrap()
        );
    }

    fn error_of(value: Value) -> String {
        match crate::kind::parse_spec::<Spec>(value) {
            Ok(spec) => render(&spec).unwrap_err().to_string(),
            Err(error) => error.to_string(),
        }
    }

    #[test]
    fn bad_sheet_names_are_refused_with_their_path() {
        for name in [
            "",
            "a/b",
            "[x]",
            "'quoted'",
            "History",
            "a name longer than thirty-one chars",
        ] {
            let error = error_of(serde_json::json!({ "sheets": [{ "name": name }] }));
            assert!(error.contains("sheets[0].name"), "{name}: {error}");
        }
        let error =
            error_of(serde_json::json!({ "sheets": [{ "name": "Data" }, { "name": "data" }] }));
        assert!(error.contains("sheets[1].name"), "{error}");
        assert!(error_of(serde_json::json!({ "sheets": [] })).contains("sheets"));
    }

    #[test]
    fn bad_cells_are_refused_with_their_path() {
        let cases = [
            (
                serde_json::json!({ "text": "a", "value": 1 }),
                "exactly one",
            ),
            (serde_json::json!({ "date": "2026-02-30" }), "not a date"),
            (serde_json::json!({ "date": "18/12/2026" }), "not a date"),
            (
                serde_json::json!({ "link": "javascript:alert(1)" }),
                "links are allowed",
            ),
            (serde_json::json!({ "colour": "red" }), "colour"),
            (serde_json::json!([1]), "not a list"),
            (
                serde_json::json!({ "text": "a", "format": "0%" }),
                "not used with `text`",
            ),
        ];
        for (cell, expected) in cases {
            let error =
                error_of(serde_json::json!({ "sheets": [{ "name": "S", "rows": [[1, cell]] }] }));
            assert!(error.contains("sheets[0].rows[0][1]"), "{error}");
            assert!(error.contains(expected), "{expected}: {error}");
        }
        let long = format!("={}", "A".repeat(EXCEL_MAX_FORMULA_CHARS));
        let error = error_of(serde_json::json!({ "sheets": [{ "name": "S", "rows": [[long]] }] }));
        assert!(error.contains("formula is longer"), "{error}");
        let text = "x".repeat(EXCEL_MAX_TEXT_CHARS + 1);
        let error = error_of(serde_json::json!({ "sheets": [{ "name": "S", "rows": [[text]] }] }));
        assert!(error.contains("rows[0][0]"), "{error}");
    }

    #[test]
    fn bad_tables_and_charts_are_refused() {
        let cases = [
            (
                serde_json::json!({ "name": "S", "rows": [[1]], "table": {} }),
                "needs a header row",
            ),
            (
                serde_json::json!({ "name": "S", "columns": [{ "header": "a" }, { "header": "A" }], "rows": [[1, 2]], "table": {} }),
                "unique",
            ),
            (
                serde_json::json!({ "name": "S", "columns": [{ "header": "a" }], "rows": [[1]], "table": { "style": "Fancy" } }),
                "table.style",
            ),
            (
                serde_json::json!({ "name": "S", "charts": [{ "type": "pie", "values": ["A1:A2", "B1:B2"], "anchor": "C1" }] }),
                "exactly one range",
            ),
            (
                serde_json::json!({ "name": "S", "charts": [{ "type": "scatter", "values": ["A1:A2"], "anchor": "C1" }] }),
                "categories",
            ),
            (
                serde_json::json!({ "name": "S", "charts": [{ "type": "line", "values": ["Nope!A1:A2"], "anchor": "C1" }] }),
                "no sheet named",
            ),
            (
                serde_json::json!({ "name": "S", "charts": [{ "type": "line", "values": ["A9:A2"], "anchor": "C1" }] }),
                "above and left",
            ),
            (
                serde_json::json!({ "name": "S", "charts": [{ "type": "line", "values": ["A1:A2"], "anchor": "XFE1" }] }),
                "anchor",
            ),
            (
                serde_json::json!({ "name": "S", "charts": [{ "type": "donut", "values": ["A1:A2"], "anchor": "A1" }] }),
                "donut",
            ),
        ];
        for (sheet, expected) in cases {
            let error = error_of(serde_json::json!({ "sheets": [sheet] }));
            assert!(error.contains(expected), "{expected}: {error}");
        }
    }

    #[test]
    fn row_and_cell_caps_hold() {
        let wide: Vec<u8> = vec![0; EXCEL_MAX_COLUMNS + 1];
        let error = error_of(serde_json::json!({ "sheets": [{ "name": "S", "rows": [wide] }] }));
        assert!(error.contains("limit"), "{error}");
    }

    #[test]
    fn chart_text_that_looks_like_a_reference_stays_text() {
        assert_eq!(literal_chart_text("=Sheet1!A1"), "Sheet1\u{01C3}A1");
        assert_eq!(literal_chart_text("Revenue!"), "Revenue!");
        assert_eq!(literal_chart_text("Sales 2026"), "Sales 2026");
    }

    #[test]
    fn cell_references_parse_to_zero_based_positions() {
        assert_eq!(parse_cell_ref("A1"), Some((0, 0)));
        assert_eq!(parse_cell_ref("$AB$10"), Some((9, 27)));
        assert_eq!(parse_cell_ref("XFD1048576"), Some((1_048_575, 16_383)));
        assert_eq!(parse_cell_ref("A0"), None);
        assert_eq!(parse_cell_ref("1A"), None);
    }
}
