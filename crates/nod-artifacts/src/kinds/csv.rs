//! `csv`: comma-, semicolon- or tab-separated values with RFC 4180 quoting.
//!
//! Spreadsheet programs run a cell that starts with `=`, `+`, `-` or `@` as a
//! formula when they open a CSV file (CSV or formula injection). Text cells
//! that start with one of those, or with a tab or carriage return, get a
//! leading apostrophe by default, and every text field is quoted so that a
//! spreadsheet using another list separator (`;` in much of Europe) cannot
//! split a formula out of the middle of one.
//! JSON numbers are written as numbers: integers up to 2^64 exactly, and
//! decimals to the 17 significant digits a JSON number keeps.

use schemars::JsonSchema;
use serde::Deserialize;

use crate::error::{ArtifactError, Result};
use crate::kind::{Ctx, Kind, Produced};

/// Most rows (header included).
pub const MAX_ROWS: usize = 1_048_576;
/// Most columns in one row.
pub const MAX_COLUMNS: usize = 16_384;
/// Longest text in one cell, in bytes.
pub const MAX_CELL_BYTES: usize = 1024 * 1024;
/// Most cells in the file.
pub const MAX_CELLS: usize = 5_000_000;
/// The UTF-8 byte order mark Excel needs to read UTF-8 correctly.
pub const UTF8_BOM: &[u8] = b"\xEF\xBB\xBF";

/// A CSV file.
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Spec {
    /// Column names written as the first line. Optional.
    #[serde(default)]
    pub header: Vec<String>,
    /// The rows, top to bottom. A cell is a string, a number, true/false or
    /// null (empty). Write numbers as JSON numbers (1200.5, not "1200.5"):
    /// strings starting with = + - @ are protected (see `allow_formulas`).
    /// Shorter rows are padded with empty cells to the widest row.
    pub rows: Vec<Vec<Option<CsvCell>>>,
    /// Field separator: "comma" (default for .csv), "semicolon" (what Excel
    /// expects in many European locales) or "tab" (default for .tsv).
    #[serde(default)]
    pub delimiter: Option<Delimiter>,
    /// Start the file with a UTF-8 byte order mark so Excel reads accents and
    /// non-Latin text correctly. Default false.
    #[serde(default)]
    pub bom: bool,
    /// Keep text cells that start with = + - @ (or a tab or carriage return)
    /// as they are. Default false: such cells get a leading apostrophe so a
    /// spreadsheet shows them as text instead of running them as formulas.
    /// Set true only when the file must carry live formulas.
    #[serde(default)]
    pub allow_formulas: bool,
}

/// Field separators.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum Delimiter {
    /// `,`
    Comma,
    /// `;`
    Semicolon,
    /// A tab character.
    Tab,
}

impl Delimiter {
    fn byte(self) -> u8 {
        match self {
            Self::Comma => b',',
            Self::Semicolon => b';',
            Self::Tab => b'\t',
        }
    }
}

/// One cell.
#[derive(Debug, Clone, PartialEq, Deserialize, JsonSchema)]
#[serde(untagged)]
pub enum CsvCell {
    /// Text.
    Text(String),
    /// A number: integers up to 2^64 exactly, decimals to 17 significant digits.
    Number(serde_json::Number),
    /// Written as true or false.
    Bool(bool),
}

pub struct Csv;

impl Kind for Csv {
    const NAME: &'static str = "csv";
    const SUMMARY: &'static str = "Comma-, semicolon- or tab-separated values (.csv, .tsv), protected against spreadsheet formula injection.";
    const EXTENSIONS: &'static [&'static str] = &["csv", "tsv"];
    type Spec = Spec;

    fn make(spec: Spec, ctx: &Ctx<'_>) -> Result<Produced> {
        let default = if ctx.extension == "tsv" {
            Delimiter::Tab
        } else {
            Delimiter::Comma
        };
        Ok(Produced::Bytes(render(&spec, default)?))
    }
}

/// Characters a spreadsheet reads as the start of a formula, plus the tab
/// and carriage return that can hide one (OWASP's CSV injection list).
fn needs_protection(text: &str) -> bool {
    text.starts_with(['=', '+', '-', '@', '\t', '\r'])
}

fn cell_text(cell: Option<&CsvCell>, allow_formulas: bool) -> String {
    match cell {
        None => String::new(),
        Some(CsvCell::Number(number)) => number.to_string(),
        Some(CsvCell::Bool(flag)) => flag.to_string(),
        Some(CsvCell::Text(text)) if !allow_formulas && needs_protection(text) => {
            format!("'{text}")
        }
        Some(CsvCell::Text(text)) => text.clone(),
    }
}

fn validate(spec: &Spec) -> Result<usize> {
    if spec.rows.is_empty() && spec.header.is_empty() {
        return Err(ArtifactError::spec(
            "rows",
            "needs at least one row or a header",
        ));
    }
    if spec.rows.len() + usize::from(!spec.header.is_empty()) > MAX_ROWS {
        return Err(ArtifactError::limit(format!("more than {MAX_ROWS} rows")));
    }
    let width = spec
        .rows
        .iter()
        .map(Vec::len)
        .max()
        .unwrap_or(0)
        .max(spec.header.len());
    if width == 0 {
        return Err(ArtifactError::spec("rows", "every row is empty"));
    }
    if width > MAX_COLUMNS {
        return Err(ArtifactError::limit(format!(
            "more than {MAX_COLUMNS} columns"
        )));
    }
    let cells = width.saturating_mul(spec.rows.len() + 1);
    if cells > MAX_CELLS {
        return Err(ArtifactError::limit(format!("more than {MAX_CELLS} cells")));
    }
    for (index, name) in spec.header.iter().enumerate() {
        if name.len() > MAX_CELL_BYTES {
            return Err(ArtifactError::limit(format!(
                "header[{index}] is longer than {MAX_CELL_BYTES} bytes"
            )));
        }
    }
    for (r, row) in spec.rows.iter().enumerate() {
        for (c, cell) in row.iter().enumerate() {
            if let Some(CsvCell::Text(text)) = cell
                && text.len() > MAX_CELL_BYTES
            {
                return Err(ArtifactError::limit(format!(
                    "rows[{r}][{c}] is longer than {MAX_CELL_BYTES} bytes"
                )));
            }
        }
    }
    Ok(width)
}

fn render(spec: &Spec, default: Delimiter) -> Result<Vec<u8>> {
    let width = validate(spec)?;
    let delimiter = spec.delimiter.unwrap_or(default);
    let mut out = Vec::new();
    if spec.bom {
        out.extend_from_slice(UTF8_BOM);
    }
    let mut writer = csv::WriterBuilder::new()
        .delimiter(delimiter.byte())
        .terminator(csv::Terminator::CRLF)
        // Quoting only where this file's delimiter needs it leaves `a;=1+1`
        // bare in a comma file, and a spreadsheet whose list separator is `;`
        // (common in Europe) splits it there and runs the formula. Without
        // formulas, every non-numeric field is quoted, so no other separator
        // can cut one open.
        .quote_style(if spec.allow_formulas {
            csv::QuoteStyle::Necessary
        } else {
            csv::QuoteStyle::NonNumeric
        })
        .from_writer(out);
    let failed = |error: csv::Error| ArtifactError::failed(format!("writing CSV failed: {error}"));
    if !spec.header.is_empty() {
        let record: Vec<String> = (0..width)
            .map(|c| {
                let name = spec.header.get(c).cloned().map(CsvCell::Text);
                cell_text(name.as_ref(), spec.allow_formulas)
            })
            .collect();
        writer.write_record(&record).map_err(failed)?;
    }
    for row in &spec.rows {
        let record: Vec<String> = (0..width)
            .map(|c| cell_text(row.get(c).and_then(Option::as_ref), spec.allow_formulas))
            .collect();
        writer.write_record(&record).map_err(failed)?;
    }
    writer
        .into_inner()
        .map_err(|error| ArtifactError::failed(format!("writing CSV failed: {}", error.error())))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_formula_after_another_separator_cannot_be_split_out() {
        let spec = spec(serde_json::json!({ "rows": [["a;=1+1", 12, "b\t+cmd", "plain"]] }));
        let text = String::from_utf8(render(&spec, Delimiter::Comma).unwrap()).unwrap();
        assert_eq!(text, "\"a;=1+1\",12,\"b\t+cmd\",\"plain\"\r\n");
    }

    fn spec(value: serde_json::Value) -> Spec {
        crate::kind::parse_spec(value).unwrap()
    }

    fn read(bytes: &[u8], delimiter: u8) -> Vec<Vec<String>> {
        csv::ReaderBuilder::new()
            .has_headers(false)
            .delimiter(delimiter)
            .from_reader(bytes)
            .records()
            .map(|record| record.unwrap().iter().map(str::to_string).collect())
            .collect()
    }

    #[test]
    fn writes_header_rows_and_quotes_that_read_back() {
        let bytes = render(
            &spec(serde_json::json!({
                "header": ["name", "amount", "ok"],
                "rows": [
                    ["Smith, \"Jo\"", 1200.5, true],
                    ["line\nbreak", -3, null],
                    ["short"]
                ]
            })),
            Delimiter::Comma,
        )
        .unwrap();
        let text = String::from_utf8(bytes.clone()).unwrap();
        assert!(text.starts_with("\"name\",\"amount\",\"ok\"\r\n"), "{text}");
        let rows = read(&bytes, b',');
        assert_eq!(rows[1], vec!["Smith, \"Jo\"", "1200.5", "true"]);
        assert_eq!(rows[2], vec!["line\nbreak", "-3", ""]);
        assert_eq!(rows[3], vec!["short", "", ""]);
        assert_eq!(rows.len(), 4);
    }

    #[test]
    fn formula_like_text_is_neutralized_but_numbers_are_not() {
        let cells = serde_json::json!([[
            "=HYPERLINK(\"http://evil.example\",\"x\")",
            "+1+2",
            "-cmd",
            "@SUM(A1)",
            "\tTAB",
            "\r=1",
            -42,
            "a=b"
        ]]);
        let bytes = render(
            &spec(serde_json::json!({ "rows": cells })),
            Delimiter::Comma,
        )
        .unwrap();
        let row = &read(&bytes, b',')[0];
        assert_eq!(row[0], "'=HYPERLINK(\"http://evil.example\",\"x\")");
        assert_eq!(row[1], "'+1+2");
        assert_eq!(row[2], "'-cmd");
        assert_eq!(row[3], "'@SUM(A1)");
        assert_eq!(row[4], "'\tTAB");
        assert_eq!(row[5], "'\r=1");
        assert_eq!(row[6], "-42", "a JSON number stays a number");
        assert_eq!(row[7], "a=b");

        let open = render(
            &spec(serde_json::json!({ "rows": [["=SUM(A1:A2)"]], "allow_formulas": true })),
            Delimiter::Comma,
        )
        .unwrap();
        assert_eq!(read(&open, b',')[0][0], "=SUM(A1:A2)");
    }

    #[test]
    fn header_cells_are_neutralized_too() {
        let bytes = render(
            &spec(serde_json::json!({ "header": ["=cmd"], "rows": [[1]] })),
            Delimiter::Comma,
        )
        .unwrap();
        assert_eq!(read(&bytes, b',')[0][0], "'=cmd");
    }

    #[test]
    fn delimiters_and_bom() {
        let semicolon = render(
            &spec(serde_json::json!({ "rows": [["a;b", 1.5]], "delimiter": "semicolon", "bom": true })),
            Delimiter::Comma,
        )
        .unwrap();
        assert!(semicolon.starts_with(UTF8_BOM));
        let body = semicolon.get(UTF8_BOM.len()..).unwrap();
        assert_eq!(body, b"\"a;b\";1.5\r\n");
        assert_eq!(read(body, b';')[0], vec!["a;b", "1.5"]);

        let tab = render(
            &spec(serde_json::json!({ "rows": [["a", "b c"]] })),
            Delimiter::Tab,
        )
        .unwrap();
        assert_eq!(tab, b"\"a\"\t\"b c\"\r\n");
    }

    #[test]
    fn large_integers_keep_every_digit() {
        let bytes = render(
            &spec(serde_json::json!({ "rows": [[12345678901234567890u64]] })),
            Delimiter::Comma,
        )
        .unwrap();
        assert_eq!(read(&bytes, b',')[0][0], "12345678901234567890");
    }

    #[test]
    fn bad_specs_are_refused() {
        assert!(render(&spec(serde_json::json!({ "rows": [] })), Delimiter::Comma).is_err());
        assert!(render(&spec(serde_json::json!({ "rows": [[]] })), Delimiter::Comma).is_err());
        let error =
            crate::kind::parse_spec::<Spec>(serde_json::json!({ "rows": [], "delimiter": "pipe" }))
                .unwrap_err();
        assert!(error.to_string().contains("delimiter"), "{error}");
        let error = crate::kind::parse_spec::<Spec>(serde_json::json!({ "rows": [[{ "a": 1 }]] }))
            .unwrap_err();
        assert!(error.to_string().contains("rows[0][0]"), "{error}");
        let wide = vec![0u8; MAX_COLUMNS + 1];
        let error = render(
            &spec(serde_json::json!({ "rows": [wide] })),
            Delimiter::Comma,
        )
        .unwrap_err();
        assert!(error.to_string().contains("columns"), "{error}");
        let long = "x".repeat(MAX_CELL_BYTES + 1);
        let error = render(
            &spec(serde_json::json!({ "rows": [[long]] })),
            Delimiter::Comma,
        )
        .unwrap_err();
        assert!(error.to_string().contains("rows[0][0]"), "{error}");
    }
}
