//! `sqlite`: a SQLite database file (.sqlite or .db) of tables and rows.
//!
//! Table, column and index names must be plain identifiers (letters, digits,
//! underscore; never `sqlite_…`) and are double-quoted anyway; every value
//! is bound as a parameter, never spliced into SQL, so a value full of
//! quotes stays data. The database is written to a temporary file next to
//! the output, in rollback-journal mode (no -wal/-shm side files), and
//! vacuumed before it is renamed into place.

use std::collections::BTreeSet;
use std::path::Path;

use rusqlite::types::Value;
use rusqlite::{Connection, OpenFlags, params_from_iter};
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::Value as Json;

use crate::error::{ArtifactError, Result};
use crate::kind::{Ctx, Kind, Produced};
use crate::paths;

/// Most tables in one database.
pub const MAX_TABLES: usize = 100;
/// Most columns in one table.
pub const MAX_COLUMNS: usize = 200;
/// Most rows across all tables.
pub const MAX_ROWS: usize = 1_000_000;
/// Most cells (rows × columns) across all tables.
pub const MAX_CELLS: usize = 5_000_000;
/// Most indexes.
pub const MAX_INDEXES: usize = 200;
/// Longest table, column or index name.
pub const MAX_IDENTIFIER_BYTES: usize = 64;

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Spec {
    /// The tables, created in this order.
    pub tables: Vec<Table>,
    /// Indexes to speed up lookups, created after the rows are in.
    #[serde(default)]
    pub indexes: Vec<Index>,
}

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Table {
    /// Table name: letters, digits and underscores, not starting with a
    /// digit or "sqlite_" (for example "orders").
    pub name: String,
    /// The columns, in order.
    pub columns: Vec<Column>,
    /// The rows; each row is an array with one value per column, in column
    /// order. Use null for a missing value.
    #[serde(default)]
    pub rows: Vec<Vec<Json>>,
}

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Column {
    /// Column name, same rules as table names (for example "customer_id").
    pub name: String,
    /// What the column holds.
    #[serde(rename = "type")]
    pub kind: ColumnType,
    /// Part of the table's primary key. Several columns may be marked to make
    /// a composite key. Primary-key columns may not be null.
    #[serde(default)]
    pub primary_key: bool,
    /// Refuse null values in this column. Default false.
    #[serde(default)]
    pub not_null: bool,
}

/// Column types. `boolean` is stored as 0/1; `date` as ISO 8601 text
/// ("2026-12-24" or "2026-12-24T18:00:00Z"), which sorts correctly.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum ColumnType {
    Text,
    Integer,
    Real,
    Boolean,
    Date,
}

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Index {
    /// The table to index.
    pub table: String,
    /// Columns of the index, in order.
    pub columns: Vec<String>,
    /// Refuse two rows with the same values in these columns.
    #[serde(default)]
    pub unique: bool,
    /// Index name. Default "idx_<table>_<columns>".
    #[serde(default)]
    pub name: Option<String>,
}

pub struct Sqlite;

impl Kind for Sqlite {
    const NAME: &'static str = "sqlite";
    const SUMMARY: &'static str =
        "A SQLite database (.sqlite or .db) with typed tables, rows and indexes.";
    const EXTENSIONS: &'static [&'static str] = &["sqlite", "db"];
    type Spec = Spec;

    fn make(spec: Spec, ctx: &Ctx<'_>) -> Result<Produced> {
        let plan = plan(&spec)?;
        let temp = paths::temp_sibling(ctx.output);
        if temp.exists() {
            return Err(ArtifactError::failed(format!(
                "a temporary file is in the way: {}",
                temp.display()
            )));
        }
        match write(&temp, &spec, &plan) {
            Ok(()) => Ok(Produced::TempFile(temp)),
            Err(error) => {
                let _ = std::fs::remove_file(&temp);
                let _ = std::fs::remove_file(journal_of(&temp));
                Err(error)
            }
        }
    }
}

fn journal_of(path: &Path) -> std::path::PathBuf {
    let mut name = path.as_os_str().to_os_string();
    name.push("-journal");
    name.into()
}

/// Checked SQL statements, made before the database file is created.
struct Plan {
    creates: Vec<String>,
    inserts: Vec<String>,
    indexes: Vec<String>,
}

fn plan(spec: &Spec) -> Result<Plan> {
    if spec.tables.is_empty() {
        return Err(ArtifactError::spec("tables", "needs at least one table"));
    }
    if spec.tables.len() > MAX_TABLES {
        return Err(ArtifactError::limit(format!(
            "more than {MAX_TABLES} tables"
        )));
    }
    if spec.indexes.len() > MAX_INDEXES {
        return Err(ArtifactError::limit(format!(
            "more than {MAX_INDEXES} indexes"
        )));
    }
    let mut names = BTreeSet::new();
    let mut rows = 0usize;
    let mut cells = 0usize;
    let mut plan = Plan {
        creates: Vec::new(),
        inserts: Vec::new(),
        indexes: Vec::new(),
    };
    for (t, table) in spec.tables.iter().enumerate() {
        let at = format!("tables[{t}]");
        let name = identifier(&format!("{at}.name"), &table.name)?;
        if !names.insert(name.to_ascii_lowercase()) {
            return Err(ArtifactError::spec(
                format!("{at}.name"),
                format!("`{name}` is used by another table or index"),
            ));
        }
        if table.columns.is_empty() {
            return Err(ArtifactError::spec(
                format!("{at}.columns"),
                "needs at least one column",
            ));
        }
        if table.columns.len() > MAX_COLUMNS {
            return Err(ArtifactError::limit(format!(
                "{at}.columns has more than {MAX_COLUMNS} columns"
            )));
        }
        let mut column_names = BTreeSet::new();
        let mut definitions = Vec::with_capacity(table.columns.len());
        let mut keys = Vec::new();
        for (c, column) in table.columns.iter().enumerate() {
            let field = format!("{at}.columns[{c}].name");
            let column_name = identifier(&field, &column.name)?;
            if !column_names.insert(column_name.to_ascii_lowercase()) {
                return Err(ArtifactError::spec(
                    field,
                    format!("`{column_name}` appears twice"),
                ));
            }
            let quoted = quote(&column_name);
            let mut definition = format!("{quoted} {}", sql_type(column.kind));
            if column.not_null || column.primary_key {
                definition.push_str(" NOT NULL");
            }
            if column.kind == ColumnType::Boolean {
                definition.push_str(&format!(" CHECK ({quoted} IN (0, 1))"));
            }
            definitions.push(definition);
            if column.primary_key {
                keys.push(quoted);
            }
        }
        if !keys.is_empty() {
            definitions.push(format!("PRIMARY KEY ({})", keys.join(", ")));
        }
        plan.creates.push(format!(
            "CREATE TABLE {} ({})",
            quote(&name),
            definitions.join(", ")
        ));
        let columns: Vec<String> = table.columns.iter().map(|c| quote(&c.name)).collect();
        let placeholders = vec!["?"; columns.len()].join(", ");
        plan.inserts.push(format!(
            "INSERT INTO {} ({}) VALUES ({placeholders})",
            quote(&name),
            columns.join(", ")
        ));
        rows = rows.saturating_add(table.rows.len());
        cells = cells.saturating_add(table.rows.len().saturating_mul(table.columns.len()));
        if rows > MAX_ROWS {
            return Err(ArtifactError::limit(format!(
                "more than {MAX_ROWS} rows in all"
            )));
        }
        if cells > MAX_CELLS {
            return Err(ArtifactError::limit(format!(
                "more than {MAX_CELLS} cells in all"
            )));
        }
    }
    for (i, index) in spec.indexes.iter().enumerate() {
        let at = format!("indexes[{i}]");
        let table = spec
            .tables
            .iter()
            .find(|t| t.name.eq_ignore_ascii_case(&index.table))
            .ok_or_else(|| {
                ArtifactError::spec(
                    format!("{at}.table"),
                    format!("no table named `{}`", index.table),
                )
            })?;
        if index.columns.is_empty() {
            return Err(ArtifactError::spec(
                format!("{at}.columns"),
                "needs at least one column",
            ));
        }
        let mut columns = Vec::with_capacity(index.columns.len());
        for (c, column) in index.columns.iter().enumerate() {
            let known = table
                .columns
                .iter()
                .find(|known| known.name.eq_ignore_ascii_case(column))
                .ok_or_else(|| {
                    ArtifactError::spec(
                        format!("{at}.columns[{c}]"),
                        format!("table `{}` has no column `{column}`", table.name),
                    )
                })?;
            columns.push(known.name.as_str());
        }
        let name = match &index.name {
            Some(name) => identifier(&format!("{at}.name"), name)?,
            None => format!("idx_{}_{}", table.name, columns.join("_")),
        };
        if !names.insert(name.to_ascii_lowercase()) {
            return Err(ArtifactError::spec(
                format!("{at}.name"),
                format!("`{name}` is used by another table or index"),
            ));
        }
        let quoted: Vec<String> = columns.iter().map(|c| quote(c)).collect();
        plan.indexes.push(format!(
            "CREATE {}INDEX {} ON {} ({})",
            if index.unique { "UNIQUE " } else { "" },
            quote(&name),
            quote(&table.name),
            quoted.join(", ")
        ));
    }
    Ok(plan)
}

fn write(temp: &Path, spec: &Spec, plan: &Plan) -> Result<()> {
    let mut connection = Connection::open_with_flags(
        temp,
        OpenFlags::SQLITE_OPEN_READ_WRITE
            | OpenFlags::SQLITE_OPEN_CREATE
            | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .map_err(failed)?;
    let mode: String = connection
        .query_row("PRAGMA journal_mode = DELETE", [], |row| row.get(0))
        .map_err(failed)?;
    if !mode.eq_ignore_ascii_case("delete") {
        return Err(ArtifactError::failed(format!(
            "journal mode is {mode}, not delete"
        )));
    }
    let transaction = connection.transaction().map_err(failed)?;
    for sql in &plan.creates {
        transaction.execute_batch(sql).map_err(failed)?;
    }
    for ((t, table), insert) in spec.tables.iter().enumerate().zip(&plan.inserts) {
        let mut statement = transaction.prepare(insert).map_err(failed)?;
        for (r, row) in table.rows.iter().enumerate() {
            let at = format!("tables[{t}].rows[{r}]");
            if row.len() != table.columns.len() {
                return Err(ArtifactError::spec(
                    at,
                    format!(
                        "has {} values; the table has {} columns",
                        row.len(),
                        table.columns.len()
                    ),
                ));
            }
            let mut values = Vec::with_capacity(row.len());
            for (c, (value, column)) in row.iter().zip(&table.columns).enumerate() {
                values.push(convert(&format!("{at}[{c}]"), value, column)?);
            }
            statement
                .execute(params_from_iter(values))
                .map_err(|error| {
                    ArtifactError::spec(at.clone(), format!("the row was refused: {error}"))
                })?;
        }
    }
    for sql in &plan.indexes {
        transaction.execute_batch(sql).map_err(|error| {
            ArtifactError::spec("indexes", format!("an index could not be built: {error}"))
        })?;
    }
    transaction.commit().map_err(failed)?;
    connection.execute_batch("VACUUM").map_err(failed)?;
    connection.close().map_err(|(_, error)| failed(error))?;
    Ok(())
}

fn failed(error: rusqlite::Error) -> ArtifactError {
    ArtifactError::failed(format!("sqlite: {error}"))
}

fn sql_type(kind: ColumnType) -> &'static str {
    match kind {
        ColumnType::Text | ColumnType::Date => "TEXT",
        ColumnType::Integer | ColumnType::Boolean => "INTEGER",
        ColumnType::Real => "REAL",
    }
}

/// Converts one JSON cell to the column's type, refusing what does not fit.
fn convert(field: &str, value: &Json, column: &Column) -> Result<Value> {
    let wrong = |expected: &str| {
        let shown: String = value.to_string().chars().take(80).collect();
        Err(ArtifactError::spec(
            field,
            format!("column `{}` holds {expected}; got {shown}", column.name),
        ))
    };
    if value.is_null() {
        if column.not_null || column.primary_key {
            return Err(ArtifactError::spec(
                field,
                format!("column `{}` may not be null", column.name),
            ));
        }
        return Ok(Value::Null);
    }
    match column.kind {
        ColumnType::Text => match value {
            Json::String(text) => Ok(Value::Text(text.clone())),
            Json::Number(number) => Ok(Value::Text(number.to_string())),
            Json::Bool(flag) => Ok(Value::Text(flag.to_string())),
            _ => wrong("text"),
        },
        ColumnType::Integer => match value.as_i64() {
            Some(number) => Ok(Value::Integer(number)),
            None => wrong("whole numbers"),
        },
        ColumnType::Real => match value.as_f64() {
            Some(number) if number.is_finite() => Ok(Value::Real(number)),
            _ => wrong("numbers"),
        },
        ColumnType::Boolean => match value {
            Json::Bool(flag) => Ok(Value::Integer(i64::from(*flag))),
            Json::Number(number) if number.as_i64() == Some(0) => Ok(Value::Integer(0)),
            Json::Number(number) if number.as_i64() == Some(1) => Ok(Value::Integer(1)),
            _ => wrong("true or false"),
        },
        ColumnType::Date => match value {
            Json::String(text) if is_iso_date(text) => Ok(Value::Text(text.clone())),
            _ => wrong("dates like \"2026-12-24\" or \"2026-12-24T18:00:00Z\""),
        },
    }
}

/// "YYYY-MM-DD", optionally followed by "THH:MM[:SS[.fff]]" and "Z" or an
/// offset "±HH:MM".
fn is_iso_date(text: &str) -> bool {
    let digits = |s: &str, n: usize| s.len() == n && s.bytes().all(|b| b.is_ascii_digit());
    let (date, time) = match text.split_once('T') {
        Some((date, time)) => (date, Some(time)),
        None => (text, None),
    };
    let parts: Vec<&str> = date.split('-').collect();
    let [year, month, day] = parts.as_slice() else {
        return false;
    };
    if !(digits(year, 4) && digits(month, 2) && digits(day, 2)) {
        return false;
    }
    let (Ok(year), Ok(month), Ok(day)) = (
        year.parse::<u32>(),
        month.parse::<u32>(),
        day.parse::<u32>(),
    ) else {
        return false;
    };
    let leap = (year.is_multiple_of(4) && !year.is_multiple_of(100)) || year.is_multiple_of(400);
    let max_day = match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if leap => 29,
        2 => 28,
        _ => return false,
    };
    if day == 0 || day > max_day {
        return false;
    }
    let Some(time) = time else {
        return true;
    };
    let (clock, zone) = if let Some(clock) = time.strip_suffix('Z') {
        (clock, None)
    } else if let Some(position) = time.rfind(['+', '-']) {
        let (clock, zone) = time.split_at(position);
        (clock, zone.get(1..))
    } else {
        (time, None)
    };
    if let Some(zone) = zone {
        let ok = zone
            .split_once(':')
            .is_some_and(|(h, m)| digits(h, 2) && digits(m, 2) && h < "24" && m < "60");
        if !ok {
            return false;
        }
    }
    let clock = clock.split_once('.').map_or(clock, |(whole, fraction)| {
        if digits(fraction, fraction.len()) && !fraction.is_empty() {
            whole
        } else {
            "invalid"
        }
    });
    let pieces: Vec<&str> = clock.split(':').collect();
    let in_range = |s: &str, max: &str| digits(s, 2) && s <= max;
    match pieces.as_slice() {
        [h, m] => in_range(h, "23") && in_range(m, "59"),
        [h, m, s] => in_range(h, "23") && in_range(m, "59") && in_range(s, "59"),
        _ => false,
    }
}

/// A table, column or index name: ASCII letters, digits and underscores,
/// not starting with a digit, not reserved by SQLite (`sqlite_…`).
fn identifier(field: &str, raw: &str) -> Result<String> {
    let valid = !raw.is_empty()
        && raw.len() <= MAX_IDENTIFIER_BYTES
        && raw.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
        && raw.bytes().next().is_some_and(|b| !b.is_ascii_digit())
        && !raw.to_ascii_lowercase().starts_with("sqlite_");
    if !valid {
        return Err(ArtifactError::spec(
            field,
            format!(
                "`{raw}` is not a usable name: use letters, digits and underscores (at most {MAX_IDENTIFIER_BYTES}), not starting with a digit or \"sqlite_\""
            ),
        ));
    }
    Ok(raw.to_string())
}

/// Double-quotes an identifier. Names are already restricted to
/// `[A-Za-z0-9_]`, so this is belt and braces.
fn quote(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::paths::Root;

    struct Fixture {
        dir: tempfile::TempDir,
        root: Root,
    }

    fn fixture() -> Fixture {
        let dir = tempfile::tempdir().unwrap();
        let root = Root::new(dir.path()).unwrap();
        Fixture { dir, root }
    }

    fn make(fx: &Fixture, output: &str, spec: serde_json::Value) -> Result<Connection> {
        let mut document = spec;
        document["kind"] = "sqlite".into();
        document["output"] = output.into();
        crate::registry::make(document, &fx.root)?;
        Ok(Connection::open_with_flags(
            fx.dir.path().join(output),
            OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap())
    }

    /// id, customer, total, paid, placed.
    type OrderRow = (i64, String, Option<f64>, i64, Option<String>);

    fn orders() -> serde_json::Value {
        serde_json::json!({
            "tables": [{
                "name": "orders",
                "columns": [
                    { "name": "id", "type": "integer", "primary_key": true },
                    { "name": "customer", "type": "text", "not_null": true },
                    { "name": "total", "type": "real" },
                    { "name": "paid", "type": "boolean" },
                    { "name": "placed", "type": "date" },
                ],
                "rows": [
                    [1, "Ada", 12.5, true, "2026-12-24"],
                    [2, "Robert'); DROP TABLE orders;--", null, false, "2026-12-24T18:00:00Z"],
                    [3, "Zoë \"Z\" Ünlü", 0, 1, null],
                ],
            }],
            "indexes": [{ "table": "orders", "columns": ["customer"] }],
        })
    }

    #[test]
    fn tables_rows_and_indexes_read_back() {
        let fx = fixture();
        let db = make(&fx, "shop.sqlite", orders()).unwrap();
        let rows: Vec<OrderRow> = db
            .prepare("SELECT id, customer, total, paid, placed FROM orders ORDER BY id")
            .unwrap()
            .query_map([], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))
            })
            .unwrap()
            .collect::<std::result::Result<_, _>>()
            .unwrap();
        assert_eq!(rows.len(), 3);
        assert_eq!(
            rows[0],
            (1, "Ada".into(), Some(12.5), 1, Some("2026-12-24".into()))
        );
        assert_eq!(rows[1].1, "Robert'); DROP TABLE orders;--");
        assert_eq!(rows[1].2, None);
        assert_eq!(rows[2].1, "Zoë \"Z\" Ünlü");
        let index: String = db
            .query_row(
                "SELECT name FROM sqlite_master WHERE type = 'index' AND tbl_name = 'orders' AND sql IS NOT NULL",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(index, "idx_orders_customer");
        let mode: String = db
            .query_row("PRAGMA journal_mode", [], |r| r.get(0))
            .unwrap();
        assert_eq!(mode, "delete");
        let leftovers: Vec<_> = std::fs::read_dir(fx.dir.path())
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(leftovers, ["shop.sqlite"]);
    }

    #[test]
    fn constraints_hold_in_the_written_file() {
        let fx = fixture();
        make(&fx, "shop.db", orders()).unwrap();
        let db = Connection::open(fx.dir.path().join("shop.db")).unwrap();
        assert!(
            db.execute("INSERT INTO orders (id, customer) VALUES (1, 'dup')", [])
                .is_err()
        );
        assert!(
            db.execute(
                "INSERT INTO orders (id, customer, paid) VALUES (9, 'x', 2)",
                []
            )
            .is_err()
        );
        assert!(
            db.execute("INSERT INTO orders (id, customer) VALUES (9, NULL)", [])
                .is_err()
        );
    }

    #[test]
    fn injection_shaped_names_are_refused() {
        for name in [
            "orders; DROP TABLE x",
            "a\"b",
            "sqlite_master",
            "SQLITE_stat1",
            "1orders",
            "",
            "naïve",
            "a b",
        ] {
            let fx = fixture();
            let error = make(
                &fx,
                "x.db",
                serde_json::json!({ "tables": [{ "name": name, "columns": [{ "name": "a", "type": "text" }] }] }),
            )
            .unwrap_err();
            assert!(
                error.to_string().contains("tables[0].name"),
                "{name:?}: {error}"
            );
            let error = make(
                &fx,
                "x.db",
                serde_json::json!({ "tables": [{ "name": "t", "columns": [{ "name": name, "type": "text" }] }] }),
            )
            .unwrap_err();
            assert!(
                error.to_string().contains("tables[0].columns[0].name"),
                "{name:?}: {error}"
            );
        }
    }

    #[test]
    fn values_that_do_not_fit_their_column_are_refused_with_their_path() {
        let cases = [
            (
                serde_json::json!([1, "a", "12.5", true, null]),
                "tables[0].rows[0][2]",
            ),
            (
                serde_json::json!([1.5, "a", 1, true, null]),
                "tables[0].rows[0][0]",
            ),
            (
                serde_json::json!([1, "a", 1, "yes", null]),
                "tables[0].rows[0][3]",
            ),
            (
                serde_json::json!([1, "a", 1, true, "24/12/2026"]),
                "tables[0].rows[0][4]",
            ),
            (
                serde_json::json!([1, "a", 1, true, "2026-02-30"]),
                "tables[0].rows[0][4]",
            ),
            (
                serde_json::json!([1, null, 1, true, null]),
                "tables[0].rows[0][1]",
            ),
            (serde_json::json!([1, "a"]), "tables[0].rows[0]"),
            (
                serde_json::json!([1, ["a"], 1, true, null]),
                "tables[0].rows[0][1]",
            ),
        ];
        for (row, field) in cases {
            let fx = fixture();
            let mut spec = orders();
            spec["tables"][0]["rows"] = serde_json::json!([row]);
            let error = make(&fx, "x.db", spec).unwrap_err();
            assert!(error.to_string().contains(field), "{field}: {error}");
            assert_eq!(
                std::fs::read_dir(fx.dir.path()).unwrap().count(),
                0,
                "left a file behind"
            );
        }
    }

    #[test]
    fn a_duplicate_primary_key_is_a_row_error() {
        let fx = fixture();
        let mut spec = orders();
        spec["tables"][0]["rows"] =
            serde_json::json!([[1, "a", 1, true, null], [1, "b", 1, true, null]]);
        let error = make(&fx, "x.db", spec).unwrap_err();
        assert!(error.to_string().contains("tables[0].rows[1]"), "{error}");
    }

    #[test]
    fn bad_tables_and_indexes_are_refused() {
        let cases = [
            (serde_json::json!({ "tables": [] }), "tables"),
            (
                serde_json::json!({ "tables": [{ "name": "t", "columns": [] }] }),
                "tables[0].columns",
            ),
            (
                serde_json::json!({ "tables": [
                { "name": "t", "columns": [{ "name": "a", "type": "text" }] },
                { "name": "T", "columns": [{ "name": "a", "type": "text" }] },
            ] }),
                "tables[1].name",
            ),
            (
                serde_json::json!({ "tables": [{ "name": "t", "columns": [
                { "name": "a", "type": "text" }, { "name": "A", "type": "text" },
            ] }] }),
                "tables[0].columns[1].name",
            ),
            (
                serde_json::json!({ "tables": [{ "name": "t", "columns": [{ "name": "a", "type": "text" }] }],
                "indexes": [{ "table": "nope", "columns": ["a"] }] }),
                "indexes[0].table",
            ),
            (
                serde_json::json!({ "tables": [{ "name": "t", "columns": [{ "name": "a", "type": "text" }] }],
                "indexes": [{ "table": "t", "columns": ["b"] }] }),
                "indexes[0].columns[0]",
            ),
            (
                serde_json::json!({ "tables": [{ "name": "t", "columns": [{ "name": "a", "type": "text" }],
                "rows": [["x"], ["x"]] }],
                "indexes": [{ "table": "t", "columns": ["a"], "unique": true }] }),
                "indexes",
            ),
        ];
        for (spec, field) in cases {
            let fx = fixture();
            let error = make(&fx, "x.db", spec).unwrap_err();
            assert!(error.to_string().contains(field), "{field}: {error}");
        }
        let error = crate::kind::parse_spec::<Spec>(serde_json::json!({
            "tables": [{ "name": "t", "columns": [{ "name": "a", "type": "blob" }] }]
        }))
        .unwrap_err();
        assert!(
            error.to_string().contains("tables[0].columns[0].type"),
            "{error}"
        );
    }

    #[test]
    fn iso_dates_are_checked() {
        for good in [
            "2026-12-24",
            "2024-02-29",
            "2026-12-24T18:00",
            "2026-12-24T18:00:59.250+05:30",
        ] {
            assert!(is_iso_date(good), "{good}");
        }
        for bad in [
            "2026-13-01",
            "2025-02-29",
            "2026-12-24T24:00",
            "2026-12-24T18:00+5",
            "26-12-24",
            "2026-12-24T18:00:00.x",
        ] {
            assert!(!is_iso_date(bad), "{bad}");
        }
    }
}
