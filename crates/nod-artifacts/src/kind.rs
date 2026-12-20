//! The contract every artifact kind implements, and the spec envelope.
//!
//! A spec file is one JSON object: `kind` names the kind, `output` is the file
//! to write (relative to the working folder), and every other field belongs to
//! the kind's own spec type, which refuses unknown fields so a typo is
//! reported with its JSON path instead of being ignored.

use serde::de::DeserializeOwned;
use serde_json::{Map, Value};

use crate::error::{ArtifactError, Result};
use crate::paths::Root;

/// What a kind needs while it makes a file.
pub struct Ctx<'a> {
    /// The working folder every input and output path is confined to.
    pub root: &'a Root,
    /// The resolved output path (already confined, extension checked).
    pub output: &'a std::path::Path,
    /// Lower-case extension of the output, without the dot.
    pub extension: &'a str,
}

/// What a kind produced.
pub enum Produced {
    /// The file's bytes; the caller writes them atomically.
    Bytes(Vec<u8>),
    /// The kind wrote the file itself to a temporary path next to the output
    /// (for engines that need a real file, such as SQLite); the caller
    /// renames it over the output.
    TempFile(std::path::PathBuf),
}

/// One artifact kind.
pub trait Kind {
    /// The name used in `kind` (`pdf`, `chart`, ...).
    const NAME: &'static str;
    /// One line shown by `nod-artifacts kinds`.
    const SUMMARY: &'static str;
    /// Allowed output extensions, lower case, without the dot.
    const EXTENSIONS: &'static [&'static str];
    /// The kind's spec, minus `kind` and `output`.
    type Spec: DeserializeOwned + schemars::JsonSchema;

    fn make(spec: Self::Spec, ctx: &Ctx<'_>) -> Result<Produced>;
}

/// Fields of the envelope, removed before the kind's spec is parsed.
pub const ENVELOPE_FIELDS: &[&str] = &["kind", "output", "$schema"];

/// Splits a spec document into its kind name, output path and the remaining
/// kind-specific fields.
pub fn split_envelope(document: Value) -> Result<(String, String, Value)> {
    let Value::Object(mut map) = document else {
        return Err(ArtifactError::spec("", "the spec must be a JSON object"));
    };
    let kind = take_string(&mut map, "kind")?;
    let output = take_string(&mut map, "output")?;
    map.remove("$schema");
    Ok((kind, output, Value::Object(map)))
}

fn take_string(map: &mut Map<String, Value>, field: &str) -> Result<String> {
    match map.remove(field) {
        Some(Value::String(value)) if !value.trim().is_empty() => Ok(value),
        Some(_) => Err(ArtifactError::spec(field, "must be a non-empty string")),
        None => Err(ArtifactError::spec(field, "is required")),
    }
}

/// Parses the kind-specific fields into `T`, reporting the JSON path of the
/// first bad value.
pub fn parse_spec<T: DeserializeOwned>(fields: Value) -> Result<T> {
    serde_path_to_error::deserialize(fields).map_err(|error| {
        let field = error.path().to_string();
        let field = if field == "." { String::new() } else { field };
        ArtifactError::spec(field, error.into_inner().to_string())
    })
}

/// The JSON Schema of a kind's whole spec file: the kind's own schema plus the
/// envelope fields.
pub fn schema_for<K: Kind>() -> Value {
    let mut schema = serde_json::to_value(schemars::schema_for!(K::Spec)).unwrap_or(Value::Null);
    if let Value::Object(object) = &mut schema {
        let properties = object
            .entry("properties")
            .or_insert_with(|| Value::Object(Map::new()));
        if let Value::Object(properties) = properties {
            properties.insert(
                "kind".into(),
                serde_json::json!({ "const": K::NAME, "description": "The artifact kind." }),
            );
            // JSON Schema uses ECMAScript patterns without inline mode flags.
            let extensions = K::EXTENSIONS
                .iter()
                .map(|extension| {
                    extension
                        .chars()
                        .map(|c| {
                            if c.is_ascii_alphabetic() {
                                format!("[{}{}]", c.to_ascii_lowercase(), c.to_ascii_uppercase())
                            } else {
                                c.to_string()
                            }
                        })
                        .collect::<String>()
                })
                .collect::<Vec<_>>();
            let pattern = format!(r"\.({})$", extensions.join("|"));
            properties.insert(
                "output".into(),
                serde_json::json!({
                    "type": "string",
                    "pattern": pattern,
                    "description": "File to write, relative to the working folder.",
                }),
            );
        }
        let required = object
            .entry("required")
            .or_insert_with(|| Value::Array(Vec::new()));
        if let Value::Array(required) = required {
            for field in ["kind", "output"] {
                if !required.iter().any(|v| v == field) {
                    required.insert(0, Value::String(field.into()));
                }
            }
        }
    }
    schema
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug, serde::Deserialize, schemars::JsonSchema)]
    #[serde(deny_unknown_fields)]
    struct Demo {
        #[allow(dead_code)]
        rows: Vec<Row>,
    }

    #[derive(Debug, serde::Deserialize, schemars::JsonSchema)]
    #[serde(deny_unknown_fields)]
    struct Row {
        #[allow(dead_code)]
        text: String,
    }

    #[test]
    fn envelope_is_split_and_required() {
        let (kind, output, rest) = split_envelope(serde_json::json!({
            "kind": "pdf", "output": "a.pdf", "$schema": "x", "title": "T"
        }))
        .unwrap();
        assert_eq!((kind.as_str(), output.as_str()), ("pdf", "a.pdf"));
        assert_eq!(rest, serde_json::json!({ "title": "T" }));
        let missing = split_envelope(serde_json::json!({ "kind": "pdf" })).unwrap_err();
        assert!(missing.to_string().contains("output"));
        assert!(split_envelope(serde_json::json!([1])).is_err());
    }

    #[test]
    fn unknown_fields_are_reported_with_their_path() {
        let error = parse_spec::<Demo>(serde_json::json!({
            "rows": [{ "text": "a" }, { "txt": "b" }]
        }))
        .unwrap_err();
        match error {
            ArtifactError::Spec { field, message } => {
                assert_eq!(field, "rows[1].txt");
                assert!(message.contains("txt"), "{message}");
            }
            other => panic!("unexpected {other:?}"),
        }
    }
}
