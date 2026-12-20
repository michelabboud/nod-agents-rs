//! The list of kinds. Adding a kind is one line in `kinds!` below plus its
//! module under `kinds/`.

use serde_json::Value;

use crate::error::{ArtifactError, Result};
use crate::kind::{self, Ctx, Kind, Produced};
use crate::kinds;
use crate::paths::{self, Root};

/// What `make` reports on success.
#[derive(Debug, serde::Serialize)]
pub struct Made {
    pub ok: bool,
    pub kind: String,
    pub output: String,
    pub bytes: u64,
}

fn run<K: Kind>(fields: Value, root: &Root, output: &str) -> Result<Made> {
    let spec: K::Spec = kind::parse_spec(fields)?;
    let target = root.output(output, K::EXTENSIONS)?;
    let extension = target
        .extension()
        .and_then(|e| e.to_str())
        .map(str::to_ascii_lowercase)
        .unwrap_or_default();
    let root = root.with_output(&target);
    let ctx = Ctx {
        root: &root,
        output: &target,
        extension: &extension,
    };
    match K::make(spec, &ctx)? {
        Produced::Bytes(bytes) => paths::write_atomic(&target, &bytes)?,
        Produced::TempFile(temp) => paths::commit_temp(&temp, &target)?,
    }
    let bytes = std::fs::metadata(&target)?.len();
    Ok(Made {
        ok: true,
        kind: K::NAME.to_string(),
        output: output.to_string(),
        bytes,
    })
}

/// One row of `nod-artifacts kinds`.
#[derive(Debug, serde::Serialize)]
pub struct KindInfo {
    pub kind: &'static str,
    pub extensions: &'static [&'static str],
    pub summary: &'static str,
}

macro_rules! kinds {
    ($($kind:ty),* $(,)?) => {
        /// Makes the file a spec document describes.
        pub fn make(document: Value, root: &Root) -> Result<Made> {
            let (name, output, fields) = kind::split_envelope(document)?;
            $(
                if name == <$kind as Kind>::NAME {
                    return run::<$kind>(fields, root, &output);
                }
            )*
            Err(ArtifactError::spec(
                "kind",
                format!("unknown kind `{name}`; run `nod-artifacts kinds` for the list"),
            ))
        }

        /// Every kind, in registry order.
        pub fn list() -> Vec<KindInfo> {
            vec![$(
                KindInfo {
                    kind: <$kind as Kind>::NAME,
                    extensions: <$kind as Kind>::EXTENSIONS,
                    summary: <$kind as Kind>::SUMMARY,
                },
            )*]
        }

        /// The JSON Schema of one kind's spec file.
        pub fn schema(name: &str) -> Option<Value> {
            $(
                if name == <$kind as Kind>::NAME {
                    return Some(kind::schema_for::<$kind>());
                }
            )*
            None
        }
    };
}

kinds! {
    kinds::subtitles::Subtitles,
    kinds::xlsx::Xlsx,
    kinds::csv::Csv,
    kinds::docx::DocxKind,
    kinds::image::Image,
    kinds::qr::Qr,
    kinds::gif::Gif,
    kinds::archive::Archive,
    kinds::calendar::Calendar,
    kinds::contact::ContactCard,
    kinds::email::Email,
    kinds::sqlite::Sqlite,
    kinds::geo::Geo,
    kinds::epub::Epub,
    kinds::notebook::Notebook,
    kinds::feed::Feed,
    kinds::chart::Chart,
    kinds::diagram::Diagram,
    kinds::html::HtmlPage,
    kinds::pdf::Pdf,
    kinds::template::Template,
    kinds::markdown::Markdown,
    kinds::pptx::Pptx,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn kind_names_are_unique_and_have_extensions() {
        let list = list();
        let mut names: Vec<_> = list.iter().map(|k| k.kind).collect();
        names.sort_unstable();
        names.dedup();
        assert_eq!(names.len(), list.len());
        assert!(list.iter().all(|k| !k.extensions.is_empty()));
    }

    #[test]
    fn every_kind_has_a_schema_with_the_envelope() {
        for info in list() {
            let schema = schema(info.kind).unwrap();
            let pattern = schema["properties"]["output"]["pattern"].as_str().unwrap();
            assert!(!pattern.contains("(?i)"));
            assert!(pattern.starts_with(r"\.("));
            assert!(pattern.ends_with(")$"));
            let required = schema["required"].as_array().unwrap();
            assert!(required.iter().any(|v| v == "kind"), "{}", info.kind);
            assert!(required.iter().any(|v| v == "output"), "{}", info.kind);
        }
    }

    #[test]
    fn unknown_kind_is_a_spec_error() {
        let dir = tempfile::tempdir().unwrap();
        let root = Root::new(dir.path()).unwrap();
        let error = make(
            serde_json::json!({ "kind": "nope", "output": "a.txt" }),
            &root,
        )
        .unwrap_err();
        assert!(error.to_string().contains("unknown kind"));
    }
}
