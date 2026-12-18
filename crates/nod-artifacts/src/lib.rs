//! `nod-artifacts`: makes artifact files from JSON specs inside the agent's
//! workspace (ADR 0003). The binary in `main.rs` is the only entry point the
//! agent uses; this library exists so the kinds can be tested directly.

pub mod doc;
pub mod error;
pub mod fonts;
pub mod kind;
pub mod kinds;
pub mod limits;
pub mod paths;
pub mod registry;
pub mod typst_world;

use std::path::Path;

use error::{ArtifactError, Result};
use paths::Root;

/// Reads the spec file at `spec_path` (inside the working folder) and makes
/// the file it describes.
pub fn make_from_file(spec_path: &str, root: &Root) -> Result<registry::Made> {
    let spec_real = root.input(spec_path)?;
    limits::check_size(&spec_real, limits::MAX_SPEC_BYTES, "the spec")?;
    let text = std::fs::read_to_string(&spec_real)
        .map_err(|error| ArtifactError::path(spec_path, error.to_string()))?;
    let document: serde_json::Value = serde_json::from_str(&text).map_err(|error| {
        ArtifactError::spec(
            "",
            format!(
                "not valid JSON (line {}, column {}): {error}",
                error.line(),
                error.column()
            ),
        )
    })?;
    if let Some(output) = document.get("output").and_then(|v| v.as_str())
        && same_file(&spec_real, &root.base().join(output))
    {
        return Err(ArtifactError::path(
            output,
            "the output would overwrite the spec",
        ));
    }
    registry::make(document, root)
}

fn same_file(a: &Path, b: &Path) -> bool {
    match (a.canonicalize(), b.canonicalize()) {
        (Ok(a), Ok(b)) => a == b,
        _ => false,
    }
}
