//! `nod-artifacts`: makes artifact files from JSON specs inside the agent's
//! workspace (ADR 0003). The binary in `main.rs` is the only entry point the
//! agent uses; this library exists so the kinds can be tested directly.

pub mod doc;
pub mod error;
pub mod fonts;
pub mod inspect;
pub mod kind;
pub mod kinds;
pub mod limits;
pub mod paths;
pub mod registry;
pub mod render;
pub mod typst_world;

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::Path;
use std::sync::Mutex;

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

/// The last panic message, kept by the hook [`install_panic_hook`] installs
/// so [`guarded`] can report it as JSON instead of the default stderr text.
static LAST_PANIC: Mutex<Option<String>> = Mutex::new(None);

/// Replaces the default panic printer: the binary's error contract is one
/// JSON object on stderr, so a panic's text is kept for [`guarded`] to
/// report instead of being printed.
pub fn install_panic_hook() {
    std::panic::set_hook(Box::new(|info| {
        let location = info
            .location()
            .map(|l| format!(" at {}:{}", l.file(), l.line()))
            .unwrap_or_default();
        let message = info
            .payload()
            .downcast_ref::<&str>()
            .map(|s| s.to_string())
            .or_else(|| info.payload().downcast_ref::<String>().cloned())
            .unwrap_or_else(|| "unknown panic".to_string());
        if let Ok(mut last) = LAST_PANIC.lock() {
            *last = Some(format!("{message}{location}"));
        }
    }));
}

/// Runs `work`, turning a panic inside a parser or renderer into a
/// `Failed` error. Libraries reading hostile files have panicked before;
/// a panic must not escape the JSON contract.
pub fn guarded<T>(work: impl FnOnce() -> Result<T>) -> Result<T> {
    catch_unwind(AssertUnwindSafe(work)).unwrap_or_else(|_| {
        let detail = LAST_PANIC
            .lock()
            .ok()
            .and_then(|mut last| last.take())
            .unwrap_or_else(|| "no detail".to_string());
        Err(ArtifactError::failed(format!(
            "the file could not be processed (internal error: {detail})"
        )))
    })
}
