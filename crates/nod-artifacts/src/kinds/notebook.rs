//! `notebook`: a Jupyter notebook (.ipynb, nbformat 4.5) built as JSON with
//! `serde_json`. Cell ids are derived from the cell position, so the same
//! spec always makes the same file. Nothing is executed: outputs are the
//! text the spec gives.

use schemars::JsonSchema;
use serde::Deserialize;
use serde::Serialize;
use serde_json::{Value, json};

use crate::error::{ArtifactError, Result};
use crate::kind::{Ctx, Kind, Produced};

/// Most cells in one notebook.
pub const MAX_CELLS: usize = 10_000;
/// Most outputs on one code cell.
pub const MAX_OUTPUTS: usize = 100;
/// Longest kernel name (Jupyter kernel names are short identifiers).
pub const MAX_KERNEL_NAME_LEN: usize = 64;

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Spec {
    /// The cells, top to bottom (1 to 10000).
    pub cells: Vec<Cell>,
    /// The kernel the notebook is for. Default Python 3:
    /// `{"name": "python3", "display_name": "Python 3 (ipykernel)", "language": "python"}`.
    #[serde(default)]
    pub kernel: Option<Kernel>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum CellType {
    /// Markdown text, rendered by Jupyter.
    Markdown,
    /// Code for the kernel.
    Code,
    /// Raw text passed through unrendered.
    Raw,
}

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Cell {
    /// "markdown", "code" or "raw".
    #[serde(rename = "type")]
    pub kind: CellType,
    /// The cell's text; line breaks are kept.
    pub source: String,
    /// Code cells only: text the cell printed, shown under it. Nothing is run.
    #[serde(default)]
    pub outputs: Vec<Output>,
    /// Code cells only: the `[n]` execution number shown beside the cell.
    #[serde(default)]
    pub execution_count: Option<u32>,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum Stream {
    #[default]
    Stdout,
    Stderr,
}

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Output {
    /// The printed text.
    pub text: String,
    /// "stdout" (default) or "stderr" (Jupyter shows it highlighted).
    #[serde(default)]
    pub stream: Stream,
}

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Kernel {
    /// Kernel name, letters, digits, `.`, `_` and `-` (for example "python3",
    /// "ir", "julia-1.10").
    pub name: String,
    /// Name shown in Jupyter. Default: `name`.
    #[serde(default)]
    pub display_name: Option<String>,
    /// Programming language, for example "python". Default "python".
    #[serde(default)]
    pub language: Option<String>,
}

pub struct Notebook;

impl Kind for Notebook {
    const NAME: &'static str = "notebook";
    const SUMMARY: &'static str = "A Jupyter notebook (.ipynb, nbformat 4.5) from markdown and code cells with optional printed outputs (nothing is executed).";
    const EXTENSIONS: &'static [&'static str] = &["ipynb"];
    type Spec = Spec;

    fn make(spec: Spec, _ctx: &Ctx<'_>) -> Result<Produced> {
        Ok(Produced::Bytes(render(&spec)?))
    }
}

/// Notebook text as Jupyter stores it: a list of lines, each keeping its
/// line break.
fn lines(text: &str) -> Value {
    let text = text.replace("\r\n", "\n");
    Value::Array(
        text.split_inclusive('\n')
            .map(|line| Value::String(line.to_string()))
            .collect(),
    )
}

fn validate(spec: &Spec) -> Result<()> {
    if spec.cells.is_empty() {
        return Err(ArtifactError::spec("cells", "needs at least one cell"));
    }
    if spec.cells.len() > MAX_CELLS {
        return Err(ArtifactError::limit(format!("more than {MAX_CELLS} cells")));
    }
    for (index, cell) in spec.cells.iter().enumerate() {
        let code = cell.kind == CellType::Code;
        if !code && !cell.outputs.is_empty() {
            return Err(ArtifactError::spec(
                format!("cells[{index}].outputs"),
                "only code cells have outputs",
            ));
        }
        if !code && cell.execution_count.is_some() {
            return Err(ArtifactError::spec(
                format!("cells[{index}].execution_count"),
                "only code cells have an execution count",
            ));
        }
        if cell.outputs.len() > MAX_OUTPUTS {
            return Err(ArtifactError::limit(format!(
                "cells[{index}].outputs has more than {MAX_OUTPUTS} outputs"
            )));
        }
    }
    if let Some(kernel) = &spec.kernel {
        let valid = !kernel.name.is_empty()
            && kernel.name.len() <= MAX_KERNEL_NAME_LEN
            && kernel
                .name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'));
        if !valid {
            return Err(ArtifactError::spec(
                "kernel.name",
                "use letters, digits, `.`, `_` and `-` only (for example \"python3\")",
            ));
        }
    }
    Ok(())
}

fn render(spec: &Spec) -> Result<Vec<u8>> {
    validate(spec)?;
    let cells: Vec<Value> = spec
        .cells
        .iter()
        .enumerate()
        .map(|(index, cell)| {
            let id = format!("cell-{}", index + 1);
            match cell.kind {
                CellType::Code => {
                    let outputs: Vec<Value> = cell
                        .outputs
                        .iter()
                        .map(|output| {
                            json!({
                                "output_type": "stream",
                                "name": match output.stream {
                                    Stream::Stdout => "stdout",
                                    Stream::Stderr => "stderr",
                                },
                                "text": lines(&output.text),
                            })
                        })
                        .collect();
                    json!({
                        "cell_type": "code",
                        "execution_count": cell.execution_count,
                        "id": id,
                        "metadata": {},
                        "outputs": outputs,
                        "source": lines(&cell.source),
                    })
                }
                CellType::Markdown | CellType::Raw => json!({
                    "cell_type": if cell.kind == CellType::Raw { "raw" } else { "markdown" },
                    "id": id,
                    "metadata": {},
                    "source": lines(&cell.source),
                }),
            }
        })
        .collect();
    let (name, display_name, language) = match &spec.kernel {
        Some(kernel) => (
            kernel.name.clone(),
            kernel
                .display_name
                .clone()
                .unwrap_or_else(|| kernel.name.clone()),
            kernel
                .language
                .clone()
                .unwrap_or_else(|| "python".to_string()),
        ),
        None => (
            "python3".to_string(),
            "Python 3 (ipykernel)".to_string(),
            "python".to_string(),
        ),
    };
    let notebook = json!({
        "cells": cells,
        "metadata": {
            "kernelspec": {
                "display_name": display_name,
                "language": language,
                "name": name,
            },
            "language_info": { "name": language },
        },
        "nbformat": 4,
        "nbformat_minor": 5,
    });
    // Jupyter writes one-space indentation and a final newline.
    let mut out = Vec::new();
    let formatter = serde_json::ser::PrettyFormatter::with_indent(b" ");
    let mut serializer = serde_json::Serializer::with_formatter(&mut out, formatter);
    notebook
        .serialize(&mut serializer)
        .map_err(|error| ArtifactError::failed(format!("notebook encoding failed: {error}")))?;
    out.push(b'\n');
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn notebook(value: serde_json::Value) -> Result<Value> {
        let spec: Spec = crate::kind::parse_spec(value)?;
        let bytes = render(&spec)?;
        Ok(serde_json::from_slice(&bytes).unwrap())
    }

    fn joined(source: &Value) -> String {
        source
            .as_array()
            .unwrap()
            .iter()
            .map(|line| line.as_str().unwrap())
            .collect()
    }

    #[test]
    fn writes_nbformat_4_5_with_cells_outputs_and_kernel() {
        let nb = notebook(serde_json::json!({
            "cells": [
                { "type": "markdown", "source": "# Title\n\n<script>x</script>" },
                { "type": "code", "source": "print(\"hi\")\nx = 1\n",
                  "execution_count": 1,
                  "outputs": [{ "text": "hi\n" }, { "text": "warn", "stream": "stderr" }] },
                { "type": "raw", "source": "raw" }
            ]
        }))
        .unwrap();
        assert_eq!(nb["nbformat"], 4);
        assert_eq!(nb["nbformat_minor"], 5);
        assert_eq!(nb["metadata"]["kernelspec"]["name"], "python3");
        assert_eq!(nb["metadata"]["language_info"]["name"], "python");
        let cells = nb["cells"].as_array().unwrap();
        assert_eq!(cells.len(), 3);
        assert_eq!(cells[0]["cell_type"], "markdown");
        assert_eq!(joined(&cells[0]["source"]), "# Title\n\n<script>x</script>");
        assert_eq!(cells[0]["source"][0], "# Title\n");
        assert_eq!(cells[1]["execution_count"], 1);
        assert_eq!(joined(&cells[1]["source"]), "print(\"hi\")\nx = 1\n");
        assert_eq!(cells[1]["outputs"][0]["output_type"], "stream");
        assert_eq!(cells[1]["outputs"][1]["name"], "stderr");
        assert_eq!(cells[2]["cell_type"], "raw");
        assert!(cells[0].get("outputs").is_none());
        let ids: Vec<&str> = cells.iter().map(|c| c["id"].as_str().unwrap()).collect();
        let mut unique = ids.clone();
        unique.sort_unstable();
        unique.dedup();
        assert_eq!(unique.len(), ids.len());
        assert!(ids.iter().all(|id| {
            !id.is_empty()
                && id.len() <= 64
                && id
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
        }));
    }

    #[test]
    fn custom_kernel_is_written() {
        let nb = notebook(serde_json::json!({
            "cells": [{ "type": "code", "source": "1 + 1" }],
            "kernel": { "name": "ir", "display_name": "R", "language": "R" }
        }))
        .unwrap();
        assert_eq!(nb["metadata"]["kernelspec"]["display_name"], "R");
        assert_eq!(nb["metadata"]["language_info"]["name"], "R");
        assert!(nb["cells"][0]["execution_count"].is_null());
    }

    #[test]
    fn misplaced_outputs_bad_kernels_and_empty_notebooks_are_refused() {
        let outputs = notebook(serde_json::json!({
            "cells": [{ "type": "markdown", "source": "x", "outputs": [{ "text": "y" }] }]
        }))
        .unwrap_err();
        assert!(
            outputs.to_string().contains("cells[0].outputs"),
            "{outputs}"
        );
        let kernel = notebook(serde_json::json!({
            "cells": [{ "type": "code", "source": "x" }],
            "kernel": { "name": "py 3; rm" }
        }))
        .unwrap_err();
        assert!(kernel.to_string().contains("kernel.name"), "{kernel}");
        assert!(notebook(serde_json::json!({ "cells": [] })).is_err());
        let typo =
            notebook(serde_json::json!({ "cells": [{ "type": "code", "src": "x" }] })).unwrap_err();
        assert!(typo.to_string().contains("cells[0]"), "{typo}");
    }
}
