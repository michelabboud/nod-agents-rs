//! Errors the tool reports. Every error is printed as one JSON object on
//! stderr so the agent can read the failing field and fix its spec.

use std::fmt;

/// Exit code for a spec the agent can fix (bad field, bad path, unknown kind).
pub const EXIT_SPEC: i32 = 2;
/// Exit code for a failure the agent cannot fix by editing the spec.
pub const EXIT_FAILURE: i32 = 1;

#[derive(Debug)]
pub enum ArtifactError {
    /// The spec is wrong. `field` is the JSON path of the offending value
    /// (`blocks[3].rows`), empty when the whole document is wrong.
    Spec { field: String, message: String },
    /// A path in the spec is not allowed (outside the working folder,
    /// wrong extension, missing input).
    Path { path: String, message: String },
    /// A resource limit was hit (input too large, too many items).
    Limit { message: String },
    /// Rendering or writing failed.
    Failed { message: String },
}

impl ArtifactError {
    pub fn spec(field: impl Into<String>, message: impl Into<String>) -> Self {
        Self::Spec {
            field: field.into(),
            message: message.into(),
        }
    }

    pub fn path(path: impl Into<String>, message: impl Into<String>) -> Self {
        Self::Path {
            path: path.into(),
            message: message.into(),
        }
    }

    pub fn limit(message: impl Into<String>) -> Self {
        Self::Limit {
            message: message.into(),
        }
    }

    pub fn failed(message: impl Into<String>) -> Self {
        Self::Failed {
            message: message.into(),
        }
    }

    pub fn exit_code(&self) -> i32 {
        match self {
            Self::Spec { .. } | Self::Path { .. } | Self::Limit { .. } => EXIT_SPEC,
            Self::Failed { .. } => EXIT_FAILURE,
        }
    }

    /// The JSON object printed on stderr.
    pub fn to_json(&self) -> serde_json::Value {
        match self {
            Self::Spec { field, message } => serde_json::json!({
                "ok": false, "error": "spec", "field": field, "message": message,
            }),
            Self::Path { path, message } => serde_json::json!({
                "ok": false, "error": "path", "path": path, "message": message,
            }),
            Self::Limit { message } => serde_json::json!({
                "ok": false, "error": "limit", "message": message,
            }),
            Self::Failed { message } => serde_json::json!({
                "ok": false, "error": "failed", "message": message,
            }),
        }
    }
}

impl fmt::Display for ArtifactError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Spec { field, message } if field.is_empty() => write!(f, "spec: {message}"),
            Self::Spec { field, message } => write!(f, "spec field `{field}`: {message}"),
            Self::Path { path, message } => write!(f, "path `{path}`: {message}"),
            Self::Limit { message } => write!(f, "limit: {message}"),
            Self::Failed { message } => write!(f, "failed: {message}"),
        }
    }
}

impl std::error::Error for ArtifactError {}

impl From<std::io::Error> for ArtifactError {
    fn from(error: std::io::Error) -> Self {
        // Writing past the output-size cap fails with EFBIG once SIGXFSZ is
        // ignored (limits::apply): that is the limit, not a failure.
        if error.kind() == std::io::ErrorKind::FileTooLarge {
            return Self::limit(format!(
                "the output is larger than {} MB",
                crate::limits::MAX_OUTPUT_MB
            ));
        }
        Self::failed(error.to_string())
    }
}

pub type Result<T> = std::result::Result<T, ArtifactError>;
