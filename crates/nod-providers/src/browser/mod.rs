//! Browser bridge/worker client (Slice 8 core): the Rust
//! `Computer` port implementation speaking the existing
//! newline-JSON container protocol to the in-container worker,
//! which still drives the `agent-browser` binary and Chromium.
//! No direct CDP from Rust (plan OUT), no new crates.
//!
//! Deferred to later Slice 8 parts (recorded, not silently
//! dropped): one-shot bridge fallback + concurrent multiplex
//! demultiplexing, `browser_run` snippet execution, handoff
//! streaming endpoints, payments adapter wiring, and the
//! container assets. The Rust-side loopback proxy does not land
//! here: the proxy stays container-side next to Chromium (see
//! `client` module docs for the per-layer record).

pub mod client;
pub mod downloads;
pub mod protocol;

pub use client::{
    BrowserTransport, ContainerBridgeClient, ContainerConfig, DockerExecTransport,
    FailClosedTransport,
};
pub use downloads::{finalize_download, sanitize_download_name, sniff_pdf};
pub use protocol::{
    namespace_for, owner_profile_path, redact_text, redact_url, session_id_for,
    valid_container_name, validate_browser_url, validate_origin,
};
