//! Workspace execution core (Slice 9 Part A): the `Workspace`
//! port implementation over per-command `docker exec` processes
//! running the ported Python supervisor inside the long-lived
//! `nod-workspace` container (upstream
//! `src/providers/docker/{index,command}.ts`).
//!
//! Placement: a sibling of `browser/` mirroring its file split
//! (`protocol` / `transport` / `client` / `artifacts` plus
//! `programs` for the in-container Python), per the Slice 9 Rust
//! research — the browser transport is one persistent bridge,
//! workspace exec is per-command supervised processes, so the
//! protocols stay separate behind separate fakeable traits.
//!
//! Container lifecycle: the server never creates, stops, or
//! removes the container (operator/compose owns it, as upstream);
//! this core validates the name, reuses the one container for
//! every command, gates on an optional daemon-`ready` hook, and
//! fails closed (`Unavailable`, nothing spawned) when no container
//! is configured. Composition wiring landed in Slice 9 Part B
//! (approvals; sandbox *tool* composition is threaded through
//! the server tool registry); `Dockerfile.workspace` / compose
//! parity assets remain operator-owned, not this core.
//!
//! `LOCAL_FILES_*` (owner computer) is deliberately not executed
//! here: plan Slice 9 keeps it behind the `localFiles` seams in
//! `nod-server`. Only its action vocabulary lives in `nod-ports`.
//!
//! Recorded open decisions carried from upstream research (kept at
//! upstream parity in this core): sandbox symlink tightening is a
//! sandbox-binding decision (artifact channel already fails closed
//! on symlink components); URL-source CLI `sha256` stays optional
//! with the sealed install tree as the control; the artifact
//! writer keeps fsync+atomic-replace (sandbox writer parity is a
//! binding-part decision).

pub mod artifacts;
pub mod client;
pub mod programs;
pub mod protocol;
pub mod transport;

pub use client::{DaemonReady, DockerWorkspace, WorkspaceConfig};
pub use protocol::{
    bot_environment, bot_home, bot_user, bot_workspace_path, connected_user,
    valid_workspace_container_name, workspace_file, workspace_relative,
};
pub use transport::{
    DockerExecTransportFactory, FailClosedTransportFactory, TransportSpec, WorkspaceTransport,
    WorkspaceTransportFactory,
};
