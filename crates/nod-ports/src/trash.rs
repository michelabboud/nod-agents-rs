//! Trash port (upstream `src/ports/trash.ts`): move a path to
//! the OS trash, recoverably. Upstream wires this only in
//! desktop mode (`trash: desktopMode ? desktopTrash() :
//! undefined`, composition.ts); the Rust std implementation
//! (`nod-providers/trash.rs`, freedesktop XDG trash) is
//! host-available in server mode too — recorded divergence,
//! matching upstream desktop-mode semantics wherever a home
//! directory resolves.

use std::path::Path;

#[async_trait::async_trait]
pub trait Trash: Send + Sync {
    /// Whether trashing is available on this host (upstream
    /// `ready()`; composition gates the local-files service
    /// on mere presence of a `Trash`).
    async fn ready(&self) -> bool;
    /// Move `path` into the trash (upstream `put(path)`).
    async fn put(&self, path: &Path) -> Result<(), String>;
}
