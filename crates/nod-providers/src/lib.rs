//! Vendor adapters behind the `nod-ports` traits.
//!
//! Phase 0 slice: the environment credential key store (port of
//! `src/providers/environment/key-store.ts`). Later phases add the
//! Postgres, Docker/Bollard, browser, Composio, chat, speech and
//! telemetry providers; see `docs/04-rust-crate-selection.md`.

pub mod key_stores;
pub mod llm;

pub use key_stores::EnvironmentKeyStore;
pub use llm::{ChatClient, ProviderError};
