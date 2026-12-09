//! Capability ports: interfaces without vendor types.
//!
//! Port of the original `src/ports/` boundary. Vendor SDKs (Postgres,
//! Docker, Telegram, model providers) appear only in `nod-providers`;
//! product policy in `nod-server` / `nod-runtime` depends on these
//! traits and on `nod-shared` contract types only. Cargo's dependency
//! graph enforces what `scripts/check-architecture.mjs` enforces upstream.

pub mod decisions;
pub mod key_store;

pub use decisions::{
    DecisionChoice, DecisionModel, DecisionQuestion, DecisionRequest, DecisionSelection, ForModel,
    ReviewModel,
};
pub use key_store::{CredentialKeyStore, KeyStoreError};
