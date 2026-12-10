//! Discovered (remote MCP / direct-app) providers: port of
//! `src/providers/discovered/` plus the fetch and normalization helpers
//! they depend on upstream (`remote.ts`, `oauth.ts`, `app-files.ts`,
//! parts of `shared/json-schema.ts`).
//!
//! The discovered-connections *service* (proposals, catalog caching,
//! verify-at-connect, approval execution) is Phase-4 work; this module
//! is the transport + OAuth layer it will drive.

pub mod fetch;
pub mod legacy_sse;
pub mod normalize;
pub mod oauth;
pub mod remote;

pub use fetch::{
    FILE_BYTES, PinnedResponse, SafeRemoteFetch, ValidateFn, owner_address, public_endpoint,
    public_https, public_validate,
};
pub use normalize::{compact, failure_text, mcp_files, without_schema_patterns};
pub use oauth::RemoteDiscoveredOAuth;
pub use remote::RemoteTransport;
