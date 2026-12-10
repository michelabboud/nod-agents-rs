//! Port of `src/ports/discovered.ts`: remote MCP/app discovery transport
//! and the discovered-app OAuth state machine.
//!
//! The transport injects no authentication of its own: callers build the
//! headers per request (upstream `tokenFor`/`appRequestHeaders`), and the
//! sorted headers are part of the client pool key, so a credential
//! rotation necessarily spawns a new pooled client.

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use thiserror::Error;
use tokio_util::sync::CancellationToken;

use crate::integrations::IntegrationFile;

/// Upstream `DiscoveredSignInRequired`: the saved sign-in was refused or
/// is incomplete, so the account must be connected again.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
#[error("{message}")]
pub struct DiscoveredSignInRequired {
    message: String,
    reason: Option<String>,
}

impl DiscoveredSignInRequired {
    pub fn new(reason: Option<String>) -> Self {
        let message = match &reason {
            Some(reason) => format!(
                "The service refused the saved sign-in ({reason}). Connect this account again."
            ),
            None => "Connect this account again.".to_string(),
        };
        Self { message, reason }
    }

    pub fn reason(&self) -> Option<&str> {
        self.reason.as_deref()
    }
}

/// Transport failure. Upstream throws plain `Error`s, sometimes with a
/// numeric `status` (HTTP failures) or a `reason` tag (OAuth refresh
/// mapping: `rate_limited` / `unavailable`).
#[derive(Debug, Error, Clone, PartialEq, Eq)]
#[error("{message}")]
pub struct DiscoveredTransportError {
    pub message: String,
    pub status: Option<u16>,
    pub reason: Option<String>,
}

impl DiscoveredTransportError {
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            status: None,
            reason: None,
        }
    }

    pub fn with_status(message: impl Into<String>, status: u16) -> Self {
        Self {
            message: message.into(),
            status: Some(status),
            reason: None,
        }
    }

    pub fn with_reason(message: impl Into<String>, reason: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            status: None,
            reason: Some(reason.into()),
        }
    }
}

pub type DiscoveredResult<T> = Result<T, DiscoveredTransportError>;

/// One tool from a remote MCP catalog (`DiscoveredTool`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DiscoveredTool {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(rename = "inputSchema")]
    pub input_schema: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub annotations: Option<Value>,
}

/// A remote catalog (`DiscoveredCatalog`): tools plus the server's SDK
/// `instructions`, when it sent any.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DiscoveredCatalog {
    pub tools: Vec<DiscoveredTool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instructions: Option<String>,
}

/// Result of the transport's plain-HTTP escape hatch: either a parsed
/// JSON/text body, or a downloaded file.
#[derive(Debug, Clone)]
pub enum DiscoveredHttpResponse {
    Body { status: u16, body: Value },
    File { status: u16, file: IntegrationFile },
}

/// The remote transport surface (`DiscoveredTransport`).
#[async_trait]
pub trait DiscoveredTransport: Send + Sync {
    /// Validate (and normalize) an endpoint address.
    async fn validate_endpoint(&self, endpoint: &str) -> DiscoveredResult<String>;

    /// Plain HTTP through the same SSRF-safe fetch path. Non-2xx throws
    /// with the HTTP `status` attached.
    async fn http(
        &self,
        endpoint: &str,
        headers: &Map<String, Value>,
        method: &str,
        body: Option<Value>,
        cancel: Option<CancellationToken>,
    ) -> DiscoveredResult<DiscoveredHttpResponse>;

    /// Connect (lazily, pooled) and list the remote catalog.
    async fn list_tools(
        &self,
        endpoint: &str,
        headers: &Map<String, Value>,
        cancel: Option<CancellationToken>,
    ) -> DiscoveredResult<DiscoveredCatalog>;

    /// Call one remote tool. A tool-level `isError` result is an error,
    /// never a returned value.
    async fn call_tool(
        &self,
        endpoint: &str,
        headers: &Map<String, Value>,
        name: &str,
        input: &Map<String, Value>,
        cancel: Option<CancellationToken>,
    ) -> DiscoveredResult<Value>;
}

/// OAuth tokens as kept in the sealed discovered state
/// (`DiscoveredOAuthTokens`). Extra token-endpoint fields are preserved.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DiscoveredOAuthTokens {
    pub access_token: String,
    pub token_type: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_in: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub refresh_token: Option<String>,
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

/// Authorization-server metadata subset Nod records
/// (`DiscoveredOAuthServerMetadata`); the full metadata document is kept
/// alongside it in `DiscoveredOAuthDiscovery`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DiscoveredOAuthServerMetadata {
    pub issuer: String,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        rename = "authorization_response_iss_parameter_supported"
    )]
    pub authorization_response_iss_parameter_supported: Option<bool>,
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

/// Saved discovery state (`DiscoveredOAuthDiscovery`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DiscoveredOAuthDiscovery {
    #[serde(rename = "authorizationServerUrl")]
    pub authorization_server_url: String,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        rename = "resourceMetadataUrl"
    )]
    pub resource_metadata_url: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        rename = "resourceMetadata"
    )]
    pub resource_metadata: Option<Value>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        rename = "authorizationServerMetadata"
    )]
    pub authorization_server_metadata: Option<Value>,
}

/// The single sealed OAuth state blob (`DiscoveredOAuthState`). Plaintext
/// exists only inside the vault-sealed grant row; the database stores
/// only `sha256(state)` for the live attempt.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DiscoveredOAuthState {
    #[serde(rename = "redirectUri")]
    pub redirect_uri: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        rename = "clientInformation"
    )]
    pub client_information: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tokens: Option<DiscoveredOAuthTokens>,
    /// Epoch milliseconds. Absent when the token response carried no
    /// `expires_in` — and then the token is reused forever without a
    /// refresh attempt (upstream invariant).
    #[serde(default, skip_serializing_if = "Option::is_none", rename = "expiresAt")]
    pub expires_at: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verifier: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub discovery: Option<DiscoveredOAuthDiscovery>,
}

impl DiscoveredOAuthState {
    pub fn client_id(&self) -> Option<&str> {
        self.client_information
            .as_ref()
            .and_then(|info| info.get("client_id"))
            .and_then(Value::as_str)
    }
}

/// Result of `begin`: the authorization URL plus the mutated sealed state
/// the caller must persist.
#[derive(Debug, Clone, PartialEq)]
pub struct DiscoveredOAuthBegin {
    pub url: String,
    pub saved: DiscoveredOAuthState,
}

/// The discovered OAuth flow (`DiscoveredOAuth`): a thin layer over the
/// authorization server's discovery, dynamic registration, PKCE and token
/// endpoints, persisting everything into the sealed state blob.
#[async_trait]
pub trait DiscoveredOAuth: Send + Sync {
    #[allow(clippy::too_many_arguments)]
    async fn begin(
        &self,
        endpoint: &str,
        redirect_uri: &str,
        state: &str,
        scope: Option<String>,
        client_id: Option<String>,
        metadata: Option<Value>,
    ) -> DiscoveredResult<DiscoveredOAuthBegin>;

    async fn finish(
        &self,
        endpoint: &str,
        saved: DiscoveredOAuthState,
        code: &str,
    ) -> DiscoveredResult<DiscoveredOAuthState>;

    async fn refresh(
        &self,
        endpoint: &str,
        saved: DiscoveredOAuthState,
        cancel: Option<CancellationToken>,
    ) -> Result<DiscoveredOAuthState, DiscoveredOAuthError>;
}

/// `refresh` failures: either the saved sign-in is gone (reconnect), or a
/// tagged transport failure (`rate_limited` / `unavailable`).
#[derive(Debug, Error)]
pub enum DiscoveredOAuthError {
    #[error(transparent)]
    SignInRequired(#[from] DiscoveredSignInRequired),
    #[error(transparent)]
    Transport(#[from] DiscoveredTransportError),
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn sign_in_required_messages_match_upstream() {
        assert_eq!(
            DiscoveredSignInRequired::new(None).to_string(),
            "Connect this account again."
        );
        assert_eq!(
            DiscoveredSignInRequired::new(Some("invalid_grant: expired".into())).to_string(),
            "The service refused the saved sign-in (invalid_grant: expired). \
             Connect this account again."
        );
    }

    #[test]
    fn oauth_state_serializes_with_camel_case_keys() {
        let state = DiscoveredOAuthState {
            redirect_uri: "https://nod.example/callback".into(),
            scope: Some("read".into()),
            client_information: Some(json!({"client_id": "cid"})),
            tokens: Some(DiscoveredOAuthTokens {
                access_token: "at".into(),
                token_type: "Bearer".into(),
                expires_in: Some(3600),
                scope: None,
                refresh_token: Some("rt".into()),
                extra: Map::new(),
            }),
            expires_at: Some(1_700_000_000_000),
            verifier: Some("verifier".into()),
            discovery: None,
        };
        let value = serde_json::to_value(&state).unwrap();
        assert_eq!(value["redirectUri"], "https://nod.example/callback");
        assert_eq!(value["clientInformation"]["client_id"], "cid");
        assert_eq!(value["expiresAt"], 1_700_000_000_000_i64);
        assert_eq!(value["tokens"]["access_token"], "at");
        assert_eq!(state.client_id(), Some("cid"));
    }
}
