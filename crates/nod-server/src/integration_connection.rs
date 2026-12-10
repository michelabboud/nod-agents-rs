//! Connection completion verification (port of upstream
//! `src/server/integration-connection.ts`): validates the
//! OAuth callback query against the pending row and the
//! provider's inspected account before the service claims
//! the connection.
//!
//! Divergences: zod parse failures surface as the same
//! plain messages upstream throws explicitly; the
//! `verified` callback is a trait-object hook instead of a
//! closure parameter.

use std::sync::Arc;

use nod_ports::IntegrationProvider;
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::integrations::{normalized_email, utf16_len};

/// Service-layer error with an HTTP status (upstream
/// `IntegrationError` in integration-connection.ts).
#[derive(Debug, Clone)]
pub struct IntegrationError {
    pub status_code: u16,
    pub message: String,
    pub code: Option<String>,
    pub not_run: bool,
    pub internal: bool,
}

impl IntegrationError {
    pub fn new(status_code: u16, message: impl Into<String>) -> Self {
        Self {
            status_code,
            message: message.into(),
            code: None,
            not_run: false,
            internal: false,
        }
    }

    pub fn with_code(status_code: u16, message: impl Into<String>, code: &str) -> Self {
        Self {
            status_code,
            message: message.into(),
            code: Some(code.to_string()),
            not_run: false,
            internal: false,
        }
    }
}

impl std::fmt::Display for IntegrationError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl std::error::Error for IntegrationError {}

impl From<sqlx::Error> for IntegrationError {
    fn from(_error: sqlx::Error) -> Self {
        // Upstream maps unknown route errors to a generic
        // 502; `internal` marks the message as generic.
        Self {
            status_code: 502,
            message: "The connection provider could not complete this request.".to_string(),
            code: None,
            not_run: false,
            internal: true,
        }
    }
}

/// Fields of the pending row the verifier reads.
#[derive(Debug, Clone)]
pub struct PendingConnection {
    pub slug: String,
    pub account_id: Option<String>,
    pub callback_hash: Option<String>,
    pub configuration_id: Option<String>,
    pub original_email: Option<Option<String>>,
    pub original_auth_config_id: Option<String>,
    pub verify_owner: bool,
}

fn sha256_hex(text: &str) -> String {
    let digest = Sha256::digest(text.as_bytes());
    digest.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn parse_callback_query(
    query: &Value,
) -> Result<(String, String, Option<String>), IntegrationError> {
    let invalid = || IntegrationError::new(400, "The connection callback is invalid.");
    let Some(object) = query.as_object() else {
        return Err(invalid());
    };
    let state = object
        .get("state")
        .and_then(Value::as_str)
        .filter(|text| {
            text.len() == 43
                && text
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
        })
        .ok_or_else(invalid)?;
    let account_id = object
        .get("accountId")
        .and_then(Value::as_str)
        .filter(|text| !text.is_empty() && utf16_len(text) <= 200)
        .ok_or_else(invalid)?;
    let pending_account_id = match object.get("pendingAccountId") {
        None | Some(Value::Null) => None,
        Some(Value::String(text)) if !text.is_empty() && utf16_len(text) <= 200 => {
            Some(text.clone())
        }
        Some(_) => return Err(invalid()),
    };
    match object.get("success") {
        Some(Value::Bool(true)) => {}
        _ => return Err(invalid()),
    }
    Ok((
        state.to_string(),
        account_id.to_string(),
        pending_account_id,
    ))
}

/// Verified completion: the confirmed account id, the
/// state hash, the inspected identity fields, and the
/// callback's pending account id when present.
pub struct VerifiedCompletion {
    pub account_id: String,
    pub state_hash: String,
    pub pending_account_id: Option<String>,
    pub account_name: Option<String>,
    pub account_email: Option<String>,
}

/// Port of `verifyIntegrationCompletion`.
pub async fn verify_integration_completion(
    query: &Value,
    provider: &dyn IntegrationProvider,
    owner_id: &str,
    pending: &PendingConnection,
    verified: Option<&(dyn Fn(String) + Send + Sync)>,
) -> Result<VerifiedCompletion, IntegrationError> {
    let (state, account_id, pending_account_id) = parse_callback_query(query)?;
    if !provider.configured() {
        return Err(IntegrationError::new(
            503,
            "Connections are not configured.",
        ));
    }
    let claimed = pending_account_id.as_deref().unwrap_or(&account_id);
    if pending.account_id.as_deref() != Some(claimed) {
        return Err(IntegrationError::new(
            409,
            "This connection request has expired. Connect the app again.",
        ));
    }
    if pending
        .callback_hash
        .as_deref()
        .is_none_or(|hash| hash != sha256_hex(&state))
    {
        return Err(IntegrationError::new(
            409,
            "This connection request has expired. Connect the app again.",
        ));
    }
    if provider.configuration_id().as_deref() != pending.configuration_id.as_deref() {
        return Err(IntegrationError::new(
            409,
            "This connection sign-in configuration is unavailable.",
        ));
    }
    let verify_owner = pending.verify_owner || pending_account_id.is_some();
    let inspected = provider
        .inspect_account(&account_id, owner_id, verify_owner)
        .await
        .map_err(|error| IntegrationError::new(error.status_code(), error.to_string()))?;
    if pending_account_id.is_some()
        && pending_account_id.as_deref() != Some(&account_id)
        && let Some(hook) = verified
    {
        hook(account_id.clone());
    }
    if !inspected.active || inspected.service != pending.slug {
        return Err(IntegrationError::new(
            409,
            "This connection sign-in configuration is unavailable.",
        ));
    }
    if let Some(original_email) = &pending.original_email {
        let matches = original_email
            .as_deref()
            .and_then(normalized_email)
            .is_some_and(|expected| {
                inspected
                    .account_email
                    .as_deref()
                    .and_then(normalized_email)
                    .as_deref()
                    == Some(expected.as_str())
            });
        if !matches {
            return Err(IntegrationError::new(
                409,
                "Connect the original account for this app.",
            ));
        }
    }
    if let Some(original_auth_config_id) = &pending.original_auth_config_id
        && inspected.auth_config_id.as_deref() != Some(original_auth_config_id.as_str())
    {
        return Err(IntegrationError::new(
            409,
            "This connection sign-in configuration is unavailable.",
        ));
    }
    Ok(VerifiedCompletion {
        account_id,
        state_hash: sha256_hex(&state),
        pending_account_id,
        account_name: inspected.account_name,
        account_email: inspected.account_email,
    })
}

pub type VerifiedHook = Arc<dyn Fn(String) + Send + Sync>;
