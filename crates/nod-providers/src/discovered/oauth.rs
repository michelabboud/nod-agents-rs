//! Port of `createDiscoveredOAuth` (providers/discovered/oauth.ts).
//!
//! Upstream is a thin `OAuthClientProvider` over the MCP SDK's
//! `auth()`/`refreshAuthorization()`; here the same wire sequence is
//! implemented directly over the pinned fetch: protected-resource and
//! authorization-server discovery, dynamic client registration, PKCE
//! authorization URL, code exchange, and refresh — persisting every
//! step into the sealed `DiscoveredOAuthState` blob. (The `oauth2`
//! crate is reserved for the model-provider sign-in flows, where its
//! endpoint/client model fits; the MCP flow needs raw control over
//! discovery and error mapping.)

use std::{
    future::Future,
    pin::Pin,
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use async_trait::async_trait;
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD as B64URL};
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};
use tokio_util::sync::CancellationToken;
use url::Url;

use nod_ports::{
    DiscoveredOAuth, DiscoveredOAuthBegin, DiscoveredOAuthDiscovery, DiscoveredOAuthError,
    DiscoveredOAuthState, DiscoveredOAuthTokens, DiscoveredResult, DiscoveredSignInRequired,
    DiscoveredTransportError,
};

use crate::discovered::fetch::{SafeRemoteFetch, public_https};
use crate::public_web::SystemResolver;

type SignInLinkFn = Arc<
    dyn Fn(String) -> Pin<Box<dyn Future<Output = Result<String, String>> + Send>> + Send + Sync,
>;

const TIMEOUT: Duration = Duration::from_secs(30);

/// The discovered OAuth implementation (`createDiscoveredOAuth`).
#[derive(Clone)]
pub struct RemoteDiscoveredOAuth {
    fetch: Arc<SafeRemoteFetch>,
    sign_in_link: SignInLinkFn,
}

impl RemoteDiscoveredOAuth {
    pub fn new(fetch: Arc<SafeRemoteFetch>) -> Self {
        Self::with_sign_in_link(
            fetch,
            Arc::new(|link: String| {
                Box::pin(async move {
                    let resolver = SystemResolver;
                    Ok(public_https(&link, &resolver).await?.0.to_string())
                })
            }),
        )
    }

    pub fn with_sign_in_link(fetch: Arc<SafeRemoteFetch>, sign_in_link: SignInLinkFn) -> Self {
        Self {
            fetch,
            sign_in_link,
        }
    }

    async fn get_json(&self, url: &str) -> Result<Option<Value>, String> {
        let response = self.fetch.fetch(url, "GET", &[], None, None, false).await?;
        if !response.ok() {
            return Ok(None);
        }
        Ok(serde_json::from_slice(&response.body).ok())
    }

    async fn post_form(
        &self,
        url: &str,
        params: &[(String, String)],
        cancel: Option<CancellationToken>,
    ) -> Result<(u16, Value), String> {
        let mut body = String::new();
        for (key, value) in params {
            if !body.is_empty() {
                body.push('&');
            }
            body.push_str(&form_escape(key));
            body.push('=');
            body.push_str(&form_escape(value));
        }
        let body = body.into_bytes();
        let headers = vec![(
            "Content-Type".to_string(),
            "application/x-www-form-urlencoded".to_string(),
        )];
        let response = self
            .fetch
            .fetch(url, "POST", &headers, Some(body), cancel, false)
            .await?;
        let value: Value = serde_json::from_slice(&response.body).unwrap_or_else(|_| {
            Value::String(String::from_utf8_lossy(&response.body).into_owned())
        });
        Ok((response.status, value))
    }

    async fn post_json(&self, url: &str, body: &Value) -> Result<Value, String> {
        let headers = vec![("Content-Type".to_string(), "application/json".to_string())];
        let bytes = serde_json::to_vec(body).map_err(|e| e.to_string())?;
        let response = self
            .fetch
            .fetch(url, "POST", &headers, Some(bytes), None, false)
            .await?;
        if !response.ok() {
            return Err(format!(
                "The registration request failed ({}): {}",
                response.status,
                String::from_utf8_lossy(&response.body)
            ));
        }
        serde_json::from_slice(&response.body).map_err(|e| e.to_string())
    }

    /// Discovery: protected-resource metadata first (to find the
    /// authorization server), then authorization-server metadata.
    /// Results are saved into the state, mirroring the SDK provider
    /// callbacks.
    async fn discover(
        &self,
        endpoint: &str,
        saved: &mut DiscoveredOAuthState,
    ) -> Result<DiscoveredOAuthDiscovery, String> {
        if let Some(existing) = &saved.discovery {
            return Ok(existing.clone());
        }
        let server_url = Url::parse(endpoint).map_err(|e| e.to_string())?;
        let mut resource_url: Option<String> = None;
        let mut resource_metadata: Option<Value> = None;
        let origin = origin_of(&server_url);
        let prm_candidates = [
            format!(
                "{origin}/.well-known/oauth-protected-resource{}",
                server_url.path()
            ),
            format!("{origin}/.well-known/oauth-protected-resource"),
        ];
        for candidate in &prm_candidates {
            if let Some(value) = self.get_json(candidate).await?
                && value.get("authorization_servers").is_some()
            {
                resource_url = Some(candidate.clone());
                resource_metadata = Some(value);
                break;
            }
        }
        let issuer_hint = resource_metadata
            .as_ref()
            .and_then(|meta| meta.get("authorization_servers"))
            .and_then(Value::as_array)
            .and_then(|servers| servers.first())
            .and_then(Value::as_str)
            .map(str::to_string);
        let as_base = issuer_hint.as_deref().unwrap_or(&origin);
        let mut metadata: Option<Value> = None;
        let path_suffix = if as_base == origin {
            server_url.path().to_string()
        } else {
            String::new()
        };
        for well_known in ["oauth-authorization-server", "openid-configuration"] {
            for suffix in [
                format!("{as_base}/.well-known/{well_known}{path_suffix}"),
                format!("{as_base}/.well-known/{well_known}"),
            ] {
                if let Some(value) = self.get_json(&suffix).await?
                    && value.get("authorization_endpoint").is_some()
                {
                    metadata = Some(value);
                    break;
                }
            }
            if metadata.is_some() {
                break;
            }
        }
        let metadata = metadata.ok_or_else(|| {
            "The service did not provide OAuth discovery information.".to_string()
        })?;
        let authorization_server_url = metadata
            .get("issuer")
            .and_then(Value::as_str)
            .map(str::to_string)
            .unwrap_or_else(|| as_base.to_string());
        let discovery = DiscoveredOAuthDiscovery {
            authorization_server_url,
            resource_metadata_url: resource_url,
            resource_metadata,
            authorization_server_metadata: Some(metadata),
        };
        saved.discovery = Some(discovery.clone());
        Ok(discovery)
    }

    async fn ensure_client(
        &self,
        saved: &mut DiscoveredOAuthState,
        discovery: &DiscoveredOAuthDiscovery,
    ) -> Result<String, String> {
        if let Some(client_id) = saved.client_id() {
            return Ok(client_id.to_string());
        }
        let registration_endpoint = discovery
            .authorization_server_metadata
            .as_ref()
            .and_then(|meta| meta.get("registration_endpoint"))
            .and_then(Value::as_str);
        let Some(registration_endpoint) = registration_endpoint else {
            return Err("The service did not provide a sign-in link.".to_string());
        };
        let mut client_metadata = Map::new();
        client_metadata.insert("client_name".into(), Value::String("Nod".into()));
        client_metadata.insert(
            "redirect_uris".into(),
            Value::Array(vec![Value::String(saved.redirect_uri.clone())]),
        );
        client_metadata.insert(
            "grant_types".into(),
            Value::Array(vec![
                Value::String("authorization_code".into()),
                Value::String("refresh_token".into()),
            ]),
        );
        client_metadata.insert(
            "response_types".into(),
            Value::Array(vec![Value::String("code".into())]),
        );
        client_metadata.insert(
            "token_endpoint_auth_method".into(),
            Value::String("none".into()),
        );
        if let Some(scope) = &saved.scope {
            client_metadata.insert("scope".into(), Value::String(scope.clone()));
        }
        let registered = self
            .post_json(registration_endpoint, &Value::Object(client_metadata))
            .await?;
        let client_id = registered
            .get("client_id")
            .and_then(Value::as_str)
            .map(str::to_string)
            .ok_or_else(|| "The service did not provide a sign-in link.".to_string())?;
        saved.client_information = Some(registered);
        Ok(client_id)
    }

    fn token_endpoint(discovery: &DiscoveredOAuthDiscovery) -> Result<String, String> {
        discovery
            .authorization_server_metadata
            .as_ref()
            .and_then(|meta| meta.get("token_endpoint"))
            .and_then(Value::as_str)
            .map(str::to_string)
            .ok_or_else(|| "The service did not provide OAuth token information.".to_string())
    }

    fn authorization_endpoint(discovery: &DiscoveredOAuthDiscovery) -> Result<String, String> {
        discovery
            .authorization_server_metadata
            .as_ref()
            .and_then(|meta| meta.get("authorization_endpoint"))
            .and_then(Value::as_str)
            .map(str::to_string)
            .ok_or_else(|| "The service did not provide a sign-in link.".to_string())
    }

    fn resource_param(discovery: &DiscoveredOAuthDiscovery) -> Option<String> {
        discovery
            .resource_metadata
            .as_ref()
            .and_then(|meta| meta.get("resource"))
            .and_then(Value::as_str)
            .map(str::to_string)
    }
}

fn origin_of(url: &Url) -> String {
    let mut origin = format!("{}://{}", url.scheme(), url.host_str().unwrap_or_default());
    if let Some(port) = url.port() {
        origin.push_str(&format!(":{port}"));
    }
    origin
}

fn form_escape(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for byte in value.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(byte as char)
            }
            b' ' => out.push('+'),
            _ => out.push_str(&format!("%{byte:02X}")),
        }
    }
    out
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

fn parse_tokens(value: &Value) -> Result<DiscoveredOAuthTokens, String> {
    let object = value
        .as_object()
        .ok_or_else(|| "The service did not complete sign-in.".to_string())?;
    let access_token = object
        .get("access_token")
        .and_then(Value::as_str)
        .filter(|token| !token.is_empty())
        .ok_or_else(|| "The service did not complete sign-in.".to_string())?
        .to_string();
    let token_type = object
        .get("token_type")
        .and_then(Value::as_str)
        .unwrap_or("Bearer")
        .to_string();
    let expires_in = object.get("expires_in").and_then(Value::as_i64);
    let scope = object
        .get("scope")
        .and_then(Value::as_str)
        .map(str::to_string);
    let refresh_token = object
        .get("refresh_token")
        .and_then(Value::as_str)
        .map(str::to_string);
    let mut extra = object.clone();
    for key in [
        "access_token",
        "token_type",
        "expires_in",
        "scope",
        "refresh_token",
    ] {
        extra.remove(key);
    }
    Ok(DiscoveredOAuthTokens {
        access_token,
        token_type,
        expires_in,
        scope,
        refresh_token,
        extra,
    })
}

fn save_tokens(saved: &mut DiscoveredOAuthState, tokens: DiscoveredOAuthTokens) {
    saved.expires_at = tokens.expires_in.map(|seconds| now_ms() + seconds * 1000);
    saved.tokens = Some(tokens);
}

fn truncate_chars(text: &str, units: usize) -> String {
    if text.encode_utf16().count() <= units {
        return text.to_string();
    }
    let kept: Vec<u16> = text.encode_utf16().take(units).collect();
    String::from_utf16_lossy(&kept)
}

#[async_trait]
impl DiscoveredOAuth for RemoteDiscoveredOAuth {
    async fn begin(
        &self,
        endpoint: &str,
        redirect_uri: &str,
        state: &str,
        scope: Option<String>,
        client_id: Option<String>,
        metadata: Option<Value>,
    ) -> DiscoveredResult<DiscoveredOAuthBegin> {
        let mut saved = DiscoveredOAuthState {
            redirect_uri: redirect_uri.to_string(),
            scope: scope.clone(),
            client_information: client_id.as_ref().map(|id| {
                let mut info = serde_json::json!({"client_id": id.clone()});
                if let Some(issuer) = metadata
                    .as_ref()
                    .and_then(|meta| meta.get("issuer"))
                    .and_then(Value::as_str)
                {
                    info["issuer"] = Value::String(issuer.to_string());
                }
                info
            }),
            tokens: None,
            expires_at: None,
            verifier: None,
            discovery: metadata.as_ref().map(|meta| DiscoveredOAuthDiscovery {
                authorization_server_url: meta
                    .get("issuer")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_string(),
                resource_metadata_url: None,
                resource_metadata: None,
                authorization_server_metadata: Some(meta.clone()),
            }),
        };
        let this = self.clone();
        let endpoint = endpoint.to_string();
        let state = state.to_string();
        let result = tokio::time::timeout(TIMEOUT, async move {
            let discovery = this.discover(&endpoint, &mut saved).await?;
            let client_id = this.ensure_client(&mut saved, &discovery).await?;
            let authorization_endpoint = Self::authorization_endpoint(&discovery)?;
            let mut verifier_bytes = [0u8; 32];
            getrandom::fill(&mut verifier_bytes).map_err(|e| e.to_string())?;
            let verifier = B64URL.encode(verifier_bytes);
            let challenge = B64URL.encode(Sha256::digest(verifier.as_bytes()));
            saved.verifier = Some(verifier);
            let mut url = Url::parse(&authorization_endpoint).map_err(|e| e.to_string())?;
            {
                let mut pairs = url.query_pairs_mut();
                pairs.append_pair("response_type", "code");
                pairs.append_pair("client_id", &client_id);
                pairs.append_pair("redirect_uri", &saved.redirect_uri);
                pairs.append_pair("state", &state);
                pairs.append_pair("code_challenge", &challenge);
                pairs.append_pair("code_challenge_method", "S256");
                if let Some(scope) = &saved.scope {
                    pairs.append_pair("scope", scope);
                }
            }
            Ok::<(String, DiscoveredOAuthState), String>((url.to_string(), saved))
        })
        .await;
        let (url, saved) = match result {
            Ok(Ok((url, saved))) => (url, saved),
            Ok(Err(message)) => return Err(DiscoveredTransportError::new(message)),
            Err(_) => {
                return Err(DiscoveredTransportError::new(
                    "The sign-in request timed out.",
                ));
            }
        };
        let url = (self.sign_in_link)(url)
            .await
            .map_err(DiscoveredTransportError::new)?;
        Ok(DiscoveredOAuthBegin { url, saved })
    }

    async fn finish(
        &self,
        endpoint: &str,
        mut saved: DiscoveredOAuthState,
        code: &str,
    ) -> DiscoveredResult<DiscoveredOAuthState> {
        let this = self.clone();
        let endpoint = endpoint.to_string();
        let code = code.to_string();
        let result = tokio::time::timeout(TIMEOUT, async move {
            let discovery = this.discover(&endpoint, &mut saved).await?;
            let client_id = this.ensure_client(&mut saved, &discovery).await?;
            let verifier = saved
                .verifier
                .clone()
                .ok_or_else(|| "The sign-in request is unavailable.".to_string())?;
            let token_endpoint = Self::token_endpoint(&discovery)?;
            let mut params = vec![
                ("grant_type".to_string(), "authorization_code".to_string()),
                ("code".to_string(), code),
                ("redirect_uri".to_string(), saved.redirect_uri.clone()),
                ("client_id".to_string(), client_id),
                ("code_verifier".to_string(), verifier),
            ];
            if let Some(resource) = Self::resource_param(&discovery) {
                params.push(("resource".to_string(), resource));
            }
            let (status, value) = this.post_form(&token_endpoint, &params, None).await?;
            if !(200..300).contains(&status) {
                return Err("The service did not complete sign-in.".to_string());
            }
            let tokens = parse_tokens(&value)?;
            save_tokens(&mut saved, tokens);
            Ok::<DiscoveredOAuthState, String>(saved)
        })
        .await;
        match result {
            Ok(Ok(saved)) => {
                if saved
                    .tokens
                    .as_ref()
                    .is_some_and(|tokens| !tokens.access_token.is_empty())
                {
                    Ok(saved)
                } else {
                    Err(DiscoveredTransportError::new(
                        "The service did not complete sign-in.",
                    ))
                }
            }
            Ok(Err(message)) => Err(DiscoveredTransportError::new(message)),
            Err(_) => Err(DiscoveredTransportError::new(
                "The sign-in request timed out.",
            )),
        }
    }

    async fn refresh(
        &self,
        _endpoint: &str,
        mut saved: DiscoveredOAuthState,
        cancel: Option<CancellationToken>,
    ) -> Result<DiscoveredOAuthState, DiscoveredOAuthError> {
        let refresh_token = saved
            .tokens
            .as_ref()
            .and_then(|tokens| tokens.refresh_token.clone());
        let (Some(refresh_token), Some(client_id)) =
            (refresh_token, saved.client_id().map(str::to_string))
        else {
            return Err(DiscoveredSignInRequired::new(None).into());
        };
        let Some(discovery) = saved.discovery.clone() else {
            return Err(DiscoveredSignInRequired::new(None).into());
        };
        let token_endpoint =
            Self::token_endpoint(&discovery).map_err(DiscoveredTransportError::new)?;
        let mut params = vec![
            ("grant_type".to_string(), "refresh_token".to_string()),
            ("refresh_token".to_string(), refresh_token),
            ("client_id".to_string(), client_id),
        ];
        if let Some(resource) = Self::resource_param(&discovery) {
            params.push(("resource".to_string(), resource));
        }
        let work = async {
            let (status, value) = self
                .post_form(&token_endpoint, &params, cancel)
                .await
                .map_err(DiscoveredTransportError::new)?;
            if (200..300).contains(&status) {
                return Ok::<Value, DiscoveredOAuthError>(value);
            }
            let code = value
                .get("error")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string();
            let description = value
                .get("error_description")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string();
            let reason = truncate_chars(
                &[code.clone(), description]
                    .into_iter()
                    .filter(|p| !p.is_empty())
                    .collect::<Vec<_>>()
                    .join(": "),
                500,
            );
            if code == "too_many_requests" || status == 429 {
                return Err(DiscoveredTransportError::with_reason(reason, "rate_limited").into());
            }
            if matches!(code.as_str(), "server_error" | "temporarily_unavailable") || status >= 500
            {
                return Err(DiscoveredTransportError::with_reason(reason, "unavailable").into());
            }
            Err(DiscoveredSignInRequired::new(if reason.is_empty() {
                None
            } else {
                Some(reason)
            })
            .into())
        };
        let value = tokio::time::timeout(TIMEOUT, work).await;
        let value = match value {
            Ok(result) => result?,
            Err(_) => {
                return Err(DiscoveredTransportError::new("The sign-in request timed out.").into());
            }
        };
        // Merge over the saved tokens (upstream spread semantics), then
        // recompute expiresAt from the NEW response only.
        let merged = {
            let old = saved
                .tokens
                .as_ref()
                .map(|tokens| serde_json::to_value(tokens).unwrap_or(Value::Null));
            match (old, value.as_object()) {
                (Some(Value::Object(mut base)), Some(fresh)) => {
                    for (key, fresh_value) in fresh {
                        base.insert(key.clone(), fresh_value.clone());
                    }
                    Value::Object(base)
                }
                (_, _) => value.clone(),
            }
        };
        let tokens = parse_tokens(&merged).map_err(DiscoveredTransportError::new)?;
        // expiresAt comes from the fresh response only: a refresh reply
        // without expires_in clears it (token then never refreshes),
        // even though the merged token set keeps the old expires_in.
        saved.expires_at = value
            .get("expires_in")
            .and_then(Value::as_i64)
            .map(|seconds| now_ms() + seconds * 1000);
        saved.tokens = Some(tokens);
        Ok(saved)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn expires_at_absent_without_expires_in() {
        let mut saved = DiscoveredOAuthState {
            redirect_uri: "https://nod.example/cb".into(),
            scope: None,
            client_information: None,
            tokens: None,
            expires_at: Some(123),
            verifier: None,
            discovery: None,
        };
        let tokens = parse_tokens(&json!({"access_token": "at", "token_type": "Bearer"})).unwrap();
        save_tokens(&mut saved, tokens);
        assert_eq!(saved.expires_at, None, "no expires_in means never refresh");
    }

    #[test]
    fn form_escape_matches_urlencoding() {
        assert_eq!(form_escape("a b&c=d"), "a+b%26c%3Dd");
        assert_eq!(form_escape("plain-_.~"), "plain-_.~");
    }
}
