//! Model-provider sign-in flows (port of upstream
//! `providers/pi/models.ts` OpenAI/OpenRouter parts and
//! `providers/pi/claude-cli.ts` Claude Code delegation; plan 1.18.0
//! §3.2/§3.3, with §8 caps). One module serves as both `oauth` and
//! `claude_cli` (see `lib.rs` aliases).
//!
//! Token POSTs are hand-rolled over the workspace reqwest 0.13 client
//! (form body plus the always-appended `resource`, exactly upstream's
//! `tokens()` wire shape): the plan's `oauth2`-crate route was gated on
//! a compile spike (V2) that this change could not run, so the §3.1
//! hand-rolled fallback is taken; public signatures are unaffected.
//! `id_token` verification uses `jsonwebtoken` against the remote JWKS.
//! Caps live here only (§8); the server stores credentials opaque.

use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    sync::{Arc, Mutex, OnceLock, RwLock},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD as B64URL};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    process::{Child, Command},
};
use tokio_util::sync::CancellationToken;
use url::Url;
use uuid::Uuid;

/// Connection/Auth-class error (real text on R4 400 + poll).
#[derive(Debug, Clone, PartialEq)]
pub enum OAuthError {
    Message(String),
    /// Token endpoint `{error}`; mapped at exchange/refresh time.
    Rejected {
        status: u16,
        code: String,
    },
    /// Transient transport failure; masked on poll, 500-path on R4.
    Network(String),
    /// Attempt cancellation token fired.
    Cancelled,
    /// Pure callback-validator failure (reason strings internal only).
    InvalidCallback,
}

/// Refresh outcome split (plan §4.3): reconnect-flip vs transient.
#[derive(Debug, Clone, PartialEq)]
pub enum RefreshError {
    Reconnect(String),
    Unavailable(String),
}

impl From<RefreshError> for OAuthError {
    fn from(err: RefreshError) -> Self {
        match err {
            RefreshError::Reconnect(msg) | RefreshError::Unavailable(msg) => {
                OAuthError::Message(msg)
            }
        }
    }
}

pub const OPENAI_ISSUER: &str = "https://auth.openai.com";
pub const OPENAI_AUTHORIZE_URL: &str = "https://auth.openai.com/api/accounts/authorize";
pub const OPENAI_TOKEN_URL: &str = "https://auth.openai.com/api/accounts/oauth/token";
pub const OPENAI_JWKS_URL: &str = "https://auth.openai.com/.well-known/jwks.json";
pub const OPENAI_RESOURCE: &str = "https://api.openai.com/v1";
pub const OPENAI_PLAN_SCOPE: &str = "chatgpt.tokens.use.direct";
pub const OPENAI_REGISTRATION_CLIENT: &str = "dynamic_agent_client";
pub const OPENAI_SCOPE: &str =
    "openid profile email offline_access resource.invoke chatgpt.tokens.use.direct";
pub const OPENAI_LOOPBACK_ORIGIN: &str = "http://127.0.0.1:1455";
pub const OPENROUTER_AUTHORIZE_URL: &str = "https://openrouter.ai/auth";
pub const OPENROUTER_KEYS_URL: &str = "https://openrouter.ai/api/v1/auth/keys";

/// `Reconnect your ChatGPT account in Settings > Models.` (upstream
/// `appPages['/settings/models']` = `Settings > Models`).
pub const RECONNECT_CHATGPT: &str = "Reconnect your ChatGPT account in Settings > Models.";
pub const RECONNECT_CLAUDE: &str = "Reconnect your Claude plan in Settings > Models.";
pub const CHATGPT_SCOPE_MESSAGE: &str = "Allow Nod to use your ChatGPT plan, then try again.";
pub const CHATGPT_APPROVE_MESSAGE: &str =
    "OpenAI didn’t approve this connection. Use a ChatGPT Plus or Pro plan, or add an API key.";
pub const CHATGPT_DIDNT_FINISH: &str = "ChatGPT sign-in didn’t finish. Try again.";
pub const CHATGPT_CANCELED: &str = "ChatGPT sign-in was canceled.";
pub const CHATGPT_DIFFERENT_ACCOUNT: &str =
    "That’s a different ChatGPT account. Add it as a new connection instead.";
pub const CHATGPT_UNAVAILABLE: &str = "ChatGPT is temporarily unavailable. Try again.";
pub const CLAUDE_INSTALL_HINT: &str = "Nod could not find Claude Code on this computer. Install it with Anthropic’s installer: `curl -fsSL https://claude.ai/install.sh | bash` on macOS or Linux, or `irm https://claude.ai/install.ps1 | iex` in PowerShell on Windows. Then run `claude auth login` and connect again.";
pub const CLAUDE_LOGIN_HINT: &str =
    "Claude Code is not signed in to a Claude plan. Run `claude auth login`, then connect again.";
pub const CLAUDE_METERED_MESSAGE: &str = "Claude Code is signed in with an API key or cloud backend, which bills API usage instead of a Claude plan. Run `claude auth login` with your Claude account, then connect again.";
pub const CLAUDE_UNREADABLE: &str = "Claude Code did not report its sign-in status. Try again.";
pub const CLAUDE_ACCOUNT_CHANGED: &str =
    "Claude Code is signed in to a different account. Reconnect the Claude plan in Models.";

const TOKEN_TIMEOUT: Duration = Duration::from_secs(15);
const JWKS_CACHE_TTL_MS: i64 = 600_000;
const MAX_TOKEN_BODY_BYTES: usize = 1_048_576;
const MAX_CLI_OUTPUT_BYTES: usize = 16 * 1024 * 1024;
const CLI_TAIL_CHARS: usize = 16_000;

pub fn system_now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

/// 32 random bytes, base64url unpadded (43 chars) — upstream `random()`.
pub fn random_token() -> String {
    let mut bytes = [0u8; 32];
    getrandom::fill(&mut bytes).expect("getrandom must not fail on supported platforms");
    B64URL.encode(bytes)
}

/// S256 PKCE challenge: `base64url(sha256(verifier))`.
pub fn pkce_challenge(verifier: &str) -> String {
    B64URL.encode(Sha256::digest(verifier.as_bytes()))
}

fn char_len(s: &str) -> usize {
    s.chars().count()
}

fn bounded(s: &str, min: usize, max: usize) -> bool {
    (min..=max).contains(&char_len(s))
}

/// Cheap email shape check (upstream zod `.email()`): one `@`, non-empty
/// local/domain, dotted domain with non-empty labels, no whitespace.
fn valid_email_shape(s: &str) -> bool {
    if s.is_empty() || s.chars().any(char::is_whitespace) {
        return false;
    }
    let mut parts = s.split('@');
    let (local, domain) = match (parts.next(), parts.next(), parts.next()) {
        (Some(l), Some(d), None) => (l, d),
        _ => return false,
    };
    !local.is_empty()
        && !domain.is_empty()
        && domain.contains('.')
        && domain.split('.').all(|label| !label.is_empty())
}

/// Upstream `.catch(undefined)` email rule: trim, ≤320, valid shape;
/// invalid → field dropped, never an error.
fn email_field(value: Option<&Value>) -> Option<String> {
    let raw = value?.as_str()?;
    let trimmed = raw.trim();
    if char_len(trimmed) > 320 || !valid_email_shape(trimmed) {
        return None;
    }
    Some(trimmed.to_string())
}

fn trimmed_bounded(value: Option<&Value>, max: usize) -> Option<Option<String>> {
    match value {
        None | Some(Value::Null) => Some(None),
        Some(Value::String(s)) => {
            let trimmed = s.trim();
            if char_len(trimmed) > max {
                None
            } else {
                Some(Some(trimmed.to_string()))
            }
        }
        Some(_) => None,
    }
}

// ---------------------------------------------------------------------
// OpenAI credential (plan §8, upstream `chatgptCredentialSchema`)
// ---------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq)]
pub struct ChatGptCredential {
    pub access: String,
    pub refresh: String,
    pub expires: f64,
    pub account_id: String,
    pub client_id: String,
    pub id_token: String,
    pub email: Option<String>,
}

impl ChatGptCredential {
    pub fn to_value(&self) -> Value {
        let mut map = serde_json::Map::new();
        map.insert("type".into(), Value::from("oauth"));
        map.insert("access".into(), Value::from(self.access.clone()));
        map.insert("refresh".into(), Value::from(self.refresh.clone()));
        // Integral epoch-ms serialize as integers (byte-identical
        // round-trip for the server's diff-gated vault writes).
        let expires_value = if self.expires.fract() == 0.0 && self.expires.abs() < 9.0e15 {
            Value::from(self.expires as i64)
        } else {
            serde_json::Number::from_f64(self.expires).map_or(Value::Null, Value::Number)
        };
        map.insert("expires".into(), expires_value);
        map.insert("accountId".into(), Value::from(self.account_id.clone()));
        map.insert("clientId".into(), Value::from(self.client_id.clone()));
        map.insert("idToken".into(), Value::from(self.id_token.clone()));
        if let Some(email) = &self.email {
            map.insert("email".into(), Value::from(email.clone()));
        }
        Value::Object(map)
    }
}

fn capped_str<'a>(obj: &'a Value, key: &str, max: usize) -> Option<&'a str> {
    let s = obj.get(key)?.as_str()?;
    bounded(s, 1, max).then_some(s)
}

/// Parse an OAuth expiry without copying credential strings for the cache's freshness check.
pub fn parse_chatgpt_expiry(value: &Value) -> Result<f64, OAuthError> {
    let reconnect = || OAuthError::Message(RECONNECT_CHATGPT.to_string());
    if value.get("type").and_then(Value::as_str) != Some("oauth") {
        return Err(reconnect());
    }
    value
        .get("expires")
        .and_then(Value::as_f64)
        .filter(|n| n.is_finite() && *n > 0.0)
        .ok_or_else(reconnect)
}

/// Validate stored OAuth credentials before using them on the provider wire.
pub fn parse_chatgpt_credential(value: &Value) -> Result<ChatGptCredential, OAuthError> {
    let reconnect = || OAuthError::Message(RECONNECT_CHATGPT.to_string());
    let expires = parse_chatgpt_expiry(value)?;
    Ok(ChatGptCredential {
        access: capped_str(value, "access", 32_000)
            .ok_or_else(reconnect)?
            .to_string(),
        refresh: capped_str(value, "refresh", 32_000)
            .ok_or_else(reconnect)?
            .to_string(),
        expires,
        account_id: capped_str(value, "accountId", 1_000)
            .ok_or_else(reconnect)?
            .to_string(),
        client_id: capped_str(value, "clientId", 1_000)
            .ok_or_else(reconnect)?
            .to_string(),
        id_token: capped_str(value, "idToken", 32_000)
            .ok_or_else(reconnect)?
            .to_string(),
        email: email_field(value.get("email")),
    })
}

/// `saved = schema.safeParse(previous).data` — invalid previous means
/// first-login flow, never an error.
pub fn saved_chatgpt_credential(value: &Value) -> Option<ChatGptCredential> {
    parse_chatgpt_credential(value).ok()
}

// ---------------------------------------------------------------------
// Token response caps (§8, upstream `tokenSchema`)
// ---------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq)]
pub struct TokenResponse {
    pub access_token: String,
    pub refresh_token: String,
    pub id_token: Option<String>,
    pub expires_in: f64,
    pub scope: String,
}

pub fn parse_token_response(value: &Value) -> Result<TokenResponse, OAuthError> {
    let invalid = || OAuthError::Message(CHATGPT_DIDNT_FINISH.to_string());
    let expires_in = value
        .get("expires_in")
        .and_then(Value::as_f64)
        .filter(|n| n.is_finite() && *n > 0.0 && *n <= 31_536_000.0)
        .ok_or_else(invalid)?;
    let scope = value
        .get("scope")
        .and_then(Value::as_str)
        .filter(|s| char_len(s) <= 2_000)
        .ok_or_else(invalid)?;
    Ok(TokenResponse {
        access_token: capped_str(value, "access_token", 32_000)
            .ok_or_else(invalid)?
            .to_string(),
        refresh_token: capped_str(value, "refresh_token", 32_000)
            .ok_or_else(invalid)?
            .to_string(),
        id_token: match value.get("id_token") {
            None | Some(Value::Null) => None,
            Some(Value::String(s)) if bounded(s, 1, 32_000) => Some(s.clone()),
            _ => return Err(invalid()),
        },
        expires_in,
        scope: scope.to_string(),
    })
}

/// Internal token-call failure, mapped differently by exchange/refresh.
enum TokenCallError {
    Rejected { status: u16, code: String },
    ScopeRejected,
    InvalidResponse,
    Transport(String),
    Cancelled,
}

fn token_error_code_ok(code: &str) -> bool {
    !code.is_empty()
        && code.len() <= 64
        && code.bytes().all(|b| b.is_ascii_lowercase() || b == b'_')
}

/// Validates `id_token` claims after signature verification
/// (`pi/models.ts:801-812`): exact nonce, non-empty string `sub`;
/// email via the drop-invalid rule. Signature/`iss`/`aud`/`exp`
/// enforcement lives in `verify_id_token`.
pub fn validate_id_token_claims(
    payload: &Value,
    nonce: &str,
) -> Result<(String, Option<String>), OAuthError> {
    let generic = || OAuthError::Message(CHATGPT_DIDNT_FINISH.to_string());
    if payload.get("nonce").and_then(Value::as_str) != Some(nonce) {
        return Err(generic());
    }
    let sub = payload
        .get("sub")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or_else(generic)?;
    Ok((sub.to_string(), email_field(payload.get("email"))))
}

// ---------------------------------------------------------------------
// OpenAI authorize + callback validation (§3.2)
// ---------------------------------------------------------------------

pub struct OpenAiBeginParams {
    pub redirect_uri: String,
    pub host_id: Uuid,
    pub saved: Option<ChatGptCredential>,
}

pub struct OpenAiBegin {
    pub url: String,
    pub state: String,
    pub verifier: String,
    pub nonce: String,
    pub redirect_uri: String,
    pub client_id: String,
}

pub struct OpenAiExchange {
    pub code: String,
    pub client_id: String,
    pub verifier: String,
    pub redirect_uri: String,
    pub nonce: String,
    pub expected_account_id: Option<String>,
}

fn query_values(url: &Url, key: &str) -> Vec<String> {
    url.query_pairs()
        .filter(|(k, _)| k == key)
        .map(|(_, v)| v.into_owned())
        .collect()
}

fn has_query_key(url: &Url, key: &str) -> bool {
    url.query_pairs().any(|(k, _)| k == key)
}

/// Pure OpenAI callback validator (`pi/models.ts:672-710`): origin and
/// pathname equal the expected loopback URL, no username/password/
/// fragment, exactly one matching `state`; `error` ⇒ exactly one
/// non-empty error and no `code` (user-declined); exactly one non-empty
/// `code`; `client_id` reconnect (zero or one matching saved) or
/// first-login (exactly one, non-empty, not the registration placeholder).
pub fn validate_openai_callback(
    url: &Url,
    expected: &Url,
    state: &str,
    saved_client_id: Option<&str>,
) -> Result<(String, String), OAuthError> {
    let invalid = OAuthError::InvalidCallback;
    if url.origin() != expected.origin()
        || url.path() != expected.path()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.fragment().is_some()
    {
        return Err(invalid);
    }
    let states = query_values(url, "state");
    if states.len() != 1 || states[0] != state {
        return Err(invalid);
    }
    if has_query_key(url, "error") {
        let errors = query_values(url, "error");
        if errors.len() != 1 || errors[0].is_empty() || has_query_key(url, "code") {
            return Err(invalid);
        }
        return Err(OAuthError::Message(CHATGPT_CANCELED.to_string()));
    }
    let codes = query_values(url, "code");
    let issued = query_values(url, "client_id");
    let client_id = match saved_client_id {
        Some(saved) if issued.is_empty() => saved.to_string(),
        Some(saved) if issued.len() == 1 && issued[0] == saved => saved.to_string(),
        Some(_) => return Err(invalid),
        None if issued.len() == 1
            && !issued[0].is_empty()
            && issued[0] != OPENAI_REGISTRATION_CLIENT =>
        {
            issued[0].clone()
        }
        None => return Err(invalid),
    };
    if codes.len() != 1 || codes[0].is_empty() {
        return Err(invalid);
    }
    Ok((codes[0].clone(), client_id))
}

pub struct OpenRouterBegin {
    pub url: String,
    pub state: String,
    pub verifier: String,
}

#[derive(Debug, Clone, PartialEq)]
pub struct OpenRouterSecret {
    pub state: String,
    pub verifier: String,
    pub redirect_uri: String,
}

/// Pure OpenRouter callback validator (`pi/models.ts:1158-1167`):
/// origin+pathname equal the secret redirect URI, exactly one matching
/// `state`, no `error`, exactly one `code`.
pub fn validate_openrouter_callback(
    url: &Url,
    secret: &OpenRouterSecret,
) -> Result<String, OAuthError> {
    let invalid = OAuthError::InvalidCallback;
    let states = query_values(url, "state");
    let codes = query_values(url, "code");
    if states.len() != 1
        || states[0] != secret.state
        || has_query_key(url, "error")
        || codes.len() != 1
    {
        return Err(invalid);
    }
    let expected = Url::parse(&secret.redirect_uri).map_err(|_| invalid.clone())?;
    if url.origin() != expected.origin() || url.path() != expected.path() {
        return Err(invalid);
    }
    Ok(codes[0].clone())
}

// ---------------------------------------------------------------------
// ModelOAuth client (§3.2): reqwest token/JWKS calls, in-process JWKS
// cache. Endpoint fields default to upstream constants and are
// overridable only through test constructors.
// ---------------------------------------------------------------------

struct CachedJwks {
    doc: Value,
    fetched_at_ms: i64,
}

#[derive(Clone)]
pub struct ModelOAuth {
    http: reqwest::Client,
    openai_token_url: String,
    openai_jwks_url: String,
    openrouter_keys_url: String,
    jwks_cache: Arc<RwLock<Option<CachedJwks>>>,
    now_ms: Arc<dyn Fn() -> i64 + Send + Sync>,
}

impl Default for ModelOAuth {
    fn default() -> Self {
        Self::new()
    }
}

impl ModelOAuth {
    pub fn new() -> Self {
        let http = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());
        Self::with_endpoints(
            http,
            OPENAI_TOKEN_URL.to_string(),
            OPENAI_JWKS_URL.to_string(),
        )
    }

    /// Test constructor: point token/JWKS calls at a mock server.
    pub fn with_endpoints(http: reqwest::Client, token_url: String, jwks_url: String) -> Self {
        Self {
            http,
            openai_token_url: token_url,
            openai_jwks_url: jwks_url,
            openrouter_keys_url: OPENROUTER_KEYS_URL.to_string(),
            jwks_cache: Arc::new(RwLock::new(None)),
            now_ms: Arc::new(system_now_ms),
        }
    }

    /// Test seam: override the OpenAI token endpoint.
    pub fn with_openai_token_url(mut self, url: String) -> Self {
        self.openai_token_url = url;
        self
    }

    /// Test seam: override the OpenRouter keys endpoint.
    pub fn with_openrouter_keys_url(mut self, url: String) -> Self {
        self.openrouter_keys_url = url;
        self
    }

    /// Test seam: inject the clock (credential `expires` computation).
    pub fn with_clock(mut self, now_ms: Arc<dyn Fn() -> i64 + Send + Sync>) -> Self {
        self.now_ms = now_ms;
        self
    }

    /// OpenAI authorize URL + PKCE material (`pi/models.ts:771-789`).
    pub fn openai_authorize_url(&self, p: &OpenAiBeginParams) -> OpenAiBegin {
        let state = random_token();
        let nonce = random_token();
        let verifier = random_token();
        let client_id = p
            .saved
            .as_ref()
            .map(|s| s.client_id.clone())
            .unwrap_or_else(|| OPENAI_REGISTRATION_CLIENT.to_string());
        let mut url = Url::parse(OPENAI_AUTHORIZE_URL).expect("constant URL");
        {
            let mut q = url.query_pairs_mut();
            q.append_pair("client_id", &client_id);
            if let Some(saved) = &p.saved {
                q.append_pair("id_token_hint", &saved.id_token);
                if let Some(email) = &saved.email {
                    q.append_pair("login_hint", email);
                }
            } else {
                q.append_pair("agent_name_hint", "Nod");
            }
            q.append_pair("ext_agent_host_id", &format!("urn:uuid:{}", p.host_id));
            q.append_pair("response_type", "code");
            q.append_pair("redirect_uri", &p.redirect_uri);
            q.append_pair("scope", OPENAI_SCOPE);
            q.append_pair("resource", OPENAI_RESOURCE);
            q.append_pair("state", &state);
            q.append_pair("nonce", &nonce);
            q.append_pair("code_challenge", &pkce_challenge(&verifier));
            q.append_pair("code_challenge_method", "S256");
        }
        OpenAiBegin {
            url: url.to_string(),
            state,
            verifier,
            nonce,
            redirect_uri: p.redirect_uri.clone(),
            client_id,
        }
    }

    /// OpenRouter authorize URL + PKCE material (`pi/models.ts:1140-1155`).
    pub fn openrouter_authorize_url(&self, redirect_uri: &str) -> OpenRouterBegin {
        let state = random_token();
        let verifier = random_token();
        let mut url = Url::parse(OPENROUTER_AUTHORIZE_URL).expect("constant URL");
        {
            let mut q = url.query_pairs_mut();
            q.append_pair("callback_url", redirect_uri);
            q.append_pair("state", &state);
            q.append_pair("code_challenge", &pkce_challenge(&verifier));
            q.append_pair("code_challenge_method", "S256");
            q.append_pair("key_label", "Nod");
        }
        OpenRouterBegin {
            url: url.to_string(),
            state,
            verifier,
        }
    }
}

impl ModelOAuth {
    /// Shared token POST (`pi/models.ts:361-381`): form body with the
    /// always-appended `resource`; non-OK `{error}` matching
    /// `/^[a-z_]{1,64}$/` → `Rejected`, else `Network`-class transport.
    /// `timeout = None` waits for the caller (exchange); refresh passes
    /// 15s. Cancellation is honored when a token is supplied.
    async fn token_request(
        &self,
        form: &[(&str, &str)],
        timeout: Option<Duration>,
        cancel: Option<&CancellationToken>,
    ) -> Result<TokenResponse, TokenCallError> {
        let mut pairs: Vec<(&str, &str)> = form.to_vec();
        pairs.push(("resource", OPENAI_RESOURCE));
        let send = async {
            let mut body = String::new();
            url::form_urlencoded::Serializer::new(&mut body)
                .extend_pairs(pairs.iter().copied())
                .finish();
            let mut req = self
                .http
                .post(&self.openai_token_url)
                .header("Accept", "application/json")
                .header("Content-Type", "application/x-www-form-urlencoded")
                .body(body);
            if let Some(t) = timeout {
                req = req.timeout(t);
            }
            let resp = req
                .send()
                .await
                .map_err(|e| TokenCallError::Transport(format!("token request failed: {e}")))?;
            let status = resp.status().as_u16();
            let bytes = resp
                .bytes()
                .await
                .map_err(|e| TokenCallError::Transport(format!("token response failed: {e}")))?;
            if bytes.len() > MAX_TOKEN_BODY_BYTES {
                return Err(TokenCallError::Transport(
                    "token response too large".to_string(),
                ));
            }
            if !(200..300).contains(&status) {
                let code = serde_json::from_slice::<Value>(&bytes)
                    .ok()
                    .and_then(|v| v.get("error").and_then(Value::as_str).map(String::from))
                    .filter(|c| token_error_code_ok(c));
                return Err(match code {
                    Some(code) => TokenCallError::Rejected { status, code },
                    None => TokenCallError::Transport(format!("token endpoint returned {status}")),
                });
            }
            let value: Value =
                serde_json::from_slice(&bytes).map_err(|_| TokenCallError::InvalidResponse)?;
            let token =
                parse_token_response(&value).map_err(|_| TokenCallError::InvalidResponse)?;
            if !token
                .scope
                .split_whitespace()
                .any(|s| s == OPENAI_PLAN_SCOPE)
            {
                return Err(TokenCallError::ScopeRejected);
            }
            Ok(token)
        };
        match cancel {
            Some(token) => tokio::select! {
                biased;
                _ = token.cancelled() => Err(TokenCallError::Cancelled),
                r = send => r,
            },
            None => send.await,
        }
    }

    async fn jwks_doc(&self, cancel: Option<&CancellationToken>) -> Result<Value, OAuthError> {
        {
            let cache = self.jwks_cache.read().expect("jwks cache lock");
            if let Some(c) = cache.as_ref()
                && (self.now_ms)() - c.fetched_at_ms < JWKS_CACHE_TTL_MS
            {
                return Ok(c.doc.clone());
            }
        }
        let fetch = async {
            let resp = self
                .http
                .get(&self.openai_jwks_url)
                .timeout(TOKEN_TIMEOUT)
                .send()
                .await
                .map_err(|e| OAuthError::Network(format!("JWKS fetch failed: {e}")))?;
            if !resp.status().is_success() {
                return Err(OAuthError::Network(format!(
                    "JWKS endpoint returned {}",
                    resp.status().as_u16()
                )));
            }
            let bytes = resp
                .bytes()
                .await
                .map_err(|e| OAuthError::Network(format!("JWKS read failed: {e}")))?;
            if bytes.len() > MAX_TOKEN_BODY_BYTES {
                return Err(OAuthError::Network("JWKS response too large".to_string()));
            }
            serde_json::from_slice::<Value>(&bytes)
                .map_err(|e| OAuthError::Network(format!("JWKS parse failed: {e}")))
        };
        let doc = match cancel {
            Some(token) => tokio::select! {
                biased;
                _ = token.cancelled() => return Err(OAuthError::Cancelled),
                r = fetch => r?,
            },
            None => fetch.await?,
        };
        {
            let mut cache = self.jwks_cache.write().expect("jwks cache lock");
            *cache = Some(CachedJwks {
                doc: doc.clone(),
                fetched_at_ms: (self.now_ms)(),
            });
        }
        Ok(doc)
    }

    /// RS256 `id_token` verification against remote JWKS
    /// (`pi/models.ts:800-812`): pinned RS256, `iss` = issuer,
    /// `aud` = client_id, required `sub`+`exp`, exact nonce, non-empty
    /// `sub`. Reconnect pin: verified `sub` must equal the saved account.
    pub async fn verify_id_token(
        &self,
        id_token: &str,
        client_id: &str,
        nonce: &str,
        expected_account_id: Option<&str>,
        cancel: Option<&CancellationToken>,
    ) -> Result<(String, Option<String>), OAuthError> {
        let generic = || OAuthError::Message(CHATGPT_DIDNT_FINISH.to_string());
        let header = jsonwebtoken::decode_header(id_token).map_err(|_| generic())?;
        if header.alg != jsonwebtoken::Algorithm::RS256 {
            return Err(generic());
        }
        let doc = self.jwks_doc(cancel).await?;
        let keys = doc
            .get("keys")
            .and_then(Value::as_array)
            .ok_or_else(|| OAuthError::Network("JWKS document has no keys".to_string()))?;
        let jwk_value = match (&header.kid, keys.len()) {
            (Some(kid), _) => keys
                .iter()
                .find(|k| k.get("kid").and_then(Value::as_str) == Some(kid.as_str()))
                .ok_or_else(generic)?,
            (None, 1) => &keys[0],
            (None, _) => return Err(generic()),
        };
        let jwk: jsonwebtoken::jwk::Jwk =
            serde_json::from_value(jwk_value.clone()).map_err(|_| generic())?;
        let key = jsonwebtoken::DecodingKey::from_jwk(&jwk).map_err(|_| generic())?;
        let mut validation = jsonwebtoken::Validation::new(jsonwebtoken::Algorithm::RS256);
        validation.iss = Some([OPENAI_ISSUER.to_string()].into_iter().collect());
        validation.aud = Some([client_id.to_string()].into_iter().collect());
        validation.required_spec_claims =
            ["sub".to_string(), "exp".to_string()].into_iter().collect();
        validation.leeway = 0;
        let data =
            jsonwebtoken::decode::<Value>(id_token, &key, &validation).map_err(|_| generic())?;
        let (sub, email) = validate_id_token_claims(&data.claims, nonce)?;
        if let Some(expected) = expected_account_id
            && sub != expected
        {
            return Err(OAuthError::Message(CHATGPT_DIFFERENT_ACCOUNT.to_string()));
        }
        Ok((sub, email))
    }

    /// OpenAI authorization-code exchange (`pi/models.ts:789-833`):
    /// token POST (no fixed timeout; caller cancellation), scope gate,
    /// `id_token` verify, credential build. `Rejected` is mapped here
    /// through the upstream exchange mapping (`invalid_grant` →
    /// didn't-approve text, other → generic), so `finish()` surfaces
    /// `Message` directly.
    pub async fn openai_exchange(
        &self,
        p: &OpenAiExchange,
        cancel: &CancellationToken,
    ) -> Result<Value, OAuthError> {
        let form = [
            ("grant_type", "authorization_code"),
            ("client_id", p.client_id.as_str()),
            ("code", p.code.as_str()),
            ("code_verifier", p.verifier.as_str()),
            ("redirect_uri", p.redirect_uri.as_str()),
        ];
        let token = self
            .token_request(&form, None, Some(cancel))
            .await
            .map_err(|e| match e {
                TokenCallError::Cancelled => OAuthError::Cancelled,
                TokenCallError::ScopeRejected => {
                    OAuthError::Message(CHATGPT_SCOPE_MESSAGE.to_string())
                }
                TokenCallError::Rejected { code, .. } if code == "invalid_grant" => {
                    OAuthError::Message(CHATGPT_APPROVE_MESSAGE.to_string())
                }
                TokenCallError::Rejected { .. } | TokenCallError::InvalidResponse => {
                    OAuthError::Message(CHATGPT_DIDNT_FINISH.to_string())
                }
                TokenCallError::Transport(msg) => OAuthError::Network(msg),
            })?;
        let id_token = token
            .id_token
            .clone()
            .ok_or_else(|| OAuthError::Message("Missing ID token.".to_string()))?;
        let (sub, email) = self
            .verify_id_token(
                &id_token,
                &p.client_id,
                &p.nonce,
                p.expected_account_id.as_deref(),
                Some(cancel),
            )
            .await?;
        let credential = ChatGptCredential {
            access: token.access_token,
            refresh: token.refresh_token,
            expires: (self.now_ms)() as f64 + token.expires_in * 1000.0,
            account_id: sub,
            client_id: p.client_id.clone(),
            id_token,
            email,
        };
        Ok(credential.to_value())
    }

    /// OpenAI refresh (`pi/models.ts:1193-1216`): re-validate stored
    /// credential with caps, POST `grant_type=refresh_token` (15s),
    /// rotate only `access`/`refresh`/`expires`. `Rejected`
    /// 400/401/403 → `Reconnect`; anything else → `Unavailable`.
    pub async fn openai_refresh(&self, current: &Value) -> Result<Value, RefreshError> {
        let current = parse_chatgpt_credential(current)
            .map_err(|_| RefreshError::Reconnect(RECONNECT_CHATGPT.to_string()))?;
        let form = [
            ("grant_type", "refresh_token"),
            ("client_id", current.client_id.as_str()),
            ("refresh_token", current.refresh.as_str()),
        ];
        let token = self
            .token_request(&form, Some(TOKEN_TIMEOUT), None)
            .await
            .map_err(|e| match e {
                TokenCallError::ScopeRejected => {
                    RefreshError::Reconnect(CHATGPT_SCOPE_MESSAGE.to_string())
                }
                TokenCallError::Rejected { status, .. } if [400, 401, 403].contains(&status) => {
                    RefreshError::Reconnect(RECONNECT_CHATGPT.to_string())
                }
                _ => RefreshError::Unavailable(CHATGPT_UNAVAILABLE.to_string()),
            })?;
        let mut next = current;
        next.access = token.access_token;
        next.refresh = token.refresh_token;
        next.expires = (self.now_ms)() as f64 + token.expires_in * 1000.0;
        Ok(next.to_value())
    }

    /// OpenRouter code exchange (`pi/models.ts:1168-1183`): POST
    /// `{code, code_verifier, code_challenge_method:'S256'}` (15s),
    /// `{key}` capped 1..=32000 → `{type:'api_key', key}` JSON.
    pub async fn openrouter_exchange(
        &self,
        code: &str,
        secret: &OpenRouterSecret,
    ) -> Result<Value, OAuthError> {
        let network = |msg: String| OAuthError::Network(msg);
        let resp = self
            .http
            .post(&self.openrouter_keys_url)
            .timeout(TOKEN_TIMEOUT)
            .header("Content-Type", "application/json")
            .json(&json!({
                "code": code,
                "code_verifier": secret.verifier,
                "code_challenge_method": "S256",
            }))
            .send()
            .await
            .map_err(|e| network(format!("OpenRouter exchange failed: {e}")))?;
        if !resp.status().is_success() {
            return Err(network(format!(
                "OpenRouter keys endpoint returned {}",
                resp.status().as_u16()
            )));
        }
        let bytes = resp
            .bytes()
            .await
            .map_err(|e| network(format!("OpenRouter response failed: {e}")))?;
        if bytes.len() > MAX_TOKEN_BODY_BYTES {
            return Err(network("OpenRouter response too large".to_string()));
        }
        let value: Value = serde_json::from_slice(&bytes)
            .map_err(|e| network(format!("OpenRouter response invalid: {e}")))?;
        let key = value
            .get("key")
            .and_then(Value::as_str)
            .filter(|k| bounded(k, 1, 32_000))
            .ok_or_else(|| network("OpenRouter response has no usable key".to_string()))?;
        Ok(json!({ "type": "api_key", "key": key }))
    }
}

// ---------------------------------------------------------------------
// Claude Code delegation (§3.3, port of `providers/pi/claude-cli.ts`)
// ---------------------------------------------------------------------

pub const CLAUDE_MIN_VERSION: [u32; 3] = [2, 1, 280];

#[derive(Debug, Clone, PartialEq)]
pub struct ClaudeCliCredential {
    pub account_id: String,
    pub email: Option<String>,
    pub plan: Option<String>,
    pub config_dir: Option<String>,
    pub checked_at_ms: Option<i64>,
}

impl ClaudeCliCredential {
    pub fn to_value(&self) -> Value {
        let mut map = serde_json::Map::new();
        map.insert("type".into(), Value::from("claude_cli"));
        map.insert("accountId".into(), Value::from(self.account_id.clone()));
        if let Some(v) = &self.email {
            map.insert("email".into(), Value::from(v.clone()));
        }
        if let Some(v) = &self.plan {
            map.insert("plan".into(), Value::from(v.clone()));
        }
        if let Some(v) = &self.config_dir {
            map.insert("configDir".into(), Value::from(v.clone()));
        }
        if let Some(v) = self.checked_at_ms {
            map.insert("checkedAt".into(), Value::from(v));
        }
        Value::Object(map)
    }
}

/// Validating parser for stored `claude_cli` credentials (§8 caps;
/// upstream `claudeCliCredentialSchema`). Failure → reconnect.
pub fn parse_claude_cli_credential(value: &Value) -> Result<ClaudeCliCredential, RefreshError> {
    let reconnect = || RefreshError::Reconnect(RECONNECT_CLAUDE.to_string());
    if value.get("type").and_then(Value::as_str) != Some("claude_cli") {
        return Err(reconnect());
    }
    let checked_at_ms = match value.get("checkedAt") {
        None | Some(Value::Null) => None,
        Some(v) => Some(v.as_i64().ok_or_else(reconnect)?),
    };
    Ok(ClaudeCliCredential {
        account_id: capped_str(value, "accountId", 1_000)
            .ok_or_else(reconnect)?
            .to_string(),
        email: trimmed_bounded(value.get("email"), 320).ok_or_else(reconnect)?,
        plan: trimmed_bounded(value.get("plan"), 100).ok_or_else(reconnect)?,
        config_dir: trimmed_bounded(value.get("configDir"), 2_000).ok_or_else(reconnect)?,
        checked_at_ms,
    })
}

/// Upstream sign-in reads `previous.configDir` raw when the previous
/// credential's type is `claude_cli` (no schema parse).
pub fn claude_config_dir_from(value: &Value) -> Option<String> {
    if value.get("type").and_then(Value::as_str) != Some("claude_cli") {
        return None;
    }
    let raw = value.get("configDir")?.as_str()?.trim();
    (!raw.is_empty()).then(|| raw.to_string())
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct AuthStatus {
    pub logged_in: Option<bool>,
    pub auth_method: Option<String>,
    pub api_provider: Option<String>,
    pub email: Option<String>,
    pub org_id: Option<String>,
    pub subscription_type: Option<String>,
}

/// `claude auth status` JSON parse (upstream `authStatusSchema`):
/// any field-type/cap violation ⇒ `None` (status unreadable);
/// unknown keys ignored.
pub fn parse_auth_status_value(value: &Value) -> Option<AuthStatus> {
    let obj = value.as_object()?;
    let logged_in = match obj.get("loggedIn") {
        None | Some(Value::Null) => None,
        Some(Value::Bool(b)) => Some(*b),
        Some(_) => return None,
    };
    let plain_str = |key: &str| -> Option<Option<String>> {
        match obj.get(key) {
            None | Some(Value::Null) => Some(None),
            Some(Value::String(s)) => Some(Some(s.clone())),
            Some(_) => None,
        }
    };
    Some(AuthStatus {
        logged_in,
        auth_method: plain_str("authMethod")?,
        api_provider: plain_str("apiProvider")?,
        email: trimmed_bounded(obj.get("email"), 320)?,
        org_id: trimmed_bounded(obj.get("orgId"), 200)?,
        subscription_type: trimmed_bounded(obj.get("subscriptionType"), 100)?,
    })
}

fn is_metered(status: &AuthStatus) -> bool {
    matches!(
        status.auth_method.as_deref(),
        Some("api_key" | "api_key_helper" | "third_party")
    ) || matches!(status.api_provider.as_deref(), Some(p) if !p.is_empty() && p != "firstParty")
}

/// Builds the `claude_cli` credential from a status read
/// (`claude-cli.ts:286-305`): logged-out → `Reconnect(loginHint)`;
/// metered → `Unavailable(bills-API-usage message)`; otherwise
/// `{type, accountId: sha256hex(email ?? orgId ?? 'claude-code')[..32],
/// email?, plan?, configDir?, checkedAt}`.
pub fn plan_credential(
    status: &AuthStatus,
    config_dir: Option<&str>,
    now_ms: i64,
) -> Result<Value, RefreshError> {
    if status.logged_in != Some(true) {
        return Err(RefreshError::Reconnect(CLAUDE_LOGIN_HINT.to_string()));
    }
    if is_metered(status) {
        return Err(RefreshError::Unavailable(
            CLAUDE_METERED_MESSAGE.to_string(),
        ));
    }
    let identity = status
        .email
        .clone()
        .or_else(|| status.org_id.clone())
        .unwrap_or_else(|| "claude-code".to_string());
    let account_id = hex_prefix(&Sha256::digest(identity.as_bytes()), 32);
    let mut map = serde_json::Map::new();
    map.insert("type".into(), Value::from("claude_cli"));
    map.insert("accountId".into(), Value::from(account_id));
    if let Some(email) = status.email.as_ref().filter(|s| !s.is_empty()) {
        map.insert("email".into(), Value::from(email.clone()));
    }
    if let Some(plan) = status.subscription_type.as_ref().filter(|s| !s.is_empty()) {
        map.insert("plan".into(), Value::from(plan.clone()));
    }
    if let Some(dir) = config_dir.filter(|s| !s.is_empty()) {
        map.insert("configDir".into(), Value::from(dir));
    }
    map.insert("checkedAt".into(), Value::from(now_ms));
    Ok(Value::Object(map))
}

fn hex_prefix(bytes: &[u8], chars: usize) -> String {
    let hex: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
    hex.chars().take(chars).collect()
}

/// First `\d+\.\d+\.\d+` in CLI `--version` output.
pub fn parse_version_triple(output: &str) -> Option<[u32; 3]> {
    let bytes = output.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i].is_ascii_digit()
            && let Some(v) = parse_triple_at(bytes, i)
        {
            return Some(v);
        }
        i += 1;
    }
    None
}

fn parse_triple_at(bytes: &[u8], start: usize) -> Option<[u32; 3]> {
    let mut parts = [0u32; 3];
    let mut i = start;
    for (idx, part) in parts.iter_mut().enumerate() {
        let ds = i;
        while i < bytes.len() && bytes[i].is_ascii_digit() {
            i += 1;
        }
        if ds == i {
            return None;
        }
        let text = std::str::from_utf8(&bytes[ds..i]).ok()?;
        *part = text.parse::<u64>().ok()?.min(u32::MAX as u64) as u32;
        if idx < 2 {
            if i >= bytes.len() || bytes[i] != b'.' {
                return None;
            }
            i += 1;
        }
    }
    Some(parts)
}

pub fn version_at_least(version: [u32; 3], floor: [u32; 3]) -> bool {
    version >= floor
}

fn is_executable_file(path: &Path) -> bool {
    let Ok(meta) = std::fs::metadata(path) else {
        return false;
    };
    if !meta.is_file() {
        return false;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        meta.permissions().mode() & 0o111 != 0
    }
    #[cfg(not(unix))]
    {
        true
    }
}

/// First line of `path` when it carries a `#!` shebang (upstream
/// `shebang`, 274b929d): reads at most 128 bytes.
#[cfg(not(windows))]
fn shebang_first_line(path: &Path) -> Option<String> {
    use std::io::Read;
    let mut file = std::fs::File::open(path).ok()?;
    let mut head = [0u8; 128];
    let read = file.read(&mut head).ok()?;
    let text = String::from_utf8_lossy(&head[..read]);
    let line = text.lines().next()?;
    line.starts_with("#!").then(|| line.to_string())
}

/// Node-shebang unwrap target (upstream `claudeInvocation` via
/// `process.execPath`): when the script's shebang names `node`, the
/// sibling `node` executable in the same install folder runs it, so
/// an npm/version-manager install works without `node` on `PATH`.
/// The desktop app has no bundled node to re-exec with (upstream's
/// `process.execPath` is its own node), so the sibling binary is the
/// Rust equivalent; without one the script runs directly.
#[cfg(not(windows))]
fn shebang_names_node(line: &str) -> bool {
    // Upstream `nodeShebang` (4a733329):
    // /^#!.*\bnode(?:js|\d+(?:\.\d+)*)?\b/ — `node`, `nodejs`, or
    // a versioned `node<digits>` token.
    line.split(|c: char| !c.is_alphanumeric() && c != '_')
        .any(|word| {
            word == "node"
                || word == "nodejs"
                || word.strip_prefix("node").is_some_and(|rest| {
                    !rest.is_empty() && rest.chars().all(|c| c.is_ascii_digit())
                })
        })
}

#[cfg(not(windows))]
fn node_shebang_target(path: &Path) -> Option<PathBuf> {
    let line = shebang_first_line(path)?;
    let names_node = shebang_names_node(&line);
    if !names_node {
        return None;
    }
    let sibling = path.parent()?.join("node");
    is_executable_file(&sibling).then_some(sibling)
}

/// Upstream `claudeInvocation` (non-Windows parity; Windows `.cmd`
/// via `cmd /C` is the V8-deferred approximation).
#[cfg(windows)]
fn invocation_command(path: &Path) -> std::process::Command {
    let is_cmd = path
        .extension()
        .and_then(|e| e.to_str())
        .is_some_and(|e| e.eq_ignore_ascii_case("cmd") || e.eq_ignore_ascii_case("bat"));
    if is_cmd {
        let mut c = std::process::Command::new("cmd");
        c.arg("/C").arg(path);
        c
    } else {
        std::process::Command::new(path)
    }
}

#[cfg(not(windows))]
fn invocation_command(path: &Path) -> std::process::Command {
    match node_shebang_target(path) {
        Some(node) => {
            let mut cmd = std::process::Command::new(node);
            cmd.arg(path);
            cmd
        }
        None => std::process::Command::new(path),
    }
}

#[cfg(windows)]
pub(crate) fn tokio_invocation_command(path: &Path) -> Command {
    let is_cmd = path
        .extension()
        .and_then(|e| e.to_str())
        .is_some_and(|e| e.eq_ignore_ascii_case("cmd") || e.eq_ignore_ascii_case("bat"));
    if is_cmd {
        let mut c = Command::new("cmd");
        c.arg("/C").arg(path);
        c
    } else {
        Command::new(path)
    }
}

#[cfg(not(windows))]
pub(crate) fn tokio_invocation_command(path: &Path) -> Command {
    match node_shebang_target(path) {
        Some(node) => {
            let mut cmd = Command::new(node);
            cmd.arg(path);
            cmd
        }
        None => Command::new(path),
    }
}

fn version_cache() -> &'static Mutex<HashMap<String, Option<[u32; 3]>>> {
    static CACHE: OnceLock<Mutex<HashMap<String, Option<[u32; 3]>>>> = OnceLock::new();
    CACHE.get_or_init(|| Mutex::new(HashMap::new()))
}

/// `--version` probe (8s), cached by `path:mtime:size`; failures cached
/// as `None` (upstream `cliVersion`).
fn cli_version(command: &Path) -> Option<[u32; 3]> {
    let meta = std::fs::metadata(command).ok()?;
    let mtime = meta
        .modified()
        .ok()
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .map(|d| (d.as_secs(), d.subsec_nanos()))
        .unwrap_or_default();
    let key = format!(
        "{}:{}:{}.{}",
        command.display(),
        mtime.0,
        mtime.1,
        meta.len()
    );
    if let Some(v) = version_cache()
        .lock()
        .ok()
        .and_then(|c| c.get(&key).copied())
    {
        return v;
    }
    let version = run_version_probe(command);
    if let Ok(mut cache) = version_cache().lock() {
        cache.insert(key, version);
    }
    version
}

fn run_version_probe(command: &Path) -> Option<[u32; 3]> {
    let mut child = invocation_command(command)
        .arg("--version")
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null())
        .spawn()
        .ok()?;
    let deadline = std::time::Instant::now() + Duration::from_secs(8);
    loop {
        match child.try_wait() {
            Ok(Some(_)) => break,
            Ok(None) if std::time::Instant::now() < deadline => {
                std::thread::sleep(Duration::from_millis(10));
            }
            _ => {
                let _ = child.kill();
                let _ = child.wait();
                return None;
            }
        }
    }
    let mut out = Vec::new();
    if let Some(mut stdout) = child.stdout.take() {
        use std::io::Read;
        let _ = stdout.read_to_end(&mut out);
    }
    parse_version_triple(&String::from_utf8_lossy(&out))
}

/// POSIX home install prefixes (upstream `posixHomePrefixes`,
/// 4a733329; the pre-4a733329 mixed list leaked Windows-only
/// entries into POSIX resolution and vice versa).
const POSIX_HOME_PREFIXES: [&str; 13] = [
    ".local/bin",
    ".claude/local",
    "bin",
    ".npm-global/bin",
    ".bun/bin",
    ".volta/bin",
    "Library/pnpm",
    ".local/share/pnpm",
    ".nvm/versions/node/*/bin",
    ".local/share/fnm/node-versions/*/installation/bin",
    "Library/Application Support/fnm/node-versions/*/installation/bin",
    ".local/share/mise/installs/node/*/bin",
    ".asdf/installs/nodejs/*/bin",
];

/// Windows home install prefixes (upstream
/// `windowsHomePrefixes`, 4a733329).
#[cfg(windows)]
const WINDOWS_HOME_PREFIXES: [&str; 11] = [
    ".local/bin",
    ".claude/local",
    "bin",
    ".bun/bin",
    ".volta/bin",
    "AppData/Roaming/npm",
    "AppData/Local/pnpm",
    "AppData/Roaming/nvm/*",
    "AppData/Roaming/fnm/node-versions/*/installation",
    "AppData/Local/fnm/node-versions/*/installation",
    "AppData/Local/mise/installs/node/*",
];

/// Expands one install-folder pattern under `base` (upstream
/// `expandFolders`, 4a733329): a `*` segment enumerates the
/// parent directory's entries newest first (numeric-aware
/// descending, so `v22.4.0` precedes `v20.11.1`); a trailing `*`
/// yields the entries themselves. A missing/unreadable parent
/// yields no folders. Plain patterns resolve to themselves.
fn expand_folders(base: &Path, pattern: &str) -> Vec<PathBuf> {
    let Some(star) = pattern.find('*') else {
        return vec![if pattern.is_empty() {
            base.to_path_buf()
        } else {
            base.join(pattern)
        }];
    };
    let before = pattern[..star].trim_end_matches(['/', '\\']);
    let after = pattern[star + 1..].trim_start_matches(['/', '\\']);
    let parent = if before.is_empty() {
        base.to_path_buf()
    } else {
        base.join(before)
    };
    let Ok(entries) = std::fs::read_dir(&parent) else {
        return Vec::new();
    };
    let mut names: Vec<String> = entries
        .flatten()
        .map(|entry| entry.file_name().to_string_lossy().into_owned())
        .collect();
    names.sort_by(|a, b| natural_descending(a, b));
    names
        .into_iter()
        .map(|name| {
            if after.is_empty() {
                parent.join(&name)
            } else {
                parent.join(&name).join(after)
            }
        })
        .collect()
}

/// Version-manager folders from the environment (upstream
/// `envManagedPrefixes`, 4a733329): `PNPM_HOME` always, then the
/// platform's `NVM_DIR`/`FNM_DIR`/`MISE_DATA_DIR`/`ASDF_DATA_DIR`
/// (or `XDG_DATA_HOME`) install roots. Custom manager locations
/// resolve even when they sit outside `$HOME`.
fn env_managed_prefixes(env_get: &dyn Fn(&str) -> Option<String>) -> Vec<PathBuf> {
    let mut folders: Vec<PathBuf> = Vec::new();
    let add = |base: Option<String>, pattern: &str, folders: &mut Vec<PathBuf>| {
        if let Some(base) = base {
            let trimmed = base.trim();
            if !trimmed.is_empty() {
                folders.extend(expand_folders(Path::new(trimmed), pattern));
            }
        }
    };
    add(env_get("PNPM_HOME"), "", &mut folders);
    if cfg!(windows) {
        add(env_get("APPDATA"), "npm", &mut folders);
        add(env_get("LOCALAPPDATA"), "pnpm", &mut folders);
        add(env_get("NVM_HOME"), "*", &mut folders);
        add(
            env_get("FNM_DIR"),
            "node-versions/*/installation",
            &mut folders,
        );
        add(
            env_get("APPDATA"),
            "fnm/node-versions/*/installation",
            &mut folders,
        );
        add(
            env_get("LOCALAPPDATA"),
            "fnm/node-versions/*/installation",
            &mut folders,
        );
        add(env_get("MISE_DATA_DIR"), "installs/node/*", &mut folders);
        add(
            env_get("LOCALAPPDATA"),
            "mise/installs/node/*",
            &mut folders,
        );
    } else {
        add(env_get("NVM_DIR"), "versions/node/*/bin", &mut folders);
        add(
            env_get("FNM_DIR"),
            "node-versions/*/installation/bin",
            &mut folders,
        );
        add(env_get("XDG_DATA_HOME"), "pnpm", &mut folders);
        add(
            env_get("XDG_DATA_HOME"),
            "fnm/node-versions/*/installation/bin",
            &mut folders,
        );
        add(
            env_get("MISE_DATA_DIR"),
            "installs/node/*/bin",
            &mut folders,
        );
        add(
            env_get("XDG_DATA_HOME"),
            "mise/installs/node/*/bin",
            &mut folders,
        );
        add(
            env_get("ASDF_DATA_DIR"),
            "installs/nodejs/*/bin",
            &mut folders,
        );
    }
    folders
}

/// Descending natural order: digit runs compare numerically,
/// other bytes lexicographically (upstream `localeCompare` with
/// `numeric: true`, reversed).
fn natural_descending(a: &str, b: &str) -> std::cmp::Ordering {
    fn chunks(text: &str) -> Vec<(bool, String)> {
        let mut out: Vec<(bool, String)> = Vec::new();
        for ch in text.chars() {
            let digit = ch.is_ascii_digit();
            match out.last_mut() {
                Some((last_digit, run)) if *last_digit == digit => run.push(ch),
                _ => out.push((digit, ch.to_string())),
            }
        }
        out
    }
    let left = chunks(a);
    let right = chunks(b);
    for (l, r) in left.iter().zip(right.iter()) {
        let ord = match (l.0, r.0) {
            (true, true) => {
                let lv = l.1.trim_start_matches('0');
                let rv = r.1.trim_start_matches('0');
                lv.len().cmp(&rv.len()).then_with(|| lv.cmp(rv))
            }
            _ => l.1.cmp(&r.1),
        };
        if ord != std::cmp::Ordering::Equal {
            return ord.reverse();
        }
    }
    b.len().cmp(&a.len())
}
#[cfg(not(windows))]
const SYSTEM_PREFIXES: [&str; 2] = ["/opt/homebrew/bin", "/usr/local/bin"];

fn resolve_claude_cli_from(env_get: &dyn Fn(&str) -> Option<String>) -> Option<PathBuf> {
    if let Some(override_path) = env_get("NOD_CLAUDE_PATH") {
        let trimmed = override_path.trim();
        if !trimmed.is_empty() {
            let path = PathBuf::from(trimmed);
            return is_executable_file(&path).then_some(path);
        }
    }
    let home = env_get("HOME").or_else(|| env_get("USERPROFILE"));
    let mut prefixes: Vec<PathBuf> = Vec::new();
    if let Some(path_var) = env_get("PATH") {
        for entry in std::env::split_paths(&path_var) {
            if !entry.as_os_str().is_empty() {
                prefixes.push(entry);
            }
        }
    }
    // 4a733329: env-managed version-manager dirs come before the
    // home guesses, and the whole list is deduped (upstream
    // `new Set(...)`) so a folder reachable both ways probes once.
    prefixes.extend(env_managed_prefixes(env_get));
    if let Some(home) = &home {
        #[cfg(windows)]
        let home_prefixes: &[&str] = &WINDOWS_HOME_PREFIXES;
        #[cfg(not(windows))]
        let home_prefixes: &[&str] = &POSIX_HOME_PREFIXES;
        for p in home_prefixes {
            prefixes.extend(expand_folders(Path::new(home), p));
        }
    }
    #[cfg(not(windows))]
    for p in SYSTEM_PREFIXES {
        prefixes.push(PathBuf::from(p));
    }
    let mut seen: std::collections::HashSet<PathBuf> = std::collections::HashSet::new();
    prefixes.retain(|path| seen.insert(path.clone()));
    #[cfg(windows)]
    let names: [&str; 2] = ["claude.exe", "claude.cmd"];
    #[cfg(not(windows))]
    let names: [&str; 1] = ["claude"];
    let mut fallback: Option<PathBuf> = None;
    for prefix in &prefixes {
        for name in names {
            let candidate = prefix.join(name);
            if !is_executable_file(&candidate) {
                continue;
            }
            if let Some(v) = cli_version(&candidate)
                && version_at_least(v, CLAUDE_MIN_VERSION)
            {
                return Some(candidate);
            }
            if fallback.is_none() {
                fallback = Some(candidate);
            }
        }
    }
    fallback
}

/// Resolves the `claude` binary (upstream `resolveClaudeCli`):
/// `NOD_CLAUDE_PATH` trimmed wins outright with NO fallback when set
/// but not executable; else `$PATH`, env-managed version-manager
/// dirs, home prefixes, then system prefixes (deduped); first
/// candidate meeting [`CLAUDE_MIN_VERSION`] wins, otherwise the
/// first executable candidate is the fallback.
pub fn resolve_claude_cli() -> Option<PathBuf> {
    resolve_claude_cli_from(&|key| std::env::var(key).ok())
}

/// Child environment scrub + flags (upstream `claudeChildEnv`): strips
/// Nod secrets and Claude routing vars, sets non-interactive flags,
/// and sets `CLAUDE_CONFIG_DIR` when a config dir is selected
/// (`~/` expanded; the default `~/.claude` is never set explicitly).
pub(crate) fn apply_claude_child_env(cmd: &mut Command, config_dir: Option<&str>) {
    let removed = [
        "ANTHROPIC_BASE_URL",
        "CLAUDE_CODE_USE_BEDROCK",
        "CLAUDE_CODE_USE_VERTEX",
        "CLAUDE_CODE_USE_FOUNDRY",
        "CLAUDE_CODE_EXTRA_BODY",
        "CLAUDE_CODE_EFFORT_LEVEL",
        "CLAUDE_CODE_SIMPLE",
        "MCP_TOOL_TIMEOUT",
        "CLAUDE_CONFIG_DIR",
    ];
    for (key, _) in std::env::vars_os() {
        let name = key.to_string_lossy();
        let secretish = name.starts_with("NOD_")
            || name == "DATABASE_URL"
            || ["_API_KEY", "_SECRET", "_TOKEN", "_PASSWORD", "_ACCESS_KEY"]
                .iter()
                .any(|sfx| name.ends_with(sfx));
        if secretish || removed.contains(&name.as_ref()) {
            cmd.env_remove(&key);
        }
    }
    let home = std::env::var_os("HOME").or_else(|| std::env::var_os("USERPROFILE"));
    if home.is_some() {
        if std::env::var_os("USER").is_none()
            && let Some(user) = std::env::var_os("LOGNAME")
        {
            cmd.env("USER", user);
        }
        #[cfg(windows)]
        if std::env::var_os("USERNAME").is_none() {
            if let Some(user) = std::env::var_os("LOGNAME") {
                cmd.env("USERNAME", user);
            }
        }
    }
    let raw = config_dir.map(str::trim).filter(|s| !s.is_empty());
    let selected: Option<PathBuf> = raw.map(|r| {
        if let Some(rest) = r.strip_prefix("~/")
            && let Some(home) = &home
        {
            Path::new(home).join(rest)
        } else {
            PathBuf::from(r)
        }
    });
    if let (Some(selected), Some(home)) = (&selected, &home)
        && *selected != Path::new(home).join(".claude")
    {
        cmd.env("CLAUDE_CONFIG_DIR", selected);
    }
    for (k, v) in [
        ("CLAUDE_CODE_ENTRYPOINT", "nod"),
        ("CLAUDE_CODE_DISABLE_ARTIFACT", "1"),
        ("CLAUDE_CODE_DISABLE_AUTO_MEMORY", "1"),
        ("CLAUDE_CODE_DISABLE_CLAUDE_MDS", "1"),
        ("CLAUDE_CODE_DISABLE_FILE_MENTIONS", "1"),
        ("CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC", "1"),
        ("CLAUDE_CODE_DISABLE_TERMINAL_TITLE", "1"),
        ("CLAUDE_CODE_TOTAL_TOKENS_REMINDER", "off"),
        ("CLAUDE_CODE_POLISHED_DEWDROP", "drop"),
        ("CLAUDE_CODE_MAX_RETRIES", "0"),
        ("DISABLE_AUTOUPDATER", "1"),
        ("DISABLE_TELEMETRY", "1"),
        ("DISABLE_ERROR_REPORTING", "1"),
        ("DISABLE_FEEDBACK_COMMAND", "1"),
        ("DISABLE_AUTO_COMPACT", "1"),
        ("DISABLE_CLAUDE_MDS", "1"),
        ("ENABLE_TOOL_SEARCH", "false"),
    ] {
        cmd.env(k, v);
    }
}

async fn kill_child(child: &mut Child) {
    let _ = child.kill().await;
    let _ = child.wait().await;
}

/// `claude auth status` (8s, stdout cap 16MiB; non-zero exit still
/// yields stdout; only spawn failure/unreadable ⇒ `None`).
pub async fn read_auth_status(command: &Path, config_dir: Option<&str>) -> Option<AuthStatus> {
    let mut cmd = tokio_invocation_command(command);
    cmd.arg("auth")
        .arg("status")
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true);
    apply_claude_child_env(&mut cmd, config_dir);
    let mut child = cmd.spawn().ok()?;
    let mut stdout = child.stdout.take()?;
    let read = async {
        let mut buf: Vec<u8> = Vec::new();
        let mut chunk = [0u8; 8192];
        loop {
            match stdout.read(&mut chunk).await {
                Ok(0) => break,
                Ok(n) => {
                    if buf.len() + n > MAX_CLI_OUTPUT_BYTES {
                        return None;
                    }
                    buf.extend_from_slice(&chunk[..n]);
                }
                Err(_) => return None,
            }
        }
        Some(buf)
    };
    let bytes = tokio::time::timeout(Duration::from_secs(8), read).await;
    let bytes = match bytes {
        Ok(Some(b)) => b,
        _ => {
            kill_child(&mut child).await;
            return None;
        }
    };
    let _ = child.wait().await;
    let text = String::from_utf8_lossy(&bytes);
    if !text.trim().starts_with('{') {
        return None;
    }
    let value: Value = serde_json::from_str(&text).ok()?;
    parse_auth_status_value(&value)
}

/// Logged-in shortcut: `Some(credential)` when already signed in to a
/// non-metered plan; `None` means the caller should spawn login.
pub async fn claude_precheck(command: &Path, config_dir: Option<&str>) -> Option<Value> {
    let status = read_auth_status(command, config_dir).await?;
    if status.logged_in == Some(true) && !is_metered(&status) {
        plan_credential(&status, config_dir, system_now_ms()).ok()
    } else {
        None
    }
}

/// 32-byte base64url state for a Claude attempt (43 chars).
pub fn mint_claude_state() -> String {
    random_token()
}

fn tail_trim(s: &str, max_chars: usize) -> String {
    let trimmed = s.trim();
    let skip = trimmed.chars().count().saturating_sub(max_chars);
    trimmed.chars().skip(skip).collect()
}

fn drain_into_tail<R>(mut reader: R, sink: Arc<Mutex<String>>)
where
    R: tokio::io::AsyncRead + Unpin + Send + 'static,
{
    tokio::spawn(async move {
        let mut chunk = [0u8; 8192];
        loop {
            match reader.read(&mut chunk).await {
                Ok(0) | Err(_) => break,
                Ok(n) => {
                    let text = String::from_utf8_lossy(&chunk[..n]);
                    if let Ok(mut tail) = sink.lock() {
                        tail.push_str(&text);
                        if tail.chars().count() > CLI_TAIL_CHARS {
                            let skip = tail.chars().count() - CLI_TAIL_CHARS;
                            *tail = tail.chars().skip(skip).collect();
                        }
                    }
                }
            }
        }
    });
}

/// `claude auth login --claudeai` spawn (`claude-cli.ts:330-378`):
/// version gate (parseable-too-old ⇒ Message; unparseable slips
/// through), stdin null, stdout+stderr drained into a 16_000-char
/// tail, cancellation kills the child. ANY exit re-reads status;
/// unreadable ⇒ Message with the 400-char tail (fallback loginHint).
pub async fn claude_login(
    command: &Path,
    config_dir: Option<&str>,
    cancel: &CancellationToken,
) -> Result<Value, OAuthError> {
    if let Some(v) = cli_version(command)
        && !version_at_least(v, CLAUDE_MIN_VERSION)
    {
        return Err(OAuthError::Message(format!(
            "Claude Code {}.{}.{} is too old. Run `claude update`, then connect again.",
            v[0], v[1], v[2]
        )));
    }
    let mut cmd = tokio_invocation_command(command);
    cmd.arg("auth")
        .arg("login")
        .arg("--claudeai")
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true);
    apply_claude_child_env(&mut cmd, config_dir);
    let mut child = cmd
        .spawn()
        .map_err(|e| OAuthError::Message(format!("Claude Code could not start: {e}")))?;
    let tail = Arc::new(Mutex::new(String::new()));
    if let Some(out) = child.stdout.take() {
        drain_into_tail(out, Arc::clone(&tail));
    }
    if let Some(err) = child.stderr.take() {
        drain_into_tail(err, Arc::clone(&tail));
    }
    let exited = tokio::select! {
        biased;
        _ = cancel.cancelled() => {
            kill_child(&mut child).await;
            return Err(OAuthError::Cancelled);
        }
        r = child.wait() => r,
    };
    if let Err(e) = exited {
        return Err(OAuthError::Message(format!(
            "Claude Code could not start: {e}"
        )));
    }
    // Let drain tasks flush the tail: wait until it stops growing.
    let mut last_len = usize::MAX;
    let mut stable = 0;
    for _ in 0..50 {
        tokio::time::sleep(Duration::from_millis(10)).await;
        let len = tail.lock().map(|t| t.len()).unwrap_or(0);
        if len == last_len {
            stable += 1;
            if stable >= 3 {
                break;
            }
        } else {
            stable = 0;
            last_len = len;
        }
    }
    let tail_text = tail.lock().map(|t| t.clone()).unwrap_or_default();
    let tail400 = tail_trim(&tail_text, 400);
    // Upstream close handler (claude-cli.ts): unreadable status ->
    // "did not finish" + tail; readable status -> planCredential,
    // whose errors (login hint, metered) surface verbatim.
    match read_auth_status(command, config_dir).await {
        Some(status) => {
            plan_credential(&status, config_dir, system_now_ms()).map_err(OAuthError::from)
        }
        None => Err(OAuthError::Message(format!(
            "Claude sign-in did not finish. {}",
            if tail400.is_empty() {
                CLAUDE_LOGIN_HINT.to_string()
            } else {
                tail400
            }
        ))),
    }
}

/// One model offered by the Claude CLI picker (plan G7,
/// upstream `pickerModelSchema`): `value` 1..200 chars,
/// `resolvedModel`/`displayName` optional (≤200). Any invalid
/// entry invalidates the whole list (zod `safeParse` semantics).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClaudePickerModel {
    pub value: String,
    pub resolved_model: Option<String>,
    pub display_name: Option<String>,
}

fn picker_field(item: &Value, key: &str, required: bool) -> Option<Option<String>> {
    match item.get(key) {
        None | Some(Value::Null) => {
            if required {
                None
            } else {
                Some(None)
            }
        }
        Some(Value::String(text)) => {
            let len = text.chars().count();
            let min_ok = !required || len >= 1;
            if min_ok && len <= 200 {
                Some(Some(text.clone()))
            } else {
                None
            }
        }
        Some(_) => None,
    }
}

/// Strict picker-list parse (plan G7): every entry must satisfy
/// the schema caps, else the whole list is `None`.
pub fn parse_claude_picker_models(value: &Value) -> Option<Vec<ClaudePickerModel>> {
    let items = value.as_array()?;
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        let resolved_model = picker_field(item, "resolvedModel", false)?;
        if resolved_model.as_deref() == Some("") {
            return None;
        }
        out.push(ClaudePickerModel {
            value: picker_field(item, "value", true)?.unwrap_or_default(),
            resolved_model,
            display_name: picker_field(item, "displayName", false)?,
        });
    }
    Some(out)
}

/// Extracts picker models from one CLI stdout line
/// (`control_response` → `response.response.models`). Non-JSON
/// lines, other message types, and a missing/invalid models
/// array all yield `None`.
pub fn picker_response_models(line: &str) -> Option<Vec<ClaudePickerModel>> {
    if !line.starts_with('{') {
        return None;
    }
    let row: Value = serde_json::from_str(line).ok()?;
    if row.get("type").and_then(Value::as_str) != Some("control_response") {
        return None;
    }
    parse_claude_picker_models(row.pointer("/response/response/models")?)
}

/// Filters local model ids to the picker-offered set (plan G7,
/// upstream `models.ts:956-963`): an absent/empty picker result,
/// or a picker result matching nothing locally, keeps all local
/// ids. Matching considers both `value` and `resolvedModel`.
pub fn filter_claude_picker_models(
    local_ids: &[String],
    picked: Option<&[ClaudePickerModel]>,
) -> Vec<String> {
    let Some(picked) = picked.filter(|picked| !picked.is_empty()) else {
        return local_ids.to_vec();
    };
    let matched: Vec<String> = local_ids
        .iter()
        .filter(|id| {
            picked.iter().any(|model| {
                model.value == **id || model.resolved_model.as_deref() == Some(id.as_str())
            })
        })
        .cloned()
        .collect();
    if matched.is_empty() {
        local_ids.to_vec()
    } else {
        matched
    }
}

/// Claude picker models (plan G7, upstream `claudePickerModels`):
/// spawn `claude -p --model sonnet` in stream-json mode with no
/// tools/sessions, send one `control_request` initialize line
/// (`nod-picker`), and read until its `control_response`. The
/// picker deliberately unsets the nonessential-traffic and
/// telemetry env the child-env builder sets for other calls.
/// 30s timeout, child killed on settle; no binary, timeout,
/// garbage, or invalid schema all yield `None` (caller falls
/// back to the unfiltered local list).
pub async fn claude_picker_models(
    command: &Path,
    config_dir: Option<&str>,
) -> Option<Vec<ClaudePickerModel>> {
    picker_models_inner(command, config_dir, Duration::from_secs(30)).await
}

async fn picker_models_inner(
    command: &Path,
    config_dir: Option<&str>,
    timeout: Duration,
) -> Option<Vec<ClaudePickerModel>> {
    let mut cmd = tokio_invocation_command(command);
    for arg in [
        "-p",
        "--model",
        "sonnet",
        "--input-format",
        "stream-json",
        "--output-format",
        "stream-json",
        "--verbose",
        "--tools",
        "",
        "--setting-sources",
        "",
        "--strict-mcp-config",
        "--mcp-config",
        "{\"mcpServers\":{}}",
        "--disable-slash-commands",
        "--no-session-persistence",
    ] {
        cmd.arg(arg);
    }
    cmd.stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true);
    apply_claude_child_env(&mut cmd, config_dir);
    cmd.env_remove("CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC");
    cmd.env_remove("DISABLE_TELEMETRY");
    let mut child = cmd.spawn().ok()?;
    let mut stdin = child.stdin.take()?;
    let stdout = child.stdout.take()?;
    let request_line = format!(
        "{}\n",
        json!({
            "type": "control_request",
            "request_id": "nod-picker",
            "request": { "subtype": "initialize" },
        })
    );
    let _ = stdin.write_all(request_line.as_bytes()).await;
    let _ = stdin.shutdown().await;
    drop(stdin);
    let read = async {
        let mut lines = BufReader::new(stdout).lines();
        while let Ok(Some(line)) = lines.next_line().await {
            if !line.starts_with('{') {
                continue;
            }
            let Ok(row) = serde_json::from_str::<Value>(&line) else {
                continue;
            };
            if row.get("type").and_then(Value::as_str) != Some("control_response") {
                continue;
            }
            return parse_claude_picker_models(
                row.pointer("/response/response/models")
                    .unwrap_or(&Value::Null),
            );
        }
        None
    };
    let result = tokio::time::timeout(timeout, read).await;
    kill_child(&mut child).await;
    result.unwrap_or_default()
}

/// Claude refresh (`claude-cli.ts:385-404`): missing binary →
/// `Reconnect(installHint)`; unreadable status → `Unavailable`;
/// account drift → `Reconnect`. Version floor is NOT rechecked.
pub async fn claude_refresh(current: &Value) -> Result<Value, RefreshError> {
    // Stored-credential caps first (server §4.2 order), then resolve.
    let _ = parse_claude_cli_credential(current)?;
    let command = resolve_claude_cli()
        .ok_or_else(|| RefreshError::Reconnect(CLAUDE_INSTALL_HINT.to_string()))?;
    claude_refresh_with(current, &command).await
}

pub async fn claude_refresh_with(current: &Value, command: &Path) -> Result<Value, RefreshError> {
    let credential = parse_claude_cli_credential(current)?;
    let status = read_auth_status(command, credential.config_dir.as_deref())
        .await
        .ok_or_else(|| RefreshError::Unavailable(CLAUDE_UNREADABLE.to_string()))?;
    let next = plan_credential(&status, credential.config_dir.as_deref(), system_now_ms())?;
    if next.get("accountId").and_then(Value::as_str) != Some(credential.account_id.as_str()) {
        return Err(RefreshError::Reconnect(CLAUDE_ACCOUNT_CHANGED.to_string()));
    }
    Ok(next)
}

#[cfg(test)]
mod tests {
    use super::*;
    use base64::engine::general_purpose::STANDARD as B64STD;
    use std::collections::HashMap as StdHashMap;

    fn pairs(url: &str) -> StdHashMap<String, String> {
        Url::parse(url)
            .unwrap()
            .query_pairs()
            .map(|(k, v)| (k.into_owned(), v.into_owned()))
            .collect()
    }

    fn saved_credential() -> ChatGptCredential {
        ChatGptCredential {
            access: "access-old".into(),
            refresh: "refresh-old".into(),
            expires: 1_900_000_000_000.0,
            account_id: "acct-1".into(),
            client_id: "client-123".into(),
            id_token: "id-token-old".into(),
            email: Some("user@example.com".into()),
        }
    }

    #[test]
    fn pkce_challenge_rfc7636_vector() {
        assert_eq!(
            pkce_challenge("dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk"),
            "E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM"
        );
    }

    #[test]
    fn random_token_is_43_char_base64url() {
        let a = random_token();
        let b = random_token();
        assert_eq!(a.len(), 43);
        assert!(
            a.bytes()
                .all(|c| c.is_ascii_alphanumeric() || c == b'-' || c == b'_')
        );
        assert_ne!(a, b);
        assert_eq!(mint_claude_state().len(), 43);
    }

    #[test]
    fn openai_authorize_url_first_login_params() {
        let oauth = ModelOAuth::new();
        let host_id = Uuid::parse_str("11111111-2222-3333-4444-555555555555").unwrap();
        let begin = oauth.openai_authorize_url(&OpenAiBeginParams {
            redirect_uri: "http://127.0.0.1:1455/auth/callback".into(),
            host_id,
            saved: None,
        });
        let q = pairs(&begin.url);
        assert_eq!(q["client_id"], "dynamic_agent_client");
        assert_eq!(q["agent_name_hint"], "Nod");
        assert!(!q.contains_key("id_token_hint"));
        assert!(!q.contains_key("login_hint"));
        assert_eq!(
            q["ext_agent_host_id"],
            "urn:uuid:11111111-2222-3333-4444-555555555555"
        );
        assert_eq!(q["response_type"], "code");
        assert_eq!(q["redirect_uri"], "http://127.0.0.1:1455/auth/callback");
        assert_eq!(q["scope"], OPENAI_SCOPE);
        assert_eq!(q["resource"], OPENAI_RESOURCE);
        assert_eq!(q["state"], begin.state);
        assert_eq!(q["nonce"], begin.nonce);
        assert_eq!(q["code_challenge"], pkce_challenge(&begin.verifier));
        assert_eq!(q["code_challenge_method"], "S256");
        assert!(begin.url.starts_with(OPENAI_AUTHORIZE_URL));
    }

    #[test]
    fn openai_authorize_url_reconnect_params() {
        let oauth = ModelOAuth::new();
        let begin = oauth.openai_authorize_url(&OpenAiBeginParams {
            redirect_uri: "http://127.0.0.1:1455/auth/callback".into(),
            host_id: Uuid::nil(),
            saved: Some(saved_credential()),
        });
        let q = pairs(&begin.url);
        assert_eq!(q["client_id"], "client-123");
        assert_eq!(q["id_token_hint"], "id-token-old");
        assert_eq!(q["login_hint"], "user@example.com");
        assert!(!q.contains_key("agent_name_hint"));
    }

    #[test]
    fn openrouter_authorize_url_params() {
        let oauth = ModelOAuth::new();
        let begin = oauth.openrouter_authorize_url("https://nod.example/api/models/oauth/callback");
        let q = pairs(&begin.url);
        assert_eq!(
            q["callback_url"],
            "https://nod.example/api/models/oauth/callback"
        );
        assert_eq!(q["state"], begin.state);
        assert_eq!(q["code_challenge"], pkce_challenge(&begin.verifier));
        assert_eq!(q["code_challenge_method"], "S256");
        assert_eq!(q["key_label"], "Nod");
        assert!(!q.contains_key("nonce"));
        assert!(!q.contains_key("scope"));
    }

    fn expected_loopback() -> Url {
        Url::parse("http://127.0.0.1:1455/auth/callback").unwrap()
    }

    #[test]
    fn openai_callback_validator_accepts() {
        let expected = expected_loopback();
        let ok_first =
            Url::parse("http://127.0.0.1:1455/auth/callback?state=st&code=co&client_id=issued-1")
                .unwrap();
        assert_eq!(
            validate_openai_callback(&ok_first, &expected, "st", None).unwrap(),
            ("co".to_string(), "issued-1".to_string())
        );
        let ok_reconnect_absent =
            Url::parse("http://127.0.0.1:1455/auth/callback?state=st&code=co").unwrap();
        assert_eq!(
            validate_openai_callback(&ok_reconnect_absent, &expected, "st", Some("client-123"))
                .unwrap(),
            ("co".to_string(), "client-123".to_string())
        );
        let ok_reconnect_match =
            Url::parse("http://127.0.0.1:1455/auth/callback?state=st&code=co&client_id=client-123")
                .unwrap();
        assert!(
            validate_openai_callback(&ok_reconnect_match, &expected, "st", Some("client-123"))
                .is_ok()
        );
    }

    #[test]
    fn openai_callback_validator_rejects() {
        let expected = expected_loopback();
        let cases: Vec<(&str, Option<&str>)> = vec![
            (
                "http://127.0.0.1:9999/auth/callback?state=st&code=co&client_id=x",
                None,
            ), // wrong port/origin
            (
                "http://127.0.0.1:1455/other?state=st&code=co&client_id=x",
                None,
            ), // wrong path
            (
                "http://user@127.0.0.1:1455/auth/callback?state=st&code=co&client_id=x",
                None,
            ), // userinfo
            (
                "http://127.0.0.1:1455/auth/callback?state=st&code=co&client_id=x#frag",
                None,
            ), // fragment
            (
                "http://127.0.0.1:1455/auth/callback?state=a&state=b&code=co&client_id=x",
                None,
            ), // dup state
            (
                "http://127.0.0.1:1455/auth/callback?state=WRONG&code=co&client_id=x",
                None,
            ), // wrong state
            (
                "http://127.0.0.1:1455/auth/callback?state=st&code=co&code=co2&client_id=x",
                None,
            ), // dup code
            (
                "http://127.0.0.1:1455/auth/callback?state=st&code=&client_id=x",
                None,
            ), // empty code
            ("http://127.0.0.1:1455/auth/callback?state=st&code=co", None), // first-login missing client_id
            (
                "http://127.0.0.1:1455/auth/callback?state=st&code=co&client_id=dynamic_agent_client",
                None,
            ), // placeholder
            (
                "http://127.0.0.1:1455/auth/callback?state=st&code=co&client_id=other",
                Some("client-123"),
            ), // reconnect mismatch
            (
                "http://127.0.0.1:1455/auth/callback?state=st&error=e&code=co",
                None,
            ), // error with code
            (
                "http://127.0.0.1:1455/auth/callback?state=st&error=&code=co",
                None,
            ), // empty error
        ];
        for (raw, saved) in cases {
            let url = Url::parse(raw).unwrap();
            assert_eq!(
                validate_openai_callback(&url, &expected, "st", saved),
                Err(OAuthError::InvalidCallback),
                "case: {raw}"
            );
        }
        // user-declined: single non-empty error, no code
        let declined =
            Url::parse("http://127.0.0.1:1455/auth/callback?state=st&error=access_denied").unwrap();
        assert_eq!(
            validate_openai_callback(&declined, &expected, "st", None),
            Err(OAuthError::Message(CHATGPT_CANCELED.to_string()))
        );
    }

    #[test]
    fn openrouter_callback_validator() {
        let secret = OpenRouterSecret {
            state: "st".into(),
            verifier: "v".into(),
            redirect_uri: "https://nod.example/api/models/oauth/callback".into(),
        };
        let ok =
            Url::parse("https://nod.example/api/models/oauth/callback?state=st&code=co").unwrap();
        assert_eq!(validate_openrouter_callback(&ok, &secret).unwrap(), "co");
        for raw in [
            "https://nod.example/api/models/oauth/callback?state=no&code=co",
            "https://nod.example/api/models/oauth/callback?state=st&state=st&code=co",
            "https://nod.example/api/models/oauth/callback?state=st&code=co&error=x",
            "https://nod.example/api/models/oauth/callback?state=st&code=a&code=b",
            "https://evil.example/api/models/oauth/callback?state=st&code=co",
            "https://nod.example/other?state=st&code=co",
        ] {
            let url = Url::parse(raw).unwrap();
            assert_eq!(
                validate_openrouter_callback(&url, &secret),
                Err(OAuthError::InvalidCallback),
                "case: {raw}"
            );
        }
    }

    #[test]
    fn chatgpt_credential_caps_and_email_drop() {
        let base = saved_credential().to_value();
        assert!(parse_chatgpt_credential(&base).is_ok());
        let mut v = base.clone();
        v["access"] = Value::from("x".repeat(32_001));
        assert!(parse_chatgpt_credential(&v).is_err());
        v = base.clone();
        v["access"] = Value::from("x".repeat(32_000));
        assert!(parse_chatgpt_credential(&v).is_ok());
        v = base.clone();
        v["accountId"] = Value::from("x".repeat(1_001));
        assert!(parse_chatgpt_credential(&v).is_err());
        v = base.clone();
        v["expires"] = json!(0);
        assert!(parse_chatgpt_credential(&v).is_err());
        v = base.clone();
        v["type"] = json!("api_key");
        assert!(parse_chatgpt_credential(&v).is_err());
        // invalid / oversized email dropped, never an error
        v = base.clone();
        v["email"] = json!("not-an-email");
        let parsed = parse_chatgpt_credential(&v).unwrap();
        assert_eq!(parsed.email, None);
        v = base.clone();
        v["email"] = json!(format!("{}@example.com", "a".repeat(320)));
        assert_eq!(parse_chatgpt_credential(&v).unwrap().email, None);
    }

    #[test]
    fn token_response_caps() {
        let ok = json!({
            "access_token": "a", "refresh_token": "r",
            "expires_in": 31536000, "scope": OPENAI_PLAN_SCOPE,
        });
        assert!(parse_token_response(&ok).is_ok());
        for (key, bad) in [
            ("expires_in", json!(31536001)),
            ("expires_in", json!(0)),
            ("access_token", json!("x".repeat(32_001))),
            ("refresh_token", json!("x".repeat(32_001))),
            ("id_token", json!("x".repeat(32_001))),
            ("scope", json!("s".repeat(2_001))),
        ] {
            let mut v = ok.clone();
            v[key] = bad;
            assert!(parse_token_response(&v).is_err(), "key {key}");
        }
        let mut v = ok.clone();
        v.as_object_mut().unwrap().remove("scope");
        assert!(parse_token_response(&v).is_err());
        let mut v = ok.clone();
        v["access_token"] = json!("x".repeat(32_000));
        assert!(parse_token_response(&v).is_ok());
    }

    #[test]
    fn id_token_claims_validation() {
        let good = json!({"nonce": "n1", "sub": "acct-1", "email": "  user@example.com "});
        let (sub, email) = validate_id_token_claims(&good, "n1").unwrap();
        assert_eq!(sub, "acct-1");
        assert_eq!(email.as_deref(), Some("user@example.com"));
        assert!(validate_id_token_claims(&good, "other").is_err());
        assert!(validate_id_token_claims(&json!({"nonce":"n1","sub":""}), "n1").is_err());
        assert!(validate_id_token_claims(&json!({"nonce":"n1"}), "n1").is_err());
        let (_, email) =
            validate_id_token_claims(&json!({"nonce":"n1","sub":"s","email":"bad"}), "n1").unwrap();
        assert_eq!(email, None);
    }

    // --- mock HTTP server + RSA-signed id_token ---------------------

    const TEST_RSA_PKCS1_B64: &str = "MIIEogIBAAKCAQEAnI64QRPddtnUnwg5eQ86GaXCc6lgH9eoo7MVJ29OBjKbqdvQC7oGFZ5FAtb7pqsG0c0BKBIS7nvcYMGx0unxZzM6eB2aKc24+Y+tm8B3FL6au0N67lR4w+22+nMnO1KCHk94k3a49ClhJn1if0mPdIYbScarhmw2DwDWTD1UbO/SZ2U8axT2jjq9wEkTZEIJeQGlKC44QwpuiW6vKRgZQLXnif09kfEf3kxEWdumCs6EOYuQHxIQvikoSCDRzWPIl4nVkJbT/4VD781IGzQeu1pOWV3DTw+RwERJtHQKB091e6j2s30DxczcPYrAQlJDX9umropcP0A5hxuf07iINwIDAQABAoIBABYkZVDm81qc4mJ/skk56xi3hfH/0ZWPVc2ZRXOnXVypCbUTXrBZ5gRmtxH4v+zJoZRIr1IwhDbwk7Gnk3PmHHthFnLolOY2r2O0e3Rc2zq23oF/wMI2dkIXu9peMP1F5RtOWBpbHzuBIrlj4GtqRvzO/ssHazj+0wJ6NtTfk7I4XF9poqhd4whwp/OD3Ohw4wYf+9GPvy1z09A7t4qpDifPjzGcJW3TDv5BJVe/xbLY/2P9735CUfAlJBD0lwK/YYMq5NWwPcKzdi9KBYFJwH+QD4ijM0PSebo/C1M/GCcsCC7yHZ8bS8dgkKXTBFG6Bt4x3WNdhJkC4ugrXzUHd7kCgYEAzR130J9WHLrGUBoqbQK2WbMW4lzgOFQ6xNqaQY1oP3DXW1+Z6zuyz5WYzFQSx3eUGsX8q13FhGmdRgxCIFrcS7/k4JUJHv88an+qQy1WrVGCDjojG/f5d4X0sSSORxpi5Q2p6bDx2qROPEqCcWwyqq24MLM7gPCFYqe5C36ICg0CgYEAw2VviDAnKBbMYkPiX6sLms9czRS6VBUQM3HODez7CODc4+gCoGqc27kwbZXlqeN/SXgNEjXiPMZcpkU+Ac8nAexDtemZYKB34zjWhTz8dwn91lJ4OBAVz6L+NvnxUp6XddxhhjktF/0ORS7ID/SFtwPs89zKrGVdL440jkz+3lMCgYABPHs7Y6p2M938H5w/2fNVaRHrPVoQnNlZ1GN3n62QLFLv9wyLcWmrfKBWIu+WCi93VdgnBEKrgKN1B5/iaAnJ3xc3D07lw+4OSkSxcPWDx+j7wvfxNDZptQH7i1fcL9mGveVXRjy+75yVGnHc0yUfCDsC+CGUrl5vcMlZu2KAhQKBgFARNcXBrZnw1amClbWMGoJCbI2g68VeqDfcb4onTKrTsdA2FzVy2nnzBdQx811NWrBZYEnRCLbMtdRwVTtajmpsTUayxWXh+56BgO4yEmYZEwoK2zZl6PofmTof63JmiDwEpXXh4geNa5aP1+0pzs0y75ryI57HHotJI2IYTOv/AoGAK/lswB+67Bi94bcK8NrsIM5P+I4/ERyD/362HX7Pfkg7rm2uBBUxFIaEVeuyl8qWqP0j5G/uxYXT3g5119wFdrbbivGk5ahkL8WhtYV2jJ2LQCiKTl4t+qag+xuwwvdHndVvoRlFXVYR6DKvToJpeeqCtYHRce++y5ShaGR9M6U=";
    const TEST_RSA_N_B64URL: &str = "nI64QRPddtnUnwg5eQ86GaXCc6lgH9eoo7MVJ29OBjKbqdvQC7oGFZ5FAtb7pqsG0c0BKBIS7nvcYMGx0unxZzM6eB2aKc24-Y-tm8B3FL6au0N67lR4w-22-nMnO1KCHk94k3a49ClhJn1if0mPdIYbScarhmw2DwDWTD1UbO_SZ2U8axT2jjq9wEkTZEIJeQGlKC44QwpuiW6vKRgZQLXnif09kfEf3kxEWdumCs6EOYuQHxIQvikoSCDRzWPIl4nVkJbT_4VD781IGzQeu1pOWV3DTw-RwERJtHQKB091e6j2s30DxczcPYrAQlJDX9umropcP0A5hxuf07iINw";

    fn sign_id_token(claims: &Value) -> String {
        let der = B64STD.decode(TEST_RSA_PKCS1_B64).unwrap();
        let key = jsonwebtoken::EncodingKey::from_rsa_der(&der);
        let mut header = jsonwebtoken::Header::new(jsonwebtoken::Algorithm::RS256);
        header.kid = Some("test-1".to_string());
        jsonwebtoken::encode(&header, claims, &key).unwrap()
    }

    fn id_token_claims(nonce: &str) -> Value {
        json!({
            "iss": OPENAI_ISSUER,
            "aud": "client-123",
            "sub": "acct-1",
            "nonce": nonce,
            "exp": system_now_ms() / 1000 + 3600,
            "email": "user@example.com",
        })
    }

    fn jwks_body() -> String {
        json!({"keys": [{
            "kty": "RSA", "kid": "test-1", "use": "sig", "alg": "RS256",
            "n": TEST_RSA_N_B64URL, "e": "AQAB",
        }]})
        .to_string()
    }

    struct Mock {
        base: String,
        requests: Arc<std::sync::Mutex<Vec<(String, String)>>>,
    }

    async fn start_mock<F>(handler: F) -> Mock
    where
        F: Fn(&str, &str) -> (u16, String) + Send + Sync + 'static,
    {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen = Arc::clone(&requests);
        let handler = Arc::new(handler);
        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let seen = Arc::clone(&seen);
                let handler = Arc::clone(&handler);
                tokio::spawn(async move {
                    let mut buf: Vec<u8> = Vec::new();
                    let mut chunk = [0u8; 4096];
                    let header_end = loop {
                        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                            break pos + 4;
                        }
                        match sock.read(&mut chunk).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => buf.extend_from_slice(&chunk[..n]),
                        }
                    };
                    let head = String::from_utf8_lossy(&buf[..header_end]).into_owned();
                    let path = head.split_whitespace().nth(1).unwrap_or("/").to_string();
                    let len: usize = head
                        .lines()
                        .find_map(|l| {
                            l.to_ascii_lowercase()
                                .strip_prefix("content-length:")
                                .and_then(|v| v.trim().parse().ok())
                        })
                        .unwrap_or(0);
                    while buf.len() < header_end + len {
                        match sock.read(&mut chunk).await {
                            Ok(0) | Err(_) => break,
                            Ok(n) => buf.extend_from_slice(&chunk[..n]),
                        }
                    }
                    let body = String::from_utf8_lossy(
                        &buf[header_end..(header_end + len).min(buf.len())],
                    )
                    .into_owned();
                    seen.lock().unwrap().push((path.clone(), body.clone()));
                    let (status, out) = handler(&path, &body);
                    let reason = if status == 200 { "OK" } else { "ERR" };
                    let resp = format!(
                        "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{out}",
                        out.len()
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                });
            }
        });
        Mock {
            base: format!("http://127.0.0.1:{port}"),
            requests,
        }
    }

    fn mock_oauth(base: &str) -> ModelOAuth {
        ModelOAuth::with_endpoints(
            reqwest::Client::new(),
            format!("{base}/token"),
            format!("{base}/jwks.json"),
        )
        .with_clock(Arc::new(|| 1_700_000_000_000))
    }

    #[tokio::test]
    async fn jwt_verify_accepts_and_rejects() {
        let mock = start_mock(|path, _| {
            if path.starts_with("/jwks") {
                (200, jwks_body())
            } else {
                (404, "{}".into())
            }
        })
        .await;
        let oauth = mock_oauth(&mock.base);
        let cancel = CancellationToken::new();
        let good = sign_id_token(&id_token_claims("nonce-1"));
        let (sub, email) = oauth
            .verify_id_token(
                &good,
                "client-123",
                "nonce-1",
                Some("acct-1"),
                Some(&cancel),
            )
            .await
            .unwrap();
        assert_eq!(sub, "acct-1");
        assert_eq!(email.as_deref(), Some("user@example.com"));
        // wrong audience
        let mut c = id_token_claims("nonce-1");
        c["aud"] = json!("someone-else");
        let t = sign_id_token(&c);
        assert!(matches!(
            oauth
                .verify_id_token(&t, "client-123", "nonce-1", None, Some(&cancel))
                .await,
            Err(OAuthError::Message(_))
        ));
        // wrong issuer
        let mut c = id_token_claims("nonce-1");
        c["iss"] = json!("https://evil.example");
        let t = sign_id_token(&c);
        assert!(
            oauth
                .verify_id_token(&t, "client-123", "nonce-1", None, Some(&cancel))
                .await
                .is_err()
        );
        // wrong nonce (claims check after signature)
        let t = sign_id_token(&id_token_claims("other-nonce"));
        assert!(
            oauth
                .verify_id_token(&t, "client-123", "nonce-1", None, Some(&cancel))
                .await
                .is_err()
        );
        // reconnect account mismatch
        assert!(matches!(
            oauth
                .verify_id_token(&good, "client-123", "nonce-1", Some("acct-2"), Some(&cancel))
                .await,
            Err(OAuthError::Message(m)) if m == CHATGPT_DIFFERENT_ACCOUNT
        ));
        // tampered signature
        let mut tampered = good.clone();
        tampered.push('x');
        assert!(
            oauth
                .verify_id_token(&tampered, "client-123", "nonce-1", None, Some(&cancel))
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn openai_exchange_happy_and_guards() {
        let id_token = sign_id_token(&id_token_claims("nonce-9"));
        let token_body = json!({
            "access_token": "access-new", "refresh_token": "refresh-new",
            "id_token": id_token, "expires_in": 3600,
            "scope": format!("openid {OPENAI_PLAN_SCOPE}"),
        })
        .to_string();
        let mock = start_mock(move |path, _| {
            if path.starts_with("/jwks") {
                (200, jwks_body())
            } else {
                (200, token_body.clone())
            }
        })
        .await;
        let oauth = mock_oauth(&mock.base);
        let cancel = CancellationToken::new();
        let p = OpenAiExchange {
            code: "code-1".into(),
            client_id: "client-123".into(),
            verifier: "verifier-1".into(),
            redirect_uri: "http://127.0.0.1:1455/auth/callback".into(),
            nonce: "nonce-9".into(),
            expected_account_id: None,
        };
        let cred = oauth.openai_exchange(&p, &cancel).await.unwrap();
        assert_eq!(cred["type"], "oauth");
        assert_eq!(cred["access"], "access-new");
        assert_eq!(cred["refresh"], "refresh-new");
        assert_eq!(cred["expires"], json!(1_700_000_000_000_i64 + 3_600_000));
        assert_eq!(cred["accountId"], "acct-1");
        assert_eq!(cred["clientId"], "client-123");
        assert_eq!(cred["email"], "user@example.com");
        // form body carried the code + resource
        let reqs = mock.requests.lock().unwrap();
        let (_, body) = reqs.iter().find(|(p, _)| p.starts_with("/token")).unwrap();
        assert!(body.contains("grant_type=authorization_code"), "{body}");
        assert!(body.contains("code=code-1"), "{body}");
        assert!(body.contains("code_verifier=verifier-1"), "{body}");
        assert!(
            body.contains("resource=https%3A%2F%2Fapi.openai.com%2Fv1"),
            "{body}"
        );
    }

    #[tokio::test]
    async fn openai_exchange_error_mapping() {
        // missing plan scope -> terminal scope message
        let mock = start_mock(|_, _| {
            (
                200,
                json!({"access_token":"a","refresh_token":"r","expires_in":60,"scope":"openid profile"}).to_string(),
            )
        })
        .await;
        let oauth = mock_oauth(&mock.base);
        let p = OpenAiExchange {
            code: "c".into(),
            client_id: "client-123".into(),
            verifier: "v".into(),
            redirect_uri: "http://127.0.0.1:1455/auth/callback".into(),
            nonce: "n".into(),
            expected_account_id: None,
        };
        assert_eq!(
            oauth.openai_exchange(&p, &CancellationToken::new()).await,
            Err(OAuthError::Message(CHATGPT_SCOPE_MESSAGE.to_string()))
        );
        // missing id_token
        let mock = start_mock(|_, _| {
            (
                200,
                json!({"access_token":"a","refresh_token":"r","expires_in":60,"scope":OPENAI_PLAN_SCOPE}).to_string(),
            )
        })
        .await;
        let oauth = mock_oauth(&mock.base);
        assert_eq!(
            oauth.openai_exchange(&p, &CancellationToken::new()).await,
            Err(OAuthError::Message("Missing ID token.".to_string()))
        );
        // invalid_grant -> didn't-approve message
        let mock = start_mock(|_, _| (400, json!({"error": "invalid_grant"}).to_string())).await;
        let oauth = mock_oauth(&mock.base);
        assert_eq!(
            oauth.openai_exchange(&p, &CancellationToken::new()).await,
            Err(OAuthError::Message(CHATGPT_APPROVE_MESSAGE.to_string()))
        );
        // non-OK without error code -> Network
        let mock = start_mock(|_, _| (503, "oops".to_string())).await;
        let oauth = mock_oauth(&mock.base);
        assert!(matches!(
            oauth.openai_exchange(&p, &CancellationToken::new()).await,
            Err(OAuthError::Network(_))
        ));
    }

    #[tokio::test]
    async fn openai_refresh_rotates_only_three_fields() {
        let mock = start_mock(|_, _| {
            (
                200,
                json!({
                    "access_token": "access-2", "refresh_token": "refresh-2",
                    "id_token": "brand-new-id-token", "expires_in": 7200,
                    "scope": OPENAI_PLAN_SCOPE,
                })
                .to_string(),
            )
        })
        .await;
        let oauth = mock_oauth(&mock.base);
        let next = oauth
            .openai_refresh(&saved_credential().to_value())
            .await
            .unwrap();
        assert_eq!(next["access"], "access-2");
        assert_eq!(next["refresh"], "refresh-2");
        assert_eq!(next["expires"], json!(1_700_000_000_000_i64 + 7_200_000));
        assert_eq!(next["idToken"], "id-token-old");
        assert_eq!(next["clientId"], "client-123");
        assert_eq!(next["accountId"], "acct-1");
        assert_eq!(next["email"], "user@example.com");
        // corrupt stored credential -> Reconnect, no HTTP needed
        let mut bad = saved_credential().to_value();
        bad["access"] = json!("x".repeat(32_001));
        assert_eq!(
            oauth.openai_refresh(&bad).await,
            Err(RefreshError::Reconnect(RECONNECT_CHATGPT.to_string()))
        );
    }

    #[tokio::test]
    async fn openai_refresh_error_mapping() {
        let p = saved_credential().to_value();
        let mock = start_mock(|_, _| (400, json!({"error":"invalid_grant"}).to_string())).await;
        assert_eq!(
            mock_oauth(&mock.base).openai_refresh(&p).await,
            Err(RefreshError::Reconnect(RECONNECT_CHATGPT.to_string()))
        );
        let mock = start_mock(|_, _| (500, json!({"error":"server_error"}).to_string())).await;
        assert_eq!(
            mock_oauth(&mock.base).openai_refresh(&p).await,
            Err(RefreshError::Unavailable(CHATGPT_UNAVAILABLE.to_string()))
        );
    }

    #[tokio::test]
    async fn openrouter_exchange_mapping() {
        let mock = start_mock(|_, _| (200, json!({"key": "sk-or-test"}).to_string())).await;
        let oauth = ModelOAuth::with_endpoints(
            reqwest::Client::new(),
            format!("{}/unused", mock.base),
            format!("{}/unused", mock.base),
        )
        .with_openrouter_keys_url(format!("{}/keys", mock.base));
        let secret = OpenRouterSecret {
            state: "st".into(),
            verifier: "verifier-1".into(),
            redirect_uri: "https://nod.example/cb".into(),
        };
        let out = oauth.openrouter_exchange("code-1", &secret).await.unwrap();
        assert_eq!(out, json!({"type": "api_key", "key": "sk-or-test"}));
        {
            let reqs = mock.requests.lock().unwrap();
            let (_, body) = reqs.iter().find(|(p, _)| p.starts_with("/keys")).unwrap();
            let sent: Value = serde_json::from_str(body).unwrap();
            assert_eq!(sent["code"], "code-1");
            assert_eq!(sent["code_verifier"], "verifier-1");
            assert_eq!(sent["code_challenge_method"], "S256");
        }
        // oversized key rejected; endpoint 500 -> Network
        let mock = start_mock(|_, _| (200, json!({"key": "x".repeat(32_001)}).to_string())).await;
        let oauth = ModelOAuth::new().with_openrouter_keys_url(format!("{}/keys", mock.base));
        assert!(matches!(
            oauth.openrouter_exchange("c", &secret).await,
            Err(OAuthError::Network(_))
        ));
        let mock = start_mock(|_, _| (500, "{}".to_string())).await;
        let oauth = ModelOAuth::new().with_openrouter_keys_url(format!("{}/keys", mock.base));
        assert!(matches!(
            oauth.openrouter_exchange("c", &secret).await,
            Err(OAuthError::Network(_))
        ));
    }

    // --- Claude CLI --------------------------------------------------

    #[test]
    fn version_triple_parsing_and_floor() {
        assert_eq!(
            parse_version_triple("2.1.280 (Claude Code)"),
            Some([2, 1, 280])
        );
        assert_eq!(parse_version_triple("v1.2.3"), Some([1, 2, 3]));
        assert_eq!(parse_version_triple("no version here"), None);
        assert_eq!(parse_version_triple("2.1"), None);
        assert!(version_at_least([2, 1, 280], CLAUDE_MIN_VERSION));
        assert!(!version_at_least([2, 1, 279], CLAUDE_MIN_VERSION));
        assert!(version_at_least([2, 2, 0], CLAUDE_MIN_VERSION));
        assert!(!version_at_least([1, 99, 99], CLAUDE_MIN_VERSION));
    }

    #[test]
    fn plan_credential_outcomes() {
        let logged_out = AuthStatus {
            logged_in: Some(false),
            ..Default::default()
        };
        assert_eq!(
            plan_credential(&logged_out, None, 42),
            Err(RefreshError::Reconnect(CLAUDE_LOGIN_HINT.to_string()))
        );
        let missing = AuthStatus::default();
        assert!(matches!(
            plan_credential(&missing, None, 42),
            Err(RefreshError::Reconnect(_))
        ));
        for metered in [
            AuthStatus {
                logged_in: Some(true),
                auth_method: Some("api_key".into()),
                ..Default::default()
            },
            AuthStatus {
                logged_in: Some(true),
                auth_method: Some("third_party".into()),
                ..Default::default()
            },
            AuthStatus {
                logged_in: Some(true),
                api_provider: Some("bedrock".into()),
                ..Default::default()
            },
        ] {
            assert_eq!(
                plan_credential(&metered, None, 42),
                Err(RefreshError::Unavailable(
                    CLAUDE_METERED_MESSAGE.to_string()
                ))
            );
        }
        // identity fallback 'claude-code': sha256 first 32 hex chars (known vector)
        let plain = AuthStatus {
            logged_in: Some(true),
            ..Default::default()
        };
        let cred = plan_credential(&plain, None, 42).unwrap();
        assert_eq!(cred["accountId"], "28e174396028f226b3bead259d197492");
        assert_eq!(cred["checkedAt"], 42);
        assert!(cred.get("email").is_none());
        assert!(cred.get("plan").is_none());
        assert!(cred.get("configDir").is_none());
        // full status: email identity, plan + configDir present
        let full = AuthStatus {
            logged_in: Some(true),
            api_provider: Some("firstParty".into()),
            email: Some("user@example.com".into()),
            subscription_type: Some("max".into()),
            ..Default::default()
        };
        let cred = plan_credential(&full, Some("/tmp/cfg"), 7).unwrap();
        assert_eq!(cred["email"], "user@example.com");
        assert_eq!(cred["plan"], "max");
        assert_eq!(cred["configDir"], "/tmp/cfg");
        assert_eq!(cred["checkedAt"], 7);
    }

    #[test]
    fn auth_status_parse_caps() {
        assert!(parse_auth_status_value(&json!("not-object")).is_none());
        assert!(parse_auth_status_value(&json!({"loggedIn": "yes"})).is_none());
        assert!(parse_auth_status_value(&json!({"email": "x".repeat(321)})).is_none());
        assert!(parse_auth_status_value(&json!({"orgId": "x".repeat(201)})).is_none());
        assert!(parse_auth_status_value(&json!({"subscriptionType": "x".repeat(101)})).is_none());
        let ok = parse_auth_status_value(&json!({
            "loggedIn": true, "email": "  a@b.co ", "unknown": 123,
        }))
        .unwrap();
        assert_eq!(ok.logged_in, Some(true));
        assert_eq!(ok.email.as_deref(), Some("a@b.co"));
    }

    #[test]
    fn claude_credential_parse_caps() {
        let base = json!({
            "type": "claude_cli", "accountId": "abc123",
            "email": "a@b.co", "plan": "max", "checkedAt": 123,
        });
        let parsed = parse_claude_cli_credential(&base).unwrap();
        assert_eq!(parsed.account_id, "abc123");
        assert_eq!(parsed.checked_at_ms, Some(123));
        let mut v = base.clone();
        v["accountId"] = json!("x".repeat(1_001));
        assert!(parse_claude_cli_credential(&v).is_err());
        v = base.clone();
        v["checkedAt"] = json!(1.5);
        assert!(parse_claude_cli_credential(&v).is_err());
        v = base.clone();
        v["email"] = json!("x".repeat(321));
        assert!(parse_claude_cli_credential(&v).is_err());
        assert_eq!(
            claude_config_dir_from(&json!({"type":"claude_cli","configDir":"/x"})),
            Some("/x".to_string())
        );
        assert_eq!(claude_config_dir_from(&base), None);
    }

    #[cfg(unix)]
    fn write_fake_claude(dir: &Path, version: &str, status_json: &str, login_log: &str) -> PathBuf {
        use std::os::unix::fs::PermissionsExt;
        std::fs::create_dir_all(dir).unwrap();
        let script = format!(
            "#!/bin/sh\nif [ \"$1\" = \"--version\" ]; then echo \"{version}\"; exit 0; fi\nif [ \"$1\" = \"auth\" ] && [ \"$2\" = \"status\" ]; then echo '{status_json}'; exit 0; fi\nif [ \"$1\" = \"auth\" ] && [ \"$2\" = \"login\" ]; then echo \"{login_log}\"; exit 1; fi\nexit 1\n"
        );
        let path = dir.join("claude");
        std::fs::write(&path, script).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
        path
    }

    #[cfg(unix)]
    fn temp_test_dir(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "nod-model-oauth-{tag}-{}-{}",
            std::process::id(),
            &random_token()[..10]
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[cfg(unix)]
    #[test]
    fn resolve_override_has_no_fallback() {
        let dir = temp_test_dir("resolve");
        let good = write_fake_claude(&dir, "2.1.300", "{}", "");
        // override set but nonexistent -> None, even though PATH has a valid claude
        let env: StdHashMap<&str, String> = StdHashMap::from([
            ("NOD_CLAUDE_PATH", "/nonexistent/claude".to_string()),
            ("PATH", dir.to_string_lossy().into_owned()),
        ]);
        assert_eq!(resolve_claude_cli_from(&|k| env.get(k).cloned()), None);
        // override pointing at a valid binary wins outright
        let env2: StdHashMap<&str, String> =
            StdHashMap::from([("NOD_CLAUDE_PATH", good.to_string_lossy().into_owned())]);
        assert_eq!(
            resolve_claude_cli_from(&|k| env2.get(k).cloned()),
            Some(good.clone())
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn resolve_finds_version_manager_installs() {
        use std::os::unix::fs::PermissionsExt;
        let home = temp_test_dir("resolve-nvm");
        let write = |relative: &str, version: &str| {
            let path = home.join(relative);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(
                &path,
                format!("#!/bin/sh\necho \"{version} (Claude Code)\"\n"),
            )
            .unwrap();
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
            path
        };
        // Upstream 274b929d fixture: an outdated newer nvm install and
        // a current older one; resolution must skip the outdated one.
        write(".nvm/versions/node/v22.4.0/bin/claude", "2.1.0");
        let current = write(".nvm/versions/node/v20.11.1/bin/claude", "2.1.300");
        let env: StdHashMap<&str, String> = StdHashMap::from([
            ("HOME", home.to_string_lossy().into_owned()),
            ("PATH", home.join("empty").to_string_lossy().into_owned()),
        ]);
        assert_eq!(
            resolve_claude_cli_from(&|k| env.get(k).cloned()),
            Some(current)
        );
        // An earlier-prefix install (`.local/bin`) still wins.
        let shell = write(".local/bin/claude", "2.1.300");
        assert_eq!(
            resolve_claude_cli_from(&|k| env.get(k).cloned()),
            Some(shell)
        );
        let _ = std::fs::remove_dir_all(&home);
    }

    #[cfg(unix)]
    #[test]
    fn resolve_finds_custom_nvm_dir() {
        // 4a733329: `NVM_DIR` outside `$HOME` resolves via the
        // env-managed prefixes, ahead of home guesses.
        use std::os::unix::fs::PermissionsExt;
        let home = temp_test_dir("resolve-custom-nvm");
        let custom_nvm = home.join("custom-nvm");
        let custom_bin = custom_nvm.join("versions/node/v22.5.0/bin");
        std::fs::create_dir_all(&custom_bin).unwrap();
        let custom_cli = custom_bin.join("claude");
        std::fs::write(&custom_cli, "#!/bin/sh\necho \"2.1.301 (Claude Code)\"\n").unwrap();
        std::fs::set_permissions(&custom_cli, std::fs::Permissions::from_mode(0o755)).unwrap();
        let env: StdHashMap<&str, String> = StdHashMap::from([
            ("HOME", home.join("other").to_string_lossy().into_owned()),
            ("NVM_DIR", custom_nvm.to_string_lossy().into_owned()),
            ("PATH", home.join("empty").to_string_lossy().into_owned()),
        ]);
        assert_eq!(
            resolve_claude_cli_from(&|k| env.get(k).cloned()),
            Some(custom_cli)
        );
        let _ = std::fs::remove_dir_all(&home);
    }

    #[cfg(unix)]
    #[test]
    fn node_shebang_names_versioned_node() {
        // 4a733329 `nodeShebang`: versioned node tokens unwrap too.
        assert!(shebang_names_node("#!/usr/bin/env node"));
        assert!(shebang_names_node("#!/opt/homebrew/bin/nodejs"));
        assert!(shebang_names_node("#!/usr/local/bin/node20"));
        assert!(shebang_names_node("#!/usr/bin/env -S node20.11"));
        assert!(!shebang_names_node("#!/bin/sh"));
        assert!(!shebang_names_node("#!/usr/bin/anode"));
        assert!(!shebang_names_node("#!/usr/bin/node20js"));
    }

    #[cfg(unix)]
    #[test]
    fn node_shebang_runs_via_sibling_node() {
        use std::os::unix::fs::PermissionsExt;
        let dir = temp_test_dir("resolve-node");
        let bin = dir.join(".nvm/versions/node/v20.11.1/bin");
        std::fs::create_dir_all(&bin).unwrap();
        let script = bin.join("claude");
        std::fs::write(
            &script,
            "#!/usr/bin/env node\nconsole.log('2.1.300 (Claude Code)');\n",
        )
        .unwrap();
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
        // Fake sibling node: `<script> --version` prints the version.
        let node = bin.join("node");
        std::fs::write(
            &node,
            "#!/bin/sh\nif [ \"$2\" = \"--version\" ]; then echo \"2.1.300 (Claude Code)\"; exit 0; fi\nexit 1\n",
        )
        .unwrap();
        std::fs::set_permissions(&node, std::fs::Permissions::from_mode(0o755)).unwrap();
        let cmd = invocation_command(&script);
        assert_eq!(cmd.get_program(), node.as_os_str());
        assert_eq!(cmd.get_args().collect::<Vec<_>>(), vec![script.as_os_str()]);
        assert_eq!(cli_version(&script), Some([2, 1, 300]));
        // A shell-shebang script runs directly.
        let shell = bin.join("claude-sh");
        std::fs::write(&shell, "#!/bin/sh\necho hi\n").unwrap();
        std::fs::set_permissions(&shell, std::fs::Permissions::from_mode(0o755)).unwrap();
        assert_eq!(invocation_command(&shell).get_program(), shell.as_os_str());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn fake_cli_status_precheck_and_refresh() {
        let dir = temp_test_dir("status");
        let cli = write_fake_claude(
            &dir,
            "2.1.300",
            r#"{"loggedIn":true,"email":"user@example.com","subscriptionType":"max"}"#,
            "",
        );
        let status = read_auth_status(&cli, None).await.unwrap();
        assert_eq!(status.logged_in, Some(true));
        let cred = claude_precheck(&cli, None).await.unwrap();
        assert_eq!(cred["email"], "user@example.com");
        assert_eq!(cred["plan"], "max");
        // refresh with matching stored credential succeeds
        let next = claude_refresh_with(&cred, &cli).await.unwrap();
        assert_eq!(next["accountId"], cred["accountId"]);
        // drift: stored account differs -> Reconnect(account changed)
        let mut drifted = cred.clone();
        drifted["accountId"] = json!("00000000000000000000000000000000");
        assert_eq!(
            claude_refresh_with(&drifted, &cli).await,
            Err(RefreshError::Reconnect(CLAUDE_ACCOUNT_CHANGED.to_string()))
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn fake_cli_login_failure_tail_and_version_gate() {
        let dir = temp_test_dir("login");
        // logged-out status + login prints a tail and exits 1
        let cli = write_fake_claude(
            &dir,
            "2.1.300",
            r#"{"loggedIn":false}"#,
            "nope, failed to sign in",
        );
        let err = claude_login(&cli, None, &CancellationToken::new())
            .await
            .unwrap_err();
        // Readable-but-logged-out status surfaces the login hint
        // (upstream planCredential throw), not the did-not-finish tail.
        assert_eq!(err, OAuthError::Message(CLAUDE_LOGIN_HINT.to_string()));
        // too-old version rejected at sign-in
        let old = write_fake_claude(&dir.join("old"), "2.1.279", r#"{"loggedIn":false}"#, "x");
        let err = claude_login(&old, None, &CancellationToken::new())
            .await
            .unwrap_err();
        assert_eq!(
            err,
            OAuthError::Message(
                "Claude Code 2.1.279 is too old. Run `claude update`, then connect again."
                    .to_string()
            )
        );
        // unparseable version slips through to the login attempt
        let weird = write_fake_claude(
            &dir.join("weird"),
            "hello",
            r#"{"loggedIn":false}"#,
            "tail here",
        );
        let err = claude_login(&weird, None, &CancellationToken::new())
            .await
            .unwrap_err();
        assert_eq!(err, OAuthError::Message(CLAUDE_LOGIN_HINT.to_string()));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn picker_parse_and_filter_rules() {
        let picked = parse_claude_picker_models(&json!([
            { "value": "sonnet", "resolvedModel": "claude-sonnet-4-5", "displayName": "Sonnet" },
            { "value": "opus" },
        ]))
        .unwrap();
        assert_eq!(
            picked[0].resolved_model.as_deref(),
            Some("claude-sonnet-4-5")
        );
        assert_eq!(picked[1].resolved_model, None);
        // One invalid entry invalidates the whole list.
        assert!(parse_claude_picker_models(&json!([{ "value": "ok" }, { "value": "" }])).is_none());
        assert!(
            parse_claude_picker_models(&json!([{ "value": "ok", "resolvedModel": "" }])).is_none()
        );
        assert!(parse_claude_picker_models(&json!("nope")).is_none());
        // Line extraction.
        let line = json!({
            "type": "control_response",
            "response": { "response": { "models": [{ "value": "haiku" }] } },
        })
        .to_string();
        assert_eq!(picker_response_models(&line).unwrap()[0].value, "haiku");
        assert!(picker_response_models("not json").is_none());
        assert!(picker_response_models("{\"type\":\"system\"}").is_none());
        // Filter: value and resolvedModel both match; empty picker
        // or no match falls back to all local (upstream rule).
        let local: Vec<String> = ["claude-sonnet-4-5", "claude-opus-4-1", "other"]
            .iter()
            .map(|s| s.to_string())
            .collect();
        assert_eq!(
            filter_claude_picker_models(&local, Some(&picked)),
            vec!["claude-sonnet-4-5".to_string()]
        );
        assert_eq!(filter_claude_picker_models(&local, None), local);
        assert_eq!(filter_claude_picker_models(&local, Some(&[])), local);
        let unmatched = vec![ClaudePickerModel {
            value: "nope".to_string(),
            resolved_model: None,
            display_name: None,
        }];
        assert_eq!(filter_claude_picker_models(&local, Some(&unmatched)), local);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn picker_models_over_fake_cli_and_timeout() {
        use std::os::unix::fs::PermissionsExt;
        let dir = std::env::temp_dir().join(format!(
            "nod-picker-test-{}-{}",
            std::process::id(),
            system_now_ms()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let script = dir.join("claude");
        let capture = dir.join("captured.txt");
        let body = format!(
            "#!/bin/sh\nread line\nprintf '%s' \"$line\" > \"{}\"\necho 'garbage line'\necho '{{\"type\":\"control_response\",\"response\":{{\"response\":{{\"models\":[{{\"value\":\"sonnet\",\"resolvedModel\":\"claude-sonnet-4-5\"}}]}}}}}}'\n",
            capture.display()
        );
        std::fs::write(&script, body).unwrap();
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
        let picked = claude_picker_models(&script, None).await.unwrap();
        assert_eq!(picked.len(), 1);
        assert_eq!(picked[0].value, "sonnet");
        let sent = std::fs::read_to_string(&capture).unwrap();
        assert!(sent.contains("\"request_id\":\"nod-picker\""), "{sent}");
        assert!(sent.contains("\"subtype\":\"initialize\""), "{sent}");
        // No control_response within the (test-shortened) timeout.
        let silent = dir.join("claude-silent");
        std::fs::write(&silent, "#!/bin/sh\nread line\nsleep 5\n").unwrap();
        std::fs::set_permissions(&silent, std::fs::Permissions::from_mode(0o755)).unwrap();
        let none = picker_models_inner(&silent, None, std::time::Duration::from_millis(300)).await;
        assert!(none.is_none());
        // Missing binary yields None, never an error.
        assert!(
            claude_picker_models(&dir.join("absent"), None)
                .await
                .is_none()
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}
