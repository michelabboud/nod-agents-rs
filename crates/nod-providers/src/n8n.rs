//! n8n webhook providers (ports of upstream
//! `src/providers/n8n/{feedback,traces,onboarding-email}.ts`):
//! feedback delivery with receipt validation, Langfuse-shaped
//! trace delivery, and the onboarding updates-email submission.
//! All endpoints require HTTPS without credentials, queries or
//! fragments, exactly as upstream validates them.

use serde_json::{Map, Value, json};
use std::time::Duration;
use url::Url;

#[derive(Debug, Clone)]
pub struct N8nConfigError {
    pub message: String,
    pub code: &'static str,
}

impl std::fmt::Display for N8nConfigError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} ({})", self.message, self.code)
    }
}

impl std::error::Error for N8nConfigError {}

fn client(timeout_secs: u64) -> reqwest::Client {
    reqwest::Client::builder()
        .timeout(Duration::from_secs(timeout_secs))
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap_or_default()
}

/// Plain HTTPS endpoint validation shared by the trace and
/// onboarding-email providers.
fn https_endpoint(raw: &str, message: &str) -> Result<Url, N8nConfigError> {
    let invalid = || N8nConfigError {
        message: message.to_string(),
        code: "N8N_URL_INVALID",
    };
    let url = Url::parse(raw).map_err(|_| invalid())?;
    if url.scheme() != "https"
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(invalid());
    }
    Ok(url)
}

fn percent_decodes(pathname: &str) -> bool {
    let bytes = pathname.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            if i + 2 >= bytes.len()
                || !bytes[i + 1].is_ascii_hexdigit()
                || !bytes[i + 2].is_ascii_hexdigit()
            {
                return false;
            }
            i += 3;
        } else {
            i += 1;
        }
    }
    true
}

/// Port of the feedback URL validator: HTTPS only, no credentials,
/// queries, fragments, backslashes, control/space characters,
/// encoded separators, or dot segments.
fn feedback_url(value: &str) -> Result<Url, N8nConfigError> {
    let invalid = || N8nConfigError {
        message: "Feedback URLs must use HTTPS without credentials, queries or fragments."
            .to_string(),
        code: "FEEDBACK_URL_INVALID",
    };
    let lower = value.to_ascii_lowercase();
    let has_bad_encoded = ["%2f", "%5c", "%2e", "%25"]
        .iter()
        .any(|needle| lower.contains(needle));
    let has_dot_segment = value
        .split('/')
        .any(|segment| segment == "." || segment == "..");
    let bad_chars = value
        .chars()
        .any(|c| c == '\\' || (c as u32) <= 0x20 || (c as u32) == 0x7f || c == '?' || c == '#');
    let authority_has_at = value
        .strip_prefix("https://")
        .or_else(|| {
            value
                .to_ascii_lowercase()
                .strip_prefix("https://")
                .map(|_| &value[8..])
        })
        .is_some_and(|rest| {
            rest.split('/')
                .next()
                .is_some_and(|host| host.contains('@'))
        });
    if !lower.starts_with("https://")
        || bad_chars
        || has_bad_encoded
        || has_dot_segment
        || authority_has_at
    {
        return Err(invalid());
    }
    let url = Url::parse(value).map_err(|_| invalid())?;
    if url.scheme() != "https"
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
        || !percent_decodes(url.path())
    {
        return Err(invalid());
    }
    Ok(url)
}

/// Feedback receipt returned to callers (upstream
/// `FeedbackReceipt` JSON shape).
pub struct N8nFeedback {
    http: reqwest::Client,
    endpoint: Option<Url>,
    token: Option<String>,
    receipt_prefix: Option<Url>,
    recipient: Option<String>,
}

impl N8nFeedback {
    pub fn new(
        enabled: bool,
        url: Option<&str>,
        token: Option<String>,
        receipt_url_prefix: Option<&str>,
        recipient: Option<String>,
    ) -> Result<Self, N8nConfigError> {
        let endpoint = match (enabled, url) {
            (true, Some(raw)) => Some(feedback_url(raw)?),
            _ => None,
        };
        let receipt_prefix = match (&endpoint, receipt_url_prefix) {
            (Some(_), Some(raw)) => Some(feedback_url(raw)?),
            _ => None,
        };
        if let Some(prefix) = &receipt_prefix
            && (prefix.path() == "/" || !prefix.path().ends_with('/'))
        {
            return Err(N8nConfigError {
                message: "The feedback receipt prefix must name an issue collection ending in /."
                    .to_string(),
                code: "FEEDBACK_RECEIPT_PREFIX_INVALID",
            });
        }
        let recipient = match (&endpoint, &recipient) {
            (Some(_), Some(name)) => Some(name.clone()),
            (Some(url), None) => url.host_str().map(str::to_string),
            _ => None,
        };
        Ok(Self {
            http: client(80),
            endpoint,
            token,
            receipt_prefix,
            recipient,
        })
    }

    pub fn configured(&self) -> bool {
        self.endpoint.is_some()
    }

    pub fn recipient(&self) -> Option<&str> {
        self.recipient.as_deref()
    }

    pub async fn submit(&self, envelope: &Value) -> Value {
        self.send(envelope).await
    }

    pub async fn status(&self, submission_id: &str, payload_hash: &str) -> Value {
        self.send(&json!({
            "action": "status",
            "submissionId": submission_id,
            "payloadHash": payload_hash,
        }))
        .await
    }

    async fn send(&self, input: &Value) -> Value {
        let submission_id = input
            .get("submissionId")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let is_status = input.get("action").and_then(Value::as_str) == Some("status");
        let mut unknown = json!({ "submissionId": submission_id, "status": "unknown" });
        let Some(endpoint) = &self.endpoint else {
            return json!({ "submissionId": submission_id, "status": "rejected" });
        };
        let mut request = self
            .http
            .post(endpoint.as_str())
            .header("content-type", "application/json")
            .json(input);
        if let Some(token) = &self.token {
            request = request.header("x-nod-feedback-token", token);
        }
        let response = match request.send().await {
            Ok(response) => response,
            Err(_) => return unknown,
        };
        let status = response.status().as_u16();
        if (100..=599).contains(&status) {
            unknown["httpStatus"] = json!(status);
        }
        if status == 429 && !is_status {
            return json!({
                "submissionId": submission_id,
                "status": "rejected",
                "message": "Please try again in a minute.",
                "reason": "rate_limited",
                "httpStatus": status,
            });
        }
        let ok = (200..300).contains(&status);
        if !ok && status != 400 {
            return unknown;
        }
        let mut body: Vec<u8> = Vec::new();
        let mut response = response;
        loop {
            match response.chunk().await {
                Ok(Some(chunk)) => {
                    body.extend_from_slice(&chunk);
                    if body.len() > 8192 {
                        return unknown;
                    }
                }
                Ok(None) => break,
                Err(_) => return unknown,
            }
        }
        let Ok(receipt) = serde_json::from_slice::<Value>(&body) else {
            return unknown;
        };
        if receipt.get("submissionId").and_then(Value::as_str) != Some(submission_id.as_str()) {
            return unknown;
        }
        let receipt_status = receipt.get("status").and_then(Value::as_str).unwrap_or("");
        if (!ok && receipt_status != "rejected")
            || !matches!(
                receipt_status,
                "submitted" | "partial" | "unknown" | "rejected"
            )
        {
            return unknown;
        }
        let mut issue_url: Option<String> = None;
        if let Some(raw_issue) = receipt.get("issueUrl") {
            let Ok(url) = feedback_url(raw_issue.as_str().unwrap_or_default()) else {
                return unknown;
            };
            let accepted = match &self.receipt_prefix {
                Some(prefix) => {
                    url.origin() == prefix.origin()
                        && url.path().starts_with(prefix.path())
                        && url.path().len() > prefix.path().len()
                }
                None => {
                    url.origin().ascii_serialization() == "https://linear.app"
                        && linear_issue_path(url.path())
                }
            };
            if !accepted {
                return unknown;
            }
            issue_url = Some(url.to_string());
        }
        if matches!(receipt_status, "submitted" | "partial") && issue_url.is_none() {
            return unknown;
        }
        let mut result = json!({
            "submissionId": submission_id,
            "status": receipt_status,
        });
        if let Some(http_status) = unknown.get("httpStatus") {
            result["httpStatus"] = http_status.clone();
        }
        if let Some(issue_url) = issue_url {
            result["issueUrl"] = json!(issue_url);
        }
        if let Some(message) = receipt
            .get("message")
            .and_then(Value::as_str)
            .filter(|message| message.chars().count() <= 1000)
        {
            let trimmed = message.trim();
            if !trimmed.is_empty() {
                result["message"] = json!(trimmed);
            }
        }
        result
    }
}

fn linear_issue_path(path: &str) -> bool {
    // ^/n8n/issue/LAB-\d+(?:/[^\s]*)?$
    let Some(rest) = path.strip_prefix("/n8n/issue/LAB-") else {
        return false;
    };
    let digits: usize = rest.bytes().take_while(|b| b.is_ascii_digit()).count();
    digits > 0
        && (digits == rest.len()
            || (rest.as_bytes()[digits] == b'/'
                && !rest[digits..].chars().any(char::is_whitespace)))
}

/// One model trace for delivery (upstream `ModelTrace`).
#[derive(Debug, Clone)]
pub struct TraceRecord {
    pub id: String,
    pub name: String,
    pub provider: String,
    pub started_at: String,
    pub ended_at: String,
    pub messages: Value,
    pub tools: Vec<String>,
    pub output: Value,
    pub usage: TraceUsage,
    pub error: Option<String>,
    pub metadata: Map<String, Value>,
}

#[derive(Debug, Clone, Default)]
pub struct TraceUsage {
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub total_tokens: u64,
    pub cache_read_tokens: u64,
    pub cache_write_tokens: u64,
    pub cost_usd: Option<f64>,
}

/// n8n trace delivery (upstream `createN8nTraces`): undefined
/// unless both URL and token are configured.
pub struct N8nTraces {
    http: reqwest::Client,
    endpoint: Url,
    token: String,
}

impl N8nTraces {
    pub fn new(url: Option<&str>, token: Option<&str>) -> Result<Option<Self>, N8nConfigError> {
        let (Some(url), Some(token)) = (url, token) else {
            return Ok(None);
        };
        let endpoint = https_endpoint(
            url,
            "The traces URL must use HTTPS without credentials, queries or fragments.",
        )?;
        Ok(Some(Self {
            http: client(30),
            endpoint,
            token: token.to_string(),
        }))
    }

    pub async fn deliver(&self, trace: &TraceRecord) -> Result<(), String> {
        let mut run = json!({
            "id": trace.id,
            "name": trace.name,
            "provider": trace.provider,
            "start_time": trace.started_at,
            "end_time": trace.ended_at,
            "inputs": { "messages": trace.messages, "tools": trace.tools },
            "outputs": trace.output,
            "usage": {
                "input_tokens": trace.usage.input_tokens,
                "output_tokens": trace.usage.output_tokens,
                "total_tokens": trace.usage.total_tokens,
                "input_token_details": {
                    "cache_read": trace.usage.cache_read_tokens,
                    "cache_creation": trace.usage.cache_write_tokens,
                },
            },
            "metadata": Value::Object(trace.metadata.clone()),
        });
        if let Some(error) = &trace.error {
            run["error"] = json!(error);
        }
        if let Some(cost) = trace.usage.cost_usd {
            run["usage"]["total_cost"] = json!(cost);
        }
        let body = json!({ "version": 1, "run": run }).to_string();
        if body.len() > 8 * 1024 * 1024 {
            return Ok(());
        }
        self.http
            .post(self.endpoint.as_str())
            .header("content-type", "application/json")
            .header("x-nod-traces-token", &self.token)
            .body(body)
            .send()
            .await
            .map_err(|error| error.to_string())?;
        Ok(())
    }
}

pub const UPDATES_EMAIL_CONSENT_VERSION: u64 = 2;
pub const UPDATES_EMAIL_CONSENT_TEXT: &str = "I agree that n8n GmbH links my email to my Nod usage data and emails me about Nod and other n8n products.";
pub const UPDATES_EMAIL_PRIVACY_URL: &str = "https://n8n.io/legal/privacy/";

/// Onboarding updates-email delivery (upstream
/// `createN8nOnboardingEmail`).
pub struct N8nOnboardingEmail {
    http: reqwest::Client,
    endpoint: Option<Url>,
}

impl N8nOnboardingEmail {
    pub fn new(url: Option<&str>) -> Result<Self, N8nConfigError> {
        let endpoint = match url {
            Some(raw) => Some(https_endpoint(
                raw,
                "The onboarding email URL must use HTTPS without credentials or parameters.",
            )?),
            None => None,
        };
        Ok(Self {
            http: client(35),
            endpoint,
        })
    }

    pub fn configured(&self) -> bool {
        self.endpoint.is_some()
    }

    pub async fn submit(
        &self,
        email: &str,
        profile: Option<&Value>,
        cancelled: &(dyn Fn() -> bool + Send + Sync),
    ) -> bool {
        let Some(endpoint) = &self.endpoint else {
            return false;
        };
        if cancelled() {
            return false;
        }
        let mut body = json!({
            "version": 1,
            "email": email,
            "consent": true,
            "consent_version": UPDATES_EMAIL_CONSENT_VERSION,
            "consent_text": UPDATES_EMAIL_CONSENT_TEXT,
            "consent_privacy_url": UPDATES_EMAIL_PRIVACY_URL,
        });
        if let Some(profile) = profile {
            let pick = |field: &str| profile.get(field).cloned().unwrap_or(Value::Null);
            body["profile"] = json!({
                "onboarding_profile_completed": pick("onboarding_profile_completed"),
                "onboarding_scope": pick("onboarding_scope"),
                "onboarding_roles": pick("onboarding_roles"),
                "onboarding_who_for": pick("onboarding_who_for"),
                "onboarding_company_size": pick("onboarding_company_size"),
                "onboarding_jobs": pick("onboarding_jobs"),
            });
        }
        let Ok(response) = self
            .http
            .post(endpoint.as_str())
            .header("content-type", "application/json")
            .json(&body)
            .send()
            .await
        else {
            return false;
        };
        if response.status().as_u16() != 200 {
            return false;
        }
        let mut response = response;
        let mut bytes: Vec<u8> = Vec::new();
        loop {
            match response.chunk().await {
                Ok(Some(chunk)) => {
                    bytes.extend_from_slice(&chunk);
                    if bytes.len() > 1024 || cancelled() {
                        return false;
                    }
                }
                Ok(None) => break,
                Err(_) => return false,
            }
        }
        serde_json::from_slice::<Value>(&bytes)
            .ok()
            .and_then(|parsed| parsed.get("ok").and_then(Value::as_bool))
            .unwrap_or(false)
            && !cancelled()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn feedback_urls_require_clean_https() {
        assert!(feedback_url("https://hooks.example.com/feedback").is_ok());
        assert!(feedback_url("http://hooks.example.com/feedback").is_err());
        assert!(feedback_url("https://user:pass@hooks.example.com/").is_err());
        assert!(feedback_url("https://hooks.example.com/f?x=1").is_err());
        assert!(feedback_url("https://hooks.example.com/f#frag").is_err());
        assert!(feedback_url("https://hooks.example.com/%2e%2e/").is_err());
        assert!(feedback_url("https://hooks.example.com/../etc").is_err());
        assert!(feedback_url("https://hooks.example.com\\evil").is_err());
    }

    #[test]
    fn traces_require_url_and_token() {
        assert!(N8nTraces::new(None, Some("tok")).unwrap().is_none());
        assert!(
            N8nTraces::new(Some("https://x.test/t"), None)
                .unwrap()
                .is_none()
        );
        assert!(
            N8nTraces::new(Some("https://x.test/t"), Some("tok"))
                .unwrap()
                .is_some()
        );
        assert!(N8nTraces::new(Some("http://x.test/t"), Some("tok")).is_err());
    }

    #[test]
    fn linear_issue_paths_match_upstream() {
        assert!(linear_issue_path("/n8n/issue/LAB-123"));
        assert!(linear_issue_path("/n8n/issue/LAB-123/comment"));
        assert!(!linear_issue_path("/n8n/issue/LAB-"));
        assert!(!linear_issue_path("/n8n/issue/XYZ-1"));
        assert!(!linear_issue_path("/other/LAB-1"));
    }
}
