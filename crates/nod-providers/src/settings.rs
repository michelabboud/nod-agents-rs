//! Channel setup verifier (port of upstream
//! `src/providers/chat-sdk/settings.ts`): validates bot/account
//! credentials against the Telegram and WhatsApp APIs and
//! registers or removes Telegram webhooks.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use hmac::{Hmac, KeyInit, Mac};
use nod_ports::{
    ChannelProvider, ChannelSetupConfiguration, ChannelSetupFailure, ChannelSetupSummary,
    ChannelSetupVerifier, SetupFailureReason, valid_telegram_secret,
};
use serde_json::{Value, json};
use sha2::Sha256;
use url::Url;

use crate::model_error::service_error;
use crate::public_web::{AddressResolver, SystemResolver, public_address};
use crate::telegram::{TELEGRAM_UPDATE_TYPES, utf16_len};

type HmacSha256 = Hmac<Sha256>;

const REQUEST_TIMEOUT: Duration = Duration::from_secs(15);

fn invalid_input() -> ChannelSetupFailure {
    ChannelSetupFailure::new(SetupFailureReason::InvalidInput)
}

fn verification_failed() -> ChannelSetupFailure {
    ChannelSetupFailure::new(SetupFailureReason::VerificationFailed)
}

fn verification_failed_details(details: String) -> ChannelSetupFailure {
    ChannelSetupFailure::with_details(SetupFailureReason::VerificationFailed, details)
}

/// Extract the single bot-token-shaped substring from free text
/// (upstream `telegramInput` transform): exactly one match of
/// `(?<![\w:-])\d+:[\w-]+(?![\w:-])`, else empty.
fn extract_bot_token(value: &str) -> String {
    let chars: Vec<char> = value.chars().collect();
    let is_word = |ch: char| ch.is_ascii_alphanumeric() || ch == '_';
    let bad_neighbor = |ch: char| is_word(ch) || ch == ':' || ch == '-';
    let mut matches: Vec<String> = Vec::new();
    let mut index = 0usize;
    while index < chars.len() {
        if chars[index].is_ascii_digit() && (index == 0 || !bad_neighbor(chars[index - 1])) {
            let mut end = index;
            while end < chars.len() && chars[end].is_ascii_digit() {
                end += 1;
            }
            if end < chars.len() && chars[end] == ':' {
                let mut tail = end + 1;
                while tail < chars.len() && (is_word(chars[tail]) || chars[tail] == '-') {
                    tail += 1;
                }
                if tail > end + 1 && (tail >= chars.len() || !bad_neighbor(chars[tail])) {
                    matches.push(chars[index..tail].iter().collect());
                    index = tail;
                    continue;
                }
            }
        }
        index += 1;
    }
    if matches.len() == 1 {
        matches.into_iter().next().unwrap()
    } else {
        String::new()
    }
}

fn parse_bot_token(value: &Value) -> Result<String, ChannelSetupFailure> {
    let raw = value.as_str().ok_or_else(invalid_input)?;
    if utf16_len(raw) > 8192 {
        return Err(invalid_input());
    }
    let token = extract_bot_token(raw);
    let (digits, rest) = token.split_once(':').ok_or_else(invalid_input)?;
    let shape_ok = !digits.is_empty()
        && digits.bytes().all(|byte| byte.is_ascii_digit())
        && !rest.is_empty()
        && rest
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-')
        && utf16_len(&token) <= 512;
    if !shape_ok {
        return Err(invalid_input());
    }
    Ok(token)
}

fn base64url(bytes: &[u8]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut out = String::new();
    for chunk in bytes.chunks(3) {
        let b = [
            chunk[0],
            *chunk.get(1).unwrap_or(&0),
            *chunk.get(2).unwrap_or(&0),
        ];
        out.push(ALPHABET[(b[0] >> 2) as usize] as char);
        out.push(ALPHABET[(((b[0] & 0x03) << 4) | (b[1] >> 4)) as usize] as char);
        if chunk.len() > 1 {
            out.push(ALPHABET[(((b[1] & 0x0f) << 2) | (b[2] >> 6)) as usize] as char);
        }
        if chunk.len() > 2 {
            out.push(ALPHABET[(b[2] & 0x3f) as usize] as char);
        }
    }
    out
}

fn random_secret() -> String {
    let mut bytes = [0u8; 32];
    getrandom::fill(&mut bytes).expect("operating system randomness");
    base64url(&bytes)
}

fn is_ip_literal(hostname: &str) -> bool {
    let stripped = hostname.trim_start_matches('[').trim_end_matches(']');
    stripped.parse::<std::net::IpAddr>().is_ok()
}

/// Upstream `publicWebhook` validation.
fn public_webhook(
    value: &str,
    provider: ChannelProvider,
    expected: Option<&str>,
) -> Result<Url, ChannelSetupFailure> {
    if utf16_len(value) > 2048 {
        return Err(invalid_input());
    }
    let url = Url::parse(value).map_err(|_| invalid_input())?;
    let hostname = url.host_str().unwrap_or("");
    let hostname_without_dot = hostname.trim_end_matches('.');
    let bad_suffix = ["localhost", "local", "internal", "test", "invalid"]
        .iter()
        .any(|suffix| {
            hostname_without_dot == *suffix || hostname_without_dot.ends_with(&format!(".{suffix}"))
        });
    if url.scheme() != "https"
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
        || is_ip_literal(hostname)
        || !hostname_without_dot.contains('.')
        || bad_suffix
    {
        return Err(invalid_input());
    }
    let path_ok = match expected {
        Some(expected_href) => {
            url.to_string() == expected_href && valid_webhook_token_path(url.path(), provider)
        }
        None => url.path() == format!("/api/webhooks/{}", provider.as_str()),
    };
    if !path_ok {
        return Err(invalid_input());
    }
    Ok(url)
}

fn valid_webhook_token_path(path: &str, provider: ChannelProvider) -> bool {
    let Some(token) = path.strip_prefix(&format!("/api/webhooks/{}/", provider.as_str())) else {
        return false;
    };
    (32..=256).contains(&token.len())
        && token
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-')
}

pub struct ChatSdkSetupVerifier {
    http: reqwest::Client,
    expected_webhook: Option<Arc<dyn Fn(ChannelProvider) -> Option<String> + Send + Sync>>,
    webhook_resolver: Arc<dyn AddressResolver>,
}

impl Default for ChatSdkSetupVerifier {
    fn default() -> Self {
        Self::new()
    }
}

impl ChatSdkSetupVerifier {
    pub fn new() -> Self {
        Self {
            http: reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .build()
                .unwrap_or_default(),
            expected_webhook: None,
            webhook_resolver: Arc::new(SystemResolver),
        }
    }

    pub fn with_expected_webhook_url(
        expected: impl Fn(ChannelProvider) -> Option<String> + Send + Sync + 'static,
    ) -> Self {
        Self {
            expected_webhook: Some(Arc::new(expected)),
            ..Self::new()
        }
    }

    async fn endpoint(
        &self,
        value: Option<&str>,
        provider: ChannelProvider,
    ) -> Result<Option<String>, ChannelSetupFailure> {
        let expected = self
            .expected_webhook
            .as_ref()
            .and_then(|expected| expected(provider));
        if let (Some(expected), Some(value)) = (&expected, value) {
            let href = Url::parse(value)
                .map(|url| url.to_string())
                .unwrap_or_default();
            if href != *expected {
                return Err(invalid_input());
            }
        }
        let Some(endpoint) = expected.as_deref().or(value) else {
            return Ok(None);
        };
        let url = public_webhook(endpoint, provider, expected.as_deref())?;
        let host = url.host_str().ok_or_else(invalid_input)?;
        // The channel provider performs delivery independently. Validate
        // every address we see now, and repeat the check before registration.
        let resolution = tokio::time::timeout(
            REQUEST_TIMEOUT,
            public_address(host, self.webhook_resolver.as_ref()),
        )
        .await;
        if !matches!(resolution, Ok(Ok(_))) {
            return Err(ChannelSetupFailure::with_details(
                SetupFailureReason::InvalidInput,
                "The webhook hostname must resolve only to public IP addresses.".to_string(),
            ));
        }
        Ok(Some(url.to_string()))
    }

    fn unreachable_reason(error: &reqwest::Error) -> Option<String> {
        let mut current: Option<&(dyn std::error::Error + 'static)> = Some(error);
        for _ in 0..4 {
            let Some(err) = current else { break };
            if err
                .downcast_ref::<reqwest::Error>()
                .is_some_and(|e| e.is_timeout())
            {
                return Some("timed out after 15 seconds".to_string());
            }
            current = err.source();
        }
        None
    }

    async fn json(
        &self,
        url: &str,
        method: &str,
        body: Option<Value>,
        authorization: Option<&str>,
        secrets: &[String],
    ) -> Result<Value, ChannelSetupFailure> {
        let parsed = Url::parse(url).unwrap_or_else(|_| Url::parse("https://invalid").unwrap());
        let service = if parsed.host_str() == Some("api.telegram.org") {
            let last = parsed
                .path_segments()
                .and_then(|mut segments| segments.next_back())
                .unwrap_or_default();
            format!("Telegram {last}")
        } else {
            "WhatsApp Cloud API".to_string()
        };
        let lost = |error: &reqwest::Error| {
            let reason = Self::unreachable_reason(error);
            let suffix = reason
                .as_ref()
                .map(|reason| format!(": {reason}"))
                .unwrap_or_default();
            verification_failed_details(format!("{service} could not be reached{suffix}."))
        };
        let mut request = match method {
            "POST" => self.http.post(url),
            _ => self.http.get(url),
        }
        .timeout(REQUEST_TIMEOUT);
        if let Some(authorization) = authorization {
            request = request.bearer_auth(authorization);
        }
        if let Some(body) = &body {
            request = request.json(body);
        }
        let response = request.send().await.map_err(|error| lost(&error))?;
        let status = response.status();
        let status_code = status.as_u16();
        let status_text = status_text(status_code, status.as_str());
        let content_type = response
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .unwrap_or("")
            .split(';')
            .next()
            .unwrap_or("")
            .trim()
            .to_ascii_lowercase();
        let json_body = if content_type.ends_with("json") || content_type.contains("+json") {
            response.json::<Value>().await.ok()
        } else {
            None
        };
        let secret_refs: Vec<&str> = secrets.iter().map(String::as_str).collect();
        if status.is_success()
            && let Some(body_value) = &json_body
            && body_value.get("ok") != Some(&Value::Bool(false))
            && body_value.get("error").is_none()
            && body_value.is_object()
        {
            return Ok(body_value.clone());
        }
        let info = service_error(
            &service,
            status_code,
            &status_text,
            json_body.as_ref(),
            &secret_refs,
            &[
                "message",
                "description",
                "type",
                "code",
                "error_code",
                "status",
                "param",
            ],
        );
        Err(verification_failed_details(info.message))
    }
}

fn status_text(code: u16, fallback: &str) -> String {
    // reqwest's StatusCode canonical reason phrase.
    reqwest::StatusCode::from_u16(code)
        .ok()
        .and_then(|status| status.canonical_reason())
        .unwrap_or(fallback)
        .to_string()
}

fn strict_input(
    value: &Value,
    allowed: &[&str],
    required: &[&str],
) -> Result<(), ChannelSetupFailure> {
    let map = value.as_object().ok_or_else(invalid_input)?;
    if map.keys().any(|key| !allowed.contains(&key.as_str()))
        || required.iter().any(|key| !map.contains_key(*key))
    {
        return Err(invalid_input());
    }
    Ok(())
}

fn optional_url(value: &Value) -> Result<Option<String>, ChannelSetupFailure> {
    match value.get("webhookUrl") {
        None | Some(Value::Null) => Ok(None),
        Some(item) => {
            let text = item.as_str().ok_or_else(invalid_input)?;
            if utf16_len(text) > 2048 {
                return Err(invalid_input());
            }
            // zod `z.url()` validity, checked properly by
            // `public_webhook` afterwards.
            Url::parse(text).map_err(|_| invalid_input())?;
            Ok(Some(text.to_string()))
        }
    }
}

impl ChatSdkSetupVerifier {
    async fn verify_telegram(
        &self,
        input: &Value,
    ) -> Result<ChannelSetupConfiguration, ChannelSetupFailure> {
        strict_input(input, &["botToken", "webhookUrl"], &["botToken"])?;
        let token = parse_bot_token(input.get("botToken").ok_or_else(invalid_input)?)?;
        let webhook_url = optional_url(input)?;
        let webhook_endpoint = self
            .endpoint(webhook_url.as_deref(), ChannelProvider::Telegram)
            .await?;
        let base = format!("https://api.telegram.org/bot{token}");
        let secrets = [token.clone(), webhook_url.unwrap_or_default()];
        let me = self
            .json(&format!("{base}/getMe"), "GET", None, None, &secrets)
            .await?;
        let result = me.get("result").cloned().unwrap_or(Value::Null);
        let account_id = result
            .get("id")
            .and_then(|value| value.as_i64())
            .filter(|id| *id > 0);
        let first_name = result
            .get("first_name")
            .and_then(Value::as_str)
            .filter(|text| utf16_len(text) <= 200)
            .map(str::to_string);
        let username = result
            .get("username")
            .and_then(Value::as_str)
            .filter(|text| utf16_len(text) <= 100)
            .map(str::to_string);
        let (Some(account_id), Some(first_name), Some(username)) =
            (account_id, first_name, username)
        else {
            return Err(verification_failed());
        };
        if result.get("is_bot") != Some(&Value::Bool(true))
            || me.get("ok") != Some(&Value::Bool(true))
            || account_id.to_string() != token.split(':').next().unwrap_or_default()
        {
            return Err(verification_failed());
        }
        let existing = self
            .json(
                &format!("{base}/getWebhookInfo"),
                "GET",
                None,
                None,
                &secrets,
            )
            .await?;
        let existing_url = existing
            .pointer("/result/url")
            .and_then(Value::as_str)
            .map(str::to_string);
        let Some(existing_url) = existing_url else {
            return Err(verification_failed());
        };
        if existing.get("ok") != Some(&Value::Bool(true)) {
            return Err(verification_failed());
        }
        if webhook_endpoint.is_none() && !existing_url.is_empty() {
            return Err(ChannelSetupFailure::new(
                SetupFailureReason::ExistingWebhook,
            ));
        }
        let secret = random_secret();
        let mode = if webhook_endpoint.is_some() {
            "webhook"
        } else {
            "polling"
        };
        let mut environment = BTreeMap::new();
        environment.insert("TELEGRAM_ENABLED".to_string(), "true".to_string());
        environment.insert("TELEGRAM_BOT_TOKEN".to_string(), token);
        environment.insert("TELEGRAM_ALLOWED_USER_ID".to_string(), String::new());
        environment.insert("TELEGRAM_WEBHOOK_SECRET_TOKEN".to_string(), secret);
        environment.insert("TELEGRAM_MODE".to_string(), mode.to_string());
        let mut summary = ChannelSetupSummary::new(ChannelProvider::Telegram, true);
        summary.account_name = Some(first_name);
        summary.account_handle = Some(format!("@{username}"));
        summary.mode = Some(mode.to_string());
        if let Some(endpoint) = webhook_endpoint {
            summary.webhook_status = Some("registration_pending".to_string());
            summary.webhook_url = Some(endpoint);
        }
        Ok(ChannelSetupConfiguration {
            environment,
            summary,
        })
    }

    async fn verify_whatsapp(
        &self,
        input: &Value,
    ) -> Result<ChannelSetupConfiguration, ChannelSetupFailure> {
        // Linked-device setup carries no credentials.
        let linked = input.as_object().is_some_and(|map| {
            map.len() == 2
                && map.get("mode") == Some(&json!("linked"))
                && map.get("policyConfirmed") == Some(&Value::Bool(true))
        });
        if linked {
            let mut environment = BTreeMap::new();
            environment.insert("WHATSAPP_ENABLED".to_string(), "true".to_string());
            environment.insert("WHATSAPP_MODE".to_string(), "linked".to_string());
            environment.insert("WHATSAPP_POLICY_CONFIRMED".to_string(), "true".to_string());
            let mut summary = ChannelSetupSummary::new(ChannelProvider::Whatsapp, true);
            summary.mode = Some("linked".to_string());
            return Ok(ChannelSetupConfiguration {
                environment,
                summary,
            });
        }
        strict_input(
            input,
            &[
                "accessToken",
                "appSecret",
                "phoneNumberId",
                "allowedNumber",
                "verifyToken",
                "webhookUrl",
                "policyConfirmed",
            ],
            &[
                "accessToken",
                "appSecret",
                "phoneNumberId",
                "allowedNumber",
                "verifyToken",
                "policyConfirmed",
            ],
        )?;
        let trimmed = |key: &str| -> Result<String, ChannelSetupFailure> {
            let text = input
                .get(key)
                .and_then(Value::as_str)
                .ok_or_else(invalid_input)?;
            Ok(text.trim().to_string())
        };
        let access_token = trimmed("accessToken")?;
        if !(10..=4096).contains(&utf16_len(&access_token)) {
            return Err(invalid_input());
        }
        let app_secret = trimmed("appSecret")?;
        if app_secret.len() != 32 || !app_secret.bytes().all(|byte| byte.is_ascii_hexdigit()) {
            return Err(invalid_input());
        }
        let phone_number_id = trimmed("phoneNumberId")?;
        if !digits_range(&phone_number_id, 1, 30) {
            return Err(invalid_input());
        }
        let allowed_number = trimmed("allowedNumber")?;
        if !digits_range(&allowed_number, 7, 15) {
            return Err(invalid_input());
        }
        // verifyToken is not trimmed upstream.
        let verify_token = input
            .get("verifyToken")
            .and_then(Value::as_str)
            .filter(|text| valid_telegram_secret(text))
            .ok_or_else(invalid_input)?
            .to_string();
        if input.get("policyConfirmed") != Some(&Value::Bool(true)) {
            return Err(invalid_input());
        }
        let webhook_url = optional_url(input)?;
        let webhook_endpoint = self
            .endpoint(webhook_url.as_deref(), ChannelProvider::Whatsapp)
            .await?;
        let mut mac =
            HmacSha256::new_from_slice(app_secret.as_bytes()).expect("HMAC accepts any key length");
        mac.update(access_token.as_bytes());
        let proof = hex_lower(&mac.finalize().into_bytes());
        let url = format!(
            "https://graph.facebook.com/v25.0/{phone_number_id}?fields=id,display_phone_number,verified_name&appsecret_proof={proof}"
        );
        let mut secrets: Vec<String> = input
            .as_object()
            .map(|map| {
                map.values()
                    .filter_map(Value::as_str)
                    .map(str::to_string)
                    .collect()
            })
            .unwrap_or_default();
        secrets.push(proof);
        let data = self
            .json(&url, "GET", None, Some(&access_token), &secrets)
            .await?;
        let account_id = data.get("id").and_then(Value::as_str).map(str::to_string);
        let display_phone = data
            .get("display_phone_number")
            .and_then(Value::as_str)
            .filter(|text| utf16_len(text) <= 100)
            .map(str::to_string);
        let verified_name = match data.get("verified_name") {
            None => None,
            Some(Value::String(text)) if utf16_len(text) <= 200 => Some(text.clone()),
            Some(_) => None,
        };
        let (Some(account_id), Some(display_phone)) = (account_id, display_phone) else {
            return Err(verification_failed());
        };
        if account_id != phone_number_id {
            return Err(verification_failed());
        }
        let mut environment = BTreeMap::new();
        for (key, value) in [
            ("WHATSAPP_ENABLED", "true".to_string()),
            ("WHATSAPP_MODE", "cloud".to_string()),
            ("WHATSAPP_POLICY_CONFIRMED", "true".to_string()),
            ("WHATSAPP_ACCESS_TOKEN", access_token),
            ("WHATSAPP_APP_SECRET", app_secret),
            ("WHATSAPP_PHONE_NUMBER_ID", phone_number_id),
            ("WHATSAPP_ALLOWED_NUMBER", allowed_number),
            ("WHATSAPP_VERIFY_TOKEN", verify_token),
        ] {
            environment.insert(key.to_string(), value);
        }
        let mut summary = ChannelSetupSummary::new(ChannelProvider::Whatsapp, true);
        summary.account_name = verified_name;
        summary.account_handle = Some(display_phone);
        summary.mode = Some("webhook".to_string());
        summary.webhook_status = Some("manual_setup".to_string());
        summary.webhook_url = webhook_endpoint;
        Ok(ChannelSetupConfiguration {
            environment,
            summary,
        })
    }

    async fn register_inner(
        &self,
        provider: ChannelProvider,
        configuration: &ChannelSetupConfiguration,
    ) -> Result<(), ChannelSetupFailure> {
        if provider != ChannelProvider::Telegram
            || configuration.summary.mode.as_deref() != Some("webhook")
        {
            return Err(invalid_input());
        }
        let token_raw = configuration
            .environment
            .get("TELEGRAM_BOT_TOKEN")
            .ok_or_else(invalid_input)?;
        let token = parse_bot_token(&Value::String(token_raw.clone()))?;
        let webhook_value = configuration.summary.webhook_url.clone();
        let endpoint = self.endpoint(webhook_value.as_deref(), provider).await?;
        let secret = configuration
            .environment
            .get("TELEGRAM_WEBHOOK_SECRET_TOKEN")
            .filter(|secret| valid_telegram_secret(secret))
            .ok_or_else(invalid_input)?;
        let Some(endpoint) = endpoint else {
            return Err(invalid_input());
        };
        let registered = self
            .json(
                &format!("https://api.telegram.org/bot{token}/setWebhook"),
                "POST",
                Some(json!({
                    "url": endpoint,
                    "secret_token": secret,
                    "allowed_updates": TELEGRAM_UPDATE_TYPES,
                    "drop_pending_updates": false,
                })),
                None,
                &[token, secret.clone(), endpoint],
            )
            .await?;
        if registered.get("ok") != Some(&Value::Bool(true))
            || registered.get("result") != Some(&Value::Bool(true))
        {
            return Err(ChannelSetupFailure::new(SetupFailureReason::WebhookFailed));
        }
        Ok(())
    }
}

fn digits_range(value: &str, min: usize, max: usize) -> bool {
    (min..=max).contains(&value.len()) && value.bytes().all(|byte| byte.is_ascii_digit())
}

fn hex_lower(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        out.push_str(&format!("{byte:02x}"));
    }
    out
}

#[async_trait::async_trait]
impl ChannelSetupVerifier for ChatSdkSetupVerifier {
    fn supports_register(&self) -> bool {
        true
    }

    async fn verify(
        &self,
        provider: ChannelProvider,
        input: &Value,
    ) -> Result<ChannelSetupConfiguration, ChannelSetupFailure> {
        match provider {
            ChannelProvider::Telegram => self.verify_telegram(input).await,
            ChannelProvider::Whatsapp => self.verify_whatsapp(input).await,
        }
    }

    async fn register(
        &self,
        provider: ChannelProvider,
        configuration: &ChannelSetupConfiguration,
    ) -> Result<(), ChannelSetupFailure> {
        self.register_inner(provider, configuration)
            .await
            .map_err(|error| ChannelSetupFailure {
                reason: SetupFailureReason::WebhookFailed,
                details: error.details,
            })
    }

    async fn unregister(
        &self,
        provider: ChannelProvider,
        environment: &BTreeMap<String, String>,
    ) -> Result<(), ChannelSetupFailure> {
        if provider != ChannelProvider::Telegram
            || environment.get("TELEGRAM_MODE").map(String::as_str) != Some("webhook")
        {
            return Ok(());
        }
        let token_raw = environment
            .get("TELEGRAM_BOT_TOKEN")
            .ok_or_else(invalid_input)?;
        let token = parse_bot_token(&Value::String(token_raw.clone()))?;
        self.json(
            &format!("https://api.telegram.org/bot{token}/deleteWebhook"),
            "POST",
            Some(json!({ "drop_pending_updates": true })),
            None,
            &[token],
        )
        .await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn token_extraction_rules() {
        assert_eq!(
            extract_bot_token("use 123456:ABC-def_123 please"),
            "123456:ABC-def_123"
        );
        assert_eq!(extract_bot_token("123:aaa and 456:bbb"), "");
        assert_eq!(extract_bot_token("no token here"), "");
        assert_eq!(extract_bot_token("x123:abc"), "");
        assert_eq!(extract_bot_token("123:abc:"), "");
        assert_eq!(extract_bot_token("123:abc"), "123:abc");
    }

    #[test]
    fn public_webhook_rules() {
        let provider = ChannelProvider::Telegram;
        assert!(
            public_webhook("https://example.com/api/webhooks/telegram", provider, None).is_ok()
        );
        // http, localhost, IP literal, dotted-host requirement,
        // query strings, and wrong paths are all refused.
        for bad in [
            "http://example.com/api/webhooks/telegram",
            "https://localhost/api/webhooks/telegram",
            "https://tools.internal./api/webhooks/telegram",
            "https://127.0.0.1/api/webhooks/telegram",
            "https://example/api/webhooks/telegram",
            "https://example.com/api/webhooks/telegram?x=1",
            "https://example.com/other",
            "https://user@example.com/api/webhooks/telegram",
            "not a url",
        ] {
            assert!(
                public_webhook(bad, provider, None).is_err(),
                "expected refusal: {bad}"
            );
        }
        let expected =
            "https://hooks.example.com/api/webhooks/telegram/0123456789abcdef0123456789abcdef";
        assert!(public_webhook(expected, provider, Some(expected)).is_ok());
        assert!(public_webhook(expected, provider, None).is_err());
    }

    struct WebhookResolver(Result<Vec<(String, u16)>, String>);

    #[async_trait::async_trait]
    impl crate::public_web::AddressResolver for WebhookResolver {
        async fn resolve(&self, host: &str) -> Result<Vec<(String, u16)>, String> {
            assert_eq!(host, "hooks.example.com");
            self.0.clone()
        }
    }

    #[tokio::test]
    async fn webhook_setup_requires_all_public_dns_answers() {
        let expected = |provider: ChannelProvider| {
            format!(
                "https://hooks.example.com/api/webhooks/{}/0123456789abcdef0123456789abcdef",
                provider.as_str()
            )
        };
        for answer in [
            Ok(vec![("10.0.0.1".to_string(), 4)]),
            Ok(vec![("8.8.8.8".to_string(), 4), ("::1".to_string(), 6)]),
            Ok(Vec::new()),
            Err("test DNS failure".to_string()),
        ] {
            let mut verifier =
                ChatSdkSetupVerifier::with_expected_webhook_url(move |p| Some(expected(p)));
            verifier.webhook_resolver = Arc::new(WebhookResolver(answer));
            for provider in [ChannelProvider::Telegram, ChannelProvider::Whatsapp] {
                let failure = verifier.endpoint(None, provider).await.unwrap_err();
                assert_eq!(failure.reason, SetupFailureReason::InvalidInput);
                assert_eq!(
                    failure.details.as_deref(),
                    Some("The webhook hostname must resolve only to public IP addresses.")
                );
            }
        }

        let mut verifier = ChatSdkSetupVerifier::new();
        verifier.webhook_resolver = Arc::new(WebhookResolver(Ok(vec![
            ("8.8.8.8".to_string(), 4),
            ("2606:4700:4700::1111".to_string(), 6),
        ])));
        let public = "https://hooks.example.com/api/webhooks/telegram";
        assert_eq!(
            verifier
                .endpoint(Some(public), ChannelProvider::Telegram)
                .await
                .unwrap()
                .as_deref(),
            Some(public)
        );
        assert_eq!(
            verifier
                .endpoint(None, ChannelProvider::Telegram)
                .await
                .unwrap(),
            None
        );
    }

    #[tokio::test]
    async fn verify_rejects_bad_inputs_without_network() {
        let verifier = ChatSdkSetupVerifier::new();
        let err = verifier
            .verify(
                ChannelProvider::Telegram,
                &json!({ "botToken": "no token in this text" }),
            )
            .await
            .unwrap_err();
        assert_eq!(err.reason, SetupFailureReason::InvalidInput);

        let err = verifier
            .verify(
                ChannelProvider::Telegram,
                &json!({ "botToken": "123:abc", "extra": 1 }),
            )
            .await
            .unwrap_err();
        assert_eq!(err.reason, SetupFailureReason::InvalidInput);

        let err = verifier
            .verify(
                ChannelProvider::Whatsapp,
                &json!({
                    "accessToken": "short",
                    "appSecret": "0123456789abcdef0123456789abcdef",
                    "phoneNumberId": "123",
                    "allowedNumber": "4915112345678",
                    "verifyToken": "0123456789abcdef",
                    "policyConfirmed": true,
                }),
            )
            .await
            .unwrap_err();
        assert_eq!(err.reason, SetupFailureReason::InvalidInput);
    }

    #[tokio::test]
    async fn whatsapp_linked_verify_is_local() {
        let verifier = ChatSdkSetupVerifier::new();
        let config = verifier
            .verify(
                ChannelProvider::Whatsapp,
                &json!({ "mode": "linked", "policyConfirmed": true }),
            )
            .await
            .unwrap();
        assert_eq!(config.summary.mode.as_deref(), Some("linked"));
        assert_eq!(
            config.environment.get("WHATSAPP_MODE").map(String::as_str),
            Some("linked")
        );
        // Unregister is a no-op outside Telegram webhook mode.
        verifier
            .unregister(ChannelProvider::Whatsapp, &BTreeMap::new())
            .await
            .unwrap();
    }
}
