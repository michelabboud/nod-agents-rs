//! Service-error text extraction (port of upstream
//! `src/providers/model-error.ts`): pull the human-readable
//! reason out of provider error bodies and redact secrets.

#[derive(Debug, Clone)]
pub struct ServiceErrorInfo {
    pub message: String,
    pub reason: Option<String>,
    pub status: Option<u16>,
    pub details: String,
}

/// JS `encodeURIComponent`.
pub fn encode_uri_component(value: &str) -> String {
    let mut out = String::new();
    for byte in value.bytes() {
        match byte {
            b'A'..=b'Z'
            | b'a'..=b'z'
            | b'0'..=b'9'
            | b'-'
            | b'_'
            | b'.'
            | b'!'
            | b'~'
            | b'*'
            | b'\''
            | b'('
            | b')' => out.push(byte as char),
            _ => out.push_str(&format!("%{byte:02X}")),
        }
    }
    out
}

fn json_string_content(value: &str) -> String {
    // `JSON.stringify(value).slice(1, -1)`
    let encoded = serde_json::to_string(value).unwrap_or_default();
    encoded
        .strip_prefix('"')
        .and_then(|text| text.strip_suffix('"'))
        .unwrap_or(&encoded)
        .to_string()
}

/// Upstream `modelErrorText`: replace every secret variant
/// (raw, JSON-escaped, URI-encoded) with `[redacted]`,
/// longest first.
pub fn model_error_text(value: &str, secrets: &[&str]) -> String {
    let mut variants: Vec<String> = Vec::new();
    for secret in secrets.iter().filter(|secret| !secret.is_empty()) {
        for variant in [
            (*secret).to_string(),
            json_string_content(secret),
            encode_uri_component(secret),
        ] {
            if !variants.contains(&variant) {
                variants.push(variant);
            }
        }
    }
    if variants.is_empty() {
        return value.to_string();
    }
    variants.sort_by_key(|variant| std::cmp::Reverse(variant.len()));
    let mut result = String::new();
    let mut index = 0usize;
    while index < value.len() {
        let rest = &value[index..];
        match variants
            .iter()
            .find(|secret| rest.starts_with(secret.as_str()))
        {
            Some(secret) => {
                result.push_str("[redacted]");
                index += secret.len();
            }
            None => {
                let ch = rest.chars().next().unwrap();
                result.push(ch);
                index += ch.len_utf8();
            }
        }
    }
    result
}

fn field_text(value: &serde_json::Value) -> Option<String> {
    match value {
        serde_json::Value::String(text) => Some(text.clone()),
        serde_json::Value::Number(number) => Some(number.to_string()),
        _ => None,
    }
}

/// Upstream `modelServiceError` message construction from an
/// already-read JSON error body (`body` is `None` when the
/// response had no JSON body).
pub fn service_error(
    service: &str,
    status: u16,
    status_text: &str,
    body: Option<&serde_json::Value>,
    secrets: &[&str],
    detail_fields: &[&str],
) -> ServiceErrorInfo {
    let mut reason = status_text.to_string();
    let mut service_reason: Option<String> = None;
    if let Some(body) = body {
        let error = body.get("error").unwrap_or(body);
        if let Some(text) = error.as_str() {
            reason = text.to_string();
            service_reason = Some(text.to_string());
        } else if let Some(map) = error.as_object() {
            let message = map
                .get("message")
                .and_then(|item| item.as_str().map(str::to_string))
                .or_else(|| {
                    map.get("detail")
                        .and_then(|item| item.as_str().map(str::to_string))
                });
            if let Some(message) = &message {
                service_reason = Some(message.clone());
            } else if detail_fields.contains(&"description")
                && let Some(description) = map.get("description").and_then(field_text)
            {
                service_reason = Some(description);
            }
            let fields: Vec<String> = detail_fields
                .iter()
                .filter_map(|name| {
                    let value = if *name == "message" {
                        message.clone().map(serde_json::Value::String)
                    } else {
                        map.get(*name).cloned()
                    }?;
                    field_text(&value).map(|text| format!("{name}: {text}"))
                })
                .collect();
            if !fields.is_empty() {
                reason = fields.join("; ");
            }
        }
    }
    let details: String = model_error_text(&reason, secrets)
        .chars()
        .take(2000)
        .collect();
    let message = if reason.is_empty() {
        format!("{service} failed (HTTP {status}).")
    } else {
        format!("{service} failed (HTTP {status}): {details}")
    };
    ServiceErrorInfo {
        status: (100..=599).contains(&status).then_some(status),
        reason: service_reason.map(|text| model_error_text(&text, secrets)),
        details,
        message,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn redacts_all_secret_variants() {
        assert_eq!(
            model_error_text("token abc:def leaked", &["abc:def"]),
            "token [redacted] leaked"
        );
        assert_eq!(
            model_error_text("token abc%3Adef leaked", &["abc:def"]),
            "token [redacted] leaked"
        );
        // Longest variant wins at each position.
        assert_eq!(model_error_text("xabcdy", &["abc", "abcd"]), "x[redacted]y");
        assert_eq!(model_error_text("nothing", &[]), "nothing");
        assert_eq!(model_error_text("nothing", &[""]), "nothing");
    }

    #[test]
    fn service_error_message_shape() {
        let body = json!({
            "ok": false,
            "error_code": 401,
            "description": "Unauthorized: token abc:def"
        });
        let info = service_error(
            "Telegram getMe",
            401,
            "Unauthorized",
            Some(&body),
            &["abc:def"],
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
        assert_eq!(
            info.details,
            "description: Unauthorized: token [redacted]; error_code: 401"
        );
        assert_eq!(
            info.message,
            "Telegram getMe failed (HTTP 401): description: Unauthorized: token [redacted]; error_code: 401"
        );
        assert_eq!(
            info.reason.as_deref(),
            Some("Unauthorized: token [redacted]")
        );
        assert_eq!(info.status, Some(401));
    }

    #[test]
    fn service_error_falls_back_to_status_text() {
        let info = service_error(
            "WhatsApp Cloud API",
            500,
            "Server Error",
            None,
            &[],
            &["message"],
        );
        assert_eq!(
            info.message,
            "WhatsApp Cloud API failed (HTTP 500): Server Error"
        );
        let empty = service_error("WhatsApp Cloud API", 500, "", None, &[], &["message"]);
        assert_eq!(empty.message, "WhatsApp Cloud API failed (HTTP 500).");
    }

    #[test]
    fn nested_error_object_message_wins() {
        let body = json!({ "error": { "message": "quota hit", "code": 131030 } });
        let info = service_error(
            "WhatsApp Cloud API",
            400,
            "Bad Request",
            Some(&body),
            &[],
            &["message", "type", "code"],
        );
        assert_eq!(info.details, "message: quota hit; code: 131030");
        assert_eq!(info.reason.as_deref(), Some("quota hit"));
    }
}
