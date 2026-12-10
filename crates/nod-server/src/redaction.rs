//! Port of upstream `src/server/redaction.ts` (+ `redaction-spans.ts`)
//! and `src/shared/environment-secrets.mjs`. Span indices are byte
//! offsets here (upstream uses JS string indices); patterns match on
//! the same text. The `regex` crate has no lookaround, so the two
//! upstream lookaround sites are emulated by hand: the assignment
//! lookbehind checks the preceding character, and the embedded-JSON
//! opening scan checks the following character directly.

use base64::Engine;
use regex::Regex;
use serde_json::{Map, Value};
use std::collections::HashSet;
use std::sync::OnceLock;

const HIDDEN: &str = "[redacted]";
const PAYLOAD_DEFAULT: usize = 16_384;
const SECRET_NAMES: &str = "password|passwd|pwd|passphrase|secret|clientsecret|authorization|proxyauthorization|cookie|setcookie|apikey|xapikey|xauthtoken|xcsrftoken|csrftoken|sessiontoken|accesskey|privatekey|signingkey|masterkey|vaultkey|token|accesstoken|refreshtoken|idtoken|bottoken|credential|credentials|otp|otpcode|verificationcode|totp|totpsecret|cvv|cvc|pan|cardnumber";

#[derive(Debug, Clone)]
struct Span {
    start: usize,
    end: usize,
    replacement: String,
}

fn add_span(spans: &mut Vec<Span>, start: usize, end: usize, replacement: &str) {
    if end <= start || spans.len() >= 4096 {
        return;
    }
    spans.push(Span {
        start,
        end,
        replacement: replacement.to_string(),
    });
}

fn render_spans(input: &str, spans: &[Span]) -> String {
    let mut sorted: Vec<Span> = spans.to_vec();
    sorted.sort_by(|a, b| a.start.cmp(&b.start).then(b.end.cmp(&a.end)));
    let mut merged: Vec<Span> = Vec::new();
    for span in sorted {
        match merged.last_mut() {
            None => merged.push(span),
            Some(previous) if span.start >= previous.end => merged.push(span),
            Some(previous) => {
                previous.end = previous.end.max(span.end);
                if previous.replacement != span.replacement {
                    previous.replacement = HIDDEN.to_string();
                }
            }
        }
    }
    let mut result = String::with_capacity(input.len());
    let mut offset = 0;
    for span in &merged {
        result.push_str(&input[offset..span.start]);
        result.push_str(&span.replacement);
        offset = span.end;
    }
    result.push_str(&input[offset..]);
    result
}

fn secret_key_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(&format!(r"(?i)^(?:{SECRET_NAMES})$")).expect("secret key regex"))
}

fn secret_suffix_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        let pieces: Vec<String> = SECRET_NAMES
            .split('|')
            .map(|name| {
                let prefix = if name.len() < 5 { "(?:^|_)" } else { "" };
                format!(
                    "{}{}",
                    prefix,
                    name.chars().map(|c| format!("{c}_*")).collect::<String>()
                )
            })
            .collect();
        Regex::new(&format!(r"(?i)(?:{})$", pieces.join("|"))).expect("secret suffix regex")
    })
}

fn field_identifier_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"^[\p{L}\p{N}_.$-]+$").expect("field identifier regex"))
}

fn is_field_char(c: char) -> bool {
    c.is_alphanumeric() || matches!(c, '_' | '.' | '$' | '-')
}

/// Port of `secretField`: exact secret names after stripping
/// non-alphanumerics, or a camelCase-split suffix match.
pub fn secret_field(key: &str) -> bool {
    let stripped: String = key.chars().filter(|c| c.is_ascii_alphanumeric()).collect();
    if secret_key_re().is_match(&stripped) {
        return true;
    }
    if !field_identifier_re().is_match(key) {
        return false;
    }
    let mut split = String::with_capacity(key.len() + 4);
    let chars: Vec<char> = key.chars().collect();
    for (i, &c) in chars.iter().enumerate() {
        if i > 0 {
            let prev = chars[i - 1];
            let next_is_lower = chars
                .get(i + 1)
                .is_some_and(|n| n.is_lowercase() || n.is_numeric());
            if ((prev.is_lowercase() || prev.is_numeric()) && c.is_uppercase())
                || (prev.is_uppercase() && c.is_uppercase() && next_is_lower)
            {
                split.push('_');
            }
        }
        split.push(c);
    }
    let normalized: String = split
        .chars()
        .map(|c| if c.is_alphanumeric() { c } else { '_' })
        .collect();
    secret_suffix_re().is_match(&normalized)
}

fn bearer_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"(?i)\bBearer\s+[A-Za-z0-9+/_.=:~-]+").expect("bearer regex"))
}

fn basic_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"(?i)\bBasic\s+([A-Za-z0-9+/_.=:-]+)").expect("basic regex"))
}

fn private_header_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r"(?i)\b(?:authorization|proxy-authorization|cookie|set-cookie|x-api-key|x-auth-token)\s*:[^\r\n]+")
            .expect("private header regex")
    })
}

fn private_route_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r#"(?i)((?:https?://[^\s/"'<>]+)?/(?:vault|credentials|approvals)/)[^\s"'<>]+"#)
            .expect("private route regex")
    })
}

fn private_query_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r#"(?i)([?&#](?:access_token|refresh_token|id_token|token|code|state|key|api_key|secret|password|signature|sig|x-amz-signature|x-amz-credential|x-amz-security-token|x-goog-signature|x-goog-credential)=)[^\s&"'<>]*"#)
            .expect("private query regex")
    })
}

fn private_userinfo_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"(?i)(https?://)[^\s/@]+:[^\s/@]+@").expect("userinfo regex"))
}

fn base64_data_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r"data:[^,\s]+;base64,[A-Za-z0-9+/=]+").expect("base64 data regex")
    })
}

fn token_shapes_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(
            r"\b(?:sk-(?:proj-|ant-)?[A-Za-z0-9_-]{12,}|gh[pousr]_[A-Za-z0-9]{16,}|github_pat_[A-Za-z0-9_]{20,}|xox[baprs]-[A-Za-z0-9-]{12,}|(?:AKIA|ASIA)[0-9A-Z]{16}|AIza[0-9A-Za-z_-]{30,}|glpat-[A-Za-z0-9_-]{20,}|eyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+)\b|-----BEGIN [^-]*PRIVATE KEY-----",
        )
        .expect("token shapes regex")
    })
}

fn private_key_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"-----BEGIN [^-]*PRIVATE KEY-----").expect("private key regex"))
}

fn assignment_prefix_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r#"(['"]?)([\p{L}\p{N}_.$-]+)(['"]?)\s*[:=]\s*"#)
            .expect("assignment prefix regex")
    })
}

fn valid_basic(token: &str) -> bool {
    let engine = base64::engine::general_purpose::STANDARD;
    let decoded = engine.decode(token).or_else(|_| {
        let mut padded = token.to_string();
        while !padded.len().is_multiple_of(4) {
            padded.push('=');
        }
        engine.decode(&padded)
    });
    let Ok(decoded) = decoded else { return false };
    if !decoded.contains(&0x3a) {
        return false;
    }
    let encoded = engine.encode(&decoded);
    token == encoded || token == encoded.trim_end_matches('=')
}

/// Scans an assignment value starting at `start`: a quoted string
/// (with backslash escapes) including its quotes, or a run of
/// characters outside whitespace and `,;}&`. Empty when no value.
fn assignment_value_end(input: &str, start: usize) -> usize {
    let rest = &input[start..];
    let mut chars = rest.char_indices();
    match chars.next() {
        Some((_, '"' | '\'')) => {
            let quote = rest.as_bytes()[0];
            let bytes = rest.as_bytes();
            let mut i = 1;
            let mut escaped = false;
            while i < bytes.len() {
                let b = bytes[i];
                if escaped {
                    escaped = false;
                } else if b == b'\\' {
                    escaped = true;
                } else if b == quote {
                    return start + i + 1;
                } else if b == b'\n' {
                    break;
                }
                i += 1;
            }
            start + i
        }
        _ => {
            let mut end = start;
            for (offset, c) in rest.char_indices() {
                if c.is_whitespace() || matches!(c, ',' | ';' | '}' | '&') {
                    break;
                }
                end = start + offset + c.len_utf8();
            }
            end
        }
    }
}

fn secret_assignment_spans(input: &str) -> Vec<Span> {
    let mut spans = Vec::new();
    let mut search_from = 0usize;
    while search_from < input.len() {
        let Some(captures) = assignment_prefix_re()
            .captures(&input[search_from..])
            .map(|c| (search_from + c.get(0).expect("match").start(), c))
        else {
            break;
        };
        let (base, captures) = captures;
        let whole = captures.get(0).expect("match");
        let open_quote = captures.get(1).map_or("", |m| m.as_str());
        let key = captures.get(2).expect("key").as_str();
        let close_quote = captures.get(3).map_or("", |m| m.as_str());
        let value_start = search_from + whole.end();
        search_from = value_start;
        if open_quote != close_quote {
            continue;
        }
        // Emulated lookbehind: preceding char is not a field char.
        if base > 0 {
            let prev = input[..base].chars().next_back().unwrap_or('\0');
            if is_field_char(prev) {
                continue;
            }
        }
        if !secret_field(key) {
            continue;
        }
        let value_end = assignment_value_end(input, value_start);
        if value_end > value_start {
            add_span(&mut spans, value_start, value_end, HIDDEN);
            search_from = value_end;
        }
    }
    spans
}

fn secret_text_spans(input: &str) -> Vec<Span> {
    let mut spans = Vec::new();
    // PEM private key blocks first (whole block when an END marker or
    // nested BEGIN bounds it, otherwise to end of input).
    let mut key_end = 0usize;
    for m in private_key_re().find_iter(input) {
        if m.start() < key_end {
            continue;
        }
        let end_marker = m.as_str().replace("-----BEGIN ", "-----END ");
        let body_start = m.end();
        let end_pos = input[body_start..]
            .find(&end_marker)
            .map(|offset| body_start + offset);
        let nested = input[body_start..]
            .find("-----BEGIN ")
            .map(|offset| body_start + offset);
        key_end = match (end_pos, nested) {
            (Some(end), _) if nested.is_none_or(|n| n > end) => end + end_marker.len(),
            _ => input.len(),
        };
        add_span(&mut spans, m.start(), key_end, HIDDEN);
    }
    for m in bearer_re().find_iter(input) {
        add_span(&mut spans, m.start(), m.end(), HIDDEN);
    }
    for captures in basic_re().captures_iter(input) {
        if valid_basic(captures.get(1).expect("token").as_str()) {
            let whole = captures.get(0).expect("match");
            add_span(&mut spans, whole.start(), whole.end(), HIDDEN);
        }
    }
    for m in private_header_re().find_iter(input) {
        add_span(&mut spans, m.start(), m.end(), HIDDEN);
    }
    for m in token_shapes_re().find_iter(input) {
        add_span(&mut spans, m.start(), m.end(), HIDDEN);
    }
    for captures in private_route_re().captures_iter(input) {
        let whole = captures.get(0).expect("match");
        let group = captures.get(1).expect("prefix");
        add_span(&mut spans, group.end(), whole.end(), HIDDEN);
    }
    for captures in private_query_re().captures_iter(input) {
        let whole = captures.get(0).expect("match");
        let group = captures.get(1).expect("prefix");
        add_span(&mut spans, group.end(), whole.end(), HIDDEN);
    }
    for captures in private_userinfo_re().captures_iter(input) {
        let whole = captures.get(0).expect("match");
        let group = captures.get(1).expect("prefix");
        add_span(
            &mut spans,
            group.end(),
            whole.end().saturating_sub(1),
            HIDDEN,
        );
    }
    for span in secret_assignment_spans(input) {
        add_span(&mut spans, span.start, span.end, &span.replacement);
    }
    for m in base64_data_re().find_iter(input) {
        add_span(&mut spans, m.start(), m.end(), "[binary omitted]");
    }
    spans
}

/// Port of `redactSecretText`.
pub fn redact_secret_text(value: &str) -> String {
    render_spans(value, &secret_text_spans(value))
}

fn encode_uri_component(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for &byte in value.as_bytes() {
        let unreserved = byte.is_ascii_alphanumeric()
            || matches!(
                byte,
                b'-' | b'_' | b'.' | b'!' | b'~' | b'*' | b'\'' | b'(' | b')'
            );
        if unreserved {
            out.push(byte as char);
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
    }
    out
}

fn secret_variants(secrets: &[String], minimum_length: usize) -> Vec<String> {
    let mut seen: HashSet<String> = HashSet::new();
    let mut values: Vec<String> = Vec::new();
    for secret in secrets {
        for candidate in [secret.clone(), secret.trim().to_string()] {
            if candidate.len() >= minimum_length && seen.insert(candidate.clone()) {
                values.push(candidate);
            }
        }
    }
    values.sort_by_key(|a| std::cmp::Reverse(a.len()));
    let mut variants: Vec<String> = Vec::new();
    let mut variant_seen: HashSet<String> = HashSet::new();
    for value in &values {
        for variant in [value.clone(), encode_uri_component(value)] {
            if variant_seen.insert(variant.clone()) {
                variants.push(variant);
            }
        }
    }
    variants.sort_by_key(|a| std::cmp::Reverse(a.len()));
    variants
}

/// Text redactor over a fixed secret list (ports `secretText`).
pub struct TextRedactor {
    variants: Vec<String>,
}

impl TextRedactor {
    pub fn new(secrets: &[String]) -> Self {
        Self::with_minimum(secrets, 8)
    }

    pub fn with_minimum(secrets: &[String], minimum_length: usize) -> Self {
        Self {
            variants: secret_variants(secrets, minimum_length),
        }
    }

    pub fn redact(&self, value: &str) -> String {
        let mut spans = secret_text_spans(value);
        for variant in &self.variants {
            if variant.is_empty() {
                continue;
            }
            let mut from = 0usize;
            while let Some(offset) = value[from..].find(variant) {
                let start = from + offset;
                add_span(&mut spans, start, start + variant.len(), HIDDEN);
                from = start + variant.len();
            }
        }
        render_spans(value, &spans)
    }
}

/// Port of `createTextRedactor`.
pub fn create_text_redactor(
    secrets: Vec<String>,
) -> std::sync::Arc<dyn Fn(&str) -> String + Send + Sync> {
    let redactor = std::sync::Arc::new(TextRedactor::new(&secrets));
    std::sync::Arc::new(move |value: &str| redactor.redact(value))
}

#[derive(Clone, Copy)]
struct Limits {
    string: usize,
    payload: usize,
    minimum_secret_length: usize,
}

impl Limits {
    fn new(string: Option<usize>, payload: Option<usize>, minimum: Option<usize>) -> Self {
        Self {
            string: string.unwrap_or(8000).clamp(100, 64_000),
            payload: payload.unwrap_or(PAYLOAD_DEFAULT).clamp(1000, 160_000),
            minimum_secret_length: minimum.unwrap_or(8),
        }
    }
}

struct PayloadRedactor {
    text: TextRedactor,
    limits: Limits,
    nodes: usize,
    fragments: usize,
    scanned: usize,
}

impl PayloadRedactor {
    fn embedded(&mut self, value: &str, depth: usize) -> String {
        if self.scanned + value.len() > 512_000 {
            return "[structured data omitted]".to_string();
        }
        self.scanned += value.len();
        let bounded_end = floor_char_boundary(value, 64_000);
        let bounded = &value[..bounded_end];
        let mut result = String::new();
        let mut offset = 0usize;
        for start in opening_positions(bounded) {
            if start < offset {
                continue;
            }
            result.push_str(&self.text.redact(&bounded[offset..start]));
            self.fragments += 1;
            if self.fragments > 32 {
                return format!("{result}[structured data omitted]");
            }
            let Some(end) = matching_end(bounded, start) else {
                return format!("{result}[incomplete structured data omitted]");
            };
            match serde_json::from_str::<Value>(&bounded[start..end]) {
                Ok(parsed) => {
                    let visited = self.visit(&parsed, depth + 1);
                    result.push_str(&visited.to_string());
                }
                Err(_) => result.push_str("[invalid structured data omitted]"),
            }
            offset = end;
        }
        result.push_str(&self.text.redact(&bounded[offset..]));
        if value.len() > bounded.len() {
            result.push_str(" [truncated]");
        }
        result
    }

    fn visit(&mut self, item: &Value, depth: usize) -> Value {
        self.nodes += 1;
        if self.nodes > 1200 || depth > 12 {
            return Value::String("[truncated]".to_string());
        }
        match item {
            Value::String(text) => {
                let trimmed = text.trim();
                if trimmed.starts_with('{') || trimmed.starts_with('[') || trimmed.starts_with('"')
                {
                    if trimmed.len() >= 64_000 {
                        return Value::String("[oversized JSON payload omitted]".to_string());
                    }
                    if let Ok(parsed) = serde_json::from_str::<Value>(trimmed) {
                        return self.visit(&parsed, depth + 1);
                    }
                }
                let safe = self.embedded(text, depth);
                if safe.chars().count() > self.limits.string {
                    let cut: String = safe.chars().take(self.limits.string).collect();
                    Value::String(format!("{cut} [truncated]"))
                } else {
                    Value::String(safe)
                }
            }
            Value::Null | Value::Bool(_) | Value::Number(_) => item.clone(),
            Value::Array(items) => {
                if items.len() > 1
                    && let Some(first) = items[0].as_str()
                    && secret_field(first)
                {
                    return Value::Array(vec![
                        Value::String(self.text.redact(first)),
                        Value::String(HIDDEN.to_string()),
                    ]);
                }
                let mut result: Vec<Value> = items
                    .iter()
                    .take(100)
                    .map(|entry| self.visit(entry, depth + 1))
                    .collect();
                if items.len() > 100 {
                    result.push(Value::String("[truncated]".to_string()));
                }
                Value::Array(result)
            }
            Value::Object(map) => {
                let named_secret = map
                    .get("name")
                    .and_then(Value::as_str)
                    .is_some_and(secret_field);
                let kind = map.get("type").and_then(Value::as_str).unwrap_or("");
                let mut result = Map::new();
                for (key, entry) in map.iter().take(100) {
                    let redacted_key = self.text.redact(key);
                    let value = if secret_field(key) || (named_secret && key == "value") {
                        Value::String(HIDDEN.to_string())
                    } else if (key == "data" && matches!(kind, "image" | "audio" | "base64"))
                        || matches!(key.as_str(), "image_url" | "audio_url" | "base64")
                    {
                        Value::String("[binary omitted]".to_string())
                    } else {
                        self.visit(entry, depth + 1)
                    };
                    result.insert(redacted_key, value);
                }
                Value::Object(result)
            }
        }
    }

    fn redact(&mut self, value: &Value) -> Value {
        let safe = self.visit(value, 0);
        let encoded = safe.to_string();
        if encoded.len() <= self.limits.payload {
            return safe;
        }
        let mut preview_len = 8000usize.min(encoded.len());
        while preview_len > 0 {
            let preview = &encoded[..floor_char_boundary(&encoded, preview_len)];
            let wrapper = serde_json::json!({ "preview": preview, "truncated": true });
            if wrapper.to_string().len() <= self.limits.payload {
                return wrapper;
            }
            preview_len = (preview_len * 4) / 5;
        }
        serde_json::json!({ "preview": "", "truncated": true })
    }
}

fn floor_char_boundary(text: &str, max: usize) -> usize {
    if max >= text.len() {
        return text.len();
    }
    let mut end = max;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    end
}

/// Positions of `{`/`[` that plausibly open embedded JSON (upstream
/// lookahead pattern, evaluated by hand).
fn opening_positions(text: &str) -> Vec<usize> {
    let mut positions = Vec::new();
    let bytes = text.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        let b = bytes[i];
        if b == b'{' || b == b'[' {
            let mut j = i + 1;
            while j < bytes.len() && matches!(bytes[j], b' ' | b'\t' | b'\n' | b'\r') {
                j += 1;
            }
            let opens = if j < bytes.len() {
                let next = bytes[j] as char;
                if b == b'{' {
                    next == '"' || next == '}'
                } else {
                    matches!(bytes[j], b'[' | b']' | b'{' | b'"' | b'-')
                        || bytes[j].is_ascii_digit()
                        || text[j..].starts_with("true")
                            && !matches!(text[j..].chars().nth(4), Some(c) if c.is_alphanumeric() || c == '_')
                        || text[j..].starts_with("false")
                            && !matches!(text[j..].chars().nth(5), Some(c) if c.is_alphanumeric() || c == '_')
                        || text[j..].starts_with("null")
                            && !matches!(text[j..].chars().nth(4), Some(c) if c.is_alphanumeric() || c == '_')
                }
            } else {
                false
            };
            if opens {
                positions.push(i);
            }
        }
        i += 1;
    }
    positions
}

/// End (exclusive) of the balanced bracket run starting at `start`,
/// respecting quoted strings; `None` when it never closes cleanly.
fn matching_end(text: &str, start: usize) -> Option<usize> {
    let bytes = text.as_bytes();
    let mut stack: Vec<u8> = Vec::new();
    let mut quoted = false;
    let mut escaped = false;
    let mut i = start;
    while i < bytes.len() {
        let b = bytes[i];
        if quoted {
            if escaped {
                escaped = false;
            } else if b == b'\\' {
                escaped = true;
            } else if b == b'"' {
                quoted = false;
            }
        } else if b == b'"' {
            quoted = true;
        } else if b == b'{' || b == b'[' {
            stack.push(if b == b'{' { b'}' } else { b']' });
        } else if b == b'}' || b == b']' {
            if stack.pop() != Some(b) {
                return None;
            }
            if stack.is_empty() {
                return Some(i + 1);
            }
        }
        i += 1;
    }
    None
}

/// Port of `createRedactor(...)(value)` over JSON values.
pub fn redact_value_with_limits(
    value: &Value,
    secrets: &[String],
    string_limit: Option<usize>,
    payload_limit: Option<usize>,
) -> Value {
    let limits = Limits::new(string_limit, payload_limit, None);
    let mut redactor = PayloadRedactor {
        text: TextRedactor::with_minimum(secrets, limits.minimum_secret_length),
        limits,
        nodes: 0,
        fragments: 0,
        scanned: 0,
    };
    redactor.redact(value)
}

/// Payload redaction with default limits.
pub fn redact_value(value: &Value, secrets: &[String]) -> Value {
    redact_value_with_limits(value, secrets, None, None)
}

/// Port of `createErrorRedactor`: generous limits, string result.
pub fn redact_error_text(text: &str, secrets: &[String]) -> String {
    let safe = redact_value_with_limits(
        &Value::String(text.to_string()),
        secrets,
        Some(64_000),
        Some(160_000),
    );
    match safe {
        Value::String(s) => s,
        other => other.to_string(),
    }
}

/// Port of `createCommandRedactor`.
pub fn redact_command_text(text: &str, secrets: &[String]) -> String {
    let redactor = TextRedactor::new(secrets);
    let redacted = redactor.redact(text);
    let sliced: &str = if redacted.len() > 64_000 {
        let mut start = redacted.len() - 64_000;
        while start < redacted.len() && !redacted.is_char_boundary(start) {
            start += 1;
        }
        &redacted[start..]
    } else {
        &redacted
    };
    redact_error_text(sliced, secrets)
}

/// Port of `withoutSecretKeys`.
pub fn without_secret_keys(value: &Value) -> Value {
    match value {
        Value::Array(items) => {
            if items.len() > 1
                && let Some(first) = items[0].as_str()
                && secret_field(first)
            {
                return Value::Array(vec![
                    Value::String(first.to_string()),
                    Value::String(HIDDEN.to_string()),
                ]);
            }
            Value::Array(items.iter().map(without_secret_keys).collect())
        }
        Value::Object(map) => {
            let named_secret = map
                .get("name")
                .and_then(Value::as_str)
                .is_some_and(secret_field);
            let mut result = Map::new();
            for (key, entry) in map {
                let value = if secret_field(key) || (named_secret && key == "value") {
                    Value::String(HIDDEN.to_string())
                } else {
                    without_secret_keys(entry)
                };
                result.insert(key.clone(), value);
            }
            Value::Object(result)
        }
        other => other.clone(),
    }
}

fn env_secret_key_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r"(?i)(?:API_KEY|SECRET|PASSWORD|VAULT_KEY)$|(?:^|_)(?:KEY|SECRET|PASSWORD|PASSWD|PASSPHRASE|CREDENTIALS?|PWD|TOKEN)(?:_|$)")
            .expect("env secret key regex")
    })
}

fn percent_decode(value: &str) -> String {
    let bytes = value.as_bytes();
    let mut out: Vec<u8> = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            let hex = std::str::from_utf8(&bytes[i + 1..i + 3]).unwrap_or("");
            if let Ok(byte) = u8::from_str_radix(hex, 16) {
                out.push(byte);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// Port of `environmentSecrets` over an explicit environment list.
pub fn environment_secrets(environment: &[(String, String)]) -> Vec<String> {
    let mut secrets: Vec<String> = environment
        .iter()
        .filter(|(key, value)| !value.is_empty() && env_secret_key_re().is_match(key))
        .map(|(_, value)| value.clone())
        .collect();
    if let Some((_, database_url)) = environment.iter().find(|(key, _)| key == "DATABASE_URL")
        && !database_url.is_empty()
    {
        secrets.push(database_url.clone());
        if let Ok(url) = url::Url::parse(database_url)
            && let Some(password) = url.password()
        {
            secrets.push(password.to_string());
            let decoded = percent_decode(password);
            if decoded != password {
                secrets.push(decoded);
            }
        }
    }
    secrets
}

/// Environment secrets from the process environment.
pub fn environment_secrets_from_process() -> Vec<String> {
    environment_secrets(&std::env::vars().collect::<Vec<_>>())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn secret_fields_are_detected() {
        assert!(secret_field("password"));
        assert!(secret_field("apiKey"));
        assert!(secret_field("access_token"));
        assert!(secret_field("clientSecret"));
        assert!(secret_field("xApiKey"));
        assert!(secret_field("refreshToken"));
        assert!(!secret_field("refreshTokenValue"));
        assert!(!secret_field("username"));
        assert!(!secret_field("monkey"));
        assert!(!secret_field("tokenizer"));
    }

    #[test]
    fn bearer_and_tokens_are_redacted() {
        let text = "Authorization: Bearer abcDEF1234567890 done";
        let out = redact_secret_text(text);
        assert!(!out.contains("abcDEF1234567890"), "{out}");
        let key = "sk-proj-1234567890abcdef";
        assert_eq!(redact_secret_text(key), HIDDEN);
        let gh = "ghp_1234567890abcdef";
        assert_eq!(redact_secret_text(gh), HIDDEN);
    }

    #[test]
    fn assignments_are_redacted() {
        let out = redact_secret_text(r#"{"password": "hunter2", "user": "sam"}"#);
        assert!(!out.contains("hunter2"), "{out}");
        assert!(out.contains("sam"), "{out}");
        let out = redact_secret_text("token=abc12345 other=keep");
        assert!(!out.contains("abc12345"), "{out}");
        assert!(out.contains("other=keep"), "{out}");
    }

    #[test]
    fn private_routes_queries_and_userinfo_are_redacted() {
        let out = redact_secret_text("GET /vault/grants/abc123 HTTP/1.1");
        assert!(!out.contains("abc123"), "{out}");
        let out = redact_secret_text("https://x.test/?token=sekret99&ok=1");
        assert!(!out.contains("sekret99"), "{out}");
        assert!(out.contains("ok=1"), "{out}");
        let out = redact_secret_text("https://user:pass@host.test/path");
        assert!(!out.contains("pass"), "{out}");
        assert!(out.contains('@'), "{out}");
    }

    #[test]
    fn literal_secrets_are_redacted_including_encoded() {
        let redactor = TextRedactor::new(&["sup3r-s3cret-value".to_string()]);
        let out = redactor.redact("the key is sup3r-s3cret-value ok");
        assert!(!out.contains("sup3r"), "{out}");
        let spaced = TextRedactor::new(&["my secret phrase".to_string()]);
        let out = spaced.redact("leak: my%20secret%20phrase end");
        assert!(!out.contains("secret%20phrase"), "{out}");
    }

    #[test]
    fn pem_blocks_are_redacted() {
        let text =
            "before -----BEGIN RSA PRIVATE KEY-----\nabc\n-----END RSA PRIVATE KEY----- after";
        let out = redact_secret_text(text);
        assert!(!out.contains("abc"), "{out}");
        assert!(out.contains("before") && out.contains("after"), "{out}");
    }

    #[test]
    fn payload_redaction_covers_objects_arrays_and_binary() {
        let value = json!({
            "password": "hunter2",
            "nested": {"apiKey": "sk-live-123456789", "note": "Bearer abc123456789"},
            "pair": ["token", "should-hide", "extra"],
            "image_url": "data:image/png;base64,AAAA",
            "count": 3
        });
        let out = redact_value(&value, &[]);
        assert_eq!(out["password"], HIDDEN);
        assert_eq!(out["nested"]["apiKey"], HIDDEN);
        assert!(
            !out["nested"]["note"]
                .as_str()
                .unwrap()
                .contains("abc123456789")
        );
        assert_eq!(out["pair"], json!(["token", "[redacted]"]));
        assert_eq!(out["image_url"], "[binary omitted]");
        assert_eq!(out["count"], 3);
    }

    #[test]
    fn payload_redaction_parses_embedded_json() {
        let value = json!({ "blob": "{\"password\": \"hunter2\", \"ok\": 1}" });
        let out = redact_value(&value, &[]);
        // visit() replaces a JSON-shaped string with the redacted
        // parsed structure (upstream returns visit(parse(...))).
        assert_eq!(out["blob"]["password"], HIDDEN);
        assert_eq!(out["blob"]["ok"], 1);
    }

    #[test]
    fn without_secret_keys_walks_values() {
        let value = json!({ "secret": "x", "keep": {"token": "y", "v": 1}, "pair": ["password", "z", "w"] });
        let out = without_secret_keys(&value);
        assert_eq!(out["secret"], HIDDEN);
        assert_eq!(out["keep"]["token"], HIDDEN);
        assert_eq!(out["keep"]["v"], 1);
        assert_eq!(out["pair"], json!(["password", "[redacted]"]));
    }

    #[test]
    fn environment_secret_names_match_upstream() {
        let env: Vec<(String, String)> = [
            ("OPENAI_API_KEY", "k1"),
            ("PLAIN", "no"),
            ("MY_TOKEN", "k2"),
            ("DATABASE_URL", "postgres://u:p%40ss@h/db"),
        ]
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
        let secrets = environment_secrets(&env);
        assert!(secrets.contains(&"k1".to_string()));
        assert!(secrets.contains(&"k2".to_string()));
        assert!(!secrets.contains(&"no".to_string()));
        assert!(secrets.contains(&"p%40ss".to_string()));
        assert!(secrets.contains(&"p@ss".to_string()));
    }
}
