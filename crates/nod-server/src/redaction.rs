//! Port of upstream `src/server/redaction.ts` (+ `redaction-spans.ts`)
//! and `src/shared/environment-secrets.mjs`. Span indices are byte
//! offsets here (upstream uses JS string indices); patterns match on
//! the same text. The `regex` crate has no lookaround, so the two
//! upstream lookaround sites are emulated by hand: the assignment
//! lookbehind checks the preceding character, and the embedded-JSON
//! opening scan checks the following character directly.

use base64::Engine;
use regex::Regex;
use serde_json::{Map, Value, value::RawValue};
use std::cell::Cell;
use std::collections::{HashMap, HashSet};
use std::sync::OnceLock;

const HIDDEN: &str = "[redacted]";
const PAYLOAD_DEFAULT: usize = 16_384;
const HTTP_PREVIEW_SCAN_LIMIT: usize = 4 * 1024 * 1024;
const HTTP_PREVIEW_VALUE_DEPTH: usize = 128;
const HTTP_PREVIEW_NESTING_LIMIT: usize = 8;
const SECRET_NAMES: &str = "password|passwd|pwd|passphrase|secret|clientsecret|authorization|proxyauthorization|cookie|setcookie|apikey|xapikey|xauthtoken|xcsrftoken|csrftoken|sessiontoken|accesskey|privatekey|signingkey|masterkey|vaultkey|token|accesstoken|refreshtoken|idtoken|bottoken|credential|credentials|otp|otpcode|verificationcode|totp|totpsecret|cvv|cvc|pan|cardnumber";

#[derive(Debug, Clone)]
struct Span {
    start: usize,
    end: usize,
    replacement: String,
}

fn add_span(spans: &mut Vec<Span>, start: usize, end: usize, replacement: &str) {
    if spans.len() < 4096 {
        push_span(spans, start, end, replacement);
    }
}

fn push_span(spans: &mut Vec<Span>, start: usize, end: usize, replacement: &str) {
    if end <= start {
        return;
    }
    spans.push(Span {
        start,
        end,
        replacement: replacement.to_string(),
    });
}

fn render_spans(input: &str, spans: &[Span]) -> String {
    // 3295f248: no spans, no copy.
    if spans.is_empty() {
        return input.to_string();
    }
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

/// Bounded memo for `secret_field` (upstream 3295f248
/// `secretFieldCache`, cleared wholesale at 1024 entries): field
/// names repeat heavily across payloads, and the classification
/// is pure.
fn secret_field_cache() -> &'static std::sync::Mutex<HashMap<String, bool>> {
    static CACHE: OnceLock<std::sync::Mutex<HashMap<String, bool>>> = OnceLock::new();
    CACHE.get_or_init(|| std::sync::Mutex::new(HashMap::new()))
}

/// Port of `secretField`: exact secret names after stripping
/// non-alphanumerics, or a camelCase-split suffix match.
pub fn secret_field(key: &str) -> bool {
    if let Some(cached) = secret_field_cache()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .get(key)
        .copied()
    {
        return cached;
    }
    let result = compute_secret_field(key);
    let mut cache = secret_field_cache()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if cache.len() >= 1024 {
        cache.clear();
    }
    cache.insert(key.to_string(), result);
    result
}

fn compute_secret_field(key: &str) -> bool {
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

fn for_each_secret_assignment(input: &str, mut add: impl FnMut(usize, usize, usize)) {
    // 3295f248 early-out: assignments need a `:` or `=` somewhere.
    if !input.contains(':') && !input.contains('=') {
        return;
    }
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
            add(base, value_start, value_end);
            search_from = value_end;
        }
    }
}

fn for_each_credential_span(input: &str, mut add: impl FnMut(usize, usize)) {
    // PEM private key blocks first (whole block when an END marker or
    // nested BEGIN bounds it, otherwise to end of input).
    let mut key_end = 0usize;
    // 3295f248 early-out: PEM scan only when a BEGIN marker exists.
    let pem_matches: Vec<regex::Match> = if input.contains("-----BEGIN ") {
        private_key_re().find_iter(input).collect()
    } else {
        Vec::new()
    };
    for m in pem_matches {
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
        add(m.start(), key_end);
    }
    for m in bearer_re().find_iter(input) {
        add(m.start(), m.end());
    }
    for captures in basic_re().captures_iter(input) {
        if valid_basic(captures.get(1).expect("token").as_str()) {
            let whole = captures.get(0).expect("match");
            add(whole.start(), whole.end());
        }
    }
    // 3295f248 early-out: header assignments need a `:`.
    if input.contains(':') {
        for m in private_header_re().find_iter(input) {
            add(m.start(), m.end());
        }
    }
}

fn secret_text_spans(input: &str) -> Vec<Span> {
    let mut spans = Vec::new();
    for_each_credential_span(input, |start, end| add_span(&mut spans, start, end, HIDDEN));
    for m in token_shapes_re().find_iter(input) {
        add_span(&mut spans, m.start(), m.end(), HIDDEN);
    }
    // 3295f248 early-outs: each scan only runs when its defining
    // characters exist in the input at all.
    if input.contains('/') {
        for captures in private_route_re().captures_iter(input) {
            let whole = captures.get(0).expect("match");
            let group = captures.get(1).expect("prefix");
            add_span(&mut spans, group.end(), whole.end(), HIDDEN);
        }
    }
    if input.contains('=') {
        for captures in private_query_re().captures_iter(input) {
            let whole = captures.get(0).expect("match");
            let group = captures.get(1).expect("prefix");
            add_span(&mut spans, group.end(), whole.end(), HIDDEN);
        }
    }
    if input.contains("://") {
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
    }
    for_each_secret_assignment(input, |_, start, end| {
        add_span(&mut spans, start, end, HIDDEN)
    });
    if input.contains("data:") {
        for m in base64_data_re().find_iter(input) {
            add_span(&mut spans, m.start(), m.end(), "[binary omitted]");
        }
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
            // Upstream f7f42b23: a one-character secret never
            // redacts (masking every copy of that character would
            // gut ordinary text); counted in characters, as
            // upstream's `[...secret].length`, not bytes.
            if candidate.len() >= minimum_length
                && candidate.chars().count() > 1
                && seen.insert(candidate.clone())
            {
                values.push(candidate);
            }
        }
    }
    values.sort_by_key(|a| std::cmp::Reverse(a.len()));
    let mut variants: Vec<String> = Vec::new();
    let mut variant_seen: HashSet<String> = HashSet::new();
    for value in &values {
        // Tool results can contain JSON text, including escaped values.
        let quoted = Value::String(value.clone()).to_string();
        let json_literal = &quoted[1..quoted.len() - 1];
        for variant in [
            value.clone(),
            encode_uri_component(value),
            json_literal.to_string(),
        ] {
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
        self.for_each_literal_span(value, |start, end| add_span(&mut spans, start, end, HIDDEN));
        render_spans(value, &spans)
    }

    fn for_each_literal_span(&self, value: &str, mut add: impl FnMut(usize, usize)) {
        for variant in &self.variants {
            if !variant.is_empty() {
                for (start, matched) in value.match_indices(variant.as_str()) {
                    add(start, start + matched.len());
                }
            }
        }
    }
}

/// An approval must display every part of the request except its secrets.
pub(crate) fn redact_http_preview(value: &Value, secrets: &[String]) -> Result<Value, String> {
    HttpPreviewRedactor {
        text: TextRedactor::new(secrets),
        remaining_scan: Cell::new(HTTP_PREVIEW_SCAN_LIMIT),
    }
    .value(value, 0)
}

struct HttpPreviewRedactor {
    text: TextRedactor,
    remaining_scan: Cell<usize>,
}

impl HttpPreviewRedactor {
    fn charge_scan(&self, bytes: usize) -> Result<(), String> {
        let remaining = self
            .remaining_scan
            .get()
            .checked_sub(bytes)
            .ok_or_else(|| "HTTP request preview scan limit exceeded.".to_string())?;
        self.remaining_scan.set(remaining);
        Ok(())
    }

    fn value(&self, value: &Value, depth: usize) -> Result<Value, String> {
        if depth > HTTP_PREVIEW_VALUE_DEPTH {
            return Err("HTTP request preview nesting limit exceeded.".to_string());
        }
        self.charge_scan(1)?;
        match value {
            Value::Object(fields) => {
                let named_secret = fields
                    .get("name")
                    .and_then(Value::as_str)
                    .is_some_and(secret_field);
                let mut shown = Map::new();
                for (key, value) in fields {
                    let masked = secret_field(key) || (named_secret && key == "value");
                    let key = self.text(key)?;
                    let value = if masked {
                        Value::String(HIDDEN.into())
                    } else {
                        self.value(value, depth + 1)?
                    };
                    if shown.insert(key, value).is_some() {
                        return Err("Redacted request field names would overlap.".to_string());
                    }
                }
                Ok(Value::Object(shown))
            }
            Value::Array(items) => {
                let named_secret = items
                    .first()
                    .and_then(Value::as_str)
                    .is_some_and(secret_field);
                items
                    .iter()
                    .enumerate()
                    .map(|(index, value)| {
                        if index == 1 && named_secret {
                            Ok(Value::String(HIDDEN.into()))
                        } else {
                            self.value(value, depth + 1)
                        }
                    })
                    .collect()
            }
            Value::String(text) => Ok(Value::String(self.text(text)?)),
            other => Ok(other.clone()),
        }
    }

    fn text(&self, input: &str) -> Result<String, String> {
        Ok(render_spans(input, &self.text_spans(input, 0)?))
    }

    fn text_spans(&self, input: &str, depth: usize) -> Result<Vec<Span>, String> {
        if depth > HTTP_PREVIEW_NESTING_LIMIT {
            return Err("HTTP request preview nesting limit exceeded.".to_string());
        }
        self.charge_scan(input.len())?;
        let trimmed = input.trim();
        let mut fragments = Vec::new();
        let mut ends = HashMap::new();
        if trimmed.starts_with('"')
            && let Ok(raw) = serde_json::from_str::<&RawValue>(trimmed)
        {
            let start = input.len() - input.trim_start().len();
            fragments.push((start, raw));
        } else {
            let mut offset = 0;
            for start in opening_positions(input) {
                if start < offset {
                    continue;
                }
                let end = if let Some(end) = ends.get(&start) {
                    *end
                } else {
                    let end = record_matching_ends(input, start, |opening, end| {
                        ends.insert(opening, end);
                    });
                    self.charge_scan(end.unwrap_or(input.len()) - start)?;
                    end
                };
                if let Some(end) = end {
                    // Malformed candidates can overlap even with cached bracket boundaries.
                    self.charge_scan(end - start)?;
                    if let Ok(raw) = serde_json::from_str::<&RawValue>(&input[start..end]) {
                        fragments.push((start, raw));
                        offset = end;
                    }
                }
            }
        }
        let plain = |offset| {
            let index = fragments.partition_point(|(start, _)| *start <= offset);
            index == 0 || offset >= fragments[index - 1].0 + fragments[index - 1].1.get().len()
        };

        let mut spans = Vec::new();
        let urls: Vec<_> = preview_url_re()
            .find_iter(input)
            .filter(|m| plain(m.start()))
            .collect();
        let outside_urls = |offset| {
            let index = urls.partition_point(|url| url.start() <= offset);
            index == 0 || offset >= urls[index - 1].end()
        };
        for_each_credential_span(input, |start, end| {
            if plain(start) && outside_urls(start) {
                push_span(&mut spans, start, end, HIDDEN);
            }
        });
        for_each_secret_assignment(input, |key, start, end| {
            if plain(key) && outside_urls(key) {
                let end = fragments
                    .binary_search_by_key(&start, |(offset, _)| *offset)
                    .map_or(end, |i| end.max(start + fragments[i].1.get().len()));
                push_span(&mut spans, start, end, HIDDEN);
            }
        });
        self.credential_literals(input, |start, end| {
            if plain(start) {
                push_span(&mut spans, start, end, HIDDEN);
            }
        });

        for url in &urls {
            self.url_spans(url.as_str(), url.start(), depth, &mut spans)?;
        }
        for pair in preview_query_re().captures_iter(input) {
            let start = pair.get(0).expect("query pair").start();
            if plain(start) && outside_urls(start) {
                self.query_span(&pair, 0, depth, &mut spans)?;
            }
        }

        for (start, raw) in fragments {
            self.json_spans(raw, start, &ends, depth, &mut spans)?;
        }
        Ok(spans)
    }

    fn url_spans(
        &self,
        url: &str,
        base: usize,
        depth: usize,
        spans: &mut Vec<Span>,
    ) -> Result<(), String> {
        if depth > HTTP_PREVIEW_NESTING_LIMIT {
            return Err("HTTP request preview nesting limit exceeded.".to_string());
        }
        self.charge_scan(url.len())?;
        let scheme_end = url.find("://").expect("URL scheme matched") + 3;
        let rest = &url[scheme_end..];
        let authority_end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
        if let Some(at) = rest[..authority_end].rfind('@') {
            push_span(spans, base + scheme_end, base + scheme_end + at, HIDDEN);
        }
        let target = &rest[authority_end..];
        let base = base + scheme_end + authority_end;
        let path_end = target.find(['?', '#']).unwrap_or(target.len());
        self.encoded_url_spans(&target[..path_end], base, false, depth, spans)?;
        for pair in preview_query_re().captures_iter(&target[path_end..]) {
            self.query_span(&pair, base + path_end, depth, spans)?;
        }
        Ok(())
    }

    fn query_span(
        &self,
        pair: &regex::Captures<'_>,
        base: usize,
        depth: usize,
        spans: &mut Vec<Span>,
    ) -> Result<(), String> {
        let name = percent_decode(&pair[1]).to_ascii_lowercase();
        let value = pair.get(2).expect("query value");
        if secret_field(&name)
            || matches!(
                name.as_str(),
                "signature" | "sig" | "x-amz-signature" | "x-goog-signature"
            )
        {
            push_span(spans, base + value.start(), base + value.end(), HIDDEN);
        } else {
            let base = base + value.start();
            self.nested_url_spans(value.as_str(), base, depth + 1, spans)?;
            self.encoded_url_spans(value.as_str(), base, true, depth, spans)?;
        }
        Ok(())
    }

    fn nested_url_spans(
        &self,
        input: &str,
        base: usize,
        depth: usize,
        spans: &mut Vec<Span>,
    ) -> Result<(), String> {
        for url in preview_url_re().find_iter(input) {
            self.url_spans(url.as_str(), base + url.start(), depth, spans)?;
        }
        Ok(())
    }

    fn credential_literals(&self, text: &str, mut add: impl FnMut(usize, usize)) {
        for token in token_shapes_re().find_iter(text) {
            add(token.start(), token.end());
        }
        self.text.for_each_literal_span(text, add);
    }

    fn encoded_url_spans(
        &self,
        component: &str,
        base: usize,
        form_encoded: bool,
        depth: usize,
        spans: &mut Vec<Span>,
    ) -> Result<(), String> {
        if !(component.contains('%') || (form_encoded && component.contains('+'))) {
            return Ok(());
        }
        self.charge_scan(component.len())?;
        let mut offsets = Vec::new();
        let mut bytes = Vec::new();
        let mut index = 0;
        while index < component.len() {
            offsets.push(index);
            let byte = component.as_bytes()[index];
            if byte == b'%'
                && let Some(hex) = component.get(index + 1..index + 3)
                && let Ok(byte) = u8::from_str_radix(hex, 16)
            {
                bytes.push(byte);
                index += 3;
            } else {
                bytes.push(if form_encoded && byte == b'+' {
                    b' '
                } else {
                    byte
                });
                index += 1;
            }
        }
        offsets.push(component.len());
        if form_encoded {
            // Invalid escaped bytes can still be part of a nested URL's userinfo or query.
            // Preserve their width and keep them from becoming URL delimiters.
            let mut rest = bytes.as_mut_slice();
            while let Err(error) = std::str::from_utf8(rest) {
                let start = error.valid_up_to();
                let end = start + error.error_len().unwrap_or(rest.len() - start);
                rest[start..end].fill(b'~');
                rest = &mut rest[end..];
            }
        }
        let mut offset = 0;
        for chunk in bytes.utf8_chunks() {
            let decoded = chunk.valid();
            self.credential_literals(decoded, |start, end| {
                push_span(
                    spans,
                    base + offsets[offset + start],
                    base + offsets[offset + end],
                    HIDDEN,
                );
            });
            if form_encoded {
                let mut nested = Vec::new();
                self.nested_url_spans(decoded, 0, depth + 1, &mut nested)?;
                for span in nested {
                    push_span(
                        spans,
                        base + offsets[offset + span.start],
                        base + offsets[offset + span.end],
                        &span.replacement,
                    );
                }
            }
            offset += decoded.len() + chunk.invalid().len();
        }
        Ok(())
    }

    fn json_spans<'a>(
        &self,
        raw: &'a RawValue,
        start: usize,
        ends: &HashMap<usize, Option<usize>>,
        depth: usize,
        spans: &mut Vec<Span>,
    ) -> Result<(), String> {
        let fragment = raw.get();
        let offset_of = |part: &str| start + (part.as_ptr() as usize - fragment.as_ptr() as usize);
        // Use the indexed container boundaries so a deep value is scanned once.
        let take_value = |rest: &mut &'a str| {
            *rest = rest.trim_start();
            let offset = offset_of(rest);
            if let Some(Some(end)) = ends.get(&offset) {
                let (value, after) = (*rest).split_at(end - offset);
                *rest = after;
                Ok(value)
            } else {
                take_raw_json(rest)
            }
        };
        let mut pending = vec![fragment];
        while let Some(raw) = pending.pop() {
            let base = offset_of(raw);
            if raw.starts_with('"') {
                let decoded =
                    serde_json::from_str::<String>(raw).map_err(|error| error.to_string())?;
                let inside = self.text_spans(&decoded, depth + 1)?;
                if inside.is_empty() {
                    continue;
                }
                let offsets = raw
                    .contains('\\')
                    .then(|| json_string_offsets(raw, &decoded));
                let offset = |i| base + offsets.as_ref().map_or(i + 1, |offsets| offsets[i]);
                for span in inside {
                    let replacement = serde_json::to_string(&span.replacement)
                        .map_err(|error| error.to_string())?;
                    push_span(
                        spans,
                        offset(span.start),
                        offset(span.end),
                        &replacement[1..replacement.len() - 1],
                    );
                }
            } else if raw.starts_with(['{', '[']) {
                let object = raw.starts_with('{');
                let mut rest = &raw[1..];
                let mut children = Vec::new();
                while !rest.trim_start().starts_with(['}', ']']) {
                    let key = if object {
                        let key = take_raw_json(&mut rest)?;
                        rest = rest
                            .trim_start()
                            .strip_prefix(':')
                            .ok_or("Missing JSON member separator.")?;
                        pending.push(key);
                        Some(
                            serde_json::from_str::<String>(key)
                                .map_err(|error| error.to_string())?,
                        )
                    } else {
                        None
                    };
                    children.push((key, take_value(&mut rest)?));
                    rest = rest.trim_start();
                    if let Some(after) = rest.strip_prefix(',') {
                        rest = after;
                    }
                }
                let named_secret = |value: &str| {
                    serde_json::from_str::<String>(value).is_ok_and(|name| secret_field(&name))
                };
                let secret_pair = !object
                    && children
                        .first()
                        .is_some_and(|(_, value)| named_secret(value));
                let secret_object = object
                    && children
                        .iter()
                        .any(|(key, value)| key.as_deref() == Some("name") && named_secret(value));
                for (index, (key, value)) in children.into_iter().enumerate() {
                    if (secret_pair && index == 1)
                        || key.as_deref().is_some_and(|key| {
                            secret_field(key) || (secret_object && key == "value")
                        })
                    {
                        let offset = offset_of(value);
                        push_span(spans, offset, offset + value.len(), r#""[redacted]""#);
                    } else {
                        pending.push(value);
                    }
                }
            }
        }
        Ok(())
    }
}

fn take_raw_json<'a>(rest: &mut &'a str) -> Result<&'a str, String> {
    let mut values = serde_json::Deserializer::from_str(rest).into_iter::<&RawValue>();
    let raw = values
        .next()
        .ok_or("Missing JSON value.")?
        .map_err(|error| error.to_string())?;
    *rest = &rest[values.byte_offset()..];
    Ok(raw.get())
}

// Keep untouched escape sequences when replacing text inside a JSON string.
fn json_string_offsets(raw: &str, decoded: &str) -> Vec<usize> {
    let bytes = raw.as_bytes();
    let mut offsets = vec![1; decoded.len() + 1];
    let mut index = 1;
    for (offset, ch) in decoded.char_indices() {
        index += if bytes[index] != b'\\' {
            ch.len_utf8()
        } else if bytes[index + 1] != b'u' {
            2
        } else if ch.len_utf16() == 1 {
            6
        } else {
            12
        };
        offsets[offset + ch.len_utf8()] = index;
    }
    offsets
}

fn preview_url_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r#"(?i)https?://[^\s"'<>]+"#).expect("preview URL regex"))
}

fn preview_query_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r#"[?&#]([^?&#=\s"'<>]+)=([^&#\s"'<>]*)"#).expect("preview query regex")
    })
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
    record_matching_ends(text, start, |_, _| {})
}

fn record_matching_ends(
    text: &str,
    start: usize,
    mut record: impl FnMut(usize, Option<usize>),
) -> Option<usize> {
    let bytes = text.as_bytes();
    let mut stack = Vec::new();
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
            stack.push((i, if b == b'{' { b'}' } else { b']' }));
        } else if b == b'}' || b == b']' {
            let (opening, close) = stack.pop()?;
            if close != b {
                record(opening, None);
                break;
            }
            record(opening, Some(i + 1));
            if stack.is_empty() {
                return Some(i + 1);
            }
        }
        i += 1;
    }
    for (opening, _) in stack {
        record(opening, None);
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
    redact_with_limits(
        value,
        secrets,
        Limits::new(string_limit, payload_limit, None),
    )
}

// The generic diagnostic filter skips short values. Model-facing results
// include short local credentials, subject to the shared single-character rule.
const TOOL_SECRET_MINIMUM: usize = 2;

pub(crate) fn redact_tool_value(value: &Value, secrets: &[String]) -> Value {
    redact_with_limits(
        value,
        secrets,
        Limits::new(None, None, Some(TOOL_SECRET_MINIMUM)),
    )
}

pub(crate) fn redact_tool_text(text: &str, secrets: &[String]) -> String {
    TextRedactor::with_minimum(secrets, TOOL_SECRET_MINIMUM).redact(text)
}

fn redact_with_limits(value: &Value, secrets: &[String], limits: Limits) -> Value {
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
        .filter(|(key, value)| {
            !value.is_empty()
                && !matches!(key.as_str(), "PWD" | "OLDPWD")
                && env_secret_key_re().is_match(key)
        })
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

/// Secret values the server already holds for model-facing tool output.
pub(crate) fn known_tool_secrets(models: Option<&crate::models::Models>) -> Vec<String> {
    let mut secrets = environment_secrets_from_process();
    if let Some(models) = models {
        models.append_credential_secrets(&mut secrets);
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
    fn short_tool_credentials_are_masked_in_text_and_structured_results() {
        let secrets = vec!["a7b3".into()];
        assert_eq!(redact_tool_text("value a7b3", &secrets), "value [redacted]");
        assert_eq!(
            redact_tool_value(&json!({"result": "a7b3"}), &secrets),
            json!({"result":"[redacted]"})
        );
    }

    #[test]
    fn http_preview_keeps_body_values_and_embedded_json_spelling() {
        let body = json!({
            "text": r#"Ticket [10:30] [[Page]] [2026-12-13] done: { "password": ["fixture"], "title" : "\u0041" } end"#,
            "emptyObject": "{}",
            "nestedJson": r#"{"note":"{\"pass\u0077ord\":\"hidden\",\"keep\" : \"\\u0041\"}"}"#,
            "nested": {"metadata": {"apiToken": {"secretPayload": "hidden"}, "keep": 42}},
            "header": {"name": "X-API-Key", "value": "hidden", "keep": true},
            "pair": ["clientSecret", "hidden", 3],
            "values": (0..101).collect::<Vec<_>>(),
            "base64": "Y29udGVudA==",
            "binaryUrl": "data:text/plain;base64,Y29udGVudA==",
            "large": "x".repeat(9000),
        });
        let mut expected = body.clone();
        expected["text"] = json!(
            r#"Ticket [10:30] [[Page]] [2026-12-13] done: { "password": "[redacted]", "title" : "\u0041" } end"#
        );
        expected["nestedJson"] =
            json!(r#"{"note":"{\"pass\u0077ord\":\"[redacted]\",\"keep\" : \"\\u0041\"}"}"#);
        expected["nested"]["metadata"]["apiToken"] = json!(HIDDEN);
        expected["header"]["value"] = json!(HIDDEN);
        expected["pair"][1] = json!(HIDDEN);
        assert_eq!(redact_http_preview(&body, &[]).unwrap(), expected);
    }

    #[test]
    fn http_preview_preserves_deep_embedded_json_around_a_secret() {
        let open = "[".repeat(200);
        let close = "]".repeat(200);
        let original = format!(r#"{open}{{"password": "fixture", "keep": 1}}{close}"#);
        let expected = format!(r#"{open}{{"password": "[redacted]", "keep": 1}}{close}"#);
        assert_eq!(
            redact_http_preview(&json!(original), &[]).unwrap(),
            json!(expected)
        );
    }

    #[test]
    fn http_preview_masks_secrets_without_hiding_route_or_state_and_code() {
        let body = json!({
            "url": "https://example.test/approvals/expense-9/approve?state=closed&code=ok&api%5Fkey=hidden&ref=env%20secret&x-amz-signature=hidden",
            "documentUrl": "https://example.test/vault/s%6b-abcdefghijklmnop/reject",
            "pathAssignment": "https://example.test/credentials/confirm&password=reset/approve",
            "userinfo": "See https://user:password@example.test/items",
            "header": "Authorization: Bearer fixture-value\nkeep this",
            "assignment": "password=fixture-value keep this",
            "known": "before env secret after",
            "tokenQuery": "https://example.test/?state=review%20s%6b-abcdefghijklmnop%20after&code=ok",
            "formUrl": "https://example.test/?state=open+env+secret+review"
        });
        let shown = redact_http_preview(&body, &["env secret".into()]).unwrap();
        assert_eq!(
            shown,
            json!({
                "url": "https://example.test/approvals/expense-9/approve?state=closed&code=ok&api%5Fkey=[redacted]&ref=[redacted]&x-amz-signature=[redacted]",
                "documentUrl": "https://example.test/vault/[redacted]/reject",
                "pathAssignment": body["pathAssignment"],
                "userinfo": "See https://[redacted]@example.test/items",
                "header": "[redacted]\nkeep this",
                "assignment": "password=[redacted] keep this",
                "known": "before [redacted] after",
                "tokenQuery": "https://example.test/?state=review%20[redacted]%20after&code=ok",
                "formUrl": "https://example.test/?state=open+[redacted]+review"
            })
        );
    }

    #[test]
    fn http_preview_shows_plain_query_keys_and_masks_google_key_shapes() {
        let body = json!({
            "issue": "https://example.test/issues?key=PROJ-12",
            "google": "https://example.test/search?key=AIza01234567890123456789012345678901234",
        });
        assert_eq!(
            redact_http_preview(&body, &[]).unwrap(),
            json!({
                "issue": body["issue"],
                "google": "https://example.test/search?key=[redacted]",
            })
        );
    }

    #[test]
    fn http_preview_masks_credentials_in_plain_and_encoded_nested_urls() {
        let body = json!({
            "query": "https://example.test/?callback=https://hooks.test/in?token=private%26value&key=PROJ-12",
            "userinfo": "https://example.test/?target=https://user:password@host.test/path&keep=yes",
            "encodedQuery": "https://example.test/?callback=https%3A%2F%2Fhooks.test%2Fin%3Ftoken%3Dprivate%26key%3DPROJ-12&keep=yes",
            "encodedUserinfo": "https://example.test/?target=https%3A%2F%2Fuser%3Apassword%40host.test%2Fpath&keep=yes",
            "encodedInvalidUtf8": "https://example.test/?target=https%3A%2F%2Fuser%3Apa%FFssword%40host.test%2Fpath",
        });
        assert_eq!(
            redact_http_preview(&body, &[]).unwrap(),
            json!({
                "query": "https://example.test/?callback=https://hooks.test/in?token=[redacted]&key=PROJ-12",
                "userinfo": "https://example.test/?target=https://[redacted]@host.test/path&keep=yes",
                "encodedQuery": "https://example.test/?callback=https%3A%2F%2Fhooks.test%2Fin%3Ftoken%3D[redacted]%26key%3DPROJ-12&keep=yes",
                "encodedUserinfo": "https://example.test/?target=https%3A%2F%2F[redacted]%40host.test%2Fpath&keep=yes",
                "encodedInvalidUtf8": "https://example.test/?target=https%3A%2F%2F[redacted]%40host.test%2Fpath",
            })
        );
    }

    #[test]
    fn http_preview_keeps_short_literals_and_working_directories_visible() {
        let env = [
            ("DATABASE_URL", "postgres://u:cat@h/db"),
            ("PWD", "/"),
            ("OLDPWD", "/old/workdir"),
            ("DB_PWD", "fixture-db-password"),
        ]
        .map(|(name, value)| (name.into(), value.into()));
        let secrets = environment_secrets(&env);
        assert_eq!(
            secrets,
            ["fixture-db-password", "postgres://u:cat@h/db", "cat"]
        );
        let body = json!("https://example.test/category/old/workdir fixture-db-password");
        assert_eq!(
            redact_http_preview(&body, &secrets).unwrap(),
            json!("https://example.test/category/old/workdir [redacted]")
        );
    }

    #[test]
    fn http_preview_refuses_overlapping_json_candidates_after_the_scan_limit() {
        let input = format!("{}x{}", "[".repeat(100_000), "]".repeat(100_000));
        assert_eq!(
            redact_http_preview(&json!(input), &[]).unwrap_err(),
            "HTTP request preview scan limit exceeded."
        );
    }

    #[test]
    fn http_preview_refuses_excessive_json_inside_strings() {
        let mut input = r#"{"token":"private"}"#.to_string();
        for _ in 0..=HTTP_PREVIEW_NESTING_LIMIT {
            input = serde_json::to_string(&input).unwrap();
        }
        assert_eq!(
            redact_http_preview(&json!(input), &[]).unwrap_err(),
            "HTTP request preview nesting limit exceeded."
        );
    }

    #[test]
    fn http_preview_redacts_every_occurrence_in_a_large_string() {
        let input = "password=fixture-value\n".repeat(4100);
        let shown = redact_http_preview(&json!(input), &[]).unwrap();
        assert_eq!(shown, json!("password=[redacted]\n".repeat(4100)));
    }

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
    fn one_character_secrets_are_never_redacted() {
        // Upstream f7f42b23 single-character-literal case: with a
        // 1-byte minimum the char-count filter is what keeps a
        // one-character secret from gutting ordinary text.
        let redactor = TextRedactor::with_minimum(&["v".to_string(), "😀".to_string()], 1);
        let out = redactor.redact("The selected model is unavailable. Provider: nvidia 😀");
        assert!(out.contains("unavailable"), "{out}");
        assert!(out.contains("Provider: nvidia"), "{out}");
        assert!(out.contains("😀"), "{out}");
        // Two characters still redact at the same minimum.
        let two = TextRedactor::with_minimum(&["xx".to_string()], 1);
        let out = two.redact("value xx end");
        assert!(!out.contains("xx"), "{out}");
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
