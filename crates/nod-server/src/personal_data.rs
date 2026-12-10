//! Port of upstream `src/server/personal-data.ts`: personal-data
//! detectors (cards, IBANs, national ids, wallets, emails, IPs,
//! MACs), JSON personal-field scrubbing, and owner-name redaction.
//! Detector lookarounds/backreferences that the `regex` crate
//! cannot express are emulated with boundary checks on the match.
//! Phone-number detection (upstream `libphonenumber-js`) has no
//! selected Rust equivalent and is omitted; see docs/06.

use regex::Regex;
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};
use std::sync::OnceLock;

#[derive(Debug, Clone, Default)]
pub struct PersonalProfile {
    pub names: Vec<String>,
    pub region: Option<String>,
}

fn iban_length(country: &str) -> Option<usize> {
    let table = "AD24 AE23 AL28 AT20 AZ28 BA20 BE16 BG22 BH22 BI27 BR29 BY28 CH21 CR22 CY28 CZ24 DE22 DJ27 DK18 DO28 EE20 EG29 ES24 FI18 FK18 FO18 FR27 GB22 GE22 GI23 GL18 GR27 GT28 HN28 HR21 HU28 IE22 IL23 IQ23 IS26 IT27 JO30 KW30 KZ20 LB28 LC32 LI21 LT20 LU20 LV21 LY25 MC27 MD24 ME22 MK19 MN20 MR27 MT31 MU30 NI28 NL18 NO15 OM23 PK24 PL28 PS29 PT25 QA29 RO24 RS22 RU33 SA24 SC31 SD18 SE24 SI19 SK24 SM27 SO23 ST25 SV28 TL23 TN24 TR26 UA29 VA22 VG24 XK20 YE30";
    table.split(' ').find_map(|entry| {
        if entry.starts_with(country) {
            entry[2..].parse().ok()
        } else {
            None
        }
    })
}

const PERSONAL_KEYS: &[&str] = &[
    "firstname",
    "lastname",
    "fullname",
    "displayname",
    "givenname",
    "familyname",
    "middlename",
    "surname",
    "nickname",
    "birthday",
    "birthdate",
    "dateofbirth",
    "dob",
    "address",
    "homeaddress",
    "streetaddress",
    "formattedaddress",
    "street",
    "addressline1",
    "addressline2",
    "postalcode",
    "postcode",
    "zipcode",
    "zip",
    "phone",
    "phonenumber",
    "phonenumbers",
    "mobile",
    "mobilephone",
    "telephone",
    "tel",
    "fax",
    "email",
    "emailaddress",
    "ssn",
    "taxid",
    "nationalid",
    "passport",
    "passportnumber",
    "iban",
];

pub fn personal_key(key: &str) -> bool {
    let stripped: String = key
        .chars()
        .filter(|c| c.is_ascii_alphanumeric())
        .collect::<String>()
        .to_lowercase();
    PERSONAL_KEYS.contains(&stripped.as_str())
}

fn luhn(digits: &str) -> bool {
    let mut sum = 0u32;
    for (index, c) in digits.chars().rev().enumerate() {
        let mut digit = c.to_digit(10).unwrap_or(0);
        if index % 2 == 1 {
            digit *= 2;
            if digit > 9 {
                digit -= 9;
            }
        }
        sum += digit;
    }
    sum.is_multiple_of(10)
}

fn card_issuer(digits: &str) -> bool {
    let number = |slice: &str| slice.parse::<u32>().unwrap_or(0);
    let two = number(&digits[0..2.min(digits.len())]);
    let four = number(&digits[0..4.min(digits.len())]);
    let three = number(&digits[0..3.min(digits.len())]);
    digits.starts_with('4')
        || (51..=55).contains(&two)
        || (2221..=2720).contains(&four)
        || two == 34
        || two == 37
        || (300..=305).contains(&three)
        || two == 36
        || two == 38
        || four == 6011
        || two == 65
        || (644..=649).contains(&three)
        || (3528..=3589).contains(&four)
        || (56..=69).contains(&two)
}

pub fn card_number(candidate: &str) -> bool {
    let digits: String = candidate.chars().filter(|c| c.is_ascii_digit()).collect();
    (13..=19).contains(&digits.len()) && card_issuer(&digits) && luhn(&digits)
}

fn mod97(value: &str) -> u32 {
    let mut remainder = 0u32;
    for c in value.chars() {
        let code = if c.is_ascii_uppercase() {
            (c as u32 - 'A' as u32 + 10).to_string()
        } else {
            c.to_string()
        };
        for digit in code.chars() {
            remainder = (remainder * 10 + digit.to_digit(10).unwrap_or(0)) % 97;
        }
    }
    remainder
}

fn iban(candidate: &str) -> bool {
    let compact: String = candidate
        .chars()
        .filter(|c| *c != ' ' && *c != '-')
        .collect::<String>()
        .to_uppercase();
    if compact.len() < 4 {
        return false;
    }
    iban_length(&compact[0..2]) == Some(compact.len())
        && mod97(&format!("{}{}", &compact[4..], &compact[..4])) == 1
}

fn spanish_id(candidate: &str) -> bool {
    let compact: String = candidate.replace('-', "").to_uppercase().chars().collect();
    let mut number: String = compact.clone();
    if let Some(first) = compact.chars().next()
        && matches!(first, 'X' | 'Y' | 'Z')
    {
        let replaced = "XYZ".find(first).unwrap().to_string();
        number = format!("{replaced}{}", &compact[first.len_utf8()..]);
    }
    let Some(last) = number.chars().last() else {
        return false;
    };
    let head: String = number.chars().take(number.chars().count() - 1).collect();
    let Ok(index) = head.parse::<usize>() else {
        return false;
    };
    "TRWAGMYFPDXBNJZSQVHLCKE".chars().nth(index % 23) == Some(last)
}

fn cpf(candidate: &str) -> bool {
    let digits: Vec<u32> = candidate
        .chars()
        .filter(|c| c.is_ascii_digit())
        .filter_map(|c| c.to_digit(10))
        .collect();
    if digits.len() != 11 || digits.iter().all(|d| *d == digits[0]) {
        return false;
    }
    let check = |length: usize| -> bool {
        let sum: u32 = (0..length)
            .map(|i| digits[i] * (length as u32 + 1 - i as u32))
            .sum();
        ((sum * 10) % 11) % 10 == digits[length]
    };
    check(9) && check(10)
}

const VERHOEFF_MULTIPLY: [&str; 10] = [
    "0123456789",
    "1234067895",
    "2340178956",
    "3401289567",
    "4012395678",
    "5987604321",
    "6598710432",
    "7659821043",
    "8765932104",
    "9876543210",
];
const VERHOEFF_PERMUTE: [&str; 8] = [
    "0123456789",
    "1576283094",
    "5803796142",
    "8916043527",
    "9453126870",
    "4286573901",
    "2793806415",
    "7046913258",
];

fn aadhaar(candidate: &str) -> bool {
    let digits: Vec<u32> = candidate
        .chars()
        .filter(|c| c.is_ascii_digit())
        .filter_map(|c| c.to_digit(10))
        .collect();
    let mut check = 0usize;
    for (index, digit) in digits.iter().rev().enumerate() {
        let permuted = VERHOEFF_PERMUTE[index % 8]
            .chars()
            .nth(*digit as usize)
            .unwrap_or('0')
            .to_digit(10)
            .unwrap_or(0) as usize;
        check = VERHOEFF_MULTIPLY[check]
            .chars()
            .nth(permuted)
            .unwrap_or('0')
            .to_digit(10)
            .unwrap_or(0) as usize;
    }
    check == 0
}

const BASE58: &[u8] = b"123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz";

fn bitcoin_legacy(candidate: &str) -> bool {
    // Base58 decode into big-endian bytes.
    let mut bytes: Vec<u8> = Vec::new();
    for c in candidate.chars() {
        let Some(&value) = BASE58.iter().find(|&&b| b as char == c) else {
            return false;
        };
        let mut carry = (value - b'1') as u32;
        for byte in bytes.iter_mut().rev() {
            let current = *byte as u32 * 58 + carry;
            *byte = (current % 256) as u8;
            carry = current / 256;
        }
        while carry > 0 {
            bytes.insert(0, (carry % 256) as u8);
            carry /= 256;
        }
    }
    // Leading '1's are leading zero bytes (already implicit: the
    // numeric conversion drops them; pad back to 25).
    let leading_ones = candidate.chars().take_while(|c| *c == '1').count();
    let mut padded = vec![0u8; leading_ones];
    padded.extend_from_slice(&bytes);
    if padded.len() != 25 {
        if padded.len() > 25 {
            return false;
        }
        padded.insert(0, 0);
        while padded.len() < 25 {
            padded.insert(0, 0);
        }
    }
    let first = Sha256::digest(&padded[..21]);
    let digest = Sha256::digest(first);
    digest[..4] == padded[21..25]
}

const BECH32_CHARSET: &[u8] = b"qpzry9x8gf2tvdw0s3jn54khce6mua7l";

fn bitcoin_segwit(candidate: &str) -> bool {
    let address = candidate.to_lowercase();
    let Some(separator) = address.rfind('1') else {
        return false;
    };
    let values: Vec<i64> = address[separator + 1..]
        .bytes()
        .map(|b| {
            BECH32_CHARSET
                .iter()
                .position(|&c| c == b)
                .map(|i| i as i64)
                .unwrap_or(-1)
        })
        .collect();
    if values.iter().any(|v| *v < 0) {
        return false;
    }
    let prefix = &address[..separator];
    let mut expanded: Vec<i64> = prefix.bytes().map(|b| (b >> 5) as i64).collect();
    expanded.push(0);
    expanded.extend(prefix.bytes().map(|b| (b & 31) as i64));
    expanded.extend_from_slice(&values);
    const GENERATOR: [u32; 5] = [0x3b6a57b2, 0x26508e6d, 0x1ea119fa, 0x3d4233dd, 0x2a1462b3];
    let mut checksum: u32 = 1;
    for value in expanded {
        let top = checksum >> 25;
        checksum = ((checksum & 0x1ffffff) << 5) ^ value as u32;
        for (bit, generator) in GENERATOR.iter().enumerate() {
            if (top >> bit) & 1 == 1 {
                checksum ^= generator;
            }
        }
    }
    checksum == 1 || checksum == 0x2bc830a3
}

fn ip_address(candidate: &str) -> bool {
    if let Ok(v4) = candidate.parse::<std::net::Ipv4Addr>() {
        let octets = v4.octets();
        if octets[0] == 127 || octets == [0, 0, 0, 0] {
            return false;
        }
        // Node's isIP rejects leading-zero octets.
        return candidate
            .split('.')
            .all(|part| part.len() == 1 || !part.starts_with('0'));
    }
    if let Ok(v6) = candidate.parse::<std::net::Ipv6Addr>() {
        return !v6.is_unspecified() && !v6.is_loopback();
    }
    false
}

const EMAIL_PATTERN: &str =
    r"[\p{L}\p{N}._%+-]{1,64}@(?:[\p{L}\p{N}](?:[\p{L}\p{N}-]{0,61}[\p{L}\p{N}])?\.)+\p{L}{2,24}";

struct Detector {
    regex: Regex,
    replacement: &'static str,
    valid: Option<fn(&str) -> bool>,
    /// Boundary guard applied to (char before, char after) the match.
    boundary: DetectorBoundary,
}

#[derive(Clone, Copy, PartialEq)]
enum DetectorBoundary {
    None,
    /// Bare email: prev not in [\p{L}\p{N}._%+-], next not word or '-'.
    Email,
    /// Card: prev not [\p{N}\p{L}.-], next not [\p{N}\p{L}-].
    Card,
    /// IPv4: prev not digit/dot, next not digit or .alnum.
    Ipv4,
    /// IPv6: prev/next not word or ':'.
    Ipv6,
    /// SSN: internal lookahead groups checked post-match.
    Ssn,
    /// Sort code: forbidden two-letter prefixes checked post-match.
    SortCode,
    /// MAC: all separators must be identical.
    Mac,
}

fn is_word_char(c: char) -> bool {
    c.is_alphanumeric()
}

fn boundary_ok(
    kind: DetectorBoundary,
    text: &str,
    start: usize,
    end: usize,
    matched: &str,
) -> bool {
    let prev = text[..start].chars().next_back();
    let next = text[end..].chars().next();
    match kind {
        DetectorBoundary::None => true,
        DetectorBoundary::Email => {
            let prev_bad = prev
                .is_some_and(|c| c.is_alphanumeric() || matches!(c, '.' | '_' | '%' | '+' | '-'));
            let next_bad = next.is_some_and(|c| is_word_char(c) || c == '-');
            !prev_bad && !next_bad
        }
        DetectorBoundary::Card => {
            let prev_bad = prev.is_some_and(|c| c.is_alphanumeric() || matches!(c, '.' | '-'));
            let next_bad = next.is_some_and(|c| c.is_alphanumeric() || c == '-');
            !prev_bad && !next_bad
        }
        DetectorBoundary::Ipv4 => {
            let prev_bad = prev.is_some_and(|c| c.is_ascii_digit() || c == '.');
            let following = &text[end..];
            let next_bad = following.starts_with(|c: char| c.is_ascii_digit())
                || following
                    .strip_prefix('.')
                    .is_some_and(|rest| rest.starts_with(|c: char| c.is_alphanumeric()));
            !prev_bad && !next_bad
        }
        DetectorBoundary::Ipv6 => {
            let bad = |c: Option<char>| c.is_some_and(|c| is_word_char(c) || c == ':');
            !bad(prev) && !bad(next)
        }
        DetectorBoundary::Ssn => {
            let groups: Vec<&str> = matched.split(['-', ' ']).collect();
            groups.len() == 3
                && !matches!(groups[0], "000" | "666")
                && !groups[0].starts_with('9')
                && groups[1] != "00"
                && groups[2] != "0000"
        }
        DetectorBoundary::SortCode => {
            let prefix = &matched[..2];
            !matches!(prefix, "BG" | "GB" | "NK" | "KN" | "TN" | "NT" | "ZZ")
        }
        DetectorBoundary::Mac => {
            let separators: Vec<char> =
                matched.chars().filter(|c| *c == ':' || *c == '-').collect();
            separators.len() == 5 && separators.iter().all(|c| *c == separators[0])
        }
    }
}

fn detectors() -> &'static Vec<Detector> {
    static DETECTORS: OnceLock<Vec<Detector>> = OnceLock::new();
    DETECTORS.get_or_init(|| {
        let make = |pattern: String, replacement: &'static str, valid: Option<fn(&str) -> bool>, boundary: DetectorBoundary| Detector {
            regex: regex::RegexBuilder::new(&pattern)
                .size_limit(100_000_000)
                .build()
                .expect("detector regex"),
            replacement,
            valid,
            boundary,
        };
        vec![
            make(
                format!(r#"(?:"[^"\n]{{1,100}}"|\p{{L}}[\p{{L}}\p{{M}}'’.-]{{0,40}}(?:[ \t]+[\p{{L}}\p{{M}}'’.-]{{1,40}}){{0,4}})[ \t]*<[ \t]*{EMAIL_PATTERN}[ \t]*>"#),
                "[name] <[email]>",
                None,
                DetectorBoundary::None,
            ),
            make(EMAIL_PATTERN.to_string(), "[email]", None, DetectorBoundary::Email),
            make(r"\b(?:bc1|tb1)[a-z0-9]{11,71}\b".to_string(), "[wallet]", Some(bitcoin_segwit), DetectorBoundary::None),
            make(r"\b[13][1-9A-HJ-NP-Za-km-z]{25,34}\b".to_string(), "[wallet]", Some(bitcoin_legacy), DetectorBoundary::None),
            make(r"\b0x[0-9a-fA-F]{40}\b".to_string(), "[wallet]", None, DetectorBoundary::None),
            make(r"\b[A-Za-z]{2}\d{2}(?:[ -]?[A-Za-z0-9]){11,30}\b".to_string(), "[iban]", Some(iban), DetectorBoundary::None),
            make(r"\d(?:[ -]?\d){12,18}".to_string(), "[card]", Some(card_number), DetectorBoundary::Card),
            make(r"\b\d{3}[- ]\d{2}[- ]\d{4}\b".to_string(), "[id number]", None, DetectorBoundary::Ssn),
            make(r"\b(?:\d{8}-?[A-Za-z]|[XYZxyz]-?\d{7}-?[A-Za-z])\b".to_string(), "[id number]", Some(spanish_id), DetectorBoundary::None),
            make(r"\b\d{3}\.\d{3}\.\d{3}-\d{2}\b".to_string(), "[id number]", Some(cpf), DetectorBoundary::None),
            make(r"\b[A-CEGHJ-PR-TW-Z][A-CEGHJ-NPR-TW-Z] ?\d{2} ?\d{2} ?\d{2} ?[A-D]\b".to_string(), "[id number]", None, DetectorBoundary::SortCode),
            make(r"\b[2-9]\d{3}[ -]\d{4}[ -]\d{4}\b".to_string(), "[id number]", Some(aadhaar), DetectorBoundary::None),
            make(r"\b[0-9A-Fa-f]{2}[:-][0-9A-Fa-f]{2}(?:[:-][0-9A-Fa-f]{2}){4}\b".to_string(), "[mac]", None, DetectorBoundary::Mac),
            make(r"\d{1,3}(?:\.\d{1,3}){3}".to_string(), "[ip]", Some(ip_address), DetectorBoundary::Ipv4),
            make(r"(?:[0-9A-Fa-f]{0,4}:){2,7}[0-9A-Fa-f]{0,4}".to_string(), "[ip]", Some(ip_address), DetectorBoundary::Ipv6),
        ]
    })
}

fn valid_prefix_end(matched: &str, valid: Option<fn(&str) -> bool>) -> usize {
    let Some(valid) = valid else {
        return matched.len();
    };
    let mut end = matched.len();
    loop {
        if (end == matched.len() || matches!(matched.as_bytes().get(end), Some(b' ' | b'-')))
            && valid(&matched[..end])
        {
            return end;
        }
        if end == 0 {
            return 0;
        }
        end -= 1;
        while end > 0 && !matched.is_char_boundary(end) {
            end -= 1;
        }
    }
}

fn apply_detector(text: &str, detector: &Detector) -> String {
    let mut result = String::with_capacity(text.len());
    let mut offset = 0usize;
    for matched in detector.regex.find_iter(text) {
        if matched.start() < offset {
            continue;
        }
        if !boundary_ok(
            detector.boundary,
            text,
            matched.start(),
            matched.end(),
            matched.as_str(),
        ) {
            continue;
        }
        let prefix_len = valid_prefix_end(matched.as_str(), detector.valid);
        if prefix_len == 0 {
            continue;
        }
        result.push_str(&text[offset..matched.start()]);
        result.push_str(detector.replacement);
        result.push_str(&matched.as_str()[prefix_len..]);
        offset = matched.end();
    }
    result.push_str(&text[offset..]);
    result
}

fn value_end(text: &str, start: usize) -> Option<usize> {
    let first = text[start..].chars().next()?;
    if first == '"' {
        let mut escaped = false;
        for (index, c) in text[start..].char_indices().skip(1) {
            if escaped {
                escaped = false;
            } else if c == '\\' {
                escaped = true;
            } else if c == '"' {
                return Some(start + index + 1);
            }
        }
        return None;
    }
    if first == '{' || first == '[' {
        let mut depth = 0i32;
        let mut quoted = false;
        let mut escaped = false;
        for (index, c) in text[start..].char_indices() {
            if quoted {
                if escaped {
                    escaped = false;
                } else if c == '\\' {
                    escaped = true;
                } else if c == '"' {
                    quoted = false;
                }
            } else if c == '"' {
                quoted = true;
            } else if c == '{' || c == '[' {
                depth += 1;
            } else if c == '}' || c == ']' {
                depth -= 1;
                if depth == 0 {
                    return Some(start + index + c.len_utf8());
                }
            }
        }
        return None;
    }
    let rest = &text[start..];
    let taken: String = rest.chars().take(100).collect();
    let len = taken
        .char_indices()
        .take_while(|(_, c)| !matches!(c, ',' | '}' | ']') && !c.is_whitespace())
        .map(|(i, c)| i + c.len_utf8())
        .last()?;
    if len == 0 { None } else { Some(start + len) }
}

fn personal_value_ranges(text: &str) -> Vec<(usize, usize)> {
    let mut ranges = Vec::new();
    let bytes = text.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] != b'"' {
            i += 1;
            continue;
        }
        // Parse the quoted key (escapes allowed, <= 60 chars).
        let mut j = i + 1;
        let mut key = String::new();
        let mut closed = false;
        while j < bytes.len() {
            let b = bytes[j];
            if b == b'\\' {
                if j + 1 >= bytes.len() {
                    break;
                }
                key.push(bytes[j] as char);
                key.push(bytes[j + 1] as char);
                j += 2;
            } else if b == b'"' {
                closed = true;
                break;
            } else {
                // Push one UTF-8 char.
                let c = text[j..].chars().next().unwrap_or('\0');
                key.push(c);
                j += c.len_utf8();
            }
            if key.chars().count() > 60 {
                break;
            }
        }
        if !closed || key.chars().count() > 60 {
            i += 1;
            continue;
        }
        let mut k = j + 1;
        while k < bytes.len() && (bytes[k] as char).is_whitespace() {
            k += 1;
        }
        if k >= bytes.len() || bytes[k] != b':' {
            i = j + 1;
            continue;
        }
        k += 1;
        while k < bytes.len() && (bytes[k] as char).is_whitespace() {
            k += 1;
        }
        if personal_key(&key)
            && let Some(end) = value_end(text, k)
        {
            let raw = &text[k..end];
            if !matches!(raw, "null" | "\"\"" | "[]" | "{}") {
                ranges.push((k, end));
                i = end;
                continue;
            }
        }
        i = k.max(j + 1);
    }
    ranges
}

fn personal_values(text: &str) -> String {
    let mut result = String::with_capacity(text.len());
    let mut offset = 0usize;
    for (start, end) in personal_value_ranges(text) {
        result.push_str(&text[offset..start]);
        result.push_str("\"[personal]\"");
        offset = end;
    }
    result.push_str(&text[offset..]);
    result
}

/// Port of `withoutPersonalFields`.
pub fn without_personal_fields<F>(value: &Value, text: &F) -> Value
where
    F: Fn(&str) -> String,
{
    fn visit<F>(item: &Value, key: Option<&str>, text: &F) -> Value
    where
        F: Fn(&str) -> String,
    {
        if let Some(key) = key
            && personal_key(key)
            && !item.is_null()
            && item.as_str() != Some("")
        {
            return Value::String("[personal]".to_string());
        }
        match item {
            Value::String(s) => Value::String(text(s)),
            Value::Array(items) => {
                Value::Array(items.iter().map(|e| visit(e, None, text)).collect())
            }
            Value::Object(map) => {
                let mut result = Map::new();
                for (name, entry) in map {
                    result.insert(text(name), visit(entry, Some(name), text));
                }
                Value::Object(result)
            }
            other => other.clone(),
        }
    }
    visit(value, None, text)
}

fn owner_names_regex(names: &[String]) -> Option<Regex> {
    let mut variants: Vec<String> = Vec::new();
    for name in names {
        let clean: String = name.split_whitespace().collect::<Vec<_>>().join(" ");
        for part in std::iter::once(clean.clone()).chain(clean.split(' ').map(str::to_string)) {
            if part.chars().count() >= 3 && !variants.contains(&part) {
                variants.push(part);
            }
        }
    }
    variants.sort_by_key(|v| std::cmp::Reverse(v.len()));
    if variants.is_empty() {
        return None;
    }
    let pattern: Vec<String> = variants
        .iter()
        .map(|value| regex::escape(value).replace(' ', r"\s+"))
        .collect();
    Regex::new(&format!(r"(?i)(?:{})", pattern.join("|"))).ok()
}

fn is_word(c: char) -> bool {
    c.is_alphanumeric()
}

/// Personal-data text redactor (upstream `createPersonalDataRedactor`).
pub struct PersonalRedactor {
    names: Option<Regex>,
}

impl PersonalRedactor {
    pub fn new(profile: &PersonalProfile) -> Self {
        Self {
            names: owner_names_regex(&profile.names),
        }
    }

    pub fn redact(&self, input: &str) -> String {
        let mut text = personal_values(input);
        for detector in detectors() {
            text = apply_detector(&text, detector);
        }
        if let Some(names) = &self.names {
            let mut result = String::with_capacity(text.len());
            let mut offset = 0usize;
            for matched in names.find_iter(&text) {
                let prev_ok = text[..matched.start()]
                    .chars()
                    .next_back()
                    .is_none_or(|c| !is_word(c));
                let next_ok = text[matched.end()..]
                    .chars()
                    .next()
                    .is_none_or(|c| !is_word(c));
                if !prev_ok || !next_ok {
                    continue;
                }
                result.push_str(&text[offset..matched.start()]);
                result.push_str("[owner]");
                offset = matched.end();
            }
            result.push_str(&text[offset..]);
            text = result;
        }
        text
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn detectors_catch_cards_ibans_emails_ips() {
        let redactor = PersonalRedactor::new(&PersonalProfile::default());
        assert_eq!(
            redactor.redact("card 4111 1111 1111 1111 end"),
            "card [card] end"
        );
        assert!(
            redactor
                .redact("iban DE89370400440532013000")
                .contains("[iban]")
        );
        assert_eq!(
            redactor.redact("mail sam@example.org now"),
            "mail [email] now"
        );
        assert_eq!(redactor.redact("from 8.8.8.8 ok"), "from [ip] ok");
        assert_eq!(
            redactor.redact("loop 127.0.0.1 stays"),
            "loop 127.0.0.1 stays"
        );
        assert!(redactor.redact("mac 00:1B:44:11:3A:B7 x").contains("[mac]"));
        assert!(
            redactor
                .redact("ETH 0xde0B295669a9FD93d5F28D9Ec85E40f4cb697BAe")
                .contains("[wallet]")
        );
    }

    #[test]
    fn validators_match_upstream_rules() {
        assert!(card_number("4111111111111111"));
        assert!(!card_number("4111111111111112"));
        assert!(iban("DE89 3704 0044 0532 0130 00"));
        assert!(!iban("DE89 3704 0044 0532 0130 01"));
        assert!(cpf("529.982.247-25"));
        assert!(spanish_id("12345678Z"));
        assert!(bitcoin_segwit("bc1qw508d6qejxtdg4y5r3zarvary0c5xw7kv8f3t4"));
    }

    #[test]
    fn json_personal_fields_are_scrubbed() {
        let redactor = PersonalRedactor::new(&PersonalProfile::default());
        let out = redactor.redact(r#"{"email":"a@b.co","name":"Sam","keep":1}"#);
        assert!(!out.contains("a@b.co"), "{out}");
        assert!(out.contains("[personal]"), "{out}");
        assert!(out.contains("\"keep\":1"), "{out}");
    }

    #[test]
    fn without_personal_fields_replaces_known_keys() {
        let value = json!({ "phone": "123", "nested": { "ssn": "x", "ok": "fine" } });
        let out = without_personal_fields(&value, &|s: &str| s.to_string());
        assert_eq!(out["phone"], "[personal]");
        assert_eq!(out["nested"]["ssn"], "[personal]");
        assert_eq!(out["nested"]["ok"], "fine");
    }

    #[test]
    fn owner_names_are_redacted_with_word_boundaries() {
        let profile = PersonalProfile {
            names: vec!["Ada Lovelace".to_string()],
            region: None,
        };
        let redactor = PersonalRedactor::new(&profile);
        assert_eq!(redactor.redact("Ada wrote"), "[owner] wrote");
        assert_eq!(redactor.redact("Adamad"), "Adamad");
    }
}
