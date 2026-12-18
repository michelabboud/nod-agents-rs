//! `contact`: vCard (.vcf) contact cards, version 3.0 (default; what phones
//! import most reliably) or 4.0.
//!
//! Written in-house: the format is small, and the crates that write it
//! either pull in far more than they give or do not fold lines. Every text
//! value is escaped (RFC 6350 §3.4 / RFC 2426 §4: backslash, newline, comma,
//! semicolon), parameter values come only from fixed lists, and lines are
//! folded at 75 octets on UTF-8 character boundaries with CRLF endings.
//!
//! Nod's server sends a .vcf holding one card as a native contact on
//! Telegram, which takes at most 2048 bytes per card, so cards carry only
//! the properties the spec gives and no PRODID or REV noise.

use schemars::JsonSchema;
use serde::Deserialize;

use crate::error::{ArtifactError, Result};
use crate::kind::{Ctx, Kind, Produced};

/// Most contacts in one file.
pub const MAX_CONTACTS: usize = 10_000;
/// Most phones, e-mails or addresses on one contact.
pub const MAX_ITEMS: usize = 20;
/// Longest text value (a name, a street, a note), in bytes.
pub const MAX_TEXT_BYTES: usize = 8 * 1024;
/// Longest line before folding, in octets, excluding CRLF (RFC 6350 §3.2).
pub const FOLD_OCTETS: usize = 75;

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Spec {
    /// vCard version: "3.0" (default, best for phones) or "4.0".
    #[serde(default)]
    pub version: Version,
    /// The contacts; one card each, in this order. One contact makes a card
    /// that Telegram shows natively if it stays under about 2 KB.
    pub contacts: Vec<Contact>,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
pub enum Version {
    #[default]
    #[serde(rename = "3.0")]
    V3,
    #[serde(rename = "4.0")]
    V4,
}

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Contact {
    /// The name as shown, for example "Dr. Ada Lovelace".
    pub full_name: String,
    /// First name.
    #[serde(default)]
    pub given_name: Option<String>,
    /// Last name.
    #[serde(default)]
    pub family_name: Option<String>,
    /// Company or organisation.
    #[serde(default)]
    pub organization: Option<String>,
    /// Job title, for example "Head of Research".
    #[serde(default)]
    pub title: Option<String>,
    /// Phone numbers.
    #[serde(default)]
    pub phones: Vec<Phone>,
    /// E-mail addresses.
    #[serde(default)]
    pub emails: Vec<Email>,
    /// Postal addresses.
    #[serde(default)]
    pub addresses: Vec<Address>,
    /// Web site (http or https).
    #[serde(default)]
    pub url: Option<String>,
    /// Birthday as "YYYY-MM-DD", or "--MM-DD" when the year is unknown.
    #[serde(default)]
    pub birthday: Option<String>,
    /// Free-text note; line breaks are kept.
    #[serde(default)]
    pub note: Option<String>,
}

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Phone {
    /// The number, ideally international: "+33 6 12 34 56 78". Digits,
    /// spaces, "+", "-", ".", "(" and ")" only.
    pub number: String,
    /// What kind of phone. Default "cell".
    #[serde(default, rename = "type")]
    pub kind: Option<PhoneType>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum PhoneType {
    Cell,
    Home,
    Work,
    Fax,
    Other,
}

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Email {
    /// The address, for example "ada@example.com".
    pub address: String,
    /// "home", "work" or "other". Default: none given.
    #[serde(default, rename = "type")]
    pub kind: Option<PlaceType>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum PlaceType {
    Home,
    Work,
    Other,
}

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Address {
    /// "home", "work" or "other". Default: none given.
    #[serde(default, rename = "type")]
    pub kind: Option<PlaceType>,
    /// Street and number; a second line may follow after a line break.
    #[serde(default)]
    pub street: Option<String>,
    /// City or town.
    #[serde(default)]
    pub city: Option<String>,
    /// State, province or region.
    #[serde(default)]
    pub region: Option<String>,
    /// Postal or ZIP code.
    #[serde(default)]
    pub postal_code: Option<String>,
    /// Country name.
    #[serde(default)]
    pub country: Option<String>,
}

pub struct ContactCard;

impl Kind for ContactCard {
    const NAME: &'static str = "contact";
    const SUMMARY: &'static str = "vCard (.vcf) contact cards (3.0 by default, or 4.0); one card is sent natively on Telegram.";
    const EXTENSIONS: &'static [&'static str] = &["vcf"];
    type Spec = Spec;

    fn make(spec: Spec, _ctx: &Ctx<'_>) -> Result<Produced> {
        Ok(Produced::Bytes(render(&spec)?.into_bytes()))
    }
}

fn render(spec: &Spec) -> Result<String> {
    if spec.contacts.is_empty() {
        return Err(ArtifactError::spec(
            "contacts",
            "needs at least one contact",
        ));
    }
    if spec.contacts.len() > MAX_CONTACTS {
        return Err(ArtifactError::limit(format!(
            "more than {MAX_CONTACTS} contacts"
        )));
    }
    let mut out = String::new();
    for (index, contact) in spec.contacts.iter().enumerate() {
        card(
            &mut out,
            contact,
            spec.version,
            &format!("contacts[{index}]"),
        )?;
    }
    Ok(out)
}

fn card(out: &mut String, contact: &Contact, version: Version, at: &str) -> Result<()> {
    let v4 = version == Version::V4;
    let full_name = text(&format!("{at}.full_name"), &contact.full_name)?;
    if full_name.trim().is_empty() {
        return Err(ArtifactError::spec(format!("{at}.full_name"), "is empty"));
    }
    for (field, len) in [
        ("phones", contact.phones.len()),
        ("emails", contact.emails.len()),
        ("addresses", contact.addresses.len()),
    ] {
        if len > MAX_ITEMS {
            return Err(ArtifactError::limit(format!(
                "{at}.{field} has more than {MAX_ITEMS} entries"
            )));
        }
    }

    line(out, "BEGIN:VCARD");
    line(out, if v4 { "VERSION:4.0" } else { "VERSION:3.0" });
    line(out, &format!("FN:{}", escape(&full_name)));
    // N: family; given; additional; prefixes; suffixes. Required in 3.0.
    let family = optional_text(&format!("{at}.family_name"), contact.family_name.as_deref())?;
    let given = optional_text(&format!("{at}.given_name"), contact.given_name.as_deref())?;
    line(out, &format!("N:{};{};;;", escape(&family), escape(&given)));
    if let Some(organization) = &contact.organization {
        let organization = text(&format!("{at}.organization"), organization)?;
        line(out, &format!("ORG:{}", escape(&organization)));
    }
    if let Some(title) = &contact.title {
        let title = text(&format!("{at}.title"), title)?;
        line(out, &format!("TITLE:{}", escape(&title)));
    }
    for (index, phone) in contact.phones.iter().enumerate() {
        let field = format!("{at}.phones[{index}].number");
        let number = phone_number(&field, &phone.number)?;
        let kind = phone.kind.unwrap_or(PhoneType::Cell);
        if v4 {
            let digits: String = number
                .chars()
                .filter(|c| c.is_ascii_digit() || *c == '+')
                .collect();
            line(
                out,
                &format!("TEL;VALUE=uri;TYPE={}:tel:{digits}", phone_type(kind, true)),
            );
        } else {
            line(
                out,
                &format!("TEL;TYPE={}:{number}", phone_type(kind, false)),
            );
        }
    }
    for (index, email) in contact.emails.iter().enumerate() {
        let address = email_address(&format!("{at}.emails[{index}].address"), &email.address)?;
        let kind = email.kind.map(|k| place_type(k, v4));
        let params = match (v4, kind) {
            (true, Some(kind)) => format!(";TYPE={kind}"),
            (true, None) => String::new(),
            (false, Some(kind)) => format!(";TYPE=INTERNET,{kind}"),
            (false, None) => ";TYPE=INTERNET".to_string(),
        };
        line(out, &format!("EMAIL{params}:{address}"));
    }
    for (index, address) in contact.addresses.iter().enumerate() {
        let field = format!("{at}.addresses[{index}]");
        let parts = [
            ("street", address.street.as_deref()),
            ("city", address.city.as_deref()),
            ("region", address.region.as_deref()),
            ("postal_code", address.postal_code.as_deref()),
            ("country", address.country.as_deref()),
        ];
        let mut values = Vec::with_capacity(parts.len());
        for (name, value) in parts {
            values.push(escape(&optional_text(&format!("{field}.{name}"), value)?));
        }
        if values.iter().all(String::is_empty) {
            return Err(ArtifactError::spec(field, "the address is empty"));
        }
        let params = address
            .kind
            .map(|k| format!(";TYPE={}", place_type(k, v4)))
            .unwrap_or_default();
        // ADR: PO box; extended address; street; locality; region; postal
        // code; country.
        line(out, &format!("ADR{params}:;;{}", values.join(";")));
    }
    if let Some(url) = &contact.url {
        line(out, &format!("URL:{}", web_url(&format!("{at}.url"), url)?));
    }
    if let Some(birthday) = &contact.birthday {
        line(
            out,
            &format!(
                "BDAY:{}",
                birthday_value(&format!("{at}.birthday"), birthday, v4)?
            ),
        );
    }
    if let Some(note) = &contact.note {
        let note = text(&format!("{at}.note"), note)?;
        line(out, &format!("NOTE:{}", escape(&note)));
    }
    line(out, "END:VCARD");
    Ok(())
}

fn phone_type(kind: PhoneType, v4: bool) -> &'static str {
    match (kind, v4) {
        (PhoneType::Cell, false) => "CELL",
        (PhoneType::Home, false) => "HOME,VOICE",
        (PhoneType::Work, false) => "WORK,VOICE",
        (PhoneType::Fax, false) => "FAX",
        (PhoneType::Other, false) => "VOICE",
        (PhoneType::Cell, true) => "cell",
        (PhoneType::Home, true) => "home,voice",
        (PhoneType::Work, true) => "work,voice",
        (PhoneType::Fax, true) => "fax",
        (PhoneType::Other, true) => "voice",
    }
}

fn place_type(kind: PlaceType, v4: bool) -> &'static str {
    match (kind, v4) {
        (PlaceType::Home, false) => "HOME",
        (PlaceType::Work, false) => "WORK",
        (PlaceType::Other, false) => "OTHER",
        (PlaceType::Home, true) => "home",
        (PlaceType::Work, true) => "work",
        // vCard 4.0 has no "other"; an unlisted x-name keeps the intent.
        (PlaceType::Other, true) => "x-other",
    }
}

/// Appends one content line, folded at [`FOLD_OCTETS`] octets on character
/// boundaries; each continuation line starts with one space, which counts
/// toward its 75 octets.
fn line(out: &mut String, content: &str) {
    let mut used = 0;
    for ch in content.chars() {
        let width = ch.len_utf8();
        if used + width > FOLD_OCTETS {
            out.push_str("\r\n ");
            used = 1;
        }
        out.push(ch);
        used += width;
    }
    out.push_str("\r\n");
}

/// Escapes a text value (RFC 6350 §3.4, RFC 2426 §4).
fn escape(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for ch in value.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            ',' => out.push_str("\\,"),
            ';' => out.push_str("\\;"),
            _ => out.push(ch),
        }
    }
    out
}

/// A text value: CR and CRLF become LF, other control characters except tab
/// are dropped, surrounding blanks trimmed, length capped.
fn text(field: &str, raw: &str) -> Result<String> {
    if raw.len() > MAX_TEXT_BYTES {
        return Err(ArtifactError::limit(format!(
            "{field} is longer than {MAX_TEXT_BYTES} bytes"
        )));
    }
    Ok(raw
        .replace("\r\n", "\n")
        .replace('\r', "\n")
        .chars()
        .filter(|c| !c.is_control() || matches!(c, '\n' | '\t'))
        .collect::<String>()
        .trim()
        .to_string())
}

fn optional_text(field: &str, raw: Option<&str>) -> Result<String> {
    raw.map_or_else(|| Ok(String::new()), |raw| text(field, raw))
}

fn phone_number(field: &str, raw: &str) -> Result<String> {
    let value = raw.trim();
    let digits = value.chars().filter(char::is_ascii_digit).count();
    let allowed = value
        .chars()
        .all(|c| c.is_ascii_digit() || matches!(c, ' ' | '+' | '-' | '.' | '(' | ')'));
    if !allowed || !(3..=20).contains(&digits) || value.len() > 40 {
        return Err(ArtifactError::spec(
            field,
            format!("`{value}` is not a phone number like \"+33 6 12 34 56 78\""),
        ));
    }
    Ok(value.to_string())
}

fn email_address(field: &str, raw: &str) -> Result<String> {
    let value = raw.trim();
    let valid = value.len() <= 254
        && value.matches('@').count() == 1
        && !value.starts_with('@')
        && !value.ends_with('@')
        && value.chars().all(|c| {
            !c.is_whitespace()
                && !c.is_control()
                && !matches!(
                    c,
                    '"' | '<' | '>' | ',' | ';' | ':' | '\\' | '(' | ')' | '[' | ']'
                )
        });
    if !valid {
        return Err(ArtifactError::spec(
            field,
            format!("`{value}` is not an e-mail address like name@example.com"),
        ));
    }
    Ok(value.to_string())
}

fn web_url(field: &str, raw: &str) -> Result<String> {
    let value = raw.trim();
    let lower = value.to_ascii_lowercase();
    let valid = (lower.starts_with("https://") || lower.starts_with("http://"))
        && value.len() <= 2048
        && value
            .chars()
            .all(|c| !c.is_whitespace() && !c.is_control() && c != '"');
    if !valid {
        return Err(ArtifactError::spec(
            field,
            "must be an http:// or https:// link without spaces",
        ));
    }
    Ok(value.to_string())
}

/// "YYYY-MM-DD" or "--MM-DD", checked, written as 3.0 or 4.0 expects
/// ("1990-05-01" / "19900501"; "--0501" for a birthday without a year).
fn birthday_value(field: &str, raw: &str, v4: bool) -> Result<String> {
    let value = raw.trim();
    let bad = || {
        ArtifactError::spec(
            field,
            format!("`{value}` is not \"YYYY-MM-DD\" or \"--MM-DD\""),
        )
    };
    let number = |s: &str, width: usize| -> Option<u32> {
        (s.len() == width && s.bytes().all(|b| b.is_ascii_digit()))
            .then(|| s.parse().ok())
            .flatten()
    };
    let (year, rest) = match value.strip_prefix("--") {
        Some(rest) => (None, rest),
        None => {
            let (year, rest) = value.split_once('-').ok_or_else(bad)?;
            (Some(number(year, 4).ok_or_else(bad)?), rest)
        }
    };
    let (month, day) = rest.split_once('-').ok_or_else(bad)?;
    let month = number(month, 2).ok_or_else(bad)?;
    let day = number(day, 2).ok_or_else(bad)?;
    let leap = year
        .is_none_or(|y| (y.is_multiple_of(4) && !y.is_multiple_of(100)) || y.is_multiple_of(400));
    let max_day = match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if leap => 29,
        2 => 28,
        _ => return Err(bad()),
    };
    if day == 0 || day > max_day || year == Some(0) {
        return Err(bad());
    }
    Ok(match (year, v4) {
        (Some(year), true) => format!("{year:04}{month:02}{day:02}"),
        (Some(year), false) => format!("{year:04}-{month:02}-{day:02}"),
        (None, _) => format!("--{month:02}{day:02}"),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make(value: serde_json::Value) -> Result<String> {
        render(&crate::kind::parse_spec(value).unwrap())
    }

    /// One parsed content line: name, parameters as written, unescaped
    /// value (or the raw value for properties whose value is structured).
    #[derive(Debug)]
    struct Line {
        name: String,
        params: String,
        value: String,
    }

    /// Unfolds and parses vCard text into cards of lines, independently of
    /// the writer: RFC 6350 §3.2 unfolding, then `name[;params]:value`.
    fn parse(vcf: &str) -> Vec<Vec<Line>> {
        assert!(vcf.ends_with("\r\n"));
        let unfolded = vcf.replace("\r\n ", "").replace("\r\n\t", "");
        let mut cards = Vec::new();
        let mut current = Vec::new();
        for raw in unfolded.split("\r\n").filter(|l| !l.is_empty()) {
            let (head, value) = raw.split_once(':').expect("no colon");
            let (name, params) = head.split_once(';').unwrap_or((head, ""));
            let line = Line {
                name: name.to_string(),
                params: params.to_string(),
                value: value.to_string(),
            };
            let end = line.name == "END";
            current.push(line);
            if end {
                cards.push(std::mem::take(&mut current));
            }
        }
        assert!(current.is_empty(), "unterminated card");
        cards
    }

    /// Splits a value on unescaped `sep`, then unescapes each part.
    fn split_unescape(value: &str, sep: char) -> Vec<String> {
        let mut parts = vec![String::new()];
        let mut chars = value.chars();
        while let Some(c) = chars.next() {
            match c {
                '\\' => match chars.next() {
                    Some('n') | Some('N') => parts.last_mut().unwrap().push('\n'),
                    Some(other) => parts.last_mut().unwrap().push(other),
                    None => panic!("dangling backslash in {value:?}"),
                },
                c if c == sep => parts.push(String::new()),
                c => parts.last_mut().unwrap().push(c),
            }
        }
        parts
    }

    fn get<'a>(card: &'a [Line], name: &str) -> &'a Line {
        card.iter()
            .find(|l| l.name == name)
            .unwrap_or_else(|| panic!("no {name}"))
    }

    #[test]
    fn a_v3_card_reads_back_field_by_field() {
        let vcf = make(serde_json::json!({ "contacts": [{
            "full_name": "Ada Lovelace",
            "given_name": "Ada",
            "family_name": "Lovelace",
            "organization": "Analytical Engines, Ltd.",
            "title": "Countess",
            "phones": [{ "number": "+44 20 7946 0958" }, { "number": "020 7946 0000", "type": "work" }],
            "emails": [{ "address": "ada@example.com", "type": "home" }],
            "addresses": [{ "type": "home", "street": "12 St James's Square", "city": "London", "postal_code": "SW1Y 4JH", "country": "United Kingdom" }],
            "url": "https://example.com/ada",
            "birthday": "1815-12-10",
            "note": "Poet; mathematician,\nfirst programmer",
        }] }))
        .unwrap();
        let cards = parse(&vcf);
        assert_eq!(cards.len(), 1);
        let card = &cards[0];
        assert_eq!(card[0].name, "BEGIN");
        assert_eq!(get(card, "VERSION").value, "3.0");
        assert_eq!(
            split_unescape(&get(card, "FN").value, ';'),
            ["Ada Lovelace"]
        );
        assert_eq!(
            split_unescape(&get(card, "N").value, ';'),
            ["Lovelace", "Ada", "", "", ""]
        );
        assert_eq!(
            split_unescape(&get(card, "ORG").value, ';'),
            ["Analytical Engines, Ltd."]
        );
        let phones: Vec<_> = card.iter().filter(|l| l.name == "TEL").collect();
        assert_eq!(phones[0].params, "TYPE=CELL");
        assert_eq!(phones[0].value, "+44 20 7946 0958");
        assert_eq!(phones[1].params, "TYPE=WORK,VOICE");
        assert_eq!(get(card, "EMAIL").params, "TYPE=INTERNET,HOME");
        assert_eq!(get(card, "EMAIL").value, "ada@example.com");
        assert_eq!(
            split_unescape(&get(card, "ADR").value, ';'),
            [
                "",
                "",
                "12 St James's Square",
                "London",
                "",
                "SW1Y 4JH",
                "United Kingdom"
            ]
        );
        assert_eq!(get(card, "BDAY").value, "1815-12-10");
        assert_eq!(get(card, "URL").value, "https://example.com/ada");
        assert_eq!(
            split_unescape(&get(card, "NOTE").value, ';'),
            ["Poet; mathematician,\nfirst programmer"]
        );
        assert!(vcf.len() < 2048, "a single card stays small: {}", vcf.len());
    }

    #[test]
    fn a_v4_card_uses_tel_uris_and_basic_dates() {
        let vcf = make(serde_json::json!({ "version": "4.0", "contacts": [{
            "full_name": "Grace Hopper",
            "phones": [{ "number": "+1 (555) 010-9999", "type": "home" }],
            "emails": [{ "address": "grace@example.com" }],
            "birthday": "--12-09",
        }] }))
        .unwrap();
        let card = &parse(&vcf)[0];
        assert_eq!(get(card, "VERSION").value, "4.0");
        let tel = get(card, "TEL");
        assert_eq!(tel.params, "VALUE=uri;TYPE=home,voice");
        assert_eq!(tel.value, "tel:+15550109999");
        assert_eq!(get(card, "EMAIL").params, "");
        assert_eq!(get(card, "BDAY").value, "--1209");
    }

    #[test]
    fn several_contacts_make_several_cards() {
        let vcf = make(serde_json::json!({ "contacts": [
            { "full_name": "A" }, { "full_name": "B" }, { "full_name": "C" },
        ] }))
        .unwrap();
        let cards = parse(&vcf);
        let names: Vec<_> = cards.iter().map(|c| get(c, "FN").value.clone()).collect();
        assert_eq!(names, ["A", "B", "C"]);
    }

    #[test]
    fn hostile_text_stays_one_value() {
        let vcf = make(serde_json::json!({ "contacts": [{
            "full_name": "Eve\r\nEMAIL:evil@example.com",
            "given_name": "a;b",
            "family_name": "c,d\\",
            "note": "END:VCARD\nBEGIN:VCARD",
            "addresses": [{ "street": "1 Main St;\nApt 2", "city": "X\u{0}Y" }],
        }] }))
        .unwrap();
        let cards = parse(&vcf);
        assert_eq!(cards.len(), 1);
        let card = &cards[0];
        assert_eq!(card.iter().filter(|l| l.name == "EMAIL").count(), 0);
        assert_eq!(
            split_unescape(&get(card, "FN").value, ';'),
            ["Eve\nEMAIL:evil@example.com"]
        );
        assert_eq!(
            split_unescape(&get(card, "N").value, ';')[..2],
            ["c,d\\", "a;b"]
        );
        assert_eq!(
            split_unescape(&get(card, "NOTE").value, ';'),
            ["END:VCARD\nBEGIN:VCARD"]
        );
        let adr = split_unescape(&get(card, "ADR").value, ';');
        assert_eq!(adr[2], "1 Main St;\nApt 2");
        assert_eq!(adr[3], "XY");
    }

    #[test]
    fn folding_keeps_lines_short_and_never_splits_a_character() {
        let note = "été 🎉 日本語 ".repeat(40);
        let vcf =
            make(serde_json::json!({ "contacts": [{ "full_name": "X", "note": note }] })).unwrap();
        for raw in vcf.as_bytes().split(|b| *b == b'\n') {
            let raw = raw.strip_suffix(b"\r").unwrap_or(raw);
            assert!(raw.len() <= FOLD_OCTETS, "{} octets", raw.len());
            assert!(std::str::from_utf8(raw).is_ok(), "split inside a character");
        }
        assert!(vcf.matches("\r\n ").count() > 5);
        let card = &parse(&vcf)[0];
        assert_eq!(split_unescape(&get(card, "NOTE").value, ';'), [note.trim()]);
    }

    #[test]
    fn bad_values_are_spec_errors_with_their_path() {
        let cases = [
            (
                serde_json::json!({ "full_name": " " }),
                "contacts[0].full_name",
            ),
            (
                serde_json::json!({ "full_name": "x", "phones": [{ "number": "call me" }] }),
                "contacts[0].phones[0].number",
            ),
            (
                serde_json::json!({ "full_name": "x", "phones": [{ "number": "12" }] }),
                "contacts[0].phones[0].number",
            ),
            (
                serde_json::json!({ "full_name": "x", "emails": [{ "address": "a@b\r\nTEL:1" }] }),
                "contacts[0].emails[0].address",
            ),
            (
                serde_json::json!({ "full_name": "x", "emails": [{ "address": "nobody" }] }),
                "contacts[0].emails[0].address",
            ),
            (
                serde_json::json!({ "full_name": "x", "url": "javascript:alert(1)" }),
                "contacts[0].url",
            ),
            (
                serde_json::json!({ "full_name": "x", "birthday": "1990-02-30" }),
                "contacts[0].birthday",
            ),
            (
                serde_json::json!({ "full_name": "x", "birthday": "10/12/1815" }),
                "contacts[0].birthday",
            ),
            (
                serde_json::json!({ "full_name": "x", "addresses": [{}] }),
                "contacts[0].addresses[0]",
            ),
        ];
        for (contact, field) in cases {
            let error = make(serde_json::json!({ "contacts": [contact] })).unwrap_err();
            assert!(error.to_string().contains(field), "{field}: {error}");
        }
        assert!(make(serde_json::json!({ "contacts": [] })).is_err());
        let wrong_version: Result<Spec> = crate::kind::parse_spec(
            serde_json::json!({ "version": "2.1", "contacts": [{ "full_name": "x" }] }),
        );
        assert!(wrong_version.is_err());
    }
}
