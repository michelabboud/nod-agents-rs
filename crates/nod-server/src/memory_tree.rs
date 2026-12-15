//! Memory tree blob (port of `src/server/memory-tree.ts` +
//! `src/shared/memory.ts`): the single-document JSON tree stored at
//! `memory/MEMORY.md`, with zod-faithful parse validation, JS-style
//! 1-space-indent rendering capped at 256 KiB, token search, and the
//! unsafe-content (secret) detector.

use std::collections::HashSet;

use serde_json::{Value, json};
use unicode_normalization::UnicodeNormalization;

pub const AREAS: [&str; 5] = ["about", "preferences", "people", "routines", "lessons"];
pub const AREA_LABELS: [(&str, &str); 5] = [
    ("about", "About you"),
    ("preferences", "Preferences"),
    ("people", "People"),
    ("routines", "Routines"),
    ("lessons", "Lessons"),
];
pub const NOTE_CHARS: usize = 4000;
pub const SKILL_DESCRIPTION_CHARS: usize = 200;
pub const SKILL_CHARS: usize = 6000;
/// Owner-added skills keep the text as written elsewhere, so they
/// get a larger budget than agent-learned skills (upstream
/// `addedSkillChars` / `addedSkillDescriptionChars`).
pub const ADDED_SKILL_CHARS: usize = 20_000;
pub const ADDED_SKILL_DESCRIPTION_CHARS: usize = 1024;
pub const MAX_BYTES: usize = 256 * 1024;

pub fn area_index(area: &str) -> usize {
    AREAS.iter().position(|a| *a == area).unwrap_or(usize::MAX)
}

pub fn valid_area(text: &str) -> bool {
    AREAS.contains(&text)
}

fn slug_chars_ok(text: &str) -> bool {
    // ^[a-z0-9]+(?:-[a-z0-9]+)*$
    if text.is_empty() {
        return false;
    }
    text.split('-').all(|part| {
        !part.is_empty()
            && part
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
    })
}

pub fn valid_slug(text: &str) -> bool {
    text.chars().count() <= 48 && slug_chars_ok(text)
}

pub fn valid_skill_name(text: &str) -> bool {
    text.chars().count() <= 64 && slug_chars_ok(text)
}

pub fn valid_path(text: &str) -> bool {
    match text.split_once('/') {
        Some((area, slug)) => valid_area(area) && slug_chars_ok(slug),
        None => false,
    }
}

fn utf16_len(text: &str) -> usize {
    text.encode_utf16().count()
}

/// zod `line(max)`: trim, 1..=max UTF-16 units, no Cc controls.
pub fn parse_line(text: &str, max: usize) -> Option<String> {
    let trimmed = text.trim();
    if trimmed.is_empty() || utf16_len(trimmed) > max {
        return None;
    }
    if trimmed.chars().any(|c| c.is_control()) {
        return None;
    }
    Some(trimmed.to_string())
}

/// zod `lines(max)`: trim, 1..=max, Cc allowed only as \t and \n.
pub fn parse_lines(text: &str, max: usize) -> Option<String> {
    let trimmed = text.trim();
    if trimmed.is_empty() || utf16_len(trimmed) > max {
        return None;
    }
    if trimmed
        .chars()
        .any(|c| c.is_control() && c != '\t' && c != '\n')
    {
        return None;
    }
    Some(trimmed.to_string())
}

pub fn valid_iso_date(text: &str) -> bool {
    let bytes = text.as_bytes();
    if bytes.len() != 10 || bytes[4] != b'-' || bytes[7] != b'-' {
        return false;
    }
    let parse2 = |i: usize| text[i..i + 2].parse::<u8>().ok();
    let (Some(month), Some(day)) = (parse2(5), parse2(8)) else {
        return false;
    };
    let Ok(year) = text[..4].parse::<i32>() else {
        return false;
    };
    let month_enum = match month {
        1 => time::Month::January,
        2 => time::Month::February,
        3 => time::Month::March,
        4 => time::Month::April,
        5 => time::Month::May,
        6 => time::Month::June,
        7 => time::Month::July,
        8 => time::Month::August,
        9 => time::Month::September,
        10 => time::Month::October,
        11 => time::Month::November,
        12 => time::Month::December,
        _ => return false,
    };
    time::Date::from_calendar_date(year, month_enum, day).is_ok()
}

/// zod `z.iso.datetime({offset:true})`.
pub fn valid_iso_datetime(text: &str) -> bool {
    if !text.contains('T') {
        return false;
    }
    time::OffsetDateTime::parse(text, &time::format_description::well_known::Rfc3339).is_ok()
}

fn valid_uuid(text: &str) -> bool {
    uuid::Uuid::parse_str(text).is_ok()
}

#[derive(Debug, Clone, PartialEq)]
pub struct Fact {
    pub kind: String,
    pub entities: Vec<String>,
    pub occurred_on: Option<String>,
    pub valid_from: Option<String>,
    pub valid_to: Option<String>,
}

pub fn parse_fact_public(value: &Value) -> Option<Fact> {
    parse_fact(value)
}

fn parse_fact(value: &Value) -> Option<Fact> {
    let object = value.as_object()?;
    if !object.keys().all(|k| {
        matches!(
            k.as_str(),
            "kind" | "entities" | "occurredOn" | "validFrom" | "validTo"
        )
    }) {
        return None;
    }
    let kind = object.get("kind")?.as_str()?;
    if !matches!(
        kind,
        "fact" | "preference" | "plan" | "event" | "possession"
    ) {
        return None;
    }
    let entities_raw = object.get("entities")?.as_array()?;
    if entities_raw.len() > 12 {
        return None;
    }
    let mut entities = Vec::new();
    for item in entities_raw {
        entities.push(parse_line(item.as_str()?, 120)?);
    }
    let date_field = |name: &str| -> Option<Option<String>> {
        match object.get(name) {
            None => Some(None),
            Some(value) => {
                let text = value.as_str()?;
                valid_iso_date(text).then(|| Some(text.to_string()))
            }
        }
    };
    let fact = Fact {
        kind: kind.to_string(),
        entities,
        occurred_on: date_field("occurredOn")?,
        valid_from: date_field("validFrom")?,
        valid_to: date_field("validTo")?,
    };
    if let (Some(from), Some(to)) = (&fact.valid_from, &fact.valid_to)
        && from > to
    {
        return None;
    }
    Some(fact)
}

#[derive(Debug, Clone, PartialEq)]
pub struct Entry {
    pub area: String,
    pub slug: String,
    pub text: String,
    pub abstract_text: Option<String>,
    pub origin: String,
    pub updated: String,
    pub edited: Option<String>,
    pub sources: Vec<String>,
    pub expires: Option<String>,
    pub fact: Option<Fact>,
    pub quote: Option<String>,
    /// Owning bot chat id (upstream `entry.bot`): `None` is a main
    /// Nod note. Write-ownership lives in `memory::within`.
    pub bot: Option<String>,
}

impl Entry {
    pub fn path(&self) -> String {
        format!("{}/{}", self.area, self.slug)
    }
    fn evidenced(&self) -> bool {
        !self.sources.is_empty() || self.edited.is_some() || self.origin == "email"
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct Archived {
    pub entry: Entry,
    pub archived: String,
    pub reason: String,
    pub by: Option<String>,
}

impl Archived {
    pub fn path(&self) -> String {
        self.entry.path()
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct SkillVersion {
    pub version: i64,
    pub description: String,
    pub body: String,
    pub updated: String,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Skill {
    pub name: String,
    pub description: String,
    pub body: String,
    pub learned: String,
    pub updated: String,
    pub used: Option<String>,
    pub edited: Option<String>,
    pub turn: Option<String>,
    pub overlay_for: Option<String>,
    pub version: Option<i64>,
    pub history: Option<Vec<SkillVersion>>,
    pub failures: Option<i64>,
    pub stale: Option<bool>,
}

/// A learned skill let go when memory made room (upstream
/// `ArchivedSkill`): the skill fields minus `history`, plus the
/// `archived` timestamp the owner can bring it back by.
#[derive(Debug, Clone, PartialEq)]
pub struct ArchivedSkill {
    pub name: String,
    pub description: String,
    pub body: String,
    pub learned: String,
    pub updated: String,
    pub used: Option<String>,
    pub edited: Option<String>,
    pub turn: Option<String>,
    pub overlay_for: Option<String>,
    pub version: Option<i64>,
    pub failures: Option<i64>,
    pub stale: Option<bool>,
    pub archived: String,
}

impl ArchivedSkill {
    /// The live-skill shape (no history) for bring-back.
    pub fn as_skill(&self) -> Skill {
        Skill {
            name: self.name.clone(),
            description: self.description.clone(),
            body: self.body.clone(),
            learned: self.learned.clone(),
            updated: self.updated.clone(),
            used: self.used.clone(),
            edited: self.edited.clone(),
            turn: self.turn.clone(),
            overlay_for: self.overlay_for.clone(),
            version: self.version,
            history: None,
            failures: self.failures,
            stale: self.stale,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct Tree {
    pub enabled: bool,
    pub sensitive: bool,
    pub reflected: Option<String>,
    pub generation: i64,
    pub retries: i64,
    pub entries: Vec<Entry>,
    pub archive: Vec<Archived>,
    pub skills: Vec<Skill>,
    pub skill_archive: Vec<ArchivedSkill>,
}

impl Default for Tree {
    fn default() -> Self {
        Self::empty()
    }
}

impl Tree {
    pub fn empty() -> Self {
        Self {
            enabled: true,
            sensitive: false,
            reflected: None,
            generation: 0,
            retries: 0,
            entries: Vec::new(),
            archive: Vec::new(),
            skills: Vec::new(),
            skill_archive: Vec::new(),
        }
    }
    pub fn is_empty(&self) -> bool {
        self.enabled
            && !self.sensitive
            && self.reflected.is_none()
            && self.entries.is_empty()
            && self.archive.is_empty()
            && self.skills.is_empty()
            && self.skill_archive.is_empty()
    }
}

pub const REASONS: [&str; 8] = [
    "superseded",
    "merged",
    "duplicate",
    "expired",
    "stale",
    "obsolete",
    "contradicted",
    "manual",
];

fn parse_entry(value: &Value) -> Option<Entry> {
    let object = value.as_object()?;
    let area = object.get("area")?.as_str()?;
    if !valid_area(area) {
        return None;
    }
    let slug = object.get("slug")?.as_str()?;
    if !valid_slug(slug) {
        return None;
    }
    let text = parse_lines(object.get("text")?.as_str()?, NOTE_CHARS)?;
    let abstract_text = match object.get("abstract") {
        None => None,
        Some(v) => Some(parse_line(v.as_str()?, 120)?),
    };
    let origin = object.get("origin")?.as_str()?;
    if !matches!(origin, "stated" | "inferred" | "email") {
        return None;
    }
    let updated = object.get("updated")?.as_str()?;
    if !valid_iso_datetime(updated) {
        return None;
    }
    let edited = match object.get("edited") {
        None => None,
        Some(v) => {
            let text = v.as_str()?;
            if !valid_iso_datetime(text) {
                return None;
            }
            Some(text.to_string())
        }
    };
    let sources_raw = object.get("sources")?.as_array()?;
    if sources_raw.len() > 5 {
        return None;
    }
    let mut sources = Vec::new();
    for item in sources_raw {
        let id = item.as_str()?;
        if !valid_uuid(id) {
            return None;
        }
        sources.push(id.to_string());
    }
    let expires = match object.get("expires") {
        None => None,
        Some(v) => {
            let text = v.as_str()?;
            if !valid_iso_date(text) {
                return None;
            }
            Some(text.to_string())
        }
    };
    // fact/quote are .catch(undefined): invalid values drop to None.
    let fact = object.get("fact").and_then(parse_fact);
    let quote = object
        .get("quote")
        .and_then(|v| v.as_str())
        .and_then(|text| parse_lines(text, 400));
    // `bot` is a plain optional uuid upstream: a malformed value
    // invalidates the entry rather than dropping the field.
    let bot = match object.get("bot") {
        None => None,
        Some(v) => {
            let text = v.as_str()?;
            if !valid_uuid(text) {
                return None;
            }
            Some(text.to_string())
        }
    };
    let entry = Entry {
        area: area.to_string(),
        slug: slug.to_string(),
        text,
        abstract_text,
        origin: origin.to_string(),
        updated: updated.to_string(),
        edited,
        sources,
        expires,
        fact,
        quote,
        bot,
    };
    entry.evidenced().then_some(entry)
}

fn parse_archived(value: &Value) -> Option<Archived> {
    let object = value.as_object()?;
    let archived = object.get("archived")?.as_str()?;
    if !valid_iso_datetime(archived) {
        return None;
    }
    let reason = object.get("reason")?.as_str()?;
    if !REASONS.contains(&reason) {
        return None;
    }
    let by = match object.get("by") {
        None => None,
        Some(v) => {
            let text = v.as_str()?;
            if !valid_path(text) {
                return None;
            }
            Some(text.to_string())
        }
    };
    let entry = parse_entry(value)?;
    Some(Archived {
        entry,
        archived: archived.to_string(),
        reason: reason.to_string(),
        by,
    })
}

fn parse_skill(value: &Value) -> Option<Skill> {
    let object = value.as_object()?;
    let name = object.get("name")?.as_str()?;
    if !valid_skill_name(name) {
        return None;
    }
    let description = parse_line(
        object.get("description")?.as_str()?,
        SKILL_DESCRIPTION_CHARS,
    )?;
    let body = parse_lines(object.get("body")?.as_str()?, SKILL_CHARS)?;
    let ts = |key: &str| -> Option<String> {
        let text = object.get(key)?.as_str()?;
        valid_iso_datetime(text).then(|| text.to_string())
    };
    let learned = ts("learned")?;
    let updated = ts("updated")?;
    let opt_ts = |key: &str| -> Option<Option<String>> {
        match object.get(key) {
            None => Some(None),
            Some(v) => {
                let text = v.as_str()?;
                valid_iso_datetime(text).then(|| Some(text.to_string()))
            }
        }
    };
    let turn = match object.get("turn") {
        None => None,
        Some(v) => {
            let text = v.as_str()?;
            if !valid_uuid(text) {
                return None;
            }
            Some(text.to_string())
        }
    };
    let overlay_for = match object.get("overlayFor") {
        None => None,
        Some(v) => {
            let text = v.as_str()?;
            if !valid_skill_name(text) {
                return None;
            }
            Some(text.to_string())
        }
    };
    let version = match object.get("version") {
        None => None,
        Some(v) => {
            let n = v.as_i64()?;
            if n <= 0 || v.as_f64().is_none_or(|f| f.fract() != 0.0) {
                return None;
            }
            Some(n)
        }
    };
    let history = match object.get("history") {
        None => None,
        Some(v) => {
            let items = v.as_array()?;
            if items.len() > 5 {
                return None;
            }
            let mut parsed = Vec::new();
            for item in items {
                let item = item.as_object()?;
                let version_n = item.get("version")?.as_i64()?;
                if version_n <= 0 {
                    return None;
                }
                parsed.push(SkillVersion {
                    version: version_n,
                    description: parse_line(
                        item.get("description")?.as_str()?,
                        SKILL_DESCRIPTION_CHARS,
                    )?,
                    body: parse_lines(item.get("body")?.as_str()?, SKILL_CHARS)?,
                    updated: {
                        let text = item.get("updated")?.as_str()?;
                        if !valid_iso_datetime(text) {
                            return None;
                        }
                        text.to_string()
                    },
                });
            }
            Some(parsed)
        }
    };
    let failures = match object.get("failures") {
        None => None,
        Some(v) => {
            let n = v.as_i64()?;
            if n < 0 {
                return None;
            }
            Some(n)
        }
    };
    let stale = match object.get("stale") {
        None => None,
        Some(v) => Some(v.as_bool()?),
    };
    Some(Skill {
        name: name.to_string(),
        description,
        body,
        learned,
        updated,
        used: opt_ts("used")?,
        edited: opt_ts("edited")?,
        turn,
        overlay_for,
        version,
        history,
        failures,
        stale,
    })
}

/// Archived-skill parse (upstream `archivedSkillSchema`): the
/// skill fields with `history` omitted, plus a required
/// `archived` timestamp.
fn parse_archived_skill(value: &Value) -> Option<ArchivedSkill> {
    let object = value.as_object()?;
    let archived = object.get("archived")?.as_str()?;
    if !valid_iso_datetime(archived) {
        return None;
    }
    let mut stripped = object.clone();
    stripped.remove("history");
    let skill = parse_skill(&Value::Object(stripped))?;
    Some(ArchivedSkill {
        name: skill.name,
        description: skill.description,
        body: skill.body,
        learned: skill.learned,
        updated: skill.updated,
        used: skill.used,
        edited: skill.edited,
        turn: skill.turn,
        overlay_for: skill.overlay_for,
        version: skill.version,
        failures: skill.failures,
        stale: skill.stale,
        archived: archived.to_string(),
    })
}

fn clamp_int(value: Option<&Value>, lo: i64, hi: i64) -> i64 {
    // zod .catch(0): anything but an in-range integer becomes 0.
    match value.and_then(|v| v.as_f64()) {
        Some(n) if n.fract() == 0.0 && n >= lo as f64 && n <= hi as f64 => n as i64,
        _ => 0,
    }
}

fn watermark_ok(text: &str) -> bool {
    // ^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{6}Z/[0-9a-f-]{36}$
    let Some((stamp, id)) = text.split_once('/') else {
        return false;
    };
    if id.len() != 36
        || !id
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b) || b == b'-')
    {
        return false;
    }
    let b = stamp.as_bytes();
    b.len() == 27
        && b[4] == b'-'
        && b[7] == b'-'
        && b[10] == b'T'
        && b[13] == b':'
        && b[16] == b':'
        && b[19] == b'.'
        && b[26] == b'Z'
        && [
            0, 1, 2, 3, 5, 6, 8, 9, 11, 12, 14, 15, 17, 18, 20, 21, 22, 23, 24, 25,
        ]
        .iter()
        .all(|&i| b[i].is_ascii_digit())
}

/// Parse a stored tree blob. Invalid items are dropped; a wholly
/// invalid document yields the empty tree.
pub fn parse(bytes: Option<&[u8]>) -> Tree {
    let mut tree = Tree::empty();
    let Some(bytes) = bytes else {
        return tree;
    };
    let body = String::from_utf8_lossy(bytes);
    let Ok(doc_value) = serde_json::from_str::<Value>(&body) else {
        return tree;
    };
    let Some(doc) = doc_value.as_object() else {
        return tree;
    };
    tree.enabled = doc.get("enabled") != Some(&Value::Bool(false));
    tree.sensitive = doc.get("sensitive") == Some(&Value::Bool(true));
    tree.reflected = doc
        .get("reflected")
        .and_then(|v| v.as_str())
        .filter(|text| watermark_ok(text))
        .map(str::to_string);
    tree.generation = clamp_int(doc.get("generation"), 0, 9_007_199_254_740_991);
    tree.retries = clamp_int(doc.get("retries"), 0, 9);
    let mut seen: HashSet<String> = HashSet::new();
    if let Some(items) = doc.get("entries").and_then(|v| v.as_array()) {
        for raw in items {
            if let Some(entry) = parse_entry(raw) {
                let secret = is_unsafe(&[
                    Some(entry.text.as_str()),
                    entry.abstract_text.as_deref(),
                    entry.quote.as_deref(),
                ]) || entry.fact.as_ref().is_some_and(|fact| {
                    is_unsafe_strs(&fact.entities.iter().map(String::as_str).collect::<Vec<_>>())
                });
                if secret || !seen.insert(entry.path()) {
                    continue;
                }
                tree.entries.push(entry);
            }
        }
    }
    if let Some(items) = doc.get("archive").and_then(|v| v.as_array()) {
        for raw in items {
            if let Some(item) = parse_archived(raw) {
                let entry = &item.entry;
                let secret = is_unsafe(&[
                    Some(entry.text.as_str()),
                    entry.abstract_text.as_deref(),
                    entry.quote.as_deref(),
                ]) || entry.fact.as_ref().is_some_and(|fact| {
                    is_unsafe_strs(&fact.entities.iter().map(String::as_str).collect::<Vec<_>>())
                });
                if !secret {
                    tree.archive.push(item);
                }
            }
        }
    }
    if let Some(items) = doc.get("skills").and_then(|v| v.as_array()) {
        for raw in items {
            if let Some(skill) = parse_skill(raw)
                && !is_unsafe(&[Some(skill.description.as_str()), Some(skill.body.as_str())])
                && !tree.skills.iter().any(|item| item.name == skill.name)
            {
                tree.skills.push(skill);
            }
        }
    }
    if let Some(items) = doc.get("skillArchive").and_then(|v| v.as_array()) {
        for raw in items {
            if let Some(skill) = parse_archived_skill(raw)
                && !is_unsafe(&[Some(skill.description.as_str()), Some(skill.body.as_str())])
            {
                tree.skill_archive.push(skill);
            }
        }
    }
    tree
}

// ---------------------------------------------------------------------------
// Secret detector (memory-tree personalSecret/unsafe)
// ---------------------------------------------------------------------------

fn luhn_ok(digits: &str) -> bool {
    let mut sum = 0u32;
    let mut double = false;
    for ch in digits.bytes().rev() {
        let mut d = (ch - b'0') as u32;
        if double {
            d *= 2;
            if d > 9 {
                d -= 9;
            }
        }
        sum += d;
        double = !double;
    }
    sum.is_multiple_of(10)
}

fn card_issuer(digits: &str) -> bool {
    let bytes = digits.as_bytes();
    let two: u32 = digits[..2].parse().unwrap_or(0);
    let three: u32 = digits[..3].parse().unwrap_or(0);
    let four: u32 = digits[..4].parse().unwrap_or(0);
    bytes[0] == b'4'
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
        || two == 62
        || two == 50
        || (56..=69).contains(&two)
}

fn card_number(digits: &str) -> bool {
    (13..=19).contains(&digits.len()) && card_issuer(digits) && luhn_ok(digits)
}

/// Digit runs `\d+(?:[\s-]+\d+)*` containing a card number window.
fn holds_card(text: &str) -> bool {
    let chars: Vec<char> = text.chars().collect();
    let mut i = 0;
    while i < chars.len() {
        if !chars[i].is_ascii_digit() {
            i += 1;
            continue;
        }
        // Maximal run.
        let start = i;
        let mut pos = i;
        while pos < chars.len() && chars[pos].is_ascii_digit() {
            pos += 1;
        }
        loop {
            let mut probe = pos;
            while probe < chars.len() && (chars[probe].is_whitespace() || chars[probe] == '-') {
                probe += 1;
            }
            if probe > pos && probe < chars.len() && chars[probe].is_ascii_digit() {
                pos = probe;
                while pos < chars.len() && chars[pos].is_ascii_digit() {
                    pos += 1;
                }
            } else {
                break;
            }
        }
        let run: String = chars[start..pos].iter().collect();
        let groups: Vec<&str> = run
            .split(|c: char| c.is_whitespace() || c == '-')
            .filter(|g| !g.is_empty())
            .collect();
        for start_g in 0..groups.len() {
            let mut digits = String::new();
            for group in &groups[start_g..] {
                digits.push_str(group);
                if digits.len() > 19 {
                    break;
                }
                if card_number(&digits) {
                    return true;
                }
            }
        }
        i = pos.max(start + 1);
    }
    false
}

fn is_word_byte(c: char) -> bool {
    c.is_ascii_alphanumeric() || c == '_'
}

/// redaction.ts secretToken shapes + `https://user:pass@` links.
fn holds_secret_token(text: &str) -> bool {
    let chars: Vec<char> = text.chars().collect();
    let window = |from: usize, len: usize| -> String {
        chars[from..from + len.min(chars.len() - from)]
            .iter()
            .collect()
    };
    let preceded_word = |at: usize| -> bool { at > 0 && is_word_byte(chars[at - 1]) };
    let mut i = 0;
    while i < chars.len() {
        // -----BEGIN ... PRIVATE KEY-----
        let rest_so_far: String = chars[i..].iter().collect();
        if rest_so_far.starts_with("-----BEGIN ") && rest_so_far.contains("PRIVATE KEY-----") {
            return true;
        }
        if !preceded_word(i) {
            // https?://user:pass@
            for scheme in ["https://", "http://"] {
                if window(i, scheme.len()) == scheme {
                    // scan user:pass@
                    let mut j = i + scheme.len();
                    let mut colon = None;
                    while j < chars.len()
                        && !chars[j].is_whitespace()
                        && chars[j] != '/'
                        && chars[j] != '@'
                    {
                        if chars[j] == ':' && colon.is_none() {
                            colon = Some(j);
                        }
                        j += 1;
                    }
                    if chars.get(j) == Some(&'@') && colon.is_some() {
                        return true;
                    }
                }
            }
            // Token shapes.
            let rest: String = chars[i..].iter().collect();
            let token_len = |prefixes: &[&str], min: usize, ok: &dyn Fn(char) -> bool| -> bool {
                for prefix in prefixes {
                    if let Some(after) = rest.strip_prefix(prefix) {
                        let run: usize = after.chars().take_while(|c| ok(*c)).count();
                        if run >= min {
                            return true;
                        }
                    }
                }
                false
            };
            let alnum_us = |c: char| c.is_ascii_alphanumeric() || c == '_';
            let alnum_us_dash = |c: char| alnum_us(c) || c == '-';
            if token_len(&["sk-proj-", "sk-ant-", "sk-"], 12, &alnum_us_dash)
                || rest.starts_with("gh")
                    && matches!(chars.get(i + 2), Some('p' | 'o' | 'u' | 's' | 'r'))
                    && chars[i + 3..]
                        .iter()
                        .take_while(|c| c.is_ascii_alphanumeric())
                        .count()
                        >= 16
                || token_len(&["github_pat_"], 20, &alnum_us)
                || rest.starts_with("xox")
                    && matches!(chars.get(i + 3), Some('b' | 'a' | 'p' | 'r' | 's'))
                    && chars.get(i + 4) == Some(&'-')
                    && chars[i + 5..].iter().take_while(|c| alnum_us(**c)).count() >= 12
                || (token_len(&["AKIA", "ASIA"], 16, &|c| c.is_ascii_alphanumeric()))
                || token_len(&["AIza"], 30, &|c| {
                    c.is_ascii_alphanumeric() || c == '_' || c == '-'
                })
                || token_len(&["glpat-"], 20, &alnum_us)
            {
                return true;
            }
            // JWT: eyJ... . ... . ...
            if rest.starts_with("eyJ") {
                let parts: Vec<&str> = rest.split('.').collect();
                if parts.len() >= 3
                    && parts[..3].iter().all(|part| {
                        !part.is_empty()
                            && part
                                .chars()
                                .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
                    })
                {
                    return true;
                }
            }
        }
        i += 1;
    }
    false
}

pub fn personal_secret(text: &str) -> bool {
    holds_secret_token(text) || holds_card(text)
}

/// Join lines the way the is_unsafe() second pass does
/// (`[^\S\n]*\n\s*` removed) so split-up card numbers still match.
fn joined_lines(text: &str) -> String {
    let mut out = String::new();
    let chars: Vec<char> = text.chars().collect();
    let mut i = 0;
    while i < chars.len() {
        if chars[i] == '\n' {
            while out.ends_with(' ') || out.ends_with('\t') {
                out.pop();
            }
            i += 1;
            while i < chars.len() && chars[i].is_whitespace() {
                i += 1;
            }
            continue;
        }
        out.push(chars[i]);
        i += 1;
    }
    out
}

pub fn is_unsafe(texts: &[Option<&str>]) -> bool {
    texts
        .iter()
        .flatten()
        .any(|text| personal_secret(text) || personal_secret(&joined_lines(text)))
}

/// Convenience for owned string slices.
pub fn is_unsafe_strs(texts: &[&str]) -> bool {
    let refs: Vec<Option<&str>> = texts.iter().map(|t| Some(*t)).collect();
    is_unsafe(&refs)
}

// ---------------------------------------------------------------------------
// Folding / tokenization (memory-tree fold/tokens/words/same)
// ---------------------------------------------------------------------------

pub fn fold(value: &str) -> String {
    let decomposed: String = value
        .nfd()
        .filter(|c| !('\u{0300}'..='\u{036f}').contains(c))
        .collect();
    let collapsed = decomposed.split_whitespace().collect::<Vec<_>>().join(" ");
    collapsed.to_lowercase()
}

pub fn fold_quote(value: &str) -> String {
    let replaced: String = value
        .chars()
        .map(|c| match c {
            '“' | '”' | '«' | '»' | '„' | '‟' => '"',
            '‘' | '’' | '‚' | '‛' | '‹' | '›' => '\'',
            other => other,
        })
        .collect();
    fold(&replaced)
}

fn is_cjk(c: char) -> bool {
    matches!(c,
        '\u{4e00}'..='\u{9fff}'
        | '\u{3400}'..='\u{4dbf}'
        | '\u{3040}'..='\u{309f}'
        | '\u{30a0}'..='\u{30ff}'
        | '\u{ac00}'..='\u{d7af}'
        | '\u{1100}'..='\u{11ff}')
}

fn cjk_in(text: &str) -> bool {
    text.chars().any(is_cjk)
}

/// Word-like segments of the folded text (Intl.Segmenter approx):
/// runs of letters/numbers/underscore; each CJK char its own token.
pub fn tokens(value: &str) -> Vec<String> {
    let folded = fold(value);
    let mut out = Vec::new();
    let mut current = String::new();
    let flush = |current: &mut String, out: &mut Vec<String>| {
        if !current.is_empty() {
            out.push(std::mem::take(current));
        }
    };
    for c in folded.chars() {
        if is_cjk(c) {
            flush(&mut current, &mut out);
            out.push(c.to_string());
        } else if c.is_alphanumeric() || c == '_' {
            current.push(c);
        } else {
            flush(&mut current, &mut out);
        }
    }
    flush(&mut current, &mut out);
    out
}

pub fn words(value: &str) -> Vec<String> {
    tokens(value)
        .into_iter()
        .filter(|word| {
            word.chars().count() > 1 || word.chars().any(|c| c.is_ascii_digit()) || cjk_in(word)
        })
        .collect()
}

pub fn same_key(value: &str) -> String {
    tokens(value).join(" ")
}

pub fn same(a: &str, b: &str) -> bool {
    let left = same_key(a);
    !left.is_empty() && left == same_key(b)
}

// ---------------------------------------------------------------------------
// Tree helpers
// ---------------------------------------------------------------------------

pub fn locate<'a>(tree: &'a Tree, target: &str) -> Option<&'a Entry> {
    tree.entries.iter().find(|entry| entry.path() == target)
}

pub fn area_entries<'a>(tree: &'a Tree, target: &str) -> Vec<&'a Entry> {
    tree.entries
        .iter()
        .filter(|entry| entry.area == target)
        .collect()
}

pub fn status_of(entry: &Entry) -> &'static str {
    if entry.origin == "stated" {
        "stated"
    } else if entry.origin == "email" || entry.sources.len() > 1 {
        "observed"
    } else {
        "tentative"
    }
}

fn abstract_of(entry: &Entry) -> &str {
    entry.abstract_text.as_deref().unwrap_or(&entry.text)
}

pub fn free_slug(tree: &Tree, target: &str, base: &str) -> String {
    let taken: HashSet<&str> = tree
        .entries
        .iter()
        .filter(|entry| entry.area == target)
        .map(|entry| entry.slug.as_str())
        .collect();
    let mut value = base.to_string();
    let mut n = 2;
    while taken.contains(value.as_str()) {
        let suffix = n.to_string();
        let cut = 47usize.saturating_sub(suffix.len());
        let head: String = base.chars().take(cut).collect();
        let head = head.trim_end_matches('-');
        value = format!("{head}-{suffix}");
        n += 1;
    }
    value
}

pub fn slug_for(tree: &Tree, target: &str, text: &str) -> String {
    let base: String = fold(text)
        .split(|c: char| !(c.is_ascii_alphanumeric()))
        .filter(|word| word.chars().count() > 1 || word.chars().any(|c| c.is_ascii_digit()))
        .take(6)
        .collect::<Vec<_>>()
        .join("-");
    let base: String = base.chars().take(44).collect();
    let base = base.trim_end_matches('-');
    let base = if base.is_empty() { "note" } else { base };
    free_slug(tree, target, base)
}

/// Move an entry to the archive (memory-tree archive). Identity is
/// by path (entries are path-unique by construction).
pub fn archive_entry(tree: &mut Tree, entry: &Entry, reason: &str, now: &str, by: Option<&str>) {
    if let Some(index) = tree
        .entries
        .iter()
        .position(|item| item.path() == entry.path())
    {
        let removed = tree.entries.remove(index);
        tree.archive.push(Archived {
            entry: removed,
            archived: now.to_string(),
            reason: reason.to_string(),
            by: by.map(str::to_string),
        });
    }
}

pub fn index_layout(tree: &Tree, tentative: bool) -> Vec<(String, Vec<String>)> {
    let mut out = Vec::new();
    for target in AREAS {
        let mut entries: Vec<&Entry> = tree
            .entries
            .iter()
            .filter(|entry| entry.area == target && (tentative || status_of(entry) != "tentative"))
            .collect();
        entries.sort_by(|a, b| {
            let stated_a = status_of(a) == "stated";
            let stated_b = status_of(b) == "stated";
            stated_b.cmp(&stated_a).then_with(|| a.slug.cmp(&b.slug))
        });
        let rows: Vec<String> = entries
            .iter()
            .map(|entry| {
                let mut row = format!(
                    "{}: {}{}",
                    entry.slug,
                    entry.text,
                    if status_of(entry) == "tentative" {
                        " (tentative)"
                    } else {
                        ""
                    }
                );
                if let Some(bot) = &entry.bot {
                    row.push_str(&format!(" (bot {bot})"));
                }
                row
            })
            .collect();
        if !rows.is_empty() {
            out.push((target.to_string(), rows));
        }
    }
    out
}

fn term_matches(token_list: &[String], term: &str) -> bool {
    token_list.iter().any(|token| {
        token == term || ((term.chars().count() > 2 || cjk_in(term)) && token.starts_with(term))
    })
}

pub fn find(tree: &Tree, query: &str, within: Option<&str>) -> Vec<Value> {
    let mut terms: Vec<String> = Vec::new();
    for word in words(query) {
        if !terms.contains(&word) {
            terms.push(word);
        }
    }
    let mut hits: Vec<(i64, &Entry)> = Vec::new();
    for entry in &tree.entries {
        if within.is_some_and(|area| entry.area != area) {
            continue;
        }
        let name = words(&entry.slug);
        let brief = words(abstract_of(entry));
        let body = words(&entry.text);
        let mut score: i64 = 0;
        for term in &terms {
            if term_matches(&name, term) {
                score += 3;
            }
            if term_matches(&brief, term) {
                score += 2;
            }
            if term_matches(&body, term) {
                score += 1;
            }
        }
        if score > 0 {
            hits.push((score, entry));
        }
    }
    hits.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| b.1.updated.cmp(&a.1.updated)));
    hits.iter()
        .take(10)
        .map(|(_, entry)| {
            let mut out = json!({
                "path": entry.path(),
                "abstract": abstract_of(entry),
                "status": status_of(entry),
            });
            if let Some(bot) = &entry.bot {
                out["bot"] = json!(bot);
            }
            out
        })
        .collect()
}

pub fn open(tree: &Tree, target: &str) -> Result<Value, String> {
    if valid_area(target) {
        let mut entries: Vec<&Entry> = area_entries(tree, target);
        entries.sort_by(|a, b| a.slug.cmp(&b.slug));
        return Ok(json!({
            "path": target,
            "entries": entries.iter().map(|entry| {
                let mut out = json!({
                    "path": entry.path(),
                    "abstract": abstract_of(entry),
                    "status": status_of(entry),
                });
                if let Some(bot) = &entry.bot {
                    out["bot"] = json!(bot);
                }
                out
            }).collect::<Vec<_>>(),
        }));
    }
    let Some(entry) = locate(tree, target) else {
        return Err("The memory entry was not found.".to_string());
    };
    let mut out = json!({
        "path": entry.path(),
        "text": entry.text,
        "status": status_of(entry),
        "evidence": entry.sources.len(),
        "sources": entry.sources,
        "updated": entry.updated,
    });
    if let Some(bot) = &entry.bot {
        out["bot"] = json!(bot);
    }
    if let Some(fact) = &entry.fact {
        out["fact"] = fact_json(fact);
    }
    if let Some(expires) = &entry.expires {
        out["expires"] = json!(expires);
    }
    Ok(out)
}

pub fn fact_json(fact: &Fact) -> Value {
    let mut out = json!({
        "kind": fact.kind,
        "entities": fact.entities,
    });
    if let Some(v) = &fact.occurred_on {
        out["occurredOn"] = json!(v);
    }
    if let Some(v) = &fact.valid_from {
        out["validFrom"] = json!(v);
    }
    if let Some(v) = &fact.valid_to {
        out["validTo"] = json!(v);
    }
    out
}

/// MemorySource as served to clients (shared/memory.ts).
#[derive(Debug, Clone)]
pub struct MemorySource {
    pub id: String,
    pub text: Option<String>,
    pub at: Option<String>,
    pub channel: Option<String>,
    pub quote: Option<String>,
    pub can_open: Option<bool>,
    /// Chat display name the source message belongs to (`"Nod"` for
    /// the main chat; upstream `chat`).
    pub chat: Option<String>,
    /// Bot chat id of the source message, when it is in a bot chat.
    pub bot_id: Option<String>,
}

impl MemorySource {
    pub fn to_json(&self) -> Value {
        let mut out = json!({
            "id": self.id,
            "text": self.text,
            "at": self.at,
            "channel": self.channel,
        });
        if let Some(quote) = &self.quote {
            out["quote"] = json!(quote);
        }
        if let Some(open) = self.can_open {
            out["canOpenInCurrentChat"] = json!(open);
        }
        if let Some(chat) = &self.chat {
            out["chat"] = json!(chat);
        }
        if let Some(bot_id) = &self.bot_id {
            out["botId"] = json!(bot_id);
        }
        out
    }
}

pub fn view(
    tree: &Tree,
    source: &dyn Fn(&str) -> MemorySource,
    task: &dyn Fn(Option<&str>) -> Option<String>,
) -> Value {
    let sources_of = |entry: &Entry| -> Vec<Value> {
        entry
            .sources
            .iter()
            .map(|id| {
                let mut found = source(id);
                if let (Some(quote), Some(text)) = (&entry.quote, &found.text)
                    && fold_quote(text).contains(&fold_quote(quote))
                {
                    found.quote = Some(quote.clone());
                }
                found.to_json()
            })
            .collect()
    };
    let mut notes: Vec<&Entry> = tree.entries.iter().collect();
    notes.sort_by(|a, b| {
        b.updated
            .cmp(&a.updated)
            .then_with(|| a.path().cmp(&b.path()))
    });
    let notes_json: Vec<Value> = notes
        .iter()
        .map(|entry| {
            let mut out = json!({
                "path": entry.path(),
                "area": entry.area,
                "text": entry.text,
                "status": status_of(entry),
                "updated": entry.updated,
                "edited": entry.edited,
                "expires": entry.expires,
                "learnedFrom": if entry.origin == "email" { "email" } else { "" },
                "sources": sources_of(entry),
            });
            if entry.origin != "email" {
                out["learnedFrom"] = Value::Null;
            }
            if let Some(bot) = &entry.bot {
                out["bot"] = json!(bot);
            }
            if let Some(fact) = &entry.fact {
                out["fact"] = fact_json(fact);
            }
            out
        })
        .collect();
    let archive_json: Vec<Value> = tree
        .archive
        .iter()
        .rev()
        .map(|item| {
            let mut out = json!({
                "path": item.path(),
                "area": item.entry.area,
                "text": item.entry.text,
                "reason": item.reason,
                "by": item.by,
                "archived": item.archived,
                "sources": sources_of(&item.entry),
            });
            if let Some(fact) = &item.entry.fact {
                out["fact"] = fact_json(fact);
            }
            out
        })
        .collect();
    let mut skills: Vec<&Skill> = tree.skills.iter().collect();
    skills.sort_by(|a, b| b.updated.cmp(&a.updated).then_with(|| a.name.cmp(&b.name)));
    let skills_json: Vec<Value> = skills
        .iter()
        .map(|skill| {
            let mut out = json!({
                "name": skill.name,
                "description": skill.description,
                "body": skill.body,
                "learned": skill.learned,
                "updated": skill.updated,
                "edited": skill.edited,
                "task": task(skill.turn.as_deref()),
            });
            if let Some(overlay) = &skill.overlay_for {
                out["overlayFor"] = json!(overlay);
            }
            if let Some(version) = skill.version {
                out["version"] = json!(version);
            }
            if skill.stale == Some(true) {
                out["stale"] = json!(true);
            }
            if let Some(history) = &skill.history
                && !history.is_empty()
            {
                out["history"] = json!(
                    history
                        .iter()
                        .map(|h| json!({
                            "version": h.version,
                            "description": h.description,
                            "body": h.body,
                            "updated": h.updated,
                        }))
                        .collect::<Vec<_>>()
                );
            }
            out
        })
        .collect();
    let skill_archive_json: Vec<Value> = tree
        .skill_archive
        .iter()
        .rev()
        .map(|skill| {
            json!({
                "name": skill.name,
                "description": skill.description,
                "body": skill.body,
                "archived": skill.archived,
            })
        })
        .collect();
    json!({
        "saving": tree.enabled,
        "sensitive": tree.sensitive,
        "notes": notes_json,
        "archive": archive_json,
        "skills": skills_json,
        "skillArchive": skill_archive_json,
    })
}

// ---------------------------------------------------------------------------
// Rendering (JSON.stringify indent 1, schema key order)
// ---------------------------------------------------------------------------

enum J {
    Null,
    Bool(bool),
    Num(String),
    Str(String),
    Arr(Vec<J>),
    Obj(Vec<(String, J)>),
}

fn js_escape(text: &str, out: &mut String) {
    out.push('"');
    for c in text.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\u{08}' => out.push_str("\\b"),
            '\u{0c}' => out.push_str("\\f"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('"');
}

fn write_j(value: &J, level: usize, out: &mut String) {
    match value {
        J::Null => out.push_str("null"),
        J::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
        J::Num(n) => out.push_str(n),
        J::Str(s) => js_escape(s, out),
        J::Arr(items) => {
            if items.is_empty() {
                out.push_str("[]");
                return;
            }
            out.push_str("[\n");
            for (index, item) in items.iter().enumerate() {
                out.push_str(&" ".repeat(level + 1));
                write_j(item, level + 1, out);
                if index + 1 < items.len() {
                    out.push(',');
                }
                out.push('\n');
            }
            out.push_str(&" ".repeat(level));
            out.push(']');
        }
        J::Obj(pairs) => {
            if pairs.is_empty() {
                out.push_str("{}");
                return;
            }
            out.push_str("{\n");
            for (index, (key, item)) in pairs.iter().enumerate() {
                out.push_str(&" ".repeat(level + 1));
                js_escape(key, out);
                out.push_str(": ");
                write_j(item, level + 1, out);
                if index + 1 < pairs.len() {
                    out.push(',');
                }
                out.push('\n');
            }
            out.push_str(&" ".repeat(level));
            out.push('}');
        }
    }
}

fn opt_str(value: &Option<String>) -> J {
    match value {
        Some(text) => J::Str(text.clone()),
        None => J::Null,
    }
}

fn entry_j(entry: &Entry) -> J {
    let mut pairs: Vec<(String, J)> = vec![
        ("area".to_string(), J::Str(entry.area.clone())),
        ("slug".to_string(), J::Str(entry.slug.clone())),
        ("text".to_string(), J::Str(entry.text.clone())),
    ];
    if let Some(abstract_text) = &entry.abstract_text {
        pairs.push(("abstract".to_string(), J::Str(abstract_text.clone())));
    }
    pairs.push(("origin".to_string(), J::Str(entry.origin.clone())));
    pairs.push(("updated".to_string(), J::Str(entry.updated.clone())));
    if let Some(edited) = &entry.edited {
        pairs.push(("edited".to_string(), J::Str(edited.clone())));
    }
    pairs.push((
        "sources".to_string(),
        J::Arr(entry.sources.iter().map(|s| J::Str(s.clone())).collect()),
    ));
    if let Some(expires) = &entry.expires {
        pairs.push(("expires".to_string(), J::Str(expires.clone())));
    }
    if let Some(fact) = &entry.fact {
        pairs.push(("fact".to_string(), fact_j(fact)));
    }
    if let Some(quote) = &entry.quote {
        pairs.push(("quote".to_string(), J::Str(quote.clone())));
    }
    if let Some(bot) = &entry.bot {
        pairs.push(("bot".to_string(), J::Str(bot.clone())));
    }
    J::Obj(pairs)
}

fn fact_j(fact: &Fact) -> J {
    let mut pairs: Vec<(String, J)> = vec![
        ("kind".to_string(), J::Str(fact.kind.clone())),
        (
            "entities".to_string(),
            J::Arr(fact.entities.iter().map(|e| J::Str(e.clone())).collect()),
        ),
    ];
    if let Some(v) = &fact.occurred_on {
        pairs.push(("occurredOn".to_string(), J::Str(v.clone())));
    }
    if let Some(v) = &fact.valid_from {
        pairs.push(("validFrom".to_string(), J::Str(v.clone())));
    }
    if let Some(v) = &fact.valid_to {
        pairs.push(("validTo".to_string(), J::Str(v.clone())));
    }
    J::Obj(pairs)
}

fn archived_j(item: &Archived) -> J {
    let J::Obj(mut pairs) = entry_j(&item.entry) else {
        unreachable!();
    };
    pairs.push(("archived".to_string(), J::Str(item.archived.clone())));
    pairs.push(("reason".to_string(), J::Str(item.reason.clone())));
    if let Some(by) = &item.by {
        pairs.push(("by".to_string(), J::Str(by.clone())));
    }
    J::Obj(pairs)
}

fn skill_j(skill: &Skill) -> J {
    let mut pairs: Vec<(String, J)> = vec![
        ("name".to_string(), J::Str(skill.name.clone())),
        ("description".to_string(), J::Str(skill.description.clone())),
        ("body".to_string(), J::Str(skill.body.clone())),
        ("learned".to_string(), J::Str(skill.learned.clone())),
        ("updated".to_string(), J::Str(skill.updated.clone())),
    ];
    if let Some(used) = &skill.used {
        pairs.push(("used".to_string(), J::Str(used.clone())));
    }
    if let Some(edited) = &skill.edited {
        pairs.push(("edited".to_string(), J::Str(edited.clone())));
    }
    if let Some(turn) = &skill.turn {
        pairs.push(("turn".to_string(), J::Str(turn.clone())));
    }
    if let Some(overlay) = &skill.overlay_for {
        pairs.push(("overlayFor".to_string(), J::Str(overlay.clone())));
    }
    if let Some(version) = skill.version {
        pairs.push(("version".to_string(), J::Num(version.to_string())));
    }
    if let Some(history) = &skill.history {
        pairs.push((
            "history".to_string(),
            J::Arr(
                history
                    .iter()
                    .map(|h| {
                        J::Obj(vec![
                            ("version".to_string(), J::Num(h.version.to_string())),
                            ("description".to_string(), J::Str(h.description.clone())),
                            ("body".to_string(), J::Str(h.body.clone())),
                            ("updated".to_string(), J::Str(h.updated.clone())),
                        ])
                    })
                    .collect(),
            ),
        ));
    }
    if let Some(failures) = skill.failures {
        pairs.push(("failures".to_string(), J::Num(failures.to_string())));
    }
    if let Some(stale) = skill.stale {
        pairs.push(("stale".to_string(), J::Bool(stale)));
    }
    J::Obj(pairs)
}

fn archived_skill_j(skill: &ArchivedSkill) -> J {
    let mut pairs: Vec<(String, J)> = vec![
        ("name".to_string(), J::Str(skill.name.clone())),
        ("description".to_string(), J::Str(skill.description.clone())),
        ("body".to_string(), J::Str(skill.body.clone())),
        ("learned".to_string(), J::Str(skill.learned.clone())),
        ("updated".to_string(), J::Str(skill.updated.clone())),
    ];
    if let Some(used) = &skill.used {
        pairs.push(("used".to_string(), J::Str(used.clone())));
    }
    if let Some(edited) = &skill.edited {
        pairs.push(("edited".to_string(), J::Str(edited.clone())));
    }
    if let Some(turn) = &skill.turn {
        pairs.push(("turn".to_string(), J::Str(turn.clone())));
    }
    if let Some(overlay) = &skill.overlay_for {
        pairs.push(("overlayFor".to_string(), J::Str(overlay.clone())));
    }
    if let Some(version) = skill.version {
        pairs.push(("version".to_string(), J::Num(version.to_string())));
    }
    if let Some(failures) = skill.failures {
        pairs.push(("failures".to_string(), J::Num(failures.to_string())));
    }
    if let Some(stale) = skill.stale {
        pairs.push(("stale".to_string(), J::Bool(stale)));
    }
    pairs.push(("archived".to_string(), J::Str(skill.archived.clone())));
    J::Obj(pairs)
}

fn render_with_archive(
    tree: &Tree,
    archive: &[Archived],
    skill_archive: &[ArchivedSkill],
) -> Vec<u8> {
    let mut entries: Vec<&Entry> = tree.entries.iter().collect();
    entries.sort_by(|a, b| {
        area_index(&a.area)
            .cmp(&area_index(&b.area))
            .then_with(|| a.slug.cmp(&b.slug))
    });
    let mut root: Vec<(String, J)> = vec![
        ("version".to_string(), J::Num("2".to_string())),
        ("enabled".to_string(), J::Bool(tree.enabled)),
        ("sensitive".to_string(), J::Bool(tree.sensitive)),
        ("reflected".to_string(), opt_str(&tree.reflected)),
        (
            "generation".to_string(),
            J::Num(tree.generation.to_string()),
        ),
        ("retries".to_string(), J::Num(tree.retries.to_string())),
        (
            "entries".to_string(),
            J::Arr(entries.iter().map(|e| entry_j(e)).collect()),
        ),
        (
            "archive".to_string(),
            J::Arr(archive.iter().map(archived_j).collect()),
        ),
    ];
    if !tree.skills.is_empty() {
        let mut skills: Vec<&Skill> = tree.skills.iter().collect();
        skills.sort_by(|a, b| a.name.cmp(&b.name));
        root.push((
            "skills".to_string(),
            J::Arr(skills.iter().map(|s| skill_j(s)).collect()),
        ));
    }
    if !skill_archive.is_empty() {
        root.push((
            "skillArchive".to_string(),
            J::Arr(skill_archive.iter().map(|s| archived_skill_j(s)).collect()),
        ));
    }
    let mut out = String::new();
    write_j(&J::Obj(root), 0, &mut out);
    out.into_bytes()
}

/// Serialize the tree, dropping the oldest archived items (notes
/// and let-go skills together, oldest `archived` first) until it
/// fits 256 KiB. Errors when entries alone overflow.
pub fn render(tree: &Tree) -> Result<Vec<u8>, String> {
    let mut bytes = render_with_archive(tree, &tree.archive, &tree.skill_archive);
    // Oldest-first drop order across both archives (upstream
    // `render`): tag each item by (kind, index), sort by archived.
    let mut oldest: Vec<(String, u8, usize)> = tree
        .archive
        .iter()
        .enumerate()
        .map(|(index, item)| (item.archived.clone(), 0u8, index))
        .chain(
            tree.skill_archive
                .iter()
                .enumerate()
                .map(|(index, item)| (item.archived.clone(), 1u8, index)),
        )
        .collect();
    oldest.sort();
    for drop in 1..=oldest.len() {
        if bytes.len() <= MAX_BYTES {
            break;
        }
        let dropped: std::collections::HashSet<(u8, usize)> = oldest[..drop]
            .iter()
            .map(|(_, kind, index)| (*kind, *index))
            .collect();
        let archive: Vec<Archived> = tree
            .archive
            .iter()
            .enumerate()
            .filter(|(index, _)| !dropped.contains(&(0u8, *index)))
            .map(|(_, item)| item.clone())
            .collect();
        let skill_archive: Vec<ArchivedSkill> = tree
            .skill_archive
            .iter()
            .enumerate()
            .filter(|(index, _)| !dropped.contains(&(1u8, *index)))
            .map(|(_, item)| item.clone())
            .collect();
        bytes = render_with_archive(tree, &archive, &skill_archive);
    }
    if bytes.len() > MAX_BYTES {
        return Err("Memory is full. Forget a note first.".to_string());
    }
    Ok(bytes)
}

pub fn fits(tree: &Tree, preserve_archive: bool) -> bool {
    if preserve_archive {
        return render_with_archive(tree, &tree.archive, &tree.skill_archive).len() <= MAX_BYTES;
    }
    render(tree).is_ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(area: &str, slug: &str, text: &str, origin: &str) -> Entry {
        Entry {
            area: area.to_string(),
            slug: slug.to_string(),
            text: text.to_string(),
            abstract_text: None,
            origin: origin.to_string(),
            updated: "2026-11-03T09:00:00.000Z".to_string(),
            edited: Some("2026-11-03T09:00:00.000Z".to_string()),
            sources: Vec::new(),
            expires: None,
            fact: None,
            quote: None,
            bot: None,
        }
    }

    #[test]
    fn render_matches_node_stringify() {
        let mut tree = Tree::empty();
        tree.entries.push(entry(
            "about",
            "lives-in-lisbon",
            "Lives in Lisbon",
            "stated",
        ));
        let rendered = String::from_utf8(render(&tree).unwrap()).unwrap();
        let expected = "{\n \"version\": 2,\n \"enabled\": true,\n \"sensitive\": false,\n \"reflected\": null,\n \"generation\": 0,\n \"retries\": 0,\n \"entries\": [\n  {\n   \"area\": \"about\",\n   \"slug\": \"lives-in-lisbon\",\n   \"text\": \"Lives in Lisbon\",\n   \"origin\": \"stated\",\n   \"updated\": \"2026-11-03T09:00:00.000Z\",\n   \"edited\": \"2026-11-03T09:00:00.000Z\",\n   \"sources\": []\n  }\n ],\n \"archive\": []\n}";
        assert_eq!(rendered, expected);
        let empty = String::from_utf8(render(&Tree::empty()).unwrap()).unwrap();
        assert_eq!(
            empty,
            "{\n \"version\": 2,\n \"enabled\": true,\n \"sensitive\": false,\n \"reflected\": null,\n \"generation\": 0,\n \"retries\": 0,\n \"entries\": [],\n \"archive\": []\n}"
        );
        // Round-trip.
        let parsed = parse(Some(rendered.as_bytes()));
        assert_eq!(parsed.entries.len(), 1);
        assert_eq!(parsed.entries[0].slug, "lives-in-lisbon");
    }

    #[test]
    fn parse_drops_invalid_unevidenced_unsafe_and_dupes() {
        let doc = json!({
            "enabled": false,
            "generation": 3.5,
            "retries": 99,
            "entries": [
                { "area": "about", "slug": "ok-note", "text": "Fine", "origin": "stated", "updated": "2026-11-03T09:00:00.000Z", "edited": "2026-11-03T09:00:00.000Z", "sources": [] },
                { "area": "about", "slug": "no-evidence", "text": "Maybe", "origin": "inferred", "updated": "2026-11-03T09:00:00.000Z", "sources": [] },
                { "area": "about", "slug": "card-note", "text": "Card 4111 1111 1111 1111", "origin": "stated", "updated": "2026-11-03T09:00:00.000Z", "edited": "2026-11-03T09:00:00.000Z", "sources": [] },
                { "area": "about", "slug": "ok-note", "text": "Dupe path", "origin": "stated", "updated": "2026-11-03T09:00:00.000Z", "edited": "2026-11-03T09:00:00.000Z", "sources": [] },
                { "area": "bogus", "slug": "x", "text": "Bad area", "origin": "stated", "updated": "2026-11-03T09:00:00.000Z", "edited": "2026-11-03T09:00:00.000Z", "sources": [] }
            ],
            "archive": [],
            "skills": []
        });
        let tree = parse(Some(serde_json::to_vec(&doc).unwrap().as_slice()));
        assert!(!tree.enabled);
        assert_eq!(tree.generation, 0, "non-integer generation clamps to 0");
        assert_eq!(tree.retries, 0, "out-of-range retries clamps to 0");
        assert_eq!(tree.entries.len(), 1, "{:?}", tree.entries);
        assert_eq!(tree.entries[0].slug, "ok-note");
    }

    #[test]
    fn secret_detection() {
        assert!(is_unsafe(&[Some("pay with 4111 1111 1111 1111 now")]));
        assert!(is_unsafe(&[Some("card\n4111 1111\n1111 1111")]));
        assert!(is_unsafe(&[Some("key sk-proj-abcdefghijklmnopqr")]));
        assert!(is_unsafe(&[Some("see https://user:pass@example.com/x")]));
        assert!(!is_unsafe(&[Some("Total was 4111 dollars in 2026")]));
        assert!(!is_unsafe(&[Some("Lives in Lisbon, works remotely")]));
    }

    #[test]
    fn fold_and_same() {
        assert_eq!(fold("  Café   MÜLLER "), "cafe muller");
        assert!(same("Likes Café au lait!", "likes cafe au lait"));
        assert!(!same("likes tea", "likes coffee"));
        assert_eq!(
            slug_for(&Tree::empty(), "about", "Lives in Lisbon!"),
            "lives-in-lisbon"
        );
        assert_eq!(slug_for(&Tree::empty(), "about", "!!!"), "note");
    }

    #[test]
    fn find_ranks_slug_then_brief_then_body() {
        let mut tree = Tree::empty();
        tree.entries
            .push(entry("people", "ana", "Ana is my sister", "stated"));
        tree.entries.push(entry(
            "preferences",
            "coffee-order",
            "Ana likes flat whites",
            "stated",
        ));
        let hits = find(&tree, "Ana", None);
        assert_eq!(hits.len(), 2);
        assert_eq!(hits[0]["path"], json!("people/ana"));
    }

    #[test]
    fn render_overflow_throws_and_archive_prunes() {
        let mut tree = Tree::empty();
        // Archive alone overflows: render prunes the oldest prefix.
        for i in 0..400 {
            let mut archived = entry("about", &format!("old-{i}"), "Old note", "stated");
            archived.text = format!("Old note {i} {}", "x".repeat(900));
            tree.archive.push(Archived {
                entry: archived,
                archived: "2026-11-03T09:00:00.000Z".to_string(),
                reason: "expired".to_string(),
                by: None,
            });
        }
        let bytes = render(&tree).expect("pruned render fits");
        assert!(bytes.len() <= MAX_BYTES);
        assert!(fits(&tree, false));
        assert!(!fits(&tree, true));
        // Entries alone overflow -> throw.
        let mut huge = Tree::empty();
        huge.entries
            .push(entry("about", "huge", &"x".repeat(MAX_BYTES), "stated"));
        assert_eq!(
            render(&huge).unwrap_err(),
            "Memory is full. Forget a note first."
        );
    }
}
