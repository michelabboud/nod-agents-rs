//! `calendar`: an iCalendar (.ics) file of events, for import into any
//! calendar app.
//!
//! Written with the `icalendar` crate, which folds lines at 75 octets on
//! character boundaries, ends lines with CRLF and escapes TEXT values
//! (SUMMARY, DESCRIPTION, LOCATION, X-…). Three gaps in it are closed here:
//! it escapes neither `NAME` nor CR (so both are handled before a value
//! reaches it), it stamps the current time and a random UID when none is
//! given (so both are always given, derived from the spec), and it cannot
//! write VTIMEZONE blocks (so a time zone travels as an IANA `TZID`, which
//! Google Calendar, Apple Calendar, Thunderbird and Outlook resolve by name).

use std::collections::BTreeSet;

use icalendar::{Alarm, Calendar as IcsCalendar, Component, Event, EventLike, Property, Trigger};
use schemars::JsonSchema;
use serde::Deserialize;

use crate::error::{ArtifactError, Result};
use crate::kind::{Ctx, Kind, Produced};

/// Most events in one file.
pub const MAX_EVENTS: usize = 5_000;
/// Most attendees on one event.
pub const MAX_ATTENDEES: usize = 500;
/// Most reminders on one event.
pub const MAX_REMINDERS: usize = 10;
/// Longest reminder lead time, in minutes (four weeks).
pub const MAX_REMINDER_MINUTES: u32 = 40_320;
/// Longest text field (title, description, location, name), in bytes.
pub const MAX_TEXT_BYTES: usize = 64 * 1024;
/// Longest URL, UID, e-mail address or time-zone name, in bytes.
pub const MAX_SHORT_BYTES: usize = 2048;
/// The product identifier written into every file.
pub const PRODID: &str = "-//Nod//nod-artifacts//EN";
/// Domain part of the UIDs derived from event content.
pub const UID_DOMAIN: &str = "nod-artifacts";

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Spec {
    /// Calendar name shown by the app that imports it, for example "Team
    /// offsite".
    #[serde(default)]
    pub name: Option<String>,
    /// Default IANA time zone for events that give none, for example
    /// "Europe/Paris" or "America/New_York".
    #[serde(default)]
    pub timezone: Option<String>,
    /// When the file was made, in UTC ("2026-12-18T09:30:00Z"); written as
    /// every event's DTSTAMP. Default: each event's own start, so the same
    /// spec always gives the same file.
    #[serde(default)]
    pub stamp: Option<String>,
    /// The events, written in this order.
    pub events: Vec<EventSpec>,
}

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct EventSpec {
    /// Event title.
    pub title: String,
    /// Start. Local time "2026-12-24T18:00" (in `timezone`), UTC
    /// "2026-12-24T17:00:00Z", with an offset "2026-12-24T18:00:00+01:00"
    /// (converted to UTC), or a date "2026-12-24" for an all-day event.
    pub start: String,
    /// End, written the same way as `start` (local, UTC or date). Must be
    /// after the start. Default: one hour after a timed start; the end of
    /// the day for an all-day event. For all-day events the end date is the
    /// last day of the event (inclusive): "2026-12-26" for 24–26 December.
    #[serde(default)]
    pub end: Option<String>,
    /// All-day event. Default: true when `start` is a date without a time.
    #[serde(default)]
    pub all_day: Option<bool>,
    /// IANA time zone of `start` and `end`, for example "Europe/Berlin".
    /// Overrides the calendar's `timezone`. Not allowed with UTC times.
    #[serde(default)]
    pub timezone: Option<String>,
    /// Where it happens (an address or a room).
    #[serde(default)]
    pub location: Option<String>,
    /// Longer notes; line breaks are kept.
    #[serde(default)]
    pub description: Option<String>,
    /// A web link for the event (http or https).
    #[serde(default)]
    pub url: Option<String>,
    /// Repetition as an RFC 5545 RRULE, for example "FREQ=WEEKLY;BYDAY=MO,WE"
    /// or "FREQ=MONTHLY;COUNT=6". FREQ is required.
    #[serde(default)]
    pub recurrence: Option<String>,
    /// Reminders, as minutes before the start (for example [15, 1440]).
    #[serde(default)]
    pub reminders_minutes_before: Vec<u32>,
    /// People invited.
    #[serde(default)]
    pub attendees: Vec<Person>,
    /// Who organises it.
    #[serde(default)]
    pub organizer: Option<Person>,
    /// Stable identifier, to update an event already imported. Default: one
    /// derived from the event's content.
    #[serde(default)]
    pub uid: Option<String>,
}

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Person {
    /// Display name, for example "Ada Lovelace".
    #[serde(default)]
    pub name: Option<String>,
    /// E-mail address.
    pub email: String,
}

pub struct Calendar;

impl Kind for Calendar {
    const NAME: &'static str = "calendar";
    const SUMMARY: &'static str =
        "An iCalendar (.ics) file of events with time zones, repeats, reminders and attendees.";
    const EXTENSIONS: &'static [&'static str] = &["ics"];
    type Spec = Spec;

    fn make(spec: Spec, _ctx: &Ctx<'_>) -> Result<Produced> {
        Ok(Produced::Bytes(render(&spec)?.into_bytes()))
    }
}

fn render(spec: &Spec) -> Result<String> {
    if spec.events.is_empty() {
        return Err(ArtifactError::spec("events", "needs at least one event"));
    }
    if spec.events.len() > MAX_EVENTS {
        return Err(ArtifactError::limit(format!(
            "more than {MAX_EVENTS} events"
        )));
    }
    let mut calendar = IcsCalendar::empty();
    calendar.append_property(Property::new("VERSION", "2.0"));
    calendar.append_property(Property::new("PRODID", PRODID));
    calendar.append_property(Property::new("CALSCALE", "GREGORIAN"));
    calendar.append_property(Property::new("METHOD", "PUBLISH"));
    if let Some(name) = &spec.name {
        let name = text("name", name)?;
        // icalendar escapes X- properties but not NAME (RFC 7986).
        calendar.append_property(Property::new("NAME", escape_text(&name)));
        calendar.append_property(Property::new("X-WR-CALNAME", name));
    }
    let default_zone = match &spec.timezone {
        Some(zone) => Some(timezone("timezone", zone)?),
        None => None,
    };
    if let Some(zone) = &default_zone {
        calendar.append_property(Property::new("X-WR-TIMEZONE", zone.as_str()));
    }
    let stamp = match &spec.stamp {
        Some(raw) => match When::parse(raw) {
            Some(When::Utc(at)) => Some(at),
            _ => {
                return Err(ArtifactError::spec(
                    "stamp",
                    "must be a UTC time such as \"2026-12-18T09:30:00Z\"",
                ));
            }
        },
        None => None,
    };
    let mut uids = BTreeSet::new();
    for (index, event) in spec.events.iter().enumerate() {
        let made = build_event(
            event,
            &format!("events[{index}]"),
            default_zone.as_deref(),
            stamp,
            &mut uids,
        )?;
        calendar.push(made);
    }
    Ok(calendar.to_string())
}

fn build_event(
    spec: &EventSpec,
    at: &str,
    default_zone: Option<&str>,
    stamp: Option<DateTime>,
    uids: &mut BTreeSet<String>,
) -> Result<Event> {
    let title = text(&format!("{at}.title"), &spec.title)?;
    if title.trim().is_empty() {
        return Err(ArtifactError::spec(format!("{at}.title"), "is empty"));
    }
    let start =
        When::parse(&spec.start).ok_or_else(|| bad_time(&format!("{at}.start"), &spec.start))?;
    let end = match &spec.end {
        Some(raw) => Some(When::parse(raw).ok_or_else(|| bad_time(&format!("{at}.end"), raw))?),
        None => None,
    };
    let all_day = spec.all_day.unwrap_or(matches!(start, When::Date(_)));
    let zone = match &spec.timezone {
        Some(zone) => Some(timezone(&format!("{at}.timezone"), zone)?),
        None => default_zone.map(str::to_string),
    };

    let mut event = Event::new();
    event.summary(&title);
    if all_day {
        let When::Date(first) = start else {
            return Err(ArtifactError::spec(
                format!("{at}.start"),
                "an all-day event starts on a date such as \"2026-12-24\", without a time",
            ));
        };
        let last = match end {
            None => first,
            Some(When::Date(last)) => last,
            Some(_) => {
                return Err(ArtifactError::spec(
                    format!("{at}.end"),
                    "an all-day event ends on a date such as \"2026-12-26\", without a time",
                ));
            }
        };
        if last < first {
            return Err(ArtifactError::spec(
                format!("{at}.end"),
                "is before the start",
            ));
        }
        // DTEND of a DATE event is exclusive: the day after the last day.
        let after = last.next_day();
        event.append_property(date_property("DTSTART", first));
        event.append_property(date_property("DTEND", after));
    } else {
        if matches!(start, When::Date(_)) {
            return Err(ArtifactError::spec(
                format!("{at}.start"),
                "give a time (\"2026-12-24T18:00\") or set all_day to true",
            ));
        }
        let utc_zone = zone
            .as_deref()
            .is_some_and(|z| matches!(z, "UTC" | "Etc/UTC" | "Etc/GMT" | "GMT"));
        if matches!(start, When::Utc(_)) && spec.timezone.is_some() {
            return Err(ArtifactError::spec(
                format!("{at}.timezone"),
                "the start is already in UTC (ends in Z or has an offset); drop the timezone or write a local time",
            ));
        }
        event.append_property(time_property("DTSTART", start, zone.as_deref(), utc_zone));
        match end {
            None => {
                event.append_property(Property::new("DURATION", "PT1H"));
            }
            Some(end) => {
                let same_form = matches!(
                    (start, end),
                    (When::Local(_), When::Local(_)) | (When::Utc(_), When::Utc(_))
                );
                if !same_form {
                    return Err(ArtifactError::spec(
                        format!("{at}.end"),
                        "write the end the same way as the start (both local times, or both UTC)",
                    ));
                }
                if end.key() <= start.key() {
                    return Err(ArtifactError::spec(
                        format!("{at}.end"),
                        "must be after the start",
                    ));
                }
                event.append_property(time_property("DTEND", end, zone.as_deref(), utc_zone));
            }
        }
    }

    if let Some(location) = &spec.location {
        event.location(&text(&format!("{at}.location"), location)?);
    }
    if let Some(description) = &spec.description {
        event.description(&text(&format!("{at}.description"), description)?);
    }
    if let Some(url) = &spec.url {
        event.url(&web_url(&format!("{at}.url"), url)?);
    }
    if let Some(rule) = &spec.recurrence {
        event.append_property(Property::new(
            "RRULE",
            rrule(&format!("{at}.recurrence"), rule)?,
        ));
    }
    if spec.attendees.len() > MAX_ATTENDEES {
        return Err(ArtifactError::limit(format!(
            "{at}.attendees has more than {MAX_ATTENDEES} people"
        )));
    }
    for (index, person) in spec.attendees.iter().enumerate() {
        let field = format!("{at}.attendees[{index}]");
        let mut property = Property::new(
            "ATTENDEE",
            format!(
                "mailto:{}",
                email(&format!("{field}.email"), &person.email)?
            ),
        );
        if let Some(name) = &person.name {
            property.add_parameter("CN", &parameter_text(&format!("{field}.name"), name)?);
        }
        property.add_parameter("ROLE", "REQ-PARTICIPANT");
        property.add_parameter("PARTSTAT", "NEEDS-ACTION");
        event.append_multi_property(property);
    }
    if let Some(person) = &spec.organizer {
        let field = format!("{at}.organizer");
        let mut property = Property::new(
            "ORGANIZER",
            format!(
                "mailto:{}",
                email(&format!("{field}.email"), &person.email)?
            ),
        );
        if let Some(name) = &person.name {
            property.add_parameter("CN", &parameter_text(&format!("{field}.name"), name)?);
        }
        event.append_property(property);
    }
    if spec.reminders_minutes_before.len() > MAX_REMINDERS {
        return Err(ArtifactError::limit(format!(
            "{at}.reminders_minutes_before has more than {MAX_REMINDERS} reminders"
        )));
    }
    for (index, minutes) in spec.reminders_minutes_before.iter().enumerate() {
        if *minutes > MAX_REMINDER_MINUTES {
            return Err(ArtifactError::spec(
                format!("{at}.reminders_minutes_before[{index}]"),
                format!("at most {MAX_REMINDER_MINUTES} minutes (four weeks)"),
            ));
        }
    }

    let dtstamp = stamp.unwrap_or(match start {
        When::Date(date) => DateTime {
            date,
            hour: 0,
            minute: 0,
            second: 0,
        },
        When::Local(at) | When::Utc(at) => at,
    });
    let dtstamp = format!("{}Z", dtstamp.compact());
    event.append_property(Property::new("DTSTAMP", dtstamp.as_str()));

    let uid = match &spec.uid {
        Some(uid) => {
            let uid = short(&format!("{at}.uid"), uid)?;
            if uid.is_empty() || uid.chars().any(char::is_whitespace) {
                return Err(ArtifactError::spec(
                    format!("{at}.uid"),
                    "must be non-empty without spaces",
                ));
            }
            if !uids.insert(uid.clone()) {
                return Err(ArtifactError::spec(
                    format!("{at}.uid"),
                    "is used by another event",
                ));
            }
            uid
        }
        None => derived_uid(spec, uids),
    };
    event.uid(&uid);
    for (index, minutes) in spec.reminders_minutes_before.iter().enumerate() {
        let mut alarm = reminder(*minutes, &title)?;
        // icalendar writes the current time and a random UID into any
        // component without them, alarms included (RFC 9074 gives alarms a
        // UID); both are fixed here so the file stays deterministic.
        alarm.append_property(Property::new("DTSTAMP", dtstamp.as_str()));
        alarm.append_property(Property::new("UID", format!("{uid}-alarm-{}", index + 1)));
        event.alarm(alarm);
    }
    Ok(event.done())
}

/// A VALARM that shows the event title `minutes` before the start.
fn reminder(minutes: u32, title: &str) -> Result<Alarm> {
    // icalendar builds triggers from chrono durations, and this crate does
    // not depend on chrono: icalendar parses the lead time from its RFC 5545
    // text, and the parsed duration is negated (before the start).
    let lead = Property::new("TRIGGER", format!("PT{minutes}M"));
    let Ok(Trigger::Duration(lead, _)) = Trigger::try_from(&lead) else {
        return Err(ArtifactError::failed(format!(
            "could not build a reminder {minutes} minutes before the start"
        )));
    };
    Ok(Alarm::display(title, Trigger::Duration(-lead, None)))
}

fn derived_uid(spec: &EventSpec, uids: &mut BTreeSet<String>) -> String {
    let mut hasher = Fnv128::new();
    for part in [
        Some(spec.title.as_str()),
        Some(spec.start.as_str()),
        spec.end.as_deref(),
        spec.timezone.as_deref(),
        spec.location.as_deref(),
        spec.recurrence.as_deref(),
    ] {
        hasher.write(part.unwrap_or("").as_bytes());
        hasher.write(&[0xff]);
    }
    let base = format!("{:032x}", hasher.finish());
    let mut uid = format!("{base}@{UID_DOMAIN}");
    let mut counter = 2;
    while !uids.insert(uid.clone()) {
        uid = format!("{base}-{counter}@{UID_DOMAIN}");
        counter += 1;
    }
    uid
}

/// FNV-1a with a 128-bit state: stable across builds and platforms, enough
/// to keep UIDs apart. Not a security hash; UIDs only need to be distinct.
struct Fnv128(u128);

impl Fnv128 {
    const OFFSET: u128 = 0x6c62_272e_07bb_0142_62b8_2175_6295_c58d;
    const PRIME: u128 = 0x0000_0000_0100_0000_0000_0000_0000_013b;

    fn new() -> Self {
        Self(Self::OFFSET)
    }

    fn write(&mut self, bytes: &[u8]) {
        for byte in bytes {
            self.0 ^= u128::from(*byte);
            self.0 = self.0.wrapping_mul(Self::PRIME);
        }
    }

    fn finish(&self) -> u128 {
        self.0
    }
}

fn bad_time(field: &str, raw: &str) -> ArtifactError {
    ArtifactError::spec(
        field,
        format!(
            "`{raw}` is not a time; use \"2026-12-24T18:00\", \"2026-12-24T17:00:00Z\", \"2026-12-24T18:00:00+01:00\" or a date \"2026-12-24\""
        ),
    )
}

fn date_property(key: &str, date: Date) -> Property {
    let mut property = Property::new(key, date.compact());
    property.add_parameter("VALUE", "DATE");
    property.done()
}

fn time_property(key: &str, when: When, zone: Option<&str>, utc_zone: bool) -> Property {
    match when {
        When::Utc(at) => Property::new(key, format!("{}Z", at.compact())),
        When::Local(at) if utc_zone => Property::new(key, format!("{}Z", at.compact())),
        When::Local(at) => {
            let mut property = Property::new(key, at.compact());
            if let Some(zone) = zone {
                property.add_parameter("TZID", zone);
            }
            property.done()
        }
        When::Date(date) => date_property(key, date),
    }
}

/// A text value: CR and CRLF become LF, other control characters except
/// tab are dropped, and the length is capped. icalendar escapes the rest.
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
        .collect())
}

/// A parameter value (CN): no control characters and no double quotes,
/// which a parameter value cannot carry; icalendar quotes the rest.
fn parameter_text(field: &str, raw: &str) -> Result<String> {
    let value: String = short(field, raw)?
        .chars()
        .filter(|c| !c.is_control() && *c != '"')
        .collect();
    Ok(value.trim().to_string())
}

fn short(field: &str, raw: &str) -> Result<String> {
    if raw.len() > MAX_SHORT_BYTES {
        return Err(ArtifactError::limit(format!(
            "{field} is longer than {MAX_SHORT_BYTES} bytes"
        )));
    }
    if raw.chars().any(char::is_control) {
        return Err(ArtifactError::spec(field, "contains a control character"));
    }
    Ok(raw.trim().to_string())
}

/// RFC 5545 TEXT escaping, for the one property icalendar leaves raw.
fn escape_text(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace(';', "\\;")
        .replace(',', "\\,")
        .replace('\n', "\\n")
}

/// An e-mail address: one `@`, something on both sides, and none of the
/// characters that would break out of a `mailto:` value.
fn email(field: &str, raw: &str) -> Result<String> {
    let value = short(field, raw)?;
    let valid = value.matches('@').count() == 1
        && !value.starts_with('@')
        && !value.ends_with('@')
        && value.chars().all(|c| {
            !c.is_whitespace()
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
    Ok(value)
}

fn web_url(field: &str, raw: &str) -> Result<String> {
    let value = short(field, raw)?;
    let lower = value.to_ascii_lowercase();
    let scheme = lower.starts_with("https://") || lower.starts_with("http://");
    if !scheme || value.chars().any(|c| c.is_whitespace() || c == '"') {
        return Err(ArtifactError::spec(
            field,
            "must be an http:// or https:// link without spaces",
        ));
    }
    Ok(value)
}

/// An IANA time-zone name ("Europe/Paris", "America/Argentina/Buenos_Aires",
/// "UTC"). Only the shape is checked: the tool carries no time-zone
/// database, and calendar apps resolve the name themselves.
fn timezone(field: &str, raw: &str) -> Result<String> {
    let value = raw.trim();
    let part_ok = |part: &str| {
        !part.is_empty()
            && part
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '+'))
    };
    let valid = value.len() <= 64
        && value
            .chars()
            .next()
            .is_some_and(|c| c.is_ascii_alphabetic())
        && value.split('/').all(part_ok);
    if !valid {
        return Err(ArtifactError::spec(
            field,
            format!("`{value}` is not an IANA time zone such as \"Europe/Paris\""),
        ));
    }
    Ok(value.to_string())
}

const RRULE_KEYS: &[&str] = &[
    "FREQ",
    "UNTIL",
    "COUNT",
    "INTERVAL",
    "BYSECOND",
    "BYMINUTE",
    "BYHOUR",
    "BYDAY",
    "BYMONTHDAY",
    "BYYEARDAY",
    "BYWEEKNO",
    "BYMONTH",
    "BYSETPOS",
    "WKST",
];
const FREQUENCIES: &[&str] = &[
    "SECONDLY", "MINUTELY", "HOURLY", "DAILY", "WEEKLY", "MONTHLY", "YEARLY",
];
const WEEKDAYS: &[&str] = &["MO", "TU", "WE", "TH", "FR", "SA", "SU"];

/// Checks an RRULE's syntax (RFC 5545 §3.3.10): known keys once each, FREQ
/// present, COUNT and UNTIL not both, and every value shaped for its key.
fn rrule(field: &str, raw: &str) -> Result<String> {
    let bad = |why: String| Err(ArtifactError::spec(field, why));
    let value = raw.trim();
    let value = value
        .strip_prefix("RRULE:")
        .unwrap_or(value)
        .to_ascii_uppercase();
    if value.len() > 512 {
        return bad("the rule is longer than 512 characters".into());
    }
    let mut seen = BTreeSet::new();
    for part in value.split(';') {
        let Some((key, val)) = part.split_once('=') else {
            return bad(format!("`{part}` is not KEY=VALUE"));
        };
        if !RRULE_KEYS.contains(&key) {
            return bad(format!(
                "`{key}` is not a rule part; use {}",
                RRULE_KEYS.join(", ")
            ));
        }
        if !seen.insert(key) {
            return bad(format!("`{key}` appears twice"));
        }
        let list: Vec<&str> = val.split(',').collect();
        let ok = match key {
            "FREQ" => FREQUENCIES.contains(&val),
            "UNTIL" => {
                let digits =
                    |s: &str, n: usize| s.len() == n && s.bytes().all(|b| b.is_ascii_digit());
                match val.split_once('T') {
                    None => digits(val, 8),
                    Some((date, time)) => {
                        digits(date, 8) && digits(time.strip_suffix('Z').unwrap_or(time), 6)
                    }
                }
            }
            "COUNT" | "INTERVAL" => val.parse::<u32>().is_ok_and(|n| n >= 1),
            "WKST" => WEEKDAYS.contains(&val),
            "BYDAY" => list.iter().all(|day| {
                let unsigned = day.trim_start_matches(['+', '-']);
                let split = unsigned.len().saturating_sub(2);
                let (number, name) = unsigned.split_at_checked(split).unwrap_or(("", ""));
                WEEKDAYS.contains(&name)
                    && (number.is_empty()
                        || number.parse::<u8>().is_ok_and(|n| (1..=53).contains(&n)))
            }),
            _ => {
                let (low, high, signed) = match key {
                    "BYSECOND" => (0, 60, false),
                    "BYMINUTE" => (0, 59, false),
                    "BYHOUR" => (0, 23, false),
                    "BYMONTH" => (1, 12, false),
                    "BYMONTHDAY" => (1, 31, true),
                    "BYYEARDAY" => (1, 366, true),
                    "BYWEEKNO" => (1, 53, true),
                    _ => (1, 366, true), // BYSETPOS
                };
                list.iter().all(|item| {
                    let (negative, digits) = match item.strip_prefix(['+', '-']) {
                        Some(rest) => (true, rest),
                        None => (false, *item),
                    };
                    (signed || !negative)
                        && !digits.is_empty()
                        && digits.bytes().all(|b| b.is_ascii_digit())
                        && digits
                            .parse::<u32>()
                            .is_ok_and(|n| (low..=high).contains(&n))
                })
            }
        };
        if !ok {
            return bad(format!("`{key}={val}` is not a valid value"));
        }
    }
    if !seen.contains("FREQ") {
        return bad("FREQ is required, for example \"FREQ=WEEKLY\"".into());
    }
    if seen.contains("COUNT") && seen.contains("UNTIL") {
        return bad("use COUNT or UNTIL, not both".into());
    }
    Ok(value)
}

/// A calendar date.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Date {
    year: i32,
    month: u8,
    day: u8,
}

impl Date {
    fn new(year: i32, month: u8, day: u8) -> Option<Self> {
        let valid = (1..=9999).contains(&year)
            && (1..=12).contains(&month)
            && day >= 1
            && day <= days_in_month(year, month);
        valid.then_some(Self { year, month, day })
    }

    fn compact(self) -> String {
        format!("{:04}{:02}{:02}", self.year, self.month, self.day)
    }

    fn days(self) -> i64 {
        days_from_civil(i64::from(self.year), self.month, self.day)
    }

    fn from_days(days: i64) -> Self {
        let (year, month, day) = civil_from_days(days);
        Self {
            year: i32::try_from(year).unwrap_or(9999),
            month,
            day,
        }
    }

    fn next_day(self) -> Self {
        Self::from_days(self.days() + 1)
    }
}

/// A date and a wall-clock time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct DateTime {
    date: Date,
    hour: u8,
    minute: u8,
    second: u8,
}

impl DateTime {
    fn compact(self) -> String {
        format!(
            "{}T{:02}{:02}{:02}",
            self.date.compact(),
            self.hour,
            self.minute,
            self.second
        )
    }

    fn seconds(self) -> i64 {
        self.date.days() * 86_400
            + i64::from(self.hour) * 3600
            + i64::from(self.minute) * 60
            + i64::from(self.second)
    }

    fn from_seconds(seconds: i64) -> Self {
        let days = seconds.div_euclid(86_400);
        let rest = seconds.rem_euclid(86_400);
        Self {
            date: Date::from_days(days),
            hour: u8::try_from(rest / 3600).unwrap_or(0),
            minute: u8::try_from(rest / 60 % 60).unwrap_or(0),
            second: u8::try_from(rest % 60).unwrap_or(0),
        }
    }
}

/// A start or end as the spec wrote it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum When {
    /// A date alone (all-day).
    Date(Date),
    /// Wall-clock time in the event's time zone (or floating without one).
    Local(DateTime),
    /// An absolute time, already converted to UTC.
    Utc(DateTime),
}

impl When {
    fn parse(raw: &str) -> Option<Self> {
        let raw = raw.trim();
        let (date_part, time_part) = match raw.split_once(['T', 't', ' ']) {
            Some((date, time)) => (date, Some(time)),
            None => (raw, None),
        };
        let mut pieces = date_part.split('-');
        let year = digits(pieces.next(), 4)?;
        let month = digits(pieces.next(), 2)?;
        let day = digits(pieces.next(), 2)?;
        if pieces.next().is_some() {
            return None;
        }
        let date = Date::new(
            i32::try_from(year).ok()?,
            u8::try_from(month).ok()?,
            u8::try_from(day).ok()?,
        )?;
        let Some(time) = time_part else {
            return Some(Self::Date(date));
        };
        // Split off a "Z" or "+HH:MM" / "-HH:MM" suffix.
        let (clock, offset) = if let Some(clock) = time.strip_suffix(['Z', 'z']) {
            (clock, Some(0))
        } else if let Some(position) = time.rfind(['+', '-']) {
            let (clock, zone) = time.split_at(position);
            let sign = if zone.starts_with('-') { -1 } else { 1 };
            let zone = zone.get(1..)?;
            let (hours, minutes) = match zone.split_once(':') {
                Some((h, m)) => (digits(Some(h), 2)?, digits(Some(m), 2)?),
                None => (digits(zone.get(0..2), 2)?, digits(zone.get(2..), 2)?),
            };
            if hours > 23 || minutes > 59 {
                return None;
            }
            (clock, Some(sign * (hours * 3600 + minutes * 60)))
        } else {
            (time, None)
        };
        let mut parts = clock.split(':');
        let hour = digits(parts.next(), 2)?;
        let minute = digits(parts.next(), 2)?;
        let second = match parts.next() {
            Some(seconds) => digits(Some(seconds.split('.').next()?), 2)?,
            None => 0,
        };
        if parts.next().is_some() || hour > 23 || minute > 59 || second > 59 {
            return None;
        }
        let at = DateTime {
            date,
            hour: u8::try_from(hour).ok()?,
            minute: u8::try_from(minute).ok()?,
            second: u8::try_from(second).ok()?,
        };
        Some(match offset {
            None => Self::Local(at),
            Some(0) => Self::Utc(at),
            Some(offset) => Self::Utc(DateTime::from_seconds(at.seconds() - offset)),
        })
    }

    /// A sortable number for comparing two values of the same form.
    fn key(self) -> i64 {
        match self {
            Self::Date(date) => date.days() * 86_400,
            Self::Local(at) | Self::Utc(at) => at.seconds(),
        }
    }
}

fn digits(part: Option<&str>, width: usize) -> Option<i64> {
    let part = part?;
    if part.len() != width || !part.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    part.parse().ok()
}

fn days_in_month(year: i32, month: u8) -> u8 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if (year.rem_euclid(4) == 0 && year.rem_euclid(100) != 0)
            || year.rem_euclid(400) == 0 =>
        {
            29
        }
        2 => 28,
        _ => 0,
    }
}

/// Days since 1970-01-01 (Howard Hinnant's algorithm).
fn days_from_civil(year: i64, month: u8, day: u8) -> i64 {
    let year = if month <= 2 { year - 1 } else { year };
    let era = year.div_euclid(400);
    let year_of_era = year - era * 400;
    let month = i64::from(month);
    let day_of_year =
        (153 * (if month > 2 { month - 3 } else { month + 9 }) + 2) / 5 + i64::from(day) - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    era * 146_097 + day_of_era - 719_468
}

/// The inverse of [`days_from_civil`].
fn civil_from_days(days: i64) -> (i64, u8, u8) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let day_of_era = z - era * 146_097;
    let year_of_era =
        (day_of_era - day_of_era / 1460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let mp = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = year_of_era + era * 400 + i64::from(month <= 2);
    (
        year,
        u8::try_from(month).unwrap_or(1),
        u8::try_from(day).unwrap_or(1),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use icalendar::parser::{read_calendar, unfold};

    fn spec(value: serde_json::Value) -> Spec {
        crate::kind::parse_spec(value).unwrap()
    }

    fn make(value: serde_json::Value) -> Result<String> {
        render(&spec(value))
    }

    /// Parses the output with icalendar's own parser and returns the events
    /// as (name, [(property, params, value)]) with values unescaped.
    /// (property name, [(parameter, value)], value)
    type Prop = (String, Vec<(String, String)>, String);

    fn events(ics: &str) -> Vec<Vec<Prop>> {
        let unfolded = unfold(ics);
        let calendar = read_calendar(&unfolded).unwrap();
        calendar
            .components
            .iter()
            .filter(|c| c.name.as_str() == "VEVENT")
            .map(|event| {
                event
                    .properties
                    .iter()
                    .map(|p| {
                        let params = p
                            .params
                            .iter()
                            .map(|param| {
                                (
                                    param.key.as_str().to_string(),
                                    param
                                        .val
                                        .as_ref()
                                        .map(|v| v.as_str().to_string())
                                        .unwrap_or_default(),
                                )
                            })
                            .collect();
                        (
                            p.name.as_str().to_string(),
                            params,
                            p.val.as_str().to_string(),
                        )
                    })
                    .collect()
            })
            .collect()
    }

    fn prop<'a>(event: &'a [Prop], name: &str) -> &'a Prop {
        event
            .iter()
            .find(|p| p.0 == name)
            .unwrap_or_else(|| panic!("no {name} in {event:?}"))
    }

    #[test]
    fn a_full_event_reads_back_with_its_time_zone_and_parts() {
        let ics = make(serde_json::json!({
            "name": "Family",
            "timezone": "Europe/Paris",
            "events": [{
                "title": "Christmas dinner",
                "start": "2026-12-24T18:00",
                "end": "2026-12-24T23:30",
                "location": "Grandma's",
                "description": "Bring wine",
                "url": "https://example.com/dinner",
                "recurrence": "FREQ=YEARLY;COUNT=3",
                "reminders_minutes_before": [60, 0],
                "attendees": [{ "name": "Ada Lovelace", "email": "ada@example.com" }],
                "organizer": { "email": "host@example.com" },
            }],
        }))
        .unwrap();
        assert!(
            ics.starts_with("BEGIN:VCALENDAR\r\nVERSION:2.0\r\n"),
            "{ics}"
        );
        assert!(ics.lines().all(|line| line.len() <= 75));
        assert!(!ics.replace("\r\n", "").contains('\n'), "bare LF in output");
        assert!(ics.contains("X-WR-CALNAME:Family\r\n"));
        let events = events(&ics);
        assert_eq!(events.len(), 1);
        let event = &events[0];
        let start = prop(event, "DTSTART");
        assert_eq!(start.2, "20261224T180000");
        assert_eq!(
            start.1,
            vec![("TZID".to_string(), "Europe/Paris".to_string())]
        );
        assert_eq!(prop(event, "DTEND").2, "20261224T233000");
        assert_eq!(prop(event, "SUMMARY").2, "Christmas dinner");
        assert_eq!(prop(event, "RRULE").2, "FREQ=YEARLY;COUNT=3");
        assert_eq!(prop(event, "URL").2, "https://example.com/dinner");
        assert_eq!(prop(event, "ATTENDEE").2, "mailto:ada@example.com");
        assert!(
            prop(event, "ATTENDEE")
                .1
                .contains(&("CN".into(), "Ada Lovelace".into()))
        );
        assert_eq!(prop(event, "ORGANIZER").2, "mailto:host@example.com");
        assert_eq!(prop(event, "DTSTAMP").2, "20261224T180000Z");
        assert!(prop(event, "UID").2.ends_with("@nod-artifacts"));
        assert_eq!(ics.matches("BEGIN:VALARM").count(), 2);
        assert!(ics.contains("TRIGGER:-PT3600S\r\n"), "{ics}");
        let uid = &prop(event, "UID").2;
        assert!(ics.contains(&format!("UID:{uid}-alarm-1\r\n")), "{ics}");
        assert_eq!(
            ics.matches("DTSTAMP:20261224T180000Z\r\n").count(),
            3,
            "{ics}"
        );
    }

    #[test]
    fn output_is_deterministic_and_uids_are_distinct() {
        let value = serde_json::json!({ "events": [
            { "title": "A", "start": "2026-01-05T09:00:00Z", "reminders_minutes_before": [10] },
            { "title": "A", "start": "2026-01-05T09:00:00Z" },
        ] });
        let first = make(value.clone()).unwrap();
        assert_eq!(first, make(value).unwrap());
        let events = events(&first);
        assert_ne!(prop(&events[0], "UID").2, prop(&events[1], "UID").2);
        assert_eq!(prop(&events[0], "DTSTART").2, "20260105T090000Z");
        assert_eq!(prop(&events[0], "DURATION").2, "PT1H");
    }

    #[test]
    fn all_day_events_end_the_day_after_their_last_day() {
        let ics = make(serde_json::json!({ "events": [
            { "title": "Holiday", "start": "2026-12-24", "end": "2026-12-31" },
            { "title": "Leap", "start": "2028-02-28" },
        ] }))
        .unwrap();
        let events = events(&ics);
        let start = prop(&events[0], "DTSTART");
        assert_eq!(start.2, "20261224");
        assert_eq!(start.1, vec![("VALUE".to_string(), "DATE".to_string())]);
        assert_eq!(prop(&events[0], "DTEND").2, "20270101");
        assert_eq!(prop(&events[1], "DTEND").2, "20280229");
    }

    #[test]
    fn offsets_become_utc_and_a_utc_zone_writes_z_times() {
        let ics = make(serde_json::json!({ "events": [
            { "title": "Call", "start": "2026-03-01T00:30:00+02:00", "end": "2026-03-01T01:00:00+02:00" },
            { "title": "UTC", "start": "2026-03-01T10:00", "timezone": "UTC" },
        ] }))
        .unwrap();
        let events = events(&ics);
        assert_eq!(prop(&events[0], "DTSTART").2, "20260228T223000Z");
        assert_eq!(prop(&events[0], "DTEND").2, "20260228T230000Z");
        assert_eq!(prop(&events[1], "DTSTART").2, "20260301T100000Z");
    }

    #[test]
    fn hostile_text_is_escaped_and_cannot_add_properties() {
        let ics = make(serde_json::json!({
            "name": "Cal\r\nX-INJECTED:1;a,b",
            "events": [{
                "title": "Party, games; fun\\ok\r\nATTENDEE:mailto:evil@example.com",
                "start": "2026-05-01T20:00",
                "description": "line one\nline two\rEND:VEVENT",
                "location": "Room \u{7}1",
                "attendees": [{ "name": "Eve\"; ROLE=CHAIR", "email": "eve@example.com" }],
            }],
        }))
        .unwrap();
        // Every content line starts with a property name we wrote.
        for line in unfold(&ics).lines() {
            assert!(!line.starts_with("X-INJECTED"), "{line}");
            assert!(!line.starts_with("ATTENDEE:mailto:evil"), "{line}");
        }
        assert!(ics.contains("NAME:Cal\\nX-INJECTED:1\\;a\\,b\r\n"), "{ics}");
        let events = events(&ics);
        assert_eq!(events.len(), 1);
        let event = &events[0];
        assert_eq!(
            prop(event, "SUMMARY").2,
            "Party, games; fun\\ok\nATTENDEE:mailto:evil@example.com"
        );
        assert_eq!(
            prop(event, "DESCRIPTION").2,
            "line one\nline two\nEND:VEVENT"
        );
        assert_eq!(prop(event, "LOCATION").2, "Room 1");
        assert_eq!(event.iter().filter(|p| p.0 == "ATTENDEE").count(), 1);
        let cn = &prop(event, "ATTENDEE").1;
        assert!(
            cn.contains(&("CN".into(), "Eve; ROLE=CHAIR".into())),
            "{cn:?}"
        );
        assert_eq!(
            cn.iter().filter(|(key, _)| key == "ROLE").count(),
            1,
            "{cn:?}"
        );
    }

    #[test]
    fn long_lines_fold_without_splitting_characters() {
        let ics = make(serde_json::json!({ "events": [{
            "title": "日本語のとても長いタイトル".repeat(10),
            "start": "2026-05-01T20:00",
        }] }))
        .unwrap();
        for line in ics.split("\r\n") {
            assert!(line.len() <= 75, "{} octets: {line}", line.len());
        }
        let events = events(&ics);
        assert_eq!(
            prop(&events[0], "SUMMARY").2,
            "日本語のとても長いタイトル".repeat(10)
        );
    }

    #[test]
    fn rrules_are_checked() {
        for good in [
            "FREQ=WEEKLY;BYDAY=MO,WE,FR",
            "RRULE:FREQ=MONTHLY;BYDAY=-1FR;COUNT=6",
            "freq=daily;until=20270101T000000Z;interval=2",
            "FREQ=YEARLY;BYMONTH=12;BYMONTHDAY=24",
        ] {
            assert!(rrule("r", good).is_ok(), "{good}");
        }
        for bad in [
            "BYDAY=MO",
            "FREQ=FORTNIGHTLY",
            "FREQ=DAILY;COUNT=0",
            "FREQ=DAILY;COUNT=3;UNTIL=20270101",
            "FREQ=DAILY;FREQ=WEEKLY",
            "FREQ=WEEKLY;BYDAY=XX",
            "FREQ=DAILY;X-NAME=1",
            "FREQ=DAILY\r\nATTENDEE:mailto:x@y",
            "FREQ=MONTHLY;BYMONTHDAY=32",
            "FREQ=DAILY;BYHOUR=-1",
        ] {
            assert!(rrule("r", bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn bad_times_zones_and_addresses_are_spec_errors_with_their_path() {
        let cases = [
            (
                serde_json::json!({ "title": "x", "start": "24/12/2026" }),
                "events[0].start",
            ),
            (
                serde_json::json!({ "title": "x", "start": "2026-02-30T10:00" }),
                "events[0].start",
            ),
            (
                serde_json::json!({ "title": "x", "start": "2026-01-01T10:00", "end": "2026-01-01T09:00" }),
                "events[0].end",
            ),
            (
                serde_json::json!({ "title": "x", "start": "2026-01-01T10:00", "end": "2026-01-01T11:00Z" }),
                "events[0].end",
            ),
            (
                serde_json::json!({ "title": "x", "start": "2026-01-01T10:00Z", "timezone": "Europe/Paris" }),
                "events[0].timezone",
            ),
            (
                serde_json::json!({ "title": "x", "start": "2026-01-01T10:00", "timezone": "Paris\r\nX:1" }),
                "events[0].timezone",
            ),
            (
                serde_json::json!({ "title": "x", "start": "2026-01-01T10:00", "all_day": true }),
                "events[0].start",
            ),
            (
                serde_json::json!({ "title": "x", "start": "2026-01-01", "all_day": false }),
                "events[0].start",
            ),
            (
                serde_json::json!({ "title": " ", "start": "2026-01-01" }),
                "events[0].title",
            ),
            (
                serde_json::json!({ "title": "x", "start": "2026-01-01", "url": "javascript:alert(1)" }),
                "events[0].url",
            ),
            (
                serde_json::json!({ "title": "x", "start": "2026-01-01", "attendees": [{ "email": "a@b>\r\nBCC:c" }] }),
                "events[0].attendees[0].email",
            ),
            (
                serde_json::json!({ "title": "x", "start": "2026-01-01", "attendees": [{ "email": "nobody" }] }),
                "events[0].attendees[0].email",
            ),
            (
                serde_json::json!({ "title": "x", "start": "2026-01-01", "reminders_minutes_before": [50000] }),
                "events[0].reminders_minutes_before[0]",
            ),
        ];
        for (event, field) in cases {
            let error = make(serde_json::json!({ "events": [event] })).unwrap_err();
            assert!(error.to_string().contains(field), "{field}: {error}");
        }
        assert!(make(serde_json::json!({ "events": [] })).is_err());
        let error = make(serde_json::json!({
            "stamp": "2026-12-18T09:30",
            "events": [{ "title": "x", "start": "2026-01-01" }],
        }))
        .unwrap_err();
        assert!(error.to_string().contains("stamp"), "{error}");
    }

    #[test]
    fn a_given_stamp_and_uid_are_used_and_duplicate_uids_refused() {
        let ics = make(serde_json::json!({
            "stamp": "2026-12-18T09:30:00Z",
            "events": [{ "title": "x", "start": "2026-01-01", "uid": "meeting-1@example.com" }],
        }))
        .unwrap();
        let events = events(&ics);
        assert_eq!(prop(&events[0], "DTSTAMP").2, "20261218T093000Z");
        assert_eq!(prop(&events[0], "UID").2, "meeting-1@example.com");
        let error = make(serde_json::json!({ "events": [
            { "title": "x", "start": "2026-01-01", "uid": "same" },
            { "title": "y", "start": "2026-01-02", "uid": "same" },
        ] }))
        .unwrap_err();
        assert!(error.to_string().contains("events[1].uid"), "{error}");
    }

    #[test]
    fn date_arithmetic_round_trips() {
        for days in [-1, 0, 59, 365, 10_957, 20_819, 2_932_896] {
            let date = Date::from_days(days);
            assert_eq!(date.days(), days, "{date:?}");
        }
        assert_eq!(Date::from_days(0), Date::new(1970, 1, 1).unwrap());
        assert_eq!(
            Date::new(2026, 12, 31).unwrap().next_day(),
            Date::new(2027, 1, 1).unwrap()
        );
    }
}
