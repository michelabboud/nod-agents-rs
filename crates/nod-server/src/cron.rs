//! Cron dialect port: the expression language pg-boss previews through
//! cron-parser (`previewSchedule`), reimplemented over `time-tz`.
//!
//! Supported field grammar (cron-parser): `*`, lists, ranges, steps on
//! `*`/ranges/starts, JAN–DEC and SUN–SAT names, `?` for `*` in
//! day-of-month/day-of-week, `L` (last day-of-month; alone in
//! day-of-week means 7), `nL`/`n#k` in day-of-week, `nW` (nearest
//! weekday) and `LW` in day-of-month, plus an optional leading seconds
//! field (six-field expressions).
//!
//! Day matching follows Vixie/cron-parser: when both day fields are
//! restricted the day matches when either matches; a wildcard field
//! defers to the other.
//!
//! DST policy (cron-parser iterates wall-clock candidates through
//! Luxon): a candidate inside a spring-forward gap has no instant and
//! is skipped; a candidate in a fall-back overlap resolves to its
//! first occurrence. Occurrences are strictly after `from`.

use thiserror::Error;
use time::{Date, Duration, OffsetDateTime, PrimitiveDateTime, Time, UtcOffset, Weekday};
use time_tz::{Offset, TimeZone, Tz};

#[derive(Debug, Error)]
#[error("invalid cron expression: {0}")]
pub struct CronError(pub String);

fn err(message: &str) -> CronError {
    CronError(message.to_string())
}

#[derive(Debug, Clone)]
struct DomField {
    days: [bool; 32],
    last: bool,
    last_weekday: bool,
    nearest_weekday: Vec<u8>,
    wildcard: bool,
}

#[derive(Debug, Clone)]
struct DowField {
    days: [bool; 7],
    last_weekday: [bool; 7],
    nth: Vec<(u8, u8)>,
    wildcard: bool,
}

#[derive(Debug, Clone)]
pub struct CronExpression {
    seconds: Vec<u8>,
    minutes: [bool; 60],
    hours: [bool; 24],
    dom: DomField,
    months: [bool; 13],
    dow: DowField,
}

const MONTH_NAMES: [&str; 12] = [
    "JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC",
];
const DOW_NAMES: [&str; 7] = ["SUN", "MON", "TUE", "WED", "THU", "FRI", "SAT"];

fn parse_value(token: &str, names: Option<&[&str]>, min: i64, max: i64) -> Result<i64, CronError> {
    if let Some(names) = names {
        let upper = token.to_ascii_uppercase();
        if let Some(index) = names.iter().position(|name| *name == upper) {
            return Ok(min + index as i64);
        }
    }
    token
        .parse::<i64>()
        .map_err(|_| err(&format!("unrecognised value {token:?}")))
        .and_then(|value| {
            if (min..=max).contains(&value) {
                Ok(value)
            } else {
                Err(err(&format!("value {value} out of range {min}-{max}")))
            }
        })
}

/// Expands one plain numeric field item (`*`, `a`, `a-b`, each with an
/// optional `/step`, plus `a/step` = `a-max/step`) into `set`.
fn expand_numeric(
    item: &str,
    names: Option<&[&str]>,
    min: i64,
    max: i64,
    set: &mut dyn FnMut(i64),
) -> Result<(), CronError> {
    let (base, step) = match item.split_once('/') {
        Some((base, step_text)) => {
            let step: i64 = step_text
                .parse()
                .map_err(|_| err(&format!("invalid step in {item:?}")))?;
            if step < 1 {
                return Err(err(&format!("invalid step in {item:?}")));
            }
            (base, step)
        }
        None => (item, 1),
    };
    let (lo, hi) = if base == "*" {
        (min, max)
    } else if let Some((a, b)) = base.split_once('-') {
        let lo = parse_value(a, names, min, max)?;
        let hi = parse_value(b, names, min, max)?;
        if lo > hi {
            return Err(err(&format!("range start exceeds end in {item:?}")));
        }
        (lo, hi)
    } else {
        let value = parse_value(base, names, min, max)?;
        if item.contains('/') {
            (value, max)
        } else {
            (value, value)
        }
    };
    let mut value = lo;
    while value <= hi {
        set(value);
        value += step;
    }
    Ok(())
}

fn parse_simple_field(
    text: &str,
    names: Option<&[&str]>,
    min: i64,
    max: i64,
) -> Result<(Vec<bool>, bool), CronError> {
    let size = (max - min + 2) as usize;
    let mut set = vec![false; size];
    let wildcard = text == "*" || text == "?";
    for item in text.split(',') {
        if item.is_empty() {
            return Err(err("empty list item"));
        }
        expand_numeric(item, names, min, max, &mut |value| {
            set[(value - min + 1) as usize] = true;
        })?;
    }
    Ok((set, wildcard))
}

fn parse_dom(text: &str) -> Result<DomField, CronError> {
    let mut field = DomField {
        days: [false; 32],
        last: false,
        last_weekday: false,
        nearest_weekday: Vec::new(),
        wildcard: text == "*" || text == "?",
    };
    if field.wildcard {
        return Ok(field);
    }
    for item in text.split(',') {
        let upper = item.to_ascii_uppercase();
        if upper == "L" {
            field.last = true;
        } else if upper == "LW" {
            field.last_weekday = true;
        } else if let Some(prefix) = upper.strip_suffix('W') {
            let day: u8 = prefix
                .parse()
                .map_err(|_| err(&format!("invalid weekday-nearest day {item:?}")))?;
            if !(1..=31).contains(&day) {
                return Err(err(&format!("weekday-nearest day out of range {item:?}")));
            }
            field.nearest_weekday.push(day);
        } else {
            expand_numeric(item, None, 1, 31, &mut |value| {
                field.days[value as usize] = true;
            })?;
        }
    }
    Ok(field)
}

fn parse_dow(text: &str) -> Result<DowField, CronError> {
    let mut field = DowField {
        days: [false; 7],
        last_weekday: [false; 7],
        nth: Vec::new(),
        wildcard: text == "*" || text == "?",
    };
    if field.wildcard {
        return Ok(field);
    }
    for item in text.split(',') {
        if let Some((day_text, nth_text)) = item.split_once('#') {
            let weekday = parse_value(day_text, Some(&DOW_NAMES), 0, 7)?;
            let nth: u8 = nth_text
                .parse()
                .map_err(|_| err(&format!("invalid nth weekday {item:?}")))?;
            if !(1..=5).contains(&nth) {
                return Err(err(&format!("nth weekday out of range {item:?}")));
            }
            field.nth.push(((weekday % 7) as u8, nth));
        } else if let Some(day_text) = item
            .to_ascii_uppercase()
            .strip_suffix('L')
            .filter(|_| item.len() > 1)
        {
            let weekday = parse_value(day_text, Some(&DOW_NAMES), 0, 7)?;
            field.last_weekday[(weekday % 7) as usize] = true;
        } else if item.eq_ignore_ascii_case("L") {
            field.days[6] = true; // bare L in day-of-week means 7 (Saturday)
        } else {
            expand_numeric(item, Some(&DOW_NAMES), 0, 7, &mut |value| {
                field.days[(value % 7) as usize] = true;
            })?;
        }
    }
    Ok(field)
}

fn days_in_month(date: Date) -> u8 {
    const DAYS: [u8; 12] = [31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31];
    let month = date.month() as usize;
    let leap = date.year() % 4 == 0 && (date.year() % 100 != 0 || date.year() % 400 == 0);
    DAYS[month - 1] + u8::from(month == 2 && leap)
}

fn weekday_index(date: Date) -> usize {
    // time::Weekday: Monday=1 .. Sunday=7 in `as u8` numbering used by
    // `number_from_sunday`; convert to 0=Sunday.
    date.weekday().number_from_sunday() as usize - 1
}

/// Quartz-style nearest weekday: Saturday → Friday before, Sunday →
/// Monday after, clamped inside the month.
fn nearest_weekday(year: i32, month: time::Month, day: u8) -> u8 {
    let date = Date::from_calendar_date(year, month, day).unwrap();
    let dim = days_in_month(date);
    match date.weekday() {
        Weekday::Saturday => {
            if day == 1 {
                day + 2 // Monday after (day 1 cannot exceed month length)
            } else {
                day - 1
            }
        }
        Weekday::Sunday => {
            if day == dim {
                day - 2
            } else {
                day + 1
            }
        }
        _ => day,
    }
}

fn dom_matches(field: &DomField, date: Date) -> bool {
    let day = date.day();
    if field.days[day as usize] {
        return true;
    }
    let dim = days_in_month(date);
    if field.last && day == dim {
        return true;
    }
    if field.last_weekday {
        let last = Date::from_calendar_date(date.year(), date.month(), dim).unwrap();
        let target = match last.weekday() {
            Weekday::Saturday => dim - 1,
            Weekday::Sunday => dim - 2,
            _ => dim,
        };
        if day == target {
            return true;
        }
    }
    field
        .nearest_weekday
        .iter()
        .any(|&near| near <= dim && nearest_weekday(date.year(), date.month(), near) == day)
}

fn dow_matches(field: &DowField, date: Date) -> bool {
    let weekday = weekday_index(date);
    if field.days[weekday] {
        return true;
    }
    if field.last_weekday[weekday] && date.day() + 7 > days_in_month(date) {
        return true;
    }
    let occurrence = ((date.day() - 1) / 7) + 1;
    field
        .nth
        .iter()
        .any(|&(day, nth)| day as usize == weekday && nth == occurrence)
}

impl CronExpression {
    pub fn parse(text: &str) -> Result<Self, CronError> {
        Self::parse_internal(text).map_err(|e| CronError(format!("{e} in {text:?}")))
    }

    fn parse_internal(text: &str) -> Result<Self, CronError> {
        let fields: Vec<&str> = text.split_whitespace().collect();
        let (seconds, rest) = match fields.len() {
            5 => (vec![0u8], fields.as_slice()),
            6 => {
                let (set, _) = parse_simple_field(fields[0], None, 0, 59)?;
                (
                    (0u8..=59)
                        .filter(|s| set[*s as usize + 1])
                        .collect::<Vec<_>>(),
                    &fields[1..],
                )
            }
            _ => return Err(err("expected five or six fields")),
        };
        let (minutes_set, _) = parse_simple_field(rest[0], None, 0, 59)?;
        let (hours_set, _) = parse_simple_field(rest[1], None, 0, 23)?;
        let dom = parse_dom(rest[2])?;
        let (months_set, _) = parse_simple_field(rest[3], Some(&MONTH_NAMES), 1, 12)?;
        let dow = parse_dow(rest[4])?;
        let mut minutes = [false; 60];
        let mut hours = [false; 24];
        let mut months = [false; 13];
        minutes.copy_from_slice(&minutes_set[1..61]);
        hours.copy_from_slice(&hours_set[1..25]);
        months[1..13].copy_from_slice(&months_set[1..13]);
        Ok(Self {
            seconds,
            minutes,
            hours,
            dom,
            months,
            dow,
        })
    }

    fn day_matches(&self, date: Date) -> bool {
        if !self.months[date.month() as usize] {
            return false;
        }
        let dom_ok = self.dom.wildcard || dom_matches(&self.dom, date);
        let dow_ok = self.dow.wildcard || dow_matches(&self.dow, date);
        if self.dom.wildcard || self.dow.wildcard {
            dom_ok && dow_ok
        } else {
            dom_ok || dow_ok
        }
    }

    /// Wall-clock instants for one local date-time: empty in a DST
    /// gap, one normally, two in an overlap (callers take the first).
    fn wall_instants(tz: &Tz, wall: PrimitiveDateTime) -> Vec<OffsetDateTime> {
        let as_utc = wall.assume_utc();
        let mut offsets: Vec<UtcOffset> = Vec::new();
        for probe in [
            as_utc - Duration::days(2),
            as_utc,
            as_utc + Duration::days(2),
        ] {
            let offset: UtcOffset = tz.get_offset_utc(&probe).to_utc();
            if !offsets.contains(&offset) {
                offsets.push(offset);
            }
        }
        use time_tz::ToTimezone;
        let mut instants: Vec<OffsetDateTime> = offsets
            .iter()
            .map(|offset| wall.assume_offset(*offset))
            .filter(|candidate| candidate.to_timezone(tz).replace_offset(UtcOffset::UTC) == as_utc)
            .collect();
        instants.sort();
        instants.dedup();
        instants
    }

    /// First occurrence strictly after `from` (an instant), or `None`
    /// when nothing matches within the search horizon (about eleven
    /// years, covering the 2096→2104 leap-year gap).
    pub fn next_after(&self, tz: &Tz, from: OffsetDateTime) -> Option<OffsetDateTime> {
        use time_tz::ToTimezone;
        let from_local = from.to_timezone(tz);
        let start_date = from_local.date();
        let mut date = start_date;
        for _ in 0..4000 {
            if self.day_matches(date) {
                for hour in 0..24u8 {
                    if !self.hours[hour as usize] {
                        continue;
                    }
                    for minute in 0..60u8 {
                        if !self.minutes[minute as usize] {
                            continue;
                        }
                        for &second in &self.seconds {
                            let wall = PrimitiveDateTime::new(
                                date,
                                Time::from_hms(hour, minute, second).unwrap(),
                            );
                            if let Some(instant) = Self::wall_instants(tz, wall).first()
                                && *instant > from
                            {
                                return Some(*instant);
                            }
                        }
                    }
                }
            }
            date = date.checked_add(Duration::days(1))?;
        }
        None
    }
}

/// Resolves an IANA zone name through the embedded tz database.
/// `UTC` aliases `Etc/UTC`, matching Intl behaviour for the common
/// spelling; offset spellings (`+02:00`) are not IANA names.
pub fn resolve_zone(name: &str) -> Option<&'static time_tz::Tz> {
    if name == "UTC" {
        return time_tz::timezones::get_by_name("Etc/UTC");
    }
    if name.starts_with('+') || name.starts_with('-') {
        return None;
    }
    time_tz::timezones::get_by_name(name)
}

/// Upstream `ianaTimeZone`: a real IANA name, never a fixed offset.
pub fn iana_time_zone(name: &str) -> bool {
    resolve_zone(name).is_some()
}

/// pg-boss `previewSchedule(cron, { tz, count, from })`.
pub fn preview(
    cron: &str,
    tz_name: &str,
    count: usize,
    from: OffsetDateTime,
) -> Result<Vec<OffsetDateTime>, CronError> {
    let expression = CronExpression::parse(cron)?;
    let tz =
        resolve_zone(tz_name).ok_or_else(|| CronError(format!("unknown time zone {tz_name:?}")))?;
    let mut out = Vec::new();
    let mut cursor = from;
    for _ in 0..count {
        match expression.next_after(tz, cursor) {
            Some(next) => {
                cursor = next;
                out.push(next);
            }
            None => break,
        }
    }
    Ok(out)
}

/// Convenience first occurrence after `from`.
pub fn next_occurrence(
    cron: &str,
    tz_name: &str,
    from: OffsetDateTime,
) -> Result<Option<OffsetDateTime>, CronError> {
    Ok(preview(cron, tz_name, 1, from)?.into_iter().next())
}

/// Validates expression and zone exactly as `previewSchedule` with
/// count 1 would (parse errors and unknown zones both fail).
pub fn validate(cron: &str, tz_name: &str) -> Result<(), CronError> {
    let epoch = OffsetDateTime::from_unix_timestamp(0).unwrap();
    preview(cron, tz_name, 1, epoch).map(|_| ())
}

#[cfg(test)]
mod tests {
    use super::*;
    use time::macros::datetime;

    fn next(cron: &str, tz: &str, from: OffsetDateTime) -> OffsetDateTime {
        next_occurrence(cron, tz, from).unwrap().unwrap()
    }

    #[test]
    fn daily_at_nine_utc() {
        let from = datetime!(2026-01-15 10:00 UTC);
        assert_eq!(
            next("0 9 * * *", "UTC", from),
            datetime!(2026-01-16 09:00 UTC)
        );
        // Strictly after: exact match moves to the next day.
        assert_eq!(
            next("0 9 * * *", "UTC", datetime!(2026-01-16 09:00 UTC)),
            datetime!(2026-01-17 09:00 UTC)
        );
    }

    #[test]
    fn hourly_and_steps_and_lists() {
        let from = datetime!(2026-01-15 10:07 UTC);
        assert_eq!(
            next("*/15 * * * *", "UTC", from),
            datetime!(2026-01-15 10:15 UTC)
        );
        assert_eq!(
            next("0 9,17 * * *", "UTC", datetime!(2026-01-15 10:00 UTC)),
            datetime!(2026-01-15 17:00 UTC)
        );
        assert_eq!(
            next("0 9-17/4 * * *", "UTC", datetime!(2026-01-15 10:00 UTC)),
            datetime!(2026-01-15 13:00 UTC)
        );
    }

    #[test]
    fn weekday_names_and_sunday_aliases() {
        // 2026-01-16 is a Friday; next MON-FRI 09:00 is Monday 01-19.
        let from = datetime!(2026-01-16 10:00 UTC);
        assert_eq!(
            next("0 9 * * MON-FRI", "UTC", from),
            datetime!(2026-01-19 09:00 UTC)
        );
        // 0 and 7 both mean Sunday; 2026-01-18 is a Sunday.
        for dow in ["0", "7", "SUN"] {
            assert_eq!(
                next(&format!("0 9 * * {dow}"), "UTC", from),
                datetime!(2026-01-18 09:00 UTC),
                "dow {dow}"
            );
        }
    }

    #[test]
    fn dom_dow_or_semantics() {
        // Both restricted: 13th of month OR Friday. From Thu 2026-01-01
        // 10:00 UTC the next match is Fri 2026-01-02 (dow), not the 13th.
        assert_eq!(
            next("0 9 13 * 5", "UTC", datetime!(2026-01-01 10:00 UTC)),
            datetime!(2026-01-02 09:00 UTC)
        );
        // Wildcard dow defers to dom.
        assert_eq!(
            next("0 9 13 * *", "UTC", datetime!(2026-01-01 10:00 UTC)),
            datetime!(2026-01-13 09:00 UTC)
        );
    }

    #[test]
    fn last_day_and_nth_weekday_and_last_weekday() {
        assert_eq!(
            next("0 9 L * *", "UTC", datetime!(2026-02-01 00:00 UTC)),
            datetime!(2026-02-28 09:00 UTC)
        );
        // Second Tuesday: 2026-01-13 (Tuesdays 6, 13).
        assert_eq!(
            next("0 9 * * 2#2", "UTC", datetime!(2026-01-01 00:00 UTC)),
            datetime!(2026-01-13 09:00 UTC)
        );
        // Last Friday of Jan 2026 is the 30th.
        assert_eq!(
            next("0 9 * * 5L", "UTC", datetime!(2026-01-01 00:00 UTC)),
            datetime!(2026-01-30 09:00 UTC)
        );
    }

    #[test]
    fn nearest_weekday_moves_off_weekend() {
        // 15 Aug 2026 is a Saturday -> Friday 14th.
        assert_eq!(
            next("0 9 15W * *", "UTC", datetime!(2026-08-01 00:00 UTC)),
            datetime!(2026-08-14 09:00 UTC)
        );
        // 16 Aug 2026 is a Sunday -> Monday 17th.
        assert_eq!(
            next("0 9 16W * *", "UTC", datetime!(2026-08-01 00:00 UTC)),
            datetime!(2026-08-17 09:00 UTC)
        );
    }

    #[test]
    fn month_names_and_feb29() {
        assert_eq!(
            next("0 9 29 FEB *", "UTC", datetime!(2026-03-01 00:00 UTC)),
            datetime!(2028-02-29 09:00 UTC)
        );
        assert_eq!(
            next("0 9 1 JAN *", "UTC", datetime!(2026-06-01 00:00 UTC)),
            datetime!(2027-01-01 09:00 UTC)
        );
    }

    #[test]
    fn zone_offsets_apply() {
        // 09:00 in America/New_York (EST, UTC-5) is 14:00Z.
        assert_eq!(
            next(
                "0 9 * * *",
                "America/New_York",
                datetime!(2026-01-15 00:00 UTC)
            ),
            datetime!(2026-01-15 14:00 UTC)
        );
        // After spring-forward (EDT, UTC-4) it is 13:00Z.
        assert_eq!(
            next(
                "0 9 * * *",
                "America/New_York",
                datetime!(2026-03-09 00:00 UTC)
            ),
            datetime!(2026-03-09 13:00 UTC)
        );
    }

    #[test]
    fn dst_gap_candidate_is_skipped() {
        // 2026-03-08 02:30 does not exist in America/New_York; the
        // daily 02:30 run lands on 2026-03-09 02:30 EDT = 06:30Z.
        assert_eq!(
            next(
                "30 2 * * *",
                "America/New_York",
                datetime!(2026-03-08 00:00 UTC)
            ),
            datetime!(2026-03-09 06:30 UTC)
        );
    }

    #[test]
    fn dst_overlap_uses_first_occurrence() {
        // 2026-11-01 01:30 occurs twice; first is EDT (UTC-4) = 05:30Z.
        assert_eq!(
            next(
                "30 1 * * *",
                "America/New_York",
                datetime!(2026-11-01 00:00 UTC)
            ),
            datetime!(2026-11-01 05:30 UTC)
        );
    }

    #[test]
    fn six_field_seconds() {
        assert_eq!(
            next("30 5 4 * * *", "UTC", datetime!(2026-01-15 04:05:00 UTC)),
            datetime!(2026-01-15 04:05:30 UTC)
        );
    }

    #[test]
    fn invalid_expressions_are_rejected() {
        for bad in [
            "",
            "* * * *",
            "* * * * * * *",
            "61 * * * *",
            "* 24 * * *",
            "* * 32 * *",
            "* * * 13 *",
            "* * * * 8",
            "*/0 * * * *",
            "5-2 * * * *",
            "x * * * *",
            "0 9 * * 2#6",
            "0 9 0W * *",
        ] {
            assert!(
                CronExpression::parse(bad).is_err(),
                "expected rejection: {bad:?}"
            );
        }
        assert!(validate("* * * * *", "Not/AZone").is_err());
        assert!(validate("* * * * *", "+02:00").is_err());
        assert!(validate("bogus", "UTC").is_err());
    }

    #[test]
    fn preview_counts_forward() {
        let times = preview("0 8 * * *", "UTC", 3, datetime!(2026-01-15 00:00 UTC)).unwrap();
        assert_eq!(
            times,
            vec![
                datetime!(2026-01-15 08:00 UTC),
                datetime!(2026-01-16 08:00 UTC),
                datetime!(2026-01-17 08:00 UTC)
            ]
        );
    }

    #[test]
    fn morning_brief_cron_and_memory_maintenance_cron() {
        assert_eq!(
            next("0 8 * * *", "Europe/Paris", datetime!(2026-06-01 00:00 UTC)),
            datetime!(2026-06-01 06:00 UTC) // CEST
        );
        assert_eq!(
            next("7 * * * *", "UTC", datetime!(2026-06-01 00:00 UTC)),
            datetime!(2026-06-01 00:07 UTC)
        );
    }
}
