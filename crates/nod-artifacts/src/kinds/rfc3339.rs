//! Parsing RFC 3339 timestamps from specs and writing them back as RFC 3339
//! (UTC) or RFC 822 (RSS). No date crate is a direct dependency, and the
//! formats are small and fixed, so this is done here with the proleptic
//! Gregorian calendar.

/// A validated instant, kept as seconds since 1970-01-01T00:00:00Z plus the
/// fractional-second digits exactly as written (at most nine).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct Timestamp {
    unix: i64,
    fraction: String,
}

const MONTHS: [&str; 12] = [
    "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
];
const WEEKDAYS: [&str; 7] = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"];

fn is_leap(year: i64) -> bool {
    (year % 4 == 0 && year % 100 != 0) || year % 400 == 0
}

fn days_in_month(year: i64, month: i64) -> i64 {
    match month {
        2 if is_leap(year) => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    }
}

/// Days since 1970-01-01 for a civil date (Howard Hinnant's algorithm).
fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let y = if month <= 2 { year - 1 } else { year };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let mp = (month + 9) % 12;
    let doy = (153 * mp + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// The civil date of a day count since 1970-01-01.
fn civil_from_days(days: i64) -> (i64, i64, i64) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    (year, month, day)
}

fn number(text: &str) -> Option<i64> {
    if text.is_empty() || !text.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    text.parse().ok()
}

impl Timestamp {
    /// Parses `YYYY-MM-DDTHH:MM:SS[.fraction](Z|±HH:MM)`, or a bare
    /// `YYYY-MM-DD` (midnight UTC). Years 0001 to 9999.
    pub fn parse(text: &str) -> Option<Self> {
        let text = text.trim();
        if !text.is_ascii() {
            return None;
        }
        let (date, time) = match text.len() {
            10 => (text, None),
            _ => {
                let (date, rest) = text.split_at_checked(10)?;
                let rest = rest.strip_prefix(['T', 't', ' '])?;
                (date, Some(rest))
            }
        };
        let mut parts = date.split('-');
        let (y, m, d) = (parts.next()?, parts.next()?, parts.next()?);
        if parts.next().is_some() || y.len() != 4 || m.len() != 2 || d.len() != 2 {
            return None;
        }
        let (year, month, day) = (number(y)?, number(m)?, number(d)?);
        if year < 1 || !(1..=12).contains(&month) || day < 1 || day > days_in_month(year, month) {
            return None;
        }
        let mut seconds = days_from_civil(year, month, day) * 86_400;
        let mut fraction = String::new();
        if let Some(time) = time {
            let clock = time.get(..8)?;
            let mut rest = time.get(8..)?;
            let mut hms = clock.split(':');
            let (h, mi, s) = (hms.next()?, hms.next()?, hms.next()?);
            if h.len() != 2 || mi.len() != 2 || s.len() != 2 {
                return None;
            }
            let (hour, minute, second) = (number(h)?, number(mi)?, number(s)?);
            if hour > 23 || minute > 59 || second > 59 {
                return None;
            }
            if let Some(after_dot) = rest.strip_prefix('.') {
                let digits = after_dot.bytes().take_while(u8::is_ascii_digit).count();
                if digits == 0 || digits > 9 {
                    return None;
                }
                fraction = after_dot.get(..digits)?.to_string();
                rest = after_dot.get(digits..)?;
            }
            let offset = match rest {
                "Z" | "z" => 0,
                _ => {
                    let sign = match rest.get(..1)? {
                        "+" => 1,
                        "-" => -1,
                        _ => return None,
                    };
                    let (oh, om) = rest.get(1..)?.split_once(':')?;
                    if oh.len() != 2 || om.len() != 2 {
                        return None;
                    }
                    let (oh, om) = (number(oh)?, number(om)?);
                    if oh > 23 || om > 59 {
                        return None;
                    }
                    sign * (oh * 3600 + om * 60)
                }
            };
            seconds += hour * 3600 + minute * 60 + second - offset;
        }
        Some(Self {
            unix: seconds,
            fraction: fraction.trim_end_matches('0').to_string(),
        })
    }

    fn parts(&self) -> (i64, i64, i64, i64, i64, i64) {
        let days = self.unix.div_euclid(86_400);
        let secs = self.unix.rem_euclid(86_400);
        let (year, month, day) = civil_from_days(days);
        (year, month, day, secs / 3600, secs / 60 % 60, secs % 60)
    }

    /// RFC 3339 in UTC: `2026-12-18T09:30:00Z` (fraction kept when given).
    pub fn rfc3339(&self) -> String {
        let (year, month, day, hour, minute, second) = self.parts();
        let fraction = if self.fraction.is_empty() {
            String::new()
        } else {
            format!(".{}", self.fraction)
        };
        format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}{fraction}Z")
    }

    /// RFC 3339 in UTC without fractional seconds, as EPUB's
    /// `dcterms:modified` requires: `2026-12-18T09:30:00Z`.
    pub fn rfc3339_seconds(&self) -> String {
        let (year, month, day, hour, minute, second) = self.parts();
        format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}Z")
    }

    /// RFC 822 as RSS 2.0 wants it: `Fri, 18 Dec 2026 09:30:00 GMT`.
    pub fn rfc822(&self) -> String {
        let (year, month, day, hour, minute, second) = self.parts();
        let weekday = (self.unix.div_euclid(86_400) + 4).rem_euclid(7);
        let weekday = usize::try_from(weekday)
            .ok()
            .and_then(|i| WEEKDAYS.get(i))
            .copied()
            .unwrap_or("Thu");
        let month = usize::try_from(month - 1)
            .ok()
            .and_then(|i| MONTHS.get(i))
            .copied()
            .unwrap_or("Jan");
        format!("{weekday}, {day:02} {month} {year:04} {hour:02}:{minute:02}:{second:02} GMT")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_offsets_and_fractions_into_utc() {
        let t = Timestamp::parse("2026-12-18T10:30:00.250+01:00").unwrap();
        assert_eq!(t.rfc3339(), "2026-12-18T09:30:00.25Z");
        assert_eq!(t.rfc3339_seconds(), "2026-12-18T09:30:00Z");
        assert_eq!(t.rfc822(), "Fri, 18 Dec 2026 09:30:00 GMT");
        let date = Timestamp::parse("2024-02-29").unwrap();
        assert_eq!(date.rfc3339(), "2024-02-29T00:00:00Z");
        assert_eq!(date.rfc822(), "Thu, 29 Feb 2024 00:00:00 GMT");
        let epoch = Timestamp::parse("1970-01-01T00:00:00Z").unwrap();
        let early = Timestamp::parse("1969-12-31T23:59:59-00:00").unwrap();
        assert!(early < epoch);
        assert_eq!(epoch.rfc822(), "Thu, 01 Jan 1970 00:00:00 GMT");
        assert_eq!(early.rfc822(), "Wed, 31 Dec 1969 23:59:59 GMT");
    }

    #[test]
    fn rejects_malformed_and_impossible_dates() {
        for bad in [
            "",
            "2026-13-01",
            "2023-02-29",
            "2026-12-18T24:00:00Z",
            "2026-12-18T10:00:00",
            "2026-12-18T10:00Z",
            "2026-12-18T10:00:00+0100",
            "2026-12-18T10:00:00.Z",
            "18 December 2026",
            "0000-01-01",
            "２０２６-12-18",
        ] {
            assert!(Timestamp::parse(bad).is_none(), "{bad} accepted");
        }
    }
}
