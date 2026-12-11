//! Google Flights provider (upstream
//! `src/providers/google-flights.ts`): protobuf-varint `tfs`
//! search URLs against `google.com/travel/flights`, the
//! `AF_initDataCallback` `ds:1` payload scrape, and the
//! fixed-index leg/journey parsers, trip expansion (one-way,
//! round-trip pairing, separate-ticket fallback), family-fare
//! adult-pricing fallback, and summary/card shaping.
//!
//! Format divergence (recorded, same precedent as the restored
//! dispatch in `nod-server/thread.rs`): there is no `Intl` port,
//! so currency amounts render as `<amount> <CODE>` and card
//! dates/times render in fixed English shapes (`Thu 5 Jun`,
//! `6:05 PM`) in UTC, ignoring the requested language. No ICU
//! dependency is taken for cosmetic formatting.

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use serde_json::{Map, Value};
use time::OffsetDateTime;
use tokio_util::sync::CancellationToken;

const SITE: &str = "https://www.google.com/travel/flights";
const COOKIE: &str =
    "SOCS=CAISNQgQEitib3FfaWRlbnRpdHlmcm9udGVuZHVpc2VydmVyXzIwMjQwMzE3LjA5X3AwGgJlbiADGgYIgLC_rwY";
const USER_AGENT: &str = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/142.0.0.0 Safari/537.36";
const ACCEPT_LANGUAGE: &str = "en-US,en;q=0.9";
const CABINS: [&str; 4] = ["economy", "premium_economy", "business", "first"];
const SHOWN: usize = 12;
const EXPANDED: usize = 3;

#[derive(Debug, Clone)]
struct Moment {
    date: Vec<i64>,
    time: Vec<i64>,
}

#[derive(Debug, Clone)]
struct Leg {
    carrier: String,
    number: String,
    airline: String,
    aircraft: Option<String>,
    cabin: Option<i64>,
    from: String,
    from_name: Option<String>,
    to: String,
    to_name: Option<String>,
    departure: Moment,
    arrival: Moment,
    minutes: Option<i64>,
}

#[derive(Debug, Clone)]
struct Journey {
    legs: Vec<Leg>,
    layovers: Vec<Option<i64>>,
    minutes: Option<i64>,
    self_transfer: bool,
    price: Option<f64>,
}

#[derive(Debug, Clone)]
struct Trip {
    price: Option<f64>,
    journeys: Vec<Journey>,
    separate: bool,
}

#[derive(Debug, Clone)]
struct OneSearch {
    from: Vec<String>,
    to: Vec<String>,
    date: String,
    return_date: Option<String>,
}

#[derive(Debug, Clone)]
struct SearchRequest {
    searches: Vec<OneSearch>,
    adults: u64,
    children: u64,
    infants: u64,
    cabin: String,
    max_stops: Option<i64>,
    currency: String,
    language: String,
    first: usize,
}

fn varint(mut value: u64) -> Vec<u8> {
    let mut bytes = Vec::new();
    loop {
        let low = (value & 0x7f) as u8;
        value >>= 7;
        bytes.push(if value != 0 { low | 0x80 } else { low });
        if value == 0 {
            break;
        }
    }
    bytes
}

/// Protobuf field encoding (upstream `field`): numbers are
/// varint fields, strings/byte-vecs are length-delimited.
fn field_encode(number: u64, value: FieldValue) -> Vec<u8> {
    match value {
        FieldValue::Varint(v) => {
            let mut out = varint(number << 3);
            out.extend(varint(v));
            out
        }
        FieldValue::Bytes(bytes) => {
            let mut out = varint((number << 3) | 2);
            out.extend(varint(bytes.len() as u64));
            out.extend(bytes);
            out
        }
    }
}

enum FieldValue {
    Varint(u64),
    Bytes(Vec<u8>),
}

fn field_u(number: u64, value: u64) -> Vec<u8> {
    field_encode(number, FieldValue::Varint(value))
}

fn field_s(number: u64, value: &str) -> Vec<u8> {
    field_encode(number, FieldValue::Bytes(value.as_bytes().to_vec()))
}

fn field_b(number: u64, value: Vec<u8>) -> Vec<u8> {
    field_encode(number, FieldValue::Bytes(value))
}

fn two(value: i64) -> String {
    format!("{value:02}")
}

fn iso_date(date: &[i64]) -> String {
    let get = |i: usize| date.get(i).copied().unwrap_or(0);
    format!("{}-{}-{}", get(0), two(get(1)), two(get(2)))
}

fn clock(time: &[i64]) -> String {
    format!(
        "{}:{}",
        two(time.first().copied().unwrap_or(0)),
        two(time.get(1).copied().unwrap_or(0))
    )
}

fn span(minutes: i64) -> String {
    format!("{}h {}m", minutes.div_euclid(60), minutes.rem_euclid(60))
}

fn place(number: u64, code: &str) -> Vec<u8> {
    let mut inner = field_u(1, 1);
    inner.extend(field_s(2, code));
    field_b(number, inner)
}

fn segment(search: &OneSearch, max_stops: Option<i64>, legs: &[Leg]) -> Vec<u8> {
    let mut out = field_s(2, &search.date);
    if let Some(stops) = max_stops {
        out.extend(field_u(5, stops.max(0) as u64));
    }
    for leg in legs {
        let mut item = field_s(1, &leg.from);
        item.extend(field_s(2, &iso_date(&leg.departure.date)));
        item.extend(field_s(3, &leg.to));
        item.extend(field_s(5, &leg.carrier));
        item.extend(field_s(6, &leg.number));
        out.extend(field_b(4, item));
    }
    for code in &search.from {
        out.extend(place(13, code));
    }
    for code in &search.to {
        out.extend(place(14, code));
    }
    field_b(3, out)
}

fn cabin_index(cabin: &str) -> usize {
    CABINS
        .iter()
        .position(|c| *c == cabin)
        .unwrap_or(usize::MAX)
}

fn query_escape(value: &str) -> String {
    url::form_urlencoded::byte_serialize(value.as_bytes()).collect()
}

fn search_url(request: &SearchRequest, segments: &[Vec<u8>], site: &str) -> String {
    let mut tfs = field_u(1, 28);
    tfs.extend(field_u(2, 2));
    for segment in segments {
        tfs.extend(segment);
    }
    for (kind, count) in [
        (1u64, request.adults),
        (2, request.children),
        (3, request.infants),
    ] {
        for _ in 0..count {
            tfs.extend(field_u(8, kind));
        }
    }
    let cabin_field = match cabin_index(&request.cabin) {
        usize::MAX => 0,
        index => (index + 1) as u64,
    };
    tfs.extend(field_u(9, cabin_field));
    tfs.extend(field_u(14, 1));
    tfs.extend(field_u(19, if segments.len() == 1 { 2 } else { 1 }));
    let encoded = URL_SAFE_NO_PAD.encode(tfs);
    format!(
        "{site}?tfs={}&hl={}&curr={}",
        query_escape(&encoded),
        query_escape(&request.language),
        query_escape(&request.currency)
    )
}

fn travellers(request: &SearchRequest) -> Vec<String> {
    let mut out = Vec::new();
    for (value, one, many) in [
        (request.adults, "adult", "adults"),
        (request.children, "child", "children"),
        (request.infants, "infant on a lap", "infants on a lap"),
    ] {
        if value > 0 {
            out.push(format!("{value} {}", if value == 1 { one } else { many }));
        }
    }
    out
}

fn source_url(request: &SearchRequest, search: &OneSearch, site: &str) -> String {
    let cabin_part = if request.cabin == "economy" {
        String::new()
    } else {
        format!("in {} class", request.cabin.replace('_', " "))
    };
    let q = [
        format!(
            "Flights from {} to {} on {}",
            search.from.first().map(String::as_str).unwrap_or_default(),
            search.to.first().map(String::as_str).unwrap_or_default(),
            search.date
        ),
        match &search.return_date {
            Some(back) => format!("returning {back}"),
            None => "one way".to_string(),
        },
        format!("for {}", travellers(request).join(" and ")),
        cabin_part,
    ]
    .into_iter()
    .filter(|part| !part.is_empty())
    .collect::<Vec<_>>()
    .join(" ");
    format!(
        "{site}?q={}&hl={}&curr={}",
        query_escape(&q),
        query_escape(&request.language),
        query_escape(&request.currency)
    )
}

fn text_of(value: Option<&Value>) -> Option<String> {
    value
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

fn moment_of(raw: &Value, index: usize) -> Result<Vec<i64>, ()> {
    raw.get(index)
        .and_then(Value::as_array)
        .map(|items| items.iter().map(|v| v.as_i64().unwrap_or(0)).collect())
        .ok_or(())
}

fn parse_leg(raw: &Value) -> Result<Leg, ()> {
    let flight = raw.get(22).and_then(Value::as_array).ok_or(())?;
    let flight_str = |i: usize| {
        flight
            .get(i)
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string()
    };
    let carrier = flight_str(0);
    let number = flight_str(1);
    let airline = text_of(flight.get(3)).unwrap_or_else(|| carrier.clone());
    let departure_date = moment_of(raw, 20)?;
    let arrival_date = moment_of(raw, 21)?;
    let leg = Leg {
        carrier,
        number,
        airline,
        aircraft: text_of(raw.get(17)),
        cabin: raw.get(16).and_then(Value::as_i64),
        from: raw
            .get(3)
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string(),
        from_name: text_of(raw.get(4)),
        to: raw
            .get(6)
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string(),
        to_name: text_of(raw.get(5)),
        departure: Moment {
            date: departure_date,
            time: moment_of(raw, 8)?,
        },
        arrival: Moment {
            date: arrival_date,
            time: moment_of(raw, 10)?,
        },
        minutes: raw.get(11).and_then(Value::as_i64),
    };
    if leg.carrier.is_empty()
        || leg.number.is_empty()
        || leg.from.is_empty()
        || leg.to.is_empty()
        || leg.departure.date.len() != 3
        || leg.arrival.date.len() != 3
    {
        return Err(());
    }
    Ok(leg)
}

fn parse_journey(row: &Value) -> Result<Journey, ()> {
    let detail = row.get(0).and_then(Value::as_array).ok_or(())?;
    let price_amount = row
        .get(1)
        .and_then(Value::as_array)
        .and_then(|price| price.last())
        .and_then(Value::as_f64);
    let leg_values = detail.get(2).and_then(Value::as_array).ok_or(())?;
    let mut legs = Vec::new();
    for raw in leg_values {
        legs.push(parse_leg(raw)?);
    }
    if legs.is_empty() {
        return Err(());
    }
    let stated: Vec<Value> = detail
        .get(13)
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let layovers = (1..legs.len())
        .map(|index| {
            stated
                .get(index - 1)
                .and_then(Value::as_array)
                .and_then(|entry| entry.first())
                .and_then(Value::as_i64)
        })
        .collect();
    Ok(Journey {
        legs,
        layovers,
        minutes: detail.get(9).and_then(Value::as_i64),
        self_transfer: detail.get(12).and_then(Value::as_i64) == Some(1),
        price: price_amount.filter(|amount| *amount > 0.0),
    })
}

/// Extract journeys from a parsed `ds:1` payload (rows at
/// indices 2 and 3, first element of each group).
fn journeys_from_payload(payload: &Value) -> Result<Vec<Journey>, String> {
    let mut rows: Vec<Value> = Vec::new();
    for index in [2usize, 3] {
        if let Some(group) = payload
            .get(index)
            .and_then(Value::as_array)
            .and_then(|items| items.first())
            .and_then(Value::as_array)
        {
            rows.extend(group.iter().cloned());
        }
    }
    let journeys: Vec<Journey> = rows
        .iter()
        .filter_map(|row| parse_journey(row).ok())
        .collect();
    if !rows.is_empty() && journeys.is_empty() {
        return Err(format!(
            "Google Flights changed its result format: none of {} rows read.",
            rows.len()
        ));
    }
    let priced: Vec<Journey> = journeys
        .iter()
        .filter(|item| item.price.is_some())
        .cloned()
        .collect();
    Ok(if priced.is_empty() { journeys } else { priced })
}

fn block_is_ds1(block: &str) -> bool {
    let mut from = 0;
    while let Some(rel) = block[from..].find("key:") {
        let start = from + rel + "key:".len();
        let rest = &block[start..];
        let trimmed = rest.trim_start_matches([' ', '\t']);
        if trimmed.starts_with("'ds:1'") {
            return true;
        }
        from = start;
    }
    false
}

fn extract_ds1(html: &str) -> Option<String> {
    let mut from = 0;
    while let Some(rel) = html[from..].find("AF_initDataCallback(") {
        let start = from + rel + "AF_initDataCallback(".len();
        let end_rel = html[start..].find("});")?;
        let block = &html[start..start + end_rel];
        if block_is_ds1(block) {
            let data_rel = block.find("data:")?;
            let rest = &block[data_rel + "data:".len()..];
            let side_rel = rest.find(", sideChannel")?;
            return Some(rest[..side_rel].trim().to_string());
        }
        from = start + end_rel + 3;
    }
    None
}

fn extract_title(html: &str) -> Option<String> {
    let start = html.find("<title>")? + "<title>".len();
    let end = html[start..].find("</title>")? + start;
    let title = &html[start..end];
    if !title.is_empty() && title.chars().count() <= 120 {
        Some(title.to_string())
    } else {
        None
    }
}

fn letter(index: usize) -> String {
    if index < 26 {
        char::from_u32(65 + index as u32).unwrap_or('X').to_string()
    } else {
        format!("X{index}-")
    }
}

fn length_text(total: i64) -> String {
    let mut parts = Vec::new();
    if total >= 60 {
        parts.push(format!("{}h", total.div_euclid(60)));
    }
    if total.rem_euclid(60) != 0 || total < 60 {
        parts.push(format!("{}m", total.rem_euclid(60)));
    }
    parts.join(" ")
}

fn card_date(moment: &Moment) -> String {
    let (year, month, day) = (
        moment.date.first().copied().unwrap_or(1970),
        moment.date.get(1).copied().unwrap_or(1),
        moment.date.get(2).copied().unwrap_or(1),
    );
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
        _ => return format!("{} {} {}", year, month, day),
    };
    if !(1..=31).contains(&day) || !(1600..=9999).contains(&year) {
        return format!("{} {} {}", year, month, day);
    }
    let Ok(date) = time::Date::from_calendar_date(year as i32, month_enum, day as u8) else {
        return format!("{year}-{month}-{day}");
    };
    let weekday = match date.weekday() {
        time::Weekday::Monday => "Mon",
        time::Weekday::Tuesday => "Tue",
        time::Weekday::Wednesday => "Wed",
        time::Weekday::Thursday => "Thu",
        time::Weekday::Friday => "Fri",
        time::Weekday::Saturday => "Sat",
        time::Weekday::Sunday => "Sun",
    };
    let month_name = match date.month() {
        time::Month::January => "Jan",
        time::Month::February => "Feb",
        time::Month::March => "Mar",
        time::Month::April => "Apr",
        time::Month::May => "May",
        time::Month::June => "Jun",
        time::Month::July => "Jul",
        time::Month::August => "Aug",
        time::Month::September => "Sep",
        time::Month::October => "Oct",
        time::Month::November => "Nov",
        time::Month::December => "Dec",
    };
    format!("{weekday} {} {month_name}", date.day())
}

fn card_time(moment: &Moment) -> String {
    let hour = moment.time.first().copied().unwrap_or(0);
    let minute = moment.time.get(1).copied().unwrap_or(0);
    let (hour12, suffix) = match hour.rem_euclid(24) {
        0 => (12, "AM"),
        1..=11 => (hour, "AM"),
        12 => (12, "PM"),
        rest => (rest - 12, "PM"),
    };
    format!("{hour12}:{minute:02} {suffix}")
}

fn describe_journey(item: &Journey) -> String {
    let first = &item.legs[0];
    let last = item.legs.last().expect("journeys have legs");
    let mut airlines: Vec<&str> = Vec::new();
    for leg in &item.legs {
        if !airlines.contains(&leg.airline.as_str()) {
            airlines.push(leg.airline.as_str());
        }
    }
    let mut stops: Vec<String> = Vec::new();
    for (index, next) in item.legs.iter().skip(1).enumerate() {
        let previous = &item.legs[index];
        let mut parts = vec![if previous.to == next.from {
            previous.to.clone()
        } else {
            format!("{}→{} airport change", previous.to, next.from)
        }];
        if let Some(layover) = item.layovers.get(index).copied().flatten() {
            parts.push(span(layover));
        }
        if iso_date(&previous.arrival.date) != iso_date(&next.departure.date) {
            parts.push("overnight".to_string());
        }
        stops.push(parts.join(" "));
    }
    [
        airlines.join(", "),
        format!(
            "{} {} {} → {} {} {}",
            iso_date(&first.departure.date),
            clock(&first.departure.time),
            first.from,
            iso_date(&last.arrival.date),
            clock(&last.arrival.time),
            last.to
        ),
        item.minutes.map(span).unwrap_or_default(),
        if stops.is_empty() {
            "nonstop".to_string()
        } else {
            format!(
                "{} stop{} ({})",
                stops.len(),
                if stops.len() > 1 { "s" } else { "" },
                stops.join(", ")
            )
        },
        if item.self_transfer {
            "self-transfer".to_string()
        } else {
            String::new()
        },
    ]
    .into_iter()
    .filter(|part| !part.is_empty())
    .collect::<Vec<_>>()
    .join(" · ")
}

fn summary_text(id: &str, trip: &Trip, price: &dyn Fn(f64) -> String, cabin: i64) -> String {
    let describe = |item: &Journey| -> String {
        let mut text = describe_journey(item);
        // Mixed-cabin marker (upstream summary): any leg below
        // the requested cabin level.
        let mixed = item
            .legs
            .iter()
            .any(|leg| leg.cabin.is_some_and(|level| level < cabin));
        if mixed {
            text.push_str(" · mixed cabin");
        }
        text
    };
    let journeys_text = if trip.journeys.len() > 1 {
        trip.journeys
            .iter()
            .enumerate()
            .map(|(index, item)| {
                format!(
                    "{}: {}",
                    if index > 0 { "back" } else { "out" },
                    describe(item)
                )
            })
            .collect::<Vec<_>>()
            .join(" | ")
    } else {
        describe(&trip.journeys[0])
    };
    let mut parts = vec![
        id.to_string(),
        trip.price
            .map(price)
            .unwrap_or_else(|| "price not listed".to_string()),
        journeys_text,
    ];
    if trip.separate {
        parts.push("2 one-way tickets".to_string());
    }
    parts.join(" · ")
}

fn point(code: &str, name: Option<&str>, at: &Moment) -> Value {
    let airport = match name {
        Some(name) if name.len() + code.len() < 77 => format!("{name} ({code})"),
        _ => code.to_string(),
    };
    serde_json::json!({
        "airport": airport,
        "date": card_date(at),
        "time": card_time(at),
    })
}

fn card_value(id: &str, trip: &Trip, price: &dyn Fn(f64) -> String) -> Value {
    let mut card = Map::new();
    card.insert("id".to_string(), Value::String(id.to_string()));
    card.insert("status".to_string(), Value::String("option".to_string()));
    if let Some(amount) = trip.price {
        card.insert("price".to_string(), Value::String(price(amount)));
    }
    let journeys: Vec<Value> = trip
        .journeys
        .iter()
        .enumerate()
        .map(|(journey_index, item)| {
            let mut journey = Map::new();
            let first = &item.legs[0];
            let last = item.legs.last().expect("journeys have legs");
            journey.insert(
                "id".to_string(),
                Value::String(format!("{id}-{}", journey_index + 1)),
            );
            journey.insert(
                "label".to_string(),
                Value::String(format!("{} → {}", first.from, last.to)),
            );
            if let Some(minutes) = item.minutes {
                journey.insert("duration".to_string(), Value::String(length_text(minutes)));
            }
            let segments: Vec<Value> = item
                .legs
                .iter()
                .enumerate()
                .map(|(position, current)| {
                    let mut segment = Map::new();
                    segment.insert(
                        "airline".to_string(),
                        Value::String(current.airline.clone()),
                    );
                    segment.insert(
                        "flightNumber".to_string(),
                        Value::String(format!("{} {}", current.carrier, current.number)),
                    );
                    if let Some(aircraft) = &current.aircraft {
                        segment.insert("aircraft".to_string(), Value::String(aircraft.clone()));
                    }
                    if let Some(minutes) = current.minutes {
                        segment.insert("duration".to_string(), Value::String(length_text(minutes)));
                    }
                    segment.insert(
                        "departure".to_string(),
                        point(
                            &current.from,
                            current.from_name.as_deref(),
                            &current.departure,
                        ),
                    );
                    segment.insert(
                        "arrival".to_string(),
                        point(&current.to, current.to_name.as_deref(), &current.arrival),
                    );
                    if position + 1 < item.legs.len() {
                        let next = &item.legs[position + 1];
                        let mut connection = Map::new();
                        if let Some(layover) = item.layovers.get(position).copied().flatten() {
                            connection.insert(
                                "duration".to_string(),
                                Value::String(length_text(layover)),
                            );
                        }
                        connection.insert(
                            "airportChange".to_string(),
                            Value::String(
                                if current.to == next.from { "no" } else { "yes" }.to_string(),
                            ),
                        );
                        let self_transfer = if !item.self_transfer {
                            "no"
                        } else if item.legs.len() == 2 {
                            "yes"
                        } else {
                            "unknown"
                        };
                        connection.insert(
                            "selfTransfer".to_string(),
                            Value::String(self_transfer.to_string()),
                        );
                        segment.insert("connectionAfter".to_string(), Value::Object(connection));
                    }
                    Value::Object(segment)
                })
                .collect();
            journey.insert("segments".to_string(), Value::Array(segments));
            Value::Object(journey)
        })
        .collect();
    card.insert("journeys".to_string(), Value::Array(journeys));
    Value::Object(card)
}

/// Leading journeys for round-trip pairing: the first
/// `EXPANDED`, plus the cheapest when it falls outside them.
fn leading(journeys: &[Journey]) -> Vec<Journey> {
    let cheapest = journeys
        .iter()
        .enumerate()
        .filter(|(_, item)| item.price.is_some())
        .min_by(|a, b| {
            a.1.price
                .unwrap_or(f64::INFINITY)
                .partial_cmp(&b.1.price.unwrap_or(f64::INFINITY))
                .unwrap_or(std::cmp::Ordering::Equal)
        })
        .map(|(index, _)| index);
    let mut out: Vec<Journey> = journeys.iter().take(EXPANDED).cloned().collect();
    if let Some(index) = cheapest
        && index >= EXPANDED
        && let Some(item) = journeys.get(index)
    {
        out.push(item.clone());
    }
    out
}

/// Google Flights search client. `search` consumes and returns
/// the upstream JSON shapes (`{searchedAt, travellers,
/// searches[]}`), mirroring `FlightSearchPort` in
/// `nod-server/thread.rs` so the dispatch stays
/// provider-agnostic.
#[derive(Clone)]
pub struct GoogleFlights {
    http: reqwest::Client,
    site: String,
}

impl Default for GoogleFlights {
    fn default() -> Self {
        Self::new()
    }
}

impl GoogleFlights {
    pub fn new() -> Self {
        Self {
            http: reqwest::Client::builder()
                .timeout(std::time::Duration::from_secs(20))
                .build()
                .unwrap_or_default(),
            site: SITE.to_string(),
        }
    }

    pub fn with_http_client(http: reqwest::Client, site: impl Into<String>) -> Self {
        Self {
            http,
            site: site.into(),
        }
    }

    async fn page(
        &self,
        url: &str,
        cancel: &CancellationToken,
    ) -> Result<(Option<String>, Option<String>), String> {
        if cancel.is_cancelled() {
            return Err("cancelled".to_string());
        }
        let response = self
            .http
            .get(url)
            .header("cookie", COOKIE)
            .header("user-agent", USER_AGENT)
            .header("accept-language", ACCEPT_LANGUAGE)
            .timeout(std::time::Duration::from_secs(20))
            .send()
            .await
            .map_err(|error| error.to_string())?;
        let status = response.status().as_u16();
        let html = response.text().await.map_err(|error| error.to_string())?;
        if status >= 400 {
            return Err(format!("Google Flights answered HTTP {status}."));
        }
        Ok((extract_ds1(&html), extract_title(&html)))
    }

    async fn results(&self, url: &str, cancel: &CancellationToken) -> Result<Vec<Journey>, String> {
        let (mut data, mut title) = self.page(url, cancel).await?;
        if data.is_none() {
            tokio::time::sleep(std::time::Duration::from_secs(1)).await;
            if cancel.is_cancelled() {
                return Err("cancelled".to_string());
            }
            (data, title) = self.page(url, cancel).await?;
        }
        let Some(data) = data else {
            return Err(match title {
                Some(title) => {
                    format!("Google Flights returned a page without flight results ({title}).")
                }
                None => "Google Flights returned a page without flight results.".to_string(),
            });
        };
        let payload: Value = serde_json::from_str(&data).map_err(|_| {
            "Google Flights returned result data that could not be read.".to_string()
        })?;
        journeys_from_payload(&payload)
    }

    async fn one_way(
        &self,
        request: &SearchRequest,
        search: &OneSearch,
        cancel: &CancellationToken,
    ) -> Result<Vec<Journey>, String> {
        let url = search_url(
            request,
            &[segment(search, request.max_stops, &[])],
            &self.site,
        );
        self.results(&url, cancel).await
    }

    async fn trips(
        &self,
        request: &SearchRequest,
        search: &OneSearch,
        cancel: &CancellationToken,
    ) -> Result<Vec<Trip>, String> {
        let Some(return_date) = &search.return_date else {
            return Ok(self
                .one_way(request, search, cancel)
                .await?
                .into_iter()
                .take(SHOWN)
                .map(|item| Trip {
                    price: item.price,
                    journeys: vec![item],
                    separate: false,
                })
                .collect());
        };
        let home = OneSearch {
            from: search.to.clone(),
            to: search.from.clone(),
            date: return_date.clone(),
            return_date: None,
        };
        let back = segment(&home, request.max_stops, &[]);
        let first_url = search_url(
            request,
            &[segment(search, request.max_stops, &[]), back.clone()],
            &self.site,
        );
        let first = self.results(&first_url, cancel).await?;
        let mut settled: Vec<Result<Vec<Trip>, String>> = Vec::new();
        for out in leading(&first) {
            let url = search_url(
                request,
                &[segment(search, request.max_stops, &out.legs), back.clone()],
                &self.site,
            );
            match self.results(&url, cancel).await {
                Ok(again) => settled.push(Ok(leading(&again)
                    .into_iter()
                    .map(|again| Trip {
                        price: again.price,
                        journeys: vec![out.clone(), again],
                        separate: false,
                    })
                    .collect())),
                Err(error) => settled.push(Err(error)),
            }
        }
        let found: Vec<Trip> = settled
            .iter()
            .filter_map(|item| item.as_ref().ok())
            .flat_map(|trips| trips.iter().cloned())
            .collect();
        if !found.is_empty() {
            return Ok(found);
        }
        let out = self.one_way(request, search, cancel).await?;
        let ret = self.one_way(request, &home, cancel).await?;
        let mut separate: Vec<Trip> = Vec::new();
        for there in leading(&out) {
            for again in leading(&ret) {
                separate.push(Trip {
                    price: match (there.price, again.price) {
                        (Some(a), Some(b)) => Some(a + b),
                        _ => None,
                    },
                    journeys: vec![there.clone(), again],
                    separate: true,
                });
            }
        }
        separate.sort_by(|a, b| {
            a.price
                .unwrap_or(f64::INFINITY)
                .partial_cmp(&b.price.unwrap_or(f64::INFINITY))
                .unwrap_or(std::cmp::Ordering::Equal)
        });
        separate.truncate(SHOWN);
        if separate.is_empty()
            && let Some(failed) = settled.iter().find_map(|item| item.as_ref().err())
        {
            return Err(failed.clone());
        }
        Ok(separate)
    }

    /// One upstream `FlightSearch.search` call over JSON values.
    pub async fn search(&self, request: Value, cancel: CancellationToken) -> Result<Value, String> {
        let parsed = parse_request(&request)?;
        if parsed.adults + parsed.children + parsed.infants > 9 {
            return Err("Google Flights searches at most nine travellers.".to_string());
        }
        if parsed.infants > parsed.adults {
            return Err("Each infant on a lap needs an adult.".to_string());
        }
        let mut searches_out: Vec<Value> = Vec::new();
        for (index, search) in parsed.searches.iter().enumerate() {
            if cancel.is_cancelled() {
                return Err("cancelled".to_string());
            }
            let prefix = letter(parsed.first + index);
            let label = format!(
                "{} → {} {}{}",
                search.from.join("/"),
                search.to.join("/"),
                search.date,
                search
                    .return_date
                    .as_ref()
                    .map(|back| format!(" – {back}"))
                    .unwrap_or_default()
            );
            let url = source_url(&parsed, search, &self.site);
            match self.trips(&parsed, search, &cancel).await {
                Err(error) => {
                    if cancel.is_cancelled() {
                        return Err("cancelled".to_string());
                    }
                    searches_out.push(serde_json::json!({
                        "label": label,
                        "url": url,
                        "error": error,
                    }));
                }
                Ok(mut found) => {
                    let mut family = false;
                    if parsed.children + parsed.infants > 0
                        && !found.iter().any(|trip| trip.price.is_some())
                    {
                        let mut adult_request = parsed.clone();
                        adult_request.adults = parsed.adults + parsed.children + parsed.infants;
                        adult_request.children = 0;
                        adult_request.infants = 0;
                        if let Ok(adults) = self.trips(&adult_request, search, &cancel).await
                            && adults.iter().any(|trip| trip.price.is_some())
                        {
                            found = adults;
                            family = true;
                        }
                    }
                    let currency = parsed.currency.clone();
                    let bound = |amount: f64| -> String {
                        format!(
                            "{}{:.0} {}",
                            if family { "≤ " } else { "" },
                            amount,
                            currency
                        )
                    };
                    let cheapest = found
                        .iter()
                        .enumerate()
                        .filter(|(_, trip)| trip.price.is_some())
                        .min_by(|a, b| {
                            a.1.price
                                .unwrap_or(f64::INFINITY)
                                .partial_cmp(&b.1.price.unwrap_or(f64::INFINITY))
                                .unwrap_or(std::cmp::Ordering::Equal)
                        })
                        .map(|(position, _)| position);
                    let cabin_level = match cabin_index(&parsed.cabin) {
                        usize::MAX => 0,
                        index => (index + 1) as i64,
                    };
                    let mut entry = Map::new();
                    entry.insert("label".to_string(), Value::String(label));
                    entry.insert("url".to_string(), Value::String(url));
                    if found.is_empty() {
                        entry.insert(
                            "note".to_string(),
                            Value::String(
                                "Google Flights listed no flights for this search. Relax the cabin or stop limit, or try nearby larger airports or other dates."
                                    .to_string(),
                            ),
                        );
                    } else if family {
                        entry.insert(
                            "note".to_string(),
                            Value::String(
                                "Google Flights lists no family fares here, so children and infants are priced as adults. The family total is the same or lower."
                                    .to_string(),
                            ),
                        );
                        entry.insert("upperBound".to_string(), Value::Bool(true));
                    }
                    if let Some(position) = cheapest {
                        entry.insert(
                            "cheapest".to_string(),
                            Value::String(format!("{prefix}{}", position + 1)),
                        );
                    }
                    let options: Vec<Value> = found
                        .iter()
                        .enumerate()
                        .map(|(position, trip)| {
                            let id = format!("{prefix}{}", position + 1);
                            let mut option = Map::new();
                            option.insert(
                                "summary".to_string(),
                                Value::String(summary_text(&id, trip, &bound, cabin_level)),
                            );
                            option.insert("option".to_string(), card_value(&id, trip, &bound));
                            if let Some(amount) = trip.price {
                                option.insert(
                                    "amount".to_string(),
                                    serde_json::Number::from_f64(amount)
                                        .map_or(Value::Null, Value::Number),
                                );
                            }
                            Value::Object(option)
                        })
                        .collect();
                    entry.insert("options".to_string(), Value::Array(options));
                    searches_out.push(Value::Object(entry));
                }
            }
        }
        let searched_at = OffsetDateTime::now_utc()
            .format(&time::format_description::well_known::Rfc3339)
            .unwrap_or_else(|_| OffsetDateTime::now_utc().to_string());
        Ok(serde_json::json!({
            "searchedAt": searched_at,
            "travellers": travellers(&parsed).join(", "),
            "searches": searches_out,
        }))
    }
}

fn parse_request(request: &Value) -> Result<SearchRequest, String> {
    let invalid = || "Google Flights searches must include from, to and date.".to_string();
    let items = request
        .get("searches")
        .and_then(Value::as_array)
        .ok_or_else(invalid)?;
    let mut searches = Vec::new();
    for item in items {
        let strings = |key: &str| -> Vec<String> {
            item.get(key)
                .and_then(Value::as_array)
                .map(|values| {
                    values
                        .iter()
                        .filter_map(Value::as_str)
                        .map(str::to_string)
                        .collect()
                })
                .unwrap_or_default()
        };
        let from = strings("from");
        let to = strings("to");
        let date = item
            .get("date")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        if from.is_empty() || to.is_empty() || date.is_empty() {
            return Err(invalid());
        }
        searches.push(OneSearch {
            from,
            to,
            date,
            return_date: item
                .get("returnDate")
                .and_then(Value::as_str)
                .filter(|text| !text.is_empty())
                .map(str::to_string),
        });
    }
    let count =
        |key: &str, default: u64| request.get(key).and_then(Value::as_u64).unwrap_or(default);
    Ok(SearchRequest {
        searches,
        adults: count("adults", 1),
        children: count("children", 0),
        infants: count("infants", 0),
        cabin: request
            .get("cabin")
            .and_then(Value::as_str)
            .unwrap_or("economy")
            .to_string(),
        max_stops: request.get("maxStops").and_then(Value::as_i64),
        currency: request
            .get("currency")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string(),
        language: request
            .get("language")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string(),
        first: request.get("first").and_then(Value::as_u64).unwrap_or(0) as usize,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn leg_raw() -> Value {
        let mut raw = vec![Value::Null; 23];
        raw[3] = json!("SFO");
        raw[4] = json!("San Francisco");
        raw[5] = json!("New York");
        raw[6] = json!("JFK");
        raw[8] = json!([8, 30]);
        raw[10] = json!([17, 5]);
        raw[11] = json!(335);
        raw[16] = json!(1);
        raw[17] = json!("A320");
        raw[20] = json!([2026, 6, 5]);
        raw[21] = json!([2026, 6, 5]);
        raw[22] = json!(["UA", "123", "", "United"]);
        Value::Array(raw)
    }

    fn journey_row(price: Value) -> Value {
        let mut detail = vec![Value::Null; 14];
        detail[2] = Value::Array(vec![leg_raw()]);
        detail[9] = json!(335);
        detail[12] = json!(0);
        detail[13] = json!([]);
        json!([detail, price])
    }

    #[test]
    fn varint_and_field_golden() {
        assert_eq!(varint(28), vec![28]);
        assert_eq!(varint(300), vec![0xAC, 0x02]);
        assert_eq!(field_u(1, 28), vec![8, 28]);
        assert_eq!(field_s(2, "ab"), vec![18, 2, b'a', b'b']);
    }

    #[test]
    fn search_url_carries_tfs_hl_curr() {
        let request = SearchRequest {
            searches: vec![OneSearch {
                from: vec!["SFO".into()],
                to: vec!["JFK".into()],
                date: "2026-06-05".into(),
                return_date: None,
            }],
            adults: 1,
            children: 0,
            infants: 0,
            cabin: "economy".into(),
            max_stops: None,
            currency: "USD".into(),
            language: "en".into(),
            first: 0,
        };
        let seg = segment(&request.searches[0], None, &[]);
        let url = search_url(&request, &[seg], SITE);
        assert!(url.starts_with("https://www.google.com/travel/flights?tfs="));
        assert!(url.contains("&hl=en&curr=USD"), "{url}");
        assert_eq!(letter(0), "A");
        assert_eq!(letter(25), "Z");
        assert_eq!(letter(26), "X26-");
    }

    #[test]
    fn payload_parses_journeys_and_rejects_format_change() {
        let payload = json!([null, null, [[journey_row(json!(["x", 199]))]], null]);
        let journeys = journeys_from_payload(&payload).unwrap();
        assert_eq!(journeys.len(), 1);
        assert_eq!(journeys[0].price, Some(199.0));
        assert_eq!(journeys[0].legs[0].carrier, "UA");
        assert_eq!(journeys[0].legs[0].airline, "United");
        let trip = Trip {
            price: journeys[0].price,
            journeys,
            separate: false,
        };
        let summary = summary_text("A1", &trip, &|amount| format!("{amount:.0} USD"), 1);
        assert!(summary.starts_with("A1 · 199 USD · United"), "{summary}");
        assert!(summary.contains("SFO → 2026-06-05 17:05 JFK"), "{summary}");
        assert!(summary.contains("nonstop"), "{summary}");
        let card = card_value("A1", &trip, &|amount| format!("{amount:.0} USD"));
        assert_eq!(
            card["journeys"][0]["segments"][0]["flightNumber"],
            json!("UA 123")
        );
        assert_eq!(
            card["journeys"][0]["segments"][0]["departure"]["airport"],
            json!("San Francisco (SFO)")
        );
        assert_eq!(
            card["journeys"][0]["segments"][0]["departure"]["time"],
            json!("8:30 AM")
        );

        let malformed = json!([null, null, [[json!([1]), json!([2])]], null]);
        let error = journeys_from_payload(&malformed).unwrap_err();
        assert_eq!(
            error,
            "Google Flights changed its result format: none of 2 rows read."
        );
    }

    #[test]
    fn ds1_extraction_skips_other_callbacks() {
        let html = "<script>AF_initDataCallback({key: 'ds:0', data: [0], sideChannel: {}});</script>\
            <script>AF_initDataCallback({key: 'ds:1', hash: 'x', data: [[1,2]], sideChannel: {}});</script>\
            <title>Flights</title>";
        assert_eq!(extract_ds1(html).as_deref(), Some("[[1,2]]"));
        assert_eq!(extract_title(html).as_deref(), Some("Flights"));
    }

    #[tokio::test]
    async fn traveller_caps_fail_before_any_request() {
        let flights = GoogleFlights::new();
        let too_many = json!({
            "searches": [{ "from": ["SFO"], "to": ["JFK"], "date": "2026-06-05" }],
            "adults": 8, "children": 2, "infants": 0,
            "cabin": "economy", "currency": "USD", "language": "en", "first": 0,
        });
        assert_eq!(
            flights
                .search(too_many, CancellationToken::new())
                .await
                .unwrap_err(),
            "Google Flights searches at most nine travellers."
        );
        let infant_heavy = json!({
            "searches": [{ "from": ["SFO"], "to": ["JFK"], "date": "2026-06-05" }],
            "adults": 1, "children": 0, "infants": 2,
            "cabin": "economy", "currency": "USD", "language": "en", "first": 0,
        });
        assert_eq!(
            flights
                .search(infant_heavy, CancellationToken::new())
                .await
                .unwrap_err(),
            "Each infant on a lap needs an adult."
        );
    }
}
