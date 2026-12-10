//! Proactivity activity readers (port of upstream
//! `src/providers/composio/activity.ts`): Gmail thread/message
//! observations and Google Calendar event observations over
//! the Composio proxy-execute transport, behind the
//! [`ActivityReader`] port.
//!
//! Divergences from upstream:
//! - `AbortSignal` deadlines become `tokio` timeouts (10s per
//!   request, 15s/5s per record).
//! - The upstream FIFO concurrency queue becomes a tokio
//!   semaphore with the same limit of 4 in-flight requests.
//! - Messages inside one Gmail thread load sequentially
//!   instead of `Promise.all` (threads still load four at a
//!   time); record order is unchanged.
//! - Version hashes are computed over serde_json's
//!   sorted-key serialization instead of JS insertion order;
//!   they are self-consistent within this runtime.
//! - HTTP status on generic read failures is carried
//!   internally for the 429/5xx abort rule but not surfaced
//!   on the port error.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use nod_ports::{
    ActivityReader, IntegrationError, ObservationBatch, ObservationCursorExpired, ObservationQuery,
    ObservationRecord,
};
use serde_json::{Map, Value, json};
use tokio::sync::Semaphore;
use tokio::task::JoinSet;

use crate::composio::{
    ComposioApi, ComposioTransportError, gmail_message_text, header_values, iso_timestamp, now_ms,
    parse_gmail_message, sha256_hex, transport_to_integration,
};
use crate::composio_provider::{utf16_len, utf16_slice};

const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);
const DAY_MS: i64 = 86_400_000;

pub(crate) fn email_identity(account_id: &str, email: Option<&str>) -> String {
    match email {
        Some(address) if crate::composio::valid_email(address) => address.trim().to_lowercase(),
        _ => account_id.to_string(),
    }
}

#[derive(Debug)]
enum ReadError {
    Http { status: u16, message: String },
    CursorExpired(String),
    Message(String),
}

impl From<ReadError> for IntegrationError {
    fn from(error: ReadError) -> Self {
        match error {
            ReadError::Http { message, .. } => IntegrationError::message(message),
            ReadError::CursorExpired(message) => {
                IntegrationError::ObservationCursorExpired(ObservationCursorExpired(message))
            }
            ReadError::Message(message) => IntegrationError::message(message),
        }
    }
}

fn invalid_response() -> ReadError {
    ReadError::Message("The source response was invalid.".to_string())
}

struct ReadCtx {
    api: Arc<dyn ComposioApi>,
    account_id: String,
    ids: Option<Vec<String>>,
    cursor: Option<String>,
    since_ms: Option<i64>,
    since_raw: Option<String>,
    as_of_ms: i64,
    semaphore: Arc<Semaphore>,
}

fn parse_iso_ms(value: &str) -> Option<i64> {
    let parsed =
        time::OffsetDateTime::parse(value, &time::format_description::well_known::Rfc3339).ok()?;
    Some((parsed.unix_timestamp_nanos() / 1_000_000) as i64)
}

fn iso_from_ms(milliseconds: i64) -> Option<String> {
    let instant =
        time::OffsetDateTime::from_unix_timestamp_nanos(i128::from(milliseconds) * 1_000_000)
            .ok()?;
    Some(iso_timestamp(instant))
}

fn iso_date(milliseconds: i64) -> Option<String> {
    iso_from_ms(milliseconds).map(|text| text[..10].to_string())
}

fn valid_activity_id(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 1024
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

fn valid_page_token(value: &str) -> bool {
    !value.is_empty() && utf16_len(value) <= 2048
}

fn parse_query(
    api: Arc<dyn ComposioApi>,
    account_id: &str,
    query: &ObservationQuery,
) -> Result<ReadCtx, ReadError> {
    let invalid = || ReadError::Message("Invalid observation query.".to_string());
    let ids = match &query.ids {
        None => None,
        Some(ids) => {
            if ids.is_empty() || ids.len() > 10 || !ids.iter().all(|id| valid_activity_id(id)) {
                return Err(invalid());
            }
            Some(ids.clone())
        }
    };
    let cursor = match &query.cursor {
        None => None,
        Some(cursor) => {
            if !valid_page_token(cursor) {
                return Err(invalid());
            }
            Some(cursor.clone())
        }
    };
    let since_ms = match &query.since {
        None => None,
        Some(since) => Some(parse_iso_ms(since).ok_or_else(invalid)?),
    };
    let as_of_ms = match &query.as_of {
        None => now_ms(),
        Some(as_of) => parse_iso_ms(as_of).ok_or_else(invalid)?,
    };
    Ok(ReadCtx {
        api,
        account_id: account_id.to_string(),
        ids,
        cursor,
        since_ms,
        since_raw: query.since.clone(),
        as_of_ms,
        semaphore: Arc::new(Semaphore::new(4)),
    })
}

fn http_error_reason(data: &Value) -> String {
    let error = data.get("error").unwrap_or(data);
    if let Some(text) = error.as_str() {
        return text.to_string();
    }
    let Some(object) = error.as_object() else {
        return String::new();
    };
    ["message", "status", "code"]
        .iter()
        .filter_map(|key| object.get(*key))
        .filter_map(|value| match value {
            Value::String(text) => Some(text.clone()),
            Value::Number(number) => Some(number.to_string()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("; ")
}

impl ReadCtx {
    async fn get(
        &self,
        endpoint: &str,
        parameters: &[(String, Value)],
        limit: usize,
    ) -> Result<Option<Value>, ReadError> {
        let Ok(_permit) = self.semaphore.acquire().await else {
            return Err(ReadError::Message(
                "The source could not be checked.".to_string(),
            ));
        };
        let params: Vec<(String, String, Value)> = parameters
            .iter()
            .map(|(name, value)| ("query".to_string(), name.clone(), value.clone()))
            .collect();
        let operation = self
            .api
            .proxy_execute(&self.account_id, endpoint, "GET", &params);
        let outcome = tokio::time::timeout(REQUEST_TIMEOUT, operation).await;
        let (status, data): (u16, Value) = match outcome {
            Err(_) => {
                return Err(ReadError::Message(
                    "The source request timed out.".to_string(),
                ));
            }
            Ok(Ok(response)) => (response.status, response.data),
            Ok(Err(ComposioTransportError::Api { status, body, .. })) => (status, body),
            Ok(Err(ComposioTransportError::Timeout(_))) => {
                return Err(ReadError::Message(
                    "The source request timed out.".to_string(),
                ));
            }
            Ok(Err(ComposioTransportError::Unavailable(message))) => {
                return Err(ReadError::Message(message));
            }
        };
        if status == 404 || status == 410 {
            return Ok(None);
        }
        if status == 400 && parameters.iter().any(|(name, _)| name == "pageToken") {
            return Err(ReadError::CursorExpired(
                "The source page expired.".to_string(),
            ));
        }
        if status != 200 {
            let reason = http_error_reason(&data);
            let message = if reason.is_empty() {
                format!("The source could not be checked (HTTP {status}).")
            } else {
                format!(
                    "The source could not be checked (HTTP {status}): {}",
                    utf16_slice(&reason, 2000)
                )
            };
            return Err(ReadError::Http { status, message });
        }
        let serialized = serde_json::to_string(&data).unwrap_or_default();
        if utf16_len(&serialized) > limit {
            return Err(ReadError::Message(
                "The source record was too large.".to_string(),
            ));
        }
        Ok(Some(data))
    }
}

fn version_of(value: &Value) -> String {
    sha256_hex(serde_json::to_string(value).unwrap_or_default().as_bytes())
}

fn placeholder_record(id: &str) -> ObservationRecord {
    ObservationRecord {
        id: id.to_string(),
        version: "unknown".to_string(),
        available: false,
        error: Some("unavailable".to_string()),
        url: None,
        data: Map::new(),
    }
}

fn unavailable_record(id: &str) -> ObservationRecord {
    ObservationRecord {
        id: id.to_string(),
        version: "unavailable".to_string(),
        available: false,
        error: None,
        url: None,
        data: Map::new(),
    }
}

type LoadFuture = Pin<Box<dyn Future<Output = Result<ObservationRecord, ReadError>> + Send>>;

/// `recordsFor` (activity.ts): four workers, input order
/// preserved, 429/5xx aborts the whole read, other failures
/// become `unavailable` placeholder records.
async fn run_records<F>(
    ctx: Arc<ReadCtx>,
    values: Vec<String>,
    load: F,
) -> Result<Vec<ObservationRecord>, ReadError>
where
    F: Fn(Arc<ReadCtx>, String) -> LoadFuture + Send + Sync + 'static,
{
    let count = values.len();
    let load = Arc::new(load);
    let results: Arc<Mutex<Vec<Option<ObservationRecord>>>> =
        Arc::new(Mutex::new((0..count).map(|_| None).collect()));
    let fatal: Arc<Mutex<Option<ReadError>>> = Arc::new(Mutex::new(None));
    let next_index = Arc::new(AtomicUsize::new(0));
    let cancelled = Arc::new(AtomicBool::new(false));
    let mut workers = JoinSet::new();
    for _ in 0..count.min(4) {
        let ctx = ctx.clone();
        let load = load.clone();
        let results = results.clone();
        let fatal = fatal.clone();
        let next_index = next_index.clone();
        let cancelled = cancelled.clone();
        let values = values.clone();
        workers.spawn(async move {
            loop {
                if cancelled.load(Ordering::Relaxed) {
                    break;
                }
                let index = next_index.fetch_add(1, Ordering::Relaxed);
                if index >= values.len() {
                    break;
                }
                let deadline = if ctx.ids.is_some() {
                    Duration::from_secs(15)
                } else {
                    Duration::from_secs(5)
                };
                let operation = load(ctx.clone(), values[index].clone());
                let outcome = tokio::time::timeout(deadline, operation).await;
                let record = match outcome {
                    Err(_) => placeholder_record(&values[index]),
                    Ok(Ok(record)) => record,
                    Ok(Err(ReadError::Http { status, message }))
                        if status == 429 || (500..=599).contains(&status) =>
                    {
                        cancelled.store(true, Ordering::Relaxed);
                        let mut slot = fatal.lock().expect("fatal lock");
                        if slot.is_none() {
                            *slot = Some(ReadError::Http { status, message });
                        }
                        break;
                    }
                    Ok(Err(_)) => placeholder_record(&values[index]),
                };
                results.lock().expect("results lock")[index] = Some(record);
            }
        });
    }
    while let Some(outcome) = workers.join_next().await {
        if outcome.is_err() {
            return Err(ReadError::Message(
                "The source could not be checked.".to_string(),
            ));
        }
    }
    if let Some(error) = fatal.lock().expect("fatal lock").take() {
        return Err(error);
    }
    let mut guard = results.lock().expect("results lock");
    let mut records = Vec::with_capacity(count);
    for slot in guard.drain(..) {
        records.push(slot.expect("every record slot filled"));
    }
    Ok(records)
}

fn record(id: &str, version: String, data: Map<String, Value>) -> ObservationRecord {
    ObservationRecord {
        id: id.to_string(),
        version,
        available: true,
        error: None,
        url: None,
        data,
    }
}

// ---- Gmail reader ------------------------------------------------------------------

struct ThreadMessageInfo {
    id: String,
    internal_date: String,
    label_ids: Vec<String>,
}

struct ThreadInfo {
    id: String,
    history_id: Option<String>,
    messages: Vec<ThreadMessageInfo>,
}

fn parse_thread(value: &Value) -> Option<ThreadInfo> {
    let object = value.as_object()?;
    let id = object.get("id")?.as_str()?;
    if !valid_activity_id(id) {
        return None;
    }
    let history_id = match object.get("historyId") {
        None | Some(Value::Null) => None,
        Some(Value::String(text)) => Some(text.clone()),
        Some(_) => return None,
    };
    let raw_messages = object.get("messages")?.as_array()?;
    if raw_messages.is_empty() {
        return None;
    }
    let mut messages = Vec::new();
    for raw in raw_messages {
        let message_obj = raw.as_object()?;
        let message_id = message_obj.get("id")?.as_str()?;
        if !valid_activity_id(message_id) {
            return None;
        }
        let internal_date = message_obj.get("internalDate")?.as_str()?;
        if internal_date.is_empty()
            || internal_date.len() > 16
            || !internal_date.bytes().all(|b| b.is_ascii_digit())
        {
            return None;
        }
        let label_ids = match message_obj.get("labelIds") {
            None | Some(Value::Null) => Vec::new(),
            Some(Value::Array(items)) => {
                if items.len() > 100 {
                    return None;
                }
                items
                    .iter()
                    .map(|item| item.as_str().map(str::to_string))
                    .collect::<Option<Vec<_>>>()?
            }
            Some(_) => return None,
        };
        messages.push(ThreadMessageInfo {
            id: message_id.to_string(),
            internal_date: internal_date.to_string(),
            label_ids,
        });
    }
    Some(ThreadInfo {
        id: id.to_string(),
        history_id,
        messages,
    })
}

fn thread_version(messages: &[ThreadMessageInfo]) -> String {
    let mapped: Vec<Value> = messages
        .iter()
        .map(|message| {
            json!({
                "id": message.id,
                "internalDate": message.internal_date,
                "sent": message.label_ids.iter().any(|label| label == "SENT"),
            })
        })
        .collect();
    version_of(&Value::Array(mapped))
}

async fn load_gmail_message(
    ctx: &ReadCtx,
    message: &ThreadMessageInfo,
    ids_mode: bool,
) -> Result<Value, ReadError> {
    let mut parameters: Vec<(String, Value)> = vec![
        (
            "format".to_string(),
            json!(if ids_mode { "full" } else { "metadata" }),
        ),
        (
            "fields".to_string(),
            json!(if ids_mode {
                "id,internalDate,labelIds,snippet,payload"
            } else {
                "id,internalDate,labelIds,snippet,payload/headers"
            }),
        ),
    ];
    if !ids_mode {
        for header in ["From", "To", "Subject"] {
            parameters.push(("metadataHeaders".to_string(), json!(header)));
        }
    }
    let endpoint = format!(
        "https://gmail.googleapis.com/gmail/v1/users/me/messages/{}",
        message.id
    );
    let raw = ctx
        .get(&endpoint, &parameters, 1_000_000)
        .await?
        .ok_or_else(invalid_response)?;
    let mail = parse_gmail_message(&raw).ok_or_else(invalid_response)?;
    let snippet = match raw.get("snippet") {
        None | Some(Value::Null) => None,
        Some(Value::String(text)) if utf16_len(text) <= 2000 => Some(text.clone()),
        Some(_) => return Err(invalid_response()),
    };
    if mail.id != message.id {
        return Err(ReadError::Message(
            "The source identity changed.".to_string(),
        ));
    }
    let body = if ids_mode {
        gmail_message_text(&mail.payload)
    } else {
        None
    };
    let header = |name: &str| {
        header_values(&mail, name)
            .into_iter()
            .next()
            .map(|value| utf16_slice(&value, 2000))
            .unwrap_or_default()
    };
    let text = body.clone().unwrap_or_else(|| snippet.unwrap_or_default());
    let truncated = !ids_mode || body.is_none() || utf16_len(&text) > 8000;
    let received_at = mail
        .internal_date
        .parse::<i64>()
        .ok()
        .and_then(iso_from_ms)
        .ok_or_else(invalid_response)?;
    let mut out = Map::new();
    out.insert("id".to_string(), Value::String(mail.id.clone()));
    out.insert("from".to_string(), Value::String(header("from")));
    out.insert("to".to_string(), Value::String(header("to")));
    out.insert("subject".to_string(), Value::String(header("subject")));
    out.insert("receivedAt".to_string(), Value::String(received_at));
    out.insert(
        "sent".to_string(),
        Value::Bool(mail.label_ids.iter().any(|label| label == "SENT")),
    );
    out.insert("text".to_string(), Value::String(utf16_slice(&text, 8000)));
    out.insert("truncated".to_string(), Value::Bool(truncated));
    Ok(Value::Object(out))
}

async fn load_gmail_thread(
    ctx: Arc<ReadCtx>,
    thread_id: String,
) -> Result<ObservationRecord, ReadError> {
    let ids_mode = ctx.ids.is_some();
    let base = "https://gmail.googleapis.com/gmail/v1/users/me/threads";
    let raw = ctx
        .get(
            &format!("{base}/{thread_id}"),
            &[
                ("format".to_string(), json!("metadata")),
                (
                    "fields".to_string(),
                    json!("id,historyId,messages(id,internalDate,labelIds)"),
                ),
            ],
            2_000_000,
        )
        .await?;
    let Some(raw) = raw else {
        return Ok(unavailable_record(&thread_id));
    };
    let thread = parse_thread(&raw).ok_or_else(invalid_response)?;
    if thread.id != thread_id {
        return Err(ReadError::Message(
            "The source identity changed.".to_string(),
        ));
    }
    let mut messages: Vec<ThreadMessageInfo> = thread
        .messages
        .into_iter()
        .filter(|message| {
            !message
                .label_ids
                .iter()
                .any(|label| label == "DRAFT" || label == "SPAM" || label == "TRASH")
        })
        .collect();
    messages.sort_by_key(|message| message.internal_date.parse::<i64>().unwrap_or(0));
    let version = thread_version(&messages);
    if messages.is_empty() {
        return Ok(ObservationRecord {
            id: thread_id,
            version,
            available: false,
            error: None,
            url: None,
            data: Map::new(),
        });
    }
    let selected_start = if ids_mode {
        messages.len().saturating_sub(8)
    } else {
        messages.len() - 1
    };
    let mut loaded = Vec::new();
    for message in &messages[selected_start..] {
        loaded.push(load_gmail_message(&ctx, message, ids_mode).await?);
    }
    let latest_raw = ctx
        .get(
            &format!("{base}/{thread_id}"),
            &[
                ("format".to_string(), json!("minimal")),
                ("fields".to_string(), json!("id,historyId")),
            ],
            1_000_000,
        )
        .await?
        .ok_or_else(invalid_response)?;
    let latest = parse_latest(&latest_raw).ok_or_else(invalid_response)?;
    if latest.0 != thread_id || latest.1 != thread.history_id {
        return Err(ReadError::Message(
            "The source changed during its read.".to_string(),
        ));
    }
    let mut data = Map::new();
    data.insert(
        "truncated".to_string(),
        Value::Bool(!ids_mode || messages.len() > 8),
    );
    data.insert("messages".to_string(), Value::Array(loaded));
    let mut out = record(&thread_id, version, data);
    out.url = Some(format!("https://mail.google.com/mail/u/0/#all/{thread_id}"));
    Ok(out)
}

fn parse_latest(value: &Value) -> Option<(String, Option<String>)> {
    let object = value.as_object()?;
    let id = object.get("id")?.as_str()?;
    if !valid_activity_id(id) {
        return None;
    }
    let history_id = match object.get("historyId") {
        None | Some(Value::Null) => None,
        Some(Value::String(text)) => Some(text.clone()),
        Some(_) => return None,
    };
    Some((id.to_string(), history_id))
}

fn parse_id_list(value: &Value, key: &str) -> Option<(Vec<String>, Option<String>)> {
    let object = value.as_object()?;
    let ids = match object.get(key) {
        None => Vec::new(),
        Some(Value::Array(items)) => {
            if items.len() > 20 {
                return None;
            }
            let mut out = Vec::new();
            for item in items {
                let id = item.as_object()?.get("id")?.as_str()?;
                if !valid_activity_id(id) {
                    return None;
                }
                out.push(id.to_string());
            }
            out
        }
        Some(_) => return None,
    };
    let next = match object.get("nextPageToken") {
        None | Some(Value::Null) => None,
        Some(Value::String(text)) if valid_page_token(text) => Some(text.clone()),
        Some(_) => return None,
    };
    Some((ids, next))
}

async fn read_gmail(ctx: Arc<ReadCtx>) -> Result<ObservationBatch, ReadError> {
    let (thread_ids, next_cursor) = if let Some(ids) = &ctx.ids {
        (ids.clone(), None)
    } else {
        let base = "https://gmail.googleapis.com/gmail/v1/users/me/threads";
        let after_seconds = (ctx
            .as_of_ms
            .saturating_sub(30 * DAY_MS)
            .max(ctx.since_ms.unwrap_or(0)))
        .div_euclid(1000);
        let before_seconds = {
            let floored = ctx.as_of_ms.div_euclid(1000);
            if ctx.as_of_ms.rem_euclid(1000) == 0 {
                floored + 1
            } else {
                floored + 2
            }
        };
        let mut parameters: Vec<(String, Value)> = vec![
            (
                "q".to_string(),
                json!(format!(
                    "after:{after_seconds} before:{before_seconds} -in:spam -in:trash"
                )),
            ),
            ("maxResults".to_string(), json!(20)),
            ("fields".to_string(), json!("threads/id,nextPageToken")),
        ];
        if let Some(cursor) = &ctx.cursor {
            parameters.push(("pageToken".to_string(), json!(cursor)));
        }
        let raw = ctx
            .get(base, &parameters, 1_000_000)
            .await?
            .ok_or_else(invalid_response)?;
        parse_id_list(&raw, "threads").ok_or_else(invalid_response)?
    };
    let records = run_records(ctx, thread_ids, |thread_ctx, thread_id| {
        Box::pin(load_gmail_thread(thread_ctx, thread_id))
    })
    .await?;
    Ok(ObservationBatch {
        records,
        next_cursor,
    })
}

pub struct GmailActivityReader {
    api: Arc<dyn ComposioApi>,
}

impl GmailActivityReader {
    pub fn new(api: Arc<dyn ComposioApi>) -> Self {
        Self { api }
    }
}

#[async_trait::async_trait]
impl ActivityReader for GmailActivityReader {
    async fn read(
        &self,
        account_id: &str,
        query: &ObservationQuery,
    ) -> Result<ObservationBatch, IntegrationError> {
        let ctx = parse_query(self.api.clone(), account_id, query)?;
        read_gmail(Arc::new(ctx)).await.map_err(Into::into)
    }

    fn identity(&self, account_id: &str, email: Option<&str>) -> String {
        email_identity(account_id, email)
    }
}

// ---- Calendar reader -------------------------------------------------------------

fn optional_string(
    object: &Map<String, Value>,
    key: &str,
    out: &mut Map<String, Value>,
    max_utf16: usize,
) -> Option<()> {
    match object.get(key) {
        None => Some(()),
        Some(Value::String(text)) if utf16_len(text) <= max_utf16 => {
            out.insert(key.to_string(), Value::String(text.clone()));
            Some(())
        }
        Some(_) => None,
    }
}

fn optional_event_time(
    object: &Map<String, Value>,
    key: &str,
    out: &mut Map<String, Value>,
) -> Option<()> {
    match object.get(key) {
        None => Some(()),
        Some(Value::Object(inner)) => {
            let mut parsed = Map::new();
            for field in ["dateTime", "date", "timeZone"] {
                match inner.get(field) {
                    None => {}
                    Some(Value::String(text)) => {
                        parsed.insert(field.to_string(), Value::String(text.clone()));
                    }
                    Some(_) => return None,
                }
            }
            out.insert(key.to_string(), Value::Object(parsed));
            Some(())
        }
        Some(_) => None,
    }
}

/// The calendar `event` schema (activity.ts): known fields
/// only, unknown keys stripped.
fn parse_event(value: &Value) -> Option<Map<String, Value>> {
    let object = value.as_object()?;
    let mut out = Map::new();
    let id = object.get("id")?.as_str()?;
    if !valid_activity_id(id) {
        return None;
    }
    out.insert("id".to_string(), Value::String(id.to_string()));
    optional_string(object, "etag", &mut out, 500)?;
    let status = object.get("status")?.as_str()?;
    if utf16_len(status) > 50 {
        return None;
    }
    out.insert("status".to_string(), Value::String(status.to_string()));
    optional_string(object, "summary", &mut out, 2000)?;
    optional_string(object, "description", &mut out, 16000)?;
    optional_string(object, "location", &mut out, 2000)?;
    optional_string(object, "updated", &mut out, 100)?;
    optional_event_time(object, "start", &mut out)?;
    optional_event_time(object, "end", &mut out)?;
    match object.get("organizer") {
        None => {}
        Some(Value::Object(inner)) => {
            let mut organizer = Map::new();
            optional_string(inner, "email", &mut organizer, 500)?;
            match inner.get("self") {
                None => {}
                Some(Value::Bool(flag)) => {
                    organizer.insert("self".to_string(), Value::Bool(*flag));
                }
                Some(_) => return None,
            }
            out.insert("organizer".to_string(), Value::Object(organizer));
        }
        Some(_) => return None,
    }
    match object.get("attendees") {
        None => {}
        Some(Value::Array(items)) => {
            let mut attendees = Vec::new();
            for item in items {
                let inner = item.as_object()?;
                let mut attendee = Map::new();
                optional_string(inner, "email", &mut attendee, 500)?;
                match inner.get("self") {
                    None => {}
                    Some(Value::Bool(flag)) => {
                        attendee.insert("self".to_string(), Value::Bool(*flag));
                    }
                    Some(_) => return None,
                }
                optional_string(inner, "responseStatus", &mut attendee, 50)?;
                attendees.push(Value::Object(attendee));
            }
            out.insert("attendees".to_string(), Value::Array(attendees));
        }
        Some(_) => return None,
    }
    Some(out)
}

async fn read_calendar(ctx: Arc<ReadCtx>) -> Result<ObservationBatch, ReadError> {
    let base = "https://www.googleapis.com/calendar/v3/calendars/primary/events";
    let (event_ids, next_cursor, items) = if let Some(ids) = &ctx.ids {
        (ids.clone(), None, HashMap::new())
    } else {
        let day_ms = ctx.as_of_ms.div_euclid(DAY_MS) * DAY_MS;
        let time_min = iso_from_ms(day_ms - DAY_MS).ok_or_else(invalid_response)?;
        let time_max = iso_from_ms(day_ms + 31 * DAY_MS).ok_or_else(invalid_response)?;
        let mut parameters: Vec<(String, Value)> = vec![
            ("timeMin".to_string(), json!(time_min)),
            ("timeMax".to_string(), json!(time_max)),
            ("singleEvents".to_string(), json!("true")),
            ("showDeleted".to_string(), json!("true")),
            ("maxResults".to_string(), json!(20)),
            ("orderBy".to_string(), json!("startTime")),
        ];
        if let (Some(since_raw), Some(since_ms)) = (&ctx.since_raw, ctx.since_ms)
            && iso_date(since_ms).as_deref() == iso_date(ctx.as_of_ms).as_deref()
        {
            let _ = since_raw;
            parameters.push(("updatedMin".to_string(), json!(since_raw)));
        }
        if let Some(cursor) = &ctx.cursor {
            parameters.push(("pageToken".to_string(), json!(cursor)));
        }
        let raw = ctx
            .get(base, &parameters, 1_000_000)
            .await?
            .ok_or_else(invalid_response)?;
        let object = raw.as_object().ok_or_else(invalid_response)?;
        let raw_items: Vec<Value> = match object.get("items") {
            None => Vec::new(),
            Some(Value::Array(items)) => {
                if items.len() > 20 {
                    return Err(invalid_response());
                }
                items.clone()
            }
            Some(_) => return Err(invalid_response()),
        };
        let next_cursor = match object.get("nextPageToken") {
            None | Some(Value::Null) => None,
            Some(Value::String(text)) if valid_page_token(text) => Some(text.clone()),
            Some(_) => return Err(invalid_response()),
        };
        let mut ids = Vec::new();
        let mut items = HashMap::new();
        for item in &raw_items {
            let id = item
                .as_object()
                .and_then(|entry| entry.get("id"))
                .and_then(Value::as_str)
                .filter(|id| valid_activity_id(id))
                .ok_or_else(invalid_response)?;
            ids.push(id.to_string());
            items.insert(id.to_string(), item.clone());
        }
        (ids, next_cursor, items)
    };
    let items = Arc::new(items);
    let records = run_records(ctx, event_ids, move |event_ctx, event_id| {
        let items = items.clone();
        let base = base.to_string();
        Box::pin(async move {
            let ids_mode = event_ctx.ids.is_some();
            let value = if ids_mode {
                event_ctx
                    .get(&format!("{base}/{event_id}"), &[], 1_000_000)
                    .await?
            } else {
                items.get(&event_id).cloned()
            };
            let Some(value) = value else {
                return Ok(unavailable_record(&event_id));
            };
            let item = parse_event(&value).ok_or_else(invalid_response)?;
            let id = item
                .get("id")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string();
            if id != event_id {
                return Err(ReadError::Message(
                    "The source identity changed.".to_string(),
                ));
            }
            let version = version_of(&Value::Object(item.clone()));
            Ok(record(&event_id, version, item))
        })
    })
    .await?;
    Ok(ObservationBatch {
        records,
        next_cursor,
    })
}

async fn calendar_change_token(
    api: &dyn ComposioApi,
    account_id: &str,
) -> Result<String, IntegrationError> {
    let parameters = [
        ("query".to_string(), "fields".to_string(), json!("etag")),
        ("query".to_string(), "maxResults".to_string(), json!(1)),
    ];
    let response = api
        .proxy_execute(
            account_id,
            "https://www.googleapis.com/calendar/v3/calendars/primary/events",
            "GET",
            &parameters,
        )
        .await
        .map_err(transport_to_integration)?;
    if response.status != 200 {
        return Err(IntegrationError::message("The source change check failed."));
    }
    let failed = || IntegrationError::message("The source change check failed.");
    let etag = response
        .data
        .get("etag")
        .and_then(Value::as_str)
        .filter(|text| !text.is_empty() && utf16_len(text) <= 1024)
        .ok_or_else(failed)?;
    let today = iso_date(now_ms()).ok_or_else(failed)?;
    Ok(version_of(&json!([etag, today])))
}

pub struct CalendarActivityReader {
    api: Arc<dyn ComposioApi>,
}

impl CalendarActivityReader {
    pub fn new(api: Arc<dyn ComposioApi>) -> Self {
        Self { api }
    }
}

#[async_trait::async_trait]
impl ActivityReader for CalendarActivityReader {
    async fn read(
        &self,
        account_id: &str,
        query: &ObservationQuery,
    ) -> Result<ObservationBatch, IntegrationError> {
        let ctx = parse_query(self.api.clone(), account_id, query)?;
        read_calendar(Arc::new(ctx)).await.map_err(Into::into)
    }

    async fn change_token(&self, account_id: &str) -> Result<String, IntegrationError> {
        calendar_change_token(self.api.as_ref(), account_id).await
    }

    fn identity(&self, account_id: &str, email: Option<&str>) -> String {
        email_identity(account_id, email)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::composio::ProxyExecuteResponse;
    use std::collections::VecDeque;
    use std::sync::Mutex as StdMutex;

    type TransportResult<T> = Result<T, ComposioTransportError>;

    #[derive(Default)]
    struct FakeProxyApi {
        queue: StdMutex<VecDeque<TransportResult<ProxyExecuteResponse>>>,
        calls: StdMutex<Vec<String>>,
    }

    impl FakeProxyApi {
        fn push(&self, status: u16, data: Value) {
            self.queue
                .lock()
                .expect("queue lock")
                .push_back(Ok(ProxyExecuteResponse { status, data }));
        }
        fn calls(&self) -> Vec<String> {
            self.calls.lock().expect("calls lock").clone()
        }
    }

    #[async_trait::async_trait]
    impl ComposioApi for FakeProxyApi {
        async fn toolkits_list(&self, _cursor: Option<&str>) -> TransportResult<Value> {
            Err(ComposioTransportError::Unavailable("unused".to_string()))
        }
        async fn connected_account_retrieve(&self, _id: &str) -> TransportResult<Value> {
            Err(ComposioTransportError::Unavailable("unused".to_string()))
        }
        async fn connected_account_delete(&self, _id: &str) -> TransportResult<()> {
            Err(ComposioTransportError::Unavailable("unused".to_string()))
        }
        async fn session_create(&self, _user_id: &str, _body: Value) -> TransportResult<Value> {
            Err(ComposioTransportError::Unavailable("unused".to_string()))
        }
        async fn session_delete(&self, _id: &str) -> TransportResult<()> {
            Err(ComposioTransportError::Unavailable("unused".to_string()))
        }
        async fn session_search(&self, _id: &str, _body: Value) -> TransportResult<Value> {
            Err(ComposioTransportError::Unavailable("unused".to_string()))
        }
        async fn session_execute(
            &self,
            _id: &str,
            _slug: &str,
            _arguments: Value,
            _account: Option<&str>,
        ) -> TransportResult<Value> {
            Err(ComposioTransportError::Unavailable("unused".to_string()))
        }
        async fn session_execute_meta(
            &self,
            _id: &str,
            _slug: &str,
            _arguments: Value,
        ) -> TransportResult<Value> {
            Err(ComposioTransportError::Unavailable("unused".to_string()))
        }
        async fn proxy_execute(
            &self,
            _account_id: &str,
            endpoint: &str,
            _method: &str,
            parameters: &[(String, String, Value)],
        ) -> TransportResult<ProxyExecuteResponse> {
            let params: Vec<String> = parameters
                .iter()
                .map(|(_, name, value)| format!("{name}={value}"))
                .collect();
            self.calls
                .lock()
                .expect("calls lock")
                .push(format!("{endpoint}?{}", params.join("&")));
            self.queue
                .lock()
                .expect("queue lock")
                .pop_front()
                .unwrap_or_else(|| {
                    Err(ComposioTransportError::Unavailable(
                        "not scripted".to_string(),
                    ))
                })
        }
    }

    fn reader(api: Arc<FakeProxyApi>) -> GmailActivityReader {
        GmailActivityReader::new(api)
    }

    fn calendar(api: Arc<FakeProxyApi>) -> CalendarActivityReader {
        CalendarActivityReader::new(api)
    }

    fn id_query(ids: &[&str]) -> ObservationQuery {
        ObservationQuery {
            ids: Some(ids.iter().map(|id| (*id).to_string()).collect()),
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn gmail_ids_reads_full_message_body() {
        let api = Arc::new(FakeProxyApi::default());
        api.push(
            200,
            json!({
                "id": "t1",
                "historyId": "h1",
                "messages": [{"id": "m1", "internalDate": "1700000000000", "labelIds": ["INBOX"]}]
            }),
        );
        api.push(
            200,
            json!({
                "id": "m1",
                "internalDate": "1700000000000",
                "labelIds": ["INBOX"],
                "payload": {"mimeType": "text/plain", "body": {"data": "aGVsbG8gYm9keQ"}}
            }),
        );
        api.push(200, json!({ "id": "t1", "historyId": "h1" }));
        let batch = reader(api)
            .read("acct-1", &id_query(&["t1"]))
            .await
            .expect("gmail read succeeds");
        assert_eq!(batch.records.len(), 1);
        let record = &batch.records[0];
        assert!(record.available);
        assert_eq!(record.version.len(), 64);
        assert_eq!(
            record.url.as_deref(),
            Some("https://mail.google.com/mail/u/0/#all/t1")
        );
        assert_eq!(record.data["truncated"], false);
        let messages = record.data["messages"].as_array().expect("messages");
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0]["text"], "hello body");
        assert_eq!(messages[0]["truncated"], false);
        assert_eq!(messages[0]["receivedAt"], "2023-11-14T22:13:20.000Z");
        assert!(batch.next_cursor.is_none());
    }

    #[tokio::test]
    async fn gmail_thread_404_is_unavailable_record() {
        let api = Arc::new(FakeProxyApi::default());
        api.push(404, json!({ "error": "not found" }));
        let batch = reader(api)
            .read("acct-1", &id_query(&["tX"]))
            .await
            .expect("read succeeds");
        let record = &batch.records[0];
        assert_eq!(record.version, "unavailable");
        assert!(!record.available);
        assert_eq!(record.error, None);
    }

    #[tokio::test]
    async fn gmail_message_failure_becomes_placeholder() {
        let api = Arc::new(FakeProxyApi::default());
        api.push(
            200,
            json!({
                "id": "t1",
                "historyId": "h1",
                "messages": [{"id": "m1", "internalDate": "1700000000000", "labelIds": []}]
            }),
        );
        api.push(400, json!({ "error": {"message": "bad request"} }));
        let batch = reader(api)
            .read("acct-1", &id_query(&["t1"]))
            .await
            .expect("read succeeds");
        let record = &batch.records[0];
        assert_eq!(record.version, "unknown");
        assert_eq!(record.error.as_deref(), Some("unavailable"));
        assert!(!record.available);
    }

    #[tokio::test]
    async fn gmail_rate_limit_fails_whole_read() {
        let api = Arc::new(FakeProxyApi::default());
        api.push(429, json!({ "error": {"message": "slow down"} }));
        let error = reader(api)
            .read("acct-1", &id_query(&["t1"]))
            .await
            .expect_err("must fail");
        assert!(
            error.to_string().contains("HTTP 429"),
            "unexpected: {error}"
        );
    }

    #[tokio::test]
    async fn gmail_invalid_ids_rejected() {
        let api = Arc::new(FakeProxyApi::default());
        let error = reader(api)
            .read("acct-1", &id_query(&["bad id!"]))
            .await
            .expect_err("must fail");
        assert!(error.to_string().contains("Invalid observation query"));
    }

    #[tokio::test]
    async fn calendar_list_strips_unknown_fields_and_pages() {
        let api = Arc::new(FakeProxyApi::default());
        api.push(
            200,
            json!({
                "items": [{
                    "id": "e1",
                    "status": "confirmed",
                    "summary": "Meet",
                    "mystery": "x",
                    "start": {"dateTime": "2026-01-15T13:00:00Z", "extra": 1},
                    "attendees": [{"email": "a@b.co", "responseStatus": "accepted", "junk": true}]
                }],
                "nextPageToken": "tok2"
            }),
        );
        let query = ObservationQuery {
            as_of: Some("2026-01-15T12:00:00.000Z".to_string()),
            ..Default::default()
        };
        let batch = calendar(api.clone())
            .read("acct-1", &query)
            .await
            .expect("calendar read succeeds");
        assert_eq!(batch.next_cursor.as_deref(), Some("tok2"));
        let record = &batch.records[0];
        assert!(record.available);
        assert_eq!(record.data["summary"], "Meet");
        assert!(record.data.get("mystery").is_none());
        assert!(record.data["start"].get("extra").is_none());
        assert!(record.data["attendees"][0].get("junk").is_none());
        let calls = api.calls();
        assert_eq!(calls.len(), 1);
        assert!(
            calls[0].contains("orderBy=\"startTime\""),
            "call: {}",
            calls[0]
        );
        assert!(
            calls[0].contains("timeMin=\"2026-01-14T00:00:00.000Z\""),
            "call: {}",
            calls[0]
        );
    }

    #[tokio::test]
    async fn calendar_page_token_400_expires_cursor() {
        let api = Arc::new(FakeProxyApi::default());
        api.push(400, json!({ "error": "bad token" }));
        let query = ObservationQuery {
            cursor: Some("tok".to_string()),
            ..Default::default()
        };
        let error = calendar(api)
            .read("acct-1", &query)
            .await
            .expect_err("must fail");
        assert!(
            matches!(error, IntegrationError::ObservationCursorExpired(_)),
            "unexpected: {error}"
        );
    }

    #[tokio::test]
    async fn calendar_change_token_and_failure() {
        let api = Arc::new(FakeProxyApi::default());
        api.push(200, json!({ "etag": "xyz" }));
        api.push(500, json!({ "error": "boom" }));
        let reader = calendar(api);
        let token = reader.change_token("acct-1").await.expect("token");
        assert_eq!(token.len(), 64);
        let error = reader.change_token("acct-1").await.expect_err("must fail");
        assert!(error.to_string().contains("change check failed"));
    }

    #[test]
    fn email_identity_cases() {
        let api = Arc::new(FakeProxyApi::default());
        let reader = reader(api);
        assert_eq!(
            reader.identity("acct-9", Some("ADA@Example.com")),
            "ada@example.com"
        );
        assert_eq!(reader.identity("acct-9", Some("not an email")), "acct-9");
        assert_eq!(reader.identity("acct-9", None), "acct-9");
        assert_eq!(reader.identity("acct-9", Some("")), "acct-9");
    }
}
