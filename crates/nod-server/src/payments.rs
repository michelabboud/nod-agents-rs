//! Payment requests (ports of `src/server/payments.ts`,
//! `src/server/vault-use.ts` via [`crate::vault_use`], and the
//! security-code classifier from `src/shared/verification-code.ts`).
//!
//! A payment is an out-of-band owner confirmation: `request` stores a
//! pending snapshot row (origin, amount, card + card version, field
//! selectors, destinations) and returns a `/payments/{id}` link; the
//! owner then submits the card security code over HTTP or chat.
//! Entry is exactly-once through the consumed claim plus the
//! one-shot vault-use row — payments never create approval rows.
//!
//! The browser page/fill/present/resume halves are injected ports;
//! production wiring uses the adapters at the bottom of this
//! module over the Slice 8 `Computer` port and
//! `resume_turn_on_conn` (upstream `composition.ts` wiring).

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::OnceLock;

use async_trait::async_trait;
use axum::{
    Json, Router,
    extract::{Path, State},
    http::{HeaderValue, StatusCode},
    response::{IntoResponse, Response},
    routing::get,
};
use serde_json::{Value, json};
use sqlx::{PgPool, Row};
use uuid::Uuid;

use nod_ports::computer::{CardDetails, CardEntry, CardFields, Computer};
use tokio_util::sync::CancellationToken;

use crate::vault::{self, CheckedKeyStore, PaymentCardInfo};
use crate::vault_use::{
    ActivityRecord, Tx, VaultUse, VaultUseError, VaultUseOperation, VaultUses, chain_task_title,
    lock_key, record_activity,
};
use crate::{ApiError, AppState};

// ---------------------------------------------------------------------------
// Currency data (Intl 'en' maximumFractionDigits + money pattern,
// vendored from Node's ICU data as assets/currencies.json:
// code -> [fractionDigits, prefix, suffix]).
// ---------------------------------------------------------------------------

fn currencies() -> &'static HashMap<String, (u8, String, String)> {
    static MAP: OnceLock<HashMap<String, (u8, String, String)>> = OnceLock::new();
    MAP.get_or_init(|| {
        let raw: Value = serde_json::from_str(include_str!("../assets/currencies.json"))
            .expect("currency asset");
        let mut map = HashMap::new();
        if let Some(object) = raw.as_object() {
            for (code, entry) in object {
                if let Some(cells) = entry.as_array()
                    && cells.len() == 3
                {
                    map.insert(
                        code.clone(),
                        (
                            cells[0].as_u64().unwrap_or(0) as u8,
                            cells[1].as_str().unwrap_or_default().to_string(),
                            cells[2].as_str().unwrap_or_default().to_string(),
                        ),
                    );
                }
            }
        }
        map
    })
}

#[derive(Debug)]
pub struct PaymentError(pub String);

impl std::fmt::Display for PaymentError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl std::error::Error for PaymentError {}

fn payment_error(message: &str) -> PaymentError {
    PaymentError(message.to_string())
}

pub fn currency_digits(currency: &str) -> Result<u8, PaymentError> {
    currencies()
        .get(currency)
        .map(|(digits, _, _)| *digits)
        .ok_or_else(|| payment_error("Use a three-letter currency code, such as EUR."))
}

/// Intl 'en' currency formatting for a minor-unit amount.
pub fn format_amount(minor: i64, currency: &str) -> String {
    let Some(&(places, ref prefix, ref suffix)) = currencies().get(currency) else {
        return minor.to_string();
    };
    format_minor(minor, places, prefix, suffix)
}

fn format_minor(minor: i64, places: u8, prefix: &str, suffix: &str) -> String {
    let divisor = 10i64.pow(places as u32);
    let whole = minor / divisor;
    let fraction = minor % divisor;
    let grouped = group_thousands(whole);
    if places == 0 {
        format!("{prefix}{grouped}{suffix}")
    } else {
        format!(
            "{prefix}{grouped}.{fraction:0width$}{suffix}",
            width = places as usize
        )
    }
}

fn group_thousands(value: i64) -> String {
    let negative = value < 0;
    let digits = value.unsigned_abs().to_string();
    let bytes = digits.as_bytes();
    let mut out = String::new();
    for (index, byte) in bytes.iter().enumerate() {
        if index > 0 && (bytes.len() - index).is_multiple_of(3) {
            out.push(',');
        }
        out.push(*byte as char);
    }
    if negative { format!("-{out}") } else { out }
}

fn site_of(origin: &str) -> String {
    let rest = origin.split_once("://").map_or(origin, |(_, after)| after);
    rest.split(['/', '?', '#'])
        .next()
        .unwrap_or_default()
        .to_string()
}

fn card_name(card: &PaymentCardInfo) -> String {
    format!("{} ••{}", card.brand, card.last4)
}

// ---------------------------------------------------------------------------
// Input validation (payments.ts zod schema, strict)
// ---------------------------------------------------------------------------

#[derive(Debug)]
pub struct ParsedPaymentInput {
    pub amount: String,
    pub currency: String,
    pub card_hint: Option<String>,
    pub submit_selector: Option<String>,
    pub fields: Value,
}

fn is_digits(text: &str) -> bool {
    !text.is_empty() && text.bytes().all(|b| b.is_ascii_digit())
}

/// `^\d{1,9}(\.\d{1,3})?$`
fn valid_amount(text: &str) -> bool {
    let (whole, fraction) = match text.split_once('.') {
        Some((whole, fraction)) => (whole, Some(fraction)),
        None => (text, None),
    };
    let whole_ok = (1..=9).contains(&whole.len()) && is_digits(whole);
    let fraction_ok = fraction.is_none_or(|f| (1..=3).contains(&f.len()) && is_digits(f));
    whole_ok && fraction_ok && text.matches('.').count() <= 1
}

fn valid_currency_code(text: &str) -> bool {
    text.len() == 3 && text.bytes().all(|b| b.is_ascii_alphabetic())
}

fn selector_ok(text: &str) -> bool {
    let len = text.chars().count();
    (1..=500).contains(&len)
}

/// BCP-47-ish canonical locale check (payments.ts uses
/// Intl.getCanonicalLocales; no ICU in Rust — a conservative
/// structural check stands in until a locale crate is justified).
fn locale_ok(text: &str) -> bool {
    if text.is_empty() || text.chars().count() > 35 {
        return false;
    }
    let mut parts = text.split('-');
    let Some(language) = parts.next() else {
        return false;
    };
    if !(2..=3).contains(&language.len()) || !language.bytes().all(|b| b.is_ascii_alphabetic()) {
        return false;
    }
    parts.all(|part| {
        (1..=8).contains(&part.len())
            && part.bytes().all(|b| b.is_ascii_alphanumeric())
            && !part.starts_with('-')
    }) && text.split('-').all(|part| !part.is_empty())
}

fn expiry_field_ok(value: &Value) -> bool {
    match value {
        Value::String(text) => selector_ok(text),
        Value::Object(object) => {
            let keys_ok = object
                .keys()
                .all(|k| matches!(k.as_str(), "selector" | "format" | "locale"));
            let selector = object
                .get("selector")
                .and_then(|v| v.as_str())
                .is_some_and(selector_ok);
            let format = object
                .get("format")
                .and_then(|v| v.as_str())
                .is_some_and(|f| (1..=100).contains(&f.chars().count()));
            let locale = object
                .get("locale")
                .is_none_or(|v| v.as_str().is_some_and(locale_ok));
            keys_ok && selector && format && locale
        }
        _ => false,
    }
}

fn invalid_input() -> PaymentError {
    // Upstream surfaces a zod parse error to the tool caller; the
    // exact issue text is not part of the route contract.
    payment_error("Invalid payment request.")
}

pub fn parse_payment_input(raw: &Value) -> Result<ParsedPaymentInput, PaymentError> {
    let Some(object) = raw.as_object() else {
        return Err(invalid_input());
    };
    if !object.keys().all(|k| {
        matches!(
            k.as_str(),
            "amount" | "currency" | "card" | "submitSelector" | "fields"
        )
    }) {
        return Err(invalid_input());
    }
    let amount = object
        .get("amount")
        .and_then(|v| v.as_str())
        .filter(|text| valid_amount(text))
        .ok_or_else(invalid_input)?
        .to_string();
    let currency = object
        .get("currency")
        .and_then(|v| v.as_str())
        .filter(|text| valid_currency_code(text))
        .ok_or_else(invalid_input)?
        .to_string();
    let card_hint = match object.get("card") {
        None | Some(Value::Null) => None,
        Some(Value::String(text)) => {
            let trimmed = text.trim();
            if trimmed.chars().count() > 100 {
                return Err(invalid_input());
            }
            if trimmed.is_empty() {
                None
            } else {
                Some(trimmed.to_string())
            }
        }
        _ => return Err(invalid_input()),
    };
    let submit_selector = match object.get("submitSelector") {
        None | Some(Value::Null) => None,
        Some(Value::String(text)) if selector_ok(text) => Some(text.clone()),
        _ => return Err(invalid_input()),
    };
    let fields = object.get("fields").ok_or_else(invalid_input)?;
    let Some(field_object) = fields.as_object() else {
        return Err(invalid_input());
    };
    if !field_object.keys().all(|k| {
        matches!(
            k.as_str(),
            "number" | "expiry" | "expiryMonth" | "expiryYear" | "securityCode" | "name"
        )
    }) {
        return Err(invalid_input());
    }
    let number_ok = field_object
        .get("number")
        .and_then(|v| v.as_str())
        .is_some_and(selector_ok);
    if !number_ok {
        return Err(invalid_input());
    }
    for key in ["expiry", "expiryMonth", "expiryYear"] {
        if let Some(value) = field_object.get(key)
            && !expiry_field_ok(value)
        {
            return Err(invalid_input());
        }
    }
    for key in ["securityCode", "name"] {
        if let Some(value) = field_object.get(key)
            && !value.as_str().is_some_and(selector_ok)
        {
            return Err(invalid_input());
        }
    }
    let has_expiry = field_object.contains_key("expiry");
    let has_month_year =
        field_object.contains_key("expiryMonth") && field_object.contains_key("expiryYear");
    if !has_expiry && !has_month_year {
        return Err(payment_error(
            "Pass the expiry field, or the month and year fields.",
        ));
    }
    Ok(ParsedPaymentInput {
        amount,
        currency,
        card_hint,
        submit_selector,
        fields: fields.clone(),
    })
}

// ---------------------------------------------------------------------------
// Security-code reply classification (shared/verification-code.ts)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq)]
pub enum VerificationReply {
    Code(String),
    Wrapped,
    Invalid,
    Ordinary,
}

fn is_zs_or_tab(c: char) -> bool {
    c == '\t' || (c.is_whitespace() && !matches!(c, '\n' | '\r' | '\x0b' | '\x0c'))
}

fn is_letter_or_number(c: char) -> bool {
    c.is_alphanumeric()
}

/// Number matches of `\+?\d+(?:[Zs\t]+\d+)*` with the upstream
/// filter: leading '+' or >=3 digits, and (ends the string or the
/// preceding char is not a letter/number).
fn code_number_matches(value: &[char]) -> Vec<(usize, usize)> {
    let len = value.len();
    let mut matches = Vec::new();
    let mut i = 0;
    while i < len {
        let start = i;
        let mut pos = i;
        if value[pos] == '+' {
            pos += 1;
        }
        if pos >= len || !value[pos].is_ascii_digit() {
            i += 1;
            continue;
        }
        while pos < len && value[pos].is_ascii_digit() {
            pos += 1;
        }
        loop {
            let mut probe = pos;
            while probe < len && is_zs_or_tab(value[probe]) {
                probe += 1;
            }
            if probe > pos && probe < len && value[probe].is_ascii_digit() {
                pos = probe;
                while pos < len && value[pos].is_ascii_digit() {
                    pos += 1;
                }
            } else {
                break;
            }
        }
        let text: String = value[start..pos].iter().collect();
        let digits: usize = text.chars().filter(|c| c.is_ascii_digit()).count();
        let preceding_ok = pos == len || start == 0 || !is_letter_or_number(value[start - 1]);
        if (value[start] == '+' || digits >= 3) && preceding_ok {
            matches.push((start, pos));
        }
        i = pos.max(start + 1);
    }
    matches
}

pub fn classify_verification_reply(text: &str) -> VerificationReply {
    let mut value = text.trim().to_string();
    if value.ends_with('.') || value.ends_with('!') {
        value.pop();
    }
    let value = value.trim_end().to_string();
    let chars: Vec<char> = value.chars().collect();
    let matches = code_number_matches(&chars);
    if matches.is_empty() {
        return VerificationReply::Ordinary;
    }
    let (start, end) = matches[0];
    let code: String = chars[start..end]
        .iter()
        .filter(|c| !is_zs_or_tab(**c))
        .collect();
    let code_ok = (4..=8).contains(&code.len()) && code.bytes().all(|b| b.is_ascii_digit());
    if matches.len() != 1 || end != chars.len() || !code_ok {
        return VerificationReply::Invalid;
    }
    if chars[..start].iter().any(|c| is_letter_or_number(*c)) {
        VerificationReply::Wrapped
    } else {
        VerificationReply::Code(code)
    }
}

/// Bare 3-4 digit code, or a uniquely labeled one
/// (`security code is: 123`, `cvv 1234`, ...).
pub fn security_code_in(text: &str) -> Option<String> {
    let trimmed = text.trim();
    let bare_candidate = trimmed.strip_suffix(['.', '!']).unwrap_or(trimmed).trim();
    if (3..=4).contains(&bare_candidate.len()) && is_digits(bare_candidate) {
        return Some(bare_candidate.to_string());
    }
    let lower: Vec<char> = text.chars().collect();
    let lower_text: String = lower.iter().collect::<String>().to_lowercase();
    let lower_chars: Vec<char> = lower_text.chars().collect();
    let mut labeled = Vec::new();
    for keyword in ["security code", "security  code", "cvv", "cvc"] {
        let keyword_chars: Vec<char> = keyword.chars().collect();
        let mut from = 0;
        while from + keyword_chars.len() <= lower_chars.len() {
            let found = lower_chars[from..]
                .windows(keyword_chars.len())
                .position(|window| window == keyword_chars.as_slice())
                .map(|index| from + index);
            let Some(start) = found else { break };
            let before_ok = start == 0
                || !(lower_chars[start - 1].is_ascii_alphanumeric()
                    || lower_chars[start - 1] == '_');
            let mut pos = start + keyword_chars.len();
            // Optional "is" after whitespace; \s+ allows any run.
            let mut probe = pos;
            while probe < lower_chars.len() && lower_chars[probe].is_whitespace() {
                probe += 1;
            }
            if probe > pos
                && lower_chars.get(probe) == Some(&'i')
                && lower_chars.get(probe + 1) == Some(&'s')
                && !lower_chars
                    .get(probe + 2)
                    .is_some_and(|c| c.is_ascii_alphanumeric())
            {
                pos = probe + 2;
                probe = pos;
                while probe < lower_chars.len() && lower_chars[probe].is_whitespace() {
                    probe += 1;
                }
            }
            // Separator: \s*[:=]\s* or \s+
            let after_sep = if probe < lower_chars.len()
                && (lower_chars[probe] == ':' || lower_chars[probe] == '=')
            {
                let mut p = probe + 1;
                while p < lower_chars.len() && lower_chars[p].is_whitespace() {
                    p += 1;
                }
                Some(p)
            } else if probe > pos {
                Some(probe)
            } else {
                None
            };
            if before_ok && let Some(mut p) = after_sep {
                let digit_start = p;
                while p < lower_chars.len() && lower_chars[p].is_ascii_digit() {
                    p += 1;
                }
                let digits = &lower_chars[digit_start..p];
                let followed_by_digit = p < lower_chars.len() && lower_chars[p].is_ascii_digit();
                if (3..=4).contains(&digits.len()) && !followed_by_digit {
                    labeled.push(digits.iter().collect::<String>());
                }
                from = digit_start.max(start + 1);
                continue;
            }
            from = start + 1;
        }
    }
    if labeled.len() == 1 {
        labeled.into_iter().next()
    } else {
        None
    }
}

// ---------------------------------------------------------------------------
// Injected ports (composition.ts wiring)
// ---------------------------------------------------------------------------

/// Browser-action failure carrying the upstream browser error code.
#[derive(Debug)]
pub struct FillFailure {
    pub browser_code: Option<String>,
}

impl std::fmt::Display for FillFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.browser_code {
            Some(code) => write!(f, "{code}"),
            None => write!(f, "fill failed"),
        }
    }
}

impl std::error::Error for FillFailure {}

/// User-facing text for a browser error code (shared/browser-errors.ts).
pub fn browser_error_message(code: &str) -> Option<&'static str> {
    Some(match code {
        "browser_click_intercepted" => {
            "The click was not performed because another element covers the target. Inspect the page again and dismiss the covering dialog or choose another visible control before retrying."
        }
        "browser_navigation_failed" => {
            "The website did not load successfully. Open another public page or retry navigation later; taking screenshots cannot recover a failed page."
        }
        "browser_action_failed" => {
            "The page did not accept that browser action. Take a fresh snapshot and use a current control."
        }
        "browser_dialog_open" => {
            "A JavaScript dialog blocks the page, so the action did not run. Take a snapshot to read it, then use accept_dialog or dismiss_dialog."
        }
        "browser_not_open" => "No page is open in the browser. Open the website first.",
        "browser_start_failed" => "The workspace browser could not start, so no page opened.",
        "browser_restarted" => {
            "The workspace browser stopped answering, so Nod restarted it and no page opened. Open the website again."
        }
        "browser_observation_failed" => {
            "The browser could not read the updated page. Take a fresh screenshot before requesting another snapshot. Keep the current page open and check its state before repeating any click or submission."
        }
        "browser_snapshot_scope_missing" => {
            "The snapshot selector did not match an element on the current page. Take a snapshot without a selector to read the page, or choose a selector that matches."
        }
        "browser_snapshot_scope_invalid" => {
            "The snapshot selector is not valid CSS. Take a snapshot without a selector to read the page, or use a valid CSS selector."
        }
        "browser_wait_condition_required" => {
            "The browser wait needs exactly one condition: text, url, or load. Use waitMs to set the timeout for that condition."
        }
        "browser_card_paused" => {
            "A private entry document is still open. Reload it before Nod reads or controls it. Check the result before another attempt."
        }
        "browser_script_paused" => {
            "Nod filled a private value on this page, so page scripts are paused here. Use snapshot or screenshot, or reload or move on before running a script."
        }
        "browser_card_reload" => {
            "A script ran on this document, so Nod will not enter a saved value on it. Reload the page and take a fresh snapshot before a new private operation."
        }
        "browser_card_field" => {
            "Nod could not prepare a field for private entry, so nothing more was entered. Check the result before another attempt."
        }
        "browser_card_disabled" => {
            "The submit control stayed disabled. Nod did not activate it. Check the result before another attempt."
        }
        "browser_card_site" => {
            "The approved card field could not accept the value, so nothing more was entered. Check the result before another attempt."
        }
        "browser_card_total" => {
            "An amount on the checkout page changed after the payment was approved, so Nod did not submit it. Card details were entered on the page. Check the page and the total before a new approval."
        }
        "browser_card_unread" => {
            "Nod could not read the checkout page text to check its amounts, so it stopped without submitting a payment. Card details may already be on the page. Check the page before another attempt."
        }
        "browser_card_changed" => {
            "The checkout page changed. The operation may have reached the site. Check the result before another attempt."
        }
        "browser_card_frame_moved" => {
            "A payment frame navigated to another site while preparing private entry, so Nod stopped without entering card details. Check the checkout and report that the card form moved before trying again."
        }
        "browser_target_changed" => {
            "Nod could not confirm it was still on the page and control it checked, so nothing was done. Take a fresh snapshot and choose the control again."
        }
        "browser_script_writes" => {
            "This script changes the page, so it needs a check before it runs."
        }
        "browser_download_control" => {
            "This control is not a download link. Click it, then download without a selector to save the file it starts."
        }
        "browser_sessions_busy" => {
            "The browser sessions are busy, so no page opened. Finish an open browser task and retry."
        }
        _ => return None,
    })
}

/// One completed card entry (ports/computer.ts CardEntry).
#[derive(Debug, Clone)]
pub struct CardFill {
    pub thread_id: String,
    pub fields: Value,
    pub document: String,
    pub destinations: Value,
    pub submit_selector: Option<String>,
    pub card_number: String,
    pub expiry_month: i32,
    pub expiry_year: i32,
    pub cardholder: String,
    pub security_code: String,
}

#[async_trait]
pub trait PaymentBrowser: Send + Sync {
    async fn page_origin(&self, thread_id: &str) -> Result<String, String>;
    async fn destinations(
        &self,
        thread_id: &str,
        fields: &Value,
    ) -> Result<(String, Value), String>;
    async fn capture(&self, thread_id: &str) -> Result<Vec<u8>, String>;
    async fn fill(
        &self,
        fill: &CardFill,
        cancelled: &(dyn Fn() -> bool + Send + Sync),
    ) -> Result<(), FillFailure>;
}

#[async_trait]
pub trait PaymentPresenter: Send + Sync {
    async fn present(
        &self,
        thread_id: Uuid,
        turn_id: Uuid,
        details: &Value,
    ) -> Result<(String, String), String>;
}

#[async_trait]
pub trait PaymentResume: Send + Sync {
    async fn resume(
        &self,
        conn: &mut sqlx::PgConnection,
        thread_id: Uuid,
        turn_id: Uuid,
        prompt: &str,
    ) -> Result<(), String>;
}

pub trait SecureEntryAnalytics: Send + Sync {
    fn secure_entry(&self, kind: &str, status: &str);
}

pub struct NoopAnalytics;

impl SecureEntryAnalytics for NoopAnalytics {
    fn secure_entry(&self, _kind: &str, _status: &str) {}
}

fn capture_secure_entry(analytics: &dyn SecureEntryAnalytics, kind: &str, status: &str) {
    let mapped = match kind {
        "card" | "payment" => "payment",
        "otp" => "code",
        _ => "sign_in",
    };
    analytics.secure_entry(mapped, status);
}

// ---------------------------------------------------------------------------
// Service
// ---------------------------------------------------------------------------

const CURRENT_TURN_SQL: &str = "u.status IN ('running','waiting') AND NOT EXISTS(SELECT 1 FROM turns newer WHERE newer.owner_id=u.owner_id AND newer.session_id=u.session_id AND newer.id<>u.id AND newer.source='user' AND newer.created_at>=u.created_at)";

#[derive(Debug, Clone)]
pub struct TurnRef {
    pub thread_id: Uuid,
    pub turn_id: Uuid,
    pub browser_id: Option<String>,
}

impl TurnRef {
    pub fn browser_of(&self) -> String {
        self.browser_id
            .clone()
            .unwrap_or_else(|| self.thread_id.to_string())
    }
}

#[derive(Clone)]
pub(crate) struct PaymentRow {
    id: Uuid,
    thread_id: Uuid,
    browser_id: Option<String>,
    turn_id: Uuid,
    origin: String,
    amount_minor: i64,
    currency: String,
    card_id: String,
    card_version: Option<String>,
    fields: Value,
    document: String,
    destinations: Value,
    submit_selector: Option<String>,
}

impl PaymentRow {
    fn from_row(row: &sqlx::postgres::PgRow) -> Self {
        Self {
            id: row.get("id"),
            thread_id: row.get("thread_id"),
            browser_id: row.get("browser_id"),
            turn_id: row.get("turn_id"),
            origin: row.get("origin"),
            amount_minor: row.get("amount_minor"),
            currency: row.get("currency"),
            card_id: row.get("card_id"),
            card_version: row.get("card_version"),
            fields: row.get("fields"),
            document: row.get("document"),
            destinations: row.get("destinations"),
            submit_selector: row.get("submit_selector"),
        }
    }
    fn minor(&self) -> i64 {
        self.amount_minor
    }
    fn money(&self) -> String {
        format_amount(self.amount_minor, &self.currency)
    }
}

#[derive(Debug, thiserror::Error)]
pub enum PaymentRequestError {
    #[error(transparent)]
    NotRun(#[from] PaymentError),
    #[error(transparent)]
    OutcomeUnknown(PaymentError),
}

fn payment_request_commit_error(error: sqlx::Error) -> PaymentRequestError {
    let message = PaymentError(error.to_string());
    if crate::db::commit_definitely_rolled_back(&error) {
        PaymentRequestError::NotRun(message)
    } else {
        PaymentRequestError::OutcomeUnknown(message)
    }
}

pub struct PaymentRequestOutcome {
    pub image: Vec<u8>,
    pub question: String,
    pub action: String,
    pub url: String,
}

#[derive(Debug, Clone)]
pub struct SubmitCodeOutcome {
    pub status: &'static str,
    pub not_entered: bool,
}

pub struct Payments {
    pool: PgPool,
    owner_id: String,
    keys: Option<Arc<CheckedKeyStore>>,
    browser: Arc<dyn PaymentBrowser>,
    presenter: Arc<dyn PaymentPresenter>,
    resume: Arc<dyn PaymentResume>,
    analytics: Arc<dyn SecureEntryAnalytics>,
    uses: VaultUses,
}

type BoxError = Box<dyn std::error::Error + Send + Sync>;

impl Payments {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        pool: PgPool,
        owner_id: String,
        keys: Option<Arc<CheckedKeyStore>>,
        browser: Arc<dyn PaymentBrowser>,
        presenter: Arc<dyn PaymentPresenter>,
        resume: Arc<dyn PaymentResume>,
        analytics: Arc<dyn SecureEntryAnalytics>,
    ) -> Self {
        let uses = VaultUses::new(pool.clone(), owner_id.clone());
        Self {
            pool,
            owner_id,
            keys,
            browser,
            presenter,
            resume,
            analytics,
            uses,
        }
    }

    async fn cards(&self) -> Result<Vec<PaymentCardInfo>, PaymentError> {
        let Some(keys) = &self.keys else {
            return Err(PaymentError(vault::VaultError::unavailable_key().message));
        };
        vault::payment_cards(&self.pool, keys, &self.owner_id)
            .await
            .map_err(|e| PaymentError(e.message))
    }

    async fn choose(&self, hint: Option<&str>) -> Result<PaymentCardInfo, PaymentError> {
        let cards = self.cards().await?;
        if cards.is_empty() {
            return Err(payment_error(
                "Ask the owner to open Nod and [add a card in Vault](/vault?add=card), then tell you to continue. Do not ask for card details in chat.",
            ));
        }
        let named = hint.map(str::to_lowercase).filter(|text| !text.is_empty());
        let matches: Vec<&PaymentCardInfo> = match &named {
            None => cards.iter().collect(),
            Some(named) => {
                let digits: String = named.chars().filter(|c| c.is_ascii_digit()).collect();
                cards
                    .iter()
                    .filter(|card| {
                        card.id == *named
                            || card.last4 == digits
                            || card.label.to_lowercase().contains(named.as_str())
                    })
                    .collect()
            }
        };
        if matches.len() == 1 {
            return Ok(matches[0].clone());
        }
        let list = cards
            .iter()
            .map(|card| format!("{} ({})", card.label, card_name(card)))
            .collect::<Vec<_>>()
            .join(", ");
        Err(PaymentError(format!(
            "Ask the owner which card to use: {list}. Then call again with card."
        )))
    }

    async fn record(
        &self,
        conn: &mut sqlx::PgConnection,
        thread_id: Uuid,
        turn_id: Uuid,
        entry: ActivityRecord<'_>,
    ) -> Result<(), String> {
        let task = chain_task_title(conn, &self.owner_id, thread_id, turn_id).await?;
        record_activity(
            conn,
            &self.owner_id,
            ActivityRecord {
                task: &task,
                ..entry
            },
        )
        .await
    }

    async fn open(
        &self,
        id: Uuid,
        thread_id: Option<Uuid>,
        turn_id: Option<Uuid>,
    ) -> Result<Option<PaymentRow>, String> {
        let sql = format!(
            "SELECT p.* FROM vault_payments p JOIN turns u ON u.id=p.turn_id AND u.owner_id=p.owner_id \
             JOIN threads th ON th.id=p.thread_id AND th.owner_id=p.owner_id \
             WHERE p.id=$1 AND p.owner_id=$2 AND th.archived_at IS NULL AND {CURRENT_TURN_SQL} \
             AND ($3::uuid IS NULL OR p.thread_id=$3) AND ($4::uuid IS NULL OR p.turn_id=$4) \
             AND p.status='pending'"
        );
        let row = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(id)
            .bind(&self.owner_id)
            .bind(thread_id)
            .bind(turn_id)
            .fetch_optional(&self.pool)
            .await
            .map_err(|e| e.to_string())?;
        Ok(row.map(|r| PaymentRow::from_row(&r)))
    }

    /// Create a payment request (payments.ts request).
    pub async fn request(
        &self,
        turn: &TurnRef,
        raw: &Value,
    ) -> Result<PaymentRequestOutcome, PaymentRequestError> {
        let parsed = parse_payment_input(raw)?;
        let browser_thread = turn.browser_of();
        let origin_text = self
            .browser
            .page_origin(&browser_thread)
            .await
            .map_err(PaymentError)?;
        let origin = vault::credential_origin(&origin_text).map_err(|e| PaymentError(e.message))?;
        let currency = parsed.currency.to_uppercase();
        let (whole, fraction) = match parsed.amount.split_once('.') {
            Some((whole, fraction)) => (whole, fraction),
            None => (parsed.amount.as_str(), ""),
        };
        let places = currency_digits(&currency)?;
        if fraction.len() > places as usize {
            return Err(payment_error("Check the amount for this currency.").into());
        }
        let padded = format!("{fraction:0<width$}", width = places as usize);
        let minor: i64 = whole.parse::<i64>().unwrap_or(0) * 10i64.pow(places as u32)
            + if padded.is_empty() {
                0
            } else {
                padded.parse::<i64>().unwrap_or(0)
            };
        if minor == 0 {
            return Err(payment_error("Check the amount.").into());
        }
        let card = self.choose(parsed.card_hint.as_deref()).await?;
        let (document, destinations) = self
            .browser
            .destinations(&browser_thread, &parsed.fields)
            .await
            .map_err(PaymentError)?;
        if let Some(values) = destinations.as_object() {
            for destination in values.values() {
                if let Some(text) = destination.as_str() {
                    vault::credential_origin(text).map_err(|e| PaymentError(e.message))?;
                }
            }
        }
        let image = self
            .browser
            .capture(&browser_thread)
            .await
            .map_err(PaymentError)?;
        let amount_text = {
            let divisor = 10f64.powi(places as i32);
            format!("{:.*}", places as usize, minor as f64 / divisor)
        };
        let mut destination_values: Vec<String> = Vec::new();
        if let Some(values) = destinations.as_object() {
            for value in values.values() {
                if let Some(text) = value.as_str()
                    && !destination_values.contains(&text.to_string())
                {
                    destination_values.push(text.to_string());
                }
            }
        }
        let details = json!({
            "kind": "payment",
            "origin": origin,
            "amount": amount_text,
            "amountMinor": minor,
            "currency": currency,
            "card": { "brand": card.brand, "last4": card.last4, "savedInNod": true },
            "destinations": destination_values,
            "requires": "private_form",
        });
        let (question, action) = self
            .presenter
            .present(turn.thread_id, turn.turn_id, &details)
            .await
            .map_err(PaymentError)?;
        if question.trim().is_empty() || question.chars().count() > 12_000 {
            return Err(
                payment_error("The payment model did not produce a valid question.").into(),
            );
        }
        if action.trim().is_empty()
            || action.chars().count() > 64
            || action.contains('\r')
            || action.contains('\n')
            || !action.chars().any(|c| c.is_alphanumeric())
        {
            return Err(payment_error("The payment model did not produce a valid action.").into());
        }
        let id = Uuid::new_v4();
        let row_minor = minor;
        let currency_row = currency.clone();
        let origin_row = origin.clone();
        let card_id_row = card.id.clone();
        let card_version_row = card.version.clone();
        let fields_row = parsed.fields.clone();
        let submit_row = parsed.submit_selector.clone();
        let browser_row = browser_thread.clone();
        let owner_id = self.owner_id.clone();
        let mut tx = self
            .pool
            .begin()
            .await
            .map_err(|e| PaymentError(e.to_string()))?;
        let superseded_result: Result<Vec<PaymentRow>, BoxError> = async {
            {
                let payments = self;
                    let active_sql = format!(
                        "SELECT 1 FROM turns u JOIN threads th ON th.id=u.thread_id AND th.owner_id=u.owner_id \
                         WHERE u.id=$1 AND u.owner_id=$2 AND u.thread_id=$3 AND th.archived_at IS NULL \
                         AND {CURRENT_TURN_SQL} FOR NO KEY UPDATE OF u"
                    );
                    let active = sqlx::query(sqlx::AssertSqlSafe(active_sql.as_str()))
                    .bind(turn.turn_id)
                    .bind(&owner_id)
                    .bind(turn.thread_id)
                    .fetch_optional(tx.as_mut())
                    .await?;
                    if active.is_none() {
                        Err(Box::new(payment_error(
                            "This payment task is no longer active.",
                        )) as BoxError)?;
                    }
                    let previous = sqlx::query(
                        "UPDATE vault_payments SET status='superseded' \
                         WHERE owner_id=$1 AND thread_id=$2 AND turn_id=$3 AND status='pending' RETURNING *",
                    )
                    .bind(&owner_id)
                    .bind(turn.thread_id)
                    .bind(turn.turn_id)
                    .fetch_all(tx.as_mut())
                    .await?;
                    sqlx::query(
                        "INSERT INTO vault_payments(id,owner_id,thread_id,turn_id,origin,amount_minor,currency,card_id,fields,document,destinations,submit_selector,card_version,browser_id) \
                         VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14)",
                    )
                    .bind(id)
                    .bind(&owner_id)
                    .bind(turn.thread_id)
                    .bind(turn.turn_id)
                    .bind(&origin_row)
                    .bind(row_minor)
                    .bind(&currency_row)
                    .bind(&card_id_row)
                    .bind(&fields_row)
                    .bind(&document)
                    .bind(&destinations)
                    .bind(&submit_row)
                    .bind(&card_version_row)
                    .bind(&browser_row)
                    .execute(tx.as_mut())
                    .await?;
                    payments
                        .record(
                            tx.as_mut(),
                            turn.thread_id,
                            turn.turn_id,
                            ActivityRecord {
                                action: "asked",
                                origin: &origin_row,
                                reason: "payment",
                                item_id: Some(&card_id_row),
                                item_kind: Some("card"),
                                task: "",
                                payment: Some((id, row_minor, &currency_row)),
                            },
                        )
                        .await
                        .map_err(|e| Box::new(PaymentError(e)) as BoxError)?;
                    Ok(previous
                        .iter()
                        .map(PaymentRow::from_row)
                        .collect::<Vec<_>>())
            }
        }
        .await;
        let superseded = match superseded_result {
            Ok(previous) => {
                tx.commit().await.map_err(payment_request_commit_error)?;
                previous
            }
            Err(error) => {
                if let Err(rollback) = tx.rollback().await {
                    tracing::error!(event = "payment_request_rollback_failed", turn_id = %turn.turn_id, %rollback);
                    return Err(PaymentRequestError::OutcomeUnknown(PaymentError(
                        error.to_string(),
                    )));
                }
                return Err(PaymentError(error.to_string()).into());
            }
        };
        for _previous in &superseded {
            capture_secure_entry(self.analytics.as_ref(), "payment", "superseded");
        }
        capture_secure_entry(self.analytics.as_ref(), "payment", "requested");
        Ok(PaymentRequestOutcome {
            image,
            question,
            action,
            url: format!("/payments/{id}"),
        })
    }

    /// Enter the card + code exactly once (payments.ts enter).
    async fn enter(
        &self,
        row: &PaymentRow,
        card: &PaymentCardInfo,
        security_code: &str,
        cancelled: &(dyn Fn() -> bool + Send + Sync),
    ) -> Result<String, BoxError> {
        let message = format!(
            "Nod entered {} for {} at {}. Nod submitted the checkout. Check whether the shop accepted the payment. Do not submit it again.",
            card_name(card),
            row.money(),
            site_of(&row.origin)
        );
        let mut operation = EnterOperation {
            payments: self,
            row: row.clone(),
            card: card.clone(),
            security_code: security_code.to_string(),
            message: message.clone(),
            secret: None,
        };
        self.uses
            .run(
                VaultUse {
                    id: row.id.to_string(),
                    owner_id: self.owner_id.clone(),
                    root_turn_id: None,
                    turn_id: row.turn_id,
                    origin: row.origin.clone(),
                    kind: "card".to_string(),
                    item_id: Some(card.id.clone()),
                },
                &mut operation,
                cancelled,
            )
            .await?;
        Ok(message)
    }

    /// Map an entry failure to the owner-facing text (payments.ts
    /// fail). The 502 path records the uncertain activity row first.
    async fn fail(&self, row: &PaymentRow, error: &BoxError) -> Result<String, String> {
        if let Some(vault_error) = error.downcast_ref::<VaultUseError>()
            && vault_error.not_entered
        {
            return Ok(vault_error.message.clone());
        }
        let is_502 = error
            .downcast_ref::<VaultUseError>()
            .is_some_and(|e| e.status == 502);
        if !is_502 {
            return Ok(
                "This payment request is no longer open. Check the order or payment state before a new attempt."
                    .to_string(),
            );
        }
        let detail = error
            .downcast_ref::<VaultUseError>()
            .and_then(|e| e.detail.clone());
        let mut conn = self.pool.acquire().await.map_err(|e| e.to_string())?;
        self.record(
            &mut conn,
            row.thread_id,
            row.turn_id,
            ActivityRecord {
                action: "uncertain",
                origin: &row.origin,
                reason: "payment",
                item_id: Some(&row.card_id),
                item_kind: Some("card"),
                task: "",
                payment: Some((row.id, row.minor(), &row.currency)),
            },
        )
        .await?;
        let detail_suffix = detail
            .as_ref()
            .map(|text| format!(" {text}"))
            .unwrap_or_default();
        Ok(format!(
            "The private payment operation did not finish. Card details or the payment may have reached {}.{} Check the order and payment status. Do not repeat this operation.",
            site_of(&row.origin),
            detail_suffix
        ))
    }

    /// Chat-path submission scoped to one waiting turn
    /// (payments.ts submitCode).
    pub async fn submit_code(
        &self,
        turn_id: Uuid,
        code: &str,
        payment_id: Uuid,
        cancelled: &(dyn Fn() -> bool + Send + Sync),
    ) -> Result<SubmitCodeOutcome, String> {
        let row = self.open(payment_id, None, Some(turn_id)).await?;
        let card = match (&row, self.cards().await) {
            (Some(row), Ok(cards)) => cards.iter().find(|item| item.id == row.card_id).cloned(),
            _ => None,
        };
        let (Some(row), Some(card)) = (row, card) else {
            return Ok(SubmitCodeOutcome {
                status: "unavailable",
                not_entered: false,
            });
        };
        match self.enter(&row, &card, code, cancelled).await {
            Ok(_) => Ok(SubmitCodeOutcome {
                status: "submitted",
                not_entered: false,
            }),
            Err(error) => {
                if error
                    .downcast_ref::<VaultUseError>()
                    .is_some_and(|e| e.status == 502)
                {
                    let prompt = self.fail(&row, &error).await?;
                    // The 502 prompt can carry browser error detail
                    // that echoes the entered field (design §6):
                    // scrub the code at its true 3-char minimum
                    // before the prompt resumes the turn.
                    let prompt =
                        crate::redaction::TextRedactor::with_minimum(&[code.to_string()], 3)
                            .redact(&prompt);
                    let mut conn = self.pool.acquire().await.map_err(|e| e.to_string())?;
                    self.resume
                        .resume(&mut conn, row.thread_id, row.turn_id, &prompt)
                        .await?;
                }
                Ok(SubmitCodeOutcome {
                    status: "unavailable",
                    not_entered: error
                        .downcast_ref::<VaultUseError>()
                        .is_some_and(|e| e.not_entered),
                })
            }
        }
    }

    /// Derived payment status (payments.ts status route CASE).
    pub async fn status(&self, id: Uuid) -> Result<Option<Value>, String> {
        let sql = format!(
            "SELECT p.card_id,p.card_version,v.status='not_entered' AS not_entered, \
             CASE WHEN v.status='not_entered' THEN 'expired' \
                  WHEN v.status='running' THEN 'entering' \
                  WHEN v.status IS NOT NULL THEN v.status \
                  WHEN p.status='pending' AND EXISTS(SELECT 1 FROM turns u JOIN threads th ON th.id=u.thread_id AND th.owner_id=u.owner_id \
                    WHERE u.id=p.turn_id AND u.owner_id=p.owner_id AND th.archived_at IS NULL AND {CURRENT_TURN_SQL}) THEN 'pending' \
                  ELSE 'expired' END AS status \
             FROM vault_payments p LEFT JOIN vault_uses v ON v.id=p.id::text AND v.owner_id=p.owner_id \
             WHERE p.id=$1 AND p.owner_id=$2"
        );
        let row = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(id)
            .bind(&self.owner_id)
            .fetch_optional(&self.pool)
            .await
            .map_err(|e| e.to_string())?;
        let Some(row) = row else {
            return Ok(None);
        };
        let status: String = row.get("status");
        let not_entered: bool = row.get::<Option<bool>, _>("not_entered").unwrap_or(false);
        if status == "pending" {
            let card_id: String = row.get("card_id");
            let card_version: Option<String> = row.get("card_version");
            let still_valid = self
                .cards()
                .await
                .map(|cards| {
                    cards.iter().any(|card| {
                        card.id == card_id && card_version.as_deref() == Some(card.version.as_str())
                    })
                })
                .unwrap_or(false);
            if !still_valid {
                return Ok(Some(json!({ "status": "expired" })));
            }
        }
        let mut out = json!({ "status": status });
        if not_entered {
            out["notEntered"] = json!(true);
        }
        Ok(Some(out))
    }

    /// Owner-facing payment detail (payments.ts detail route).
    pub async fn detail(&self, id: Uuid) -> Result<Option<Value>, String> {
        let row = self.open(id, None, None).await?;
        let Some(row) = row else {
            return Ok(None);
        };
        let Some(card) = self
            .cards()
            .await
            .ok()
            .and_then(|cards| cards.into_iter().find(|item| item.id == row.card_id))
        else {
            return Ok(None);
        };
        if card.version.as_str() != row.card_version.as_deref().unwrap_or_default() {
            return Ok(None);
        }
        let mut destinations: Vec<String> = Vec::new();
        if let Some(values) = row.destinations.as_object() {
            for value in values.values() {
                if let Some(text) = value.as_str()
                    && !destinations.contains(&text.to_string())
                {
                    destinations.push(text.to_string());
                }
            }
        }
        Ok(Some(json!({
            "origin": row.origin.clone(),
            "amount": row.money(),
            "card": card_name(&card),
            "destinations": destinations,
        })))
    }

    /// HTTP submission (payments.ts POST route enter path).
    pub(crate) async fn submit_http(
        &self,
        row: &PaymentRow,
        card: &PaymentCardInfo,
        code: &str,
        cancelled: &(dyn Fn() -> bool + Send + Sync),
    ) -> Result<(), BoxError> {
        self.enter(row, card, code, cancelled).await?;
        Ok(())
    }

    pub fn pool(&self) -> &PgPool {
        &self.pool
    }
}

struct EnterOperation<'a> {
    payments: &'a Payments,
    row: PaymentRow,
    card: PaymentCardInfo,
    security_code: String,
    message: String,
    secret: Option<vault::CardSecret>,
}

#[async_trait]
impl VaultUseOperation for EnterOperation<'_> {
    async fn prepare(&mut self, tx: &mut Tx<'_>) -> Result<bool, BoxError> {
        lock_key(tx, &format!("thread:{}", self.payments.owner_id))
            .await
            .map_err(|e| Box::new(PaymentError(e)) as BoxError)?;
        let active_sql = format!(
            "SELECT 1 FROM turns u JOIN threads th ON th.id=u.thread_id \
             WHERE u.id=$1 AND u.owner_id=$2 AND u.thread_id=$3 AND th.archived_at IS NULL \
             AND {CURRENT_TURN_SQL} FOR NO KEY UPDATE OF u"
        );
        let active = sqlx::query(sqlx::AssertSqlSafe(active_sql.as_str()))
            .bind(self.row.turn_id)
            .bind(&self.payments.owner_id)
            .bind(self.row.thread_id)
            .fetch_optional(tx.as_mut())
            .await?;
        if active.is_none() {
            return Err(Box::new(payment_error(
                "This payment task is no longer active.",
            )));
        }
        let claimed = sqlx::query(
            "UPDATE vault_payments SET status='consumed' WHERE id=$1 AND owner_id=$2 AND status='pending' RETURNING id",
        )
        .bind(self.row.id)
        .bind(&self.payments.owner_id)
        .fetch_optional(tx.as_mut())
        .await?;
        if claimed.is_none() {
            return Err(Box::new(payment_error(
                "This payment request is no longer open.",
            )));
        }
        let keys = self
            .payments
            .keys
            .as_ref()
            .ok_or_else(|| Box::new(vault::VaultError::unavailable_key()) as BoxError)?;
        let secret = vault::payment_card_tx(
            tx,
            keys,
            &self.payments.owner_id,
            &self.row.card_id,
            self.row.card_version.as_deref(),
        )
        .await?;
        self.secret = Some(secret);
        Ok(true)
    }

    async fn perform(
        &mut self,
        _cancelled: &(dyn Fn() -> bool + Send + Sync),
    ) -> Result<(), BoxError> {
        capture_secure_entry(self.payments.analytics.as_ref(), "payment", "approved");
        let secret = self
            .secret
            .as_ref()
            .expect("prepare loaded the card secret");
        let fill = CardFill {
            thread_id: self
                .row
                .browser_id
                .clone()
                .unwrap_or_else(|| self.row.thread_id.to_string()),
            fields: self.row.fields.clone(),
            document: self.row.document.clone(),
            destinations: self.row.destinations.clone(),
            submit_selector: self.row.submit_selector.clone(),
            card_number: secret.card_number.clone(),
            expiry_month: secret.expiry_month,
            expiry_year: secret.expiry_year,
            cardholder: secret.cardholder.clone(),
            security_code: self.security_code.clone(),
        };
        self.payments
            .browser
            .fill(&fill, _cancelled)
            .await
            .map_err(|failure| {
                let detail = failure
                    .browser_code
                    .as_deref()
                    .and_then(browser_error_message)
                    .map(str::to_string);
                Box::new(VaultUseError::uncertain_with(detail)) as BoxError
            })
    }

    async fn complete(&mut self, tx: &mut Tx<'_>) -> Result<(), BoxError> {
        self.payments
            .record(
                tx.as_mut(),
                self.row.thread_id,
                self.row.turn_id,
                ActivityRecord {
                    action: "card",
                    origin: &self.row.origin,
                    reason: "code_typed",
                    item_id: Some(&self.card.id),
                    item_kind: Some("card"),
                    task: "",
                    payment: Some((self.row.id, self.row.minor(), &self.row.currency)),
                },
            )
            .await
            .map_err(|e| Box::new(PaymentError(e)) as BoxError)?;
        let prompt = format!("{} Do not repeat completed external actions.", self.message);
        self.payments
            .resume
            .resume(tx.as_mut(), self.row.thread_id, self.row.turn_id, &prompt)
            .await
            .map_err(|e| Box::new(PaymentError(e)) as BoxError)
    }
}

// ---------------------------------------------------------------------------
// HTTP routes (payments.ts registerRoutes)
// ---------------------------------------------------------------------------

fn no_store(mut response: Response) -> Response {
    response.headers_mut().insert(
        axum::http::header::CACHE_CONTROL,
        HeaderValue::from_static("no-store"),
    );
    response
}

fn error_response(status: StatusCode, message: &str) -> Response {
    (status, Json(json!({ "error": message }))).into_response()
}

async fn status_handler(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Response, ApiError> {
    let Some(id) = Uuid::parse_str(&id).ok() else {
        return Ok(no_store(error_response(
            StatusCode::NOT_FOUND,
            "This payment request is unavailable.",
        )));
    };
    let Some(payments) = &state.payments else {
        return Ok(no_store(error_response(
            StatusCode::NOT_FOUND,
            "This payment request is unavailable.",
        )));
    };
    match payments.status(id).await {
        Ok(Some(value)) => Ok(no_store(Json(value).into_response())),
        Ok(None) => Ok(no_store(error_response(
            StatusCode::NOT_FOUND,
            "This payment request is unavailable.",
        ))),
        Err(error) => Err(ApiError::internal("payment status", error)),
    }
}

async fn detail_handler(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Response, ApiError> {
    let Some(id) = Uuid::parse_str(&id).ok() else {
        return Ok(no_store(error_response(
            StatusCode::NOT_FOUND,
            "This payment request is unavailable.",
        )));
    };
    let Some(payments) = &state.payments else {
        return Ok(no_store(error_response(
            StatusCode::NOT_FOUND,
            "This payment request is unavailable.",
        )));
    };
    match payments.detail(id).await {
        Ok(Some(value)) => Ok(no_store(Json(value).into_response())),
        Ok(None) => Ok(no_store(error_response(
            StatusCode::CONFLICT,
            "This payment request is no longer open.",
        ))),
        Err(error) => Err(ApiError::internal("payment detail", error)),
    }
}

fn valid_code_body(body: &Value) -> Option<String> {
    let object = body.as_object()?;
    if object.len() != 1 {
        return None;
    }
    let code = object.get("code")?.as_str()?;
    if (3..=4).contains(&code.len()) && is_digits(code) {
        Some(code.to_string())
    } else {
        None
    }
}

async fn submit_handler(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(body): Json<Value>,
) -> Result<Response, ApiError> {
    let parsed_id = Uuid::parse_str(&id).ok();
    let Some(code) = valid_code_body(&body).filter(|_| parsed_id.is_some()) else {
        return Ok(error_response(
            StatusCode::BAD_REQUEST,
            "Check the payment fields.",
        ));
    };
    let id = parsed_id.expect("checked above");
    let Some(payments) = &state.payments else {
        return Ok(error_response(
            StatusCode::CONFLICT,
            "This payment needs a fresh secure request.",
        ));
    };
    let row = payments
        .open(id, None, None)
        .await
        .map_err(|e| ApiError::internal("payment open", e))?;
    let card = match (&row, payments.cards().await) {
        (Some(row), Ok(cards)) => cards.iter().find(|item| item.id == row.card_id).cloned(),
        _ => None,
    };
    let (Some(row), Some(card)) = (row, card) else {
        return Ok(error_response(
            StatusCode::CONFLICT,
            "This payment needs a fresh secure request.",
        ));
    };
    let never = || false;
    match payments.submit_http(&row, &card, &code, &never).await {
        Ok(()) => Ok(Json(json!({ "ok": true })).into_response()),
        Err(error) => {
            let message = payments
                .fail(&row, &error)
                .await
                .map_err(|e| ApiError::internal("payment fail", e))?;
            if error
                .downcast_ref::<VaultUseError>()
                .is_some_and(|e| e.status == 502)
            {
                let mut conn = payments
                    .pool()
                    .acquire()
                    .await
                    .map_err(|e| ApiError::internal("payment resume conn", e.to_string()))?;
                payments
                    .resume
                    .resume(&mut conn, row.thread_id, row.turn_id, &message)
                    .await
                    .map_err(|e| ApiError::internal("payment resume", e))?;
            }
            Ok(error_response(StatusCode::CONFLICT, &message))
        }
    }
}

pub fn routes() -> Router<AppState> {
    Router::new()
        .route("/api/payment-requests/{id}/status", get(status_handler))
        .route("/api/payment-requests/{id}", get(detail_handler))
        .route(
            "/api/payment-requests/{id}",
            axum::routing::post(submit_handler).layer(axum::extract::DefaultBodyLimit::max(1024)),
        )
}

// ---------------------------------------------------------------------------
// Production ports (upstream `composition.ts` wiring over the
// Slice 8 `Computer` port): page read `currentPage`, destinations
// `cardDestinations`, capture `checkoutImage`, fill `fillCard`,
// resume `resumeAfterPayment` = `resumeTurn(turnId,
// "credentials:{id}", prompt, true)`. With no browser engine
// configured the browser adapter stays fail-closed with the old
// unavailable message and nothing touches a page.
// ---------------------------------------------------------------------------

fn payment_card_fields(fields: &Value) -> Result<CardFields, String> {
    serde_json::from_value(fields.clone()).map_err(|_| "Invalid payment request.".to_string())
}

fn payment_card_entry(fill: &CardFill) -> Result<CardEntry, FillFailure> {
    let fields: CardFields = serde_json::from_value(fill.fields.clone())
        .map_err(|_| FillFailure { browser_code: None })?;
    let destinations = serde_json::from_value(fill.destinations.clone())
        .map_err(|_| FillFailure { browser_code: None })?;
    Ok(CardEntry {
        thread_id: fill.thread_id.clone(),
        fields,
        document: fill.document.clone(),
        destinations,
        submit_selector: fill.submit_selector.clone(),
        card: CardDetails {
            card_number: fill.card_number.clone(),
            expiry_month: u32::try_from(fill.expiry_month).unwrap_or(0),
            expiry_year: u32::try_from(fill.expiry_year).unwrap_or(0),
            cardholder: fill.cardholder.clone(),
            security_code: Some(fill.security_code.clone()),
        },
    })
}

pub struct ComputerPaymentBrowser {
    computer: Option<Arc<dyn Computer>>,
}

impl ComputerPaymentBrowser {
    pub fn new(computer: Option<Arc<dyn Computer>>) -> Self {
        Self { computer }
    }

    fn engine(&self) -> Result<&Arc<dyn Computer>, String> {
        self.computer
            .as_ref()
            .ok_or_else(|| "Payments are unavailable.".to_string())
    }
}

#[async_trait]
impl PaymentBrowser for ComputerPaymentBrowser {
    async fn page_origin(&self, thread_id: &str) -> Result<String, String> {
        let page = self
            .engine()?
            .current_page(thread_id, None, CancellationToken::new())
            .await
            .map_err(|error| error.to_string())?;
        Ok(page.origin)
    }

    async fn destinations(
        &self,
        thread_id: &str,
        fields: &Value,
    ) -> Result<(String, Value), String> {
        let fields = payment_card_fields(fields)?;
        let resolved = self
            .engine()?
            .card_destinations(thread_id, &fields, CancellationToken::new())
            .await
            .map_err(|error| error.to_string())?;
        let destinations =
            serde_json::to_value(&resolved.destinations).map_err(|error| error.to_string())?;
        Ok((resolved.document, destinations))
    }

    async fn capture(&self, thread_id: &str) -> Result<Vec<u8>, String> {
        self.engine()?
            .checkout_image(thread_id, CancellationToken::new())
            .await
            .map_err(|error| error.to_string())
    }

    async fn fill(
        &self,
        fill: &CardFill,
        cancelled: &(dyn Fn() -> bool + Send + Sync),
    ) -> Result<(), FillFailure> {
        let entry = payment_card_entry(fill)?;
        let Some(computer) = self.computer.as_ref() else {
            return Err(FillFailure { browser_code: None });
        };
        let token = CancellationToken::new();
        let fill_future = computer.fill_card(&entry, token.clone());
        tokio::pin!(fill_future);
        // The port takes a `CancellationToken` (upstream
        // `AbortSignal`); bridge the caller's cancelled closure by
        // polling it on this task while the entry runs.
        let result = loop {
            tokio::select! {
                result = &mut fill_future => break result,
                _ = tokio::time::sleep(std::time::Duration::from_millis(10)) => {
                    if cancelled() {
                        token.cancel();
                    }
                }
            }
        };
        result.map_err(|error| FillFailure {
            browser_code: Some(error.code.as_str().to_string()),
        })
    }
}

/// Deterministic payment presenter: the question is templated
/// from the validated `details` (amount/currency, origin, saved
/// card brand/last4, destination origins), never model-drafted.
/// Same documented divergence as the approvals
/// `DeterministicPresenter` in `main.rs` — Rust has no
/// `communication.generate` port, so upstream model-drafted
/// payment wording stays a seam.
pub struct DeterministicPaymentPresenter;

fn payment_detail_text(text: &str) -> String {
    text.chars().filter(|ch| !ch.is_control()).collect()
}

#[async_trait]
impl PaymentPresenter for DeterministicPaymentPresenter {
    async fn present(
        &self,
        _thread_id: Uuid,
        _turn_id: Uuid,
        details: &Value,
    ) -> Result<(String, String), String> {
        let text = |key: &str| {
            details
                .get(key)
                .and_then(Value::as_str)
                .map(payment_detail_text)
                .unwrap_or_default()
        };
        let origin = text("origin");
        let amount = text("amount");
        let currency = text("currency");
        let card = details.get("card");
        let brand = card
            .and_then(|card| card.get("brand"))
            .and_then(Value::as_str)
            .map(payment_detail_text)
            .unwrap_or_default();
        let last4 = card
            .and_then(|card| card.get("last4"))
            .and_then(Value::as_str)
            .map(payment_detail_text)
            .unwrap_or_default();
        let destinations: Vec<String> = details
            .get("destinations")
            .and_then(Value::as_array)
            .map(|items| {
                items
                    .iter()
                    .filter_map(Value::as_str)
                    .map(payment_detail_text)
                    .filter(|item| !item.is_empty())
                    .collect()
            })
            .unwrap_or_default();
        let card_label = if brand.is_empty() {
            format!("the saved card ending {last4}")
        } else {
            format!("the {brand} card ending {last4}")
        };
        let destination_text = if destinations.is_empty() {
            "the checkout page".to_string()
        } else {
            destinations.join(", ")
        };
        let question = format!(
            "Nod has a payment of {amount} {currency} at {origin} using {card_label}. \
             The card details go only to {destination_text}. Open the private payment \
             form in Nod web or desktop to review and approve it. Nod has not \
             submitted the payment."
        );
        Ok((question, "Review payment".to_string()))
    }
}

pub struct PaymentResumeAdapter {
    owner_id: String,
}

impl PaymentResumeAdapter {
    pub fn new(owner_id: String) -> Self {
        Self { owner_id }
    }
}

#[async_trait]
impl PaymentResume for PaymentResumeAdapter {
    async fn resume(
        &self,
        conn: &mut sqlx::PgConnection,
        _thread_id: Uuid,
        turn_id: Uuid,
        prompt: &str,
    ) -> Result<(), String> {
        crate::thread::resume_turn_on_conn(
            conn,
            &self.owner_id,
            turn_id,
            &format!("credentials:{turn_id}"),
            prompt,
            true,
        )
        .await
        .map(|_| ())
        .map_err(|error| error.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn currency_digits_and_formatting() {
        assert_eq!(currency_digits("JPY").unwrap(), 0);
        assert_eq!(currency_digits("EUR").unwrap(), 2);
        assert_eq!(currency_digits("KWD").unwrap(), 3);
        assert_eq!(
            currency_digits("ZZZ").unwrap_err().0,
            "Use a three-letter currency code, such as EUR."
        );
        assert_eq!(format_amount(4320, "EUR"), "€43.20");
        assert_eq!(format_amount(1200, "JPY"), "¥1,200");
        assert_eq!(format_amount(123456, "USD"), "$1,234.56");
        assert_eq!(format_amount(1500, "KWD"), "KWD\u{a0}1.500");
        assert_eq!(format_amount(5, "EUR"), "€0.05");
    }

    #[test]
    fn amount_validation() {
        assert!(valid_amount("43.20"));
        assert!(valid_amount("1200"));
        assert!(valid_amount("0.001"));
        assert!(!valid_amount("1234567890"));
        assert!(!valid_amount("1.2345"));
        assert!(!valid_amount(".5"));
        assert!(!valid_amount("5."));
        assert!(!valid_amount("1.2.3"));
        assert!(!valid_amount("-5"));
    }

    #[tokio::test]
    async fn deterministic_presenter_templates_details() {
        let details = json!({
            "kind": "payment",
            "origin": "https://shop.example",
            "amount": "43.20",
            "amountMinor": 4320,
            "currency": "EUR",
            "card": { "brand": "Visa", "last4": "4242", "savedInNod": true },
            "destinations": ["https://pay.example"],
            "requires": "private_form",
        });
        let (question, action) = DeterministicPaymentPresenter
            .present(Uuid::nil(), Uuid::nil(), &details)
            .await
            .unwrap();
        assert!(question.contains("43.20 EUR"), "{question}");
        assert!(question.contains("https://shop.example"), "{question}");
        assert!(question.contains("Visa"), "{question}");
        assert!(question.contains("4242"), "{question}");
        assert!(question.contains("https://pay.example"), "{question}");
        assert!(question.contains("not submitted"), "{question}");
        assert!(!action.contains('\n') && action.chars().count() <= 64);
    }

    #[test]
    fn card_entry_mapping_from_fill() {
        let fill = CardFill {
            thread_id: "browser-1".to_string(),
            fields: json!({
                "number": "#n",
                "expiry": { "selector": "#e", "format": "MM/YY" },
                "securityCode": "#c",
                "name": "#name",
            }),
            document: "doc-1".to_string(),
            destinations: json!({ "number": "https://pay.example" }),
            submit_selector: Some("#pay".to_string()),
            card_number: "4242424242424242".to_string(),
            expiry_month: 3,
            expiry_year: 2030,
            cardholder: "Ada".to_string(),
            security_code: "123".to_string(),
        };
        let entry = payment_card_entry(&fill).unwrap();
        assert_eq!(entry.thread_id, "browser-1");
        assert_eq!(entry.fields.number, "#n");
        assert_eq!(
            entry.destinations.get("number").map(String::as_str),
            Some("https://pay.example")
        );
        assert_eq!(entry.card.card_number, "4242424242424242");
        assert_eq!(entry.card.expiry_month, 3);
        assert_eq!(entry.card.security_code.as_deref(), Some("123"));
        // Negative expiry from a corrupt row maps to 0, never wraps.
        let mut bad = fill;
        bad.expiry_month = -1;
        assert_eq!(payment_card_entry(&bad).unwrap().card.expiry_month, 0);
    }

    #[tokio::test]
    async fn unconfigured_browser_adapter_stays_fail_closed() {
        let browser = ComputerPaymentBrowser::new(None);
        assert_eq!(
            browser.page_origin("t").await.unwrap_err(),
            "Payments are unavailable."
        );
        let fill = CardFill {
            thread_id: "t".to_string(),
            fields: json!({ "number": "#n", "expiry": "#e" }),
            document: "d".to_string(),
            destinations: json!({}),
            submit_selector: None,
            card_number: "1".to_string(),
            expiry_month: 1,
            expiry_year: 2030,
            cardholder: "A".to_string(),
            security_code: "1".to_string(),
        };
        assert!(browser.fill(&fill, &|| false).await.is_err());
    }

    #[test]
    fn input_parsing() {
        let ok = parse_payment_input(&json!({
            "amount": "43.20", "currency": "eur",
            "fields": { "number": "#n", "expiryMonth": "#m", "expiryYear": "#y", "securityCode": "#c" }
        }))
        .unwrap();
        assert_eq!(ok.currency, "eur");
        // refine: expiry or month+year required
        let err = parse_payment_input(&json!({
            "amount": "1", "currency": "EUR", "fields": { "number": "#n" }
        }))
        .unwrap_err();
        assert_eq!(
            err.0,
            "Pass the expiry field, or the month and year fields."
        );
        // strict unknown key
        assert!(
            parse_payment_input(&json!({
                "amount": "1", "currency": "EUR", "bogus": 1,
                "fields": { "number": "#n", "expiry": "#e" }
            }))
            .is_err()
        );
        // expiry object form
        assert!(parse_payment_input(&json!({
            "amount": "1", "currency": "EUR",
            "fields": { "number": "#n", "expiry": { "selector": "#e", "format": "MM/YY", "locale": "en-US" } }
        }))
        .is_ok());
        assert!(parse_payment_input(&json!({
            "amount": "1", "currency": "EUR",
            "fields": { "number": "#n", "expiry": { "selector": "#e", "format": "MM/YY", "locale": "not a locale!!" } }
        }))
        .is_err());
    }

    #[test]
    fn verification_classification() {
        assert_eq!(
            classify_verification_reply("1234"),
            VerificationReply::Code("1234".to_string())
        );
        assert_eq!(
            classify_verification_reply("12 34"),
            VerificationReply::Code("1234".to_string())
        );
        assert_eq!(
            classify_verification_reply("1234."),
            VerificationReply::Code("1234".to_string())
        );
        assert_eq!(
            classify_verification_reply("1234!"),
            VerificationReply::Code("1234".to_string())
        );
        assert_eq!(
            classify_verification_reply(" 7395 "),
            VerificationReply::Code("7395".to_string())
        );
        assert_eq!(
            classify_verification_reply("the code is 1234"),
            VerificationReply::Wrapped
        );
        assert_eq!(
            classify_verification_reply("1234 is the code"),
            VerificationReply::Invalid
        );
        assert_eq!(
            classify_verification_reply("+1234"),
            VerificationReply::Invalid
        );
        assert_eq!(
            classify_verification_reply("MP3"),
            VerificationReply::Ordinary
        );
        assert_eq!(
            classify_verification_reply("10:30"),
            VerificationReply::Ordinary
        );
        assert_eq!(
            classify_verification_reply("invoice total is 1200 dollars"),
            VerificationReply::Invalid
        );
        assert_eq!(
            classify_verification_reply("12345678"),
            VerificationReply::Code("12345678".to_string())
        );
        assert_eq!(
            classify_verification_reply("123456789"),
            VerificationReply::Invalid
        );
    }

    #[test]
    fn security_code_extraction() {
        assert_eq!(security_code_in("739"), Some("739".to_string()));
        assert_eq!(security_code_in(" 1234. "), Some("1234".to_string()));
        assert_eq!(
            security_code_in("security code is: 1234"),
            Some("1234".to_string())
        );
        assert_eq!(security_code_in("CVV 987"), Some("987".to_string()));
        assert_eq!(security_code_in("cvc=4321"), Some("4321".to_string()));
        assert_eq!(security_code_in("ordinary invoice text"), None);
        assert_eq!(security_code_in("cvv 12"), None);
        assert_eq!(security_code_in("cvv 12345"), None);
    }

    #[test]
    fn code_body_validation() {
        assert_eq!(
            valid_code_body(&json!({ "code": "123" })),
            Some("123".to_string())
        );
        assert_eq!(valid_code_body(&json!({ "code": "12" })), None);
        assert_eq!(valid_code_body(&json!({ "code": "12345" })), None);
        assert_eq!(valid_code_body(&json!({ "code": "12a3" })), None);
        assert_eq!(valid_code_body(&json!({ "code": "123", "x": 1 })), None);
        assert_eq!(valid_code_body(&json!({})), None);
    }

    #[test]
    fn site_extraction() {
        assert_eq!(
            site_of("https://shop.example.com/checkout"),
            "shop.example.com"
        );
        assert_eq!(
            site_of("https://shop.example.com:8443/x?y=1"),
            "shop.example.com:8443"
        );
    }

    #[test]
    fn losing_the_connection_at_payment_request_commit_is_uncertain() {
        let error = sqlx::Error::Io(std::io::Error::new(
            std::io::ErrorKind::ConnectionReset,
            "connection lost before commit acknowledgement",
        ));
        assert!(matches!(
            payment_request_commit_error(error),
            PaymentRequestError::OutcomeUnknown(reason) if reason.0.contains("commit acknowledgement")
        ));
    }
}
