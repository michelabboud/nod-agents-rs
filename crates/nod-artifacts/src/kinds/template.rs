//! `template`: ready-made printables (invoice, certificate, letter, business
//! card) typeset by Typst from typed data.
//!
//! Each template is a fixed file under `assets/typst/` that reads the data as
//! JSON; spec strings are shown as text and never become Typst code. Invoice
//! arithmetic (line amounts, tax per rate, totals) is done here in integer
//! minor units, so the printed numbers never depend on the model's sums.

use std::collections::BTreeMap;

use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::{Value, json};

use crate::doc;
use crate::error::{ArtifactError, Result};
use crate::kind::{Ctx, Kind, Produced};
use crate::kinds::pdf::{self, FontChoice, Images, Paper};
use crate::typst_world::{self, Job};

const INVOICE: &str = include_str!("../../assets/typst/invoice.typ");
const CERTIFICATE: &str = include_str!("../../assets/typst/certificate.typ");
const LETTER: &str = include_str!("../../assets/typst/letter.typ");
const BUSINESS_CARD: &str = include_str!("../../assets/typst/business_card.typ");

/// Most line items on one invoice.
pub const MAX_ITEMS: usize = 1_000;
/// Most address or payment lines for one party or block.
pub const MAX_LINES: usize = 12;
/// Most body paragraphs in a letter.
pub const MAX_PARAGRAPHS: usize = 200;
/// Most signature lines on a certificate.
pub const MAX_SIGNATURES: usize = 4;
/// Most contact lines on a business card.
pub const MAX_CONTACTS: usize = 6;
/// Largest absolute amount in minor units (cents); keeps every sum exact.
pub const MAX_MINOR_UNITS: f64 = 1e15;
/// Largest quantity on one line.
pub const MAX_QUANTITY: f64 = 1e9;
/// Most decimals a currency may have.
pub const MAX_CURRENCY_DECIMALS: u8 = 4;

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(tag = "template", rename_all = "snake_case")]
pub enum Spec {
    /// An invoice; totals are computed by the tool from the line items.
    Invoice(Box<Invoice>),
    /// A landscape certificate or award.
    Certificate(Certificate),
    /// A formal letter.
    Letter(Box<Letter>),
    /// An 85 × 55 mm business card.
    BusinessCard(BusinessCard),
}

/// A person or company with address lines.
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Party {
    /// Name of the person or company.
    pub name: String,
    /// Address lines, top to bottom, for example ["12 Rue de la Paix", "75002 Paris", "France"].
    #[serde(default)]
    pub address: Vec<String>,
    /// Email address.
    #[serde(default)]
    pub email: Option<String>,
    /// Phone number, as written.
    #[serde(default)]
    pub phone: Option<String>,
    /// Tax or VAT number, as written.
    #[serde(default)]
    pub tax_id: Option<String>,
}

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Invoice {
    /// Invoice number, for example "2026-0042".
    pub number: String,
    /// Issue date, as written (for example "18 December 2026").
    pub issue_date: String,
    /// Payment due date, as written.
    #[serde(default)]
    pub due_date: Option<String>,
    /// Who issues the invoice.
    pub seller: Party,
    /// Who pays.
    pub buyer: Party,
    /// ISO 4217 currency code printed with every amount, for example "EUR".
    pub currency: String,
    /// Decimals of the currency, 0 to 4 (default 2; use 0 for JPY).
    #[serde(default = "two")]
    pub currency_decimals: u8,
    /// How numbers are written: "1,234.56" (default), "1.234,56" or "1 234,56".
    #[serde(default)]
    pub number_format: NumberFormat,
    /// The billed lines; the tool computes every amount and total.
    pub items: Vec<LineItem>,
    /// Payment details, one line each (bank, IBAN, reference...).
    #[serde(default)]
    pub payment: Vec<String>,
    /// Note printed at the bottom (inline Markdown allowed).
    #[serde(default)]
    pub notes: Option<String>,
    /// Logo image from the working folder (PNG, JPEG, GIF, WebP or SVG).
    #[serde(default)]
    pub logo: Option<String>,
    /// Heading of the document (default "Invoice"; write it in the invoice's language).
    #[serde(default)]
    pub title: Option<String>,
    /// Replacement texts for the printed labels, for invoices not in English.
    #[serde(default)]
    pub labels: InvoiceLabels,
    /// Name of the tax in the totals, for example "VAT" or "GST" (default "Tax").
    #[serde(default)]
    pub tax_name: Option<String>,
    /// Paper size: "a4" (default), "letter", "a5" or "legal".
    #[serde(default)]
    pub paper: Paper,
    /// Language as an ISO 639 code ("en" default); "ar" and "he" lay out right to left.
    #[serde(default = "english")]
    pub language: String,
}

/// One billed line.
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct LineItem {
    /// What is billed (inline Markdown allowed).
    pub description: String,
    /// How many, greater than 0, up to 3 decimals are shown (default 1).
    #[serde(default = "one")]
    pub quantity: f64,
    /// Unit shown after the quantity, for example "h" or "pcs".
    #[serde(default)]
    pub unit: Option<String>,
    /// Price of one unit before tax; negative for a discount line.
    pub unit_price: f64,
    /// Tax rate in percent, for example 20 or 7.5 (default 0).
    #[serde(default)]
    pub tax_rate: f64,
}

/// Number style for invoice amounts.
#[derive(Debug, Default, Clone, Copy, Deserialize, JsonSchema)]
pub enum NumberFormat {
    #[default]
    #[serde(rename = "1,234.56")]
    Comma,
    #[serde(rename = "1.234,56")]
    Dot,
    #[serde(rename = "1 234,56")]
    Space,
}

/// Printed labels of an invoice; any left out stay in English.
#[derive(Debug, Default, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct InvoiceLabels {
    /// Seller heading (default "From").
    #[serde(default)]
    pub from: Option<String>,
    /// Buyer heading (default "Bill to").
    #[serde(default)]
    pub bill_to: Option<String>,
    /// Invoice number label (default "Invoice no.").
    #[serde(default)]
    pub number: Option<String>,
    /// Issue date label (default "Date").
    #[serde(default)]
    pub issue_date: Option<String>,
    /// Due date label (default "Due").
    #[serde(default)]
    pub due_date: Option<String>,
    /// Description column (default "Description").
    #[serde(default)]
    pub description: Option<String>,
    /// Quantity column (default "Qty").
    #[serde(default)]
    pub quantity: Option<String>,
    /// Unit price column (default "Unit price (CUR)").
    #[serde(default)]
    pub unit_price: Option<String>,
    /// Tax rate column (default the tax name).
    #[serde(default)]
    pub tax: Option<String>,
    /// Amount column (default "Amount (CUR)").
    #[serde(default)]
    pub amount: Option<String>,
    /// Subtotal row (default "Subtotal").
    #[serde(default)]
    pub subtotal: Option<String>,
    /// Total row (default "Total").
    #[serde(default)]
    pub total: Option<String>,
    /// Payment block heading (default "Payment details").
    #[serde(default)]
    pub payment: Option<String>,
}

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Certificate {
    /// Main heading, for example "Certificate of Completion" (inline Markdown allowed).
    pub title: String,
    /// Line above the recipient, for example "This certifies that".
    #[serde(default)]
    pub subtitle: Option<String>,
    /// Who receives it, printed large.
    pub recipient: String,
    /// What it is for (inline Markdown allowed).
    pub body: String,
    /// Issuing person or organisation.
    pub issuer: String,
    /// Date, as written.
    #[serde(default)]
    pub date: Option<String>,
    /// Signature lines, at most 4.
    #[serde(default)]
    pub signatures: Vec<Signature>,
    /// Paper size (always landscape): "a4" (default), "letter", "a5" or "legal".
    #[serde(default)]
    pub paper: Paper,
    /// Language as an ISO 639 code ("en" default).
    #[serde(default = "english")]
    pub language: String,
}

/// A signature line.
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Signature {
    /// Name printed under the line.
    pub name: String,
    /// Role under the name, for example "Director".
    #[serde(default)]
    pub role: Option<String>,
}

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Letter {
    /// The writer, printed at the top.
    pub sender: Party,
    /// The addressee.
    pub recipient: Party,
    /// Date, as written.
    #[serde(default)]
    pub date: Option<String>,
    /// Subject line, printed in bold (inline Markdown allowed).
    #[serde(default)]
    pub subject: Option<String>,
    /// Greeting, for example "Dear Ms. Smith,".
    #[serde(default)]
    pub opening: Option<String>,
    /// The paragraphs of the letter (inline Markdown allowed in each).
    pub body: Vec<String>,
    /// Closing, for example "Kind regards," (default "Sincerely,").
    #[serde(default)]
    pub closing: Option<String>,
    /// Name under the closing (default: the sender's name).
    #[serde(default)]
    pub signature: Option<String>,
    /// Typeface: "sans" (default), "serif" or "mono".
    #[serde(default)]
    pub font: FontChoice,
    /// Paper size: "a4" (default), "letter", "a5" or "legal".
    #[serde(default)]
    pub paper: Paper,
    /// Language as an ISO 639 code ("en" default); "ar" and "he" lay out right to left.
    #[serde(default = "english")]
    pub language: String,
}

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct BusinessCard {
    /// The person's name.
    pub name: String,
    /// Job title.
    #[serde(default)]
    pub title: Option<String>,
    /// Company name.
    #[serde(default)]
    pub company: Option<String>,
    /// Short line under the company.
    #[serde(default)]
    pub tagline: Option<String>,
    /// Contact lines, at most 6, for example [{"label": "Email", "value": "ada@example.com"}].
    #[serde(default)]
    pub contacts: Vec<Contact>,
    /// Language as an ISO 639 code ("en" default).
    #[serde(default = "english")]
    pub language: String,
}

/// One contact line on a business card.
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Contact {
    /// Short label, for example "Phone".
    pub label: String,
    /// The value, for example "+33 1 23 45 67 89".
    pub value: String,
}

fn two() -> u8 {
    2
}

fn one() -> f64 {
    1.0
}

fn english() -> String {
    "en".into()
}

pub struct Template;

impl Kind for Template {
    const NAME: &'static str = "template";
    const SUMMARY: &'static str = "A ready-made PDF: invoice (totals computed by the tool), certificate, letter or business card; pick one with `template`.";
    const EXTENSIONS: &'static [&'static str] = &["pdf"];
    type Spec = Spec;

    fn make(spec: Spec, ctx: &Ctx<'_>) -> Result<Produced> {
        let job = match spec {
            Spec::Invoice(invoice) => invoice_job(*invoice, ctx)?,
            Spec::Certificate(certificate) => certificate_job(certificate)?,
            Spec::Letter(letter) => letter_job(*letter)?,
            Spec::BusinessCard(card) => card_job(card)?,
        };
        Ok(Produced::Bytes(typst_world::compile_pdf(job)?))
    }
}

fn job(template: &'static str, data: Value, files: Vec<(String, Vec<u8>)>) -> Job {
    Job {
        template,
        data,
        files,
        today: None,
    }
}

fn required(value: &str, field: &str) -> Result<()> {
    if value.trim().is_empty() {
        Err(ArtifactError::spec(field, "must not be empty"))
    } else {
        Ok(())
    }
}

fn at_most<T>(items: &[T], max: usize, field: &str) -> Result<()> {
    if items.len() > max {
        Err(ArtifactError::limit(format!(
            "{field} has more than {max} entries"
        )))
    } else {
        Ok(())
    }
}

/// A party as the templates print it: the name and its other lines.
fn party_json(party: &Party, field: &str) -> Result<Value> {
    required(&party.name, &format!("{field}.name"))?;
    at_most(&party.address, MAX_LINES, &format!("{field}.address"))?;
    let mut lines: Vec<String> = party.address.clone();
    lines.extend(party.email.clone());
    lines.extend(party.phone.clone());
    lines.extend(party.tax_id.clone());
    Ok(json!({ "name": party.name, "lines": lines }))
}

// ---------------------------------------------------------------- invoice

/// The computed numbers of an invoice, in minor units.
#[derive(Debug, PartialEq, Eq)]
struct Totals {
    lines: Vec<i128>,
    /// Net amount and tax per rate, keyed by the rate in thousandths of a percent.
    taxes: BTreeMap<i64, (i128, i128)>,
    subtotal: i128,
    total: i128,
}

fn compute(items: &[LineItem], decimals: u8) -> Result<Totals> {
    let scale = 10f64.powi(i32::from(decimals));
    let mut lines = Vec::with_capacity(items.len());
    let mut taxes: BTreeMap<i64, (i128, i128)> = BTreeMap::new();
    for (index, item) in items.iter().enumerate() {
        let at = |field: &str| format!("items[{index}].{field}");
        required(&item.description, &at("description"))?;
        if !item.quantity.is_finite() || item.quantity <= 0.0 || item.quantity > MAX_QUANTITY {
            return Err(ArtifactError::spec(
                at("quantity"),
                format!("must be more than 0 and at most {MAX_QUANTITY}"),
            ));
        }
        if !item.tax_rate.is_finite() || !(0.0..=100.0).contains(&item.tax_rate) {
            return Err(ArtifactError::spec(
                at("tax_rate"),
                "must be 0 to 100 (percent)",
            ));
        }
        let net = item.quantity * item.unit_price * scale;
        if !net.is_finite() || net.abs() > MAX_MINOR_UNITS {
            return Err(ArtifactError::spec(
                at("unit_price"),
                "the line amount is out of range",
            ));
        }
        decimal(item.quantity)
            .ok_or_else(|| ArtifactError::spec(at("quantity"), "has too many digits"))?;
        let net = exact_line_minor(item.quantity, item.unit_price, decimals)
            .ok_or_else(|| ArtifactError::spec(at("unit_price"), "has too many digits"))?;
        lines.push(net);
        let rate_key = (item.tax_rate * 1000.0).round() as i64;
        taxes.entry(rate_key).or_default().0 += net;
    }
    for (rate_key, (net, tax)) in &mut taxes {
        // Tax is computed once per rate on the summed net, the usual rule for
        // VAT invoices, and rounded half away from zero.
        *tax = round_div(*net * i128::from(*rate_key), 100_000);
    }
    let subtotal: i128 = lines.iter().sum();
    let tax_total: i128 = taxes.values().map(|(_, tax)| tax).sum();
    Ok(Totals {
        lines,
        taxes,
        subtotal,
        total: subtotal + tax_total,
    })
}

/// `quantity x unit_price` in minor units, computed on the decimals the spec
/// wrote and rounded once, half away from zero. In floating point 1.005 is
/// 1.00499999...: an f64 product rounds half-cent lines the wrong way.
/// `None` if the digits do not fit (the f64 range check runs first).
fn exact_line_minor(quantity: f64, unit_price: f64, decimals: u8) -> Option<i128> {
    let (q, q_exp) = decimal(quantity)?;
    let (p, p_exp) = decimal(unit_price)?;
    let numerator = q
        .checked_mul(p)?
        .checked_mul(10i128.checked_pow(u32::from(decimals))?)?;
    Some(round_div(numerator, 10i128.checked_pow(q_exp + p_exp)?))
}

/// Decimal places a quantity or unit price may have.
const MAX_DECIMAL_PLACES: usize = 12;

/// A finite f64 as `mantissa x 10^-exponent`, from its shortest round-trip
/// form: the decimal the JSON spec wrote (`1.005` -> (1005, 3)).
fn decimal(value: f64) -> Option<(i128, u32)> {
    let text = value.to_string();
    let (whole, fraction) = text.split_once('.').unwrap_or((&text, ""));
    // More decimals than any price or quantity has; also keeps 10^exponent
    // and the product inside i128.
    if fraction.len() > MAX_DECIMAL_PLACES {
        return None;
    }
    let exponent = u32::try_from(fraction.len()).ok()?;
    let mantissa = format!("{whole}{fraction}").parse::<i128>().ok()?;
    Some((mantissa, exponent))
}

/// `numerator / denominator` rounded half away from zero (denominator > 0).
fn round_div(numerator: i128, denominator: i128) -> i128 {
    let half = denominator / 2;
    if numerator >= 0 {
        (numerator + half) / denominator
    } else {
        -((-numerator + half) / denominator)
    }
}

/// Formats minor units as an amount: `123456` with 2 decimals → "1,234.56".
/// Extra decimals a unit price may show beyond the currency's own, so a
/// price such as 0.2345 EUR is printed as it was given and the line amount
/// (quantity x unit price, rounded once) can be checked by the reader.
const MAX_EXTRA_UNIT_DECIMALS: u8 = 4;

/// The unit price in minor units, with the fewest decimals (at least the
/// currency's, at most [`MAX_EXTRA_UNIT_DECIMALS`] more) that show it exactly.
fn unit_price_minor(unit_price: f64, decimals: u8) -> (i128, u8) {
    let mut shown = (0, decimals);
    for extra in 0..=MAX_EXTRA_UNIT_DECIMALS {
        let places = decimals + extra;
        let scale = 10f64.powi(i32::from(places));
        let minor = (unit_price * scale).round();
        shown = (minor as i128, places);
        if (minor / scale - unit_price).abs() <= 1e-9 * unit_price.abs().max(1.0) {
            break;
        }
    }
    shown
}

fn format_amount(minor: i128, decimals: u8, style: NumberFormat) -> String {
    let (group, point) = match style {
        NumberFormat::Comma => (",", "."),
        NumberFormat::Dot => (".", ","),
        NumberFormat::Space => ("\u{202F}", ","),
    };
    let negative = minor < 0;
    let digits = minor.unsigned_abs().to_string();
    let decimals = usize::from(decimals);
    let padded = format!("{digits:0>width$}", width = decimals + 1);
    let (whole, fraction) = padded.split_at(padded.len() - decimals);
    let mut grouped = String::new();
    for (i, c) in whole.chars().enumerate() {
        if i > 0 && (whole.len() - i) % 3 == 0 {
            grouped.push_str(group);
        }
        grouped.push(c);
    }
    let mut out = String::new();
    if negative {
        out.push('-');
    }
    out.push_str(&grouped);
    if decimals > 0 {
        out.push_str(point);
        out.push_str(fraction);
    }
    out
}

/// A quantity or a rate with up to 3 decimals and no trailing zeros.
fn format_decimal(value: f64, style: NumberFormat) -> String {
    let text = format!("{value:.3}");
    let text = text.trim_end_matches('0').trim_end_matches('.');
    match style {
        NumberFormat::Comma => text.to_string(),
        NumberFormat::Dot | NumberFormat::Space => text.replace('.', ","),
    }
}

fn label(value: &Option<String>, default: &str) -> String {
    value
        .as_deref()
        .filter(|v| !v.trim().is_empty())
        .unwrap_or(default)
        .to_string()
}

fn invoice_job(invoice: Invoice, ctx: &Ctx<'_>) -> Result<Job> {
    let language = pdf::check_language(&invoice.language)?;
    required(&invoice.number, "number")?;
    required(&invoice.issue_date, "issue_date")?;
    let currency = invoice.currency.trim().to_ascii_uppercase();
    if currency.len() != 3 || !currency.bytes().all(|b| b.is_ascii_uppercase()) {
        return Err(ArtifactError::spec(
            "currency",
            "must be a three-letter ISO 4217 code such as \"EUR\" or \"USD\"",
        ));
    }
    if invoice.currency_decimals > MAX_CURRENCY_DECIMALS {
        return Err(ArtifactError::spec(
            "currency_decimals",
            format!("must be 0 to {MAX_CURRENCY_DECIMALS}"),
        ));
    }
    if invoice.items.is_empty() {
        return Err(ArtifactError::spec("items", "needs at least one line"));
    }
    at_most(&invoice.items, MAX_ITEMS, "items")?;
    at_most(&invoice.payment, MAX_LINES, "payment")?;
    let decimals = invoice.currency_decimals;
    let style = invoice.number_format;
    let money = |minor: i128| format!("{currency} {}", format_amount(minor, decimals, style));
    let totals = compute(&invoice.items, decimals)?;
    let items: Vec<Value> = invoice
        .items
        .iter()
        .zip(&totals.lines)
        .map(|(item, &net)| {
            let quantity = format_decimal(item.quantity, style);
            let quantity = match item.unit.as_deref().filter(|u| !u.trim().is_empty()) {
                Some(unit) => format!("{quantity} {unit}"),
                None => quantity,
            };
            let (unit_minor, unit_decimals) = unit_price_minor(item.unit_price, decimals);
            json!({
                "description": pdf::runs(&item.description),
                "quantity": quantity,
                "unit_price": format_amount(unit_minor, unit_decimals, style),
                "tax_rate": format!("{}%", format_decimal(item.tax_rate, style)),
                "amount": format_amount(net, decimals, style),
            })
        })
        .collect();
    let tax_name = label(&invoice.tax_name, "Tax");
    let taxes: Vec<Value> = totals
        .taxes
        .iter()
        .filter(|(rate, _)| **rate != 0)
        .map(|(rate, (_, tax))| {
            let rate = format_decimal(*rate as f64 / 1000.0, style);
            json!({ "label": format!("{tax_name} {rate}%"), "amount": money(*tax) })
        })
        .collect();
    let mut images = Images::default();
    let logo = match &invoice.logo {
        Some(path) => Some(images.add(ctx, path, "logo")?),
        None => None,
    };
    let labels = &invoice.labels;
    let title = label(&invoice.title, "Invoice");
    let data = json!({
        "lang": language,
        "paper": invoice.paper.typst_name(),
        "fonts": pdf::font_stack(FontChoice::Sans, &language),
        "meta_title": format!("{title} {}", invoice.number),
        "title": title,
        "number": invoice.number,
        "issue_date": invoice.issue_date,
        "due_date": invoice.due_date,
        "seller": party_json(&invoice.seller, "seller")?,
        "buyer": party_json(&invoice.buyer, "buyer")?,
        "items": items,
        "subtotal": money(totals.subtotal),
        "taxes": taxes,
        "total": money(totals.total),
        "payment": invoice.payment,
        "notes": invoice.notes.as_deref().map(pdf::runs),
        "logo": logo,
        "labels": {
            "from": label(&labels.from, "From"),
            "bill_to": label(&labels.bill_to, "Bill to"),
            "number": label(&labels.number, "Invoice no."),
            "issue_date": label(&labels.issue_date, "Date"),
            "due_date": label(&labels.due_date, "Due"),
            "description": label(&labels.description, "Description"),
            "quantity": label(&labels.quantity, "Qty"),
            "unit_price": label(&labels.unit_price, &format!("Unit price ({currency})")),
            "tax": label(&labels.tax, &tax_name),
            "amount": label(&labels.amount, &format!("Amount ({currency})")),
            "subtotal": label(&labels.subtotal, "Subtotal"),
            "total": label(&labels.total, "Total"),
            "payment": label(&labels.payment, "Payment details"),
        },
    });
    Ok(job(INVOICE, data, images.files))
}

// ------------------------------------------------------- other templates

fn certificate_job(certificate: Certificate) -> Result<Job> {
    let language = pdf::check_language(&certificate.language)?;
    required(&certificate.title, "title")?;
    required(&certificate.recipient, "recipient")?;
    required(&certificate.issuer, "issuer")?;
    at_most(&certificate.signatures, MAX_SIGNATURES, "signatures")?;
    let signatures: Vec<Value> = certificate
        .signatures
        .iter()
        .map(|s| json!({ "name": s.name, "role": s.role }))
        .collect();
    let data = json!({
        "lang": language,
        "paper": certificate.paper.typst_name(),
        "fonts": pdf::font_stack(FontChoice::Serif, &language),
        "meta_title": doc::plain(&certificate.title),
        "title": pdf::runs(&certificate.title),
        "subtitle": certificate.subtitle.as_deref().map(pdf::runs),
        "recipient": certificate.recipient,
        "body": pdf::runs(&certificate.body),
        "issuer": certificate.issuer,
        "date": certificate.date,
        "signatures": signatures,
    });
    Ok(job(CERTIFICATE, data, Vec::new()))
}

fn letter_job(letter: Letter) -> Result<Job> {
    let language = pdf::check_language(&letter.language)?;
    if letter.body.is_empty() {
        return Err(ArtifactError::spec("body", "needs at least one paragraph"));
    }
    at_most(&letter.body, MAX_PARAGRAPHS, "body")?;
    let sender = party_json(&letter.sender, "sender")?;
    let recipient = party_json(&letter.recipient, "recipient")?;
    let meta_title = match &letter.subject {
        Some(subject) => doc::plain(subject),
        None => format!("Letter to {}", letter.recipient.name),
    };
    let data = json!({
        "lang": language,
        "paper": letter.paper.typst_name(),
        "fonts": pdf::font_stack(letter.font, &language),
        "meta_title": meta_title,
        "sender": sender,
        "recipient": recipient,
        "date": letter.date,
        "subject": letter.subject.as_deref().map(pdf::runs),
        "opening": letter.opening,
        "body": letter.body.iter().map(|p| pdf::runs(p)).collect::<Vec<_>>(),
        "closing": label(&letter.closing, "Sincerely,"),
        "signature": label(&letter.signature, &letter.sender.name),
    });
    Ok(job(LETTER, data, Vec::new()))
}

fn card_job(card: BusinessCard) -> Result<Job> {
    let language = pdf::check_language(&card.language)?;
    required(&card.name, "name")?;
    at_most(&card.contacts, MAX_CONTACTS, "contacts")?;
    let contacts: Vec<Value> = card
        .contacts
        .iter()
        .map(|c| json!({ "label": c.label, "value": c.value }))
        .collect();
    let data = json!({
        "lang": language,
        "fonts": pdf::font_stack(FontChoice::Sans, &language),
        "meta_title": card.name,
        "name": card.name,
        "title": card.title,
        "company": card.company,
        "tagline": card.tagline,
        "contacts": contacts,
    });
    Ok(job(BUSINESS_CARD, data, Vec::new()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kinds::pdf::tests::{compact, pdf_title, read_pdf};
    use crate::paths::Root;

    fn make(spec: serde_json::Value) -> Result<Vec<u8>> {
        let dir = tempfile::tempdir().unwrap();
        make_in(spec, dir.path())
    }

    fn make_in(spec: serde_json::Value, dir: &std::path::Path) -> Result<Vec<u8>> {
        let root = Root::new(dir).unwrap();
        let spec: Spec = crate::kind::parse_spec(spec)?;
        let output = root.output("out.pdf", &["pdf"]).unwrap();
        let ctx = Ctx {
            root: &root,
            output: &output,
            extension: "pdf",
        };
        match Template::make(spec, &ctx)? {
            Produced::Bytes(bytes) => Ok(bytes),
            Produced::TempFile(_) => panic!("template writes bytes"),
        }
    }

    fn invoice(items: serde_json::Value) -> serde_json::Value {
        serde_json::json!({
            "template": "invoice",
            "number": "2026-0042",
            "issue_date": "18 December 2026",
            "due_date": "17 January 2027",
            "seller": { "name": "Acme SARL", "address": ["1 Rue X", "75002 Paris"], "tax_id": "FR123" },
            "buyer": { "name": "Globex Ltd", "email": "ap@globex.example" },
            "currency": "eur",
            "items": items,
            "payment": ["IBAN FR76 0000 0000 0000"],
            "notes": "Thank you for your **business**.",
            "tax_name": "VAT",
        })
    }

    #[test]
    fn half_cent_lines_round_half_away_from_zero() {
        assert_eq!(exact_line_minor(1.0, 1.005, 2), Some(101));
        assert_eq!(exact_line_minor(1.0, 0.145, 2), Some(15));
        assert_eq!(exact_line_minor(10.0, 0.125, 2), Some(125));
        assert_eq!(exact_line_minor(3.0, 19.9, 2), Some(5970));
        assert_eq!(exact_line_minor(1.0, -1.005, 2), Some(-101));
        assert_eq!(exact_line_minor(12.5, 120.0, 0), Some(1500));
        assert_eq!(decimal(1e20), Some((100_000_000_000_000_000_000, 0)));
        assert_eq!(decimal(1e-300), None);
    }

    #[test]
    fn unit_prices_finer_than_the_currency_are_shown_as_given() {
        assert_eq!(unit_price_minor(0.2345, 2), (2345, 4));
        assert_eq!(unit_price_minor(19.9, 2), (1990, 2));
        assert_eq!(unit_price_minor(120.0, 0), (120, 0));
        // Beyond four extra decimals the price is rounded at that precision.
        assert_eq!(unit_price_minor(0.123456789, 2), (123457, 6));
        // Quantity 1000 at 0.2345 is 234.50: the printed unit price must
        // reproduce it, which 0.23 would not.
        assert_eq!(format_amount(2345, 4, NumberFormat::Comma), "0.2345");
    }

    #[test]
    fn invoice_totals_are_computed_by_the_tool_and_printed() {
        let pdf = make(invoice(serde_json::json!([
            { "description": "Consulting", "quantity": 12.5, "unit": "h", "unit_price": 120, "tax_rate": 20 },
            { "description": "Licence", "unit_price": 999.99, "tax_rate": 20 },
            { "description": "Book", "quantity": 3, "unit_price": 19.9, "tax_rate": 5.5 },
            { "description": "Loyalty discount", "unit_price": -50, "tax_rate": 20 },
        ])))
        .unwrap();
        // 12.5 × 120 = 1500.00; 999.99; 3 × 19.90 = 59.70; −50.00.
        // Net at 20 %: 2449.99 → VAT 490.00 (489.998); at 5.5 %: 59.70 → 3.28 (3.2835).
        // Subtotal 2509.69, total 2509.69 + 490.00 + 3.28 = 3002.97.
        let (pages, text) = read_pdf(&pdf);
        assert_eq!(pages, 1);
        for needle in [
            "Invoice",
            "2026-0042",
            "AcmeSARL",
            "GlobexLtd",
            "1,500.00",
            "999.99",
            "59.70",
            "-50.00",
            "EUR2,509.69",
            "VAT20%",
            "EUR490.00",
            "VAT5.5%",
            "EUR3.28",
            "EUR3,002.97",
            "12.5h",
            "IBANFR76",
            "Thankyouforyourbusiness.",
        ] {
            assert!(text.contains(needle), "missing {needle} in {text}");
        }
        assert_eq!(pdf_title(&pdf).as_deref(), Some("Invoice 2026-0042"));
    }

    #[test]
    fn invoice_arithmetic_rounds_per_rate_in_minor_units() {
        let items: Vec<LineItem> = serde_json::from_value(serde_json::json!([
            { "description": "a", "quantity": 3, "unit_price": 0.1, "tax_rate": 19 },
            { "description": "b", "quantity": 1, "unit_price": 0.05, "tax_rate": 19 },
        ]))
        .unwrap();
        let totals = compute(&items, 2).unwrap();
        assert_eq!(totals.lines, vec![30, 5]);
        assert_eq!(totals.subtotal, 35);
        // 35 × 19 % = 6.65 cents → 7.
        assert_eq!(totals.taxes.get(&19_000), Some(&(35, 7)));
        assert_eq!(totals.total, 42);
        let yen = compute(&items, 0).unwrap();
        assert_eq!(yen.lines, vec![0, 0]);
        assert_eq!(
            format_amount(123_456_789, 2, NumberFormat::Comma),
            "1,234,567.89"
        );
        assert_eq!(format_amount(-5, 2, NumberFormat::Dot), "-0,05");
        assert_eq!(format_amount(1_000, 0, NumberFormat::Space), "1\u{202F}000");
        assert_eq!(format_decimal(7.5, NumberFormat::Dot), "7,5");
        assert_eq!(round_div(-15, 10), -2);
    }

    #[test]
    fn invoice_refuses_bad_numbers_and_codes() {
        let line = |q: f64, p: f64, t: f64| serde_json::json!([{ "description": "x", "quantity": q, "unit_price": p, "tax_rate": t }]);
        let cases = [
            (invoice(line(0.0, 1.0, 0.0)), "items[0].quantity"),
            (invoice(line(1.0, 1.0, 120.0)), "items[0].tax_rate"),
            (invoice(line(1.0, 1e20, 0.0)), "items[0].unit_price"),
            (invoice(serde_json::json!([])), "items"),
        ];
        for (spec, field) in cases {
            let error = make(spec.clone()).unwrap_err();
            assert!(error.to_string().contains(field), "{spec}: {error}");
        }
        let mut bad_currency = invoice(line(1.0, 1.0, 0.0));
        bad_currency["currency"] = serde_json::json!("euro");
        assert!(
            make(bad_currency)
                .unwrap_err()
                .to_string()
                .contains("currency")
        );
        let mut unknown = invoice(line(1.0, 1.0, 0.0));
        unknown["discount"] = serde_json::json!(5);
        assert!(make(unknown).unwrap_err().to_string().contains("discount"));
    }

    #[test]
    fn invoice_labels_logo_and_number_style_apply() {
        let dir = tempfile::tempdir().unwrap();
        image::RgbImage::from_pixel(30, 10, image::Rgb([0, 0, 0]))
            .save_with_format(dir.path().join("logo.png"), image::ImageFormat::Png)
            .unwrap();
        let mut spec = invoice(serde_json::json!([
            { "description": "Beratung", "quantity": 1000, "unit_price": 1.5, "tax_rate": 19 }
        ]));
        spec["logo"] = serde_json::json!("logo.png");
        spec["title"] = serde_json::json!("Rechnung");
        spec["number_format"] = serde_json::json!("1.234,56");
        spec["labels"] = serde_json::json!({ "total": "Gesamtbetrag" });
        spec["language"] = serde_json::json!("de");
        let pdf = make_in(spec, dir.path()).unwrap();
        let (_, text) = read_pdf(&pdf);
        for needle in ["Rechnung", "Gesamtbetrag", "EUR1.785,00", "1.500,00"] {
            assert!(text.contains(needle), "missing {needle} in {text}");
        }
    }

    #[test]
    fn certificate_letter_and_card_render_their_text() {
        let certificate = make(serde_json::json!({
            "template": "certificate",
            "title": "Certificate of Completion",
            "subtitle": "This certifies that",
            "recipient": "Grace Hopper",
            "body": "has completed the **Advanced Compilers** course.",
            "issuer": "Nod Academy",
            "date": "18 December 2026",
            "signatures": [{ "name": "Ada Lovelace", "role": "Director" }, { "name": "Alan Turing" }],
        }))
        .unwrap();
        let (pages, text) = read_pdf(&certificate);
        assert_eq!(pages, 1);
        for needle in [
            "CertificateofCompletion",
            "GraceHopper",
            "AdvancedCompilers",
            "NodAcademy",
            "Director",
            "AlanTuring",
        ] {
            assert!(text.contains(needle), "missing {needle} in {text}");
        }

        let letter = make(serde_json::json!({
            "template": "letter",
            "sender": { "name": "Ada Lovelace", "address": ["12 St James's Square", "London"] },
            "recipient": { "name": "Charles Babbage", "address": ["1 Dorset Street"] },
            "date": "18 December 2026",
            "subject": "The *Analytical* Engine",
            "opening": "Dear Charles,",
            "body": ["First paragraph with **bold**.", "Second paragraph."],
            "closing": "Yours,",
            "font": "serif",
        }))
        .unwrap();
        let (_, text) = read_pdf(&letter);
        for needle in [
            "AdaLovelace",
            "CharlesBabbage",
            "TheAnalyticalEngine",
            "DearCharles,",
            "Firstparagraphwithbold.",
            "Secondparagraph.",
            "Yours,",
        ] {
            assert!(text.contains(needle), "missing {needle} in {text}");
        }
        assert_eq!(pdf_title(&letter).as_deref(), Some("The Analytical Engine"));

        let card = make(serde_json::json!({
            "template": "business_card",
            "name": "Ada Lovelace",
            "title": "Chief Analyst",
            "company": "Analytical Engines Ltd",
            "contacts": [{ "label": "Email", "value": "ada@example.com" }, { "label": "Phone", "value": "+44 20 0000 0000" }],
        }))
        .unwrap();
        let doc = lopdf::Document::load_mem(&card).unwrap();
        assert_eq!(doc.get_pages().len(), 1);
        let (_, text) = read_pdf(&card);
        for needle in [
            "AdaLovelace",
            "ChiefAnalyst",
            "ada@example.com",
            "+442000000000",
        ] {
            assert!(text.contains(needle), "missing {needle} in {text}");
        }
    }

    #[test]
    fn template_text_is_never_typst_code() {
        let hostile = "#panic(\"x\") ]#read(\"/etc/passwd\")[ $y$ @ref <l> \\";
        let pdf = make(serde_json::json!({
            "template": "certificate",
            "title": "T",
            "recipient": hostile,
            "body": "b",
            "issuer": hostile,
            "signatures": [{ "name": hostile }],
        }))
        .unwrap();
        let (_, text) = read_pdf(&pdf);
        assert!(text.contains(&compact(hostile)), "{text}");
    }

    #[test]
    fn unknown_templates_and_limits_are_refused() {
        assert!(make(serde_json::json!({ "template": "resume", "name": "x" })).is_err());
        let contacts: Vec<_> = (0..7)
            .map(|i| serde_json::json!({ "label": "l", "value": i.to_string() }))
            .collect();
        let error = make(
            serde_json::json!({ "template": "business_card", "name": "x", "contacts": contacts }),
        )
        .unwrap_err();
        assert!(error.to_string().contains("contacts"), "{error}");
        let error = make(serde_json::json!({
            "template": "letter",
            "sender": { "name": "a" }, "recipient": { "name": "b" }, "body": []
        }))
        .unwrap_err();
        assert!(error.to_string().contains("body"), "{error}");
    }
}
