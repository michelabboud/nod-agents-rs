//! `email`: an e-mail draft (.eml) that a mail app opens, ready to review
//! and send.
//!
//! The MIME body is built by `mail-builder` (RFC 2047 encoded words,
//! RFC 2231 file names, quoted-printable or base64 as the content needs).
//! The header block is written here from mail-builder's own header types,
//! because its message writer always adds the current time as `Date` and a
//! hostname-based `Message-ID`: a draft gets a `Date` only when the spec
//! gives one, and its Message-ID and MIME boundaries are derived from the
//! content, so the same spec gives the same file. `X-Unsent: 1` makes
//! Outlook open the file as a draft to send.
//!
//! Every header value is refused if it holds a control character (CR or LF
//! would start a new header), and an attachment must be a file in the
//! working folder.

use std::path::Path;

use mail_builder::MessageBuilder;
use mail_builder::headers::Header;
use mail_builder::headers::address::Address;
use mail_builder::headers::content_type::ContentType;
use mail_builder::headers::date::Date;
use mail_builder::headers::message_id::MessageId;
use mail_builder::headers::text::Text;
use mail_builder::mime::MimePart;
use maud::{DOCTYPE, Html, html};
use schemars::JsonSchema;
use serde::Deserialize;

use crate::doc::{self, Block, ListItem, Span};
use crate::error::{ArtifactError, Result};
use crate::kind::{Ctx, Kind, Produced};
use crate::limits;

/// Most recipients across to, cc and bcc.
pub const MAX_RECIPIENTS: usize = 100;
/// Most attachments.
pub const MAX_ATTACHMENTS: usize = 50;
/// Most bytes of attachments together (what common mail servers accept).
pub const MAX_ATTACHMENT_BYTES: u64 = 25 * 1024 * 1024;
/// Longest body text, in bytes.
pub const MAX_BODY_BYTES: usize = 2 * 1024 * 1024;
/// Longest subject or display name, in bytes.
pub const MAX_HEADER_TEXT_BYTES: usize = 1000;
/// Longest e-mail address (RFC 5321 path limit).
pub const MAX_ADDRESS_BYTES: usize = 254;

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Spec {
    /// Sender.
    pub from: Mailbox,
    /// Main recipients; at least one of to, cc or bcc is needed.
    #[serde(default)]
    pub to: Vec<Mailbox>,
    /// Copy recipients.
    #[serde(default)]
    pub cc: Vec<Mailbox>,
    /// Blind-copy recipients (kept in the draft; mail apps drop the header
    /// when they send).
    #[serde(default)]
    pub bcc: Vec<Mailbox>,
    /// Where replies should go, when not to the sender.
    #[serde(default)]
    pub reply_to: Option<Mailbox>,
    /// Subject line.
    pub subject: String,
    /// The message body as plain text. With `markdown: true` it is read as
    /// Markdown and an HTML version is added beside it.
    pub text: String,
    /// Also add an HTML version rendered from `text` as Markdown (headings,
    /// lists, tables, bold, links). Raw HTML in the text is shown as text,
    /// never run. Default false.
    #[serde(default)]
    pub markdown: bool,
    /// Files from the working folder to attach.
    #[serde(default)]
    pub attachments: Vec<Attachment>,
    /// Date of the message, with a zone: "2026-12-18T09:30:00Z" or
    /// "2026-12-18T10:30:00+01:00". Default: no Date header (a draft; the
    /// mail app sets it when sending).
    #[serde(default)]
    pub date: Option<String>,
}

/// An address, written either as a plain string ("ada@example.com") or as
/// an object with a display name.
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(untagged)]
pub enum Mailbox {
    /// Just the address.
    Address(String),
    /// Address with a display name.
    Named(NamedMailbox),
}

/// `{"name": "Ada Lovelace", "email": "ada@example.com"}`.
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct NamedMailbox {
    /// Display name, for example "Ada Lovelace".
    #[serde(default)]
    pub name: Option<String>,
    /// The address, for example "ada@example.com".
    pub email: String,
}

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Attachment {
    /// Path of the file, relative to the working folder.
    pub path: String,
    /// File name shown to the recipient. Default: the file's own name.
    #[serde(default)]
    pub name: Option<String>,
}

pub struct Email;

impl Kind for Email {
    const NAME: &'static str = "email";
    const SUMMARY: &'static str =
        "An e-mail draft (.eml) with recipients, plain text or Markdown body, and attachments.";
    const EXTENSIONS: &'static [&'static str] = &["eml"];
    type Spec = Spec;

    fn make(spec: Spec, ctx: &Ctx<'_>) -> Result<Produced> {
        let attachments = load_attachments(&spec.attachments, ctx)?;
        render(&spec, attachments).map(Produced::Bytes)
    }
}

/// An attachment read from disk.
struct Loaded {
    name: String,
    content_type: &'static str,
    bytes: Vec<u8>,
}

fn load_attachments(list: &[Attachment], ctx: &Ctx<'_>) -> Result<Vec<Loaded>> {
    if list.len() > MAX_ATTACHMENTS {
        return Err(ArtifactError::limit(format!(
            "more than {MAX_ATTACHMENTS} attachments"
        )));
    }
    let mut total: u64 = 0;
    let mut out = Vec::with_capacity(list.len());
    for (index, attachment) in list.iter().enumerate() {
        let field = format!("attachments[{index}]");
        let real = ctx.root.input(&attachment.path)?;
        limits::check_size(&real, limits::MAX_INPUT_BYTES, &attachment.path)?;
        total = total.saturating_add(std::fs::metadata(&real)?.len());
        if total > MAX_ATTACHMENT_BYTES {
            return Err(ArtifactError::limit(format!(
                "the attachments add up to more than {MAX_ATTACHMENT_BYTES} bytes"
            )));
        }
        let name = match &attachment.name {
            Some(name) => file_name(&format!("{field}.name"), name)?,
            None => file_name(
                &format!("{field}.path"),
                &Path::new(&attachment.path)
                    .file_name()
                    .map(|n| n.to_string_lossy().into_owned())
                    .unwrap_or_default(),
            )?,
        };
        let bytes = std::fs::read(&real)?;
        if bytes.len() as u64 > MAX_ATTACHMENT_BYTES {
            return Err(ArtifactError::limit(format!(
                "`{}` grew past {MAX_ATTACHMENT_BYTES} bytes while it was read",
                attachment.path
            )));
        }
        out.push(Loaded {
            content_type: content_type_for(&name),
            name,
            bytes,
        });
    }
    Ok(out)
}

fn render(spec: &Spec, attachments: Vec<Loaded>) -> Result<Vec<u8>> {
    let from = mailbox("from", &spec.from)?;
    let to = mailboxes("to", &spec.to)?;
    let cc = mailboxes("cc", &spec.cc)?;
    let bcc = mailboxes("bcc", &spec.bcc)?;
    if to.is_empty() && cc.is_empty() && bcc.is_empty() {
        return Err(ArtifactError::spec(
            "to",
            "give at least one recipient in to, cc or bcc",
        ));
    }
    if to.len() + cc.len() + bcc.len() > MAX_RECIPIENTS {
        return Err(ArtifactError::limit(format!(
            "more than {MAX_RECIPIENTS} recipients"
        )));
    }
    let reply_to = match &spec.reply_to {
        Some(m) => Some(mailbox("reply_to", m)?),
        None => None,
    };
    let subject = header_text("subject", &spec.subject)?;
    if spec.text.len() > MAX_BODY_BYTES {
        return Err(ArtifactError::limit(format!(
            "text is longer than {MAX_BODY_BYTES} bytes"
        )));
    }
    let body_text = spec.text.replace("\r\n", "\n").replace('\r', "\n");
    if body_text.trim().is_empty() && attachments.is_empty() {
        return Err(ArtifactError::spec("text", "is empty"));
    }
    let date = match &spec.date {
        Some(raw) => Some(Date::new(epoch_seconds(raw).ok_or_else(|| {
            ArtifactError::spec(
                "date",
                format!("`{raw}` is not a time with a zone, like \"2026-12-18T09:30:00Z\""),
            )
        })?)),
        None => None,
    };
    let html = spec
        .markdown
        .then(|| html_from_markdown(&subject, &body_text));

    // Everything that makes the message, hashed for its Message-ID and
    // boundaries.
    let mut hasher = Fnv128::new();
    for part in [
        from.1.as_str(),
        subject.as_str(),
        body_text.as_str(),
        spec.date.as_deref().unwrap_or(""),
    ] {
        hasher.write(part.as_bytes());
        hasher.write(&[0xff]);
    }
    for (_, address) in to.iter().chain(&cc).chain(&bcc) {
        hasher.write(address.as_bytes());
        hasher.write(&[0xfe]);
    }
    for attachment in &attachments {
        hasher.write(attachment.name.as_bytes());
        hasher.write(&attachment.bytes);
    }
    let digest = hasher.finish();
    let boundary = unique_boundary(digest, &body_text, html.as_deref());
    let domain = from.1.rsplit('@').next().unwrap_or("nod-artifacts.invalid");
    let message_id = format!("{digest:032x}@{domain}");

    let mut out: Vec<u8> = Vec::new();
    write_header(&mut out, "From", &to_address(&from));
    if let Some(reply_to) = &reply_to {
        write_header(&mut out, "Reply-To", &to_address(reply_to));
    }
    for (name, list) in [("To", &to), ("Cc", &cc), ("Bcc", &bcc)] {
        if !list.is_empty() {
            let addresses = Address::new_list(list.iter().map(to_address).collect());
            write_header(&mut out, name, &addresses);
        }
    }
    write_header(&mut out, "Subject", &Text::new(subject.as_str()));
    if let Some(date) = &date {
        write_header(&mut out, "Date", date);
    }
    write_header(&mut out, "Message-ID", &MessageId::new(message_id.as_str()));
    out.extend_from_slice(b"MIME-Version: 1.0\r\nX-Unsent: 1\r\n");

    let text_part = MimePart::new("text/plain", body_text.as_str());
    let content = match &html {
        Some(html) => MimePart::new(
            ContentType::new("multipart/alternative")
                .attribute("boundary", format!("{boundary}-alt")),
            vec![text_part, MimePart::new("text/html", html.as_str())],
        ),
        None => text_part,
    };
    let body = if attachments.is_empty() {
        content
    } else {
        let mut parts = Vec::with_capacity(attachments.len() + 1);
        parts.push(content);
        for attachment in attachments {
            parts.push(
                MimePart::new(attachment.content_type, attachment.bytes)
                    .attachment(attachment.name),
            );
        }
        MimePart::new(
            ContentType::new("multipart/mixed").attribute("boundary", format!("{boundary}-mix")),
            parts,
        )
    };
    MessageBuilder::new().body(body).serialize_body(&mut out);
    Ok(out)
}

fn write_header(out: &mut Vec<u8>, name: &str, value: &impl Header) {
    out.extend_from_slice(name.as_bytes());
    out.extend_from_slice(b": ");
    value.write_header(out, name.len() + 2);
}

/// (display name, address), both checked.
type Checked = (Option<String>, String);

fn to_address(mailbox: &Checked) -> Address<'static> {
    Address::new_address(mailbox.0.clone(), mailbox.1.clone())
}

fn mailboxes(field: &str, list: &[Mailbox]) -> Result<Vec<Checked>> {
    list.iter()
        .enumerate()
        .map(|(index, m)| mailbox(&format!("{field}[{index}]"), m))
        .collect()
}

fn mailbox(field: &str, mailbox: &Mailbox) -> Result<Checked> {
    match mailbox {
        Mailbox::Address(email) => Ok((None, address(field, email)?)),
        Mailbox::Named(NamedMailbox { name, email }) => {
            let name = match name {
                Some(name) => {
                    let name = header_text(&format!("{field}.name"), name)?;
                    (!name.is_empty()).then_some(name)
                }
                None => None,
            };
            Ok((name, address(&format!("{field}.email"), email)?))
        }
    }
}

/// A minimal address check: one `@` with text on both sides, no spaces,
/// control characters or the characters that delimit addresses in a header.
fn address(field: &str, raw: &str) -> Result<String> {
    let value = raw.trim();
    let valid = value.len() <= MAX_ADDRESS_BYTES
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

/// A header value: no control characters at all (CR or LF would end the
/// header and start another), length capped.
fn header_text(field: &str, raw: &str) -> Result<String> {
    if raw.len() > MAX_HEADER_TEXT_BYTES {
        return Err(ArtifactError::limit(format!(
            "{field} is longer than {MAX_HEADER_TEXT_BYTES} bytes"
        )));
    }
    if raw.chars().any(char::is_control) {
        return Err(ArtifactError::spec(
            field,
            "contains a line break or control character; header values are one line",
        ));
    }
    Ok(raw.trim().to_string())
}

fn file_name(field: &str, raw: &str) -> Result<String> {
    let value = header_text(field, raw)?;
    if value.is_empty() || value.contains(['/', '\\']) || value == "." || value == ".." {
        return Err(ArtifactError::spec(
            field,
            "must be a plain file name such as \"report.pdf\"",
        ));
    }
    Ok(value)
}

/// The MIME type for a file name's extension; unknown types are sent as
/// generic binary data.
fn content_type_for(name: &str) -> &'static str {
    let extension = Path::new(name)
        .extension()
        .map(|e| e.to_string_lossy().to_ascii_lowercase())
        .unwrap_or_default();
    match extension.as_str() {
        "pdf" => "application/pdf",
        "txt" | "md" | "log" => "text/plain",
        "csv" => "text/csv",
        "html" | "htm" => "text/html",
        "json" => "application/json",
        "xml" => "application/xml",
        "png" => "image/png",
        "jpg" | "jpeg" => "image/jpeg",
        "gif" => "image/gif",
        "webp" => "image/webp",
        "svg" => "image/svg+xml",
        "zip" => "application/zip",
        "gz" | "tgz" => "application/gzip",
        "docx" => "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
        "xlsx" => "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        "pptx" => "application/vnd.openxmlformats-officedocument.presentationml.presentation",
        "ics" => "text/calendar",
        "vcf" => "text/vcard",
        "mp3" => "audio/mpeg",
        "mp4" => "video/mp4",
        "epub" => "application/epub+zip",
        "sqlite" | "db" => "application/vnd.sqlite3",
        _ => "application/octet-stream",
    }
}

/// A MIME boundary derived from the content that occurs in no text part.
/// Binary attachments are base64, whose alphabet has no `_`; text
/// attachments go out as 7-bit text, and the boundary carries a hash of the
/// whole content, so none of them can hold it by chance.
fn unique_boundary(digest: u128, text: &str, html: Option<&str>) -> String {
    let mut attempt: u32 = 0;
    loop {
        let boundary = format!("=_nod_{:032x}_{attempt}", digest);
        let clashes = text.contains(&boundary) || html.is_some_and(|h| h.contains(&boundary));
        if !clashes {
            return boundary;
        }
        attempt += 1;
    }
}

/// Seconds since the Unix epoch of "YYYY-MM-DDTHH:MM[:SS](Z|±HH:MM)".
fn epoch_seconds(raw: &str) -> Option<i64> {
    let raw = raw.trim();
    let (date, time) = raw.split_once(['T', ' '])?;
    let mut parts = date.split('-');
    let year: i64 = fixed(parts.next()?, 4)?;
    let month: i64 = fixed(parts.next()?, 2)?;
    let day: i64 = fixed(parts.next()?, 2)?;
    if parts.next().is_some() || !(1..=12).contains(&month) || !(1..=31).contains(&day) {
        return None;
    }
    let (clock, offset) = if let Some(clock) = time.strip_suffix(['Z', 'z']) {
        (clock, 0)
    } else {
        let position = time.rfind(['+', '-'])?;
        let (clock, zone) = time.split_at(position);
        let sign = if zone.starts_with('-') { -1 } else { 1 };
        let (h, m) = zone.get(1..)?.split_once(':')?;
        let (h, m): (i64, i64) = (fixed(h, 2)?, fixed(m, 2)?);
        if h > 23 || m > 59 {
            return None;
        }
        (clock, sign * (h * 3600 + m * 60))
    };
    let mut clock_parts = clock.split(':');
    let hour: i64 = fixed(clock_parts.next()?, 2)?;
    let minute: i64 = fixed(clock_parts.next()?, 2)?;
    let second: i64 = match clock_parts.next() {
        Some(s) => fixed(s, 2)?,
        None => 0,
    };
    if clock_parts.next().is_some() || hour > 23 || minute > 59 || second > 59 {
        return None;
    }
    let leap = (year % 4 == 0 && year % 100 != 0) || year % 400 == 0;
    let max_day = match month {
        4 | 6 | 9 | 11 => 30,
        2 if leap => 29,
        2 => 28,
        _ => 31,
    };
    if day > max_day {
        return None;
    }
    // Days since 1970-01-01 (Howard Hinnant's algorithm).
    let y = if month <= 2 { year - 1 } else { year };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let doy = (153 * (if month > 2 { month - 3 } else { month + 9 }) + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe - 719_468;
    Some(days * 86_400 + hour * 3600 + minute * 60 + second - offset)
}

fn fixed<T: std::str::FromStr>(part: &str, width: usize) -> Option<T> {
    (part.len() == width && part.bytes().all(|b| b.is_ascii_digit()))
        .then(|| part.parse().ok())
        .flatten()
}

/// FNV-1a with a 128-bit state: stable everywhere, enough to keep
/// identifiers apart (not a security hash).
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

/// Renders the body as Markdown into a small HTML document. All text goes
/// through maud's escaping; links survive only for http, https and mailto.
fn html_from_markdown(subject: &str, text: &str) -> String {
    let blocks = doc::markdown_blocks(text);
    let page = html! {
        (DOCTYPE)
        html {
            head {
                meta charset="utf-8";
                meta name="viewport" content="width=device-width, initial-scale=1";
                title { (subject) }
            }
            body style="font-family: -apple-system, 'Segoe UI', Roboto, Helvetica, Arial, sans-serif; line-height: 1.5; color: #1f2328;" {
                @for block in &blocks { (render_block(block)) }
            }
        }
    };
    page.into_string()
}

fn render_block(block: &Block) -> Html {
    match block {
        Block::Heading { level, text } => {
            let inner = render_spans(text);
            match level {
                1 => html! { h1 { (inner) } },
                2 => html! { h2 { (inner) } },
                3 => html! { h3 { (inner) } },
                4 => html! { h4 { (inner) } },
                5 => html! { h5 { (inner) } },
                _ => html! { h6 { (inner) } },
            }
        }
        Block::Paragraph { text } => html! { p { (render_spans(text)) } },
        Block::List { items, ordered } => render_list(items, *ordered),
        Block::Table {
            header,
            rows,
            caption,
        } => html! {
            table style="border-collapse: collapse;" {
                @if let Some(caption) = caption { caption { (render_spans(caption)) } }
                @if !header.is_empty() {
                    thead { tr { @for cell in header {
                        th style="border: 1px solid #d0d7de; padding: 4px 8px; text-align: left;" { (render_spans(cell)) }
                    } } }
                }
                tbody { @for row in rows { tr { @for cell in row {
                    td style="border: 1px solid #d0d7de; padding: 4px 8px;" { (render_spans(cell)) }
                } } } }
            }
        },
        Block::Image { path, caption, .. } => {
            let label = caption.as_deref().unwrap_or(path);
            html! { p { "[image: " (label) "]" } }
        }
        Block::Quote { text } => html! {
            blockquote style="margin: 0 0 0 0.8em; padding-left: 0.8em; border-left: 3px solid #d0d7de; color: #57606a;" {
                (render_spans(text))
            }
        },
        Block::Code { text, .. } => html! {
            pre style="background: #f6f8fa; padding: 8px; overflow-x: auto;" { code { (text) } }
        },
        Block::Divider => html! { hr; },
        Block::PageBreak => html! {},
        Block::Markdown { text } => html! { p { (text) } },
    }
}

fn render_list(items: &[ListItem], ordered: bool) -> Html {
    let inner = html! {
        @for item in items {
            li {
                (render_spans(item.text()))
                @if !item.children().is_empty() { (render_list(item.children(), ordered)) }
            }
        }
    };
    if ordered {
        html! { ol { (inner) } }
    } else {
        html! { ul { (inner) } }
    }
}

fn render_spans(text: &str) -> Html {
    let spans = doc::spans(text);
    html! { @for span in &spans { (render_span(span)) } }
}

fn render_span(span: &Span) -> Html {
    let lines: Vec<&str> = span.text.split('\n').collect();
    let mut markup = html! {
        @for (index, line) in lines.iter().enumerate() {
            @if index > 0 { br; }
            (line)
        }
    };
    if span.code {
        markup = html! { code { (markup) } };
    }
    if span.bold {
        markup = html! { strong { (markup) } };
    }
    if span.italic {
        markup = html! { em { (markup) } };
    }
    if span.strike {
        markup = html! { s { (markup) } };
    }
    if let Some(link) = &span.link {
        markup = html! { a href=(link) { (markup) } };
    }
    markup
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::paths::Root;

    fn spec(value: serde_json::Value) -> Spec {
        crate::kind::parse_spec(value).unwrap()
    }

    fn make(value: serde_json::Value) -> Result<String> {
        render(&spec(value), Vec::new()).map(|b| String::from_utf8(b).unwrap())
    }

    /// Splits a message into its unfolded headers and its body, checking
    /// that every line ends in CRLF.
    fn split(message: &str) -> (Vec<(String, String)>, String) {
        assert!(!message.replace("\r\n", "").contains('\n'), "bare LF");
        let (head, body) = message.split_once("\r\n\r\n").expect("no blank line");
        let unfolded = head.replace("\r\n ", " ").replace("\r\n\t", " ");
        let headers = unfolded
            .split("\r\n")
            .map(|line| {
                let (name, value) = line
                    .split_once(": ")
                    .unwrap_or_else(|| panic!("bad header {line:?}"));
                (name.to_string(), value.to_string())
            })
            .collect();
        (headers, body.to_string())
    }

    fn header<'a>(headers: &'a [(String, String)], name: &str) -> Option<&'a str> {
        headers
            .iter()
            .find(|(n, _)| n.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }

    /// The parts of a multipart body, given its boundary.
    fn parts(body: &str, boundary: &str) -> Vec<String> {
        let delimiter = format!("--{boundary}");
        let mut pieces: Vec<&str> = body.split(&delimiter).collect();
        assert!(pieces.len() >= 3, "no parts for {boundary}");
        pieces.remove(0);
        let last = pieces.pop().unwrap();
        assert!(last.starts_with("--"), "missing close delimiter");
        pieces
            .into_iter()
            .map(|p| p.trim_start_matches("\r\n").to_string())
            .collect()
    }

    fn boundary_of(content_type: &str) -> String {
        let start = content_type.find("boundary=").unwrap() + "boundary=".len();
        content_type[start..]
            .trim_matches('"')
            .split(['"', ';'])
            .next()
            .unwrap()
            .to_string()
    }

    fn base64_decode(text: &str) -> Vec<u8> {
        const TABLE: &[u8; 64] =
            b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
        let mut out = Vec::new();
        let mut buffer = 0u32;
        let mut bits = 0;
        for byte in text
            .bytes()
            .filter(|b| !b.is_ascii_whitespace() && *b != b'=')
        {
            let value = TABLE.iter().position(|t| *t == byte).expect("not base64") as u32;
            buffer = (buffer << 6) | value;
            bits += 6;
            if bits >= 8 {
                bits -= 8;
                out.push((buffer >> bits) as u8);
            }
        }
        out
    }

    #[test]
    fn a_plain_draft_has_its_headers_and_no_date() {
        let message = make(serde_json::json!({
            "from": { "name": "Ada Lovelace", "email": "ada@example.com" },
            "to": ["bob@example.com", { "name": "Carol", "email": "carol@example.org" }],
            "cc": ["dan@example.com"],
            "bcc": ["eve@example.com"],
            "reply_to": "replies@example.com",
            "subject": "Quarterly numbers",
            "text": "Hi all,\n\nNumbers attached.\n",
        }))
        .unwrap();
        let (headers, body) = split(&message);
        assert_eq!(
            header(&headers, "From"),
            Some("\"Ada Lovelace\" <ada@example.com>")
        );
        let to = header(&headers, "To").unwrap();
        assert!(
            to.contains("<bob@example.com>") && to.contains("\"Carol\" <carol@example.org>"),
            "{to}"
        );
        assert_eq!(header(&headers, "Cc"), Some("<dan@example.com>"));
        assert_eq!(header(&headers, "Bcc"), Some("<eve@example.com>"));
        assert_eq!(header(&headers, "Reply-To"), Some("<replies@example.com>"));
        assert_eq!(header(&headers, "Subject"), Some("Quarterly numbers"));
        assert_eq!(header(&headers, "X-Unsent"), Some("1"));
        assert_eq!(header(&headers, "Date"), None);
        assert!(
            header(&headers, "Message-ID")
                .unwrap()
                .ends_with("@example.com>")
        );
        assert!(
            header(&headers, "Content-Type")
                .unwrap()
                .starts_with("text/plain")
        );
        assert!(body.contains("Numbers attached."), "{message}");
    }

    #[test]
    fn the_same_spec_gives_the_same_bytes() {
        let value = serde_json::json!({
            "from": "a@example.com", "to": ["b@example.com"], "subject": "S",
            "text": "**hi**", "markdown": true, "date": "2026-12-18T10:30:00+01:00",
        });
        let first = make(value.clone()).unwrap();
        assert_eq!(first, make(value).unwrap());
        let (headers, _) = split(&first);
        assert_eq!(
            header(&headers, "Date"),
            Some("Fri, 18 Dec 2026 09:30:00 +0000")
        );
    }

    #[test]
    fn a_header_injection_in_any_header_value_is_refused() {
        let base = serde_json::json!({
            "from": "a@example.com", "to": ["b@example.com"], "subject": "S", "text": "t",
        });
        let cases = [
            (
                "subject",
                serde_json::json!("Hello\r\nBcc: victim@example.com"),
                "subject",
            ),
            ("subject", serde_json::json!("Hello\nX-Evil: 1"), "subject"),
            (
                "from",
                serde_json::json!({ "name": "A\r\nBcc: x@y.z", "email": "a@example.com" }),
                "from.name",
            ),
            (
                "to",
                serde_json::json!(["b@example.com\r\nBcc: x@y.z"]),
                "to[0]",
            ),
            ("to", serde_json::json!(["b@example.com, x@y.z"]), "to[0]"),
            ("to", serde_json::json!(["<b@example.com>"]), "to[0]"),
            ("cc", serde_json::json!(["nobody"]), "cc[0]"),
        ];
        for (key, value, field) in cases {
            let mut spec = base.clone();
            spec[key] = value;
            let error = make(spec).unwrap_err();
            assert!(error.to_string().contains(field), "{field}: {error}");
        }
    }

    #[test]
    fn non_ascii_subjects_and_names_are_encoded_not_raw() {
        let message = make(serde_json::json!({
            "from": { "name": "Zoë Ünlü", "email": "z@example.com" },
            "to": ["b@example.com"],
            "subject": "Réunion: ordre du jour",
            "text": "Bonjour à tous",
        }))
        .unwrap();
        let (headers, _) = split(&message);
        let head = message.split("\r\n\r\n").next().unwrap();
        assert!(head.is_ascii(), "{head}");
        assert!(
            header(&headers, "Subject").unwrap().starts_with("=?utf-8?"),
            "{head}"
        );
    }

    #[test]
    fn markdown_adds_an_escaped_html_alternative() {
        let message = make(serde_json::json!({
            "from": "a@example.com", "to": ["b@example.com"], "subject": "<b>S</b>",
            "text": "# Plan\n\n- **one** <script>alert(1)</script>\n- [site](https://example.com) [bad](javascript:alert(1))\n",
            "markdown": true,
        }))
        .unwrap();
        let (headers, body) = split(&message);
        let content_type = header(&headers, "Content-Type").unwrap();
        assert!(
            content_type.starts_with("multipart/alternative"),
            "{content_type}"
        );
        let parts = parts(&body, &boundary_of(content_type));
        assert_eq!(parts.len(), 2);
        assert!(parts[0].starts_with("Content-Type: text/plain"));
        assert!(parts[1].starts_with("Content-Type: text/html"));
        let (part_headers, part_body) = split(&parts[1]);
        let html = match header(&part_headers, "Content-Transfer-Encoding") {
            Some("base64") => String::from_utf8(base64_decode(&part_body)).unwrap(),
            Some("quoted-printable") => part_body.replace("=\r\n", "").replace("=3D", "="),
            _ => part_body,
        };
        assert!(html.contains("<h1>Plan</h1>"), "{html}");
        assert!(html.contains("<strong>one</strong>"), "{html}");
        assert!(html.contains("&lt;script&gt;"), "{html}");
        assert!(!html.contains("<script>"), "{html}");
        assert!(
            html.contains("<a href=\"https://example.com\">site</a>"),
            "{html}"
        );
        assert!(!html.contains("javascript:alert(1)\""), "{html}");
        assert!(
            html.contains("<title>&lt;b&gt;S&lt;/b&gt;</title>"),
            "{html}"
        );
    }

    #[test]
    fn attachments_from_the_working_folder_are_base64_parts() {
        let dir = tempfile::tempdir().unwrap();
        let root = Root::new(dir.path()).unwrap();
        let png = b"\x89PNG\r\n\x1a\nfake image bytes \x00\x01\x02";
        std::fs::write(dir.path().join("chart.png"), png).unwrap();
        std::fs::write(dir.path().join("notes.txt"), "plain notes").unwrap();
        crate::registry::make(
            serde_json::json!({
                "kind": "email", "output": "draft.eml",
                "from": "a@example.com", "to": ["b@example.com"], "subject": "Files",
                "text": "See attached.",
                "attachments": [{ "path": "chart.png" }, { "path": "notes.txt", "name": "Résumé notes.txt" }],
            }),
            &root,
        )
        .unwrap();
        let message =
            String::from_utf8(std::fs::read(dir.path().join("draft.eml")).unwrap()).unwrap();
        let (headers, body) = split(&message);
        let content_type = header(&headers, "Content-Type").unwrap();
        assert!(
            content_type.starts_with("multipart/mixed"),
            "{content_type}"
        );
        let parts = parts(&body, &boundary_of(content_type));
        assert_eq!(parts.len(), 3);
        let (image_headers, image_body) = split(&parts[1]);
        assert_eq!(header(&image_headers, "Content-Type"), Some("image/png"));
        assert_eq!(
            header(&image_headers, "Content-Transfer-Encoding"),
            Some("base64")
        );
        assert!(
            header(&image_headers, "Content-Disposition")
                .unwrap()
                .contains("chart.png")
        );
        assert_eq!(base64_decode(&image_body), png);
        let (text_headers, _) = split(&parts[2]);
        let disposition = header(&text_headers, "Content-Disposition").unwrap();
        assert!(
            disposition.contains("filename*=UTF-8''R%C3%A9sum%C3%A9"),
            "{disposition}"
        );
    }

    #[test]
    fn attachments_outside_the_working_folder_or_too_large_are_refused() {
        let dir = tempfile::tempdir().unwrap();
        let root = Root::new(dir.path()).unwrap();
        let base = serde_json::json!({
            "kind": "email", "output": "d.eml", "from": "a@example.com",
            "to": ["b@example.com"], "subject": "S", "text": "t",
        });
        for path in ["../etc/passwd", "/etc/passwd", "missing.pdf"] {
            let mut spec = base.clone();
            spec["attachments"] = serde_json::json!([{ "path": path }]);
            assert!(crate::registry::make(spec, &root).is_err(), "{path}");
        }
        let big = std::fs::File::create(dir.path().join("big.bin")).unwrap();
        big.set_len(MAX_ATTACHMENT_BYTES + 1).unwrap();
        let mut spec = base.clone();
        spec["attachments"] = serde_json::json!([{ "path": "big.bin" }]);
        let error = crate::registry::make(spec, &root).unwrap_err();
        assert!(matches!(error, ArtifactError::Limit { .. }), "{error}");
        let mut spec = base;
        std::fs::write(dir.path().join("a.txt"), "a").unwrap();
        spec["attachments"] = serde_json::json!([{ "path": "a.txt", "name": "../x.txt" }]);
        let error = crate::registry::make(spec, &root).unwrap_err();
        assert!(error.to_string().contains("attachments[0].name"), "{error}");
    }

    #[test]
    fn missing_recipients_text_and_bad_dates_are_spec_errors() {
        let error = make(serde_json::json!({
            "from": "a@example.com", "subject": "S", "text": "t",
        }))
        .unwrap_err();
        assert!(error.to_string().contains("recipient"), "{error}");
        let error = make(serde_json::json!({
            "from": "a@example.com", "to": ["b@example.com"], "subject": "S", "text": "  ",
        }))
        .unwrap_err();
        assert!(error.to_string().contains("text"), "{error}");
        for date in ["2026-12-18T09:30:00", "2026-02-30T09:30:00Z", "tomorrow"] {
            let error = make(serde_json::json!({
                "from": "a@example.com", "to": ["b@example.com"], "subject": "S", "text": "t",
                "date": date,
            }))
            .unwrap_err();
            assert!(error.to_string().contains("date"), "{date}: {error}");
        }
    }

    #[test]
    fn epoch_conversion_handles_offsets() {
        assert_eq!(epoch_seconds("1970-01-01T00:00:00Z"), Some(0));
        assert_eq!(epoch_seconds("1970-01-01T01:00+01:00"), Some(0));
        assert_eq!(epoch_seconds("2026-12-24T18:00:00Z"), Some(1_798_135_200));
        assert_eq!(
            epoch_seconds("2026-12-24T13:00:00-05:00"),
            Some(1_798_135_200)
        );
    }
}
