//! `feed`: a news feed as RSS 2.0 (.rss, or .xml with `format: rss`) or
//! Atom 1.0 (.atom, or .xml with `format: atom`), written with the escaping
//! XML writer.
//!
//! Escaping: Atom text is declared `type="text"`, so one level of XML
//! escaping shows it literally. An RSS `<description>` is entity-encoded HTML
//! that readers decode and then render, so descriptions are HTML-escaped
//! first and XML-escaped second: a spec string shows as text, never as markup.

use schemars::JsonSchema;
use serde::Deserialize;

use super::epub::is_language_tag;
use super::rfc3339::Timestamp;
use super::xml_util::{XmlWriter, escape_html};
use crate::error::{ArtifactError, Result};
use crate::kind::{Ctx, Kind, Produced};

/// Most items in one feed.
pub const MAX_ITEMS: usize = 10_000;
/// Longest link or id accepted.
pub const MAX_URL_LEN: usize = 2048;

const ATOM_NS: &str = "http://www.w3.org/2005/Atom";
const DC_NS: &str = "http://purl.org/dc/elements/1.1/";
const GENERATOR: &str = "nod-artifacts";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum FeedFormat {
    /// RSS 2.0.
    Rss,
    /// Atom 1.0.
    Atom,
}

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Spec {
    /// "rss" or "atom". Needed only for a .xml output (default "rss"); a
    /// .rss or .atom output decides the format itself.
    #[serde(default)]
    pub format: Option<FeedFormat>,
    /// Feed title, plain text.
    pub title: String,
    /// The website the feed belongs to, an http(s) URL.
    pub link: String,
    /// One-sentence description of the feed, plain text. Default: the title.
    #[serde(default)]
    pub description: Option<String>,
    /// Where the feed itself will be published, an http(s) URL (written as
    /// the feed's `self` link, which feed validators expect).
    #[serde(default)]
    pub self_url: Option<String>,
    /// Atom only: the feed's permanent id, a URI (for example
    /// "urn:uuid:…" or "tag:example.org,2026:feed"). Default: `link`.
    #[serde(default)]
    pub id: Option<String>,
    /// Feed author name. In Atom, also used for entries without an author
    /// (when absent, the feed title is used, since Atom requires an author).
    #[serde(default)]
    pub author: Option<String>,
    /// Language as a BCP 47 tag, for example "en" or "pt-BR".
    #[serde(default)]
    pub language: Option<String>,
    /// When the feed last changed, RFC 3339 (`2026-12-18T09:30:00Z`).
    /// Default: the newest item date.
    #[serde(default)]
    pub updated: Option<String>,
    /// The entries, in the order written (newest first is usual), 1 to 10000.
    pub items: Vec<Item>,
}

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Item {
    /// Entry title, plain text.
    pub title: String,
    /// The entry's page, an http(s) URL.
    pub link: String,
    /// Summary, plain text (shown as text, never as HTML).
    #[serde(default)]
    pub description: Option<String>,
    /// Publication time, RFC 3339 (`2026-12-18T09:30:00Z` or
    /// `2026-12-18T10:30:00+01:00`); a bare date `2026-12-18` means midnight
    /// UTC. Written as RFC 822 in RSS.
    pub date: String,
    /// Permanent unique id of the entry (RSS guid, Atom id). Default: `link`.
    /// For Atom it must be a URI such as "urn:uuid:…" or "tag:…".
    #[serde(default)]
    pub id: Option<String>,
    /// Author name.
    #[serde(default)]
    pub author: Option<String>,
}

pub struct Feed;

impl Kind for Feed {
    const NAME: &'static str = "feed";
    const SUMMARY: &'static str = "A news feed as RSS 2.0 (.rss) or Atom 1.0 (.atom); .xml takes `format: rss|atom`. Items have title, link, date, optional summary.";
    const EXTENSIONS: &'static [&'static str] = &["rss", "atom", "xml"];
    type Spec = Spec;

    fn make(spec: Spec, ctx: &Ctx<'_>) -> Result<Produced> {
        Ok(Produced::Bytes(render(&spec, ctx.extension)?.into_bytes()))
    }
}

/// Checks an http(s) URL: scheme, a host, no spaces or control characters.
fn http_url(raw: &str, field: &str) -> Result<String> {
    let url = raw.trim();
    let lower = url.to_ascii_lowercase();
    let rest = lower
        .strip_prefix("https://")
        .or_else(|| lower.strip_prefix("http://"));
    let has_host = rest.is_some_and(|r| {
        r.split(['/', '?', '#'])
            .next()
            .is_some_and(|h| !h.is_empty())
    });
    if !has_host
        || url.len() > MAX_URL_LEN
        || url.chars().any(|c| c.is_whitespace() || c.is_control())
    {
        return Err(ArtifactError::spec(
            field,
            format!("`{raw}` is not an http:// or https:// URL"),
        ));
    }
    Ok(url.to_string())
}

/// Checks an Atom id: a URI with a scheme and no spaces.
fn uri(raw: &str, field: &str) -> Result<String> {
    let value = raw.trim();
    let scheme_ok = value.split_once(':').is_some_and(|(scheme, rest)| {
        !rest.is_empty()
            && scheme
                .bytes()
                .next()
                .is_some_and(|b| b.is_ascii_alphabetic())
            && scheme
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'-' | b'.'))
    });
    if !scheme_ok
        || value.len() > MAX_URL_LEN
        || value.chars().any(|c| c.is_whitespace() || c.is_control())
    {
        return Err(ArtifactError::spec(
            field,
            format!("`{raw}` is not a URI such as \"urn:uuid:…\" or \"tag:example.org,2026:x\""),
        ));
    }
    Ok(value.to_string())
}

fn time(raw: &str, field: &str) -> Result<Timestamp> {
    Timestamp::parse(raw).ok_or_else(|| {
        ArtifactError::spec(
            field,
            format!("`{raw}` is not an RFC 3339 time such as 2026-12-18T09:30:00Z"),
        )
    })
}

fn format_for(spec: &Spec, extension: &str) -> Result<FeedFormat> {
    let by_extension = match extension {
        "rss" => Some(FeedFormat::Rss),
        "atom" => Some(FeedFormat::Atom),
        _ => None,
    };
    match (by_extension, spec.format) {
        (Some(ext), Some(asked)) if ext != asked => Err(ArtifactError::spec(
            "format",
            format!("conflicts with the .{extension} output; drop `format` or write .xml"),
        )),
        (Some(ext), _) => Ok(ext),
        (None, asked) => Ok(asked.unwrap_or(FeedFormat::Rss)),
    }
}

/// A checked item.
struct Entry<'a> {
    item: &'a Item,
    link: String,
    date: Timestamp,
    id: Option<String>,
}

fn render(spec: &Spec, extension: &str) -> Result<String> {
    let format = format_for(spec, extension)?;
    if spec.title.trim().is_empty() {
        return Err(ArtifactError::spec("title", "is empty"));
    }
    let link = http_url(&spec.link, "link")?;
    let self_url = spec
        .self_url
        .as_deref()
        .map(|u| http_url(u, "self_url"))
        .transpose()?;
    if let Some(language) = &spec.language
        && !is_language_tag(language)
    {
        return Err(ArtifactError::spec(
            "language",
            format!("`{language}` is not a BCP 47 language tag such as \"en\" or \"pt-BR\""),
        ));
    }
    if spec.items.is_empty() {
        return Err(ArtifactError::spec("items", "needs at least one item"));
    }
    if spec.items.len() > MAX_ITEMS {
        return Err(ArtifactError::limit(format!("more than {MAX_ITEMS} items")));
    }
    let mut entries = Vec::with_capacity(spec.items.len());
    for (index, item) in spec.items.iter().enumerate() {
        let at = |field: &str| format!("items[{index}].{field}");
        if item.title.trim().is_empty() {
            return Err(ArtifactError::spec(at("title"), "is empty"));
        }
        let id = match (&item.id, format) {
            (Some(id), FeedFormat::Atom) => Some(uri(id, &at("id"))?),
            (Some(id), FeedFormat::Rss) if id.trim().is_empty() => {
                return Err(ArtifactError::spec(at("id"), "is empty"));
            }
            (Some(id), FeedFormat::Rss) => Some(id.trim().to_string()),
            (None, _) => None,
        };
        entries.push(Entry {
            item,
            link: http_url(&item.link, &at("link"))?,
            date: time(&item.date, &at("date"))?,
            id,
        });
    }
    let updated = match &spec.updated {
        Some(raw) => time(raw, "updated")?,
        None => entries
            .iter()
            .map(|e| e.date.clone())
            .max()
            .ok_or_else(|| ArtifactError::spec("items", "needs at least one item"))?,
    };
    let feed = Checked {
        spec,
        link,
        self_url,
        updated,
        entries,
    };
    Ok(match format {
        FeedFormat::Rss => rss(&feed),
        FeedFormat::Atom => atom(&feed)?,
    })
}

struct Checked<'a> {
    spec: &'a Spec,
    link: String,
    self_url: Option<String>,
    updated: Timestamp,
    entries: Vec<Entry<'a>>,
}

fn rss(feed: &Checked<'_>) -> String {
    let spec = feed.spec;
    let mut xml = XmlWriter::new(true);
    xml.open(
        "rss",
        &[
            ("version", "2.0"),
            ("xmlns:atom", ATOM_NS),
            ("xmlns:dc", DC_NS),
        ],
    );
    xml.open("channel", &[]);
    xml.element("title", &[], &spec.title);
    xml.element("link", &[], &feed.link);
    let description = spec.description.as_deref().unwrap_or(&spec.title);
    xml.element("description", &[], &escape_html(description));
    if let Some(language) = &spec.language {
        xml.element("language", &[], language);
    }
    xml.element("lastBuildDate", &[], &feed.updated.rfc822());
    xml.element("generator", &[], GENERATOR);
    if let Some(author) = &spec.author {
        xml.element("dc:creator", &[], author);
    }
    if let Some(self_url) = &feed.self_url {
        xml.empty(
            "atom:link",
            &[
                ("href", self_url),
                ("rel", "self"),
                ("type", "application/rss+xml"),
            ],
        );
    }
    for entry in &feed.entries {
        xml.open("item", &[]);
        xml.element("title", &[], &entry.item.title);
        xml.element("link", &[], &entry.link);
        if let Some(description) = &entry.item.description {
            xml.element("description", &[], &escape_html(description));
        }
        xml.element("pubDate", &[], &entry.date.rfc822());
        match &entry.id {
            Some(id) => xml.element("guid", &[("isPermaLink", "false")], id),
            None => xml.element("guid", &[("isPermaLink", "true")], &entry.link),
        }
        if let Some(author) = &entry.item.author {
            xml.element("dc:creator", &[], author);
        }
        xml.close();
    }
    xml.finish()
}

fn atom(feed: &Checked<'_>) -> Result<String> {
    let spec = feed.spec;
    let id = match &spec.id {
        Some(id) => uri(id, "id")?,
        None => feed.link.clone(),
    };
    let mut xml = XmlWriter::new(true);
    match &spec.language {
        Some(language) => xml.open("feed", &[("xmlns", ATOM_NS), ("xml:lang", language)]),
        None => xml.open("feed", &[("xmlns", ATOM_NS)]),
    }
    xml.element("title", &[("type", "text")], &spec.title);
    if let Some(description) = &spec.description {
        xml.element("subtitle", &[("type", "text")], description);
    }
    xml.empty("link", &[("rel", "alternate"), ("href", &feed.link)]);
    if let Some(self_url) = &feed.self_url {
        xml.empty("link", &[("rel", "self"), ("href", self_url)]);
    }
    xml.element("id", &[], &id);
    xml.element("updated", &[], &feed.updated.rfc3339());
    // Atom requires an author on the feed or on every entry.
    let every_entry_has_author = feed.entries.iter().all(|e| e.item.author.is_some());
    let feed_author = spec
        .author
        .as_deref()
        .or((!every_entry_has_author).then_some(spec.title.as_str()));
    if let Some(author) = feed_author {
        xml.open("author", &[]);
        xml.element("name", &[], author);
        xml.close();
    }
    xml.element("generator", &[], GENERATOR);
    for entry in &feed.entries {
        xml.open("entry", &[]);
        xml.element("title", &[("type", "text")], &entry.item.title);
        xml.empty("link", &[("rel", "alternate"), ("href", &entry.link)]);
        xml.element("id", &[], entry.id.as_deref().unwrap_or(&entry.link));
        xml.element("updated", &[], &entry.date.rfc3339());
        xml.element("published", &[], &entry.date.rfc3339());
        if let Some(author) = &entry.item.author {
            xml.open("author", &[]);
            xml.element("name", &[], author);
            xml.close();
        }
        if let Some(description) = &entry.item.description {
            xml.element("summary", &[("type", "text")], description);
        }
        xml.close();
    }
    Ok(xml.finish())
}

#[cfg(test)]
mod tests {
    use super::super::xml_util::parse;
    use super::*;

    const HOSTILE: &str = "<script>alert('x')</script> & <b>bold</b> ]]>";

    fn spec(value: serde_json::Value) -> Spec {
        crate::kind::parse_spec(value).unwrap()
    }

    fn sample() -> serde_json::Value {
        serde_json::json!({
            "title": "News & <Views>",
            "link": "https://example.org/",
            "description": HOSTILE,
            "self_url": "https://example.org/feed.xml",
            "language": "en",
            "items": [
                { "title": "Second", "link": "https://example.org/2?a=1&b=2",
                  "description": HOSTILE, "date": "2026-12-18T10:30:00+01:00",
                  "author": "Ann" },
                { "title": "First", "link": "https://example.org/1",
                  "date": "2026-12-01", "id": "urn:uuid:4f3b0d2e-0000-4000-8000-000000000001" }
            ]
        })
    }

    fn child_text<'a>(node: resvg::usvg::roxmltree::Node<'a, 'a>, name: &str) -> Option<&'a str> {
        node.children()
            .find(|n| n.tag_name().name() == name)
            .and_then(|n| n.text())
    }

    #[test]
    fn rss_has_channel_items_rfc822_dates_and_double_escaped_descriptions() {
        let text = render(&spec(sample()), "rss").unwrap();
        let document = parse(&text);
        let rss = document.root_element();
        assert_eq!(rss.attribute("version"), Some("2.0"));
        let channel = rss.children().find(|n| n.has_tag_name("channel")).unwrap();
        assert_eq!(child_text(channel, "title"), Some("News & <Views>"));
        assert_eq!(
            child_text(channel, "lastBuildDate"),
            Some("Fri, 18 Dec 2026 09:30:00 GMT")
        );
        let items: Vec<_> = channel
            .children()
            .filter(|n| n.has_tag_name("item"))
            .collect();
        assert_eq!(items.len(), 2);
        assert_eq!(
            child_text(items[0], "link"),
            Some("https://example.org/2?a=1&b=2")
        );
        assert_eq!(
            child_text(items[0], "pubDate"),
            Some("Fri, 18 Dec 2026 09:30:00 GMT")
        );
        // After the XML parser decodes once, the description is still
        // escaped HTML, so a reader shows the text instead of running it.
        let description = child_text(items[0], "description").unwrap();
        assert_eq!(description, escape_html(HOSTILE));
        assert!(!description.contains('<'));
        let guid = items[1]
            .children()
            .find(|n| n.has_tag_name("guid"))
            .unwrap();
        assert_eq!(guid.attribute("isPermaLink"), Some("false"));
        let guid = items[0]
            .children()
            .find(|n| n.has_tag_name("guid"))
            .unwrap();
        assert_eq!(guid.attribute("isPermaLink"), Some("true"));
        assert!(!document.descendants().any(|n| n.has_tag_name("script")));
        assert!(
            document
                .descendants()
                .any(|n| n.has_tag_name((ATOM_NS, "link")))
        );
    }

    #[test]
    fn atom_has_entries_ids_and_a_required_author() {
        let mut value = sample();
        value["format"] = "atom".into();
        let text = render(&spec(value), "xml").unwrap();
        let document = parse(&text);
        let feed = document.root_element();
        assert!(feed.has_tag_name((ATOM_NS, "feed")));
        assert_eq!(child_text(feed, "id"), Some("https://example.org/"));
        assert_eq!(child_text(feed, "updated"), Some("2026-12-18T09:30:00Z"));
        assert_eq!(child_text(feed, "subtitle"), Some(HOSTILE));
        // One entry has no author, so the feed carries one.
        let author = feed
            .children()
            .find(|n| n.has_tag_name((ATOM_NS, "author")));
        assert_eq!(
            author.and_then(|a| child_text(a, "name")),
            Some("News & <Views>")
        );
        let entries: Vec<_> = feed
            .children()
            .filter(|n| n.has_tag_name((ATOM_NS, "entry")))
            .collect();
        assert_eq!(entries.len(), 2);
        assert_eq!(child_text(entries[0], "summary"), Some(HOSTILE));
        assert_eq!(
            child_text(entries[1], "id"),
            Some("urn:uuid:4f3b0d2e-0000-4000-8000-000000000001")
        );
        assert_eq!(
            child_text(entries[1], "updated"),
            Some("2026-12-01T00:00:00Z")
        );
        let link = entries[0]
            .children()
            .find(|n| n.has_tag_name((ATOM_NS, "link")))
            .unwrap();
        assert_eq!(
            link.attribute("href"),
            Some("https://example.org/2?a=1&b=2")
        );
        assert!(!document.descendants().any(|n| n.has_tag_name("script")));
    }

    #[test]
    fn extension_decides_the_format_and_conflicts_are_refused() {
        assert!(render(&spec(sample()), "atom").unwrap().contains("<feed"));
        assert!(render(&spec(sample()), "xml").unwrap().contains("<rss"));
        let mut value = sample();
        value["format"] = "atom".into();
        let error = render(&spec(value), "rss").unwrap_err();
        assert!(error.to_string().contains("format"), "{error}");
    }

    #[test]
    fn bad_links_dates_ids_and_empty_feeds_are_spec_errors() {
        let with_item = |field: &str, value: serde_json::Value, ext: &str| {
            let mut spec_value = sample();
            spec_value["items"][0][field] = value;
            render(&spec(spec_value), ext).unwrap_err().to_string()
        };
        let link = with_item("link", "javascript:alert(1)".into(), "rss");
        assert!(link.contains("items[0].link"), "{link}");
        assert!(with_item("link", "https://".into(), "rss").contains("items[0].link"));
        assert!(with_item("link", "https://a b".into(), "rss").contains("items[0].link"));
        let date = with_item("date", "18/12/2026".into(), "rss");
        assert!(date.contains("items[0].date"), "{date}");
        let id = with_item("id", "not a uri".into(), "atom");
        assert!(id.contains("items[0].id"), "{id}");
        let mut value = sample();
        value["link"] = "ftp://example.org".into();
        assert!(
            render(&spec(value), "rss")
                .unwrap_err()
                .to_string()
                .contains("link")
        );
        let mut value = sample();
        value["items"] = serde_json::json!([]);
        assert!(
            render(&spec(value), "rss")
                .unwrap_err()
                .to_string()
                .contains("items")
        );
        let mut value = sample();
        value["language"] = "en_US".into();
        assert!(render(&spec(value), "atom").is_err());
    }
}
