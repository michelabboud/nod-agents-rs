//! A small XML writer for the kinds that emit XML (`geo` GPX and KML, `epub`,
//! `feed`). Element and attribute names come from code, never from a spec;
//! every text and attribute value goes through [`escape_text`] or
//! [`escape_attr`], so a spec string can never become markup. Characters XML
//! 1.0 forbids (most C0 controls, lone surrogates cannot occur in `str`,
//! U+FFFE and U+FFFF) are replaced with U+FFFD so the document stays
//! well-formed whatever the spec holds.

/// The XML declaration every document starts with.
pub const DECLARATION: &str = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n";

/// Whether `c` may appear in an XML 1.0 document.
fn allowed(c: char) -> bool {
    matches!(c, '\t' | '\n' | '\r' | '\u{20}'..='\u{D7FF}' | '\u{E000}'..='\u{FFFD}' | '\u{10000}'..)
}

/// Escapes character data: `&`, `<` and `>` (the last so `]]>` cannot occur).
pub fn escape_text(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for c in text.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            c if allowed(c) => out.push(c),
            _ => out.push('\u{FFFD}'),
        }
    }
    out
}

/// Escapes an attribute value for a double-quoted attribute. Tabs and line
/// breaks become character references so attribute normalisation keeps them.
pub fn escape_attr(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for c in text.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&apos;"),
            '\t' => out.push_str("&#9;"),
            '\n' => out.push_str("&#10;"),
            '\r' => out.push_str("&#13;"),
            c if allowed(c) => out.push(c),
            _ => out.push('\u{FFFD}'),
        }
    }
    out
}

/// Escapes text for HTML that a consumer will decode once more before
/// rendering (an RSS `<description>` holds entity-encoded HTML): the result
/// of `escape_text(&escape_html(s))` shows `s` literally in a feed reader.
pub fn escape_html(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for c in text.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&#39;"),
            c => out.push(c),
        }
    }
    out
}

/// Builds an XML document element by element. Open elements are kept on a
/// stack, so every element is closed in order and the output is well-formed
/// by construction.
///
/// In pretty mode, [`open`](Self::open), [`close`](Self::close),
/// [`empty`](Self::empty) and [`element`](Self::element) put each element on
/// its own indented line (for data formats); in compact mode nothing is added
/// (for XHTML, where whitespace inside a paragraph is content).
pub struct XmlWriter {
    out: String,
    stack: Vec<&'static str>,
    pretty: bool,
}

impl XmlWriter {
    /// A document that starts with the XML declaration.
    pub fn new(pretty: bool) -> Self {
        Self {
            out: DECLARATION.to_string(),
            stack: Vec::new(),
            pretty,
        }
    }

    /// Writes a fixed line from code (a DOCTYPE), never spec text.
    pub fn raw_static(&mut self, markup: &'static str) {
        self.out.push_str(markup);
    }

    fn indent(&mut self) {
        if self.pretty {
            for _ in 0..self.stack.len() {
                self.out.push_str("  ");
            }
        }
    }

    fn newline(&mut self) {
        if self.pretty {
            self.out.push('\n');
        }
    }

    fn start_tag(&mut self, name: &'static str, attrs: &[(&'static str, &str)]) {
        self.out.push('<');
        self.out.push_str(name);
        for (key, value) in attrs {
            self.out.push(' ');
            self.out.push_str(key);
            self.out.push_str("=\"");
            self.out.push_str(&escape_attr(value));
            self.out.push('"');
        }
    }

    /// Opens an element; [`close`](Self::close) ends it.
    pub fn open(&mut self, name: &'static str, attrs: &[(&'static str, &str)]) {
        self.indent();
        self.start_tag(name, attrs);
        self.out.push('>');
        self.newline();
        self.stack.push(name);
    }

    /// Closes the most recently opened element (nothing when none is open).
    pub fn close(&mut self) {
        if let Some(name) = self.stack.pop() {
            self.indent();
            self.out.push_str("</");
            self.out.push_str(name);
            self.out.push('>');
            self.newline();
        }
    }

    /// An element with no content: `<name a="v"/>`.
    pub fn empty(&mut self, name: &'static str, attrs: &[(&'static str, &str)]) {
        self.indent();
        self.start_tag(name, attrs);
        self.out.push_str("/>");
        self.newline();
    }

    /// An element holding only escaped text.
    pub fn element(&mut self, name: &'static str, attrs: &[(&'static str, &str)], text: &str) {
        self.indent();
        self.start_tag(name, attrs);
        self.out.push('>');
        self.out.push_str(&escape_text(text));
        self.out.push_str("</");
        self.out.push_str(name);
        self.out.push('>');
        self.newline();
    }

    /// Escaped character data at the current position.
    pub fn text(&mut self, text: &str) {
        self.out.push_str(&escape_text(text));
    }

    /// A line break in the output, for readability of compact documents.
    pub fn line_break(&mut self) {
        self.out.push('\n');
    }

    /// Closes every open element and returns the document.
    pub fn finish(mut self) -> String {
        while !self.stack.is_empty() {
            self.close();
        }
        if !self.out.ends_with('\n') {
            self.out.push('\n');
        }
        self.out
    }
}

/// Test helper: parses `xml` with a real XML parser (roxmltree, re-exported by
/// `resvg::usvg`, already a dependency) and returns the document's text.
#[cfg(test)]
pub fn parse(xml: &str) -> resvg::usvg::roxmltree::Document<'_> {
    resvg::usvg::roxmltree::Document::parse_with_options(
        xml,
        resvg::usvg::roxmltree::ParsingOptions {
            allow_dtd: true,
            ..Default::default()
        },
    )
    .unwrap_or_else(|error| panic!("not well-formed XML: {error}\n{xml}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    const HOSTILE: &str = "</a><script>alert(\"x\")</script> & ]]> 'q' \u{1}\u{FFFF}";

    #[test]
    fn hostile_text_and_attributes_round_trip_through_a_parser() {
        let mut xml = XmlWriter::new(true);
        xml.open("root", &[("title", HOSTILE)]);
        xml.element("item", &[], HOSTILE);
        xml.empty("leaf", &[("value", "line\none\ttab")]);
        let text = xml.finish();
        let document = parse(&text);
        let root = document.root_element();
        let expected = HOSTILE.replace(['\u{1}', '\u{FFFF}'], "\u{FFFD}");
        assert_eq!(root.attribute("title"), Some(expected.as_str()));
        let item = root.children().find(|n| n.has_tag_name("item")).unwrap();
        assert_eq!(item.text(), Some(expected.as_str()));
        let leaf = root.children().find(|n| n.has_tag_name("leaf")).unwrap();
        assert_eq!(leaf.attribute("value"), Some("line\none\ttab"));
        assert!(!text.contains("<script>"));
    }

    #[test]
    fn finish_closes_open_elements_in_order() {
        let mut xml = XmlWriter::new(false);
        xml.open("a", &[]);
        xml.open("b", &[]);
        xml.text("x");
        let text = xml.finish();
        assert!(text.ends_with("<a><b>x</b></a>\n"), "{text}");
        parse(&text);
    }

    #[test]
    fn html_escaping_survives_one_extra_decode() {
        let once = escape_text(&escape_html("<b>bold</b> & co"));
        assert_eq!(once, "&amp;lt;b&amp;gt;bold&amp;lt;/b&amp;gt; &amp;amp; co");
    }
}
