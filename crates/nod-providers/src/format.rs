//! Markdown → Telegram MarkdownV2 / WhatsApp text conversion
//! (port of upstream `src/providers/chat-sdk/format.ts`).
//!
//! Upstream renders an mdast tree with per-platform syntax
//! tables; this port builds the equivalent tree from
//! `pulldown-cmark` events. Divergences to be aware of:
//! definition-link shorthand is resolved by the parser (mdast
//! keeps definition nodes, which render empty — same output),
//! list `spread` is approximated by loose/multi-block items,
//! and source-adjacency checks use byte ranges with
//! `char::is_alphanumeric` where JS tests `\p{L}\p{N}`.

use std::collections::HashSet;
use std::ops::Range;

use pulldown_cmark::{CodeBlockKind, Event, Options, Parser, Tag, TagEnd};

#[derive(Clone, Copy, PartialEq, Eq)]
enum SyntaxKind {
    Telegram,
    Whatsapp,
}

#[derive(Clone, Copy)]
struct Syntax {
    kind: SyntaxKind,
}

impl Syntax {
    const TELEGRAM: Syntax = Syntax {
        kind: SyntaxKind::Telegram,
    };
    const WHATSAPP: Syntax = Syntax {
        kind: SyntaxKind::Whatsapp,
    };

    fn bold(self) -> &'static str {
        "*"
    }

    fn italic(self) -> &'static str {
        "_"
    }

    fn strike(self) -> &'static str {
        "~"
    }

    fn bullet(self) -> &'static str {
        match self.kind {
            SyntaxKind::Telegram => "•",
            SyntaxKind::Whatsapp => "-",
        }
    }

    fn quote(self) -> &'static str {
        match self.kind {
            SyntaxKind::Telegram => ">",
            SyntaxKind::Whatsapp => "> ",
        }
    }

    fn text(self, value: &str) -> String {
        match self.kind {
            SyntaxKind::Whatsapp => value.to_string(),
            SyntaxKind::Telegram => {
                let mut out = String::with_capacity(value.len());
                for ch in value.chars() {
                    if matches!(
                        ch,
                        '_' | '*'
                            | '['
                            | ']'
                            | '('
                            | ')'
                            | '~'
                            | '`'
                            | '>'
                            | '#'
                            | '+'
                            | '-'
                            | '='
                            | '|'
                            | '{'
                            | '}'
                            | '.'
                            | '!'
                            | '\\'
                    ) {
                        out.push('\\');
                    }
                    out.push(ch);
                }
                out
            }
        }
    }

    fn code(self, value: &str) -> String {
        match self.kind {
            SyntaxKind::Whatsapp => format!("`{value}`"),
            SyntaxKind::Telegram => {
                let mut out = String::from("`");
                for ch in value.chars() {
                    if matches!(ch, '`' | '\\') {
                        out.push('\\');
                    }
                    out.push(ch);
                }
                out.push('`');
                out
            }
        }
    }

    fn block(self, value: &str, language: Option<&str>) -> String {
        match self.kind {
            SyntaxKind::Whatsapp => format!("```\n{value}\n```"),
            SyntaxKind::Telegram => {
                let language = language.filter(|lang| {
                    !lang.is_empty()
                        && lang.bytes().all(|b| {
                            b.is_ascii_alphanumeric()
                                || matches!(b, b'_' | b'#' | b'+' | b'.' | b'-')
                        })
                });
                let mut escaped = String::with_capacity(value.len());
                for ch in value.chars() {
                    if matches!(ch, '`' | '\\') {
                        escaped.push('\\');
                    }
                    escaped.push(ch);
                }
                format!("```{}\n{escaped}\n```", language.unwrap_or(""))
            }
        }
    }

    fn link(self, label: &str, url: &str) -> String {
        match self.kind {
            SyntaxKind::Whatsapp => format!("{label} ({url})"),
            SyntaxKind::Telegram => {
                let mut escaped = String::with_capacity(url.len());
                for ch in url.chars() {
                    if matches!(ch, ')' | '\\') {
                        escaped.push('\\');
                    }
                    escaped.push(ch);
                }
                format!("[{label}]({escaped})")
            }
        }
    }

    fn number(self, value: u64) -> String {
        match self.kind {
            SyntaxKind::Whatsapp => format!("{value}."),
            SyntaxKind::Telegram => format!("{value}\\."),
        }
    }
}

// ---- Tree -------------------------------------------------------------------

#[derive(Debug)]
enum Inline {
    Text(String),
    Code(String),
    Html(String),
    Emph {
        children: Vec<Inline>,
        start: usize,
        end: usize,
    },
    Strong {
        children: Vec<Inline>,
        start: usize,
        end: usize,
    },
    Strike {
        children: Vec<Inline>,
        start: usize,
        end: usize,
    },
    Link {
        url: String,
        children: Vec<Inline>,
    },
    Image {
        alt: String,
        url: String,
    },
    HardBreak,
    FootnoteReference(String),
}

#[derive(Debug)]
struct Cell {
    inlines: Vec<Inline>,
    start: usize,
    end: usize,
}

#[derive(Debug)]
struct ListItem {
    checked: Option<bool>,
    spread: bool,
    children: Vec<Block>,
}

#[derive(Debug)]
enum Block {
    Paragraph(Vec<Inline>),
    Heading {
        children: Vec<Inline>,
        start: usize,
        end: usize,
    },
    Quote(Vec<Block>),
    Code {
        lang: Option<String>,
        value: String,
    },
    Html(String),
    ThematicBreak,
    List {
        ordered: bool,
        start: u64,
        items: Vec<ListItem>,
    },
    Table {
        rows: Vec<Vec<Cell>>,
    },
    FootnoteDefinition {
        label: String,
        children: Vec<Block>,
    },
}

// ---- Parser (pulldown-cmark events → tree) ----------------------------------

struct TreeParser<'a> {
    events: Vec<(Event<'a>, Range<usize>)>,
    pos: usize,
}

fn is_block_start(tag: &Tag) -> bool {
    matches!(
        tag,
        Tag::Paragraph
            | Tag::Heading { .. }
            | Tag::BlockQuote(_)
            | Tag::CodeBlock(_)
            | Tag::HtmlBlock
            | Tag::List(_)
            | Tag::Item
            | Tag::Table(_)
            | Tag::TableHead
            | Tag::TableRow
            | Tag::TableCell
            | Tag::FootnoteDefinition(_)
            | Tag::MetadataBlock(_)
    )
}

impl<'a> TreeParser<'a> {
    fn peek(&self) -> Option<&(Event<'a>, Range<usize>)> {
        self.events.get(self.pos)
    }

    fn next(&mut self) -> Option<(Event<'a>, Range<usize>)> {
        let event = self.events.get(self.pos).cloned();
        if event.is_some() {
            self.pos += 1;
        }
        event
    }

    fn at_end(&self) -> bool {
        matches!(self.peek(), None | Some((Event::End(_), _)))
    }

    fn at_block_boundary(&self) -> bool {
        match self.peek() {
            None => true,
            Some((Event::End(_), _)) | Some((Event::Rule, _)) => true,
            Some((Event::Start(tag), _)) => is_block_start(tag),
            Some(_) => false,
        }
    }

    fn expect_end(&mut self) -> Range<usize> {
        match self.next() {
            Some((Event::End(_), range)) => range,
            _ => 0..0,
        }
    }

    fn push_text(out: &mut Vec<Inline>, text: String) {
        match out.last_mut() {
            Some(Inline::Text(previous)) => previous.push_str(&text),
            _ => out.push(Inline::Text(text)),
        }
    }

    fn parse_inlines(&mut self) -> Vec<Inline> {
        let mut out = Vec::new();
        while !self.at_block_boundary() {
            let Some((event, range)) = self.next() else {
                break;
            };
            match event {
                Event::Text(text) => Self::push_text(&mut out, text.to_string()),
                // mdast soft breaks stay inside text values.
                Event::SoftBreak => Self::push_text(&mut out, "\n".to_string()),
                Event::HardBreak => out.push(Inline::HardBreak),
                Event::Code(code) => out.push(Inline::Code(code.to_string())),
                Event::InlineHtml(html) => out.push(Inline::Html(html.to_string())),
                Event::FootnoteReference(label) => {
                    out.push(Inline::FootnoteReference(label.to_string()))
                }
                Event::Start(Tag::Emphasis) => {
                    let children = self.parse_inlines();
                    let end = self.expect_end();
                    out.push(Inline::Emph {
                        children,
                        start: range.start,
                        end: end.end,
                    });
                }
                Event::Start(Tag::Strong) => {
                    let children = self.parse_inlines();
                    let end = self.expect_end();
                    out.push(Inline::Strong {
                        children,
                        start: range.start,
                        end: end.end,
                    });
                }
                Event::Start(Tag::Strikethrough) => {
                    let children = self.parse_inlines();
                    let end = self.expect_end();
                    out.push(Inline::Strike {
                        children,
                        start: range.start,
                        end: end.end,
                    });
                }
                Event::Start(Tag::Link { dest_url, .. }) => {
                    let children = self.parse_inlines();
                    self.expect_end();
                    out.push(Inline::Link {
                        url: dest_url.to_string(),
                        children,
                    });
                }
                Event::Start(Tag::Image { dest_url, .. }) => {
                    let children = self.parse_inlines();
                    self.expect_end();
                    out.push(Inline::Image {
                        alt: plain(&children),
                        url: dest_url.to_string(),
                    });
                }
                Event::Start(_) => {
                    // Unknown inline container: flatten its
                    // children into the surrounding sequence.
                    let children = self.parse_inlines();
                    self.expect_end();
                    out.extend(children);
                }
                _ => {}
            }
        }
        out
    }

    fn parse_blocks(&mut self) -> Vec<Block> {
        let mut out = Vec::new();
        while !self.at_end() {
            let Some((event, range)) = self.peek().cloned() else {
                break;
            };
            match event {
                Event::Rule => {
                    self.next();
                    out.push(Block::ThematicBreak);
                }
                Event::Start(Tag::Paragraph) => {
                    self.next();
                    let children = self.parse_inlines();
                    self.expect_end();
                    out.push(Block::Paragraph(children));
                }
                Event::Start(Tag::Heading { .. }) => {
                    self.next();
                    let children = self.parse_inlines();
                    let end = self.expect_end();
                    out.push(Block::Heading {
                        children,
                        start: range.start,
                        end: end.end,
                    });
                }
                Event::Start(Tag::BlockQuote(_)) => {
                    self.next();
                    let children = self.parse_blocks();
                    self.expect_end();
                    out.push(Block::Quote(children));
                }
                Event::Start(Tag::CodeBlock(kind)) => {
                    self.next();
                    let lang = match &kind {
                        CodeBlockKind::Fenced(info) => {
                            let first = info.split_whitespace().next().unwrap_or("");
                            (!first.is_empty()).then(|| first.to_string())
                        }
                        CodeBlockKind::Indented => None,
                    };
                    let mut value = String::new();
                    while let Some((inner, _)) = self.peek() {
                        match inner {
                            Event::Text(text) => {
                                value.push_str(text);
                                self.next();
                            }
                            Event::End(TagEnd::CodeBlock) => {
                                self.next();
                                break;
                            }
                            _ => {
                                self.next();
                            }
                        }
                    }
                    if let Some(stripped) = value.strip_suffix('\n') {
                        value = stripped.to_string();
                    }
                    if let Some(stripped) = value.strip_suffix('\r') {
                        value = stripped.to_string();
                    }
                    out.push(Block::Code { lang, value });
                }
                Event::Start(Tag::HtmlBlock) => {
                    self.next();
                    let mut value = String::new();
                    while let Some((inner, _)) = self.peek() {
                        match inner {
                            Event::Html(html) => {
                                value.push_str(html);
                                self.next();
                            }
                            Event::End(TagEnd::HtmlBlock) => {
                                self.next();
                                break;
                            }
                            _ => {
                                self.next();
                            }
                        }
                    }
                    out.push(Block::Html(value));
                }
                Event::Start(Tag::List(start)) => {
                    self.next();
                    let items = self.parse_list_items();
                    out.push(Block::List {
                        ordered: start.is_some(),
                        start: start.unwrap_or(1),
                        items,
                    });
                }
                Event::Start(Tag::Table(_)) => {
                    self.next();
                    let rows = self.parse_table_rows();
                    out.push(Block::Table { rows });
                }
                Event::Start(Tag::FootnoteDefinition(label)) => {
                    self.next();
                    let children = self.parse_blocks();
                    self.expect_end();
                    out.push(Block::FootnoteDefinition {
                        label: label.to_string(),
                        children,
                    });
                }
                Event::Start(_) => {
                    // Unknown block container (e.g. metadata):
                    // parse and discard its children.
                    self.next();
                    let _ = self.parse_blocks();
                    self.expect_end();
                }
                _ => {
                    // Bare inline content (tight list items):
                    // collect until the next block boundary.
                    let children = self.parse_inlines();
                    if children.is_empty() {
                        self.next();
                    } else {
                        out.push(Block::Paragraph(children));
                    }
                }
            }
        }
        out
    }

    fn parse_list_items(&mut self) -> Vec<ListItem> {
        let mut items = Vec::new();
        while matches!(self.peek(), Some((Event::Start(Tag::Item), _))) {
            self.next();
            let mut checked = None;
            if let Some((Event::TaskListMarker(flag), _)) = self.peek().cloned() {
                self.next();
                checked = Some(flag);
            }
            let loose = matches!(self.peek(), Some((Event::Start(Tag::Paragraph), _)));
            let children = self.parse_blocks();
            self.expect_end();
            let spread = loose || children.len() > 1;
            items.push(ListItem {
                checked,
                spread,
                children,
            });
        }
        self.expect_end();
        items
    }

    fn parse_table_rows(&mut self) -> Vec<Vec<Cell>> {
        let mut rows = Vec::new();
        loop {
            match self.peek().cloned() {
                Some((Event::Start(Tag::TableHead), _)) => {
                    self.next();
                    rows.push(self.parse_table_row());
                    self.expect_end();
                }
                Some((Event::Start(Tag::TableRow), _)) => {
                    self.next();
                    rows.push(self.parse_table_row());
                    self.expect_end();
                }
                _ => break,
            }
        }
        self.expect_end();
        rows
    }

    fn parse_table_row(&mut self) -> Vec<Cell> {
        let mut cells = Vec::new();
        while matches!(self.peek(), Some((Event::Start(Tag::TableCell), _))) {
            let Some((_, range)) = self.next() else {
                break;
            };
            let inlines = self.parse_inlines();
            let end = self.expect_end();
            cells.push(Cell {
                inlines,
                start: range.start,
                end: end.end,
            });
        }
        cells
    }
}

fn parse_tree(source: &str) -> Vec<Block> {
    let options = Options::ENABLE_TABLES
        | Options::ENABLE_STRIKETHROUGH
        | Options::ENABLE_TASKLISTS
        | Options::ENABLE_FOOTNOTES;
    let events: Vec<(Event<'_>, Range<usize>)> = Parser::new_ext(source, options)
        .into_offset_iter()
        .collect();
    let mut parser = TreeParser { events, pos: 0 };
    parser.parse_blocks()
}

// ---- Renderer (format.ts `render`) ------------------------------------------

fn plain(nodes: &[Inline]) -> String {
    let mut out = String::new();
    for node in nodes {
        match node {
            Inline::Text(value) | Inline::Code(value) | Inline::Html(value) => out.push_str(value),
            Inline::Emph { children, .. }
            | Inline::Strong { children, .. }
            | Inline::Strike { children, .. }
            | Inline::Link { children, .. } => out.push_str(&plain(children)),
            Inline::Image { alt, .. } => out.push_str(alt),
            Inline::HardBreak | Inline::FootnoteReference(_) => {}
        }
    }
    out
}

fn collect(chars: &[char]) -> String {
    chars.iter().collect()
}

fn prose_telegram(value: &str, syntax: Syntax) -> String {
    const EXTENSIONS: [&str; 6] = ["md", "py", "sh", "java", "zip", "mov"];
    let chars: Vec<char> = value.chars().collect();
    let is_run = |ch: char| ch.is_ascii_alphanumeric() || matches!(ch, '_' | '~' | '.' | '/' | '-');
    let is_word = |ch: char| ch.is_ascii_alphanumeric() || ch == '_';
    let mut out = String::new();
    let mut plain_start = 0usize;
    let mut index = 0usize;
    while index < chars.len() {
        if !is_run(chars[index]) {
            index += 1;
            continue;
        }
        let run_start = index;
        let mut run_end = index;
        while run_end < chars.len() && is_run(chars[run_end]) {
            run_end += 1;
        }
        let behind_ok = run_start == 0
            || !(is_word(chars[run_start - 1])
                || matches!(chars[run_start - 1], '@' | ':' | '/' | '.' | '~' | '-'));
        let mut matched_end = None;
        if behind_ok {
            // Rightmost dot first, as the greedy regex backtracks.
            let mut dots: Vec<usize> = (run_start..run_end)
                .filter(|&pos| chars[pos] == '.')
                .collect();
            dots.reverse();
            'dots: for dot in dots {
                if dot == run_start || !(is_word(chars[dot - 1]) || chars[dot - 1] == '-') {
                    continue;
                }
                for ext in EXTENSIONS {
                    let start = dot + 1;
                    let end = start + ext.len();
                    if end > chars.len() {
                        continue;
                    }
                    let candidate: String = chars[start..end].iter().collect();
                    if !candidate.eq_ignore_ascii_case(ext) {
                        continue;
                    }
                    if end < chars.len() {
                        let next = chars[end];
                        if is_word(next) || next == '-' {
                            continue;
                        }
                        if next == '.' && end + 1 < chars.len() && is_word(chars[end + 1]) {
                            continue;
                        }
                    }
                    matched_end = Some(end);
                    break 'dots;
                }
            }
        }
        match matched_end {
            Some(end) => {
                out.push_str(&syntax.text(&collect(&chars[plain_start..run_start])));
                out.push_str(&syntax.code(&collect(&chars[run_start..end])));
                plain_start = end;
                index = end;
            }
            None => index = run_end,
        }
    }
    out.push_str(&syntax.text(&collect(&chars[plain_start..])));
    out
}

fn prose_whatsapp(value: &str, syntax: Syntax) -> String {
    let chars: Vec<char> = value.chars().collect();
    let mut out = String::new();
    let mut plain_start = 0usize;
    let mut index = 0usize;
    while index < chars.len() {
        let marker = chars[index];
        if !matches!(marker, '*' | '_' | '~') {
            index += 1;
            continue;
        }
        let prev_ok = index == 0 || !chars[index - 1].is_alphanumeric();
        let next_ok = index + 1 < chars.len() && !chars[index + 1].is_whitespace();
        if !prev_ok || !next_ok {
            index += 1;
            continue;
        }
        let mut found = None;
        let mut cursor = index + 1;
        while cursor < chars.len() {
            let ch = chars[cursor];
            if ch == '\n' || ch == '`' {
                break;
            }
            if ch == marker
                && !chars[cursor - 1].is_whitespace()
                && (cursor + 1 >= chars.len() || !chars[cursor + 1].is_alphanumeric())
            {
                found = Some(cursor);
                break;
            }
            cursor += 1;
        }
        match found {
            Some(end) => {
                out.push_str(&syntax.text(&collect(&chars[plain_start..index])));
                out.push_str(&syntax.code(&collect(&chars[index..=end])));
                plain_start = end + 1;
                index = end + 1;
            }
            None => index += 1,
        }
    }
    out.push_str(&syntax.text(&collect(&chars[plain_start..])));
    out
}

fn prose(value: &str, syntax: Syntax) -> String {
    match syntax.kind {
        SyntaxKind::Telegram => prose_telegram(value, syntax),
        SyntaxKind::Whatsapp => prose_whatsapp(value, syntax),
    }
}

fn mark(
    syntax: Syntax,
    marker: &'static str,
    children: &[Inline],
    start: usize,
    end: usize,
    open: &HashSet<&'static str>,
    source: &str,
) -> String {
    let start = start.min(source.len());
    let end = end.min(source.len()).max(start);
    let before = source[..start].chars().next_back();
    let after = source[end..].chars().next();
    if before.is_some_and(|ch| ch.is_alphanumeric()) || after.is_some_and(|ch| ch.is_alphanumeric())
    {
        return syntax.text(&source[start..end]);
    }
    let mut inner_open = open.clone();
    inner_open.insert(marker);
    let content = inline_str(children, &inner_open, syntax, source);
    let core = content.trim();
    if open.contains(marker) || core.is_empty() {
        return content;
    }
    let offset = content.find(core).unwrap_or(0);
    format!(
        "{}{marker}{core}{marker}{}",
        &content[..offset],
        &content[offset + core.len()..]
    )
}

fn linkable(url: &str) -> bool {
    let lower = url.to_ascii_lowercase();
    ["http:", "https:", "mailto:", "tel:"]
        .iter()
        .any(|prefix| lower.starts_with(prefix))
}

fn phrase(node: &Inline, open: &HashSet<&'static str>, syntax: Syntax, source: &str) -> String {
    match node {
        Inline::Text(value) => {
            if open.contains("link") {
                syntax.text(value)
            } else {
                prose(value, syntax)
            }
        }
        Inline::Html(value) => syntax.text(value),
        Inline::Emph {
            children,
            start,
            end,
        } => mark(
            syntax,
            syntax.italic(),
            children,
            *start,
            *end,
            open,
            source,
        ),
        Inline::Strong {
            children,
            start,
            end,
        } => mark(syntax, syntax.bold(), children, *start, *end, open, source),
        Inline::Strike {
            children,
            start,
            end,
        } => mark(
            syntax,
            syntax.strike(),
            children,
            *start,
            *end,
            open,
            source,
        ),
        Inline::Code(value) => syntax.code(value),
        Inline::HardBreak => "\n".to_string(),
        Inline::Link { url, children } => {
            let mut inner_open = open.clone();
            inner_open.insert("link");
            let rendered = inline_str(children, &inner_open, syntax, source);
            let label = plain(children);
            if !linkable(url) || url == &label || *url == format!("mailto:{label}") {
                rendered
            } else {
                syntax.link(&rendered, url)
            }
        }
        Inline::Image { alt, url } => {
            let label = if alt.is_empty() {
                "Image"
            } else {
                alt.as_str()
            };
            let rendered = syntax.text(label);
            if !linkable(url) || url == label || *url == format!("mailto:{label}") {
                rendered
            } else {
                syntax.link(&rendered, url)
            }
        }
        Inline::FootnoteReference(label) => syntax.text(&format!("[{label}]")),
    }
}

fn inline_str(
    nodes: &[Inline],
    open: &HashSet<&'static str>,
    syntax: Syntax,
    source: &str,
) -> String {
    nodes
        .iter()
        .map(|node| phrase(node, open, syntax, source))
        .collect()
}

fn blocks_str(nodes: &[Block], separator: &str, syntax: Syntax, source: &str) -> String {
    nodes
        .iter()
        .map(|node| block_str(node, syntax, source))
        .filter(|text| !text.is_empty())
        .collect::<Vec<_>>()
        .join(separator)
}

fn block_str(node: &Block, syntax: Syntax, source: &str) -> String {
    let none: HashSet<&'static str> = HashSet::new();
    match node {
        Block::Paragraph(children) => inline_str(children, &none, syntax, source),
        Block::Heading {
            children,
            start,
            end,
        } => mark(syntax, syntax.bold(), children, *start, *end, &none, source),
        Block::ThematicBreak => syntax.text("———"),
        Block::Code { lang, value } => syntax.block(value, lang.as_deref()),
        Block::Quote(children) => {
            let inner = blocks_str(children, "\n\n", syntax, source);
            inner
                .split('\n')
                .map(|line| {
                    let merged = match line.strip_prefix(syntax.quote()) {
                        Some(rest) => format!("{}{rest}", syntax.quote()),
                        None => format!("{}{line}", syntax.quote()),
                    };
                    merged.trim_end().to_string()
                })
                .collect::<Vec<_>>()
                .join("\n")
        }
        Block::List {
            ordered,
            start,
            items,
        } => items
            .iter()
            .enumerate()
            .map(|(index, item)| {
                let checkbox = match item.checked {
                    Some(true) => "☑",
                    Some(false) => "☐",
                    None => "",
                };
                let marker = if *ordered {
                    let number = syntax.number(start + index as u64);
                    if checkbox.is_empty() {
                        number
                    } else {
                        format!("{number} {checkbox}")
                    }
                } else if checkbox.is_empty() {
                    syntax.bullet().to_string()
                } else {
                    checkbox.to_string()
                };
                let separator = if item.spread { "\n\n" } else { "\n" };
                let content = blocks_str(&item.children, separator, syntax, source);
                let indented = content
                    .split('\n')
                    .enumerate()
                    .map(|(position, line)| {
                        if position > 0 && !line.is_empty() {
                            format!("  {line}")
                        } else {
                            line.to_string()
                        }
                    })
                    .collect::<Vec<_>>()
                    .join("\n");
                format!("{marker} {indented}")
            })
            .collect::<Vec<_>>()
            .join("\n"),
        Block::Table { rows } => {
            let Some((head, body)) = rows.split_first() else {
                return String::new();
            };
            let labels: Vec<String> = head
                .iter()
                .map(|cell| {
                    inline_str(&cell.inlines, &none, syntax, source)
                        .trim()
                        .to_string()
                })
                .collect();
            if body.is_empty() || labels.len() < 2 {
                let cells: Vec<&Cell> = if body.is_empty() {
                    head.iter().collect()
                } else {
                    body.iter().filter_map(|row| row.first()).collect()
                };
                return cells
                    .iter()
                    .map(|cell| {
                        inline_str(&cell.inlines, &none, syntax, source)
                            .trim()
                            .to_string()
                    })
                    .filter(|text| !text.is_empty())
                    .map(|text| format!("{} {text}", syntax.bullet()))
                    .collect::<Vec<_>>()
                    .join("\n");
            }
            body.iter()
                .map(|row| {
                    let mut lines: Vec<String> = Vec::new();
                    if let Some(first) = row.first() {
                        let rendered = mark(
                            syntax,
                            syntax.bold(),
                            &first.inlines,
                            first.start,
                            first.end,
                            &none,
                            source,
                        )
                        .trim()
                        .to_string();
                        if !rendered.is_empty() {
                            lines.push(rendered);
                        }
                    }
                    for (index, cell) in row.iter().skip(1).enumerate() {
                        let value = inline_str(&cell.inlines, &none, syntax, source)
                            .trim()
                            .to_string();
                        if value.is_empty() {
                            continue;
                        }
                        let label = labels
                            .get(index + 1)
                            .map(|text| text.as_str())
                            .unwrap_or("");
                        if label.is_empty() {
                            lines.push(format!("{} {value}", syntax.bullet()));
                        } else {
                            lines.push(format!("{} {label}: {value}", syntax.bullet()));
                        }
                    }
                    lines.join("\n")
                })
                .collect::<Vec<_>>()
                .join("\n\n")
        }
        Block::FootnoteDefinition { label, children } => {
            format!(
                "{} {}",
                syntax.text(&format!("[{label}]")),
                blocks_str(children, "\n", syntax, source)
            )
        }
        Block::Html(value) => syntax.text(value),
    }
}

fn render(source: &str, syntax: Syntax) -> String {
    blocks_str(&parse_tree(source), "\n\n", syntax, source)
        .trim()
        .to_string()
}

/// Upstream `telegramText`: markdown → Telegram MarkdownV2.
pub fn telegram_text(markdown: &str) -> String {
    render(markdown, Syntax::TELEGRAM)
}

/// Upstream `whatsappText`: markdown → WhatsApp syntax.
pub fn whatsapp_text(markdown: &str) -> String {
    render(markdown, Syntax::WHATSAPP)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn telegram_escapes_and_marks() {
        assert_eq!(
            telegram_text("Hello **world** and *friends*"),
            "Hello *world* and _friends_"
        );
        assert_eq!(telegram_text("a_b [x]"), "a\\_b \\[x\\]");
        assert_eq!(telegram_text("# Title"), "*Title*");
        assert_eq!(telegram_text("cost * 5"), "cost \\* 5");
    }

    #[test]
    fn telegram_code_and_link() {
        assert_eq!(
            telegram_text("run `cargo test` now"),
            "run `cargo test` now"
        );
        assert_eq!(
            telegram_text("[site](https://example.com/a(b))"),
            "[site](https://example.com/a(b\\))"
        );
        assert_eq!(
            telegram_text("```rust\nfn main() {}\n```"),
            "```rust\nfn main() {}\n```"
        );
    }

    #[test]
    fn telegram_filename_literals_become_code() {
        assert_eq!(
            telegram_text("see notes.md and app.py today"),
            "see `notes.md` and `app.py` today"
        );
        // URLs are not literals (lookbehind excludes the host).
        let rendered = telegram_text("go to example.com/a.md now");
        assert!(!rendered.contains("`a.md`"), "got: {rendered}");
    }

    #[test]
    fn mid_word_emphasis_stays_literal() {
        let rendered = telegram_text("un**frigging**believable");
        assert!(rendered.contains("\\*\\*frigging\\*\\*"), "got: {rendered}");
    }

    #[test]
    fn lists_and_quotes_and_tables() {
        assert_eq!(telegram_text("- one\n- two"), "• one\n• two");
        assert_eq!(telegram_text("1. a\n2. b"), "1\\. a\n2\\. b");
        assert_eq!(telegram_text("- [x] done"), "☑ done");
        assert_eq!(telegram_text("> quoted\n> lines"), ">quoted\n>lines");
        let table = telegram_text("| Name | Age |\n| --- | --- |\n| Ada | 36 |\n| Bo | 7 |");
        assert!(
            table.contains("*Name*") || table.contains("Ada"),
            "got: {table}"
        );
        assert!(table.contains("• Age: 36"), "got: {table}");
    }

    #[test]
    fn breaks_and_thematics() {
        assert_eq!(telegram_text("one\ntwo"), "one\ntwo");
        assert_eq!(telegram_text("one  \ntwo"), "one\ntwo");
        assert_eq!(telegram_text("---"), "———");
        assert_eq!(
            telegram_text("para one\n\npara two"),
            "para one\n\npara two"
        );
    }

    #[test]
    fn whatsapp_syntax() {
        assert_eq!(whatsapp_text("Hello **world**"), "Hello *world*");
        assert_eq!(whatsapp_text("# Title"), "*Title*");
        assert_eq!(
            whatsapp_text("[site](https://example.com)"),
            "site (https://example.com)"
        );
        assert_eq!(whatsapp_text("- one\n- two"), "- one\n- two");
        assert_eq!(whatsapp_text("1. a\n2. b"), "1. a\n2. b");
        assert_eq!(whatsapp_text("> quoted"), "> quoted");
        // Escaped asterisks land in a text node; the WhatsApp
        // literal rule preserves them as code.
        assert_eq!(whatsapp_text("\\*star\\*"), "`*star*`");
        assert_eq!(whatsapp_text("```\ncode\n```"), "```\ncode\n```");
    }
}
