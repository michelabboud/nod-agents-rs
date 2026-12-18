//! The document model shared by every document kind (`pdf`, `docx`,
//! `markdown`, `html`): the agent writes one shape and gets any of them.
//!
//! Text fields accept inline Markdown (`**bold**`, `*italic*`, `` `code` ``,
//! `~~strike~~`, `[link](https://…)`); [`spans`] turns it into styled runs so
//! every renderer styles text the same way. A `markdown` block holds whole
//! Markdown and is expanded into ordinary blocks by [`expand`] before any
//! renderer sees it.

use comrak::nodes::{AstNode, ListType, NodeValue};
use comrak::{Arena, Options, parse_document};
use schemars::JsonSchema;
use serde::Deserialize;

use crate::error::{ArtifactError, Result};

/// Most blocks in one document, after Markdown is expanded.
pub const MAX_BLOCKS: usize = 20_000;
/// Most cells in one table.
pub const MAX_TABLE_CELLS: usize = 200_000;
/// Longest Markdown text accepted in one block, in bytes (comrak has had
/// pathological-input advisories; its authors advise capping input).
pub const MAX_MARKDOWN_BYTES: usize = 512 * 1024;

/// Nested inline styles (emphasis in a link in bold...) followed with their
/// style; deeper ones keep their text unstyled. Bounds the recursion.
pub const MAX_INLINE_DEPTH: usize = 100;
/// Deepest list nesting.
pub const MAX_LIST_DEPTH: usize = 8;

/// A document: optional front matter and a list of blocks.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Document {
    /// Document title, shown at the top and stored as the file's title.
    #[serde(default)]
    pub title: Option<String>,
    /// Line under the title.
    #[serde(default)]
    pub subtitle: Option<String>,
    /// Author, stored in the file's metadata and shown under the title.
    #[serde(default)]
    pub author: Option<String>,
    /// Date shown under the title, as written (for example "18 December 2026").
    #[serde(default)]
    pub date: Option<String>,
    /// The content, top to bottom.
    pub blocks: Vec<Block>,
}

/// One block of content.
#[derive(Debug, Clone, PartialEq, Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum Block {
    /// A heading; level 1 is the largest.
    Heading {
        /// 1 to 6.
        level: u8,
        /// Heading text (inline Markdown allowed).
        text: String,
    },
    /// A paragraph (inline Markdown allowed).
    Paragraph { text: String },
    /// A bulleted or numbered list. An item is a string, or an object with
    /// `text` and nested `items`.
    List {
        items: Vec<ListItem>,
        /// Numbered instead of bulleted.
        #[serde(default)]
        ordered: bool,
    },
    /// A table. Cells accept inline Markdown.
    Table {
        /// Header row; may be empty.
        #[serde(default)]
        header: Vec<String>,
        rows: Vec<Vec<String>>,
        /// Caption under the table.
        #[serde(default)]
        caption: Option<String>,
    },
    /// An image file from the working folder (PNG, JPEG, GIF, WebP or SVG).
    Image {
        /// Path relative to the working folder.
        path: String,
        #[serde(default)]
        caption: Option<String>,
        /// Width as a percentage of the text width, 1 to 100 (default 100).
        #[serde(default)]
        width_percent: Option<u8>,
    },
    /// A quotation (inline Markdown allowed).
    Quote { text: String },
    /// Preformatted code, shown in a monospaced font.
    Code {
        text: String,
        /// Language name, for example "python" (informational).
        #[serde(default)]
        language: Option<String>,
    },
    /// A horizontal rule.
    Divider,
    /// Start the next block on a new page (ignored by formats without pages).
    PageBreak,
    /// Whole Markdown (CommonMark plus tables, strikethrough and task lists),
    /// converted to the blocks above.
    Markdown { text: String },
}

/// A list item: plain text, or text with nested items.
#[derive(Debug, Clone, PartialEq, Deserialize, JsonSchema)]
#[serde(untagged)]
pub enum ListItem {
    Text(String),
    Nested { text: String, items: Vec<ListItem> },
}

impl ListItem {
    pub fn text(&self) -> &str {
        match self {
            Self::Text(text) | Self::Nested { text, .. } => text,
        }
    }

    pub fn children(&self) -> &[ListItem] {
        match self {
            Self::Text(_) => &[],
            Self::Nested { items, .. } => items,
        }
    }
}

/// A run of text with one style.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Span {
    pub text: String,
    pub bold: bool,
    pub italic: bool,
    pub strike: bool,
    pub code: bool,
    /// Link target, when the run is a link.
    pub link: Option<String>,
}

fn options() -> Options<'static> {
    let mut options = Options::default();
    options.extension.table = true;
    options.extension.strikethrough = true;
    options.extension.tasklist = true;
    options.extension.autolink = false;
    options.render.r#unsafe = false;
    options
}

/// Checks the document and replaces every `markdown` block with the blocks
/// its Markdown describes.
pub fn expand(blocks: Vec<Block>) -> Result<Vec<Block>> {
    let mut out = Vec::with_capacity(blocks.len());
    for (index, block) in blocks.into_iter().enumerate() {
        match block {
            Block::Markdown { text } => {
                if text.len() > MAX_MARKDOWN_BYTES {
                    return Err(ArtifactError::limit(format!(
                        "blocks[{index}].text is longer than {MAX_MARKDOWN_BYTES} bytes"
                    )));
                }
                for block in markdown_blocks(&text) {
                    validate(&block, index)?;
                    out.push(block);
                }
            }
            other => {
                validate(&other, index)?;
                out.push(other);
            }
        }
        if out.len() > MAX_BLOCKS {
            return Err(ArtifactError::limit(format!(
                "more than {MAX_BLOCKS} blocks"
            )));
        }
    }
    Ok(out)
}

fn validate(block: &Block, index: usize) -> Result<()> {
    let at = |field: &str| format!("blocks[{index}].{field}");
    match block {
        Block::Heading { level, .. } if !(1..=6).contains(level) => {
            Err(ArtifactError::spec(at("level"), "must be 1 to 6"))
        }
        Block::Table { header, rows, .. } => {
            // Renderers pad every row to the widest one, so the limit is on
            // the padded grid: one wide row over many short rows must not
            // turn 200,000 cells into billions.
            let columns = rows
                .iter()
                .map(Vec::len)
                .chain([header.len()])
                .max()
                .unwrap_or(0);
            let lines = rows.len() + usize::from(!header.is_empty());
            if columns.saturating_mul(lines) > MAX_TABLE_CELLS {
                return Err(ArtifactError::limit(format!(
                    "{} has more than {MAX_TABLE_CELLS} cells once every row is as wide as the widest",
                    at("rows")
                )));
            }
            if rows.is_empty() && header.is_empty() {
                return Err(ArtifactError::spec(at("rows"), "the table is empty"));
            }
            Ok(())
        }
        Block::Image {
            width_percent: Some(width),
            ..
        } if !(1..=100).contains(width) => {
            Err(ArtifactError::spec(at("width_percent"), "must be 1 to 100"))
        }
        Block::List { items, .. } => check_depth(items, 1, &at("items")),
        _ => Ok(()),
    }
}

fn check_depth(items: &[ListItem], depth: usize, at: &str) -> Result<()> {
    if !items.is_empty() && depth > MAX_LIST_DEPTH {
        return Err(ArtifactError::limit(format!(
            "{at} nests deeper than {MAX_LIST_DEPTH} levels"
        )));
    }
    items
        .iter()
        .try_for_each(|item| check_depth(item.children(), depth + 1, at))
}

/// Splits inline Markdown into styled runs. Raw HTML is shown as text.
pub fn spans(text: &str) -> Vec<Span> {
    let arena = Arena::new();
    let escaped = escape_block_starts(text);
    let root = parse_document(&arena, &escaped, &options());
    let mut out = Vec::new();
    for block in root.children() {
        if !out.is_empty() {
            push(&mut out, "\n", &Span::default());
        }
        let before = out.iter().map(|s| s.text.len()).sum::<usize>();
        let value = block.data.borrow().value.clone();
        match value {
            // Escaping inserts backslashes but never adds or removes a line,
            // so an HTML block's lines are read from the original text.
            NodeValue::HtmlBlock(_) => {
                let position = block.data.borrow().sourcepos;
                push(
                    &mut out,
                    &source_lines(text, position.start.line, position.end.line),
                    &Span::default(),
                );
            }
            NodeValue::CodeBlock(_) => {
                literal_block(&value, &Span::default(), &mut out);
            }
            _ => collect_inline(block, &Span::default(), &mut out),
        }
        let after = out.iter().map(|s| s.text.len()).sum::<usize>();
        // A block whose text is not in child nodes (a thematic break, or
        // anything comrak adds later) must not vanish: show its source.
        if after == before {
            let position = block.data.borrow().sourcepos;
            push(
                &mut out,
                &source_lines(&escaped, position.start.line, position.end.line),
                &Span::default(),
            );
        }
    }
    // Some Markdown leaves no block at all (a link reference definition,
    // `[ref]: https://x`); text must still not vanish.
    if out.is_empty() && !text.trim().is_empty() {
        push(&mut out, text.trim(), &Span::default());
    }
    out
}

/// Escapes the line starts that would make inline text into a block: a
/// heading (`# `), quote (`>`), bullet (`- `, `+ `, `* `), numbered item
/// (`1. `, `1) `), rule or underline (`---`, `===`, `***`, `___`), table
/// row (`|`, `:--|--`) or link definition (`[a]: url`). Text given as a
/// heading, paragraph or cell is meant literally: "- 5 items left" keeps its
/// dash. Fences, raw HTML and indented code are left alone; [`spans`] shows
/// them literally already.
fn escape_block_starts(text: &str) -> String {
    let mut out = String::with_capacity(text.len() + 8);
    // An open code fence (its character and length): its lines are shown
    // literally by `spans`, so a backslash would show too. Raw HTML blocks
    // are not guessed here; `spans` prints them from the original text.
    let mut fence: Option<(u8, usize)> = None;
    let mut after_cr = false;
    // Comrak ends a line at LF, CR or CRLF; so does this loop.
    for line in text.split_inclusive(['\n', '\r']) {
        if line == "\n" && after_cr {
            out.push_str(line);
            after_cr = false;
            continue;
        }
        after_cr = line.ends_with('\r');
        let indent = line.len() - line.trim_start_matches(' ').len();
        let (lead, rest) = line.split_at(indent);
        let body = rest.trim_end_matches(['\n', '\r']);
        if let Some((marker, length)) = fence {
            if indent <= 3
                && fence_run(body, marker) >= length
                && body
                    .trim_start_matches(marker as char)
                    .trim_matches([' ', '\t'])
                    .is_empty()
            {
                fence = None;
            }
            out.push_str(line);
            continue;
        }
        if indent > 3 {
            out.push_str(line);
            continue;
        }
        if let Some(marker) = body.bytes().next().filter(|b| *b == b'`' || *b == b'~') {
            let length = fence_run(body, marker);
            // A backtick fence's info string has no backtick (CommonMark):
            // "```x``` is code" is inline code, not a fence.
            let info = &body[length..];
            if length >= 3 && !(marker == b'`' && info.contains('`')) {
                fence = Some((marker, length));
                out.push_str(line);
                continue;
            }
        }
        out.push_str(lead);
        if let Some(at) = block_marker(body) {
            out.push_str(&rest[..at]);
            out.push('\\');
            out.push_str(&rest[at..]);
        } else {
            out.push_str(rest);
        }
    }
    out
}

/// How many `marker` characters `body` starts with.
fn fence_run(body: &str, marker: u8) -> usize {
    body.bytes().take_while(|b| *b == marker).count()
}

/// Where to put the escaping backslash in `body` (a line without its
/// indent), if the line starts a block.
fn block_marker(body: &str) -> Option<usize> {
    let bytes = body.as_bytes();
    let first = *bytes.first()?;
    let spaced = |at: usize| bytes.get(at).is_none_or(|b| *b == b' ' || *b == b'\t');
    match first {
        b'#' | b'>' | b'|' => Some(0),
        b'-' | b'+' | b'*' if spaced(1) => Some(0),
        b'-' | b'*' | b'_' | b'='
            if body.bytes().all(|b| b == first || b == b' ' || b == b'\t') =>
        {
            Some(0)
        }
        b':' | b'-' if body.contains('|') && body.bytes().all(|b| b"|:- \t".contains(&b)) => {
            Some(0)
        }
        b'0'..=b'9' => {
            let digits = bytes.iter().take_while(|b| b.is_ascii_digit()).count();
            (digits <= 9 && matches!(bytes.get(digits), Some(b'.' | b')')) && spaced(digits + 1))
                .then_some(digits)
        }
        b'[' if body
            .find("]:")
            .is_some_and(|end| !body[..end].contains(']')) =>
        {
            Some(0)
        }
        _ => None,
    }
}

/// Lines `first..=last` (1-based, as comrak counts) of `text`, trimmed.
fn source_lines(text: &str, first: usize, last: usize) -> String {
    text.split_inclusive(['\n', '\r'])
        .scan(false, |after_cr, piece| {
            // CRLF is one line end, as in comrak and `escape_block_starts`.
            let joined = piece == "\n" && *after_cr;
            *after_cr = piece.ends_with('\r');
            Some((!joined).then(|| piece.trim_end_matches(['\n', '\r'])))
        })
        .flatten()
        .skip(first.saturating_sub(1))
        .take(last.saturating_sub(first) + 1)
        .collect::<Vec<_>>()
        .join("\n")
        .trim()
        .to_string()
}

fn push(out: &mut Vec<Span>, text: &str, style: &Span) {
    if text.is_empty() {
        return;
    }
    if let Some(last) = out.last_mut() {
        let same = last.bold == style.bold
            && last.italic == style.italic
            && last.strike == style.strike
            && last.code == style.code
            && last.link == style.link;
        if same {
            last.text.push_str(text);
            return;
        }
    }
    out.push(Span {
        text: text.to_string(),
        ..style.clone()
    });
}

fn collect_inline<'a>(node: &'a AstNode<'a>, style: &Span, out: &mut Vec<Span>) {
    collect_inline_at(node, style, out, 0);
}

fn collect_inline_at<'a>(node: &'a AstNode<'a>, style: &Span, out: &mut Vec<Span>, depth: usize) {
    if depth > MAX_INLINE_DEPTH {
        push(out, &flat_text(node), style);
        return;
    }
    for child in node.children() {
        let value = child.data.borrow().value.clone();
        match value {
            NodeValue::Text(text) => push(out, &text, style),
            NodeValue::Code(code) => push(
                out,
                &code.literal,
                &Span {
                    code: true,
                    ..style.clone()
                },
            ),
            NodeValue::SoftBreak => push(out, " ", style),
            NodeValue::LineBreak => push(out, "\n", style),
            NodeValue::HtmlInline(raw) | NodeValue::Raw(raw) => push(out, &raw, style),
            NodeValue::Strong(_) => collect_inline_at(
                child,
                &Span {
                    bold: true,
                    ..style.clone()
                },
                out,
                depth + 1,
            ),
            NodeValue::Emph(_) => collect_inline_at(
                child,
                &Span {
                    italic: true,
                    ..style.clone()
                },
                out,
                depth + 1,
            ),
            NodeValue::Strikethrough(_) => collect_inline_at(
                child,
                &Span {
                    strike: true,
                    ..style.clone()
                },
                out,
                depth + 1,
            ),
            NodeValue::Link(link) => collect_inline_at(
                child,
                &Span {
                    link: safe_link(&link.url),
                    ..style.clone()
                },
                out,
                depth + 1,
            ),
            NodeValue::Image(link) => push(out, &format!("[image: {}]", link.url), style),
            NodeValue::HtmlBlock(_) | NodeValue::CodeBlock(_) => literal_block(&value, style, out),
            _ => collect_inline_at(child, style, out, depth + 1),
        }
    }
}

/// Text Markdown reads as block HTML (`<div>…`) or as code (an indented
/// line, a fence) has no child nodes; it is kept, shown as text.
fn literal_block(value: &NodeValue, style: &Span, out: &mut Vec<Span>) {
    match value {
        NodeValue::HtmlBlock(html) => push(out, html.literal.trim_end(), style),
        NodeValue::CodeBlock(code) => push(
            out,
            code.literal.trim_end(),
            &Span {
                code: code.fenced || style.code,
                ..style.clone()
            },
        ),
        _ => {}
    }
}

/// Only web and mail links are kept; `javascript:`, `file:` and the like
/// become plain text.
pub fn safe_link(url: &str) -> Option<String> {
    let lower = url.trim().to_ascii_lowercase();
    let allowed = ["https://", "http://", "mailto:"]
        .iter()
        .any(|scheme| lower.starts_with(scheme));
    allowed.then(|| url.trim().to_string())
}

/// Plain text of inline Markdown (styles dropped).
pub fn plain(text: &str) -> String {
    spans(text).into_iter().map(|span| span.text).collect()
}

/// Converts whole Markdown into blocks.
pub fn markdown_blocks(text: &str) -> Vec<Block> {
    let arena = Arena::new();
    let root = parse_document(&arena, text, &options());
    let mut out = Vec::new();
    for node in root.children() {
        block_from(node, &mut out);
    }
    out
}

fn block_from<'a>(node: &'a AstNode<'a>, out: &mut Vec<Block>) {
    let value = node.data.borrow().value.clone();
    match value {
        NodeValue::Heading(heading) => out.push(Block::Heading {
            level: heading.level,
            text: inline_text_markdown(node),
        }),
        NodeValue::Paragraph => out.push(Block::Paragraph {
            text: inline_text_markdown(node),
        }),
        NodeValue::List(list) => out.push(Block::List {
            items: list_items(node, 1),
            ordered: list.list_type == ListType::Ordered,
        }),
        NodeValue::BlockQuote | NodeValue::MultilineBlockQuote(_) => out.push(Block::Quote {
            text: node
                .children()
                .map(nested_block_text)
                .collect::<Vec<_>>()
                .join("\n\n"),
        }),
        NodeValue::CodeBlock(code) => out.push(Block::Code {
            text: code.literal.trim_end_matches('\n').to_string(),
            language: Some(
                code.info
                    .split_whitespace()
                    .next()
                    .unwrap_or("")
                    .to_string(),
            )
            .filter(|l| !l.is_empty()),
        }),
        NodeValue::ThematicBreak(_) => out.push(Block::Divider),
        NodeValue::Table(_) => {
            let mut rows: Vec<Vec<String>> = node
                .children()
                .map(|row| row.children().map(inline_text_markdown).collect())
                .collect();
            let header = if rows.is_empty() {
                Vec::new()
            } else {
                rows.remove(0)
            };
            out.push(Block::Table {
                header,
                rows,
                caption: None,
            });
        }
        NodeValue::HtmlBlock(html) => out.push(Block::Paragraph {
            text: escape_inline(html.literal.trim()),
        }),
        _ => {
            for child in node.children() {
                block_from(child, out);
            }
        }
    }
}

/// The inline Markdown of a block node's children, rebuilt from the parsed
/// tree, so styles survive into the block's text and [`spans`] reads them
/// again. Text is escaped so it cannot turn into new markup.
fn inline_text_markdown<'a>(node: &'a AstNode<'a>) -> String {
    let mut out = String::new();
    write_inline(node, &mut out);
    out.trim().to_string()
}

fn write_inline<'a>(node: &'a AstNode<'a>, out: &mut String) {
    write_inline_at(node, out, 0);
}

fn write_inline_at<'a>(node: &'a AstNode<'a>, out: &mut String, depth: usize) {
    if depth > MAX_INLINE_DEPTH {
        out.push_str(&escape_inline(&flat_text(node)));
        return;
    }
    for child in node.children() {
        let value = child.data.borrow().value.clone();
        match value {
            NodeValue::Text(text) => out.push_str(&escape_inline(&text)),
            NodeValue::Code(code) => {
                let fence = if code.literal.contains('`') {
                    "`` "
                } else {
                    "`"
                };
                let close = if code.literal.contains('`') {
                    " ``"
                } else {
                    "`"
                };
                out.push_str(fence);
                out.push_str(&code.literal);
                out.push_str(close);
            }
            NodeValue::SoftBreak => out.push(' '),
            NodeValue::LineBreak => out.push_str("  \n"),
            NodeValue::HtmlInline(raw) | NodeValue::Raw(raw) => out.push_str(&escape_inline(&raw)),
            NodeValue::Strong(_) => wrap(child, "**", out, depth + 1),
            NodeValue::Emph(_) => wrap(child, "*", out, depth + 1),
            NodeValue::Strikethrough(_) => wrap(child, "~~", out, depth + 1),
            NodeValue::Link(link) => {
                out.push('[');
                write_inline_at(child, out, depth + 1);
                out.push_str("](");
                out.push_str(&link.url.replace(')', "%29").replace(' ', "%20"));
                out.push(')');
            }
            NodeValue::Image(link) => {
                out.push_str(&escape_inline(&format!("[image: {}]", link.url)))
            }
            NodeValue::Paragraph => {
                if !out.is_empty() {
                    out.push(' ');
                }
                write_inline_at(child, out, depth + 1);
            }
            NodeValue::CodeBlock(_) | NodeValue::HtmlBlock(_) => write_literal_lines(&value, out),
            _ => write_inline_at(child, out, depth + 1),
        }
    }
}

/// The text of one block nested in a quote or a list item. A code or HTML
/// block has no inline children, so its lines are written out directly:
/// code as code spans, one per line, HTML escaped. Nothing nested in a
/// quote or a list item vanishes.
fn nested_block_text<'a>(node: &'a AstNode<'a>) -> String {
    let value = node.data.borrow().value.clone();
    match value {
        NodeValue::CodeBlock(_) | NodeValue::HtmlBlock(_) => {
            let mut out = String::new();
            write_literal_lines(&value, &mut out);
            out.trim().to_string()
        }
        _ => inline_text_markdown(node),
    }
}

fn write_literal_lines(value: &NodeValue, out: &mut String) {
    match value {
        NodeValue::CodeBlock(code) => {
            for line in code.literal.lines().filter(|l| !l.trim().is_empty()) {
                separate_line(out);
                let (open, close) = if line.contains('`') {
                    ("`` ", " ``")
                } else {
                    ("`", "`")
                };
                out.push_str(open);
                out.push_str(line);
                out.push_str(close);
            }
        }
        NodeValue::HtmlBlock(html) => {
            for line in html.literal.lines().filter(|l| !l.trim().is_empty()) {
                separate_line(out);
                out.push_str(&escape_inline(line));
            }
        }
        _ => {}
    }
}

/// Ends the current line with a hard break, unless nothing is written yet.
fn separate_line(out: &mut String) {
    let trimmed = out.trim_end_matches(' ').len();
    out.truncate(trimmed);
    if !out.is_empty() && !out.ends_with('\n') {
        out.push_str("  \n");
    }
}

fn wrap<'a>(node: &'a AstNode<'a>, marker: &str, out: &mut String, depth: usize) {
    out.push_str(marker);
    write_inline_at(node, out, depth);
    out.push_str(marker);
}

/// The text under `node`, unstyled, gathered without recursion: past
/// [`MAX_INLINE_DEPTH`] nested styles, deeper text is kept but not styled,
/// so 60,000 nested `*` cannot overflow the stack.
fn flat_text<'a>(node: &'a AstNode<'a>) -> String {
    let mut text = String::new();
    for descendant in node.descendants().skip(1) {
        match &descendant.data.borrow().value {
            NodeValue::Text(literal) => text.push_str(literal),
            NodeValue::Code(code) => text.push_str(&code.literal),
            NodeValue::HtmlInline(raw) | NodeValue::Raw(raw) => text.push_str(raw),
            NodeValue::SoftBreak => text.push(' '),
            NodeValue::LineBreak => text.push('\n'),
            _ => {}
        }
    }
    text
}

fn escape_inline(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for c in text.chars() {
        if matches!(c, '\\' | '`' | '*' | '_' | '[' | ']' | '<' | '>' | '~') {
            out.push('\\');
        }
        out.push(c);
    }
    out
}

fn list_items<'a>(list: &'a AstNode<'a>, depth: usize) -> Vec<ListItem> {
    let mut items = Vec::new();
    for item in list.children() {
        let mut text = Vec::new();
        let mut nested = Vec::new();
        for part in item.children() {
            let value = part.data.borrow().value.clone();
            match value {
                NodeValue::List(_) if depth < MAX_LIST_DEPTH => {
                    nested.extend(list_items(part, depth + 1))
                }
                _ => text.push(nested_block_text(part)),
            }
        }
        let text = text.join(" ");
        items.push(if nested.is_empty() {
            ListItem::Text(text)
        } else {
            ListItem::Nested {
                text,
                items: nested,
            }
        });
    }
    items
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn text_markdown_reads_as_blocks_is_never_dropped() {
        let text = |input: &str| spans(input).into_iter().map(|s| s.text).collect::<String>();
        assert_eq!(text("<div>hello</div>"), "<div>hello</div>");
        assert_eq!(
            text("<script>alert(1)</script>"),
            "<script>alert(1)</script>"
        );
        assert_eq!(text("    indented"), "indented");
        assert_eq!(text("---"), "---");
        assert_eq!(
            text("[ref]: https://example.com"),
            "[ref]: https://example.com"
        );
        assert_eq!(text("a\n\n<div>b</div>"), "a\n<div>b</div>");
        // Inline text that Markdown would read as a block keeps its marker.
        for literal in [
            "- 5 items left",
            "+ plus",
            "* star",
            "# 1 priority",
            "1. first",
            "2) second",
            "> not a quote",
            "| a | b |",
            "***",
            "===",
            "[^1]: note",
        ] {
            assert_eq!(text(literal), literal);
        }
        assert_eq!(text("a | b\n--|--"), "a | b --|--");
        assert_eq!(text("Intro\r1. item"), "Intro 1. item");
        assert_eq!(text("Title\n---\t"), "Title ---");
        // Lines inside a fence or an HTML block are shown as written, with no
        // escaping backslash.
        let code = text("```\n# a comment\n- item\n1. step\n```");
        assert_eq!(code, "# a comment\n- item\n1. step");
        let html = text("<div>\n# not a heading\n</div>\n\n- after");
        assert!(
            html.contains("\n# not a heading\n") && html.ends_with("- after"),
            "{html:?}"
        );
        assert_eq!(text("Title\n---"), "Title ---");
        // A line starting with `<` is not taken for HTML: markers after it stay.
        assert_eq!(text("<3 love\n1. first"), "<3 love 1. first");
        assert_eq!(text("<= 5 items\n- milk"), "<= 5 items - milk");
        assert_eq!(
            text("Text\n<b>bold</b> next\n- item"),
            "Text <b>bold</b> next - item"
        );
        assert_eq!(text("```x``` is code\n- item"), "x is code - item");
        assert_eq!(text("<!--\n\n# x\n-->"), "<!--\n\n# x\n-->");
        // Only spaces and tabs may follow a closing fence (CommonMark): after a
        // non-breaking space the fence stays open, so the next line is code.
        let open = text("```\na\n```\u{a0}\n# b");
        assert!(!open.contains('\\') && open.contains("# b"), "{open:?}");
        // Styling still works after an escaped marker.
        let styled = spans("- **bold** stays");
        assert!(
            styled.iter().any(|s| s.bold && s.text == "bold"),
            "{styled:?}"
        );
        let fenced = spans("```\nlet x = 1;\n```");
        assert!(
            fenced[0].code && fenced[0].text == "let x = 1;",
            "{fenced:?}"
        );
    }
    #[test]
    fn deeply_nested_styles_keep_their_text_without_overflowing_the_stack() {
        // About 120 KB: 60,000 nested emphasis markers each side. Run on a
        // 1 MiB stack, smaller than any the tool runs on.
        let text = format!("{}deep{}", "*".repeat(60_000), "*".repeat(60_000));
        let handle = std::thread::Builder::new()
            .stack_size(1024 * 1024)
            .spawn(move || {
                let inline = plain(&text);
                let blocks = markdown_blocks(&format!("> {text}\n\n- {text}\n"));
                (inline, blocks)
            })
            .unwrap();
        let (inline, blocks) = handle.join().expect("no stack overflow");
        assert!(
            inline.contains("deep"),
            "{}",
            &inline[..inline.len().min(80)]
        );
        assert_eq!(blocks.len(), 2, "{blocks:?}");
    }

    #[test]
    fn code_and_html_nested_in_quotes_and_lists_are_kept() {
        let blocks = markdown_blocks("> before\n>\n> ```\n> let x = 1;\n> ```\n");
        let Block::Quote { text } = &blocks[0] else {
            panic!("{blocks:?}")
        };
        assert!(
            plain(text).contains("before") && plain(text).contains("let x = 1;"),
            "{text}"
        );
        let blocks = markdown_blocks("- step\n\n  ```\n  run --now\n  ```\n\n  <b>raw</b>\n");
        let Block::List { items, .. } = &blocks[0] else {
            panic!("{blocks:?}")
        };
        let item = plain(items[0].text());
        assert!(
            item.contains("run --now") && item.contains("<b>raw</b>"),
            "{item}"
        );
    }

    #[test]
    fn inline_markdown_becomes_styled_spans() {
        let runs =
            spans("Plain **bold** *it* `code` [site](https://x.org) [bad](javascript:alert(1))");
        let bold = runs.iter().find(|s| s.bold).unwrap();
        assert_eq!(bold.text, "bold");
        assert!(runs.iter().any(|s| s.italic && s.text == "it"));
        assert!(runs.iter().any(|s| s.code && s.text == "code"));
        let link = runs.iter().find(|s| s.link.is_some()).unwrap();
        assert_eq!(link.link.as_deref(), Some("https://x.org"));
        assert!(
            runs.iter()
                .any(|s| s.text.contains("bad") && s.link.is_none())
        );
        assert_eq!(plain("a **b**"), "a b");
    }

    #[test]
    fn markdown_expands_into_blocks() {
        let blocks = expand(vec![Block::Markdown {
            text: "# Title\n\nSome **bold** text.\n\n- one\n- two\n  - nested\n\n| a | b |\n|---|---|\n| 1 | 2 |\n\n```rust\nfn main() {}\n```\n\n---\n\n> quoted\n".into(),
        }])
        .unwrap();
        assert_eq!(
            blocks[0],
            Block::Heading {
                level: 1,
                text: "Title".into()
            }
        );
        assert!(matches!(&blocks[1], Block::Paragraph { text } if text.contains("**bold**")));
        match &blocks[2] {
            Block::List { items, ordered } => {
                assert!(!ordered);
                assert_eq!(items[0].text(), "one");
                assert_eq!(items[1].children()[0].text(), "nested");
            }
            other => panic!("{other:?}"),
        }
        match &blocks[3] {
            Block::Table { header, rows, .. } => {
                assert_eq!(header, &vec!["a".to_string(), "b".to_string()]);
                assert_eq!(rows, &vec![vec!["1".to_string(), "2".to_string()]]);
            }
            other => panic!("{other:?}"),
        }
        assert!(matches!(&blocks[4], Block::Code { language: Some(l), .. } if l == "rust"));
        assert_eq!(blocks[5], Block::Divider);
        assert!(matches!(&blocks[6], Block::Quote { text } if text == "quoted"));
    }

    #[test]
    fn blocks_parse_from_json_and_bad_fields_are_refused() {
        let doc: Document = crate::kind::parse_spec(serde_json::json!({
            "title": "T",
            "blocks": [
                { "type": "heading", "level": 2, "text": "H" },
                { "type": "list", "items": ["a", { "text": "b", "items": ["c"] }] },
                { "type": "page_break" }
            ]
        }))
        .unwrap();
        assert_eq!(doc.blocks.len(), 3);
        let error = crate::kind::parse_spec::<Document>(serde_json::json!({
            "blocks": [{ "type": "paragraph", "txt": "x" }]
        }))
        .unwrap_err();
        assert!(error.to_string().contains("blocks[0]"), "{error}");
    }

    #[test]
    fn lists_may_nest_exactly_max_list_depth_levels() {
        let nested = |levels: usize| {
            (0..levels)
                .map(|level| format!("{}- level {}\n", "  ".repeat(level), level + 1))
                .collect::<String>()
        };
        assert!(
            expand(vec![Block::Markdown {
                text: nested(MAX_LIST_DEPTH)
            }])
            .is_ok()
        );
        let mut item = ListItem::Text("deepest".into());
        for _ in 0..MAX_LIST_DEPTH {
            item = ListItem::Nested {
                text: "x".into(),
                items: vec![item],
            };
        }
        let too_deep = expand(vec![Block::List {
            items: vec![item],
            ordered: false,
        }]);
        assert!(too_deep.unwrap_err().to_string().contains("deeper"));
    }

    #[test]
    fn validation_catches_bad_levels_widths_and_huge_tables() {
        let bad = expand(vec![Block::Heading {
            level: 9,
            text: "x".into(),
        }]);
        assert!(bad.unwrap_err().to_string().contains("blocks[0].level"));
        let wide = expand(vec![Block::Image {
            path: "a.png".into(),
            caption: None,
            width_percent: Some(0),
        }]);
        assert!(wide.is_err());
        let huge = expand(vec![Block::Table {
            header: vec![],
            rows: vec![vec![String::new(); 1000]; 201],
            caption: None,
        }]);
        assert!(huge.unwrap_err().to_string().contains("cells"));
        // 2,000 real cells, but padded to the one wide row: about a million.
        let mut ragged = vec![vec!["x".to_string()]; 1000];
        ragged.push(vec!["x".to_string(); 1000]);
        let ragged = expand(vec![Block::Table {
            header: vec![],
            rows: ragged,
            caption: None,
        }]);
        assert!(ragged.unwrap_err().to_string().contains("widest"));
        // A Markdown table is checked too: Markdown pads rows to the header.
        let markdown = format!(
            "{}\n{}\n{}",
            "|a".repeat(1000),
            "|-".repeat(1000),
            "|x\n".repeat(300)
        );
        let from_markdown = expand(vec![Block::Markdown { text: markdown }]);
        assert!(from_markdown.unwrap_err().to_string().contains("widest"));
    }
}
