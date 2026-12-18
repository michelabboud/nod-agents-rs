//! `markdown`: a CommonMark (GitHub-flavoured tables and strikethrough) file
//! from the shared document model.
//!
//! Inline Markdown in the spec is parsed into styled runs ([`doc::spans`]) and
//! written back with every run's text escaped, so the styles the agent asked
//! for survive while anything else (a `#` at a line start, raw HTML, a pipe in
//! a table, a stray fence) stays literal text.

use std::path::{Component, Path, PathBuf};

use crate::doc::{self, Block, Document, ListItem, Span};
use crate::error::{ArtifactError, Result};
use crate::kind::{Ctx, Kind, Produced};

pub struct Markdown;

impl Kind for Markdown {
    const NAME: &'static str = "markdown";
    const SUMMARY: &'static str = "A Markdown (.md) file from document blocks, with text safely escaped; images become relative links.";
    const EXTENSIONS: &'static [&'static str] = &["md", "markdown"];
    type Spec = Document;

    fn make(spec: Document, ctx: &Ctx<'_>) -> Result<Produced> {
        let base = ctx
            .output
            .parent()
            .map(Path::to_path_buf)
            .unwrap_or_else(|| ctx.root.base().to_path_buf());
        let images = |path: &str| -> Result<String> {
            let real = ctx.root.input(path)?;
            Ok(relative(&base, &real))
        };
        Ok(Produced::Bytes(render(spec, &images)?.into_bytes()))
    }
}

/// Writes the document. `image` resolves an image path from the spec to the
/// link written into the file.
fn render(document: Document, image: &dyn Fn(&str) -> Result<String>) -> Result<String> {
    let blocks = doc::expand(document.blocks)?;
    let mut parts: Vec<String> = Vec::new();
    if let Some(title) = &document.title {
        parts.push(format!("# {}", single_line(&inline(title, Context::Text))));
    }
    if let Some(subtitle) = &document.subtitle {
        let spans = italic_spans(subtitle);
        parts.push(write_spans(&spans, Context::Text));
    }
    let byline: Vec<&str> = [document.author.as_deref(), document.date.as_deref()]
        .into_iter()
        .flatten()
        .collect();
    if !byline.is_empty() {
        parts.push(escape_text(&byline.join(" · "), Context::Text, true));
    }
    if parts.is_empty() && blocks.is_empty() {
        return Err(ArtifactError::spec(
            "blocks",
            "the document is empty; add blocks or a title",
        ));
    }
    // Two lists of the same kind in a row would merge into one; alternating
    // the marker keeps them apart.
    let mut list_toggle = false;
    let mut previous_was_list = false;
    for (index, block) in blocks.iter().enumerate() {
        let is_list = matches!(block, Block::List { .. });
        if is_list && previous_was_list {
            list_toggle = !list_toggle;
        } else if is_list {
            list_toggle = false;
        }
        previous_was_list = is_list;
        if let Some(text) = write_block(block, index, list_toggle, image)? {
            parts.push(text);
        }
    }
    let mut out = parts.join("\n\n");
    out.push('\n');
    Ok(out)
}

fn write_block(
    block: &Block,
    index: usize,
    alternate: bool,
    image: &dyn Fn(&str) -> Result<String>,
) -> Result<Option<String>> {
    Ok(match block {
        Block::Heading { level, text } => {
            let hashes = "#".repeat(usize::from(*level).clamp(1, 6));
            let body = single_line(&inline(text, Context::Text));
            Some(if body.is_empty() {
                hashes
            } else {
                format!("{hashes} {body}")
            })
        }
        Block::Paragraph { text } => Some(inline(text, Context::Text)).filter(|t| !t.is_empty()),
        Block::List { items, ordered } => {
            let mut out = String::new();
            write_list(items, *ordered, alternate, "", &mut out);
            Some(out.trim_end().to_string())
        }
        Block::Table {
            header,
            rows,
            caption,
        } => Some(write_table(header, rows, caption.as_deref())),
        Block::Image { path, caption, .. } => {
            let link = image(path).map_err(|error| match error {
                ArtifactError::Path { message, .. } => {
                    ArtifactError::path(format!("blocks[{index}].path: {path}"), message)
                }
                other => other,
            })?;
            let alt = caption
                .as_deref()
                .map(|c| single_line(&escape_text(&doc::plain(c), Context::Text, false)))
                .unwrap_or_default();
            let mut out = format!("![{alt}](<{}>)", link_destination(&link));
            if let Some(caption) = caption {
                let spans = italic_spans(caption);
                out.push_str("\n\n");
                out.push_str(&write_spans(&spans, Context::Text));
            }
            Some(out)
        }
        Block::Quote { text } => {
            let body = inline(text, Context::Text);
            Some(
                body.lines()
                    .map(|line| {
                        if line.is_empty() {
                            ">".to_string()
                        } else {
                            format!("> {line}")
                        }
                    })
                    .collect::<Vec<_>>()
                    .join("\n"),
            )
        }
        Block::Code { text, language } => {
            let fence = "`".repeat(longest_run(text, '`').max(2) + 1);
            let info = language.as_deref().map(info_string).unwrap_or_default();
            Some(format!("{fence}{info}\n{text}\n{fence}"))
        }
        Block::Divider => Some("---".into()),
        Block::PageBreak => None,
        // `doc::expand` has already replaced every Markdown block.
        Block::Markdown { text } => Some(inline(text, Context::Text)),
    })
}

fn write_list(items: &[ListItem], ordered: bool, alternate: bool, indent: &str, out: &mut String) {
    for (number, item) in items.iter().enumerate() {
        let marker = match (ordered, alternate) {
            (false, false) => "-".to_string(),
            (false, true) => "*".to_string(),
            (true, false) => format!("{}.", number + 1),
            (true, true) => format!("{})", number + 1),
        };
        let inner = format!("{indent}{}", " ".repeat(marker.len() + 1));
        let body = inline(item.text(), Context::Text);
        out.push_str(indent);
        out.push_str(&marker);
        for (i, line) in body.lines().enumerate() {
            if i == 0 {
                out.push(' ');
            } else {
                out.push('\n');
                out.push_str(&inner);
            }
            out.push_str(line);
        }
        out.push('\n');
        if !item.children().is_empty() {
            // Nested lists use the other marker style of their own kind,
            // which never merges with the parent.
            write_list(item.children(), ordered, false, &inner, out);
        }
    }
}

fn write_table(header: &[String], rows: &[Vec<String>], caption: Option<&str>) -> String {
    let columns = rows
        .iter()
        .map(Vec::len)
        .chain(std::iter::once(header.len()))
        .max()
        .unwrap_or(0)
        .max(1);
    let row = |cells: &[String]| -> String {
        let mut line = String::from("|");
        for column in 0..columns {
            let cell = cells.get(column).map(String::as_str).unwrap_or("");
            let text = single_line(&inline(cell, Context::Table));
            line.push(' ');
            line.push_str(&text);
            line.push_str(" |");
        }
        line
    };
    let mut lines = vec![row(header)];
    lines.push(format!("|{}", " --- |".repeat(columns)));
    lines.extend(rows.iter().map(|cells| row(cells)));
    let mut out = lines.join("\n");
    if let Some(caption) = caption {
        let spans = italic_spans(caption);
        out.push_str("\n\n");
        out.push_str(&write_spans(&spans, Context::Text));
    }
    out
}

/// The runs of inline Markdown, all set in italics, with neighbours of the
/// same style merged so the markers do not repeat.
fn italic_spans(text: &str) -> Vec<Span> {
    let mut out: Vec<Span> = Vec::new();
    for span in doc::spans(text) {
        let span = Span {
            italic: true,
            ..span
        };
        match out.last_mut() {
            Some(last)
                if last.bold == span.bold
                    && last.strike == span.strike
                    && last.code == span.code
                    && last.link == span.link =>
            {
                last.text.push_str(&span.text);
            }
            _ => out.push(span),
        }
    }
    out
}

/// Where inline text is written: table cells also escape pipes inside code.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Context {
    Text,
    Table,
}

/// Inline Markdown from the spec, re-written with escaped text.
fn inline(text: &str, context: Context) -> String {
    write_spans(&doc::spans(text), context)
}

/// Joins hard-broken lines with spaces, for headings and table cells.
fn single_line(text: &str) -> String {
    text.lines()
        .map(|line| line.trim_end_matches('\\').trim())
        .filter(|line| !line.is_empty())
        .collect::<Vec<_>>()
        .join(" ")
}

fn write_spans(spans: &[Span], context: Context) -> String {
    let mut out = String::new();
    for span in spans {
        let at_line_start = out.is_empty() || out.ends_with('\n');
        out.push_str(&write_span(span, context, at_line_start));
    }
    // A hard line break may not end a block.
    out.trim_end_matches(['\n', '\\', ' ']).to_string()
}

fn write_span(span: &Span, context: Context, at_line_start: bool) -> String {
    let text = span.text.as_str();
    let core = text.trim_matches(|c: char| c == ' ' || c == '\t');
    if core.is_empty() {
        return escape_text(text, context, at_line_start);
    }
    let start = text.len() - text.trim_start_matches([' ', '\t']).len();
    let leading = text.get(..start).unwrap_or("");
    let trailing = text.get(start + core.len()..).unwrap_or("");
    let body = if span.code {
        code_span(core, context)
    } else {
        escape_text(core, context, at_line_start && leading.is_empty())
    };
    let mut open = String::new();
    let mut close = String::new();
    if span.strike {
        open.push_str("~~");
    }
    if span.bold {
        open.push_str("**");
    }
    if span.italic {
        open.push('*');
    }
    for marker in ["*", "**", "~~"] {
        let used = match marker {
            "*" => span.italic,
            "**" => span.bold,
            _ => span.strike,
        };
        if used {
            close.push_str(marker);
        }
    }
    let mut styled = format!("{open}{body}{close}");
    if let Some(url) = &span.link {
        let mut destination = link_destination(url);
        if context == Context::Table {
            destination = destination.replace('|', "%7C");
        }
        styled = format!("[{styled}](<{destination}>)");
    }
    format!(
        "{}{styled}{}",
        escape_text(leading, context, false),
        escape_text(trailing, context, false)
    )
}

/// A link destination safe inside `<...>`.
fn link_destination(url: &str) -> String {
    url.replace('<', "%3C")
        .replace('>', "%3E")
        .replace(['\n', '\r'], "")
}

/// A code span whose fence is longer than any backtick run inside it.
fn code_span(text: &str, context: Context) -> String {
    let mut body = text.replace(['\n', '\r'], " ");
    if context == Context::Table {
        body = body.replace('|', "\\|");
    }
    let fence = "`".repeat(longest_run(&body, '`') + 1);
    let pad = body.starts_with('`') || body.ends_with('`');
    if pad {
        format!("{fence} {body} {fence}")
    } else {
        format!("{fence}{body}{fence}")
    }
}

fn longest_run(text: &str, wanted: char) -> usize {
    let mut longest = 0;
    let mut current = 0;
    for c in text.chars() {
        if c == wanted {
            current += 1;
            longest = longest.max(current);
        } else {
            current = 0;
        }
    }
    longest
}

/// A fenced code block's info string: a plain language name or nothing.
fn info_string(language: &str) -> String {
    language
        .trim()
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '_' | '#' | '.'))
        .take(32)
        .collect()
}

/// Escapes text so it reads as itself. Inline syntax characters are escaped
/// everywhere; characters that only start a block (`-`, `+`, `=`, a number
/// followed by `.` or `)`) are escaped at the start of a line. Line breaks
/// inside the text become hard breaks.
fn escape_text(text: &str, context: Context, at_line_start: bool) -> String {
    let mut out = String::with_capacity(text.len() + 8);
    let mut line_start = at_line_start;
    let mut digits_only = false;
    for c in text.chars() {
        if c == '\r' {
            continue;
        }
        if c == '\n' {
            if context == Context::Table {
                out.push(' ');
            } else {
                out.push_str("\\\n");
                line_start = true;
                digits_only = false;
            }
            continue;
        }
        if line_start && (c == ' ' || c == '\t') {
            // Leading indentation could turn a line into a code block.
            continue;
        }
        let block_start = line_start && matches!(c, '-' | '+' | '=');
        let list_number = digits_only && matches!(c, '.' | ')');
        let inline_syntax = matches!(
            c,
            '\\' | '`' | '*' | '_' | '[' | ']' | '<' | '>' | '~' | '#' | '|' | '&' | '!'
        );
        if inline_syntax || block_start || list_number {
            out.push('\\');
        }
        out.push(c);
        digits_only = (line_start || digits_only) && c.is_ascii_digit();
        line_start = false;
    }
    out
}

/// The path of `target` relative to the folder `from`, with `/` separators.
fn relative(from: &Path, target: &Path) -> String {
    let from: Vec<Component> = from.components().collect();
    let to: Vec<Component> = target.components().collect();
    let common = from.iter().zip(&to).take_while(|(a, b)| a == b).count();
    let mut path = PathBuf::new();
    for _ in common..from.len() {
        path.push("..");
    }
    for part in to.iter().skip(common) {
        path.push(part.as_os_str());
    }
    path.to_string_lossy().replace('\\', "/")
}

#[cfg(test)]
mod tests {
    use super::*;
    use comrak::nodes::{AstNode, NodeValue};
    use comrak::{Arena, Options, parse_document};

    fn spec(value: serde_json::Value) -> Document {
        crate::kind::parse_spec(value).unwrap()
    }

    fn no_images(_: &str) -> Result<String> {
        Err(ArtifactError::path("x", "no images in this test"))
    }

    fn gfm() -> Options<'static> {
        let mut options = Options::default();
        options.extension.table = true;
        options.extension.strikethrough = true;
        options
    }

    /// Every node kind in the parsed output, depth first, by name.
    fn node_kinds(markdown: &str) -> Vec<String> {
        let arena = Arena::new();
        let root = parse_document(&arena, markdown, &gfm());
        let mut kinds = Vec::new();
        fn walk<'a>(node: &'a AstNode<'a>, kinds: &mut Vec<String>) {
            let name = format!("{:?}", node.data.borrow().value);
            kinds.push(name.split(['(', ' ', '{']).next().unwrap_or("").to_string());
            for child in node.children() {
                walk(child, kinds);
            }
        }
        walk(root, &mut kinds);
        kinds
    }

    #[test]
    fn structure_survives_a_comrak_round_trip() {
        let original = vec![
            Block::Heading {
                level: 2,
                text: "Section **one**".into(),
            },
            Block::Paragraph {
                text:
                    "Some **bold**, *italic*, ~~old~~, `code` and [a link](https://example.org/a b)"
                        .into(),
            },
            Block::List {
                ordered: false,
                items: vec![
                    ListItem::Text("alpha".into()),
                    ListItem::Nested {
                        text: "beta".into(),
                        items: vec![ListItem::Text("gamma".into())],
                    },
                ],
            },
            Block::List {
                ordered: true,
                items: vec![
                    ListItem::Text("first".into()),
                    ListItem::Text("second".into()),
                ],
            },
            Block::Table {
                header: vec!["Name".into(), "Note".into()],
                rows: vec![vec!["a | b".into(), "`x|y`".into()], vec!["c".into()]],
                caption: None,
            },
            Block::Code {
                text: "let s = \"```\";\n````".into(),
                language: Some("rust".into()),
            },
            Block::Quote {
                text: "quoted *text*".into(),
            },
            Block::Divider,
        ];
        let markdown = render(
            Document {
                title: Some("Title".into()),
                subtitle: None,
                author: None,
                date: None,
                blocks: original.clone(),
            },
            &no_images,
        )
        .unwrap();
        let back = doc::markdown_blocks(&markdown);
        assert_eq!(
            back[0],
            Block::Heading {
                level: 1,
                text: "Title".into()
            }
        );
        let back = &back[1..];
        assert_eq!(back.len(), original.len(), "{markdown}\n{back:#?}");
        for (before, after) in original.iter().zip(back) {
            match (before, after) {
                (Block::Heading { level: a, text: t }, Block::Heading { level: b, text: u }) => {
                    assert_eq!(a, b);
                    assert_eq!(doc::spans(t), doc::spans(u));
                }
                (Block::Paragraph { text: t }, Block::Paragraph { text: u })
                | (Block::Quote { text: t }, Block::Quote { text: u }) => {
                    assert_eq!(doc::spans(t), doc::spans(u), "{markdown}");
                }
                (
                    Block::List {
                        items: a,
                        ordered: x,
                    },
                    Block::List {
                        items: b,
                        ordered: y,
                    },
                ) => {
                    assert_eq!(x, y);
                    assert_eq!(a, b, "{markdown}");
                }
                (
                    Block::Table {
                        header: h, rows: r, ..
                    },
                    Block::Table {
                        header: h2,
                        rows: r2,
                        ..
                    },
                ) => {
                    assert_eq!(h, h2);
                    assert_eq!(doc::plain(&r2[0][0]), "a | b");
                    assert_eq!(doc::spans(&r2[0][1]), doc::spans("`x|y`"), "{markdown}");
                    assert_eq!(r2[1], vec!["c".to_string(), String::new()]);
                    assert_eq!(r.len(), r2.len());
                }
                (a, b) => assert_eq!(a, b, "{markdown}"),
            }
        }
    }

    fn compact(text: &str) -> String {
        text.chars().filter(|c| !c.is_whitespace()).collect()
    }

    #[test]
    fn hostile_text_stays_literal() {
        let hostile = [
            "# not a heading",
            "- not a list",
            "1. not a list",
            "> not a quote",
            "<script>alert(1)</script>",
            "[x](javascript:alert(1)) ![img](http://evil/x.png)",
            "| a | b |",
            "```\nfence",
            "    indented",
            "===",
            "&amp; &lt;",
            "a\\*b\\*",
            "<!-- comment -->",
            "[ref]: http://evil",
            "* * *",
            "+ plus",
            "2) paren",
        ];
        // As table cells.
        let blocks = hostile
            .iter()
            .map(|text| Block::Table {
                header: vec![(*text).into()],
                rows: vec![vec![(*text).into()]],
                caption: None,
            })
            .collect::<Vec<_>>();
        let markdown = render(
            Document {
                title: None,
                subtitle: None,
                author: None,
                date: None,
                blocks,
            },
            &no_images,
        )
        .unwrap();
        let kinds = node_kinds(&markdown);
        for forbidden in [
            "HtmlInline",
            "HtmlBlock",
            "Link",
            "Image",
            "Heading",
            "List",
            "CodeBlock",
            "BlockQuote",
        ] {
            assert!(
                !kinds.iter().any(|k| k == forbidden),
                "{forbidden} in {markdown}"
            );
        }
        assert_eq!(
            kinds.iter().filter(|k| *k == "Table").count(),
            hostile.len(),
            "{markdown}"
        );
        // As a title (inline Markdown), an author (literal text) and a paragraph.
        for text in hostile {
            let markdown = render(
                Document {
                    title: Some(text.into()),
                    subtitle: None,
                    author: Some(text.into()),
                    date: None,
                    blocks: vec![Block::Paragraph { text: text.into() }],
                },
                &no_images,
            )
            .unwrap();
            let kinds = node_kinds(&markdown);
            for forbidden in [
                "HtmlInline",
                "HtmlBlock",
                "Image",
                "List",
                "CodeBlock",
                "BlockQuote",
                "Table",
                "ThematicBreak",
            ] {
                assert!(
                    !kinds.iter().any(|k| k == forbidden),
                    "{forbidden} from {text:?}: {markdown}"
                );
            }
            let texts = top_level_texts(&markdown);
            let meaning = compact(&doc::plain(text));
            let expected = if meaning.is_empty() {
                vec![meaning.clone(), compact(text)]
            } else {
                vec![meaning.clone(), compact(text), meaning.clone()]
            };
            assert_eq!(texts, expected, "{text:?}: {markdown}");
        }
    }

    /// The literal text of each top-level block as comrak reads it,
    /// whitespace removed.
    fn top_level_texts(markdown: &str) -> Vec<String> {
        let arena = Arena::new();
        let root = parse_document(&arena, markdown, &gfm());
        root.children()
            .map(|block| {
                let mut text = String::new();
                for node in block.descendants() {
                    match &node.data.borrow().value {
                        NodeValue::Text(t) => text.push_str(t),
                        NodeValue::Code(code) => text.push_str(&code.literal),
                        _ => {}
                    }
                }
                compact(&text)
            })
            .collect()
    }

    #[test]
    fn code_fences_outgrow_backticks_inside() {
        let markdown = render(
            Document {
                title: None,
                subtitle: None,
                author: None,
                date: None,
                blocks: vec![Block::Code {
                    text: "````\n```inner\n````".into(),
                    language: Some("md`x".into()),
                }],
            },
            &no_images,
        )
        .unwrap();
        assert!(markdown.starts_with("`````mdx\n"), "{markdown}");
        assert_eq!(
            doc::markdown_blocks(&markdown),
            vec![Block::Code {
                text: "````\n```inner\n````".into(),
                language: Some("mdx".into())
            }]
        );
    }

    #[test]
    fn adjacent_lists_and_styles_stay_apart() {
        let markdown = render(
            spec(serde_json::json!({ "blocks": [
                { "type": "list", "items": ["a"] },
                { "type": "list", "items": ["b"] },
                { "type": "paragraph", "text": "**bold** *it* plain **x** *y*" },
            ]})),
            &no_images,
        )
        .unwrap();
        let back = doc::markdown_blocks(&markdown);
        assert_eq!(back.len(), 3, "{markdown}");
        assert_eq!(
            doc::spans(match &back[2] {
                Block::Paragraph { text } => text,
                _ => panic!(),
            }),
            doc::spans("**bold** *it* plain **x** *y*")
        );
    }

    #[test]
    fn style_junctions_round_trip() {
        for text in [
            "**a***b*",
            "***both*** plain",
            "~~s~~**b**",
            "**a**`c`*i*",
            "[**l**](https://x.org)z",
            "`` a`b ``",
            "line one  \nline two",
        ] {
            let written = inline(text, Context::Text);
            assert_eq!(
                doc::spans(&written),
                doc::spans(text),
                "{text:?} -> {written:?}"
            );
        }
    }

    #[test]
    fn images_become_relative_links_and_missing_ones_fail() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(dir.path().join("img")).unwrap();
        std::fs::write(dir.path().join("img/a b.png"), b"png").unwrap();
        let root = crate::paths::Root::new(dir.path()).unwrap();
        let output = root.output("docs/out.md", &["md"]).unwrap();
        let ctx = Ctx {
            root: &root,
            output: &output,
            extension: "md",
        };
        let made = Markdown::make(
            spec(serde_json::json!({ "blocks": [
                { "type": "image", "path": "img/a b.png", "caption": "A <b>chart</b>" }
            ]})),
            &ctx,
        )
        .unwrap();
        let Produced::Bytes(bytes) = made else {
            panic!()
        };
        let text = String::from_utf8(bytes).unwrap();
        assert!(
            text.starts_with("![A \\<b\\>chart\\</b\\>](<../img/a b.png>)"),
            "{text}"
        );
        let arena = Arena::new();
        let root_node = parse_document(&arena, &text, &gfm());
        let url = root_node
            .descendants()
            .find_map(|n| match &n.data.borrow().value {
                NodeValue::Image(link) => Some(link.url.clone()),
                _ => None,
            })
            .unwrap();
        assert_eq!(url, "../img/a b.png");
        let missing = Markdown::make(
            spec(serde_json::json!({ "blocks": [{ "type": "image", "path": "../etc/x.png" }] })),
            &ctx,
        );
        assert!(missing.is_err());
    }

    #[test]
    fn empty_documents_are_refused() {
        let error = render(spec(serde_json::json!({ "blocks": [] })), &no_images).unwrap_err();
        assert!(error.to_string().contains("blocks"));
    }
}
