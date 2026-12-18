//! `diagram`: a diagram from Mermaid text, as SVG or PNG, drawn by merman
//! with no browser.
//!
//! merman's `ResvgSafe` pipeline turns Mermaid's HTML labels into SVG text
//! and drops `<foreignObject>`, so the same SVG renders in a browser, in an
//! SVG viewer and in our rasteriser ([`crate::render`]). The finished SVG is
//! checked once more before it is written: no script, no event handler, no
//! HTML island, and no reference that leaves the document except an
//! `http`, `https` or `mailto` link.

use schemars::JsonSchema;
use serde::Deserialize;

use crate::error::{ArtifactError, Result};
use crate::kind::{Ctx, Kind, Produced};
use crate::render;

/// Longest Mermaid source accepted, in bytes.
pub const MAX_SOURCE_BYTES: usize = 64 * 1024;
/// Largest SVG the diagram may come out as, in bytes.
pub const MAX_SVG_BYTES: usize = 16 * 1024 * 1024;
/// Widest or tallest diagram accepted, in SVG pixels, before any PNG scaling.
pub const MAX_DIAGRAM_SIDE: f32 = 30_000.0;
/// PNG width bounds, in pixels.
pub const MIN_PNG_WIDTH: u32 = 16;
/// Default PNG density: PNG pixels per diagram pixel when no width is given.
pub const DEFAULT_PNG_SCALE: f32 = 2.0;
/// Background behind the diagram when the spec names none, per theme.
pub const LIGHT_BACKGROUND: &str = "#ffffff";
pub const DARK_BACKGROUND: &str = "#1e1e1e";

#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Spec {
    /// The Mermaid diagram text, exactly as in a ```mermaid block, without
    /// the fences. Supported: flowchart/graph, sequenceDiagram, classDiagram,
    /// stateDiagram-v2, erDiagram, gantt, timeline, mindmap, pie, journey,
    /// gitGraph, quadrantChart, xychart-beta, sankey-beta, block-beta,
    /// architecture-beta, kanban, requirementDiagram, C4Context and more.
    /// Example: "flowchart LR\n  A[Start] --> B{Ok?}\n  B -->|yes| C[Done]".
    /// At most 64 KiB.
    pub source: String,
    /// Mermaid theme: "default", "dark", "forest", "neutral" or "base"
    /// (default "default"). A `%%{init: {"theme": ...}}%%` line in the
    /// source takes precedence.
    #[serde(default)]
    pub theme: Theme,
    /// Background colour as CSS (for example "#ffffff", "white",
    /// "transparent"). Default: white, or #1e1e1e with the dark theme.
    #[serde(default)]
    pub background: Option<String>,
    /// PNG only: width of the PNG in pixels (the height follows). Default:
    /// twice the diagram's own size, shrunk to fit 8192 pixels a side and
    /// 40 megapixels. Not used for .svg output.
    #[serde(default)]
    pub width: Option<u32>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum Theme {
    #[default]
    Default,
    Dark,
    Forest,
    Neutral,
    Base,
}

impl Theme {
    fn name(self) -> &'static str {
        match self {
            Self::Default => "default",
            Self::Dark => "dark",
            Self::Forest => "forest",
            Self::Neutral => "neutral",
            Self::Base => "base",
        }
    }
}

pub struct Diagram;

impl Kind for Diagram {
    const NAME: &'static str = "diagram";
    const SUMMARY: &'static str = "A diagram (flowchart, sequence, class, state, ER, gantt, timeline, mindmap, pie, journey, ...) from Mermaid text as .svg or .png.";
    const EXTENSIONS: &'static [&'static str] = &["svg", "png"];
    type Spec = Spec;

    fn make(spec: Spec, ctx: &Ctx<'_>) -> Result<Produced> {
        let svg = render_svg(&spec)?;
        if ctx.extension != "png" {
            return Ok(Produced::Bytes(svg.into_bytes()));
        }
        let tree = render::parse_svg(&svg)?;
        let width = match spec.width {
            Some(width) if width < MIN_PNG_WIDTH => {
                return Err(ArtifactError::spec(
                    "width",
                    format!("must be {MIN_PNG_WIDTH} to {} pixels", render::MAX_PNG_SIDE),
                ));
            }
            Some(width) => Some(width),
            None => default_png_width(&tree),
        };
        Ok(Produced::Bytes(render::tree_to_png(&tree, width)?))
    }
}

/// Twice the diagram's width when that fits the PNG caps; otherwise `None`,
/// which lets the rasteriser shrink the diagram to fit.
fn default_png_width(tree: &resvg::usvg::Tree) -> Option<u32> {
    let size = tree.size();
    let (w, h) = (
        f64::from(size.width() * DEFAULT_PNG_SCALE),
        f64::from(size.height() * DEFAULT_PNG_SCALE),
    );
    let side = f64::from(render::MAX_PNG_SIDE);
    let fits = w >= 1.0 && w <= side && h <= side && w * h <= render::MAX_PNG_PIXELS as f64;
    // In range 1..=MAX_PNG_SIDE, so the cast cannot truncate.
    fits.then(|| w.ceil() as u32)
}

/// Validates the spec and renders the diagram to safe SVG text.
pub fn render_svg(spec: &Spec) -> Result<String> {
    if spec.source.trim().is_empty() {
        return Err(ArtifactError::spec("source", "is empty"));
    }
    if spec.source.len() > MAX_SOURCE_BYTES {
        return Err(ArtifactError::limit(format!(
            "source is {} bytes; the limit is {MAX_SOURCE_BYTES}",
            spec.source.len()
        )));
    }
    let background = match &spec.background {
        Some(css) => merman::theme::parse_css_color(css.trim()).ok_or_else(|| {
            ArtifactError::spec(
                "background",
                "is not a CSS colour (try \"#ffffff\", \"white\" or \"transparent\")",
            )
        })?,
        None => {
            let css = if spec.theme == Theme::Dark {
                DARK_BACKGROUND
            } else {
                LIGHT_BACKGROUND
            };
            merman::theme::parse_css_color(css)
                .ok_or_else(|| ArtifactError::failed("the default background did not parse"))?
        }
    };
    let mut config = merman::MermaidConfig::empty_object();
    config.set_value("theme", serde_json::json!(spec.theme.name()));
    config.set_value("securityLevel", serde_json::json!("strict"));
    let renderer = merman::Renderer::builder()
        .with_site_config(config)
        .with_svg_pipeline(merman::svg::SvgPipeline::resvg_safe())
        .with_background(background)
        .build()
        .map_err(|error| ArtifactError::failed(format!("merman setup failed: {error}")))?;
    let output = renderer
        .render_svg(&spec.source)
        .map_err(|error| diagram_error(error, &spec.source))?;
    let svg = output.svg();
    if svg.len() > MAX_SVG_BYTES {
        return Err(ArtifactError::limit(format!(
            "the diagram's SVG is {} bytes; the limit is {MAX_SVG_BYTES}",
            svg.len()
        )));
    }
    check_svg(svg)?;
    // merman's text labels sit in nested <svg> boxes sized by its own font
    // metrics, with `overflow:hidden`; a glyph slightly wider than measured
    // would be cut off. Letting it overflow keeps every label whole.
    Ok(svg.replace("overflow:hidden", "overflow:visible"))
}

/// Turns a merman error into one the agent can act on: what is wrong with
/// its Mermaid goes back as a spec error on `source`, quoting merman.
fn diagram_error(error: merman::render::RenderError, source: &str) -> ArtifactError {
    use merman::render::RenderError as E;
    let mut message = error.to_string();
    if let E::Parse(diagnostic) = &error {
        let details = diagnostic.terminal_diagnostic_details();
        if let Some(span) = details.span {
            let (line, column) = line_column(source, span.start);
            message = format!("line {line}, column {column}: {message}");
        }
        if let Some(help) = details.help {
            message = format!("{message} (hint: {help})");
        }
    }
    match error {
        E::NoDiagram => ArtifactError::spec(
            "source",
            "no Mermaid diagram found: the first line must name the type, for example `flowchart TD` or `sequenceDiagram`",
        ),
        E::Parse(_) | E::Theme(_) | E::RuntimePolicy(_) => {
            ArtifactError::spec("source", format!("Mermaid error: {message}"))
        }
        E::ResourceLimitExceeded(_) => {
            ArtifactError::limit(format!("the diagram is too large: {message}"))
        }
        _ => ArtifactError::failed(format!("merman could not draw the diagram: {message}")),
    }
}

/// 1-based line and column (in characters) of a byte offset in `source`.
fn line_column(source: &str, offset: usize) -> (usize, usize) {
    let before = source.get(..offset.min(source.len())).unwrap_or(source);
    let line = before.matches('\n').count() + 1;
    let column = before.rsplit('\n').next().map_or(0, |l| l.chars().count()) + 1;
    (line, column)
}

/// Refuses an SVG that could run code or reach outside itself when opened:
/// scripts, event handlers, HTML islands, or external references other than
/// web and mail links on `<a>`. Also checks the diagram's size.
fn check_svg(svg: &str) -> Result<()> {
    let unsafe_svg = |why: String| {
        ArtifactError::failed(format!("the diagram's SVG failed the safety check: {why}"))
    };
    let doc = resvg::usvg::roxmltree::Document::parse(svg)
        .map_err(|error| ArtifactError::failed(format!("merman wrote invalid SVG: {error}")))?;
    for node in doc.descendants().filter(|n| n.is_element()) {
        let name = node.tag_name().name();
        if name.eq_ignore_ascii_case("script") || name.eq_ignore_ascii_case("foreignObject") {
            return Err(unsafe_svg(format!("<{name}> element")));
        }
        for attribute in node.attributes() {
            let key = attribute.name();
            let value = attribute.value().trim();
            if key.len() > 2 && key[..2].eq_ignore_ascii_case("on") {
                return Err(unsafe_svg(format!("event handler `{key}`")));
            }
            if key == "href" {
                let internal = value.starts_with('#') || value.starts_with("data:image/");
                let link = name == "a" && crate::doc::safe_link(value).is_some();
                if !internal && !link {
                    return Err(unsafe_svg(format!("reference `{value}` on <{name}>")));
                }
            }
            if has_external_url(value) {
                return Err(unsafe_svg(format!("external url() in `{key}`")));
            }
        }
        if name == "style"
            && let Some(text) = node.text()
            && (text.contains("@import") || has_external_url(text))
        {
            return Err(unsafe_svg("external reference in <style>".into()));
        }
    }
    let root = doc.root_element();
    let side = |attr: &str| {
        root.attribute(attr)
            .and_then(|v| v.trim_end_matches("px").trim().parse::<f32>().ok())
    };
    // merman writes `width="100%"` and the real size in the viewBox.
    let view_box: Vec<f32> = root
        .attribute("viewBox")
        .map(|v| {
            v.split([' ', ','])
                .filter(|part| !part.is_empty())
                .filter_map(|part| part.parse::<f32>().ok())
                .collect()
        })
        .unwrap_or_default();
    let too_big = |v: f32| v.is_finite() && v > MAX_DIAGRAM_SIDE;
    if view_box.iter().skip(2).any(|v| too_big(*v)) {
        return Err(ArtifactError::limit(format!(
            "the diagram is larger than {MAX_DIAGRAM_SIDE} pixels a side; split it into smaller diagrams"
        )));
    }
    if side("width").is_some_and(too_big) || side("height").is_some_and(too_big) {
        return Err(ArtifactError::limit(format!(
            "the diagram is larger than {MAX_DIAGRAM_SIDE} pixels a side; split it into smaller diagrams"
        )));
    }
    Ok(())
}

/// Whether CSS text holds a `url(...)` that is not a same-document `#id` or
/// an inline image.
fn has_external_url(text: &str) -> bool {
    let lower = text.to_ascii_lowercase();
    lower.match_indices("url(").any(|(at, _)| {
        let rest = lower[at + 4..].trim_start().trim_start_matches(['"', '\'']);
        !(rest.starts_with('#') || rest.starts_with("data:image/"))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::paths::Root;
    use serde_json::json;

    fn make(value: serde_json::Value, output: &str) -> crate::error::Result<Vec<u8>> {
        let dir = tempfile::tempdir().unwrap();
        let root = Root::new(dir.path()).unwrap();
        let mut document = value;
        document["kind"] = json!("diagram");
        document["output"] = json!(output);
        crate::registry::make(document, &root)?;
        Ok(std::fs::read(dir.path().join(output)).unwrap())
    }

    /// One small diagram of each family the tool is expected to draw.
    pub(crate) const FAMILIES: &[(&str, &str)] = &[
        (
            "flowchart",
            "flowchart LR\n  A[Start] --> B{Ok?}\n  B -->|yes| C[Done]\n  B -->|no| D[(Retry)]\n  D --> A",
        ),
        (
            "sequence",
            "sequenceDiagram\n  participant U as User\n  participant S as Server\n  U->>S: Request\n  S-->>U: Response\n  Note over U,S: TLS",
        ),
        (
            "class",
            "classDiagram\n  class Animal {\n    +String name\n    +speak() void\n  }\n  Animal <|-- Dog",
        ),
        (
            "state",
            "stateDiagram-v2\n  [*] --> Idle\n  Idle --> Busy: start\n  Busy --> Idle: done\n  Busy --> [*]",
        ),
        (
            "er",
            "erDiagram\n  CUSTOMER ||--o{ ORDER : places\n  ORDER ||--|{ LINE : contains",
        ),
        (
            "gantt",
            "gantt\n  title Plan\n  dateFormat YYYY-MM-DD\n  section Build\n  Design :a1, 2026-01-01, 7d\n  Code   :after a1, 10d",
        ),
        (
            "timeline",
            "timeline\n  title History\n  2024 : Beta\n  2025 : GA : 1k users",
        ),
        (
            "mindmap",
            "mindmap\n  root((Nod))\n    Docs\n      PDF\n    Visuals\n      Charts",
        ),
        ("pie", "pie title Pets\n  \"Dogs\" : 386\n  \"Cats\" : 85"),
        (
            "journey",
            "journey\n  title My day\n  section Work\n    Code: 5: Me\n    Meet: 2: Me, Boss",
        ),
        (
            "gitgraph",
            "gitGraph\n  commit\n  branch dev\n  commit\n  checkout main\n  merge dev",
        ),
        (
            "quadrant",
            "quadrantChart\n  title Reach\n  x-axis Low --> High\n  y-axis Low --> High\n  A: [0.3, 0.6]\n  B: [0.7, 0.2]",
        ),
        (
            "xychart",
            "xychart-beta\n  title Sales\n  x-axis [jan, feb, mar]\n  y-axis 0 --> 100\n  bar [30, 60, 90]",
        ),
        ("sankey", "sankey-beta\nA,B,10\nA,C,5\nB,D,7"),
        ("block", "block-beta\n  columns 2\n  a b c"),
        (
            "kanban",
            "kanban\n  todo[To do]\n    t1[Write spec]\n  done[Done]\n    t2[Ship]",
        ),
        (
            "requirement",
            "requirementDiagram\n  requirement r1 {\n    id: 1\n    text: works\n    risk: low\n    verifymethod: test\n  }",
        ),
        (
            "architecture",
            "architecture-beta\n  group api(cloud)[API]\n  service db(database)[DB] in api\n  service web(server)[Web] in api\n  db:L -- R:web",
        ),
        (
            "c4",
            "C4Context\n  Person(u, \"User\")\n  System(s, \"Nod\")\n  Rel(u, s, \"Uses\")",
        ),
    ];

    #[test]
    fn every_family_renders_svg_and_png() {
        let mut failed = Vec::new();
        for (name, source) in FAMILIES {
            let result = (|| -> crate::error::Result<()> {
                let svg = String::from_utf8(make(json!({ "source": source }), "d.svg")?).unwrap();
                let tree = render::parse_svg(&svg)?;
                let size = tree.size();
                let png = make(json!({ "source": source }), "d.png")?;
                let image = image::load_from_memory_with_format(&png, image::ImageFormat::Png)
                    .map_err(|e| ArtifactError::failed(e.to_string()))?;
                let expected = (size.width() * DEFAULT_PNG_SCALE).ceil() as u32;
                if image.width() != expected {
                    return Err(ArtifactError::failed(format!(
                        "png width {} != {expected}",
                        image.width()
                    )));
                }
                Ok(())
            })();
            if let Err(error) = result {
                failed.push(format!("{name}: {error}"));
            }
        }
        assert!(
            failed.is_empty(),
            "families that failed:\n{}",
            failed.join("\n")
        );
    }

    #[test]
    fn png_width_theme_and_background_apply() {
        let source = "flowchart TD\n  A --> B";
        let png = make(
            json!({ "source": source, "width": 300, "theme": "dark" }),
            "d.png",
        )
        .unwrap();
        let image = image::load_from_memory(&png).unwrap().to_rgba8();
        assert_eq!(image.width(), 300);
        let corner = image.get_pixel(1, 1).0;
        assert!(corner[0] < 60 && corner[3] == 255, "{corner:?}");
        let png = make(
            json!({ "source": source, "width": 300, "background": "#ff0000" }),
            "d.png",
        )
        .unwrap();
        let image = image::load_from_memory(&png).unwrap().to_rgba8();
        assert_eq!(image.get_pixel(1, 1).0, [255, 0, 0, 255]);
        let svg = String::from_utf8(
            make(json!({ "source": source, "theme": "forest" }), "d.svg").unwrap(),
        )
        .unwrap();
        assert!(svg.contains("<svg"));
    }

    #[test]
    fn a_mermaid_mistake_is_a_spec_error_quoting_merman() {
        match make(
            json!({ "source": "flowchart TD\n  A --> B\n  B --> C -->" }),
            "d.svg",
        ) {
            Err(ArtifactError::Spec { message, .. }) => {
                assert!(message.contains("line 3"), "{message}");
                assert!(message.contains("parse error"), "{message}");
            }
            other => panic!("{other:?}"),
        }
        assert_eq!(line_column("ab\ncd", 4), (2, 2));
        assert_eq!(line_column("ab", 99), (1, 3));
        for source in [
            "flowchart TD\n  A --> B -->",
            "sequenceDiagram\n  A->>: oops ->>",
            "notADiagram\n x",
        ] {
            match make(json!({ "source": source }), "d.svg") {
                Err(ArtifactError::Spec { field, message }) => {
                    assert_eq!(field, "source");
                    assert!(message.len() > 20, "{message}");
                }
                other => panic!("{source:?}: {other:?}"),
            }
        }
    }

    #[test]
    fn empty_huge_and_bad_specs_are_refused() {
        assert!(matches!(
            make(json!({ "source": "  " }), "d.svg"),
            Err(ArtifactError::Spec { .. })
        ));
        let huge = format!(
            "flowchart TD\n{}",
            "  A --> B\n".repeat(MAX_SOURCE_BYTES / 10)
        );
        assert!(matches!(
            make(json!({ "source": huge }), "d.svg"),
            Err(ArtifactError::Limit { .. })
        ));
        assert!(matches!(
            make(
                json!({ "source": "flowchart TD\n A-->B", "background": "notacolour(" }),
                "d.svg"
            ),
            Err(ArtifactError::Spec { .. })
        ));
        assert!(matches!(
            make(
                json!({ "source": "flowchart TD\n A-->B", "width": 2 }),
                "d.png"
            ),
            Err(ArtifactError::Spec { .. })
        ));
        assert!(
            make(
                json!({ "source": "flowchart TD\n A-->B", "width": 100_000 }),
                "d.png"
            )
            .is_err()
        );
    }

    #[test]
    fn hostile_labels_stay_text() {
        let source = "flowchart TD\n  A[\"<script>alert(1)</script>\"] --> B[\"<img src=x onerror=alert(2)>\"]\n  click A href \"javascript:alert(3)\"\n  C[\"<a href='https://evil.example/x.png'>x</a>\"]";
        match make(json!({ "source": source }), "d.svg") {
            Ok(bytes) => {
                let svg = String::from_utf8(bytes).unwrap();
                check_svg(&svg).unwrap();
                assert!(!svg.contains("<script"));
                assert!(!svg.contains("javascript:"));
                assert!(!svg.to_ascii_lowercase().contains("onerror="));
            }
            Err(ArtifactError::Spec { .. } | ArtifactError::Failed { .. }) => {}
            Err(other) => panic!("{other:?}"),
        }
    }

    #[test]
    fn the_safety_check_catches_what_it_must() {
        let ok = r##"<svg xmlns="http://www.w3.org/2000/svg" width="10" height="10"><a href="https://x.org"><rect fill="url(#g)" width="1" height="1"/></a><use href="#g"/></svg>"##;
        check_svg(ok).unwrap();
        for bad in [
            r#"<svg xmlns="http://www.w3.org/2000/svg"><script>1</script></svg>"#,
            r#"<svg xmlns="http://www.w3.org/2000/svg"><rect onclick="x()"/></svg>"#,
            r#"<svg xmlns="http://www.w3.org/2000/svg"><foreignObject/></svg>"#,
            r#"<svg xmlns="http://www.w3.org/2000/svg"><image href="file:///etc/passwd"/></svg>"#,
            r#"<svg xmlns="http://www.w3.org/2000/svg"><a href="javascript:alert(1)"/></svg>"#,
            r#"<svg xmlns="http://www.w3.org/2000/svg"><rect style="fill:url(https://x/y)"/></svg>"#,
            r#"<svg xmlns="http://www.w3.org/2000/svg"><style>@import 'https://x/y.css';</style></svg>"#,
            r#"<svg xmlns="http://www.w3.org/2000/svg" width="99999" height="10"/>"#,
            r#"<svg xmlns="http://www.w3.org/2000/svg" width="100%" viewBox="0 0 10 99999"/>"#,
        ] {
            assert!(check_svg(bad).is_err(), "{bad}");
        }
    }
}
