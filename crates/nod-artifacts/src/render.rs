//! The one SVG → PNG rasteriser every kind shares (resvg), so every PNG the
//! tool writes uses the same fonts and the same limits.
//!
//! Fonts come from [`crate::fonts::font_files`] (the container's Noto,
//! Noto CJK, Noto Color Emoji and Liberation) plus fonts bundled in the
//! binary (charts-rs's Roboto, Typst's DejaVu Sans Mono and Libertinus
//! Serif), so text renders even on a host without system fonts. The font
//! database is built once per process. No system font configuration is read.
//!
//! The SVG is parsed with every external reference turned off: no
//! `resources_dir`, and `<image>` elements may only carry `data:` URIs, so an
//! SVG can never make the tool read a file or reach the network.

use std::collections::HashMap;
use std::sync::{Arc, LazyLock, OnceLock};

use resvg::tiny_skia;
use resvg::usvg::{self, fontdb};
use typst::text::{Coverage, FontInfo};

use crate::error::{ArtifactError, Result};

/// Widest or tallest PNG the tool writes, in pixels.
pub const MAX_PNG_SIDE: u32 = 8192;
/// Most pixels in one PNG (40 megapixels; 160 MB of RGBA while rendering).
pub const MAX_PNG_PIXELS: u64 = 40_000_000;
/// Largest SVG text accepted for rasterising.
pub const MAX_SVG_BYTES: usize = 32 * 1024 * 1024;
/// Deepest element nesting accepted in an SVG.
pub const MAX_SVG_DEPTH: u32 = 256;
/// Default text size when an SVG names none, in CSS pixels.
pub const DEFAULT_FONT_SIZE: f32 = 12.0;

/// Preferred families for each generic CSS family, first present wins. The
/// first entries are the container's; the last are bundled in the binary.
pub const SANS_FAMILIES: &[&str] = &["Noto Sans", "Liberation Sans", "DejaVu Sans", "Roboto"];
pub const SERIF_FAMILIES: &[&str] = &[
    "Noto Serif",
    "Liberation Serif",
    "DejaVu Serif",
    "Libertinus Serif",
];
pub const MONO_FAMILIES: &[&str] = &[
    "Noto Sans Mono",
    "Liberation Mono",
    "DejaVu Sans Mono",
    "Noto Mono",
];

/// Families tried first, in this order, for a character the chosen font
/// lacks, before every other face in load order. Without this list the
/// fallback would depend on file names (a monochrome DejaVu emoji sorts
/// before Noto Color Emoji).
pub const FALLBACK_FAMILIES: &[&str] = &[
    "Noto Sans",
    "Noto Sans CJK SC",
    "Noto Sans CJK JP",
    "Noto Sans CJK KR",
    "Noto Sans CJK TC",
    "Noto Sans CJK HK",
    "Noto Color Emoji",
    "Noto Sans Symbols",
    "Noto Sans Symbols 2",
    "Noto Sans Math",
    "Liberation Sans",
    "DejaVu Sans",
];
/// Families that are not installed, and the installed family with the same
/// glyph widths that stands in for each (what fontconfig does on Linux).
/// Mermaid's default stack names `arial`; Liberation Sans keeps its layout.
pub const METRIC_ALIASES: &[(&str, &str)] = &[
    ("Arial", "Liberation Sans"),
    ("Helvetica", "Liberation Sans"),
    ("Helvetica Neue", "Liberation Sans"),
    ("Times New Roman", "Liberation Serif"),
    ("Times", "Liberation Serif"),
    ("Courier New", "Liberation Mono"),
    ("Courier", "Liberation Mono"),
];
/// The colour emoji family, tried before all others for emoji characters.
pub const EMOJI_FAMILY: &str = "Noto Color Emoji";

/// The process-wide font database and the families chosen for the generic
/// CSS names.
struct Fonts {
    db: Arc<fontdb::Database>,
    sans: String,
}

static FONTS: LazyLock<Fonts> = LazyLock::new(build_fonts);

static RESOLVER: LazyLock<Resolver> = LazyLock::new(|| Resolver::new(Arc::clone(&FONTS.db)));

fn build_fonts() -> Fonts {
    let mut db = fontdb::Database::new();
    // System fonts first, then the bundled ones (Latin only), so the
    // container's fonts win wherever both could serve.
    for path in crate::fonts::font_files() {
        // A broken font file is skipped; the others still load.
        let _ = db.load_font_file(&path);
    }
    db.load_font_source(fontdb::Source::Binary(Arc::new(
        charts_rs::DEFAULT_FONT_DATA,
    )));
    for data in typst_assets::fonts() {
        db.load_font_source(fontdb::Source::Binary(Arc::new(data)));
    }
    let has = |family: &str| {
        db.faces()
            .any(|face| face.families.iter().any(|(name, _)| name == family))
    };
    let pick = |list: &[&str]| list.iter().find(|f| has(f)).map(|f| (*f).to_string());
    let sans = pick(SANS_FAMILIES).unwrap_or_else(|| "Roboto".to_string());
    let serif = pick(SERIF_FAMILIES).unwrap_or_else(|| sans.clone());
    let mono = pick(MONO_FAMILIES).unwrap_or_else(|| sans.clone());
    db.set_sans_serif_family(sans.clone());
    db.set_serif_family(serif);
    db.set_monospace_family(mono);
    db.set_cursive_family(sans.clone());
    db.set_fantasy_family(sans.clone());
    Fonts {
        db: Arc::new(db),
        sans,
    }
}

/// Characters that should come from the colour emoji font when the chosen
/// font lacks them: pictographs, dingbats, flags and the joiners and
/// selectors of emoji sequences.
fn is_emoji(c: char) -> bool {
    matches!(u32::from(c),
        0x1F000..=0x1FAFF | 0x2600..=0x27BF | 0x2B00..=0x2BFF | 0xFE0F | 0x200D | 0x20E3 | 0xE0020..=0xE007F)
}

/// Selects faces from the shared database: the families the SVG names (then
/// the sans-serif default), and for a missing character the
/// [`FALLBACK_FAMILIES`] first, then any face that has it.
struct Resolver {
    db: Arc<fontdb::Database>,
    ids: Vec<fontdb::ID>,
    keys: HashMap<fontdb::ID, usvg::FontKey>,
    /// Each face's character coverage, read the first time it is needed.
    coverage: Vec<OnceLock<Option<Coverage>>>,
}

impl Resolver {
    fn new(db: Arc<fontdb::Database>) -> Self {
        let ids: Vec<fontdb::ID> = db.faces().map(|face| face.id).collect();
        let keys = ids
            .iter()
            .enumerate()
            .map(|(index, id)| (*id, usvg::FontKey(index as u64)))
            .collect();
        let coverage = ids.iter().map(|_| OnceLock::new()).collect();
        Self {
            db,
            ids,
            keys,
            coverage,
        }
    }

    fn id(&self, key: usvg::FontKey) -> Option<fontdb::ID> {
        self.ids.get(usize::try_from(key.0).ok()?).copied()
    }

    fn covers(&self, key: usvg::FontKey, c: char) -> bool {
        let Some(index) = usize::try_from(key.0).ok() else {
            return false;
        };
        let (Some(slot), Some(id)) = (self.coverage.get(index), self.id(key)) else {
            return false;
        };
        slot.get_or_init(|| {
            self.db
                .with_face_data(id, |data, face| {
                    FontInfo::new(data, face).map(|info| info.coverage)
                })
                .flatten()
        })
        .as_ref()
        .is_some_and(|coverage| coverage.contains(u32::from(c)))
    }

    fn query(&self, families: &[fontdb::Family<'_>], font: &usvg::Font) -> Option<usvg::FontKey> {
        let query = fontdb::Query {
            families,
            weight: fontdb::Weight(font.weight()),
            stretch: font.stretch().into(),
            style: font.style().into(),
        };
        self.db
            .query(&query)
            .and_then(|id| self.keys.get(&id).copied())
    }
}

impl usvg::FontResolver for Resolver {
    fn select_font(&self, font: &usvg::Font) -> Option<usvg::FontKey> {
        let mut families: Vec<fontdb::Family<'_>> = Vec::new();
        for family in font.families() {
            families.push(match family {
                usvg::FontFamily::Serif => fontdb::Family::Serif,
                usvg::FontFamily::SansSerif => fontdb::Family::SansSerif,
                usvg::FontFamily::Cursive => fontdb::Family::Cursive,
                usvg::FontFamily::Fantasy => fontdb::Family::Fantasy,
                usvg::FontFamily::Monospace => fontdb::Family::Monospace,
                usvg::FontFamily::Named(name) => fontdb::Family::Name(name),
            });
            // A metric-compatible stand-in right after a missing family, as
            // fontconfig would substitute it.
            if let usvg::FontFamily::Named(name) = family
                && let Some((_, alias)) = METRIC_ALIASES
                    .iter()
                    .find(|(from, _)| from.eq_ignore_ascii_case(name))
            {
                families.push(fontdb::Family::Name(alias));
            }
        }
        families.push(fontdb::Family::SansSerif);
        self.query(&families, font)
    }

    fn select_fallback(
        &self,
        c: char,
        font: &usvg::Font,
        used: &[usvg::FontKey],
    ) -> Option<usvg::FontKey> {
        let emoji_first = is_emoji(c).then_some(EMOJI_FAMILY);
        let preferred = emoji_first
            .into_iter()
            .chain(FALLBACK_FAMILIES.iter().copied())
            .filter_map(|family| self.query(&[fontdb::Family::Name(family)], font));
        let any = (0..self.ids.len()).map(|index| usvg::FontKey(index as u64));
        preferred
            .chain(any)
            .find(|key| !used.contains(key) && self.covers(*key, c))
    }

    fn load(&self, key: usvg::FontKey) -> Option<usvg::FontData> {
        let id = self.id(key)?;
        match self.db.face_source(id)? {
            (fontdb::Source::Binary(data), index) => Some(usvg::FontData { data, index }),
            _ => self
                .db
                .with_face_data(id, |data, index| usvg::FontData::new(data.to_vec(), index)),
        }
    }
}

/// The family used for text that names none (the first of
/// [`SANS_FAMILIES`] that is installed).
pub fn default_family() -> &'static str {
    &FONTS.sans
}

/// Every family name in the font database, sorted and deduplicated.
pub fn families() -> Vec<String> {
    let mut names: Vec<String> = FONTS
        .db
        .faces()
        .flat_map(|face| face.families.iter().map(|(name, _)| name.clone()))
        .collect();
    names.sort();
    names.dedup();
    names
}

fn options() -> usvg::Options {
    usvg::Options {
        resources_dir: None,
        font_family: FONTS.sans.clone(),
        font_size: DEFAULT_FONT_SIZE,
        max_depth: MAX_SVG_DEPTH,
        ..usvg::Options::default()
    }
}

fn resolvers() -> usvg::Resolvers<'static> {
    let default_data = usvg::ImageHrefResolver::default_data_resolver();
    usvg::Resolvers {
        image_href: usvg::ImageHrefResolver {
            // Inline `data:` images only; an SVG nested in a data URI is
            // parsed with these same resolvers.
            resolve_data: default_data,
            // A plain href would be a file path: never followed.
            resolve_string: Box::new(|_, _, _| None),
        },
        font: &*RESOLVER,
    }
}

/// Parses an SVG with the shared fonts and no external resources.
pub fn parse_svg(svg: &str) -> Result<usvg::Tree> {
    if svg.len() > MAX_SVG_BYTES {
        return Err(ArtifactError::limit(format!(
            "the SVG is {} bytes; the limit is {MAX_SVG_BYTES}",
            svg.len()
        )));
    }
    usvg::Tree::from_str(svg, &options(), &resolvers())
        .map_err(|error| ArtifactError::failed(format!("the SVG could not be parsed: {error}")))
}

/// The pixel size a PNG of `tree` gets: `width_px` wide when given (height
/// keeps the aspect ratio), else the SVG's own size, shrunk to fit the caps.
/// An explicit width that breaks a cap is an error.
fn target_size(tree: &usvg::Tree, width_px: Option<u32>) -> Result<(u32, u32)> {
    let size = tree.size();
    let (w, h) = (f64::from(size.width()), f64::from(size.height()));
    if !(w.is_finite() && h.is_finite() && w > 0.0 && h > 0.0) {
        return Err(ArtifactError::failed("the SVG has no size"));
    }
    let fits = |pw: f64, ph: f64| {
        pw <= f64::from(MAX_PNG_SIDE)
            && ph <= f64::from(MAX_PNG_SIDE)
            && pw * ph <= MAX_PNG_PIXELS as f64
    };
    let (pw, ph) = match width_px {
        Some(0) => return Err(ArtifactError::spec("width", "must be at least 1 pixel")),
        Some(width) => {
            let pw = f64::from(width);
            let ph = (h * pw / w).round().max(1.0);
            if !fits(pw, ph) {
                return Err(ArtifactError::limit(format!(
                    "a PNG {width} pixels wide would be {pw}×{ph}; the limits are {MAX_PNG_SIDE} pixels a side and {MAX_PNG_PIXELS} pixels in all"
                )));
            }
            (pw, ph)
        }
        None => {
            let side = (f64::from(MAX_PNG_SIDE) / w).min(f64::from(MAX_PNG_SIDE) / h);
            let area = (MAX_PNG_PIXELS as f64 / (w * h)).sqrt();
            let scale = side.min(area).min(1.0);
            ((w * scale).floor().max(1.0), (h * scale).floor().max(1.0))
        }
    };
    // Both are within 1..=MAX_PNG_SIDE here, so the casts cannot truncate.
    Ok((pw as u32, ph as u32))
}

/// Renders an SVG to PNG bytes. `width_px` sets the PNG's width (the height
/// follows the aspect ratio); `None` keeps the SVG's own size, shrunk if it
/// is over [`MAX_PNG_SIDE`] or [`MAX_PNG_PIXELS`].
///
/// # Errors
/// A spec error for a zero width, a limit error for a size over the caps,
/// and a failure when the SVG does not parse or the PNG cannot be encoded.
pub fn svg_to_png(svg: &str, width_px: Option<u32>) -> Result<Vec<u8>> {
    let tree = parse_svg(svg)?;
    tree_to_png(&tree, width_px)
}

/// Renders an already parsed tree to PNG bytes (see [`svg_to_png`]).
pub fn tree_to_png(tree: &usvg::Tree, width_px: Option<u32>) -> Result<Vec<u8>> {
    let (pw, ph) = target_size(tree, width_px)?;
    let mut pixmap = tiny_skia::Pixmap::new(pw, ph)
        .ok_or_else(|| ArtifactError::failed(format!("cannot allocate a {pw}×{ph} image")))?;
    let size = tree.size();
    let transform =
        tiny_skia::Transform::from_scale(pw as f32 / size.width(), ph as f32 / size.height());
    resvg::render(tree, transform, &mut pixmap.as_mut());
    pixmap
        .encode_png()
        .map_err(|error| ArtifactError::failed(format!("PNG encoding failed: {error}")))
}

/// Standard base64 (RFC 4648, with padding), for `data:` URIs.
pub fn base64(bytes: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let byte = |i: usize| u32::from(chunk.get(i).copied().unwrap_or(0));
        let n = (byte(0) << 16) | (byte(1) << 8) | byte(2);
        for i in 0..4 {
            if i <= chunk.len() {
                let index = (n >> (18 - 6 * i)) & 63;
                out.push(char::from(TABLE[index as usize]));
            } else {
                out.push('=');
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn decode(png: &[u8]) -> image::RgbaImage {
        image::load_from_memory_with_format(png, image::ImageFormat::Png)
            .unwrap()
            .to_rgba8()
    }

    const SQUARE: &str = r##"<svg xmlns="http://www.w3.org/2000/svg" width="40" height="20" viewBox="0 0 40 20"><rect width="40" height="20" fill="#ff0000"/></svg>"##;

    #[test]
    fn renders_at_its_own_size_and_at_a_requested_width() {
        let own = decode(&svg_to_png(SQUARE, None).unwrap());
        assert_eq!(own.dimensions(), (40, 20));
        assert_eq!(own.get_pixel(5, 5).0, [255, 0, 0, 255]);
        let wide = decode(&svg_to_png(SQUARE, Some(400)).unwrap());
        assert_eq!(wide.dimensions(), (400, 200));
    }

    #[test]
    fn sizes_over_the_caps_are_refused_or_shrunk() {
        let error = svg_to_png(SQUARE, Some(MAX_PNG_SIDE + 1)).unwrap_err();
        assert!(matches!(error, ArtifactError::Limit { .. }), "{error}");
        assert!(svg_to_png(SQUARE, Some(0)).is_err());
        let huge = r#"<svg xmlns="http://www.w3.org/2000/svg" width="100000" height="50000"><rect width="10" height="10"/></svg>"#;
        let png = decode(&svg_to_png(huge, None).unwrap());
        let (w, h) = png.dimensions();
        assert!(w <= MAX_PNG_SIDE && h <= MAX_PNG_SIDE);
        assert!(u64::from(w) * u64::from(h) <= MAX_PNG_PIXELS);
        assert_eq!(w, 2 * h);
    }

    #[test]
    fn emoji_fall_back_to_the_colour_emoji_font() {
        if !families().iter().any(|f| f == EMOJI_FAMILY) {
            return; // nothing to prove on a host without the colour emoji font
        }
        let svg = r#"<svg xmlns="http://www.w3.org/2000/svg" width="80" height="60"><text x="5" y="50" font-size="40" font-family="sans-serif">🚀</text></svg>"#;
        let png = decode(&svg_to_png(svg, None).unwrap());
        // A colour glyph has saturated pixels; a monochrome fallback has none.
        let colourful = png.pixels().any(|p| {
            let [r, g, b, a] = p.0;
            a > 200 && (i16::from(r) - i16::from(g)).abs() > 60
                || a > 200 && (i16::from(g) - i16::from(b)).abs() > 60
        });
        assert!(colourful, "the emoji was not drawn in colour");
    }

    #[test]
    fn base64_matches_the_rfc_vectors() {
        for (input, expected) in [
            ("", ""),
            ("f", "Zg=="),
            ("fo", "Zm8="),
            ("foo", "Zm9v"),
            ("foob", "Zm9vYg=="),
            ("fooba", "Zm9vYmE="),
            ("foobar", "Zm9vYmFy"),
        ] {
            assert_eq!(base64(input.as_bytes()), expected);
        }
    }

    #[test]
    fn broken_svg_is_a_clean_error() {
        assert!(svg_to_png("<svg", None).is_err());
        assert!(svg_to_png("not svg at all", None).is_err());
    }

    #[test]
    fn external_files_are_never_read() {
        let dir = tempfile::tempdir().unwrap();
        let secret = dir.path().join("secret.png");
        // A real, all-green PNG: if it were loaded, green pixels would show.
        let mut green = image::RgbaImage::new(10, 10);
        for pixel in green.pixels_mut() {
            *pixel = image::Rgba([0, 255, 0, 255]);
        }
        green.save(&secret).unwrap();
        let svg = format!(
            r#"<svg xmlns="http://www.w3.org/2000/svg" xmlns:xlink="http://www.w3.org/1999/xlink" width="10" height="10"><image width="10" height="10" xlink:href="{}"/><image width="10" height="10" href="file://{}"/></svg>"#,
            secret.display(),
            secret.display()
        );
        let png = decode(&svg_to_png(&svg, None).unwrap());
        assert!(
            png.pixels().all(|p| p.0[3] == 0),
            "an external image was drawn"
        );
    }

    #[test]
    fn data_uri_images_are_drawn() {
        let mut red = image::RgbaImage::new(2, 2);
        for pixel in red.pixels_mut() {
            *pixel = image::Rgba([255, 0, 0, 255]);
        }
        let mut bytes = std::io::Cursor::new(Vec::new());
        red.write_to(&mut bytes, image::ImageFormat::Png).unwrap();
        let encoded = base64(bytes.get_ref());
        let svg = format!(
            r#"<svg xmlns="http://www.w3.org/2000/svg" width="10" height="10"><image width="10" height="10" href="data:image/png;base64,{encoded}"/></svg>"#
        );
        let png = decode(&svg_to_png(&svg, None).unwrap());
        assert_eq!(png.get_pixel(5, 5).0, [255, 0, 0, 255]);
    }

    #[test]
    fn text_renders_with_the_shared_fonts() {
        // Generic families resolve to an installed or bundled face, and
        // text draws ink.
        assert!(!default_family().is_empty());
        assert!(families().iter().any(|f| f == "Roboto"));
        for family in ["sans-serif", "serif", "monospace", "NoSuchFamily"] {
            let svg = format!(
                r#"<svg xmlns="http://www.w3.org/2000/svg" width="200" height="40"><text x="5" y="30" font-size="24" font-family="{family}">Hello</text></svg>"#
            );
            let png = decode(&svg_to_png(&svg, None).unwrap());
            assert!(
                png.pixels().any(|p| p.0[3] > 0),
                "no text drawn for {family}"
            );
        }
    }
}
