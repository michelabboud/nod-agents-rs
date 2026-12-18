//! `qr`: a QR code as .svg (qrcode's SVG renderer) or .png (drawn module by
//! module, so every module is a crisp block of whole pixels).

use image::{Rgba, RgbaImage};
use qrcode::render::{Renderer, svg};
use qrcode::types::QrError;
use qrcode::{Color, EcLevel, QrCode};
use schemars::JsonSchema;
use serde::Deserialize;

use crate::error::{ArtifactError, Result};
use crate::kind::{Ctx, Kind, Produced};
use crate::kinds::image::{check_output_size, encode, parse_color};

/// Most bytes of text: the capacity of the largest QR code (version 40) at
/// the lowest error correction. Higher correction levels hold less.
pub const MAX_TEXT_BYTES: usize = 2_953;
/// Image size used when the spec gives none, in pixels.
pub const DEFAULT_SIZE: u32 = 512;
/// Largest image size, in pixels.
pub const MAX_SIZE: u32 = 8_192;
/// Quiet zone used when the spec gives none, in modules (the standard's minimum).
pub const DEFAULT_MARGIN: u32 = 4;
/// Largest quiet zone, in modules.
pub const MAX_MARGIN: u32 = 40;
/// Lowest foreground/background contrast ratio (WCAG formula) accepted:
/// below it phone cameras fail to read the code.
pub const MIN_CONTRAST_RATIO: f64 = 3.0;

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Spec {
    /// What the code contains, at most 2953 bytes (less at higher error
    /// correction). A URL (`https://example.com`), plain text, or a Wi-Fi
    /// login (`WIFI:T:WPA;S:<network>;P:<password>;;`, escaping `\`, `;`,
    /// `,`, `:` and `"` in the name and password with a backslash).
    pub text: String,
    /// How much damage the code survives: `L` (7%), `M` (15%, default), `Q`
    /// (25%) or `H` (30%, use when a logo will cover part of it). Higher
    /// levels make denser codes.
    #[serde(default)]
    pub error_correction: Correction,
    /// Width and height in pixels (default 512, at most 8192). PNG output is
    /// exactly this size; SVG output uses the largest whole-pixel module size
    /// that fits.
    #[serde(default)]
    pub size: Option<u32>,
    /// Quiet zone around the code, in modules (default 4, the standard's
    /// minimum; 0 to 40).
    #[serde(default)]
    pub margin: Option<u32>,
    /// Colour of the dark modules: `#rrggbb`, `#rrggbbaa`, `#rgb`, `black`
    /// (default `#000000`). Must contrast with the background.
    #[serde(default)]
    pub foreground: Option<String>,
    /// Colour of the light modules and the quiet zone: `#rrggbb`, `white`
    /// (default `#ffffff`) or `transparent`.
    #[serde(default)]
    pub background: Option<String>,
}

/// QR error correction level.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
pub enum Correction {
    #[serde(alias = "l")]
    L,
    #[default]
    #[serde(alias = "m")]
    M,
    #[serde(alias = "q")]
    Q,
    #[serde(alias = "h")]
    H,
}

impl Correction {
    fn level(self) -> EcLevel {
        match self {
            Self::L => EcLevel::L,
            Self::M => EcLevel::M,
            Self::Q => EcLevel::Q,
            Self::H => EcLevel::H,
        }
    }
}

pub struct Qr;

impl Kind for Qr {
    const NAME: &'static str = "qr";
    const SUMMARY: &'static str = "A QR code (URL, Wi-Fi login or text) as .svg or .png, with error correction, size, margin and colours.";
    const EXTENSIONS: &'static [&'static str] = &["svg", "png"];
    type Spec = Spec;

    fn make(spec: Spec, ctx: &Ctx<'_>) -> Result<Produced> {
        let plan = Plan::new(spec)?;
        let bytes = if ctx.extension == "svg" {
            plan.svg().into_bytes()
        } else {
            let picture = plan.png_pixels()?;
            encode(&picture, "png", 100)?
        };
        Ok(Produced::Bytes(bytes))
    }
}

/// A validated spec with its encoded symbol.
struct Plan {
    code: QrCode,
    size: u32,
    margin: u32,
    /// Pixels per module.
    module: u32,
    foreground: Rgba<u8>,
    background: Rgba<u8>,
}

impl Plan {
    fn new(spec: Spec) -> Result<Self> {
        if spec.text.is_empty() {
            return Err(ArtifactError::spec("text", "is empty"));
        }
        if spec.text.len() > MAX_TEXT_BYTES {
            return Err(ArtifactError::limit(format!(
                "text is {} bytes; a QR code holds at most {MAX_TEXT_BYTES}",
                spec.text.len()
            )));
        }
        let size = spec.size.unwrap_or(DEFAULT_SIZE);
        if size == 0 || size > MAX_SIZE {
            return Err(ArtifactError::spec(
                "size",
                format!("must be 1 to {MAX_SIZE} pixels"),
            ));
        }
        let margin = spec.margin.unwrap_or(DEFAULT_MARGIN);
        if margin > MAX_MARGIN {
            return Err(ArtifactError::spec(
                "margin",
                format!("must be 0 to {MAX_MARGIN} modules"),
            ));
        }
        let foreground = match spec.foreground.as_deref() {
            Some(raw) => parse_color("foreground", raw)?,
            None => Rgba([0, 0, 0, 255]),
        };
        let background = match spec.background.as_deref() {
            Some(raw) => parse_color("background", raw)?,
            None => Rgba([255, 255, 255, 255]),
        };
        if foreground.0[3] != 255 {
            return Err(ArtifactError::spec(
                "foreground",
                "must be opaque (no alpha below ff)",
            ));
        }
        if background.0[3] == 255 && contrast_ratio(foreground, background) < MIN_CONTRAST_RATIO {
            return Err(ArtifactError::spec(
                "foreground",
                format!(
                    "contrasts too little with the background (ratio {:.1}; at least {MIN_CONTRAST_RATIO} is needed to scan)",
                    contrast_ratio(foreground, background)
                ),
            ));
        }
        let level = spec.error_correction.level();
        let code = QrCode::with_error_correction_level(spec.text.as_bytes(), level).map_err(
            |error| match error {
                QrError::DataTooLong => ArtifactError::spec(
                    "text",
                    format!(
                        "is too long for a QR code at error correction {:?}; shorten it or use a lower level",
                        spec.error_correction
                    ),
                ),
                other => ArtifactError::spec("text", format!("cannot be encoded: {other}")),
            },
        )?;
        let modules = module_count(&code, margin)?;
        let module = size / modules;
        if module == 0 {
            return Err(ArtifactError::spec(
                "size",
                format!(
                    "{size} pixels is too small for this code ({modules} modules across with the margin); use at least {modules}"
                ),
            ));
        }
        check_output_size(size, size, "size")?;
        Ok(Self {
            code,
            size,
            margin,
            module,
            foreground,
            background,
        })
    }

    /// The symbol's modules, row by row.
    fn colors(&self) -> Vec<Color> {
        self.code.to_colors()
    }

    fn svg(&self) -> String {
        let foreground = hex(self.foreground);
        let background = hex(self.background);
        let colors = self.colors();
        Renderer::<svg::Color<'_>>::new(&colors, self.code.width(), self.margin)
            .quiet_zone(self.margin > 0)
            .module_dimensions(self.module, self.module)
            .dark_color(svg::Color(&foreground))
            .light_color(svg::Color(&background))
            .build()
    }

    /// Exactly `size × size` pixels; the code is centred, so the remainder of
    /// the division by the module count is split around it.
    fn png_pixels(&self) -> Result<RgbaImage> {
        let width = self.code.width();
        let modules = module_count(&self.code, self.margin)?;
        let offset = (self.size - modules * self.module) / 2 + self.margin * self.module;
        let mut picture = RgbaImage::from_pixel(self.size, self.size, self.background);
        for (index, color) in self.colors().into_iter().enumerate() {
            if color != Color::Dark {
                continue;
            }
            // `width` is at most 177, so these fit in u32.
            let (column, row) = ((index % width) as u32, (index / width) as u32);
            let (left, top) = (offset + column * self.module, offset + row * self.module);
            for y in top..top + self.module {
                for x in left..left + self.module {
                    picture.put_pixel(x, y, self.foreground);
                }
            }
        }
        Ok(picture)
    }
}

/// Modules across, quiet zone included.
fn module_count(code: &QrCode, margin: u32) -> Result<u32> {
    u32::try_from(code.width())
        .ok()
        .and_then(|width| width.checked_add(margin.checked_mul(2)?))
        .ok_or_else(|| ArtifactError::failed("QR code width out of range"))
}

/// `#rrggbb` or `#rrggbbaa`: only hex digits, so it is safe inside an SVG
/// attribute.
fn hex(color: Rgba<u8>) -> String {
    let [r, g, b, a] = color.0;
    if a == 255 {
        format!("#{r:02x}{g:02x}{b:02x}")
    } else {
        format!("#{r:02x}{g:02x}{b:02x}{a:02x}")
    }
}

/// WCAG contrast ratio of two opaque colours, 1 to 21.
fn contrast_ratio(a: Rgba<u8>, b: Rgba<u8>) -> f64 {
    let luminance = |c: Rgba<u8>| {
        let linear = |v: u8| {
            let v = f64::from(v) / 255.0;
            if v <= 0.039_28 {
                v / 12.92
            } else {
                ((v + 0.055) / 1.055).powf(2.4)
            }
        };
        0.2126 * linear(c.0[0]) + 0.7152 * linear(c.0[1]) + 0.0722 * linear(c.0[2])
    };
    let (la, lb) = (luminance(a), luminance(b));
    (la.max(lb) + 0.05) / (la.min(lb) + 0.05)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::paths::Root;

    fn make(spec: serde_json::Value, extension: &str) -> Result<Vec<u8>> {
        let dir = tempfile::tempdir().unwrap();
        let root = Root::new(dir.path()).unwrap();
        let output = dir.path().join(format!("code.{extension}"));
        let spec: Spec = crate::kind::parse_spec(spec)?;
        match Qr::make(
            spec,
            &Ctx {
                root: &root,
                output: &output,
                extension,
            },
        )? {
            Produced::Bytes(bytes) => Ok(bytes),
            Produced::TempFile(_) => panic!("unexpected temp file"),
        }
    }

    /// The reference symbol for `text`, from qrcode itself.
    fn reference(text: &str, level: EcLevel) -> (usize, Vec<Color>) {
        let code = QrCode::with_error_correction_level(text.as_bytes(), level).unwrap();
        (code.width(), code.to_colors())
    }

    /// Reads the module grid back out of a rendered picture by sampling the
    /// centre of every module, and checks the quiet zone is light.
    fn read_modules(
        pixel: impl Fn(u32, u32) -> [u8; 3],
        side: u32,
        width: usize,
        margin: u32,
        dark: [u8; 3],
    ) -> Vec<Color> {
        let modules = width as u32 + 2 * margin;
        let module = side / modules;
        let offset = (side - modules * module) / 2;
        let at = |column: u32, row: u32| {
            let x = offset + column * module + module / 2;
            let y = offset + row * module + module / 2;
            if pixel(x, y) == dark {
                Color::Dark
            } else {
                Color::Light
            }
        };
        for i in 0..margin {
            assert_eq!(at(i, i), Color::Light, "quiet zone");
        }
        let mut out = Vec::new();
        for row in 0..width as u32 {
            for column in 0..width as u32 {
                out.push(at(column + margin, row + margin));
            }
        }
        out
    }

    #[test]
    fn png_is_exact_size_and_carries_the_symbol_for_the_text() {
        let text = "https://example.com/a?b=c&d=<e>";
        let bytes = make(
            serde_json::json!({ "text": text, "size": 300, "margin": 2, "error_correction": "H",
                "foreground": "#123456", "background": "#ffffff" }),
            "png",
        )
        .unwrap();
        let picture = image::load_from_memory(&bytes).unwrap().into_rgb8();
        assert_eq!(picture.dimensions(), (300, 300));
        let (width, expected) = reference(text, EcLevel::H);
        let read = read_modules(
            |x, y| picture.get_pixel(x, y).0,
            300,
            width,
            2,
            [0x12, 0x34, 0x56],
        );
        assert_eq!(read, expected);
    }

    #[test]
    fn svg_renders_to_the_same_symbol() {
        let text = "WIFI:T:WPA;S:Home \\; Net;P:p\\\"w;;";
        let svg = String::from_utf8(
            make(serde_json::json!({ "text": text, "size": 400 }), "svg").unwrap(),
        )
        .unwrap();
        let tree = resvg::usvg::Tree::from_str(
            &svg,
            &resvg::usvg::Options::default(),
            &resvg::usvg::Resolvers::default(),
        )
        .unwrap();
        let side = tree.size().width() as u32;
        let (width, expected) = reference(text, EcLevel::M);
        let modules = width as u32 + 2 * DEFAULT_MARGIN;
        assert_eq!(side, modules * (400 / modules), "whole-pixel modules");
        let mut pixmap = resvg::tiny_skia::Pixmap::new(side, side).unwrap();
        resvg::render(
            &tree,
            resvg::tiny_skia::Transform::identity(),
            &mut pixmap.as_mut(),
        );
        let read = read_modules(
            |x, y| {
                let p = pixmap.pixel(x, y).unwrap();
                [p.red(), p.green(), p.blue()]
            },
            side,
            width,
            DEFAULT_MARGIN,
            [0, 0, 0],
        );
        assert_eq!(read, expected);
    }

    #[test]
    fn transparent_background_is_kept_in_png() {
        let bytes = make(
            serde_json::json!({ "text": "hi", "background": "transparent", "size": 100 }),
            "png",
        )
        .unwrap();
        let picture = image::load_from_memory(&bytes).unwrap().into_rgba8();
        assert_eq!(picture.get_pixel(0, 0).0[3], 0);
    }

    #[test]
    fn bad_specs_are_refused_with_their_field() {
        let error = |spec: serde_json::Value| make(spec, "png").unwrap_err().to_string();
        assert!(error(serde_json::json!({ "text": "" })).contains("text"));
        assert!(error(serde_json::json!({ "text": "x".repeat(3000) })).contains("limit"));
        // Fits at L but not at H.
        let long = "x".repeat(2000);
        assert!(
            make(
                serde_json::json!({ "text": long, "error_correction": "L", "size": 2000 }),
                "png"
            )
            .is_ok()
        );
        assert!(
            error(serde_json::json!({ "text": long, "error_correction": "H" }))
                .contains("too long")
        );
        assert!(error(serde_json::json!({ "text": "x", "size": 10 })).contains("too small"));
        assert!(error(serde_json::json!({ "text": "x", "size": 0 })).contains("size"));
        assert!(error(serde_json::json!({ "text": "x", "margin": 100 })).contains("margin"));
        assert!(
            error(serde_json::json!({ "text": "x", "foreground": "#eeeeee" })).contains("contrast")
        );
        assert!(
            error(serde_json::json!({ "text": "x", "foreground": "#00000080" })).contains("opaque")
        );
        assert!(
            error(serde_json::json!({ "text": "x", "error_correction": "X" }))
                .contains("error_correction")
        );
        assert!(error(serde_json::json!({ "text": "x", "colour": "red" })).contains("colour"));
    }

    #[test]
    fn hostile_colours_never_reach_the_svg() {
        let error = make(
            serde_json::json!({ "text": "x", "foreground": "#000\"/><script>alert(1)</script>" }),
            "svg",
        )
        .unwrap_err();
        assert!(error.to_string().contains("not a colour"));
        let svg = String::from_utf8(
            make(
                serde_json::json!({ "text": "<script>&amp;", "foreground": "#0A0" }),
                "svg",
            )
            .unwrap(),
        )
        .unwrap();
        assert!(
            !svg.contains("script"),
            "the text is encoded as modules, never as markup"
        );
        assert!(svg.contains("fill=\"#00aa00\""));
    }

    #[test]
    fn contrast_ratio_matches_wcag_reference_values() {
        let black = Rgba([0, 0, 0, 255]);
        let white = Rgba([255, 255, 255, 255]);
        assert!((contrast_ratio(black, white) - 21.0).abs() < 0.01);
        assert!((contrast_ratio(white, white) - 1.0).abs() < 0.01);
    }
}
