//! `image`: edit one picture (resize, crop, rotate, flip, grayscale, blur,
//! brightness, contrast, thumbnail, pad) or lay several out in a grid, and
//! write .png, .jpg, .webp or .gif.
//!
//! Input pictures are untrusted files. They are decoded only by the pure-Rust
//! PNG, JPEG, WebP and GIF decoders, under `image::Limits` and our own pixel
//! caps, inside `catch_unwind` so a decoder panic on a hostile file becomes a
//! clean error. The helpers marked `pub(crate)` are shared with the `gif` and
//! `qr` kinds.

use std::io::Cursor;
use std::panic::{self, AssertUnwindSafe};

use image::codecs::jpeg::JpegEncoder;
use image::codecs::png::PngEncoder;
use image::codecs::webp::WebPEncoder;
use image::metadata::Orientation;
use image::{
    DynamicImage, ExtendedColorType, ImageDecoder, ImageEncoder, ImageError, ImageFormat,
    ImageReader, Limits, Rgba, RgbaImage, imageops,
};
use schemars::JsonSchema;
use serde::Deserialize;

use crate::error::{ArtifactError, Result};
use crate::kind::{Ctx, Kind, Produced};
use crate::limits;

/// Widest or tallest picture decoded or produced, in pixels.
pub(crate) const MAX_SIDE: u32 = 16_384;
/// Most pixels in one decoded or produced picture (64 megapixels).
pub(crate) const MAX_PIXELS: u64 = 64_000_000;
/// Most memory a decoder may allocate for one picture.
pub(crate) const MAX_DECODE_ALLOC: u64 = 512 * 1024 * 1024;
/// Most operations in one edit.
pub const MAX_OPERATIONS: usize = 50;
/// Most pictures in one grid.
pub const MAX_GRID_INPUTS: usize = 200;
/// Largest gap or margin in a grid, in pixels.
pub const MAX_GRID_SPACING: u32 = 2_000;
/// Largest blur radius (Gaussian sigma), in pixels.
pub const MAX_BLUR_SIGMA: f32 = 100.0;
/// JPEG quality used when the spec gives none.
pub const DEFAULT_JPEG_QUALITY: u8 = 85;
/// NeuQuant speed for GIF colour reduction: 1 is best and slowest, 30 fastest.
pub(crate) const GIF_QUANTIZE_SPEED: i32 = 10;

/// One spec for both modes. `mode: "edit"` (the default) edits `input`;
/// `mode: "grid"` lays `inputs` out in a grid. Fields of the other mode are
/// refused.
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Spec {
    /// `edit` (default): edit one picture, e.g.
    /// `{"mode": "edit", "input": "photo.jpg", "operations": [{"op": "resize", "width": 800}]}`.
    /// `grid`: a collage or contact sheet, e.g.
    /// `{"mode": "grid", "inputs": ["a.jpg", "b.jpg"], "columns": 2, "cell": {"width": 400, "height": 300}}`.
    #[serde(default)]
    pub mode: Mode,
    /// Edit mode: the picture to edit (PNG, JPEG, WebP or GIF; the first
    /// frame of an animated GIF), relative to the working folder. Its EXIF
    /// orientation is applied on load, and no metadata (EXIF, GPS) is copied
    /// to the output.
    #[serde(default)]
    pub input: Option<String>,
    /// Grid mode: the pictures in reading order (left to right, then top to
    /// bottom), relative to the working folder. 1 to 200.
    #[serde(default)]
    pub inputs: Option<Vec<String>>,
    /// Grid mode: number of columns, at least 1. Rows follow from the number
    /// of inputs.
    #[serde(default)]
    pub columns: Option<u32>,
    /// Grid mode: size of every cell in pixels; each picture is fitted into
    /// its cell.
    #[serde(default)]
    pub cell: Option<Size>,
    /// Grid mode: space between cells in pixels (default 0, at most 2000).
    #[serde(default)]
    pub gap: Option<u32>,
    /// Grid mode: space around the whole grid in pixels (default 0, at most 2000).
    #[serde(default)]
    pub margin: Option<u32>,
    /// Grid mode: colour behind the cells, gaps and margin: `#rrggbb`,
    /// `#rrggbbaa`, `#rgb`, `white`, `black` or `transparent` (default
    /// `#ffffff`).
    #[serde(default)]
    pub background: Option<String>,
    /// Grid mode: how each picture fills its cell: `contain` (default; whole
    /// picture visible, centred, background around it), `cover` (cell
    /// filled, overflow cropped from the centre) or `fill` (stretched).
    #[serde(default)]
    pub fit: Option<CellFit>,
    /// Operations applied in order (to the picture in edit mode, to the
    /// finished grid in grid mode), e.g.
    /// `[{"op": "resize", "width": 800}, {"op": "grayscale"}]`. Empty means
    /// "convert only": the output format follows the output extension. At
    /// most 50.
    #[serde(default)]
    #[schemars(with = "Vec<Operation>")]
    pub operations: Vec<serde_json::Value>,
    /// JPEG quality 1–100 (default 85). Only for .jpg/.jpeg output; PNG,
    /// WebP (lossless) and GIF have no quality setting.
    #[serde(default)]
    pub quality: Option<u8>,
}

/// What the spec makes.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum Mode {
    /// Edit one picture (`input`).
    #[default]
    Edit,
    /// Lay several pictures out in a grid (`inputs`, `columns`, `cell`).
    Grid,
}

/// A width and height in pixels.
#[derive(Debug, Clone, Copy, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Size {
    /// Width in pixels, at least 1.
    pub width: u32,
    /// Height in pixels, at least 1.
    pub height: u32,
}

/// One editing step. `op` names it; the other fields are its settings.
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub enum Operation {
    /// Scale the picture. Give `width`, `height` or both. With one of them the
    /// other follows the aspect ratio. With both, `fit` decides.
    Resize {
        /// Target width in pixels.
        #[serde(default)]
        width: Option<u32>,
        /// Target height in pixels.
        #[serde(default)]
        height: Option<u32>,
        /// With both sizes: `contain` (default; keep the aspect ratio and fit
        /// inside the box, so one side may come out smaller), `cover` (fill the
        /// box exactly, cropping the overflow from the centre), `fill` (stretch
        /// to exactly the box) or `exact` (keep the aspect ratio, fit inside,
        /// then pad to exactly the box with `background`).
        #[serde(default)]
        fit: Fit,
        /// Padding colour for `fit: "exact"` (default `transparent`; JPEG
        /// output shows transparent areas as white).
        #[serde(default)]
        background: Option<String>,
    },
    /// Cut out a rectangle. It must lie inside the current picture.
    Crop {
        /// Left edge in pixels from the left of the picture.
        x: u32,
        /// Top edge in pixels from the top of the picture.
        y: u32,
        /// Width of the rectangle in pixels, at least 1.
        width: u32,
        /// Height of the rectangle in pixels, at least 1.
        height: u32,
    },
    /// Rotate clockwise by a multiple of 90 degrees.
    Rotate {
        /// 90, 180 or 270 (clockwise). -90 means 270; 0 and 360 do nothing.
        degrees: i32,
    },
    /// Mirror the picture.
    Flip {
        /// `horizontal` (left and right swap) or `vertical` (top and bottom swap).
        direction: Direction,
    },
    /// Convert to shades of grey (transparency is kept).
    Grayscale,
    /// Gaussian blur.
    Blur {
        /// Blur radius (standard deviation) in pixels, more than 0 and at most 100. 2 is a soft blur, 10 a strong one.
        sigma: f32,
    },
    /// Make lighter or darker.
    Brighten {
        /// -100 (black) to 100 (white); 20 is a gentle lift.
        amount: f32,
    },
    /// Raise or lower contrast.
    Contrast {
        /// -100 (flat grey) to 100 (strong); 20 is a gentle boost.
        amount: f32,
    },
    /// Shrink to fit inside a `max` × `max` square, keeping the aspect ratio.
    /// A picture already small enough is left alone (never enlarged).
    Thumbnail {
        /// Longest side of the result in pixels, at least 1.
        max: u32,
    },
    /// Place the picture, centred, on a canvas of `width` × `height` (alias
    /// `canvas`). The canvas must be at least as large as the picture; crop or
    /// resize first otherwise.
    #[serde(alias = "canvas")]
    Pad {
        /// Canvas width in pixels.
        width: u32,
        /// Canvas height in pixels.
        height: u32,
        /// Canvas colour (default `transparent`; JPEG output shows
        /// transparent areas as white).
        #[serde(default)]
        color: Option<String>,
    },
}

/// How a resize with both sizes treats the aspect ratio.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum Fit {
    #[default]
    Contain,
    Cover,
    Fill,
    Exact,
}

/// How a picture fills a fixed-size cell or frame.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum CellFit {
    #[default]
    Contain,
    Cover,
    Fill,
}

/// Mirror direction.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum Direction {
    Horizontal,
    Vertical,
}

pub struct Image;

impl Kind for Image {
    const NAME: &'static str = "image";
    const SUMMARY: &'static str = "Edit a picture (resize, crop, rotate, flip, grayscale, blur, brightness, contrast, thumbnail, pad) or make a grid/collage; writes .png, .jpg, .webp or .gif.";
    const EXTENSIONS: &'static [&'static str] = &["png", "jpg", "jpeg", "webp", "gif"];
    type Spec = Spec;

    fn make(spec: Spec, ctx: &Ctx<'_>) -> Result<Produced> {
        let quality = jpeg_quality(spec.quality, ctx.extension)?;
        let operations = parse_operations(spec.operations)?;
        let picture = match spec.mode {
            Mode::Edit => {
                refuse_fields(
                    "edit",
                    &[
                        ("inputs", spec.inputs.is_some()),
                        ("columns", spec.columns.is_some()),
                        ("cell", spec.cell.is_some()),
                        ("gap", spec.gap.is_some()),
                        ("margin", spec.margin.is_some()),
                        ("background", spec.background.is_some()),
                        ("fit", spec.fit.is_some()),
                    ],
                )?;
                let input = spec.input.ok_or_else(|| {
                    ArtifactError::spec(
                        "input",
                        "is required in edit mode (or set \"mode\": \"grid\")",
                    )
                })?;
                load_input(ctx, "input", &input)?
            }
            Mode::Grid => {
                refuse_fields("grid", &[("input", spec.input.is_some())])?;
                let required = |field: &str| ArtifactError::spec(field, "is required in grid mode");
                let inputs = spec.inputs.ok_or_else(|| required("inputs"))?;
                let columns = spec.columns.ok_or_else(|| required("columns"))?;
                let cell = spec.cell.ok_or_else(|| required("cell"))?;
                let background =
                    parse_optional_color("background", spec.background.as_deref(), WHITE)?;
                let layout = GridLayout::new(
                    inputs.len(),
                    columns,
                    cell,
                    spec.gap.unwrap_or(0),
                    spec.margin.unwrap_or(0),
                )?;
                render_grid(
                    ctx,
                    &inputs,
                    &layout,
                    spec.fit.unwrap_or_default(),
                    background,
                )?
            }
        };
        let picture = apply_all(picture, &operations)?;
        Ok(Produced::Bytes(encode(&picture, ctx.extension, quality)?))
    }
}

fn refuse_fields(mode: &str, present: &[(&str, bool)]) -> Result<()> {
    match present.iter().find(|(_, is_present)| *is_present) {
        Some((field, _)) => Err(ArtifactError::spec(
            *field,
            format!("does not apply in {mode} mode"),
        )),
        None => Ok(()),
    }
}

/// Parses the operations one by one, so an error names its operation
/// (`operations[2]`): serde's internally tagged enums lose the path.
fn parse_operations(raw: Vec<serde_json::Value>) -> Result<Vec<Operation>> {
    if raw.len() > MAX_OPERATIONS {
        return Err(ArtifactError::limit(format!(
            "{} operations; the limit is {MAX_OPERATIONS}",
            raw.len()
        )));
    }
    raw.into_iter()
        .enumerate()
        .map(|(index, value)| {
            crate::kind::parse_spec(value).map_err(|error| match error {
                ArtifactError::Spec { field, message } => {
                    let field = if field.is_empty() {
                        format!("operations[{index}]")
                    } else {
                        format!("operations[{index}].{field}")
                    };
                    ArtifactError::spec(field, message)
                }
                other => other,
            })
        })
        .collect()
}

const WHITE: Rgba<u8> = Rgba([255, 255, 255, 255]);
const TRANSPARENT: Rgba<u8> = Rgba([0, 0, 0, 0]);

fn jpeg_quality(quality: Option<u8>, extension: &str) -> Result<u8> {
    let jpeg = matches!(extension, "jpg" | "jpeg");
    match quality {
        None => Ok(DEFAULT_JPEG_QUALITY),
        Some(_) if !jpeg => Err(ArtifactError::spec(
            "quality",
            "applies to .jpg/.jpeg output only; remove it (PNG, WebP and GIF are lossless here)",
        )),
        Some(q) if (1..=100).contains(&q) => Ok(q),
        Some(_) => Err(ArtifactError::spec("quality", "must be 1 to 100")),
    }
}

// ---------------------------------------------------------------------------
// Decoding untrusted input

/// Why a picture could not be decoded.
enum DecodeFailure {
    /// Not a supported picture, or damaged.
    Unreadable(String),
    /// Larger than the caps.
    TooLarge(String),
}

/// Resolves, size-checks and decodes an input picture to RGBA, with its EXIF
/// orientation applied. `field` is the spec path reported on failure.
pub(crate) fn load_input(ctx: &Ctx<'_>, field: &str, raw: &str) -> Result<RgbaImage> {
    let path = ctx.root.input(raw)?;
    limits::check_size(&path, limits::MAX_INPUT_BYTES, raw)?;
    let bytes = std::fs::read(&path)?;
    decode_rgba(&bytes).map_err(|failure| match failure {
        DecodeFailure::Unreadable(why) => ArtifactError::spec(
            field,
            format!("`{raw}` is not a readable PNG, JPEG, WebP or GIF picture: {why}"),
        ),
        DecodeFailure::TooLarge(why) => ArtifactError::limit(format!("`{raw}`: {why}")),
    })
}

fn decode_rgba(bytes: &[u8]) -> std::result::Result<RgbaImage, DecodeFailure> {
    // The image crate warns that decoders may panic on malicious input; a
    // panic here must not take the process down with a backtrace instead of
    // a JSON error.
    panic::catch_unwind(AssertUnwindSafe(|| decode_unguarded(bytes))).unwrap_or_else(|_| {
        Err(DecodeFailure::Unreadable(
            "the decoder failed on this file".into(),
        ))
    })
}

fn decode_unguarded(bytes: &[u8]) -> std::result::Result<RgbaImage, DecodeFailure> {
    let mut reader = ImageReader::new(Cursor::new(bytes))
        .with_guessed_format()
        .map_err(|error| DecodeFailure::Unreadable(error.to_string()))?;
    match reader.format() {
        Some(ImageFormat::Png | ImageFormat::Jpeg | ImageFormat::WebP | ImageFormat::Gif) => {}
        _ => {
            return Err(DecodeFailure::Unreadable(
                "the content is not a PNG, JPEG, WebP or GIF file".into(),
            ));
        }
    }
    let mut decode_limits = Limits::default();
    decode_limits.max_image_width = Some(MAX_SIDE);
    decode_limits.max_image_height = Some(MAX_SIDE);
    decode_limits.max_alloc = Some(MAX_DECODE_ALLOC);
    reader.limits(decode_limits);
    let mut decoder = reader.into_decoder().map_err(decode_error)?;
    let (width, height) = decoder.dimensions();
    check_pixels(width, height).map_err(DecodeFailure::TooLarge)?;
    if decoder.total_bytes() > MAX_DECODE_ALLOC {
        return Err(DecodeFailure::TooLarge(format!(
            "decoding needs {} bytes; the limit is {MAX_DECODE_ALLOC}",
            decoder.total_bytes()
        )));
    }
    // A damaged EXIF block is not worth refusing the picture over.
    let orientation = decoder.orientation().unwrap_or(Orientation::NoTransforms);
    let mut picture = DynamicImage::from_decoder(decoder).map_err(decode_error)?;
    picture.apply_orientation(orientation);
    Ok(picture.into_rgba8())
}

fn decode_error(error: ImageError) -> DecodeFailure {
    match error {
        ImageError::Limits(limit) => DecodeFailure::TooLarge(format!(
            "{limit} (at most {MAX_SIDE} pixels a side and {MAX_PIXELS} pixels)"
        )),
        other => DecodeFailure::Unreadable(other.to_string()),
    }
}

/// Refuses dimensions over the caps (or zero).
fn check_pixels(width: u32, height: u32) -> std::result::Result<(), String> {
    if width == 0 || height == 0 {
        return Err("the picture has no pixels".into());
    }
    if width > MAX_SIDE || height > MAX_SIDE {
        return Err(format!(
            "{width}×{height} pixels; at most {MAX_SIDE} pixels a side"
        ));
    }
    if u64::from(width) * u64::from(height) > MAX_PIXELS {
        return Err(format!(
            "{width}×{height} pixels; at most {MAX_PIXELS} pixels in total"
        ));
    }
    Ok(())
}

/// The same caps for a picture this tool is about to create.
pub(crate) fn check_output_size(width: u32, height: u32, field: &str) -> Result<()> {
    if width == 0 || height == 0 {
        return Err(ArtifactError::spec(
            field,
            "the result would have no pixels",
        ));
    }
    check_pixels(width, height).map_err(|why| ArtifactError::limit(format!("{field}: {why}")))
}

// ---------------------------------------------------------------------------
// Colours

/// Parses `#rgb`, `#rgba`, `#rrggbb`, `#rrggbbaa`, `white`, `black` or
/// `transparent`.
pub(crate) fn parse_color(field: &str, raw: &str) -> Result<Rgba<u8>> {
    let text = raw.trim().to_ascii_lowercase();
    match text.as_str() {
        "white" => return Ok(WHITE),
        "black" => return Ok(Rgba([0, 0, 0, 255])),
        "transparent" => return Ok(TRANSPARENT),
        _ => {}
    }
    let bad = || {
        ArtifactError::spec(
            field,
            format!(
                "`{raw}` is not a colour; use #rrggbb, #rrggbbaa, #rgb, white, black or transparent"
            ),
        )
    };
    let hex = text.strip_prefix('#').ok_or_else(bad)?;
    if !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(bad());
    }
    let digit = |i: usize| -> Result<u8> {
        hex.get(i..=i)
            .and_then(|d| u8::from_str_radix(d, 16).ok())
            .ok_or_else(bad)
    };
    let pair = |i: usize| -> Result<u8> {
        hex.get(i..i + 2)
            .and_then(|d| u8::from_str_radix(d, 16).ok())
            .ok_or_else(bad)
    };
    match hex.len() {
        3 | 4 => {
            let mut channels = [255u8; 4];
            for (i, channel) in channels.iter_mut().enumerate().take(hex.len()) {
                *channel = digit(i)? * 17;
            }
            Ok(Rgba(channels))
        }
        6 | 8 => {
            let mut channels = [255u8; 4];
            for (i, channel) in channels.iter_mut().enumerate().take(hex.len() / 2) {
                *channel = pair(i * 2)?;
            }
            Ok(Rgba(channels))
        }
        _ => Err(bad()),
    }
}

pub(crate) fn parse_optional_color(
    field: &str,
    raw: Option<&str>,
    default: Rgba<u8>,
) -> Result<Rgba<u8>> {
    raw.map_or(Ok(default), |raw| parse_color(field, raw))
}

// ---------------------------------------------------------------------------
// Geometry

/// Resizes with Lanczos3 (alpha-aware). `crop` is an optional source
/// rectangle `(left, top, width, height)` in source pixels.
fn resize_exact(
    picture: &RgbaImage,
    width: u32,
    height: u32,
    crop: Option<(f64, f64, f64, f64)>,
) -> Result<RgbaImage> {
    use fast_image_resize::images::Image as FirImage;
    use fast_image_resize::{PixelType, ResizeOptions, Resizer};

    if crop.is_none() && picture.dimensions() == (width, height) {
        return Ok(picture.clone());
    }
    let failed = |error: &dyn std::fmt::Display| ArtifactError::failed(format!("resize: {error}"));
    let source = FirImage::from_vec_u8(
        picture.width(),
        picture.height(),
        picture.as_raw().clone(),
        PixelType::U8x4,
    )
    .map_err(|e| failed(&e))?;
    let mut target = FirImage::new(width, height, PixelType::U8x4);
    let mut options = ResizeOptions::new();
    if let Some((left, top, w, h)) = crop {
        options = options.crop(left, top, w, h);
    }
    Resizer::new()
        .resize(&source, &mut target, &options)
        .map_err(|e| failed(&e))?;
    RgbaImage::from_raw(width, height, target.into_vec())
        .ok_or_else(|| ArtifactError::failed("resize produced a wrong-sized buffer"))
}

/// Scales `(w, h)` by `scale`, rounding, never below 1 pixel.
fn scaled(w: u32, h: u32, scale: f64) -> (u32, u32) {
    let side = |v: u32| ((f64::from(v) * scale).round().max(1.0)).min(f64::from(u32::MAX)) as u32;
    (side(w), side(h))
}

/// Size of a picture `(w, h)` fitted inside a `bw × bh` box, aspect kept.
fn contain_size(w: u32, h: u32, bw: u32, bh: u32) -> (u32, u32) {
    let scale = (f64::from(bw) / f64::from(w)).min(f64::from(bh) / f64::from(h));
    let (sw, sh) = scaled(w, h, scale);
    (sw.min(bw), sh.min(bh))
}

/// Resizes to exactly `bw × bh`, cropping the overflow from the centre.
fn cover(picture: &RgbaImage, bw: u32, bh: u32) -> Result<RgbaImage> {
    let (w, h) = (f64::from(picture.width()), f64::from(picture.height()));
    let scale = (f64::from(bw) / w).max(f64::from(bh) / h);
    let (crop_w, crop_h) = (
        (f64::from(bw) / scale).min(w),
        (f64::from(bh) / scale).min(h),
    );
    let crop = ((w - crop_w) / 2.0, (h - crop_h) / 2.0, crop_w, crop_h);
    resize_exact(picture, bw, bh, Some(crop))
}

/// Draws `top` centred on a new `bw × bh` canvas of `color`.
fn centre_on(top: &RgbaImage, bw: u32, bh: u32, color: Rgba<u8>) -> RgbaImage {
    let mut canvas = RgbaImage::from_pixel(bw, bh, color);
    let x = (i64::from(bw) - i64::from(top.width())) / 2;
    let y = (i64::from(bh) - i64::from(top.height())) / 2;
    imageops::overlay(&mut canvas, top, x, y);
    canvas
}

/// Fits a picture into exactly `bw × bh` (a grid cell or an animation frame).
pub(crate) fn fit_into(
    picture: &RgbaImage,
    bw: u32,
    bh: u32,
    fit: CellFit,
    background: Rgba<u8>,
) -> Result<RgbaImage> {
    match fit {
        CellFit::Fill => resize_exact(picture, bw, bh, None),
        CellFit::Cover => cover(picture, bw, bh),
        CellFit::Contain => {
            let (w, h) = contain_size(picture.width(), picture.height(), bw, bh);
            let scaled = resize_exact(picture, w, h, None)?;
            Ok(centre_on(&scaled, bw, bh, background))
        }
    }
}

// ---------------------------------------------------------------------------
// Operations

fn apply_all(mut picture: RgbaImage, operations: &[Operation]) -> Result<RgbaImage> {
    for (index, operation) in operations.iter().enumerate() {
        picture = apply(picture, operation, &format!("operations[{index}]"))?;
    }
    Ok(picture)
}

fn positive(field: String, value: u32) -> Result<u32> {
    if value == 0 {
        Err(ArtifactError::spec(field, "must be at least 1"))
    } else {
        Ok(value)
    }
}

fn apply(picture: RgbaImage, operation: &Operation, at: &str) -> Result<RgbaImage> {
    let (w, h) = picture.dimensions();
    match operation {
        Operation::Resize {
            width,
            height,
            fit,
            background,
        } => {
            let target_w = width
                .map(|v| positive(format!("{at}.width"), v))
                .transpose()?;
            let target_h = height
                .map(|v| positive(format!("{at}.height"), v))
                .transpose()?;
            let (bw, bh) = match (target_w, target_h) {
                (None, None) => {
                    return Err(ArtifactError::spec(
                        at,
                        "resize needs `width`, `height` or both",
                    ));
                }
                (Some(bw), None) => scaled(w, h, f64::from(bw) / f64::from(w)),
                (None, Some(bh)) => scaled(w, h, f64::from(bh) / f64::from(h)),
                (Some(bw), Some(bh)) => (bw, bh),
            };
            check_output_size(bw, bh, at)?;
            let both = target_w.is_some() && target_h.is_some();
            if !both || *fit == Fit::Fill {
                return resize_exact(&picture, bw, bh, None);
            }
            match fit {
                Fit::Contain => {
                    let (cw, ch) = contain_size(w, h, bw, bh);
                    resize_exact(&picture, cw, ch, None)
                }
                Fit::Cover => cover(&picture, bw, bh),
                Fit::Fill => resize_exact(&picture, bw, bh, None),
                Fit::Exact => {
                    let color = parse_optional_color(
                        &format!("{at}.background"),
                        background.as_deref(),
                        TRANSPARENT,
                    )?;
                    fit_into(&picture, bw, bh, CellFit::Contain, color)
                }
            }
        }
        Operation::Crop {
            x,
            y,
            width,
            height,
        } => {
            positive(format!("{at}.width"), *width)?;
            positive(format!("{at}.height"), *height)?;
            let inside = x.checked_add(*width).is_some_and(|right| right <= w)
                && y.checked_add(*height).is_some_and(|bottom| bottom <= h);
            if !inside {
                return Err(ArtifactError::spec(
                    at,
                    format!(
                        "the rectangle {width}×{height} at ({x}, {y}) is not inside the {w}×{h} picture"
                    ),
                ));
            }
            Ok(imageops::crop_imm(&picture, *x, *y, *width, *height).to_image())
        }
        Operation::Rotate { degrees } => match degrees.rem_euclid(360) {
            0 => Ok(picture),
            90 => Ok(imageops::rotate90(&picture)),
            180 => Ok(imageops::rotate180(&picture)),
            270 => Ok(imageops::rotate270(&picture)),
            _ => Err(ArtifactError::spec(
                format!("{at}.degrees"),
                "must be a multiple of 90 (90, 180 or 270)",
            )),
        },
        Operation::Flip { direction } => Ok(match direction {
            Direction::Horizontal => imageops::flip_horizontal(&picture),
            Direction::Vertical => imageops::flip_vertical(&picture),
        }),
        Operation::Grayscale => {
            Ok(DynamicImage::ImageLumaA8(imageops::grayscale_alpha(&picture)).into_rgba8())
        }
        Operation::Blur { sigma } => {
            if !(sigma.is_finite() && *sigma > 0.0 && *sigma <= MAX_BLUR_SIGMA) {
                return Err(ArtifactError::spec(
                    format!("{at}.sigma"),
                    format!("must be more than 0 and at most {MAX_BLUR_SIGMA}"),
                ));
            }
            Ok(blur(&picture, *sigma))
        }
        Operation::Brighten { amount } => {
            let amount = percent(format!("{at}.amount"), *amount)?;
            let shift = amount * 255.0 / 100.0;
            Ok(map_colour(picture, |c| c + shift))
        }
        Operation::Contrast { amount } => {
            let amount = percent(format!("{at}.amount"), *amount)?;
            // The same curve as image::imageops::contrast, but alpha is kept.
            let factor = ((100.0 + amount) / 100.0).powi(2);
            Ok(map_colour(picture, |c| {
                (c / 255.0 - 0.5) * factor * 255.0 + 127.5
            }))
        }
        Operation::Thumbnail { max } => {
            let max = positive(format!("{at}.max"), *max)?;
            if w <= max && h <= max {
                return Ok(picture);
            }
            let (tw, th) = contain_size(w, h, max, max);
            resize_exact(&picture, tw, th, None)
        }
        Operation::Pad {
            width,
            height,
            color,
        } => {
            if *width < w || *height < h {
                return Err(ArtifactError::spec(
                    at,
                    format!(
                        "the canvas {width}×{height} is smaller than the {w}×{h} picture; crop or resize first"
                    ),
                ));
            }
            check_output_size(*width, *height, at)?;
            let color =
                parse_optional_color(&format!("{at}.color"), color.as_deref(), TRANSPARENT)?;
            Ok(centre_on(&picture, *width, *height, color))
        }
    }
}

fn percent(field: String, amount: f32) -> Result<f32> {
    if amount.is_finite() && (-100.0..=100.0).contains(&amount) {
        Ok(amount)
    } else {
        Err(ArtifactError::spec(field, "must be from -100 to 100"))
    }
}

/// Applies `f` to the red, green and blue channels (0–255 as `f32`), clamped;
/// alpha is untouched.
fn map_colour(mut picture: RgbaImage, f: impl Fn(f32) -> f32) -> RgbaImage {
    for pixel in picture.pixels_mut() {
        for channel in pixel.0.iter_mut().take(3) {
            *channel = f(f32::from(*channel)).round().clamp(0.0, 255.0) as u8;
        }
    }
    picture
}

/// Gaussian blur. The image crate expects premultiplied alpha, so a picture
/// with transparency is premultiplied first; otherwise transparent pixels'
/// hidden colours would bleed into their neighbours.
fn blur(picture: &RgbaImage, sigma: f32) -> RgbaImage {
    let opaque = picture.pixels().all(|p| p.0[3] == 255);
    if opaque {
        return imageops::blur(picture, sigma);
    }
    let mut premultiplied = picture.clone();
    for pixel in premultiplied.pixels_mut() {
        let alpha = u16::from(pixel.0[3]);
        for channel in pixel.0.iter_mut().take(3) {
            *channel = ((u16::from(*channel) * alpha + 127) / 255) as u8;
        }
    }
    let mut blurred = imageops::blur(&premultiplied, sigma);
    for pixel in blurred.pixels_mut() {
        let alpha = u16::from(pixel.0[3]);
        if alpha == 0 {
            continue;
        }
        for channel in pixel.0.iter_mut().take(3) {
            *channel = ((u16::from(*channel) * 255 + alpha / 2) / alpha).min(255) as u8;
        }
    }
    blurred
}

// ---------------------------------------------------------------------------
// Grid

struct GridLayout {
    columns: u32,
    cell: Size,
    gap: u32,
    margin: u32,
    width: u32,
    height: u32,
}

impl GridLayout {
    fn new(count: usize, columns: u32, cell: Size, gap: u32, margin: u32) -> Result<Self> {
        if count == 0 {
            return Err(ArtifactError::spec("inputs", "needs at least one picture"));
        }
        if count > MAX_GRID_INPUTS {
            return Err(ArtifactError::limit(format!(
                "{count} pictures; the limit is {MAX_GRID_INPUTS}"
            )));
        }
        let columns = positive("columns".into(), columns)?;
        positive("cell.width".into(), cell.width)?;
        positive("cell.height".into(), cell.height)?;
        for (field, value) in [("gap", gap), ("margin", margin)] {
            if value > MAX_GRID_SPACING {
                return Err(ArtifactError::spec(
                    field,
                    format!("must be at most {MAX_GRID_SPACING}"),
                ));
            }
        }
        // `count` is at most MAX_GRID_INPUTS, so it fits in u32.
        let count = u32::try_from(count).map_err(|_| ArtifactError::limit("too many pictures"))?;
        let columns = columns.min(count);
        let rows = count.div_ceil(columns);
        let span = |n: u32, cell: u32| -> Option<u32> {
            n.checked_mul(cell)?
                .checked_add(n.checked_sub(1)?.checked_mul(gap)?)?
                .checked_add(margin.checked_mul(2)?)
        };
        let too_big = || ArtifactError::limit("the grid is too large");
        let width = span(columns, cell.width).ok_or_else(too_big)?;
        let height = span(rows, cell.height).ok_or_else(too_big)?;
        check_output_size(width, height, "cell")?;
        Ok(Self {
            columns,
            cell,
            gap,
            margin,
            width,
            height,
        })
    }

    /// Top-left corner of cell `index`.
    fn origin(&self, index: u32) -> (i64, i64) {
        let (column, row) = (index % self.columns, index / self.columns);
        let step = |i: u32, cell: u32| {
            i64::from(self.margin) + i64::from(i) * (i64::from(cell) + i64::from(self.gap))
        };
        (step(column, self.cell.width), step(row, self.cell.height))
    }
}

fn render_grid(
    ctx: &Ctx<'_>,
    inputs: &[String],
    layout: &GridLayout,
    fit: CellFit,
    background: Rgba<u8>,
) -> Result<RgbaImage> {
    let mut canvas = RgbaImage::from_pixel(layout.width, layout.height, background);
    for (index, raw) in (0u32..).zip(inputs) {
        // One picture at a time: decode, fit, draw, drop.
        let picture = load_input(ctx, &format!("inputs[{index}]"), raw)?;
        let fitted = fit_into(
            &picture,
            layout.cell.width,
            layout.cell.height,
            fit,
            TRANSPARENT,
        )?;
        let (x, y) = layout.origin(index);
        imageops::overlay(&mut canvas, &fitted, x, y);
    }
    Ok(canvas)
}

// ---------------------------------------------------------------------------
// Encoding

/// Encodes for the output extension. JPEG has no alpha: transparent areas
/// are flattened onto white.
pub(crate) fn encode(picture: &RgbaImage, extension: &str, quality: u8) -> Result<Vec<u8>> {
    let (w, h) = picture.dimensions();
    let mut out = Vec::new();
    let failed = |error: ImageError| ArtifactError::failed(format!("encoding: {error}"));
    match extension {
        "png" => {
            let encoder = PngEncoder::new(&mut out);
            if picture.pixels().all(|p| p.0[3] == 255) {
                let rgb = DynamicImage::ImageRgba8(picture.clone()).into_rgb8();
                encoder.write_image(rgb.as_raw(), w, h, ExtendedColorType::Rgb8)
            } else {
                encoder.write_image(picture.as_raw(), w, h, ExtendedColorType::Rgba8)
            }
            .map_err(failed)?;
        }
        "jpg" | "jpeg" => {
            let flat = flatten(picture, WHITE);
            JpegEncoder::new_with_quality(&mut out, quality)
                .write_image(flat.as_raw(), w, h, ExtendedColorType::Rgb8)
                .map_err(failed)?;
        }
        "webp" => {
            WebPEncoder::new_lossless(&mut out)
                .write_image(picture.as_raw(), w, h, ExtendedColorType::Rgba8)
                .map_err(failed)?;
        }
        "gif" => {
            let gif_failed =
                |error: gif::EncodingError| ArtifactError::failed(format!("gif: {error}"));
            let (gw, gh) = gif_size(w, h)?;
            let mut encoder = gif::Encoder::new(&mut out, gw, gh, &[]).map_err(gif_failed)?;
            let mut pixels = picture.as_raw().clone();
            let frame = gif::Frame::from_rgba_speed(gw, gh, &mut pixels, GIF_QUANTIZE_SPEED);
            encoder.write_frame(&frame).map_err(gif_failed)?;
            encoder.into_inner().map_err(gif_failed)?;
        }
        other => {
            return Err(ArtifactError::failed(format!("no encoder for .{other}")));
        }
    }
    Ok(out)
}

/// GIF sizes are 16-bit.
pub(crate) fn gif_size(w: u32, h: u32) -> Result<(u16, u16)> {
    match (u16::try_from(w), u16::try_from(h)) {
        (Ok(w), Ok(h)) => Ok((w, h)),
        _ => Err(ArtifactError::limit(format!(
            "{w}×{h} is too large for a GIF (at most 65535 pixels a side)"
        ))),
    }
}

/// Composites onto an opaque colour and drops alpha.
fn flatten(picture: &RgbaImage, under: Rgba<u8>) -> image::RgbImage {
    let mut canvas = RgbaImage::from_pixel(picture.width(), picture.height(), under);
    imageops::overlay(&mut canvas, picture, 0, 0);
    DynamicImage::ImageRgba8(canvas).into_rgb8()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::paths::Root;

    fn ctx_for<'a>(root: &'a Root, output: &'a std::path::Path, extension: &'a str) -> Ctx<'a> {
        Ctx {
            root,
            output,
            extension,
        }
    }

    /// A picture whose left half is red and right half is blue, with a green
    /// top-left pixel to track orientation.
    fn sample(w: u32, h: u32) -> RgbaImage {
        let mut picture = RgbaImage::from_fn(w, h, |x, _| {
            if x < w / 2 {
                Rgba([255, 0, 0, 255])
            } else {
                Rgba([0, 0, 255, 255])
            }
        });
        picture.put_pixel(0, 0, Rgba([0, 255, 0, 255]));
        picture
    }

    fn write_png(dir: &std::path::Path, name: &str, picture: &RgbaImage) {
        picture.save(dir.join(name)).unwrap();
    }

    #[test]
    fn image_edit_cannot_overwrite_its_input() {
        let dir = tempfile::tempdir().unwrap();
        let root = Root::new(dir.path()).unwrap();
        write_png(dir.path(), "photo.png", &sample(12, 8));
        let input = dir.path().join("photo.png");
        let original = std::fs::read(&input).unwrap();
        let spec = serde_json::json!({
            "kind": "image", "output": "./photo.png", "input": "photo.png",
            "operations": [{"op": "resize", "width": 4}]
        });
        std::fs::write(dir.path().join("spec.json"), spec.to_string()).unwrap();

        let result = crate::make_from_file("spec.json", &root);
        assert_eq!(
            std::fs::read(input).unwrap(),
            original,
            "the edit changed its input"
        );
        assert!(result.unwrap_err().to_string().contains("overwrite"));
    }

    #[test]
    fn image_grid_refuses_an_output_hard_linked_to_an_input() {
        let dir = tempfile::tempdir().unwrap();
        let root = Root::new(dir.path()).unwrap();
        write_png(dir.path(), "first.png", &sample(6, 4));
        write_png(dir.path(), "second.png", &sample(8, 6));
        let input = dir.path().join("second.png");
        let output = dir.path().join("grid.png");
        let original = std::fs::read(&input).unwrap();
        std::fs::hard_link(&input, &output).unwrap();

        let result = crate::registry::make(
            serde_json::json!({
                "kind": "image", "mode": "grid", "output": "grid.png",
                "inputs": ["first.png", "second.png"], "columns": 2,
                "cell": {"width": 4, "height": 4}
            }),
            &root,
        );
        assert!(result.unwrap_err().to_string().contains("overwrite"));
        assert_eq!(std::fs::read(input).unwrap(), original);
        assert_eq!(std::fs::read(output).unwrap(), original);
    }

    fn make(dir: &tempfile::TempDir, output: &str, spec: serde_json::Value) -> Result<Vec<u8>> {
        let root = Root::new(dir.path()).unwrap();
        let spec: Spec = crate::kind::parse_spec(spec)?;
        let extension = output.rsplit('.').next().unwrap().to_string();
        let out_path = dir.path().join(output);
        match Image::make(spec, &ctx_for(&root, &out_path, &extension))? {
            Produced::Bytes(bytes) => Ok(bytes),
            Produced::TempFile(_) => panic!("unexpected temp file"),
        }
    }

    fn decode(bytes: &[u8]) -> DynamicImage {
        image::load_from_memory(bytes).unwrap()
    }

    #[test]
    fn edit_chain_resizes_crops_rotates_and_writes_every_format() {
        let dir = tempfile::tempdir().unwrap();
        write_png(dir.path(), "in.png", &sample(400, 200));
        for output in ["out.png", "out.jpg", "out.webp", "out.gif"] {
            let bytes = make(
                &dir,
                output,
                serde_json::json!({
                    "mode": "edit",
                    "input": "in.png",
                    "operations": [
                        { "op": "resize", "width": 200 },
                        { "op": "crop", "x": 0, "y": 0, "width": 200, "height": 60 },
                        { "op": "rotate", "degrees": 90 },
                    ],
                }),
            )
            .unwrap();
            let picture = decode(&bytes);
            assert_eq!((picture.width(), picture.height()), (60, 200), "{output}");
        }
        let format = image::guess_format(
            &make(
                &dir,
                "x.webp",
                serde_json::json!({"mode": "edit", "input": "in.png"}),
            )
            .unwrap(),
        )
        .unwrap();
        assert_eq!(format, ImageFormat::WebP);
    }

    #[test]
    fn rotate_and_flip_move_pixels_where_expected() {
        let dir = tempfile::tempdir().unwrap();
        write_png(dir.path(), "in.png", &sample(40, 20));
        let out = |ops: serde_json::Value| {
            decode(
                &make(
                    &dir,
                    "o.png",
                    serde_json::json!({"mode": "edit", "input": "in.png", "operations": ops}),
                )
                .unwrap(),
            )
            .into_rgba8()
        };
        // Clockwise 90°: the top-left pixel goes to the top-right corner.
        let rotated = out(serde_json::json!([{ "op": "rotate", "degrees": 90 }]));
        assert_eq!(rotated.dimensions(), (20, 40));
        assert_eq!(rotated.get_pixel(19, 0).0, [0, 255, 0, 255]);
        let flipped = out(serde_json::json!([{ "op": "flip", "direction": "horizontal" }]));
        assert_eq!(flipped.get_pixel(39, 0).0, [0, 255, 0, 255]);
        assert_eq!(flipped.get_pixel(1, 10).0, [0, 0, 255, 255]);
        let back = out(
            serde_json::json!([{ "op": "rotate", "degrees": -90 }, { "op": "rotate", "degrees": 90 }]),
        );
        assert_eq!(back.get_pixel(0, 0).0, [0, 255, 0, 255]);
    }

    #[test]
    fn resize_fits_behave_as_documented() {
        let dir = tempfile::tempdir().unwrap();
        write_png(dir.path(), "in.png", &sample(400, 200));
        let size = |fit: &str| {
            let bytes = make(
                &dir,
                "o.png",
                serde_json::json!({"mode": "edit", "input": "in.png",
                    "operations": [{ "op": "resize", "width": 100, "height": 100, "fit": fit, "background": "#00ff00" }]}),
            )
            .unwrap();
            decode(&bytes).into_rgba8()
        };
        assert_eq!(size("contain").dimensions(), (100, 50));
        assert_eq!(size("fill").dimensions(), (100, 100));
        let cover = size("cover");
        assert_eq!(cover.dimensions(), (100, 100));
        // Cover keeps the centre: red on the left, blue on the right.
        assert_eq!(cover.get_pixel(5, 50).0, [255, 0, 0, 255]);
        assert_eq!(cover.get_pixel(95, 50).0, [0, 0, 255, 255]);
        let exact = size("exact");
        assert_eq!(exact.dimensions(), (100, 100));
        assert_eq!(
            exact.get_pixel(50, 2).0,
            [0, 255, 0, 255],
            "letterbox colour"
        );
    }

    #[test]
    fn colour_operations_change_pixels_and_keep_alpha() {
        let dir = tempfile::tempdir().unwrap();
        let picture = RgbaImage::from_pixel(10, 10, Rgba([200, 100, 50, 128]));
        write_png(dir.path(), "in.png", &picture);
        let run = |op: serde_json::Value| {
            decode(
                &make(
                    &dir,
                    "o.png",
                    serde_json::json!({"mode": "edit", "input": "in.png", "operations": [op]}),
                )
                .unwrap(),
            )
            .into_rgba8()
            .get_pixel(5, 5)
            .0
        };
        let grey = run(serde_json::json!({ "op": "grayscale" }));
        assert!(grey[0] == grey[1] && grey[1] == grey[2], "{grey:?}");
        assert_eq!(grey[3], 128);
        let bright = run(serde_json::json!({ "op": "brighten", "amount": 20 }));
        assert_eq!(bright, [251, 151, 101, 128]);
        let flat = run(serde_json::json!({ "op": "contrast", "amount": -100 }));
        assert_eq!(flat[..3], [128, 128, 128]);
        assert_eq!(flat[3], 128);
        let blurred = run(serde_json::json!({ "op": "blur", "sigma": 2 }));
        // A flat picture stays flat, give or take the premultiply rounding.
        assert_eq!(blurred[3], 128);
        for (got, want) in blurred.iter().zip([200u8, 100, 50]) {
            assert!(got.abs_diff(want) <= 1, "{blurred:?}");
        }
    }

    #[test]
    fn thumbnail_shrinks_but_never_enlarges_and_pad_centres() {
        let dir = tempfile::tempdir().unwrap();
        write_png(dir.path(), "in.png", &sample(400, 200));
        let run = |ops: serde_json::Value| {
            decode(
                &make(
                    &dir,
                    "o.png",
                    serde_json::json!({"mode": "edit", "input": "in.png", "operations": ops}),
                )
                .unwrap(),
            )
            .into_rgba8()
        };
        assert_eq!(
            run(serde_json::json!([{ "op": "thumbnail", "max": 100 }])).dimensions(),
            (100, 50)
        );
        assert_eq!(
            run(serde_json::json!([{ "op": "thumbnail", "max": 1000 }])).dimensions(),
            (400, 200)
        );
        let padded = run(
            serde_json::json!([{ "op": "canvas", "width": 500, "height": 300, "color": "#000" }]),
        );
        assert_eq!(padded.dimensions(), (500, 300));
        assert_eq!(padded.get_pixel(10, 10).0, [0, 0, 0, 255]);
        assert_eq!(
            padded.get_pixel(50, 50).0,
            [0, 255, 0, 255],
            "picture origin at (50, 50)"
        );
    }

    #[test]
    fn grid_places_cells_with_gap_margin_and_background() {
        let dir = tempfile::tempdir().unwrap();
        write_png(
            dir.path(),
            "red.png",
            &RgbaImage::from_pixel(50, 50, Rgba([255, 0, 0, 255])),
        );
        write_png(
            dir.path(),
            "blue.png",
            &RgbaImage::from_pixel(80, 40, Rgba([0, 0, 255, 255])),
        );
        let bytes = make(
            &dir,
            "grid.png",
            serde_json::json!({
                "mode": "grid",
                "inputs": ["red.png", "blue.png", "red.png"],
                "columns": 2,
                "cell": { "width": 40, "height": 40 },
                "gap": 10,
                "margin": 5,
                "background": "#ffffff",
            }),
        )
        .unwrap();
        let grid = decode(&bytes).into_rgba8();
        assert_eq!(
            grid.dimensions(),
            (5 + 40 + 10 + 40 + 5, 5 + 40 + 10 + 40 + 5)
        );
        assert_eq!(grid.get_pixel(25, 25).0, [255, 0, 0, 255]);
        assert_eq!(grid.get_pixel(50, 25).0, [255, 255, 255, 255], "gap");
        // The 80×40 blue picture is contained as 40×20, centred vertically.
        assert_eq!(grid.get_pixel(75, 25).0, [0, 0, 255, 255]);
        assert_eq!(grid.get_pixel(75, 8).0, [255, 255, 255, 255]);
        assert_eq!(grid.get_pixel(25, 75).0, [255, 0, 0, 255]);
        assert_eq!(
            grid.get_pixel(75, 75).0,
            [255, 255, 255, 255],
            "empty last cell"
        );
    }

    #[test]
    fn exif_orientation_is_applied_on_load() {
        let dir = tempfile::tempdir().unwrap();
        // A 40×20 JPEG whose EXIF says "rotate 90° clockwise to display".
        let picture = DynamicImage::ImageRgba8(sample(40, 20)).into_rgb8();
        let exif: Vec<u8> = [
            b"MM\0\x2a\0\0\0\x08".as_slice(),
            &[0, 1],                         // one IFD entry
            &[0x01, 0x12, 0, 3, 0, 0, 0, 1], // Orientation, SHORT, count 1
            &[0, 6, 0, 0],                   // value 6 = rotate 90° clockwise
            &[0, 0, 0, 0],                   // no next IFD
        ]
        .concat();
        let mut bytes = Vec::new();
        let mut encoder = JpegEncoder::new_with_quality(&mut bytes, 95);
        encoder.set_exif_metadata(exif).unwrap();
        encoder
            .write_image(picture.as_raw(), 40, 20, ExtendedColorType::Rgb8)
            .unwrap();
        std::fs::write(dir.path().join("photo.jpg"), &bytes).unwrap();
        let out = decode(
            &make(
                &dir,
                "o.png",
                serde_json::json!({"mode": "edit", "input": "photo.jpg"}),
            )
            .unwrap(),
        );
        assert_eq!((out.width(), out.height()), (20, 40));
    }

    #[test]
    fn corrupt_and_truncated_inputs_fail_cleanly() {
        let dir = tempfile::tempdir().unwrap();
        let mut png = Vec::new();
        sample(64, 64)
            .write_to(&mut Cursor::new(&mut png), ImageFormat::Png)
            .unwrap();
        let mut jpeg = Vec::new();
        DynamicImage::ImageRgba8(sample(64, 64))
            .into_rgb8()
            .write_to(&mut Cursor::new(&mut jpeg), ImageFormat::Jpeg)
            .unwrap();
        let mut garbled = png.clone();
        for byte in garbled.iter_mut().skip(40).step_by(7) {
            *byte ^= 0x5a;
        }
        let cases: Vec<(&str, Vec<u8>)> = vec![
            ("trunc.png", png[..png.len() / 2].to_vec()),
            ("trunc.jpg", jpeg[..jpeg.len() / 3].to_vec()),
            ("garbled.png", garbled),
            ("text.png", b"hello, not a picture".to_vec()),
            ("empty.png", Vec::new()),
            ("header-only.png", png[..8].to_vec()),
        ];
        for (name, bytes) in cases {
            std::fs::write(dir.path().join(name), bytes).unwrap();
            let error = make(
                &dir,
                "o.png",
                serde_json::json!({"mode": "edit", "input": name}),
            )
            .unwrap_err();
            assert!(
                matches!(error, ArtifactError::Spec { .. }),
                "{name}: {error}"
            );
            assert!(error.to_string().contains(name), "{name}: {error}");
        }
    }

    #[test]
    fn oversized_dimensions_are_refused_before_decoding() {
        let dir = tempfile::tempdir().unwrap();
        // A valid PNG header claiming 20000×20000 pixels, with no pixel data.
        let mut png = Vec::new();
        let mut encoder = png_header(20_000, 20_000);
        png.append(&mut encoder);
        std::fs::write(dir.path().join("huge.png"), &png).unwrap();
        let error = make(
            &dir,
            "o.png",
            serde_json::json!({"mode": "edit", "input": "huge.png"}),
        )
        .unwrap_err();
        assert!(matches!(error, ArtifactError::Limit { .. }), "{error}");
        // Within the side cap but over the pixel cap.
        let mut wide = png_header(16_000, 16_000);
        wide.extend_from_slice(&0u32.to_be_bytes());
        wide.extend_from_slice(b"IDAT");
        wide.extend_from_slice(&crc32(b"IDAT").to_be_bytes());
        std::fs::write(dir.path().join("wide.png"), wide).unwrap();
        let error = make(&dir, "o.png", serde_json::json!({"input": "wide.png"})).unwrap_err();
        assert!(matches!(error, ArtifactError::Limit { .. }), "{error}");
    }

    /// PNG signature plus an IHDR chunk (RGBA, 8-bit) with a correct CRC.
    fn png_header(width: u32, height: u32) -> Vec<u8> {
        let mut ihdr = b"IHDR".to_vec();
        ihdr.extend_from_slice(&width.to_be_bytes());
        ihdr.extend_from_slice(&height.to_be_bytes());
        ihdr.extend_from_slice(&[8, 6, 0, 0, 0]);
        let mut out = b"\x89PNG\r\n\x1a\n".to_vec();
        out.extend_from_slice(&13u32.to_be_bytes());
        out.extend_from_slice(&ihdr);
        out.extend_from_slice(&crc32(&ihdr).to_be_bytes());
        out
    }

    fn crc32(bytes: &[u8]) -> u32 {
        let mut crc = !0u32;
        for &byte in bytes {
            crc ^= u32::from(byte);
            for _ in 0..8 {
                crc = if crc & 1 == 1 {
                    (crc >> 1) ^ 0xEDB8_8320
                } else {
                    crc >> 1
                };
            }
        }
        !crc
    }

    #[test]
    fn bad_specs_name_the_field() {
        let dir = tempfile::tempdir().unwrap();
        write_png(dir.path(), "in.png", &sample(40, 20));
        let error = |spec: serde_json::Value, output: &str| {
            make(&dir, output, spec).unwrap_err().to_string()
        };
        let edit = |ops: serde_json::Value| serde_json::json!({"mode": "edit", "input": "in.png", "operations": ops});
        assert!(
            error(
                edit(
                    serde_json::json!([{ "op": "crop", "x": 30, "y": 0, "width": 20, "height": 5 }])
                ),
                "o.png"
            )
            .contains("operations[0]")
        );
        assert!(
            error(
                edit(serde_json::json!([{ "op": "rotate", "degrees": 45 }])),
                "o.png"
            )
            .contains("operations[0].degrees")
        );
        assert!(
            error(edit(serde_json::json!([{ "op": "resize" }])), "o.png").contains("operations[0]")
        );
        assert!(
            error(
                edit(serde_json::json!([{ "op": "blur", "sigma": 0 }])),
                "o.png"
            )
            .contains("sigma")
        );
        assert!(
            error(
                edit(serde_json::json!([{ "op": "pad", "width": 10, "height": 10 }])),
                "o.png"
            )
            .contains("smaller")
        );
        assert!(error(edit(serde_json::json!([{ "op": "pad", "width": 50, "height": 50, "color": "red\"/><script>" }])), "o.png").contains("not a colour"));
        assert!(
            error(
                edit(serde_json::json!([{ "op": "resize", "width": 100000 }])),
                "o.png"
            )
            .contains("limit")
        );
        assert!(
            error(edit(serde_json::json!([{ "op": "sharpen" }])), "o.png")
                .contains("operations[0]")
        );
        assert!(
            error(
                serde_json::json!({"mode": "edit", "input": "in.png", "quality": 80}),
                "o.png"
            )
            .contains("quality")
        );
        assert!(
            error(
                serde_json::json!({"mode": "edit", "input": "in.png", "colour": 1}),
                "o.png"
            )
            .contains("colour")
        );
        assert!(
            error(
                serde_json::json!({"mode": "edit", "input": "../in.png"}),
                "o.png"
            )
            .contains("..")
        );
        assert!(error(serde_json::json!({"mode": "grid", "inputs": [], "columns": 1, "cell": {"width": 1, "height": 1}}), "o.png").contains("inputs"));
        assert!(error(serde_json::json!({"mode": "grid", "inputs": ["in.png"], "columns": 1, "cell": {"width": 100000, "height": 100000}}), "o.png").contains("limit"));
        let typo = error(
            edit(serde_json::json!([{ "op": "crop", "x": 0, "y": 0, "width": 5, "hieght": 5 }])),
            "o.png",
        );
        assert!(
            typo.contains("operations[0]") && typo.contains("hieght"),
            "{typo}"
        );
        let wrong_type = error(
            edit(serde_json::json!([{ "op": "grayscale" }, { "op": "thumbnail", "max": "big" }])),
            "o.png",
        );
        assert!(wrong_type.contains("operations[1]"), "{wrong_type}");
        assert!(error(serde_json::json!({"operations": []}), "o.png").contains("`input`"));
        assert!(
            error(
                serde_json::json!({"input": "in.png", "columns": 2}),
                "o.png"
            )
            .contains("`columns`")
        );
        assert!(
            error(
                serde_json::json!({"mode": "grid", "inputs": ["in.png"], "columns": 1}),
                "o.png"
            )
            .contains("`cell`")
        );
        assert!(error(serde_json::json!({"mode": "grid", "input": "in.png", "inputs": ["in.png"], "columns": 1, "cell": {"width": 1, "height": 1}}), "o.png").contains("`input`"));
        let quality = make(
            &dir,
            "o.jpg",
            serde_json::json!({"mode": "edit", "input": "in.png", "quality": 30}),
        )
        .unwrap();
        assert_eq!(decode(&quality).width(), 40);
    }

    #[test]
    fn colours_parse_in_every_documented_form() {
        assert_eq!(parse_color("c", "#fff").unwrap().0, [255, 255, 255, 255]);
        assert_eq!(parse_color("c", "#0f08").unwrap().0, [0, 255, 0, 136]);
        assert_eq!(parse_color("c", "#102030").unwrap().0, [16, 32, 48, 255]);
        assert_eq!(parse_color("c", "#10203040").unwrap().0, [16, 32, 48, 64]);
        assert_eq!(parse_color("c", " Transparent ").unwrap().0, [0, 0, 0, 0]);
        for bad in ["", "#", "#12", "#12345", "red", "#ggg", "#ffé", "fff"] {
            assert!(parse_color("c", bad).is_err(), "{bad}");
        }
    }
}
