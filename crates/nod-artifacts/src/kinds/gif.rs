//! `gif`: an animated GIF from a list of pictures in the working folder.
//!
//! Frames are decoded one at a time (through the `image` kind's guarded
//! decoder), fitted to one canvas size, reduced to 256 colours with the gif
//! crate's NeuQuant quantizer and written straight away, so memory holds one
//! frame, not the whole animation.

use schemars::JsonSchema;
use serde::Deserialize;

use crate::error::{ArtifactError, Result};
use crate::kind::{Ctx, Kind, Produced};
use crate::kinds::image::{
    CellFit, GIF_QUANTIZE_SPEED, check_output_size, fit_into, gif_size, load_input, parse_color,
};

/// Most frames in one animation.
pub const MAX_FRAMES: usize = 500;
/// Widest or tallest animation, in pixels.
pub const MAX_GIF_SIDE: u32 = 4_096;
/// Most pixels across all frames together (width × height × frames).
pub const MAX_TOTAL_PIXELS: u64 = 100_000_000;
/// Frame delay used when the spec gives none, in milliseconds.
pub const DEFAULT_DELAY_MS: u32 = 100;
/// Shortest delay: browsers slow anything shorter down to 100 ms.
pub const MIN_DELAY_MS: u32 = 20;
/// Longest delay the format can store (65535 hundredths of a second).
pub const MAX_DELAY_MS: u32 = 655_350;
/// Most plays of a finite loop (the format stores repeats as 16 bits).
pub const MAX_PLAYS: u32 = 65_536;

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Spec {
    /// The frames in order, e.g. `[{"path": "f1.png"}, {"path": "f2.png", "delay_ms": 500}]`.
    /// Each is a PNG, JPEG, WebP or GIF picture in the working folder. 1 to 500.
    pub frames: Vec<FrameSpec>,
    /// How long each frame shows, in milliseconds, unless the frame sets its
    /// own (default 100, i.e. 10 frames per second; 20 to 655350). Stored
    /// in hundredths of a second, so it is rounded to 10 ms.
    #[serde(default)]
    pub delay_ms: Option<u32>,
    /// `"forever"` (default) to loop endlessly, or a number: how many times
    /// the animation plays in total (1 plays it once and stops).
    #[serde(default, rename = "loop")]
    pub repeat: Option<Loop>,
    /// Canvas width in pixels (at most 4096). Without `width` and `height`
    /// the first frame's size is used; with one of them the other follows
    /// the first frame's aspect ratio.
    #[serde(default)]
    pub width: Option<u32>,
    /// Canvas height in pixels (at most 4096).
    #[serde(default)]
    pub height: Option<u32>,
    /// How a frame of another size fills the canvas: `contain` (default;
    /// whole frame visible, centred, `background` around it), `cover`
    /// (canvas filled, overflow cropped from the centre) or `fill`
    /// (stretched).
    #[serde(default)]
    pub fit: CellFit,
    /// Colour around frames fitted with `contain`: `#rrggbb`, `white`,
    /// `black` or `transparent` (default `transparent`). GIF has one-bit
    /// transparency: a pixel is either fully transparent or opaque.
    #[serde(default)]
    pub background: Option<String>,
}

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct FrameSpec {
    /// The picture for this frame, relative to the working folder.
    pub path: String,
    /// How long this frame shows, in milliseconds (overrides the top-level
    /// `delay_ms`; 20 to 655350).
    #[serde(default)]
    pub delay_ms: Option<u32>,
}

/// `"forever"` or a number of plays.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(untagged)]
pub enum Loop {
    /// Loop endlessly.
    Forever(Forever),
    /// Play this many times in total, at least 1.
    Plays(u32),
}

/// The word `forever`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum Forever {
    Forever,
}

pub struct Gif;

impl Kind for Gif {
    const NAME: &'static str = "gif";
    const SUMMARY: &'static str = "An animated GIF from pictures in the working folder, with per-frame delays, looping and a common frame size.";
    const EXTENSIONS: &'static [&'static str] = &["gif"];
    type Spec = Spec;

    fn make(spec: Spec, ctx: &Ctx<'_>) -> Result<Produced> {
        Ok(Produced::Bytes(render(spec, ctx)?))
    }
}

/// Hundredths of a second for a delay in milliseconds.
fn centiseconds(field: &str, ms: u32) -> Result<u16> {
    if !(MIN_DELAY_MS..=MAX_DELAY_MS).contains(&ms) {
        return Err(ArtifactError::spec(
            field,
            format!("must be {MIN_DELAY_MS} to {MAX_DELAY_MS} milliseconds"),
        ));
    }
    u16::try_from((ms + 5) / 10).map_err(|_| ArtifactError::spec(field, "is too long"))
}

fn repeat(spec: Option<Loop>) -> Result<gif::Repeat> {
    match spec {
        None | Some(Loop::Forever(Forever::Forever)) => Ok(gif::Repeat::Infinite),
        Some(Loop::Plays(plays)) if (1..=MAX_PLAYS).contains(&plays) => {
            // The format stores repeats after the first play.
            u16::try_from(plays - 1)
                .map(gif::Repeat::Finite)
                .map_err(|_| ArtifactError::spec("loop", "is too large"))
        }
        Some(Loop::Plays(_)) => Err(ArtifactError::spec(
            "loop",
            format!("must be \"forever\" or 1 to {MAX_PLAYS} plays"),
        )),
    }
}

/// The canvas size from the spec and the first frame's size.
fn canvas_size(spec: &Spec, first: (u32, u32)) -> Result<(u32, u32)> {
    let (fw, fh) = (f64::from(first.0), f64::from(first.1));
    let follow = |value: u32, ratio: f64| (f64::from(value) * ratio).round().max(1.0);
    let (width, height) = match (spec.width, spec.height) {
        (Some(0), _) => return Err(ArtifactError::spec("width", "must be at least 1")),
        (_, Some(0)) => return Err(ArtifactError::spec("height", "must be at least 1")),
        (Some(w), Some(h)) => (f64::from(w), f64::from(h)),
        (Some(w), None) => (f64::from(w), follow(w, fh / fw)),
        (None, Some(h)) => (follow(h, fw / fh), f64::from(h)),
        (None, None) => (fw, fh),
    };
    let side = f64::from(MAX_GIF_SIDE);
    if width > side || height > side {
        return Err(ArtifactError::limit(format!(
            "the animation would be {width}×{height} pixels; at most {MAX_GIF_SIDE} a side (set `width`/`height` to scale it down)"
        )));
    }
    // Both are whole numbers in 1..=MAX_GIF_SIDE here.
    Ok((width as u32, height as u32))
}

fn render(spec: Spec, ctx: &Ctx<'_>) -> Result<Vec<u8>> {
    if spec.frames.is_empty() {
        return Err(ArtifactError::spec("frames", "needs at least one frame"));
    }
    if spec.frames.len() > MAX_FRAMES {
        return Err(ArtifactError::limit(format!(
            "{} frames; the limit is {MAX_FRAMES}",
            spec.frames.len()
        )));
    }
    let default_delay = centiseconds("delay_ms", spec.delay_ms.unwrap_or(DEFAULT_DELAY_MS))?;
    let delays = spec
        .frames
        .iter()
        .enumerate()
        .map(|(index, frame)| match frame.delay_ms {
            Some(ms) => centiseconds(&format!("frames[{index}].delay_ms"), ms),
            None => Ok(default_delay),
        })
        .collect::<Result<Vec<u16>>>()?;
    let repeat = repeat(spec.repeat)?;
    let background = match spec.background.as_deref() {
        Some(raw) => parse_color("background", raw)?,
        None => image::Rgba([0, 0, 0, 0]),
    };

    let mut frames = spec.frames.iter().enumerate();
    let Some((_, first_spec)) = frames.next() else {
        return Err(ArtifactError::spec("frames", "needs at least one frame"));
    };
    let first = load_input(ctx, "frames[0].path", &first_spec.path)?;
    let (width, height) = canvas_size(&spec, first.dimensions())?;
    check_output_size(width, height, "width")?;
    let total = u64::from(width) * u64::from(height) * spec.frames.len() as u64;
    if total > MAX_TOTAL_PIXELS {
        return Err(ArtifactError::limit(format!(
            "{} frames of {width}×{height} are {total} pixels; the limit is {MAX_TOTAL_PIXELS} (use fewer frames or a smaller size)",
            spec.frames.len()
        )));
    }
    let (gif_width, gif_height) = gif_size(width, height)?;

    let failed = |error: gif::EncodingError| ArtifactError::failed(format!("gif: {error}"));
    let mut out = Vec::new();
    let mut encoder = gif::Encoder::new(&mut out, gif_width, gif_height, &[]).map_err(failed)?;
    encoder.set_repeat(repeat).map_err(failed)?;
    let mut write = |picture: image::RgbaImage, delay: u16| -> Result<()> {
        let fitted = if picture.dimensions() == (width, height) {
            picture
        } else {
            fit_into(&picture, width, height, spec.fit, background)?
        };
        let mut pixels = fitted.into_raw();
        let mut frame =
            gif::Frame::from_rgba_speed(gif_width, gif_height, &mut pixels, GIF_QUANTIZE_SPEED);
        frame.delay = delay;
        // Every frame covers the whole canvas; clearing keeps the previous
        // frame from showing through transparent pixels.
        frame.dispose = gif::DisposalMethod::Background;
        encoder.write_frame(&frame).map_err(failed)
    };
    write(first, delays.first().copied().unwrap_or(default_delay))?;
    for (index, frame) in frames {
        let picture = load_input(ctx, &format!("frames[{index}].path"), &frame.path)?;
        write(picture, delays.get(index).copied().unwrap_or(default_delay))?;
    }
    drop(write);
    encoder.into_inner().map_err(failed)?;
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::paths::Root;
    use image::{Rgba, RgbaImage};

    fn make(dir: &tempfile::TempDir, spec: serde_json::Value) -> Result<Vec<u8>> {
        let root = Root::new(dir.path()).unwrap();
        let output = dir.path().join("out.gif");
        let spec: Spec = crate::kind::parse_spec(spec)?;
        match Gif::make(
            spec,
            &Ctx {
                root: &root,
                output: &output,
                extension: "gif",
            },
        )? {
            Produced::Bytes(bytes) => Ok(bytes),
            Produced::TempFile(_) => panic!("unexpected temp file"),
        }
    }

    fn solid(dir: &tempfile::TempDir, name: &str, w: u32, h: u32, color: [u8; 4]) {
        RgbaImage::from_pixel(w, h, Rgba(color))
            .save(dir.path().join(name))
            .unwrap();
    }

    struct Decoded {
        size: (u16, u16),
        repeat: gif::Repeat,
        /// (delay in hundredths, width, height, RGBA buffer) per frame.
        frames: Vec<(u16, u16, u16, Vec<u8>)>,
    }

    fn decode(bytes: &[u8]) -> Decoded {
        let mut options = gif::DecodeOptions::new();
        options.set_color_output(gif::ColorOutput::RGBA);
        let mut decoder = options.read_info(bytes).unwrap();
        let mut frames = Vec::new();
        while let Some(frame) = decoder.read_next_frame().unwrap() {
            frames.push((
                frame.delay,
                frame.width,
                frame.height,
                frame.buffer.to_vec(),
            ));
        }
        Decoded {
            size: (decoder.width(), decoder.height()),
            repeat: decoder.repeat(),
            frames,
        }
    }

    fn pixel(buffer: &[u8], width: u16, x: usize, y: usize) -> [u8; 4] {
        let at = (y * usize::from(width) + x) * 4;
        [buffer[at], buffer[at + 1], buffer[at + 2], buffer[at + 3]]
    }

    fn close(a: [u8; 4], b: [u8; 4]) -> bool {
        a.iter().zip(b).all(|(x, y)| x.abs_diff(y) <= 8)
    }

    #[test]
    fn frames_delays_and_infinite_loop_read_back() {
        let dir = tempfile::tempdir().unwrap();
        solid(&dir, "red.png", 40, 30, [255, 0, 0, 255]);
        solid(&dir, "green.png", 40, 30, [0, 255, 0, 255]);
        solid(&dir, "blue.png", 40, 30, [0, 0, 255, 255]);
        let bytes = make(
            &dir,
            serde_json::json!({
                "frames": [
                    { "path": "red.png" },
                    { "path": "green.png", "delay_ms": 500 },
                    { "path": "blue.png" },
                ],
                "delay_ms": 200,
            }),
        )
        .unwrap();
        let gif = decode(&bytes);
        assert_eq!(gif.size, (40, 30));
        assert_eq!(gif.repeat, gif::Repeat::Infinite);
        let delays: Vec<u16> = gif.frames.iter().map(|f| f.0).collect();
        assert_eq!(delays, [20, 50, 20]);
        let colours = [[255, 0, 0, 255], [0, 255, 0, 255], [0, 0, 255, 255]];
        for (frame, colour) in gif.frames.iter().zip(colours) {
            assert_eq!((frame.1, frame.2), (40, 30));
            let got = pixel(&frame.3, frame.1, 20, 15);
            assert!(close(got, colour), "{got:?} vs {colour:?}");
        }
    }

    #[test]
    fn finite_loop_and_default_delay() {
        let dir = tempfile::tempdir().unwrap();
        solid(&dir, "a.png", 10, 10, [0, 0, 0, 255]);
        let once = decode(
            &make(
                &dir,
                serde_json::json!({ "frames": [{ "path": "a.png" }], "loop": 1 }),
            )
            .unwrap(),
        );
        assert_eq!(once.repeat, gif::Repeat::Finite(0));
        assert_eq!(once.frames[0].0, 10, "default 100 ms");
        let thrice = decode(
            &make(
                &dir,
                serde_json::json!({ "frames": [{ "path": "a.png" }, { "path": "a.png" }], "loop": 3 }),
            )
            .unwrap(),
        );
        assert_eq!(thrice.repeat, gif::Repeat::Finite(2));
        assert_eq!(thrice.frames.len(), 2);
        let forever = decode(
            &make(
                &dir,
                serde_json::json!({ "frames": [{ "path": "a.png" }], "loop": "forever" }),
            )
            .unwrap(),
        );
        assert_eq!(forever.repeat, gif::Repeat::Infinite);
    }

    #[test]
    fn frames_of_other_sizes_are_fitted_to_the_canvas() {
        let dir = tempfile::tempdir().unwrap();
        solid(&dir, "wide.png", 80, 40, [255, 0, 0, 255]);
        solid(&dir, "tall.png", 20, 40, [0, 0, 255, 255]);
        let gif = decode(
            &make(
                &dir,
                serde_json::json!({
                    "frames": [{ "path": "wide.png" }, { "path": "tall.png" }],
                    "width": 40,
                    "background": "#ffffff",
                }),
            )
            .unwrap(),
        );
        // Height follows the first frame's 2:1 aspect ratio.
        assert_eq!(gif.size, (40, 20));
        let tall = &gif.frames[1];
        assert_eq!((tall.1, tall.2), (40, 20));
        // The 20×40 frame is contained as 10×20, centred, white around it.
        assert!(close(pixel(&tall.3, 40, 20, 10), [0, 0, 255, 255]));
        assert!(close(pixel(&tall.3, 40, 2, 10), [255, 255, 255, 255]));
        let covered = decode(
            &make(
                &dir,
                serde_json::json!({
                    "frames": [{ "path": "wide.png" }, { "path": "tall.png" }],
                    "fit": "cover",
                }),
            )
            .unwrap(),
        );
        assert!(close(
            pixel(&covered.frames[1].3, 80, 2, 20),
            [0, 0, 255, 255]
        ));
    }

    #[test]
    fn transparent_padding_stays_transparent() {
        let dir = tempfile::tempdir().unwrap();
        solid(&dir, "a.png", 20, 20, [255, 0, 0, 255]);
        let gif = decode(
            &make(
                &dir,
                serde_json::json!({ "frames": [{ "path": "a.png" }], "width": 40, "height": 20 }),
            )
            .unwrap(),
        );
        assert_eq!(pixel(&gif.frames[0].3, 40, 2, 10)[3], 0);
        assert!(close(pixel(&gif.frames[0].3, 40, 20, 10), [255, 0, 0, 255]));
    }

    #[test]
    fn bad_specs_and_bad_frames_are_refused_cleanly() {
        let dir = tempfile::tempdir().unwrap();
        solid(&dir, "a.png", 10, 10, [0, 0, 0, 255]);
        std::fs::write(dir.path().join("broken.png"), b"\x89PNG\r\n\x1a\n\0\0").unwrap();
        let error = |spec: serde_json::Value| make(&dir, spec).unwrap_err().to_string();
        assert!(error(serde_json::json!({ "frames": [] })).contains("frames"));
        let broken =
            error(serde_json::json!({ "frames": [{ "path": "a.png" }, { "path": "broken.png" }] }));
        assert!(
            broken.contains("frames[1].path") && broken.contains("broken.png"),
            "{broken}"
        );
        assert!(
            error(serde_json::json!({ "frames": [{ "path": "missing.png" }] }))
                .contains("missing.png")
        );
        assert!(
            error(serde_json::json!({ "frames": [{ "path": "a.png", "delay_ms": 5 }] }))
                .contains("frames[0].delay_ms")
        );
        assert!(
            error(serde_json::json!({ "frames": [{ "path": "a.png" }], "delay_ms": 10_000_000 }))
                .contains("delay_ms")
        );
        assert!(
            error(serde_json::json!({ "frames": [{ "path": "a.png" }], "loop": 0 }))
                .contains("loop")
        );
        assert!(
            error(serde_json::json!({ "frames": [{ "path": "a.png" }], "loop": "sometimes" }))
                .contains("loop")
        );
        assert!(
            error(serde_json::json!({ "frames": [{ "path": "a.png" }], "width": 5000 }))
                .contains("limit")
        );
        assert!(
            error(serde_json::json!({ "frames": [{ "path": "a.png" }], "width": 0 }))
                .contains("width")
        );
        assert!(
            error(serde_json::json!({ "frames": [{ "path": "a.png", "dur": 1 }] })).contains("dur")
        );
        let many: Vec<_> = (0..=MAX_FRAMES)
            .map(|_| serde_json::json!({ "path": "a.png" }))
            .collect();
        assert!(error(serde_json::json!({ "frames": many })).contains("limit"));
        let heavy: Vec<_> = (0..100)
            .map(|_| serde_json::json!({ "path": "a.png" }))
            .collect();
        assert!(
            error(serde_json::json!({ "frames": heavy, "width": 4000, "height": 4000 }))
                .contains("pixels")
        );
    }
}
