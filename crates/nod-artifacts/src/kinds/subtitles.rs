//! `subtitles`: SubRip (.srt) or WebVTT (.vtt) captions from timed cues.

use schemars::JsonSchema;
use serde::Deserialize;

use crate::error::{ArtifactError, Result};
use crate::kind::{Ctx, Kind, Produced};

/// Most cues accepted in one file.
pub const MAX_CUES: usize = 20_000;

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Spec {
    /// The captions, in any order; they are written sorted by start time.
    pub cues: Vec<Cue>,
}

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Cue {
    /// Start time in seconds from the beginning of the media.
    pub start: f64,
    /// End time in seconds; must be after `start`.
    pub end: f64,
    /// Caption text; line breaks are kept.
    pub text: String,
}

pub struct Subtitles;

impl Kind for Subtitles {
    const NAME: &'static str = "subtitles";
    const SUMMARY: &'static str = "Captions as SubRip (.srt) or WebVTT (.vtt) from timed cues.";
    const EXTENSIONS: &'static [&'static str] = &["srt", "vtt"];
    type Spec = Spec;

    fn make(spec: Spec, ctx: &Ctx<'_>) -> Result<Produced> {
        Ok(Produced::Bytes(
            render(spec, ctx.extension == "vtt")?.into_bytes(),
        ))
    }
}

fn render(mut spec: Spec, vtt: bool) -> Result<String> {
    if spec.cues.is_empty() {
        return Err(ArtifactError::spec("cues", "needs at least one cue"));
    }
    if spec.cues.len() > MAX_CUES {
        return Err(ArtifactError::limit(format!("more than {MAX_CUES} cues")));
    }
    for (index, cue) in spec.cues.iter().enumerate() {
        let valid = cue.start.is_finite() && cue.end.is_finite() && cue.start >= 0.0;
        if !valid || cue.end <= cue.start {
            return Err(ArtifactError::spec(
                format!("cues[{index}]"),
                "start must be 0 or more and end must be after start",
            ));
        }
        if milliseconds(cue.end) <= milliseconds(cue.start) {
            return Err(ArtifactError::spec(
                format!("cues[{index}].end"),
                "end must follow start after rounding to milliseconds",
            ));
        }
        if cue.text.trim().is_empty() {
            return Err(ArtifactError::spec(
                format!("cues[{index}].text"),
                "is empty",
            ));
        }
    }
    spec.cues.sort_by(|a, b| a.start.total_cmp(&b.start));
    let mut out = String::new();
    if vtt {
        out.push_str("WEBVTT\n\n");
    }
    for (index, cue) in spec.cues.iter().enumerate() {
        // A blank line ends a cue, and `-->` starts a timing line: neither may
        // appear inside the text. A lone CR is a line break in both formats,
        // so it is one here too. WebVTT cue text is markup: `<` opens a tag
        // and `&` a character reference, so text is escaped to stay text.
        let text = cue
            .text
            .replace("\r\n", "\n")
            .replace('\r', "\n")
            .lines()
            .filter(|line| !line.trim().is_empty())
            .map(|line| line.replace("-->", "->"))
            .map(|line| if vtt { escape_vtt(&line) } else { line })
            .collect::<Vec<_>>()
            .join("\n");
        if !vtt {
            out.push_str(&format!("{}\n", index + 1));
        }
        out.push_str(&format!(
            "{} --> {}\n{}\n\n",
            timestamp(cue.start, vtt),
            timestamp(cue.end, vtt),
            text
        ));
    }
    Ok(out)
}

/// Escapes WebVTT cue text: `&`, `<` and `>` as character references.
fn escape_vtt(line: &str) -> String {
    line.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

fn milliseconds(seconds: f64) -> u64 {
    (seconds * 1000.0).round() as u64
}

fn timestamp(seconds: f64, vtt: bool) -> String {
    let millis = milliseconds(seconds);
    let (h, m, s, ms) = (
        millis / 3_600_000,
        millis / 60_000 % 60,
        millis / 1000 % 60,
        millis % 1000,
    );
    let separator = if vtt { '.' } else { ',' };
    format!("{h:02}:{m:02}:{s:02}{separator}{ms:03}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn webvtt_text_stays_text_and_a_lone_cr_cannot_end_a_cue() {
        let spec = || -> Spec {
            serde_json::from_value(serde_json::json!({
                "cues": [{ "start": 0.0, "end": 1.0, "text": "I <3 you & x < y\r\rafter" }]
            }))
            .unwrap()
        };
        let vtt = render(spec(), true).unwrap();
        assert!(
            vtt.contains("\nI &lt;3 you &amp; x &lt; y\nafter\n\n"),
            "{vtt}"
        );
        let srt = render(spec(), false).unwrap();
        assert!(srt.contains("\nI <3 you & x < y\nafter\n\n"), "{srt}");
    }

    fn spec(cues: serde_json::Value) -> Spec {
        crate::kind::parse_spec(serde_json::json!({ "cues": cues })).unwrap()
    }

    #[test]
    fn writes_srt_and_vtt_sorted_with_formatted_times() {
        let cues = serde_json::json!([
            { "start": 3661.5, "end": 3663.25, "text": "second" },
            { "start": 0.0, "end": 1.0, "text": "first\n\nline" },
        ]);
        let srt = render(spec(cues.clone()), false).unwrap();
        assert!(
            srt.starts_with("1\n00:00:00,000 --> 00:00:01,000\nfirst\nline\n\n2\n01:01:01,500")
        );
        let vtt = render(spec(cues), true).unwrap();
        assert!(vtt.starts_with("WEBVTT\n\n00:00:00.000 --> 00:00:01.000\n"));
    }

    #[test]
    fn rejects_bad_timing_and_empty_text() {
        let bad = render(
            spec(serde_json::json!([{ "start": 2, "end": 1, "text": "x" }])),
            false,
        );
        assert!(bad.unwrap_err().to_string().contains("cues[0]"));
        let empty = render(
            spec(serde_json::json!([{ "start": 0, "end": 1, "text": " " }])),
            false,
        );
        assert!(empty.unwrap_err().to_string().contains("cues[0].text"));
        assert!(render(spec(serde_json::json!([])), false).is_err());
    }

    #[test]
    fn rejects_cues_collapsing_at_output_precision() {
        for vtt in [false, true] {
            let error = render(
                spec(serde_json::json!([
                    { "start": 3, "end": 4, "text": "valid" },
                    { "start": 1.0001, "end": 1.0004, "text": "too short" },
                ])),
                vtt,
            )
            .unwrap_err();
            assert_eq!(error.to_json()["field"], "cues[1].end");

            let valid = render(
                spec(serde_json::json!([
                    { "start": 1.0004, "end": 1.0006, "text": "one output millisecond" },
                ])),
                vtt,
            )
            .unwrap();
            let separator = if vtt { '.' } else { ',' };
            assert!(valid.contains(&format!(
                "00:00:01{separator}000 --> 00:00:01{separator}001"
            )));
        }
    }

    #[test]
    fn caption_text_cannot_inject_a_timing_line() {
        let out = render(
            spec(serde_json::json!([{ "start": 0, "end": 1, "text": "a --> b" }])),
            false,
        )
        .unwrap();
        assert_eq!(out.matches("-->").count(), 1);
    }
}
