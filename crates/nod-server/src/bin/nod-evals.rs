//! `nod-evals` — recorded-harness CLI (desktop/packaging/evals
//! row E7, plan `/tmp/nod-gap4-desktop-plan.md`).
//!
//! Recorded surface ONLY:
//! - `nod-evals run <dir>` — replay every scenario in a
//!   directory, print per-scenario `PASS`/`FAIL` lines to
//!   stderr and the JSON suite report to stdout; exit
//!   `EXIT_PASS` (0) /
//!   `EXIT_FAIL` (1) / `EXIT_ERROR` (2, load/parse/usage).
//! - `nod-evals report <report.json> [--out <file.html>]` —
//!   render a saved suite report as one self-contained HTML
//!   file (inline SVG bars, no external resources).
//! - `nod-evals markdown <report.json>` — CI-summary markdown.
//!
//! Live-tier commands (upstream E2–E6: doctor/models/refs/
//! compare/gate/merge/runs/tiers/judge/…) are refused by name
//! via `evals::refused_live_command` and never stub-run: this
//! binary links the recorded harness, which by construction
//! cannot construct a provider client. Recorded output never
//! implies a live result (docs/evals.md hard rule).
//!
//! The server binary (`src/main.rs`) is untouched; cargo
//! auto-discovers this file as the `nod-evals` bin target.

use std::path::Path;
use std::process::ExitCode;

use nod_server::evals::{
    EXIT_ERROR, SuiteReport, exit_code, load_and_run_suite, refused_live_command,
    render_report_html, render_report_markdown, suite_report_json,
};

const USAGE: &str = "usage: nod-evals run <dir> | nod-evals report <report.json> [--out <file>] \
    | nod-evals markdown <report.json>";

fn main() -> ExitCode {
    match run() {
        Ok(code) => ExitCode::from(code.clamp(0, 255) as u8),
        Err(message) => {
            eprintln!("nod-evals: {message}");
            ExitCode::from(EXIT_ERROR.clamp(0, 255) as u8)
        }
    }
}

fn run() -> Result<i32, String> {
    let args: Vec<String> = std::env::args().collect();
    let Some(command) = args.get(1).map(String::as_str) else {
        return Err(USAGE.to_string());
    };
    if let Some(refusal) = refused_live_command(command) {
        return Err(refusal);
    }
    match command {
        "run" => run_suite(args.get(2).ok_or(USAGE.to_string())?),
        "report" => report_html(&args),
        "markdown" => {
            let report = load_report(args.get(2).ok_or(USAGE.to_string())?)?;
            println!("{}", render_report_markdown(&report));
            Ok(nod_server::evals::EXIT_PASS)
        }
        _ => Err(format!("unknown command '{command}'\n{USAGE}")),
    }
}

fn run_suite(dir: &str) -> Result<i32, String> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|error| format!("could not start runtime: {error}"))?;
    let report = runtime
        .block_on(load_and_run_suite(Path::new(dir)))
        .map_err(|error| error.to_string())?;
    // Per-scenario lines go to stderr so stdout stays pure JSON
    // that `report`/`markdown` can consume directly.
    for result in &report.results {
        eprintln!(
            "{} {}",
            if result.passed { "PASS" } else { "FAIL" },
            result.id
        );
    }
    let json = suite_report_json(&report).map_err(|error| error.to_string())?;
    println!("{json}");
    Ok(exit_code(&report))
}

fn load_report(path: &str) -> Result<SuiteReport, String> {
    let raw = std::fs::read_to_string(path)
        .map_err(|error| format!("could not read report {path}: {error}"))?;
    serde_json::from_str(&raw).map_err(|error| format!("could not parse report {path}: {error}"))
}

fn report_html(args: &[String]) -> Result<i32, String> {
    let report = load_report(args.get(2).ok_or(USAGE.to_string())?)?;
    let html = render_report_html(&report);
    if let Some(position) = args.iter().position(|arg| arg == "--out") {
        let out = args
            .get(position + 1)
            .ok_or("--out needs a file path".to_string())?;
        std::fs::write(out, &html)
            .map_err(|error| format!("could not write report {out}: {error}"))?;
    } else {
        println!("{html}");
    }
    Ok(nod_server::evals::EXIT_PASS)
}
