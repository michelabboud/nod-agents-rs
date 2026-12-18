//! End-to-end checks of the `nod-artifacts` binary: exit codes, JSON on
//! stdout and stderr, and the path rules, as the agent experiences them.

use std::process::{Command, Output};

fn run(dir: &std::path::Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_nod-artifacts"))
        .args(args)
        .current_dir(dir)
        .output()
        .unwrap()
}

fn json(bytes: &[u8]) -> serde_json::Value {
    serde_json::from_slice(bytes).unwrap_or_else(|_| panic!("{}", String::from_utf8_lossy(bytes)))
}

#[test]
fn make_writes_the_file_and_reports_it() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("spec.json"),
        r#"{"kind":"subtitles","output":"out/captions.vtt","cues":[{"start":0,"end":1.5,"text":"Hello"}]}"#,
    )
    .unwrap();
    let out = run(dir.path(), &["make", "spec.json"]);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let report = json(&out.stdout);
    assert_eq!(report["ok"], true);
    assert_eq!(report["output"], "out/captions.vtt");
    let text = std::fs::read_to_string(dir.path().join("out/captions.vtt")).unwrap();
    assert!(text.starts_with("WEBVTT"));
}

#[test]
fn a_bad_field_exits_2_with_its_path() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("spec.json"),
        r#"{"kind":"subtitles","output":"c.srt","cues":[{"start":0,"end":1,"txt":"x"}]}"#,
    )
    .unwrap();
    let out = run(dir.path(), &["make", "spec.json"]);
    assert_eq!(out.status.code(), Some(2));
    let error = json(&out.stderr);
    assert_eq!(error["error"], "spec");
    assert_eq!(error["field"], "cues[0].txt");
}

#[test]
fn outputs_outside_the_folder_and_over_the_spec_are_refused() {
    let dir = tempfile::tempdir().unwrap();
    for (output, file) in [
        ("../c.srt", "a.json"),
        ("/tmp/c.srt", "b.json"),
        ("s.srt", "s.srt"),
    ] {
        std::fs::write(
            dir.path().join(file),
            format!(r#"{{"kind":"subtitles","output":"{output}","cues":[{{"start":0,"end":1,"text":"x"}}]}}"#),
        )
        .unwrap();
        let out = run(dir.path(), &["make", file]);
        assert_eq!(out.status.code(), Some(2), "{output}");
        assert_eq!(json(&out.stderr)["error"], "path", "{output}");
    }
}

#[test]
fn kinds_and_schema_are_listed() {
    let dir = tempfile::tempdir().unwrap();
    let kinds = json(&run(dir.path(), &["kinds"]).stdout);
    assert!(
        kinds
            .as_array()
            .unwrap()
            .iter()
            .any(|k| k["kind"] == "subtitles")
    );
    let schema = json(&run(dir.path(), &["schema", "subtitles"]).stdout);
    assert_eq!(schema["properties"]["kind"]["const"], "subtitles");
    assert_eq!(run(dir.path(), &["schema", "nope"]).status.code(), Some(2));
}

#[test]
fn inspect_reports_a_file_and_refuses_one_outside_the_folder() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("data.csv"), "a,b\n1,2\n").unwrap();
    let out = run(dir.path(), &["inspect", "data.csv"]);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let report = json(&out.stdout);
    assert_eq!(report["rows"], 2);
    assert_eq!(report["type"], "csv");

    let out = run(dir.path(), &["inspect", "../etc/passwd"]);
    assert_eq!(out.status.code(), Some(2));
    assert_eq!(json(&out.stderr)["error"], "path");

    let out = run(dir.path(), &["inspect", "data.csv", "--preview", "0"]);
    assert_eq!(out.status.code(), Some(2));
}

#[test]
fn hostile_files_end_in_json_never_a_signal() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("bad.xlsx"), b"PK\x03\x04garbage").unwrap();
    std::fs::write(
        dir.path().join("flood.csv"),
        format!("\"{}", "x".repeat(2_000_000)),
    )
    .unwrap();
    for (file, expected) in [("bad.xlsx", Some(1)), ("flood.csv", Some(0))] {
        let out = run(dir.path(), &["inspect", file]);
        assert_eq!(out.status.code(), expected, "{file}: {out:?}");
        let report = if expected == Some(0) {
            &out.stdout
        } else {
            &out.stderr
        };
        let value = json(report);
        assert!(report.len() < 4_000, "{file}: {} bytes", report.len());
        assert!(value.is_object());
    }
}

#[cfg(unix)]
#[test]
fn a_non_utf8_argument_is_a_json_error() {
    use std::os::unix::ffi::OsStrExt;
    let dir = tempfile::tempdir().unwrap();
    let out = Command::new(env!("CARGO_BIN_EXE_nod-artifacts"))
        .arg("inspect")
        .arg(std::ffi::OsStr::from_bytes(b"bad\xff.csv"))
        .current_dir(dir.path())
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(2));
    assert_eq!(json(&out.stderr)["error"], "spec");
}

/// An output past the file-size cap must end as the JSON limit error with
/// the temporary file removed, not as a SIGXFSZ death that leaves it behind.
#[cfg(target_os = "linux")]
#[test]
fn an_output_past_the_size_cap_is_a_limit_error_and_leaves_no_temp_file() {
    use std::os::unix::process::CommandExt;
    let dir = tempfile::tempdir().unwrap();
    let rows: Vec<String> = (0..2000)
        .map(|i| format!(r#"["row {i}","{}"]"#, "x".repeat(40)))
        .collect();
    std::fs::write(
        dir.path().join("spec.json"),
        format!(
            r#"{{"kind":"csv","output":"big.csv","rows":[{}]}}"#,
            rows.join(",")
        ),
    )
    .unwrap();
    let mut command = Command::new(env!("CARGO_BIN_EXE_nod-artifacts"));
    command.args(["make", "spec.json"]).current_dir(dir.path());
    // SAFETY: only setrlimit runs between fork and exec; it is
    // async-signal-safe and touches no memory shared with the parent.
    unsafe {
        command.pre_exec(|| {
            let cap = libc::rlimit {
                rlim_cur: 16 * 1024,
                rlim_max: 16 * 1024,
            };
            if libc::setrlimit(libc::RLIMIT_FSIZE, &cap) == 0 {
                Ok(())
            } else {
                Err(std::io::Error::last_os_error())
            }
        });
    }
    let out = command.output().unwrap();
    let output = format!("{out:?}");
    assert_eq!(out.status.code(), Some(2), "{output}");
    assert_eq!(json(&out.stderr)["error"], "limit", "{output}");
    let left: Vec<_> = std::fs::read_dir(dir.path())
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|name| name != "spec.json")
        .collect();
    assert!(left.is_empty(), "left behind: {left:?}");
}
