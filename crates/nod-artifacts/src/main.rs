//! Command line of `nod-artifacts`. Output is JSON on stdout; errors are one
//! JSON object on stderr with exit code 2 (fix the spec) or 1 (failure).
//! One exception: hitting the memory or CPU-time limit (or overflowing the
//! stack inside a library) ends the process by signal or abort with no
//! JSON; callers read a non-zero exit without JSON as "input rejected".

use std::io::Write;
use std::process::ExitCode;

use nod_artifacts::error::ArtifactError;
use nod_artifacts::{inspect, limits, paths::Root, registry};

const USAGE: &str = "\
nod-artifacts — make artifact files from a JSON spec (Python stays the fallback)

USAGE:
  nod-artifacts kinds              list the kinds and their file extensions
  nod-artifacts schema KIND        print the JSON Schema of KIND's spec file
  nod-artifacts make SPEC.json     make the file SPEC.json describes
  nod-artifacts inspect FILE [--preview PAGES]
                                   report what FILE holds (pages, text, sheets,
                                   slides, size); --preview 1,3-4 renders those
                                   PDF pages as PNG under .nod/preview/

Paths in a spec are relative to the current folder and may not leave it.";

fn main() -> ExitCode {
    nod_artifacts::install_panic_hook();
    let outcome = nod_artifacts::guarded(|| {
        let args = std::env::args_os()
            .skip(1)
            .map(|arg| {
                arg.into_string().map_err(|raw| {
                    ArtifactError::spec(
                        "",
                        format!(
                            "argument `{}` is not valid UTF-8; rename the file",
                            raw.to_string_lossy()
                        ),
                    )
                })
            })
            .collect::<Result<Vec<String>, ArtifactError>>()?;
        run(&args)
    });
    match outcome {
        Ok(text) => {
            // A reader that closed stdout early (`| head`) is not an error
            // worth a panic; the work is done.
            let mut stdout = std::io::stdout().lock();
            let _ = writeln!(stdout, "{text}");
            ExitCode::SUCCESS
        }
        Err(error) => {
            let mut stderr = std::io::stderr().lock();
            let _ = writeln!(stderr, "{}", error.to_json());
            ExitCode::from(error.exit_code() as u8)
        }
    }
}

fn run(args: &[String]) -> Result<String, ArtifactError> {
    limits::apply()?;
    let to_json = |value: &dyn erased::Json| value.json();
    match args
        .iter()
        .map(String::as_str)
        .collect::<Vec<_>>()
        .as_slice()
    {
        ["kinds"] => Ok(to_json(&registry::list())),
        ["schema", kind] => registry::schema(kind)
            .map(|schema| serde_json::to_string_pretty(&schema).unwrap_or_default())
            .ok_or_else(|| {
                ArtifactError::spec(
                    "kind",
                    format!("unknown kind `{kind}`; run `nod-artifacts kinds`"),
                )
            }),
        ["make", spec] => {
            let root = Root::new(&std::env::current_dir()?)?;
            let made = nod_artifacts::make_from_file(spec, &root)?;
            Ok(to_json(&made))
        }
        ["inspect", file] => {
            let root = Root::new(&std::env::current_dir()?)?;
            Ok(to_json(&nod_artifacts::guarded(|| {
                inspect::inspect(file, &root, &[])
            })?))
        }
        ["inspect", file, "--preview", pages] => {
            let root = Root::new(&std::env::current_dir()?)?;
            let pages = inspect::parse_pages(pages)?;
            Ok(to_json(&nod_artifacts::guarded(|| {
                inspect::inspect(file, &root, &pages)
            })?))
        }
        ["help"] | ["--help"] | ["-h"] | [] => Ok(USAGE.to_string()),
        _ => Err(ArtifactError::spec(
            "",
            format!("unknown command\n\n{USAGE}"),
        )),
    }
}

mod erased {
    pub trait Json {
        fn json(&self) -> String;
    }
    impl<T: serde::Serialize> Json for T {
        fn json(&self) -> String {
            serde_json::to_string_pretty(self).unwrap_or_default()
        }
    }
}
