//! Resource limits the tool sets on its own process before it reads a spec
//! or an input file. Parsers of untrusted files (PDF, spreadsheets, images,
//! archives) have had crash and exhaustion advisories; a limit turns a hostile
//! file into the failure of one short-lived process. The output-size limit
//! ends as the usual JSON error; the memory and CPU limits end the process by
//! abort or signal, with no JSON (the skill text tells the agent so).

use crate::error::{ArtifactError, Result};

/// Largest spec file accepted.
pub const MAX_SPEC_BYTES: u64 = 8 * 1024 * 1024;
/// Largest single input file (an image to embed, a file to inspect).
pub const MAX_INPUT_BYTES: u64 = 200 * 1024 * 1024;
/// Default address-space cap in MiB; `NOD_ARTIFACTS_MAX_MEMORY_MB` overrides it.
pub const DEFAULT_MAX_MEMORY_MB: u64 = 4096;
/// Default CPU-time cap in seconds; `NOD_ARTIFACTS_MAX_CPU_SECONDS` overrides it.
pub const DEFAULT_MAX_CPU_SECONDS: u64 = 300;
/// Largest file the process may write, in MiB.
pub const MAX_OUTPUT_MB: u64 = 1024;
/// Highest values the environment may set: the variables tune the caps,
/// they cannot switch them off (and the product cannot overflow).
pub const CEILING_MEMORY_MB: u64 = 16 * 1024;
pub const CEILING_CPU_SECONDS: u64 = 3600;

fn env_number(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|value| value.trim().parse::<u64>().ok())
        .filter(|value| *value > 0)
        .unwrap_or(default)
}

/// Applies the memory, CPU and output-size caps to this process. A cap the
/// process already has below ours is kept (never raised).
#[cfg(unix)]
pub fn apply() -> Result<()> {
    let memory = env_number("NOD_ARTIFACTS_MAX_MEMORY_MB", DEFAULT_MAX_MEMORY_MB)
        .min(CEILING_MEMORY_MB)
        * 1024
        * 1024;
    let cpu = env_number("NOD_ARTIFACTS_MAX_CPU_SECONDS", DEFAULT_MAX_CPU_SECONDS)
        .min(CEILING_CPU_SECONDS);
    set(libc::RLIMIT_AS, memory)?;
    set(libc::RLIMIT_CPU, cpu)?;
    // Past the size cap the kernel sends SIGXFSZ, which kills the process
    // mid-write and leaves the temporary file behind. Ignored, the write
    // fails with EFBIG instead: the temporary file is removed and the agent
    // gets the usual JSON limit error.
    // SAFETY: setting a signal's disposition to SIG_IGN has no handler to
    // run and no memory to share; it is async-signal-safe by definition.
    unsafe { libc::signal(libc::SIGXFSZ, libc::SIG_IGN) };
    set(libc::RLIMIT_FSIZE, MAX_OUTPUT_MB * 1024 * 1024)?;
    Ok(())
}

#[cfg(not(unix))]
pub fn apply() -> Result<()> {
    Ok(())
}

#[cfg(all(target_os = "linux", target_env = "gnu"))]
type Resource = libc::__rlimit_resource_t;
#[cfg(all(unix, not(all(target_os = "linux", target_env = "gnu"))))]
type Resource = libc::c_int;

#[cfg(unix)]
fn set(resource: Resource, wanted: u64) -> Result<()> {
    let mut current = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: `current` is a valid, writable rlimit struct for the call.
    if unsafe { libc::getrlimit(resource, &mut current) } != 0 {
        return Err(ArtifactError::failed(format!(
            "getrlimit failed: {}",
            std::io::Error::last_os_error()
        )));
    }
    let wanted = wanted as libc::rlim_t;
    let soft = current.rlim_cur.min(wanted);
    let hard = current.rlim_max.min(wanted.max(soft));
    let limit = libc::rlimit {
        rlim_cur: soft,
        rlim_max: hard,
    };
    // SAFETY: `limit` is a valid rlimit struct; lowering limits needs no privilege.
    if unsafe { libc::setrlimit(resource, &limit) } != 0 {
        return Err(ArtifactError::failed(format!(
            "setrlimit failed: {}",
            std::io::Error::last_os_error()
        )));
    }
    Ok(())
}

/// Refuses a file larger than `max` bytes before it is read.
pub fn check_size(path: &std::path::Path, max: u64, label: &str) -> Result<()> {
    let size = std::fs::metadata(path)?.len();
    if size > max {
        return Err(ArtifactError::limit(format!(
            "{label} is {size} bytes; the limit is {max}"
        )));
    }
    Ok(())
}
