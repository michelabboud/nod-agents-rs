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

#[cfg(windows)]
fn job_limits(
    memory_mb: u64,
    seconds: u64,
) -> Result<windows_sys::Win32::System::JobObjects::JOBOBJECT_EXTENDED_LIMIT_INFORMATION> {
    use windows_sys::Win32::System::JobObjects::*;
    const TICKS_PER_SECOND: i64 = 10_000_000;
    let bytes = memory_mb.min(CEILING_MEMORY_MB) * 1024 * 1024;
    Ok(JOBOBJECT_EXTENDED_LIMIT_INFORMATION {
        BasicLimitInformation: JOBOBJECT_BASIC_LIMIT_INFORMATION {
            LimitFlags: JOB_OBJECT_LIMIT_PROCESS_MEMORY | JOB_OBJECT_LIMIT_PROCESS_TIME,
            PerProcessUserTimeLimit: seconds.min(CEILING_CPU_SECONDS) as i64 * TICKS_PER_SECOND,
            ..Default::default()
        },
        ProcessMemoryLimit: usize::try_from(bytes)
            .map_err(|_| ArtifactError::failed("Memory limit exceeds platform capacity"))?,
        ..Default::default()
    })
}

#[cfg(all(test, windows))]
#[test]
fn windows_caps_use_bytes_and_user_time_ticks() {
    let limits = job_limits(128, 2).unwrap();
    assert_eq!(limits.ProcessMemoryLimit, 128 * 1024 * 1024);
    assert_eq!(
        limits.BasicLimitInformation.PerProcessUserTimeLimit,
        20_000_000
    );
}

#[cfg(windows)]
pub fn apply() -> Result<()> {
    use std::os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle};
    use windows_sys::Win32::System::{JobObjects::*, Threading::GetCurrentProcess};
    let limits = job_limits(
        env_number("NOD_ARTIFACTS_MAX_MEMORY_MB", DEFAULT_MAX_MEMORY_MB),
        env_number("NOD_ARTIFACTS_MAX_CPU_SECONDS", DEFAULT_MAX_CPU_SECONDS),
    )?;
    let failed = || {
        ArtifactError::failed(format!(
            "Cannot apply artifact job limits: {}",
            std::io::Error::last_os_error()
        ))
    };
    // SAFETY: null name and attributes create a private, unnamed job.
    let raw = unsafe { CreateJobObjectW(std::ptr::null(), std::ptr::null()) };
    if raw.is_null() {
        return Err(failed());
    }
    // SAFETY: the fresh job handle has exactly one owner. Closing the handle
    // after assignment leaves the job in force until the process exits.
    let job = unsafe { OwnedHandle::from_raw_handle(raw) };
    // SAFETY: the initialized struct matches the requested information class
    // and lives through the call. Only this process joins the job.
    unsafe {
        if SetInformationJobObject(
            job.as_raw_handle(),
            JobObjectExtendedLimitInformation,
            std::ptr::from_ref(&limits).cast(),
            std::mem::size_of_val(&limits) as u32,
        ) == 0
            || AssignProcessToJobObject(job.as_raw_handle(), GetCurrentProcess()) == 0
        {
            return Err(failed());
        }
    }
    Ok(())
}

#[cfg(not(any(unix, windows)))]
pub fn apply() -> Result<()> {
    Err(ArtifactError::failed(
        "Process limits are unavailable on this platform",
    ))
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
