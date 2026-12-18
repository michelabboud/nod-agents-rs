//! Platform shell services (desktop gap-4): tray (D7),
//! login-item + keep-awake (D7), OS notifications (D6),
//! second-instance lock + IPC file (D15), and open-with-default
//! application spawning (D12).
//!
//! Ports are pinned to upstream `desktop/main/{login-item,
//! system-awake,notifications}.mjs` and `main.mjs` tray handling
//! in the local `~/projects/nod` checkout. Pure string/path
//! builders are unit-tested; the live OS calls (tray icon,
//! D-Bus notification, autostart write, inhibitor spawn) are
//! manual-smoke surfaces named in `main.rs` — every failure is
//! returned to the caller for display, never swallowed as
//! success.

use std::fs::OpenOptions;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};

use fs2::FileExt as _;

// ---------------------------------------------------------------------
// Notifications (desktop D6). `notify-rust` 4.19.0 was already
// transitive via gpui_platform_linux in Cargo.lock; this is its
// promotion to a direct desktop dependency (plan D6). Click
// activation is not wired: GPUI window activation from a
// notification action callback needs a platform round-trip the
// plan names as "where the platform supports it" — manual-smoke
// remainder, not faked here.
// ---------------------------------------------------------------------

/// Shows one desktop notification. Errors (no D-Bus session,
/// daemon refused) become the returned string for the caller to
/// record; a failed notification must never break the chat.
pub fn show_notification(summary: &str, body: &str) -> Result<(), String> {
    let mut notification = notify_rust::Notification::new();
    notification.appname("Nod");
    notification.summary(summary);
    notification.body(body);
    notification
        .show()
        .map(|_handle| ())
        .map_err(|error| format!("notification unavailable: {error}"))
}

// ---------------------------------------------------------------------
// Login item (desktop D7), ported from `login-item.mjs`:
// Linux autostart `.desktop` file (the upstream-identical pure-fs
// path, Flatpak/RPM gate included), macOS LaunchAgent plist,
// Windows HKCU Run key via `reg.exe`. No extra crate.
// ---------------------------------------------------------------------

/// Upstream `autostartEntry` (background variant by default):
/// desktop-entry content for the login item.
pub fn autostart_entry(exec_name: &str, flatpak: bool, background: bool) -> String {
    let exec = if flatpak {
        "flatpak run io.n8n.Nod".to_string()
    } else {
        exec_name.to_string()
    };
    let mut entry = format!(
        "[Desktop Entry]\nType=Application\nName=Nod\nExec={exec}{}\n",
        if background { " --background" } else { "" }
    );
    if flatpak {
        entry.push_str("X-Flatpak=io.n8n.Nod\n");
    }
    entry
}

/// Upstream `autostartPath`: flatpak installs read
/// `HOST_XDG_CONFIG_HOME`, everyone else `XDG_CONFIG_HOME`,
/// falling back to `~/.config`; the entry lives in `autostart/`
/// under the upstream desktop id.
pub fn autostart_path(
    xdg_config_home: Option<&str>,
    host_xdg_config_home: Option<&str>,
    home: Option<&str>,
    flatpak_id: Option<&str>,
) -> PathBuf {
    let chosen = if flatpak_id.is_some() {
        host_xdg_config_home.or(xdg_config_home)
    } else {
        xdg_config_home
    };
    let root = chosen
        .filter(|value| !value.trim().is_empty())
        .map(PathBuf::from)
        .or_else(|| {
            home.filter(|value| !value.trim().is_empty())
                .map(|h| PathBuf::from(h).join(".config"))
        })
        .unwrap_or_else(|| PathBuf::from(".config"));
    root.join("autostart").join("io.n8n.Nod.desktop")
}

/// Upstream `opensAtLogin` (Linux branch): the file must match
/// either the background or the plain entry byte-for-byte.
pub fn opens_at_login_linux(path: &Path, exec_name: &str, flatpak: bool) -> bool {
    match std::fs::read_to_string(path) {
        Ok(content) => {
            content == autostart_entry(exec_name, flatpak, true)
                || content == autostart_entry(exec_name, flatpak, false)
        }
        Err(_) => false,
    }
}

/// Upstream `setOpenAtLogin` (Linux branch), including its gate:
/// enabling outside Flatpak requires the RPM package
/// (`NOD_PACKAGE=rpm`), because a bare binary path is not a
/// stable login command. Disabling always removes the file.
pub fn set_open_at_login_linux(
    path: &Path,
    open: bool,
    exec_name: &str,
    flatpak: bool,
    rpm_package: bool,
) -> Result<(), String> {
    if !open {
        return match std::fs::remove_file(path) {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(format!("could not remove {}: {error}", path.display())),
        };
    }
    if !flatpak && !rpm_package {
        return Err("Open at login needs the Flatpak or the RPM package.".to_string());
    }
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)
            .map_err(|error| format!("could not create {}: {error}", parent.display()))?;
    }
    std::fs::write(path, autostart_entry(exec_name, flatpak, true))
        .map_err(|error| format!("could not write {}: {error}", path.display()))
}

/// LaunchAgent plist for macOS login item (desktop D7). The
/// upstream Electron `setLoginItemSettings` has no plist-file
/// equivalent here; a per-user LaunchAgent is the fs-native
/// spelling of the same registration.
pub fn launch_agent_plist(exec_path: &str, label: &str) -> String {
    format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
         <!DOCTYPE plist PUBLIC \"-//Apple//DTD PLIST 1.0//EN\" \
         \"http://www.apple.com/DTDs/PropertyList-1.0.dtd\">\n\
         <plist version=\"1.0\">\n<dict>\n\
         <key>Label</key><string>{label}</string>\n\
         <key>ProgramArguments</key>\n<array>\n\
         <string>{exec_path}</string>\n<string>--background</string>\n</array>\n\
         <key>RunAtLoad</key><true/>\n</dict>\n</plist>\n"
    )
}

/// Per-user LaunchAgent path for the desktop app label.
pub fn launch_agent_path(home: &str, label: &str) -> PathBuf {
    PathBuf::from(home)
        .join("Library")
        .join("LaunchAgents")
        .join(format!("{label}.plist"))
}

pub fn set_open_at_login_macos(path: &Path, open: bool, exec_path: &Path) -> Result<(), String> {
    if !open {
        return match std::fs::remove_file(path) {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(format!("could not remove {}: {error}", path.display())),
        };
    }
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)
            .map_err(|error| format!("could not create {}: {error}", parent.display()))?;
    }
    let plist = launch_agent_plist(&exec_path.display().to_string(), "io.n8n.Nod");
    std::fs::write(path, plist)
        .map_err(|error| format!("could not write {}: {error}", path.display()))
}

/// HKCU Run-key command value for the Windows login item:
/// the quoted executable plus upstream's `--background` switch.
pub fn windows_run_command(exec_path: &str) -> String {
    format!("\"{exec_path}\" --background")
}

/// Windows login item via `reg.exe` (desktop D7): set/delete
/// `HKCU\Software\Microsoft\Windows\CurrentVersion\Run\Nod`.
/// Compiled only on Windows; other platforms get the typed
/// unsupported error from the dispatcher below.
#[cfg(target_os = "windows")]
pub fn set_open_at_login_windows(open: bool, exec_path: &Path) -> Result<(), String> {
    let key = r"HKCU\Software\Microsoft\Windows\CurrentVersion\Run";
    let mut command = Command::new("reg");
    command
        .arg(if open { "add" } else { "delete" })
        .arg(key)
        .args(["/v", "Nod"]);
    if open {
        command
            .arg("/t")
            .arg("REG_SZ")
            .arg("/d")
            .arg(windows_run_command(&exec_path.display().to_string()))
            .arg("/f");
    } else {
        command.arg("/f");
    }
    let output = command
        .output()
        .map_err(|error| format!("could not run reg.exe: {error}"))?;
    if output.status.success() {
        Ok(())
    } else {
        Err(format!(
            "reg.exe exited ({}): {}",
            output.status,
            String::from_utf8_lossy(&output.stderr).trim()
        ))
    }
}

fn env_non_blank(name: &str) -> Option<String> {
    std::env::var(name)
        .ok()
        .filter(|value| !value.trim().is_empty())
}

/// Applies the launch-at-login preference on the current OS.
/// `exec_path` is the running desktop binary (the login command
/// must name it, or the packaged id on Flatpak).
pub fn set_open_at_login(open: bool, exec_path: &Path) -> Result<(), String> {
    let exec_name = exec_path
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_else(|| "nod-desktop".to_string());
    #[cfg(target_os = "linux")]
    {
        let flatpak_id = env_non_blank("FLATPAK_ID");
        let path = autostart_path(
            env_non_blank("XDG_CONFIG_HOME").as_deref(),
            env_non_blank("HOST_XDG_CONFIG_HOME").as_deref(),
            env_non_blank("HOME").as_deref(),
            flatpak_id.as_deref(),
        );
        set_open_at_login_linux(
            &path,
            open,
            &exec_name,
            flatpak_id.is_some(),
            env_non_blank("NOD_PACKAGE").as_deref() == Some("rpm"),
        )
    }
    #[cfg(target_os = "macos")]
    {
        let home = env_non_blank("HOME").ok_or("HOME is not set".to_string())?;
        let path = launch_agent_path(&home, "io.n8n.Nod");
        set_open_at_login_macos(&path, open, exec_path)
    }
    #[cfg(target_os = "windows")]
    {
        set_open_at_login_windows(open, exec_path)
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos", target_os = "windows")))]
    {
        let _ = (open, exec_path);
        Err("Launch at login is not supported on this platform.".to_string())
    }
}

// ---------------------------------------------------------------------
// Keep-awake (desktop D7), ported from `system-awake.mjs` +
// Electron `powerSaveBlocker` usage in `main.mjs`: the hold is
// gated by the D11 `keepAwake` preference and engine-working
// signal in the caller, never held unconditionally here.
// Linux: `systemd-inhibit` wrapping `sleep infinity` (killed on
// release). macOS: `caffeinate` child (killed on release).
// Windows: the upstream PowerShell `PowerCreateRequest` helper,
// spawned with a stdin line protocol (`hold`/`release`).
// ---------------------------------------------------------------------

/// The inhibitor command for Unix keep-awake, as
/// `(program, args)` — pure so the exact invocation is tested
/// without spawning anything.
#[cfg(target_os = "linux")]
pub fn keep_awake_command() -> (&'static str, Vec<&'static str>) {
    (
        "systemd-inhibit",
        vec![
            "--what=idle:sleep",
            "--mode=block",
            "--who=nod-desktop",
            "--why=Nod is working on your request and schedules",
            "sleep",
            "infinity",
        ],
    )
}

#[cfg(target_os = "macos")]
pub fn keep_awake_command() -> (&'static str, Vec<&'static str>) {
    ("caffeinate", vec!["-i", "-s"])
}

/// Windows keep-awake helper script, ported from
/// `system-awake.mjs` (PowerCreateRequest/PowerSetRequest/
/// PowerClearRequest over stdin lines). Written to a temp file
/// and run with `powershell -File` on Windows only.
#[cfg(target_os = "windows")]
pub const WINDOWS_AWAKE_SCRIPT: &str = r#"
$ErrorActionPreference = 'Stop'
Add-Type -TypeDefinition @'
using System;
using System.Runtime.InteropServices;
public static class NodAwake {
  [StructLayout(LayoutKind.Sequential, CharSet = CharSet.Unicode)]
  public struct Reason { public uint Version; public uint Flags; public string Text; }
  [DllImport("kernel32.dll", SetLastError = true)] public static extern IntPtr PowerCreateRequest(ref Reason reason);
  [DllImport("kernel32.dll", SetLastError = true)] public static extern bool PowerSetRequest(IntPtr request, int type);
  [DllImport("kernel32.dll", SetLastError = true)] public static extern bool PowerClearRequest(IntPtr request, int type);
}
'@
$reason = New-Object NodAwake+Reason
$reason.Version = 0
$reason.Flags = 1
$reason.Text = 'Nod is keeping this computer awake for its work and schedules'
$request = [NodAwake]::PowerCreateRequest([ref]$reason)
if ($request -eq [IntPtr]::new(-1)) { throw "Windows refused a power request." }
while ($null -ne ($line = [Console]::In.ReadLine())) {
  if ($line -eq 'hold') { [void][NodAwake]::PowerSetRequest($request, 1) }
  else { [void][NodAwake]::PowerClearRequest($request, 1) }
}
"#;

/// Owner of one keep-awake hold. Dropping releases the hold
/// (child killed / helper stdin closed) on a best-effort basis;
/// explicit `set_hold(false)` is the deterministic path.
pub struct KeepAwake {
    held: bool,
    #[cfg(any(unix, target_os = "windows"))]
    child: Option<Child>,
    #[cfg(target_os = "windows")]
    stdin: Option<std::process::ChildStdin>,
}

impl Default for KeepAwake {
    fn default() -> Self {
        Self::new()
    }
}

impl KeepAwake {
    pub fn new() -> Self {
        Self {
            held: false,
            #[cfg(any(unix, target_os = "windows"))]
            child: None,
            #[cfg(target_os = "windows")]
            stdin: None,
        }
    }

    pub fn is_held(&self) -> bool {
        self.held
    }

    /// Holds or releases the system idle/sleep inhibition.
    /// Idempotent: holding when held (or releasing when not) is
    /// a no-op. Failures return the OS error text and leave the
    /// hold state unchanged, so the UI can show why the machine
    /// may still sleep.
    pub fn set_hold(&mut self, hold: bool) -> Result<(), String> {
        if hold == self.held {
            return Ok(());
        }
        if hold {
            self.acquire()?;
        } else {
            self.release();
        }
        self.held = hold;
        Ok(())
    }

    #[cfg(unix)]
    fn acquire(&mut self) -> Result<(), String> {
        let (program, args) = keep_awake_command();
        let child = Command::new(program)
            .args(&args)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .map_err(|error| format!("keep-awake unavailable ({program}): {error}"))?;
        self.child = Some(child);
        Ok(())
    }

    #[cfg(unix)]
    fn release(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }

    #[cfg(target_os = "windows")]
    fn acquire(&mut self) -> Result<(), String> {
        let script = std::env::temp_dir().join("nod-awake.ps1");
        std::fs::write(&script, WINDOWS_AWAKE_SCRIPT)
            .map_err(|error| format!("could not write keep-awake helper: {error}"))?;
        let system_root = env_non_blank("SYSTEMROOT").unwrap_or_else(|| r"C:\Windows".to_string());
        let powershell = PathBuf::from(system_root)
            .join("System32")
            .join("WindowsPowerShell")
            .join("v1.0")
            .join("powershell.exe");
        let mut child = Command::new(&powershell)
            .args([
                "-NoProfile",
                "-NonInteractive",
                "-ExecutionPolicy",
                "Bypass",
                "-File",
            ])
            .arg(&script)
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|error| format!("keep-awake unavailable (powershell): {error}"))?;
        if let Some(mut stdin) = child.stdin.take() {
            use std::io::Write as _;
            stdin
                .write_all(b"hold\n")
                .and_then(|()| stdin.flush())
                .map_err(|error| format!("keep-awake helper write failed: {error}"))?;
            self.stdin = Some(stdin);
        }
        self.child = Some(child);
        Ok(())
    }

    #[cfg(target_os = "windows")]
    fn release(&mut self) {
        if let Some(mut stdin) = self.stdin.take() {
            use std::io::Write as _;
            let _ = stdin.write_all(b"release\n");
            let _ = stdin.flush();
            // Dropping stdin ends the helper's read loop.
        }
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }

    #[cfg(not(any(unix, target_os = "windows")))]
    fn acquire(&mut self) -> Result<(), String> {
        Err("keep-awake is not supported on this platform.".to_string())
    }

    #[cfg(not(any(unix, target_os = "windows")))]
    fn release(&mut self) {}
}

impl Drop for KeepAwake {
    fn drop(&mut self) {
        if self.held {
            self.release();
        }
    }
}

// ---------------------------------------------------------------------
// Tray (desktop D7) via `tray-icon` 0.28.0 (plan-pinned; vetting
// gate at integration). Menu shape mirrors upstream
// `refreshTray` (`main.mjs:2904`): status/open, settings,
// feedback, update check, turn off. The update item reports
// unavailable honestly: auto-update is CLASSIFY-SEAM-EXTERNAL
// on D9 signed releases (plan D8) — no fake updater.
// ---------------------------------------------------------------------

/// Actions the tray menu can dispatch into the GPUI view.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TrayAction {
    Open,
    Settings,
    Feedback,
    CheckForUpdates,
    TurnOff,
}

/// Owner of the system-tray icon and its menu item ids.
/// Construction failures (no status area, no session bus) are
/// returned as text; the caller continues without a tray.
pub struct Tray {
    _icon: tray_icon::TrayIcon,
    open_id: tray_icon::menu::MenuId,
    settings_id: tray_icon::menu::MenuId,
    feedback_id: tray_icon::menu::MenuId,
    updates_id: tray_icon::menu::MenuId,
    turn_off_id: tray_icon::menu::MenuId,
}

impl Tray {
    pub fn new() -> Result<Self, String> {
        use tray_icon::menu::{Menu, MenuItem, PredefinedMenuItem};
        use tray_icon::{Icon, TrayIconBuilder};

        let menu = Menu::new();
        let open_item = MenuItem::new("Open Nod", true, None);
        let settings_item = MenuItem::new("Settings", true, None);
        let feedback_item = MenuItem::new("Report a bug", true, None);
        let updates_item = MenuItem::new("Check for updates", true, None);
        let turn_off_item = MenuItem::new("Turn Off", true, None);
        for item in [&open_item, &settings_item, &feedback_item, &updates_item] {
            menu.append(item)
                .map_err(|error| format!("tray menu unavailable: {error}"))?;
        }
        menu.append(&PredefinedMenuItem::separator())
            .map_err(|error| format!("tray menu unavailable: {error}"))?;
        menu.append(&turn_off_item)
            .map_err(|error| format!("tray menu unavailable: {error}"))?;
        let open_id = open_item.id().clone();
        let settings_id = settings_item.id().clone();
        let feedback_id = feedback_item.id().clone();
        let updates_id = updates_item.id().clone();
        let turn_off_id = turn_off_item.id().clone();

        // 16x16 solid placeholder glyph (RGBA). Packaging (D9)
        // supplies the real multi-size icon set; the tray must
        // still appear in unsigned dev builds.
        let mut pixels = vec![0u8; 16 * 16 * 4];
        for px in pixels.chunks_mut(4) {
            px[0] = 0x89;
            px[1] = 0xb4;
            px[2] = 0xfa;
            px[3] = 0xff;
        }
        let icon = Icon::from_rgba(pixels, 16, 16)
            .map_err(|error| format!("tray icon unavailable: {error}"))?;
        let tray_icon = TrayIconBuilder::new()
            .with_menu(Box::new(menu))
            .with_tooltip("Nod")
            .with_icon(icon)
            .build()
            .map_err(|error| format!("tray unavailable: {error}"))?;
        Ok(Self {
            _icon: tray_icon,
            open_id,
            settings_id,
            feedback_id,
            updates_id,
            turn_off_id,
        })
    }

    /// Non-blocking poll for one menu activation.
    pub fn poll(&self) -> Option<TrayAction> {
        let event = tray_icon::menu::MenuEvent::receiver().try_recv().ok()?;
        if event.id == self.open_id {
            Some(TrayAction::Open)
        } else if event.id == self.settings_id {
            Some(TrayAction::Settings)
        } else if event.id == self.feedback_id {
            Some(TrayAction::Feedback)
        } else if event.id == self.updates_id {
            Some(TrayAction::CheckForUpdates)
        } else if event.id == self.turn_off_id {
            Some(TrayAction::TurnOff)
        } else {
            None
        }
    }
}

// ---------------------------------------------------------------------
// Second instance + deeplink IPC (desktop D15), ported from
// `main.mjs` `requestSingleInstanceLock` + `second-instance`:
// an `fs2` exclusive flock on a profile-dir lockfile marks the
// primary; a second instance writes one small JSON request
// (`nod-instance-request.json`) and exits, and the primary's
// poll tick applies it (activate + navigate + focus anchor).
// OS protocol-handler registration rides D9 packaging (named
// in packaging/README.md), never faked in dev builds.
// ---------------------------------------------------------------------

/// Result of trying to become the primary instance.
pub enum InstanceAcquire {
    Primary(InstanceLock),
    Secondary,
}

/// Owner of the primary instance flock. The lock releases when
/// the file closes (process exit or drop).
pub struct InstanceLock {
    _file: std::fs::File,
}

/// IPC request file a secondary instance leaves for the primary.
pub fn instance_request_path(dir: &Path) -> PathBuf {
    dir.join("nod-instance-request.json")
}

/// Lockfile path inside the profile/config directory.
pub fn instance_lock_path(dir: &Path) -> PathBuf {
    dir.join("nod-desktop.lock")
}

/// Tries the non-blocking exclusive flock. `Secondary` means
/// another live primary holds it (the caller writes an IPC
/// request and exits, upstream-style).
pub fn try_acquire_instance(dir: &Path) -> Result<InstanceAcquire, String> {
    std::fs::create_dir_all(dir)
        .map_err(|error| format!("could not create {}: {error}", dir.display()))?;
    let file = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(instance_lock_path(dir))
        .map_err(|error| format!("could not open instance lock: {error}"))?;
    match file.try_lock_exclusive() {
        Ok(()) => Ok(InstanceAcquire::Primary(InstanceLock { _file: file })),
        Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
            Ok(InstanceAcquire::Secondary)
        }
        Err(error) => Err(format!("could not lock instance file: {error}")),
    }
}

/// Writes the secondary-instance request the primary polls:
/// `{path, quit, background}` plus the raw argv deeplink fields.
pub fn write_instance_request(
    dir: &Path,
    deeplink: Option<&str>,
    quit: bool,
    background: bool,
) -> Result<(), String> {
    use std::io::Write as _;
    let body = serde_json::json!({
        "path": deeplink,
        "quit": quit,
        "background": background,
    })
    .to_string();
    let path = instance_request_path(dir);
    let mut file = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(&path)
        .map_err(|error| {
            format!(
                "could not write instance request {}: {error}",
                path.display()
            )
        })?;
    file.write_all(body.as_bytes())
        .and_then(|()| file.write_all(b"\n"))
        .map_err(|error| {
            format!(
                "could not write instance request {}: {error}",
                path.display()
            )
        })
}

/// Takes (reads + removes) a pending instance request, if any.
/// Parse failures are consumed and reported as `None` here; the
/// caller logs them (a corrupt IPC file must never wedge the
/// poll loop, and must never be applied blindly).
pub fn take_instance_request(dir: &Path) -> Option<serde_json::Value> {
    let path = instance_request_path(dir);
    let raw = std::fs::read_to_string(&path).ok()?;
    let _ = std::fs::remove_file(&path);
    serde_json::from_str(&raw).ok()
}

/// Opens a staged file with the OS default application
/// (desktop D12 Open action). Spawn errors are returned for
/// display; the file itself is already on disk by then.
pub fn open_path(path: &Path) -> Result<(), String> {
    #[cfg(target_os = "linux")]
    let mut command = {
        let mut command = Command::new("xdg-open");
        command.arg(path);
        command
    };
    #[cfg(target_os = "macos")]
    let mut command = {
        let mut command = Command::new("open");
        command.arg(path);
        command
    };
    #[cfg(target_os = "windows")]
    let mut command = {
        let mut command = Command::new("cmd");
        command.args(["/C", "start", ""]);
        command.arg(path);
        command
    };
    #[cfg(any(target_os = "linux", target_os = "macos", target_os = "windows"))]
    {
        command
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .map(|_child| ())
            .map_err(|error| format!("could not open {}: {error}", path.display()))
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos", target_os = "windows")))]
    {
        let _ = path;
        Err("Opening files is not supported on this platform.".to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn autostart_entry_matches_upstream_shape() {
        assert_eq!(
            autostart_entry("nod", false, true),
            "[Desktop Entry]\nType=Application\nName=Nod\nExec=nod --background\n"
        );
        assert_eq!(
            autostart_entry("nod", false, false),
            "[Desktop Entry]\nType=Application\nName=Nod\nExec=nod\n"
        );
        let flatpak = autostart_entry("nod", true, true);
        assert!(
            flatpak.contains("Exec=flatpak run io.n8n.Nod --background"),
            "{flatpak}"
        );
        assert!(flatpak.contains("X-Flatpak=io.n8n.Nod"), "{flatpak}");
    }

    #[test]
    fn autostart_path_and_login_gate() {
        let dir = std::env::temp_dir().join(format!("nod-platform-test-{}", std::process::id()));
        let path = autostart_path(Some("/xdg"), Some("/host-xdg"), Some("/home/u"), None);
        assert_eq!(path, PathBuf::from("/xdg/autostart/io.n8n.Nod.desktop"));
        let flatpak_path = autostart_path(
            Some("/xdg"),
            Some("/host-xdg"),
            Some("/home/u"),
            Some("io.n8n.Nod"),
        );
        assert_eq!(
            flatpak_path,
            PathBuf::from("/host-xdg/autostart/io.n8n.Nod.desktop")
        );
        let fallback = autostart_path(None, None, Some("/home/u"), None);
        assert_eq!(
            fallback,
            PathBuf::from("/home/u/.config/autostart/io.n8n.Nod.desktop")
        );

        let file = dir.join("autostart").join("io.n8n.Nod.desktop");
        // Upstream gate: bare binaries cannot register at login.
        assert!(set_open_at_login_linux(&file, true, "nod-desktop", false, false).is_err());
        set_open_at_login_linux(&file, true, "nod-desktop", false, true).unwrap();
        assert!(opens_at_login_linux(&file, "nod-desktop", false));
        set_open_at_login_linux(&file, false, "nod-desktop", false, false).unwrap();
        assert!(!opens_at_login_linux(&file, "nod-desktop", false));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn launch_agent_and_windows_command_shapes() {
        let plist = launch_agent_plist(
            "/Applications/Nod.app/Contents/MacOS/nod-desktop",
            "io.n8n.Nod",
        );
        assert!(plist.contains("<string>io.n8n.Nod</string>"), "{plist}");
        assert!(plist.contains("--background"), "{plist}");
        assert_eq!(
            launch_agent_path("/Users/u", "io.n8n.Nod"),
            PathBuf::from("/Users/u/Library/LaunchAgents/io.n8n.Nod.plist")
        );
        assert_eq!(
            windows_run_command(r"C:\Program Files\Nod\nod-desktop.exe"),
            r#""C:\Program Files\Nod\nod-desktop.exe" --background"#
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn keep_awake_command_is_systemd_inhibit() {
        let (program, args) = keep_awake_command();
        assert_eq!(program, "systemd-inhibit");
        assert!(args.contains(&"--mode=block"));
        assert!(args.contains(&"sleep"));
        assert!(args.contains(&"infinity"));
    }

    #[test]
    fn keep_awake_hold_toggle_is_idempotent_without_spawn() {
        // Constructing and releasing an unheld guard spawns
        // nothing; acquiring is OS-dependent and not exercised.
        let mut guard = KeepAwake::new();
        assert!(!guard.is_held());
        guard.set_hold(false).unwrap();
        assert!(!guard.is_held());
    }

    #[test]
    fn instance_request_roundtrip_and_lock() {
        let dir = std::env::temp_dir().join(format!("nod-instance-test-{}", uuid::Uuid::new_v4()));
        let first = try_acquire_instance(&dir).unwrap();
        assert!(matches!(first, InstanceAcquire::Primary(_)));
        // Same process re-locking the same file via a second
        // handle must contend (flock is per open-file-table-entry).
        let second = try_acquire_instance(&dir).unwrap();
        assert!(matches!(second, InstanceAcquire::Secondary));
        drop(first);
        drop(second);
        write_instance_request(&dir, Some("nod://open/settings/general"), false, true).unwrap();
        let taken = take_instance_request(&dir).unwrap();
        assert_eq!(taken["path"], "nod://open/settings/general");
        assert_eq!(taken["background"], true);
        assert_eq!(taken["quit"], false);
        assert!(
            take_instance_request(&dir).is_none(),
            "request consumed once"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Regression (live launch 2026-12-18): with tray-icon's
    /// default GTK/AppIndicator backend, `Menu::new()` panicked
    /// with "GTK has not been initialized" because GPUI never
    /// starts GTK, killing the app before its window opened.
    /// Building the tray must return Ok or a reported Err (the
    /// caller then runs without a tray), never panic, on a
    /// process where nobody initialized GTK.
    #[cfg(target_os = "linux")]
    #[test]
    fn tray_construction_never_panics_without_gtk() {
        let outcome = std::panic::catch_unwind(Tray::new);
        assert!(
            outcome.is_ok(),
            "Tray::new panicked; the tray must fail soft, not abort startup"
        );
    }
}
