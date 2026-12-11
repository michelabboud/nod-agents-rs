//! Nod desktop shell entry point (Phase 5 slice 3).
//!
//! Part A landed `client` (async HTTP client) and `state` (pure app
//! state machine). Part B (`ui.rs`) is the GPUI window/view layer:
//! it declares the modules below, opens the chat window via
//! `gpui_platform::application()`, and drives `state::AppState`
//! with `client::NodClient` from GPUI-spawned tasks (tokio bridge —
//! see the crate research report, section 7). This file's run
//! section only hands off to `ui::run_from_env`.
//!
//! Slice 2 Part B (app wiring): `main` simply delegates; `ui.rs`
//! resolves local vs remote mode, spawns the bundled server via
//! the sibling `launch` module (Part A: port/token/owner/spawn/
//! readiness core) in local mode, and holds the resulting
//! `ServerProcess` for the app lifetime. Remote mode uses the
//! saved config file / env URL+token and spawns nothing.
//!
//! Desktop GAP classification (batch 3 plan
//! `/tmp/nod-gap3-desktop-plan.md`, rows D1–D16; owner decision
//! "Rust + GPUI" in `docs/desktop-decision.md`):
//!
//! - Closed in this slice: D1a approval buttons (`ui.rs`
//!   `answer_approval` + pure labels/in-flight guard in
//!   `state.rs`), D1b SSE refetch (`client.rs` `open_events` +
//!   `ui.rs` `start_events_task`, 5s poll kept as fallback), D3a
//!   embedded Postgres lifecycle (`launch.rs` PG section:
//!   env/exe-sibling binary location, initdb, owned `postgres`
//!   child, `psql` database ensure; `DATABASE_URL` passthrough
//!   unchanged), D4 remote-mode persistence UI (`ui.rs` sidebar
//!   SERVER section: validate → session probe →
//!   `save_saved_config` → apply without relaunch).
//! - SEAM-DESIGN (documented, no code): D1 window shape, D5
//!   `nod-setup://` protocol (native GPUI `SetupView` is the
//!   eventual shape; flow still GAP), D10 IPC/preload bridge
//!   (eliminated by direct typed HTTP), D12 `will-download`
//!   interception (no webview), D13 overlay window shape, D14
//!   feedback helper-process shape, D15 page-navigation targets
//!   (until GPUI views exist), D16 window hardening concepts.
//! - SEAM-EXTERNAL (documented, no code): D3b guest VM runtime
//!   (Lima/WSL image pipeline; gated on D9 packaging), D13
//!   `agent-desktop` helper binary (fail-closed until shipped), D14
//!   per-OS screenshot capture APIs.
//! - GAP, external-blocked or dependency-vetted (documented, no
//!   fake code): D5 setup-flow states, D6 notifications (needs
//!   vetted `notify-rust`; GPUI 0.3 has no notification API), D7
//!   tray/login-item/keep-awake (needs vetted `tray-icon` /
//!   platform FFI), D8 auto-update (needs signed releases, D9;
//!   "Check for updates" must report unavailable until then), D9
//!   packaging/signing/installers (needs owner certificates),
//!   D11 settings store/view beyond the D4 connection section
//!   (theme/zoom/prefs/remove-all), D12 artifact file actions
//!   (needs `attachments` on `MessageView` + file-picker choice),
//!   D14 feedback dialog (server routes exist; client methods +
//!   dialog not yet built), D15 single-instance lock / `nod://`
//!   deeplink / focus-message scroll (needs vetted `fs2` or FFI
//!   flock + scroll-offset state). New crates named here
//!   (`notify-rust`, `tray-icon`, `rfd`, `fs2`, `keyring`) each
//!   require playbook dependency vetting before adoption.

// The client/state APIs and a few view helpers are exercised by the
// in-crate Tier-1 tests; the window wiring uses the subset it needs.
#[allow(dead_code)]
mod client;
#[allow(dead_code)]
mod launch;
#[allow(dead_code)]
mod state;
#[allow(dead_code)]
mod ui;

fn main() {
    ui::run_from_env();
}
