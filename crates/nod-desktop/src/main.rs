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
//!   `nod-setup://` protocol (the GPUI SetupView flow landed in
//!   gap-4; the custom-protocol shape itself stays SEAM-DESIGN),
//!   D10 IPC/preload bridge (eliminated by direct typed HTTP),
//!   D12 `will-download` interception (no webview), D13 overlay
//!   window shape, D14 feedback helper-process shape, D15
//!   page-navigation targets (GPUI settings/setup surfaces are
//!   the deeplink targets), D16 window hardening concepts.
//! - SEAM-EXTERNAL (documented, no code): D3b guest VM runtime
//!   (Lima/WSL image pipeline; gated on D9 packaging), D13
//!   `agent-desktop` helper binary (fail-closed until shipped), D14
//!   per-OS screenshot capture APIs.
//! - Implemented in gap-4 (plan `/tmp/nod-gap4-desktop-plan.md`;
//!   new crates `notify-rust 4.19.0` (already transitive via
//!   gpui_platform_linux), `tray-icon 0.28.0`, `rfd 0.18.0`,
//!   `fs2 0.4.3` — currency verified via cargo search; playbook
//!   vetting remains the integrator's release gate): D5 GPUI
//!   SetupView over the launch lifecycle (`state.rs` setup
//!   machine + `ui.rs` panel; first-run hold, local launch or
//!   D4 remote handoff; guest steps fail-closed text only),
//!   D6 notifications (`notify-rust` direct dep; pure preview
//!   redaction + quiet-hours gate in `state.rs`, fired from the
//!   events/poll refetch path), D7 tray + login-item +
//!   keep-awake (`platform.rs`: tray-icon menu wired to view
//!   actions, Linux autostart/macOS LaunchAgent/Windows `reg`
//!   login item, systemd-inhibit/caffeinate/PowerShell-helper
//!   keep-awake), D11 settings store+view (version-2 envelope
//!   over the D4 connection config; toggles persist + apply
//!   platform side effects; `keyring` token sealing stays its
//!   own follow-up slice, 0600 file is the fallback), D12
//!   attachments on `MessageView` + Save/Open/Copy path actions
//!   (`rfd` dialogs, authenticated download, 8-entry staging
//!   cache), D14 feedback dialog + client methods (review-
//!   before-send; attach-an-image interim), D15 single-instance
//!   flock + `nod://` argv/IPC + focus anchor (`fs2`; OS
//!   protocol registration rides D9 packaging).
//! - CLASSIFY-SEAM-EXTERNAL (documented, no fake code): D8
//!   auto-update (blocked on D9 signed releases; tray/settings
//!   "Check for updates" reports unavailable), D9 signing /
//!   notarization step (owner certificates; unsigned bundle
//!   staging scripts live in `crates/nod-desktop/packaging/`),
//!   D13 `agent-desktop` helper binary + binding (overlay
//!   lands only in the slice that binds the helper — overlay
//!   without a helper would be fake chrome), D14 automatic
//!   screenshot capture (no GPUI 0.3 capture API; picker attach
//!   is the interim), D3b guest VM (above).
//! - Manual-smoke remainders (named, not hidden): tray icon /
//!   menu rendering and notification delivery per OS session;
//!   window-focus events behind the D6 foreground proxy (the
//!   compose field's focus stands in until GPUI window-focus
//!   events are wired); pixel scrolling to the D15 anchor (the
//!   message list exposes no scroll handle yet — the anchor
//!   highlights once); local-time basis for quiet hours (UTC
//!   interim in `ui.rs`); GPUI theme application of the stored
//!   D11 value (zoom now applies: auto display scale x zoom); keep-awake upstream gates beyond
//!   preference + engine-working (waiting/battery signals).

// The client/state APIs and a few view helpers are exercised by the
// in-crate Tier-1 tests; the window wiring uses the subset it needs.
#[allow(dead_code)]
mod client;
#[allow(dead_code)]
mod launch;
#[allow(dead_code)]
mod platform;
#[allow(dead_code)]
mod state;
#[allow(dead_code)]
mod ui;

fn main() {
    ui::run_from_env();
}
