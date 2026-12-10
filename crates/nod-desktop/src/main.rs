//! Nod desktop shell entry point (Phase 5 slice 3).
//!
//! Part A landed `client` (async HTTP client) and `state` (pure app
//! state machine). Part B (`ui.rs`) is the GPUI window/view layer:
//! it declares the modules below, opens the chat window via
//! `gpui_platform::application()`, and drives `state::AppState`
//! with `client::NodClient` from GPUI-spawned tasks (tokio bridge —
//! see the crate research report, section 7). This file's run
//! section only hands off to `ui::run_from_env`.

// The client/state APIs and a few view helpers are exercised by the
// in-crate Tier-1 tests; the window wiring uses the subset it needs.
#[allow(dead_code)]
mod client;
#[allow(dead_code)]
mod state;
#[allow(dead_code)]
mod ui;

fn main() {
    ui::run_from_env();
}
