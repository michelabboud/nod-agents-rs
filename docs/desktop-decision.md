# Desktop decision — GPUI native shell (owner decided)

> **DECIDED 2026-12-09 by the owner: Rust + GPUI.** Phase 5 slice 3
> builds a native GPUI desktop app (Zed's GPU-accelerated Rust UI
> framework) instead of an Electron/Tauri webview wrapper. This
> overrules the original recommendation below (Electron parity
> first, Tauri second, per `docs/05-migration-plan.md` Desktop
> 5a/5b). Consequences, accepted with the decision:
>
> - The desktop UI is reimplemented natively in GPUI against the
>   server HTTP API; the web SPA remains the browser/self-host UI
>   and the two frontends share only the API contract.
> - The server-side desktop-mode contract (loopback pinning,
>   `x-nod-desktop-token`, `NOD_DESKTOP_*` config) stays as-is and
>   is what the GPUI app uses in local mode; remote mode uses a
>   saved URL + Bearer token like upstream.
> - Upstream Electron evidence below is retained as the parity
>   reference for behavior (launch contract, auth injection,
>   feature set), not as the implementation shape.

## Running the Rust desktop

Build with `cargo build --locked -p nod-desktop -p nod-server --bin nod-desktop --bin nod-server`.
Install the Linux development packages listed in the
[CI workflow](../.github/workflows/ci.yml) if you build on Linux.

- **Local mode.** The [launcher](../crates/nod-desktop/src/launch.rs)
  starts the sibling `nod-server` executable and waits for
  `GET /api/health`. It looks for a built web client under `dist/web`
  beside the executable. It uses `DATABASE_URL` from the desktop process
  environment when set, or starts PostgreSQL from the sibling
  `postgres/bin` directory. `NOD_SERVER_BIN` and `NOD_POSTGRES_BIN` are
  path overrides. The desktop authenticates with a per-launch token.
  The [profile Vault key](adr/0002-desktop-vault-key-file.md) persists
  across launches.
- **Remote mode.** Save a server URL and bearer token in the app, or set
  `NOD_DESKTOP_MODE=remote`, `NOD_DESKTOP_URL`, and `NOD_DESKTOP_TOKEN`.
  Configure `NOD_AUTH_TOKEN` on that server and use its value as the
  bearer token. The browser-only access-key flow does not sign in the
  desktop. See the [client](../crates/nod-desktop/src/client.rs) and
  [configuration loader](../crates/nod-desktop/src/state.rs).

The [release workflow](../.github/workflows/release.yml) builds unsigned
binaries. See the [packaging scripts](../crates/nod-desktop/packaging/README.md)
and the [windowed release check](release-checklist.md#12-windowed-desktop-gpui-smoke-on-every-target-os)
for the remaining steps.

## Upstream desktop evidence (inspected at `~/projects/nod`, `desktop/`)

Upstream ships an Electron app (`desktop/package.json`: `nod-desktop`,
`electron@45.5.0`, `@electron/packager`, `asar: false`). Its shape:

- **main process** (`desktop/main/main.mjs`, 4463 lines): windows,
  sessions, IPC, update checks, notifications/tray, and the bundled
  Postgres lifecycle (`runtime/database.mjs`).
- **engine**: a `utilityProcess` fork of `desktop/main/engine.mjs`,
  which imports the *identical* server entrypoint as web/self-host
  (`src/server/index.ts`) over HTTP loopback. Readiness is a
  `nod-ready{port}` message over Electron `parentPort`, not stdout.
- **launch contract** (local mode): pick a free loopback port,
  generate a fresh 32-byte base64url token per launch, then fork the
  engine with `NODE_ENV=production`, `NOD_DESKTOP=true`,
  `NOD_HOST=127.0.0.1`, `NOD_PUBLIC_URL=http://127.0.0.1:<port>`,
  absolute `NOD_DATA_ROOT`, absolute
  `NOD_WEB_ROOT=<engine>/dist/web`, `NOD_DESKTOP_OWNER_ID`,
  `NOD_DESKTOP_AUTH_TOKEN`, and `DATABASE_URL`. The server refuses
  non-loopback desktop configs (`src/server/config.ts:18-26`).
- **two renderers**: a pre-server setup UI served over a custom
  privileged `nod-setup://` protocol (allow-listed files only), and
  the normal web SPA loaded from `http://127.0.0.1:<port>` in a
  hardened window (`contextIsolation`, `sandbox`, no node integration).
- **auth injection**: the main process strips inbound
  `x-nod-desktop-token`/`Authorization` headers and re-adds the
  per-launch token only for requests from trusted engine windows;
  remote mode instead uses a saved URL + Bearer token and probes
  `GET /api/session` before showing the app — no local engine runs.
- **IPC surface**: two preload bridges (`window.nodDesktop`, setup
  and engine variants, ~38 invoke channels total) feature-detected
  by the SPA (`src/web/lib/desktop.ts`), so one web bundle serves
  browser and desktop. Every main-process handler re-checks the
  sender; the preload is never trusted.
- **packaging**: `desktop/scripts/build-app.mjs` stages engine
  source + `dist/web` + `desktop/main`/`preload` into the app
  resources; `dist/web/index.html` existence is asserted at build.
- **updates**: a custom updater (no `electron-updater`) — Squirrel
  on macOS, staged installer on Windows, Flatpak portal on Linux,
  notice-only on RPM — fetching signed manifests from GitHub
  releases of `n8n-io/nod`.

## Rust server launch contract

- Desktop-mode env validation: `NOD_DESKTOP=true` requires a UUID
  `NOD_DESKTOP_OWNER_ID` and a ≥43-char `[A-Za-z0-9_-]`
  `NOD_DESKTOP_AUTH_TOKEN` (`crates/nod-server/src/composition.rs`).
- Loopback-only host pinning in desktop mode and
  `x-nod-desktop-token` checking (`crates/nod-server/src/access.rs`).
- `NOD_WEB_ROOT` (default `dist/web`) serving the SPA with
  `index.html` fallback; missing shell fails startup loudly in
  desktop mode, warns otherwise (`crates/nod-server/src/main.rs`,
  Phase 5 slice 1 Part B).
- `/api/health` for the shell to poll while the engine boots.

The native desktop launches the server with this contract and renders
its own interface against the HTTP API. The server separately serves the
single-page application (SPA) from the configured web root.

## Original Electron and Tauri comparison

| Criterion | Electron parity (5a) | Tauri 2.13.0 (5b) |
|---|---|---|
| Time to working desktop | Fast: repoint the existing shell at the Rust server | New app: windows, tray, updater, notifications, embedded-Postgres lifecycle rebuilt per OS |
| Installer / memory | ~80–150 MB installer, ~150–300 MB RAM (bundled Chromium + Node) | ~3–10 MB installer, ~30–100 MB RAM (system WebView + Rust) |
| Rendering consistency | Bundled Chromium — pixel-identical everywhere, upstream parity for free | System WebViews (WebKitGTK / WKWebView / WebView2) — CSS/JS variance to smoke-test per OS |
| Security posture | Sandbox/context-isolation discipline required; larger Node surface | Capability-scoped IPC by design; Rust backend already in-house — better fit for vault keys |
| Updates / signing | Existing signing, notarisation, NSIS/Flatpak pipeline carries over | Tauri updater + own signing/notarisation per OS — the heavy part |
| Risk coupling | Decouples shell risk from server parity | Couples release risk to the server cutover; WebView quirks surface late |

The sizes above were estimates in the original proposal.

## Original recommendation

The [migration plan](05-migration-plan.md) originally proposed these two stages.

1. **5a — Electron parity first**: keep the upstream shell
   unchanged, pointed at the Rust server, preserving the
   desktop-mode env contract and readiness messages.
2. **5b — Tauri 2 behind a flag**: build the replacement only
   after 5a works; remove Electron only after all three OS
   builds (macOS, Windows, Linux) pass install/update/uninstall
   smoke tests.

## Questions from the original proposal

The proposal asked the owner to decide the following.

1. **Electron-first (recommended) vs Tauri-first** — sequence only,
   or is the end state also open?
2. **End state**: Tauri replaces Electron outright after smoke, or
   is Electron retained as a fallback shell?
3. **Updates/signing ownership**: who signs and notarises each OS
   build, and does the custom upstream updater carry over to 5a
   unchanged?

The owner chose native GPUI on 2026-12-09. The
[release checklist](release-checklist.md) covers the remaining packaging
and signing checks.
