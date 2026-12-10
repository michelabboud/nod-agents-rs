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

## What the Rust server already provides (both shells need only this)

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

Either shell therefore treats the Rust binary exactly as upstream
treats the TS server: fork it with the env contract above, wait for
readiness on the bound port, load the SPA from loopback.

## Trade-off: Electron parity (5a) vs Tauri 2 (5b)

| Criterion | Electron parity (5a) | Tauri 2.13.0 (5b) |
|---|---|---|
| Time to working desktop | Fast: repoint the existing shell at the Rust server | New app: windows, tray, updater, notifications, embedded-Postgres lifecycle rebuilt per OS |
| Installer / memory | ~80–150 MB installer, ~150–300 MB RAM (bundled Chromium + Node) | ~3–10 MB installer, ~30–100 MB RAM (system WebView + Rust) |
| Rendering consistency | Bundled Chromium — pixel-identical everywhere, upstream parity for free | System WebViews (WebKitGTK / WKWebView / WebView2) — CSS/JS variance to smoke-test per OS |
| Security posture | Sandbox/context-isolation discipline required; larger Node surface | Capability-scoped IPC by design; Rust backend already in-house — better fit for vault keys |
| Updates / signing | Existing signing, notarisation, NSIS/Flatpak pipeline carries over | Tauri updater + own signing/notarisation per OS — the heavy part |
| Risk coupling | Decouples shell risk from server parity | Couples release risk to the server cutover; WebView quirks surface late |

One line: Electron buys schedule safety and pixel parity now;
Tauri buys size, memory, and a smaller trusted base later — but
only pays off once the server is at parity and all three OS
builds pass release smoke (`docs/05` exit criteria).

## Recommendation

Follow the plan already in `docs/05-migration-plan.md`:

1. **5a — Electron parity first**: keep the upstream shell
   unchanged, pointed at the Rust server, preserving the
   desktop-mode env contract and readiness messages.
2. **5b — Tauri 2 behind a flag**: build the replacement only
   after 5a works; remove Electron only after all three OS
   builds (macOS, Windows, Linux) pass install/update/uninstall
   smoke tests.

## OWNER DECISION REQUIRED

Before any desktop code is written, the owner must confirm:

1. **Electron-first (recommended) vs Tauri-first** — sequence only,
   or is the end state also open?
2. **End state**: Tauri replaces Electron outright after smoke, or
   is Electron retained as a fallback shell?
3. **Updates/signing ownership**: who signs and notarises each OS
   build, and does the custom upstream updater carry over to 5a
   unchanged?

Until these are answered, Phase 5 work stays server-side only:
keep the `NOD_DESKTOP` contract and absolute
`NOD_WEB_ROOT`/`NOD_DATA_ROOT` behaviour intact regardless of
which shell eventually spawns the binary.
