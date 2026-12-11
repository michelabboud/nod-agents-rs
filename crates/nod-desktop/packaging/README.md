# Desktop packaging (D9 pipeline; signing SEAM-EXTERNAL)

Unsigned bundle staging for the GPUI desktop app. Signing,
notarization, and store submission are **CLASSIFY-SEAM-EXTERNAL**
on owner certificates/identity (plan D9) — these scripts never
sign and never claim signed output. D8 auto-update, D13 helper
shipping, and D15 protocol registration in packaged builds all
hang off the signed-release step.

## Staging (all scripts fail closed on missing inputs)

| Script | Output |
|---|---|
| `stage-linux-bundle.sh <bin> <web> <pg> <out> [icons]` | Flat bundle root (binaries + `postgres/bin` + `dist/web` exe-siblings, per `launch.rs`) + `<out>.tar.gz` |
| `build-macos-app.sh <bin> <web> <pg> <out.app>` | Unsigned `.app` (Info.plist registers `nod://`) |
| `nod.nsi` (`makensis -DBUNDLE_DIR=<staged>`) | Windows installer (registers `nod://`) |
| `flatpak/io.n8n.Nod.yml` | Flatpak manifest over a staged bundle |

Inputs: release-built `nod-desktop` + `nod-server`, pinned
Postgres binaries, P2 `dist/web` contents, and app icons
(release staging copies upstream `desktop/assets/` icons,
Apache-2.0 — update `NOTICE` when vendored). The pinned
`agent-desktop` helper (D13) joins the bundle only when that
slice ships it; nothing stubs it in.

## Owner steps after staging (SEAM-EXTERNAL gate)

1. **macOS**: `codesign --force --deep --options runtime -s
   "$CODESIGN_IDENTITY" <App>.app`, `ditto` + `xcrun
   notarytool submit`, `xcrun stapler staple` (owner Apple
   Developer ID + notarization credentials, same posture as
   upstream's `release` environment).
2. **Windows**: Authenticode-sign binaries + `nod-setup.exe`
   with the owner code-signing certificate before publishing;
   the staged NSIS install/rollback mechanics land with D8
   after the first signed release.
3. **Linux**: sign the Flatpak repo / tarball checksums with
   the owner release key; publish per the P9 registry decision
   (`deployment/self-host/README.md`).
4. **Protocol registration** (`nod://`, D15) is effective only
   in packaged builds: Linux `.desktop` `MimeType=`, macOS
   `CFBundleURLSchemes`, Windows `HKCR\nod` (all staged above).
   Dev builds use argv/IPC only.

## Rows

- D9 pipeline IMPLEMENT (this directory); signing step
  CLASSIFY-SEAM-EXTERNAL (owner certificates).
- D8 auto-update stays SEAM-EXTERNAL on the first signed
  release from this pipeline (`main.rs`).
- D3b guest VM (Lima/WSL) stays SEAM-EXTERNAL, gated on this
  packaging (audit line 707).
