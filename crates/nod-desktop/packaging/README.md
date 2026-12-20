# Desktop packaging

These scripts stage unsigned bundles for the native GPUI app. The
[release workflow](../../../.github/workflows/release.yml) builds unsigned
binary archives. To make an installable desktop bundle, stage the extra
inputs below. The owner handles signing, notarization, and publishing.

## Staging

| Script | Output |
|---|---|
| [stage-linux-bundle.sh](stage-linux-bundle.sh) `<bin> <web> <pg> <out> [icons]` | Flat bundle root (binaries + `postgres/bin` + `dist/web` exe-siblings, per `launch.rs`) + `<out>.tar.gz` |
| [build-macos-app.sh](build-macos-app.sh) `<bin> <web> <pg> <out.app>` | Unsigned `.app` (Info.plist registers `nod://`) |
| [nod.nsi](nod.nsi) (`makensis -DBUNDLE_DIR=<staged> nod.nsi`) | Windows installer (registers `nod://`) |
| [flatpak/io.n8n.Nod.yml](flatpak/io.n8n.Nod.yml) | Flatpak manifest over a staged bundle |

Supply a directory containing the release-built `nod-desktop` and
`nod-server` binaries, the built `dist/web` contents, and a pinned
PostgreSQL binary directory. Linux staging accepts an optional icon
directory. Record attribution in [NOTICE](../../../NOTICE) if you vendor
upstream artwork. The `agent-desktop` helper is not bundled.

## Owner steps after staging

1. **macOS**: `codesign --force --deep --options runtime -s
   "$CODESIGN_IDENTITY" <App>.app`, `ditto` + `xcrun
   notarytool submit`, `xcrun stapler staple` (owner Apple
   Developer ID + notarization credentials, same posture as
   upstream's `release` environment).
2. **Windows**: Authenticode-sign binaries + `nod-setup.exe`
   with the owner's code-signing certificate before publishing. Automatic
   updates depend on signed release infrastructure.
3. **Linux**: sign the Flatpak repo / tarball checksums with
   the owner release key before publishing.
4. **Protocol registration** (`nod://`, D15) is effective only
   in packaged builds: Linux `.desktop` `MimeType=`, macOS
   `CFBundleURLSchemes`, Windows `HKCR\nod` (all staged above).
   Dev builds use argv/IPC only.

Check the staged package on each target operating system using the
[windowed release checklist](../../../docs/release-checklist.md#12-windowed-desktop-gpui-smoke-on-every-target-os).
Automatic updates, the computer-use helper, and guest virtual machine
images are outside the current packaging workflow.
