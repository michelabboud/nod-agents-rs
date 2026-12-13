#!/bin/sh
# Stage an unsigned macOS .app bundle (desktop D9 pipeline half).
#
# Layout (mirrors the Linux staging; postgres/ and dist/ sit beside
# the executables because launch.rs resolves them exe-sibling):
#   <App>.app/Contents/MacOS/{nod-desktop,nod-server}
#   <App>.app/Contents/MacOS/postgres/bin/{initdb,postgres,psql}
#   <App>.app/Contents/MacOS/dist/web/...
#   <App>.app/Contents/Info.plist  (registers the nod:// scheme, D15)
#
# This script NEVER signs or notarizes. codesign + notarytool +
# stapling are CLASSIFY-SEAM-EXTERNAL on owner certificates /
# Apple Developer identity (plan D9); the exact owner steps are
# listed in README.md. An unsigned .app built here is a dev
# bundle only — Gatekeeper will (correctly) refuse it publicly.
set -eu

[ "$#" -eq 4 ] || { echo 'Usage: sh build-macos-app.sh <bin-dir> <web-dist-dir> <postgres-bin-dir> <out.app>' >&2; exit 1; }
bin_dir=$1 web_dir=$2 pg_dir=$3 app_path=$4
case "$app_path" in /*) ;; *) app_path="$PWD/$app_path" ;; esac

for bin in nod-desktop nod-server; do
  [ -x "$bin_dir/$bin" ] || { echo "missing executable: $bin_dir/$bin" >&2; exit 1; }
done
for tool in initdb postgres psql; do
  [ -x "$pg_dir/$tool" ] || { echo "missing Postgres tool: $pg_dir/$tool" >&2; exit 1; }
done
[ -f "$web_dir/index.html" ] || { echo "missing web root: $web_dir/index.html" >&2; exit 1; }

repo_root=$(cd "$(dirname "$0")/../../.." && pwd)
version_file="$repo_root/VERSION"
[ -f "$version_file" ] || { echo "missing VERSION file: $version_file" >&2; exit 1; }
app_version=$(tr -d '[:space:]' < "$version_file")
[ -n "$app_version" ] || { echo "empty VERSION file: $version_file" >&2; exit 1; }

if [ -e "$app_path" ] || [ -L "$app_path" ]; then
  printf 'Move or remove the existing app bundle %s before retrying.\n' "$app_path" >&2
  exit 1
fi
mkdir -p "$app_path/Contents/MacOS/postgres/bin" "$app_path/Contents/MacOS/dist/web" "$app_path/Contents/Resources"
install -m 755 "$bin_dir/nod-desktop" "$bin_dir/nod-server" "$app_path/Contents/MacOS/"
install -m 755 "$pg_dir/initdb" "$pg_dir/postgres" "$pg_dir/psql" "$app_path/Contents/MacOS/postgres/bin/"
cp -R "$web_dir/." "$app_path/Contents/MacOS/dist/web/"

cat > "$app_path/Contents/Info.plist" <<EOF
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>CFBundleName</key><string>Nod</string>
  <key>CFBundleDisplayName</key><string>Nod</string>
  <key>CFBundleIdentifier</key><string>io.n8n.Nod</string>
  <key>CFBundleExecutable</key><string>nod-desktop</string>
  <key>CFBundlePackageType</key><string>APPL</string>
  <key>CFBundleShortVersionString</key><string>$app_version</string>
  <key>LSMinimumSystemVersion</key><string>11.0</string>
  <key>CFBundleURLTypes</key>
  <array>
    <dict>
      <key>CFBundleURLName</key><string>io.n8n.Nod</string>
      <key>CFBundleURLSchemes</key>
      <array><string>nod</string></array>
    </dict>
  </array>
</dict>
</plist>
EOF

echo "staged unsigned app bundle: $app_path"
cat <<'EOF'
This bundle is unsigned. To sign and notarize it, run the following commands.
  codesign --force --deep --options runtime -s "$CODESIGN_IDENTITY" "$APP"
  ditto -c -k --keep_parent "$APP" nod.zip && xcrun notarytool submit nod.zip ...
  xcrun stapler staple "$APP"
EOF
