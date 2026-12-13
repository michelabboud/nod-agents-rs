#!/bin/sh
# Stage the unsigned Linux bundle (desktop D9 pipeline half).
#
# Layout produced (the one launch.rs expects at runtime — binaries,
# postgres/, and dist/ are all exe-siblings at the bundle root):
#   <out>/nod-desktop, <out>/nod-server           (exe-siblings)
#   <out>/postgres/bin/{initdb,postgres,psql}     (embedded PG, D3a)
#   <out>/dist/web/index.html + assets            (P2 web root)
#   <out>/share/applications/io.n8n.Nod.desktop   (nod:// handler, D15)
# plus <out>.tar.gz beside it.
#
# Signing: NONE here. Signed/notarized release steps are
# CLASSIFY-SEAM-EXTERNAL on owner certificates (plan D9) — see
# README.md. `agent-desktop` (D13 helper) joins bin/ only when
# that slice ships its pinned binary; nothing is stubbed in.
set -eu

usage='Usage: sh stage-linux-bundle.sh <bin-dir> <web-dist-dir> <postgres-bin-dir> <out-dir> [icons-dir]'
[ "$#" -eq 4 ] || [ "$#" -eq 5 ] || { echo "$usage" >&2; exit 1; }
bin_dir=$1 web_dir=$2 pg_dir=$3 out_dir=$4 icons_dir=${5:-}
case "$out_dir" in /*) ;; *) out_dir="$PWD/$out_dir" ;; esac

for bin in nod-desktop nod-server; do
  [ -x "$bin_dir/$bin" ] || { echo "missing executable: $bin_dir/$bin (build it first: cargo build --release)" >&2; exit 1; }
done
for tool in initdb postgres psql; do
  [ -x "$pg_dir/$tool" ] || { echo "missing Postgres tool: $pg_dir/$tool (stage pinned Postgres binaries there)" >&2; exit 1; }
done
[ -f "$web_dir/index.html" ] || { echo "missing web root: $web_dir/index.html (P2 artifact contents)" >&2; exit 1; }

if [ -e "$out_dir" ] || [ -L "$out_dir" ]; then
  printf 'Move or remove the existing bundle directory %s before retrying.\n' "$out_dir" >&2
  exit 1
fi
if [ -e "$out_dir.tar.gz" ] || [ -L "$out_dir.tar.gz" ]; then
  printf 'Move or remove the existing bundle archive %s before retrying.\n' "$out_dir.tar.gz" >&2
  exit 1
fi
mkdir -p "$out_dir/postgres/bin" "$out_dir/dist/web" \
  "$out_dir/share/applications" "$out_dir/share/icons/hicolor/256x256/apps"
install -m 755 "$bin_dir/nod-desktop" "$bin_dir/nod-server" "$out_dir/"
install -m 755 "$pg_dir/initdb" "$pg_dir/postgres" "$pg_dir/psql" "$out_dir/postgres/bin/"
cp -R "$web_dir/." "$out_dir/dist/web/"
if [ -n "$icons_dir" ]; then
  install -m 644 "$icons_dir/io.n8n.Nod.png" "$out_dir/share/icons/hicolor/256x256/apps/"
else
  echo 'note: no icons-dir given; bundle has no app icon (supply upstream desktop/assets icons at release staging)' >&2
fi
cat > "$out_dir/share/applications/io.n8n.Nod.desktop" <<'EOF'
[Desktop Entry]
Type=Application
Name=Nod
Comment=Nod desktop assistant
Exec=nod-desktop
Icon=io.n8n.Nod
Categories=Network;Chat;
Terminal=false
MimeType=x-scheme-handler/nod;
EOF

tar -czf "$out_dir.tar.gz" -C "$(dirname "$out_dir")" "$(basename "$out_dir")"
echo "staged unsigned Linux bundle: $out_dir"
echo "tarball: $out_dir.tar.gz"
echo 'note: UNSIGNED dev bundle. Signing/notarization is SEAM-EXTERNAL (owner certificates) — see packaging/README.md.'
