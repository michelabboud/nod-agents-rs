#!/bin/sh
# Source-checkout install (P8): setup + build + up.
#
# Upstream's install.sh installs a checksummed release BUNDLE
# (images.tar.gz + checksums.sha256 from bundle.mjs). Registry/
# bundle publishing is P9 CLASSIFY-SEAM-EXTERNAL (owner registry
# decision — no bundle exists to verify against yet), so this
# port installs from the checkout instead: same operator shape
# (setup gates, secret generation, compose up --wait), builds
# from local sources with the P2/P6 pinned inputs from .env.
set -eu
cd "$(dirname "$0")"
umask 077
case "${1:-}" in
  '') [ "$#" -eq 0 ] ;;
  --https) [ "$#" -eq 1 ] ;;
  *) echo 'Usage: sh install.sh [--https]' >&2; exit 1 ;;
esac
[ "${NOD_ENV_FILE:-.env}" = .env ] || { echo 'Keep configuration in this installation .env; unset NOD_ENV_FILE.' >&2; exit 1; }
if [ -f .env ] && grep -Eq '^[[:space:]]*(export[[:space:]]+)?NOD_ENV_FILE[[:space:]]*=' .env; then
  echo 'Remove NOD_ENV_FILE from .env before installing.' >&2
  exit 1
fi

sh setup.sh >/dev/null

if [ "${1:-}" = --https ]; then
  docker compose --file ../../docker-compose.yml --env-file .env --profile https up -d --build --wait --wait-timeout 300
else
  docker compose --file ../../docker-compose.yml --env-file .env up -d --build --wait --wait-timeout 300
fi

address=$(grep -E '^NOD_PUBLIC_URL=' .env | cut -d= -f2-)
address=${address:-http://localhost:4310}
printf 'Nod is ready at %s\n' "$address"
printf '%s\n' 'Enter NOD_AUTH_TOKEN from the private .env file. For a remote loopback address, open an SSH tunnel first.'
printf 'Source revision: %s\n' "$(git -C ../.. rev-parse HEAD 2>/dev/null || cat ../../VERSION)"
