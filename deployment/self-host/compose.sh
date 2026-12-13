#!/bin/sh
# Resolve the checkout version on each invocation, including on upgrades.
set -eu
repo_root=$(cd "$(dirname "$0")/../.." && pwd)
NOD_VERSION=$(cat "$repo_root/VERSION")
[ -n "$NOD_VERSION" ] || { printf 'Empty version file %s\n' "$repo_root/VERSION" >&2; exit 1; }
export NOD_VERSION
exec docker compose --file "$repo_root/docker-compose.yml" "$@"
