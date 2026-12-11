#!/bin/sh
# Self-host smoke check (P8): config valid, stack up, health,
# auth gate, and P2 placeholder-absence. Shell+curl port of
# upstream check.mjs's end-to-end self-check (the image
# HEALTHCHECK already covers /api/health continuously).
set -eu
cd "$(dirname "$0")"
umask 077
compose='docker compose --file ../../docker-compose.yml --env-file .env'

[ -f .env ] || { echo 'No .env here yet. Run sh setup.sh first.' >&2; exit 1; }
for key in NOD_WEB_ARTIFACT_URL NOD_WEB_ARTIFACT_SHA256 NOD_BROWSER_BUNDLE_URL NOD_BROWSER_BUNDLE_SHA256; do
  value=$(grep -E "^$key=" .env | cut -d= -f2-)
  [ -n "$value" ] || { echo "P2/P6 fail-closed: $key is empty in .env; the image builds would fail by design. Pin the artifacts first (see README.md)." >&2; exit 1; }
done

echo 'check: compose config'
$compose config --quiet

echo 'check: stack up'
$compose up -d --build --wait --wait-timeout 300

port=$(grep -E '^PORT=' .env | cut -d= -f2-)
port=${port:-4310}
base="http://127.0.0.1:$port"

echo 'check: /api/health'
curl -fsS "$base/api/health" >/dev/null

echo 'check: auth gate (401 without token, 200 with)'
code=$(curl -s -o /dev/null -w '%{http_code}' "$base/api/session")
[ "$code" = 401 ] || { echo "expected 401 without token, got $code" >&2; exit 1; }
token=$(grep -E '^NOD_AUTH_TOKEN=' .env | cut -d= -f2-)
code=$(curl -s -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $token" "$base/api/session")
[ "$code" = 200 ] || { echo "expected 200 with token, got $code" >&2; exit 1; }

echo 'check: real web assets (no API-only placeholder)'
index=$(curl -fsS "$base/")
case "$index" in
  *"API-only build"*) echo 'FAIL: placeholder index.html is being served (P2 regression).' >&2; exit 1 ;;
  *"/assets/"*) ;;
  *) echo 'FAIL: index.html references no hashed /assets/ entry.' >&2; exit 1 ;;
esac

echo 'check: PASS'
