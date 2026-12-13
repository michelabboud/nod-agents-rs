# Self-host deployment (P3–P9)

Operator scripts and sidecar definitions for the
`docker-compose.yml` stack at the repo root. Ports are adapted
from upstream `n8n-io/nod` `deployment/self-host/` (Apache-2.0;
see `NOTICE`) to this repo's layout: compose file at
`../../docker-compose.yml`, app service named `app`, data root
`/data` (volume `nod-data`), setup env at `./.env`.

## Quick start

```sh
cd deployment/self-host
sh setup.sh        # generates .env (0600) with fresh secrets
# Set the pinned web and browser artifact inputs in .env (see below).
sh install.sh      # setup + build + up --wait
sh check.sh        # config/health/auth/assets smoke
```

The installer reads the current checkout's `VERSION` for the image tags
and the app's OCI version label. Use `sh compose.sh --env-file .env`
for direct Compose commands with the same version resolution.

HTTPS: set `NOD_PUBLIC_URL=https://<domain>` in `.env`, then
`sh install.sh --https` (Caddy profile, port 443).

Backup/restore: `sh backup.sh /abs/path`, `sh restore.sh
/abs/path <new-project-name>` (bundled-DB only, upstream guards
kept).

## Pinned artifact inputs (fail-closed, owner-supplied)

Two image builds refuse to proceed without pinned, checksummed
inputs. There is deliberately no placeholder/stub fallback:

- **P2 web assets** (`NOD_WEB_ARTIFACT_URL` +
  `NOD_WEB_ARTIFACT_SHA256`): tarball whose root holds
  `index.html` + hashed assets (the contents of upstream's
  `dist/web`). Produce it from the upstream frontend build and
  pin URL + sha256 in `.env`. CI substitutes a local smoke
  fixture (`.github/workflows/ci-docker.yml`).
- **P6 browser bundle** (`NOD_BROWSER_BUNDLE_URL` +
  `NOD_BROWSER_BUNDLE_SHA256`): tarball mirroring upstream's
  esbuild `/out` tree (`worker.mjs`, `bridge.mjs`,
  `agent-browser` binary, `chromium.sh`, `xvfb.sh` — layout in
  `Dockerfile.browser`). Producing it is an owner-run release
  step from upstream sources (W5 SEAM-DESIGN keeps the TS
  frontend upstream).

Workspace image remainders: upstream's `rtk` Rust build and
yt-dlp/workspace-artifact Python venvs build from input files
in its `src/providers/docker/` tree; they land as pinned
build-arg fetches when that extraction exists (never host
copies). Base tooling + the network guardian are ported.

## Rows closed / classified here

- P2 real web assets — fail-closed artifact stage (Dockerfile).
- P3 env parity — this `.env.example` (upstream names) +
  `:?`-required secrets in compose. Per-knob server-vs-compose
  ownership is annotated in the example file.
- P4 volumes — `nod-data`, `workspace-data` (double-mounted at
  `/data/workspaces` + `/workspace`), `workspace-tools`,
  `browser-data`, `https-data/config`, `postgres-data`.
- P5 Caddy HTTPS profile — `https` service + `Caddyfile`
  (proxy target `app:4310`).
- P6 sidecars — `runtime` (upstream `docker-proxy.mjs`
  allowlist, unmodified behavior), `browser`, `workspace`,
  `workspace-network`; `DOCKER_HOST` + container-name envs on
  the app. Tier-2 verification against the proxy allowlist is
  the integration gate for this slice.
- P7 hardening — `read_only`, `cap_drop: [ALL]`,
  `no-new-privileges`, `pids_limit`, `mem_limit` knobs,
  `init`, segmented networks (backend/control internal) on
  app/runtime/browser/workspace; postgres partial (see the
  deviation note in `docker-compose.yml`).
- P8 operator scripts — `setup.sh`, `backup.sh`, `restore.sh`,
  `install.sh`, `check.sh` (healthcheck.mjs is subsumed by the
  image `HEALTHCHECK` + `check.sh`).
- P9 registry/multi-arch publishing — **CLASSIFY-SEAM-EXTERNAL**:
  blocked on the owner registry decision (registry choice,
  credentials, tag policy), not code. Pinned design for that
  slice: buildx amd64+arm64 push on VERSION tag with the OCI
  labels the Dockerfile already carries, plus a
  bundle.mjs-equivalent private-bundle export as the offline
  path. `ci-docker.yml` builds the app image and smoke-tests authenticated
  chat persistence in an isolated Compose project.
