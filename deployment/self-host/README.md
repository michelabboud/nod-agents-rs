# Self-host deployment

This directory contains the operator scripts and browser image definition
for the [self-host Compose stack](../../docker-compose.yml). The scripts
are adapted from Nod's upstream deployment tooling under the Apache
License 2.0. See [NOTICE](../../NOTICE) for attribution and the
[operator guide](../../docs/self-host.md) for prerequisites, ports,
configuration, and backup and restore.

## Quickstart

```sh
cd deployment/self-host
sh setup.sh
# Set the pinned web and browser artifact inputs in .env.
sh install.sh
sh check.sh
```

Setup creates an owner-only `.env` with fresh secrets or reuses an existing
one. The installer builds and starts the stack from the checkout.
It reads [VERSION](../../VERSION) for the image tags and the Open
Container Initiative (OCI) version label. Use
`sh compose.sh --env-file .env` for direct Compose commands with the same
version resolution.

For HTTPS, set `NOD_PUBLIC_URL=https://<your-domain>` in `.env`, then run
`sh install.sh --https`. The [Caddyfile](Caddyfile) proxies to
`app:<PORT>` inside the Compose stack.

## Pinned artifact inputs

Both images require a tarball URL and its SHA-256 checksum. The operator
supplies the production tarballs.

- **Web assets** (`NOD_WEB_ARTIFACT_URL`, `NOD_WEB_ARTIFACT_SHA256`).
  Build the upstream web client at the commit in `NOD_WEB_VERSION` from
  [.env.example](.env.example). Archive the contents of `dist/web` with
  `index.html` and the hashed assets at the archive root.
- **Browser bundle** (`NOD_BROWSER_BUNDLE_URL`, `NOD_BROWSER_BUNDLE_SHA256`).
  Archive the upstream worker's output with `worker.mjs`, `bridge.mjs`,
  the `agent-browser` binary, `chromium.sh`, and `xvfb.sh` at the archive
  root. See [Dockerfile.browser](Dockerfile.browser) for the layout.

The [Docker CI workflow](../../.github/workflows/ci-docker.yml) substitutes
synthetic fixtures. The
[release checklist](../../docs/release-checklist.md#14-real-pinned-browser-worker-smoke)
covers verification of the real Chromium bundle.

## Stack services and publishing

[Dockerfile.workspace](../../docker/Dockerfile.workspace) installs the
`nod-artifacts` command, the Python artifact fallback, the video tools,
and the workspace network guardian. The workspace files are mounted at
`/data/workspaces` in the app and `/workspace` in the workspace container.

The [Compose file](../../docker-compose.yml) defines the private database
and runtime control networks, volume mounts, and service restrictions.
The runtime service applies the [Docker proxy allowlist](docker-proxy.mjs)
for browser and workspace operations.

The [release build](../../.github/workflows/release.yml) produces archives
of unsigned binaries. It is separate from the self-host installer and
does not publish multi-architecture images or an offline Compose bundle.
