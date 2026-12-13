# Self-hosting with Docker Compose

This document describes the Phase 6 slice 2 self-host stack: the
multi-stage `Dockerfile` at the repository root builds only
`nod-server` (cargo-chef dependency cook, then the release
binary), and `docker-compose.yml` runs it beside PostgreSQL as
the `app` and `postgres` services. The runtime image is Debian
slim (the binary is glibc-linked, so Alpine/musl is not an
option), runs as the non-root `nod` user, and carries only
`ca-certificates` and `curl` beside the binary.

The slice is complete when a clean machine reaches
`GET /api/health` → `{"ok":true}`. That endpoint answers 200 only
when `SELECT 1` succeeds against PostgreSQL; with the database
down it answers 503 while the process stays up, by design. The
schema needs no migrate step: it is applied idempotently in
process at boot.

> **Always name the file.** The development database lives in
> `docker-compose.yaml`; the self-host stack lives in
> `docker-compose.yml`. Compose picks the `.yaml` file by
> default, so every command below passes
> `-f docker-compose.yml` explicitly. The two stacks are
> separate Compose projects with separate volumes.

## Quickstart

You need Docker Engine with Compose v2, and host port 4310 free.
The first build is slow: it cooks the dependency layer and
compiles the server crates. Later builds reuse those layers.

```sh
# 1. Secrets live in a project .env (Compose reads it for variable
#    interpolation). Never commit it; keep it owner-only. The
#    password below feeds both POSTGRES_PASSWORD and the app's
#    DATABASE_URL, so the two stay consistent.
if [ ! -e .env ]; then
  umask 077
  printf 'NOD_POSTGRES_PASSWORD=%s\n' "$(openssl rand -hex 32)" > .env
fi
chmod 600 .env

# 2. Build and start the app + Postgres stack.
docker compose -f docker-compose.yml up -d --build

# 3. Wait for the app to report healthy, then read the access link.
docker compose -f docker-compose.yml ps
docker compose -f docker-compose.yml logs app
```

The log ends with a ready line of the form
`Nod is ready at http://0.0.0.0:4310/#access=<key>`. That key is a
credential (see Security notes). In a browser, use the loopback
host instead of `0.0.0.0`:

```text
http://127.0.0.1:4310/#access=<key-from-the-logs>
```

Verify the stack directly:

```sh
curl -fsS http://127.0.0.1:4310/api/health   # {"ok":true}
```

Stop the stack without deleting data:

```sh
docker compose -f docker-compose.yml down   # volumes are kept
```

Plain `docker compose up -d postgres` still works exactly as
before: it is the development database (project
`nod-agents-rs-local`, published on `127.0.0.1:54329`) serving a
server run on the host. It is a different stack from this one.

The image is tagged `nod-agents-rs:${NOD_VERSION:-1.36.7}` from
the `VERSION` file value passed as a build argument; set
`NOD_VERSION` in your `.env` when `VERSION` moves.

In this build, outbound telemetry, traces, feedback intake, and
onboarding email delivery to `n8n.cloud` endpoints are disabled by
default regardless of persisted settings or environment flags.

## Environment variables

The image sets `NOD_HOST=0.0.0.0`, `PORT=4310`,
`NOD_DATA_ROOT=/data`, `NOD_WEB_ROOT=/app/dist/web` and
`NODE_ENV=production`; compose repeats that wiring explicitly.
The variables you supply yourself are interpolated from your
shell or the project `.env` into the `app` service:

| Variable | Default in this stack | Notes |
| --- | --- | --- |
| `NOD_POSTGRES_PASSWORD` | `nod-local` | Development-grade fallback matching `.env.example`. Set a strong generated value (`openssl rand -hex 32`) for anything beyond a local machine. The same value feeds the database password and `DATABASE_URL`, so set it once in `.env`. |
| `NOD_VAULT_KEY` | empty | Forwarded to the app; never baked into the image. When empty, the vault key comes from the key store under the data root. If you set it, back it up separately from the volumes: losing it makes vault data unreadable. |
| `NOD_PUBLIC_URL` | empty | Forwarded to the app. Bare public origin such as `https://nod.example.com`; must be an HTTPS URL or an HTTP localhost URL. Set it only together with a TLS terminator (see Security notes); it becomes the allowed `Host` authority. |
| `DATABASE_URL` | set by compose | Points at the bundled `postgres` service on the compose network (`postgres:5432`); no host port is published for the database in this stack. |
| `DATABASE_POOL_MAX` | `12` | Positive whole number. |

`NOD_AUTH_TOKEN` is **not** forwarded by `docker-compose.yml`,
so putting it in `.env` has no effect on this stack: sign-in
uses the auto-generated access key under `/data` (next sections).
To use a >=43-character bearer token instead, add
`NOD_AUTH_TOKEN: ${NOD_AUTH_TOKEN:-}` to the `app` environment in
your own compose override.

Model-provider keys are not part of this compose contract either.
If you need them, add them to the `app` service environment in
your own override — never build them into the image.

`NODE_ENV=production` (set by image and compose) disables the
development conversation reset. `NOD_HOST=0.0.0.0` is correct
*inside* the container: without it the published port cannot
reach a loopback-bound listener. It does not widen the host
bind, which stays on loopback (next section).

## Published port and the Host rule

Compose publishes `127.0.0.1:4310:4310` — loopback only, and the
*same* port number on both sides. This is load-bearing. With no
`NOD_PUBLIC_URL`, the server allows exactly the `Host` values
`localhost:4310`, `127.0.0.1:4310` and `[::1]:4310`
(`allowed_hosts` in `crates/nod-server/src/access.rs`, built from
`PORT`). Publishing a different host port such as `8080:4310`
still passes the unauthenticated `/api/health` probe, but every
protected API route then answers 403 from a browser. Either keep
the same-number loopback publish, or front the app with a TLS
terminator and set `NOD_PUBLIC_URL` to its public origin (a
later Caddy slice will drop the publish; see Limitations).

## Volumes, backup and restore

The project name is pinned to `nod-agents-rs` in
`docker-compose.yml`, so the two named volumes are
`nod-agents-rs_nod-data` and `nod-agents-rs_postgres-data`:

| Volume | Mount | Contents |
| --- | --- | --- |
| `nod-agents-rs_postgres-data` | `/var/lib/postgresql/data` on `postgres` | The database itself. No host port is published in this stack. |
| `nod-agents-rs_nod-data` | `/data` on `app` | The file access key (`access-key`, mode 0600), the vault key store when `NOD_VAULT_KEY` is unset, `workspaces/`, `speech/`, `artifacts/` and `trace-key`. |

There are no backup scripts in this slice, so back up manually.
A consistent backup is the database dump plus both volumes plus
your `.env` — the access key and vault key store inside
`nod-data` are worthless without the matching database and vice
versa:

```sh
docker compose -f docker-compose.yml stop app
docker compose -f docker-compose.yml exec postgres \
  pg_dump -U nod -d nod -Fc > backup.dump
docker compose -f docker-compose.yml stop postgres
docker run --rm -v nod-agents-rs_nod-data:/data:ro \
  -v "$PWD":/backup postgres:17-alpine@sha256:cc4e2396139bef278ab10859a6c70354cdf388d845381a01ca0aadce12f104c0 \
  tar czf /backup/nod-data.tgz -C /data .
docker run --rm -v nod-agents-rs_postgres-data:/var/lib/postgresql/data:ro \
  -v "$PWD":/backup postgres:17-alpine@sha256:cc4e2396139bef278ab10859a6c70354cdf388d845381a01ca0aadce12f104c0 \
  tar czf /backup/postgres-data.tgz -C /var/lib/postgresql/data .
# Keep backup.dump, both tarballs and .env (chmod 600) together.
```

To restore, start from an empty project (no existing volumes)
and restore the same `.env`. For the database pick exactly one
path: unpack `postgres-data.tgz` into the fresh volume, or start
PostgreSQL on a fresh volume and load the dump with
`pg_restore --exit-on-error backup.dump`. Unpack `nod-data.tgz`
into the fresh `nod-data` volume either way, then
`docker compose -f docker-compose.yml up -d`. Restoring into
volumes that already hold a different install is not supported.
`docker compose -f docker-compose.yml down -v` destroys both
volumes and everything in them, including the access key.

## Web assets

This repository has no web client build yet, so the image ships
an honest placeholder at `/app/dist/web/index.html`, generated
inside the builder. The server is already able to serve a real
client from `NOD_WEB_ROOT` (`/app/dist/web` in the image): a
missing `index.html` warns and falls back to API-only plain 404s
for document paths, while the placeholder satisfies the check
and is served at `/`. Until the Vite client port lands, treat
this deployment as API-only. When the client exists it will enter
through its own build stage, not the host build context — the
image build does not need a host `dist/` directory. The browser
UI is not the desktop shell; see the next section.

## Desktop alternative

For single-machine local use, the desktop shell in
`crates/nod-desktop` is the alternative to this stack: its
bundled-launch mode spawns a sibling `nod-server` binary on
loopback with a per-launch token (see the desktop section of
[README.md](../README.md) and
[docs/desktop-decision.md](desktop-decision.md)). Note that local
desktop mode still takes `DATABASE_URL` from the desktop process
environment — embedded PostgreSQL provisioning is not part of
that slice — and a real-database windowed run remains an
owner-run smoke test.

## Security notes

- **Loopback bind by default.** The app is published on the host
  loopback interface only, and PostgreSQL publishes no host port
  at all in this stack. Do not widen the app publish to
  `0.0.0.0` on an internet-facing host: there is no TLS in this
  slice (Caddy parity is a later slice). Reach it from elsewhere
  through an SSH tunnel, a private network, or your own TLS
  reverse proxy — and only then set `NOD_PUBLIC_URL` to the
  public HTTPS origin.
- **Override the default database password.** This stack ships
  with the development fallback `nod-local`. On any machine
  beyond a local test, set `NOD_POSTGRES_PASSWORD` to a generated
  secret in `.env` before first start.
- **Secrets stay out of the image.** `NOD_POSTGRES_PASSWORD`,
  `NOD_VAULT_KEY` and any provider keys exist only in the
  project `.env` (mode 0600, never committed) and the container
  environment. The build context excludes `.env` (see
  `.dockerignore`); never pass a secret as a build argument.
- **The ready-line access key is a credential.** Anyone holding
  the `#access=` link from `docker compose -f docker-compose.yml
  logs app` can sign in. Treat log output accordingly. Rotating
  it means removing the `access-key` file from the `nod-data`
  volume while the app is stopped; a fresh key (persisted in
  that file) is generated on next boot. Setting `NOD_AUTH_TOKEN`
  would avoid the file key, but this compose file does not
  forward it — see the environment table.
- **No Docker socket in the app container.** The image ships no
  Docker CLI and compose mounts no socket, so the
  browser/workspace container features fail closed as
  unavailable in this deployment. That is the safe default for
  this slice.
- **Health is unauthenticated.** `GET /api/health` sits outside
  the authenticated router and reveals only database
  reachability. Loopback-only publishing keeps that acceptable.

## Limitations of this slice

- No Caddy or HTTPS profile yet; no checked-in backup/restore
  scripts (use the manual procedure above).
- Browser and workspace container tools unavailable (see
  Security notes).
- CI builds the image as a smoke test on pushes to `main`
  (`.github/workflows/ci-docker.yml`); it does not push to any
  registry. A multi-arch release workflow on `VERSION` tags is
  future work.
