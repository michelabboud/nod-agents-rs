# nod-server self-host image (Phase 6 slice 2, Part A).
#
# Multi-stage: cargo-chef builder (pinned Rust 1.100.0, bookworm/glibc)
# -> debian bookworm-slim runtime, non-root user.
# Builder and runtime Debian releases match so glibc symbols align;
# the binary is dynamically linked glibc-only, so no Alpine/musl runtime.
#
# Web assets (P2, gap-4): fail-closed pinned-artifact stage. The
# build requires --build-arg NOD_WEB_ARTIFACT_URL (tarball whose root
# holds index.html + hashed assets, i.e. the contents of dist/web)
# and --build-arg NOD_WEB_ARTIFACT_SHA256; a missing or mismatched
# artifact fails the build. There is NO placeholder fallback: an
# API-only image must never silently ship as if it served the SPA.
# NOD_WEB_VERSION defaults to the upstream n8n-io/nod commit the
# pinned artifact is built from (6cd4e579, slice 6H); the artifact
# URL and sha256 above stay required and fail-closed either way.
# Swap point (W5 stays SEAM-DESIGN): if the frontend source is ever
# vendored into this repo, this fetch stage becomes a local
# `vite build` stage (the upstream Dockerfile shape) with no other
# change here. Never copy a host-built dist/ into the context.

# --- web-assets: fetch + verify the pinned dist/web artifact (P2) ----------
FROM debian:bookworm-slim@sha256:e67eeead736ff7bbe258ef088bff683635c561b1fcfefad0806c1df4ab49ce0e AS web-assets
ARG NOD_WEB_ARTIFACT_URL=""
ARG NOD_WEB_ARTIFACT_SHA256=""
ARG NOD_WEB_VERSION="6cd4e5791bd30702f39fbd2e9e92258218f80e59"
RUN apt-get update -o Acquire::Retries=3 -o Acquire::http::Timeout=30 -o Acquire::https::Timeout=30 \
 && apt-get install -o Acquire::Retries=3 -o Acquire::http::Timeout=30 -o Acquire::https::Timeout=30 -y --no-install-recommends ca-certificates curl \
 && rm -rf /var/lib/apt/lists/* \
 && if [ -z "$NOD_WEB_ARTIFACT_URL" ] || [ -z "$NOD_WEB_ARTIFACT_SHA256" ]; then \
      echo "P2 fail-closed: pass --build-arg NOD_WEB_ARTIFACT_URL and --build-arg NOD_WEB_ARTIFACT_SHA256 (pinned dist/web tarball + sha256). No placeholder fallback exists." >&2; \
      exit 1; \
    fi \
 && curl -fsSL "$NOD_WEB_ARTIFACT_URL" -o /tmp/web-assets.tar.gz \
 && printf '%s  %s\n' "$NOD_WEB_ARTIFACT_SHA256" /tmp/web-assets.tar.gz | sha256sum -c - \
 && mkdir -p /out \
 && tar -xzf /tmp/web-assets.tar.gz -C /out \
 && test -f /out/index.html

# --- chef: prepare the dependency recipe from manifests only ---------------
FROM rust:1.100.0-slim-bookworm@sha256:bb875b0f8ce726053e259034848c471840e96bfe591fd52556178ae9a05e6126 AS chef
WORKDIR /app
RUN cargo install cargo-chef --locked --version 0.1.78
COPY Cargo.toml Cargo.lock rust-toolchain.toml ./
COPY crates/nod-shared/Cargo.toml crates/nod-shared/Cargo.toml
COPY crates/nod-ports/Cargo.toml crates/nod-ports/Cargo.toml
COPY crates/nod-providers/Cargo.toml crates/nod-providers/Cargo.toml
COPY crates/nod-runtime/Cargo.toml crates/nod-runtime/Cargo.toml
COPY crates/nod-server/Cargo.toml crates/nod-server/Cargo.toml
COPY crates/nod-desktop/Cargo.toml crates/nod-desktop/Cargo.toml
COPY crates/nod-artifacts/Cargo.toml crates/nod-artifacts/Cargo.toml
# Stub sources so workspace metadata resolution succeeds on manifests alone;
# the real sources overwrite these in the build stage.
RUN for crate in nod-shared nod-ports nod-providers nod-runtime; do \
      mkdir -p "crates/$crate/src" && touch "crates/$crate/src/lib.rs"; \
    done \
 && for crate in nod-server nod-desktop nod-artifacts; do \
      mkdir -p "crates/$crate/src" \
      && touch "crates/$crate/src/lib.rs" "crates/$crate/src/main.rs"; \
    done
RUN cargo chef prepare --recipe-path recipe.json

# --- cook: compile dependencies only (cached layer) -------------------------
FROM chef AS cook
COPY --from=chef /app/recipe.json recipe.json
RUN cargo chef cook --recipe-path recipe.json --release -p nod-server

# --- build: the nod-server binary only (never the GPUI desktop crate) -------
FROM cook AS build
COPY . .
# Real web assets from the verified P2 stage (fail-closed above);
# copied after the context so no host dist/ can shadow them.
COPY --from=web-assets /out ./dist/web
RUN cargo build --release --locked -p nod-server

# The official Docker Hub multi-platform index for docker:29.10.2-cli.
FROM docker:29.10.2-cli@sha256:ecf051c00bf817e3c992848bfbf239024020e83198fad7a304f2f5cb329c361e AS docker-cli

# --- runtime: debian-slim, non-root -----------------------------------------
FROM debian:bookworm-slim@sha256:e67eeead736ff7bbe258ef088bff683635c561b1fcfefad0806c1df4ab49ce0e AS runtime
RUN apt-get update -o Acquire::Retries=3 -o Acquire::http::Timeout=30 -o Acquire::https::Timeout=30 \
 && apt-get install -o Acquire::Retries=3 -o Acquire::http::Timeout=30 -o Acquire::https::Timeout=30 -y --no-install-recommends ca-certificates curl \
 && rm -rf /var/lib/apt/lists/* \
 && useradd --system --uid 10001 --create-home --home-dir /home/nod nod \
 && mkdir -p /app/dist/web /data \
 && chown -R nod:nod /app /data
WORKDIR /app
COPY --from=build --chown=nod:nod /app/target/release/nod-server /app/nod-server
COPY --from=build --chown=nod:nod /app/dist/web /app/dist/web
# The workspace and browser bridges call docker exec through DOCKER_HOST.
COPY --from=docker-cli /usr/local/bin/docker /usr/local/bin/docker
ENV NOD_HOST=0.0.0.0 \
    PORT=4310 \
    NOD_DATA_ROOT=/data \
    NOD_WEB_ROOT=/app/dist/web \
    NODE_ENV=production \
    DATABASE_POOL_MAX=12
USER nod
EXPOSE 4310
# /api/health is unauthenticated, outside the protected router, and returns
# 200 {"ok":true} only when SELECT 1 succeeds (503 when the DB is down).
HEALTHCHECK --interval=10s --timeout=3s --retries=12 --start-period=15s \
  CMD curl -fsS "http://127.0.0.1:${PORT}/api/health" || exit 1
# OCI labels on the published image; the version comes from the VERSION file
# via --build-arg NOD_VERSION (compose passes it). Declared here, in the
# final stage, because metadata instructions before the first FROM are
# invalid. Kept last so a version bump does not bust the COPY layers.
ARG NOD_VERSION
ARG NOD_WEB_VERSION="6cd4e5791bd30702f39fbd2e9e92258218f80e59"
LABEL org.opencontainers.image.title="nod-agents-rs server" \
      org.opencontainers.image.version="${NOD_VERSION}" \
      org.opencontainers.image.source="https://github.com/michelabboud/nod-agents-rs" \
      io.github.michelabboud.nod.web-version="${NOD_WEB_VERSION}"
ENTRYPOINT ["/app/nod-server"]
