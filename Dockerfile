# nod-server self-host image (Phase 6 slice 2, Part A).
#
# Multi-stage: cargo-chef builder (pinned Rust 1.100.0, bookworm/glibc)
# -> debian bookworm-slim runtime, non-root user.
# Builder and runtime Debian releases match so glibc symbols align;
# the binary is dynamically linked glibc-only, so no Alpine/musl runtime.
#
# Web assets: no frontend build ships in this repo yet. The build stage
# generates a placeholder dist/web/index.html so the server runs in
# API-only mode (serving /api/; document paths plain-404). When a real
# Vite client lands, replace the placeholder step with a node builder
# stage that produces dist/web — do not copy a host-built dist/ in.
# (README note deferred: README edits are outside this slice's files.)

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
# Stub sources so workspace metadata resolution succeeds on manifests alone;
# the real sources overwrite these in the build stage.
RUN for crate in nod-shared nod-ports nod-providers nod-runtime; do \
      mkdir -p "crates/$crate/src" && touch "crates/$crate/src/lib.rs"; \
    done \
 && for crate in nod-server nod-desktop; do \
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
RUN cargo build --release --locked -p nod-server \
 && mkdir -p dist/web \
 && printf '%s\n' '<!doctype html><title>Nod</title><p>API-only build: web client not included in this image yet. The API is available under /api/.</p>' > dist/web/index.html

# --- runtime: debian-slim, non-root -----------------------------------------
FROM debian:bookworm-slim@sha256:e67eeead736ff7bbe258ef088bff683635c561b1fcfefad0806c1df4ab49ce0e AS runtime
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates curl \
 && rm -rf /var/lib/apt/lists/* \
 && useradd --system --uid 10001 --create-home --home-dir /home/nod nod \
 && mkdir -p /app/dist/web /data \
 && chown -R nod:nod /app /data
WORKDIR /app
COPY --from=build --chown=nod:nod /app/target/release/nod-server /app/nod-server
COPY --from=build --chown=nod:nod /app/dist/web /app/dist/web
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
LABEL org.opencontainers.image.title="nod-agents-rs server" \
      org.opencontainers.image.version="${NOD_VERSION}" \
      org.opencontainers.image.source="https://github.com/michelabboud/nod-agents-rs"
ENTRYPOINT ["/app/nod-server"]
