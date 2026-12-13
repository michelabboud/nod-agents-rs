# Contributing

## Setup

Rust is pinned in `rust-toolchain.toml`. You need Docker for the development database, and the X11/Wayland libraries listed in `.github/workflows/ci.yml` for the desktop app on Linux.

```sh
cp .env.example .env
docker compose -f docker-compose.yaml up -d postgres
cargo run --locked -p nod-server --bin nod-server
```

## Checks before a commit

```sh
cargo fmt --all --check
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo test --locked --workspace
TEST_DATABASE_URL=postgresql://nod:nod-local@127.0.0.1:54329/nod \
  cargo test --locked -p nod-server -- --ignored
cargo run --locked -p nod-server --bin nod-evals -- run crates/nod-server/evals/fixtures
```

The database tests write to the database you name. Use a disposable one, never the database of a server you use.

## Conventions

- Behaviour follows the upstream Nod unless a decision in `docs/adr/` or the parity audit says otherwise.
- Keep the crate boundaries in [ARCHITECTURE.md](ARCHITECTURE.md).
- A fix comes with a test that fails without it. Tests remove the files they create.
- A new direct dependency needs a reason, a check of its health and advisories, and a note under `docs/reports/`.
- `VERSION` is the product version. Update it together with the version in `Cargo.toml` (then run `cargo update --workspace`), the Compose defaults and `CHANGELOG.md`. CI checks all of them except the changelog. The tag `checkpoint/<VERSION>` marks each finished task.
- AI-assisted commits carry a `Co-Authored-By` trailer.

Contributions are licensed under Apache-2.0.
