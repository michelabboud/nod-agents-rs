# Contributing

## Setup

The Rust toolchain is pinned in [rust-toolchain.toml](rust-toolchain.toml). You need Docker for the development database. To build the desktop app on Linux, install the development packages listed in the [CI workflow](.github/workflows/ci.yml).

```sh
# Create .env from the example if you haven't configured this checkout.
cp -n .env.example .env
docker compose -f docker-compose.yaml up -d --wait postgres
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

Run the ignored tests against a dedicated, disposable PostgreSQL instance. Set `TEST_DATABASE_URL` to its connection string and use a role that can create test databases. The example command assumes the database at port 54329 is dedicated to testing.

## Conventions

- Behaviour follows the upstream Nod unless a decision in `docs/adr/` or the parity audit says otherwise.
- Keep the crate boundaries in [ARCHITECTURE.md](ARCHITECTURE.md).
- A fix comes with a test that fails without it. Tests remove the files they create.
- A new direct dependency needs a reason, a check of its health and advisories, and a note under `docs/reports/`.
- [VERSION](VERSION) is the product version. Update the workspace version in `Cargo.toml`, refresh `Cargo.lock` with `cargo update --workspace`, and update the image defaults in `docker-compose.yml` and the history in `CHANGELOG.md`. CI checks the workspace and Compose versions. The tag `checkpoint/<VERSION>` marks a finished task. A `v<VERSION>` tag is a release tag.
- AI-assisted commits carry a `Co-Authored-By` trailer.

Contributions are licensed under Apache-2.0.
