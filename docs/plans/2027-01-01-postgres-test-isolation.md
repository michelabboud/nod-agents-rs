# PostgreSQL tests: stop them from racing on one shared database

Status: proposed, not approved. Plan only, no code in this change.
Base: `06e0e91` (1.37.3).
Sources: [BACKLOG.md](../../BACKLOG.md), the 2026-12-17 item on `tests/phase1.rs` and the 2026-12-20 item on
`phase4_runtime`, and [CI run 52179424199](https://github.com/michelabboud/nod-agents-rs/actions/runs/52179424199).

## What's missing

The "Tier 2 Postgres tests" step runs the ignored tests in parallel against one database. Almost every test calls
`initialize_database`, which replays the whole schema, `ALTER TABLE` statements included, under advisory lock 727272727.
Three symptoms are recorded:

| Test | Symptom | Where |
|---|---|---|
| `models::tests::rotated_token_committed_to_vault_immediately_despite_downstream_failure` | got the generic database error where it expects "lock timeout" | CI on `06e0e91`, a documentation commit |
| `tests/phase1.rs` | deadlock: the binary never finishes | BACKLOG, 2026-12-17 |
| `phase4_runtime::wake_check_changed_resumes_task_with_precheck_summary` | failed once in 129 with four threads | BACKLOG, 2026-12-20 |

The likely cause of the first one, from reading the code: the test gives its own pool a 250 ms `lock_timeout` and blocks
one `vault_app_grants` row. `Models::change` reads `model_connections` before it reaches that row. If another test's
`ALTER TABLE model_connections` holds or waits for that table at that moment, the read times out first and comes back as
the generic message. This has not been reproduced. The cause of the third one is unknown.

## Why it matters

`release.yml` refuses a tag whose CI run did not pass, so a random failure can block a release. A real regression is also
easy to wave away as "the flaky one".

## What would change

1. Reproduce first: run the `models` tests in a loop next to a second connection that repeats the schema statements.
2. Test support only: create one migrated template database per test run, then give each test its own copy with
   `CREATE DATABASE ... TEMPLATE`. `tests/fresh_boot.rs` already has guarded helpers that create and drop probe
   databases.
3. Move the tests over file by file, starting with `phase1.rs`, `models.rs` and `phase4_runtime.rs`.
4. Keep `tests/fresh_boot.rs` as it is, since it checks the migration itself.
5. Recheck the third symptom once the databases are separate. If it still fails, it is a real race in wake/resume and
   gets its own fix.

**Owned files:** test modules and test support under `crates/nod-server/`. No production code, no weakened assertion, no
new dependency.

## How it would be tested

- The reproduction from step 1 fails before the change and passes after it.
- `cargo test -p nod-server --locked -- --ignored` passes 20 times in a row with default threads, and once on a database
  that already holds data.
- The full gate in [README.md](README.md#standard-verification-gate).

## Open decisions

1. Separate databases, or `--test-threads=1` in CI as a stopgap. The stopgap is one line but slower, and it leaves the
   race in place for local runs.
2. Whether the template approach may require `CREATE DATABASE` rights for every PostgreSQL test. Today only
   `fresh_boot.rs` needs them.
