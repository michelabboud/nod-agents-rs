# Startup and schedule review, 2026-12-27

CONFIRMED 4 original defects · REFUTED 0 · UNVERIFIED live deployment and cross-platform behavior

One main branch maintenance batch from `32be9dc622bdab5990fc20b209d2ed7d1a01e18c` to
`24b576c1a9752e36f7d1622298a9eebaa6a04664` (gate/1.37.2). Mode mvp.
A damaged local profile or unrelated schema must preserve personal data.
Known disconnected models must not trigger repeated failed scheduled work.

| Finding | Evidence before repair | Disposition |
|---|---|---|
| Duplicate messages table prevents upgrade | fresh_boot failed with PostgreSQL 21000 | d786ff1 checks the resolved column type |
| Unrelated private_objects column suppresses archive migration | fresh_boot failed with PostgreSQL 42703 | d786ff1 scopes the existence check to the actual table |
| Missing desktop PG_VERSION permits replacement | Test reached initdb on a synthetic damaged profile. Source then recursively cleared data on successful initialization | bce4dff removes the deletion and refuses missing markers in existing or ready profiles |
| Expired retry resumes disconnected model | Default selection failed the pause assertion | 09db8e5 checks connection state for recognized model IDs |

## Independent source reviews and coordinator ruling

Both reviewers read pinned Git objects with separate briefs and shared filesystem
access. They received coordinator test summaries and did no independent execution
or receipt verification. These are ordinary source reviews. Neither is a blind
release review. No new blocking findings. Both returned and were ruled by the
coordinator. Review tokens and individual timing unavailable. No third batch
or admissions with two outstanding batches.

- Mechanical, GPT-6.1 Sol high. Both marker cases and the missing ready cluster
  are covered. Migration checks match the ALTER targets. The schedule test
  checks explicit and default selection, unknown IDs and reconnect. Versions
  match across Cargo, lockfile, VERSION and Compose. No dependency change.
- Deep, GPT-6.1 Sol xhigh. First startup retains staged initialization. The
  conversion and backfill logic stay intact. The recurring skip still depends
  on a previous model failure (schedules.rs around 2400). Concurrent desktop
  launches and backup combinations were inspected only.

The coordinator confirmed these points in launch.rs, db.rs, models.rs and
schedules.rs. The full [upstream comparison](../reports/2026-12-27-nod-upstream.md)
tracks feature differences independently from the repair decisions.

## Coordinator validation

The tested source, workspace versions, lockfile and Compose configuration match
24b576c. Only documentation changed afterwards. On Linux, Rust 1.100.0,
Cargo locked and offline, six jobs, no incremental compilation or debug symbols.

| Check | Result |
|---|---|
| cargo fmt --all --check and git diff --check | Exit 0 |
| cargo test --workspace | 1,410 passed, 0 failed, 289 ignored |
| PostgreSQL 18.7 over a private socket, serial test threads | All 9 fresh_boot tests passed including server health. The remaining 280 ignored cases passed separately with those nine filtered out |
| nod-evals run crates/nod-server/evals/fixtures | 15 recorded scenarios passed |
| cargo clippy --workspace --all-targets -- -D warnings | Exit 0. Cargo emitted nonfatal manifest warnings about unused workspace metadata and lint inheritance |
| Cargo metadata and Compose configuration | All seven package versions and five Compose version references match 1.37.2 |
| Comparison inventory against the pinned Git range | 230 commit IDs and 973 status/path entries matched |

Local receipts are under .local/review-32be9dc. The initial two failures
are in direct-red.log. The queued Cargo invocation in red.log compiled the
repaired migration and passed. A manual SQL batch initially missed statement
separators. The corrected run executed both migrations twice with a custom
search path and preserved booleans, NULL and archive order. Desktop and
schedule failures are in desktop-red.log and model-red.log. The integrated
results are in workspace.log, boot.log, postgres.log, evals.log and clippy.log.

The coordinator retained 389,120 allocated bytes of local evidence for the
next audit. The isolated, idle target/review-32be9dc occupied 11,443,392,512
allocated bytes before cargo clean. Free space rose by 11,406,864,384 bytes
on the shared filesystem. The isolated test container and anonymous volume
were removed after log capture. Host load delayed the database suite.

Only main is checked out. No stash or active Hexe project session was found.
All 27 rescue tips match origin. The unfinished 05fb780 has the same tree
as rescue commit 199f637. Leave both histories intact. The pre-existing
untracked .muse workflows and release outputs remain outside this task.
No release, live provider run or native desktop platform certification.
