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
