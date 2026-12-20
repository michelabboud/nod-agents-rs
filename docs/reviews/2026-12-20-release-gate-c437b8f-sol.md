# Sol review of 1.36.43

**Hold.** Hexe #6994, ari-sol-deep, gpt-6.2-sol xhigh, fresh context,
read-only comparison of `a566646..c437b8f70e42f3c17758a90a4bcee9b5cc180077`.
This is the coordinator's summary. The reviewer inspected the repair scope
and documented access and privacy requirements without running Rust tests.

| Priority | Finding at the reviewed revision |
|---|---|
| Major | Ask-first and never both stop the read. Server `thread.rs:12536` and runtime `executor.rs:1749` need a real approval path. |
| Major | The browser reviewer uses an unusable primary even when chat has a usable backup. Compare server `thread.rs:319` and `thread/model_review.rs:95`. |
| Minor | The stop handler dropped support for JSON subtypes ending in `+json` in server `lib.rs:2224`. |
| Minor | Vault delete uses the shared body reader with a 1 MiB limit instead of the documented 16 KiB in server `vault.rs:2441`. |

Sol also noted limited relay and schedule error details, invalid IDs in
the mutation tests, and limited late sign-in coverage. The inspected approval
cards, transports, credential filtering, disabled upstream data collection,
task and quote handling, desktop and artifact changes appeared consistent
with the repair goals. A JavaScript check covered 23 patterns and 41 cases.
The separate Astra report identified a failure-path masking omission and
history and authority issues. Those observations remain open for this SHA.
Neither reviewer certified the whole port or the owner-only checks.
