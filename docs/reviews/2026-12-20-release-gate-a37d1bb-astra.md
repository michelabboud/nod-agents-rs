# Astra review of the first 1.36.44 candidate

**Hold.** Hexe #7003, ari-astra, gpt-6.3-astra xhigh. Fresh read-only
inspection of the changes from `c437b8f` to
`a37d1bb574a987e16e5948ba58448265c63a7594`. This is the coordinator's
summary. No tests, builds or owner checks were performed by the reviewer.

The coordinator confirmed these paths at the reviewed revision.

- Production integration preflight treats a public fetch as a connected
  action. The test uses a no-op preflight. See server `integrations.rs:6245`.
- The approval resume insert loses the parent task identifier. See server
  `approvals.rs:3324`.
- The dispatcher ignores standing instructions on events and owner rule
  evidence for background actions. See server `thread.rs:12479`.
- Executor failure masking works, but confirmation preflight failures use
  a different persistence path in server `approvals.rs:3435`. No actual
  credential disclosure was observed.

The reviewer found the main history marker, model fallback, inspected
error categories, stop media types and Vault limit consistent with the
requested repairs. Late sign-in test coverage was limited. The full
release review and owner checks remain separate.
