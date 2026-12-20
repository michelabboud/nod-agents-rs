# 0004 · Desktop storage, request limits and cancellation

Accepted 2026-12-20 for the release repairs. See the [re-review](../reviews/2026-12-20-release-gate-rereview-9bd83fc.md).

## Context

A local desktop session can handle sensitive attachments and credentials.
The server handles concurrent chat resets, memory writes and large uploads.
A failed operation must leave the owner able to retry with the same data.

## Decisions

- Use the explicit profile environment override, then the confirmed local
  directory, then the platform default. Save the choice before launching.
  Passing the path to launch avoids mutating the environment of a running
  multithreaded application.
- Desktop requests connect directly to the configured server and reject
  redirects. Configure the final address. Installations that depend on an
  HTTP proxy for the desktop connection need direct connectivity.
- Stage downloads in a fresh per-file directory. Unix creation modes are
  0700 for the directory and 0600 for the file. On Windows the user's
  temporary directory supplies inherited permissions. The cache owns staged
  files and removes them on replacement, eviction and normal shutdown.
  Copy Path is temporary. Save As is the durable copy.
- Apply request limits at extraction. Vault import allows 5,000,000 bytes,
  other Vault routes and link-open events allow 16 KiB. Feedback submissions
  allow 7 MiB, reports 256 KiB and other feedback routes 1 MiB. A request
  over its limit gets HTTP 413 before JSON parsing.
- Reset takes the private object writer lock before reading memory. It
  signals cancellation only for turns the transaction actually cancelled,
  after commit. A rollback leaves live workers running. Web chat clear
  uses the same ordering and preserves the conversation history in search.
- Use a Windows job object to constrain artifact process memory and user CPU
  time. Fail startup if the host cannot assign the job. Unix keeps its
  resource limits. The Windows job does not implement a file-size quota.
