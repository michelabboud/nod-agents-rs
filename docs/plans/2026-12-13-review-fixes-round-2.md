# Fix round 2 for the 1.36.6 review

Dev mode: mvp (default, none declared). Owner's instruction: "fix all gaps and issues … eventually fix it all", development by Ari through hexe, lanes in parallel.

**Threat sketch.** Single-owner, self-hosted server. Assets: provider credentials, private files, conversation history. The realistic risks here are data loss and duplicated side effects from races and crashes, a keep-out folder rule silently dropped, and data sent to the upstream vendor. No new network surface.

Findings: `docs/reviews/2026-12-13-f1-f26-fixes-review.md`. Three lanes, no shared files. Each starts from the same commit; the coordinator runs the PostgreSQL suite, merges and reviews.

| Lane | Files it owns | Findings |
|---|---|---|
| **core** | `nod-runtime/**`, `nod-server/src/{thread,artifacts,objects,db}.rs`, `nod-server/tests/{phase4_runtime,fresh_boot}.rs` | F2, F3, F4, F6, F7, F13, F16, F24, hidden messages, stale token on later model steps, trigger gap |
| **services** | every other file in `nod-server` and `nod-providers` | F9, F10, F11 (server), F12, F14, F15, F21, catalog credential write-back, lost rotated token, fractional expiry |
| **client** | `nod-desktop/**`, `.github/**`, `docker*`, `Dockerfile`, `deployment/**`, `README.md`, `docs/self-host.md` | F5, F11 (desktop), F17, F18, F20, F22 (desktop), F25, F26 |

Order after the lanes: merge → full checklist → focused review of the fixes → close-out.
