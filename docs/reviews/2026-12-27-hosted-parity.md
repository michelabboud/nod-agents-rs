# Hosted compatibility review, 2026-12-27

CONFIRMED 5 review findings · REFUTED 0 · UNVERIFIED live providers, installed clients and platform behavior

One MVP maintenance batch from Rust commit `1e800cc9565bde8cf75a5befb56d9ab8c7ab480d`.
Upstream reference `e8e32558ad572e42f807d4af7c6bf869ae969e3a`.
See the [comparison](../reports/2026-12-27-nod-upstream.md) and
[decision](../adr/0006-hosted-parity.md). The source comparison concerns
the nine missing methods. Matching all payloads on existing routes and
launching the new frontend are separate qualifications.

## Evidence before repair

The coordinator replayed regression tests on a Git archive of the base with
test additions. Five failures across four test targets reproduced the missing
goal after compaction, absent scheduled outbox row, absent delivery field,
Chrome GET returning 404 and artifact PUT returning 405. The replay used a
private Unix socket and disposable PostgreSQL. Its expected failure log is
red.log. The first integrated build then failed in the supervisor on the
async callback lifetime. The callback now owns its arguments and returns
a sendable future. That failed build is retained in unit.log.

## Independent review and coordinator decisions

Mechanical and deep reviewers independently read Git tree
`a14e18125dd9eee6d6b78707a70b93b05435596e` against the base. This was a
source review in a shared workspace. Neither reviewer ran builds or verified
test receipts. Both returned. Individual token use and timing were unavailable.
The coordinator confirmed the following against the working tree and tested
the initial revisions on tree `37d53eede5c09131996b9b871c40958ca5e09529`.
Both reviewers rechecked the changes on tree `732ffa979ef6b8ce30bb309e613a32452cb38d22`.
The mechanical reviewer identified one additional caption issue. The coordinator
checked the fix in the final source tree `75e6f668bf31aaaefbd8a2dd61713845e7aa184f`.

| Finding | Disposition |
|---|---|
| Scheduled attachments dropped behind a sent caption | Resolve owner and thread files with a combined size bound. Send an explicit notice for missing files and report incomplete delivery. Exercise captioned, attachment-only and missing files. |
| An archived conversation could still deliver | Recheck the visible message, text, attachments, active thread, channel identity and current permission at the sending transition. The archived case must never invoke the synthetic post. |
| Disabling saving hid existing notes | Keep existing notes in the index and query results with chat and expiry filtering. Test the disabled setting separately. |
| Compaction could outlive the turn deadline | Start the timer before compaction. Bound initial, overflow and between-step summaries. The hanging summary test checks that no model step starts. |
| Telegram dropped the caption on a rejected file | Preserve the caption before the fallback notice on local size rejection or explicit refusal. A local HTTP stand-in verified both outcomes. |

## Coverage boundaries

The timer observes model and tool completions. The Rust agent port does not
expose upstream streaming progress. A single call without a completed step can
still hit the inactivity deadline. The continuity record is bounded and omits
long or sensitive-looking excerpts. It cannot guarantee lossless recall.
Direct requests use saved notes, without a new search of other chat transcripts.

Synthetic Telegram HTTP tests exercise a partial refusal and a new transport
resuming the remaining text. PostgreSQL tests exercise the durable retry
state separately. Ambiguous sends never authorize a retry. No live messaging,
new email retry policy, personal Chrome bridge, web bundle upgrade, release
or installed profile migration was performed. The email checks cover the
existing scheduled-write authority and uncertain-result paths only.

## Final verification, 2026-12-28

The tested source is commit `4dc80ae1ef2e5e407eb5f817b98398f66aafa05b`
(gate/1.37.3). The checkpoint adds documentation only. Cargo ran locked
and offline, with one isolated build directory on disk. Host load delayed
starts. The first database run had 289 passes and one failure. The late
append test expected a single history entry. It now verifies separate
summary and record roles, exactly one retained request, no old reply in
the record and no duplicate after reload. The focused replay passed before
the full rerun. Clippy initially rejected two pattern matches. Explicit
filters retain the status and channel allowlists.

| Check | Result | Evidence |
|---|---|---|
| Default workspace suite | 1,420 passed, 290 ignored, zero failures | unit-caption.log |
| Ignored tests on disposable PostgreSQL 18, serial | 290 passed, zero failures | final-pg-1.log |
| Workspace Clippy, all targets, warnings denied | Exit 0, existing Cargo manifest warnings | clippy-caption.log |
| Formatting and Git whitespace checks | Exit 0 | Coordinator execution |
| Recorded evaluations | 15 passed | final-evals.log |

The coordinator retained 14,594,048 bytes under the ignored directory
`.local/parity-1e800cc`, including the failed runs, replay source and
database log. Removed the disposable PostgreSQL container and anonymous
volume after shutdown. Cargo removed 15,555 files in the isolated build
directory, measured at 11,841,404,928 allocated bytes beforehand. Other
jobs shared the disk, so the host free-space change is not attributed to
this run. The main worktree, rescue branches, partial work and unrelated
local scripts are preserved.
