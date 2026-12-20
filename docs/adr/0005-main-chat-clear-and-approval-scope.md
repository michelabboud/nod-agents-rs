# 0005 · Main chat history and approval scope

Accepted 2026-12-20.

## Context

A thread holds several model sessions. Clearing the main conversation must
preserve bot and task context. A pending append may arrive after the clear.
The existing thread restart marker also represents broader recovery actions.

An owner can delegate a request to a task, grant standing authority to a
schedule, or require a prompt before a site read. A read classification alone
does not establish authorization for those operations.

## Decisions

Add a nullable `threads.main_chat_restarted_at` column. Existing rows need no
backfill. Use the later of this timestamp and the thread restart timestamp for
the main session. Other sessions use the original thread timestamp. Apply
the same choice when reading history, writing the append and validating
the context used for settlement. Preserve the separate transcript marker
and the original thread restart timestamps. An older binary would ignore
the new column, so avoid downgrading after a main chat clear.

Evaluate delegated work against its originating request. A background write
needs current authority covering that action. Refuse an uncovered background
write without prompting. Check the evidence again before executing a
previously evaluated action. A site rule requiring a prompt calls for a
single confirmation bound to the requested read. A prohibition or an
unavailable policy check must stop the read.

## Verification

Exercise pending appends, task and bot history, stale submissions, expired
authority, explicit denials and one-time approval in the relevant regression
suites. Track the candidate and outstanding owner checks in the release record.

## Worker integration

Only a new, independent task created by the observer starts in its own
ordinary background session. The parent retains the observer tool set.
The child keeps the event origin and must still satisfy the saved evidence
check for writes. Other child turns retain the normal inheritance rule.

An approval resume carries the originating task revision. Move the current
task pointer only if it still points to the turn being resumed. When a
linked turn is claimed, apply only the revision that turn received. A
newer owner edit must remain pending until its own turn runs.
