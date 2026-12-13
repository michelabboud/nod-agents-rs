# 0001 — Record the session append in the settlement transaction

**Status:** accepted, 2026-12-13

## Context
A settled turn is written to `messages` and `turns` in one transaction. Its model-context entries are appended to the session log (one object in `private_objects`) afterwards. A crash in between loses the turn from model context. Guessing the missing entries from message order loses replies when turns queue up, and duplicates them when a late append arrives or after compaction.

## Decision
Settlement inserts the exact session entries into a `session_appends` table in its own transaction. Applying them writes the session object and deletes the applied rows in one transaction, in insertion order. Every load of a session applies pending rows first. Both the object and the rows live in PostgreSQL, so one transaction covers them and no identifier matching is needed.

## Alternatives rejected
- **Reconcile from `messages` by order or identifier.** It cannot tell "never appended" from "compacted away".
- **Write the session log before settlement.** A failed settlement would leave context for a turn that never happened.
- **Store applied identifiers inside the log.** The list grows without limit and must survive every rebase.

## Consequences
One additive table. A session with pending rows costs one extra write at its next load. Turns that were lost before this change are not recovered.

**2026-12-13.** Cancellation and recovery also queue the visible turn messages and interruption notice in the transaction that closes the turn. A waiting turn appends its new notice and removes any newly hidden confirmation from the model context. Its previous settlement already recorded the visible messages.
