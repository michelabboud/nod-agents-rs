# Deterministic evaluation fixtures

Each `*.json` file here is one recorded scenario replayed by
`nod_server::evals` through the real `nod-runtime` turn executor.
Recorded steps supply model responses and `tools` supplies the scripted
registry. Replay needs no database, network, or live models.

## Format (version 1)

Top level:

- `version` (required, must be `1`), `id` (required, non-empty),
  `description` (optional).
- `context`: `history` (`[{role, text}]`), `user_text`,
  `system_prompt`, `session_entries` (native session log; when
  non-empty it replaces `history`), `context_window` (compaction
  budget input), `owner_message_count`, `retry_count`,
  `fence_token` (0/absent normalizes to 1), `delegate_child`
  (run as a delegate child turn).
- `tool_defs`: model-facing tool definitions (`ToolDef` shape;
  include an object `parameters` schema — argument validation
  runs against it).
- `tools`: scripted registry, one entry per tool name:
  `{"name": "...", "kind": "completed"|"failed", "text": "..."}`,
  `{"name": "...", "kind": "app_confirmation"}` (approval gate),
  `{"name": "...", "kind": "waiting", "reason": "approval"|"question"|"credentials", "message": ..., "browser_handoff": ...}`,
  or `{"name": "...", "kind": "final", "text": "..."}`.
  Unscripted tools fail closed as unavailable.
- `steps`: recorded model outcomes, replayed in order:
  `{"outcome": {"kind": "text", "text": "...", "usage": {...}}}`,
  `{"outcome": {"kind": "tool_calls", "calls": [{"id", "name", "arguments"}]}}`,
  `{"outcome": {"kind": "failed", "failure": {"kind": "rate_limited", "status": 429}}}`,
  `{"outcome": {"kind": "waiting", "waiting": {...}}}`,
  `{"outcome": {"kind": "transport_error", "message": "..."}}`,
  `{"outcome": {"kind": "cancelled"}}`.
  Asking for more steps than recorded fails the scenario
  (`fixture_exhausted` check) instead of falling back.
- `steer_pushes`: `[{"on_step": 1, "text": "..."}]` — pushed onto
  the turn's steer queue during that 1-based model step.
- `summarizer`: `{"kind": "returns", "summary": "..."}` or
  `{"kind": "fails", "failure": {...}}`. Absent disables compaction.
- `expect`: assertions, each present field becomes a named check:
  `settle` (`succeeded|failed|cancelled|interrupted|retry|waiting`),
  `assistant_text` (`{"mode": "exact"|"contains"|"regex", ...}`),
  `failure_kind`, `waiting_reason`, `tool_calls` (names in dispatch
  order), `model_steps`, `steered_seen`, `usage`
  (`input_tokens`/`output_tokens`, checked fields only),
  `ran_non_read_tool`, `compaction` (`entries_appended`,
  `summary_contains`), `history_contains` / `history_not_contains`
  (last captured step), `tool_results_seen`, `summarizer_calls`.

## Corpus

- `01-simple-reply.json` — plain text turn.
- `02-tool-loop-completed.json` — tool result feeds the next step.
- `03-tool-call-approval-gate.json` — `appConfirmation` pauses
  as waiting/approval with the call held.
- `04-overflow-compaction-retry.json` — `ContextTooLarge`
  triggers a keep-nothing compaction and a retry step that sees
  the summary.
- `05-steer-acknowledgment.json` — a steered owner message
  reaches the next step and the reply acknowledges it.
- `06-delegate-child-turn.json` — a delegate child turn
  completes inside its step cap.
- `07`-`15` — failure-taxonomy scenarios (write-tool loop,
  transient/permanent failure classification, empty-text
  failure, ask-user waiting, terminal final dispatch, tool
  failure recovery, delegate cap exceeded).

Budget-triggered (pre-request) compaction is covered by a unit
test in `src/evals.rs` instead of a fixture, because it needs
multi-kilobyte filler history; the overflow fixture above keeps
this directory readable.

## Running

```text
cargo test --locked -p nod-server --test evals
cargo run --locked -p nod-server --bin nod-evals -- run crates/nod-server/evals/fixtures
```

The suite report (`SuiteReport` JSON) is deterministic: sorted
fixture order, no timestamps or run-specific IDs. See the
[eval guide](../../../docs/evals.md#running-the-recorded-harness) for
report commands.
