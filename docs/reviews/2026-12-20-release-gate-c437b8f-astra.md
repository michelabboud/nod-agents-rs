# Astra review of 1.36.43

**Hold.** Hexe #6993, ari-astra, gpt-6.3-astra xhigh, fresh context,
read-only comparison of `a566646..c437b8f70e42f3c17758a90a4bcee9b5cc180077`.
This is the coordinator's summary. The reviewer inspected the repair scope,
including the documented access and privacy requirements, without executing Rust tests.

| Priority | Finding at the reviewed revision |
|---|---|
| Blocker | Confirmed failures use the environment filter alone before persistence and prompt construction. See server `approvals.rs:3124`. No actual disclosure was observed. |
| Major | Main chat clear writes a thread-wide timestamp also used by bot and task history in server `thread.rs:3154,4757`. |
| Major | Server `approvals.rs:1835` refuses background actions before evaluating schedule authority. Review owner-delegated task semantics too. |
| Major | Public fetch and navigation refuse ask-first reads without a confirmation path in server `thread.rs:12536` and runtime `executor.rs:1749`. |
| Major | Model selection still accepts incompatible saved endpoints. The reviewer can pick a primary skipped by chat. See server `models.rs:1696` and `thread/model_review.rs:95`. |
| Major | Claude relay and some schedule failures lack actionable categories. See providers `agent.rs:849` and server `schedules.rs:99`. |

Astra found the workspace command and deadline, approval details, Telegram,
direct transports, webhook resolution, memory reset, polling, provider turn
handling, task identifiers, sign-in, file isolation, quote evidence, desktop
staging, schemas and subtitle rounding consistent with the intended repairs
on inspected paths. The forwarding and deletion test used invalid IDs that
could independently explain the result. Windows enforcement, real providers,
owner sign-off and the full pre-tag review remain outside this receipt.
