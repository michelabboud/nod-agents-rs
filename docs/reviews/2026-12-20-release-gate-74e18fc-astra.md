# Astra review of 74e18fc

**Hold.** Hexe #7012, ari-astra, gpt-6.3-astra xhigh. Read-only review
of `510aa06..74e18fc`. No runtime checks.

Final delivery works for an already linked task. A scheduled turn can
create its task after claim (`tasks.rs:3165`). The stale snapshot prevents
settlement (`thread.rs:16800`). A later answer can also become the selected
parent of a timed check (`tasks.rs:3569`). This can lose the task or link
the wrong one. The regression checks only revision 1. Both issues are major.
The changed queries retain owner scoping.
