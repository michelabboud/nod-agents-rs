# Backlog

Work that was found or postponed and is not done. One line per item: date, source, status. A line leaves this file only when the work is done or the owner drops it.

## Defects and limits

- 2026-12-13 · round 2 review · open — **Local model servers without a key** (Ollama, LM Studio, llama.cpp) can be connected but never become usable, because the model check requires a credential.
- 2026-12-13 · round 2 review · open — **Archived session copies are never deleted.** Each repair of an oversized session keeps the old copy in `private_objects`. Decide how many to keep and for how long.
- 2026-12-13 · round 1 review · open — **The artifact sweep only runs when the owner deletes a file.** Uploads that were never sent stay on disk until then. Run it on a schedule.
- 2026-12-13 · models lane · open — **A crash or restart during a token refresh can still need a new sign-in.** If the process ends after the provider accepted the old refresh token and before the new one is saved, the new one is lost. Stop and cancel are handled.
- 2026-12-13 · services lane · open — **Schedules: a cancellation during the cleanup after a run** can leave the browser session uncleared until the next run.
- 2026-12-13 · round 1 review · accepted — **History requests with only a timestamp** skip messages that share that exact timestamp. Clients that send timestamp and id are not affected.

## Verification gaps

- 2026-12-13 · round 2 review · open — **The Docker workflow only runs after a push to `main`.** A pull request that breaks the image is noticed after the merge.
- 2026-12-13 · client lane · open — **The Docker smoke test does not start the browser worker.** It needs the separately pinned browser bundle.
- 2026-12-11 · README · open — **Manual checks only the owner can run:** live model evals, the desktop window, a real WhatsApp pairing, a real browser worker.
- 2026-12-13 · coordinator · open — **Before the first `v*` release, run a high deep review** of everything since the port. `checkpoint/*` tags do not need one.

## Ideas

- 2026-12-13 · coordinator · open — Turn on GitHub private vulnerability reporting for this repository. `SECURITY.md` refers to it.
- 2026-12-13 · coordinator · open — Declare a development stage for the project. Reviews currently assume MVP.
