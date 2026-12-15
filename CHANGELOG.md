# Changelog

Newest first. Each version has a `checkpoint/<version>` tag. Versions before 1.36.3 are described by their commits (`git log`).

## 1.36.10 — 2026-12-15

Plans 01–06 from [PLAN.md](PLAN.md), executed as slices with independent reviews after each wave. Follow-ups that remain open are in [BACKLOG.md](BACKLOG.md).

### Added
- **Bots.** Named bots with their own chats, memory, schedules, and workspace folders (`/api/bots`), including pass cards between chats and screened starter themes. Bot work runs as its own workspace user, and bot replies never leak into the owner's channels or main chat.
- **Skills management.** Learned skills can be previewed, saved, restored, and forgotten from settings, with private links hidden in previews.
- **The effort setting works.** The level picked per model is clamped to what the model supports and sent on every provider request format, including the Claude CLI summarizer and the background curator.

### Fixed
- **The server stops cleanly.** On SIGTERM/ctrl-c it stops streams and running work at once, waits at most 10 seconds for requests to finish, and a second signal forces exit; a signal during startup is no longer lost.
- **Keyless local model servers** (Ollama, LM Studio, llama.cpp) connect and can be selected without a key, and a saved key can be cleared without deleting the connection.
- **Token refreshes are kept immediately.** A rotated sign-in token is saved before anything else happens, so a crash no longer loses it (a crash inside that single save can still need a new sign-in).
- **Housekeeping runs itself:** expired uploads are swept on a schedule, old session copies are pruned (newest five, 30 days), stray `.nod-*.tmp` files are cleaned, and a cancelled schedule run's browser session is cleared even if the caller or the process dies in between (durable outbox + retry sweep).
- **Safer tool use:** reading commands run after an action with an unknown result (a deterministic shell guard decides what "reading" means); database and service errors no longer reach the model in their original wording; speech and browser failures with unknown outcome say so; a dismissed question is recorded for the next turn; a waiting turn is logged once; nothing is appended to a cleared chat; a confirmed cross-origin redirect carrying a body is refused and says the first request already ran; interrupted-action notices name the actual app and action; refusals from chat apps say the desktop can approve.
- **Strict request fields:** the three broken web routes (message attachments, onboarding profile, phone offer) work again, and mutating routes refuse unknown fields instead of ignoring them. Message text is capped at 100,000 characters, uploads refuse extra form fields, and a stale cleared-chat stamp now also stops the approval fast path.

### Changed
- Docker CI runs on pull requests and smoke-tests the app and browser images with synthetic bundles.
- The development stage is declared `mvp` in [PLAN.md](PLAN.md), with graduation criteria in [docs/release-checklist.md](docs/release-checklist.md).

## 1.36.9 — 2026-12-14

### Fixed
- **Setup finishes.** "Start chatting" at the end of onboarding did nothing: the server ignored the request and answered as if it had worked. It now completes setup and opens the chat, and the chat's first load writes the greeting before it answers. Without a usable model it sends you back to the model step (409 with `step: "brain"`).
- `PATCH /api/account` refuses fields it does not know, and `false` for the fields that can only be switched on, instead of accepting and ignoring them. `usageData` and `traces` are still accepted and forced off, as since 1.36.8.

### Changed
- When setup finishes for the first time, the owner gets a monthly spending limit of 200 USD, as in the original, unless a spending limit was already saved. It can be changed or removed in the settings.
- `POST /api/account/welcome` only writes the greeting: it takes an empty body, answers `{ok: true}` instead of the session, answers 409 before setup is finished, and waits for the greeting before it replies. It no longer completes setup itself.

### Reviewed
- Reviewed by Opus 5.5 as the fallback reviewer because Astra had no allowance: no blocking findings ([review](docs/reviews/2026-12-14-1.36.9-review.md)). The follow-ups are in [BACKLOG.md](BACKLOG.md).

## 1.36.8 — 2026-12-13

Fixes for the findings of the 1.36.6 review, done in three rounds. The evidence is in [docs/reviews](docs/reviews/).

### Fixed
- **Conversations survive crashes.** Session entries are saved in the same transaction as the answer, so a crash can no longer lose a turn or bring a compacted one back. A session log that grew too large is archived and repaired, not replaced.
- **Actions are not repeated.** When an action was sent but its result is unknown, the assistant says so and does not send it again. After Stop, a failure or a restart it also knows which actions completed.
- **Approvals show the whole request.** The confirmation of a request to a connected service names the account and shows the full body. Approvals of such requests that were waiting before this version expire and must be asked again.
- **Attachments arrive.** Messages sent through the API keep their attachments, files sent with a final answer stay available, and a message keeps its text when its attachment is deleted.
- **Background jobs stop when they lose their claim**, so a second worker cannot repeat their work.
- **Models:** a refreshed sign-in is kept, an incomplete model list no longer replaces a good one, and a configured backup model counts as ready. Models of custom servers can be selected, and adding a server again without a key keeps the saved one.
- **Settings** changed at the same moment in two places no longer overwrite each other.
- **Desktop:** sent messages are not duplicated or lost during a refresh, older history can always be reached, cards show their content, and an existing database is never given new credentials.
- **Vault:** the correct key is accepted when saved sign-ins are the only stored secrets and the key check is missing.

### Changed
- Nothing is sent to the upstream vendor: analytics, trace sharing, feedback and onboarding email are off, whatever the saved settings say.
- Evaluation scenarios must contain at least one check that can fail.
- The self-host installer takes the image version from `VERSION`. Docker CI starts the real Compose stack and checks that a message survives recreating the containers.

## 1.36.7 — 2026-12-12
- Add the QA plan and the full code review of 1.36.6.

## 1.36.6 — 2026-12-12
- Stop sharing data with the upstream vendor. Fix model setup answering 409.

## 1.36.5 — 2026-12-12
- Read subscription model lists, so an OpenAI subscription shows its models.

## 1.36.4 — 2026-12-12
- Fix the session response so the web app opens.

## 1.36.3 — 2026-12-11
- Rewrite the README around the current state.
