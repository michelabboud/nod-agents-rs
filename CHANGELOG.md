# Changelog

Newest first. Each version has a `checkpoint/<version>` tag. Versions before 1.36.3 are described by their commits (`git log`).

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
