# Plan 05: Strict Route Audit, CI/Docker & Governance

- **Dev mode:** `mvp`
- **Status:** `ready`
- **Written:** `2026-12-14`
- **Backlog items closed:** `BACKLOG.md` lines 13, 38–41, 45–46 (7 items)
- **Upstream reference (for Slice 5A):** `/home/michel/projects/nod` (`src/server/audio-messages.ts:22-42`, `src/web/pages/chat.tsx:1840-1858`, `src/server/onboarding-profile.ts:22-51, 161`, `src/server/phone-offer.ts:132-135`, `src/server/preferences.ts:24`, `src/server/account.ts`)

## Execution Order

- **Slices 5B** (`.github/workflows/ci-docker.yml`) and **5C** (docs/governance) are completely independent and can run immediately in parallel.
- **Slice 5A** touches `crates/nod-server/src/{lib,account}.rs`; run it after Plans 02–04 so there are no merge conflicts on `lib.rs` / `account.rs`.

---

## Slice 5A: Fix Broken Web-Client Routes & Enforce Strict Request Validation (`BACKLOG.md:13`)

- **Owned files:**
  - `crates/nod-server/src/lib.rs` (`305-341`, `603-799`, `829-1057`, `1070-1358`, `1360-1505`)
  - `crates/nod-server/src/account.rs` (`370-476`, `773-800`, `838-905`, `921-1065`)
  - `crates/nod-server/src/channel_settings.rs` (`1459-1620`)
  - `crates/nod-server/src/artifacts.rs` (`750-803`, `remove`)
  - `crates/nod-server/src/vault.rs`, `tasks.rs`, `schedules.rs`, `models.rs`, `integrations.rs`, `memory.rs`, `learned_skills.rs` (only if adding the shared empty-or-`{}` body guard to bodyless mutating routes)
  - `crates/nod-desktop/src/client.rs` (check `POST /api/messages` attachment payload compatibility)
  - `crates/nod-server/tests/phase1.rs` (or new `crates/nod-server/tests/route_strictness.rs`)
  - `docs/parity-audit.md` (update the 2026-12-14 correction banner once replayed)

- **Critical finding from the audit:** 3 mutating routes are actively broken or mismatch the web client today (same defect class as `PATCH /api/account` in 1.36.9):
  1. **`POST /api/messages` (`lib.rs:1070-1358`):**
     - Web client (`chat.tsx:1840-1858`) sends `threadId`, `chatClearedAt`, `clientMessageId`, `text`, `displayText`, `attachmentIds`, `replyToMessageId`, `replyQuote`, `seenMessageId`, `verificationRequestId`, `questionAnswer`, `cardChoice`, `approvalAnswer`.
     - Rust `SubmitRequest` (`lib.rs:1070-1088`) lacks `deny_unknown_fields` and omits **`attachmentIds`** (expecting `attachments` instead, so web file attachments are silently dropped!) plus **`threadId`**, **`chatClearedAt`**, **`replyQuote`**, **`seenMessageId`**, **`verificationRequestId`**, and **`cardChoice`**.
  2. **`POST /api/onboarding/profile` (`account.rs:874-887`):**
     - Web client (`steps/about.tsx:357-360`) sends `{ scope?, roles, roleText?, whoFor?, companySize?, jobs, jobsText? }` expecting `{ ok: true, shared: boolean }`.
     - Rust ignores all 7 fields, reads `timeZone`/`locale`/`hourCycle`, never writes `about/onboarding` memory (`onboarding-profile.ts:161`), and returns `Preferences`.
  3. **`POST /api/phone-offer` (`account.rs:889-905`):**
     - Web client (`phone-offer.tsx:36`) sends `{ choice: "telegram" | "whatsapp" | "not_now" }` expecting `{ ok: true }`.
     - Rust reads `dismissed: bool`, ignores `choice`, and returns `Preferences`.

- **Exact changes:**
  1. **Fix `POST /api/messages` (`lib.rs:1070-1358`):**
     - Add `#[serde(deny_unknown_fields)]` to `SubmitRequest` and `ApprovalAnswerInput`.
     - Match upstream `messageInput.strict()` (`audio-messages.ts:22-42`): add `attachmentIds`, `threadId`, `chatClearedAt`, `replyQuote`, `seenMessageId`, `verificationRequestId`, `cardChoice` (check `nod-desktop/src/client.rs` and existing tests to see whether `attachments` vs `attachmentIds` is used by `nod-desktop` — support `attachmentIds` matching web client and migrate `nod-desktop` + Rust tests if `attachments` was a Rust-only drift, or check upstream `audio-messages.ts:22-42` so `SubmitRequest` matches upstream strictly).
     - Wire `threadId`, `chatClearedAt`, `replyQuote`, `seenMessageId` into `thread::SubmitUserMessageOptions` (matching `speech.rs:1768-1776`), and handle `verificationRequestId` and `cardChoice` parity.
  2. **Fix `POST /api/onboarding/profile` (`account.rs:874-887`):**
     - Implement upstream `profileInput.strict()` (`onboarding-profile.ts:22-51`): validate `{ scope?, roles, roleText?, whoFor?, companySize?, jobs, jobsText? }` with `deny_unknown_fields`, persist the `about/onboarding` memory note (matching `onboarding-profile.ts:161`; forced no-telemetry `shared: false`), and return `{ "ok": true, "shared": false }`.
  3. **Fix `POST /api/phone-offer` (`account.rs:889-905`):**
     - Implement upstream `{ choice: "telegram" | "whatsapp" | "not_now" }` strict schema (`phone-offer.ts:132-135`), update `phone_offer_dismissed` / clear `phone_offer_turn`, and return `{ "ok": true }`.
  4. **Enforce strict fields on all remaining non-strict mutating routes:**
     - `lib.rs`: add `#[serde(deny_unknown_fields)]` to `AccessRequest` (`:305`), `ReactionRequest` (`:603`, require `"reaction"` key present and string|null), `ResetRequest` (`:652`), `RestartContextRequest` (`:735`); add strict allowlist (`["optionIds"]`) + reject non-string elements in `POST /api/interactions/{id}/select` (`:829`).
     - `account.rs`:
       - `POST /api/account/survey-seen` (`:773`): strict keys (`["survey"]` / upstream fields), validate survey ID format, return `{ "ok": true }` (check if any test/client expects `SessionResponse` before changing response shape; if Rust tests assert `body["settings"]`, check upstream first and document).
       - `PATCH /api/preferences` (`:370-476, 838-872`): add strict field allowlist matching upstream `preferencesSchema.strict()` (`preferences.ts:24`), align length caps (`4000`), reject `null` on non-nullable fields, verify whether `computerUse` is sent by `nod-desktop`/web before rejecting or keeping.
       - `POST /api/onboarding/updates-email` (`:949-1014`): enforce strict top-level keys (`["email", "profile"]` per `updatesEmailInput.strict()`) and strict `profile` keys (`fixedProfileInput.strict()`), rejecting non-object `profile` with `400`.
     - `channel_settings.rs` (`:1459-1620`): replace raw `Bytes` ignore-body pattern on `POST .../reconnect`, `POST .../telegram/pairing`, `POST .../whatsapp/phone`, and `DELETE /api/channel-settings/{provider}` with strict empty-or-`{}` JSON check.
     - `artifacts.rs` (`:750-803`): reject unexpected multipart field names (`name != "file"`) with `400` instead of silently skipping.
     - Bodyless mutating routes (14 routes: `lib.rs:1360,1437,1496`; `account.rs:921,937,1044,1053,1062`; `artifacts::remove`; `vault::delete`; `tasks::stop`; `schedules::{stop_run,delete}`; `models::{delete,oauth_cancel,refresh}`; `integrations::disconnect`; `memory::{forget,archive}`; `learned_skills::forget`): extract with a shared `EmptyOrEmptyObject` helper (accepts empty body or `{}` so web `post(...)` works, rejects any non-empty object/unknown fields with `400`).
     - `models.rs` (`:3373-3405`): reject non-string `provider`/`key` in `add_endpoint` with `400` (if not already tightened in Plan 03 Slice 3B).

- **Tests & audit update:**
  - Add a route-strictness test suite replaying real web-client payloads for `POST /api/messages` (including `attachmentIds`), `POST /api/onboarding/profile`, `POST /api/phone-offer`, and verifying `400 Bad Request` on unknown fields for every tightened mutating route.
  - Update the `2026-12-14` correction banner in `docs/parity-audit.md` once all routes pass web-replay verification.

- **Verification:**
  ```bash
  CARGO_INCREMENTAL=0 TEST_DATABASE_URL=postgresql://nod:nod-local@127.0.0.1:54329/nod \
    cargo test --locked -p nod-server -- --ignored
  CARGO_INCREMENTAL=0 cargo test --locked -p nod-desktop
  ```

---

## Slice 5B: Docker CI on Pull Requests & Browser-Worker Smoke Test (`BACKLOG.md:38, 39`)

- **Owned files:**
  - `.github/workflows/ci-docker.yml`

- **Exact changes:**
  1. **Run Docker CI on pull requests (`BACKLOG.md:38`):**
     - Add `pull_request:` to `on:` in `.github/workflows/ci-docker.yml:3-6` (matching `.github/workflows/ci.yml`), triggered on changes to `Dockerfile`, `docker-compose.yml`, `deployment/**`, `Cargo.toml`, `Cargo.lock`, `VERSION`, `.github/workflows/ci-docker.yml`, or `crates/**` (or all PRs to `main`).
  2. **Smoke-test the `browser` worker container (`BACKLOG.md:39`):**
     - In `.github/workflows/ci-docker.yml` (alongside the existing synthetic web-asset tarball fixture at `:36-59`):
       - Build a synthetic `nod-browser` fixture tarball containing `/app/src/providers/container-browser/xvfb.sh` (executable stub) and `/app/worker.mjs` (minimal Node script creating a Unix socket at `/data/control.sock` and staying alive cleanly on `SIGTERM`), compute its SHA-256, and serve it over the local CI HTTP server (`NOD_BROWSER_BUNDLE_URL` + `NOD_BROWSER_BUNDLE_SHA256`).
       - Build both `app` and `browser` images (`compose.sh ... build --pull app browser`) so `deployment/self-host/Dockerfile.browser` extraction, SHA-256 verification, and entrypoint wiring are tested in CI.
       - Start `postgres`, `browser`, and `app` (removing `--no-deps` from `browser` dependency or starting `postgres browser` then `app --no-deps`), verify `browser` reaches Compose `service_healthy` (`/data/control.sock`), and verify `app` starts cleanly alongside it.
       - Document in workflow comments that this exercises `Dockerfile.browser` build, SHA-256 check, and healthcheck socket wiring, while full Chromium rendering remains an owner manual check.

- **Verification:**
  - Validate YAML syntax (`python3 -c 'import yaml; yaml.safe_load(open(".github/workflows/ci-docker.yml"))'`).
  - Run a local check of the synthetic browser tarball + `Dockerfile.browser` build if Docker daemon is available (note: push/PR to GitHub verifies hosted runner execution).

---

## Slice 5C: Owner Manual QA Runbook, Pre-`v*` Review Gate & Governance (`BACKLOG.md:40, 41, 45, 46`)

- **Owned files:**
  - `docs/release-checklist.md` (new)
  - `README.md`
  - `PLAN.md`

- **Exact deliverables:**
  1. Create `docs/release-checklist.md` containing:
     - **Owner-only manual checks (`BACKLOG.md:40`):** runnable checklists & sign-off template for (a) live-model evals, (b) windowed `nod-desktop` GPUI smoke across target OSes (referencing `docs/qa-plan.md:326-348`), (c) real WhatsApp linked-device pairing, and (d) real pinned browser worker smoke.
     - **Pre-`v*` high deep review gate (`BACKLOG.md:41`):** mandatory deep audit scope, independent reviewer requirements (e.g. `ari-astra` + `ari-sol-deep` / cross-model high effort), and pass criteria before cutting any `v*` tag (not required for `checkpoint/*` tags).
     - **Owner GitHub repository settings (`BACKLOG.md:45`):** action item to enable **Settings → Code security → Private vulnerability reporting** on `github.com/michelabboud/nod-agents-rs` so `SECURITY.md:5` ("Security → Report a vulnerability") works live.
  2. Declare the project development stage (`BACKLOG.md:46`) explicitly in `README.md` and `PLAN.md` (`Development stage: mvp` — matching `docs/plans/2026-12-13-review-fixes-round-2.md:3` and current review baseline, with note on criteria to graduate to `production`).

- **Verification:**
  - Confirm `docs/release-checklist.md`, `README.md`, and `PLAN.md` cross-links resolve cleanly and match `SECURITY.md` and `docs/qa-plan.md`.

---

## Stop / Escalate If

- Changing `POST /api/messages` (`attachments` -> `attachmentIds`), `POST /api/account/survey-seen` response shape, or `PATCH /api/preferences` `computerUse` breaks `crates/nod-desktop/src/client.rs` (check `nod-desktop` expectations before changing shared wire schemas, and escalate if `nod-desktop` and `src/web` conflict).
- Hosted Docker runner behavior in `ci-docker.yml` needs `host.docker.internal` adjustments that cannot be tested locally.
