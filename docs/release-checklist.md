# Release checklist — owner checks, review gate, and governance

Use this checklist for owner-run quality assurance (QA), the review gate
before a `v*` release tag, and repository settings. Record manual results
in the [sign-off template](#4-sign-off-template). The checks follow
[docs/qa-plan.md](qa-plan.md) (§4 release evidence, §6 flake policy,
§7 live-model policy, §8 desktop release smoke) and
[docs/evals.md](evals.md). Backlog origin:
[BACKLOG.md](../BACKLOG.md) (Verification gaps and Ideas).

Apply this checklist to every `v*` release candidate. `checkpoint/*` tags
do not require the §2 review gate; they still record the §4 candidate
commit and `VERSION`.

Record the release candidate before running the checks.

- Candidate commit: `<full SHA>`
- `VERSION`: `<value of VERSION at the candidate>`
- Date and tester: `<date, name>`
- Packaged artifacts under test (desktop packages, Docker images):
  `<names and digests or build ids>`

Rules for every section:

- A row is `pass` only with recorded evidence. `fail` or `inconclusive`
  blocks the release unless the owner records a waiver in §4 with a
  reason. Never quarantine a blocker-level finding to obtain a release
  ([docs/qa-plan.md](qa-plan.md) §6).
- Keep raw reports, keys, and private data out of the repository. Commit
  only summary lines and evidence locations.

## 1. Owner-only manual checks (BACKLOG.md, Verification gaps)

### 1.1 Live-model evals

Source of truth: the owner-run manual live-model gate in
[docs/evals.md](evals.md), and [docs/qa-plan.md](qa-plan.md) §7. There is
no live runner in CI and there must never be one, including nightly CI.
The deterministic recorded-scenario harness never counts as a live
result.

1. Record the plan before running: candidate commit, provider and exact
   model, tier/suite, scenario set, repeat count, scoring method, budget
   and maximum spend, release-blocking thresholds, which provider or
   infrastructure errors may be excluded, and where private raw reports
   will live.
2. Run only with your own credentials, from your own environment. Never
   use production keys, accounts, or recipients. Never paste keys into
   fixtures, reports, or commits. Keep raw reports under `.local/`
   (gitignored) or another private location.
3. Record the scored outcome: attempts, exclusions, pass rate, spend,
   baseline comparison, and the release decision. Zero scored attempts,
   an unavailable required baseline, or an incomplete campaign is
   `inconclusive`, not `pass`. Provider or infrastructure faults are
   excluded and retried only under the pre-recorded suite policy.
4. Commit only the summary line (date, commit, model, tier,
   scenarios/attempts, pass rate, spend, private report location).

Pass criteria: the campaign completed, the pass rate meets the
pre-recorded blocking threshold, and any required baseline comparison is
recorded.

### 1.2 Windowed desktop (GPUI) smoke on every target OS

Source of truth: [docs/qa-plan.md](qa-plan.md) §8. Run the checks below
on Linux, macOS, and Windows, each with a packaged release candidate.
Build the desktop app with `cargo build --locked -p nod-desktop` (see
[README.md](../README.md)); a headless test run does not replace this
windowed smoke. Record one §4 row per OS.

| Area | Release acceptance |
|---|---|
| Installation | Fresh profile opens, local services become ready, relaunch preserves identity and data |
| Upgrade | Existing profile, messages, settings, and models survive |
| Core pages | Chat, tasks, vault, memory, and browser at desktop and narrow widths |
| Composer | Enter, multiline input, delayed sends, editing during send, retry, and duplicate submission |
| Conversation | History pagination, cancelled turn, visual-only answer, file attachment, reply, and refresh |
| Artifacts | Open, save, and copy operations against actual persisted files |
| Settings | Session loading, onboarding, model switching, sharing controls, and feedback availability |
| Recovery | Server crash, embedded PostgreSQL restart, invalid local state, and interrupted startup |
| Operating system | Protocol launch, window focus, notifications, shutdown, process cleanup, and second launch |
| Packaging | Executables, web assets, embedded PostgreSQL resources, signatures, and uninstall behavior |

Signing, notarization, packaged protocol registration, and update
behavior are `UNVERIFIED` until real release infrastructure exists
([docs/qa-plan.md](qa-plan.md) §8). Record them as such; do not mark the
row `pass` without evidence from the packaged candidate.

### 1.3 Real WhatsApp linked-device pairing

Use a real phone and a number or account the owner controls. Use a test
recipient only; never pair against production contacts.

1. Choose WhatsApp Linked in Channel settings. Wait for the linked-device
   QR code and its expiry. This is the device-linking step.
2. Complete device linking in the WhatsApp app before the code expires.
3. Send a message to Nod over the paired channel and confirm the reply
   arrives end to end.
4. Restart the server and confirm the pairing persists and the channel
   reconnects without re-pairing.
5. Cancel an unfinished pairing and confirm it stops. Disconnect the
   connected channel separately and confirm that it reports disconnected.

Record the phone platform and app version, the date, and the result in
§4. A pairing that only works against a mock or sidecar stub is
`inconclusive` for this check.

### 1.4 Real pinned browser worker smoke

Source of truth: [docs/self-host.md](self-host.md) (“Web and browser
artifacts”). The CI smoke test uses a synthetic bundle; it exercises the
image build, checksum check, and healthcheck wiring only. Full Chromium
rendering with the real pinned bundle is this manual check.

1. Set `NOD_BROWSER_BUNDLE_URL` and `NOD_BROWSER_BUNDLE_SHA256` in
   `deployment/self-host/.env` to the real pinned browser bundle (and
   `NOD_WEB_ARTIFACT_URL` / `NOD_WEB_ARTIFACT_SHA256` for the web bundle).
   Both builds require a checksum match.
2. Install or rebuild from the checkout root:
   `sh deployment/self-host/setup.sh` (if `.env` does not exist yet),
   then `sh deployment/self-host/install.sh`.
3. Confirm the browser service is healthy (Compose reports
   `healthy` for the browser's `/data/control.sock` healthcheck) and the
   app answers: `curl -fsS http://127.0.0.1:4310/api/health` returns
   `{"ok":true}`.
4. Run one real browser task end to end (open a page, read its content,
   close the session) and confirm the result reaches the chat.
5. Stop the stack and confirm no orphan browser worker process remains.

Record the bundle version or digest, the date, and the result in §4.

## 2. Pre-`v*` high deep review gate (BACKLOG.md, Verification gaps)

Before cutting any `v*` release tag, run a high deep review of everything
since the port ([BACKLOG.md](../BACKLOG.md), Verification gaps). `checkpoint/*` tags
do not require this gate.

**Scope.** The whole candidate surface, with no sampling-only pass:
server routes and strict request validation, agent runtime and tool
safety, vault, approvals, redaction, and the other rules in
[docs/06-security-invariants.md](06-security-invariants.md), providers,
desktop client, deployment and CI configuration, and documentation
claims checked against the code (including
[docs/parity-audit.md](parity-audit.md)).

**Reviewers.** At least two independent reviewers, on different models,
at high effort or above (for example `ari-astra` plus `ari-sol-deep`, or
an equivalent cross-model pair dispatched through hexe). Each review runs
in a fresh context and is a separate report. The author of the changes
under review cannot be the only reviewer. The coordinator validates
every finding against the source before disposition; an unvalidated
finding is not evidence either way.

**Pass criteria.** All of the following hold on the recorded candidate
commit:

1. Both review reports are delivered and recorded under
   [docs/reviews/](../docs/reviews/).
2. Zero open blocker or major findings remain. Every finding is fixed,
   or explicitly accepted by the owner with a recorded rationale.
3. The security invariants in
   [docs/06-security-invariants.md](06-security-invariants.md) were
   re-checked: analytics, trace sharing, feedback delivery, and onboarding
   email to upstream stay disabled. The fail-closed guards (Vault,
   approvals, private links, server-side request forgery (SSRF) limits,
   and atomic writes) are intact.
4. Run the [standard checks](plans/README.md#standard-verification-gate)
   on the candidate commit and record the release build result. The
   [release workflow](../.github/workflows/release.yml) requires a successful
   push CI run for the exact commit and a tag that matches `VERSION`.
   Run the workflow manually on a branch to build unsigned archives
   without publishing a release.
5. The §1 sign-off in §4 is complete with no unwaived `fail` or
   `inconclusive` row.

Any failure means: fix, re-review the changed scope, and re-run the
affected §1 rows before tagging.

## 3. Owner GitHub repository settings (BACKLOG.md, Ideas)

- [ ] Enable **Private vulnerability reporting** under
  **Settings → Advanced Security** for `michelabboud/nod-agents-rs`.
  [GitHub setup instructions](https://docs.github.com/en/code-security/how-tos/report-and-fix-vulnerabilities/configure-vulnerability-reporting/configure-for-a-repository)
- [ ] Confirm the **Security → Report a vulnerability** entry point
  named in [SECURITY.md](../SECURITY.md) is offered on the repository and
  opens the private report form. Do not file a junk report to test it;
  confirming the entry point renders is enough. Record the date and who
  verified in §4.

Until this is enabled, the fallback in
[SECURITY.md](../SECURITY.md) applies: open an issue that only asks for
a private contact, with no vulnerability details in it. Never paste
vulnerability details into a public issue.

## 4. Sign-off template

Copy this table into the release record (issue, PR, or release notes) and
fill one row per check. Keep the completed record with the release.

| # | Check | Candidate commit | `VERSION` | Date | Tester / OS | Result | Evidence location | Notes |
|---|---|---|---|---|---|---|---|---|
| 1 | §1.1 Live-model evals | | | | | pass / fail / inconclusive | | |
| 2 | §1.2 Desktop smoke — Linux | | | | Linux | pass / fail / inconclusive | | |
| 3 | §1.2 Desktop smoke — macOS | | | | macOS | pass / fail / inconclusive | | |
| 4 | §1.2 Desktop smoke — Windows | | | | Windows | pass / fail / inconclusive | | |
| 5 | §1.3 WhatsApp pairing | | | | | pass / fail / inconclusive | | |
| 6 | §1.4 Browser worker smoke | | | | | pass / fail / inconclusive | | |
| 7 | §2 Pre-`v*` review gate | | | | | pass / fail | | |
| 8 | §3 Private vulnerability reporting | | | | | pass / fail | | |

Release decision:

- Candidate commit: `<full SHA>`
- `VERSION`: `<value>`
- §1 rows all `pass` (or waived below): yes / no
- §2 gate `pass`: yes / no
- Decision: release / hold / waived
- Waiver (owner and reason, if any): `<name, date, reason>`
- Signed (owner): `<name>` — Date: `<date>`

An `inconclusive` result blocks release unless the owner records a
waiver and reason. Blocker-severity security findings must be fixed
before release.

## 5. Development stage (declared in PLAN.md)

The project development stage is `mvp`. It is declared in
[README.md](../README.md) and [PLAN.md](../PLAN.md); reviews assume
`mvp` until the owner promotes it. This matches the review baseline in
[docs/plans/2026-12-13-review-fixes-round-2.md](plans/2026-12-13-review-fixes-round-2.md).

Promotion from `mvp` to `production` requires all of the following. This
section defines the bar; it does not claim any item is met.

1. One full §1 + §2 cycle passed on a `v*` release candidate (§4 signed
   with no unwaived `fail` or `inconclusive` row).
2. Backup and restore drilled into a separate disposable target with
   data comparisons ([docs/qa-plan.md](qa-plan.md) §4;
   [docs/self-host.md](self-host.md) “Volumes, backup and restore”).
3. Self-host installation from clean infrastructure verified
   ([docs/qa-plan.md](qa-plan.md) §4).
4. Private vulnerability reporting live (§3).
5. No open blocker-severity defects in [BACKLOG.md](../BACKLOG.md).
6. The owner records the promotion decision, with its date, in the
   development-stage lines of [README.md](../README.md) and
   [PLAN.md](../PLAN.md).

Until every criterion holds, the declared stage stays `mvp`.

## Related documents

- [SECURITY.md](../SECURITY.md) — reporting path and supported versions
- [BACKLOG.md](../BACKLOG.md) — the manual-QA, deep-review, and governance items belong to this runbook
- [docs/qa-plan.md](qa-plan.md) — §4 release evidence, §6 flake policy,
  §7 live-model policy, §8 desktop release smoke
- [docs/evals.md](evals.md) — owner-run live-model gate
- [docs/self-host.md](self-host.md) — pinned web and browser artifacts,
  backup and restore
- [docs/06-security-invariants.md](06-security-invariants.md) — rules the
  §2 review re-checks

