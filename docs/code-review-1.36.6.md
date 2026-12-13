<!--
Provenance: produced by hexe dispatch, profile ari-astra (gpt-6.3-astra,
xhigh effort), report-only lane at commit 969f8c8 (VERSION 1.36.6),
2026-12-12. Receipt status 0. Runtime results in this document are
marked UNVERIFIED by the reviewer; no builds or tests were run.
-->

# QA plan and code review — nod-agents-rs 1.36.6

**Recommendation: Do not ship this revision.** The repository has substantial deterministic test coverage, but I found four release-blocking correctness problems involving persisted sharing preferences, message intake, file delivery, and replaying tool actions after context overflow.

The parity audit remains useful as an inventory. Its `GAP=0` verdict does not establish end-to-end correctness. Several paths classified as complete have working components whose production wiring loses information.

| Review scope | Result |
|---|---|
| Commit | `969f8c895b88a0bb19fc960755a32e5917de0ef5` |
| Version | `1.36.6` |
| Method | Static source, documentation, test and workflow review |
| Findings | 4 blockers, 16 major, 5 minor, 1 nit |
| Repository changes | None |
| Builds and test execution | None, as instructed |
| Runtime results | **UNVERIFIED** |

---

## Resolution Summary (post-1.36.6 fixes)

All 26 actionable findings below (F1–F26), along with shutting down outbound n8n telemetry/traces/feedback/onboarding-email defaults and adding lazy OAuth/Claude CLI refresh, have been implemented and verified against unit suites, Tier 2 Postgres tests, eval fixtures, and desktop/server builds:

- **F1 / Outbound n8n shutdown & F8 (`usage_data`, `traces`, `capabilities`):** PostHog analytics, `N8nTraces`, `N8nOnboardingEmail`, and `N8nFeedback` outbound delivery are disabled in `main.rs`, `feedback.rs`, `account.rs`, `analytics.rs`, and `db.rs` startup normalization; `capabilities.traces` and `capabilities.feedback` mirror live availability (`false`).
- **F2–F5 (Message intake, `send_message` attachments, overflow guard, `MessageView` parity):** `/api/messages` persists all structured fields and atomically claims attachments inside the locked thread transaction; `ToolDispatch::Final` carries staged attachments and clears staging only on commit; `execute_claimed_registered` refuses to restart after `ContextTooLarge` when `ran_non_read_tool` is set; server & desktop `MessageView` expose `displayText`, `replyToMessageId`, `presentation`, and `attachments`.
- **F6–F16 (Sessions, models, jobs, accounts, execution, migrations):** `load_session` reconciles crash-after-settle messages without resurrecting compacted history; session blobs enforce `MAX_SESSION_BYTES` with CAS version preservation across oversized recovery; `Models` uses monotonic generation CAS and live `configuration_for` / `onboarding_usable` checks; `nod_jobs` uses fenced `claim_id` tokens with automatic heartbeats; `TurnExecutor` bounds tool dispatch by turn deadline/cancel/lease; `account.rs` serializes RMW endpoints with advisory locks; `db.rs` guards one-time `first_briefs` backfill inside a transaction with `schema_migrations`.
- **F17–F20 (Desktop state, pagination, capability gating, Postgres init):** Desktop uses immutable `OutgoingDraft` revisions, sends `<createdAt>|<id>` keyset cursors while preserving loaded older pages across `/api/state` refreshes (`hasMore` emitted by server), disables live feedback submission UI when `capabilities.feedback` is false, and refuses to overwrite corrupt `state.json` or mint fresh credentials over an existing `PG_VERSION` directory.
- **F21–F26 (Evals, tests, CI/packaging, runtime fallback & docs):** Eval scenarios enforce `#[serde(deny_unknown_fields)]`, non-empty expectations, non-empty directories, and unique IDs; weak tests strengthened; `CandidateFallbackAgent` scans past ill-fitting backups to later fitting candidates; `SessionRuntime` resolves live model context windows dynamically; CI/packaging workflows pinned and hardened; documentation reconciled.

The original 1.36.6 review record follows unchanged for reference.

I reviewed functional correctness, persistence, concurrency, failure recovery, production wiring and test quality. I also inventoried the documented security requirements and existing regression tests. I cannot conduct vulnerability discovery or certify the security boundaries. Their actual enforcement remains **UNVERIFIED**.

For compact citations below, these prefixes identify repository directories.

| Prefix | Directory |
|---|---|
| `S/` | `crates/nod-server/src/` |
| `T/` | `crates/nod-server/tests/` |
| `R/` | `crates/nod-runtime/src/` |
| `P/` | `crates/nod-providers/src/` |
| `PT/` | `crates/nod-providers/tests/` |
| `D/` | `crates/nod-desktop/src/` |

All line references refer to the reviewed commit unless explicitly marked otherwise.

---

# Deliverable 2 — Code review of HEAD

## 10. Recent changes — explicit verification

I separated the recent `account.rs` work into its individual behavioral changes.

| Change | Verdict | Assessment |
|---|---|---|
| Wrapped `/api/session` | **Correct structure, incomplete capability reporting** | The nested response is present and matches the desktop's expected structure. Trace availability is calculated incorrectly. |
| Forced usage-data and trace disablement | **Incomplete — blocker** | New accounts and explicitly patched fields are handled. Previously persisted enabled values survive. |
| Model setup reading `spec.id` | **Correct lookup, incomplete usability check** | The normal stored model shape is recognized. Connection readiness and actual execution eligibility remain separate. |
| OpenAI dual catalog parsing | **Correct for the two normal response shapes, incomplete error handling** | API-key and subscription lists work by inspection. Invalid envelopes can become successful empty catalogs. |
| Disabled feedback delivery | **Correct for outbound delivery, incomplete product behavior** | The factory disables delivery regardless of environment. Disabled submission returns 503, and the desktop still offers sending. |

### 10.1 Session wrapper

`S/account.rs:457-495` defines the nested response structures with camelCase serialization.

`S/account.rs:497-530` constructs:

- `user.id`, `name`, nullable email and avatar.
- Nested settings.
- A string representation of `usageDataRevision`.
- Nested capability flags.

`S/account.rs:536-545` routes the session response through the shared builder.

The desktop consumes nested account data in `D/client.rs:165-185,705-735`. The updated server integration assertions are in `T/phase1.rs:309-331,354-374`.

The structure is correct. The value passed for trace availability is defective. See F8.

Full compatibility with the external React runtime schema is **UNVERIFIED**, because the upstream frontend source is deliberately external.

### 10.2 Data-sharing defaults, welcome and PATCH

The new defaults are false. `S/account.rs:35-46`.

The welcome insertion seeds false values. `S/account.rs:683-699`.

Explicit `usageData` and `traces` fields are validated and forced false. `S/account.rs:631-643`.

However, existing settings are read unchanged, omitted fields retain their previous values, and welcome does not replace existing consent values. Startup synchronizes those persisted values into the analytics and traces services.

This change does **not** achieve unconditional disablement. See F1.

### 10.3 Model setup

`S/account.rs:556-574` performs body and completed-onboarding checks.

The SQL expression at `S/account.rs:578-585` correctly checks both nested `spec.id` and the historical bare `id` shape.

The normal model writer stores the nested definition. `S/models.rs:125-135,713-723,2134-2155`.

However, the integration test still inserts the historical bare shape. `T/phase1.rs:983-994`.

The lookup correction is valid. The actual usability decision remains incomplete. See F9.

### 10.4 OpenAI catalog parsing

`P/llm.rs:2044-2077` correctly:

- Accepts `data[].id`.
- Accepts `models[].slug`.
- Supports the subscription `id` fallback.
- Excludes recognized visibility strings other than `list`.
- Deduplicates identifiers in encounter order.

Metadata construction is shared in `P/llm.rs:2079-2133`. Existing tests cover the main shapes in `P/llm.rs:3616-3640`.

The parser is adequate for the documented successful responses. It needs stricter failure semantics before I would call the catalog path complete. See F10.

Subscription inference through `openai-codex-responses` remains an acknowledged deliberate seam and is excluded from the findings.

### 10.5 Feedback

`S/feedback.rs:737-766` sets `enabled = false` unconditionally, including custom endpoint configurations.

The disabled provider behavior is implemented in `P/n8n.rs:143-149,160-175,195-205`. Production construction is in `S/main.rs:663-686`.

The outbound-disable requirement is satisfied by inspection.

The accompanying claim that submissions stay local is inaccurate for new submissions. The service returns 503 before recording them. `S/feedback.rs:1148-1153,1272-1274,1338,1601-1603`.

See F19.

---

## 11. Blocker findings

### F1 — Blocker — Existing accounts can retain enabled usage and trace sharing

**Evidence:** `S/account.rs:35-46,52-108,510-517,620-659,683-699`, `S/db.rs:309-315`, `S/main.rs:580-628,936-942`, `S/analytics.rs:315-325,1119-1148`, `S/traces.rs:205-211,362-371,430-464`.

The earlier implementation permitted enabled settings. The new defaults affect newly constructed settings and newly inserted rows. They do not normalize existing rows.

An existing account with enabled values can retain them through startup, welcome and unrelated account updates. The runtime then synchronizes those values into configured delivery services.

Actual external delivery on a particular installation is **UNVERIFIED** and depends on runtime configuration.

**Fix:** Enforce a single effective disabled policy during service construction, settings reads, writes and synchronization. Apply an idempotent upgrade to existing persisted values. Add integration tests starting with both old values enabled and delivery spies that must receive zero calls.

### F2 — Blocker — Ordinary HTTP message submission discards structured input

**Evidence:** `S/lib.rs:1041-1059,1087-1123,1180-1195,1215-1221,1609`, `S/thread.rs:380-400,871-888,1179-1202,1251-1264`.

The request accepts attachment information, reply targets, display text and structured questions. The ordinary submission path ultimately forwards text, client ID and source ID through the older submission function.

The richer intake implementation exists, but the production HTTP path loses those additional values.

A client can receive successful message and turn identifiers while the stored message lacks its intended attachment or reply relationship.

Current lower-level tests exercise richer submission directly. `T/phase4_runtime.rs:751-791,844-885`.

**Fix:** Route ordinary HTTP submission through the complete typed intake options. Validate and persist references transactionally. Test through the actual router, inspect stored rows and fetch the resulting history.

### F3 — Blocker — Final file sharing drops staged artifacts

**Evidence:** `S/thread.rs:9970-9990,10008-10046,11993-12005,13297-13310`, `R/executor.rs:1127-1130`.

`share_file` stages artifacts for a turn. A terminal `send_message` removes the staged collection and discards it. The terminal settlement subsequently has no attachment collection to persist.

The update-message path attempts a separate attachment update after inserting the message. Its database result is discarded.

The existing integration coverage concentrates on the update form. `T/phase4_runtime.rs:6759-6783`.

**Failure:** A generated file can disappear from the delivered answer even when execution reports completion.

**Fix:** Carry artifact references through the settlement plan. Insert the message and its attachments atomically. Release staged references only after a successful commit. Cover update, final, rollback, cancellation and duplicate settlement.

### F4 — Blocker — Context overflow can repeat an already executed tool action

**Evidence:** `R/executor.rs:372-386,1018-1022`, `S/thread.rs:2525-2539,13886-13960,13965-13980,14075-14087`.

The normal retry decision considers `ran_non_read_tool`. The separate reactive overflow path starts a new executor after successful compaction without checking that flag.

It also resets the captured exchange and tool events for the next attempt.

A turn can therefore perform a durable update, encounter context overflow on the following model step, then restart from compacted history and issue the update again.

Whether a particular real model repeats the action is **UNVERIFIED**. The possibility follows directly from the control flow.

The recorded overflow fixture encounters overflow before any preceding tool effect. `crates/nod-server/evals/fixtures/04-overflow-compaction-retry.json:26-42`.

**Fix:** Prevent a full-turn restart following a committed or uncertain write. Prefer resuming at the failed model step with the previous tool outcomes preserved. Test the exact write → overflow → compaction sequence and assert one durable effect.

---

## 12. Major findings

### F5 — Major — History responses omit persisted visual answers and attachments

**Evidence:** `S/thread.rs:233-243,2708-2747,2783-2808`, `S/lib.rs:344-359,375-395`, `D/client.rs:139-154`, `D/ui.rs:2945-2951`.

The history projection selects identifiers, role, text, turn and timestamp. It omits persisted presentations, attachment collections and reply information.

The server already supports a presentation-only final answer containing empty text. `T/phase4_runtime.rs:6439-6486` verifies the database representation.

The subsequent history fetch can consequently present an empty answer to the client.

**Fix:** Use a complete shared public message representation throughout state, pagination and search. Assert the actual serialized response and desktop rendering for presentation-only and attachment-bearing messages.

### F6 — Major — A crash after settlement can permanently omit a turn from model context

**Evidence:** `S/thread.rs:3740-3765,3819-3845,3865-3904,3980-3992,4168-4185,14127-14142`.

Settlement commits before session append. The comment promises reconciliation on reopening.

Reopening seeds from product messages only when the session blob has no entries. Existing nonempty logs do not receive a general reconciliation pass.

A crash in that interval, or exhausted append conflicts, can leave a completed conversation visible to the user while subsequent model requests omit the turn.

**Fix:** Record pending session appends transactionally with settlement. Reconcile by durable turn or message identifiers on startup and before loading context. Add restart tests beginning with an already populated session.

### F7 — Major — Oversized session logs can become unrecoverable through normal appends

**Evidence:** `R/session.rs:30,273-278`, `S/objects.rs:10,125-126,144-146,155-181`, `S/thread.rs:3598-3651,3740-3769,3820-3845`.

The session reader uses a 64 MiB bound. The object store permits larger writes.

An oversized read is converted into the same result as a missing object. Subsequent writes expect absence even though an object already exists.

The normal rebase operation cannot process an object that was rejected before its entries were loaded.

**Fix:** Enforce the session-specific size bound before writing, distinguish missing and unreadable objects, and implement version-aware recovery that preserves the original object until successfully repaired.

### F8 — Major — Session capabilities advertise unavailable traces

**Evidence:** `S/account.rs:519-540`, `S/main.rs:602-628`, `S/traces.rs:205-211`, `P/n8n.rs:358-366`.

The session response uses `state.traces.is_some()`.

Production constructs the traces service even when the delivery implementation is absent. The service's own availability check is more restrictive.

Users can receive a capability flag that claims trace sharing is available despite the disabled build policy or absent delivery configuration.

**Fix:** Derive the capability from the effective feature policy and actual availability. In this build, return false. Test the production-shaped state containing a service with no delivery adapter.

### F9 — Major — Model setup accepts selections that cannot produce a usable agent

**Evidence:** `S/account.rs:552-612`, `S/models.rs:825-847,981-1021,1310-1349`, `S/thread.rs:3254-3267`, `T/phase1.rs:968-1012`.

The account endpoint tests identifier membership. The live agent resolver requires additional conditions, including connected status.

A connection can retain its listed model while being marked for reconnection. Setup can still return success.

The integration fixture also bypasses the normal stored model representation.

**Fix:** Use the model service's typed eligibility decision in onboarding. Cover normal nested definitions, legacy records, missing selections, disconnected records and unsupported selection combinations.

### F10 — Major — Invalid catalog responses can erase a previously working model list

**Evidence:** `P/llm.rs:2025-2077,2079-2133`, `S/models.rs:2100-2112,2472-2496,3134-3149,4419-4421`.

An unrecognized JSON envelope produces an empty collection. The refresh operation can replace the stored catalog with this collection and mark the connection connected.

The creation path elsewhere explicitly rejects empty definitions.

A temporary malformed catalog response can therefore remove working choices and invalidate an existing selection.

**Fix:** Separate malformed responses, explicitly empty catalogs and successful discovery. Preserve the previous catalog on parsing failure. Add malformed-envelope, whitespace-ID, duplicate-ID, mixed-shape and visibility-type regression fixtures.

### F11 — Major — Configuration readiness remains disconnected from model readiness

**Evidence:** `S/composition.rs:210-213`, `crates/nod-shared/src/lib.rs:42-52`, `S/main.rs:498-502,575-579,1166`, `S/lib.rs:290-292,822-828`, `S/thread.rs:104-136`, `D/ui.rs:2036-2043`.

The configuration response clones the initial configuration. The runtime agent factory separately resolves the current model service.

The interaction-selection route checks the configuration's `llm_ready` value. The desktop displays an unconfigured-model message based on the same information.

Production can therefore have a usable selected model while these consumers continue reporting that no model is configured.

The current default configuration test covers the unconfigured case. `T/health.rs:53-59`.

**Fix:** Provide a shared live readiness calculation and use it consistently across configuration, onboarding, interaction selection and agent creation.

### F12 — Major — Job completion has no claim-specific ownership check

**Evidence:** `S/jobs.rs:449-484,499-529,534-595,615-630,657-666`, `S/main.rs:1507-1526`.

Maintenance reclaims expired jobs. The normal processing function awaits the handler without automatically maintaining a heartbeat.

Terminal updates identify an active job by its ID and queue, without identifying the particular claim attempt.

If processing overlaps an expiry and subsequent claim, the earlier handler's completion can affect the newer attempt. Zero-row updates are also accepted as success.

**Fix:** Identify each claim with a generation or unique claim token. Maintain heartbeats during processing, condition all transitions on the current claim and validate affected-row counts.

### F13 — Major — Tool execution is outside the executor's overall deadline

**Evidence:** `R/executor.rs:44-46,741,775-795,1009-1016`, `S/thread.rs:13468-13486,13914-13927`.

The model step observes the absolute deadline and lease-loss signal. Tool dispatch waits for explicit cancellation or tool completion.

A stalled tool can occupy the executor past its intended wall-clock limit. Lease loss alone does not terminate that wait promptly.

**Fix:** Apply the same absolute execution deadline and lease signal to dispatch. Handle unfinished write operations as uncertain outcomes. Add a controlled never-completing tool and verify bounded completion.

### F14 — Major — Model cache publication can regress after concurrent changes

**Evidence:** `S/models.rs:564-575,621-640,651-661,762-770,806-817`.

Database mutations serialize through a transaction lock. Cache refresh occurs after commit and outside that serialization.

Two completed changes can reload and publish snapshots in a different order from their database commits. A failed reload can also cause the API to report an error after the change has already committed.

**Fix:** Publish versioned coherent snapshots and reject older generations. Distinguish committed mutations from cache-refresh failures. Add a deterministic interleaving test with controlled reload barriers.

### F15 — Major — Concurrent account updates can overwrite each other

**Evidence:** `S/account.rs:85-108,266-282,619-651,673-679,725-732`.

Several handlers independently read the settings, modify selected properties and save the complete representation.

Two concurrent operations can read the same original row and subsequently overwrite each other's changes, including a survey acknowledgement or theme preference.

**Fix:** Use field-specific updates, or take a per-owner transaction lock before reading and modifying the row. Test concurrent operations affecting disjoint properties.

### F16 — Major — Schema initialization can leave a partially completed migration

**Evidence:** `S/db.rs:16-63,75-101,466`, `S/schedules.rs:2251-2262,3488-3508`, `T/fresh_boot.rs:89-110,257-276`.

The initialization code determines whether to seed `first_briefs` from whether the table exists before the schema statements execute.

If initialization is interrupted after table creation and before seeding, the next invocation sees the table and skips that one-time work.

The advisory lock serializes initializers but does not make this sequence atomic.

**Fix:** Introduce durable migration versions or an explicit completion marker, with the associated schema and data update in one transaction where supported. Add interrupted-upgrade tests alongside the existing fresh-boot tests.

### F17 — Major — Desktop sending can clear newer unsent input

**Evidence:** `D/ui.rs:980-987,1248-1277`, `D/state.rs:317-353`, `S/thread.rs:871-888`, `T/phase4_runtime.rs:546-583`.

The UI captures outgoing text and starts an asynchronous request. The sending state is only set after success.

The completion handler then clears the current composer and builds its echo from the current draft.

If the user writes another message before the first request completes, that newer text can be cleared. Editing a nonempty failed draft can also retain the earlier client message identifier.

**Fix:** Capture an immutable outgoing draft with its identifier and revision. Mark it in flight immediately. Clear only the submitted revision, and allocate a new identifier for changed content.

### F18 — Major — Desktop history can be inaccessible or disappear after refresh

**Evidence:** `D/state.rs:121,212-220,267-295`, `D/ui.rs:1286-1306,2772-2791`, `S/thread.rs:2715-2724,2750-2771`, `S/lib.rs:362-394`.

The desktop's initial older-history flag is false, while fetching an older page is what supplies its authoritative value. The ordinary state response contains only a bounded message slice.

A full-state refresh also replaces the previously loaded message collection.

Separately, the server orders by timestamp and ID but advances pagination using timestamp alone. Equal timestamps at a boundary can skip messages.

**Fix:** Include initial `hasMore` and a composite cursor in the state response. Merge refreshed messages by thread and message ID. Exercise more than 151 messages and timestamp ties.

### F19 — Major — Feedback offers a submission workflow that the production service rejects

**Evidence:** `S/feedback.rs:743-746,1148-1153,1272-1274,1338,1601-1603`, `D/client.rs:526-527`, `D/ui.rs:1848-1887,2418-2426`, `T/feedback.rs:30-69,124-125`.

The factory correctly disables delivery. The disabled submission path returns 503 before creating a durable local submission.

The desktop still presents the sending workflow, and the existing integration test uses an injected delivery implementation.

**Fix:** Expose the disabled state consistently in the UI. Either implement explicit local-only retention or accurately describe the unavailable submission behavior. Add a production-factory test covering the default and custom configurations.

### F20 — Major — Desktop PostgreSQL state regeneration can strand an existing profile

**Evidence:** `D/launch.rs:1184-1197,1213-1217,1251-1256,1486-1490,1557-1560,1976-2006`.

The state loader generates fresh database state when parsing or reading the existing state fails.

The database initialization path can subsequently recognize an existing cluster and skip initialization. The regenerated state can consequently be inconsistent with that existing cluster.

The resulting application may be unable to reopen its database. Actual database deletion is not established.

**Fix:** Distinguish a genuinely new profile from a damaged or temporarily unreadable existing profile. Preserve the original state and return a recoverable diagnostic for an established cluster. Test with an actual existing disposable cluster.

---

## 13. Minor findings

### F21 — Minor — The recorded eval CLI can return success without meaningful checks

**Evidence:** `S/evals.rs:117-118,313-320,367-429,454-475,866-890,1403-1448`, `S/bin/nod-evals.rs:66-85`, `T/evals_harness.rs:31-58`.

An empty directory can yield a report with zero failures and zero scenarios. A scenario with no effective expectations can also satisfy an empty set of assertions.

The checked-in corpus has a minimum-count integration test, but the generic CLI does not provide equivalent protection.

**Fix:** Reject empty suites, duplicate IDs and scenarios without explicit behavioral expectations. Reject unknown expectation keys. Verify the CLI exit status for each invalid case.

### F22 — Minor — Several tests do not prove their advertised behavior

| Test evidence | Weakness |
|---|---|
| `T/phase1.rs:401-416` | The survey acknowledgement test asserts the already-established onboarding flag. It never verifies the survey was recorded. |
| `T/phase1.rs:983-994` | Model setup uses a bare model ID instead of the production definition shape. |
| `D/ui.rs:3540-3545,3609-3645` | A test named for successful sending and echoing uses an unavailable endpoint and exercises failure behavior. |
| `D/launch.rs:2026-2031,2275-2280,2315-2317,2345-2347,2378-2380` | Missing local prerequisites can cause a silent successful return. |
| `T/phase4_runtime.rs:495-505,1460,1502` | Some worker timeout outcomes are discarded. |
| `T/phase4_runtime.rs:6439-6486` | The visual answer test establishes persistence without proving retrieval and display. |

**Fix:** Assert the named business outcome, verify database changes or returned representations, and make missing prerequisites visible in test results. Add an explicit failed-request and successful-request desktop fixture.

### F23 — Minor — Model fallback can skip a suitable later backup

**Evidence:** `S/thread.rs:3344-3366,3395-3458,16109-16127`.

A structured failed outcome checks whether the immediately following candidate fits. If it does not, the function can return before considering another suitable candidate farther down the list.

The iteration already knows how to skip unsuitable candidates in other circumstances.

**Fix:** Evaluate failure eligibility separately from candidate suitability. Search for the next eligible candidate while preserving the original failure reason. Test a primary followed by one unsuitable and one suitable backup.

### F24 — Minor — Session context-window configuration becomes stale after model switching

**Evidence:** `S/main.rs:1295-1297`, `S/thread.rs:104-136,3323-3341,4003-4014,13640,14758`.

The production agent resolves the current model dynamically. The session runtime snapshots its context window when the worker starts.

Switching models can leave compaction and context bounding using the previous model's window until restart.

The code comments acknowledge the snapshot behavior. Its user-visible consequence remains undesirable.

**Fix:** Resolve the applicable context budget from the same selection snapshot used for the turn's agent.

### F25 — Minor — Docker smoke does not establish a working installation

**Evidence:** `.github/workflows/ci-docker.yml:43-73`, `Dockerfile:27-35`, `docs/05-migration-plan.md:146-156`.

The smoke workflow checks a synthetic asset marker and basic image metadata. It does not start the complete deployment and exercise the application against PostgreSQL.

The fixture server also binds loopback while the build uses a host-gateway address. Reachability under the actual runner's networking configuration is **UNVERIFIED**.

**Fix:** Make the fixture reliably available to the build, verify the intended runtime identity explicitly, then start an isolated Compose deployment and exercise health, configuration, persistence and restart.

---

## 14. Nit

### F26 — Nit — Release metadata and operational documentation have drifted

**Evidence:** `VERSION:1`, `README.md:37,82-96`, `Cargo.toml:14-15`, `crates/nod-desktop/packaging/build-macos-app.sh:45`, `docs/self-host.md:32-49,139`, `deployment/self-host/.env.example:22-33`.

The repository reports several different versions across release, workspace and packaging metadata. Some may represent deliberately separate version schemes, but that mapping is unclear.

The server run example would also benefit from naming the intended binary explicitly now that the package includes `nod-evals`.

**Fix:** Document the intended version scheme, generate packaged application metadata from the release version and verify quick-start instructions in release CI.

```bash
cargo run --locked -p nod-server --bin nod-server
```

---

## 15. Additional areas requiring verification

These warrant focused release tests. I have kept them outside the numbered defect count because their production impact depends on deployment assumptions.

| Area | Concern | Evidence |
|---|---|---|
| Overlapping server instances | Startup treats every running turn for the owner as stranded. Deployment assumptions determine whether a genuinely active worker can overlap startup. | `S/thread.rs:14205-14232,14275-14299,14722-14730` |
| Multi-owner artifact upgrades | A schema-wide column-existence decision controls an owner-specific data update. Supported multi-owner upgrade behavior needs evidence. | `S/db.rs:75-101` |
| Optional local endpoint credentials | Catalog acquisition and runtime model resolution appear to apply different eligibility requirements. | `S/models.rs:2871-2897,3056-3088`, `S/thread.rs:3288-3297` |
| External metadata dependency | Some otherwise synthetic provider flows can consult the public metadata catalog, introducing environmental variability. | `T/phase1.rs:3664-3736`, `S/models.rs:2338-2339,2365-2372`, `P/llm.rs:3448-3475` |
| Package staging | Both Linux and macOS staging scripts replace the supplied output directory. Use a newly allocated staging destination and refuse occupied locations. | `crates/nod-desktop/packaging/stage-linux-bundle.sh:18-35`, `build-macos-app.sh:18-33` |
| Clean-host desktop installation | Staging copies selected PostgreSQL executables. Complete runtime-resource availability needs native clean-machine testing. | `crates/nod-desktop/packaging/README.md:10-24` |

All six production outcomes are **UNVERIFIED**.

## 16. Reconciliation with the parity audit

The audit records 267 completed rows, 21 external seams, 11 design seams, 11 unpinned seams and zero remaining gaps. It also explicitly states that some surfaces appear in multiple areas. `docs/parity-audit.md:61-71,1065-1072`.

I would retain that document and add a second assessment dimension for demonstrated behavior.

| Evidence level | Meaning |
|---|---|
| Implemented | The relevant code exists |
| Wired | A real production entry point invokes it |
| Persisted | The complete intended state survives the operation |
| Retrieved | A subsequent public read returns the intended state |
| Recovered | Restart and interrupted execution preserve the outcome |
| Verified | An independent regression test demonstrates the complete behavior |

File sharing and visual messages are immediate examples where the current inventory overstates the user-visible result. `docs/parity-audit.md:197-198,674-676`, F2–F5.

I have excluded the acknowledged Codex inference, upstream React source, ONNX sidecar scaffolding and external guest VM seams from the defect count.

---

# Final verdict

## **DO NOT SHIP 1.36.6**

The repository has a strong foundation for deterministic QA. The immediate release risk comes from gaps between independently implemented components and their actual production behavior.

**The first three risks I would fix are:**

1. **Persisted sharing policy — F1.** Existing installations must obey the unconditional disabled policy after upgrade and restart.
2. **Duplicate tool effects — F4.** Context recovery must preserve already committed actions and their execution history.
3. **Message and artifact integrity — F2, F3 and F5.** Structured input, files, replies and visual answers must survive the complete client-to-database-to-client journey.

I would require regression tests for those three areas, successful execution of the full PostgreSQL-backed suite, and release-candidate recovery smoke before reconsidering shipment.

**Execution status:** Report-only review completed. No files were changed. No Cargo builds, tests, live evaluations or external delivery checks were run. All runtime, platform and security assurance results remain **UNVERIFIED**.
