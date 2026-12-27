# Nod upstream comparison, 2026-12-27

Keep the existing web bundle pinned until contract tests cover the new client.
The Rust server lacks the spreadsheet save method and personal Chrome endpoints.
The desktop launcher also needs a stronger data-preservation rule than upstream.

## Scope and evidence

Compared Rust main `32be9dc622bdab5990fc20b209d2ed7d1a01e18c` with
[n8n-io/nod main](https://github.com/n8n-io/nod/compare/23b3df849af65abf68de109a770a71173a6483a6...e8e32558ad572e42f807d4af7c6bf869ae969e3a).
The starting point matches both the owner's fast-forward and the [previous audit](../parity-audit.md).
The local upstream checkout and remote HEAD agreed at e8e32558.
The other remote branches fetched during the pull are outside this mainline diff.

The [commit index](2026-12-27-nod-upstream-commits.tsv) covers all 230 commits.
The [path index](2026-12-27-nod-upstream-files.tsv) links every net change to
the commits touching its old or new name. Git reports 352 additions, 558
modifications, 32 deletions and 31 renames, totalling 973 files, 103,327
insertions and 32,533 deletions. The indexes are complete inventories.
The findings below are grouped source comparisons. They do not certify
every hunk, runtime behavior or compatibility with a live account.

## Rust changes after the review

The 1.37.2 changes address the desktop replacement path and the reconnect
condition described below. They also scope two Rust-only migration checks
to the resolved PostgreSQL relation. Duplicate names in another schema
previously broke the approval conversion or masked a missing archive column.
The web bundle, database schema definitions, model catalogs and external
services remain unchanged.

## What the new client can call

A scan of literal Fastify app method declarations under src/server found
115 distinct method and path pairs at the base and 137 at the tip.
All 22 additions were checked against Rust route declarations. This scan
excludes computed routes, plugins and non-API paths. Matching a route alone
does not verify payloads, configuration or end-to-end behavior.

| New upstream calls | Rust at the reviewed commit |
|---|---|
| Create, patch, delete and read bot messages, plus pass a message | Five present in nod-server/src/lib.rs around 2446–2465 |
| Preview, list local, add, confirm and forget added skills | Five present in added_skills.rs around 2347–2354 |
| Create a learned skill and restore or forget an archived skill | Three present in learned_skills.rs around 1242–1249 |
| Get or patch Chrome settings, connect, disconnect, stop, add or remove an allowed host | Seven absent. See upstream chrome-browser.ts lines 651–768 |
| GET /api/computer-use/kept-out-names | Absent. See upstream computer-use.ts line 1044 |
| PUT /api/artifacts/:id | Absent. Rust lib.rs around 2493 exposes GET and DELETE. Upstream sheet-edit.ts lines 356–367 needs PUT to save edits |

## Findings in order of user impact

1. **Protect existing desktop data.** At the Rust base, launch.rs around 1393 and 1489 and upstream desktop/runtime/database.mjs around 384–417 treat a missing PG_VERSION as permission to initialize and recursively replace data. A damaged cluster may still contain recoverable files. Preserve it even when state says setup was incomplete. Require restoration when state says the cluster was ready but it has disappeared.
2. **Check what actually reached recipients.** Upstream schedules.ts lines 289–318 distinguishes sent, waiting, blocked, unconfirmed, nothing sent and unrouted runs. Rust schedules.rs lacks this outcome contract. It already skips some paused recurring runs (2394–2421). The base models.rs around 1648 checks only retry time, missing the reconnect case in upstream e29fd9db. Replay upstream 248b48ed Telegram and mail cases with synthetic transports before inferring delivery or retry safety. Rust whatsapp.rs around 738, 1175 and 1296 already handles tagged IDs and foreign replies. Reconnect and pairing remain unverified.
3. **Keep long-running work coherent.** Rust executor.rs lines 52–54 and 864–928 uses an absolute 30-minute limit. Upstream thread.ts lines 110–111 and 2728–2770 uses inactivity and a four-hour ceiling. Rust memory_recall.rs lines 198 and 412–428 uses a limited planning input and model ranking. Upstream memory-recall.ts lines 258–427 scores notes deterministically and checks across channels. Rust compaction.rs lines 342–397 summarizes history without the separate outcome record in upstream pi/action-ledger.ts and pi/index.ts lines 1203–1237. Test preservation of goals, completed actions and required outputs before changing these together.
4. **Keep bot identity across handoffs.** Rust has bots, themes, per-bot chats, and added and learned skills. Its db.rs messages trigger lacks the upstream speaker, mention and quiet fields and reply exception. Rust nod-runtime/src/tools.rs around 649 and nod-server/src/tasks.rs around 1753 lack grouped assignments from upstream tasks.ts. Test main-chat delegation, replies and cancellation independently of basic bot creation.
5. **Manage stored data explicitly.** Upstream account.ts and output-retention.ts expose saved-output expiry across workspaces. No equivalent Rust setting was found. The settings audit log and transactional vault rotation command also lack identified counterparts. This comparison enables no expiry, rotation or change to stored data.

## Other changed surfaces

Managed connector loopback labels already match upstream shared/managed-callback.ts.
Rust nod-providers/src/composio.rs around 1416 maps localhost, 127.0.0.1 and
::1 to localhost, ipv4 and ipv6 respectively. No account sign-in was attempted.
The managed sign-in notice differs in integration_browser.rs around 285.
Upstream integration-browser-hosted.ts now describes covered call logs,
while Rust gives a one-year retention warning. Confirm the terms applicable
to the configured service before making a retention promise. Upstream also
adds a computed OAuth client document path outside the literal API scan.

| Area | Assessment |
|---|---|
| Web, shared contracts and public assets (427 + 35 + 19) | Nod serves an external bundle through NOD_WEB_ROOT (web.rs around 160). New Base UI controls, search, settings, avatars, onboarding, fonts, icons, access and chat entry points depend on which bundle is installed. Validate asset routing, forms, inline task answers and schedule displays against the server before upgrading. |
| Desktop and extension (58 + 6) | Upstream Electron ships Chrome extension and native-host support. Rust GPUI uses the private browser worker. Native client.rs lines 139–160 and 243–251 lack bot and answer metadata. ui.rs around 2371 and 3223 exposes limited settings and file actions. Automatic updates are unavailable (1649). Desktop installer, operating-system recovery and responsiveness changes need platform tests. |
| Server and runtime (73 + 11) | See the findings above. Rust has a five-failure guard, but unknown app action accounting, silent schedules, mail error handling, proactivity, approval explanations and browser-run settling need fixture comparisons. Upstream db.ts lowers pool default to 6. Rust composition.rs uses 12. No capacity change follows from a source diff alone. |
| Providers and ports (36 + 13) | Rust browser/client.rs around 951 requires one wait condition. Upstream agent-browser/index.ts around 1556 also permits a bounded duration alone. Worker compatibility remains untested. Rust models.rs has manual refresh. Automatic daily refresh, owner pricing and the new effort mapping need reconciliation. Rust llm.rs has Bifrost pricing, which does not establish native routing or prompt caching. Check catalog, reconnect, fallback, app read retry, OAuth disconnect and analytics behavior separately. |
| Tests and evaluations (30 + 78) | Upstream adds bot, shared-skill, preference and multi-compaction cases. Rust evals.rs runs recorded steps. Replay cannot establish live-model results. No upstream live evaluation was run. |
| Deployment (5), build scripts (7), patches (5), workflows (7), root (16) | Rust self-host docker-proxy.mjs already has bot user and environment handling. Upstream adds filtered proxy logging, engine packaging, speech checks and build retries. TypeScript dependency patches, CSS checks, package locks and release workflows differ from Cargo and the Rust image. Image equivalence was not tested. |
| Docs (138) and author tooling (9) | The docs site, landing assets, preview demonstrations and video tooling are upstream publishing materials. Product docs on bots, memory, skills, schedules and deployment describe the new behavior. They cannot serve as evidence that the Rust port implements it. |

The three source reviewers used GPT-6.1 Sol at xhigh with separate briefs and shared filesystem access. They inspected Git objects. Their results inform the comparison only. No reviewer ran the upstream app, contacted a provider or evaluated a real profile.
