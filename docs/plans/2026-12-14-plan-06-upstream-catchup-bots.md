# Plan 06: Upstream Catch-up & Bots (`n8n-io/nod` `23b3df84..6cd4e579`)

- **Dev mode:** `mvp`
- **Status:** `ready`
- **Written:** `2026-12-14`
- **Backlog items closed:** `BACKLOG.md` line 21 (*The original project has moved on: 45 commits after `23b3df84`, including bots with their own chats, memory and folders*)
- **Upstream reference:** `/home/michel/projects/nod` (currently at `23b3df84`; before executing Slice 6A, run `git -C /home/michel/projects/nod fetch origin` so `6cd4e579` is available locally read-only)

## Execution Order

Run Slices **6A → 6B → 6C → 6D → 6E → 6F → 6G → 6H** sequentially, verifying compilation and tests after each slice. Do **not** skip ahead to Bots (`6E`–`6H`) before `6A`–`6D`, because Bots reuses the updated `schedule` lane (`fe054035`), model error states (`77fab1db`), and skill management (`68e0f988`).

---

## Complete Disposition of All 45 Commits (`23b3df84..6cd4e579`)

### Skipped / Absorbed / Irrelevant Commits (16 commits — do NOT port as Rust changes)

| SHA | PR | Summary | Reason Skipped |
|---|---|---|---|
| `1d842bf8` | #2127 | Restrict skill save/patch in bot chats | **Superseded** by `a6d6e5b9` (re-enables shared skill save/patch) |
| `94a10287` | #2140 | Non-blocking Clay WebGL init | Web/Electron only (`dist/web`) |
| `842ec00a` | #1913 | Scheduled sleep note desktop-only | Web UI only (`dist/web`) |
| `ff5e631e` | #2117 | Web models/memory UI + helper-chat link | Web UI (`dist/web`); GPUI link checked in `6H` if needed |
| `09fd4f19` | #2115 | PostHog skill analytics | **Blocked by no-upstream-sharing directive** |
| `cdbc2c8e` | #2111 | Browser test paste timing | TS Vitest timing only |
| `c2ad56c6` | #2116 | Electron VM recovery | Electron packaging only |
| `d3860975` | #2171 | Electron VM/packaging | Electron packaging only |
| `0cff86a5` | #2174 | Electron VM/packaging | Electron packaging only |
| `c8a97f57` | #2177 | Electron signing/packaging | Electron packaging only |
| `6cd4e579` | #2149 | Electron packaging / NSIS Postgres checks | Electron packaging only (optional skim of `nod.nsi` for Windows) |
| `355be495` | — | Desktop release `0.10.12` | Electron release bump |
| `47407008` | — | Desktop release `0.10.13` | Electron release bump |
| `09171d90` | — | Desktop release `0.10.14` | Electron release bump |
| `9684313f` | — | Desktop release `0.10.15` | Electron release bump |
| `e4e87145` | — | Desktop release `0.10.15` | Electron release bump |

---

## Slice 6A: Standalone Bugfixes & Docker `apt` Timeouts (6 commits)

- **Commits:** `09543717` (#1906), `f7f42b23` (#2097), `b5a21be9` (#2150), `acf4cb58` (#2079), `e5a00989` (#2109), `36e61cd9` (#2229).
- **Owned files:**
  - `crates/nod-server/src/channels.rs` (`09543717` relative paths vs private links; `36e61cd9` stop two Nods replying to each other on WhatsApp)
  - `crates/nod-server/src/{redaction,feedback}.rs` (`f7f42b23` skip 1-char secrets in feedback redaction)
  - `crates/nod-server/src/trust.rs` (`b5a21be9` clarify read-only query scope in trust check)
  - `crates/nod-ports/src/agent.rs`, `crates/nod-runtime/src/prompt.rs`, `crates/nod-server/src/thread.rs` (`e5a00989` concise, accurate "what can Nod do" list + `nod` skill)
  - `crates/nod-providers/src/whatsapp.rs` (`36e61cd9` echo/self-message filtering)
  - `Dockerfile`, `docker/Dockerfile.workspace`, `deployment/self-host/Dockerfile.{workspace,browser}` (`acf4cb58` apt timeout/retry flags)
- **Verification:** `cargo test --workspace --locked` + `cargo test --locked -p nod-server -- --ignored` (channels, trust, feedback, redaction).

---

## Slice 6B: Models & Claude CLI Updates (6 commits)

- **Commits:** `280cc451` (#2129), `274b929d` (#2145), `f9afda41` (#2227), `77fab1db` (#2164), `fe054035` (#2090), `d0bd4638` (#2128, skip PostHog event).
- **Owned files:**
  - `crates/nod-providers/src/claude_relay.rs` (`280cc451` fresh Claude login on reconnect; `274b929d` discover Claude CLI in npm/nvm/fnm/volta dirs; `f9afda41` omit `clear_thinking` edits when thinking is off)
  - `crates/nod-shared/src/lib.rs` (`fe054035` unify `ModelLane` to `schedule` only, dropping `background` route; `77fab1db` model connection error + env-key explanation fields)
  - `crates/nod-server/src/{models,ledger}.rs`, `crates/nod-runtime/src/tools.rs` (`fe054035`, `77fab1db`, `d0bd4638` account name + Claude sign-in failure reason)
- **Verification:** `cargo test --locked -p nod-providers -p nod-shared -p nod-runtime` + `models` & `ledger` ignored DB tests.

---

## Slice 6C: Integrations, Proactivity, Browser & Runtime Hardening (6 commits)

- **Commits:** `6ef4527f` (#2139), `f5be4dec` (#2142), `4369bb17` (#2143), `4a733329` (#2175), plus cherry-picks from `3295f248` (#2091 algorithmic/SQL hot-path tweaks) and `cf7df860` (#2151 `src/server/computer-use.ts` +8/-5 only).
- **Owned files:**
  - `crates/nod-ports/src/{integrations,agent}.rs`
  - `crates/nod-providers/src/{browser/*,claude_relay.rs,llm.rs,agent.rs}`
  - `crates/nod-runtime/src/{prompt,tools}.rs`
  - `crates/nod-shared/src/lib.rs`
  - `crates/nod-server/src/{integrations,approvals,ledger,thread,models,curator,tasks,redaction,trust,computer_use}.rs`
- **Key changes:** Recover inactive accounts & pass verified MCP details to trust (`6ef4527f`); pause check-ins after preparation refusal & cap output (`f5be4dec`); browser frame/devtools checks, preparation budget, skill curation & CLI discovery fixes (`4369bb17`, `4a733329`).
- **Verification:** Full `nod-providers`, `nod-runtime`, and `nod-server` unit + ignored DB suites (`integrations`, `phase1`, `phase4_runtime`, `gap_routes`).

---

## Slice 6D: Skills Management in Settings & Chat (2 commits)

- **Commits:** `e0862a6e` (#1940), `68e0f988` (#1952).
- **Owned files:**
  - `crates/nod-server/src/added_skills.rs` (**new**, upstream `src/server/added-skills.ts`, ~859 LOC)
  - `crates/nod-server/src/{lib,learned_skills,memory_tree,memory,approvals,link_previews,db}.rs`
  - `crates/nod-shared/src/lib.rs`
  - `crates/nod-runtime/src/{prompt,tools,executor}.rs`
  - `crates/nod-providers/src/public_web.rs`
- **Key changes:** Support adding, importing, and archiving skills from Settings and chat cards, and saving a learned skill when explicitly requested by the owner (`e0862a6e`).
- **Verification:** New `added_skills` unit/DB tests + `phase1` + `phase4_runtime`.

---

## Slice 6E: Bots Phase 1 — Schema, Shared Contracts & CRUD Routes (`53e22c9e`)

- **Owned files:**
  - `crates/nod-server/src/db.rs`
  - `crates/nod-shared/src/lib.rs`
  - `crates/nod-server/src/bots.rs` (**new**)
  - `crates/nod-server/src/{lib,account,main}.rs`
- **Exact changes:**
  1. **Schema (`db.rs`):**
     - Create `bots(id uuid PRIMARY KEY, owner_id text NOT NULL, name text NOT NULL, job text NOT NULL DEFAULT '', instructions text NOT NULL DEFAULT '', avatar text NOT NULL DEFAULT '', model jsonb NOT NULL, created_at timestamptz NOT NULL DEFAULT now(), updated_at timestamptz NOT NULL DEFAULT now(), uid integer NOT NULL CHECK (uid>=100000), archived_at timestamptz, retired_at timestamptz)`.
     - Add unique partial index `bots_name(owner_id, lower(name)) WHERE archived_at IS NULL` and `bots_uid(owner_id, uid)` (auto-assign `COALESCE(max(uid), 99999) + 1`). Reserve `"Nod"`.
     - Add additive `bot_id uuid` columns & indexes on `turns` (`turns_session_bot`), `messages` (`messages_bot`), `tasks`, `schedules`; update `turns_session()` BEFORE INSERT trigger and add `messages_bot()` BEFORE INSERT trigger.
     - Add `account_settings.bots_intro_seen boolean NOT NULL DEFAULT false`.
  2. **Shared contracts (`nod-shared`):**
     - `Bot`, `BotAvatar` (`""` | clay avatar id | emoji | `/api/artifacts/<uuid>`), `BotStatus` (`idle | working | needs_you | failed`), limits (`botNameLimit=24`, `botJobLimit=80`, `botInstructionsLimit=2000`, `botGreetingLimit=600`), Clay avatar ID validation (`clay-avatar.ts`), optional `bot_id: Option<Uuid>` across `Message`, `Turn`, `Activity`, `Task`, `Schedule`, `VerificationRequest`, `MemoryNote.bot`, `MemorySource.{chat, bot_id}`, `AccountSettings.bots_intro_seen`.
  3. **Routes (`bots.rs` + `lib.rs` + `account.rs`):**
     - `POST /api/bots`, `PATCH /api/bots/:id`, `DELETE /api/bots/:id`, `GET /api/bots/:id/messages`.
     - Update `GET /api/state` (include `bots`, scope main messages to `bot_id IS NULL`), `POST /api/messages` (accept `botId`), `GET /api/messages/search` (optional `botId`), `POST /api/thread/stop` (`{ botId?, all?: true }`), `POST /api/schedules` (optional active `botId`), `PATCH /api/account` (`botsIntroSeen: true`).
- **Verification:** Bot CRUD, name/UID uniqueness, trigger propagation, and `GET /api/state` DB tests.

---

## Slice 6F: Bots Phase 2 — Server Isolation (`53e22c9e`, `00a3381b`, `229df7d4`)

- **Owned files:**
  - `crates/nod-server/src/{bots,thread,history,events,channels,memory,memory_tree,memory_learning,memory_recall,approvals,trust,trust_jev,payments,tasks,schedules,artifacts}.rs`
- **Exact changes:**
  - **Threads & SSE (`thread.rs`, `history.rs`, `events.rs`):** Each bot runs with `session_id = bot.id`, independent session log & browser session, burst coalescing scoped by `session_id`, turns aborted if bot archived before run, SSE events tagged with `botId` (`00a3381b`), card replies & picked answer choices routed to bot chat (`00a3381b`, `229df7d4`).
  - **Channels (`channels.rs`):** Enforce `m.bot_id IS NULL` so bot chats never leak to Telegram/WhatsApp; bot schedules always use `channel = 'web'`.
  - **Memory (`memory*.rs`):** Add `within(tree, chat, change, retired)` write-ownership guard — all chats can read all notes, each chat can only mutate/archive/forget its own notes (or retired bots' notes); `memory_learning.rs` tags notes with source `bot_id`.
  - **Approvals/Payments/Schedules/Retirement (`approvals.rs`, `payments.rs`, `tasks.rs`, `schedules.rs`, `bots.rs`):** Confirmation/verification answers check matching `bot_id`; bot self/cross-edit trust gates wired; `bots::retire()` cleans schedules, workspace, and browser session on startup & after `DELETE /api/bots/:id` until `retired_at` is stamped.
- **Verification:** Multi-bot isolation DB tests (SSE, memory write rejection across chats, channel non-leakage, approval chat mismatch, bot retirement).

---

## Slice 6G: Bots Phase 3 — Workspace UID Isolation & Runtime `bots` Tool (`53e22c9e`, `b75a6e00`, `a6d6e5b9`)

- **Owned files:**
  - `crates/nod-ports/src/{computer,agent}.rs`
  - `crates/nod-providers/src/workspace/*`
  - `crates/nod-runtime/src/{tools,prompt,executor}.rs`
  - `crates/nod-server/src/{thread,curator,learned_skills}.rs`
  - `deployment/self-host/docker-proxy.mjs`
- **Exact changes:**
  - Extend `Workspace::open` with optional `bot: { id, uid }` (`100_000..=1_000_000_000`, group `1003`) and add `Workspace::retire_bot(thread_id, bot)`.
  - Enforce `/workspace/<threadId>` (`755`), `/workspace/<threadId>/team/` (`1777`, bot owns `team/<botId>.md`), and `/workspace/<threadId>/bots/<botId>/` (owned by bot `uid`, `HOME` + isolated `NPM_CONFIG_PREFIX`/`PIPX_HOME`, `team/` symlink).
  - Update `deployment/self-host/docker-proxy.mjs` (`b75a6e00`) to permit `--user <uid>:1003` for `uid in 100_000..=1_000_000_000` and readable staged attachments.
  - Add `RuntimeContext.{bot, bots}`, `bots` tool (`list`, `create`, `update`, `delete`) in `nod-runtime/src/tools.rs`, `teamGuide()` in `prompt.rs`, and re-enabled cross-chat skill save/patch (`a6d6e5b9`).
- **Verification:** Workspace path/UID command tests, `docker-proxy.mjs` validation tests, and `bots` runtime tool tests.

---

## Slice 6H: Bots Phase 4 — Starter Ideas, Pass Cards, Web Bundle & Optional GPUI (`fd52f6d5`, `eb8d0dd5`, `197b9a86`, `a56ec555`)

- **Owned files:**
  - `crates/nod-server/src/bot_themes.rs` (**new**, `fd52f6d5`, `197b9a86`)
  - `crates/nod-server/src/{lib,bots,thread}.rs` (`POST /api/messages/:id/pass` from `eb8d0dd5`, `197b9a86`)
  - `crates/nod-shared/src/lib.rs` (`pass` presentation variant)
  - `crates/nod-runtime/src/prompt.rs` (`pass` card guidance)
  - `Dockerfile` / `.env.example` / `deployment/self-host/` (`NOD_WEB_VERSION` / `NOD_WEB_ARTIFACT_*` rebuilt from `n8n-io/nod @ 6cd4e579`)
  - `crates/nod-desktop/src/{client,state,ui}.rs` (optional follow-on native GPUI bots UI: selector, CRUD modals, pass button)
- **Exact changes:**
  1. `bot_themes.rs`: on `POST /api/bots`, generate up to 3 starter ideas from recent owner context as a lettered answer-choice card.
  2. `POST /api/messages/:id/pass`: validate `pass` card, submit draft to target bot's chat idempotently (`source_id = "pass:<msg_id>"`).
  3. Rebuild/pin `dist/web` against `n8n-io/nod @ 6cd4e579` and run full verification gate (plus owner manual checks for web & GPUI desktop).
- **Verification:** Full standard verification gate in [README.md](README.md) + `cargo test --locked -p nod-desktop`.

---

## Stop / Escalate If

- `n8n-io/nod` `6cd4e579` fails to fetch or a referenced commit introduces a new dependency or breaking web-asset bundle requirement.
- `deployment/self-host/docker-proxy.mjs` changes require updating container image tags or CI smoke fixtures (`ci-docker.yml`).
- GPUI desktop bots UI scope is deferred by the owner (server + `dist/web` can ship independently after `6H` backend + bundle steps).
