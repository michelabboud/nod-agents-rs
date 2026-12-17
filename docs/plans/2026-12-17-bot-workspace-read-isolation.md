# Bot workspace read isolation: completion audit and remaining-sharing spec

Status: audit + two faithful fixes shipped in this slice
(`slice resid2-botisolation`). Base commit: `c1b639c` on `main`
(after `7760194`, which pinned bot `.home` to `700` in prepare).
No new crate dependencies. The residual below is the part that
cannot be tightened faithfully without changing the documented
bot contract or the upstream Plan 06 slice 6G layout.

## 1. Documented contract (why some sharing is by design)

- Plan 06 slice 6G literal modes: thread root `755`, `team/` and
  `bots/` `1777` (sticky), bot folder owned by the bot uid with
  `HOME` plus isolated `NPM_CONFIG_PREFIX`/`PIPX_HOME` under
  `.home`, and a `team/` symlink inside each bot folder
  (`docs/plans/2026-12-14-plan-06-upstream-catchup-bots.md`, 6G;
  `crates/nod-providers/src/workspace/client.rs` `prepare_inner`).
- The bot prompt states the contract to every bot session:
  "Every chat writes only its own and reads everyone's", other
  bots' folders are readable but not changeable, and synced app
  content saved in a bot folder is explicitly readable by Nod
  and every other bot (`crates/nod-runtime/src/prompt.rs` bot
  prompt; same wording in the `bot` tool description in
  `crates/nod-runtime/src/tools.rs`).
- Write isolation is enforced by uid ownership plus the sticky
  bit (a bot cannot delete or replace another bot's folder,
  team note, or files under `1777` parents) and by the
  foreign-owner sweep in prepare step 1.

So cross-bot *reads* of the folder-root sync area, team notes,
owner files, and staged attachments are the documented
behavior, not a silent leak. The BACKLOG residual ("Bot
workspaces are write-isolated but readable across bots") is
therefore narrowed below to what was actually outside the
contract, plus the by-design remainder an owner decision would
be needed to change.

## 2. Closed by `7760194` (already on main)

- Bot `.home` pinned `chmod 700` and bot folder pinned `755`
  in prepare step 2 (`client.rs` `prepare_inner`, run as the
  bot uid). `.home` is the ancestor gate for `HOME`,
  `NPM_CONFIG_PREFIX={home}/.local`, `PIPX_HOME`, and
  `PIPX_BIN_DIR` (`protocol.rs` `bot_environment`), so all
  private home state is unreadable by every other uid in the
  container. Container file tools (`read`/`edit`/`write`/`bash`
  in `WorkspaceToolRegistry`, `crates/nod-runtime/src/executor.rs`)
  exec as the resolved bot uid and fail closed when the bot
  resolver errors, so they inherit this gate.

## 3. Closed by this slice

### 3.1 Moved-aside foreign entries (`.taken-*`) were world-readable

Prepare step 1 moved a foreign-owned `bots/<id>` folder or
`team/<id>.md` note aside in place (`bots/` or `team/`,
`1777`), keeping its original modes (typically `755`/`644`
under the `022` umask). Any other bot uid could thereafter
read the displaced bot's folder contents or note — data that
was explicitly judged not to belong to the current bot.

Fix: step 1 now creates `{root}/.nod-quarantine/` (`mkdir -p`,
`chmod 700`, node-owned) and moves `.taken-*` entries under
it. A plain `chmod` on the taken entry is not faithful: step 1
runs as `node`, which cannot chmod a foreign-owned entry. The
`700` node-owned ancestor is the gate; entry modes are
untouched, and the node owner keeps recovery access. Bot uids
cannot create or pre-plant `.nod-quarantine` because the
thread root is `755` node-owned (no write for other uids).

### 3.2 Host-side `share_file` bypassed the `.home` 700 gate

`dispatch_share_file` (`crates/nod-server/src/thread.rs`) read
workspace bytes on the host (`read_share_file` over
`workspace_root/<thread>/<relative>`) after only a lexical
`/workspace/<thread>/` prefix check in `resolve_publication`.
Two escapes from the container `700` gate:

- a bot session naming another bot's `bots/<other>/.home/...`
  path directly, and
- a bot session naming a symlink inside its own folder that
  points into another bot's `.home` (host reads follow
  symlinks; `read_share_file` uses `tokio::fs::metadata`/`File::open`).

Whether the host read actually succeeded depended on the
server process uid versus the bot subuids — an environment
accident, not a policy.

Fix: `bot_home_share_denied(relative, session_id, thread_id)`
fails closed. A bot session (`session_id = bot.id`, per
`DbBotAccountResolver` in `thread.rs` and `resolve_bot` in
`executor.rs`) may publish its own `.home` files and all
shared areas, but never a foreign `bots/<other>/.home`
subtree. The owner's main chat (`session_id == thread_id`)
owns every bot home and is unrestricted. The check runs on
the lexical relative path and again on the canonical
relative path (canonical root + canonical target, so
symlink smuggling outside the thread or into a foreign
`.home` is refused), and the canonical path is the read
target, closing the late-swap redirect. Non-owner sessions
that are not the owning bot (including a delegate child
with a fresh session id) are denied foreign *and* own-home
publication by this rule — fail-closed by design; see §5.

Other host reads audited: `bots.rs` retirement only calls
`Workspace::retire_bot` (container-side stop-check plus
team-note removal as `node`; the bot folder itself is left
in place for the owner, matching upstream). No other
`thread.rs` path reads workspace bytes by bot-controlled
path; staged-artifact reads go through the in-container
`ARTIFACT_READ_PROGRAM` under the caller's uid.

## 4. Remaining read-sharing (by design; needs an owner contract change)

These are faithful only if the §1 contract changes. Each item
names the exact mechanism, who can read what, and what a
strict-isolation variant would cost.

| # | Sharing | Mechanism | Strict variant cost |
|---|---|---|---|
| R1 | Other bots' folder-root files (`bots/<other>/*` outside `.home`) readable and listable by every bot uid and by `node` | Bot folder pinned `755` (client step 2); files created under the `022` umask are `0644` | Folder `711` would hide listing but not known-name reads; true isolation needs per-file ACLs or moving the sync area behind a server-mediated publish/read API, replacing the prompt contract and the "copy what you need" workflow |
| R2 | Owner files anywhere under the thread root readable by every bot uid | Thread root `755`; owner/`node`-written files default `644`/`755`; staged attachments are written `0755` dirs / `0644` files (`programs.rs` `ARTIFACT_WRITE_PROGRAM`, upstream `b75a6e00`) | Would break attachments a bot must read and owner drops meant for bots; needs a per-file sharing manifest the staging path does not carry today |
| R3 | All team notes readable by every bot | `team/` is `1777`; notes are the shared awareness surface (`team/<botId>.md`, `team/nod.md`) | Directly contradicts the team-note design; no faithful tightening exists |
| R4 | Connected-CLI installs under a bot folder (`nod-cli-<id>/`) traversable by other bot uids | Supervisor `sealed()` prefix is `{cwd}/nod-cli-<id>` in the `755` bot folder; the installer creates `700` dirs and `700` executables inside it (`programs.rs` `CLI_INSTALL_PROGRAM`, `sealed()`) | Executables are already `700` (unreadable/unexecutable by other uids, who also lack `x` on `bin`); only directory names/metadata leak. Moving installs under `.home` changes the sealed-path checks in the supervisor |
| R5 | Docker-proxy gate validates shape, not filesystem access | `deployment/self-host/docker-proxy.mjs` `allowedBotEnv` pins `HOME=/workspace/<thread>/bots/<bot>/.home`, the exact 5-var bot env, bot uid range, and thread-root/`/var/tmp` workdir | Correct as a launch gate; it is not a read-isolation mechanism and gains nothing from mode changes. (The task brief's "homedaemon" path does not exist in this repo; this proxy env gate plus prepare step 2 are the home gates.) |

## 5. Known fail-closed edge from §3.2

A delegate child spawned from a bot chat runs with the
parent bot's workspace session for container tools, but
`share_file` scope keys on `session_id`. Where a delegate
child's `session_id` is not the owning bot id, publishing
even its own bot-home files via `share_file` is refused.
Shared-area publication (folder root, `team/`, owner files,
staged attachments) is unaffected. Lifting this requires
resolving the caller bot from the turn row
(`SELECT bot_id FROM turns WHERE id = ctx.turn_id`) inside
`dispatch_share_file` instead of trusting `session_id`
equality; that is a deliberate follow-up, not done here
because `session_id == bot.id` is the invariant every other
consumer (`resolve_bot`, `DbBotAccountResolver`) already
relies on.

## 6. Verification for this slice

- `workspace::client::tests::bot_session_prepares_folders_then_execs_as_bot_user`
  — step 1 script now asserts the `700` `.nod-quarantine`
  creation and `.taken-*` destination under it, and the
  absence of in-place `.taken-*` destinations.
- `bot_home_share_denied_scopes_bot_sessions_to_own_home`
  (`thread.rs` tests) — foreign `.home` denied for another
  bot and for an unrelated session; own `.home`, foreign
  folder-root sync files, team notes, and owner files
  allowed; owner main chat unrestricted; `sub/.home`
  lookalikes are not the private home.
- `workspace::programs::tests::artifact_programs_keep_nofollow_walk_and_fsync`
  — unchanged guard that staged-path modes stay bot-readable
  (privacy lives in the `.home` ancestor, §2).

Environment for every cargo run: wait-loop until free disk
on `/` is at least 8 GB and 1-minute load is at most 40,
`TEST_DATABASE_URL=postgresql://nod:nod-local@127.0.0.1:54329/nod`,
`CARGO_INCREMENTAL=0`. `/mnt/d` untouched; no `cargo clean`
of other worktrees.
