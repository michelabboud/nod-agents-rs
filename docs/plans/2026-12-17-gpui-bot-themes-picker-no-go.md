# GPUI Bot Themes Picker — No-Go Spec

Status: no-go for this slice. No production code changes.
Base: `c1b639c` on `main`.
Scope item: [BACKLOG.md](../../BACKLOG.md) line 24 — "Bot starter-theme
picker in the GPUI desktop app (Plan 06 slice 6H marked it optional;
server screening and pass cards shipped)."

## Verdict

Do not build a GPUI bot-themes picker now. There is no faithful
minimal version: the data never reaches the desktop app, and the
desktop app has no bot surface for a picker to live on. A card
rendered against today's interfaces would be unreachable UI, and
reaching the data requires a server change plus the deferred
desktop bots UI (Plan 06 slice 6H owned-files note: "optional
follow-on native GPUI bots UI: selector, CRUD modals, pass
button", `docs/plans/2026-12-14-plan-06-upstream-catchup-bots.md`
line 153). That is a feature slice, not picker wiring. The
smallest honest future design is staged at the end of this spec.

## What exists today (verified by reading every cited body)

### Server generation exists; a themes API does not

- `BotThemes::offer` runs fire-and-forget after bot creation:
  `crates/nod-server/src/bots.rs:642-646` spawns it after the
  `POST /api/bots` commit. Failures are logged and swallowed
  (`bot_themes.rs:295-303`).
- Themes are written onto the new bot's greeting message, not
  returned from an endpoint: `bot_themes.rs:265-291` builds
  tasks `[{id, title, source: "web", origin: "helper"}]` and
  UPDATEs the greeting's `text` and
  `suggestions = {intro, tasks}` JSON. Screening/capping is
  `checked_themes` (`bot_themes.rs:85-120`, max 3).
- Generation is gated on the created bot's sole greeting message
  existing (`bot_themes.rs:202-215`, `280-281`): no bot, no
  greeting, no themes.
- The route table has no themes route: bot routes are only
  `POST /api/bots`, `PATCH|DELETE /api/bots/{id}`, and
  `GET /api/bots/{id}/messages` (`crates/nod-server/src/lib.rs:2293-2299`).

### The server never serializes suggestions to any client

- Server `MessageView` has no `suggestions` field
  (`crates/nod-server/src/thread.rs:261-285`).
- Main-chat rows select fixed columns without `suggestions`
  (`thread.rs:2980-2986`, tuple `PublicMessageRow` at
  `thread.rs:2948-2960`) and filter `bot_id IS NULL`
  (`thread.rs:2983`).
- Bot-chat rows do the same: `bot_messages` selects no
  `suggestions` column (`crates/nod-server/src/bots.rs:997-1004`)
  and constructs `MessageView` without one
  (`bots.rs:1019-1042`).
- `GET /api/state` additionally drops bot messages from the main
  list (`lib.rs:440-450`) and carries bot cards in `bots`
  (`lib.rs:428`, `451-453`).
- Upstream contrast: `messageFields` in upstream `app.ts:83`
  includes `m.suggestions`. The Rust port dropped it.

### The desktop has no bot surface at all

- Client methods are health/session/configuration/state/older/
  send/approval/events/artifacts/feedback/stop only — no bot
  calls (`crates/nod-desktop/src/client.rs:432-644`). The send
  body is `text` + `clientMessageId` only and says thread fields
  are not modeled yet (`client.rs:243-252`).
- Desktop `StateResponse` decodes only
  `thread_id`/`messages`/`has_more` (`client.rs:210-215`); the
  server's `bots` field is ignored. Desktop `MessageView` has no
  `suggestions` and no `bot_id` (`client.rs:142-160`).
- State holds one conversation (`crates/nod-desktop/src/state.rs:255`
  `thread_id()`), and the sidebar says so: "One active
  conversation per account. Enter sends." (`ui.rs:2972`; the file
  is `crates/nod-desktop/src/ui.rs`).
- There is no `botId`/`bot_id` anywhere under
  `crates/nod-desktop/src/`.

### The web behavior a picker would mirror

- Web renders `message.suggestions` as task cards (upstream
  `src/web/pages/chat.tsx:2708`, `TaskCards` at `chat.tsx:281-405`):
  an intro bubble plus one button per task (`chat.tsx:326`,
  `397-398`).
- Choosing a card sends the title as an ordinary chat message:
  `onStart` calls `send(task.title, [], null, 'task_card')`
  (`chat.tsx:2726-2739`). Card state (idle/working/done) is
  derived from later messages and tasks upstream.

## Why every smaller shape fails

- Pre-creation picker (choose a theme while creating a bot):
  impossible faithfully. Themes do not exist before the bot and
  its greeting exist (gating above), the desktop has no
  bot-create UI, and a preview would need a new server endpoint
  with new semantics (curator spend without a bot, screening and
  preparation-limit reuse). That is new feature design, not
  wiring to an existing API — there is none.
- Greeting card in today's desktop chat: unreachable. Desktop
  only loads the main thread, whose rows exclude bot messages
  and omit `suggestions`; the bot greeting with its themes is
  in no payload the desktop receives. Rendering code against
  absent data is placeholder UI.
- Card on the main-chat greeting instead: main-chat suggestions
  are onboarding suggestions, not bot themes. Substituting them
  would mislabel the feature, and it still needs the server
  serialization fix below before any data arrives.

## Smallest future design (staged, each stage ships alone)

### Stage A — server serializes suggestions (prerequisite)

- `thread.rs`: add `suggestions: Option<serde_json::Value>` to
  `MessageView` (`thread.rs:261`) with
  `skip_serializing_if = "Option::is_none"`; add the column to
  the `message_rows` SELECT (`thread.rs:2980`), to
  `PublicMessageRow` (`thread.rs:2948`), and through
  `row_views` (`thread.rs:3035-3080`). Check the
  `search_messages` tuple path (`thread.rs:3094-3129`) reuses
  the same conversion.
- `bots.rs`: add `suggestions` to the `bot_messages` SELECT
  (`bots.rs:997`) and construction (`bots.rs:1019-1042`).
- Tests: HTTP-level assert that `GET /api/bots/{id}/messages`
  greeting carries `suggestions.tasks` titles after an offer
  (the DB-row assert exists at `bot_themes.rs:576`); assert the
  main-state greeting carries onboarding suggestions (the
  existing route test at `crates/nod-server/tests/gap_routes.rs:796`
  asserts counts only).

### Stage B — minimal desktop bot surface

- `client.rs`: decode the `bots` already present in
  `/api/state` (`lib.rs:428`); add a bot-messages fetch for
  `GET /api/bots/{id}/messages`; extend the send body with
  optional `botId`. The server submit already supports and
  validates `botId` (`thread.rs:1635-1641`).
- `state.rs`: add a current-bot context beside the single
  `thread_id`; switching bots loads that bot's messages and
  scopes sends/echoes/drafts to it; refresh events refetch the
  open bot thread (the offer path already fires
  `events.refresh()`, `bot_themes.rs:289-291`).
- `ui.rs` sidebar: a bot selector next to the existing
  THREAD/SERVER sections (`ui.rs:2900-2965`), including a main
  entry. No bot CRUD in this stage.

### Stage C — the card (the actual picker)

Natural home, pattern already in the tree: render a
`suggestions_div` beside the approval card inside the message
bubble (`ui.rs:3027-3147`, bubble assembly at `ui.rs:3227-3246`;
per-item action rows precedent: attachments at
`ui.rs:3148-3216`).

- `client.rs`: tolerant `SuggestionsView { intro, tasks:
  [{id, title, ..}] }` decode on `MessageView`, following the
  `AttachmentView` precedent (`client.rs:116-137`): absent or
  malformed shapes decode as no card, never fail the page.
- `ui.rs`: intro line plus one button per task title; click
  sends the title into the current context through the
  existing send path (`send_draft`, `ui.rs:1263-1310`),
  extended with `botId` from Stage B. Buttons disable while
  sending or once a later user message in the same thread
  equals the task title (minimal answered derivation; web's
  richer task-status derivation is out of scope, noted below).
- Tests: client decode test (precedent `client.rs:717`);
  `#[gpui::test]` render test with a preseeded greeting showing
  titles (precedent `ui.rs:3803`); click test against the
  loopback fake server asserting the posted title and `botId`
  (precedent `ui.rs:3902`, `3989`).

### Explicit non-goals and open decisions for that slice

- No pre-creation picker and no new generation endpoint unless
  the product asks; creation stays in web, desktop consumes
  created bots.
- No web `TaskCards` parity: no connection logos, kind/ongoing
  labels, lifecycle states, or analytics. Bot-theme tasks are
  `{source: "web", origin: "helper"}` with no `kind`
  (`bot_themes.rs:267`), so plain title buttons are faithful
  for this source.
- Decide: render any well-formed `suggestions` (web does,
  `chat.tsx:2708`), which also surfaces main-chat onboarding
  cards once Stage A lands — recommended — or gate on
  `origin == "helper"` for bot themes only.

## Close-out for this item

The BACKLOG line stays open until Stage A is scheduled; the
picker itself is Stage C. Re-scope the backlog item to Stage A
(server suggestions serialization) if it is picked up earlier,
since B and C cannot start without it.
