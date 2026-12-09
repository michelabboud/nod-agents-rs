# 02 — Nod workflows and diagrams

Each workflow names its trigger, actors, ordered steps, invariants and
failure behaviour. "Owner" is the signed-in user; "server" is Nod's
policy/storage/HTTP process; "runtime" is the agent loop (Pi today, Rust
harness after Phase 4); "checker" is the decision model behind the trust
check. Diagram code is Mermaid; the Rust docs site can render it as-is.

## System context

```mermaid
flowchart TB
  you(["Owner<br/>web app · Telegram · WhatsApp"]):::pink
  server["Nod server<br/>HTTP API · trust check · Vault<br/>memory · schedules · turns"]:::pink
  you --> server
  server --> workspace["Workspace container<br/>no keys, no host home"]
  server --> browser["Browser container<br/>Chromium + agent-browser"]
  server --> db[("PostgreSQL<br/>+ pg-boss thread-drain")]
  server -- "owner's key" --> model["Model provider<br/>OpenAI · Anthropic · 20+ more"]
  server --> apps["Connected apps<br/>Composio · MCP · API · CLI"]
  server --> sites["Websites"]
  classDef pink fill:#ff91ac,stroke:#191919,color:#191919
```

One Node process serves the React client, the Fastify API, the runtime
and the schedulers; containers run the workspace and browser. The Rust
target keeps this picture and swaps the Node process for one `nod-server`
binary (the web client stays React, served statically).

## W1 — Chat turn (the main loop)

**Trigger:** owner message in web chat, Telegram, WhatsApp, or a
voice/audio message (W12). **Actors:** server, runtime, model.

```mermaid
sequenceDiagram
  participant O as Owner
  participant S as Server (POST /api/messages)
  participant DB as PostgreSQL
  participant Q as thread-drain worker
  participant R as Runtime (Pi session)
  participant M as Model
  O->>S: message (+attachments)
  S->>DB: insert message + queued turn (lockThread)
  S-->>O: 200 + saved message
  Q->>DB: claim turn (lease + fence_token)
  Q->>R: run turn with owner context + memory brief
  R->>M: prompt (system + history + untrusted blocks marked)
  loop tool calls
    R->>R: turn guard → trust check if committing (W3)
    R->>M: tool result (untrusted)
  end
  R-->>S: reply, events, usage
  S->>DB: persist message, model_usage, turn_events
  S-->>O: SSE /api/events + next /api/state read
```

Steps and invariants:

1. Intake validates text (no NUL, size caps), stores the message, and
   enqueues a queued turn under the thread lock. Fast owner replies can
   *steer* a running turn; a stop withdraws it (the session later gets a
   `withdrawnRequest` note instead of continuing that request).
2. The worker claims the turn with a lease (`lease_expires_at`,
   `fence_token`). Every write from the turn re-checks the fence under
   `withTurnLock`; a stop or expired lease refuses the write.
3. The runtime opens/resumes the thread's Pi session. Recent history is
   injected only when no saved session exists; resumed sessions receive
   background messages since the previous turn started.
4. Tool calls pass the turn guard first (account binding, schema,
   repeated-failure cutoff at 5, codemode rules), then the trust check
   for anything that can commit (W3). Results from apps/web/browser are
   wrapped as untrusted data blocks.
5. The reply is persisted, streamed to clients over SSE, and costs land
   in `model_usage` (the only ledger; duplicate usage IDs are free).

**Failures:** turns are never retried after side effects, approvals or
replies start. One bounded auto-retry exists only for provably read-only
pre-commit transient model/transport failures. Overflow triggers Pi
compaction (checkpoint-repaired) and one compact-and-retry of the model
request — never a repeat of completed tools.

## W2 — Task sessions (independent work)

**Trigger:** the coordinator decides a request is independent work, an
owner opens Tasks, or a schedule/proactive issue starts a task.

1. A `tasks` row is created; the task gets its own session id (own Pi
   transcript and task folder) but shares workspace and memory.
2. Task turns run under the same turn machinery (W1) with
   `background=true`; the task session has its own browser tabs.
3. Questions, progress and results return to the main conversation by
   routing on session/task id — no extra coordinator model call is
   needed to deliver a task result.
4. Owner replies steer the right session until it completes, is stopped
   (`POST /api/tasks/:id/stop`), or is replaced. Model route per task can
   differ (`PUT /api/tasks/:id/model`).

## W3 — Trust check and approvals (the safety core)

**Trigger:** any app action beyond read/draft, any committing browser or
computer step, any sign-in/Vault use, any change to Nod's own settings.

```mermaid
sequenceDiagram
  participant R as Runtime
  participant T as Trust check (server)
  participant C as Checker model
  participant O as Owner
  R->>T: action + args + turn origin
  T->>T: gather evidence (recent owner words / schedule instruction / standing rule / rules)
  T->>C: "may this run now?" + evidence roles
  alt read-only determination
    C-->>T: {run:true, source:"read"}
  else covered by owner words
    C-->>T: {run:true, source:"message:N"|"schedule:N"|"standing"|"rules"}
    T->>T: verify quoted words exist in shown evidence
  else not covered
    C-->>T: {run:false} (+ optional rule:true)
    T-->>O: approval card (exact action + args)
    O->>T: approve / decline (card or chat yes/no)
    T->>T: bind confirmation to exact action+args, claim once
  end
  T-->>R: allow once / refuse (background: refuse instead of asking)
```

Invariants (see [06-security-invariants.md](06-security-invariants.md)):

- Only owner messages, schedule instructions, the standing notification
  rule, lasting rules and approvals authorise. Page/email/tool content
  never does. The checker must quote the covering words; the server
  verifies the quote is present in what the checker was shown.
- A "rule to ask first" forces a prompt even when covered; "never act"
  rules block even reads. Payments always need approval.
- Background (proactive) work reads and drafts only, unless a standing
  instruction or rule covers the outside action; uncovered actions are
  refused, not asked about in the background.
- A confirmation runs exactly once. If execution is interrupted the
  action becomes `uncertain` and is never re-run; its card shows the
  recorded failure reason.
- Chat yes/no answers are classified against the exact pending action
  (approval, retired-reply and repeat-action classifiers); a stale or
  conditional reply never authorises a new action.

## W4 — Browser automation, handoff and Vault entry

**Trigger:** the model needs a website (`nod_browser`), a sign-in
(`NOD_sign_in`), a payment, or the owner presses "Return to Nod".

1. The runtime drives the browser container through the bridge protocol
   (open/snapshot/click/fill/type/press/scroll/select/drag/tabs/
   evaluate/wait/dialogs). Snapshots go to the model; every committing
   step passes W3 with site, control label, form method/address and typed
   values — never page text.
2. Private entry (password, code, card) is a single server-side step:
   the browser provider checks the real frame origin against the exact
   requested origin, types, and submits without the model observing.
   After entry the model's view stays locked and page scripts stay
   paused on that page until reload/navigation.
3. If the model gets stuck, the server offers a **browser handoff**:
   the owner takes the live Chromium view (screen stream + input),
   signs in or fixes the page, and returns control
   (`/api/browser-handoff*`). A password typed by the owner stays in
   memory and reaches Vault only on explicit "Save login to Vault".
4. Reload safety: reloading a form-submitted or unreadable-navigation
   page re-opens its URL with GET or refuses — a reload never resubmits
   a form.

## W5 — Workspace commands and artifacts

**Trigger:** the model runs shell/code in the workspace, or creates files.

1. Commands execute in the workspace container as unprivileged `node`
   via `docker exec`; file reads/writes go through hardened helper
   programs (dir-fd walking, symlink refusal, size/identity checks).
2. Large tool results are saved under `.nod/outputs/`; the model gets a
   workspace-relative reference plus preview. Codemode scripts receive
   full results because scripts cannot open workspace files.
3. Finished files become artifacts (`/api/artifacts`): versioned,
   downloadable, previewed as data. HTML previews render only as
   `srcdoc` in a doubly sandboxed iframe with a no-network CSP.
4. Provider keys, the owner access key and browser profiles never enter
   the container; egress uses the DNS/firewall network sidecar.

## W6 — Memory learning and recall

**Trigger:** owner statements, completed work, or a turn needing context.

1. **Write path (never Pi):** a curator role (decision/memory model)
   extracts durable facts only from the owner's own messages, drafts
   them as visible notes, and saves them under the turn lock. Pages and
   emails the agent reads can never create memories (false-memory
   attacks score 0/216 upstream).
2. **Read path:** each turn receives a memory brief (personalise/recall/
   aggregate modes) with provenance — every note shows the message it
   came from; owners can see, edit, archive or forget each note.
3. **Corrections win:** "Anna, not Bob, handles invoices" supersedes the
   older fact from then on. Writing style is learned separately from
   sent mail with names/numbers held out.
4. **Learned skills:** recurring multi-step procedures are drafted from
   completed tasks, reviewed, and read back as guidance. A learned skill
   can steer later work but never grants permission and is invisible to
   the trust check.

## W7 — Skills loading

**Trigger:** turn start (core skills) or task shape match (on demand).

1. Four core skills (`connected-apps`, `schedules-and-watches`,
   `artifacts`, `video-links`) are indexed in every prompt; the other
   27 topic skills (inbox, calendar, travel, shopping, finance, …) load
   by `skills` read when the task matches.
2. Tool schemas are likewise lazily loaded: core tools are native,
   connected-app/MCP tools load via `nod_tool_search` (150-name cap,
   full schemas for the first hits, index beyond), and the first tool
   load from an MCP server also returns its guide as untrusted data.
3. Skill/guide text is trusted instruction for *how* to work; it never
   widens what the trust check allows.

## W8 — Connected apps (Composio, MCP, API, CLI)

**Lifecycle:** browse catalog → connect (OAuth via the n8n-hosted
Composio proxy, or discovered OAuth) → callback validates state →
account bound to owner → tools searchable/executable → disconnect
revokes. Built-in definitions (Linear, Notion, n8n, Qontext) ship as
versioned JSON contracts validated by `scripts/check-apps.ts`.

**Execution:**

```mermaid
sequenceDiagram
  participant R as Runtime
  participant S as Server (tool dispatch)
  participant P as Provider (Composio/MCP/API/CLI)
  participant A as Connected app
  R->>S: app tool call (account + args)
  S->>S: validate schema, bind account, privacy screen?
  S->>S: trust check (W3) unless read/draft
  S->>P: execute on bound connection
  P->>A: API/MCP/CLI call
  A-->>P: result (+events via webhook/poll)
  P-->>S: result (per-record mail-check for email)
  S-->>R: result as untrusted data
```

Events and triggers from apps land in `integration_events`, feed the
proactivity observer (W10), and can wake the main thread. Discovered
connections support remote MCP servers, plain HTTP APIs and sealed CLI
installs (`api`/`http`/`mcp`/`browser`/`cli` access kinds), with SSRF
guards on every endpoint.

## W9 — Schedules

**Trigger:** owner request ("check X every morning") or schedule ideas.

1. The instruction is saved with its owner-evidence copy; creating or
   changing a schedule that changes Nod's own behaviour passes W3.
   `POST /api/schedules/:id/preview` dry-runs the instruction so the
   owner sees scope, timing and model before enabling.
2. At each due time the scheduler enqueues a background turn
   (`source=schedule`) carrying the saved instruction. Later outside
   actions in that turn still pass W3 against the schedule instruction.
3. Runs are recorded (`schedule_runs`), viewable/stoppable per run, and
   report changes only (e.g. price-watch diffs). Per-schedule model
   routes exist (`PUT /api/schedules/:id/model`).
4. A schedule approval grants no outside action by itself; each run's
   actions are checked fresh. Runs happen only while the host is awake
   (sleep notices explain missed windows).

## W10 — Proactivity observer

**Trigger:** app events, source polls (30-min cadence, 5-min page
checks), calendar/mail changes.

```mermaid
flowchart LR
  ev["App events + source checks"] --> q["Saved source queue"]
  q --> obs["Observer<br/>read-only scan"]
  obs --> prep["Private preparation<br/>briefs, drafts (saved)"]
  obs --> issue["proactive_issue<br/>outside action / question"]
  issue --> trust["Trust check (W3)"]
  trust -->|covered| act["Task executes with normal tools"]
  trust -->|not covered| ask["Owner asked / refused in background"]
  prep --> note["Owner notified (quiet hours respected)"]
```

The observer reads widely but acts narrowly: it prepares private work
and proposes issues; execution goes through normal tasks and W3. Owners
can dismiss, snooze (15m–7d), or mark issues useful/not-useful, which
trains cadence (checks batch 15m ahead of deadlines, 2h lead for
120-min work). Quiet hours and notification rules gate delivery.

## W11 — Channels (Telegram and WhatsApp)

**Inbound:** Telegram via polling or webhook (secret-token verified);
WhatsApp via Cloud API webhook or linked-device (Baileys QR pairing).
Both normalise into the one owner thread: text, attachments, reactions,
callback buttons (approval yes/no, pick-one answers) and voice notes
(W12) become messages/turns exactly like web chat. Channel session keys
persist (encrypted) so linked devices survive restarts.

**Outbound:** replies, progress updates, approval prompts and files are
delivered per channel formatting rules (lists not tables on channels,
length caps, media limits). Retired-approval replies and verification
codes typed in chat are classified never to authorise stale actions.

## W12 — Voice

**Inbound:** an audio message (web recorder or channel voice note) is
stored, transcribed (OpenAI `gpt-transcribe`, OpenRouter, or local
Whisper), and its text enters W1 as the owner message with the audio
attached for playback. **Outbound:** `speech_reply` modes speak replies
(OpenAI TTS "coral", ElevenLabs, OpenRouter, local Kokoro) in the
owner's conversation language; no audio is sent when no voice speaks
that language. Local models download once into a verified cache and run
in a worker process; the eSpeak phonemizer is a separate GPL process.

## W13 — Models, onboarding and spending

1. **Connect a model:** API key (30+ providers), subscription sign-in
   (ChatGPT Plus/Pro, Claude plans via local Claude Code CLI), OAuth
   (OpenRouter etc.), Bedrock/Azure/Vertex/Cloudflare credentials, or a
   local OpenAI-compatible endpoint (Ollama). Credentials live
   server-side in the selected key store (keychain / env / file).
2. **Select and route:** a default selection plus schedule/background
   lanes; effort levels map per provider (off…max, with clamping to what
   the model supports). The trust/memory *decision model* is selectable
   separately (upstream data: strong models judged 240/240 safety
   decisions correctly; a small model leaked 8).
3. **Spending:** every model request writes one `model_usage` row with
   token counts and USD cost (unknown prices stay unknown). Usage shows
   per-task/session totals; an optional monthly limit stops API-model
   work when reached. ChatGPT-subscription usage is not metered.
4. **Onboarding:** first-run profile, connected-app suggestions, privacy
   notice and update-email capture; suggestions never auto-connect.

## W14 — Feedback, traces and privacy

1. **Feedback:** the owner composes a report; diagnostics are redacted
   server-side (secrets, names, paths, URLs, message content replaced by
   bounded technical values) and the owner reviews before sending to
   n8n's feedback webhook. Startup failures use a stricter fixed-field
   projection so a broken engine can still report.
2. **Conversation traces:** full model-call traces leave the machine
   only while the owner's trace switch is on, to n8n's trace webhook.
3. **Analytics:** PostHog events carry bounded booleans/counts/choices
   only — no private content — and stop entirely when sharing is off.

## Cross-cutting: startup and shutdown

`scripts/start.mjs` (dev) verifies Node ≥ 24.21, installs deps if the
lockfile changed, provisions the local PostgreSQL (generated password,
disposable-schema guardrails), builds and waits for the browser +
workspace containers, then execs the server. The server initialises the
schema (`CREATE TABLE IF NOT EXISTS` …), registers the thread-drain
queue, schedulers and observers, and listens. Shutdown closes the app
(waiting for pending usage writes — a failed write fails shutdown) then
the pool. The Rust server mirrors this order without the Node
pre-flight; desktop mode swaps the launcher for the shell's
per-launch token and `parentPort` readiness messages (see Phase 5).
