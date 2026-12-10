# 06 — Security invariants that must survive migration

Condensed from upstream `AGENTS.md`, the trust docs and
`docs/src/content/docs/trust/security-model.md`. Each invariant lists
where the original enforces it and the Rust mechanism that must preserve
it. A phase that cannot hold an invariant does not ship.

## Authority

| Invariant | Original enforcement | Rust mechanism |
| --- | --- | --- |
| Only owner words, schedule instructions, standing rules and approvals authorise; page/email/tool content never does | `trust.ts` evidence roles (`message:N`, `schedule:N`, `standing`, `rules`, `read`) | Typed `TrustEvidence` enum; untrusted blocks are a distinct type that cannot construct evidence |
| Checker must quote covering words; server verifies the quote exists in shown evidence | `trust-basis.ts` quote check | Same verification before any allow; failed quote ⇒ approval ask (or refusal in background) |
| "Ask first" rules force prompts; "never" rules block even reads; payments always ask | `trust.ts` rules instructions + precedence | Rule evaluation order ported verbatim, fixture-tested |
| Confirmation binds exact action + arguments, runs once; interrupted ⇒ `uncertain`, never re-run | `approvals.ts` claim/release lifecycle | Single-claim transaction (`SELECT … FOR UPDATE` on approval row) + outcome states |
| Background work: reads/drafts only unless standing instruction/rule covers; uncovered ⇒ refuse, don't ask | `trust.ts` origin handling (`event` source) | Turn-origin type drives the same branch; no UI path exists for background asks |

## Secrets

| Invariant | Original enforcement | Rust mechanism |
| --- | --- | --- |
| No tool returns a password/code/card to the model; model never asks for secrets in chat | Vault ports return entry metadata only; prompt rule + CVV interception (`vault-chat-code`) | Secret values behind a `Secret` newtype with no `Serialize`/`Display`; chat intake applies the same CVV classifier before the model |
| Known secret values redacted from tool output/screenshots | `redaction.ts`, browser masking | Redactor ported as a tracing/output layer; bounded-value-only errors (upstream redaction rule) |
| Private entry only on the exact origin, one unobservable step; model view locks afterwards; page scripts paused | `agent-browser` credentials flow (provider-side) | Preserved by keeping the provider contract; Rust bridge adds frame-origin assertions before entry |
| Provider keys never enter workspace, browser or prompts | Container env hygiene; sandbox builders | Bollard exec env allow-list; keys live only in `nod-server` memory + key stores |
| Vault ciphertext compatibility (AES-256-GCM, AAD-bound) | `vault-crypto.ts`: `nonce‖tag‖ct` base64, AAD = JSON binding array | `aes-gcm` crate, byte-identical; cross-decrypt fixtures both directions (Phase 2 exit gate). Open risk: JS `JSON.stringify` escaping vs Rust `serde_json` for bindings containing quotes/backslashes/unicode — golden vectors required |

## Browser and network

- Browser/web tools reach **public addresses only**: resolution-checked
  at connect time (no DNS rebinding window), proxies dropped. Rust:
  guarded `reqwest` resolver in `nod-providers` (`is_public_address`
  port), tested against private/reserved/rebind fixtures.
- Form-submission reloads never resubmit (GET re-open or refuse).
- Snapshots/typing without submit are non-committing; committing steps
  are judged by site + control + form method/address + typed values,
  never page text.

## Isolation

- Workspace runs unprivileged, no host home, no Docker socket, no keys,
  no browser profiles; egress via network sidecar. Connected CLI tokens
  reach only their sealed install as a dedicated user.
- Local files: desktop-only, off by default, owner-started chains only,
  post-symlink path checks (home/external roots, deny hidden/Library/
  AppData/secret-like/Nod-data/keep-out), never delete outright, never
  modify executables.
- Computer use: desktop-only, off by default, owner/schedule-started
  chains only; allowlisted `agent-desktop` commands only; password
  fields excluded and refused; keep-out apps refused server-side.
- Artifact HTML: sandboxed `srcdoc` iframe inside a second sandbox,
  no-network CSP, never in the app DOM.

## Client access and data hygiene

- Every query/route owner-scoped. Local `/api` needs the owner key
  (`NOD_DATA_ROOT/access-key`) or the desktop per-launch token;
  loopback is not identity. Auth-exempt set is exactly: verified
  webhooks at the literal paths `/api/webhooks/composio`,
  `/api/webhooks/telegram`, `/api/webhooks/whatsapp` (the exemption
  matches those literal paths only — renaming a provider id silently
  breaks its webhook, so the Rust port pins the table with a test per
  provider id), single-state OAuth callbacks, `POST /api/access`,
  `GET /api/privacy`, single-use sign-in capability pages.
- NUL characters in API text refused with 400 before storage.
- Errors state the specific cause/status with secrets removed; never
  replace a specific cause with a generic warning; never infer billing
  from quota/rate-limit signals.
- Trust engine precision: three engines sit behind the check (plain
  LLM + schema, a decision-model gate with dimension vetoes, and the
  local Jev gradient-boosted classifier). The Jev model file ports
  byte-for-byte: 45 features in JSON order (the 23-feature predicate
  set is a subset), base score −0.14126726474506346, threshold
  0.20324642956256866, 300 trees / 4588 nodes, `f32` staging throughout
  — near-threshold parity needs golden vectors (`Math.fround` vs Rust
  `f32`).
- Memory hygiene: unsafe entries (Luhn-valid card numbers, secret
  tokens, credential URLs) are dropped when the memory blob loads;
  inferred facts need verbatim quotes from cited owner messages.
- Conversation traces leave only while the owner's switch is on;
  analytics carry bounded values only; feedback diagnostics are
  redacted and owner-reviewed before sending.
- Desktop windows: process sandboxing + context isolation, no Node
  integration/webviews (Electron today; Tauri capability model after
  Phase 5b, with network permissions limited to the selected server).

- Secret redaction and model connect (Phase 3b): the upstream
  span-based redactor ports 1:1 (secret fields, bearer/basic auth,
  PEM blocks, private routes/queries/userinfo, literal secrets and
  their percent-encoded variants, bounded payload compiler with
  embedded-JSON handling) and scrubs curator inputs, learned-skill
  text, classification requests, and catalog-connect errors. Model
  credentials seal into the app-grant vault at connect time;
  discovery errors never echo the key, endpoint URL, or credential.

- Analytics and traces (Phase 3c): capture is consent-gated per
  owner (usage_data setting + revision, snapshot-bound captures
  die on revision change), events validate against the upstream
  schemas for the events this codebase emits and bounded-property
  rules for the rest of the catalog, and invalid events drop
  silently. Traces leave only while the owner's traces switch is
  on; payloads pass secret redaction, personal-data detectors
  (cards, IBANs, national ids, wallets, emails, IPs, MACs, owner
  names, personal JSON fields), home-path folding, and UUID
  pseudonymization before n8n delivery. Known gap: phone-number
  detection from `libphonenumber-js` has no selected Rust
  equivalent and is omitted in the personal-data port.

- Link previews (Phase 3d): every fetch re-runs the public-URL
  guard (https only for previews, ports 80/443, all DNS answers
  must be public incl. NAT64-embedded checks) and connects to the
  pinned IP, so DNS rebinding cannot retarget a checked host.
  Bodies are size-capped per purpose, headers capped at 16 KiB,
  non-identity encodings refused, redirects (max 3) re-guarded,
  and images pass full structural raster validation (PNG CRC +
  chunk rules, JPEG marker/entropy walk, WebP frames) before
  serving. The head scanner is a small tokenizer rather than a
  full HTML5 parser; well-formed heads behave identically.

- Feedback (Phase 3e): submissions are content-hashed, so a
  resubmitted id carrying different content conflicts (409) instead
  of overwriting the original; delivery envelopes carry the payload
  hash the n8n intake verifies. Attachments are magic-byte
  validated against their declared MIME type and size-capped
  (2 MB each, 4 MB total, 7 MB per request). Diagnostic reports are
  built from bounded, redacted collectors (24 h window, per-section
  row caps, 512 KiB report cap, aliased ids). Redaction composes the
  payload secret redactor with the personal-data detectors in place
  of the upstream field-aware span redactor — a documented
  divergence. The report's provider/model snapshot is captured at
  startup (live getters land with the Phase 4 runtime), and the
  in-memory diagnostic log has no file persistence yet.

- Channel settings (Phase 3e): provider credentials are sealed
  with the vault key under an owner+provider binding and are
  never returned by the settings API; pairing codes are stored
  as SHA-256 hashes with a 15-minute expiry and compared in
  constant time. Setup verification calls Telegram/Graph with
  15-second timeouts and redacts tokens (raw, JSON-escaped, and
  URI-encoded variants) from every error surface. Webhook URLs
  must be public HTTPS on the exact channel webhook path
  (no IP-literal or internal-suffix hosts). Known gap: applying
  settings to the live transport is a no-op until the Phase 4
  runtime lands; settings persist and report correctly, and
  webhook registration recovery runs at startup.

## Known limits (unchanged by migration)

The server and browser provider can read secret values (no hardware
key service); the destination website receives what is submitted; the
checker is a model and can be wrong — strong decision models scored
240/240 on upstream safety fixtures while a small model leaked 8 unsafe
actions, so decision-model guidance stays part of onboarding. The
migration preserves these limits honestly rather than claiming the Rust
rewrite fixes them.
