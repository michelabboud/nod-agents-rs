# 06 — Security invariants that must survive migration

These are the security requirements for the Rust port, drawn from the
original Nod trust and security documentation. The implementation notes
identify relevant controls. The
[release checklist](release-checklist.md#2-pre-v-high-deep-review-gate-backlogmd-verification-gaps)
requires re-checking the requirements against the release candidate.

## Authority

| Invariant | Original enforcement | Rust mechanism |
| --- | --- | --- |
| Only owner words, schedule instructions, standing rules and approvals authorise; page/email/tool content never does | `trust.ts` evidence roles (`message:N`, `schedule:N`, `standing`, `rules`, `read`) | [Trust checking](../crates/nod-server/src/trust.rs) resolves owner evidence into a typed `TrustBasis` |
| Checker must quote covering words; server verifies the quote exists in shown evidence | `trust-basis.ts` quote check | The server validates the cited evidence source and takes the displayed excerpt from that source |
| "Ask first" rules force prompts; "never" rules block even reads; payments always ask | `trust.ts` rules instructions + precedence | The trust check evaluates owner rules. Payment authorization also has its own confirmation flow |
| Confirmation binds exact action + arguments, runs once; interrupted ⇒ `uncertain`, never re-run | `approvals.ts` claim/release lifecycle | [Approval service](../crates/nod-server/src/approvals.rs) claims pending approvals and tracks dispatch outcomes |
| Background work: reads/drafts only unless standing instruction/rule covers; uncovered ⇒ refuse, don't ask | `trust.ts` origin handling (`event` source) | Turn origin controls whether the approval flow can ask the owner |

## Secrets

| Invariant | Original enforcement | Rust mechanism |
| --- | --- | --- |
| No tool returns a password/code/card to the model; model never asks for secrets in chat | Vault ports return entry metadata only; prompt rule + CVV interception (`vault-chat-code`) | The [Vault](../crates/nod-server/src/vault.rs) manages credential storage. The [payment code flow](../crates/nod-server/src/payments.rs) intercepts card verification values before the model |
| Known secret values redacted from tool output/screenshots | `redaction.ts`, browser masking | [Redaction helpers](../crates/nod-server/src/redaction.rs) scrub sensitive values before output and logging |
| Private entry only on the exact origin, one unobservable step; model view locks afterwards; page scripts paused | `agent-browser` credentials flow (provider-side) | Preserved by keeping the provider contract; Rust bridge adds frame-origin assertions before entry |
| Provider keys never enter workspace, browser or prompts | Container env hygiene; sandbox builders | The [workspace transport](../crates/nod-providers/src/workspace/transport.rs) clears the subprocess environment and passes workspace settings to `docker exec` explicitly |
| Vault ciphertext compatibility (AES-256-GCM, AAD-bound) | `vault-crypto.ts`: `nonce‖tag‖ct` base64, AAD = JSON binding array | The [Vault implementation](../crates/nod-server/src/vault.rs) uses the upstream format. Cross-implementation decrypt fixtures, including bindings with escaped characters, are a compatibility check |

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

- Scope queries and routes to the owner. Protected API routes use an
  access-key session, a configured bearer token (`NOD_AUTH_TOKEN`), or
  the desktop per-launch token. The
  [access middleware](../crates/nod-server/src/access.rs) and router
  define exceptions for health, access exchange, privacy, verified
  webhooks, OAuth callbacks, and scoped capability links.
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
- Upstream analytics, trace sharing, feedback delivery, and onboarding
  email are disabled in the [server composition](../crates/nod-server/src/main.rs)
  regardless of saved preferences. Usage telemetry can go to an
  operator-configured OpenTelemetry collector.
- The [desktop client](desktop-decision.md) renders the interface with
  native GPUI and communicates with the selected server over HTTP.

- Secret redaction and model connect (Phase 3b): the upstream
  span-based redactor ports 1:1 (secret fields, bearer/basic auth,
  PEM blocks, private routes/queries/userinfo, literal secrets and
  their percent-encoded variants, bounded payload compiler with
  embedded-JSON handling) and scrubs curator inputs, learned-skill
  text, classification requests, and catalog-connect errors. Model
  credentials seal into the app-grant vault at connect time;
  discovery errors never echo the key, endpoint URL, or credential.

- Analytics and trace modules retain validation and redaction logic.
  Upstream analytics and trace delivery are disconnected in the shipped
  server. The trace redaction port does not implement upstream's
  `libphonenumber-js` detector.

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
  of the upstream field-aware span redactor. The shipped server disables the feedback delivery adapter and the
  agent's bug report workflow reports delivery as unavailable.

- Channel settings (Phase 3e): provider credentials are sealed
  with the vault key under an owner+provider binding and are
  never returned by the settings API; pairing codes are stored
  as SHA-256 hashes with a 15-minute expiry and compared in
  constant time. Setup verification calls Telegram/Graph with
  15-second timeouts and redacts tokens (raw, JSON-escaped, and
  URI-encoded variants) from every error surface. Webhook URLs
  must be public HTTPS on the exact channel webhook path
  (no IP-literal or internal-suffix hosts). The
  [channel transport](../crates/nod-server/src/channel_transports.rs)
  supports applying settings to the live service. Webhook registration
  recovery runs at startup.

## Known limits

The server and browser provider can read secret values (no hardware
key service); the destination website receives what is submitted; the
checker is a model and can be wrong — strong decision models scored
240/240 on upstream safety fixtures while a small model leaked 8 unsafe
actions, so decision-model guidance stays part of onboarding. The
Rust implementation has the same architectural limits.
