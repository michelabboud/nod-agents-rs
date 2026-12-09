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
| Vault ciphertext compatibility (AES-256-GCM, AAD-bound) | `vault-crypto.ts`: `nonce‖tag‖ct` base64, AAD = JSON binding array | `aes-gcm` crate, byte-identical; cross-decrypt fixtures both directions (Phase 2 exit gate) |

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
  webhooks, single-state OAuth callbacks, `POST /api/access`,
  `GET /api/privacy`, single-use sign-in capability pages.
- NUL characters in API text refused with 400 before storage.
- Errors state the specific cause/status with secrets removed; never
  replace a specific cause with a generic warning; never infer billing
  from quota/rate-limit signals.
- Conversation traces leave only while the owner's switch is on;
  analytics carry bounded values only; feedback diagnostics are
  redacted and owner-reviewed before sending.
- Desktop windows: process sandboxing + context isolation, no Node
  integration/webviews (Electron today; Tauri capability model after
  Phase 5b, with network permissions limited to the selected server).

## Known limits (unchanged by migration)

The server and browser provider can read secret values (no hardware
key service); the destination website receives what is submitted; the
checker is a model and can be wrong — strong decision models scored
240/240 on upstream safety fixtures while a small model leaked 8 unsafe
actions, so decision-model guidance stays part of onboarding. The
migration preserves these limits honestly rather than claiming the Rust
rewrite fixes them.
