# 0002 — Desktop local server's vault key lives in an owner-only profile file

Status: accepted 2026-12-18

## Context

In desktop mode the server selects the environment key store and expects the
desktop shell to inject `NOD_VAULT_KEY`, the master key that seals saved
credentials (model API keys, app connections). Upstream's Electron shell
generates 32 random bytes once, seals them with `safeStorage` (Keychain,
DPAPI, libsecret/kwallet) in `settings.json`, and refuses to run on the
plain-text backend. The Rust desktop shell injected nothing, so its first live
launch (2026-12-18) failed: the server exited with "Unlock or configure Nod's
key store before connecting apps". The test machine (WSL2) runs no Secret
Service, so an OS-keychain-only design would not have started there either.

## Decision

On first local launch the shell creates `<profile>/vault-key`: standard base64
of 32 OS-random bytes (`getrandom`), written atomically with mode 0600 inside
the 0700 profile directory, validated with the server's own
`parse_credential_key`. Every later launch reuses it and passes it to the
child server as `NOD_VAULT_KEY`. A present but invalid key file is an error
that names the file and is never replaced, because replacing it would make
every sealed credential unreadable.

## Alternatives rejected

- **OS keychain only (`keyring` crate, upstream parity).** Strongest at rest,
  but it fails closed on machines without a running secret service (WSL,
  headless or minimal Linux sessions), which is the failure being fixed. It is
  also a new direct dependency that needs vetting. Kept as the follow-up:
  seal the file's key in the keychain when one is available.
- **Let the desktop-mode server fall back to its filesystem key store.**
  The same protection, but it changes the server's desktop contract (shell
  injects the key) and spreads key ownership across two processes.
- **Derive the key from something already stored (owner id, token).** Those
  are not secret enough and are not 32 random bytes.

## Consequences

- At rest, the key is as safe as the user account: the same protection the
  server's default Linux `filesystem` store already gives. It is weaker than
  upstream on macOS and Windows until keychain sealing lands (BACKLOG).
- Backups of the profile folder must include `vault-key`; losing it makes the
  saved credentials unreadable (they must be re-entered).
- The key never appears in logs: `LaunchSpec`'s `Debug` prints extra-env
  keys only, and the invalid-key error does not echo the file's contents.
