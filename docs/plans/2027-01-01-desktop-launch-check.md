# Desktop launch check in CI

Status: proposed, not approved. Plan only, no code in this change.
Base: `06e0e91` (1.37.3).
Source: [BACKLOG.md](../../BACKLOG.md), verification gaps, 2026-12-18 "desktop live launch".

## What's missing

CI builds `nod-desktop` and runs its tests, but never starts it. The first live launch panicked with "GTK has not been
initialized" before the window opened (fixed in 1.36.15), and nothing in CI would have caught it.

## Why it matters

A start-up crash makes the app unusable, and it passes every check that exists today. `release.yml` ships this binary
for every platform.

## What would change

One step at the end of the `checks` job in `.github/workflows/ci.yml`, after the debug build of `nod-desktop`:

1. Install Xvfb, a software Vulkan driver and a D-Bus session launcher on the runner.
2. Start the binary under `xvfb-run` with a throwaway profile folder, in remote mode pointed at an unused loopback
   address. Remote mode starts no server and no PostgreSQL, so the step checks the window path alone.
3. Fail if the process exits within about 10 seconds or if the log holds a panic. Otherwise stop it and pass.
4. Put the logic in a small script under `.github/scripts/`, next to `check-packaging-refusal.py`, so it can also be run
   by hand on Linux.

**Owned files:** `.github/workflows/ci.yml`, one new script, and the BACKLOG line. No change to the app.

## How it would be tested

- The check passes on the current build.
- It fails on a build with a deliberate panic in start-up, and on the tray setup from before 1.36.15.
- Five runs in a row pass on the hosted runner, to show that the wait is long enough.

## Open decisions

1. Whether a software Vulkan driver is enough for GPUI on a hosted runner. This is untested and is the first thing to
   try. If it is not, the check needs another display setup or a runner with a GPU.
2. Linux only, or macOS and Windows too. Suggested: Linux first, since CI runs only there today.
3. Local mode later: a second check could start the bundled server and PostgreSQL. It is slower and covers more.

The backlog also records that stopping the app with a signal leaves its local server running. Remote mode avoids that
here, and the fix stays its own item.
