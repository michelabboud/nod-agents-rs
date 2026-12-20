# Local speech sidecar

External-runtime dependency: these scripts need `node` >= 18 on
PATH. The Rust server does not link them; at runtime the operator
points `NOD_LOCAL_SPEECH_BIN` at the sidecar executable, and the
server spawns it as `$NOD_LOCAL_SPEECH_BIN <cacheDir>` with
cwd = cache dir (`<data_root>/speech`) and an allowlisted
environment. Absent `NOD_LOCAL_SPEECH_BIN`, on-device voices are
unavailable and fail loud — exactly upstream's no-config branch.

## Included protocol scaffold

`nod-local-speech.mjs` is a protocol-complete scaffold: JSON-lines
framing, request-id demultiplexing contract, single-active-job
queue with the busy bound, and cache-marker probing. It contains
no inference: every job (`prepare`, `synthesize`, `transcribe`,
`decode`) fails closed with a `failed` reply naming the missing
bundle. It never writes `ready.json`/`input-ready.json` markers
it did not earn, so the Rust side never reports Ready for models
that cannot run. The scaffold exercises protocol and packaging checks. A working voice
requires an inference worker.

## Proposed inference worker

These were the original vendoring proposals. Check the package and model
terms and versions before adopting them.

1. Vendor upstream `src/providers/local-speech/` sources
   (`worker.ts`, `cache.ts`, `models.ts`, `audio.ts`,
   `ogg-opus.ts`, `phonemizer.ts`, `phonemizer-worker.ts`)
   adapted only at the transport edge, pinned to
   `@huggingface/transformers` 4.3.2 models by revision + size +
   sha256 (Whisper base ~79 MB, Kokoro-82M q8 ~99 MB).
2. Compile with esbuild to a single executable replacing
   `nod-local-speech.mjs` (`#!/usr/bin/env node`, chmod +x);
   keep the protocol in the `.mjs` header byte-compatible.
   Do not use `pkg`/`nexe` single-binary packaging in this slice.
3. `prepare` keeps upstream semantics: download missing pinned
   files from `huggingface.co/{repo}/resolve/{revision}/{path}`
   (600 s timeout, size guard, sha256 verify, `.download` temp +
   rename, mode 0600), emit `progress` by bytes, write the ready
   markers. The sidecar is the only network actor; Rust stays
   offline. Cache compatibility with an upstream-populated
   `<data_root>/speech` must hold in both directions.
4. Licensing, verified per package at vendoring time and shipped
   as notices in this directory: upstream + transformers
   Apache-2.0, onnxruntime-node MIT, `@audio/decode-*` and
   `opusscript` and `@pedrobef/vozz` per-package terms recorded
   in `NOTICE`. spellophone/eSpeak NG is GPL-3.0-or-later: the
   phonemizer stays its own sub-fork process
   (`phonemizer-worker`), never inlined into the sidecar main
   process and never linked from Rust, with notices + source
   offer shipped. Confirm Kokoro model terms on its HF repo
   card before first download ships; record in `NOTICE`.

## Rejected alternatives (GAP-2 record)

- Python sidecar: REJECTED — 6-language phonemizer parity and
  the pinned quantized-ONNX manifest do not transfer
  (faster-whisper needs CTranslate2, openai-whisper `.pt`
  weights); system ffmpeg/libopus would become undeclared host
  prerequisites. Node deps are already vetted upstream.
- Native Rust now: DEFERRED — `ort` has no stable release
  (crates.io, 2026-12-10), violating the stable-only dependency
  policy. `whisper-rs` 0.16.0 is stable but consumes GGML, not
  the pinned ONNX manifest. Trigger to revisit: `ort` stable
  or measured sidecar-distribution pain.
