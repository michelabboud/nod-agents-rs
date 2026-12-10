#!/usr/bin/env node
// nod local-speech sidecar — GAP-2 B1 scaffold (protocol-complete,
// inference vendoring pending; see README.md in this directory).
//
// EXTERNAL-RUNTIME DEPENDENCY: this script needs `node` >= 18 on
// PATH. The Rust server never links it; it is spawned as
// `$NOD_LOCAL_SPEECH_BIN <cacheDir>` with cwd = cache dir and
// speaks the JSON-lines protocol the Rust `LocalSpeechProvider`
// (crates/nod-providers/src/speech.rs) expects:
//
//   request  {"id":n,"method":"prepare","transcription":bool}
//            {"id":n,"method":"synthesize","text","voice"}
//            {"id":n,"method":"transcribe","bytesBase64","mimeType"}
//            {"id":n,"method":"decode","bytesBase64","mimeType"}
//   progress {"id":n,"type":"progress","progress":0..100} (prepare)
//   replies  {"id":n,"type":"ready"}
//            {"id":n,"type":"audio","bytesBase64"}
//            {"id":n,"type":"text","text"}
//            {"id":n,"type":"wav","bytesBase64"} (decode)
//   failure  {"id":n,"type":"failed","reason":"silence|length|
//             tokens|format|failed","detail"?}
//
// STATUS OF THIS FILE: protocol framing, single-active-job queue
// (bounded, busy failure past 4 concurrent), and cache-marker
// probing are implemented. The actual ONNX inference worker
// (upstream `worker.ts` Kokoro/Whisper pipelines, phonemizer
// sub-fork, bundled audio decoders) is NOT vendored yet — every
// job fails closed with a `failed` reply naming the missing
// bundle, instead of fabricating audio or transcripts. When the
// vendored bundle lands (README vendoring steps), it replaces
// the job handlers below and keeps this exact protocol.
'use strict';

import { createInterface } from 'node:readline';
import { existsSync } from 'node:fs';
import { join } from 'node:path';

const cacheDir = process.argv[2] || process.cwd();
const QUEUE_CAP = 4;

const NOT_BUNDLED_DETAIL =
  'On-device speech models are not bundled with this sidecar yet. ' +
  'See crates/nod-server/sidecars/local-speech/README.md.';

function reply(obj) {
  process.stdout.write(JSON.stringify(obj) + '\n');
}

function fail(id, reason, detail) {
  const msg = { id, type: 'failed', reason };
  if (detail) msg.detail = detail.slice(0, 500);
  reply(msg);
}

// Cache-readiness probe (upstream `ready.json` / `input-ready.json`
// markers, written by a real prepare after hash verification).
// Exposed for the vendored worker's prepare path; the scaffold
// itself never writes markers — a marker it did not earn would
// make the Rust side report Ready for models that cannot run.
function cacheMarkers() {
  return {
    full: existsSync(join(cacheDir, 'ready.json')),
    input: existsSync(join(cacheDir, 'input-ready.json')),
  };
}
void cacheMarkers;

let busy = false;
const queue = [];

function handleJob(job) {
  const { id, method } = job;
  switch (method) {
    case 'prepare':
    case 'synthesize':
    case 'transcribe':
    case 'decode':
      // Vendored worker pending (README): fail closed, never fake.
      fail(id, 'failed', NOT_BUNDLED_DETAIL);
      break;
    default:
      fail(id, 'failed', `Unknown local speech method: ${String(method)}`);
      break;
  }
}

function pump() {
  if (busy) return;
  const next = queue.shift();
  if (!next) return;
  busy = true;
  try {
    handleJob(next);
  } finally {
    busy = false;
    pump();
  }
}

const rl = createInterface({ input: process.stdin, crlfDelay: Infinity });
rl.on('line', (line) => {
  const trimmed = line.trim();
  if (!trimmed) return;
  let job;
  try {
    job = JSON.parse(trimmed);
  } catch {
    fail(0, 'format', 'Malformed sidecar request.');
    return;
  }
  const id = typeof job.id === 'number' ? job.id : 0;
  if (busy && queue.length >= QUEUE_CAP) {
    fail(id, 'failed', 'Local speech is busy. Try again shortly.');
    return;
  }
  queue.push({ ...job, id });
  pump();
});
rl.on('close', () => {
  // stdin EOF: exit so the Rust reader fails pending jobs and
  // the next caller respawns a fresh child.
  process.exit(0);
});
