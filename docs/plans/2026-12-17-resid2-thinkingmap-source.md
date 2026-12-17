# thinkingLevelMap source — models.dev `reasoning_options` (resid2 spec)

Status: **spec only, no code in this slice.** The faithful source exists and is
already fetched by Nod at runtime, but a faithful port is the Pi derivation
**plus** Pi's wire-API gate **plus** Pi's hand-written per-model overrides.
Shipping the derivation alone, ungated, would change wire behavior for
Anthropic budget models, Google models, Bedrock, Mistral, and non-direct
OpenAI-compatible formats without upstream backing. This doc locks the
source, derivation, gate, licensing, refresh cadence, and wiring points so
the implementation slice can be executed without re-deciding them.

BACKLOG.md line 11 ("No built-in source supplies `thinkingLevelMap`") stays
open until the implementation slice lands.

## Current state (verified on base `c1b639c`, plans 01–06 close-out `705df8b`)

- The consumption machinery is complete and tested:
  - `crates/nod-ports/src/agent.rs:1096-1112` — `ModelEffortConfig`
    (`thinkingLevelMap` serde rename), `supported_thinking_levels`
    (`:1118`, private) and `clamp_thinking_level` (`:1142`) implement
    upstream `getSupportedThinkingLevels` / `clampThinkingLevel`.
  - `crates/nod-server/src/thread.rs:3587-3590` — `effort_config_for`
    reads `thinkingLevelMap` from the stored model spec.
  - `crates/nod-providers/src/llm.rs` — every wire effort path consumes
    the map (`mapped_level_value :590`, `off_is_null :609`,
    `apply_anthropic_effort :676`, `apply_responses_effort :727`,
    `apply_openai_completions_effort :860`, `apply_google_effort :1149`,
    `apply_bedrock_effort :1214`, `apply_mistral_effort :1320`).
- The one gap is stamping. `build_definitions`
  (`crates/nod-server/src/models.rs:2475-2561`) builds each definition's
  `choice` and `spec` from the models.dev snapshot entry plus live
  discovery, and at `:2527-2531` records why no map is stamped: no
  built-in source was believed to carry one. Maps therefore only arrive
  via custom connection specs.
- `choice["efforts"]` is the fixed ladder `["off","low","medium","high"]`
  for reasoning models (`:2512-2516`), `["off"]` otherwise. Selection
  validation consumes it (`chosen()` at `:1366` rejects a stored effort
  not in the list), so stamping a map without deriving `efforts` from it
  would leave `xhigh`/`max` unreachable through selection even when the
  clamp could honor them.
- Live discovery cannot supply maps either: `DiscoveredModel`
  (`crates/nod-providers/src/llm.rs:437-445`) carries id, name, context,
  max tokens, cost, modalities, and a `reasoning` bool — no effort
  vocabulary, and no provider discovery API exposes a uniform one.

## Options considered

1. **Vendored Pi generated catalog** — reject. Pi's bundled catalog is
   generated at build time in the Pi repo (4.7 MB class artifact, churns
   with every model release). Vendoring freezes it, duplicates the live
   snapshot Nod already fetches, and still needs the generator's
   override logic to stay meaningful.
2. **Hand-curated in-repo per-model table** — reject. Unfalsifiable,
   stale on arrival, and exactly the fake-data shape this project rules
   out. Any table would rot against 10k+ snapshot models.
3. **Live provider discovery APIs** — reject. See above: no uniform
   effort vocabulary; per-provider discovery parsers would be guessing.
4. **Derive from the models.dev snapshot Nod already fetches** — **chosen.**
   The snapshot carries `reasoning_options` per model, and Pi derives
   `thinkingLevelMap` from exactly that field in its generator. Nod
   already downloads and hour-caches the same snapshot for cost, limits,
   modalities, and the `reasoning` flag, so this adds no fetch and no
   dependency.

## Chosen source: models.dev `reasoning_options`

Live probe of `https://models.dev/api.json` on 2026-12-17
(7,022,338 bytes; 330 providers; 10,182 models):

- `thinkingLevelMap` key: **0 models**. The close-out comment is
  literally correct — no snapshot entry carries a finished map.
- `reasoning_options`: present on all **8,365** `reasoning: true`
  models (952 of them as an empty list). Option items by `type`:
  `effort` ×6,275, `toggle` ×1,705, `budget_tokens` ×596.
- `effort` items carry `values`, e.g. `["none","low","medium","high",
  "xhigh","max"]`, `["low","high","max"]`, `["low","medium","high"]`.
  The common sets have no `minimal` and no `none`.
- `toggle` items have no values (on/off only). `budget_tokens` items
  carry `min`/`max` token bounds (Anthropic/Google budget thinking).

`reasoning_options` is derived upstream from `capabilities.reasoning`
in each provider's v2 model files (models.dev README, API reference);
Pi's generator types it as
`{type:"toggle"} | {type:"effort", values: [...]} |
{type:"budget_tokens", min?, max?}` where effort values are
`"none"|"minimal"|"low"|"medium"|"high"|"xhigh"|"max"|"default"|null`.

## Derivation (port Pi `getEffortThinkingLevelMap` verbatim)

Source: `earendil-works/pi` commit
`6b94ae2ecea2139741cde52b3a7dd6f1b2f35b7e` (2026-09-10),
`packages/ai/scripts/models-dev-reasoning-options.ts` (30 lines):

- Collect `values` from `effort` options only; ignore `toggle` and
  `budget_tokens` items entirely. `default` and `null` values have no
  Pi equivalent and are ignored.
- If there are no effort values, return no map.
- If none of `minimal|low|medium|high|xhigh|max` is present and `none`
  is absent, return no map.
- Otherwise emit `off: "none"` when `none` is present, else `off: null`;
  and for each of `minimal, low, medium, high, xhigh, max` emit the
  level string when present, else `null`.

Consequences worth pinning in tests: toggle-only and budget-only models
get **no** map from this derivation (they keep today's canonical ladder
until the overrides slice); an effort list of only `["none"]` yields
`{off:"none", minimal:null, …, max:null}`.

No map values are invented: every string in the derived map is a value
the snapshot itself lists for that model, and every absence is an
explicit `null`, which is what `clamp_thinking_level` already honors.

## Gate: derivation alone is not faithful — Pi applies it conditionally

Pi applies the derivation in `applyModelsDevReasoningOptionMetadata`
(generator `:514-520`) only when `supportsDirectReasoningEffort(model)`
(`:505-513`) holds:

- `anthropic-messages`: only with `compat.forceAdaptiveThinking`.
- `openai-responses`, `azure-openai-responses`,
  `openai-codex-responses`: always.
- `openai-completions`: only when the merged compat has
  `thinkingFormat === "openai"` and `supportsReasoningEffort`.
- Everything else (Google, Bedrock, Mistral, …): never from derivation;
  those models get maps only from hand overrides.

It then merges `applyThinkingLevelMetadata` (`:882` onward) **after**
the derivation, so overrides win. The override table (provider/model-id
sets defined beside it in the generator) covers, among others: GPT-5
responses `off: null`; `gpt-6-astra` full map; GitHub Copilot GPT-5
`minimal: "low"`; named Responses models `off: "none"`; xAI Responses
`{off:null, minimal:null}` when unmapped; OpenAI xhigh/max id sets;
`gpt-5.5` / `gpt-5.5-pro` restrictions; adaptive Claude id sets
(`xhigh`/`max`); DeepSeek V4 provider maps; Gemini 3 Pro
`{off:null, minimal:null, low:"LOW", medium:null, high:"HIGH"}`, Flash
and Gemma 4 variants; Groq Qwen `high: "default"`; Kimi K2.7 Code
`off: null`; OpenRouter Mercury 2 `off: null` and GLM-5.2 `xhigh`;
Fireworks, opencode-go, opencode, ant-ling, and GitHub Copilot
per-model maps.

Why an ungated stamp would be unfaithful in Nod today, concretely:

- **Anthropic budget models.** Snapshot effort values never include
  `minimal` or `none`, so an ungated map would carry
  `{off:null, minimal:null}`. Nod's anthropic path would then suppress
  the `thinking: disabled` body on off (`off_is_null`, llm.rs:609) and
  lift `minimal` budgets to `low` — behavior Pi does not have for
  budget models (its adaptive-id overrides only add `xhigh`/`max`).
- **Google models.** Pi's gate excludes Google; Gemini 3 Pro's real map
  nulls `medium`. An ungated identity map would expose `medium`, and
  Nod's discrete path uppercases it to `MEDIUM` (llm.rs:1166-1175),
  a level Pi deliberately hides for that model.
- **Bedrock / Mistral / non-direct completions formats** (deepseek,
  zai, together, openrouter, qwen, string-thinking, chat-template):
  Pi's gate is false; formats there are toggle/budget-driven and their
  maps come from the hand tables (e.g. Together/DeepSeek V4 sets).
  Ungated identity maps would newly expose `xhigh`/`max` clamp targets
  and `off:"none"` wire values on those formats.

Deviation note: Nod's anthropic-messages built-ins never carry
`compat.forceAdaptiveThinking` today (`build_definitions` is called
with `compat: None` on the anthropic arm, models.rs:3284-3310), so a
Pi-faithful gate stamps nothing for anthropic built-ins until/unless
compat stamping lands (see wiring point 2). That is today's behavior,
hence safe; it is recorded here rather than silently "fixed" inside
this slice.

## Licensing

- models.dev dataset: **MIT** (`anomalyco/models.dev`, `dev` branch,
  `LICENSE`, "Copyright (c) 2025 models.dev"). Nod already consumes
  `api.json` at runtime for cost/limits/modalities/reasoning; this
  slice reads one more existing field. No snapshot bytes are vendored
  into the repo, so no dataset redistribution arises.
- Pi derivation + overrides: **MIT** (`earendil-works/pi`, `LICENSE`,
  "Copyright (c) 2025 Mario Zechner"). The implementation slice ports
  the 30-line derivation (and later the override merges); add a NOTICE
  component note crediting both, next to the existing n8n attribution
  in `NOTICE`. Nod code itself remains Apache-2.0.
- No new crate dependencies. `serde_json` is already used for every
  accessor in this area.

## Refresh cadence

No new fetch. `fetch_models_dev` (`llm.rs:4614-4622`) already downloads
`https://models.dev/api.json` with a one-hour in-process cache
(`MODELS_DEV_TTL`), and `build_definitions` already receives the
snapshot entry per model. Derived maps are stamped into stored specs
at catalog acquisition, so they refresh exactly when cost/context/
modalities refresh today: on connection refresh/re-acquire. Between
refreshes a stored spec keeps its stamped map (same staleness contract
as every other snapshot-derived field); there is no background watcher
and none is proposed.

## Exact wiring points for the implementation slice

1. **Accessor** — `crates/nod-providers/src/llm.rs`, beside
   `models_dev_reasoning` (`:4727-4732`): add
   `pub fn models_dev_thinking_level_map(entry: &Value) -> Option<Map<String, Value>>`
   implementing the derivation above. Unit tests beside
   `models_dev_accessors_read_snapshot_shape` (`:5103-5128`): full
   effort set with `none`; set without `none`/`minimal`; `default` and
   `null` values ignored; toggle-only → `None`; budget-only → `None`;
   empty/missing `reasoning_options` → `None`; `["none"]`-only →
   off-only map with all levels `null`.
2. **Gate** — stamp-time equivalent of `supportsDirectReasoningEffort`.
   Preferred shape: extract the provider/base detection already inside
   `apply_openai_completions_effort` (`llm.rs:879-956`) into one shared
   helper used by both the wire path and the stamp gate, so the two
   cannot drift. The gate then reads, in Pi's order: anthropic-messages
   only when `compat.forceAdaptiveThinking == true`; the three
   Responses apis always; openai-completions only when resolved format
   is `openai` and resolved `supportsReasoningEffort` is true; all
   other apis never. Explicit compat in the stored spec wins over
   detection at both sites, as the wire path already does
   (`compat_bool`/`compat_str`, `:576-586`). Open sub-decision for that
   slice (do not bundle silently): whether to also stamp
   `compat.forceAdaptiveThinking` for adaptive Claude ids on the
   anthropic-messages arm, reusing the id list at
   `bedrock_supports_adaptive` (`llm.rs:1191-1205`). Pi does stamp it
   (`mergeAnthropicMessagesCompat`); Nod's anthropic arm currently
   runs budget thinking for those ids. Either choice must be pinned by
   a wire-body test in `apply_anthropic_effort`'s existing test module.
3. **Stamp + efforts** — `crates/nod-server/src/models.rs`:
   add the accessor to the `nod_providers::llm` import block
   (`:1855-1860`); in `build_definitions`, replace the comment at
   `:2527-2531`, compute the gated map from `entry`, and when present
   set `spec["thinkingLevelMap"]`. Derive `choice["efforts"]`
   (`:2512-2516`) from the stamped map's supported levels (same rule
   as `supported_thinking_levels`, `nod-ports/src/agent.rs:1118-1133`;
   export that helper or mirror it with a pinning test) when a map was
   stamped, else keep today's fixed ladder; non-reasoning models keep
   `["off"]`. Locked decision: follow Pi exactly, including omitting
   `off` when the map nulls it. A stored selection whose effort falls
   out of a refreshed list already resolves through the `chosen()`
   fallback (`:1366-1368` returns `None`, callers fall back) — pin that
   with a test instead of retaining a dead `off` choice. Update the
   fixed-ladder assertion in the `build_definitions` test
   (`:7599-7637`) and any snapshot-fixture expectations that now carry
   maps; endpoint/custom definition paths do not use snapshot entries
   and are unchanged.
4. **No changes needed**: `thread::effort_config_for`
   (`thread.rs:3587-3590`), `clamp_thinking_level`, and all wire paths
   already honor stamped maps.
5. **Overrides follow-up slice** (separate commit, after 1–3 are green):
   port `applyThinkingLevelMetadata` merges into the stamp site, in
   Pi's merge order (derivation first, overrides second, later keys
   win), including the named id sets defined beside it in the
   generator. Each override family gets a fixture test with an
   invented snapshot entry; toggle-only models receive maps only from
   this slice. Until it lands, the residual is: toggle/budget-only
   models and the hand-overridden families above keep the canonical
   ladder. BACKLOG.md:11 is amended only when both slices land.
6. **NOTICE** — add models.dev + Pi MIT component notes (see
   Licensing).

Size honesty: accessor + shared gate extraction + stamp/efforts is
roughly 160 lines of code plus ~150 lines of tests; the overrides port
is roughly 200 more lines plus its id-set fixtures. That is why this
slice is spec-only: under the "implement only if faithful" rule, the
generic derivation without its gate and overrides is not a faithful
implementation, and the gate cannot be evaluated faithfully at stamp
time until the detection extraction in (2) exists.

## Verification for the implementation slice

```bash
export CARGO_INCREMENTAL=0 TEST_DATABASE_URL=postgresql://nod:nod-local@127.0.0.1:54329/nod
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test -p nod-providers -p nod-server --locked
cargo test --workspace --locked
```

Plus the targeted pins in (1)–(3): gate matrix (responses stamped;
anthropic without compat unstamped; google/bedrock/mistral unstamped;
deepseek/zai/together/openrouter completions unstamped; plain
openai-format completions stamped), stamped-map fixture through
`build_definitions` (spec key present, `choice.efforts` filtered,
`xhigh`/`max` present only when mapped), and one end-to-end clamp pin
(`openrouter/free`-style `minimal` lift already exists in
`nod-ports` tests at `agent.rs:1401`).

## References

- Pi generator + derivation, commit `6b94ae2ecea2139741cde52b3a7dd6f1b2f35b7e`:
  `packages/ai/scripts/models-dev-reasoning-options.ts`,
  `packages/ai/scripts/generate-models.ts` (`getEffortThinkingLevelMap`
  import `:6`, `ModelsDevModel.reasoning_options :93`,
  `supportsDirectReasoningEffort :505`,
  `applyModelsDevReasoningOptionMetadata :514`,
  `applyThinkingLevelMetadata :882`, application order `:2985-2986`).
- models.dev: `https://models.dev/api.json` (live probe 2026-12-17,
  counts above); field provenance in `anomalyco/models.dev` README
  API reference (`reasoning_options` from `capabilities.reasoning`).
- Nod close-out that recorded the gap: `705df8b` (1.36.10) and
  `f6836b4` (the `models.rs:2527-2531` comment); plan 01 design at
  `docs/plans/2026-12-14-plan-01-model-effort-setting.md:39-55`.
