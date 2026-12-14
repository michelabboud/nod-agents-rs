# Plan 01: Model Effort Setting

- **Dev mode:** `mvp`
- **Status:** `ready`
- **Written:** `2026-12-14`
- **Backlog items closed:** `BACKLOG.md` line 22 (*The effort setting has no effect*, `next task`)
- **Upstream reference:** `/home/michel/projects/nod` (`src/shared/models.ts:51`, `src/providers/pi/fallback.ts:118-124`, `src/providers/pi/models.ts:93-99, 296-304, 1504-1506`, `src/server/memory-curator.ts:266, 339-360`, and `@earendil-works/pi-ai/dist/{models.js,utils/simple-options.js,api/*.js}`)

## Problem Summary

`nod-server` validates, saves, and displays model effort levels (`off`, `minimal`, `low`, `medium`, `high`, `xhigh`, `max`) in `model_settings` (`selection`, `routes`, `backups`) and schedules/tasks, but `ChatAccess`, `resolve_chat_access`, `ModelSessionSummarizer`, `ModelCurator`, and the review model resolver discard `effort` before constructing `ChatClientAgent`, `ClaudeRelayAgent`, `CompletionRequest`, or `ChatCompletionRequest`. In addition, `build_definitions` (`models.rs:2272-2276`) emits `"none"` instead of `"off"` for non-endpoint providers, which `parse_model_selection` (`schedules.rs:898`) rejects.

`claude_relay_complete` (`crates/nod-providers/src/claude_relay.rs:1350-1374, 1469-1474`) already forwards `body["thinking"]` and `body.pointer("/output_config/effort")` into `--effort`, so populating the request body in `anthropic_tools_body` and `ClaudeRelayAgent::run_turn` enables it end-to-end.

## Execution Order

Run Slices **1A → 1B → 1C** sequentially (each builds on the types added by the previous slice).

---

## Slice 1A: Shared Canonical Effort & `build_definitions` Normalization

- **Owned files:**
  - `crates/nod-shared/src/lib.rs`
  - `crates/nod-ports/src/agent.rs`
  - `crates/nod-server/src/models.rs` (lines `160-183`, `240-279`, `2272-2276`)
  - `crates/nod-server/src/schedules.rs` (lines `885-906`)

- **Exact changes:**
  1. In `crates/nod-shared/src/lib.rs`, define canonical effort constants/helper matching `schedules.rs:898` and upstream `models.ts:51`:
     - `pub const EFFORT_LEVELS: [&str; 7] = ["off", "minimal", "low", "medium", "high", "xhigh", "max"];`
     - `pub fn is_valid_effort(value: &str) -> bool` (replace duplicate literal list in `schedules.rs:898`).
  2. In `crates/nod-ports/src/agent.rs`, define a shared model-effort carrier struct usable across `nod-server` and `nod-providers`, e.g.:
     ```rust
     #[derive(Debug, Clone, PartialEq, Eq, Default)]
     pub struct ModelEffortConfig {
         pub effort: Option<String>,
         pub reasoning: bool,
         pub thinking_level_map: Option<serde_json::Map<String, serde_json::Value>>,
         pub compat: Option<serde_json::Value>,
         pub max_tokens: Option<u32>,
     }
     ```
     and implement `clamp_thinking_level(model_reasoning: bool, thinking_level_map: Option<&Map<String, Value>>, requested: Option<&str>) -> Option<String>` matching upstream `pi-ai/dist/models.js:717-747`:
     - If `!model_reasoning`, return `None` (never emit any thinking/reasoning fields).
     - `supported`: filter `EFFORT_LEVELS` where:
       - for `"xhigh"` / `"max"`: only included if `thinking_level_map` explicitly contains that key with a non-null value;
       - for `"off" | "minimal" | "low" | "medium" | "high"`: included unless `thinking_level_map.get(level) == Some(&Value::Null)`.
     - If `requested` is `None` or `"off"`, return `Some("off")` if `"off"` is supported, else clamp via supported list.
     - If `requested` is in `supported`, return `Some(requested)`.
     - Otherwise search **upward** in `EFFORT_LEVELS` from `requested`'s index first, then **downward**, falling back to `supported.first()` or `"off"`.
  3. In `crates/nod-server/src/models.rs:2272-2276` (`build_definitions`), replace `"none"` with `"off"` (`["off", "low", "medium", "high"]` when `reasoning`, `["off"]` when `!reasoning`) and ensure non-endpoint definitions share the same normalization (`normalize_endpoint_efforts` at `:173-182`). Check existing tests in `models.rs` for `"none"` expectations and update them if any assert the old `"none"` typo.

- **Tests to add:**
  - Unit tests in `nod-ports` for `clamp_thinking_level`: non-reasoning returns `None`, `openrouter/free` (`thinkingLevelMap.off = null`) clamps `"off"` up to `"minimal"`, unsupported `"xhigh"` clamps down to `"high"` when `"max"` is absent.
  - Unit test in `models.rs` verifying `build_definitions` emits `"off"` (never `"none"`) and passes `schedules::parse_model_selection`.

- **Verification:**
  ```bash
  CARGO_INCREMENTAL=0 cargo test --locked -p nod-shared -p nod-ports
  CARGO_INCREMENTAL=0 cargo test --locked -p nod-server models::
  ```

---

## Slice 1B: Per-Wire-API Effort Serialization in `nod-providers`

- **Owned files:**
  - `crates/nod-providers/src/llm.rs`
  - `crates/nod-providers/src/agent.rs`
  - `crates/nod-providers/src/claude_relay.rs`

- **Exact changes:**
  1. Add `pub effort: Option<nod_ports::ModelEffortConfig>` (default `None`) to:
     - `CompletionRequest` (`llm.rs:42-49`)
     - `ChatCompletionRequest` (`llm.rs:288-294`)
     - `ChatClientAgent` (`agent.rs:47-73`) and `ClaudeRelayAgent` (`agent.rs:445-480`) — add builder/constructor methods (e.g. `.with_effort(Option<ModelEffortConfig>)`) so existing test call sites compile unchanged with `None`.
  2. Wire `effort` into **both** tool-call body builders (`*_tools_body`) and single-shot body builders (`complete_*`) for every wire API in `llm.rs` (only emit fields when `config.reasoning == true`; when `config.reasoning == false`, emit nothing):

     - **`anthropic-messages` (`anthropic_tools_body` `llm.rs:430-515`, `complete_anthropic` `llm.rs:1589-1641`) & `claude_cli` (`ClaudeRelayAgent::run_turn` `agent.rs:462-480`):**
       - Resolve `level = clamp_thinking_level(...)`.
       - If `level == "off"`: if `thinkingLevelMap.get("off") != Some(&Value::Null)`, set `body["thinking"] = json!({ "type": "disabled" })`; do not set `output_config.effort`.
       - If enabled & `compat.forceAdaptiveThinking == true` (Claude 4.6+/5):
         - `body["thinking"] = json!({ "type": "adaptive", "display": "summarized" })`.
         - Map `effort` via `thinkingLevelMap[level]` else `minimal|low -> "low"`, `medium -> "medium"`, `high -> "high"`, `xhigh -> "xhigh"`, `max -> "max"`.
         - **Merge** `body["output_config"]["effort"] = json!(mapped)` — **never overwrite** `body["output_config"]["format"]` when `schema` is set at `llm.rs:1606-1610`.
         - Omit `temperature` when thinking is enabled.
       - If enabled & `!forceAdaptiveThinking` (budget-based Claude):
         - Default budgets: `minimal -> 1024`, `low -> 2048`, `medium -> 8192`, `high|xhigh|max -> 16384`.
         - Raise `max_tokens` by `budget` (capped at `model.max_tokens` if known) and clamp `budget = min(budget, max_tokens.saturating_sub(1024))`; if `budget > 0`, set `body["thinking"] = json!({ "type": "enabled", "budget_tokens": budget, "display": "summarized" })` and omit `temperature`.
       - In `ClaudeRelayAgent::run_turn` (`agent.rs:472-477`), apply the same helper to the text-only JSON body passed to `claude_relay_complete` (`claude_relay.rs:1350-1374, 1469-1474`).

     - **`openai-responses` & `azure-openai-responses` (`responses_tools_body` `llm.rs:735-804`, `complete_responses_at` `llm.rs:1802-1873`):**
       - Enabled (`level != "off"`): `body["reasoning"] = json!({ "effort": mapped, "summary": "auto" })` (`mapped = thinkingLevelMap[level] ?? level`), and ensure `body["include"]` contains `"reasoning.encrypted_content"` (merge, do not clobber existing entries).
       - Off (`level == "off"`): if `thinkingLevelMap.get("off") != Some(&Value::Null)` and provider != `"github-copilot"`, set `body["reasoning"] = json!({ "effort": off_map_or("none") })`.

     - **`openai-completions` (`chat_tools_body` `llm.rs:570-675`, `complete_chat_at` `llm.rs:1713-1776`):**
       - Resolve `thinking_format` from `compat["thinkingFormat"]` or detect from `provider` / `base_url` (matching `openai-completions.js:1200-1315`):
         - `"openrouter"`: enabled -> `body["reasoning"] = json!({ "effort": mapped })`; off (if `thinkingLevelMap.off != null`) -> `body["reasoning"] = json!({ "effort": off_map_or("none") })`.
         - `"deepseek"`: enabled -> `body["thinking"] = json!({ "type": "enabled" })` (+ `reasoning_effort` if `supportsReasoningEffort`); off (if `thinkingLevelMap.off != null`) -> `body["thinking"] = json!({ "type": "disabled" })`.
         - `"zai"`: enabled -> `body["thinking"] = json!({ "type": "enabled", "clear_thinking": false })`; off -> `body["thinking"] = json!({ "type": "disabled" })`.
         - `"together"`: `body["reasoning"] = json!({ "enabled": enabled })` (+ `reasoning_effort` if enabled and `supportsReasoningEffort`).
         - `"qwen"`: `body["enable_thinking"] = json!(enabled)` (+ `reasoning_effort` if enabled and `supportsReasoningEffort`).
         - `"qwen-chat-template"`: `body["chat_template_kwargs"] = json!({ "enable_thinking": enabled, "preserve_thinking": true })`.
         - `"string-thinking"`: enabled -> `body["thinking"] = json!(mapped)`; off (if `thinkingLevelMap.off != null`) -> `body["thinking"] = json!(off_map_or("none"))`.
         - `"chat-template"` / `"baseten"`: merge `chat_template_kwargs` / `chat_template_args` vars (`thinking.enabled`, `thinking.budget`, mapped level) when defined in `compat`.
         - Default `"openai"` (when `supportsReasoningEffort != false`; note xAI/Grok, ZAI, Moonshot, Together, Nvidia, Ant-Ling, Cloudflare AI Gateway default `supportsReasoningEffort = false`): enabled -> `body["reasoning_effort"] = json!(mapped)`; off -> only set `reasoning_effort` if `thinkingLevelMap["off"]` is a string.
       - Also honor optional `compat.thinkingTokenBudgetField` / `compat.supportsThinkingTokenBudget` (`"thinking_token_budget"`).

     - **`google-generative-ai` & `google-vertex` (`google_tools_body` `llm.rs:865-942`, `complete_google` `llm.rs:1875-1934`):**
       - Set `body["generationConfig"]["thinkingConfig"]` (creating `generationConfig` in `google_tools_body` at `llm.rs:913` if absent; merging cleanly in `complete_google`):
         - Discrete `thinkingLevel` models (`gemini-3(?:\.\d+)?-(pro|flash)`, `gemini-4+`, `gemini-flash-latest`, `gemini-flash-lite-latest`, `gemma-4` / `gemma4`):
           - Enabled: `{ "includeThoughts": true, "thinkingLevel": mapped.to_ascii_uppercase() }`.
           - Off: if clamped to `"off"` -> `{ "thinkingBudget": 0 }`; else `{ "thinkingLevel": clamped.to_ascii_uppercase() }`.
         - Token-budget models (e.g., `2.5-pro`, `2.5-flash`, `2.5-flash-lite`):
           - Enabled: `{ "includeThoughts": true, "thinkingBudget": budget }` where `2.5-pro` = `128/2048/8192/32768`, `2.5-flash` = `128/2048/8192/24576`, `2.5-flash-lite` = `512/2048/8192/24576`, other = `-1` (`xhigh`/`max` clamp to `high`).
           - Off: `{ "thinkingBudget": 0 }`.

     - **`bedrock-converse-stream` (`bedrock_tools_body` `llm.rs:1012-1100`, `complete_bedrock` `llm.rs:1643-1695`):**
       - Set `body["additionalModelRequestFields"]` (omit when `off` unless `thinkingLevelMap[off]` is a string for non-Anthropic/GPT models):
         - Anthropic Claude (`anthropic.*`): adaptive (`opus-4-6/4-7/4-8/5`, `sonnet-4-6/5`, `haiku-5`, `fable-5`) -> `{ "thinking": { "type": "adaptive", ... }, "output_config": { "effort": mapped } }` (omit `display` on GovCloud); older Claude -> `{ "thinking": { "type": "enabled", "budget_tokens": budget, "display": "summarized" }, "anthropic_beta": ["interleaved-thinking-2025-05-14"] }`.
         - OpenAI GPT (`gpt-oss`) -> `{ "reasoning_effort": "low"|"medium"|"high" }`; other `gpt-` -> `{ "reasoning": { "effort": mapped_or_low } }`.
         - Other Bedrock models -> `{ "reasoning_effort": string }` if `thinkingLevelMap[level]` is a string.

     - **`mistral-conversations` (`mistral_tools_body` `llm.rs:1159-1178`, `complete_mistral` `llm.rs:1697-1703`):**
       - If `thinkingLevelMap` exists: set `reasoning_effort` from `thinkingLevelMap[level]` (default `"high"` when enabled; `thinkingLevelMap.off` if defined when off).
       - Else: set `prompt_mode = "reasoning"` when enabled; omit when off.

- **Tests to add in `crates/nod-providers/src/llm.rs`:**
  - Serialization unit tests covering every wire API above across `off`, `low`, `medium`, `high`, `xhigh`/`max`, `!reasoning` (omits all fields), `anthropic-messages` merging `output_config.effort` with `output_config.format`, `openai-completions` `thinkingFormat` variants (`openrouter`, `deepseek`, `zai`, `qwen`, `openai`, `xai`), and `google` discrete vs budget models.

- **Verification:**
  ```bash
  CARGO_INCREMENTAL=0 cargo test --locked -p nod-providers
  ```

---

## Slice 1C: Thread Effort Through `nod-server` Call Sites

- **Owned files:**
  - `crates/nod-server/src/thread.rs` (`3226-3394`)
  - `crates/nod-server/src/curator.rs` (`126-196`, `231-262`)
  - `crates/nod-server/src/main.rs` (`2250-2336`)
  - `crates/nod-server/tests/phase4_runtime.rs` (new integration tests)

- **Exact changes:**
  1. In `crates/nod-server/src/thread.rs`:
     - Extend `ChatAccess` (`:3290-3298`) with `effort: Option<ModelEffortConfig>`.
     - In `resolve_chat_access` (`:3354-3394`), construct `ModelEffortConfig` from `selection.effort` + `definition.spec` (`reasoning`, `thinkingLevelMap`, `compat`, `maxTokens`).
     - In `agent_for_access` (`:3318-3332`), pass `.with_effort(access.effort.clone())` to `ChatClientAgent` and `ClaudeRelayAgent`.
     - In `ModelSessionSummarizer::summarize` (`:3226-3273`), pass `access.effort.clone()` into `CompletionRequest` (and into the `claude_relay` JSON body builder when `api == "claude_cli"`).
  2. In `crates/nod-server/src/curator.rs`:
     - In `ModelCurator::resolve` (`:126-196`) and `curate_with` (`:231-262`), resolve `ModelEffortConfig` from the curator/backup selection and `definition.spec`, and pass it on `CompletionRequest` (preserving the existing `lighter_effort` / retry downgrade behavior on token-limit responses).
  3. In `crates/nod-server/src/main.rs`:
     - In the review/trust model client (`:2250-2336`), forward `ModelEffortConfig` on `CompletionRequest`.

- **Tests to add:**
  - Integration test against a mock OpenAI-Responses or Anthropic HTTP server verifying the chosen `effort` in `model_settings.selection` / schedule selection arrives in the wire request JSON (`reasoning.effort` / `output_config.effort`).
  - Integration test verifying `ModelCurator` sends its configured effort.

- **Verification:**
  ```bash
  CARGO_INCREMENTAL=0 TEST_DATABASE_URL=postgresql://nod:nod-local@127.0.0.1:54329/nod cargo test --locked -p nod-server --test phase4_runtime
  ```
  Then run the full standard gate in [README.md](README.md).

---

## Stop / Escalate If

- Any provider's `spec` stored in `model_connections.models` omits `reasoning`/`thinkingLevelMap`/`compat` fields in a way that breaks existing stored connections (check `models.rs` catalog parsing before changing wire behavior).
- Any existing `nod-providers` or `nod-server` unit test asserts exact JSON body equality without effort fields and the discrepancy is unexpected.
