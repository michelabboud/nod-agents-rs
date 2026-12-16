//! `Agent` port implementation over the existing non-streaming
//! `ChatClient` (plan §2.2 item 2): maps port types to
//! `CompletionRequest`/`CompletionResponse` and `ProviderError` to
//! upstream `ModelFailure.kind` (research-turn §5.2). `model_error.rs`
//! only redacts service-error text; it has no kind classification, so
//! the mapping lives here with truth-table tests below.
//!
//! Slice 1 was text-only and non-streaming: history flattened into
//! the single completion prompt (`{role}: {text}` lines, then the
//! latest user text). Slice 4 adds the multi-message tool-call path
//! (`complete_with_tools` in `llm.rs`): a step whose request carries
//! tool definitions or accumulated `tool_exchange` entries maps to
//! per-API message/tool wire shapes, and the response maps back to
//! port `ToolCall`s. Text-only steps keep the Slice 1 path.
//! Exposure mapping follows upstream Pi rules: tools the runtime
//! marked deferred (`deferred_namespace` set, including every
//! `mcp__*` expansion) stay off the wire until loaded; when any are
//! deferred, the `nod_tool_search` definition joins the direct set
//! so the model can load them. Streaming remains out (spike gate).
//!
//! Steering: the executor drains the turn's `SteerQueue` between
//! steps (upstream `nextMessages` → `session.steer`, gated by the
//! stop check) and the texts ride the next step's request as
//! `steered_messages`. Both wire paths here forward them as user
//! messages after the tool exchange: the multi-message path as
//! `ChatMessage::user` entries, the flattened text path as
//! trailing `user: ...` lines. No production producer pushes yet
//! (the session layer lands in slice 5); the forwarding contract
//! is pinned by the tests below.

use async_trait::async_trait;
use nod_ports::agent::ModelEffortConfig;
use nod_ports::{
    Agent, AgentError, AgentOutcome, ModelFailure, ModelFailureKind, ToolCall, ToolDef,
    ToolExchange, TurnRequest, Usage,
};
use serde_json::json;

use crate::llm::{
    ChatClient, ChatCompletionRequest, ChatMessage, CompletionRequest, FinishReason, ProviderError,
    ToolCallReq, ToolChoice,
};

/// Production `Agent` bound to one connection's wire API, base URL,
/// credential, and model id. Built per turn by `nod-server`
/// composition from the `Models` service; secrets never cross into
/// `nod-runtime` types.
pub struct ChatClientAgent {
    client: ChatClient,
    model: String,
    effort: Option<ModelEffortConfig>,
}

impl ChatClientAgent {
    pub fn new(
        api: &str,
        base_url: &str,
        api_key: &str,
        workspace_id: Option<String>,
        model: String,
    ) -> Self {
        Self {
            client: ChatClient::new(api, base_url, api_key, workspace_id),
            model,
            effort: None,
        }
    }

    pub fn with_client(client: ChatClient, model: String) -> Self {
        Self {
            client,
            model,
            effort: None,
        }
    }

    /// Attach the resolved per-turn effort config; `None` keeps
    /// the pre-effort wire bodies unchanged.
    pub fn with_effort(mut self, effort: Option<ModelEffortConfig>) -> Self {
        self.effort = effort;
        self
    }

    /// Record the catalog provider id on the wire client so
    /// provider-gated effort serialization (for example the
    /// github-copilot off guard) sees the real provider in
    /// production, not only the host-derived fallback.
    pub fn with_provider(mut self, provider: impl Into<String>) -> Self {
        self.client = self.client.with_provider(provider);
        self
    }

    pub fn model(&self) -> &str {
        &self.model
    }
}

/// Flatten a turn request into the single-prompt completion shape:
/// chronological `{role}: {text}` history lines followed by the
/// latest user message. With no history the prompt is the user text
/// alone. Steered messages drained before this step follow as
/// trailing `user: ...` lines, in arrival order.
pub fn build_completion_request(request: &TurnRequest, model: &str) -> CompletionRequest {
    let mut prompt = if request.history.is_empty() {
        request.user_text.clone()
    } else {
        let mut prompt = String::new();
        for message in &request.history {
            prompt.push_str(&message.role);
            prompt.push_str(": ");
            prompt.push_str(&message.text);
            prompt.push('\n');
        }
        prompt.push_str("user: ");
        prompt.push_str(&request.user_text);
        prompt
    };
    for steered in &request.steered_messages {
        if !prompt.is_empty() {
            prompt.push('\n');
        }
        prompt.push_str("user: ");
        prompt.push_str(&steered.text);
    }
    CompletionRequest {
        system: request.system_prompt.clone(),
        prompt,
        model: model.to_string(),
        schema: None,
        images: Vec::new(),
        effort: None,
        // Observer cap (f5be4dec): restricted sessions hold less
        // of the preparation allowance per request.
        max_tokens: request
            .restricted
            .then_some(nod_ports::agent::OBSERVER_OUTPUT_TOKENS),
    }
}

/// The `nod_tool_search` definition (upstream Pi tool-search
/// extension, renamed): loads deferred tools by search query. The
/// server-side executor answers it through the integrations
/// `SEARCH_TOOLS` surface.
pub fn tool_search_definition() -> ToolDef {
    ToolDef {
        name: "nod_tool_search".to_string(),
        description: "Load deferred tools by a search query or exact tool name. \
                      Returns the loaded tool definitions and any namespace guides."
            .to_string(),
        parameters: json!({
            "type": "object",
            "properties": {
                "query": { "type": "string" },
                "limit": { "type": "number" },
            },
            "required": ["query"],
        }),
        eager: true,
        parallel: false,
        early: false,
        read_only: true,
        companions: Vec::new(),
        deferred_namespace: None,
        deferred_guide: None,
    }
}

/// The `codemode` definition (upstream Pi extension): compose tool
/// calls in a short script. Execution stays behind the server tool
/// registry; this is only the model-facing definition.
///
/// CLASSIFY-SEAM-UNPINNED (Gap-4 row 18, narrowed): the engine
/// question is resolved — `quickjs-rs` is dead (0.0.0, 2023) and
/// `boa_engine 0.22.0` (pure Rust, stable) is the recorded choice
/// over `rquickjs 0.15.0` (C toolchain) — but codemode's schema +
/// bridge globals (`searchTools`, `describeTool`, store/load) live
/// in the Pi dist, absent on this host. Adding the engine now
/// would ship a dead dependency with an invented tool surface.
/// Trigger: pin the Pi dist, then embed boa behind the existing
/// fail-closed dispatch arm (`thread.rs` codemode), bridging
/// `searchTools`/`describeTool` onto the server registry so every
/// nested call keeps validation/approval/stop checks.
pub fn codemode_definition() -> ToolDef {
    ToolDef {
        name: "codemode".to_string(),
        description: "Run a short script that composes the available tool calls. \
                      Prefer direct tool calls for single actions."
            .to_string(),
        parameters: json!({
            "type": "object",
            "properties": { "code": { "type": "string" } },
            "required": ["code"],
        }),
        eager: false,
        parallel: false,
        early: false,
        read_only: false,
        companions: Vec::new(),
        deferred_namespace: None,
        deferred_guide: None,
    }
}

/// Partition port tool definitions into wire-direct and deferred
/// sets. The runtime `bind` mapper already encoded the upstream
/// exposure decision in `deferred_namespace`; a deferred tool the
/// executor has since loaded arrives with that field cleared and
/// goes direct. When deferred tools exist, `nod_tool_search` joins
/// the direct set (upstream registers it exactly then).
pub fn partition_tools(tools: &[ToolDef]) -> (Vec<ToolDef>, Vec<ToolDef>) {
    let mut direct: Vec<ToolDef> = Vec::new();
    let mut deferred: Vec<ToolDef> = Vec::new();
    for tool in tools {
        if tool.is_deferred() {
            deferred.push(tool.clone());
        } else {
            direct.push(tool.clone());
        }
    }
    if !deferred.is_empty() && !direct.iter().any(|tool| tool.name == "nod_tool_search") {
        direct.push(tool_search_definition());
    }
    (direct, deferred)
}

fn port_tools_to_wire(direct: &[ToolDef]) -> Vec<crate::llm::ToolDef> {
    direct
        .iter()
        .map(|tool| {
            crate::llm::ToolDef::new(
                tool.name.clone(),
                tool.description.clone(),
                tool.parameters.clone(),
            )
        })
        .collect()
}

/// Build the multi-message tool-call request for one step: history
/// as user/assistant messages, the latest user text (when non-empty;
/// later loop steps pass it empty), then each accumulated tool
/// exchange as assistant tool calls followed by tool results, and
/// finally this step's steered messages as user messages (they
/// arrived after the tool results, upstream `session.steer`).
pub fn build_chat_completion_request(request: &TurnRequest, model: &str) -> ChatCompletionRequest {
    let mut messages: Vec<ChatMessage> = Vec::new();
    for message in &request.history {
        if message.role == "assistant" {
            messages.push(ChatMessage::assistant(message.text.clone(), Vec::new()));
        } else {
            messages.push(ChatMessage::user(message.text.clone()));
        }
    }
    if !request.user_text.is_empty() {
        messages.push(ChatMessage::user(request.user_text.clone()));
    }
    for exchange in &request.tool_exchange {
        match exchange {
            ToolExchange::AssistantCalls(calls) => {
                messages.push(ChatMessage::assistant(
                    "",
                    calls
                        .iter()
                        .map(|call| ToolCallReq {
                            id: call.id.clone(),
                            name: call.name.clone(),
                            arguments: call.arguments.clone(),
                        })
                        .collect(),
                ));
            }
            ToolExchange::Results(results) => {
                for result in results {
                    messages.push(ChatMessage::tool_result(
                        result.tool_call_id.clone(),
                        result.name.clone(),
                        result.content.clone(),
                        result.is_error,
                    ));
                }
            }
        }
    }
    for steered in &request.steered_messages {
        messages.push(ChatMessage::user(steered.text.clone()));
    }
    let (direct, _deferred) = partition_tools(&request.tools);
    ChatCompletionRequest {
        system: request.system_prompt.clone(),
        messages,
        model: model.to_string(),
        tools: port_tools_to_wire(&direct),
        tool_choice: ToolChoice::Auto,
        effort: None,
        // Observer cap (f5be4dec); see `build_completion_request`.
        max_tokens: request
            .restricted
            .then_some(nod_ports::agent::OBSERVER_OUTPUT_TOKENS),
    }
}

/// Whether this step must use the tool-call wire path (as opposed
/// to the Slice 1 flattened single-prompt path).
pub fn step_needs_tools(request: &TurnRequest) -> bool {
    !request.tools.is_empty() || !request.tool_exchange.is_empty()
}

fn usage_of(usage: &crate::llm::CompletionUsage) -> Usage {
    Usage {
        input_tokens: Some(usage.input_tokens),
        output_tokens: Some(usage.output_tokens),
    }
}

/// Map a tool-call response onto the port outcome. Tool calls make
/// the step end in dispatch, not final text; any text alongside
/// them is preserved for the executor.
fn outcome_from_chat_response(response: crate::llm::ChatCompletionResponse) -> AgentOutcome {
    let tool_calls: Vec<ToolCall> = response
        .tool_calls
        .iter()
        .map(|call| ToolCall {
            id: call.id.clone(),
            name: call.name.clone(),
            arguments: call.arguments.clone(),
        })
        .collect();
    let has_calls = !tool_calls.is_empty() || response.finish_reason == FinishReason::ToolCalls;
    AgentOutcome {
        status: nod_ports::AgentOutcomeStatus::Succeeded,
        assistant_text: if response.text.is_empty() {
            None
        } else {
            Some(response.text)
        },
        failure: None,
        usage: Some(usage_of(&response.usage)),
        tool_calls: if has_calls { tool_calls } else { Vec::new() },
        waiting: None,
    }
}

/// Provider error on the tool-call path: malformed tool-call
/// arguments classify `invalid_tool_calls`; a provider rejecting
/// the tools payload itself (400 mentioning tools) classifies
/// `tools_unsupported`. Everything else keeps the HTTP/network
/// classification.
fn agent_error_for_tools(error: ProviderError) -> AgentError {
    match error {
        ProviderError::Decode { .. } => {
            AgentError::Provider(ModelFailure::simple(ModelFailureKind::InvalidToolCalls))
        }
        ProviderError::Http {
            status: 400,
            detail,
        } if detail.to_lowercase().contains("tool") => AgentError::Provider(ModelFailure::new(
            ModelFailureKind::ToolsUnsupported,
            Some(400),
        )),
        other => agent_error_for(other),
    }
}

/// Upstream `ModelFailure.kind` for one provider HTTP failure.
/// Status decides first; detail heuristics only refine 400/429,
/// where providers overload one status for several causes.
pub fn kind_for_http(status: u16, detail: &str) -> ModelFailureKind {
    let lower = detail.to_lowercase();
    match status {
        400 => {
            if lower.contains("context")
                && (lower.contains("length")
                    || lower.contains("token")
                    || lower.contains("too large")
                    || lower.contains("exceed")
                    || lower.contains("window"))
            {
                ModelFailureKind::ContextTooLarge
            } else if lower.contains("quota") {
                ModelFailureKind::QuotaExhausted
            } else if lower.contains("max_tokens")
                || lower.contains("maximum output")
                || lower.contains("output limit")
            {
                ModelFailureKind::OutputLimit
            } else {
                ModelFailureKind::InvalidRequest
            }
        }
        401 => ModelFailureKind::Authentication,
        403 => ModelFailureKind::Permission,
        404 | 405 | 422 => ModelFailureKind::InvalidRequest,
        408 => ModelFailureKind::Timeout,
        409 | 425 => ModelFailureKind::Unavailable,
        413 => ModelFailureKind::ContextTooLarge,
        429 => {
            if lower.contains("quota") {
                ModelFailureKind::QuotaExhausted
            } else {
                ModelFailureKind::RateLimited
            }
        }
        500..=599 => ModelFailureKind::Unavailable,
        _ => ModelFailureKind::Unknown,
    }
}

/// The `ModelFailure` classifying one provider error. Network
/// failures are the offline class (`unavailable`, transient).
pub fn model_failure_for(error: &ProviderError) -> ModelFailure {
    match error {
        ProviderError::Http { status, detail } => {
            ModelFailure::new(kind_for_http(*status, detail), Some(*status))
        }
        ProviderError::Network { .. } => ModelFailure::simple(ModelFailureKind::Unavailable),
        ProviderError::Decode { .. } => ModelFailure::simple(ModelFailureKind::Unknown),
    }
}

/// Map a provider error onto the port error type: transport
/// failures stay `Transport` (offline class), everything else
/// carries its classified failure.
pub fn agent_error_for(error: ProviderError) -> AgentError {
    match error {
        ProviderError::Network { message } => AgentError::Transport(message),
        other => AgentError::Provider(model_failure_for(&other)),
    }
}

#[async_trait]
impl Agent for ChatClientAgent {
    async fn run_turn(&self, request: TurnRequest) -> Result<AgentOutcome, AgentError> {
        if request.cancel.is_cancelled() {
            return Err(AgentError::Cancelled);
        }
        if step_needs_tools(&request) {
            let mut completion = build_chat_completion_request(&request, &self.model);
            completion.effort = self.effort.clone();
            let result = tokio::select! {
                biased;
                _ = request.cancel.cancelled() => {
                    return Err(AgentError::Cancelled);
                }
                result = self.client.complete_with_tools(&completion) => result,
            };
            return match result {
                Ok(response) => Ok(outcome_from_chat_response(response)),
                Err(error) => Err(agent_error_for_tools(error)),
            };
        }
        let mut completion = build_completion_request(&request, &self.model);
        completion.effort = self.effort.clone();
        let result = tokio::select! {
            biased;
            _ = request.cancel.cancelled() => {
                return Err(AgentError::Cancelled);
            }
            result = self.client.complete(&completion) => result,
        };
        match result {
            Ok(response) => Ok(AgentOutcome::succeeded(
                response.text,
                Some(Usage {
                    input_tokens: Some(response.usage.input_tokens),
                    output_tokens: Some(response.usage.output_tokens),
                }),
            )),
            Err(error) => Err(agent_error_for(error)),
        }
    }
}

/// `Agent` bound to the Claude CLI relay (plan G6): for
/// `claude_cli` (subscription) selections there is no HTTP wire
/// API — the anthropic-messages body is driven through a spawned
/// `claude -p` by `claude_relay_complete`, and the reassembled
/// anthropic message maps back through the same parsers as the
/// direct anthropic-messages path. Binding seam: the server's
/// chat-access resolution constructs this agent for `claude_cli`
/// definitions instead of returning no agent.
pub struct ClaudeRelayAgent {
    model: String,
    options: crate::claude_relay::ClaudeRelayOptions,
    effort: Option<ModelEffortConfig>,
}

impl ClaudeRelayAgent {
    pub fn new(model: String, options: crate::claude_relay::ClaudeRelayOptions) -> Self {
        Self {
            model,
            options,
            effort: None,
        }
    }

    /// Attach the resolved per-turn effort config; the relay
    /// forwards the resulting thinking/output_config body fields.
    pub fn with_effort(mut self, effort: Option<ModelEffortConfig>) -> Self {
        self.effort = effort;
        self
    }

    pub fn model(&self) -> &str {
        &self.model
    }
}

#[async_trait]
impl Agent for ClaudeRelayAgent {
    async fn run_turn(&self, request: TurnRequest) -> Result<AgentOutcome, AgentError> {
        if request.cancel.is_cancelled() {
            return Err(AgentError::Cancelled);
        }
        let tools_step = step_needs_tools(&request);
        let body = if tools_step {
            let mut completion = build_chat_completion_request(&request, &self.model);
            completion.effort = self.effort.clone();
            crate::llm::anthropic_tools_body(&completion)
        } else {
            let mut completion = build_completion_request(&request, &self.model);
            completion.effort = self.effort.clone();
            let mut body = json!({
                "model": completion.model,
                "max_tokens": completion.max_tokens.map_or(16384, |cap| cap.min(16384)),
                "system": completion.system,
                "messages": [{ "role": "user", "content": completion.prompt }],
            });
            crate::llm::apply_anthropic_effort(&mut body, completion.effort.as_ref());
            body
        };
        let result =
            crate::claude_relay::claude_relay_complete(&body, &request.cancel, &self.options).await;
        match result {
            Ok(message) => {
                let response = crate::llm::parse_anthropic_tools_response(&message);
                if tools_step {
                    Ok(outcome_from_chat_response(response))
                } else {
                    Ok(AgentOutcome::succeeded(
                        response.text,
                        Some(usage_of(&response.usage)),
                    ))
                }
            }
            Err(error) => {
                if request.cancel.is_cancelled() {
                    Err(AgentError::Cancelled)
                } else if tools_step {
                    Err(agent_error_for_tools(error))
                } else {
                    Err(agent_error_for(error))
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use nod_ports::HistoryMessage;

    use super::*;

    fn request(history: Vec<HistoryMessage>, user_text: &str) -> TurnRequest {
        TurnRequest {
            turn_id: uuid::Uuid::new_v4(),
            thread_id: uuid::Uuid::new_v4(),
            session_id: uuid::Uuid::new_v4(),
            fence_token: 3,
            system_prompt: "sys".to_string(),
            history,
            user_text: user_text.to_string(),
            cancel: tokio_util::sync::CancellationToken::new(),
            tools: Vec::new(),
            tool_exchange: Vec::new(),
            steered_messages: Vec::new(),
            steer_queue: nod_ports::agent::SteerQueue::new(),
            restricted: false,
        }
    }

    fn tool_def(name: &str, deferred: bool) -> ToolDef {
        ToolDef {
            deferred_namespace: deferred.then(|| "nod".to_string()),
            ..ToolDef::new(name, "desc")
        }
    }

    #[test]
    fn partition_defers_marked_tools_and_adds_tool_search_once() {
        let tools = vec![tool_def("apps", false), tool_def("mcp__mail__send", true)];
        let (direct, deferred) = partition_tools(&tools);
        assert_eq!(deferred.len(), 1);
        assert!(direct.iter().any(|tool| tool.name == "apps"));
        assert!(direct.iter().any(|tool| tool.name == "nod_tool_search"));
        assert!(!direct.iter().any(|tool| tool.name == "mcp__mail__send"));
        let (direct2, deferred2) = partition_tools(&[tool_def("apps", false)]);
        assert_eq!(direct2.len(), 1);
        assert!(deferred2.is_empty());
        assert_eq!(tool_search_definition().name, "nod_tool_search");
        assert_eq!(codemode_definition().name, "codemode");
    }

    #[test]
    fn chat_request_maps_history_user_and_tool_exchange_in_order() {
        let mut req = request(vec![HistoryMessage::user("earlier")], "now?");
        req.tools = vec![tool_def("apps", false)];
        req.tool_exchange = vec![
            ToolExchange::AssistantCalls(vec![ToolCall {
                id: "c1".to_string(),
                name: "apps".to_string(),
                arguments: json!({ "action": "SEARCH_TOOLS" }),
            }]),
            ToolExchange::Results(vec![nod_ports::ToolResult {
                tool_call_id: "c1".to_string(),
                name: "apps".to_string(),
                content: "found".to_string(),
                is_error: false,
            }]),
        ];
        let built = build_chat_completion_request(&req, "m1");
        assert_eq!(built.tools.len(), 1);
        assert_eq!(built.tools[0].name, "apps");
        assert_eq!(built.messages.len(), 4);
        assert!(matches!(&built.messages[1], ChatMessage::User(text) if text == "now?"));
        assert!(
            matches!(&built.messages[2], ChatMessage::Assistant { tool_calls, .. } if tool_calls.len() == 1)
        );
        assert!(matches!(
            &built.messages[3],
            ChatMessage::Tool {
                is_error: false,
                ..
            }
        ));
        assert!(step_needs_tools(&req));
        assert!(!step_needs_tools(&request(vec![], "hi")));
    }

    #[test]
    fn chat_request_forwards_steered_messages_after_tool_exchange() {
        let mut req = request(vec![HistoryMessage::user("earlier")], "now?");
        req.tools = vec![tool_def("apps", false)];
        req.tool_exchange = vec![
            ToolExchange::AssistantCalls(vec![ToolCall {
                id: "c1".to_string(),
                name: "apps".to_string(),
                arguments: json!({ "action": "SEARCH_TOOLS" }),
            }]),
            ToolExchange::Results(vec![nod_ports::ToolResult {
                tool_call_id: "c1".to_string(),
                name: "apps".to_string(),
                content: "found".to_string(),
                is_error: false,
            }]),
        ];
        req.steered_messages = vec![
            nod_ports::agent::SteeredMessage::new("also check flights"),
            nod_ports::agent::SteeredMessage::new("and hotels"),
        ];
        let built = build_chat_completion_request(&req, "m1");
        // history, user text, calls, results, then the two steered
        // user messages in arrival order.
        assert_eq!(built.messages.len(), 6);
        assert!(matches!(
            &built.messages[4],
            ChatMessage::User(text) if text == "also check flights"
        ));
        assert!(matches!(
            &built.messages[5],
            ChatMessage::User(text) if text == "and hotels"
        ));
    }

    #[test]
    fn flattened_request_forwards_steered_messages_as_user_lines() {
        let mut req = request(vec![HistoryMessage::assistant("earlier reply")], "now?");
        req.steered_messages = vec![nod_ports::agent::SteeredMessage::new("also check flights")];
        let built = build_completion_request(&req, "m1");
        assert_eq!(
            built.prompt,
            "assistant: earlier reply\nuser: now?\nuser: also check flights"
        );
        // No steered messages: the Slice 1 prompt is unchanged.
        let plain = build_completion_request(&request(vec![], "hi"), "m1");
        assert_eq!(plain.prompt, "hi");
    }

    #[test]
    fn restricted_max_tokens_flattened_request_caps_at_observer_limit() {
        // f5be4dec: a restricted (observer/proactive) session caps
        // the flattened completion at OBSERVER_OUTPUT_TOKENS; an
        // unrestricted request carries no ceiling at all.
        let mut restricted = request(vec![], "hi");
        restricted.restricted = true;
        let built = build_completion_request(&restricted, "m1");
        assert_eq!(
            built.max_tokens,
            Some(nod_ports::agent::OBSERVER_OUTPUT_TOKENS)
        );
        assert_eq!(built.max_tokens, Some(16_000));
        let plain = build_completion_request(&request(vec![], "hi"), "m1");
        assert_eq!(plain.max_tokens, None);
    }

    #[test]
    fn restricted_max_tokens_chat_request_caps_at_observer_limit() {
        let mut restricted = request(vec![], "hi");
        restricted.restricted = true;
        restricted.tools = vec![tool_def("apps", false)];
        let built = build_chat_completion_request(&restricted, "m1");
        assert_eq!(
            built.max_tokens,
            Some(nod_ports::agent::OBSERVER_OUTPUT_TOKENS)
        );
        assert_eq!(built.max_tokens, Some(16_000));
        let plain = build_chat_completion_request(&request(vec![], "hi"), "m1");
        assert_eq!(plain.max_tokens, None);
    }

    #[tokio::test]
    async fn restricted_max_tokens_reaches_wire_on_flattened_step() {
        let payload = json!({
            "choices": [{
                "finish_reason": "stop",
                "message": { "content": "hi" },
            }],
            "usage": { "prompt_tokens": 3, "completion_tokens": 2 },
        })
        .to_string();
        for restricted in [true, false] {
            let (base, captured, handle) = serve_once("200 OK", payload.clone()).await;
            let agent = ChatClientAgent::new("openai-completions", &base, "k", None, "m1".into());
            let mut req = request(vec![], "hello");
            req.restricted = restricted;
            let outcome = agent.run_turn(req).await.unwrap();
            handle.await.unwrap();
            assert_eq!(outcome.assistant_text.as_deref(), Some("hi"));
            let sent = captured.lock().unwrap().clone();
            if restricted {
                assert!(
                    sent.contains("\"max_tokens\":16000"),
                    "restricted flattened step must cap max_tokens at 16000: {sent}"
                );
            } else {
                assert!(
                    !sent.contains("\"max_tokens\""),
                    "unrestricted flattened step must not set max_tokens: {sent}"
                );
            }
        }
    }

    #[tokio::test]
    async fn restricted_max_tokens_reaches_wire_on_tool_step() {
        let payload = json!({
            "choices": [{
                "finish_reason": "tool_calls",
                "message": { "content": null, "tool_calls": [{
                    "id": "call_9", "type": "function",
                    "function": { "name": "apps", "arguments": "{}" },
                }] },
            }],
            "usage": { "prompt_tokens": 11, "completion_tokens": 7 },
        })
        .to_string();
        for restricted in [true, false] {
            let (base, captured, handle) = serve_once("200 OK", payload.clone()).await;
            let agent = ChatClientAgent::new("openai-completions", &base, "k", None, "m1".into());
            let mut req = request(vec![], "find mail tools");
            req.tools = vec![tool_def("apps", false)];
            req.restricted = restricted;
            let outcome = agent.run_turn(req).await.unwrap();
            handle.await.unwrap();
            assert_eq!(outcome.tool_calls.len(), 1);
            let sent = captured.lock().unwrap().clone();
            if restricted {
                assert!(
                    sent.contains("\"max_tokens\":16000"),
                    "restricted tool step must cap max_tokens at 16000: {sent}"
                );
            } else {
                assert!(
                    !sent.contains("\"max_tokens\""),
                    "unrestricted tool step must not set max_tokens: {sent}"
                );
            }
        }
    }

    /// One-shot fake LLM server on a real TCP listener: captures the
    /// request body and answers one canned HTTP response.
    async fn serve_once(
        status_line: &str,
        payload: String,
    ) -> (
        String,
        Arc<std::sync::Mutex<String>>,
        tokio::task::JoinHandle<()>,
    ) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let captured = Arc::new(std::sync::Mutex::new(String::new()));
        let captured_writer = Arc::clone(&captured);
        let status_line = status_line.to_string();
        let handle = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut buffer: Vec<u8> = Vec::new();
            let mut chunk = [0u8; 4096];
            loop {
                let read = socket.read(&mut chunk).await.unwrap();
                if read == 0 {
                    break;
                }
                buffer.extend_from_slice(&chunk[..read]);
                let text = String::from_utf8_lossy(&buffer).to_string();
                if let Some(split) = text.find("\r\n\r\n") {
                    let headers = &text[..split];
                    let content_length: usize = headers
                        .lines()
                        .find_map(|line| {
                            line.to_ascii_lowercase()
                                .strip_prefix("content-length:")
                                .and_then(|value| value.trim().parse().ok())
                        })
                        .unwrap_or(0);
                    if buffer.len() >= split + 4 + content_length {
                        break;
                    }
                }
            }
            *captured_writer.lock().unwrap() = String::from_utf8_lossy(&buffer).to_string();
            let response = format!(
                "HTTP/1.1 {status_line}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{payload}",
                payload.len()
            );
            socket.write_all(response.as_bytes()).await.unwrap();
            socket.flush().await.unwrap();
        });
        (base, captured, handle)
    }

    #[tokio::test]
    async fn tool_step_over_fake_server_returns_port_tool_calls() {
        let payload = json!({
            "choices": [{
                "finish_reason": "tool_calls",
                "message": { "content": null, "tool_calls": [{
                    "id": "call_9", "type": "function",
                    "function": { "name": "apps", "arguments": "{\"action\":\"SEARCH_TOOLS\",\"args\":{\"query\":\"mail\"}}" },
                }] },
            }],
            "usage": { "prompt_tokens": 11, "completion_tokens": 7 },
        })
        .to_string();
        let (base, captured, handle) = serve_once("200 OK", payload).await;
        let agent = ChatClientAgent::new("openai-completions", &base, "k", None, "m1".into());
        let mut req = request(vec![], "find mail tools");
        req.tools = vec![tool_def("apps", false)];
        let outcome = agent.run_turn(req).await.unwrap();
        handle.await.unwrap();
        assert_eq!(outcome.tool_calls.len(), 1);
        assert_eq!(outcome.tool_calls[0].name, "apps");
        assert_eq!(outcome.tool_calls[0].arguments["args"]["query"], "mail");
        assert_eq!(outcome.usage.unwrap().input_tokens, Some(11));
        let sent = captured.lock().unwrap().clone();
        assert!(
            sent.contains("\"tools\""),
            "request must carry tools: {sent}"
        );
        assert!(sent.contains("apps"), "request must name the tool: {sent}");
    }

    #[tokio::test]
    async fn tool_step_provider_rejecting_tools_maps_to_tools_unsupported() {
        let payload =
            json!({ "error": { "message": "tools are not supported by this model" } }).to_string();
        let (base, _captured, handle) = serve_once("400 Bad Request", payload).await;
        let agent = ChatClientAgent::new("openai-completions", &base, "k", None, "m1".into());
        let mut req = request(vec![], "hi");
        req.tools = vec![tool_def("apps", false)];
        let error = agent.run_turn(req).await.unwrap_err();
        handle.await.unwrap();
        assert_eq!(error.failure().kind, ModelFailureKind::ToolsUnsupported);
    }

    #[test]
    fn prompt_is_user_text_alone_without_history() {
        let completion = build_completion_request(&request(vec![], "hello"), "m1");
        assert_eq!(completion.system, "sys");
        assert_eq!(completion.prompt, "hello");
        assert_eq!(completion.model, "m1");
        assert!(completion.schema.is_none());
        assert!(completion.images.is_empty());
    }

    #[test]
    fn prompt_flattens_history_chronologically_then_user_text() {
        let completion = build_completion_request(
            &request(
                vec![
                    HistoryMessage::user("first question"),
                    HistoryMessage::assistant("first answer"),
                ],
                "second question",
            ),
            "m1",
        );
        assert_eq!(
            completion.prompt,
            "user: first question\nassistant: first answer\nuser: second question"
        );
    }

    #[test]
    fn http_status_truth_table() {
        let cases: &[(u16, &str, ModelFailureKind)] = &[
            (400, "bad field", ModelFailureKind::InvalidRequest),
            (
                400,
                "context length exceeded",
                ModelFailureKind::ContextTooLarge,
            ),
            (
                400,
                "maximum context window",
                ModelFailureKind::ContextTooLarge,
            ),
            (400, "quota exhausted", ModelFailureKind::QuotaExhausted),
            (
                400,
                "max_tokens limit reached",
                ModelFailureKind::OutputLimit,
            ),
            (401, "bad key", ModelFailureKind::Authentication),
            (403, "forbidden", ModelFailureKind::Permission),
            (404, "no model", ModelFailureKind::InvalidRequest),
            (408, "slow", ModelFailureKind::Timeout),
            (409, "conflict", ModelFailureKind::Unavailable),
            (413, "too large", ModelFailureKind::ContextTooLarge),
            (425, "too early", ModelFailureKind::Unavailable),
            (429, "slow down", ModelFailureKind::RateLimited),
            (429, "quota exceeded", ModelFailureKind::QuotaExhausted),
            (500, "boom", ModelFailureKind::Unavailable),
            (503, "down", ModelFailureKind::Unavailable),
            (418, "teapot", ModelFailureKind::Unknown),
        ];
        for (status, detail, expected) in cases {
            assert_eq!(
                kind_for_http(*status, detail),
                *expected,
                "status {status} detail {detail:?}"
            );
        }
    }

    #[test]
    fn provider_errors_map_to_port_failures() {
        let http = ProviderError::Http {
            status: 429,
            detail: "slow down".to_string(),
        };
        assert!(matches!(
            agent_error_for(http),
            AgentError::Provider(ModelFailure {
                kind: ModelFailureKind::RateLimited,
                status: Some(429),
            })
        ));

        let network = ProviderError::Network {
            message: "dns failure".to_string(),
        };
        let mapped = agent_error_for(network);
        assert!(matches!(mapped, AgentError::Transport(_)));
        assert_eq!(mapped.failure().kind, ModelFailureKind::Unavailable);
        assert!(mapped.failure().is_transient());

        let decode = ProviderError::Decode {
            message: "not json".to_string(),
        };
        assert!(matches!(
            agent_error_for(decode),
            AgentError::Provider(ModelFailure {
                kind: ModelFailureKind::Unknown,
                status: None,
            })
        ));
    }

    #[tokio::test]
    async fn pre_cancelled_request_never_calls_provider_and_maps_to_cancelled() {
        let agent = ChatClientAgent::new(
            "openai-completions",
            "http://127.0.0.1:9",
            "k",
            None,
            "m1".to_string(),
        );
        let req = request(vec![], "hello");
        req.cancel.cancel();
        let result = agent.run_turn(req).await;
        assert!(matches!(result, Err(AgentError::Cancelled)));
    }
}
