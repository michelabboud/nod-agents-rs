//! `Agent` port implementation over the existing non-streaming
//! `ChatClient` (plan §2.2 item 2): maps port types to
//! `CompletionRequest`/`CompletionResponse` and `ProviderError` to
//! upstream `ModelFailure.kind` (research-turn §5.2). `model_error.rs`
//! only redacts service-error text; it has no kind classification, so
//! the mapping lives here with truth-table tests below.
//!
//! Slice 1 is text-only and non-streaming: history is flattened into
//! the single completion prompt (`{role}: {text}` lines, then the
//! latest user text). The multi-message wire shape arrives with
//! streaming/tools in Slice 4.

use async_trait::async_trait;
use nod_ports::{
    Agent, AgentError, AgentOutcome, ModelFailure, ModelFailureKind, TurnRequest, Usage,
};

use crate::llm::{ChatClient, CompletionRequest, ProviderError};

/// Production `Agent` bound to one connection's wire API, base URL,
/// credential, and model id. Built per turn by `nod-server`
/// composition from the `Models` service; secrets never cross into
/// `nod-runtime` types.
pub struct ChatClientAgent {
    client: ChatClient,
    model: String,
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
        }
    }

    pub fn with_client(client: ChatClient, model: String) -> Self {
        Self { client, model }
    }

    pub fn model(&self) -> &str {
        &self.model
    }
}

/// Flatten a turn request into the single-prompt completion shape:
/// chronological `{role}: {text}` history lines followed by the
/// latest user message. With no history the prompt is the user text
/// alone.
pub fn build_completion_request(request: &TurnRequest, model: &str) -> CompletionRequest {
    let prompt = if request.history.is_empty() {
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
    CompletionRequest {
        system: request.system_prompt.clone(),
        prompt,
        model: model.to_string(),
        schema: None,
        images: Vec::new(),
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
        let completion = build_completion_request(&request, &self.model);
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

#[cfg(test)]
mod tests {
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
        }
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
