use std::sync::Arc;
use std::time::Duration;

use nod_ports::{DecisionModel, DecisionQuestion, DecisionRequest, ReviewModel};
use nod_providers::llm::CompletionRequest;
use serde_json::Value;
use tokio_util::sync::CancellationToken;

use super::{current_candidate_access, relay_message_text};
use crate::models::Models;

const WIRE_REVIEW_TIMEOUT: Duration = Duration::from_secs(10);
const RELAY_REVIEW_TIMEOUT: Duration = Duration::from_secs(90);

#[cfg(test)]
pub(super) type RelayReply = fn(
    &Value,
    &nod_providers::ClaudeRelayOptions,
) -> Result<Value, nod_providers::llm::ProviderError>;

pub struct ModelsReviewModel {
    models: Arc<Models>,
    /// Main decision model behind the question bridge
    /// (upstream composition `ModelReview`): a question check
    /// tries decisions first, then the LLM path below.
    decisions: Option<Arc<dyn DecisionModel>>,
    #[cfg(test)]
    relay_reply: Option<RelayReply>,
}

impl ModelsReviewModel {
    pub fn new(models: Arc<Models>, decisions: Option<Arc<dyn DecisionModel>>) -> Self {
        Self {
            models,
            decisions,
            #[cfg(test)]
            relay_reply: None,
        }
    }

    #[cfg(test)]
    pub(super) fn with_relay_reply(mut self, reply: RelayReply) -> Self {
        self.relay_reply = Some(reply);
        self
    }
}

fn parse_review_json(text: &str) -> Option<Value> {
    fn balanced(body: &str) -> Option<Value> {
        let start = body.find('{')?;
        let end = body.rfind('}')?;
        if end < start {
            return None;
        }
        serde_json::from_str(&body[start..=end]).ok()
    }
    if let Some(parsed) = balanced(text) {
        return Some(parsed);
    }
    let fenced = text
        .split("```")
        .nth(1)
        .map(|chunk| chunk.strip_prefix("json").unwrap_or(chunk))
        .unwrap_or("");
    balanced(fenced)
}

#[async_trait::async_trait]
impl ReviewModel for ModelsReviewModel {
    async fn review(
        &self,
        instructions: &str,
        input: &Value,
        question: Option<&DecisionQuestion>,
        response_schema: Option<&Value>,
    ) -> Result<Value, String> {
        // Question bridge (upstream composition `ModelReview`):
        // a structured question tries the main decision model
        // first; an unconfigured/absent answer (null) falls
        // through to the LLM path below, errors propagate.
        if let (Some(question), Some(decisions)) = (question, &self.decisions) {
            let request = DecisionRequest {
                instructions: instructions.to_string(),
                input: input.clone(),
                question: question.clone(),
                additional_questions: Vec::new(),
                include_model: false,
            };
            match decisions.check(request, None).await {
                Ok(value) if !value.is_null() => return Ok(value),
                Ok(_) => {}
                Err(message) => return Err(message),
            }
        }
        let cache = self.models.snapshot();
        let selection = cache
            .selection
            .clone()
            .or_else(|| self.models.light_selection_now())
            .ok_or_else(|| "The review model is not configured.".to_string())?;
        let access = current_candidate_access(&self.models, &selection)
            .await
            .map_err(|_| "The selected review model is unavailable.".to_string())?;
        let mut prompt = format!("Input:\n{input}");
        if let Some(question) = question {
            let choices: Vec<String> = question
                .choices
                .iter()
                .map(|choice| {
                    format!(
                        "{} ({})",
                        serde_json::to_string(&choice.value).unwrap_or_else(|_| "null".to_string()),
                        choice.description
                    )
                })
                .collect();
            prompt.push_str(&format!(
                "\n\nQuestion \"{}\": choose exactly one of: {}.\nAnswer with JSON only, exactly: {{\"{}\": <choice>, \"probability\": <number from 0 to 1>}}",
                question.name,
                choices.join("; "),
                question.name
            ));
            if let Some(extra) = &question.instructions
                && !extra.is_empty()
            {
                prompt.push_str(&format!("\n{extra}"));
            }
        }
        let request = CompletionRequest {
            system: instructions.to_string(),
            prompt,
            model: access.model_id.clone(),
            schema: response_schema.cloned(),
            images: Vec::new(),
            effort: access.effort.clone(),
            max_tokens: None,
        };
        let timeout = |_| "The review model timed out.".to_string();
        let text = if let Some((body, options)) = access.relay_text_request(&request) {
            #[cfg(test)]
            if let Some(reply) = self.relay_reply {
                let message = reply(&body, &options).map_err(|error| error.to_string())?;
                return parse_review_json(&relay_message_text(&message))
                    .ok_or_else(|| "The review model returned no JSON.".to_string());
            }
            let cancel = CancellationToken::new();
            let response = tokio::time::timeout(
                RELAY_REVIEW_TIMEOUT,
                nod_providers::claude_relay_complete(&body, &cancel, &options),
            )
            .await
            .map_err(timeout)?
            .map_err(|error| error.to_string())?;
            relay_message_text(&response)
        } else {
            tokio::time::timeout(WIRE_REVIEW_TIMEOUT, access.complete_wire_text(&request))
                .await
                .map_err(timeout)?
                .map_err(|error| error.to_string())?
        };
        parse_review_json(&text).ok_or_else(|| "The review model returned no JSON.".to_string())
    }
}
