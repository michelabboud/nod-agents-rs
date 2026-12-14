//! Production `MemoryCurator` (port of upstream
//! `src/providers/pi/memory-curator.ts`): resolves the stored model
//! selection to a connection credential, calls the provider over
//! the `nod-providers` HTTP clients, extracts the JSON reply, and
//! records usage in the ledger. One retry on transient failures,
//! mirroring upstream's retryable-assistant-error retry; a schema
//! rejection (400) falls back to an unformatted completion.

use nod_providers::llm::{
    AgentImage, ChatClient, CompletionRequest, CompletionUsage, ProviderError,
};
use serde_json::{Value, json};
use sqlx::PgPool;
use std::sync::Arc;
use uuid::Uuid;

use crate::ledger::{UsageEvent, record_usage};
use crate::memory::{AgentImageInput, MemoryCurator, now_iso};
use crate::models::Models;
use crate::traces::{ModelTrace, ModelTraces, TraceUsage};

struct ResolvedAccess {
    provider: String,
    model_id: String,
    api: String,
    base_url: String,
    api_key: String,
    workspace_id: Option<String>,
    input_rate: f64,
    output_rate: f64,
    cache_read_rate: f64,
    cache_write_rate: f64,
    priced: bool,
    effort: Option<nod_ports::agent::ModelEffortConfig>,
}

impl ResolvedAccess {
    fn cost_usd(&self, usage: &CompletionUsage) -> Option<f64> {
        if !self.priced {
            return None;
        }
        let cost = (usage.input_tokens as f64 * self.input_rate
            + usage.output_tokens as f64 * self.output_rate
            + usage.cache_read_tokens as f64 * self.cache_read_rate
            + usage.cache_write_tokens as f64 * self.cache_write_rate)
            / 1_000_000.0;
        if cost.is_finite() && cost >= 0.0 {
            Some(cost)
        } else {
            None
        }
    }
}

/// The configured-model curator shared by memory learning, recall,
/// learned skills, schedule ideas and task classification.
pub struct ModelCurator {
    models: Arc<Models>,
    pool: PgPool,
    owner_id: String,
    traces: Option<Arc<ModelTraces>>,
}

impl ModelCurator {
    pub fn new(
        models: Arc<Models>,
        pool: PgPool,
        owner_id: String,
        traces: Option<Arc<ModelTraces>>,
    ) -> Self {
        Self {
            models,
            pool,
            owner_id,
            traces,
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn record_trace(
        &self,
        access: &ResolvedAccess,
        task: &str,
        instructions: &str,
        input: &Value,
        started_at: &str,
        output: Value,
        usage: &CompletionUsage,
        error: Option<String>,
    ) {
        let Some(traces) = &self.traces else {
            return;
        };
        if !traces.active() {
            return;
        }
        traces.record(ModelTrace {
            id: Uuid::new_v4().to_string(),
            name: format!("curator:{task}"),
            provider: access.provider.clone(),
            started_at: started_at.to_string(),
            ended_at: now_iso(),
            messages: json!([
                { "role": "system", "content": instructions },
                { "role": "user", "content": input.to_string() },
            ]),
            tools: Vec::new(),
            output,
            usage: TraceUsage {
                input_tokens: usage.input_tokens,
                output_tokens: usage.output_tokens,
                total_tokens: usage.input_tokens + usage.output_tokens,
                cache_read_tokens: usage.cache_read_tokens,
                cache_write_tokens: usage.cache_write_tokens,
                cost_usd: access.cost_usd(usage),
            },
            error,
            metadata: {
                let mut map = serde_json::Map::new();
                map.insert("task".to_string(), json!(task));
                map.insert("model".to_string(), json!(access.model_id));
                map
            },
        });
    }

    fn resolve(&self) -> Option<ResolvedAccess> {
        let cache = self.models.snapshot();
        let selection = cache
            .selection
            .clone()
            .or_else(|| self.models.light_selection_now())?;
        let row = cache
            .rows
            .iter()
            .find(|row| row.record.id == selection.connection_id)?;
        if row.record.status != "connected" {
            return None;
        }
        let definition = row
            .record
            .models
            .iter()
            .find(|model| model.id() == selection.model_id)?;
        let credential = row.record.credential.clone()?;
        let api_key = credential
            .get("key")
            .and_then(Value::as_str)
            .filter(|key| !key.is_empty())
            .or_else(|| credential.get("access").and_then(Value::as_str))
            .unwrap_or("")
            .to_string();
        // Keyless local endpoints (type "endpoint") need no key.
        if api_key.is_empty() && credential.get("type").and_then(Value::as_str) != Some("endpoint")
        {
            return None;
        }
        let spec = &definition.spec;
        let provider = spec
            .get("provider")
            .and_then(Value::as_str)
            .unwrap_or(&row.record.provider)
            .to_string();
        let api = spec
            .get("api")
            .and_then(Value::as_str)
            .unwrap_or("openai-completions")
            .to_string();
        let base_url = spec
            .get("baseUrl")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        if base_url.is_empty() {
            return None;
        }
        let cost = spec.get("cost");
        let rate = |field: &str| {
            cost.and_then(|value| value.get(field))
                .and_then(Value::as_f64)
                .unwrap_or(0.0)
        };
        Some(ResolvedAccess {
            provider,
            model_id: definition.id().to_string(),
            api,
            base_url,
            api_key,
            workspace_id: credential
                .get("workspaceId")
                .and_then(Value::as_str)
                .map(str::to_string),
            input_rate: rate("input"),
            output_rate: rate("output"),
            cache_read_rate: rate("cacheRead"),
            cache_write_rate: rate("cacheWrite"),
            priced: cost.is_some(),
            effort: Some(crate::thread::effort_config_for(&selection.effort, spec)),
        })
    }
}

/// Upstream `json()` extraction: first balanced `{...}` slice,
/// then a fenced code block.
fn parse_json_response(text: &str) -> Option<Value> {
    fn parse(body: &str) -> Option<Value> {
        let start = body.find('{')?;
        let end = body.rfind('}')?;
        if end < start {
            return None;
        }
        serde_json::from_str(&body[start..=end]).ok()
    }
    if let Some(parsed) = parse(text) {
        return Some(parsed);
    }
    let fenced = text
        .split("```")
        .nth(1)
        .map(|chunk| chunk.strip_prefix("json").unwrap_or(chunk))
        .unwrap_or("");
    parse(fenced)
}

#[async_trait::async_trait]
impl MemoryCurator for ModelCurator {
    fn configured(&self) -> bool {
        self.resolve().is_some()
    }

    async fn curate(&self, task: &str, instructions: &str, input: &Value) -> Result<Value, String> {
        self.curate_with(task, instructions, input, None, &[]).await
    }

    async fn curate_with(
        &self,
        task: &str,
        instructions: &str,
        input: &Value,
        schema: Option<&Value>,
        images: &[AgentImageInput],
    ) -> Result<Value, String> {
        let Some(access) = self.resolve() else {
            return Err("The memory model is not configured.".to_string());
        };
        let started_at = now_iso();
        let client = ChatClient::new(
            &access.api,
            &access.base_url,
            &access.api_key,
            access.workspace_id.clone(),
        )
        .with_provider(access.provider.clone());
        let request = CompletionRequest {
            system: instructions.to_string(),
            prompt: input.to_string(),
            model: access.model_id.clone(),
            schema: schema.cloned(),
            images: images
                .iter()
                .map(|image| AgentImage {
                    media_type: image.media_type.clone(),
                    data: image.data.clone(),
                })
                .collect(),
            effort: access.effort.clone(),
            max_tokens: None,
        };
        let mut attempt = client.complete(&request).await;
        // Some compatible servers reject structured-output schemas;
        // upstream falls back to plain completion parsing.
        if schema.is_some() && matches!(&attempt, Err(ProviderError::Http { status: 400, .. })) {
            let mut plain = request.clone();
            plain.schema = None;
            attempt = client.complete(&plain).await;
        }
        if matches!(&attempt, Err(error) if error.retryable()) {
            attempt = client.complete(&request).await;
        }
        let response = match attempt {
            Ok(response) => response,
            Err(error) => {
                let message = error.to_string();
                self.record_trace(
                    &access,
                    task,
                    instructions,
                    input,
                    &started_at,
                    Value::Null,
                    &CompletionUsage::default(),
                    Some(message.clone()),
                );
                return Err(message);
            }
        };
        let usage = &response.usage;
        let _ = record_usage(
            &self.pool,
            &self.owner_id,
            &UsageEvent {
                id: Uuid::new_v4().to_string(),
                turn_id: None,
                cost_usd: access.cost_usd(usage),
                run_id: None,
                parent_run_id: None,
                session_id: None,
                browser_id: None,
                details: json!({
                    "kind": "curator",
                    "task": task,
                    "model": access.model_id,
                    "provider": access.provider,
                    "inputTokens": usage.input_tokens,
                    "outputTokens": usage.output_tokens,
                    "cacheReadTokens": usage.cache_read_tokens,
                    "cacheWriteTokens": usage.cache_write_tokens,
                    "totalTokens": usage.input_tokens + usage.output_tokens,
                }),
            },
        )
        .await;
        let parsed = parse_json_response(&response.text);
        self.record_trace(
            &access,
            task,
            instructions,
            input,
            &started_at,
            parsed
                .clone()
                .unwrap_or_else(|| Value::String(response.text.clone())),
            usage,
            if parsed.is_none() {
                Some("The memory model returned an unreadable response.".to_string())
            } else {
                None
            },
        );
        parsed.ok_or_else(|| "The memory model returned an unreadable response.".to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn json_extraction_handles_plain_and_fenced_replies() {
        assert_eq!(
            parse_json_response("here: {\"a\":1} done"),
            Some(json!({ "a": 1 }))
        );
        assert_eq!(
            parse_json_response("```json\n{\"a\":2}\n```"),
            Some(json!({ "a": 2 }))
        );
        assert_eq!(parse_json_response("no json here"), None);
        assert_eq!(parse_json_response("[1,2]"), None);
    }
}
