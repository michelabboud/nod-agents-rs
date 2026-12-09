//! Decision-model port (upstream `src/ports/decisions.ts`): a
//! structured-evidence reviewer (gate question + probability
//! dimensions) used by the trust check. Implementations land with
//! the provider clients in Phase 3.

use std::sync::Arc;

use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DecisionChoice {
    pub value: Value,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub description: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DecisionQuestion {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub format: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instructions: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_probability: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub uncertain_value: Option<Value>,
    pub choices: Vec<DecisionChoice>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DecisionRequest {
    pub instructions: String,
    pub input: Value,
    pub question: DecisionQuestion,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub additional_questions: Vec<DecisionQuestion>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub include_model: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DecisionSelection {
    pub provider: String,
    pub model: String,
}

/// Rewrites a decision request for the selected model (upstream
/// `forModel` hook, used by the Jev path).
pub type ForModel = Arc<dyn Fn(&DecisionSelection) -> DecisionRequest + Send + Sync>;

#[async_trait::async_trait]
pub trait DecisionModel: Send + Sync {
    fn configured(&self) -> Option<bool> {
        None
    }
    fn has_select(&self) -> bool {
        false
    }
    async fn select(&self) -> Option<Arc<dyn DecisionModel>> {
        None
    }
    async fn check(
        &self,
        request: DecisionRequest,
        for_model: Option<ForModel>,
    ) -> Result<Value, String>;
}

/// LLM review function (upstream `ModelReview`): given instructions
/// and structured input, returns an untyped JSON answer.
#[async_trait::async_trait]
pub trait ReviewModel: Send + Sync {
    async fn review(
        &self,
        instructions: &str,
        input: &Value,
        question: Option<&DecisionQuestion>,
        response_schema: Option<&Value>,
    ) -> Result<Value, String>;
}
