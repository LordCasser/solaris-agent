//! Built-in `submit_turn_output` tool schema and validation gate (Layer 1).

use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};

use crate::definitions::{
    CompletionPolicy, ToolDefinition, TurnValidationContext, ValidationVerdict,
};

use super::records::error_content;
use super::schema::argument_violation;

pub(crate) const SUBMIT_TURN_OUTPUT_NAME: &str = "submit_turn_output";

pub(crate) fn build_submit_turn_output_tool(output_schema: Value) -> ToolDefinition {
    ToolDefinition {
        name: SUBMIT_TURN_OUTPUT_NAME.to_owned(),
        description: "Submit the final structured turn output matching the declared output schema. Must be called alone in its own tool batch.".to_owned(),
        parameters: output_schema,
        execute: Arc::new(|_, _| Box::pin(async { Ok(Value::Null) })),
        system: Some("submit-output".to_owned()),
        kind: None,
        group: None,
        delivery: None,
        usage_prompt: None,
        parse: None,
        to_model: None,
        to_model_parts: None,
        idempotent: true,
        replay: "safe".to_owned(),
        background: None,
        approval_policy: None,
    }
}

pub(crate) struct TurnOutputEvaluation {
    pub accepted: bool,
    pub output: Option<Value>,
    pub code: String,
    pub feedback: String,
    pub receipt_content: String,
}

pub(crate) async fn evaluate_turn_output(
    policy: &CompletionPolicy,
    raw_arguments: &str,
    ctx: TurnValidationContext,
    timeout_ms: Option<u64>,
) -> TurnOutputEvaluation {
    let (schema, validate_fn) = match policy {
        CompletionPolicy::Strict {
            output_schema,
            validate,
        }
        | CompletionPolicy::Collaborative {
            output_schema,
            validate,
        } => (output_schema, validate.as_ref()),
        CompletionPolicy::Open => {
            return TurnOutputEvaluation {
                accepted: false,
                output: None,
                code: "invalid-tool".to_owned(),
                feedback: "submit_turn_output is not enabled on this profile.".to_owned(),
                receipt_content: error_content(
                    "invalid-tool",
                    Some("submit_turn_output is not enabled on this profile."),
                ),
            };
        }
    };

    let candidate: Value = match serde_json::from_str(raw_arguments) {
        Ok(v) => v,
        Err(_) => {
            return TurnOutputEvaluation {
                accepted: false,
                output: None,
                code: "invalid-arguments".to_owned(),
                feedback: "submit_turn_output arguments must be valid JSON.".to_owned(),
                receipt_content: error_content(
                    "invalid-arguments",
                    Some("submit_turn_output arguments must be valid JSON."),
                ),
            };
        }
    };

    if let Some(v) = argument_violation(schema, &candidate, "$") {
        let msg = format!("{}: {}", v.field, v.message);
        return TurnOutputEvaluation {
            accepted: false,
            output: None,
            code: "invalid-output".to_owned(),
            feedback: msg.clone(),
            receipt_content: error_content("invalid-output", Some(&msg)),
        };
    }

    let Some(validate) = validate_fn else {
        return TurnOutputEvaluation {
            accepted: true,
            receipt_content: json!({"accepted": true, "output": candidate}).to_string(),
            output: Some(candidate),
            code: String::new(),
            feedback: String::new(),
        };
    };

    let fut = validate(candidate.clone(), ctx);
    let verdict = if let Some(ms) = timeout_ms {
        match tokio::time::timeout(Duration::from_millis(ms), fut).await {
            Ok(v) => v,
            Err(_) => {
                let msg = "Output validator timed out.".to_owned();
                return TurnOutputEvaluation {
                    accepted: false,
                    output: None,
                    code: "tool-timeout".to_owned(),
                    feedback: msg.clone(),
                    receipt_content: error_content("tool-timeout", Some(&msg)),
                };
            }
        }
    } else {
        fut.await
    };

    match verdict {
        ValidationVerdict::Accepted { normalized_output } => {
            let final_out = normalized_output.unwrap_or(candidate);
            TurnOutputEvaluation {
                accepted: true,
                receipt_content: json!({"accepted": true, "output": final_out}).to_string(),
                output: Some(final_out),
                code: String::new(),
                feedback: String::new(),
            }
        }
        ValidationVerdict::Rejected { feedback, code } => {
            let c = code.unwrap_or_else(|| "invalid-output".to_owned());
            TurnOutputEvaluation {
                accepted: false,
                output: None,
                receipt_content: json!({"accepted": false, "error": {"code": c, "message": feedback}})
                    .to_string(),
                code: c,
                feedback,
            }
        }
    }
}
