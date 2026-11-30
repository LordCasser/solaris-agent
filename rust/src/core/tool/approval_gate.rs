//! Tool approval gate evaluation (Tool > Profile > Never) and Fail-Closed receipts (Layer 5).

use serde_json::{Value, json};

use crate::definitions::{
    ApprovalDecision, ApprovalEvaluationContext, ApprovalPolicy, ToolDefinition,
};

pub(crate) enum ApprovalOutcome {
    Allow,
    Deny {
        reason: String,
    },
    RequireApproval {
        summary: String,
        metadata: Option<Value>,
    },
}

pub(crate) async fn evaluate_tool_approval(
    tool_def: &ToolDefinition,
    prepared_args: &Value,
    ctx: ApprovalEvaluationContext,
    profile_policy: Option<&ApprovalPolicy>,
) -> ApprovalOutcome {
    let policy = tool_def.approval_policy.as_ref().or(profile_policy);
    match policy {
        None | Some(ApprovalPolicy::Never) => ApprovalOutcome::Allow,
        Some(ApprovalPolicy::Always) => ApprovalOutcome::RequireApproval {
            summary: format!("Approve call to tool '{}'", tool_def.name),
            metadata: None,
        },
        Some(ApprovalPolicy::Dynamic(func)) => match func(prepared_args.clone(), ctx).await {
            ApprovalDecision::Allow => ApprovalOutcome::Allow,
            ApprovalDecision::Deny { reason } => ApprovalOutcome::Deny {
                reason: reason
                    .unwrap_or_else(|| "Tool execution denied by approval policy.".to_owned()),
            },
            ApprovalDecision::RequireApproval { summary, metadata } => {
                ApprovalOutcome::RequireApproval {
                    summary: summary
                        .unwrap_or_else(|| format!("Approve call to tool '{}'", tool_def.name)),
                    metadata,
                }
            }
        },
    }
}

pub(crate) fn approval_denied_receipt(reason: Option<&str>) -> String {
    json!({
        "error": {
            "code": "approval-denied",
            "message": reason.unwrap_or("Tool execution was denied.")
        }
    })
    .to_string()
}

pub(crate) fn approval_timeout_receipt() -> String {
    json!({
        "error": {
            "code": "approval-timed-out",
            "message": "Tool approval request timed out and was denied (fail-closed)."
        }
    })
    .to_string()
}
