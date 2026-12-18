package interaction

import (
	"cmp"
	"context"
	"fmt"
	"strings"

	"github.com/LordCasser/solaris-agent/go/v2/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/tools"
	"github.com/LordCasser/solaris-agent/go/v2/internal/surface"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

// EvaluateToolApproval evaluates the effective approval policy (precedence: Tool > Profile > Never)
// prior to setting `dispatchStarted: true` on a domain tool call.
//
// Static policies (`""`, `"never"`, `"auto"` without dynamic fn) allow execution; `"always"`
// returns RequireApproval; `"dynamic"` invokes DynamicApprovalFn strictly lock-free with
// `surface.WithoutCommitLock(ctx)` and `defer recover()`, failing closed (`Deny`) on panic,
// callback error (non-cancellation), or invalid verdict.
func EvaluateToolApproval(
	ctx context.Context,
	profile *definitions.ProfileDefinition,
	tool *definitions.ToolDefinition,
	args any,
	evalCtx definitions.ApprovalEvaluationContext,
) (definitions.ApprovalDecision, error) {
	toolName := evalCtx.Name
	if tool != nil && tool.Name != "" {
		toolName = tool.Name
	}

	var policy definitions.ApprovalPolicy
	var dynFn definitions.DynamicApprovalFn

	switch {
	case tool != nil && (tool.ApprovalPolicy != "" || tool.DynamicApproval != nil):
		policy = tool.ApprovalPolicy
		dynFn = tool.DynamicApproval
		if policy == "" && dynFn != nil {
			policy = definitions.ApprovalPolicyDynamic
		}
	case profile != nil && profile.HumanInteraction != nil:
		policy = profile.HumanInteraction.ApprovalPolicy
		dynFn = profile.HumanInteraction.DynamicApproval
		if policy == "" && dynFn != nil {
			policy = definitions.ApprovalPolicyDynamic
		}
	}

	switch policy {
	case "", definitions.ApprovalPolicyNever:
		return definitions.ApprovalDecision{Status: definitions.ApprovalDecisionAllow}, nil

	case definitions.ApprovalPolicy("auto"):
		if dynFn == nil {
			return definitions.ApprovalDecision{Status: definitions.ApprovalDecisionAllow}, nil
		}
		return invokeDynamicApproval(ctx, dynFn, toolName, args, evalCtx)

	case definitions.ApprovalPolicyAlways:
		return definitions.ApprovalDecision{
			Status:  definitions.ApprovalDecisionRequireApproval,
			Summary: defaultApprovalSummary(toolName),
		}, nil

	case definitions.ApprovalPolicyDynamic:
		return invokeDynamicApproval(ctx, dynFn, toolName, args, evalCtx)

	default:
		return definitions.ApprovalDecision{
			Status: definitions.ApprovalDecisionDeny,
			Reason: fmt.Sprintf("Unrecognized approval policy %q (fail-closed).", string(policy)),
		}, nil
	}
}

func invokeDynamicApproval(
	ctx context.Context,
	fn definitions.DynamicApprovalFn,
	toolName string,
	args any,
	evalCtx definitions.ApprovalEvaluationContext,
) (decision definitions.ApprovalDecision, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return definitions.ApprovalDecision{}, ctxErr
	}
	if fn == nil {
		return definitions.ApprovalDecision{
			Status: definitions.ApprovalDecisionDeny,
			Reason: "Approval policy dynamic callback is nil (fail-closed).",
		}, nil
	}

	// Strip commit-lock marker and isolate mutable inputs before invoking host callback.
	cbCtx := surface.WithoutCommitLock(ctx)
	clonedArgs := util.DeepCloneJSON(args)
	evalCopy := evalCtx
	evalCopy.Name = cmp.Or(evalCopy.Name, toolName)
	if evalCtx.ParentConversationID != nil {
		p := *evalCtx.ParentConversationID
		evalCopy.ParentConversationID = &p
	}
	if evalCtx.ConversationMetadata != nil {
		if clonedMeta, ok := util.DeepCloneJSON(evalCtx.ConversationMetadata).(map[string]any); ok {
			evalCopy.ConversationMetadata = clonedMeta
		}
	}

	var rawDecision definitions.ApprovalDecision
	var cbErr error
	var panicked any

	func() {
		defer func() {
			if r := recover(); r != nil {
				panicked = r
			}
		}()
		rawDecision, cbErr = fn(cbCtx, clonedArgs, evalCopy)
	}()

	if panicked != nil {
		return definitions.ApprovalDecision{
			Status: definitions.ApprovalDecisionDeny,
			Reason: fmt.Sprintf("Approval policy evaluation panicked: %v", panicked),
		}, nil
	}
	if cbErr != nil {
		if ctx.Err() != nil {
			return definitions.ApprovalDecision{}, cbErr
		}
		return definitions.ApprovalDecision{
			Status: definitions.ApprovalDecisionDeny,
			Reason: fmt.Sprintf("Approval policy evaluation failed: %v", cbErr),
		}, nil
	}

	switch rawDecision.Status {
	case definitions.ApprovalDecisionAllow:
		return definitions.ApprovalDecision{Status: definitions.ApprovalDecisionAllow}, nil

	case definitions.ApprovalDecisionDeny:
		reason := strings.TrimSpace(rawDecision.Reason)
		if reason == "" {
			reason = "Tool execution denied by approval policy."
		}
		return definitions.ApprovalDecision{
			Status: definitions.ApprovalDecisionDeny,
			Reason: reason,
		}, nil

	case definitions.ApprovalDecisionRequireApproval:
		summary := strings.TrimSpace(rawDecision.Summary)
		if summary == "" {
			summary = defaultApprovalSummary(toolName)
		}
		var meta map[string]any
		if rawDecision.Metadata != nil {
			if cloned, ok := util.DeepCloneJSON(rawDecision.Metadata).(map[string]any); ok {
				meta = cloned
			}
		}
		return definitions.ApprovalDecision{
			Status:   definitions.ApprovalDecisionRequireApproval,
			Summary:  summary,
			Metadata: meta,
		}, nil

	default:
		return definitions.ApprovalDecision{
			Status: definitions.ApprovalDecisionDeny,
			Reason: "Approval policy returned an invalid verdict (fail-closed).",
		}, nil
	}
}

func defaultApprovalSummary(toolName string) string {
	if toolName == "" {
		return "Approve tool execution"
	}
	return fmt.Sprintf("Approve call to tool '%s'", toolName)
}

// ApprovalOutcome captures the settled disposition and bounded error receipt (when denied,
// expired, or cancelled) of a `tool_approval` interaction record.
type ApprovalOutcome struct {
	Approved bool
	Status   string
	Reason   string
	Content  string
	IsError  bool
	ErrorObj map[string]any
}

// ApprovalDeniedReceipt builds the bounded JSON tool receipt for a denied tool approval.
func ApprovalDeniedReceipt(reason string) string {
	msg := strings.TrimSpace(reason)
	if msg == "" {
		msg = "Tool execution was denied."
	}
	return tools.ErrorContent("approval-denied", msg, nil)
}

// ApprovalTimeoutReceipt builds the bounded JSON tool receipt for a fail-closed timed-out approval.
func ApprovalTimeoutReceipt() string {
	return tools.ErrorContent(
		"approval-timed-out",
		"Tool approval request timed out and was denied (fail-closed).",
		nil,
	)
}

// FormatApprovalOutcome translates a settled `tool_approval` InteractionRecord into its execution
// gate outcome:
//   - `resolved` (`approved: true`) -> Allowed (`Approved: true`, `err == nil`).
//   - `resolved` (`approved: false`) -> Denied receipt + `403 approval-denied` ServiceError.
//   - `expired` -> Fail-closed timeout receipt + `408 approval-timed-out` ServiceError.
//   - `cancelled` -> Cancelled receipt + `499 cancelled` ServiceError.
func FormatApprovalOutcome(rec *records.InteractionRecord) (ApprovalOutcome, error) {
	if rec == nil {
		return ApprovalOutcome{}, errors.NewService("invalid-arguments", 400, "nil interaction record", nil)
	}

	switch rec.Status {
	case records.InteractionStatusResolved:
		approved, _ := rec.Resolution["approved"].(bool)
		if approved {
			return ApprovalOutcome{
				Approved: true,
				Status:   "allowed",
			}, nil
		}
		reason, _ := rec.Resolution["reason"].(string)
		reason = strings.TrimSpace(reason)
		msg := cmp.Or(reason, "Tool execution was denied.")
		bounded := tools.BoundedErrorReceiptAndRecord("approval-denied", msg, nil, 0)
		details := map[string]any{"interactionId": rec.InteractionID}
		if reason != "" {
			details["reason"] = reason
		}
		return ApprovalOutcome{
				Approved: false,
				Status:   "denied",
				Reason:   reason,
				Content:  bounded.Content,
				IsError:  true,
				ErrorObj: bounded.Error,
			}, errors.NewService(
				"approval-denied",
				403,
				msg,
				details,
			)

	case records.InteractionStatusExpired:
		const msg = "Tool approval request timed out and was denied (fail-closed)."
		bounded := tools.BoundedErrorReceiptAndRecord("approval-timed-out", msg, nil, 0)
		return ApprovalOutcome{
				Approved: false,
				Status:   "expired",
				Content:  bounded.Content,
				IsError:  true,
				ErrorObj: bounded.Error,
			}, errors.NewService(
				"approval-timed-out",
				408,
				msg,
				map[string]any{"interactionId": rec.InteractionID},
			)

	case records.InteractionStatusCancelled:
		msg := "Tool approval was cancelled."
		if rec.CancelReason != "" {
			msg = "Tool approval was cancelled (" + rec.CancelReason + ")."
		}
		bounded := tools.BoundedErrorReceiptAndRecord("cancelled", msg, nil, 0)
		return ApprovalOutcome{
				Approved: false,
				Status:   "cancelled",
				Reason:   rec.CancelReason,
				Content:  bounded.Content,
				IsError:  true,
				ErrorObj: bounded.Error,
			}, errors.NewService(
				"cancelled",
				499,
				msg,
				map[string]any{"interactionId": rec.InteractionID},
			)

	default:
		return ApprovalOutcome{}, errors.NewService(
			"invalid-state",
			409,
			"tool_approval interaction is still pending",
			map[string]any{"interactionId": rec.InteractionID, "status": string(rec.Status)},
		)
	}
}
