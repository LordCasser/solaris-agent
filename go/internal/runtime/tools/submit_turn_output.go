package tools

import (
	"cmp"
	"context"
	stderrors "errors"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/LordCasser/solaris-agent/go/v2/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

// SubmitTurnOutputToolName is the canonical reserved name of the Layer 1 completion-gate tool.
const SubmitTurnOutputToolName = "submit_turn_output"

// BuildSubmitTurnOutputTool builds the dynamic `submit_turn_output` built-in tool definition
// carrying a deep clone of outputSchema (defaulting to `{"type":"object"}` when nil).
func BuildSubmitTurnOutputTool(outputSchema map[string]any) *definitions.ToolDefinition {
	params := map[string]any{"type": "object"}
	if outputSchema != nil {
		if cloned, ok := util.DeepCloneJSON(outputSchema).(map[string]any); ok && cloned != nil {
			params = cloned
		}
	}
	return &definitions.ToolDefinition{
		Name: SubmitTurnOutputToolName,
		Description: "Submit the final structured turn output matching the declared output schema. " +
			"Must be called alone in its own tool batch.",
		Parameters: params,
		Execute: func(ctx context.Context, args any, toolCtx definitions.ToolContext) (any, error) {
			return nil, errors.NewService("internal-error", 500, "", nil)
		},
		System:     "submit-output",
		Kind:       "system",
		Group:      "system",
		Delivery:   definitions.ToolDeliveryEager,
		Idempotent: true,
		Replay:     "safe",
	}
}

// ValidateSubmitTurnOutput validates structured turn output args against profile.Completion.OutputSchema
// via the cached jsonschema/v6 validator, returning an isolated JSON-persistable snapshot (preserving
// json.Number fidelity) or a 400 ServiceError (`invalid-tool` when submit_turn_output is not enabled,
// `invalid-output` on schema violation or non-persistable values).
func ValidateSubmitTurnOutput(profile *definitions.ProfileDefinition, args map[string]any) (any, error) {
	if profile == nil ||
		(profile.Completion.Mode != definitions.CompletionModeStrict &&
			profile.Completion.Mode != definitions.CompletionModeCollaborative) ||
		profile.Completion.OutputSchema == nil {
		return nil, errors.NewService("invalid-tool", 400, "submit_turn_output is not enabled on this profile.", nil)
	}
	if args == nil {
		return nil, errors.NewService("invalid-output", 400, "$: expected object", map[string]any{"field": "$"})
	}
	if err := ValidateAgainstSchema(profile.Completion.OutputSchema, args); err != nil {
		var details map[string]any
		if se, ok := errors.AsServiceError(err); ok && se.Details != nil {
			details = se.Details
		}
		return nil, errors.NewService("invalid-output", 400, err.Error(), details).WithCause(err)
	}
	canon, err := util.CanonicalJSONBytes(args)
	if err != nil {
		return nil, errors.NewService("invalid-output", 400, "submit_turn_output payload is not persistable JSON", nil).WithCause(err)
	}
	snapshot, err := util.DecodeStrictJSON(canon)
	if err != nil {
		return nil, errors.NewService("invalid-output", 400, "submit_turn_output payload is not valid JSON", nil).WithCause(err)
	}
	return snapshot, nil
}

// TurnOutputEvaluation captures the Layer 1 completion-gate evaluation result for submit_turn_output.
type TurnOutputEvaluation struct {
	Accepted       bool
	Output         any
	Code           string
	Feedback       string
	ReceiptContent string
}

// EvaluateTurnOutput parses rawArguments strictly (preserving json.Number), validates against
// profile.Completion.OutputSchema, and invokes optional profile.Completion.OutputValidate
// with optional timeoutMS. Host errors and timeouts are isolated into structured rejection
// receipts so the turn never deletes already-sampled assistant messages (preserving KV cache).
func EvaluateTurnOutput(
	ctx context.Context,
	profile *definitions.ProfileDefinition,
	rawArguments string,
	valCtx definitions.TurnValidationContext,
	timeoutMS *uint64,
) TurnOutputEvaluation {
	if profile == nil ||
		(profile.Completion.Mode != definitions.CompletionModeStrict &&
			profile.Completion.Mode != definitions.CompletionModeCollaborative) ||
		profile.Completion.OutputSchema == nil {
		msg := "submit_turn_output is not enabled on this profile."
		return TurnOutputEvaluation{
			Accepted:       false,
			Code:           "invalid-tool",
			Feedback:       msg,
			ReceiptContent: ErrorContent("invalid-tool", msg, nil),
		}
	}

	decoded, err := util.DecodeStrictJSON([]byte(rawArguments))
	if err != nil {
		msg := "submit_turn_output arguments must be valid JSON."
		return TurnOutputEvaluation{
			Accepted:       false,
			Code:           "invalid-arguments",
			Feedback:       msg,
			ReceiptContent: ErrorContent("invalid-arguments", msg, nil),
		}
	}

	if err := ValidateAgainstSchema(profile.Completion.OutputSchema, decoded); err != nil {
		msg := err.Error()
		var details map[string]any
		if se, ok := errors.AsServiceError(err); ok {
			details = se.Details
		}
		return TurnOutputEvaluation{
			Accepted:       false,
			Code:           "invalid-output",
			Feedback:       msg,
			ReceiptContent: ErrorContent("invalid-output", msg, details),
		}
	}

	if profile.Completion.OutputValidate == nil {
		return acceptedTurnOutput(decoded)
	}

	if ctx == nil {
		ctx = context.Background()
	}
	if ctx.Err() != nil {
		msg := "Output validation cancelled."
		return TurnOutputEvaluation{
			Accepted:       false,
			Code:           "cancelled",
			Feedback:       msg,
			ReceiptContent: ErrorContent("cancelled", msg, nil),
		}
	}

	valRunCtx := ctx
	var cancel context.CancelFunc
	if timeoutMS != nil && *timeoutMS > 0 {
		const maxDurationMS = uint64(math.MaxInt64 / int64(time.Millisecond))
		clampedMS := min(*timeoutMS, maxDurationMS)
		valRunCtx, cancel = context.WithTimeout(ctx, time.Duration(clampedMS)*time.Millisecond)
		defer cancel()
	}

	var (
		verdict definitions.ValidationVerdict
		valErr  error
	)
	func() {
		defer func() {
			if r := recover(); r != nil {
				valErr = errors.NewService("validation-callback-failed", 500, fmt.Sprintf("output validator panicked: %v", r), nil)
			}
		}()
		verdict, valErr = profile.Completion.OutputValidate(valRunCtx, util.DeepCloneJSON(decoded), valCtx)
	}()
	if ctx.Err() != nil {
		msg := "Output validation cancelled."
		return TurnOutputEvaluation{
			Accepted:       false,
			Code:           "cancelled",
			Feedback:       msg,
			ReceiptContent: ErrorContent("cancelled", msg, nil),
		}
	}
	if valErr != nil {
		if timeoutMS != nil && *timeoutMS > 0 && stderrors.Is(valRunCtx.Err(), context.DeadlineExceeded) {
			msg := "Output validator timed out."
			return TurnOutputEvaluation{
				Accepted:       false,
				Code:           "tool-timeout",
				Feedback:       msg,
				ReceiptContent: ErrorContent("tool-timeout", msg, nil),
			}
		}
		code := "validation-callback-failed"
		if se, ok := errors.AsServiceError(valErr); ok && se.Code != "" {
			code = se.Code
		}
		msg := cmp.Or(valErr.Error(), "Validation callback failed.")
		return TurnOutputEvaluation{
			Accepted:       false,
			Code:           code,
			Feedback:       msg,
			ReceiptContent: ErrorContent(code, msg, nil),
		}
	}

	if verdict.Accepted {
		finalOut := decoded
		if verdict.NormalizedOutput != nil {
			canon, err := util.CanonicalJSONBytes(verdict.NormalizedOutput)
			if err != nil {
				msg := "Normalized output is not persistable JSON."
				return TurnOutputEvaluation{
					Accepted:       false,
					Code:           "invalid-normalized-output",
					Feedback:       msg,
					ReceiptContent: ErrorContent("invalid-normalized-output", msg, nil),
				}
			}
			snap, err := util.DecodeStrictJSON(canon)
			if err != nil {
				msg := "Normalized output is not valid JSON."
				return TurnOutputEvaluation{
					Accepted:       false,
					Code:           "invalid-normalized-output",
					Feedback:       msg,
					ReceiptContent: ErrorContent("invalid-normalized-output", msg, nil),
				}
			}
			finalOut = snap
		}
		return acceptedTurnOutput(finalOut)
	}

	code := cmp.Or(verdict.Code, "invalid-output")
	feedback := strings.TrimSpace(verdict.Feedback)
	if feedback == "" {
		feedback = "Structured output failed host validation."
	}
	return TurnOutputEvaluation{
		Accepted:       false,
		Code:           code,
		Feedback:       feedback,
		ReceiptContent: ErrorContent(code, feedback, nil),
	}
}

func acceptedTurnOutput(output any) TurnOutputEvaluation {
	// Keep the tool receipt concise (`{"accepted":true}`, matching TS submitTurnOutput.ts:66,130)
	// so large accepted structured outputs never blow past MaxRecordBytes (1 MiB) when persisted
	// inside the paired tool message.
	return TurnOutputEvaluation{
		Accepted:       true,
		Output:         output,
		ReceiptContent: `{"accepted":true}`,
	}
}
