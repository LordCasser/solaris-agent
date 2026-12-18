package interaction

import (
	"cmp"
	"strings"

	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/tools"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

// AskUserToolName is the canonical reserved name of the built-in HITL `ask_user` tool.
const AskUserToolName = tools.AskUserToolName

// AskUserOption represents one structured choice offered by `ask_user`.
type AskUserOption struct {
	ID          string `json:"id"`
	Label       string `json:"label"`
	Description string `json:"description,omitempty"`
}

// AskUserArguments is the validated argument payload for the built-in `ask_user` tool.
type AskUserArguments struct {
	Question       string          `json:"question"`
	Options        []AskUserOption `json:"options,omitempty"`
	MultiSelect    *bool           `json:"multiSelect,omitempty"`
	AllowFreeText  *bool           `json:"allowFreeText,omitempty"`
	Context        string          `json:"context,omitempty"`
	TimeoutMS      *uint64         `json:"timeoutMs,omitempty"`
	ResponseSchema map[string]any  `json:"responseSchema,omitempty"`
}

// ToPayload materializes validated AskUserArguments into the persistent `interaction:<id>.payload` map.
func (a *AskUserArguments) ToPayload() map[string]any {
	if a == nil {
		return map[string]any{}
	}
	out := map[string]any{
		"question": a.Question,
	}
	if len(a.Options) > 0 {
		opts := make([]any, len(a.Options))
		for i, o := range a.Options {
			entry := map[string]any{
				"id":    o.ID,
				"label": o.Label,
			}
			if o.Description != "" {
				entry["description"] = o.Description
			}
			opts[i] = entry
		}
		out["options"] = opts
	}
	if a.MultiSelect != nil {
		out["multiSelect"] = *a.MultiSelect
	}
	if a.AllowFreeText != nil {
		out["allowFreeText"] = *a.AllowFreeText
	}
	if a.Context != "" {
		out["context"] = a.Context
	}
	if a.ResponseSchema != nil {
		out["responseSchema"] = util.DeepCloneJSON(a.ResponseSchema)
	}
	return out
}

// ParseAskUserArguments validates raw `ask_user` tool arguments, accepting string or
// `{ id, label, description? }` option entries plus optional `multiSelect`, `allowFreeText`,
// `context`, `timeoutMs`, and `responseSchema`. Returns `400 invalid-arguments` on violation.
func ParseAskUserArguments(args map[string]any) (*AskUserArguments, error) {
	if args == nil {
		return nil, errors.NewService("invalid-arguments", 400, "ask_user arguments must be an object", nil)
	}

	rawQ, ok := args["question"].(string)
	if !ok {
		return nil, errors.NewService("invalid-arguments", 400, "question must be a non-empty string", map[string]any{"field": "question"})
	}
	question := strings.TrimSpace(rawQ)
	if question == "" {
		return nil, errors.NewService("invalid-arguments", 400, "question must be a non-empty string", map[string]any{"field": "question"})
	}

	out := &AskUserArguments{
		Question: question,
	}

	if rawOpts, exists := args["options"]; exists && rawOpts != nil {
		parsedOpts, err := parseAskUserOptions(rawOpts)
		if err != nil {
			return nil, err
		}
		out.Options = parsedOpts
	}

	if rawMS, exists := args["multiSelect"]; exists && rawMS != nil {
		b, ok := rawMS.(bool)
		if !ok {
			return nil, errors.NewService("invalid-arguments", 400, "multiSelect must be a boolean", map[string]any{"field": "multiSelect"})
		}
		out.MultiSelect = &b
	}

	if rawFT, exists := args["allowFreeText"]; exists && rawFT != nil {
		b, ok := rawFT.(bool)
		if !ok {
			return nil, errors.NewService("invalid-arguments", 400, "allowFreeText must be a boolean", map[string]any{"field": "allowFreeText"})
		}
		out.AllowFreeText = &b
	}

	if rawCtx, exists := args["context"]; exists && rawCtx != nil {
		s, ok := rawCtx.(string)
		if !ok {
			return nil, errors.NewService("invalid-arguments", 400, "context must be a string", map[string]any{"field": "context"})
		}
		out.Context = s
	}

	if rawTMS, exists := args["timeoutMs"]; exists && rawTMS != nil {
		tms, valid := util.ParseSafeNonNegInt(rawTMS)
		if !valid || tms < 1 {
			return nil, errors.NewService("invalid-arguments", 400, "timeoutMs must be a positive safe integer", map[string]any{"field": "timeoutMs"})
		}
		out.TimeoutMS = &tms
	}

	if rawSchema, exists := args["responseSchema"]; exists && rawSchema != nil {
		schemaObj, ok := rawSchema.(map[string]any)
		if !ok || schemaObj == nil {
			return nil, errors.NewService("invalid-arguments", 400, "responseSchema must be a JSON object", map[string]any{"field": "responseSchema"})
		}
		if err := tools.ValidateSchemaDefinition(schemaObj); err != nil {
			return nil, errors.NewService("invalid-arguments", 400, "responseSchema must be a valid JSON Schema", map[string]any{"field": "responseSchema"}).WithCause(err)
		}
		cloned, _ := util.DeepCloneJSON(schemaObj).(map[string]any)
		out.ResponseSchema = cloned
	}

	return out, nil
}

func parseAskUserOptions(raw any) ([]AskUserOption, error) {
	seen := make(map[string]struct{})
	addOpt := func(out *[]AskUserOption, opt AskUserOption) error {
		if opt.ID == "" || opt.Label == "" {
			return errors.NewService("invalid-arguments", 400, "option id and label must be non-empty strings", map[string]any{"field": "options"})
		}
		if _, dup := seen[opt.ID]; dup {
			return errors.NewService("invalid-arguments", 400, "duplicate option id", map[string]any{
				"field":    "options",
				"optionId": opt.ID,
			})
		}
		seen[opt.ID] = struct{}{}
		*out = append(*out, opt)
		return nil
	}

	var out []AskUserOption
	switch list := raw.(type) {
	case []string:
		if len(list) == 0 {
			return nil, errors.NewService("invalid-arguments", 400, "options must not be empty", map[string]any{"field": "options"})
		}
		out = make([]AskUserOption, 0, len(list))
		for _, s := range list {
			if strings.TrimSpace(s) == "" {
				return nil, errors.NewService("invalid-arguments", 400, "option string must be non-empty", map[string]any{"field": "options"})
			}
			if err := addOpt(&out, AskUserOption{ID: s, Label: s}); err != nil {
				return nil, err
			}
		}
		return out, nil

	case []AskUserOption:
		if len(list) == 0 {
			return nil, errors.NewService("invalid-arguments", 400, "options must not be empty", map[string]any{"field": "options"})
		}
		out = make([]AskUserOption, 0, len(list))
		for _, o := range list {
			if err := addOpt(&out, o); err != nil {
				return nil, err
			}
		}
		return out, nil

	case []any:
		if len(list) == 0 {
			return nil, errors.NewService("invalid-arguments", 400, "options must not be empty", map[string]any{"field": "options"})
		}
		out = make([]AskUserOption, 0, len(list))
		for _, item := range list {
			switch x := item.(type) {
			case string:
				if strings.TrimSpace(x) == "" {
					return nil, errors.NewService("invalid-arguments", 400, "option string must be non-empty", map[string]any{"field": "options"})
				}
				if err := addOpt(&out, AskUserOption{ID: x, Label: x}); err != nil {
					return nil, err
				}
			case map[string]any:
				id, okID := x["id"].(string)
				label, okLabel := x["label"].(string)
				if !okID || !okLabel || id == "" || label == "" {
					return nil, errors.NewService("invalid-arguments", 400, "option object requires non-empty id and label", map[string]any{"field": "options"})
				}
				var desc string
				if rawDesc, exists := x["description"]; exists && rawDesc != nil {
					d, ok := rawDesc.(string)
					if !ok {
						return nil, errors.NewService("invalid-arguments", 400, "option description must be a string", map[string]any{"field": "options"})
					}
					desc = d
				}
				if err := addOpt(&out, AskUserOption{ID: id, Label: label, Description: desc}); err != nil {
					return nil, err
				}
			case AskUserOption:
				if err := addOpt(&out, x); err != nil {
					return nil, err
				}
			default:
				return nil, errors.NewService("invalid-arguments", 400, "invalid option entry", map[string]any{"field": "options"})
			}
		}
		return out, nil

	default:
		return nil, errors.NewService("invalid-arguments", 400, "options must be an array", map[string]any{"field": "options"})
	}
}

// AskUserOutcome captures the formatted tool receipt, error flag, call status, and evidence/error
// structure produced from a settled `ask_user` interaction record.
type AskUserOutcome struct {
	Content  string
	IsError  bool
	Status   string
	Value    map[string]any
	ErrorObj map[string]any
}

// AskUserTimeoutReceipt constructs the graceful non-error timeout receipt used when
// `onAskTimeout == "return_timeout_notice"` (default), allowing the model to proceed safely.
func AskUserTimeoutReceipt() AskUserOutcome {
	payload := map[string]any{
		"status": "timed_out",
		"notice": "The user did not respond before the ask_user timeout expired. Proceed using conservative reasonable defaults or summarize any remaining open items clearly.",
	}
	raw, _ := util.MarshalNoEscape(payload)
	return AskUserOutcome{
		Content: string(raw),
		IsError: false,
		Status:  "succeeded",
		Value:   payload,
	}
}

// AskUserFailTimeoutReceipt constructs the bounded error receipt used when
// `onAskTimeout == "fail_tool"`.
func AskUserFailTimeoutReceipt() AskUserOutcome {
	const msg = "The user did not respond before ask_user timed out."
	bounded := tools.BoundedErrorReceiptAndRecord("ask-user-timed-out", msg, nil, 0)
	return AskUserOutcome{
		Content:  bounded.Content,
		IsError:  true,
		Status:   "failed",
		ErrorObj: bounded.Error,
	}
}

// FormatAskUserOutcome formats a settled `ask_user` InteractionRecord into its structured tool
// receipt according to onTimeout (falling back to rec.TimeoutBehavior, then return_timeout_notice).
//
// Returns:
//   - `resolved`: structured JSON answer (`IsError: false`, `err == nil`).
//   - `expired` + `return_timeout_notice`: graceful timeout notice (`IsError: false`, `err == nil`).
//   - `expired` + `fail_tool`: fail-tool error receipt + `408 ask-user-timed-out` ServiceError.
//   - `cancelled`: cancelled error receipt + `499 cancelled` ServiceError.
func FormatAskUserOutcome(
	rec *records.InteractionRecord,
	onTimeout records.InteractionTimeoutBehavior,
) (AskUserOutcome, error) {
	if rec == nil {
		return AskUserOutcome{}, errors.NewService("invalid-arguments", 400, "nil interaction record", nil)
	}

	switch rec.Status {
	case records.InteractionStatusResolved:
		payload := map[string]any{
			"status":        "answered",
			"interactionId": rec.InteractionID,
		}
		for k, v := range rec.Resolution {
			if k == "status" || k == "interactionId" {
				continue
			}
			payload[k] = util.DeepCloneJSON(v)
		}
		raw, err := util.MarshalNoEscape(payload)
		if err != nil {
			return AskUserOutcome{}, err
		}
		return AskUserOutcome{
			Content: string(raw),
			IsError: false,
			Status:  "succeeded",
			Value:   payload,
		}, nil

	case records.InteractionStatusExpired:
		behavior := cmp.Or(onTimeout, rec.TimeoutBehavior, records.InteractionTimeoutReturnNotice)
		if behavior == records.InteractionTimeoutFailTool {
			out := AskUserFailTimeoutReceipt()
			return out, errors.NewService(
				"ask-user-timed-out",
				408,
				"The user did not respond before ask_user timed out.",
				map[string]any{"interactionId": rec.InteractionID},
			)
		}
		return AskUserTimeoutReceipt(), nil

	case records.InteractionStatusCancelled:
		msg := "ask_user interaction was cancelled."
		if rec.CancelReason != "" {
			msg = "ask_user interaction was cancelled (" + rec.CancelReason + ")."
		}
		bounded := tools.BoundedErrorReceiptAndRecord("cancelled", msg, nil, 0)
		return AskUserOutcome{
				Content:  bounded.Content,
				IsError:  true,
				Status:   "failed",
				ErrorObj: bounded.Error,
			}, errors.NewService(
				"cancelled",
				499,
				msg,
				map[string]any{"interactionId": rec.InteractionID},
			)

	default:
		return AskUserOutcome{}, errors.NewService(
			"invalid-state",
			409,
			"ask_user interaction is still pending",
			map[string]any{"interactionId": rec.InteractionID, "status": string(rec.Status)},
		)
	}
}
