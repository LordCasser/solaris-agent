package session

import (
	"cmp"
	"context"
	"encoding/json"
	"slices"
	"strings"
	"sync/atomic"

	"github.com/LordCasser/solaris-agent/go/v2/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/collaboration"
	rtcontext "github.com/LordCasser/solaris-agent/go/v2/internal/runtime/context"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/execution"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/host"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/tools"
	"github.com/LordCasser/solaris-agent/go/v2/internal/storage"
	"github.com/LordCasser/solaris-agent/go/v2/internal/surface"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

var allowedDirectiveOptionKeys = []string{
	"control",
	"requestId",
	"branchId",
	"behaviors",
	"reclaimQueuedInputs",
	"cancelRunningTools",
	"cascadeChildren",
	"discardUncommittedDraft",
}

// DirectiveBehavior represents one orthogonal behavior slot within a Directive.
// Use the typed constructors (`BehaviorMessage`, `BehaviorModel`, `BehaviorEffort`, etc.)
// or `ParseDirectiveBehavior` for canonical JSON decoding.
type DirectiveBehavior struct {
	Type              string                         `json:"type"`
	Content           *string                        `json:"content,omitempty"`
	Parts             []definitions.ContentPart      `json:"parts,omitempty"`
	Model             string                         `json:"model,omitempty"`
	Effort            definitions.Override[string]   `json:"effort,omitzero"`
	MaxOutputTokens   definitions.Override[uint64]   `json:"maxOutputTokens,omitzero"`
	Preset            definitions.Override[string]   `json:"preset,omitzero"`
	Instructions      definitions.Override[string]   `json:"instructions,omitzero"`
	Tools             definitions.Override[[]string] `json:"tools,omitzero"`
	AllowAskUser      *bool                          `json:"allowAskUser,omitempty"`
	Skills            []string                       `json:"skills,omitempty"`
	HasSkills         bool                           `json:"-"`
	TurnDurationMS    definitions.Override[uint64]   `json:"turnDurationMs,omitzero"`
	MaxSessionTokens  definitions.Override[uint64]   `json:"maxSessionTokens,omitzero"`
	rawPresentFields  map[string]struct{}
	invalidParseError error
}

// BehaviorMessage creates a text `message` DirectiveBehavior.
func BehaviorMessage(text string) DirectiveBehavior {
	t := text
	return DirectiveBehavior{
		Type:    "message",
		Content: &t,
	}
}

// BehaviorMessageParts creates a multimodal `message` DirectiveBehavior.
func BehaviorMessageParts(parts []definitions.ContentPart) DirectiveBehavior {
	cp := make([]definitions.ContentPart, len(parts))
	copy(cp, parts)
	return DirectiveBehavior{
		Type:  "message",
		Parts: cp,
	}
}

// BehaviorModel creates a `model` DirectiveBehavior.
func BehaviorModel(model string) DirectiveBehavior {
	return DirectiveBehavior{Type: "model", Model: model}
}

// BehaviorEffort creates an `effort` DirectiveBehavior (`definitions.Set("high")` or `definitions.Clear[string]()`).
func BehaviorEffort(effort definitions.Override[string]) DirectiveBehavior {
	return DirectiveBehavior{Type: "effort", Effort: effort}
}

// BehaviorMaxOutputTokens creates a `maxOutputTokens` DirectiveBehavior.
func BehaviorMaxOutputTokens(limit definitions.Override[uint64]) DirectiveBehavior {
	return DirectiveBehavior{Type: "maxOutputTokens", MaxOutputTokens: limit}
}

// BehaviorInstructionPreset creates an `instructions` preset DirectiveBehavior.
func BehaviorInstructionPreset(preset definitions.Override[string]) DirectiveBehavior {
	return DirectiveBehavior{Type: "instructions", Preset: preset}
}

// BehaviorInstructions creates a custom inline `instructions` DirectiveBehavior.
func BehaviorInstructions(instructions definitions.Override[string]) DirectiveBehavior {
	return DirectiveBehavior{Type: "instructions", Instructions: instructions}
}

// BehaviorSettlePolicy creates a `settlePolicy` preset DirectiveBehavior.
func BehaviorSettlePolicy(preset definitions.Override[string]) DirectiveBehavior {
	return DirectiveBehavior{Type: "settlePolicy", Preset: preset}
}

// BehaviorTools creates a `tools` DirectiveBehavior (`definitions.Set(list)` or `definitions.Clear[[]string]()`).
func BehaviorTools(toolList definitions.Override[[]string]) DirectiveBehavior {
	return DirectiveBehavior{Type: "tools", Tools: toolList}
}

// BehaviorAllowAskUser creates an `allowAskUser` DirectiveBehavior.
func BehaviorAllowAskUser(allow bool) DirectiveBehavior {
	v := allow
	return DirectiveBehavior{Type: "allowAskUser", AllowAskUser: &v}
}

// BehaviorSkills creates a `skills` DirectiveBehavior.
func BehaviorSkills(skills []string) DirectiveBehavior {
	return DirectiveBehavior{
		Type:      "skills",
		Skills:    slices.Clone(skills),
		HasSkills: true,
	}
}

// BehaviorTimeout creates a `timeout` (`turnDurationMs`) DirectiveBehavior.
func BehaviorTimeout(turnDurationMS definitions.Override[uint64]) DirectiveBehavior {
	return DirectiveBehavior{Type: "timeout", TurnDurationMS: turnDurationMS}
}

// BehaviorMaxSessionTokens creates a `sessionQuota` / `maxSessionTokens` DirectiveBehavior.
func BehaviorMaxSessionTokens(limit definitions.Override[uint64]) DirectiveBehavior {
	return DirectiveBehavior{Type: "sessionQuota", MaxSessionTokens: limit}
}

// ParseDirectiveBehavior strictly decodes a JSON map into a DirectiveBehavior.
func ParseDirectiveBehavior(raw map[string]any) (DirectiveBehavior, error) {
	if raw == nil {
		return DirectiveBehavior{}, errors.NewService("invalid-directive", 400, "", map[string]any{"reason": "invalid-behavior"})
	}
	btype, ok := raw["type"].(string)
	if !ok || btype == "" {
		return DirectiveBehavior{}, errors.NewService("invalid-directive", 400, "", map[string]any{"reason": "invalid-behavior"})
	}
	present := make(map[string]struct{}, len(raw))
	for k := range raw {
		present[k] = struct{}{}
	}
	b := DirectiveBehavior{
		Type:             btype,
		rawPresentFields: present,
	}

	switch btype {
	case "message":
		if err := util.OnlyKeys(raw, []string{"type", "content", "parts"}, "invalid-directive"); err != nil {
			return DirectiveBehavior{}, err
		}
		if rawParts, hasParts := raw["parts"]; hasParts {
			parts, err := parseContentPartsFromAny(rawParts)
			if err != nil {
				return DirectiveBehavior{}, err
			}
			b.Parts = parts
		}
		if rawContent, hasContent := raw["content"]; hasContent {
			switch v := rawContent.(type) {
			case string:
				s := v
				b.Content = &s
			case []any:
				parts, err := parseContentPartsFromAny(v)
				if err != nil {
					return DirectiveBehavior{}, err
				}
				b.Parts = parts
			default:
				return DirectiveBehavior{}, errors.NewService("invalid-directive", 400, "", map[string]any{"field": "content"})
			}
		}
	case "model":
		if err := util.OnlyKeys(raw, []string{"type", "model"}, "invalid-directive"); err != nil {
			return DirectiveBehavior{}, err
		}
		m, ok := raw["model"].(string)
		if !ok || len(m) == 0 {
			return DirectiveBehavior{}, errors.NewService("invalid-directive", 400, "", map[string]any{"field": "model"})
		}
		b.Model = m
	case "effort":
		if err := util.OnlyKeys(raw, []string{"type", "effort"}, "invalid-directive"); err != nil {
			return DirectiveBehavior{}, err
		}
		val, exists := raw["effort"]
		if !exists {
			return DirectiveBehavior{}, errors.NewService("invalid-directive", 400, "", map[string]any{"field": "effort"})
		}
		if val == nil {
			b.Effort = definitions.Clear[string]()
		} else if s, ok := val.(string); ok && len(s) > 0 {
			b.Effort = definitions.Set(s)
		} else {
			return DirectiveBehavior{}, errors.NewService("invalid-directive", 400, "", map[string]any{"field": "effort"})
		}
	case "maxOutputTokens":
		if err := util.OnlyKeys(raw, []string{"type", "maxOutputTokens"}, "invalid-directive"); err != nil {
			return DirectiveBehavior{}, err
		}
		val, exists := raw["maxOutputTokens"]
		if !exists {
			return DirectiveBehavior{}, errors.NewService("invalid-directive", 400, "", map[string]any{"field": "maxOutputTokens"})
		}
		if val == nil {
			b.MaxOutputTokens = definitions.Clear[uint64]()
		} else if n, ok := util.ParseSafeNonNegInt(val); ok && n >= 1 {
			b.MaxOutputTokens = definitions.Set(n)
		} else {
			return DirectiveBehavior{}, errors.NewService("invalid-directive", 400, "", map[string]any{"field": "maxOutputTokens"})
		}
	case "instructions":
		if err := util.OnlyKeys(raw, []string{"type", "preset", "instructions"}, "invalid-directive"); err != nil {
			return DirectiveBehavior{}, err
		}
		rawPreset, hasPreset := raw["preset"]
		rawInst, hasInst := raw["instructions"]
		if hasPreset && hasInst {
			return DirectiveBehavior{}, errors.NewService("invalid-directive", 400, "", map[string]any{"reason": "mutually-exclusive-instructions"})
		}
		if !hasPreset && !hasInst {
			return DirectiveBehavior{}, errors.NewService("invalid-directive", 400, "", map[string]any{"field": "instructions"})
		}
		if hasPreset {
			if rawPreset == nil {
				b.Preset = definitions.Clear[string]()
			} else if s, ok := rawPreset.(string); ok && strings.TrimSpace(s) != "" {
				b.Preset = definitions.Set(s)
			} else {
				return DirectiveBehavior{}, errors.NewService("invalid-directive", 400, "", map[string]any{"field": "preset"})
			}
		} else {
			if rawInst == nil {
				b.Instructions = definitions.Clear[string]()
			} else if s, ok := rawInst.(string); ok {
				b.Instructions = definitions.Set(s)
			} else {
				return DirectiveBehavior{}, errors.NewService("invalid-directive", 400, "", map[string]any{"field": "instructions"})
			}
		}
	case "settlePolicy":
		if err := util.OnlyKeys(raw, []string{"type", "preset"}, "invalid-directive"); err != nil {
			return DirectiveBehavior{}, err
		}
		val, exists := raw["preset"]
		if !exists {
			return DirectiveBehavior{}, errors.NewService("invalid-directive", 400, "", map[string]any{"field": "preset"})
		}
		if val == nil {
			b.Preset = definitions.Clear[string]()
		} else if s, ok := val.(string); ok && strings.TrimSpace(s) != "" {
			b.Preset = definitions.Set(s)
		} else {
			return DirectiveBehavior{}, errors.NewService("invalid-directive", 400, "", map[string]any{"field": "preset"})
		}
	case "tools":
		if err := util.OnlyKeys(raw, []string{"type", "tools"}, "invalid-directive"); err != nil {
			return DirectiveBehavior{}, err
		}
		val, exists := raw["tools"]
		if !exists {
			return DirectiveBehavior{}, errors.NewService("invalid-directive", 400, "", map[string]any{"field": "tools"})
		}
		if val == nil {
			b.Tools = definitions.Clear[[]string]()
		} else {
			list, ok := parseStrictStringArray(val)
			if !ok {
				return DirectiveBehavior{}, errors.NewService("invalid-directive", 400, "", map[string]any{"field": "tools"})
			}
			b.Tools = definitions.Set(list)
		}
	case "allowAskUser":
		if err := util.OnlyKeys(raw, []string{"type", "allowAskUser"}, "invalid-directive"); err != nil {
			return DirectiveBehavior{}, err
		}
		v, ok := raw["allowAskUser"].(bool)
		if !ok {
			return DirectiveBehavior{}, errors.NewService("invalid-directive", 400, "", map[string]any{"field": "allowAskUser"})
		}
		b.AllowAskUser = &v
	case "skills":
		if err := util.OnlyKeys(raw, []string{"type", "skills"}, "invalid-directive"); err != nil {
			return DirectiveBehavior{}, err
		}
		val, exists := raw["skills"]
		if !exists {
			return DirectiveBehavior{}, errors.NewService("invalid-directive", 400, "", map[string]any{"field": "skills"})
		}
		list, ok := parseStrictStringArray(val)
		if !ok {
			return DirectiveBehavior{}, errors.NewService("invalid-directive", 400, "", map[string]any{"field": "skills"})
		}
		b.Skills = list
		b.HasSkills = true
	case "timeout":
		if err := util.OnlyKeys(raw, []string{"type", "turnDurationMs"}, "invalid-directive"); err != nil {
			return DirectiveBehavior{}, err
		}
		val, exists := raw["turnDurationMs"]
		if !exists {
			return DirectiveBehavior{}, errors.NewService("invalid-directive", 400, "", map[string]any{"field": "turnDurationMs"})
		}
		if val == nil {
			b.TurnDurationMS = definitions.Clear[uint64]()
		} else if n, ok := util.ParseSafeNonNegInt(val); ok && n >= 1 {
			b.TurnDurationMS = definitions.Set(n)
		} else {
			return DirectiveBehavior{}, errors.NewService("invalid-directive", 400, "", map[string]any{"field": "turnDurationMs"})
		}
	case "sessionQuota", "maxSessionTokens":
		if err := util.OnlyKeys(raw, []string{"type", "maxSessionTokens"}, "invalid-directive"); err != nil {
			return DirectiveBehavior{}, err
		}
		val, exists := raw["maxSessionTokens"]
		if !exists {
			return DirectiveBehavior{}, errors.NewService("invalid-directive", 400, "", map[string]any{"field": "maxSessionTokens"})
		}
		if val == nil {
			b.MaxSessionTokens = definitions.Clear[uint64]()
		} else if n, ok := util.ParseSafeNonNegInt(val); ok && n >= 1 {
			b.MaxSessionTokens = definitions.Set(n)
		} else {
			return DirectiveBehavior{}, errors.NewService("invalid-directive", 400, "", map[string]any{"field": "maxSessionTokens"})
		}
	default:
		return DirectiveBehavior{}, errors.NewService("invalid-directive", 400, "", map[string]any{"type": btype})
	}
	return b, nil
}

// DirectiveOptions configures an orthogonal directive submission (`Session.Directive` / `ConversationHandle.Directive`).
// Strictly rejects unknown/legacy fields (including removed `closeConversation`) with `400 invalid-input`.
type DirectiveOptions struct {
	Control                 execution.DirectiveControl `json:"control,omitempty"`
	RequestID               string                     `json:"requestId,omitempty"`
	BranchID                string                     `json:"branchId,omitempty"`
	Behaviors               []DirectiveBehavior        `json:"behaviors,omitempty"`
	ReclaimQueuedInputs     *bool                      `json:"reclaimQueuedInputs,omitempty"`
	CancelRunningTools      *bool                      `json:"cancelRunningTools,omitempty"`
	CascadeChildren         *bool                      `json:"cascadeChildren,omitempty"`
	DiscardUncommittedDraft *bool                      `json:"discardUncommittedDraft,omitempty"`

	// ExtraFields captures any unknown/legacy keys passed programmatically or via JSON
	// (such as removed `closeConversation`), causing ValidateDirectiveOptions to fail with `400 invalid-input`.
	ExtraFields map[string]any `json:"-"`
}

// UnmarshalJSON strictly decodes DirectiveOptions, rejecting unknown/legacy keys (including
// removed `closeConversation`) with `*errors.ServiceError{Code: "invalid-input", Status: 400}`.
func (o *DirectiveOptions) UnmarshalJSON(data []byte) error {
	decoded, err := util.DecodeStrictJSON(data)
	if err != nil {
		return errors.NewService("invalid-input", 400, "", nil)
	}
	obj, ok := decoded.(map[string]any)
	if !ok || obj == nil {
		return errors.NewService("invalid-input", 400, "", nil)
	}
	parsed, err := ParseDirectiveOptions(obj)
	if err != nil {
		return err
	}
	*o = parsed
	return nil
}

// ParseDirectiveOptions strictly validates and decodes a raw JSON object into DirectiveOptions,
// rejecting any unknown/legacy key (including removed `closeConversation`) with `400 invalid-input`.
func ParseDirectiveOptions(raw map[string]any) (DirectiveOptions, error) {
	if raw == nil {
		return DirectiveOptions{}, errors.NewService("invalid-input", 400, "", nil)
	}
	if err := util.OnlyKeys(raw, allowedDirectiveOptionKeys, "invalid-input"); err != nil {
		return DirectiveOptions{}, err
	}
	var out DirectiveOptions
	if v, ok := raw["control"]; ok {
		s, ok := v.(string)
		if !ok {
			return DirectiveOptions{}, errors.NewService("invalid-input", 400, "", map[string]any{"field": "control"})
		}
		out.Control = execution.DirectiveControl(s)
	}
	if v, ok := raw["requestId"]; ok {
		s, ok := v.(string)
		if !ok {
			return DirectiveOptions{}, errors.NewService("invalid-request-id", 400, "", nil)
		}
		out.RequestID = s
	}
	if v, ok := raw["branchId"]; ok {
		s, ok := v.(string)
		if !ok || strings.TrimSpace(s) == "" {
			return DirectiveOptions{}, errors.NewService("invalid-input", 400, "", map[string]any{"field": "branchId"})
		}
		out.BranchID = s
	}
	if v, ok := raw["reclaimQueuedInputs"]; ok {
		b, ok := v.(bool)
		if !ok {
			return DirectiveOptions{}, errors.NewService("invalid-input", 400, "", map[string]any{"field": "reclaimQueuedInputs"})
		}
		out.ReclaimQueuedInputs = &b
	}
	if v, ok := raw["cancelRunningTools"]; ok {
		b, ok := v.(bool)
		if !ok {
			return DirectiveOptions{}, errors.NewService("invalid-input", 400, "", map[string]any{"field": "cancelRunningTools"})
		}
		out.CancelRunningTools = &b
	}
	if v, ok := raw["cascadeChildren"]; ok {
		b, ok := v.(bool)
		if !ok {
			return DirectiveOptions{}, errors.NewService("invalid-input", 400, "", map[string]any{"field": "cascadeChildren"})
		}
		out.CascadeChildren = &b
	}
	if v, ok := raw["discardUncommittedDraft"]; ok {
		b, ok := v.(bool)
		if !ok {
			return DirectiveOptions{}, errors.NewService("invalid-input", 400, "", map[string]any{"field": "discardUncommittedDraft"})
		}
		out.DiscardUncommittedDraft = &b
	}
	if v, ok := raw["behaviors"]; ok {
		arr, ok := v.([]any)
		if !ok {
			return DirectiveOptions{}, errors.NewService("invalid-directive", 400, "", map[string]any{"reason": "behaviors-must-be-array"})
		}
		behaviors := make([]DirectiveBehavior, 0, len(arr))
		for _, item := range arr {
			m, ok := item.(map[string]any)
			if !ok {
				return DirectiveOptions{}, errors.NewService("invalid-directive", 400, "", map[string]any{"reason": "invalid-behavior"})
			}
			b, err := ParseDirectiveBehavior(m)
			if err != nil {
				return DirectiveOptions{}, err
			}
			behaviors = append(behaviors, b)
		}
		out.Behaviors = behaviors
	}
	return out, nil
}

// ValidateDirectiveOptionsMap strictly checks a raw directive options map for unknown/legacy keys
// (rejecting removed `closeConversation` with `400 invalid-input`).
func ValidateDirectiveOptionsMap(raw map[string]any) error {
	if raw == nil {
		return nil
	}
	return util.OnlyKeys(raw, allowedDirectiveOptionKeys, "invalid-input")
}

// ValidateDirectiveOptions checks DirectiveOptions for unknown/legacy extra fields (such as
// removed `closeConversation`) and validates control + requestId syntax.
func ValidateDirectiveOptions(opts DirectiveOptions) error {
	if len(opts.ExtraFields) > 0 {
		return util.OnlyKeys(opts.ExtraFields, nil, "invalid-input")
	}
	if opts.RequestID != "" && !util.IsValidRequestID(opts.RequestID) {
		return errors.NewService("invalid-request-id", 400, "", map[string]any{"requestId": opts.RequestID})
	}
	ctrl := opts.Control
	if ctrl == "" {
		ctrl = execution.DirectiveFollowUp
	}
	if !ctrl.IsValid() {
		return errors.NewService("invalid-input", 400, "", map[string]any{"control": string(ctrl)})
	}
	return nil
}

// DirectiveResult is the durable receipt returned by `Session.Directive` and the 5 handle verbs.
type DirectiveResult struct {
	Control        execution.DirectiveControl `json:"control"`
	ConversationID string                     `json:"conversationId"`
	RequestID      string                     `json:"requestId"`
	BranchID       string                     `json:"branchId,omitempty"`
	CommitSeq      uint64                     `json:"commitSeq,omitzero"`
	TurnID         string                     `json:"turnId,omitempty"`
	Accepted       bool                       `json:"accepted"`
	Queued         bool                       `json:"queued,omitzero"`
	Lifecycle      string                     `json:"lifecycle,omitempty"`
	PauseReason    string                     `json:"pauseReason,omitempty"`
	Binding        map[string]any             `json:"binding,omitempty"`
	Replayed       bool                       `json:"replayed,omitzero"`
}

// ToMap converts DirectiveResult into its canonical JSON map representation.
func (r DirectiveResult) ToMap() map[string]any {
	out := map[string]any{
		"control":        string(r.Control),
		"conversationId": r.ConversationID,
		"requestId":      r.RequestID,
		"accepted":       r.Accepted,
	}
	if r.BranchID != "" {
		out["branchId"] = r.BranchID
	}
	if r.CommitSeq > 0 {
		out["commitSeq"] = r.CommitSeq
	}
	if r.TurnID != "" {
		out["turnId"] = r.TurnID
	}
	if r.Queued {
		out["queued"] = true
	}
	if r.Lifecycle != "" {
		out["lifecycle"] = r.Lifecycle
	}
	if r.PauseReason != "" {
		out["pauseReason"] = r.PauseReason
	}
	if r.Binding != nil {
		out["binding"] = cloneMap(r.Binding)
	}
	if r.Replayed {
		out["replayed"] = true
	}
	return out
}

type validatedControlFlags struct {
	control                 execution.DirectiveControl
	reclaimQueuedInputs     bool
	cancelRunningTools      bool
	discardUncommittedDraft bool
	cascadeChildren         bool
}

type validatedDirectivePart struct {
	isImage   bool
	text      string
	validated *tools.ValidatedImage
}

// ReducedDirective holds the Stage-1 pure commutative reduction of a Directive's behaviors,
// validated multimodal parts (not yet persisted to disk), and canonical commutative fingerprint.
type ReducedDirective struct {
	Control        execution.DirectiveControl
	Flags          validatedControlFlags
	Reduced        execution.ReducedBehaviorSet
	ValidatedParts []validatedDirectivePart
	Fingerprint    string
	PayloadHash    string
}

// ReduceBehaviorSet performs Stage-1 order-independent commutative slot reduction.
// Duplicate slots in the same Directive fail with `400 conflicting-behaviors { slot }`.
// Image parts are validated purely in memory without writing to disk.
func ReduceBehaviorSet(behaviors []DirectiveBehavior) (execution.ReducedBehaviorSet, []validatedDirectivePart, error) {
	var red execution.ReducedBehaviorSet
	if len(behaviors) == 0 {
		return red, nil, nil
	}

	seenSlots := make(map[string]struct{}, len(behaviors))
	var validatedParts []validatedDirectivePart

	for _, b := range behaviors {
		if b.invalidParseError != nil {
			return red, nil, b.invalidParseError
		}
		slot := b.Type
		if slot == "maxSessionTokens" {
			slot = "sessionQuota"
		}
		if slot == "" {
			return red, nil, errors.NewService("invalid-directive", 400, "", map[string]any{"reason": "invalid-behavior"})
		}
		if _, dup := seenSlots[slot]; dup {
			return red, nil, errors.NewService("conflicting-behaviors", 400, "", map[string]any{"slot": slot})
		}
		seenSlots[slot] = struct{}{}

		switch slot {
		case "message":
			if len(b.Parts) > 0 {
				var textBuf strings.Builder
				vParts := make([]validatedDirectivePart, 0, len(b.Parts))
				for _, p := range b.Parts {
					switch p.Type {
					case "text":
						if textBuf.Len() > 0 && p.Text != "" {
							textBuf.WriteByte('\n')
						}
						textBuf.WriteString(p.Text)
						vParts = append(vParts, validatedDirectivePart{isImage: false, text: p.Text})
					case "image":
						imgMap := map[string]any{
							"type":      "image",
							"mediaType": p.MediaType,
							"data":      p.Data,
						}
						vImg, err := tools.ValidateImagePartJSON(imgMap)
						if err != nil {
							return red, nil, err
						}
						vParts = append(vParts, validatedDirectivePart{isImage: true, validated: vImg})
					default:
						return red, nil, errors.NewService("invalid-input", 400, "", map[string]any{"field": "parts"})
					}
				}
				if len(vParts) == 0 {
					return red, nil, errors.NewService("invalid-input", 400, "", map[string]any{"field": "message"})
				}
				txt := textBuf.String()
				if b.Content != nil && *b.Content != "" && txt == "" {
					txt = *b.Content
				}
				red.Message = &txt
				validatedParts = vParts
			} else if b.Content != nil {
				if strings.TrimSpace(*b.Content) == "" {
					return red, nil, errors.NewService("invalid-input", 400, "", map[string]any{"field": "content"})
				}
				c := *b.Content
				red.Message = &c
			} else {
				return red, nil, errors.NewService("invalid-input", 400, "", map[string]any{"field": "message"})
			}

		case "model":
			if len(b.Model) == 0 {
				return red, nil, errors.NewService("invalid-input", 400, "", map[string]any{"field": "model"})
			}
			m := b.Model
			red.Model = &m

		case "effort":
			switch b.Effort.State() {
			case definitions.OverrideClear:
				red.Effort = definitions.Clear[string]()
			case definitions.OverrideSet:
				v, _ := b.Effort.Value()
				if len(v) == 0 {
					return red, nil, errors.NewService("invalid-input", 400, "", map[string]any{"field": "effort"})
				}
				red.Effort = definitions.Set(v)
			default:
				return red, nil, errors.NewService("invalid-directive", 400, "", map[string]any{"field": "effort"})
			}

		case "maxOutputTokens":
			switch b.MaxOutputTokens.State() {
			case definitions.OverrideClear:
				red.MaxOutputTokens = definitions.Clear[uint64]()
			case definitions.OverrideSet:
				v, _ := b.MaxOutputTokens.Value()
				if v < 1 || v > util.MaxSafeInt {
					return red, nil, errors.NewService("invalid-sampling", 400, "", map[string]any{"field": "maxOutputTokens"})
				}
				red.MaxOutputTokens = definitions.Set(v)
			default:
				return red, nil, errors.NewService("invalid-directive", 400, "", map[string]any{"field": "maxOutputTokens"})
			}

		case "instructions":
			hasPreset := b.Preset.State() != definitions.OverrideUnspecified
			hasInst := b.Instructions.State() != definitions.OverrideUnspecified
			if hasPreset && hasInst {
				return red, nil, errors.NewService("invalid-directive", 400, "", map[string]any{"reason": "mutually-exclusive-instructions"})
			}
			if !hasPreset && !hasInst {
				return red, nil, errors.NewService("invalid-directive", 400, "", map[string]any{"field": "instructions"})
			}
			if hasPreset {
				if v, ok := b.Preset.Value(); ok && strings.TrimSpace(v) == "" {
					return red, nil, errors.NewService("invalid-input", 400, "", map[string]any{"field": "preset"})
				}
				red.InstructionPreset = b.Preset
			} else {
				red.Instructions = b.Instructions
			}

		case "settlePolicy":
			switch b.Preset.State() {
			case definitions.OverrideClear:
				red.SettlePreset = definitions.Clear[string]()
			case definitions.OverrideSet:
				v, _ := b.Preset.Value()
				if strings.TrimSpace(v) == "" {
					return red, nil, errors.NewService("invalid-input", 400, "", map[string]any{"field": "preset"})
				}
				red.SettlePreset = definitions.Set(v)
			default:
				return red, nil, errors.NewService("invalid-directive", 400, "", map[string]any{"field": "settlePolicy"})
			}

		case "tools":
			switch b.Tools.State() {
			case definitions.OverrideClear:
				red.Tools = definitions.Clear[[]string]()
			case definitions.OverrideSet:
				list, _ := b.Tools.Value()
				dedup := make([]string, 0, len(list))
				seen := make(map[string]struct{}, len(list))
				for _, name := range list {
					if !util.IsValidToolName(name) || definitions.IsReservedToolName(name) {
						return red, nil, errors.NewService("tool-not-allowed", 400, "", map[string]any{"tool": name})
					}
					if _, dup := seen[name]; !dup {
						seen[name] = struct{}{}
						dedup = append(dedup, name)
					}
				}
				red.Tools = definitions.Set(dedup)
			default:
				return red, nil, errors.NewService("invalid-directive", 400, "", map[string]any{"field": "tools"})
			}

		case "allowAskUser":
			if b.AllowAskUser == nil {
				return red, nil, errors.NewService("invalid-directive", 400, "", map[string]any{"field": "allowAskUser"})
			}
			v := *b.AllowAskUser
			red.AllowAskUser = &v

		case "skills":
			if !b.HasSkills && b.Skills == nil {
				return red, nil, errors.NewService("invalid-directive", 400, "", map[string]any{"field": "skills"})
			}
			if len(b.Skills) > collaboration.MaxSpawnSkills {
				return red, nil, errors.NewService("invalid-input", 400, "", map[string]any{"field": "skills"})
			}
			dedup := make([]string, 0, len(b.Skills))
			seen := make(map[string]struct{}, len(b.Skills))
			for _, sid := range b.Skills {
				if !definitions.IsValidSkillID(sid) {
					return red, nil, errors.NewService("invalid-skill-id", 400, "", map[string]any{
						"slot":    "skills",
						"skillId": sid,
					})
				}
				if _, dup := seen[sid]; !dup {
					seen[sid] = struct{}{}
					dedup = append(dedup, sid)
				}
			}
			red.HasSkills = true
			red.Skills = dedup

		case "timeout":
			switch b.TurnDurationMS.State() {
			case definitions.OverrideClear:
				red.TurnDurationMS = definitions.Clear[uint64]()
			case definitions.OverrideSet:
				v, _ := b.TurnDurationMS.Value()
				if v < 1 || v > util.MaxSafeInt {
					return red, nil, errors.NewService("invalid-input", 400, "", map[string]any{"field": "turnDurationMs"})
				}
				red.TurnDurationMS = definitions.Set(v)
			default:
				return red, nil, errors.NewService("invalid-directive", 400, "", map[string]any{"field": "turnDurationMs"})
			}

		case "sessionQuota":
			switch b.MaxSessionTokens.State() {
			case definitions.OverrideClear:
				red.MaxSessionTokens = definitions.Clear[uint64]()
			case definitions.OverrideSet:
				v, _ := b.MaxSessionTokens.Value()
				if v < 1 || v > util.MaxSafeInt {
					return red, nil, errors.NewService("invalid-input", 400, "", map[string]any{"field": "maxSessionTokens"})
				}
				red.MaxSessionTokens = definitions.Set(v)
			default:
				return red, nil, errors.NewService("invalid-directive", 400, "", map[string]any{"field": "maxSessionTokens"})
			}

		default:
			return red, nil, errors.NewService("invalid-directive", 400, "", map[string]any{"type": slot})
		}
	}

	return red, validatedParts, nil
}

// ValidateDirectiveControl validates Stage-1 control/option constraints and returns normalized flags.
func ValidateDirectiveControl(opts DirectiveOptions, reduced execution.ReducedBehaviorSet) (validatedControlFlags, error) {
	if err := ValidateDirectiveOptions(opts); err != nil {
		return validatedControlFlags{}, err
	}
	ctrl := opts.Control
	if ctrl == "" {
		ctrl = execution.DirectiveFollowUp
	}

	flags := validatedControlFlags{control: ctrl}
	switch ctrl {
	case execution.DirectiveCancel:
		if len(opts.Behaviors) > 0 || !reduced.IsEmpty() {
			return validatedControlFlags{}, errors.NewService("invalid-directive", 400, "", map[string]any{
				"reason": "cancel-forbids-behaviors",
			})
		}
		if opts.CancelRunningTools != nil {
			return validatedControlFlags{}, errors.NewService("invalid-input", 400, "", map[string]any{
				"field": "cancelRunningTools",
			})
		}
		if opts.DiscardUncommittedDraft != nil {
			return validatedControlFlags{}, errors.NewService("invalid-input", 400, "", map[string]any{
				"field": "discardUncommittedDraft",
			})
		}
		flags.cascadeChildren = true
		if opts.CascadeChildren != nil {
			flags.cascadeChildren = *opts.CascadeChildren
		}
		flags.reclaimQueuedInputs = true
		if opts.ReclaimQueuedInputs != nil {
			flags.reclaimQueuedInputs = *opts.ReclaimQueuedInputs
		}

	case execution.DirectiveInterrupt:
		if opts.CascadeChildren != nil {
			return validatedControlFlags{}, errors.NewService("invalid-input", 400, "", map[string]any{
				"field": "cascadeChildren",
			})
		}
		if opts.ReclaimQueuedInputs != nil {
			flags.reclaimQueuedInputs = *opts.ReclaimQueuedInputs
		}
		if opts.CancelRunningTools != nil {
			flags.cancelRunningTools = *opts.CancelRunningTools
		}
		if opts.DiscardUncommittedDraft != nil {
			flags.discardUncommittedDraft = *opts.DiscardUncommittedDraft
		}

	case execution.DirectiveFollowUp, execution.DirectiveSteer:
		if len(opts.Behaviors) == 0 || reduced.IsEmpty() {
			return validatedControlFlags{}, errors.NewService("invalid-directive", 400, "", map[string]any{
				"reason": "empty-behaviors",
			})
		}
		if opts.ReclaimQueuedInputs != nil {
			return validatedControlFlags{}, errors.NewService("invalid-input", 400, "", map[string]any{
				"field": "reclaimQueuedInputs",
			})
		}
		if opts.CancelRunningTools != nil {
			return validatedControlFlags{}, errors.NewService("invalid-input", 400, "", map[string]any{
				"field": "cancelRunningTools",
			})
		}
		if opts.DiscardUncommittedDraft != nil {
			return validatedControlFlags{}, errors.NewService("invalid-input", 400, "", map[string]any{
				"field": "discardUncommittedDraft",
			})
		}
		if opts.CascadeChildren != nil {
			return validatedControlFlags{}, errors.NewService("invalid-input", 400, "", map[string]any{
				"field": "cascadeChildren",
			})
		}
	}
	return flags, nil
}

// computeDirectiveFingerprint builds a deterministic, order-independent SHA-256 fingerprint
// over the directive's reduced behavior slots, control, and effective control flags so identical
// directives with reordered `behaviors` produce identical fingerprints.
func computeDirectiveFingerprint(
	flags validatedControlFlags,
	reduced execution.ReducedBehaviorSet,
	validatedParts []validatedDirectivePart,
) (string, string) {
	slots := make(map[string]any)
	if reduced.Model != nil {
		slots["model"] = *reduced.Model
	}
	if reduced.Effort.State() == definitions.OverrideClear {
		slots["effort"] = nil
	} else if v, ok := reduced.Effort.Value(); ok {
		slots["effort"] = v
	}
	if reduced.MaxOutputTokens.State() == definitions.OverrideClear {
		slots["maxOutputTokens"] = nil
	} else if v, ok := reduced.MaxOutputTokens.Value(); ok {
		slots["maxOutputTokens"] = v
	}
	if reduced.InstructionPreset.State() == definitions.OverrideClear {
		slots["instructionPreset"] = nil
	} else if v, ok := reduced.InstructionPreset.Value(); ok {
		slots["instructionPreset"] = v
	}
	if reduced.Instructions.State() == definitions.OverrideClear {
		slots["instructions"] = nil
	} else if v, ok := reduced.Instructions.Value(); ok {
		slots["instructions"] = v
	}
	if reduced.SettlePreset.State() == definitions.OverrideClear {
		slots["settlePreset"] = nil
	} else if v, ok := reduced.SettlePreset.Value(); ok {
		slots["settlePreset"] = v
	}
	if reduced.Tools.State() == definitions.OverrideClear {
		slots["tools"] = nil
	} else if v, ok := reduced.Tools.Value(); ok {
		sorted := slices.Clone(v)
		slices.Sort(sorted)
		slots["tools"] = sorted
	}
	if reduced.AllowAskUser != nil {
		slots["allowAskUser"] = *reduced.AllowAskUser
	}
	if reduced.HasSkills {
		sorted := slices.Clone(reduced.Skills)
		slices.Sort(sorted)
		slots["skills"] = sorted
	}
	if reduced.TurnDurationMS.State() == definitions.OverrideClear {
		slots["turnDurationMs"] = nil
	} else if v, ok := reduced.TurnDurationMS.Value(); ok {
		slots["turnDurationMs"] = v
	}
	if reduced.MaxSessionTokens.State() == definitions.OverrideClear {
		slots["maxSessionTokens"] = nil
	} else if v, ok := reduced.MaxSessionTokens.Value(); ok {
		slots["maxSessionTokens"] = v
	}
	if reduced.HasMessage() {
		if len(validatedParts) > 0 {
			partSig := make([]map[string]any, 0, len(validatedParts))
			for _, vp := range validatedParts {
				if vp.isImage && vp.validated != nil {
					partSig = append(partSig, map[string]any{
						"type":      "image",
						"mediaType": vp.validated.MediaType,
						"digest":    vp.validated.SHA256,
					})
				} else {
					partSig = append(partSig, map[string]any{
						"type": "text",
						"text": vp.text,
					})
				}
			}
			slots["messageParts"] = partSig
		} else if reduced.Message != nil {
			slots["message"] = *reduced.Message
		}
	}

	payload := map[string]any{
		"control":                 string(flags.control),
		"slots":                   slots,
		"reclaimQueuedInputs":     flags.reclaimQueuedInputs,
		"cancelRunningTools":      flags.cancelRunningTools,
		"discardUncommittedDraft": flags.discardUncommittedDraft,
		"cascadeChildren":         flags.cascadeChildren,
	}
	raw, _ := util.CanonicalJSONBytes(payload)
	fp := util.SHA256Hex(raw)
	return fp, fp
}

func hasImageDirectiveInput(reduced execution.ReducedBehaviorSet, validatedParts []validatedDirectivePart) bool {
	for _, vp := range validatedParts {
		if vp.isImage {
			return true
		}
	}
	for _, mp := range reduced.MessageParts {
		if mp.Type == "image" {
			return true
		}
	}
	return false
}

// PreflightDirectiveBinding validates and projects reduced behaviors onto baseBinding against
// snap & profile using ResolveBaselineBeforeExplicitBehaviors(PhaseExecution).
func PreflightDirectiveBinding(
	st *host.SessionState,
	snap *surface.HostSurfaceSnapshot,
	profile *definitions.ProfileDefinition,
	cid string,
	convMap map[string]any,
	baseBinding map[string]any,
	reduced execution.ReducedBehaviorSet,
	hasImage bool,
) (map[string]any, *surface.BindingFallbackReason, error) {
	behaviors := reduced.ToBehaviors()
	resolvedBase, fbReason, err := surface.ResolveBaselineBeforeExplicitBehaviors(
		snap,
		st.BindingFallback,
		surface.PhaseExecution,
		st.SessionID,
		cid,
		profile,
		baseBinding,
		behaviors,
	)
	if err != nil {
		return nil, nil, err
	}

	effSurface := surface.SingleEffectiveSurface(snap)

	// Validate explicit model / effort / maxOutputTokens.
	projected := collaboration.ApplyBindingBehaviors(resolvedBase, behaviors, profile, snap.ProviderMap)
	targetModel := strField(projected, "model")
	if targetModel == "" {
		targetModel = profile.Models.Default
	}
	if reduced.Model != nil {
		if !surface.ProfileAllowsModel(profile, *reduced.Model) {
			allowedModels := []string{profile.Models.Default}
			if profile.Models.Allowed != nil {
				allowedModels = slices.Clone(profile.Models.Allowed)
			}
			return nil, nil, errors.NewService("model-not-allowed", 400, "", map[string]any{
				"profileId":     profile.ID,
				"model":         *reduced.Model,
				"allowedModels": allowedModels,
			})
		}
	}
	_, modelEntry, err := definitions.LookupCatalogModel(snap.ProviderMap, targetModel)
	if err != nil {
		return nil, nil, err
	}

	// Validate explicit effort against target model's supported reasoning efforts.
	if eff, ok := reduced.Effort.Value(); ok {
		supported := surface.EntryReasoningEfforts(modelEntry)
		if !slices.Contains(supported, eff) {
			return nil, nil, errors.NewService("effort-not-allowed", 400, "", map[string]any{
				"model":            targetModel,
				"effort":           eff,
				"supportedEfforts": supported,
			})
		}
	} else if eff := surface.BindingEffectiveEffort(projected); eff != nil {
		supported := surface.EntryReasoningEfforts(modelEntry)
		if !slices.Contains(supported, *eff) {
			return nil, nil, errors.NewService("effort-not-allowed", 400, "", map[string]any{
				"model":            targetModel,
				"effort":           *eff,
				"supportedEfforts": supported,
			})
		}
	}

	// Validate multimodal image input against the resolved target model's inputModalities (default ["text"]).
	if hasImage || hasImageDirectiveInput(reduced, nil) {
		supportedModalities := surface.EntryInputModalities(modelEntry)
		if !slices.Contains(supportedModalities, "image") {
			return nil, nil, errors.NewService("modality-not-supported", 400, "", map[string]any{
				"model":    targetModel,
				"modality": "image",
			})
		}
	}

	// Validate explicit maxOutputTokens against model entry cap.
	if mo, ok := reduced.MaxOutputTokens.Value(); ok {
		entryMax := rtcontext.EntryMaxOutputTokens(modelEntry)
		if mo < 1 || (entryMax > 0 && mo > entryMax) {
			return nil, nil, errors.NewService("invalid-sampling", 400, "", map[string]any{
				"field":           "maxOutputTokens",
				"maxOutputTokens": mo,
				"limit":           entryMax,
			})
		}
	}

	// Validate explicit instructionPreset against profile.
	if preset, ok := reduced.InstructionPreset.Value(); ok {
		if _, exists := profile.InstructionPresets[preset]; !exists {
			return nil, nil, errors.NewService("invalid-instruction-preset", 400, "", map[string]any{
				"profileId": profile.ID,
				"preset":    preset,
			})
		}
	}

	// Validate explicit settlePreset against profile.Completion.SettlePresets.
	if preset, ok := reduced.SettlePreset.Value(); ok {
		if _, exists := profile.Completion.SettlePresets[preset]; !exists {
			return nil, nil, errors.NewService("invalid-settle-preset", 400, "", map[string]any{
				"profileId": profile.ID,
				"preset":    preset,
			})
		}
	}

	// Validate explicit tools against conversation's static toolPool boundary.
	if toolList, ok := reduced.Tools.Value(); ok {
		convRec := conversationRecordFromMap(convMap)
		if convRec != nil {
			boundary := surface.ConversationPoolBoundaryTools(convRec, profile, effSurface)
			for _, t := range toolList {
				if _, allowed := boundary[t]; !allowed {
					details := map[string]any{"tool": t}
					if convRec.ToolPool.Mode != "" {
						details["poolMode"] = convRec.ToolPool.Mode
					}
					return nil, nil, errors.NewService("tool-outside-pool", 403, "", details)
				}
			}
		}
	}

	// Validate explicit allowAskUser against profile.HumanInteraction.AllowAskUser.
	if reduced.AllowAskUser != nil && *reduced.AllowAskUser {
		if profile.HumanInteraction == nil || !profile.HumanInteraction.AllowAskUser {
			return nil, nil, errors.NewService("invalid-directive", 400, "", map[string]any{
				"slot":      "allowAskUser",
				"profileId": profile.ID,
			})
		}
	}

	// Validate explicit skills against profile's allowed skills on snap.
	if reduced.HasSkills {
		allowed := surface.EffectiveAllowedSkillIDs(profile, snap.SkillMap)
		if _, err := surface.ValidateExplicitSkillIDs(reduced.Skills, snap.SkillMap, allowed); err != nil {
			return nil, nil, err
		}
	}

	return projected, fbReason, nil
}

// ==================== Singleflight Directive Deduplication ====================

type directiveInFlight struct {
	fingerprint string
	done        chan struct{}
	result      *DirectiveResult
	err         error
}

func (s *Session) acquireDirectiveSingleflight(cid, reqID, fp string) (entry *directiveInFlight, leader bool, err error) {
	if reqID == "" {
		return nil, true, nil
	}
	key := cid + "\x00" + reqID
	s.inFlightDirMu.Lock()
	if existing, ok := s.inFlightDirectives[key]; ok {
		s.inFlightDirMu.Unlock()
		if existing.fingerprint != fp {
			return nil, false, errors.NewService("request-id-conflict", 409, "", map[string]any{
				"requestId": reqID,
			})
		}
		return existing, false, nil
	}
	entry = &directiveInFlight{
		fingerprint: fp,
		done:        make(chan struct{}),
	}
	s.inFlightDirectives[key] = entry
	s.inFlightDirMu.Unlock()
	return entry, true, nil
}

func (s *Session) releaseDirectiveSingleflight(cid, reqID string, entry *directiveInFlight, res *DirectiveResult, err error) {
	if entry == nil || reqID == "" {
		return
	}
	key := cid + "\x00" + reqID
	entry.result = res
	entry.err = err
	s.inFlightDirMu.Lock()
	delete(s.inFlightDirectives, key)
	s.inFlightDirMu.Unlock()
	close(entry.done)
}

// ==================== Session.Directive & Convenience Verbs ====================

// Submit sends a `followUp` text message directive to conversationID (empty defaults to foreground).
func (s *Session) Submit(ctx context.Context, conversationID, text string, opts ...SubmitOptions) (*DirectiveResult, error) {
	var o SubmitOptions
	if len(opts) > 0 {
		o = opts[0]
	}
	behaviors := make([]DirectiveBehavior, 0, len(o.Behaviors)+1)
	behaviors = append(behaviors, o.Behaviors...)
	behaviors = append(behaviors, BehaviorMessage(text))
	return s.Directive(ctx, conversationID, DirectiveOptions{
		Control:   execution.DirectiveFollowUp,
		RequestID: o.RequestID,
		Behaviors: behaviors,
	})
}

// SubmitParts sends a multimodal `followUp` message directive to conversationID (empty defaults to foreground).
func (s *Session) SubmitParts(ctx context.Context, conversationID string, parts []definitions.ContentPart, opts ...SubmitOptions) (*DirectiveResult, error) {
	var o SubmitOptions
	if len(opts) > 0 {
		o = opts[0]
	}
	behaviors := make([]DirectiveBehavior, 0, len(o.Behaviors)+1)
	behaviors = append(behaviors, o.Behaviors...)
	behaviors = append(behaviors, BehaviorMessageParts(parts))
	return s.Directive(ctx, conversationID, DirectiveOptions{
		Control:   execution.DirectiveFollowUp,
		RequestID: o.RequestID,
		Behaviors: behaviors,
	})
}

// CancelConversation cancels active work on conversationID (empty defaults to foreground) without
// EVER closing persistent conversations.
func (s *Session) CancelConversation(ctx context.Context, conversationID string, opts ...CancelOptions) (*DirectiveResult, error) {
	var o CancelOptions
	if len(opts) > 0 {
		o = opts[0]
	}
	return s.Directive(ctx, conversationID, DirectiveOptions{
		Control:             execution.DirectiveCancel,
		RequestID:           o.RequestID,
		CascadeChildren:     o.CascadeChildren,
		ReclaimQueuedInputs: o.ReclaimQueuedInputs,
	})
}

// Directive executes the 3-stage orthogonal Directive control plane against conversationID
// (empty defaults to the current foreground conversation):
//   - Stage 1: strict option validation (rejecting removed `closeConversation` with `400 invalid-input`),
//     order-independent commutative slot reduction (`400 conflicting-behaviors`), and control constraint validation.
//   - Stage 2: singleflight `(cid, requestId)` dedup, durable `directive:<cid>:<reqId>` idempotency check,
//     compatibility & quota preflight, strict FIFO (`idle`) or priority (`active`) replay projection,
//     joint binding preflight (`ResolveBaselineBeforeExplicitBehaviors`), and off-lock multimodal image storage.
//   - Stage 3: atomic journal commit with `directive:<cid>:<reqId>` receipt and unlocked driver launch/signal.
func (s *Session) Directive(ctx context.Context, conversationID string, opts DirectiveOptions) (*DirectiveResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}

	// Stage 1: Pure option & behavior reduction (zero lock).
	reduced, validatedParts, err := ReduceBehaviorSet(opts.Behaviors)
	if err != nil {
		return nil, err
	}
	flags, err := ValidateDirectiveControl(opts, reduced)
	if err != nil {
		return nil, err
	}

	cid := conversationID
	if cid == "" {
		if err := s.core.WithState(ctx, func(st *host.SessionState) error {
			cid = s.core.ForegroundConversationIDLocked(st)
			return nil
		}); err != nil {
			return nil, err
		}
	}

	explicitReqID := opts.RequestID
	reqID := cmp.Or(explicitReqID, util.NewUUID())
	fp, payloadHash := computeDirectiveFingerprint(flags, reduced, validatedParts)

	// Stage 2a: Singleflight deduplication for explicit requestId.
	sfEntry, isLeader, sfErr := s.acquireDirectiveSingleflight(cid, explicitReqID, fp)
	if sfErr != nil {
		return nil, sfErr
	}
	if !isLeader {
		select {
		case <-sfEntry.done:
			if sfEntry.err != nil {
				return nil, sfEntry.err
			}
			cp := *sfEntry.result
			cp.Replayed = true
			if cp.Binding != nil {
				cp.Binding = cloneMap(cp.Binding)
			}
			return &cp, nil
		case <-ctx.Done():
			return nil, wrapWaitContextErr(ctx.Err())
		}
	}

	var (
		finalRes *DirectiveResult
		finalErr error
	)
	defer func() {
		s.releaseDirectiveSingleflight(cid, explicitReqID, sfEntry, finalRes, finalErr)
	}()

	// Universal `cancel` shortcut: permitted even on drifted/incompatible sessions!
	if flags.control == execution.DirectiveCancel {
		finalRes, finalErr = s.executeCancelDirective(ctx, cid, reqID, fp, opts.BranchID, flags)
		return finalRes, finalErr
	}

	hasImage := hasImageDirectiveInput(reduced, validatedParts)

	// Stage 2b: Preflight under short lock (idempotency -> compat -> quota -> binding & modality projection).
	var (
		replayedRes  *DirectiveResult
		artifactsDir string
	)
	err = s.core.WithState(ctx, func(st *host.SessionState) error {
		if r, ok, rErr := checkDirectiveReplayLocked(st, cid, explicitReqID, fp); rErr != nil {
			return rErr
		} else if ok {
			replayedRes = r
			return nil
		}
		if err := s.core.EnsureCompatibleLocked(st); err != nil {
			return err
		}
		if err := verifyDirectiveBranchLocked(st, opts.BranchID); err != nil {
			return err
		}
		conv := st.GetConversation(cid)
		if conv == nil {
			return errors.NewService("conversation-not-found", 404, "", map[string]any{"conversationId": cid})
		}
		if st.IsConvRecordClosedOrClosing(cid, conv) {
			return errors.NewService("conversation-closed", 409, "", map[string]any{"conversationId": cid})
		}
		profile, err := s.core.GetProfileLocked(st, strField(conv, "profileKey"))
		if err != nil {
			return err
		}
		if err := s.preflightDirectiveLocked(st, cid, conv, profile, flags, reduced, hasImage); err != nil {
			return err
		}
		artifactsDir = st.ArtifactsDir
		return nil
	})
	if err != nil {
		finalErr = err
		return nil, err
	}
	if replayedRes != nil {
		finalRes = replayedRes
		return replayedRes, nil
	}

	// Stage 2c: Off-lock multimodal image persistence strictly OUTSIDE SessionCore.mu.
	if len(validatedParts) > 0 {
		storedParts := make([]records.StoredMessagePart, 0, len(validatedParts))
		for _, vp := range validatedParts {
			if !vp.isImage {
				storedParts = append(storedParts, records.StoredMessagePart{
					Type: "text",
					Text: vp.text,
				})
				continue
			}
			sp, sErr := tools.StoreValidatedImage(artifactsDir, vp.validated)
			if sErr != nil {
				finalErr = sErr
				return nil, sErr
			}
			storedParts = append(storedParts, sp)
		}
		reduced.MessageParts = storedParts
	}

	// Stage 3: Atomic commit loop (awaits unwinding driver unlocked if lifecycle already settled).
	for {
		var (
			waitDrv    *execution.ConversationTurnDriver
			launch     func()
			result     *DirectiveResult
			removeRefs []string
		)

		err = s.core.WithState(ctx, func(st *host.SessionState) error {
			if r, ok, rErr := checkDirectiveReplayLocked(st, cid, explicitReqID, fp); rErr != nil {
				return rErr
			} else if ok {
				result = r
				return nil
			}
			if err := s.core.EnsureCompatibleLocked(st); err != nil {
				return err
			}
			if err := verifyDirectiveBranchLocked(st, opts.BranchID); err != nil {
				return err
			}
			conv := st.GetConversation(cid)
			if conv == nil {
				return errors.NewService("conversation-not-found", 404, "", map[string]any{"conversationId": cid})
			}
			if st.IsConvRecordClosedOrClosing(cid, conv) {
				return errors.NewService("conversation-closed", 409, "", map[string]any{"conversationId": cid})
			}

			lc := records.ConversationLifecycle(strField(conv, "lifecycle"))
			drv := s.DriverFor(cid)
			drvRunning := drv.IsRunning() || st.IsDriverActive(cid)

			// If conversation already committed `paused` or `idle` while its previous driver
			// goroutine is still finishing teardown, await driver exit unlocked and retry.
			if (lc == records.LifecyclePaused || lc == records.LifecycleIdle) && drvRunning {
				waitDrv = drv
				return nil
			}

			profile, err := s.core.GetProfileLocked(st, strField(conv, "profileKey"))
			if err != nil {
				return err
			}
			if err := s.preflightDirectiveLocked(st, cid, conv, profile, flags, reduced, hasImage); err != nil {
				return err
			}

			branchID, _ := resolveActiveBranchID(st.Journal)
			stamp := util.NowISO()
			behaviors := reduced.ToBehaviors()

			buildDirectiveReceipt := func(
				turnID string,
				queued bool,
				lifecycle string,
				pauseReason string,
				binding map[string]any,
			) storage.Change {
				rec := map[string]any{
					"conversationId": cid,
					"requestId":      reqID,
					"control":        string(flags.control),
					"fingerprint":    fp,
					"commitSeq":      st.Journal.Seq() + 1,
					"branchId":       branchID,
					"createdAt":      stamp,
				}
				if turnID != "" {
					rec["turnId"] = turnID
				}
				if queued {
					rec["queued"] = true
				}
				if lifecycle != "" {
					rec["lifecycle"] = lifecycle
				}
				if pauseReason != "" {
					rec["pauseReason"] = pauseReason
				}
				if binding != nil {
					rec["binding"] = cloneMap(binding)
				}
				return storage.Change{
					ID:    records.DirectiveKey(cid, reqID),
					Value: rec,
				}
			}

			// ==================== CASE 2: PAUSED ====================
			if lc == records.LifecyclePaused {
				res, lfn, rRefs, cErr := s.commitPausedDirectiveLocked(
					st, drv, cid, conv, profile, reqID, fp, payloadHash, branchID, stamp, flags, reduced, hasImage, behaviors, buildDirectiveReceipt,
				)
				if cErr != nil {
					return cErr
				}
				result = res
				launch = lfn
				removeRefs = rRefs
				return nil
			}

			// ==================== CASE 1: IDLE ====================
			if lc == records.LifecycleIdle {
				ws := st.Journal.WorkingSet()
				queued := collaboration.LoadQueuedPendingDirectives(ws, cid)

				// Empty interrupt on idle -> stays idle, optionally reclaims queued inputs, records receipt.
				if flags.control == execution.DirectiveInterrupt && reduced.IsEmpty() {
					var (
						changes     []storage.Change
						idleRecRefs []string
					)
					if flags.reclaimQueuedInputs {
						rChanges, rRefs := reclaimQueuedDirectivesLocked(ws, cid, stamp)
						changes = append(changes, rChanges...)
						idleRecRefs = append(idleRecRefs, rRefs...)
					}
					changes = append(changes, buildDirectiveReceipt(
						"",
						false,
						string(records.LifecycleIdle),
						"",
						mapField(conv, "activeBinding"),
					))
					batch, cErr := s.core.CommitWithTimelineLocked(st, changes, host.CommitOptions{})
					if cErr != nil {
						return cErr
					}
					if flags.reclaimQueuedInputs {
						drv.ClearPendingQueuesLocked()
						removeRefs = append(removeRefs, idleRecRefs...)
					}
					result = &DirectiveResult{
						Control:        flags.control,
						ConversationID: cid,
						RequestID:      reqID,
						BranchID:       branchID,
						CommitSeq:      batch.Seq,
						Accepted:       true,
						Lifecycle:      string(records.LifecycleIdle),
						Binding:        cloneMap(mapField(conv, "activeBinding")),
					}
					return nil
				}

				var (
					idleReclaimChanges []storage.Change
					idleReclaimRefs    []string
					baseBinding        map[string]any
				)
				if flags.control == execution.DirectiveInterrupt && flags.reclaimQueuedInputs {
					if len(queued) > 0 {
						rChanges, rRefs := reclaimQueuedDirectivesLocked(ws, cid, stamp)
						idleReclaimChanges = append(idleReclaimChanges, rChanges...)
						idleReclaimRefs = append(idleReclaimRefs, rRefs...)
					}
					baseBinding = mapField(conv, "activeBinding")
				} else {
					var projErr error
					baseBinding, projErr = projectQueuedBindingForIdleFIFO(st, st.Surface, cid, mapField(conv, "activeBinding"), profile)
					if projErr != nil {
						return projErr
					}
				}

				nextBinding, fbReason, pErr := PreflightDirectiveBinding(
					st, st.Surface, profile, cid, conv, baseBinding, reduced, hasImage,
				)
				if pErr != nil {
					return pErr
				}
				if fbReason != nil {
					st.EnsureMapsInitialized()
					st.PendingBindingFallbackReasons[cid] = string(*fbReason)
				}

				willQueue := len(queued) > 0
				admOpts := execution.DirectiveAdmissionOptions{
					RequestID:               reqID,
					Behaviors:               behaviors,
					Reduced:                 reduced,
					NextBinding:             nextBinding,
					NextMaxSessionTokens:    reduced.MaxSessionTokens,
					ReclaimQueuedInputs:     flags.reclaimQueuedInputs,
					CancelRunningTools:      flags.cancelRunningTools,
					DiscardUncommittedDraft: flags.discardUncommittedDraft,
					Fingerprint:             fp,
					PayloadHash:             payloadHash,
					BuildExtraChanges: func(updatedConv map[string]any, turnID string) []storage.Change {
						extras := make([]storage.Change, 0, len(idleReclaimChanges)+1)
						extras = append(extras, idleReclaimChanges...)
						extras = append(extras, buildDirectiveReceipt(
							turnID,
							willQueue,
							strField(updatedConv, "lifecycle"),
							strField(updatedConv, "pauseReason"),
							mapField(updatedConv, "activeBinding"),
						))
						return extras
					},
				}

				var admRes execution.DirectiveAdmissionResult
				switch flags.control {
				case execution.DirectiveSteer:
					admRes, err = drv.SubmitSteerLocked(st, admOpts)
				case execution.DirectiveInterrupt:
					admRes, err = drv.SubmitInterruptLocked(st, admOpts)
				default:
					admRes, err = drv.SubmitFollowUpLocked(st, admOpts)
				}
				if err != nil {
					if fbReason != nil {
						delete(st.PendingBindingFallbackReasons, cid)
					}
					return err
				}
				if flags.control == execution.DirectiveInterrupt && flags.reclaimQueuedInputs {
					drv.SyncPendingDirectivesFromWorkingSetLocked(st.Journal.WorkingSet())
					removeRefs = append(removeRefs, idleReclaimRefs...)
				}
				launch = admRes.Launch
				result = &DirectiveResult{
					Control:        flags.control,
					ConversationID: cid,
					RequestID:      reqID,
					BranchID:       branchID,
					CommitSeq:      st.Journal.Seq(),
					TurnID:         admRes.Outcome.TurnID,
					Accepted:       true,
					Queued:         admRes.Queued,
					Lifecycle:      string(admRes.Outcome.Lifecycle),
					PauseReason:    string(admRes.Outcome.PauseReason),
					Binding:        cloneMap(admRes.Outcome.ActiveBinding),
				}
				return nil
			}

			// ==================== CASE 3: ACTIVE ====================
			ws := st.Journal.WorkingSet()
			pinnedSnap := st.Surface
			if pinned := drv.ActivePinnedCore(); pinned != nil {
				pinnedSnap = pinned
			}
			pinnedProfile := profile
			if pp, ok := pinnedSnap.ProfileMap[strField(conv, "profileKey")]; ok && pp != nil {
				pinnedProfile = pp
			}
			var projectedBase map[string]any
			if flags.control == execution.DirectiveInterrupt && flags.reclaimQueuedInputs {
				projectedBase = mapField(conv, "activeBinding")
			} else {
				var projErr error
				projectedBase, projErr = projectQueuedBindingForActive(st, pinnedSnap, cid, mapField(conv, "activeBinding"), pinnedProfile, flags.control)
				if projErr != nil {
					return projErr
				}
			}
			var nextBinding map[string]any
			if !reduced.IsEmpty() {
				nb, _, pErr := PreflightDirectiveBinding(st, pinnedSnap, pinnedProfile, cid, conv, projectedBase, reduced, hasImage)
				if pErr != nil {
					return pErr
				}
				nextBinding = nb
			}

			var (
				activeReclaimChanges []storage.Change
				activeReclaimRefs    []string
			)
			if flags.control == execution.DirectiveInterrupt && flags.reclaimQueuedInputs {
				activeReclaimChanges, activeReclaimRefs = reclaimQueuedDirectivesLocked(ws, cid, stamp)
			}

			admOpts := execution.DirectiveAdmissionOptions{
				RequestID:               reqID,
				Behaviors:               behaviors,
				Reduced:                 reduced,
				NextBinding:             nextBinding,
				NextMaxSessionTokens:    reduced.MaxSessionTokens,
				ReclaimQueuedInputs:     flags.reclaimQueuedInputs,
				CancelRunningTools:      flags.cancelRunningTools,
				DiscardUncommittedDraft: flags.discardUncommittedDraft,
				Fingerprint:             fp,
				PayloadHash:             payloadHash,
				BuildExtraChanges: func(updatedConv map[string]any, turnID string) []storage.Change {
					extras := make([]storage.Change, 0, len(activeReclaimChanges)+1)
					extras = append(extras, activeReclaimChanges...)
					extras = append(extras, buildDirectiveReceipt(
						turnID,
						true,
						strField(updatedConv, "lifecycle"),
						strField(updatedConv, "pauseReason"),
						mapField(updatedConv, "activeBinding"),
					))
					return extras
				},
			}

			var admRes execution.DirectiveAdmissionResult
			switch flags.control {
			case execution.DirectiveSteer:
				admRes, err = drv.SubmitSteerLocked(st, admOpts)
			case execution.DirectiveInterrupt:
				admRes, err = drv.SubmitInterruptLocked(st, admOpts)
			default:
				admRes, err = drv.SubmitFollowUpLocked(st, admOpts)
			}
			if err != nil {
				return err
			}
			if flags.control == execution.DirectiveInterrupt && flags.reclaimQueuedInputs {
				drv.SyncPendingDirectivesFromWorkingSetLocked(st.Journal.WorkingSet())
				removeRefs = append(removeRefs, activeReclaimRefs...)
			}
			launch = admRes.Launch
			result = &DirectiveResult{
				Control:        flags.control,
				ConversationID: cid,
				RequestID:      reqID,
				BranchID:       branchID,
				CommitSeq:      st.Journal.Seq(),
				TurnID:         admRes.Outcome.TurnID,
				Accepted:       true,
				Queued:         admRes.Queued,
				Lifecycle:      string(admRes.Outcome.Lifecycle),
				PauseReason:    string(admRes.Outcome.PauseReason),
				Binding:        cloneMap(admRes.Outcome.ActiveBinding),
			}
			return nil
		})
		if err != nil {
			finalErr = err
			return nil, err
		}
		if waitDrv != nil {
			if wErr := waitDrv.WaitUntilStopped(ctx); wErr != nil {
				finalErr = wErr
				return nil, wErr
			}
			continue
		}
		if len(removeRefs) > 0 {
			s.waitGraph.RemoveDelegationEdges(removeRefs)
			s.waitGraph.Notify()
		}
		if launch != nil {
			launch()
		}
		s.OnIdleChange()
		finalRes = result
		return result, nil
	}
}

func (s *Session) preflightDirectiveLocked(
	st *host.SessionState,
	cid string,
	conv map[string]any,
	profile *definitions.ProfileDefinition,
	flags validatedControlFlags,
	reduced execution.ReducedBehaviorSet,
	hasImage bool,
) error {
	lc := records.ConversationLifecycle(strField(conv, "lifecycle"))
	ws := st.Journal.WorkingSet()

	// Check quota_paused gate for waking directives (taking into account any maxSessionTokens behavior).
	if lc == records.LifecyclePaused &&
		strField(conv, "pauseReason") == string(records.PauseReasonQuotaPaused) &&
		!(flags.control == execution.DirectiveInterrupt && reduced.IsEmpty()) {
		var effLimit *uint64
		switch reduced.MaxSessionTokens.State() {
		case definitions.OverrideClear:
			effLimit = nil
		case definitions.OverrideSet:
			v, _ := reduced.MaxSessionTokens.Value()
			effLimit = &v
		default:
			effLimit = st.EffectiveLimits(profile).MaxSessionTokens
		}
		if effLimit != nil {
			actual, err := st.Journal.ConfirmedSessionTokensLowerBound()
			if err != nil {
				return err
			}
			if actual >= *effLimit {
				return execution.SessionTokenQuotaError(actual, *effLimit)
			}
		}
	}

	// Check maxQueuedInputs when queuing a followUp onto an active conversation or non-empty queue.
	if flags.control == execution.DirectiveFollowUp {
		drv := s.DriverIfExists(cid)
		drvRunning := (drv != nil && drv.IsRunning()) || st.IsDriverActive(cid)
		queued := collaboration.LoadQueuedPendingDirectives(ws, cid)
		if lc == records.LifecycleActive || drvRunning || len(queued) > 0 {
			if maxQ := st.EffectiveLimits(profile).MaxQueuedInputs; maxQ != nil && len(queued) >= *maxQ {
				return errors.NewService("queue-full", 429, "", map[string]any{"limit": *maxQ})
			}
		}
	}

	if reduced.IsEmpty() {
		return nil
	}

	skipQueuedProjection := flags.control == execution.DirectiveInterrupt && flags.reclaimQueuedInputs

	// Project base binding according to lifecycle:
	// - idle: strict persisted FIFO replay over ALL queued pending-directives (skipped when reclaiming);
	// - active: interrupt > steer priority projection (skipped when reclaiming) + dual-surface validation (pinned + live);
	// - paused: direct base binding.
	if lc == records.LifecycleIdle {
		base := mapField(conv, "activeBinding")
		if !skipQueuedProjection {
			var projErr error
			base, projErr = projectQueuedBindingForIdleFIFO(st, st.Surface, cid, base, profile)
			if projErr != nil {
				return projErr
			}
		}
		_, _, err := PreflightDirectiveBinding(st, st.Surface, profile, cid, conv, base, reduced, hasImage)
		return err
	}
	if lc == records.LifecycleActive {
		pinnedSnap := st.Surface
		if d := s.DriverIfExists(cid); d != nil {
			if pinned := d.ActivePinnedCore(); pinned != nil {
				pinnedSnap = pinned
			}
		}
		pinnedProfile, ok := pinnedSnap.ProfileMap[strField(conv, "profileKey")]
		if !ok || pinnedProfile == nil {
			return errors.NewService("profile-not-found", 404, "", map[string]any{"profileId": strField(conv, "profileKey")})
		}
		basePinned := mapField(conv, "activeBinding")
		if !skipQueuedProjection {
			var projErr error
			basePinned, projErr = projectQueuedBindingForActive(st, pinnedSnap, cid, basePinned, pinnedProfile, flags.control)
			if projErr != nil {
				return projErr
			}
		}
		if _, _, err := PreflightDirectiveBinding(st, pinnedSnap, pinnedProfile, cid, conv, basePinned, reduced, hasImage); err != nil {
			return err
		}
		if pinnedSnap != st.Surface {
			baseLive := mapField(conv, "activeBinding")
			if !skipQueuedProjection {
				var projErr error
				baseLive, projErr = projectQueuedBindingForActive(st, st.Surface, cid, baseLive, profile, flags.control)
				if projErr != nil {
					return projErr
				}
			}
			if _, _, err := PreflightDirectiveBinding(st, st.Surface, profile, cid, conv, baseLive, reduced, hasImage); err != nil {
				return err
			}
		}
		return nil
	}

	_, _, err := PreflightDirectiveBinding(st, st.Surface, profile, cid, conv, mapField(conv, "activeBinding"), reduced, hasImage)
	return err
}

func (s *Session) commitPausedDirectiveLocked(
	st *host.SessionState,
	drv *execution.ConversationTurnDriver,
	cid string,
	conv map[string]any,
	profile *definitions.ProfileDefinition,
	reqID string,
	fp string,
	payloadHash string,
	branchID string,
	stamp string,
	flags validatedControlFlags,
	reduced execution.ReducedBehaviorSet,
	hasImage bool,
	behaviors []map[string]any,
	buildReceipt func(turnID string, queued bool, lifecycle string, pauseReason string, binding map[string]any) storage.Change,
) (*DirectiveResult, func(), []string, error) {
	ws := st.Journal.WorkingSet()

	// Subcase 2a: Empty `interrupt([])` on paused conversation -> stays paused!
	// If `pauseReason == "implementation-drift"`, transitions to `"user_interrupt"` and clears `pauseNote`.
	// If `cancelRunningTools`, cancels pending HITL and pairs unpaired tool calls.
	if flags.control == execution.DirectiveInterrupt && reduced.IsEmpty() {
		var (
			changes    []storage.Change
			removeRefs []string
		)
		upd := cloneMap(conv)
		cursor, _ := u64Field(upd, "messageCount")
		if flags.cancelRunningTools {
			hitlPlan, err := execution.PreparePausedUnpairedHitlForResumeLocked(st, cid, true, stamp)
			if err != nil {
				return nil, nil, nil, err
			}
			changes = append(changes, hitlPlan.Changes...)
			if hitlPlan.NextMsgCount > cursor {
				cursor = hitlPlan.NextMsgCount
			}
		}
		if flags.reclaimQueuedInputs {
			rChanges, rRefs := reclaimQueuedDirectivesLocked(ws, cid, stamp)
			changes = append(changes, rChanges...)
			removeRefs = append(removeRefs, rRefs...)
		}
		if strField(upd, "pauseReason") == string(records.PauseReasonImplementationDrift) {
			upd["pauseReason"] = string(records.PauseReasonUserInterrupt)
			delete(upd, "pauseNote")
		}
		upd["messageCount"] = cursor
		upd["updatedAt"] = stamp
		changes = append(changes, storage.Change{
			ID:    records.ConversationKey(cid),
			Value: upd,
		})
		changes = append(changes, buildReceipt(
			strField(upd, "activeTurnId"),
			false,
			string(records.LifecyclePaused),
			strField(upd, "pauseReason"),
			mapField(upd, "activeBinding"),
		))

		batch, err := s.core.CommitWithTimelineLocked(st, changes, host.CommitOptions{})
		if err != nil {
			return nil, nil, nil, err
		}
		if flags.reclaimQueuedInputs {
			drv.ClearPendingQueuesLocked()
		}
		return &DirectiveResult{
			Control:        flags.control,
			ConversationID: cid,
			RequestID:      reqID,
			BranchID:       branchID,
			CommitSeq:      batch.Seq,
			TurnID:         strField(upd, "activeTurnId"),
			Accepted:       true,
			Lifecycle:      string(records.LifecyclePaused),
			PauseReason:    strField(upd, "pauseReason"),
			Binding:        cloneMap(mapField(upd, "activeBinding")),
		}, nil, removeRefs, nil
	}

	// Subcase 2b: Waking directive on paused conversation -> atomically resume (`paused -> active`)!
	nextBinding, fbReason, err := PreflightDirectiveBinding(
		st, st.Surface, profile, cid, conv, mapField(conv, "activeBinding"), reduced, hasImage,
	)
	if err != nil {
		return nil, nil, nil, err
	}

	var removeRefs []string
	var extraPre []storage.Change
	if flags.control == execution.DirectiveInterrupt && flags.reclaimQueuedInputs {
		rChanges, rRefs := reclaimQueuedDirectivesLocked(ws, cid, stamp)
		extraPre = append(extraPre, rChanges...)
		removeRefs = append(removeRefs, rRefs...)
	}

	// Inspect paused HITL BEFORE deciding whether message can be appended directly or must be queued!
	cancelHitl := flags.control == execution.DirectiveInterrupt && flags.cancelRunningTools
	hitlPreview, err := execution.PreparePausedUnpairedHitlForResumeLocked(st, cid, cancelHitl, stamp)
	if err != nil {
		return nil, nil, nil, err
	}

	var fbStr string
	if fbReason != nil {
		fbStr = string(*fbReason)
	}

	// CRITICAL HITL SAFETY: If surviving unexpired HITL calls remain AND directive carries a message,
	// NEVER append `role: "user"` directly after unpaired `assistant(toolCalls)`!
	// Instead apply `nextBinding` and `NextMaxSessionTokens` atomically on the `paused -> active`
	// commit (with `SkipDirectMessage: true` so the resumed turn never re-pauses on stale quota)
	// and queue the directive as durable `pending-directive` (preserving `nextMaxSessionTokens`)
	// so BoundaryCommit / post-turn drain delivers the message cleanly after HITL receipts pair!
	if len(hitlPreview.SurvivingCalls) > 0 && reduced.HasMessage() {
		st.PendingDirectiveSeq++
		seq := st.PendingDirectiveSeq
		pdRec := map[string]any{
			"requestId":      reqID,
			"conversationId": cid,
			"control":        string(flags.control),
			"status":         string(records.PendingDirectiveQueued),
			"order":          seq,
			"sequence":       seq,
			"behaviors":      behaviors,
			"reduced": map[string]any{
				"behaviors":  behaviors,
				"hasMessage": true,
			},
			"nextBinding": nextBinding,
			"fingerprint": fp,
			"payloadHash": payloadHash,
			"createdAt":   stamp,
		}
		if reduced.MaxSessionTokens.State() == definitions.OverrideClear {
			pdRec["nextMaxSessionTokens"] = nil
		} else if v, ok := reduced.MaxSessionTokens.Value(); ok {
			pdRec["nextMaxSessionTokens"] = v
		}
		if flags.reclaimQueuedInputs {
			pdRec["reclaimQueuedInputs"] = true
		}
		if flags.cancelRunningTools {
			pdRec["cancelRunningTools"] = true
		}
		if flags.discardUncommittedDraft {
			pdRec["discardUncommittedDraft"] = true
		}

		resumeOpts := execution.ResumeOptions{
			RequestID:            reqID,
			Behaviors:            behaviors,
			Reduced:              reduced,
			NextBinding:          nextBinding,
			NextMaxSessionTokens: reduced.MaxSessionTokens,
			CancelRunningTools:   cancelHitl,
			SkipDirectMessage:    true,
			FallbackReason:       fbStr,
			Stamp:                stamp,
			BuildExtraChanges: func(updatedConv map[string]any, turnID string) []storage.Change {
				extras := make([]storage.Change, 0, len(extraPre)+2)
				extras = append(extras, extraPre...)
				extras = append(extras, storage.Change{
					ID:    records.PendingDirectiveKey(cid, reqID),
					Value: pdRec,
				})
				extras = append(extras, buildReceipt(
					turnID,
					true,
					string(records.LifecycleActive),
					"",
					mapField(updatedConv, "activeBinding"),
				))
				return extras
			},
		}
		outcome, rErr := drv.CommitPausedResumeLocked(st, resumeOpts)
		if rErr != nil {
			if fbReason != nil {
				delete(st.PendingBindingFallbackReasons, cid)
			}
			return nil, nil, nil, rErr
		}
		if flags.control == execution.DirectiveInterrupt && flags.reclaimQueuedInputs {
			drv.ClearPendingQueuesLocked()
		}
		item := execution.PendingDirectiveItem{
			RequestID:               reqID,
			Control:                 flags.control,
			Behaviors:               behaviors,
			Reduced:                 reduced,
			NextBinding:             cloneMap(nextBinding),
			NextMaxSessionTokens:    reduced.MaxSessionTokens,
			ReclaimQueuedInputs:     flags.reclaimQueuedInputs,
			CancelRunningTools:      flags.cancelRunningTools,
			DiscardUncommittedDraft: flags.discardUncommittedDraft,
		}
		switch flags.control {
		case execution.DirectiveInterrupt:
			drv.StageInterruptLocked(item)
		case execution.DirectiveSteer:
			drv.StageSteerLocked(item)
		default:
			drv.EnqueueConfigFollowUpLocked(item)
		}
		return &DirectiveResult{
			Control:        flags.control,
			ConversationID: cid,
			RequestID:      reqID,
			BranchID:       branchID,
			CommitSeq:      st.Journal.Seq(),
			TurnID:         outcome.TurnID,
			Accepted:       true,
			Queued:         true,
			Lifecycle:      string(outcome.Lifecycle),
			Binding:        cloneMap(mapField(st.GetConversation(cid), "activeBinding")),
		}, outcome.Launch, removeRefs, nil
	}

	resumeOpts := execution.ResumeOptions{
		RequestID:            reqID,
		Behaviors:            behaviors,
		Reduced:              reduced,
		NextBinding:          nextBinding,
		NextMaxSessionTokens: reduced.MaxSessionTokens,
		CancelRunningTools:   cancelHitl,
		FallbackReason:       fbStr,
		Stamp:                stamp,
		BuildExtraChanges: func(updatedConv map[string]any, turnID string) []storage.Change {
			extras := make([]storage.Change, 0, len(extraPre)+1)
			extras = append(extras, extraPre...)
			extras = append(extras, buildReceipt(
				turnID,
				false,
				string(records.LifecycleActive),
				"",
				mapField(updatedConv, "activeBinding"),
			))
			return extras
		},
	}
	outcome, rErr := drv.CommitPausedResumeLocked(st, resumeOpts)
	if rErr != nil {
		if fbReason != nil {
			delete(st.PendingBindingFallbackReasons, cid)
		}
		return nil, nil, nil, rErr
	}
	if flags.control == execution.DirectiveInterrupt && flags.reclaimQueuedInputs {
		drv.ClearPendingQueuesLocked()
	}
	return &DirectiveResult{
		Control:        flags.control,
		ConversationID: cid,
		RequestID:      reqID,
		BranchID:       branchID,
		CommitSeq:      st.Journal.Seq(),
		TurnID:         outcome.TurnID,
		Accepted:       true,
		Lifecycle:      string(outcome.Lifecycle),
		Binding:        cloneMap(mapField(st.GetConversation(cid), "activeBinding")),
	}, outcome.Launch, removeRefs, nil
}

func (s *Session) executeCancelDirective(
	ctx context.Context,
	cid string,
	reqID string,
	fp string,
	branchID string,
	flags validatedControlFlags,
) (*DirectiveResult, error) {
	var (
		replayedRes *DirectiveResult
		curBranchID string
		subtree     []string
	)
	err := s.core.WithState(ctx, func(st *host.SessionState) error {
		if r, ok, rErr := checkDirectiveReplayLocked(st, cid, reqID, fp); rErr != nil {
			return rErr
		} else if ok {
			replayedRes = r
			return nil
		}
		if err := verifyDirectiveBranchLocked(st, branchID); err != nil {
			return err
		}
		conv := st.GetConversation(cid)
		if conv == nil {
			return errors.NewService("conversation-not-found", 404, "", map[string]any{"conversationId": cid})
		}
		if st.IsConvRecordClosedOrClosing(cid, conv) {
			return errors.NewService("conversation-closed", 409, "", map[string]any{"conversationId": cid})
		}
		curBranchID, _ = resolveActiveBranchID(st.Journal)
		if flags.cascadeChildren {
			subtree = collaboration.SubtreeIDsInRecords(st.Journal.WorkingSet(), cid, true)
		} else {
			subtree = []string{cid}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if replayedRes != nil {
		return replayedRes, nil
	}

	// Bottom-up cancellation across descendants first, then target cid.
	reverseOrder := slices.Clone(subtree)
	slices.Reverse(reverseOrder)
	reclaimQueued := flags.reclaimQueuedInputs

	var drainDescendants []string
	for _, nodeCID := range reverseOrder {
		if nodeCID == cid {
			continue
		}
		var skip bool
		if err := s.core.WithState(ctx, func(st *host.SessionState) error {
			conv := st.GetConversation(nodeCID)
			if conv == nil || st.IsConvRecordClosedOrClosing(nodeCID, conv) {
				skip = true
			}
			return nil
		}); err != nil {
			return nil, err
		}
		if skip {
			continue
		}
		descReclaim := reclaimQueued
		descDrv := s.DriverFor(nodeCID)
		if err := descDrv.SubmitCancel(ctx, execution.PendingCancelState{
			ReclaimQueuedInputs: &descReclaim,
			DeferPostTurnDrain:  true,
		}); err != nil {
			if errors.IsCode(err, "conversation-closed") || errors.IsCode(err, "conversation-not-found") {
				continue
			}
			return nil, err
		}
		if !reclaimQueued {
			drainDescendants = append(drainDescendants, nodeCID)
		}
	}

	// Cancel target cid itself via driver.SubmitCancel, atomically committing directive receipt.
	stamp := util.NowISO()
	var committedSeq atomic.Uint64
	drv := s.DriverFor(cid)
	cancelErr := drv.SubmitCancel(ctx, execution.PendingCancelState{
		RequestID:           reqID,
		ReclaimQueuedInputs: &reclaimQueued,
		BuildExtraChanges: func(updatedConv map[string]any, commitSeq uint64) []storage.Change {
			rec := map[string]any{
				"conversationId": cid,
				"requestId":      reqID,
				"control":        string(execution.DirectiveCancel),
				"fingerprint":    fp,
				"commitSeq":      commitSeq,
				"branchId":       curBranchID,
				"createdAt":      stamp,
			}
			if lc := strField(updatedConv, "lifecycle"); lc != "" {
				rec["lifecycle"] = lc
			}
			if pr := strField(updatedConv, "pauseReason"); pr != "" {
				rec["pauseReason"] = pr
			}
			if ab := mapField(updatedConv, "activeBinding"); ab != nil {
				rec["binding"] = cloneMap(ab)
			}
			return []storage.Change{{
				ID:    records.DirectiveKey(cid, reqID),
				Value: rec,
			}}
		},
		OnExtraCommitted: func(finalSeq uint64) {
			committedSeq.Store(finalSeq)
		},
	})
	if cancelErr != nil {
		return nil, cancelErr
	}
	for _, dcid := range drainDescendants {
		s.SchedulePostTurnDrain(dcid)
	}

	var result DirectiveResult
	_ = s.core.WithState(ctx, func(st *host.SessionState) error {
		conv := st.GetConversation(cid)
		seq := committedSeq.Load()
		if seq == 0 {
			seq = st.Journal.Seq()
		}
		result = DirectiveResult{
			Control:        execution.DirectiveCancel,
			ConversationID: cid,
			RequestID:      reqID,
			BranchID:       curBranchID,
			CommitSeq:      seq,
			Accepted:       true,
			Lifecycle:      strField(conv, "lifecycle"),
			Binding:        cloneMap(mapField(conv, "activeBinding")),
		}
		return nil
	})
	s.OnIdleChange()
	return &result, nil
}

// ==================== Directive Internal Helpers ====================

func checkDirectiveReplayLocked(
	st *host.SessionState,
	cid string,
	reqID string,
	fp string,
) (*DirectiveResult, bool, error) {
	if reqID == "" || st == nil || st.Journal == nil {
		return nil, false, nil
	}
	raw, err := st.Journal.GetRecord(records.DirectiveKey(cid, reqID))
	if err != nil {
		return nil, false, err
	}
	if raw == nil {
		return nil, false, nil
	}
	prior, ok := raw.(map[string]any)
	if !ok {
		return nil, false, nil
	}
	priorFP := strField(prior, "fingerprint")
	if priorFP != "" && priorFP != fp {
		return nil, false, errors.NewService("request-id-conflict", 409, "", map[string]any{
			"requestId": reqID,
		})
	}
	seq, _ := u64Field(prior, "commitSeq")
	queued, _ := prior["queued"].(bool)
	lifecycle := strField(prior, "lifecycle")
	pauseReason := strField(prior, "pauseReason")
	binding := cloneMap(mapField(prior, "binding"))
	if lifecycle == "" || binding == nil {
		conv := st.GetConversation(cid)
		if lifecycle == "" {
			lifecycle = strField(conv, "lifecycle")
			if pauseReason == "" {
				pauseReason = strField(conv, "pauseReason")
			}
		}
		if binding == nil {
			binding = cloneMap(mapField(conv, "activeBinding"))
		}
	}
	return &DirectiveResult{
		Control:        execution.DirectiveControl(strField(prior, "control")),
		ConversationID: cid,
		RequestID:      reqID,
		BranchID:       strField(prior, "branchId"),
		CommitSeq:      seq,
		TurnID:         strField(prior, "turnId"),
		Accepted:       true,
		Queued:         queued,
		Lifecycle:      lifecycle,
		PauseReason:    pauseReason,
		Binding:        binding,
		Replayed:       true,
	}, true, nil
}

func verifyDirectiveBranchLocked(st *host.SessionState, expectedBranchID string) error {
	if expectedBranchID == "" {
		return nil
	}
	tl, err := st.Journal.Timeline()
	if err != nil {
		return err
	}
	if tl == nil || tl.Current == nil || tl.Current.BranchID != expectedBranchID {
		var cur map[string]any
		if tl != nil && tl.Current != nil {
			cur = map[string]any{
				"branchId": tl.Current.BranchID,
				"head":     tl.Current.Head,
			}
		}
		return errors.NewService("stale-branch", 409, "", map[string]any{
			"expectedBranchId": expectedBranchID,
			"current":          cur,
		})
	}
	return nil
}

func replayQueuedDirectiveBinding(
	st *host.SessionState,
	snap *surface.HostSurfaceSnapshot,
	profile *definitions.ProfileDefinition,
	cid string,
	current map[string]any,
	pd map[string]any,
) (map[string]any, error) {
	if bs := extractDirectiveBehaviorsFromPD(pd); len(bs) > 0 {
		resolvedBase, _, err := surface.ResolveBaselineBeforeExplicitBehaviors(
			snap,
			st.BindingFallback,
			surface.PhaseExecution,
			st.SessionID,
			cid,
			profile,
			current,
			bs,
		)
		if err != nil {
			return nil, err
		}
		return collaboration.ApplyBindingBehaviors(resolvedBase, bs, profile, snap.ProviderMap), nil
	}
	if nb := mapField(pd, "nextBinding"); nb != nil {
		candidate := cloneMap(nb)
		res, err := surface.ResolveBindingWithFallback(
			snap,
			st.BindingFallback,
			surface.PhaseExecution,
			st.SessionID,
			cid,
			profile,
			candidate,
		)
		if err != nil {
			return nil, err
		}
		if res.UpdatedActiveBinding != nil {
			return res.UpdatedActiveBinding, nil
		}
		return candidate, nil
	}
	return current, nil
}

func projectQueuedBindingForIdleFIFO(
	st *host.SessionState,
	snap *surface.HostSurfaceSnapshot,
	cid string,
	base map[string]any,
	profile *definitions.ProfileDefinition,
) (map[string]any, error) {
	projected := cloneMap(base)
	ws := st.Journal.WorkingSet()
	// Strict persisted FIFO order on idle (no control-type reordering).
	for _, pd := range collaboration.LoadQueuedPendingDirectives(ws, cid) {
		var err error
		projected, err = replayQueuedDirectiveBinding(st, snap, profile, cid, projected, pd)
		if err != nil {
			return nil, err
		}
	}
	return projected, nil
}

func projectQueuedBindingForActive(
	st *host.SessionState,
	snap *surface.HostSurfaceSnapshot,
	cid string,
	base map[string]any,
	profile *definitions.ProfileDefinition,
	incomingControl execution.DirectiveControl,
) (map[string]any, error) {
	projected := cloneMap(base)
	queued := collaboration.LoadQueuedPendingDirectives(st.Journal.WorkingSet(), cid)
	applyCtrl := func(ctrl string) error {
		for _, pd := range queued {
			if strField(pd, "control") != ctrl {
				continue
			}
			var err error
			projected, err = replayQueuedDirectiveBinding(st, snap, profile, cid, projected, pd)
			if err != nil {
				return err
			}
		}
		return nil
	}
	// Active priority order: interrupt > steer > followUp.
	if err := applyCtrl("interrupt"); err != nil {
		return nil, err
	}
	if incomingControl == execution.DirectiveSteer || incomingControl == execution.DirectiveFollowUp {
		if err := applyCtrl("steer"); err != nil {
			return nil, err
		}
	}
	if incomingControl == execution.DirectiveFollowUp {
		if err := applyCtrl("followUp"); err != nil {
			return nil, err
		}
	}
	return projected, nil
}

func reclaimQueuedDirectivesLocked(ws map[string]any, cid, stamp string) ([]storage.Change, []string) {
	queued := collaboration.LoadQueuedPendingDirectives(ws, cid)
	if len(queued) == 0 {
		return nil, nil
	}
	var (
		changes    []storage.Change
		removeRefs []string
	)
	for _, pd := range queued {
		reqID := strField(pd, "requestId")
		tombstone := collaboration.CompactCancelledPendingDirectiveMap(pd, stamp, "reclaimed")
		changes = append(changes, storage.Change{
			ID:    records.PendingDirectiveKey(cid, reqID),
			Value: tombstone,
		})
	}
	settled := collaboration.SettleReclaimedDelegationDirectivesChanges(ws, queued, map[string]struct{}{}, stamp)
	changes = append(changes, settled.Changes...)
	removeRefs = append(removeRefs, settled.SettledCallRefs...)
	return changes, removeRefs
}

func parseStrictStringArray(raw any) ([]string, bool) {
	switch arr := raw.(type) {
	case []string:
		return slices.Clone(arr), true
	case []any:
		out := make([]string, 0, len(arr))
		for _, item := range arr {
			s, ok := item.(string)
			if !ok {
				return nil, false
			}
			out = append(out, s)
		}
		return out, true
	default:
		return nil, false
	}
}

func parseContentPartsFromAny(raw any) ([]definitions.ContentPart, error) {
	arr, ok := raw.([]any)
	if !ok {
		return nil, errors.NewService("invalid-input", 400, "", map[string]any{"field": "parts"})
	}
	out := make([]definitions.ContentPart, 0, len(arr))
	for _, item := range arr {
		m, ok := item.(map[string]any)
		if !ok || m == nil {
			return nil, errors.NewService("invalid-input", 400, "", map[string]any{"field": "parts"})
		}
		b, err := json.Marshal(m)
		if err != nil {
			return nil, errors.NewService("invalid-input", 400, "", map[string]any{"field": "parts"})
		}
		var part definitions.ContentPart
		if err := json.Unmarshal(b, &part); err != nil {
			return nil, errors.NewService("invalid-input", 400, "", map[string]any{"field": "parts"})
		}
		out = append(out, part)
	}
	return out, nil
}
