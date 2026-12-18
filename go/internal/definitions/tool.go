package definitions

import (
	"context"
	"slices"
	"strings"

	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

// ToolOwner distinguishes SDK system built-ins from host-registered domain tools.
type ToolOwner string

const (
	ToolOwnerSystem     ToolOwner = "system"
	ToolOwnerRegistered ToolOwner = "registered"
)

// ToolDelivery controls whether a tool is eagerly mounted or deferred behind search_tools.
type ToolDelivery string

const (
	ToolDeliveryEager    ToolDelivery = "eager"
	ToolDeliveryDeferred ToolDelivery = "deferred"
)

// IsValid reports whether d is a known ToolDelivery value.
func (d ToolDelivery) IsValid() bool {
	return d == ToolDeliveryEager || d == ToolDeliveryDeferred
}

// ToolStatus is the resolved visibility status of a tool inside a conversation.
type ToolStatus string

const (
	ToolStatusActive            ToolStatus = "active"
	ToolStatusDeferred          ToolStatus = "deferred"
	ToolStatusNarrowedByBinding ToolStatus = "narrowed_by_binding"
	ToolStatusDisabledBySession ToolStatus = "disabled_by_session"
	ToolStatusDisabledByServer  ToolStatus = "disabled_by_server"
	ToolStatusOutsidePool       ToolStatus = "outside_pool"
)

// ContentPart is a typed multimodal content part used in Directive messages and ToolToModelPartsFn.
type ContentPart struct {
	Type      string `json:"type"`
	Text      string `json:"text,omitempty"`
	MediaType string `json:"mediaType,omitempty"`
	Data      string `json:"data,omitempty"`
}

// TextPart constructs a text ContentPart.
func TextPart(text string) ContentPart {
	return ContentPart{Type: "text", Text: text}
}

// ImagePart constructs a base64 image ContentPart.
func ImagePart(mediaType, data string) ContentPart {
	return ContentPart{Type: "image", MediaType: mediaType, Data: data}
}

// ToolContext is the read-only call and topology context supplied to ToolExecuteFn.
type ToolContext struct {
	SessionID            string
	ConversationID       string
	ParentConversationID *string
	Depth                uint32
	ProfileKey           string
	ConversationMetadata map[string]any
	TurnID               string
	CallID               string
	CallRef              string
	Name                 string
	Heartbeat            func()
	ExpiresAt            string
	ReportProgress       func(summary string)
	Ready                func(value any)
}

// ApprovalEvaluationContext is the read-only context passed to DynamicApprovalFn prior to dispatch.
type ApprovalEvaluationContext struct {
	SessionID            string
	ConversationID       string
	ParentConversationID *string
	Depth                uint32
	ProfileKey           string
	ConversationMetadata map[string]any
	TurnID               string
	CallID               string
	CallRef              string
	Name                 string
}

// ApprovalDecisionStatus is the three-way outcome returned by DynamicApprovalFn.
type ApprovalDecisionStatus string

const (
	ApprovalDecisionAllow           ApprovalDecisionStatus = "allow"
	ApprovalDecisionDeny            ApprovalDecisionStatus = "deny"
	ApprovalDecisionRequireApproval ApprovalDecisionStatus = "require_approval"
)

// ApprovalDecision is returned by DynamicApprovalFn.
type ApprovalDecision struct {
	Status   ApprovalDecisionStatus
	Reason   string
	Summary  string
	Metadata map[string]any
}

// DynamicApprovalFn evaluates per-call HITL approval requirements dynamically prior to tool execution.
type DynamicApprovalFn func(ctx context.Context, args any, evalCtx ApprovalEvaluationContext) (ApprovalDecision, error)

// ApprovalPolicy is the declarative HITL approval mode for a tool or profile.
type ApprovalPolicy string

const (
	ApprovalPolicyNever   ApprovalPolicy = "never"
	ApprovalPolicyAlways  ApprovalPolicy = "always"
	ApprovalPolicyDynamic ApprovalPolicy = "dynamic"
)

// ToolBackground configures foreground timeout and background detachment for long-running/service tools.
type ToolBackground struct {
	ForegroundTimeoutMS *uint64 `json:"foregroundTimeoutMs,omitempty"`
	MaxLifetimeMS       *uint64 `json:"maxLifetimeMs,omitempty"`
	AllowDetach         *bool   `json:"allowDetach,omitempty"`
	Kind                string  `json:"kind,omitempty"`
}

// Tool callback signatures.
type (
	ToolExecuteFn      func(ctx context.Context, args any, toolCtx ToolContext) (any, error)
	ToolParseFn        func(raw any) (any, error)
	ToolToModelFn      func(evidence any) string
	ToolToModelPartsFn func(evidence any) []ContentPart
)

// ToolOptions is the host-facing input passed to DefineTool.
type ToolOptions struct {
	Name            string
	Description     string
	Parameters      map[string]any
	Execute         ToolExecuteFn
	Kind            string
	Group           string
	Delivery        ToolDelivery
	UsagePrompt     string
	Parse           ToolParseFn
	ToModel         ToolToModelFn
	ToModelParts    ToolToModelPartsFn
	Idempotent      *bool
	Replay          string
	Background      *ToolBackground
	ApprovalPolicy  ApprovalPolicy
	DynamicApproval DynamicApprovalFn
}

// ToolDefinition is a validated domain or system tool declaration.
type ToolDefinition struct {
	Name            string
	Description     string
	Parameters      map[string]any
	Execute         ToolExecuteFn
	System          string
	Kind            string
	Group           string
	Delivery        ToolDelivery
	UsagePrompt     string
	Parse           ToolParseFn
	ToModel         ToolToModelFn
	ToModelParts    ToolToModelPartsFn
	Idempotent      bool
	Replay          string
	Background      *ToolBackground
	ApprovalPolicy  ApprovalPolicy
	DynamicApproval DynamicApprovalFn
}

// ToolGroupUpdate declares one dynamic tool group registered at startup or via UpdateSurface.
type ToolGroupUpdate struct {
	Tools    []*ToolDefinition
	Kind     string
	Delivery ToolDelivery
	Enabled  *bool
}

// Owner returns ToolOwnerSystem for built-in tools and ToolOwnerRegistered for domain tools.
func (t *ToolDefinition) Owner() ToolOwner {
	if t.System != "" {
		return ToolOwnerSystem
	}
	return ToolOwnerRegistered
}

// EffectiveKind returns "system" for built-in tools or the tool's kind defaulting to DefaultToolKind.
func (t *ToolDefinition) EffectiveKind() string {
	if t.System != "" {
		return "system"
	}
	if t.Kind != "" {
		return t.Kind
	}
	return DefaultToolKind
}

// EffectiveGroup returns "system" for built-in tools or the tool's group defaulting to DefaultToolGroup.
func (t *ToolDefinition) EffectiveGroup() string {
	if t.System != "" {
		return "system"
	}
	if t.Group != "" {
		return t.Group
	}
	return DefaultToolGroup
}

// Fingerprint computes the deterministic SHA-256 descriptor fingerprint over declarative tool metadata
// (intentionally ignoring callback closures so same-schema reconnects preserve identity).
func (t *ToolDefinition) Fingerprint() (string, error) {
	approvalTag := "never"
	switch t.ApprovalPolicy {
	case ApprovalPolicyAlways:
		approvalTag = "always"
	case ApprovalPolicyDynamic:
		approvalTag = "dynamic"
	}
	var bg any
	if t.Background != nil {
		var kind any
		if t.Background.Kind != "" {
			kind = t.Background.Kind
		}
		var fg any
		if t.Background.ForegroundTimeoutMS != nil {
			fg = *t.Background.ForegroundTimeoutMS
		}
		var life any
		if t.Background.MaxLifetimeMS != nil {
			life = *t.Background.MaxLifetimeMS
		}
		var detach any
		if t.Background.AllowDetach != nil {
			detach = *t.Background.AllowDetach
		}
		bg = map[string]any{
			"kind":                kind,
			"foregroundTimeoutMs": fg,
			"maxLifetimeMs":       life,
			"allowDetach":         detach,
		}
	}
	var delivery any
	if t.Delivery != "" {
		delivery = string(t.Delivery)
	}
	var usagePrompt any
	if t.UsagePrompt != "" {
		usagePrompt = t.UsagePrompt
	}
	descriptor := map[string]any{
		"name":           t.Name,
		"description":    t.Description,
		"parameters":     t.Parameters,
		"kind":           t.EffectiveKind(),
		"group":          t.EffectiveGroup(),
		"delivery":       delivery,
		"usagePrompt":    usagePrompt,
		"replay":         t.Replay,
		"idempotent":     t.Idempotent,
		"background":     bg,
		"approvalPolicy": approvalTag,
	}
	raw, err := util.CanonicalJSONBytes(descriptor)
	if err != nil {
		return "", err
	}
	return util.SHA256Hex(raw), nil
}

// DefineTool validates opts and returns an independent ToolDefinition.
func DefineTool(opts ToolOptions) (*ToolDefinition, error) {
	if !util.IsValidToolName(opts.Name) {
		return nil, errors.NewService("invalid-tool", 400, "", nil)
	}
	if IsReservedToolName(opts.Name) {
		return nil, errors.NewService("reserved-tool-name", 400, "", map[string]any{"tool": opts.Name})
	}
	if opts.Description == "" {
		return nil, errors.NewService("invalid-tool", 400, "", nil)
	}
	if opts.Parameters == nil || opts.Parameters["type"] != "object" {
		return nil, errors.NewService("invalid-tool", 400, "", nil)
	}
	if opts.Execute == nil {
		return nil, errors.NewService("invalid-tool", 400, "", nil)
	}
	if opts.Kind != "" && !util.IsValidToolKind(opts.Kind) {
		return nil, errors.NewService("invalid-tool", 400, "", map[string]any{"field": "kind"})
	}
	if opts.Group != "" && !util.IsValidToolGroup(opts.Group) {
		return nil, errors.NewService("invalid-tool", 400, "", map[string]any{"field": "group"})
	}
	if opts.Delivery != "" && !opts.Delivery.IsValid() {
		return nil, errors.NewService("invalid-tool", 400, "", map[string]any{"field": "delivery"})
	}
	usagePrompt := ""
	if opts.UsagePrompt != "" {
		trimmed := strings.TrimSpace(opts.UsagePrompt)
		if trimmed == "" {
			return nil, errors.NewService("invalid-tool", 400, "", nil)
		}
		usagePrompt = trimmed
	}
	if opts.Replay != "" && opts.Replay != "safe" && opts.Replay != "unsafe" {
		return nil, errors.NewService("invalid-tool", 400, "", nil)
	}
	var bg *ToolBackground
	if opts.Background != nil {
		fg := DefaultToolForegroundTimeoutMS
		if opts.Background.ForegroundTimeoutMS != nil {
			fg = *opts.Background.ForegroundTimeoutMS
		}
		life := DefaultToolMaxLifetimeMS
		if opts.Background.MaxLifetimeMS != nil {
			life = *opts.Background.MaxLifetimeMS
		}
		if fg < 100 || fg > 60_000 || life < 1_000 || life > 7_200_000 || fg >= life {
			return nil, errors.NewService("invalid-tool", 400, "", nil)
		}
		if opts.Background.Kind != "" && opts.Background.Kind != "service" {
			return nil, errors.NewService("invalid-tool", 400, "", nil)
		}
		bgCopy := *opts.Background
		if opts.Background.ForegroundTimeoutMS != nil {
			v := *opts.Background.ForegroundTimeoutMS
			bgCopy.ForegroundTimeoutMS = &v
		}
		if opts.Background.MaxLifetimeMS != nil {
			v := *opts.Background.MaxLifetimeMS
			bgCopy.MaxLifetimeMS = &v
		}
		if opts.Background.AllowDetach != nil {
			v := *opts.Background.AllowDetach
			bgCopy.AllowDetach = &v
		}
		bg = &bgCopy
	}

	approvalPolicy := opts.ApprovalPolicy
	if approvalPolicy == "" && opts.DynamicApproval != nil {
		approvalPolicy = ApprovalPolicyDynamic
	}
	switch approvalPolicy {
	case "", ApprovalPolicyNever, ApprovalPolicyAlways:
		if opts.DynamicApproval != nil {
			return nil, errors.NewService("invalid-tool", 400, "", map[string]any{"field": "approvalPolicy"})
		}
	case ApprovalPolicyDynamic:
		if opts.DynamicApproval == nil {
			return nil, errors.NewService("invalid-tool", 400, "", map[string]any{"field": "approvalPolicy"})
		}
	default:
		return nil, errors.NewService("invalid-tool", 400, "", map[string]any{"field": "approvalPolicy"})
	}

	idempotent := (opts.Idempotent != nil && *opts.Idempotent) || opts.Replay == "safe"
	replay := "unsafe"
	if idempotent {
		replay = "safe"
	}

	paramsClone, _ := util.DeepCloneJSON(opts.Parameters).(map[string]any)
	return &ToolDefinition{
		Name:            opts.Name,
		Description:     opts.Description,
		Parameters:      paramsClone,
		Execute:         opts.Execute,
		Kind:            opts.Kind,
		Group:           opts.Group,
		Delivery:        opts.Delivery,
		UsagePrompt:     usagePrompt,
		Parse:           opts.Parse,
		ToModel:         opts.ToModel,
		ToModelParts:    opts.ToModelParts,
		Idempotent:      idempotent,
		Replay:          replay,
		Background:      bg,
		ApprovalPolicy:  approvalPolicy,
		DynamicApproval: opts.DynamicApproval,
	}, nil
}

// IsValidGroupPattern validates one Profile.ToolPool.Groups pattern ("*", exact groupId, or "<prefix>*").
func IsValidGroupPattern(pattern string) bool {
	if pattern == "" {
		return false
	}
	if pattern == "*" {
		return true
	}
	if prefix, ok := strings.CutSuffix(pattern, "*"); ok {
		return prefix != "" && !strings.Contains(prefix, "*") && util.IsValidToolGroup(prefix)
	}
	return !strings.Contains(pattern, "*") && util.IsValidToolGroup(pattern)
}

// MatchGroupPattern matches a dynamic groupId against one validated pattern (never matches DefaultToolGroup).
func MatchGroupPattern(pattern, groupID string) bool {
	if groupID == DefaultToolGroup {
		return false
	}
	if pattern == "*" {
		return true
	}
	if prefix, ok := strings.CutSuffix(pattern, "*"); ok {
		return strings.HasPrefix(groupID, prefix)
	}
	return pattern == groupID
}

// MatchAnyGroupPattern matches a dynamic groupId against any pattern in patterns.
func MatchAnyGroupPattern(patterns []string, groupID string) bool {
	if groupID == DefaultToolGroup {
		return false
	}
	for _, p := range patterns {
		if MatchGroupPattern(p, groupID) {
			return true
		}
	}
	return false
}

func patternCovers(wider, narrower string) bool {
	if wider == narrower || wider == "*" {
		return true
	}
	if narrower == "*" {
		return false
	}
	if wp, ok := strings.CutSuffix(wider, "*"); ok {
		if np, ok := strings.CutSuffix(narrower, "*"); ok {
			return strings.HasPrefix(np, wp)
		}
		return strings.HasPrefix(narrower, wp)
	}
	return false
}

func intersectPatternPair(a, b string) (string, bool) {
	if a == "*" {
		return b, true
	}
	if b == "*" {
		return a, true
	}
	ap, aWild := strings.CutSuffix(a, "*")
	bp, bWild := strings.CutSuffix(b, "*")
	switch {
	case aWild && bWild:
		if strings.HasPrefix(ap, bp) {
			return a, true
		}
		if strings.HasPrefix(bp, ap) {
			return b, true
		}
		return "", false
	case aWild && !bWild:
		if strings.HasPrefix(b, ap) {
			return b, true
		}
		return "", false
	case !aWild && bWild:
		if strings.HasPrefix(a, bp) {
			return a, true
		}
		return "", false
	default:
		if a == b {
			return a, true
		}
		return "", false
	}
}

// CanonicalizeGroupPatterns deduplicates, eliminates subsumed patterns, and sorts ascending by ASCII/UTF-8 order.
func CanonicalizeGroupPatterns(patterns []string) []string {
	unique := make([]string, 0, len(patterns))
	for _, p := range patterns {
		if !slices.Contains(unique, p) {
			unique = append(unique, p)
		}
	}
	minimal := make([]string, 0, len(unique))
	for _, p := range unique {
		covered := false
		for _, other := range unique {
			if other != p && patternCovers(other, p) {
				covered = true
				break
			}
		}
		if !covered {
			minimal = append(minimal, p)
		}
	}
	slices.Sort(minimal)
	return minimal
}

// IntersectGroupPatterns computes the exact deterministic prefix-algebra intersection of two group pattern lists.
func IntersectGroupPatterns(left, right []string) []string {
	raw := make([]string, 0)
	for _, a := range left {
		for _, b := range right {
			if hit, ok := intersectPatternPair(a, b); ok {
				raw = append(raw, hit)
			}
		}
	}
	return CanonicalizeGroupPatterns(raw)
}
