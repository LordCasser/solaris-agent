package definitions

import (
	"context"
	"maps"
	"math"
	"slices"
	"strings"

	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

// CompletionMode defines how a conversation concludes a turn.
type CompletionMode string

const (
	CompletionModeOpen          CompletionMode = "open"
	CompletionModeStrict        CompletionMode = "strict"
	CompletionModeCollaborative CompletionMode = "collaborative"
)

// RetentionPolicy governs whether a child conversation persists after its turn settles.
type RetentionPolicy string

const (
	RetentionPersistent RetentionPolicy = "persistent"
	RetentionEphemeral  RetentionPolicy = "ephemeral"
)

// IsValid reports whether r is a valid RetentionPolicy.
func (r RetentionPolicy) IsValid() bool {
	return r == RetentionPersistent || r == RetentionEphemeral
}

// SidebandToolsMode configures tool projection during sideband, probe, and compaction calls.
type SidebandToolsMode string

const (
	SidebandToolsInherit  SidebandToolsMode = "inherit"
	SidebandToolsDisabled SidebandToolsMode = "disabled"
)

// IsValid reports whether m is a valid SidebandToolsMode.
func (m SidebandToolsMode) IsValid() bool {
	return m == SidebandToolsInherit || m == SidebandToolsDisabled
}

// ToolPoolMode selects static (locked) vs dynamic tool pool resolution for a conversation.
type ToolPoolMode string

const (
	ToolPoolLocked  ToolPoolMode = "locked"
	ToolPoolDynamic ToolPoolMode = "dynamic"
)

// IsValid reports whether m is a valid ToolPoolMode.
func (m ToolPoolMode) IsValid() bool {
	return m == ToolPoolLocked || m == ToolPoolDynamic
}

// ToolDiscoveryMode controls built-in search_tools mounting.
type ToolDiscoveryMode string

const (
	ToolDiscoveryAuto   ToolDiscoveryMode = "auto"
	ToolDiscoveryAlways ToolDiscoveryMode = "always"
)

// IsValid reports whether m is a valid ToolDiscoveryMode.
func (m ToolDiscoveryMode) IsValid() bool {
	return m == ToolDiscoveryAuto || m == ToolDiscoveryAlways
}

// InheritSkillsMode controls whether delegated children inherit parent pinned skills.
type InheritSkillsMode string

const (
	InheritSkillsNone      InheritSkillsMode = "none"
	InheritSkillsIntersect InheritSkillsMode = "intersect"
)

// IsValid reports whether m is a valid InheritSkillsMode.
func (m InheritSkillsMode) IsValid() bool {
	return m == InheritSkillsNone || m == InheritSkillsIntersect
}

// TaskBoardVisibility governs cross-conversation read visibility for a conversation's TaskBoard.
type TaskBoardVisibility string

const (
	TaskBoardVisibilitySelf      TaskBoardVisibility = "self"
	TaskBoardVisibilityAncestors TaskBoardVisibility = "ancestors"
	TaskBoardVisibilityTree      TaskBoardVisibility = "tree"
)

// IsValid reports whether v is a valid TaskBoardVisibility.
func (v TaskBoardVisibility) IsValid() bool {
	return v == TaskBoardVisibilitySelf || v == TaskBoardVisibilityAncestors || v == TaskBoardVisibilityTree
}

// TurnValidationContext is the read-only context passed to OutputValidateFn.
type TurnValidationContext struct {
	SessionID            string
	ConversationID       string
	ParentConversationID *string
	Depth                uint32
	ProfileKey           string
	ConversationMetadata map[string]any
	TurnID               string
	CallRef              string
}

// ValidationVerdict is returned by CompletionPolicy.OutputValidate.
type ValidationVerdict struct {
	Accepted         bool
	NormalizedOutput any
	Feedback         string
	Code             string
}

// OutputValidateFn validates structured turn outputs submitted via submit_turn_output.
type OutputValidateFn func(ctx context.Context, output any, valCtx TurnValidationContext) (ValidationVerdict, error)

// CredentialResolverFn resolves a provider credentialRef into a secret token outside locks.
type CredentialResolverFn func(ctx context.Context, credentialRef string) (string, error)

// SettleCandidateKind distinguishes plain-text reply candidates from structured contract outputs.
type SettleCandidateKind string

const (
	SettleCandidateReply    SettleCandidateKind = "reply"
	SettleCandidateContract SettleCandidateKind = "contract"
)

// SettleCandidate is the candidate turn output inspected by OnBeforeSettle / SettlePresets.
type SettleCandidate struct {
	Kind        SettleCandidateKind
	Text        string
	Model       string
	ResponseRef string
	Output      any
}

// SettleProbeOptions configures a read-only sideband probe inside TurnSettleContext.
type SettleProbeOptions struct {
	Prompt          string
	OutputSchema    map[string]any
	Model           string
	Effort          string
	MaxOutputTokens *uint64
	ToolsMode       SidebandToolsMode
}

// SettleProbeResult is returned by TurnSettleContext.Probe.
type SettleProbeResult struct {
	Output      any
	RawText     string
	SnapshotSeq uint64
	RequestRef  string
	Usage       map[string]any
}

// SettleProbeFn executes a read-only sideband probe against the current conversation prefix.
type SettleProbeFn func(ctx context.Context, opts SettleProbeOptions) (*SettleProbeResult, error)

// TurnSettleContext is passed to OnBeforeSettle / SettlePresets callbacks.
type TurnSettleContext struct {
	SessionID            string
	ConversationID       string
	ParentConversationID *string
	Depth                uint32
	ProfileKey           string
	TurnID               string
	Candidate            SettleCandidate
	BounceCount          int
	MaxSettleBounces     int
	Preset               string
	ConversationMetadata map[string]any
	TaskBoard            map[string]any
	Probe                SettleProbeFn
}

// SettleAction is the decision action returned by OnBeforeSettle / SettlePresets.
type SettleAction string

const (
	SettleActionSettle   SettleAction = "settle"
	SettleActionContinue SettleAction = "continue"
	SettleActionPause    SettleAction = "pause"
)

// SettleDecision is returned by SettlePolicyFn.
type SettleDecision struct {
	Action           SettleAction
	NormalizedOutput any
	Feedback         string
	Source           string
	Reason           string
}

// SettlePolicyFn inspects a turn candidate before settlement.
type SettlePolicyFn func(ctx context.Context, settleCtx TurnSettleContext) (SettleDecision, error)

// ProfileModelsOptions declares model catalog bindings for a Profile.
type ProfileModelsOptions struct {
	Default         string
	Allowed         []string
	DefaultEffort   string
	MaxOutputTokens *uint64
}

// ToolPoolConfig declares the neutral tool pool policy attached to a Profile.
type ToolPoolConfig struct {
	Mode            ToolPoolMode
	Groups          []string
	DynamicDelivery ToolDelivery
	Discovery       ToolDiscoveryMode
}

// DefaultToolPoolConfig returns the canonical default locked tool pool configuration.
func DefaultToolPoolConfig() ToolPoolConfig {
	return ToolPoolConfig{
		Mode:            ToolPoolLocked,
		DynamicDelivery: ToolDeliveryDeferred,
		Discovery:       ToolDiscoveryAuto,
	}
}

// DelegationOptions configures sub-conversation spawning and collaboration quotas.
// NOTE: Only MaxOpenChildren is supported (never MaxActiveChildren).
type DelegationOptions struct {
	AllowedProfiles    []string
	MaxDepth           uint32
	MaxOpenChildren    uint32
	DefaultRetention   RetentionPolicy
	AllowCommunication *bool
	AllowConfigure     *bool
	InheritSkills      InheritSkillsMode
}

// ToolSchedulingOptions configures per-profile tool concurrency and serialization rules.
type ToolSchedulingOptions struct {
	MaxConcurrentTools *uint64
	SerialTools        []string
}

// BackgroundOptions configures background tool tasks for a Profile.
type BackgroundOptions struct {
	MaxTasks    *int
	AllowDetach *bool
}

// HumanInteractionOptions configures ask_user and HITL tool approval policies on a Profile.
type HumanInteractionOptions struct {
	AllowAskUser      bool
	AskTimeoutMS      *uint64
	OnAskTimeout      string
	ApprovalPolicy    ApprovalPolicy
	DynamicApproval   DynamicApprovalFn
	ApprovalTimeoutMS *uint64
	OnApprovalTimeout string
}

// KnowledgeOptions configures declarative skill selection and disclosure on a Profile.
type KnowledgeOptions struct {
	StaticText          *string
	DefaultSkills       []string
	AllowedSkills       []string
	Disclosure          SkillDisclosureMode
	CatalogBudgetTokens Override[int]
}

// EffectiveCatalogBudgetTokens returns (budget, bounded).
// Unspecified defaults to DefaultSkillCatalogBudgetTokens (2048); Clear returns (0, false) (unlimited).
func (k *KnowledgeOptions) EffectiveCatalogBudgetTokens() (int, bool) {
	if k == nil || k.CatalogBudgetTokens.State() == OverrideUnspecified {
		return DefaultSkillCatalogBudgetTokens, true
	}
	if k.CatalogBudgetTokens.State() == OverrideClear {
		return 0, false
	}
	v, _ := k.CatalogBudgetTokens.Value()
	return v, true
}

// CompactionOptions configures selective context compaction on a Profile.
type CompactionOptions struct {
	Prompt                 string
	BackgroundTriggerRatio *float64
	BlockingLimitRatio     *float64
	Model                  string
	ToolsMode              SidebandToolsMode
	MaxOutputTokens        *uint64
	Effort                 string
}

// RecallConfig configures pure local deterministic recall pagination and compaction anchor `<unit_spine>` bounds.
type RecallConfig struct {
	MaxPageBytes  *int `json:"maxPageBytes,omitempty"`
	SpineMaxBytes *int `json:"spineMaxBytes,omitempty"`
}

// ContextOptions configures headroom, compaction, recall pagination/spine bounds, and adaptive tool output limits.
type ContextOptions struct {
	HeadroomTokens         *uint64            `json:"headroomTokens,omitempty"`
	Compaction             *CompactionOptions `json:"compaction,omitempty"`
	Recall                 *RecallConfig      `json:"recall,omitempty"`
	ToolOutputContextRatio *float64           `json:"toolOutputContextRatio,omitempty"`
	MaxToolOutputBytes     *int               `json:"maxToolOutputBytes,omitempty"`
}

// EffectiveRecallMaxPageBytes returns the configured recall maxPageBytes or DefaultRecallMaxPageBytes (16,384).
func (c *ContextOptions) EffectiveRecallMaxPageBytes() int {
	if c != nil && c.Recall != nil && c.Recall.MaxPageBytes != nil {
		m := *c.Recall.MaxPageBytes
		if m >= MinRecallMaxPageBytes && m <= MaxRecallMaxPageBytes {
			return m
		}
	}
	return DefaultRecallMaxPageBytes
}

// EffectiveRecallSpineMaxBytes returns the configured recall spineMaxBytes or DefaultRecallSpineMaxBytes (2,048).
func (c *ContextOptions) EffectiveRecallSpineMaxBytes() int {
	if c != nil && c.Recall != nil && c.Recall.SpineMaxBytes != nil {
		s := *c.Recall.SpineMaxBytes
		if s >= 0 && s <= MaxRecallSpineMaxBytes {
			return s
		}
	}
	return DefaultRecallSpineMaxBytes
}

// EffectiveToolOutputContextRatio returns the configured ratio or DefaultToolOutputContextRatio.
func (c *ContextOptions) EffectiveToolOutputContextRatio() float64 {
	if c != nil && c.ToolOutputContextRatio != nil {
		return *c.ToolOutputContextRatio
	}
	return DefaultToolOutputContextRatio
}

// EffectiveMaxToolOutputBytes returns the configured byte ceiling or MaxToolOutputBytes.
func (c *ContextOptions) EffectiveMaxToolOutputBytes() int {
	if c != nil && c.MaxToolOutputBytes != nil {
		return *c.MaxToolOutputBytes
	}
	return MaxToolOutputBytes
}

// TaskBoardConfig configures the optional per-conversation TaskBoard.
type TaskBoardConfig struct {
	Visibility           TaskBoardVisibility
	StaleStepsReminder   *int
	RequireCleanOnSettle *bool
	MaxItems             *int
}

// DefaultTaskBoardConfig returns an enabled TaskBoardConfig populated with canonical defaults.
func DefaultTaskBoardConfig() TaskBoardConfig {
	stale := DefaultTaskBoardStaleSteps
	clean := true
	maxItems := DefaultTaskBoardMaxItems
	return TaskBoardConfig{
		Visibility:           DefaultTaskBoardVisibility,
		StaleStepsReminder:   &stale,
		RequireCleanOnSettle: &clean,
		MaxItems:             &maxItems,
	}
}

// CompletionPolicy configures turn settlement mode, structured output validation, and settle hooks.
type CompletionPolicy struct {
	Mode             CompletionMode
	OutputSchema     map[string]any
	OutputValidate   OutputValidateFn
	OnBeforeSettle   SettlePolicyFn
	SettlePresets    map[string]SettlePolicyFn
	MaxSettleBounces *int
}

// ModelRetryOptions configures bounded in-step automatic retries for retryable model errors.
type ModelRetryOptions struct {
	MaxAttempts      *uint32
	InitialDelayMS   *uint64
	MaxDelayMS       *uint64
	RetryOnMidStream *bool
}

// ResolvedModelRetry holds the canonical resolved 4-field retry policy.
type ResolvedModelRetry struct {
	MaxAttempts      uint32 `json:"maxAttempts"`
	InitialDelayMS   uint64 `json:"initialDelayMs"`
	MaxDelayMS       uint64 `json:"maxDelayMs"`
	RetryOnMidStream bool   `json:"retryOnMidStream"`
}

// ToCanonicalMap returns the canonical 4-field camelCase map for surface descriptor hashing.
func (r ResolvedModelRetry) ToCanonicalMap() map[string]any {
	return map[string]any{
		"maxAttempts":      r.MaxAttempts,
		"initialDelayMs":   r.InitialDelayMS,
		"maxDelayMs":       r.MaxDelayMS,
		"retryOnMidStream": r.RetryOnMidStream,
	}
}

// ResolveModelRetry resolves optional ModelRetryOptions into its canonical defaults.
func ResolveModelRetry(opts *ModelRetryOptions) ResolvedModelRetry {
	out := ResolvedModelRetry{
		MaxAttempts:      DefaultModelRetryMaxAttempts,
		InitialDelayMS:   DefaultModelRetryInitialDelayMS,
		MaxDelayMS:       DefaultModelRetryMaxDelayMS,
		RetryOnMidStream: DefaultModelRetryOnMidStream,
	}
	if opts == nil {
		return out
	}
	if opts.MaxAttempts != nil {
		out.MaxAttempts = *opts.MaxAttempts
	}
	if opts.InitialDelayMS != nil {
		out.InitialDelayMS = *opts.InitialDelayMS
	}
	if opts.MaxDelayMS != nil {
		out.MaxDelayMS = *opts.MaxDelayMS
	}
	if opts.RetryOnMidStream != nil {
		out.RetryOnMidStream = *opts.RetryOnMidStream
	}
	return out
}

// ValidateModelRetry validates optional Profile.Limits.ModelRetry bounds and effective delay ordering.
func ValidateModelRetry(opts *ModelRetryOptions, profileID string) error {
	if opts == nil {
		return nil
	}
	makeErr := func(field string) error {
		d := map[string]any{"field": field}
		if profileID != "" {
			d["profile"] = profileID
		}
		return errors.NewService("invalid-profile", 400, "", d)
	}
	if opts.MaxAttempts != nil && (*opts.MaxAttempts < 1 || *opts.MaxAttempts > MaxModelRetryMaxAttempts) {
		return makeErr("limits.modelRetry.maxAttempts")
	}
	if opts.InitialDelayMS != nil && *opts.InitialDelayMS > MaxModelRetryInitialDelayMS {
		return makeErr("limits.modelRetry.initialDelayMs")
	}
	if opts.MaxDelayMS != nil && *opts.MaxDelayMS > MaxModelRetryMaxDelayMS {
		return makeErr("limits.modelRetry.maxDelayMs")
	}
	resolved := ResolveModelRetry(opts)
	if resolved.MaxDelayMS < resolved.InitialDelayMS {
		return makeErr("limits.modelRetry.maxDelayMs")
	}
	return nil
}

// ValidateContextOptions validates optional Profile.Context options (shared by DefineProfile & HostSurface).
func ValidateContextOptions(opts *ContextOptions, profileID string) error {
	if opts == nil {
		return nil
	}
	makeErr := func(field string) error {
		d := map[string]any{"field": field}
		if profileID != "" {
			d["profile"] = profileID
		}
		return errors.NewService("invalid-profile", 400, "", d)
	}
	if opts.HeadroomTokens != nil && (*opts.HeadroomTokens < 1 || *opts.HeadroomTokens > util.MaxSafeInt) {
		return makeErr("context.headroomTokens")
	}
	if opts.ToolOutputContextRatio != nil {
		r := *opts.ToolOutputContextRatio
		if math.IsNaN(r) || math.IsInf(r, 0) || r <= 0 || r > MaxToolOutputContextRatio {
			return makeErr("context.toolOutputContextRatio")
		}
	}
	if opts.MaxToolOutputBytes != nil {
		m := *opts.MaxToolOutputBytes
		if m < MinConfiguredMaxToolOutputBytes || m > MaxToolOutputBytes {
			return makeErr("context.maxToolOutputBytes")
		}
	}
	if rec := opts.Recall; rec != nil {
		if rec.MaxPageBytes != nil {
			m := *rec.MaxPageBytes
			if m < MinRecallMaxPageBytes || m > MaxRecallMaxPageBytes {
				return makeErr("context.recall.maxPageBytes")
			}
		}
		if rec.SpineMaxBytes != nil {
			s := *rec.SpineMaxBytes
			if s < 0 || s > MaxRecallSpineMaxBytes {
				return makeErr("context.recall.spineMaxBytes")
			}
		}
	}
	if comp := opts.Compaction; comp != nil {
		bg := DefaultBackgroundTriggerRatio
		if comp.BackgroundTriggerRatio != nil {
			bg = *comp.BackgroundTriggerRatio
		}
		blk := DefaultBlockingLimitRatio
		if comp.BlockingLimitRatio != nil {
			blk = *comp.BlockingLimitRatio
		}
		if math.IsNaN(bg) || math.IsInf(bg, 0) || math.IsNaN(blk) || math.IsInf(blk, 0) || !(0 < bg && bg < blk && blk < 1) {
			return makeErr("context.compaction")
		}
		if comp.Prompt != "" && strings.TrimSpace(comp.Prompt) == "" {
			return makeErr("context.compaction.prompt")
		}
		if comp.Model != "" {
			if _, _, ok := SplitModel(comp.Model); !ok {
				return makeErr("context.compaction.model")
			}
		}
		if comp.ToolsMode != "" && !comp.ToolsMode.IsValid() {
			return makeErr("context.compaction.toolsMode")
		}
		if comp.MaxOutputTokens != nil && (*comp.MaxOutputTokens < 1 || *comp.MaxOutputTokens > util.MaxSafeInt) {
			return makeErr("context.compaction.maxOutputTokens")
		}
		if comp.Effort != "" && !IsReasoningEffort(comp.Effort) {
			return makeErr("context.compaction.effort")
		}
	}
	return nil
}

// ProfileLimits holds three-tier turn quotas, liveness watchdogs, session token watermark, and model retry policy.
type ProfileLimits struct {
	MaxTurnSteps           *uint64
	MaxTurnModelCalls      *uint64
	MaxTurnToolCalls       *uint64
	TurnDurationMS         *uint64
	MaxQueuedInputs        *int
	StreamIdleTimeoutMS    *uint64
	ToolExecutionTimeoutMS *uint64
	MaxSessionTokens       *uint64
	ModelRetry             *ModelRetryOptions
}

// ConversationConfigurePatch is the non-waking configuration patch passed to ConversationHandle.Configure.
type ConversationConfigurePatch struct {
	Model           string           `json:"model,omitempty"`
	Effort          Override[string] `json:"effort,omitzero"`
	MaxOutputTokens Override[uint64] `json:"maxOutputTokens,omitzero"`
}

// IsEmpty reports whether no field in the patch is set or cleared.
func (p ConversationConfigurePatch) IsEmpty() bool {
	return p.Model == "" && p.Effort.IsZero() && p.MaxOutputTokens.IsZero()
}

// SpawnResolveContext is the read-only context passed to ResolveSpawnFn when spawning a child conversation.
type SpawnResolveContext struct {
	SessionID               string
	ParentConversationID    string
	ParentProfileID         string
	ParentModel             string
	ParentEffort            string
	ParentMetadata          map[string]any
	ParentPinnedSkills      []string
	ParentInstructionPreset string
	ChildConversationID     string
	ProfileID               string
	RequestedModel          string
	RequestedEffort         Override[string]
	RequestedSkills         []string
}

// SpawnResolution is the authoritative host resolution returned by ResolveSpawnFn.
type SpawnResolution struct {
	Metadata          MetadataOverride
	Skills            []string
	HasSkills         bool
	InstructionPreset string
	InitialTasks      []map[string]any
	Model             string
	Effort            Override[string]
	MaxOutputTokens   Override[uint64]
}

// ResolveSpawnFn dynamically resolves child conversation parameters during conversation_spawn.
type ResolveSpawnFn func(ctx context.Context, spawnCtx SpawnResolveContext) (*SpawnResolution, error)

// ProfileOptions is the host-facing declaration input for DefineProfile.
type ProfileOptions struct {
	ID                 string
	Instructions       string
	InstructionPresets map[string]string
	Models             ProfileModelsOptions
	Tools              []string
	DeferredTools      []string
	ToolPool           *ToolPoolConfig
	Completion         CompletionPolicy
	Retention          RetentionPolicy
	Delegation         *DelegationOptions
	ToolScheduling     *ToolSchedulingOptions
	Background         *BackgroundOptions
	HumanInteraction   *HumanInteractionOptions
	Knowledge          *KnowledgeOptions
	Context            *ContextOptions
	TaskBoard          *TaskBoardConfig
	Limits             ProfileLimits
}

// ProfileDefinition is a validated, independently copied declarative Profile.
type ProfileDefinition struct {
	ID                 string
	Instructions       string
	InstructionPresets map[string]string
	Models             ProfileModelsOptions
	Tools              []string
	DeferredTools      []string
	ToolPool           *ToolPoolConfig
	Completion         CompletionPolicy
	Retention          RetentionPolicy
	Delegation         *DelegationOptions
	ToolScheduling     *ToolSchedulingOptions
	Background         *BackgroundOptions
	HumanInteraction   *HumanInteractionOptions
	Knowledge          *KnowledgeOptions
	Context            *ContextOptions
	TaskBoard          *TaskBoardConfig
	Limits             ProfileLimits
}

// EffectiveToolPool returns the configured ToolPoolConfig or DefaultToolPoolConfig().
func (p *ProfileDefinition) EffectiveToolPool() ToolPoolConfig {
	if p == nil || p.ToolPool == nil {
		return DefaultToolPoolConfig()
	}
	cp := *p.ToolPool
	cp.Groups = slices.Clone(p.ToolPool.Groups)
	return cp
}

// DefineProfile validates opts against all cross-language Profile invariants and returns an isolated ProfileDefinition.
func DefineProfile(opts ProfileOptions) (*ProfileDefinition, error) {
	if !util.IsValidProfileID(opts.ID) {
		return nil, errors.NewService("invalid-profile", 400, "", map[string]any{"field": "id"})
	}
	if _, _, ok := SplitModel(opts.Models.Default); !ok {
		return nil, errors.NewService("invalid-profile", 400, "", map[string]any{"field": "models.default"})
	}

	var normAllowed []string
	if opts.Models.Allowed != nil {
		if len(opts.Models.Allowed) == 0 {
			return nil, errors.NewService("invalid-profile", 400, "", map[string]any{"field": "models.allowed"})
		}
		seen := make(map[string]struct{}, len(opts.Models.Allowed))
		normAllowed = make([]string, 0, len(opts.Models.Allowed))
		for _, m := range opts.Models.Allowed {
			if _, _, ok := SplitModel(m); !ok {
				return nil, errors.NewService("invalid-profile", 400, "", map[string]any{"field": "models.allowed"})
			}
			if _, dup := seen[m]; dup {
				return nil, errors.NewService("invalid-profile", 400, "", map[string]any{"field": "models.allowed"})
			}
			seen[m] = struct{}{}
			normAllowed = append(normAllowed, m)
		}
		if _, hasDefault := seen[opts.Models.Default]; !hasDefault {
			return nil, errors.NewService("invalid-profile", 400, "", map[string]any{"field": "models.allowed", "reason": "default-not-in-allowed"})
		}
	}
	if opts.Models.DefaultEffort != "" && !IsReasoningEffort(opts.Models.DefaultEffort) {
		return nil, errors.NewService("invalid-profile", 400, "", map[string]any{"field": "models.defaultEffort"})
	}
	if opts.Models.MaxOutputTokens != nil && (*opts.Models.MaxOutputTokens < 1 || *opts.Models.MaxOutputTokens > util.MaxSafeInt) {
		return nil, errors.NewService("invalid-profile", 400, "", map[string]any{"field": "models.maxOutputTokens"})
	}

	toolSet := make(map[string]struct{}, len(opts.Tools))
	for _, t := range opts.Tools {
		if !util.IsValidToolName(t) || IsReservedToolName(t) {
			return nil, errors.NewService("invalid-profile", 400, "", map[string]any{"field": "tools", "tool": t})
		}
		if _, dup := toolSet[t]; dup {
			return nil, errors.NewService("invalid-profile", 400, "", map[string]any{"field": "tools", "tool": t})
		}
		toolSet[t] = struct{}{}
	}

	defSet := make(map[string]struct{}, len(opts.DeferredTools))
	for _, d := range opts.DeferredTools {
		if _, inTools := toolSet[d]; !inTools {
			return nil, errors.NewService("invalid-profile", 400, "", map[string]any{"field": "deferredTools", "tool": d})
		}
		if _, dup := defSet[d]; dup {
			return nil, errors.NewService("invalid-profile", 400, "", map[string]any{"field": "deferredTools", "tool": d})
		}
		defSet[d] = struct{}{}
	}

	// Completion policy
	comp := opts.Completion
	if comp.Mode == "" {
		comp.Mode = CompletionModeOpen
	}
	switch comp.Mode {
	case CompletionModeOpen:
		comp.OutputSchema = nil
		comp.OutputValidate = nil
	case CompletionModeStrict, CompletionModeCollaborative:
		if comp.OutputSchema == nil || comp.OutputSchema["type"] != "object" {
			return nil, errors.NewService("invalid-profile", 400, "", map[string]any{"field": "completion.outputSchema"})
		}
		comp.OutputSchema, _ = util.DeepCloneJSON(comp.OutputSchema).(map[string]any)
	default:
		return nil, errors.NewService("invalid-profile", 400, "", map[string]any{"field": "completion.mode"})
	}

	for k, v := range opts.InstructionPresets {
		if strings.TrimSpace(k) == "" || v == "" {
			return nil, errors.NewService("invalid-profile", 400, "", map[string]any{"field": "instructionPresets"})
		}
	}
	for k, fn := range comp.SettlePresets {
		if strings.TrimSpace(k) == "" || fn == nil {
			return nil, errors.NewService("invalid-profile", 400, "", map[string]any{"field": "completion.settlePresets", "preset": k})
		}
	}
	if comp.MaxSettleBounces != nil && (*comp.MaxSettleBounces < 1 || *comp.MaxSettleBounces > 64) {
		return nil, errors.NewService("invalid-profile", 400, "", map[string]any{"field": "completion.maxSettleBounces"})
	}
	if comp.SettlePresets != nil {
		comp.SettlePresets = maps.Clone(comp.SettlePresets)
	}
	if comp.MaxSettleBounces != nil {
		v := *comp.MaxSettleBounces
		comp.MaxSettleBounces = &v
	}

	retention := opts.Retention
	if retention == "" {
		retention = RetentionPersistent
	}
	if !retention.IsValid() {
		return nil, errors.NewService("invalid-profile", 400, "", map[string]any{"field": "retention"})
	}

	// TaskBoard
	var normTaskBoard *TaskBoardConfig
	if opts.TaskBoard != nil {
		tb := *opts.TaskBoard
		if tb.Visibility == "" {
			tb.Visibility = DefaultTaskBoardVisibility
		}
		if !tb.Visibility.IsValid() {
			return nil, errors.NewService("invalid-profile", 400, "", map[string]any{"field": "taskBoard.visibility"})
		}
		stale := DefaultTaskBoardStaleSteps
		if tb.StaleStepsReminder != nil {
			stale = *tb.StaleStepsReminder
		}
		if stale < 0 || stale > 64 {
			return nil, errors.NewService("invalid-profile", 400, "", map[string]any{"field": "taskBoard.staleStepsReminder"})
		}
		clean := true
		if tb.RequireCleanOnSettle != nil {
			clean = *tb.RequireCleanOnSettle
		}
		maxItems := DefaultTaskBoardMaxItems
		if tb.MaxItems != nil {
			maxItems = *tb.MaxItems
		}
		if maxItems < 1 || maxItems > 100 {
			return nil, errors.NewService("invalid-profile", 400, "", map[string]any{"field": "taskBoard.maxItems"})
		}
		normTaskBoard = &TaskBoardConfig{
			Visibility:           tb.Visibility,
			StaleStepsReminder:   &stale,
			RequireCleanOnSettle: &clean,
			MaxItems:             &maxItems,
		}
	}

	// Delegation
	var normDelegation *DelegationOptions
	if opts.Delegation != nil {
		d := *opts.Delegation
		seenAllowed := make(map[string]struct{}, len(d.AllowedProfiles))
		for _, pid := range d.AllowedProfiles {
			if !util.IsValidProfileID(pid) {
				return nil, errors.NewService("invalid-profile", 400, "", map[string]any{"field": "delegation.allowedProfiles"})
			}
			if _, dup := seenAllowed[pid]; dup {
				return nil, errors.NewService("invalid-profile", 400, "", map[string]any{"field": "delegation.allowedProfiles"})
			}
			seenAllowed[pid] = struct{}{}
		}
		if d.DefaultRetention != "" && !d.DefaultRetention.IsValid() {
			return nil, errors.NewService("invalid-profile", 400, "", map[string]any{"field": "delegation.defaultRetention"})
		}
		if d.InheritSkills == "" {
			d.InheritSkills = InheritSkillsNone
		}
		if !d.InheritSkills.IsValid() {
			return nil, errors.NewService("invalid-profile", 400, "", map[string]any{"field": "delegation.inheritSkills"})
		}
		d.AllowedProfiles = slices.Clone(d.AllowedProfiles)
		d.AllowCommunication = cloneBoolPtr(d.AllowCommunication)
		d.AllowConfigure = cloneBoolPtr(d.AllowConfigure)
		normDelegation = &d
	}

	// ToolScheduling
	var normSched *ToolSchedulingOptions
	if opts.ToolScheduling != nil {
		if opts.ToolScheduling.MaxConcurrentTools != nil && (*opts.ToolScheduling.MaxConcurrentTools < 1 || *opts.ToolScheduling.MaxConcurrentTools > util.MaxSafeInt) {
			return nil, errors.NewService("invalid-profile", 400, "", map[string]any{"field": "toolScheduling.maxConcurrentTools"})
		}
		seenSerial := make(map[string]struct{}, len(opts.ToolScheduling.SerialTools))
		for _, s := range opts.ToolScheduling.SerialTools {
			if _, inTools := toolSet[s]; !inTools {
				return nil, errors.NewService("invalid-profile", 400, "", map[string]any{"field": "toolScheduling.serialTools", "tool": s})
			}
			if _, dup := seenSerial[s]; dup {
				return nil, errors.NewService("invalid-profile", 400, "", map[string]any{"field": "toolScheduling.serialTools", "tool": s})
			}
			seenSerial[s] = struct{}{}
		}
		normSched = &ToolSchedulingOptions{
			MaxConcurrentTools: cloneUint64Ptr(opts.ToolScheduling.MaxConcurrentTools),
			SerialTools:        slices.Clone(opts.ToolScheduling.SerialTools),
		}
	}

	// Background
	var normBG *BackgroundOptions
	if opts.Background != nil {
		if opts.Background.MaxTasks != nil && (*opts.Background.MaxTasks < 1 || *opts.Background.MaxTasks > 32) {
			return nil, errors.NewService("invalid-profile", 400, "", map[string]any{"field": "background.maxTasks"})
		}
		normBG = &BackgroundOptions{
			MaxTasks:    cloneIntPtr(opts.Background.MaxTasks),
			AllowDetach: cloneBoolPtr(opts.Background.AllowDetach),
		}
	}

	// HumanInteraction
	var normHITL *HumanInteractionOptions
	if opts.HumanInteraction != nil {
		h := *opts.HumanInteraction
		if h.AskTimeoutMS != nil && (*h.AskTimeoutMS < 1 || *h.AskTimeoutMS > util.MaxSafeInt) {
			return nil, errors.NewService("invalid-profile", 400, "", map[string]any{"field": "humanInteraction.askTimeoutMs"})
		}
		if h.ApprovalTimeoutMS != nil && (*h.ApprovalTimeoutMS < 1 || *h.ApprovalTimeoutMS > util.MaxSafeInt) {
			return nil, errors.NewService("invalid-profile", 400, "", map[string]any{"field": "humanInteraction.approvalTimeoutMs"})
		}
		if h.OnAskTimeout != "" && h.OnAskTimeout != "return_timeout_notice" && h.OnAskTimeout != "fail_tool" {
			return nil, errors.NewService("invalid-profile", 400, "", map[string]any{"field": "humanInteraction.onAskTimeout"})
		}
		if h.OnApprovalTimeout != "" && h.OnApprovalTimeout != "deny_and_fail" {
			return nil, errors.NewService("invalid-profile", 400, "", map[string]any{"field": "humanInteraction.onApprovalTimeout"})
		}
		if h.ApprovalPolicy == "" && h.DynamicApproval != nil {
			h.ApprovalPolicy = ApprovalPolicyDynamic
		}
		switch h.ApprovalPolicy {
		case "", ApprovalPolicyNever, ApprovalPolicyAlways:
			if h.DynamicApproval != nil {
				return nil, errors.NewService("invalid-profile", 400, "", map[string]any{"field": "humanInteraction.approvalPolicy"})
			}
		case ApprovalPolicyDynamic:
			if h.DynamicApproval == nil {
				return nil, errors.NewService("invalid-profile", 400, "", map[string]any{"field": "humanInteraction.approvalPolicy"})
			}
		default:
			return nil, errors.NewService("invalid-profile", 400, "", map[string]any{"field": "humanInteraction.approvalPolicy"})
		}
		h.AskTimeoutMS = cloneUint64Ptr(h.AskTimeoutMS)
		h.ApprovalTimeoutMS = cloneUint64Ptr(h.ApprovalTimeoutMS)
		normHITL = &h
	}

	// ToolPool
	var normToolPool *ToolPoolConfig
	if opts.ToolPool != nil {
		tp := *opts.ToolPool
		if tp.Mode == "" {
			tp.Mode = ToolPoolLocked
		}
		if !tp.Mode.IsValid() {
			return nil, errors.NewService("invalid-profile", 400, "", map[string]any{"field": "toolPool.mode"})
		}
		if tp.DynamicDelivery == "" {
			tp.DynamicDelivery = ToolDeliveryDeferred
		}
		if !tp.DynamicDelivery.IsValid() {
			return nil, errors.NewService("invalid-profile", 400, "", map[string]any{"field": "toolPool.dynamicDelivery"})
		}
		if tp.Discovery == "" {
			tp.Discovery = ToolDiscoveryAuto
		}
		if !tp.Discovery.IsValid() {
			return nil, errors.NewService("invalid-profile", 400, "", map[string]any{"field": "toolPool.discovery"})
		}
		seenPat := make(map[string]struct{}, len(tp.Groups))
		normGroups := make([]string, 0, len(tp.Groups))
		for _, pat := range tp.Groups {
			if !IsValidGroupPattern(pat) {
				return nil, errors.NewService("invalid-profile", 400, "", map[string]any{
					"field":   "toolPool.groups",
					"pattern": pat,
				})
			}
			if _, dup := seenPat[pat]; !dup {
				seenPat[pat] = struct{}{}
				normGroups = append(normGroups, pat)
			}
		}
		tp.Groups = normGroups
		normToolPool = &tp
	}

	// Knowledge
	var normKnowledge *KnowledgeOptions
	if opts.Knowledge != nil {
		k := *opts.Knowledge
		if k.Disclosure == "" {
			k.Disclosure = SkillDisclosureAuto
		}
		if !k.Disclosure.IsValid() {
			return nil, errors.NewService("invalid-profile", 400, "", map[string]any{"field": "knowledge.disclosure"})
		}
		if v, ok := k.CatalogBudgetTokens.Value(); ok {
			if v < 1 || uint64(v) > util.MaxSafeInt {
				return nil, errors.NewService("invalid-profile", 400, "", map[string]any{"field": "knowledge.catalogBudgetTokens"})
			}
		}
		seenDef := make(map[string]struct{}, len(k.DefaultSkills))
		normDef := make([]string, 0, len(k.DefaultSkills))
		for _, sid := range k.DefaultSkills {
			if !IsValidSkillID(sid) {
				return nil, errors.NewService("invalid-profile", 400, "", map[string]any{
					"field":   "knowledge.defaultSkills",
					"skillId": sid,
				})
			}
			if _, dup := seenDef[sid]; !dup {
				seenDef[sid] = struct{}{}
				normDef = append(normDef, sid)
			}
		}
		seenPat := make(map[string]struct{}, len(k.AllowedSkills))
		normAllowedSkills := make([]string, 0, len(k.AllowedSkills))
		for _, pat := range k.AllowedSkills {
			if !IsValidSkillPattern(pat) {
				return nil, errors.NewService("invalid-profile", 400, "", map[string]any{
					"field":   "knowledge.allowedSkills",
					"pattern": pat,
				})
			}
			if _, dup := seenPat[pat]; !dup {
				seenPat[pat] = struct{}{}
				normAllowedSkills = append(normAllowedSkills, pat)
			}
		}
		k.StaticText = cloneStringPtr(k.StaticText)
		k.DefaultSkills = normDef
		k.AllowedSkills = normAllowedSkills
		normKnowledge = &k
	}

	// Context & Limits
	if err := ValidateContextOptions(opts.Context, ""); err != nil {
		return nil, err
	}
	if err := validateProfileLimits(opts.Limits); err != nil {
		return nil, err
	}

	normContext := cloneContextOptions(opts.Context)
	normLimits := cloneProfileLimits(opts.Limits)

	return &ProfileDefinition{
		ID:                 opts.ID,
		Instructions:       opts.Instructions,
		InstructionPresets: maps.Clone(opts.InstructionPresets),
		Models: ProfileModelsOptions{
			Default:         opts.Models.Default,
			Allowed:         normAllowed,
			DefaultEffort:   opts.Models.DefaultEffort,
			MaxOutputTokens: cloneUint64Ptr(opts.Models.MaxOutputTokens),
		},
		Tools:            slices.Clone(opts.Tools),
		DeferredTools:    slices.Clone(opts.DeferredTools),
		ToolPool:         normToolPool,
		Completion:       comp,
		Retention:        retention,
		Delegation:       normDelegation,
		ToolScheduling:   normSched,
		Background:       normBG,
		HumanInteraction: normHITL,
		Knowledge:        normKnowledge,
		Context:          normContext,
		TaskBoard:        normTaskBoard,
		Limits:           normLimits,
	}, nil
}

func validateProfileLimits(l ProfileLimits) error {
	checkPosU64 := func(v *uint64, field string) error {
		if v != nil && (*v < 1 || *v > util.MaxSafeInt) {
			return errors.NewService("invalid-profile", 400, "", map[string]any{"field": field})
		}
		return nil
	}
	if err := checkPosU64(l.MaxTurnSteps, "limits.maxTurnSteps"); err != nil {
		return err
	}
	if err := checkPosU64(l.MaxTurnModelCalls, "limits.maxTurnModelCalls"); err != nil {
		return err
	}
	if err := checkPosU64(l.MaxTurnToolCalls, "limits.maxTurnToolCalls"); err != nil {
		return err
	}
	if err := checkPosU64(l.TurnDurationMS, "limits.turnDurationMs"); err != nil {
		return err
	}
	if l.MaxQueuedInputs != nil && (*l.MaxQueuedInputs < 1 || uint64(*l.MaxQueuedInputs) > util.MaxSafeInt) {
		return errors.NewService("invalid-profile", 400, "", map[string]any{"field": "limits.maxQueuedInputs"})
	}
	if err := checkPosU64(l.StreamIdleTimeoutMS, "limits.streamIdleTimeoutMs"); err != nil {
		return err
	}
	if err := checkPosU64(l.ToolExecutionTimeoutMS, "limits.toolExecutionTimeoutMs"); err != nil {
		return err
	}
	if err := checkPosU64(l.MaxSessionTokens, "limits.maxSessionTokens"); err != nil {
		return err
	}
	return ValidateModelRetry(l.ModelRetry, "")
}

func cloneUint64Ptr(p *uint64) *uint64 {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

func cloneUint32Ptr(p *uint32) *uint32 {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

func cloneIntPtr(p *int) *int {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

func cloneFloat64Ptr(p *float64) *float64 {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

func cloneBoolPtr(p *bool) *bool {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

func cloneStringPtr(p *string) *string {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

func cloneContextOptions(c *ContextOptions) *ContextOptions {
	if c == nil {
		return nil
	}
	out := &ContextOptions{
		HeadroomTokens:         cloneUint64Ptr(c.HeadroomTokens),
		ToolOutputContextRatio: cloneFloat64Ptr(c.ToolOutputContextRatio),
		MaxToolOutputBytes:     cloneIntPtr(c.MaxToolOutputBytes),
	}
	if c.Recall != nil {
		out.Recall = &RecallConfig{
			MaxPageBytes:  cloneIntPtr(c.Recall.MaxPageBytes),
			SpineMaxBytes: cloneIntPtr(c.Recall.SpineMaxBytes),
		}
	}
	if c.Compaction != nil {
		out.Compaction = &CompactionOptions{
			Prompt:                 strings.TrimSpace(c.Compaction.Prompt),
			BackgroundTriggerRatio: cloneFloat64Ptr(c.Compaction.BackgroundTriggerRatio),
			BlockingLimitRatio:     cloneFloat64Ptr(c.Compaction.BlockingLimitRatio),
			Model:                  c.Compaction.Model,
			ToolsMode:              c.Compaction.ToolsMode,
			MaxOutputTokens:        cloneUint64Ptr(c.Compaction.MaxOutputTokens),
			Effort:                 c.Compaction.Effort,
		}
	}
	return out
}

func cloneProfileLimits(l ProfileLimits) ProfileLimits {
	out := ProfileLimits{
		MaxTurnSteps:           cloneUint64Ptr(l.MaxTurnSteps),
		MaxTurnModelCalls:      cloneUint64Ptr(l.MaxTurnModelCalls),
		MaxTurnToolCalls:       cloneUint64Ptr(l.MaxTurnToolCalls),
		TurnDurationMS:         cloneUint64Ptr(l.TurnDurationMS),
		MaxQueuedInputs:        cloneIntPtr(l.MaxQueuedInputs),
		StreamIdleTimeoutMS:    cloneUint64Ptr(l.StreamIdleTimeoutMS),
		ToolExecutionTimeoutMS: cloneUint64Ptr(l.ToolExecutionTimeoutMS),
		MaxSessionTokens:       cloneUint64Ptr(l.MaxSessionTokens),
	}
	if l.ModelRetry != nil {
		out.ModelRetry = &ModelRetryOptions{
			MaxAttempts:      cloneUint32Ptr(l.ModelRetry.MaxAttempts),
			InitialDelayMS:   cloneUint64Ptr(l.ModelRetry.InitialDelayMS),
			MaxDelayMS:       cloneUint64Ptr(l.ModelRetry.MaxDelayMS),
			RetryOnMidStream: cloneBoolPtr(l.ModelRetry.RetryOnMidStream),
		}
	}
	return out
}
