package solarisagent

import (
	"maps"
	"slices"

	"github.com/LordCasser/solaris-agent/go/v2/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/v2/internal/llm"
	"github.com/LordCasser/solaris-agent/go/v2/internal/llm/wire"
	"github.com/LordCasser/solaris-agent/go/v2/internal/observation"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/collaboration"
	rtcontext "github.com/LordCasser/solaris-agent/go/v2/internal/runtime/context"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/errorpolicy"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/execution"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/host"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/interaction"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/sideband"
	"github.com/LordCasser/solaris-agent/go/v2/internal/server"
	"github.com/LordCasser/solaris-agent/go/v2/internal/session"
	"github.com/LordCasser/solaris-agent/go/v2/internal/storage"
	"github.com/LordCasser/solaris-agent/go/v2/internal/surface"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

// ==================== Schema, Runtime Event & Protocol Constants ====================

const (
	// SessionSchemaVersion is the persisted journal schema version (Schema v8).
	SessionSchemaVersion = records.SessionSchemaVersion

	// RootConversationID is the canonical root conversation identifier ("main").
	RootConversationID = records.RootConversationID

	// MaxConversationMetadataBytes caps serialized conversation metadata (16 KiB).
	MaxConversationMetadataBytes = records.MaxConversationMetadataBytes

	// MaxSessionMetadataBytes caps serialized session metadata (16 KiB).
	MaxSessionMetadataBytes = session.MaxSessionMetadataBytes

	// MaxPartialOutputTextBytes caps serialized inner JSON bytes retained across `"text"` blocks on a cancelled turn (64 KiB).
	MaxPartialOutputTextBytes = records.MaxPartialOutputTextBytes

	// MaxPartialOutputReasoningBytes caps serialized inner JSON bytes retained across `"reasoning"` blocks on a cancelled turn (32 KiB).
	MaxPartialOutputReasoningBytes = records.MaxPartialOutputReasoningBytes

	// MaxPartialOutputBlocks caps the total number of blocks retained on a cancelled turn's partialOutput (64).
	MaxPartialOutputBlocks = records.MaxPartialOutputBlocks

	// MaxStreamBytes is the declared per-model transport byte ceiling (64 MiB).
	MaxStreamBytes = definitions.MaxStreamBytes

	// ImplementationDescriptorVersion is the frozen structural implementation descriptor version (v8).
	ImplementationDescriptorVersion = surface.ImplementationDescriptorVersion
)

// Canonical runtime event kind constants (9 persistent + 3 transient).
const (
	EventConversationConsulted     = records.EventConversationConsulted
	EventConversationInboxDelivery = records.EventConversationInboxDelivery
	EventDelegationAssigned        = records.EventDelegationAssigned
	EventDelegationSettled         = records.EventDelegationSettled
	EventRouteHandoff              = records.EventRouteHandoff
	EventToolSchedulingResults     = records.EventToolSchedulingResults
	EventStrictModeNudge           = records.EventStrictModeNudge
	EventTaskBoardSettleReminder   = records.EventTaskBoardSettleReminder
	EventCompletionSettleFeedback  = records.EventCompletionSettleFeedback
	EventCompactedContextAnchor    = records.EventCompactedContextAnchor
	EventTaskBoardNotice           = records.EventTaskBoardNotice
	EventToolChangesNotice         = records.EventToolChangesNotice
)

// ReasoningFormat values allowed on ContentBlock when Type == "reasoning".
const (
	ReasoningFormatContent = records.ReasoningFormatContent
	ReasoningFormatSummary = records.ReasoningFormatSummary
)

// Tool output adaptive sizing constants (all 11 frozen cross-language constants).
const (
	ToolOutputBytesPerToken         = definitions.ToolOutputBytesPerToken
	DefaultToolOutputContextRatio   = definitions.DefaultToolOutputContextRatio
	MaxToolOutputContextRatio       = definitions.MaxToolOutputContextRatio
	MinToolOutputBytes              = definitions.MinToolOutputBytes
	MinConfiguredMaxToolOutputBytes = definitions.MinConfiguredMaxToolOutputBytes
	MaxToolOutputBytes              = definitions.MaxToolOutputBytes
	DefaultFallbackToolOutputBytes  = definitions.DefaultFallbackToolOutputBytes
	BatchToolOutputTotalCapBytes    = definitions.BatchToolOutputTotalCapBytes
	MinBatchPerCallOutputBytes      = definitions.MinBatchPerCallOutputBytes
	ErrorContentMaxBytes            = definitions.ErrorContentMaxBytes
	BatchToolOutputFloorBytes       = definitions.BatchToolOutputFloorBytes
)

// Model retry default and hard ceiling constants (`Profile.Limits.ModelRetry`).
const (
	DefaultModelRetryMaxAttempts    = definitions.DefaultModelRetryMaxAttempts
	MaxModelRetryMaxAttempts        = definitions.MaxModelRetryMaxAttempts
	DefaultModelRetryInitialDelayMS = definitions.DefaultModelRetryInitialDelayMS
	MaxModelRetryInitialDelayMS     = definitions.MaxModelRetryInitialDelayMS
	DefaultModelRetryMaxDelayMS     = definitions.DefaultModelRetryMaxDelayMS
	MaxModelRetryMaxDelayMS         = definitions.MaxModelRetryMaxDelayMS
	DefaultModelRetryOnMidStream    = definitions.DefaultModelRetryOnMidStream
)

// Compaction, completion, HITL interaction, TaskBoard, and tool defaults.
const (
	DefaultAskTimeoutMS            = definitions.DefaultAskTimeoutMS
	DefaultApprovalTimeoutMS       = definitions.DefaultApprovalTimeoutMS
	DefaultBackgroundTriggerRatio  = definitions.DefaultBackgroundTriggerRatio
	DefaultBlockingLimitRatio      = definitions.DefaultBlockingLimitRatio
	DefaultMaxSettleBounces        = definitions.DefaultMaxSettleBounces
	DefaultTaskBoardVisibility     = definitions.DefaultTaskBoardVisibility
	DefaultTaskBoardStaleSteps     = definitions.DefaultTaskBoardStaleSteps
	DefaultTaskBoardMaxItems       = definitions.DefaultTaskBoardMaxItems
	DefaultToolForegroundTimeoutMS = definitions.DefaultToolForegroundTimeoutMS
	DefaultToolMaxLifetimeMS       = definitions.DefaultToolMaxLifetimeMS
	DefaultToolKind                = definitions.DefaultToolKind
	DefaultToolGroup               = definitions.DefaultToolGroup
)

// Recall pagination and compaction anchor `<unit_spine>` sizing constants (`Profile.Context.Recall`).
const (
	DefaultRecallMaxPageBytes  = definitions.DefaultRecallMaxPageBytes
	MinRecallMaxPageBytes      = definitions.MinRecallMaxPageBytes
	MaxRecallMaxPageBytes      = definitions.MaxRecallMaxPageBytes
	DefaultRecallSpineMaxBytes = definitions.DefaultRecallSpineMaxBytes
	MaxRecallSpineMaxBytes     = definitions.MaxRecallSpineMaxBytes
)

// Agent Skills (`agentskills.io`) and SkillLoader constants.
const (
	MaxSkillIDBytes                 = definitions.MaxSkillIDBytes
	MaxSkillIDSegments              = definitions.MaxSkillIDSegments
	MaxSkillSegmentBytes            = definitions.MaxSkillSegmentBytes
	MaxSkillBodyBytes               = definitions.MaxSkillBodyBytes
	SkillInlineReceiptBytes         = definitions.SkillInlineReceiptBytes
	DefaultSkillCatalogBudgetTokens = definitions.DefaultSkillCatalogBudgetTokens
	DefaultMaxResourcesPerSkill     = definitions.DefaultMaxResourcesPerSkill
	DefaultDiscoverMaxDepth         = definitions.DefaultDiscoverMaxDepth
	DefaultDiscoverMaxDirectories   = definitions.DefaultDiscoverMaxDirectories
	MinSkillWatchPollIntervalMS     = surface.MinSkillWatchPollIntervalMS
	DefaultSkillWatchPollIntervalMS = surface.DefaultSkillWatchPollIntervalMS
	DefaultSkillWatchDebounceMS     = surface.DefaultSkillWatchDebounceMS
)

// Declarative storage default file and directory names.
const (
	DefaultLockFile    = storage.DefaultLockFile
	DefaultSessionsDir = storage.DefaultSessionsDir
	DefaultJournalFile = storage.DefaultJournalFile
)

// Observation pagination, artifact slicing, and WatchStream ring buffer constants.
const (
	DefaultReadArtifactBytes      = observation.DefaultReadArtifactBytes
	MaxReadArtifactBytes          = observation.MaxReadArtifactBytes
	DefaultMessagesPageLimit      = observation.DefaultMessagesPageLimit
	MaxMessagesPageLimit          = observation.MaxMessagesPageLimit
	DefaultSummariesLimit         = observation.DefaultSummariesLimit
	MaxSummariesLimit             = observation.MaxSummariesLimit
	DefaultPreviewChars           = observation.DefaultPreviewChars
	MaxPreviewChars               = observation.MaxPreviewChars
	MaxWatchQueueItems            = observation.MaxWatchQueueItems
	MaxWatchQueueBytes            = observation.MaxWatchQueueBytes
	DefaultWatchQueueItems        = observation.DefaultWatchQueueItems
	MinWatchQueueItems            = observation.MinWatchQueueItems
	MaxConfiguredWatchQueueItems  = observation.MaxConfiguredWatchQueueItems
	DefaultWatchQueueBytes        = observation.DefaultWatchQueueBytes
	MinWatchQueueBytes            = observation.MinWatchQueueBytes
	MaxConfiguredWatchQueueBytes  = observation.MaxConfiguredWatchQueueBytes
	MaxWatchToolRawArgumentsBytes = observation.MaxWatchToolRawArgumentsBytes
	MaxToolProgressSummaryChars   = observation.MaxToolProgressSummaryChars
	MaxToolFactsByRefs            = observation.MaxToolFactsByRefs
)

// Canonical WatchEvent `type` discriminants (18 event families / 19 discriminants).
const (
	WatchEventTypeSnapshot            = observation.WatchEventTypeSnapshot
	WatchEventTypeActivity            = observation.WatchEventTypeActivity
	WatchEventTypeDelta               = observation.WatchEventTypeDelta
	WatchEventTypeTurnStarted         = observation.WatchEventTypeTurnStarted
	WatchEventTypeTurnCompleted       = observation.WatchEventTypeTurnCompleted
	WatchEventTypeTurnFailed          = observation.WatchEventTypeTurnFailed
	WatchEventTypeTurnCancelled       = observation.WatchEventTypeTurnCancelled
	WatchEventTypeConversationState   = observation.WatchEventTypeConversationState
	WatchEventTypeConversationBinding = observation.WatchEventTypeConversationBinding
	WatchEventTypeTool                = observation.WatchEventTypeTool
	WatchEventTypeUsage               = observation.WatchEventTypeUsage
	WatchEventTypeAttemptRetry        = observation.WatchEventTypeAttemptRetry
	WatchEventTypeToolProgress        = observation.WatchEventTypeToolProgress
	WatchEventTypeInteraction         = observation.WatchEventTypeInteraction
	WatchEventTypeTaskBoard           = observation.WatchEventTypeTaskBoard
	WatchEventTypeCompactionStarted   = observation.WatchEventTypeCompactionStarted
	WatchEventTypeCompactionSettled   = observation.WatchEventTypeCompactionSettled
	WatchEventTypeToolsChanged        = observation.WatchEventTypeToolsChanged
	WatchEventTypeSkillsChanged       = observation.WatchEventTypeSkillsChanged
)

// Frozen canonical tables exported as defensive copies.
var (
	ReasoningEfforts            = slices.Clone(definitions.ReasoningEfforts)
	DefaultThinkingBudgets      = maps.Clone(definitions.DefaultThinkingBudgets)
	RuntimeEventKinds           = slices.Clone(records.RuntimeEventKinds)
	PersistentRuntimeEventKinds = slices.Clone(records.PersistentRuntimeEventKinds)
	TransientRuntimeEventKinds  = slices.Clone(records.TransientRuntimeEventKinds)
	Layer7NoticeNames           = slices.Clone(definitions.Layer7NoticeNames)
	ReservedToolNames           = slices.Clone(definitions.ReservedToolNames)
	CollaborationToolNames      = slices.Clone(definitions.CollaborationToolNames)
	ProviderTypes               = slices.Clone(definitions.ProviderTypes)
	ModelTransportOverrideKeys  = slices.Clone(definitions.ModelTransportOverrideKeys)
	DefaultSkillIgnoreDirs      = slices.Clone(definitions.DefaultSkillIgnoreDirs)
	AllWatchEventTypes          = slices.Clone(observation.AllWatchEventTypes)
	TaskBoardStatuses           = slices.Clone(records.TaskBoardStatuses)
	ImageMediaTypes             = slices.Clone(records.ImageMediaTypes)
	AcceptedPointKinds          = slices.Clone(records.AcceptedPointKinds)
	ErrInvalidEnvProxy          = wire.ErrInvalidEnvProxy
)

// ==================== Tri-State Override[T] & MetadataOverride ====================

// OverrideState distinguishes omitted (OverrideUnspecified), explicit null (OverrideClear),
// and explicit value (OverrideSet).
type OverrideState = definitions.OverrideState

const (
	OverrideUnspecified = definitions.OverrideUnspecified
	OverrideClear       = definitions.OverrideClear
	OverrideSet         = definitions.OverrideSet
)

// Override is a three-state patch value compatible with Go 1.24 `json:",omitzero"`.
// Its zero value is OverrideUnspecified.
type Override[T any] = definitions.Override[T]

// Unspecified returns an Override in the OverrideUnspecified state.
func Unspecified[T any]() Override[T] {
	return definitions.Unspecified[T]()
}

// Set returns an Override holding an explicit value v.
func Set[T any](v T) Override[T] {
	return definitions.Set(v)
}

// Clear returns an Override in the OverrideClear state (serializes as JSON null).
func Clear[T any]() Override[T] {
	return definitions.Clear[T]()
}

// OverrideValue returns an Override holding an explicit value v.
func OverrideValue[T any](v T) Override[T] {
	return definitions.Set(v)
}

// OverrideNull returns an Override representing an explicit JSON null reset.
func OverrideNull[T any]() Override[T] {
	return definitions.Clear[T]()
}

// MetadataOverrideState distinguishes parent metadata inheritance, explicit clearing, and replacement.
type MetadataOverrideState = definitions.MetadataOverrideState

const (
	MetadataInherit = definitions.MetadataInherit
	MetadataClear   = definitions.MetadataClear
	MetadataSet     = definitions.MetadataSet
)

// MetadataOverride is a three-state metadata directive returned inside SpawnResolution.
type MetadataOverride = definitions.MetadataOverride

// MetadataOverride constructors.
var (
	InheritMetadata = definitions.InheritMetadata
	ClearMetadata   = definitions.ClearMetadata
	SetMetadata     = definitions.SetMetadata
)

// ==================== Clock Hook ====================

// Clock supplies wall-clock timestamps and timer channels for persisted records and timeouts.
type Clock = util.Clock

// SystemClock is the default Clock backed by Go's wall clock and standard timers.
type SystemClock = util.SystemClock

// Clock management hooks for deterministic testing.
var (
	UseClock     = util.UseClock
	CurrentClock = util.CurrentClock
)

// ==================== Declarative Factories & Pure Helpers ====================

var (
	// Profile, tool, MCP, and provider declarations & validators.
	DefineProfile                = definitions.DefineProfile
	DefineTool                   = definitions.DefineTool
	DefineMCPTools               = definitions.DefineMCPTools
	ValidateProvider             = definitions.ValidateProvider
	ResolveEffectiveProvider     = definitions.ResolveEffectiveProvider
	ModelBindingHash             = definitions.ModelBindingHash
	SplitModel                   = definitions.SplitModel
	DefaultOutputLimitField      = definitions.DefaultOutputLimitField
	StripModelTransportOverrides = definitions.StripModelTransportOverrides
	LookupCatalogModel           = definitions.LookupCatalogModel
	IsReasoningEffort            = definitions.IsReasoningEffort
	IsReservedToolName           = definitions.IsReservedToolName
	IsValidGroupPattern          = definitions.IsValidGroupPattern
	IntersectGroupPatterns       = definitions.IntersectGroupPatterns
	MatchGroupPattern            = definitions.MatchGroupPattern
	MatchAnyGroupPattern         = definitions.MatchAnyGroupPattern
	CanonicalizeGroupPatterns    = definitions.CanonicalizeGroupPatterns
	DefaultToolPoolConfig        = definitions.DefaultToolPoolConfig
	DefaultTaskBoardConfig       = definitions.DefaultTaskBoardConfig
	ResolveModelRetry            = definitions.ResolveModelRetry
	TextPart                     = definitions.TextPart
	ImagePart                    = definitions.ImagePart

	// Adaptive tool output limits.
	ResolveSingleToolOutputLimit = definitions.ResolveSingleToolOutputLimit
	ResolveToolOutputLimit       = definitions.ResolveToolOutputLimit

	// Agent Skills parsing, discovery, and validators.
	DiscoverSkills           = surface.DiscoverSkills
	ParseSkillDir            = surface.ParseSkillDir
	ParseSkillMarkdown       = surface.ParseSkillMarkdown
	IsValidSkillID           = definitions.IsValidSkillID
	IsValidSkillPattern      = definitions.IsValidSkillPattern
	IsValidSkillPrefixFilter = definitions.IsValidSkillPrefixFilter
	MatchSkillPattern        = definitions.MatchSkillPattern
	IsValidSkillResourcePath = definitions.IsValidSkillResourcePath

	// LLM protocol estimation & proxy redaction.
	EstimateInputTokens = llm.EstimateInputTokens
	RedactProxyURL      = wire.RedactProxyURL

	// Storage, fallback policy, model error policy, and overrides constructors.
	DefaultStorageOptions        = storage.DefaultStorageOptions
	DefaultBindingFallbackPolicy = surface.DefaultBindingFallbackPolicy
	StrictBindingFallbackPolicy  = surface.StrictBindingFallbackPolicy
	CustomBindingFallbackPolicy  = surface.CustomBindingFallbackPolicy
	FallbackDecision             = surface.FallbackDecision
	RejectDecision               = surface.RejectDecision
	DefaultModelErrorPolicy      = errorpolicy.DefaultModelErrorPolicy
	CustomModelErrorPolicy       = errorpolicy.CustomModelErrorPolicy
	DefaultErrorDecision         = errorpolicy.DefaultErrorDecision
	RetryErrorDecision           = errorpolicy.RetryErrorDecision
	CompactAndRetryErrorDecision = errorpolicy.CompactAndRetryErrorDecision
	FailErrorDecision            = errorpolicy.FailErrorDecision
	EmptyOverridesLayer          = surface.EmptyOverridesLayer
	ParseToolOverrideState       = surface.ParseToolOverrideState

	// Directive behavior constructors and canonical parsers.
	BehaviorMessage           = session.BehaviorMessage
	BehaviorMessageParts      = session.BehaviorMessageParts
	BehaviorModel             = session.BehaviorModel
	BehaviorEffort            = session.BehaviorEffort
	BehaviorMaxOutputTokens   = session.BehaviorMaxOutputTokens
	BehaviorInstructionPreset = session.BehaviorInstructionPreset
	BehaviorInstructions      = session.BehaviorInstructions
	BehaviorSettlePolicy      = session.BehaviorSettlePolicy
	BehaviorTools             = session.BehaviorTools
	BehaviorAllowAskUser      = session.BehaviorAllowAskUser
	BehaviorSkills            = session.BehaviorSkills
	BehaviorTimeout           = session.BehaviorTimeout
	BehaviorMaxSessionTokens  = session.BehaviorMaxSessionTokens
	ParseDirectiveBehavior    = session.ParseDirectiveBehavior
	ParseDirectiveOptions     = session.ParseDirectiveOptions

	// Message pagination query builders.
	MessagesPageLatest   = observation.MessagesPageLatest
	MessagesPageBefore   = observation.MessagesPageBefore
	MessagesPageAfter    = observation.MessagesPageAfter
	MessagesPageAround   = observation.MessagesPageAround
	EncodeMessagesCursor = observation.EncodeMessagesCursor
)

// ==================== Storage Configuration Types (NO Journal / VolumeLock) ====================

type (
	StorageOptions   = storage.StorageOptions
	StorageLayout    = storage.StorageLayout
	StorageLockScope = storage.StorageLockScope
)

const (
	LayoutPerSessionDir = storage.LayoutPerSessionDir
	LayoutFlat          = storage.LayoutFlat
	LockScopeVolume     = storage.LockScopeVolume
	LockScopeSession    = storage.LockScopeSession
)

// ==================== LLM Protocol, Wire & Proxy Types ====================

type (
	Protocol                = wire.Protocol
	ModelStream             = wire.ModelStream
	ModelRequest            = wire.ModelRequest
	ModelEvent              = wire.ModelEvent
	EventKind               = wire.EventKind
	ModelTool               = wire.ModelTool
	ModelToolCall           = wire.ModelToolCall
	Usage                   = wire.Usage
	ProxyConfig             = wire.ProxyConfig
	ProxyMode               = wire.ProxyMode
	CustomProxyConfig       = wire.CustomProxyConfig
	TransportDiagnostic     = wire.TransportDiagnostic
	TransportDiagnosticSink = wire.TransportDiagnosticSink
)

const (
	ProxyNone           = wire.ProxyNone
	ProxyEnv            = wire.ProxyEnv
	ProxyCustom         = wire.ProxyCustom
	EventTextDelta      = wire.EventTextDelta
	EventReasoningDelta = wire.EventReasoningDelta
	EventToolCall       = wire.EventToolCall
	EventUsage          = wire.EventUsage
	EventDone           = wire.EventDone
	EventError          = wire.EventError
)

// ==================== Declarative Profile, Tool, MCP & Skill Types ====================

type (
	ProfileDefinition          = definitions.ProfileDefinition
	ProfileOptions             = definitions.ProfileOptions
	ProfileModelsOptions       = definitions.ProfileModelsOptions
	ProfileLimits              = definitions.ProfileLimits
	ContextOptions             = definitions.ContextOptions
	RecallConfig               = definitions.RecallConfig
	CompactionOptions          = definitions.CompactionOptions
	CompletionPolicy           = definitions.CompletionPolicy
	CompletionMode             = definitions.CompletionMode
	TurnValidationContext      = definitions.TurnValidationContext
	ValidationVerdict          = definitions.ValidationVerdict
	OutputValidateFn           = definitions.OutputValidateFn
	SettleCandidate            = definitions.SettleCandidate
	SettleCandidateKind        = definitions.SettleCandidateKind
	SettleProbeOptions         = definitions.SettleProbeOptions
	SettleProbeResult          = definitions.SettleProbeResult
	SettleProbeFn              = definitions.SettleProbeFn
	TurnSettleContext          = definitions.TurnSettleContext
	SettleAction               = definitions.SettleAction
	SettleDecision             = definitions.SettleDecision
	SettlePolicyFn             = definitions.SettlePolicyFn
	DelegationOptions          = definitions.DelegationOptions
	RetentionPolicy            = definitions.RetentionPolicy
	InheritSkillsMode          = definitions.InheritSkillsMode
	ToolPoolConfig             = definitions.ToolPoolConfig
	ToolPoolMode               = definitions.ToolPoolMode
	ToolDiscoveryMode          = definitions.ToolDiscoveryMode
	ToolSchedulingOptions      = definitions.ToolSchedulingOptions
	BackgroundOptions          = definitions.BackgroundOptions
	HumanInteractionOptions    = definitions.HumanInteractionOptions
	KnowledgeOptions           = definitions.KnowledgeOptions
	ModelRetryOptions          = definitions.ModelRetryOptions
	ResolvedModelRetry         = definitions.ResolvedModelRetry
	TaskBoardConfig            = definitions.TaskBoardConfig
	TaskBoardVisibility        = definitions.TaskBoardVisibility
	SidebandToolsMode          = definitions.SidebandToolsMode
	SpawnResolveContext        = definitions.SpawnResolveContext
	SpawnResolution            = definitions.SpawnResolution
	ResolveSpawnFn             = definitions.ResolveSpawnFn
	ConversationConfigurePatch = definitions.ConversationConfigurePatch

	ToolDefinition            = definitions.ToolDefinition
	ToolOptions               = definitions.ToolOptions
	ToolContext               = definitions.ToolContext
	ToolOwner                 = definitions.ToolOwner
	ToolDelivery              = definitions.ToolDelivery
	ToolStatus                = definitions.ToolStatus
	ToolBackground            = definitions.ToolBackground
	ToolGroupUpdate           = definitions.ToolGroupUpdate
	ToolExecuteFn             = definitions.ToolExecuteFn
	ToolParseFn               = definitions.ToolParseFn
	ToolToModelFn             = definitions.ToolToModelFn
	ToolToModelPartsFn        = definitions.ToolToModelPartsFn
	ApprovalPolicy            = definitions.ApprovalPolicy
	ApprovalDecision          = definitions.ApprovalDecision
	ApprovalDecisionStatus    = definitions.ApprovalDecisionStatus
	ApprovalEvaluationContext = definitions.ApprovalEvaluationContext
	DynamicApprovalFn         = definitions.DynamicApprovalFn
	ContentPart               = definitions.ContentPart

	MCPClient            = definitions.MCPClient
	MCPConnector         = definitions.MCPConnector
	MCPConnection        = definitions.MCPConnection
	MCPToolSource        = definitions.MCPToolSource
	MCPToolSourceOptions = definitions.MCPToolSourceOptions
	MCPToolListing       = definitions.MCPToolListing
	MCPToolPage          = definitions.MCPToolPage
	MCPCallResult        = definitions.MCPCallResult
	MCPContent           = definitions.MCPContent

	SkillDefinition          = definitions.SkillDefinition
	SkillSummary             = definitions.SkillSummary
	SkillResourceEntry       = definitions.SkillResourceEntry
	SkillResourceKind        = definitions.SkillResourceKind
	SkillDisclosureMode      = definitions.SkillDisclosureMode
	SkillDiagnosticSeverity  = definitions.SkillDiagnosticSeverity
	SkillDiscoveryDiagnostic = definitions.SkillDiscoveryDiagnostic
	SkillValidationMode      = definitions.SkillValidationMode
	SkillIDStrategy          = definitions.SkillIDStrategy
	SkillDuplicatePolicy     = definitions.SkillDuplicatePolicy
	ParseSkillOptions        = definitions.ParseSkillOptions
	DiscoverSkillsOptions    = definitions.DiscoverSkillsOptions
	ParsedSkill              = definitions.ParsedSkill
	DiscoveredSkill          = definitions.DiscoveredSkill
	SkillMarkdownParseResult = definitions.SkillMarkdownParseResult
	SkillDirParseResult      = definitions.SkillDirParseResult
	SkillDiscoveryResult     = definitions.SkillDiscoveryResult
)

const (
	CompletionModeOpen          = definitions.CompletionModeOpen
	CompletionModeStrict        = definitions.CompletionModeStrict
	CompletionModeCollaborative = definitions.CompletionModeCollaborative

	RetentionPersistent = definitions.RetentionPersistent
	RetentionEphemeral  = definitions.RetentionEphemeral

	SidebandToolsInherit  = definitions.SidebandToolsInherit
	SidebandToolsDisabled = definitions.SidebandToolsDisabled

	ToolPoolLocked  = definitions.ToolPoolLocked
	ToolPoolDynamic = definitions.ToolPoolDynamic

	ToolDiscoveryAuto   = definitions.ToolDiscoveryAuto
	ToolDiscoveryAlways = definitions.ToolDiscoveryAlways

	InheritSkillsNone      = definitions.InheritSkillsNone
	InheritSkillsIntersect = definitions.InheritSkillsIntersect

	TaskBoardVisibilitySelf      = definitions.TaskBoardVisibilitySelf
	TaskBoardVisibilityAncestors = definitions.TaskBoardVisibilityAncestors
	TaskBoardVisibilityTree      = definitions.TaskBoardVisibilityTree

	SettleCandidateReply    = definitions.SettleCandidateReply
	SettleCandidateContract = definitions.SettleCandidateContract

	SettleActionSettle   = definitions.SettleActionSettle
	SettleActionContinue = definitions.SettleActionContinue
	SettleActionPause    = definitions.SettleActionPause

	ToolOwnerSystem     = definitions.ToolOwnerSystem
	ToolOwnerRegistered = definitions.ToolOwnerRegistered

	ToolDeliveryEager    = definitions.ToolDeliveryEager
	ToolDeliveryDeferred = definitions.ToolDeliveryDeferred

	ToolStatusActive            = definitions.ToolStatusActive
	ToolStatusDeferred          = definitions.ToolStatusDeferred
	ToolStatusNarrowedByBinding = definitions.ToolStatusNarrowedByBinding
	ToolStatusDisabledBySession = definitions.ToolStatusDisabledBySession
	ToolStatusDisabledByServer  = definitions.ToolStatusDisabledByServer
	ToolStatusOutsidePool       = definitions.ToolStatusOutsidePool

	ApprovalPolicyNever   = definitions.ApprovalPolicyNever
	ApprovalPolicyAlways  = definitions.ApprovalPolicyAlways
	ApprovalPolicyDynamic = definitions.ApprovalPolicyDynamic

	ApprovalDecisionAllow           = definitions.ApprovalDecisionAllow
	ApprovalDecisionDeny            = definitions.ApprovalDecisionDeny
	ApprovalDecisionRequireApproval = definitions.ApprovalDecisionRequireApproval

	SkillDisclosureAuto       = definitions.SkillDisclosureAuto
	SkillDisclosureInline     = definitions.SkillDisclosureInline
	SkillDisclosureSearchOnly = definitions.SkillDisclosureSearchOnly

	SkillResourceScript    = definitions.SkillResourceScript
	SkillResourceReference = definitions.SkillResourceReference
	SkillResourceAsset     = definitions.SkillResourceAsset
	SkillResourceOther     = definitions.SkillResourceOther

	SkillDiagnosticWarning = definitions.SkillDiagnosticWarning
	SkillDiagnosticError   = definitions.SkillDiagnosticError

	SkillValidationLenient = definitions.SkillValidationLenient
	SkillValidationStrict  = definitions.SkillValidationStrict

	SkillIDStrategyRelativePath = definitions.SkillIDStrategyRelativePath
	SkillIDStrategyName         = definitions.SkillIDStrategyName

	SkillDuplicateFirstWins = definitions.SkillDuplicateFirstWins
	SkillDuplicateLastWins  = definitions.SkillDuplicateLastWins
	SkillDuplicateError     = definitions.SkillDuplicateError
)

// ==================== Surface, Model Defaults, Fallback & SkillLoader DTOs ====================

type (
	ModelDefaultsSnapshot   = surface.ModelDefaultsSnapshot
	ProfileModelDefaults    = surface.ProfileModelDefaults
	ModelCapabilitySummary  = surface.ModelCapabilitySummary
	BindingFallbackPolicy   = surface.BindingFallbackPolicy
	BindingFallbackMode     = surface.BindingFallbackMode
	BindingFallbackPhase    = surface.BindingFallbackPhase
	BindingFallbackReason   = surface.BindingFallbackReason
	BindingFallbackAction   = surface.BindingFallbackAction
	BindingFallbackContext    = surface.BindingFallbackContext
	BindingFallbackDecision   = surface.BindingFallbackDecision
	BindingFallbackFn         = surface.BindingFallbackFn
	ModelErrorPolicy          = errorpolicy.ModelErrorPolicy
	ModelErrorPolicyMode      = errorpolicy.ModelErrorPolicyMode
	ModelErrorAction          = errorpolicy.ModelErrorAction
	ModelErrorPurpose         = errorpolicy.ModelErrorPurpose
	ModelProtocol             = errorpolicy.ModelProtocol
	DefaultModelErrorDecision = errorpolicy.DefaultModelErrorDecision
	ModelErrorDecision        = errorpolicy.ModelErrorDecision
	ModelErrorSnapshot        = errorpolicy.ModelErrorSnapshot
	ModelErrorContext         = errorpolicy.ModelErrorContext
	ModelErrorPolicyFn        = errorpolicy.ModelErrorPolicyFn
	ServerToolEntry           = surface.ServerToolEntry
	SessionToolEntry        = surface.SessionToolEntry
	ToolListFilter          = surface.ToolListFilter
	OverrideScope           = surface.OverrideScope
	ToolOverrideState       = surface.ToolOverrideState
	OverridesLayer          = surface.OverridesLayer
	SessionOverridesPatch   = surface.SessionOverridesPatch
	SessionOverridesView    = surface.SessionOverridesView
	UpdateSurfacePatch      = surface.UpdateSurfacePatch
	UpdateSurfaceResult     = surface.UpdateSurfaceResult
	SkillLoaderOptions      = surface.SkillLoaderOptions
	SkillWatchOptions       = surface.SkillWatchOptions
	SkillReloadEvent        = surface.SkillReloadEvent
	SkillReloadResult       = surface.SkillReloadResult
	SkillTransformFn        = surface.SkillTransformFn
	SkillReloadCallbackFn   = surface.SkillReloadCallbackFn
	ImplementationInfo      = surface.ImplementationInfo
)

const (
	PhaseSurfaceUpdate = surface.PhaseSurfaceUpdate
	PhaseOpen          = surface.PhaseOpen
	PhaseRebind        = surface.PhaseRebind
	PhaseRewind        = surface.PhaseRewind
	PhaseExecution     = surface.PhaseExecution

	ReasonModelUnavailable  = surface.ReasonModelUnavailable
	ReasonEffortUnsupported = surface.ReasonEffortUnsupported

	BindingFallbackModeFallback = surface.BindingFallbackModeFallback
	BindingFallbackModeStrict   = surface.BindingFallbackModeStrict
	BindingFallbackModeCustom   = surface.BindingFallbackModeCustom

	BindingFallbackActionFallback = surface.BindingFallbackActionFallback
	BindingFallbackActionReject   = surface.BindingFallbackActionReject

	ModelErrorPolicyModeDefault = errorpolicy.ModelErrorPolicyModeDefault
	ModelErrorPolicyModeCustom  = errorpolicy.ModelErrorPolicyModeCustom

	ModelErrorActionDefault         = errorpolicy.ModelErrorActionDefault
	ModelErrorActionRetry           = errorpolicy.ModelErrorActionRetry
	ModelErrorActionCompactAndRetry = errorpolicy.ModelErrorActionCompactAndRetry
	ModelErrorActionFail            = errorpolicy.ModelErrorActionFail

	ModelErrorPurposeTurn       = errorpolicy.ModelErrorPurposeTurn
	ModelErrorPurposeSideband   = errorpolicy.ModelErrorPurposeSideband
	ModelErrorPurposeProbe      = errorpolicy.ModelErrorPurposeProbe
	ModelErrorPurposeCompaction = errorpolicy.ModelErrorPurposeCompaction

	ModelProtocolChatCompletions   = errorpolicy.ModelProtocolChatCompletions
	ModelProtocolOpenAIResponses   = errorpolicy.ModelProtocolOpenAIResponses
	ModelProtocolAnthropicMessages = errorpolicy.ModelProtocolAnthropicMessages

	OverrideScopeNone    = surface.OverrideScopeNone
	OverrideScopeServer  = surface.OverrideScopeServer
	OverrideScopeSession = surface.OverrideScopeSession
	OverrideScopeMemory  = surface.OverrideScopeMemory

	ToolOverrideDisabled = surface.ToolOverrideDisabled
	ToolOverrideEnabled  = surface.ToolOverrideEnabled
	ToolOverrideInherit  = surface.ToolOverrideInherit
)

// ==================== Records & Pure DTOs ====================

type (
	ContentBlock               = records.ContentBlock
	PartialOutputBlock         = records.PartialOutputBlock
	TurnPartialOutput          = records.TurnPartialOutput
	TurnRecord                 = records.TurnRecord
	ConversationRecord         = records.ConversationRecord
	ConversationCreator        = records.ConversationCreator
	ConversationLifecycle      = records.ConversationLifecycle
	ConversationToolPool       = records.ConversationToolPool
	ActiveBinding              = records.ActiveBinding
	PauseReason                = records.PauseReason
	DelegationRecord           = records.DelegationRecord
	DelegationKind             = records.DelegationKind
	DelegationStatus           = records.DelegationStatus
	DelegationOutcome          = records.DelegationOutcome
	DelegationError            = records.DelegationError
	TaskBoardRecord            = records.TaskBoardRecord
	TaskBoardItem              = records.TaskBoardItem
	TaskBoardStatus            = records.TaskBoardStatus
	TaskBoardSummary           = records.TaskBoardSummary
	InteractionRecord          = records.InteractionRecord
	InteractionKind            = records.InteractionKind
	InteractionStatus          = records.InteractionStatus
	InteractionTimeoutBehavior = records.InteractionTimeoutBehavior
	InteractionResolution      = records.InteractionResolution
	RuntimeEventSpec           = records.RuntimeEventSpec
	RuntimeEventRecord         = records.RuntimeEventRecord
	CompactionViewRecord       = records.CompactionViewRecord
	CompactionViewEntry        = records.CompactionViewEntry
	CompactionUnitRange        = records.CompactionUnitRange
	StoredMessagePart          = records.StoredMessagePart
	StoredMessage              = records.StoredMessage
	StoredToolCallEntry        = records.StoredToolCallEntry
	SessionMetaRecord          = records.SessionMetaRecord
	InboxRecord                = records.InboxRecord
	PostToInboxWakeMode        = records.PostToInboxWakeMode
	UsageQuery                 = records.UsageQuery
	UsageReport                = records.UsageReport
	UsageSnapshotMeta          = records.UsageSnapshotMeta
	UsageTotals                = records.UsageTotals
	UsageTokens                = records.UsageTokens
	UsageMetric                = records.UsageMetric
	UsageCache                 = records.UsageCache
	UsageModelGroup            = records.UsageModelGroup
	UsagePurposeGroup          = records.UsagePurposeGroup
	UsageConversationGroup     = records.UsageConversationGroup
	UsageSnapshot              = records.UsageSnapshot
	MessageSummary             = records.MessageSummary
)

const (
	LifecycleIdle   = records.LifecycleIdle
	LifecycleActive = records.LifecycleActive
	LifecyclePaused = records.LifecyclePaused
	LifecycleClosed = records.LifecycleClosed

	PauseReasonUserInterrupt       = records.PauseReasonUserInterrupt
	PauseReasonQuotaPaused         = records.PauseReasonQuotaPaused
	PauseReasonHostPause           = records.PauseReasonHostPause
	PauseReasonImplementationDrift = records.PauseReasonImplementationDrift

	DelegationKindSpawn    = records.DelegationKindSpawn
	DelegationKindDelegate = records.DelegationKindDelegate

	DelegationStatusQueued    = records.DelegationStatusQueued
	DelegationStatusRunning   = records.DelegationStatusRunning
	DelegationStatusCompleted = records.DelegationStatusCompleted
	DelegationStatusFailed    = records.DelegationStatusFailed
	DelegationStatusCancelled = records.DelegationStatusCancelled
	DelegationStatusClosed    = records.DelegationStatusClosed
	DelegationStatusPaused    = records.DelegationStatusPaused

	TaskBoardStatusPending    = records.TaskBoardStatusPending
	TaskBoardStatusInProgress = records.TaskBoardStatusInProgress
	TaskBoardStatusDone       = records.TaskBoardStatusDone
	TaskBoardStatusBlocked    = records.TaskBoardStatusBlocked
	TaskBoardStatusSkipped    = records.TaskBoardStatusSkipped

	InteractionKindAskUser      = records.InteractionKindAskUser
	InteractionKindToolApproval = records.InteractionKindToolApproval

	InteractionStatusPending   = records.InteractionStatusPending
	InteractionStatusResolved  = records.InteractionStatusResolved
	InteractionStatusExpired   = records.InteractionStatusExpired
	InteractionStatusCancelled = records.InteractionStatusCancelled

	InteractionTimeoutReturnNotice = records.InteractionTimeoutReturnNotice
	InteractionTimeoutFailTool     = records.InteractionTimeoutFailTool
	InteractionTimeoutDenyAndFail  = records.InteractionTimeoutDenyAndFail

	PostToInboxWakeAlways   = records.PostToInboxWakeAlways
	PostToInboxWakeIfActive = records.PostToInboxWakeIfActive
	PostToInboxWakeNever    = records.PostToInboxWakeNever
)

// ==================== Runtime, Observation & Session DTOs ====================

type (
	TurnPhase                   = execution.TurnPhase
	ReActPhase                  = execution.TurnPhase
	DirectiveControl            = execution.DirectiveControl
	CompactOptions              = execution.CompactOptions
	CompactResult               = execution.CompactResult
	RecoverResult               = execution.RecoverResult
	ProbeOptions                = sideband.ProbeOptions
	SidebandOutput              = sideband.SidebandOutput
	SidebandResult              = sideband.SidebandResult
	SnapshotView                = sideband.SnapshotView
	ContextUnit                 = rtcontext.ContextUnit
	ContextUnitKind             = rtcontext.ContextUnitKind
	IndexedMessage              = rtcontext.IndexedMessage
	PostToInboxDelivery         = collaboration.PostToInboxDelivery
	InteractionFilter           = interaction.PendingFilter
	InteractionSubscribeOptions = interaction.SubscribeOptions
	ImplementationStatus        = host.ImplementationStatus

	WatchEvent              = observation.WatchEvent
	WatchServerOptions      = observation.WatchServerOptions
	ActivityView            = observation.ActivityView
	ToolFact                = map[string]any
	BranchRef               = observation.BranchRef
	SessionView             = observation.SessionView
	InspectorSessionView    = observation.InspectorSessionView
	SessionSummary          = observation.SessionSummary
	SessionSummaryStatus    = observation.SessionSummaryStatus
	BranchSummary           = observation.BranchSummary
	MessagesPage            = observation.MessagesPage
	MessagesPageMode        = observation.MessagesPageMode
	MessagesPageQuery       = observation.MessagesPageQuery
	MessagesPageOptions     = observation.MessagesPageOptions
	MessageSummaryPage      = observation.MessageSummaryPage
	MessageSummariesOptions = observation.MessageSummariesOptions
	ToolFactsOptions        = observation.ToolFactsOptions
	ToolFactsByRefsOptions  = observation.ToolFactsByRefsOptions
	ToolFactsByRefsResult   = observation.ToolFactsByRefsResult
	ArtifactKind            = observation.ArtifactKind
	ArtifactSourceKind      = observation.ArtifactSourceKind
	ArtifactSource          = observation.ArtifactSource
	ArtifactSlice           = observation.ArtifactSlice
	ReadArtifactOptions     = observation.ReadArtifactOptions

	CredentialResolverFn        = server.CredentialResolverFn
	CreateSessionOptions        = server.CreateSessionOptions
	OpenSessionOptions          = server.OpenSessionOptions
	ForkSessionOptions          = server.ForkSessionOptions
	CreateConversationOptions   = session.CreateConversationOptions
	ConfigureConversationPatch  = session.ConfigureConversationPatch
	ConfigureConversationResult = session.ConfigureConversationResult
	TerminateConversationResult = session.TerminateConversationResult
	DirectiveOptions            = session.DirectiveOptions
	DirectiveBehavior           = session.DirectiveBehavior
	DirectiveResult             = session.DirectiveResult
	SubmitOptions               = session.SubmitOptions
	SteerOptions                = session.SteerOptions
	InterruptOptions            = session.InterruptOptions
	CancelOptions               = session.CancelOptions
	ResumeResult                = session.ResumeResult
	RebindOptions               = session.RebindOptions
	RewindOptions               = session.RewindOptions
	ExpectedHead                = session.ExpectedHead
	RewindResult                = session.RewindResult
	SafePointsOptions           = session.SafePointsOptions
	SafePointsPage              = session.SafePointsPage
	SafePointEntry              = session.SafePointEntry
	SetOverridesOptions         = session.SetOverridesOptions
	UpdateMetadataOptions       = session.UpdateMetadataOptions
	WatchOptions                = session.WatchOptions
	ContextView                 = session.ContextView
	ContextBudgetView           = session.ContextBudgetView
	PostToInboxOptions          = session.PostToInboxOptions
)

const (
	PhaseIdle            = execution.PhaseIdle
	PhaseBoundaryCommit  = execution.PhaseBoundaryCommit
	PhaseBlockingCompact = execution.PhaseBlockingCompact
	PhaseSampling        = execution.PhaseSampling
	PhaseBatchAdmit      = execution.PhaseBatchAdmit
	PhaseCoalescing      = execution.PhaseCoalescing
	PhaseSuspendedWait   = execution.PhaseSuspendedWait
	PhasePairReceipts    = execution.PhasePairReceipts
	PhaseCompletionGate  = execution.PhaseCompletionGate
	PhasePaused          = execution.PhasePaused
	PhaseClosed          = execution.PhaseClosed

	DirectiveFollowUp  = execution.DirectiveFollowUp
	DirectiveSteer     = execution.DirectiveSteer
	DirectiveInterrupt = execution.DirectiveInterrupt
	DirectiveCancel    = execution.DirectiveCancel

	UnitKindUser         = rtcontext.UnitKindUser
	UnitKindAssistant    = rtcontext.UnitKindAssistant
	UnitKindToolExchange = rtcontext.UnitKindToolExchange
	UnitKindCompaction   = rtcontext.UnitKindCompaction
	UnitKindEvent        = rtcontext.UnitKindEvent

	PostToInboxDeliveryWokeIdleTurn     = collaboration.PostToInboxDeliveryWokeIdleTurn
	PostToInboxDeliveryQueuedActiveTurn = collaboration.PostToInboxDeliveryQueuedActiveTurn
	PostToInboxDeliveryQueuedIdle       = collaboration.PostToInboxDeliveryQueuedIdle
	PostToInboxDeliveryQueuedPaused     = collaboration.PostToInboxDeliveryQueuedPaused

	SessionSummaryStatusOK                = observation.SessionSummaryStatusOK
	SessionSummaryStatusUnsupportedSchema = observation.SessionSummaryStatusUnsupportedSchema
	SessionSummaryStatusCorrupt           = observation.SessionSummaryStatusCorrupt

	MessagesPageModeLatest = observation.MessagesPageModeLatest
	MessagesPageModeBefore = observation.MessagesPageModeBefore
	MessagesPageModeAfter  = observation.MessagesPageModeAfter
	MessagesPageModeAround = observation.MessagesPageModeAround

	ArtifactKindJSON   = observation.ArtifactKindJSON
	ArtifactKindText   = observation.ArtifactKindText
	ArtifactKindBinary = observation.ArtifactKindBinary

	ArtifactSourceToolContinuation = observation.ArtifactSourceToolContinuation
	ArtifactSourceToolEvidence     = observation.ArtifactSourceToolEvidence
	ArtifactSourceToolArguments    = observation.ArtifactSourceToolArguments
	ArtifactSourceToolPrepared     = observation.ArtifactSourceToolPrepared
	ArtifactSourceResponseBody     = observation.ArtifactSourceResponseBody
	ArtifactSourceToolImage        = observation.ArtifactSourceToolImage
	ArtifactSourceMessageImage     = observation.ArtifactSourceMessageImage
)
