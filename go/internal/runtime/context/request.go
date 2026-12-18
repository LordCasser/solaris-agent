package rtcontext

import (
	"cmp"
	"math"

	"github.com/LordCasser/solaris-agent/go/v2/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/llm/estimate"
	"github.com/LordCasser/solaris-agent/go/v2/internal/llm/projection"
	"github.com/LordCasser/solaris-agent/go/v2/internal/llm/wire"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/taskboard"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/tools"
	"github.com/LordCasser/solaris-agent/go/v2/internal/storage"
	"github.com/LordCasser/solaris-agent/go/v2/internal/surface"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

// Layer7Notice represents one transient trailing Layer 7 runtime event notice
// (canonical fixed order: `[task_board_notice, tool_changes_notice]`).
type Layer7Notice struct {
	Event   string         `json:"event"`
	Content string         `json:"content"`
	Meta    map[string]any `json:"meta,omitempty"`
}

// ComputeHeadroomTokens computes context headroom tokens:
//
//	override ?? min(contextTokens/4, max(1024, ceil(contextTokens * 0.05)))
func ComputeHeadroomTokens(contextTokens uint64, override *uint64) uint64 {
	if override != nil {
		return *override
	}
	fivePct := uint64(math.Ceil(float64(contextTokens) * 0.05))
	return min(contextTokens/4, max(uint64(1_024), fivePct))
}

// ContextBudgetInput supplies model window limits, raw static estimate, compaction ratios,
// and optional Journal coordinates for L4 O(1) upward input calibration.
type ContextBudgetInput struct {
	ContextTokens          uint64
	MaxOutputTokens        uint64
	HeadroomOverride       *uint64
	BackgroundTriggerRatio *float64
	BlockingLimitRatio     *float64
	RawEstimate            uint64
	// CalibrationRatio optionally supplies a pre-computed calibration ratio (> 0);
	// when <= 0 and Journal != nil, resolved via ResolveInputTokenCalibrationRatio.
	CalibrationRatio                  float64
	Journal                           *storage.Journal
	BranchID                          string
	ConversationID                    string
	Model                             string
	ModelBindingHash                  string
	ActiveCompactionCoveredThroughSeq uint64
}

// ContextBudgetProjection holds the calibrated context budget breakdown and compaction watermarks.
type ContextBudgetProjection struct {
	ContextTokens           uint64  `json:"contextTokens"`
	ReservedOutputTokens    uint64  `json:"reservedOutputTokens"`
	HeadroomTokens          uint64  `json:"headroomTokens"`
	AvailableInputBudget    uint64  `json:"availableInputBudget"`
	RawEstimate             uint64  `json:"rawEstimatedInputTokens"`
	CalibrationRatio        float64 `json:"calibrationRatio"`
	CalibratedEstimate      uint64  `json:"estimatedInputTokens"`
	RemainingInputTokens    int64   `json:"remainingInputTokens"`
	Ratio                   float64 `json:"ratio"`
	BackgroundTriggerTokens uint64  `json:"softTriggerTokens"`
	BlockingLimitTokens     uint64  `json:"blockingTriggerTokens"`
	ShouldBackgroundCompact bool    `json:"shouldBackgroundCompact"`
	ShouldBlockingCompact   bool    `json:"shouldBlockingCompact"`
	IsOverBudget            bool    `json:"isOverBudget"`
}

// ProjectContextBudget computes calibrated input token usage, available input budget,
// background (0.75) and blocking (0.95) compaction watermarks, and threshold booleans.
func ProjectContextBudget(input ContextBudgetInput) ContextBudgetProjection {
	headroom := ComputeHeadroomTokens(input.ContextTokens, input.HeadroomOverride)
	avail := uint64(1)
	if input.ContextTokens > input.MaxOutputTokens && input.ContextTokens-input.MaxOutputTokens > headroom {
		avail = input.ContextTokens - input.MaxOutputTokens - headroom
	}

	bgRatio := definitions.DefaultBackgroundTriggerRatio
	if input.BackgroundTriggerRatio != nil {
		r := *input.BackgroundTriggerRatio
		if !math.IsNaN(r) && !math.IsInf(r, 0) && r > 0 && r < 1 {
			bgRatio = r
		}
	}
	blkRatio := definitions.DefaultBlockingLimitRatio
	if input.BlockingLimitRatio != nil {
		r := *input.BlockingLimitRatio
		if !math.IsNaN(r) && !math.IsInf(r, 0) && r > 0 && r < 1 {
			blkRatio = r
		}
	}

	bgTrigger := max(uint64(1), uint64(float64(avail)*bgRatio))
	blkLimit := max(uint64(1), uint64(float64(avail)*blkRatio))

	calRatio := 1.0
	if input.CalibrationRatio > 0 && !math.IsNaN(input.CalibrationRatio) && !math.IsInf(input.CalibrationRatio, 0) {
		calRatio = min(max(input.CalibrationRatio, 1.0), MaxCalibrationRatio)
	} else if input.Journal != nil {
		calRatio = ResolveInputTokenCalibrationRatio(
			input.Journal,
			input.BranchID,
			input.ConversationID,
			input.Model,
			input.ModelBindingHash,
			input.ActiveCompactionCoveredThroughSeq,
		)
	}

	calibrated := ApplyInputCalibration(input.RawEstimate, calRatio)
	var remaining int64
	if avail >= calibrated {
		diff := avail - calibrated
		if diff > math.MaxInt64 {
			remaining = math.MaxInt64
		} else {
			remaining = int64(diff)
		}
	} else {
		diff := calibrated - avail
		if diff > math.MaxInt64 {
			remaining = math.MinInt64
		} else {
			remaining = -int64(diff)
		}
	}
	usageRatio := float64(calibrated) / float64(avail)

	return ContextBudgetProjection{
		ContextTokens:           input.ContextTokens,
		ReservedOutputTokens:    input.MaxOutputTokens,
		HeadroomTokens:          headroom,
		AvailableInputBudget:    avail,
		RawEstimate:             input.RawEstimate,
		CalibrationRatio:        calRatio,
		CalibratedEstimate:      calibrated,
		RemainingInputTokens:    remaining,
		Ratio:                   usageRatio,
		BackgroundTriggerTokens: bgTrigger,
		BlockingLimitTokens:     blkLimit,
		ShouldBackgroundCompact: calibrated >= bgTrigger,
		ShouldBlockingCompact:   calibrated >= blkLimit,
		IsOverBudget:            calibrated > avail,
	}
}

// BuildLayer7Notices computes the unified ordered transient Layer 7 tail notices
// (`[task_board_notice, tool_changes_notice]`) using zero-pread TaskBoard metadata and O(1)
// last-turn announcedToolPool lookup.
func BuildLayer7Notices(
	j *storage.Journal,
	cid string,
	profile *definitions.ProfileDefinition,
	compView *records.CompactionViewRecord,
	currAnnouncedPool surface.AnnouncedToolPool,
	hasSearchTools bool,
) ([]Layer7Notice, error) {
	var notices []Layer7Notice
	if j != nil && profile != nil && profile.TaskBoard != nil {
		board, err := taskboard.LoadBoard(j, cid)
		if err != nil {
			return nil, err
		}
		staleSteps := definitions.DefaultTaskBoardStaleSteps
		if profile.TaskBoard.StaleStepsReminder != nil {
			staleSteps = *profile.TaskBoard.StaleStepsReminder
		}
		slots := j.ActiveConversationMessagesMeta(cid)
		if tb := taskboard.ComputeTaskBoardNoticeFromMeta(board, slots, compView, staleSteps); tb != nil {
			notices = append(notices, Layer7Notice{
				Event:   records.EventTaskBoardNotice,
				Content: tb.Content,
				Meta: map[string]any{
					"reason": string(tb.Reason),
					"rev":    tb.Rev,
				},
			})
		}
	}

	if j != nil {
		prevRaw, err := j.FindLastCommittedTurnAnnouncedPoolJSON(cid)
		if err != nil {
			return nil, err
		}
		prevPool := AnnouncedToolPoolFromMap(prevRaw)
		if content, ok := FormatToolChangesFromPools(prevPool, currAnnouncedPool, hasSearchTools); ok {
			notices = append(notices, Layer7Notice{
				Event:   records.EventToolChangesNotice,
				Content: content,
			})
		}
	}
	return notices, nil
}

// AppendLayer7Notices appends transient Layer 7 notices as trailing native `role: "event"`
// messages ready for L2 `projection.StripTrailingLayer7Notices`.
func AppendLayer7Notices(messages []map[string]any, notices []Layer7Notice) []map[string]any {
	if len(notices) == 0 {
		return messages
	}
	out := make([]map[string]any, 0, len(messages)+len(notices))
	out = append(out, messages...)
	for _, n := range notices {
		entry := map[string]any{
			"role":    "event",
			"event":   n.Event,
			"content": n.Content,
		}
		if len(n.Meta) > 0 {
			entry["meta"] = util.DeepCloneJSON(n.Meta)
		}
		out = append(out, entry)
	}
	return out
}

// AssembleRequestInput carries all inputs needed to assemble a frozen outbound wire.ModelRequest
// and compute its calibrated ContextBudgetProjection.
type AssembleRequestInput struct {
	Surface             *surface.EffectiveSurface
	Snapshot            *surface.HostSurfaceSnapshot
	Profile             *definitions.ProfileDefinition
	Conversation        *records.ConversationRecord
	Provider            map[string]any
	ModelEntry          map[string]any
	ModelKey            string
	ModelBindingHash    string
	Effort              *string
	MaxOutputTokens     *uint64
	ToolEval            *surface.ToolPoolEvalResult
	ToolChoice          string
	ToolsMode           definitions.SidebandToolsMode
	ResponseFormat      map[string]any
	Credential          string
	StreamIdleTimeoutMS uint64
	RawMessages         []map[string]any
	CompactionView      *records.CompactionViewRecord
	StagedEvents        []records.RuntimeEventRecord
	SchedulingMessages  []map[string]any
	Layer7Notices       []Layer7Notice
	TrailingMessages    []map[string]any
	CustomInstructions  string
	ArtifactsDir        string
	// SkipImageHydration defers loading offloaded image artifacts from ArtifactsDir so budget
	// computation, compaction prefix fitting, and locked request assembly perform ZERO disk I/O
	// under SessionCore.mu; callers hydrate the returned request messages unlocked via
	// HydrateModelMessages before RunModelAttempt.
	SkipImageHydration bool
	Journal            *storage.Journal
	BranchID           string
	CalibrationRatio   float64
}

// AssembleModelRequest assembles the exact wire.ModelRequest (8-layer system prompt, compacted
// view + tail messages + staged/scheduling/Layer 7 transient notices, 4-segment outbound tools,
// ActiveModelKey, ActiveModelBindingHash, effective effort/maxOutputTokens), estimates static
// tokens via L2 `estimate.EstimateInputTokens`, and projects the calibrated context budget.
func AssembleModelRequest(input AssembleRequestInput) (wire.ModelRequest, ContextBudgetProjection, error) {
	effSurface := input.Surface
	if effSurface == nil && input.Snapshot != nil {
		effSurface = surface.SingleEffectiveSurface(input.Snapshot)
	}

	var convBinding *records.ActiveBinding
	var convID string
	stagedEvents := input.StagedEvents
	if input.Conversation != nil {
		bCopy := input.Conversation.ActiveBinding
		convBinding = &bCopy
		convID = input.Conversation.ConversationID
		if stagedEvents == nil && len(input.Conversation.StagedEvents) > 0 {
			stagedEvents = input.Conversation.StagedEvents
		}
	}

	modelKey := input.ModelKey
	if modelKey == "" && convBinding != nil {
		modelKey = convBinding.Model
	}
	if modelKey == "" && input.Profile != nil {
		modelKey = input.Profile.Models.Default
	}

	effProvider := input.Provider
	entry := input.ModelEntry
	bindingHash := input.ModelBindingHash

	if (effProvider == nil || entry == nil || bindingHash == "") && effSurface != nil && effSurface.Core != nil && modelKey != "" {
		if cat, ok := effSurface.Core.ModelCatalog[modelKey]; ok {
			if effProvider == nil {
				effProvider, _ = util.DeepCloneJSON(cat.EffectiveProvider).(map[string]any)
			}
			if entry == nil {
				entry, _ = util.DeepCloneJSON(cat.Entry).(map[string]any)
			}
			if bindingHash == "" {
				bindingHash = cat.ModelBindingHash
			}
		} else if prov, ent, err := definitions.LookupCatalogModel(effSurface.Providers(), modelKey); err == nil {
			if effProvider == nil {
				effProvider = definitions.ResolveEffectiveProvider(prov, ent)
			}
			if entry == nil {
				entry = definitions.StripModelTransportOverrides(ent)
			}
			if bindingHash == "" {
				bindingHash, _ = definitions.ModelBindingHash(modelKey, prov, ent)
			}
		}
	}
	if entry == nil {
		return wire.ModelRequest{}, ContextBudgetProjection{}, errors.NewService("invalid-model", 400, "", map[string]any{"model": modelKey})
	}
	if effProvider != nil {
		effProvider = definitions.ResolveEffectiveProvider(effProvider, entry)
	}
	if bindingHash == "" && modelKey != "" && effProvider != nil {
		bindingHash, _ = definitions.ModelBindingHash(modelKey, effProvider, entry)
	}

	wireModel := cmp.Or(
		projection.StringField(entry, "wireModelId"),
		projection.StringField(entry, "id"),
		modelKey,
	)

	entryMax := EntryMaxOutputTokens(entry)
	var resolvedMaxOut uint64
	switch {
	case input.MaxOutputTokens != nil:
		resolvedMaxOut = max(min(*input.MaxOutputTokens, entryMax), uint64(1))
	case convBinding != nil && convBinding.MaxOutputTokens != nil:
		resolvedMaxOut = max(min(*convBinding.MaxOutputTokens, entryMax), uint64(1))
	case input.Profile != nil && input.Profile.Models.MaxOutputTokens != nil:
		resolvedMaxOut = max(min(*input.Profile.Models.MaxOutputTokens, entryMax), uint64(1))
	default:
		resolvedMaxOut = max(entryMax, uint64(1))
	}

	var reasoningEffort string
	if input.Effort != nil {
		reasoningEffort = *input.Effort
	} else if eff := ResolveEffectiveEffort(convBinding, input.Profile, entry); eff != nil {
		reasoningEffort = *eff
	}

	var activeTools []*definitions.ToolDefinition
	var activeDomainTools []*definitions.ToolDefinition
	var sysInput SystemPromptInput
	if effSurface != nil {
		if ws := effSurface.WorkspaceInstructions(); ws != nil {
			sysInput.WorkspaceInstructions = *ws
		}
		sysInput.SurfaceSkills = effSurface.Skills()
	}
	sysInput.Profile = input.Profile
	sysInput.ActiveBinding = convBinding
	sysInput.CustomInstructions = input.CustomInstructions

	if input.ToolEval != nil {
		activeTools = input.ToolEval.Tools
		activeDomainTools = make([]*definitions.ToolDefinition, 0,
			len(input.ToolEval.Segment1CoreEager)+len(input.ToolEval.Segment3DynamicEager)+len(input.ToolEval.Segment4AdmittedDeferred))
		activeDomainTools = append(activeDomainTools, input.ToolEval.Segment1CoreEager...)
		activeDomainTools = append(activeDomainTools, input.ToolEval.Segment3DynamicEager...)
		activeDomainTools = append(activeDomainTools, input.ToolEval.Segment4AdmittedDeferred...)

		sysInput.ActiveTools = activeTools
		sysInput.ActiveDomainTools = activeDomainTools
		sysInput.CanSpawn = input.ToolEval.CanSpawn
		sysInput.CanConfigure = input.ToolEval.CanConfigure
		sysInput.CanManageChildren = input.ToolEval.CanManageChildren
		sysInput.CanComm = input.ToolEval.CanComm
		sysInput.HasSubmitOutput = input.ToolEval.HasSubmitOutput
		sysInput.HasRecallContext = (input.ToolEval.HasRecallContext || HasCompactEntry(input.CompactionView)) && input.ToolsMode != definitions.SidebandToolsDisabled
		sysInput.HasAskUser = input.ToolEval.HasAskUser
		sysInput.HasSearchTools = input.ToolEval.HasSearchTools && input.ToolsMode != definitions.SidebandToolsDisabled
		sysInput.EffectiveDeferredPool = input.ToolEval.EffectiveDeferredPool
		sysInput.HasTaskBoard = input.ToolEval.HasTaskBoard
		sysInput.SchedulingLimit = input.ToolEval.SchedulingLimit
	} else if input.Profile != nil {
		sysInput.HasTaskBoard = input.Profile.TaskBoard != nil
		sysInput.HasSubmitOutput = input.Profile.Completion.Mode == definitions.CompletionModeStrict ||
			input.Profile.Completion.Mode == definitions.CompletionModeCollaborative
		sysInput.HasRecallContext = HasCompactEntry(input.CompactionView) && input.ToolsMode != definitions.SidebandToolsDisabled
		if convBinding != nil {
			sysInput.HasAskUser = convBinding.AllowAskUser
		}
	} else {
		sysInput.HasRecallContext = HasCompactEntry(input.CompactionView) && input.ToolsMode != definitions.SidebandToolsDisabled
	}

	sysPrompt := AssembleSystemPrompt(sysInput)

	var wireTools []wire.ModelTool
	var effectiveToolChoice string
	if input.ToolsMode != definitions.SidebandToolsDisabled && len(activeTools) > 0 {
		wireTools = make([]wire.ModelTool, 0, len(activeTools))
		for _, tdef := range activeTools {
			if tdef == nil {
				continue
			}
			paramsCopy, _ := util.DeepCloneJSON(tdef.Parameters).(map[string]any)
			wireTools = append(wireTools, wire.ModelTool{
				Name:        tdef.Name,
				Description: tdef.Description,
				Parameters:  paramsCopy,
			})
		}
		if len(wireTools) > 0 {
			effectiveToolChoice = input.ToolChoice
		}
	}

	spineMaxBytes := definitions.DefaultRecallSpineMaxBytes
	if input.Profile != nil {
		spineMaxBytes = input.Profile.Context.EffectiveRecallSpineMaxBytes()
	}
	projected := ProjectEffectiveMessagesWithSpine(input.RawMessages, input.CompactionView, stagedEvents, spineMaxBytes)
	supportsImage := tools.ModelSupportsImage(entry)
	projOpts := ProjectOptions{
		ArtifactsDir:           input.ArtifactsDir,
		SupportsImage:          supportsImage,
		SkipImageHydration:     input.SkipImageHydration,
		ActiveModelKey:         modelKey,
		ActiveModelBindingHash: bindingHash,
	}
	wireMsgs, err := ProjectMessagesForModelWithOptions(projected, projOpts)
	if err != nil {
		return wire.ModelRequest{}, ContextBudgetProjection{}, err
	}
	if len(input.SchedulingMessages) > 0 {
		schedProjected, err := ProjectMessagesForModelWithOptions(input.SchedulingMessages, projOpts)
		if err != nil {
			return wire.ModelRequest{}, ContextBudgetProjection{}, err
		}
		wireMsgs = append(wireMsgs, schedProjected...)
	}
	if len(input.Layer7Notices) > 0 {
		wireMsgs = AppendLayer7Notices(wireMsgs, input.Layer7Notices)
	}
	if len(input.TrailingMessages) > 0 {
		trailingProjected, err := ProjectMessagesForModelWithOptions(input.TrailingMessages, projOpts)
		if err != nil {
			return wire.ModelRequest{}, ContextBudgetProjection{}, err
		}
		wireMsgs = append(wireMsgs, trailingProjected...)
	}
	if input.ToolsMode == definitions.SidebandToolsDisabled {
		wireMsgs = FoldToolHistoryToText(wireMsgs)
	}

	var respFormat map[string]any
	if input.ResponseFormat != nil {
		respFormat, _ = util.DeepCloneJSON(input.ResponseFormat).(map[string]any)
	}

	req := wire.ModelRequest{
		Provider:               effProvider,
		Entry:                  entry,
		Model:                  wireModel,
		ActiveModelKey:         modelKey,
		ActiveModelBindingHash: bindingHash,
		System:                 sysPrompt,
		Messages:               wireMsgs,
		Tools:                  wireTools,
		ToolChoice:             effectiveToolChoice,
		MaxOutputTokens:        resolvedMaxOut,
		ReasoningEffort:        reasoningEffort,
		ResponseFormat:         respFormat,
		Credential:             input.Credential,
		StreamIdleTimeoutMS:    input.StreamIdleTimeoutMS,
	}

	rawEst, err := estimate.EstimateInputTokens(req)
	if err != nil {
		return wire.ModelRequest{}, ContextBudgetProjection{}, err
	}

	var headroomOverride *uint64
	var bgRatio, blkRatio *float64
	if input.Profile != nil && input.Profile.Context != nil {
		headroomOverride = input.Profile.Context.HeadroomTokens
		if input.Profile.Context.Compaction != nil {
			bgRatio = input.Profile.Context.Compaction.BackgroundTriggerRatio
			blkRatio = input.Profile.Context.Compaction.BlockingLimitRatio
		}
	}
	var activeCompCoveredSeq uint64
	if input.CompactionView != nil {
		activeCompCoveredSeq = input.CompactionView.CoveredThroughSeq
	}
	branchID := input.BranchID
	if branchID == "" && input.Conversation != nil {
		branchID = input.Conversation.ActiveBranchID
	}

	budget := ProjectContextBudget(ContextBudgetInput{
		ContextTokens:                     EntryContextTokens(entry),
		MaxOutputTokens:                   resolvedMaxOut,
		HeadroomOverride:                  headroomOverride,
		BackgroundTriggerRatio:            bgRatio,
		BlockingLimitRatio:                blkRatio,
		RawEstimate:                       rawEst,
		CalibrationRatio:                  input.CalibrationRatio,
		Journal:                           input.Journal,
		BranchID:                          branchID,
		ConversationID:                    convID,
		Model:                             modelKey,
		ModelBindingHash:                  bindingHash,
		ActiveCompactionCoveredThroughSeq: activeCompCoveredSeq,
	})

	return req, budget, nil
}
