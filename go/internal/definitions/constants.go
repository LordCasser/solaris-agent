package definitions

import (
	"math"
	"slices"
	"strings"
)

// ReasoningEfforts is the canonical ordered list of cross-language reasoning effort tiers.
var ReasoningEfforts = []string{
	"none",
	"minimal",
	"low",
	"medium",
	"high",
	"xhigh",
	"max",
}

// IsReasoningEffort reports whether s is a valid canonical reasoning effort tier.
func IsReasoningEffort(s string) bool {
	return slices.Contains(ReasoningEfforts, s)
}

// DefaultThinkingBudgets maps each non-none reasoning effort tier to its default thinking token budget.
var DefaultThinkingBudgets = map[string]uint64{
	"minimal": 1_024,
	"low":     2_048,
	"medium":  4_096,
	"high":    8_192,
	"xhigh":   16_384,
	"max":     32_768,
}

// Tool output adaptive sizing constants (exact parity with TypeScript / Python / Rust).
const (
	ToolOutputBytesPerToken         = 4
	DefaultToolOutputContextRatio   = 0.10
	MaxToolOutputContextRatio       = 0.50
	MinToolOutputBytes              = 8_192
	MinConfiguredMaxToolOutputBytes = 4_096
	MaxToolOutputBytes              = 262_144
	DefaultFallbackToolOutputBytes  = 65_536
	BatchToolOutputTotalCapBytes    = 393_216
	MinBatchPerCallOutputBytes      = 1_024
	ErrorContentMaxBytes            = 8_192
	BatchToolOutputFloorBytes       = 16_384
	maxBatchToolOutputContextRatio  = 0.30
)

// Model retry default and hard ceiling constants (`Profile.limits.modelRetry`).
const (
	DefaultModelRetryMaxAttempts    uint32 = 4
	MaxModelRetryMaxAttempts        uint32 = 10
	DefaultModelRetryInitialDelayMS uint64 = 500
	MaxModelRetryInitialDelayMS     uint64 = 60_000
	DefaultModelRetryMaxDelayMS     uint64 = 30_000
	MaxModelRetryMaxDelayMS         uint64 = 300_000
	DefaultModelRetryOnMidStream    bool   = true
)

// Compaction, completion, interaction, TaskBoard, and tool defaults.
const (
	DefaultAskTimeoutMS            uint64  = 300_000
	DefaultApprovalTimeoutMS       uint64  = 300_000
	DefaultBackgroundTriggerRatio  float64 = 0.75
	DefaultBlockingLimitRatio      float64 = 0.95
	DefaultMaxSettleBounces        int     = 5
	DefaultTaskBoardVisibility             = TaskBoardVisibilityTree
	DefaultTaskBoardStaleSteps     int     = 4
	DefaultTaskBoardMaxItems       int     = 24
	DefaultToolForegroundTimeoutMS uint64  = 15_000
	DefaultToolMaxLifetimeMS       uint64  = 1_800_000

	// Canonical cross-language defaults for registered domain tools (matches OpenSpec & TS/Rust/Python).
	DefaultToolKind  = "custom"
	DefaultToolGroup = "default"
)

// Recall pagination and compaction anchor `<unit_spine>` sizing constants (`Profile.Context.Recall`).
const (
	DefaultRecallMaxPageBytes  = 16_384
	MinRecallMaxPageBytes      = 2_048
	MaxRecallMaxPageBytes      = 65_536
	DefaultRecallSpineMaxBytes = 2_048
	MaxRecallSpineMaxBytes     = 8_192
)

// Layer7NoticeNames lists transient trailing runtime event notices folded by protocol adapters.
var Layer7NoticeNames = []string{
	"task_board_notice",
	"tool_changes_notice",
}

// CollaborationToolNames lists the 8 built-in cross-conversation collaboration tools in canonical Segment 2 order.
var CollaborationToolNames = []string{
	"conversation_spawn",
	"conversation_configure",
	"conversation_cancel",
	"conversation_terminate",
	"conversation_observe",
	"conversation_ask",
	"conversation_delegate",
	"conversation_send",
}

// ReservedToolNames is the cross-language 32-entry superset of built-in runtime tools and native event symbols.
var ReservedToolNames = []string{
	"submit_turn_output",
	"read_artifact",
	"recall_context",
	"search_tools",
	"search_skills",
	"load_skill",
	"read_skill_resource",
	"conversation_spawn",
	"conversation_configure",
	"conversation_cancel",
	"conversation_terminate",
	"conversation_observe",
	"conversation_ask",
	"conversation_delegate",
	"conversation_send",
	"background_task",
	"ask_user",
	"task_board",
	"conversation_consulted",
	"conversation_inbox_delivery",
	"delegation_assigned",
	"delegation_settled",
	"compacted_context_anchor",
	"route_handoff",
	"tool_scheduling_results",
	"strict_mode_nudge",
	"task_board_settle_reminder",
	"completion_settle_feedback",
	"task_board_notice",
	"tool_changes_notice",
	"completion_gate_reminder",
	"completion_output_required",
}

// IsReservedToolName reports whether name is reserved by the SDK (either in ReservedToolNames
// or within the reserved `conversation_` collaboration namespace).
func IsReservedToolName(name string) bool {
	return slices.Contains(ReservedToolNames, name) || strings.HasPrefix(name, "conversation_")
}

// ResolveSingleToolOutputLimit resolves the dynamic single-call inline tool output byte limit
// from active model contextTokens (<= 0 means unknown) and optional ContextOptions using
// exact IEEE-754 float64 arithmetic matching Rust/TS/Python.
func ResolveSingleToolOutputLimit(contextTokens int, profileContext *ContextOptions) int {
	ratio := DefaultToolOutputContextRatio
	ceiling := MaxToolOutputBytes
	if profileContext != nil {
		if profileContext.ToolOutputContextRatio != nil {
			r := *profileContext.ToolOutputContextRatio
			if !math.IsNaN(r) && !math.IsInf(r, 0) && r > 0 && r <= MaxToolOutputContextRatio {
				ratio = r
			}
		}
		if profileContext.MaxToolOutputBytes != nil {
			m := *profileContext.MaxToolOutputBytes
			if m >= MinConfiguredMaxToolOutputBytes && m <= MaxToolOutputBytes {
				ceiling = m
			}
		}
	}
	if contextTokens > 0 {
		windowBytes := saturatingMulInt(contextTokens, ToolOutputBytesPerToken)
		floorBytes := max(MinBatchPerCallOutputBytes, min(MinToolOutputBytes, ceiling, windowBytes))
		rawF := math.Floor(float64(contextTokens) * ratio * float64(ToolOutputBytesPerToken))
		var raw int
		if !math.IsNaN(rawF) && !math.IsInf(rawF, 0) && rawF >= 0 {
			if rawF >= float64(math.MaxInt) {
				raw = math.MaxInt
			} else {
				raw = int(rawF)
			}
		}
		return min(ceiling, max(floorBytes, raw))
	}
	return min(ceiling, DefaultFallbackToolOutputBytes)
}

// ResolveToolOutputLimit resolves the per-call inline tool output byte limit for a batch of
// batchSize parallel calls using exact IEEE-754 float64 arithmetic matching Rust/TS/Python.
func ResolveToolOutputLimit(contextTokens int, profileContext *ContextOptions, batchSize int) int {
	singleLimit := ResolveSingleToolOutputLimit(contextTokens, profileContext)
	if batchSize <= 1 {
		return singleLimit
	}
	ratio := DefaultToolOutputContextRatio
	ceiling := MaxToolOutputBytes
	if profileContext != nil {
		if profileContext.ToolOutputContextRatio != nil {
			r := *profileContext.ToolOutputContextRatio
			if !math.IsNaN(r) && !math.IsInf(r, 0) && r > 0 && r <= MaxToolOutputContextRatio {
				ratio = r
			}
		}
		if profileContext.MaxToolOutputBytes != nil {
			m := *profileContext.MaxToolOutputBytes
			if m >= MinConfiguredMaxToolOutputBytes && m <= MaxToolOutputBytes {
				ceiling = m
			}
		}
	}
	var batchCap int
	if contextTokens > 0 {
		windowBytes := saturatingMulInt(contextTokens, ToolOutputBytesPerToken)
		batchFloor := max(
			MinBatchPerCallOutputBytes,
			min(BatchToolOutputFloorBytes, saturatingMulInt(ceiling, batchSize), windowBytes),
		)
		batchRatio := min(ratio*2.0, maxBatchToolOutputContextRatio)
		rawBatchF := math.Floor(float64(contextTokens) * batchRatio * float64(ToolOutputBytesPerToken))
		var rawBatch int
		if !math.IsNaN(rawBatchF) && !math.IsInf(rawBatchF, 0) && rawBatchF >= 0 {
			if rawBatchF >= float64(math.MaxInt) {
				rawBatch = math.MaxInt
			} else {
				rawBatch = int(rawBatchF)
			}
		}
		batchCap = min(BatchToolOutputTotalCapBytes, max(batchFloor, rawBatch))
	} else {
		batchCap = BatchToolOutputTotalCapBytes
	}
	perCallShare := max(MinBatchPerCallOutputBytes, batchCap/batchSize)
	return min(singleLimit, perCallShare)
}

func saturatingMulInt(a, b int) int {
	if a <= 0 || b <= 0 {
		return 0
	}
	if a > math.MaxInt/b {
		return math.MaxInt
	}
	return a * b
}
