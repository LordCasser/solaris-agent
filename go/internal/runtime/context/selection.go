// Package rtcontext implements Solaris Go SDK's L4.2 context management layer:
// dynamic input token calibration policy, unified birth binding & effective effort resolution,
// 8-layer deterministic system prompt assembly, closed ContextUnit partitioning,
// OpenAI strict-schema compaction planning & O(log N) prefix fitting, protocol-aware
// ModelRequest & budget projection, row-budgeted late scheduling projection, and recall helpers.
//
// Layer 4, subRank 2: imports ONLY stdlib, L0 (errors, util), L1 (definitions, records),
// L2 (storage, llm/projection, llm/wire, llm/estimate), L3 (surface), and L4.0 leaf packages
// (prompts, taskboard, tools). Never imports host, interaction, sideband, collaboration,
// execution, or L5.
package rtcontext

import (
	"math"
	"slices"

	"github.com/LordCasser/solaris-agent/go/v2/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	"github.com/LordCasser/solaris-agent/go/v2/internal/storage"
	"github.com/LordCasser/solaris-agent/go/v2/internal/surface"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

const (
	// MinCalibrationRawTokens is the minimum uncalibrated static input token estimate
	// eligible for upward dynamic input token calibration (4,096 tokens).
	MinCalibrationRawTokens uint64 = 4_096

	// MaxCalibrationRatio is the upper clamp for upward dynamic input token calibration (2.5x).
	MaxCalibrationRatio = 2.5

	defaultEntryMaxOutputTokens uint64 = 4_096
	defaultEntryContextTokens   uint64 = 128_000
)

// ResolveInputTokenCalibrationRatio computes the O(1) L4 upward dynamic input token calibration
// ratio for (branchID, cid, model, modelBindingHash) over L2 physical storage slots.
//
// Returns clamp(actualInput / rawEst, 1.0, MaxCalibrationRatio) iff:
//  1. A confirmed turn attempt sample exists for (branchID, cid) matching model,
//  2. sample.RequestCommitSeq > max(activeCompactionCoveredThroughSeq, ActiveCompactionCommitSeq),
//  3. sample.RawEst >= MinCalibrationRawTokens (4,096),
//  4. sample.ActualInput > 0 and sample.ActualInput > sample.RawEst,
//  5. sample.ModelBindingHash matches modelBindingHash when both are non-empty;
//
// otherwise returns 1.0.
func ResolveInputTokenCalibrationRatio(
	j *storage.Journal,
	branchID string,
	cid string,
	model string,
	modelBindingHash string,
	activeCompactionCoveredThroughSeq uint64,
) float64 {
	if j == nil || cid == "" || model == "" {
		return 1.0
	}
	// Pass empty hash to L2 so L4 applies the cross-language both-non-empty same-origin hash gate.
	slot, ok := j.LatestConfirmedTurnAttemptSample(branchID, cid, model, "")
	if !ok || slot == nil {
		return 1.0
	}

	compCommitSeq := j.ActiveCompactionCommitSeq(branchID, cid)
	barrier := max(activeCompactionCoveredThroughSeq, compCommitSeq)
	if slot.RequestCommitSeq <= barrier {
		return 1.0
	}
	if slot.RawEst < MinCalibrationRawTokens {
		return 1.0
	}
	if slot.ModelBindingHash != "" && modelBindingHash != "" && slot.ModelBindingHash != modelBindingHash {
		return 1.0
	}
	if slot.ActualInput == 0 || slot.ActualInput <= slot.RawEst {
		return 1.0
	}

	ratio := float64(slot.ActualInput) / float64(slot.RawEst)
	if math.IsNaN(ratio) || math.IsInf(ratio, 0) || ratio <= 1.0 {
		return 1.0
	}
	return min(ratio, MaxCalibrationRatio)
}

// ApplyInputCalibration scales a raw static input token estimate upward by ratio using ceil
// whenever ratio > 1.0; returns raw verbatim for ratio <= 1.0 or non-finite values.
func ApplyInputCalibration(raw uint64, ratio float64) uint64 {
	if raw == 0 || math.IsNaN(ratio) || math.IsInf(ratio, 0) || ratio <= 1.0 {
		return raw
	}
	scaled := math.Ceil(float64(raw) * ratio)
	if scaled >= float64(math.MaxUint64) {
		return math.MaxUint64
	}
	return uint64(scaled)
}

// InitialBindingInput carries caller-requested birth-time model, effort, and maxOutputTokens overrides.
// Model and Effort are NEVER trimmed via strings.TrimSpace.
type InitialBindingInput struct {
	Model           string
	HasModel        bool
	Effort          definitions.Override[string]
	MaxOutputTokens definitions.Override[uint64]
}

// ResolveInitialBinding resolves and validates initial birth-time (model, effort, maxOutputTokens)
// binding against snap and profile, enforcing Golden G1 parity across createSession,
// conversations.create, and spawnChild:
//   - Never trims whitespace on Model or Effort.
//   - Validates model against profile.Models.Allowed (defaulting to [profile.Models.Default]).
//   - When Effort is Unspecified: adopts profile.Models.DefaultEffort ONLY if configured AND
//     supported by the target model; leaves Effort = nil if profile.Models.DefaultEffort is unset
//     (EVEN WHEN the target model supports only 1 effort tier) or unsupported by a non-default model.
//   - When Effort is Set(e): strictly validates against entry.reasoningEfforts (`400 effort-not-allowed`).
//   - When Effort is Clear: leaves Effort = nil.
//   - When MaxOutputTokens is Set(v): strictly validates `1 <= v <= entry.maxOutputTokens` (`400 invalid-sampling`).
//   - When MaxOutputTokens is Unspecified or Clear: clamps profile.Models.MaxOutputTokens against
//     entry.maxOutputTokens, or omits (nil) if the profile defines none.
func ResolveInitialBinding(
	snap *surface.HostSurfaceSnapshot,
	profile *definitions.ProfileDefinition,
	req InitialBindingInput,
) (*records.ActiveBinding, error) {
	if profile == nil {
		return nil, errors.NewService("profile-not-found", 404, "", nil)
	}
	if snap == nil {
		return nil, errors.NewService("invalid-model", 400, "", nil)
	}

	var allowedModels []string
	if profile.Models.Allowed != nil {
		allowedModels = slices.Clone(profile.Models.Allowed)
	} else {
		allowedModels = []string{profile.Models.Default}
	}

	var chosenModel string
	switch {
	case req.Model != "":
		chosenModel = req.Model
	case req.HasModel:
		return nil, errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "model"})
	default:
		chosenModel = profile.Models.Default
	}

	if !slices.Contains(allowedModels, chosenModel) {
		return nil, errors.NewService("model-not-allowed", 400, "", map[string]any{
			"model":         chosenModel,
			"allowedModels": allowedModels,
		})
	}

	_, entry, err := definitions.LookupCatalogModel(snap.ProviderMap, chosenModel)
	if err != nil {
		return nil, err
	}
	supportedEfforts := surface.EntryReasoningEfforts(entry)

	var resolvedEffort *string
	switch req.Effort.State() {
	case definitions.OverrideSet:
		eff, _ := req.Effort.Value()
		if !definitions.IsReasoningEffort(eff) || !slices.Contains(supportedEfforts, eff) {
			return nil, errors.NewService("effort-not-allowed", 400, "", map[string]any{
				"effort":           eff,
				"model":            chosenModel,
				"supportedEfforts": supportedEfforts,
			})
		}
		v := eff
		resolvedEffort = &v

	case definitions.OverrideClear:
		resolvedEffort = nil

	default: // definitions.OverrideUnspecified
		if profile.Models.DefaultEffort != "" && slices.Contains(supportedEfforts, profile.Models.DefaultEffort) {
			v := profile.Models.DefaultEffort
			resolvedEffort = &v
		} else {
			// Golden G1: never auto-bind fallbackEffort on fresh birth when DefaultEffort is unset,
			// and leave Effort = nil when a non-default model does not support DefaultEffort.
			resolvedEffort = nil
		}
	}

	entryMax := EntryMaxOutputTokens(entry)
	var resolvedMaxOut *uint64
	switch req.MaxOutputTokens.State() {
	case definitions.OverrideSet:
		m, _ := req.MaxOutputTokens.Value()
		if m < 1 || m > entryMax {
			return nil, errors.NewService("invalid-sampling", 400, "", map[string]any{
				"maxOutputTokens": m,
				"limit":           entryMax,
			})
		}
		v := m
		resolvedMaxOut = &v

	default: // definitions.OverrideUnspecified | definitions.OverrideClear
		if profile.Models.MaxOutputTokens != nil {
			clamped := max(min(*profile.Models.MaxOutputTokens, entryMax), uint64(1))
			resolvedMaxOut = &clamped
		}
	}

	return &records.ActiveBinding{
		Model:           chosenModel,
		Effort:          resolvedEffort,
		MaxOutputTokens: resolvedMaxOut,
		LoadedSkills:    []string{},
	}, nil
}

// ResolveEffectiveEffort is the single source of truth for reading effective reasoning effort
// across runtime sampling and observation.
//
// Strictly reads binding.Effort (returning a cloned non-empty *string or nil) and NEVER falls
// back to profile.Models.DefaultEffort or auto-binds a single-tier entry.reasoningEfforts value.
func ResolveEffectiveEffort(
	binding *records.ActiveBinding,
	profile *definitions.ProfileDefinition,
	entry map[string]any,
) *string {
	_ = profile
	_ = entry
	if binding == nil || binding.Effort == nil || *binding.Effort == "" {
		return nil
	}
	v := *binding.Effort
	return &v
}

// ResolveConversationToolOutputLimit computes the adaptive per-call inline tool output byte limit
// from the active model's contextTokens, profile.Context options, and parallel batch size.
func ResolveConversationToolOutputLimit(
	profile *definitions.ProfileDefinition,
	entry map[string]any,
	batchSize int,
) int {
	contextTokens := 0
	if entry != nil {
		if n, ok := util.ParseSafeNonNegInt(entry["contextTokens"]); ok && n > 0 && n <= math.MaxInt {
			contextTokens = int(n)
		}
	}
	var profCtx *definitions.ContextOptions
	if profile != nil {
		profCtx = profile.Context
	}
	return definitions.ResolveToolOutputLimit(contextTokens, profCtx, batchSize)
}

// ValidateModelForProfile validates an explicit (modelKey, effort?, maxOutputTokens?) tuple against
// profile and providers, returning the matching provider, catalog entry, and effective maxOutputTokens.
func ValidateModelForProfile(
	profile *definitions.ProfileDefinition,
	providers map[string]map[string]any,
	modelKey string,
	effort *string,
	maxOutputTokens *uint64,
) (provider map[string]any, entry map[string]any, resolvedMax uint64, err error) {
	if profile == nil {
		return nil, nil, 0, errors.NewService("profile-not-found", 404, "", nil)
	}
	var allowedModels []string
	if profile.Models.Allowed != nil {
		allowedModels = slices.Clone(profile.Models.Allowed)
	} else {
		allowedModels = []string{profile.Models.Default}
	}
	if !slices.Contains(allowedModels, modelKey) {
		return nil, nil, 0, errors.NewService("model-not-allowed", 400, "", map[string]any{
			"model":         modelKey,
			"allowedModels": allowedModels,
		})
	}
	provider, entry, err = definitions.LookupCatalogModel(providers, modelKey)
	if err != nil {
		return nil, nil, 0, err
	}
	if effort != nil {
		supported := surface.EntryReasoningEfforts(entry)
		if !definitions.IsReasoningEffort(*effort) || !slices.Contains(supported, *effort) {
			return nil, nil, 0, errors.NewService("effort-not-allowed", 400, "", map[string]any{
				"effort":           *effort,
				"model":            modelKey,
				"supportedEfforts": supported,
			})
		}
	}
	entryMax := EntryMaxOutputTokens(entry)
	if maxOutputTokens != nil {
		if *maxOutputTokens < 1 || *maxOutputTokens > entryMax {
			return nil, nil, 0, errors.NewService("invalid-sampling", 400, "", map[string]any{
				"maxOutputTokens": *maxOutputTokens,
				"limit":           entryMax,
			})
		}
		resolvedMax = *maxOutputTokens
	} else if profile.Models.MaxOutputTokens != nil {
		resolvedMax = max(min(*profile.Models.MaxOutputTokens, entryMax), uint64(1))
	} else {
		resolvedMax = entryMax
	}
	return provider, entry, resolvedMax, nil
}

// EntryMaxOutputTokens extracts a positive maxOutputTokens from a catalog model entry,
// defaulting to 4,096 when missing or invalid.
func EntryMaxOutputTokens(entry map[string]any) uint64 {
	if entry == nil {
		return defaultEntryMaxOutputTokens
	}
	n, ok := util.ParseSafeNonNegInt(entry["maxOutputTokens"])
	if !ok || n < 1 {
		return defaultEntryMaxOutputTokens
	}
	return n
}

// EntryContextTokens extracts a positive contextTokens from a catalog model entry,
// defaulting to 128,000 when missing or invalid.
func EntryContextTokens(entry map[string]any) uint64 {
	if entry == nil {
		return defaultEntryContextTokens
	}
	n, ok := util.ParseSafeNonNegInt(entry["contextTokens"])
	if !ok || n < 1 {
		return defaultEntryContextTokens
	}
	return n
}
