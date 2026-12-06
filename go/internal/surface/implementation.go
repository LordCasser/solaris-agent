package surface

import (
	"cmp"
	"maps"
	"slices"
	"strings"

	"github.com/LordCasser/solaris-agent/go/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/internal/errors"
	"github.com/LordCasser/solaris-agent/go/internal/records"
	"github.com/LordCasser/solaris-agent/go/internal/util"
)

// ImplementationDescriptorVersion is the frozen structural implementation descriptor version (v7).
const ImplementationDescriptorVersion = 7

// ActiveBranchSeeds holds the active-branch profile IDs and bound model keys feeding
// ComputeImplementationHash.
type ActiveBranchSeeds struct {
	RootProfileID  string
	SeedProfileIDs []string
	BoundModelKeys []string
}

// ImplementationInfo summarizes the structural version-7 implementation hash computation.
type ImplementationInfo struct {
	Version         int                `json:"version"`
	Hash            string             `json:"hash"`
	RootProfileID   string             `json:"rootProfileId"`
	SeedProfileIDs  []string           `json:"seedProfileIds"`
	MissingProfiles []string           `json:"missingProfiles"`
	BoundModels     map[string]*string `json:"boundModels"`
}

// structuralProfileDescriptor builds the pure structural descriptor for one ProfileDefinition
// (descriptor version: 7), matching rust/src/surface/implementation.rs inclusion/exclusion rules:
//
// Explicitly strips soft text & additive catalogs:
//   - workspaceInstructions, instructions, instructionPresets, knowledge, skills, limits, context
//   - models.allowed (unused entries), defaultEffort, maxOutputTokens
//   - settlePresets, maxSettleBounces
//   - core tool description and usagePrompt
//   - delegation.allowedProfiles and delegation.allowConfigure
//   - humanInteraction soft timeouts (askTimeoutMs, approvalTimeoutMs)
//   - dynamic toolGroups
func structuralProfileDescriptor(
	profile *definitions.ProfileDefinition,
	coreTools map[string]*definitions.ToolDefinition,
) map[string]any {
	sortedTools := slices.Clone(profile.Tools)
	if sortedTools == nil {
		sortedTools = []string{}
	}
	slices.Sort(sortedTools)

	sortedDeferred := slices.Clone(profile.DeferredTools)
	if sortedDeferred == nil {
		sortedDeferred = []string{}
	}
	slices.Sort(sortedDeferred)

	toolDescs := make(map[string]any, len(sortedTools))
	for _, tname := range sortedTools {
		tdef, ok := coreTools[tname]
		if !ok || tdef == nil {
			continue
		}
		var bg any
		if tdef.Background != nil {
			var kind any
			if tdef.Background.Kind != "" {
				kind = tdef.Background.Kind
			}
			bg = map[string]any{
				"kind":                kind,
				"foregroundTimeoutMs": ptrOrNilU64(tdef.Background.ForegroundTimeoutMS),
				"maxLifetimeMs":       ptrOrNilU64(tdef.Background.MaxLifetimeMS),
				"allowDetach":         ptrOrNilBool(tdef.Background.AllowDetach),
			}
		}
		var delivery any
		if tdef.Delivery != "" {
			delivery = string(tdef.Delivery)
		}
		toolDescs[tname] = map[string]any{
			"name":           tdef.Name,
			"parameters":     tdef.Parameters,
			"kind":           tdef.EffectiveKind(),
			"group":          tdef.EffectiveGroup(),
			"delivery":       delivery,
			"replay":         tdef.Replay,
			"idempotent":     tdef.Idempotent,
			"background":     bg,
			"approvalPolicy": approvalPolicyTag(tdef.ApprovalPolicy),
			"multimodal":     tdef.ToModelParts != nil,
		}
	}

	compMode := cmp.Or(profile.Completion.Mode, definitions.CompletionModeOpen)
	var completion map[string]any
	switch compMode {
	case definitions.CompletionModeStrict, definitions.CompletionModeCollaborative:
		completion = map[string]any{
			"mode":            string(compMode),
			"outputSchema":    profile.Completion.OutputSchema,
			"hasValidate":     profile.Completion.OutputValidate != nil,
			"hasSettlePolicy": profile.Completion.OnBeforeSettle != nil,
		}
	default:
		completion = map[string]any{
			"mode":            "open",
			"hasSettlePolicy": profile.Completion.OnBeforeSettle != nil,
		}
	}

	effPool := profile.EffectiveToolPool()
	poolGroups := effPool.Groups
	if poolGroups == nil {
		poolGroups = []string{}
	}
	toolPool := map[string]any{
		"mode":            string(effPool.Mode),
		"groups":          poolGroups,
		"dynamicDelivery": string(effPool.DynamicDelivery),
		"discovery":       string(effPool.Discovery),
	}

	var delegation any
	if d := profile.Delegation; d != nil {
		// Keep internal v7 descriptor key `"maxActiveChildren"` encoding MaxOpenChildren so
		// existing v0.19.0 v7 volumes open seamlessly with zero `409 implementation-incompatible`.
		var defRet any
		if d.DefaultRetention != "" {
			defRet = string(d.DefaultRetention)
		}
		delegation = map[string]any{
			"maxDepth":           d.MaxDepth,
			"maxActiveChildren":  d.MaxOpenChildren,
			"defaultRetention":   defRet,
			"allowCommunication": ptrOrNilBool(d.AllowCommunication),
			"inheritSkills":      string(cmp.Or(d.InheritSkills, definitions.InheritSkillsNone)),
		}
	}

	var toolScheduling any
	if s := profile.ToolScheduling; s != nil {
		serial := slices.Clone(s.SerialTools)
		if serial == nil {
			serial = []string{}
		}
		slices.Sort(serial)
		toolScheduling = map[string]any{
			"maxConcurrentTools": ptrOrNilU64(s.MaxConcurrentTools),
			"serialTools":        serial,
		}
	}

	var background any
	if b := profile.Background; b != nil {
		background = map[string]any{
			"maxTasks":    ptrOrNilInt(b.MaxTasks),
			"allowDetach": ptrOrNilBool(b.AllowDetach),
		}
	}

	var hitl any
	if h := profile.HumanInteraction; h != nil {
		var onAsk any
		if h.OnAskTimeout != "" {
			onAsk = h.OnAskTimeout
		}
		hitl = map[string]any{
			"allowAskUser":   h.AllowAskUser,
			"onAskTimeout":   onAsk,
			"approvalPolicy": approvalPolicyTag(h.ApprovalPolicy),
		}
	}

	var taskBoard any
	if tb := profile.TaskBoard; tb != nil {
		taskBoard = map[string]any{
			"visibility":           string(cmp.Or(tb.Visibility, definitions.DefaultTaskBoardVisibility)),
			"staleStepsReminder":   ptrOrNilInt(tb.StaleStepsReminder),
			"requireCleanOnSettle": ptrOrNilBool(tb.RequireCleanOnSettle),
			"maxItems":             ptrOrNilInt(tb.MaxItems),
		}
	}

	return map[string]any{
		"id":               profile.ID,
		"tools":            sortedTools,
		"deferredTools":    sortedDeferred,
		"toolDefinitions":  toolDescs,
		"toolPool":         toolPool,
		"completion":       completion,
		"retention":        string(cmp.Or(profile.Retention, definitions.RetentionPersistent)),
		"delegation":       delegation,
		"toolScheduling":   toolScheduling,
		"background":       background,
		"humanInteraction": hitl,
		"taskBoard":        taskBoard,
	}
}

// ComputeImplementationHash computes the structural version-7 implementation hash strictly over
// activeSeed's `RootProfileID`, `SeedProfileIDs`, and `BoundModelKeys`
// (`{ p.Models.Default for p in seeds } ∪ activeSeed.BoundModelKeys`).
func ComputeImplementationHash(surface *HostSurfaceSnapshot, activeSeed ActiveBranchSeeds) (ImplementationInfo, error) {
	if surface == nil {
		return ImplementationInfo{}, errors.NewService("invalid-server-config", 400, "nil surface snapshot", nil)
	}
	seedSet := make(map[string]struct{}, len(activeSeed.SeedProfileIDs)+1)
	if activeSeed.RootProfileID != "" {
		seedSet[activeSeed.RootProfileID] = struct{}{}
	}
	for _, pid := range activeSeed.SeedProfileIDs {
		if pid != "" {
			seedSet[pid] = struct{}{}
		}
	}
	sortedSeeds := slices.Sorted(maps.Keys(seedSet))
	if sortedSeeds == nil {
		sortedSeeds = []string{}
	}

	missingProfiles := make([]string, 0)
	profileDescs := make(map[string]any, len(sortedSeeds))
	modelsToHash := make(map[string]struct{}, len(activeSeed.BoundModelKeys)+len(sortedSeeds))
	for _, m := range activeSeed.BoundModelKeys {
		if m != "" {
			modelsToHash[m] = struct{}{}
		}
	}

	for _, pid := range sortedSeeds {
		prof, ok := surface.ProfileMap[pid]
		if !ok || prof == nil {
			missingProfiles = append(missingProfiles, pid)
			continue
		}
		if prof.Models.Default != "" {
			modelsToHash[prof.Models.Default] = struct{}{}
		}
		profileDescs[pid] = structuralProfileDescriptor(prof, surface.CoreTools)
	}

	boundModelsAny := make(map[string]any, len(modelsToHash))
	boundModelsOut := make(map[string]*string, len(modelsToHash))
	for _, mkey := range slices.Sorted(maps.Keys(modelsToHash)) {
		if cat, ok := surface.ModelCatalog[mkey]; ok && cat.ModelBindingHash != "" {
			h := cat.ModelBindingHash
			boundModelsAny[mkey] = h
			boundModelsOut[mkey] = &h
			continue
		}
		// Fallback to direct provider lookup in case ModelCatalog wasn't populated.
		if prov, entry, err := definitions.LookupCatalogModel(surface.ProviderMap, mkey); err == nil {
			h, err := definitions.ModelBindingHash(mkey, prov, entry)
			if err != nil {
				return ImplementationInfo{}, err
			}
			boundModelsAny[mkey] = h
			boundModelsOut[mkey] = &h
		} else {
			boundModelsAny[mkey] = nil
			boundModelsOut[mkey] = nil
		}
	}

	canonical := map[string]any{
		"version":         ImplementationDescriptorVersion,
		"rootProfileId":   activeSeed.RootProfileID,
		"missingProfiles": missingProfiles,
		"boundModels":     boundModelsAny,
		"profiles":        profileDescs,
	}
	canonBytes, err := util.CanonicalJSONBytes(canonical)
	if err != nil {
		return ImplementationInfo{}, err
	}
	return ImplementationInfo{
		Version:         ImplementationDescriptorVersion,
		Hash:            util.SHA256Hex(canonBytes),
		RootProfileID:   activeSeed.RootProfileID,
		SeedProfileIDs:  sortedSeeds,
		MissingProfiles: missingProfiles,
		BoundModels:     boundModelsOut,
	}, nil
}

// ExtractActiveBranchSeeds extracts active-branch `(RootProfileID, SeedProfileIDs, BoundModelKeys)`
// from journal working-set records. When effectiveModels is non-nil (from
// CheckActiveBranchReferentialIntegrity), uses each conversation's fallback-resolved effective model
// so availableHash and binding stay consistent across update_surface, restarts, rebind, and rewind.
func ExtractActiveBranchSeeds(
	branchRecords map[string]any,
	rootProfileID string,
	effectiveModels map[string]string,
) ActiveBranchSeeds {
	profileSet := make(map[string]struct{})
	modelSet := make(map[string]struct{})

	effRoot := rootProfileID
	if effRoot == "" {
		if meta, ok := branchRecords[records.SessionMetaKey].(map[string]any); ok {
			if rpid, ok := meta["rootProfileId"].(string); ok && rpid != "" {
				effRoot = rpid
			}
		}
	}
	if effRoot != "" {
		profileSet[effRoot] = struct{}{}
	}

	for key, val := range branchRecords {
		if !strings.HasPrefix(key, records.ConversationPrefix) {
			continue
		}
		convObj, ok := val.(map[string]any)
		if !ok || convObj == nil {
			continue
		}
		cid, _ := convObj["conversationId"].(string)
		if pk, ok := convObj["profileKey"].(string); ok && pk != "" {
			profileSet[pk] = struct{}{}
		}
		if effM, ok := effectiveModels[cid]; ok && effM != "" {
			modelSet[effM] = struct{}{}
		} else if ab, ok := convObj["activeBinding"].(map[string]any); ok {
			if m, ok := ab["model"].(string); ok && m != "" {
				modelSet[m] = struct{}{}
			}
		}
	}

	return ActiveBranchSeeds{
		RootProfileID:  effRoot,
		SeedProfileIDs: slices.Sorted(maps.Keys(profileSet)),
		BoundModelKeys: slices.Sorted(maps.Keys(modelSet)),
	}
}

// FallbackUpdatePlan records a materialized activeBinding fallback for a non-closed conversation.
type FallbackUpdatePlan struct {
	UpdatedActiveBinding map[string]any
	Reason               BindingFallbackReason
}

// ReferentialIntegrityReport holds active-branch referential integrity diagnostics for open,
// recover, rebind, and rewind.
type ReferentialIntegrityReport struct {
	MissingProfiles           []string
	InvalidModels             []map[string]any
	InvalidEfforts            []map[string]any
	InvalidFallbackBindings   []map[string]any
	MissingInstructionPresets []map[string]any
	MissingSettlePresets      []map[string]any
	FallbackUpdates           map[string]FallbackUpdatePlan
	EffectiveModels           map[string]string
}

// IsOK reports whether zero referential integrity or fallback errors were recorded.
func (r *ReferentialIntegrityReport) IsOK() bool {
	if r == nil {
		return true
	}
	return len(r.MissingProfiles) == 0 &&
		len(r.InvalidModels) == 0 &&
		len(r.InvalidEfforts) == 0 &&
		len(r.InvalidFallbackBindings) == 0 &&
		len(r.MissingInstructionPresets) == 0 &&
		len(r.MissingSettlePresets) == 0
}

// FirstError maps the highest-priority referential integrity violation for Session.Rebind.
func (r *ReferentialIntegrityReport) FirstError() *errors.ServiceError {
	if r == nil || r.IsOK() {
		return nil
	}
	if len(r.InvalidFallbackBindings) > 0 {
		return errors.NewService("invalid-fallback-binding", 400, "", map[string]any{
			"invalidFallbackBindings": r.InvalidFallbackBindings,
		})
	}
	if len(r.MissingProfiles) > 0 {
		return errors.NewService("profile-not-found", 404, "", map[string]any{
			"missingProfiles": r.MissingProfiles,
		})
	}
	if len(r.InvalidModels) > 0 {
		return errors.NewService("invalid-model", 400, "", map[string]any{
			"invalidModels": r.InvalidModels,
		})
	}
	if len(r.InvalidEfforts) > 0 {
		return errors.NewService("effort-not-allowed", 400, "", map[string]any{
			"invalidEfforts": r.InvalidEfforts,
		})
	}
	if len(r.MissingInstructionPresets) > 0 {
		return errors.NewService("invalid-instruction-preset", 400, "", map[string]any{
			"missingInstructionPresets": r.MissingInstructionPresets,
		})
	}
	if len(r.MissingSettlePresets) > 0 {
		return errors.NewService("invalid-settle-preset", 400, "", map[string]any{
			"missingSettlePresets": r.MissingSettlePresets,
		})
	}
	return nil
}

// IntoIncompatibleError maps any target-branch referential integrity violation for Session.Rewind:
// invalid custom fallback callback -> `400 invalid-fallback-binding`; all other violations ->
// unified `409 implementation-incompatible`.
func (r *ReferentialIntegrityReport) IntoIncompatibleError() *errors.ServiceError {
	if r == nil || r.IsOK() {
		return nil
	}
	if len(r.InvalidFallbackBindings) > 0 {
		return errors.NewService("invalid-fallback-binding", 400, "", map[string]any{
			"invalidFallbackBindings": r.InvalidFallbackBindings,
		})
	}
	details := make(map[string]any)
	if len(r.MissingProfiles) > 0 {
		details["missingProfiles"] = r.MissingProfiles
	}
	if len(r.InvalidModels) > 0 {
		details["invalidModels"] = r.InvalidModels
	}
	if len(r.InvalidEfforts) > 0 {
		details["invalidEfforts"] = r.InvalidEfforts
	}
	if len(r.MissingInstructionPresets) > 0 {
		details["missingInstructionPresets"] = r.MissingInstructionPresets
	}
	if len(r.MissingSettlePresets) > 0 {
		details["missingSettlePresets"] = r.MissingSettlePresets
	}
	return errors.NewService("implementation-incompatible", 409, "", details)
}

// CheckActiveBranchReferentialIntegrity verifies active-branch conversations and queued
// PendingDirectives against surface under policy.
func CheckActiveBranchReferentialIntegrity(
	branchRecords map[string]any,
	surface *HostSurfaceSnapshot,
	policy BindingFallbackPolicy,
	sessionID string,
	phase BindingFallbackPhase,
) *ReferentialIntegrityReport {
	report := &ReferentialIntegrityReport{
		FallbackUpdates: make(map[string]FallbackUpdatePlan),
		EffectiveModels: make(map[string]string),
	}
	if surface == nil {
		return report
	}

	profiles := surface.ProfileMap
	providers := surface.ProviderMap
	missingProfilesSet := make(map[string]struct{})
	seenInvalidModels := make(map[string]struct{})
	seenInvalidEfforts := make(map[string]struct{})
	seenInstPresets := make(map[string]struct{})
	seenSettlePresets := make(map[string]struct{})
	convProjectedBindings := make(map[string]map[string]any)
	convProfiles := make(map[string]string)

	if meta, ok := branchRecords[records.SessionMetaKey].(map[string]any); ok {
		if rootPID, ok := meta["rootProfileId"].(string); ok && rootPID != "" {
			if _, exists := profiles[rootPID]; !exists {
				missingProfilesSet[rootPID] = struct{}{}
			}
		}
	}

	recordBindingErr := func(cid, pk string, prof *definitions.ProfileDefinition, binding map[string]any, err error) {
		if se, ok := errors.AsServiceError(err); ok && se.Code == "invalid-fallback-binding" {
			det := maps.Clone(se.Details)
			if det == nil {
				det = map[string]any{"conversationId": cid, "profileId": pk}
			}
			report.InvalidFallbackBindings = append(report.InvalidFallbackBindings, det)
			return
		}
		m := bindingModelOrDefault(binding, prof)
		diag := DiagnoseBindingInvalidation(surface, prof, binding)
		if diag != nil && *diag == ReasonEffortUnsupported {
			eff := ""
			if ep := BindingEffectiveEffort(binding); ep != nil {
				eff = *ep
			}
			supported := []string{}
			if _, entry, err := definitions.LookupCatalogModel(providers, m); err == nil {
				supported = EntryReasoningEfforts(entry)
			}
			dedupKey := cid + "\x00" + m + "\x00" + eff
			if _, dup := seenInvalidEfforts[dedupKey]; !dup {
				seenInvalidEfforts[dedupKey] = struct{}{}
				report.InvalidEfforts = append(report.InvalidEfforts, map[string]any{
					"conversationId":   cid,
					"profileId":        pk,
					"model":            m,
					"effort":           eff,
					"supportedEfforts": supported,
				})
			}
			return
		}
		reason := "model-unavailable"
		if _, _, err := definitions.LookupCatalogModel(providers, m); err != nil {
			reason = "model-not-found"
		} else if !ProfileAllowsModel(prof, m) {
			reason = "outside-profile-allowed-models"
		}
		dedupKey := cid + "\x00" + m + "\x00" + reason
		if _, dup := seenInvalidModels[dedupKey]; !dup {
			seenInvalidModels[dedupKey] = struct{}{}
			report.InvalidModels = append(report.InvalidModels, map[string]any{
				"conversationId": cid,
				"profileId":      pk,
				"model":          m,
				"reason":         reason,
			})
		}
	}

	recordMissingInstPreset := func(cid, pk, preset string) {
		dk := cid + "\x00" + pk + "\x00" + preset
		if _, dup := seenInstPresets[dk]; !dup {
			seenInstPresets[dk] = struct{}{}
			report.MissingInstructionPresets = append(report.MissingInstructionPresets, map[string]any{
				"conversationId": cid,
				"profileId":      pk,
				"preset":         preset,
			})
		}
	}
	recordMissingSettlePreset := func(cid, pk, preset string) {
		dk := cid + "\x00" + pk + "\x00" + preset
		if _, dup := seenSettlePresets[dk]; !dup {
			seenSettlePresets[dk] = struct{}{}
			report.MissingSettlePresets = append(report.MissingSettlePresets, map[string]any{
				"conversationId": cid,
				"profileId":      pk,
				"preset":         preset,
			})
		}
	}
	checkBindingPresets := func(cid, pk string, prof *definitions.ProfileDefinition, binding map[string]any) {
		if binding == nil || prof == nil {
			return
		}
		if preset, ok := binding["instructionPreset"].(string); ok && preset != "" {
			if _, exists := prof.InstructionPresets[preset]; !exists {
				recordMissingInstPreset(cid, pk, preset)
			}
		}
		if sp, ok := binding["settlePreset"].(string); ok && sp != "" {
			if _, exists := prof.Completion.SettlePresets[sp]; !exists {
				recordMissingSettlePreset(cid, pk, sp)
			}
		}
	}

	for _, key := range slices.Sorted(maps.Keys(branchRecords)) {
		if !strings.HasPrefix(key, records.ConversationPrefix) {
			continue
		}
		convObj, ok := branchRecords[key].(map[string]any)
		if !ok || convObj == nil {
			continue
		}
		cid, _ := convObj["conversationId"].(string)
		pk, _ := convObj["profileKey"].(string)
		if cid != "" && pk != "" {
			convProfiles[cid] = pk
		}
		if pk != "" {
			if _, exists := profiles[pk]; !exists {
				missingProfilesSet[pk] = struct{}{}
				continue
			}
		}
		prof, ok := profiles[pk]
		if !ok || prof == nil {
			continue
		}
		activeBinding, _ := convObj["activeBinding"].(map[string]any)
		res, err := ResolveBindingWithFallback(surface, policy, phase, sessionID, cid, prof, activeBinding)
		if err == nil {
			report.EffectiveModels[cid] = res.Model
			if res.UpdatedActiveBinding != nil {
				convProjectedBindings[cid] = res.UpdatedActiveBinding
			} else {
				cloned, _ := util.DeepCloneJSON(activeBinding).(map[string]any)
				convProjectedBindings[cid] = cloned
			}
			lifecycle, _ := convObj["lifecycle"].(string)
			if lifecycle != string(records.LifecycleClosed) && res.UpdatedActiveBinding != nil && res.FallbackReason != nil {
				report.FallbackUpdates[cid] = FallbackUpdatePlan{
					UpdatedActiveBinding: res.UpdatedActiveBinding,
					Reason:               *res.FallbackReason,
				}
			}
		} else {
			cloned, _ := util.DeepCloneJSON(activeBinding).(map[string]any)
			convProjectedBindings[cid] = cloned
			recordBindingErr(cid, pk, prof, activeBinding, err)
		}

		checkBindingPresets(cid, pk, prof, activeBinding)
	}

	// Group queued PendingDirectives per conversation in execution order:
	// interrupt -> steer -> followUp, ordered by (sequence, requestId).
	queuedByConv := make(map[string][]map[string]any)
	for key, val := range branchRecords {
		cid, _, ok := records.ParsePendingDirectiveKey(key)
		if !ok {
			continue
		}
		pd, ok := val.(map[string]any)
		if !ok || pd == nil {
			continue
		}
		if st, _ := pd["status"].(string); st != string(records.PendingDirectiveQueued) {
			continue
		}
		queuedByConv[cid] = append(queuedByConv[cid], pd)
	}

	controlRank := func(v map[string]any) int {
		switch c, _ := v["control"].(string); c {
		case "interrupt":
			return 0
		case "steer":
			return 1
		case "followUp":
			return 2
		default:
			return 3
		}
	}

	for _, cid := range slices.Sorted(maps.Keys(queuedByConv)) {
		pk, ok := convProfiles[cid]
		if !ok {
			continue
		}
		prof, ok := profiles[pk]
		if !ok || prof == nil {
			continue
		}
		pds := queuedByConv[cid]
		slices.SortFunc(pds, func(a, b map[string]any) int {
			if c := cmp.Compare(controlRank(a), controlRank(b)); c != 0 {
				return c
			}
			seqA, _ := util.ParseSafeNonNegInt(a["sequence"])
			seqB, _ := util.ParseSafeNonNegInt(b["sequence"])
			if c := cmp.Compare(seqA, seqB); c != 0 {
				return c
			}
			ridA, _ := a["requestId"].(string)
			ridB, _ := b["requestId"].(string)
			return cmp.Compare(ridA, ridB)
		})

		projected, _ := util.DeepCloneJSON(convProjectedBindings[cid]).(map[string]any)
		if projected == nil {
			projected = map[string]any{"model": prof.Models.Default}
		}

		for _, pd := range pds {
			var resolvedNB map[string]any
			if nb, ok := pd["nextBinding"].(map[string]any); ok && nb != nil {
				checkBindingPresets(cid, pk, prof, nb)
				nbRes, nbErr := ResolveBindingWithFallback(surface, policy, phase, sessionID, cid, prof, nb)
				if nbErr != nil {
					recordBindingErr(cid, pk, prof, nb, nbErr)
					resolvedNB, _ = util.DeepCloneJSON(nb).(map[string]any)
				} else if nbRes.UpdatedActiveBinding != nil {
					resolvedNB = nbRes.UpdatedActiveBinding
				} else {
					resolvedNB, _ = util.DeepCloneJSON(nb).(map[string]any)
				}
			}
			behaviors := extractPendingDirectiveBehaviors(pd)
			hasBindingDelta := false
			for _, b := range behaviors {
				switch btype, _ := b["type"].(string); btype {
				case "model", "effort", "maxOutputTokens":
					hasBindingDelta = true
				case "instructions":
					if preset, ok := b["preset"].(string); ok && preset != "" {
						if _, exists := prof.InstructionPresets[preset]; !exists {
							recordMissingInstPreset(cid, pk, preset)
						}
					}
				case "settlePolicy":
					if sp, ok := b["preset"].(string); ok && sp != "" {
						if _, exists := prof.Completion.SettlePresets[sp]; !exists {
							recordMissingSettlePreset(cid, pk, sp)
						}
					}
				}
			}
			if hasBindingDelta {
				projected = ProjectBindingDeltaL3(projected, behaviors, prof, providers)
				res, err := ResolveBindingWithFallback(surface, policy, phase, sessionID, cid, prof, projected)
				if err != nil {
					recordBindingErr(cid, pk, prof, projected, err)
				} else if res.UpdatedActiveBinding != nil {
					projected = res.UpdatedActiveBinding
				}
			} else if resolvedNB != nil {
				projected = resolvedNB
			}
		}
	}

	report.MissingProfiles = slices.Sorted(maps.Keys(missingProfilesSet))
	return report
}

func extractPendingDirectiveBehaviors(pd map[string]any) []map[string]any {
	if pd == nil {
		return nil
	}
	if b := extractMapSlice(pd["behaviors"]); len(b) > 0 {
		return b
	}
	if red, ok := pd["reduced"].(map[string]any); ok && red != nil {
		return extractMapSlice(red["behaviors"])
	}
	return nil
}

func extractMapSlice(raw any) []map[string]any {
	switch list := raw.(type) {
	case []map[string]any:
		return list
	case []any:
		out := make([]map[string]any, 0, len(list))
		for _, item := range list {
			if m, ok := item.(map[string]any); ok && m != nil {
				out = append(out, m)
			}
		}
		return out
	default:
		return nil
	}
}
