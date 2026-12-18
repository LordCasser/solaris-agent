package collaboration

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/LordCasser/solaris-agent/go/v2/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/host"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/taskboard"
	"github.com/LordCasser/solaris-agent/go/v2/internal/storage"
	"github.com/LordCasser/solaris-agent/go/v2/internal/surface"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

// MaxSpawnSkills bounds the maximum number of explicit skills accepted in `conversation_spawn`.
const MaxSpawnSkills = 64

var spawnArgumentKeys = []string{
	"conversationId",
	"profileId",
	"prompt",
	"retention",
	"remainingDepth",
	"tools",
	"skills",
	"allowAskUser",
	"model",
	"effort",
}

// SpawnArgs holds validated arguments for the built-in `conversation_spawn` tool.
// Host-owned fields (`metadata`, `maxOutputTokens`, `initialMessage`, `instructions`)
// are strictly forbidden at argument parsing time (`additionalProperties: false`).
type SpawnArgs struct {
	ConversationID string
	ProfileID      string
	Prompt         string
	HasPrompt      bool
	Retention      string
	RemainingDepth *uint64
	Tools          []string
	HasTools       bool
	Skills         []string
	HasSkills      bool
	AllowAskUser   *bool
	Model          string
	HasModel       bool
	Effort         definitions.Override[string]
}

// SpawnResult is the canonical structured JSON result of `conversation_spawn`.
type SpawnResult struct {
	ConversationID string         `json:"conversationId"`
	ParentID       string         `json:"parentId"`
	ProfileID      string         `json:"profileId"`
	Depth          uint64         `json:"depth"`
	RemainingDepth uint64         `json:"remainingDepth"`
	Retention      string         `json:"retention"`
	Lifecycle      string         `json:"lifecycle"`
	AcceptsSend    bool           `json:"acceptsSend"`
	Model          string         `json:"model"`
	Effort         string         `json:"effort,omitempty"`
	TurnID         string         `json:"turnId,omitempty"`
	DelegationRef  string         `json:"delegationRef,omitempty"`
	Metadata       map[string]any `json:"metadata,omitempty"`
}

// ParseSpawnArgs strictly validates raw `conversation_spawn` tool arguments.
//   - Enforces `additionalProperties: false` (rejects `metadata`, `maxOutputTokens`,
//     `initialMessage`, `instructions`, etc. with `400 invalid-arguments`).
//   - NEVER trims `model` or `effort` (Golden parity).
//   - Optional `prompt`, when provided, MUST be a non-empty non-whitespace string.
//   - `effort` supports three states: omitted (Unspecified), explicit `null` (Clear), or non-empty string (Set).
//   - `skills` accepts at most 64 valid skill IDs.
func ParseSpawnArgs(raw any) (SpawnArgs, error) {
	obj, ok := raw.(map[string]any)
	if !ok || obj == nil {
		return SpawnArgs{}, errors.NewService("invalid-arguments", 400, "", nil)
	}
	if err := util.OnlyKeys(obj, spawnArgumentKeys, "invalid-arguments"); err != nil {
		return SpawnArgs{}, err
	}

	rawProfile, ok := obj["profileId"].(string)
	if !ok || strings.TrimSpace(rawProfile) == "" {
		return SpawnArgs{}, errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "profileId"})
	}
	args := SpawnArgs{
		ProfileID: strings.TrimSpace(rawProfile),
	}

	if rawCID, exists := obj["conversationId"]; exists {
		s, ok := rawCID.(string)
		if !ok || strings.TrimSpace(s) == "" {
			return SpawnArgs{}, errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "conversationId"})
		}
		args.ConversationID = strings.TrimSpace(s)
	}

	if rawPrompt, exists := obj["prompt"]; exists {
		s, ok := rawPrompt.(string)
		if !ok || strings.TrimSpace(s) == "" {
			return SpawnArgs{}, errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "prompt"})
		}
		args.Prompt = s
		args.HasPrompt = true
	}

	if rawRet, exists := obj["retention"]; exists {
		s, ok := rawRet.(string)
		if !ok || (s != string(definitions.RetentionPersistent) && s != string(definitions.RetentionEphemeral)) {
			return SpawnArgs{}, errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "retention"})
		}
		args.Retention = s
	}

	if rawRem, exists := obj["remainingDepth"]; exists {
		n, ok := util.ParseSafeNonNegInt(rawRem)
		if !ok {
			return SpawnArgs{}, errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "remainingDepth"})
		}
		args.RemainingDepth = &n
	}

	if rawTools, exists := obj["tools"]; exists {
		list, ok := parseNonEmptyStringArray(rawTools)
		if !ok {
			return SpawnArgs{}, errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "tools"})
		}
		args.Tools = list
		args.HasTools = true
	}

	if rawSkills, exists := obj["skills"]; exists {
		list, ok := parseNonEmptyStringArray(rawSkills)
		if !ok || len(list) > MaxSpawnSkills {
			return SpawnArgs{}, errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "skills"})
		}
		for _, sid := range list {
			if !definitions.IsValidSkillID(sid) {
				return SpawnArgs{}, errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "skills"})
			}
		}
		args.Skills = list
		args.HasSkills = true
	}

	if rawAllowAsk, exists := obj["allowAskUser"]; exists {
		b, ok := rawAllowAsk.(bool)
		if !ok {
			return SpawnArgs{}, errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "allowAskUser"})
		}
		args.AllowAskUser = &b
	}

	if rawModel, exists := obj["model"]; exists {
		s, ok := rawModel.(string)
		if !ok || len(s) == 0 {
			return SpawnArgs{}, errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "model"})
		}
		// Security / Golden parity: NEVER trim model!
		args.Model = s
		args.HasModel = true
	}

	if rawEffort, exists := obj["effort"]; exists {
		if rawEffort == nil {
			args.Effort = definitions.Clear[string]()
		} else if s, ok := rawEffort.(string); ok && len(s) > 0 {
			args.Effort = definitions.Set(s)
		} else {
			return SpawnArgs{}, errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "effort"})
		}
	}

	return args, nil
}

// ValidateSpawnResolution validates a host-returned SpawnResolution before Phase-2 commit.
func ValidateSpawnResolution(res *definitions.SpawnResolution) error {
	if res == nil {
		return nil
	}
	if res.Metadata.State() == definitions.MetadataSet {
		meta, _ := res.Metadata.Value()
		if meta != nil {
			raw, err := util.MarshalNoEscape(meta)
			if err != nil || len(raw) > records.MaxConversationMetadataBytes {
				return errors.NewService("invalid-spawn-resolution", 400, "", map[string]any{"field": "metadata"})
			}
		}
	}
	if res.HasSkills {
		for _, sid := range res.Skills {
			if sid == "" {
				return errors.NewService("invalid-spawn-resolution", 400, "", map[string]any{"field": "skills"})
			}
		}
	}
	if res.Model != "" && strings.TrimSpace(res.Model) == "" {
		return errors.NewService("invalid-spawn-resolution", 400, "", map[string]any{"field": "model"})
	}
	if res.Effort.State() == definitions.OverrideSet {
		eff, _ := res.Effort.Value()
		if strings.TrimSpace(eff) == "" {
			return errors.NewService("invalid-spawn-resolution", 400, "", map[string]any{"field": "effort"})
		}
	}
	if res.MaxOutputTokens.State() == definitions.OverrideSet {
		v, _ := res.MaxOutputTokens.Value()
		if v < 1 || v > util.MaxSafeInt {
			return errors.NewService("invalid-spawn-resolution", 400, "", map[string]any{"field": "maxOutputTokens"})
		}
	}
	return nil
}

// ExecuteSpawn executes the two-phase short-lock `conversation_spawn` protocol:
//   - Phase 1 (locked): verifies parent active on turnID, quotas (`maxOpenChildren`, `maxDepth`),
//     `allowedProfiles`, `parentVisible ∩ childAllowed` skills, dry-runs birth binding, and reserves
//     childCID + parent slot via `core.ReserveSpawnLocked`.
//   - Unlocked: invokes optional `st.ResolveSpawn` with `surface.WithoutCommitLock(ctx)` raced
//     against caller ctx + `core.InternalContext()`. Always releases reservation on error/cancel.
//   - Phase 2 (locked): re-validates against live `st.Surface`, computes `inheritSkills` + `baseSkills`
//     (or `resolution.Skills`), builds optional initial `TaskBoard`, and performs ONE atomic batch
//     commit (`idle` child when no prompt; `active` child + `msg:0` + `turn(running)` +
//     `delegation:<callRef>` + `waitGraph` edge when prompt is provided).
//   - Unlocked: launches child turn driver via `hostHooks.StartTurn` when prompt was provided.
func ExecuteSpawn(
	ctx context.Context,
	core *host.SessionCore,
	wg *DependencyWaitGraph,
	hostHooks *CollaborationHost,
	callerID string,
	turnID string,
	callRef string,
	args SpawnArgs,
) (SpawnResult, error) {
	if core == nil {
		return SpawnResult{}, errors.NewService("session-closed", 503, "", nil)
	}
	if ctx == nil {
		ctx = context.Background()
	}

	childCID := args.ConversationID
	if childCID == "" {
		childCID = "conv_" + util.NewUUID()[:12]
	}

	var (
		resolveFn      definitions.ResolveSpawnFn
		resolveCtxData definitions.SpawnResolveContext
		releaseSpawn   func()
	)

	// Phase 1: short-locked validation and slot reservation.
	err := core.WithState(ctx, func(st *host.SessionState) error {
		if err := core.EnsureCompatibleLocked(st); err != nil {
			return err
		}
		if err := checkCallerCancelled(ctx, core.InternalContext()); err != nil {
			return err
		}

		parentConv := st.GetConversation(callerID)
		if parentConv == nil {
			return errors.NewService("conversation-not-found", 404, "", map[string]any{"conversationId": callerID})
		}
		if st.IsConvRecordClosedOrClosing(callerID, parentConv) {
			return errors.NewService("conversation-closed", 409, "", map[string]any{"conversationId": callerID})
		}
		if strField(parentConv, "lifecycle") != string(records.LifecycleActive) || strField(parentConv, "activeTurnId") != turnID {
			return errors.NewService("cancelled", 499, "", nil)
		}

		// Dry-run topology, quotas, allowedProfiles, toolPool, model/effort, and ID uniqueness.
		dryConv, err := PrepareConversationLocked(st, CreateConversationOptions{
			ConversationID: childCID,
			ParentID:       callerID,
			ProfileID:      args.ProfileID,
			Retention:      args.Retention,
			Tools:          args.Tools,
			HasTools:       args.HasTools,
			Model:          args.Model,
			HasModel:       args.HasModel,
			Effort:         args.Effort,
		}, true, args.RemainingDepth, args.AllowAskUser)
		if err != nil {
			return err
		}

		snap := st.Surface
		parentProfile := snap.ProfileMap[strField(parentConv, "profileKey")]
		childProfile := snap.ProfileMap[args.ProfileID]

		// Validate model-requested skills strictly against `parentVisible ∩ childAllowed` BEFORE resolveSpawn.
		if args.HasSkills {
			var parentVisible []string
			if parentProfile != nil {
				parentVisible = surface.EffectiveAllowedSkillIDs(parentProfile, snap.SkillMap)
			}
			childAllowed := surface.EffectiveAllowedSkillIDs(childProfile, snap.SkillMap)
			intersection := intersectSkillSlices(parentVisible, childAllowed)
			if _, err := surface.ValidateExplicitSkillIDs(args.Skills, snap.SkillMap, intersection); err != nil {
				return err
			}
		}

		// Resolve parent's live effective (model, effort) through bindingFallback BEFORE reserving
		// child slots so stale persisted parent bindings after updateSurface reflect live effective
		// values (and strict/invalid custom fallbacks fail cleanly with zero leaked reservations).
		parentModel, parentEffPtr, _ := EffectiveBindingValues(parentConv, parentProfile)
		if parentProfile != nil && snap != nil {
			parentAB, _ := parentConv["activeBinding"].(map[string]any)
			fbRes, fbErr := surface.ResolveBindingWithFallback(
				snap,
				st.BindingFallback,
				surface.PhaseExecution,
				st.SessionID,
				callerID,
				parentProfile,
				parentAB,
			)
			if fbErr != nil {
				return fbErr
			}
			if fbRes != nil {
				parentModel = fbRes.Model
				parentEffPtr = fbRes.Effort
			}
		}

		dryModel, dryEffort, _ := EffectiveBindingValues(dryConv, childProfile)
		rel, err := core.ReserveSpawnLocked(st, childCID, callerID, host.PendingSpawnBinding{
			ProfileKey: args.ProfileID,
			Model:      dryModel,
			Effort:     dryEffort,
		})
		if err != nil {
			return err
		}
		releaseSpawn = rel
		resolveFn = st.ResolveSpawn

		parentEff := ""
		if parentEffPtr != nil {
			parentEff = *parentEffPtr
		}
		var parentMeta map[string]any
		if m, ok := parentConv["metadata"].(map[string]any); ok && m != nil {
			parentMeta = cloneMap(m)
		}
		var parentPinned []string
		var parentPreset string
		if ab, ok := parentConv["activeBinding"].(map[string]any); ok && ab != nil {
			parentPinned = extractStringSlice(ab["loadedSkills"])
			parentPreset = strField(ab, "instructionPreset")
		}
		if parentPinned == nil {
			parentPinned = []string{}
		}

		resolveCtxData = definitions.SpawnResolveContext{
			SessionID:               st.SessionID,
			ParentConversationID:    callerID,
			ParentProfileID:         strField(parentConv, "profileKey"),
			ParentModel:             parentModel,
			ParentEffort:            parentEff,
			ParentMetadata:          parentMeta,
			ParentPinnedSkills:      parentPinned,
			ParentInstructionPreset: parentPreset,
			ChildConversationID:     childCID,
			ProfileID:               args.ProfileID,
			RequestedModel:          args.Model,
			RequestedEffort:         args.Effort,
			RequestedSkills:         slices.Clone(args.Skills),
		}
		return nil
	})
	if err != nil {
		return SpawnResult{}, err
	}
	defer func() {
		if releaseSpawn != nil {
			releaseSpawn()
		}
	}()

	// Unlocked phase: invoke host ResolveSpawn raced against caller ctx + session InternalContext.
	var resolution *definitions.SpawnResolution
	if resolveFn != nil {
		sessionCtx := core.InternalContext()
		raceCtx, raceCancel := deriveSpawnRaceContext(ctx, sessionCtx)
		resolved, raceErr := invokeResolveSpawn(raceCtx, sessionCtx, resolveFn, resolveCtxData)
		raceCancel()
		if raceErr != nil {
			return SpawnResult{}, raceErr
		}
		if err := ValidateSpawnResolution(resolved); err != nil {
			return SpawnResult{}, err
		}
		resolution = resolved
	}

	// Phase 2: re-acquire commit lock, re-validate live surface, and commit atomically.
	var (
		spawnResult SpawnResult
		launchTurn  struct {
			cid       string
			turnID    string
			requestID string
		}
	)

	err = core.WithState(ctx, func(st *host.SessionState) error {
		if err := core.EnsureCompatibleLocked(st); err != nil {
			return err
		}
		if err := checkCallerCancelled(ctx, core.InternalContext()); err != nil {
			return err
		}

		liveParent := st.GetConversation(callerID)
		if liveParent != nil && st.IsConvRecordClosedOrClosing(callerID, liveParent) {
			return errors.NewService("conversation-closed", 409, "", map[string]any{"conversationId": callerID})
		}
		if liveParent == nil || strField(liveParent, "lifecycle") != string(records.LifecycleActive) || strField(liveParent, "activeTurnId") != turnID {
			return errors.NewService("cancelled", 499, "", nil)
		}

		liveSnap := st.Surface
		liveChildProfile, ok := liveSnap.ProfileMap[args.ProfileID]
		if !ok || liveChildProfile == nil {
			return errors.NewService("profile-not-found", 404, "", map[string]any{"profileId": args.ProfileID})
		}
		liveParentProfile := liveSnap.ProfileMap[strField(liveParent, "profileKey")]

		childAllowed := surface.EffectiveAllowedSkillIDs(liveChildProfile, liveSnap.SkillMap)
		childAllowedSet := make(map[string]struct{}, len(childAllowed))
		for _, sid := range childAllowed {
			childAllowedSet[sid] = struct{}{}
		}
		childDefaults := surface.EffectiveDefaultSkillIDs(liveChildProfile, liveSnap.SkillMap)

		if args.HasSkills {
			var liveParentVisible []string
			if liveParentProfile != nil {
				liveParentVisible = surface.EffectiveAllowedSkillIDs(liveParentProfile, liveSnap.SkillMap)
			}
			liveInter := intersectSkillSlices(liveParentVisible, childAllowed)
			if _, err := surface.ValidateExplicitSkillIDs(args.Skills, liveSnap.SkillMap, liveInter); err != nil {
				return err
			}
		}

		var inheritedSkills []string
		if liveParentProfile != nil && liveParentProfile.Delegation != nil &&
			liveParentProfile.Delegation.InheritSkills == definitions.InheritSkillsIntersect {
			if ab, ok := liveParent["activeBinding"].(map[string]any); ok && ab != nil {
				for _, sid := range extractStringSlice(ab["loadedSkills"]) {
					if _, inLive := liveSnap.SkillMap[sid]; inLive {
						if _, allowed := childAllowedSet[sid]; allowed {
							inheritedSkills = append(inheritedSkills, sid)
						}
					}
				}
			}
		}

		baseSkills := dedupStringsPreserveOrder(childDefaults, inheritedSkills, args.Skills)
		var finalSkills []string
		if resolution != nil && resolution.HasSkills {
			validated, err := surface.ValidateExplicitSkillIDs(resolution.Skills, liveSnap.SkillMap, childAllowed)
			if err != nil {
				return err
			}
			finalSkills = validated
		} else {
			finalSkills = baseSkills
		}

		var childMeta map[string]any
		if resolution == nil || resolution.Metadata.State() == definitions.MetadataInherit {
			if pm, ok := liveParent["metadata"].(map[string]any); ok && pm != nil {
				childMeta = cloneMap(pm)
			}
		} else if resolution.Metadata.State() == definitions.MetadataSet {
			childMeta, _ = resolution.Metadata.Value()
		}

		finalModel := args.Model
		hasFinalModel := args.HasModel
		if resolution != nil && resolution.Model != "" {
			finalModel = resolution.Model
			hasFinalModel = true
		}

		finalEffort := args.Effort
		if resolution != nil && resolution.Effort.State() != definitions.OverrideUnspecified {
			finalEffort = resolution.Effort
		}

		var finalMaxOut definitions.Override[uint64]
		if resolution != nil && resolution.MaxOutputTokens.State() != definitions.OverrideUnspecified {
			finalMaxOut = resolution.MaxOutputTokens
		}

		var finalPreset string
		var initialTasks []map[string]any
		if resolution != nil {
			finalPreset = resolution.InstructionPreset
			initialTasks = resolution.InitialTasks
		}

		// Release our own reservation under lock right before final prepare so neither ID collision
		// nor double open-child quota counting occurs.
		core.ReleaseSpawnLocked(st, childCID, callerID)

		convRec, err := PrepareConversationLocked(st, CreateConversationOptions{
			ConversationID:    childCID,
			ParentID:          callerID,
			ProfileID:         args.ProfileID,
			Retention:         args.Retention,
			Tools:             args.Tools,
			HasTools:          args.HasTools,
			Skills:            finalSkills,
			HasSkills:         true,
			Model:             finalModel,
			HasModel:          hasFinalModel,
			Effort:            finalEffort,
			MaxOutputTokens:   finalMaxOut,
			InstructionPreset: finalPreset,
			Metadata:          childMeta,
			InitialTasks:      initialTasks,
		}, true, args.RemainingDepth, args.AllowAskUser)
		if err != nil {
			return err
		}

		convRec["createdBy"] = map[string]any{
			"kind":     "delegation",
			"callerId": callerID,
			"turnId":   turnID,
			"callRef":  callRef,
		}

		stamp := util.NowISO()
		var boardChange *storage.Change
		if len(initialTasks) > 0 {
			if liveChildProfile.TaskBoard == nil {
				return errors.NewService("invalid-input", 400, "", map[string]any{
					"field":  "initialTasks",
					"reason": "task-board-disabled",
				})
			}
			maxItems := definitions.DefaultTaskBoardMaxItems
			if liveChildProfile.TaskBoard.MaxItems != nil {
				maxItems = *liveChildProfile.TaskBoard.MaxItems
			}
			board, err := taskboard.BuildInitialTaskBoard(childCID, initialTasks, maxItems, st.Journal.Seq()+1, stamp)
			if err != nil {
				return err
			}
			if board != nil {
				ch := taskboard.BoardChange(board)
				boardChange = &ch
			}
		}

		resModel, resEffPtr, _ := EffectiveBindingValues(convRec, liveChildProfile)
		resEff := ""
		if resEffPtr != nil {
			resEff = *resEffPtr
		}
		depthVal, _ := util.ParseSafeNonNegInt(convRec["depth"])
		remDepthVal, _ := util.ParseSafeNonNegInt(convRec["remainingDepth"])

		if !args.HasPrompt {
			changes := make([]storage.Change, 0, 2)
			changes = append(changes, storage.Change{
				ID:    records.ConversationKey(childCID),
				Value: convRec,
			})
			if boardChange != nil {
				changes = append(changes, *boardChange)
			}
			if _, err := core.CommitWithTimelineLocked(st, changes, host.CommitOptions{}); err != nil {
				return err
			}
			spawnResult = SpawnResult{
				ConversationID: childCID,
				ParentID:       callerID,
				ProfileID:      args.ProfileID,
				Depth:          depthVal,
				RemainingDepth: remDepthVal,
				Retention:      strField(convRec, "retention"),
				Lifecycle:      string(records.LifecycleIdle),
				AcceptsSend:    true,
				Model:          resModel,
				Effort:         resEff,
				Metadata:       cloneMap(childMeta),
			}
			return nil
		}

		// With prompt: single-batch atomic commit creating active child + msg:0 + turn(running) + delegation:<callRef>.
		childTurnID := util.NewUUID()
		reqID := util.NewUUID()
		convRec["lifecycle"] = string(records.LifecycleActive)
		convRec["activeTurnId"] = childTurnID
		convRec["messageCount"] = uint64(1)
		convRec["updatedAt"] = stamp

		openingMsg := map[string]any{
			"index":     uint64(0),
			"role":      "user",
			"content":   args.Prompt,
			"turnId":    childTurnID,
			"requestId": reqID,
			"createdAt": stamp,
		}
		turnRec := records.TurnRecord{
			TurnID:         childTurnID,
			ConversationID: childCID,
			RequestID:      reqID,
			BranchID:       strField(convRec, "activeBranchId"),
			Status:         "running",
			StartedAt:      stamp,
			CreatedAt:      stamp,
		}
		delegRec := records.DelegationRecord{
			DelegationRef:           callRef,
			Kind:                    records.DelegationKindSpawn,
			DelegatorConversationID: callerID,
			DelegatorTurnID:         turnID,
			TargetConversationID:    childCID,
			TargetTurnID:            &childTurnID,
			Status:                  records.DelegationStatusRunning,
			CreatedAt:               stamp,
			DeliveredToDelegator:    false,
			ObservedByDelegator:     false,
		}

		if wg != nil {
			if err := wg.TryInsertDelegationEdge(callerID, childCID, callRef); err != nil {
				return err
			}
		}

		changes := make([]storage.Change, 0, 5)
		changes = append(changes, storage.Change{
			ID:    records.ConversationKey(childCID),
			Value: convRec,
		})
		if boardChange != nil {
			changes = append(changes, *boardChange)
		}
		changes = append(changes,
			storage.Change{ID: records.MessageKey(childCID, 0), Value: openingMsg},
			storage.Change{ID: records.TurnKey(childCID, childTurnID), Value: turnRec},
			storage.Change{ID: records.DelegationKey(callRef), Value: delegRec},
		)
		if _, err := core.CommitWithTimelineLocked(st, changes, host.CommitOptions{}); err != nil {
			if wg != nil {
				wg.RemoveDelegationEdge(callRef)
			}
			return err
		}

		launchTurn.cid = childCID
		launchTurn.turnID = childTurnID
		launchTurn.requestID = reqID
		spawnResult = SpawnResult{
			ConversationID: childCID,
			ParentID:       callerID,
			ProfileID:      args.ProfileID,
			Depth:          depthVal,
			RemainingDepth: remDepthVal,
			Retention:      strField(convRec, "retention"),
			Lifecycle:      string(records.LifecycleActive),
			AcceptsSend:    true,
			Model:          resModel,
			Effort:         resEff,
			TurnID:         childTurnID,
			DelegationRef:  callRef,
			Metadata:       cloneMap(childMeta),
		}
		return nil
	})
	if err != nil {
		return SpawnResult{}, err
	}

	if launchTurn.cid != "" && hostHooks != nil && hostHooks.StartTurn != nil {
		hostHooks.StartTurn(launchTurn.cid, launchTurn.turnID, launchTurn.requestID)
	}
	return spawnResult, nil
}

func checkCallerCancelled(callerCtx, sessionCtx context.Context) error {
	if sessionCtx != nil && sessionCtx.Err() != nil {
		return errors.NewService("session-closed", 503, "", nil)
	}
	if callerCtx != nil && callerCtx.Err() != nil {
		return errors.NewService("cancelled", 499, "", nil)
	}
	return nil
}

func deriveSpawnRaceContext(callerCtx, sessionCtx context.Context) (context.Context, context.CancelFunc) {
	base := surface.WithoutCommitLock(callerCtx)
	raceCtx, cancel := context.WithCancel(base)
	if sessionCtx != nil && sessionCtx.Done() != nil {
		stop := context.AfterFunc(sessionCtx, cancel)
		return raceCtx, func() {
			stop()
			cancel()
		}
	}
	return raceCtx, cancel
}

func invokeResolveSpawn(
	ctx context.Context,
	sessionCtx context.Context,
	fn definitions.ResolveSpawnFn,
	spawnCtx definitions.SpawnResolveContext,
) (*definitions.SpawnResolution, error) {
	type outcome struct {
		res *definitions.SpawnResolution
		err error
	}
	ch := make(chan outcome, 1)
	go func() {
		var (
			r   *definitions.SpawnResolution
			err error
		)
		func() {
			defer func() {
				if rec := recover(); rec != nil {
					err = errors.NewService("spawn-resolution-failed", 500, fmt.Sprintf("resolveSpawn panicked: %v", rec), nil)
				}
			}()
			r, err = fn(ctx, spawnCtx)
		}()
		ch <- outcome{res: r, err: err}
	}()
	select {
	case out := <-ch:
		if out.err != nil && sessionCtx != nil && sessionCtx.Err() != nil {
			return nil, errors.NewService("session-closed", 503, "", nil)
		}
		return out.res, out.err
	case <-ctx.Done():
		if sessionCtx != nil && sessionCtx.Err() != nil {
			return nil, errors.NewService("session-closed", 503, "", nil)
		}
		return nil, errors.NewService("cancelled", 499, "", nil)
	}
}

func parseNonEmptyStringArray(raw any) ([]string, bool) {
	switch arr := raw.(type) {
	case []string:
		out := make([]string, len(arr))
		for i, s := range arr {
			if len(s) == 0 {
				return nil, false
			}
			out[i] = s
		}
		return out, true
	case []any:
		out := make([]string, len(arr))
		for i, item := range arr {
			s, ok := item.(string)
			if !ok || len(s) == 0 {
				return nil, false
			}
			out[i] = s
		}
		return out, true
	default:
		return nil, false
	}
}

func dedupStringsPreserveOrder(groups ...[]string) []string {
	seen := make(map[string]struct{})
	var out []string
	for _, grp := range groups {
		for _, item := range grp {
			if _, dup := seen[item]; dup {
				continue
			}
			seen[item] = struct{}{}
			out = append(out, item)
		}
	}
	if out == nil {
		return []string{}
	}
	return out
}

func intersectSkillSlices(a, b []string) []string {
	if len(a) == 0 || len(b) == 0 {
		return nil
	}
	bSet := make(map[string]struct{}, len(b))
	for _, s := range b {
		bSet[s] = struct{}{}
	}
	var out []string
	for _, s := range a {
		if _, ok := bSet[s]; ok {
			out = append(out, s)
		}
	}
	return out
}
