package server

import (
	"cmp"
	"context"
	"maps"
	"slices"
	"strings"

	"github.com/LordCasser/solaris-agent/go/v2/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/host"
	"github.com/LordCasser/solaris-agent/go/v2/internal/session"
	"github.com/LordCasser/solaris-agent/go/v2/internal/storage"
	"github.com/LordCasser/solaris-agent/go/v2/internal/surface"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

// Compile-time verification that *serverSkillSink satisfies surface.SkillSurfaceSink.
var _ surface.SkillSurfaceSink = (*serverSkillSink)(nil)

// serverSkillSink is the L5 implementation of L3 surface.SkillSurfaceSink bound 1-to-1
// onto an AgentServer's SkillLoader.
type serverSkillSink struct {
	server *AgentServer
}

func (sk *serverSkillSink) ApplySkills(
	ctx context.Context,
	skills []definitions.SkillDefinition,
) (surface.SkillSurfaceApplyResult, error) {
	if sk == nil || sk.server == nil {
		return surface.SkillSurfaceApplyResult{}, errors.NewService("server-closed", 503, "", nil)
	}
	res, err := sk.server.updateSurfaceInternal(ctx, surface.UpdateSurfacePatch{
		Skills:    skills,
		HasSkills: true,
	}, true)
	if err != nil {
		return surface.SkillSurfaceApplyResult{}, err
	}
	return surface.SkillSurfaceApplyResult{
		Changed:    res.Changed,
		Generation: res.Generation,
	}, nil
}

// UpdateSurface is the single atomic hot-update entry point for providers, profiles,
// defaultProfileId, core static registeredTools (preserving startup MCP tools), dynamic
// toolGroups, skills (rejected with `409 skill-loader-managed` when a SkillLoader is bound),
// and workspaceInstructions.
//
// Strictly enforces:
//   - `surface.CheckNotReentrant(ctx)` -> `409 reentrant-surface-update`
//   - Acyclic lock order: `updateSem -> surfaceGate(write) -> lifecycleMu -> ascending sessionID SessionCore.mu -> surfaceMu`
//   - O(1) fast path when `!surface.IsSurfaceShrunk(oldSnap, candidate)`
//   - Unconditional rejection of in-flight `pendingSpawn` shrink (`409 model-in-use` / `409 effort-in-use`)
//   - `bindingFallback(PhaseSurfaceUpdate)` evaluation over active-branch conversations and
//     queued `pending-directive`s (fail-closed `400 invalid-fallback-binding` on invalid custom callback)
//   - Synchronous `BINDING_KEY` advancement ONLY for previously compatible sessions (never laundering cold-drifted sessions)
//   - Linearizable retired tool handler draining (`UpdateSurfaceResult.Retired`) and
//     per-conversation `tools_changed` & `skills_changed` broadcasts across all unclosed conversations.
func (s *AgentServer) UpdateSurface(ctx context.Context, patch UpdateSurfacePatch) (UpdateSurfaceResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := surface.CheckNotReentrant(ctx); err != nil {
		return UpdateSurfaceResult{}, err
	}
	if err := s.ensureOpen(); err != nil {
		return UpdateSurfaceResult{}, err
	}
	if s.skillLoader != nil && (patch.HasSkills || len(patch.Skills) > 0) {
		return UpdateSurfaceResult{}, errors.NewService("skill-loader-managed", 409, "", nil)
	}
	return s.updateSurfaceInternal(ctx, patch, false)
}

func (s *AgentServer) updateSurfaceInternal(
	ctx context.Context,
	patch surface.UpdateSurfacePatch,
	fromSkillLoader bool,
) (surface.UpdateSurfaceResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := surface.CheckNotReentrant(ctx); err != nil {
		return surface.UpdateSurfaceResult{}, err
	}
	if err := s.ensureOpen(); err != nil {
		return surface.UpdateSurfaceResult{}, err
	}
	if !fromSkillLoader && s.skillLoader != nil && (patch.HasSkills || len(patch.Skills) > 0) {
		return surface.UpdateSurfaceResult{}, errors.NewService("skill-loader-managed", 409, "", nil)
	}

	if patch.HasToolGroups || len(patch.ToolGroups) > 0 {
		for _, gid := range slices.Sorted(maps.Keys(patch.ToolGroups)) {
			if gid == definitions.DefaultToolGroup || !util.IsValidToolGroup(gid) {
				return surface.UpdateSurfaceResult{}, errors.NewService("invalid-tool", 400, "", map[string]any{
					"field":  "toolGroups",
					"group":  gid,
					"reason": "invalid-group-id",
				})
			}
		}
	}

	// 1. Acquire updateSem (cancel-safe).
	select {
	case s.updateSem <- struct{}{}:
	case <-ctx.Done():
		return surface.UpdateSurfaceResult{}, cancelledError(ctx.Err())
	}
	defer func() { <-s.updateSem }()

	// 2. Acquire surfaceGate(write), draining all concurrent CreateSession/OpenSession/ForkSession readers.
	releaseGate, err := s.surfaceGate.AcquireWrite(ctx)
	if err != nil {
		return surface.UpdateSurfaceResult{}, err
	}
	defer releaseGate()

	// 3. Under brief lifecycleMu, mark surfaceUpdating + activeOps and snapshot sorted open sessions.
	type openPair struct {
		sid  string
		sess *session.Session
	}
	s.lifecycleMu.Lock()
	if s.lc.closed {
		s.lifecycleMu.Unlock()
		return surface.UpdateSurfaceResult{}, errors.NewService("server-closed", 503, "", nil)
	}
	s.lc.surfaceUpdating = true
	s.lc.activeOps++
	sessionsSorted := make([]openPair, 0, len(s.lc.openSessions))
	for sid, sess := range s.lc.openSessions {
		if sess == nil {
			continue
		}
		if _, closing := s.lc.closing[sid]; closing {
			continue
		}
		sessionsSorted = append(sessionsSorted, openPair{sid: sid, sess: sess})
	}
	s.lifecycleMu.Unlock()

	defer func() {
		s.lifecycleMu.Lock()
		s.lc.surfaceUpdating = false
		s.lc.activeOps--
		s.lifecycleMu.Unlock()
		s.lifecycleBroadcaster.Broadcast()
	}()

	slices.SortFunc(sessionsSorted, func(a, b openPair) int {
		return cmp.Compare(a.sid, b.sid)
	})

	// 4. Acquire all open sessions' SessionCore.mu strictly in ascending sessionID order.
	type lockedSession struct {
		sid    string
		sess   *session.Session
		st     *host.SessionState
		unlock func()
	}
	locked := make([]lockedSession, 0, len(sessionsSorted))
	defer func() {
		for i := len(locked) - 1; i >= 0; i-- {
			locked[i].unlock()
		}
	}()

	for _, pair := range sessionsSorted {
		st, unlock := pair.sess.LockStateRaw()
		if st == nil || st.Closed || st.ResourcesClosing || st.ResourcesClosed {
			unlock()
			continue
		}
		locked = append(locked, lockedSession{
			sid:    pair.sid,
			sess:   pair.sess,
			st:     st,
			unlock: unlock,
		})
	}

	// Guard against synchronous reentrancy from any custom callback invoked while locks are held.
	exitScope := surface.EnterCommitCallbackScope()
	defer exitScope()

	// 5. Read current surface (leaf lock) and construct candidate snapshot on a copy.
	oldSnap := s.surfaceSnapshot()
	candidate, err := buildCandidateSurfaceSnapshot(oldSnap, patch)
	if err != nil {
		return surface.UpdateSurfaceResult{}, err
	}

	// 6. O(1) fast path when surface did not shrink; otherwise run active-branch referential
	// integrity & bindingFallback(PhaseSurfaceUpdate) checks across all open sessions.
	if surface.IsSurfaceShrunk(oldSnap, candidate) {
		for _, ls := range locked {
			if err := validateShrunkSessionLocked(
				ls.sid,
				ls.st,
				oldSnap,
				candidate,
				s.bindingFallback,
			); err != nil {
				return surface.UpdateSurfaceResult{}, err
			}
		}
	}

	// 7. Separate declarative changes (bump generation) from callable-only hot swaps.
	diff := surface.DiffSnapshots(oldSnap, candidate)
	if !diff.DeclarationsChanged && !diff.CallbacksChanged {
		return surface.UpdateSurfaceResult{
			Generation: oldSnap.Generation,
			Changed:    false,
			Retired:    closedEmptyChan(),
		}, nil
	}

	nextSnap := candidate.WithGeneration(diff.NextGeneration)

	// 8. Capture pre-update compatibility & tool/skill watch baselines BEFORE swapping surface.
	preCompatible := make([]bool, len(locked))
	var (
		beforeTools  []map[string]surface.ConversationToolsSnapshot
		beforeSkills []map[string]map[string][]byte
	)
	if diff.DeclarationsChanged {
		beforeTools = make([]map[string]surface.ConversationToolsSnapshot, len(locked))
		beforeSkills = make([]map[string]map[string][]byte, len(locked))
	}
	for i, ls := range locked {
		if status, sErr := ls.sess.Core().ImplementationStatusForSurfaceLocked(ls.st, oldSnap); sErr == nil {
			preCompatible[i] = status.Compatible
		}
		if diff.DeclarationsChanged {
			beforeTools[i] = ls.sess.CaptureToolWatchStatesLocked(ls.st)
			beforeSkills[i] = ls.sess.CaptureSkillWatchStatesLocked(ls.st)
		}
	}

	// 9. Brief leaf write lock ONLY to swap the immutable *HostSurfaceSnapshot.
	s.surfaceMu.Lock()
	s.surface = nextSnap
	s.surfaceMu.Unlock()

	// 10. Capture linearizable retired channel while STILL holding all open sessions' SessionCore.mu.
	retired := s.inFlightTools.RetireMatching(diff.RetiredToolTargets)

	// 11. Advance BINDING_KEY ONLY for previously compatible sessions, install nextSnap onto
	// every open session, and emit `tools_changed` & `skills_changed` watch diffs.
	stamp := util.NowISO()
	bindingFailures := make(map[string]string)

	for i, ls := range locked {
		if preCompatible[i] {
			statusAfter, sErr := ls.sess.Core().ImplementationStatusWithPhaseLocked(
				ls.st,
				nextSnap,
				surface.PhaseSurfaceUpdate,
			)
			if sErr == nil && statusAfter.BoundHash != statusAfter.AvailableHash {
				if _, aErr := ls.st.Journal.Append([]storage.Change{{
					ID: records.BindingKey,
					Value: records.BindingRecord{
						BoundHash:     statusAfter.AvailableHash,
						AvailableHash: statusAfter.AvailableHash,
						BoundAt:       stamp,
					},
				}}); aErr != nil {
					bindingFailures[ls.sid] = extractErrorCode(aErr)
				}
			}
		}

		var (
			bt map[string]surface.ConversationToolsSnapshot
			bs map[string]map[string][]byte
		)
		if diff.DeclarationsChanged {
			bt = beforeTools[i]
			bs = beforeSkills[i]
		}
		_ = ls.sess.ApplySurfaceUpdateResultLocked(ls.st, nextSnap, bt, bs)
		if !preCompatible[i] && ls.st.Compatible {
			ls.st.ColdOpenDrifted = false
		}
	}

	if len(bindingFailures) == 0 {
		bindingFailures = nil
	}
	return surface.UpdateSurfaceResult{
		Generation:      nextSnap.Generation,
		Changed:         diff.DeclarationsChanged,
		Retired:         retired,
		BindingFailures: bindingFailures,
	}, nil
}

func buildCandidateSurfaceSnapshot(
	oldSnap *surface.HostSurfaceSnapshot,
	patch surface.UpdateSurfacePatch,
) (*surface.HostSurfaceSnapshot, error) {
	nextProviders := oldSnap.Providers
	if patch.HasProviders || patch.Providers != nil {
		nextProviders = patch.Providers
	}

	explicitProfiles := patch.HasProfiles || patch.Profiles != nil
	var nextProfiles []*definitions.ProfileDefinition
	if explicitProfiles {
		nextProfiles = patch.Profiles
	} else {
		// Preserve oldSnap.FirstProfileID as element 0 so implicit defaultProfileId never shifts
		// when profiles are not replaced in patch.
		nextProfiles = make([]*definitions.ProfileDefinition, 0, len(oldSnap.Profiles))
		if oldSnap.FirstProfileID != "" {
			if first, ok := oldSnap.ProfileMap[oldSnap.FirstProfileID]; ok && first != nil {
				nextProfiles = append(nextProfiles, first)
			}
		}
		for _, p := range oldSnap.Profiles {
			if p != nil && p.ID != oldSnap.FirstProfileID {
				nextProfiles = append(nextProfiles, p)
			}
		}
	}

	var nextDefaultProfileID string
	switch patch.DefaultProfileID.State() {
	case definitions.OverrideSet:
		v, _ := patch.DefaultProfileID.Value()
		nextDefaultProfileID = v
	case definitions.OverrideClear:
		nextDefaultProfileID = ""
	default:
		if oldSnap.ExplicitDefaultProfileID != nil {
			nextDefaultProfileID = *oldSnap.ExplicitDefaultProfileID
		}
	}

	startupMCPTools := make([]*definitions.ToolDefinition, 0, len(oldSnap.StartupMCPTools))
	for _, name := range slices.Sorted(maps.Keys(oldSnap.StartupMCPTools)) {
		startupMCPTools = append(startupMCPTools, oldSnap.StartupMCPTools[name])
	}

	explicitStaticTools := patch.HasRegisteredTools || patch.RegisteredTools != nil
	var nextStaticRegTools []*definitions.ToolDefinition
	if explicitStaticTools {
		nextStaticRegTools = patch.RegisteredTools
	} else {
		nextStaticRegTools = make([]*definitions.ToolDefinition, 0, len(oldSnap.StaticRegisteredTools))
		for _, name := range slices.Sorted(maps.Keys(oldSnap.StaticRegisteredTools)) {
			nextStaticRegTools = append(nextStaticRegTools, oldSnap.StaticRegisteredTools[name])
		}
	}

	nextToolGroups := make(map[string]definitions.ToolGroupUpdate, len(oldSnap.ToolGroups))
	for gid, grp := range oldSnap.ToolGroups {
		if grp == nil {
			continue
		}
		grpTools := make([]*definitions.ToolDefinition, 0, len(grp.Tools))
		for _, name := range slices.Sorted(maps.Keys(grp.Tools)) {
			grpTools = append(grpTools, grp.Tools[name])
		}
		enabled := grp.Enabled
		nextToolGroups[gid] = definitions.ToolGroupUpdate{
			Tools:    grpTools,
			Kind:     grp.Kind,
			Delivery: grp.Delivery,
			Enabled:  &enabled,
		}
	}
	var explicitToolGroups map[string]struct{}
	if patch.HasToolGroups || len(patch.ToolGroups) > 0 {
		explicitToolGroups = make(map[string]struct{}, len(patch.ToolGroups))
		for _, gid := range slices.Sorted(maps.Keys(patch.ToolGroups)) {
			upd := patch.ToolGroups[gid]
			if upd == nil {
				delete(nextToolGroups, gid)
			} else {
				nextToolGroups[gid] = *upd
				explicitToolGroups[gid] = struct{}{}
			}
		}
	}

	nextSkills := oldSnap.CloneSkills()
	if patch.HasSkills {
		nextSkills = patch.Skills
	}

	var nextWorkspaceInstructions *string
	switch patch.WorkspaceInstructions.State() {
	case definitions.OverrideSet:
		v, _ := patch.WorkspaceInstructions.Value()
		nextWorkspaceInstructions = &v
	case definitions.OverrideClear:
		nextWorkspaceInstructions = nil
	default:
		nextWorkspaceInstructions = cloneStringPtr(oldSnap.WorkspaceInstructions)
	}

	return surface.BuildSurfaceSnapshot(surface.BuildSurfaceOptions{
		Generation:                    oldSnap.Generation,
		Providers:                     nextProviders,
		Profiles:                      nextProfiles,
		DefaultProfileID:              nextDefaultProfileID,
		StartupMCPTools:               startupMCPTools,
		RegisteredTools:               nextStaticRegTools,
		ToolGroups:                    nextToolGroups,
		Skills:                        nextSkills,
		WorkspaceInstructions:         nextWorkspaceInstructions,
		Prev:                          oldSnap,
		ExplicitlySuppliedStaticTools: explicitStaticTools,
		ExplicitlySuppliedToolGroups:  explicitToolGroups,
		ExplicitlySuppliedProfiles:    explicitProfiles,
	})
}

type presetRef struct {
	profileKey string
	preset     string
}

type convBindingRef struct {
	cid           string
	profileKey    string
	activeBinding map[string]any
}

func validateShrunkSessionLocked(
	sid string,
	st *host.SessionState,
	oldSnap *surface.HostSurfaceSnapshot,
	candidate *surface.HostSurfaceSnapshot,
	policy surface.BindingFallbackPolicy,
) error {
	if st == nil || st.Journal == nil {
		return nil
	}
	ws := st.Journal.WorkingSet()

	refProfiles := make(map[string]struct{})
	refInstPresets := make(map[presetRef]string)   // presetRef -> first cid
	refSettlePresets := make(map[presetRef]string) // presetRef -> first cid
	convProfileByID := make(map[string]string)
	var convRecords []convBindingRef

	if meta, ok := ws[records.SessionMetaKey].(map[string]any); ok && meta != nil {
		if rootPID, _ := meta["rootProfileId"].(string); rootPID != "" {
			refProfiles[rootPID] = struct{}{}
		}
	}

	// Deterministic ascending scan over active-branch conversations (including closed conversations
	// on the active branch). Frozen historical branches are NOT scanned here; Rewind gates them.
	for _, key := range slices.Sorted(maps.Keys(ws)) {
		if !strings.HasPrefix(key, records.ConversationPrefix) {
			continue
		}
		val, ok := ws[key].(map[string]any)
		if !ok || val == nil {
			continue
		}
		cid := cmp.Or(strField(val, "conversationId"), strings.TrimPrefix(key, records.ConversationPrefix))
		pk := strField(val, "profileKey")
		if pk != "" {
			refProfiles[pk] = struct{}{}
			if cid != "" {
				convProfileByID[cid] = pk
				ab, _ := val["activeBinding"].(map[string]any)
				convRecords = append(convRecords, convBindingRef{
					cid:           cid,
					profileKey:    pk,
					activeBinding: ab,
				})
			}
		}
		if ab, ok := val["activeBinding"].(map[string]any); ok && ab != nil {
			if ip := strField(ab, "instructionPreset"); ip != "" {
				pr := presetRef{profileKey: pk, preset: ip}
				if _, exists := refInstPresets[pr]; !exists {
					refInstPresets[pr] = cid
				}
			}
			if sp := strField(ab, "settlePreset"); sp != "" {
				pr := presetRef{profileKey: pk, preset: sp}
				if _, exists := refSettlePresets[pr]; !exists {
					refSettlePresets[pr] = cid
				}
			}
		}
	}

	// 1. In-flight pendingSpawn reservations NEVER fall back regardless of BindingFallbackPolicy!
	for pid, cnt := range st.PendingSpawnProfiles {
		if cnt > 0 && pid != "" {
			refProfiles[pid] = struct{}{}
		}
	}
	for _, childCID := range slices.Sorted(maps.Keys(st.PendingSpawnBindings)) {
		pb := st.PendingSpawnBindings[childCID]
		if pb.ProfileKey != "" {
			_, hadOld := oldSnap.ProfileMap[pb.ProfileKey]
			_, hasNew := candidate.ProfileMap[pb.ProfileKey]
			if hadOld && !hasNew {
				return errors.NewService("surface-in-use", 409, "", map[string]any{
					"sessionId":      sid,
					"conversationId": childCID,
					"profileId":      pb.ProfileKey,
				})
			}
		}
		if pb.Model != "" {
			_, oldEntry, oldErr := definitions.LookupCatalogModel(oldSnap.ProviderMap, pb.Model)
			_, candEntry, candErr := definitions.LookupCatalogModel(candidate.ProviderMap, pb.Model)
			if oldErr == nil && candErr != nil {
				return errors.NewService("model-in-use", 409, "", map[string]any{
					"sessionId":      sid,
					"conversationId": childCID,
					"profileId":      pb.ProfileKey,
					"model":          pb.Model,
				})
			}
			oldProf := oldSnap.ProfileMap[pb.ProfileKey]
			candProf := candidate.ProfileMap[pb.ProfileKey]
			if oldProf != nil && candProf != nil &&
				surface.ProfileAllowsModel(oldProf, pb.Model) &&
				!surface.ProfileAllowsModel(candProf, pb.Model) {
				return errors.NewService("model-in-use", 409, "", map[string]any{
					"sessionId":      sid,
					"conversationId": childCID,
					"profileId":      pb.ProfileKey,
					"model":          pb.Model,
					"reason":         "outside-profile-allowed-models",
				})
			}
			if pb.Effort != nil && *pb.Effort != "" && oldErr == nil && candErr == nil {
				oldEffs := surface.EntryReasoningEfforts(oldEntry)
				candEffs := surface.EntryReasoningEfforts(candEntry)
				if slices.Contains(oldEffs, *pb.Effort) && !slices.Contains(candEffs, *pb.Effort) {
					return errors.NewService("effort-in-use", 409, "", map[string]any{
						"sessionId":        sid,
						"conversationId":   childCID,
						"profileId":        pb.ProfileKey,
						"model":            pb.Model,
						"effort":           *pb.Effort,
						"supportedEfforts": candEffs,
					})
				}
			}
		}
	}

	// Collect queued pending-directives grouped per conversation.
	queuedByConv := make(map[string][]map[string]any)
	for _, key := range slices.Sorted(maps.Keys(ws)) {
		cid, _, ok := records.ParsePendingDirectiveKey(key)
		if !ok {
			continue
		}
		val, okObj := ws[key].(map[string]any)
		if !okObj || val == nil || strField(val, "status") != string(records.PendingDirectiveQueued) {
			continue
		}
		pk := convProfileByID[cid]
		for _, b := range extractDirectiveBehaviors(val) {
			switch strField(b, "type") {
			case "instructions":
				if ip := strField(b, "preset"); ip != "" {
					pr := presetRef{profileKey: pk, preset: ip}
					if _, exists := refInstPresets[pr]; !exists {
						refInstPresets[pr] = cid
					}
				}
			case "settlePolicy":
				if sp := strField(b, "preset"); sp != "" {
					pr := presetRef{profileKey: pk, preset: sp}
					if _, exists := refSettlePresets[pr]; !exists {
						refSettlePresets[pr] = cid
					}
				}
			}
		}
		queuedByConv[cid] = append(queuedByConv[cid], val)
	}

	// 2. Profiles, instructionPresets, and settlePresets NEVER fall back (`409 surface-in-use`).
	for _, pid := range slices.Sorted(maps.Keys(refProfiles)) {
		if _, hadOld := oldSnap.ProfileMap[pid]; hadOld {
			if _, hasNew := candidate.ProfileMap[pid]; !hasNew {
				return errors.NewService("surface-in-use", 409, "", map[string]any{
					"sessionId": sid,
					"profileId": pid,
				})
			}
		}
	}
	comparePresetRef := func(a, b presetRef) int {
		if c := cmp.Compare(a.profileKey, b.profileKey); c != 0 {
			return c
		}
		return cmp.Compare(a.preset, b.preset)
	}
	instRefs := slices.Collect(maps.Keys(refInstPresets))
	slices.SortFunc(instRefs, comparePresetRef)
	for _, pr := range instRefs {
		cid := refInstPresets[pr]
		oldProf := oldSnap.ProfileMap[pr.profileKey]
		candProf := candidate.ProfileMap[pr.profileKey]
		if oldProf != nil && candProf != nil {
			if _, hadOld := oldProf.InstructionPresets[pr.preset]; hadOld {
				if _, hasNew := candProf.InstructionPresets[pr.preset]; !hasNew {
					return errors.NewService("surface-in-use", 409, "", map[string]any{
						"sessionId":         sid,
						"conversationId":    cid,
						"profileId":         pr.profileKey,
						"instructionPreset": pr.preset,
					})
				}
			}
		}
	}
	settleRefs := slices.Collect(maps.Keys(refSettlePresets))
	slices.SortFunc(settleRefs, comparePresetRef)
	for _, pr := range settleRefs {
		cid := refSettlePresets[pr]
		oldProf := oldSnap.ProfileMap[pr.profileKey]
		candProf := candidate.ProfileMap[pr.profileKey]
		if oldProf != nil && candProf != nil {
			if _, hadOld := oldProf.Completion.SettlePresets[pr.preset]; hadOld {
				if _, hasNew := candProf.Completion.SettlePresets[pr.preset]; !hasNew {
					return errors.NewService("surface-in-use", 409, "", map[string]any{
						"sessionId":      sid,
						"conversationId": cid,
						"profileId":      pr.profileKey,
						"settlePreset":   pr.preset,
					})
				}
			}
		}
	}

	// 3. Active-branch persisted conversation bindings & queued pending-directives governed by
	// BindingFallbackPolicy under PhaseSurfaceUpdate.
	oldPhase := surface.PhaseExecution
	if st.ColdOpenDrifted {
		oldPhase = surface.PhaseOpen
	}

	evalBinding := func(
		cid string,
		oldProf *definitions.ProfileDefinition,
		candProf *definitions.ProfileDefinition,
		oldB map[string]any,
		candB map[string]any,
	) (oldUpdated, candUpdated map[string]any, err error) {
		oldRes, oldErr := surface.ResolveBindingWithFallback(
			oldSnap,
			policy,
			oldPhase,
			sid,
			cid,
			oldProf,
			oldB,
		)
		candRes, candErr := surface.ResolveBindingWithFallback(
			candidate,
			policy,
			surface.PhaseSurfaceUpdate,
			sid,
			cid,
			candProf,
			candB,
		)
		if candErr != nil {
			// Always fail closed on invalid/throwing custom fallback callbacks even on cold-drifted sessions.
			if errors.IsCode(candErr, "invalid-fallback-binding") {
				return nil, nil, candErr
			}
			// Do not deadlock unrelated UpdateSurface calls over a cold-drifted binding already
			// legitimately unresolvable on oldSnap.
			oldLegitDrifted := oldErr != nil && !errors.IsCode(oldErr, "invalid-fallback-binding")
			if oldLegitDrifted && (errors.IsCode(candErr, "model-in-use") || errors.IsCode(candErr, "effort-in-use")) {
				return nil, nil, nil
			}
			return nil, nil, candErr
		}
		if oldErr == nil && oldRes != nil {
			oldUpdated = oldRes.UpdatedActiveBinding
		}
		if candRes != nil {
			candUpdated = candRes.UpdatedActiveBinding
		}
		return oldUpdated, candUpdated, nil
	}

	for _, rec := range convRecords {
		oldProf := oldSnap.ProfileMap[rec.profileKey]
		candProf := candidate.ProfileMap[rec.profileKey]
		if oldProf == nil || candProf == nil {
			continue
		}
		oldUpd, candUpd, err := evalBinding(rec.cid, oldProf, candProf, rec.activeBinding, rec.activeBinding)
		if err != nil {
			return err
		}
		oldProj := rec.activeBinding
		if oldUpd != nil {
			oldProj = oldUpd
		}
		candProj := rec.activeBinding
		if candUpd != nil {
			candProj = candUpd
		}

		pds := queuedByConv[rec.cid]
		if len(pds) == 0 {
			continue
		}
		slices.SortFunc(pds, compareQueuedPendingDirectives)
		for _, pd := range pds {
			if nb, ok := pd["nextBinding"].(map[string]any); ok && nb != nil {
				if _, _, err := evalBinding(rec.cid, oldProf, candProf, nb, nb); err != nil {
					return err
				}
			}
			behaviors := extractDirectiveBehaviors(pd)
			if hasBindingDeltaBehavior(behaviors) {
				oldProj = surface.ProjectBindingDeltaL3(oldProj, behaviors, oldProf, oldSnap.ProviderMap)
				candProj = surface.ProjectBindingDeltaL3(candProj, behaviors, candProf, candidate.ProviderMap)
				oU, cU, err := evalBinding(rec.cid, oldProf, candProf, oldProj, candProj)
				if err != nil {
					return err
				}
				if oU != nil {
					oldProj = oU
				}
				if cU != nil {
					candProj = cU
				}
			}
		}
	}

	return nil
}

func extractDirectiveBehaviors(pd map[string]any) []map[string]any {
	if pd == nil {
		return nil
	}
	if b := toMapSlice(pd["behaviors"]); len(b) > 0 {
		return b
	}
	if red, ok := pd["reduced"].(map[string]any); ok && red != nil {
		return toMapSlice(red["behaviors"])
	}
	return nil
}

func toMapSlice(raw any) []map[string]any {
	switch arr := raw.(type) {
	case []map[string]any:
		return arr
	case []any:
		out := make([]map[string]any, 0, len(arr))
		for _, item := range arr {
			if obj, ok := item.(map[string]any); ok && obj != nil {
				out = append(out, obj)
			}
		}
		return out
	default:
		return nil
	}
}

func hasBindingDeltaBehavior(behaviors []map[string]any) bool {
	for _, b := range behaviors {
		switch strField(b, "type") {
		case "model", "effort", "maxOutputTokens":
			return true
		}
	}
	return false
}

func compareQueuedPendingDirectives(a, b map[string]any) int {
	rank := func(m map[string]any) int {
		switch strField(m, "control") {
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
	if c := cmp.Compare(rank(a), rank(b)); c != 0 {
		return c
	}
	seqA, _ := util.ParseSafeNonNegInt(a["sequence"])
	seqB, _ := util.ParseSafeNonNegInt(b["sequence"])
	if c := cmp.Compare(seqA, seqB); c != 0 {
		return c
	}
	return cmp.Compare(strField(a, "requestId"), strField(b, "requestId"))
}

func extractErrorCode(err error) string {
	if se, ok := errors.AsServiceError(err); ok && se.Code != "" {
		return se.Code
	}
	if err != nil {
		return err.Error()
	}
	return "binding-write-failed"
}

func closedEmptyChan() <-chan struct{} {
	ch := make(chan struct{})
	close(ch)
	return ch
}
