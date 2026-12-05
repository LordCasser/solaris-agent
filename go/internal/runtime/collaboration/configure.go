package collaboration

import (
	"cmp"
	"context"
	"strings"

	"github.com/LordCasser/solaris-agent/go/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/internal/errors"
	"github.com/LordCasser/solaris-agent/go/internal/records"
	rtcontext "github.com/LordCasser/solaris-agent/go/internal/runtime/context"
	"github.com/LordCasser/solaris-agent/go/internal/runtime/host"
	"github.com/LordCasser/solaris-agent/go/internal/storage"
	"github.com/LordCasser/solaris-agent/go/internal/surface"
	"github.com/LordCasser/solaris-agent/go/internal/util"
)

var configureArgumentKeys = []string{
	"targetId",
	"model",
	"effort",
}

// ConfigureArgs holds strictly validated arguments for the built-in `conversation_configure` tool.
// `maxOutputTokens` is strictly forbidden in model tool arguments (host-only via ConversationConfigurePatch).
type ConfigureArgs struct {
	TargetID string
	Model    string
	HasModel bool
	Effort   definitions.Override[string]
}

// ConfigureResult is the full outcome returned by ExecuteConfigureLocked / ExecuteConfigure.
type ConfigureResult struct {
	ConversationID  string         `json:"conversationId"`
	Lifecycle       string         `json:"lifecycle"`
	Applied         string         `json:"applied"` // "immediate" | "queued"
	Model           string         `json:"model"`
	Effort          string         `json:"effort,omitempty"`
	MaxOutputTokens *uint64        `json:"maxOutputTokens,omitempty"`
	Projected       map[string]any `json:"-"`
	Conversation    map[string]any `json:"-"`
}

// ConfigureToolResult is the exact canonical JSON receipt returned by `conversation_configure`.
type ConfigureToolResult struct {
	ConversationID string `json:"conversationId"`
	Lifecycle      string `json:"lifecycle"`
	Applied        string `json:"applied"` // "immediate" | "queued"
	Model          string `json:"model"`
	Effort         string `json:"effort,omitempty"`
}

// ToToolResult projects a ConfigureResult into the built-in `conversation_configure` tool receipt
// (`{ conversationId, lifecycle, applied, model, effort? }`, omitting host-only `maxOutputTokens`).
func (r ConfigureResult) ToToolResult() ConfigureToolResult {
	return ConfigureToolResult{
		ConversationID: r.ConversationID,
		Lifecycle:      r.Lifecycle,
		Applied:        r.Applied,
		Model:          r.Model,
		Effort:         r.Effort,
	}
}

// ParseConfigureArgs strictly validates `conversation_configure` arguments:
//   - `additionalProperties: false` (keys strictly `targetId`, `model`, `effort`; rejects `maxOutputTokens`);
//   - requires at least one of `model` or `effort`;
//   - NEVER trims `targetId`, `model`, or `effort` (Golden parity);
//   - `effort` accepts explicit `null` (`OverrideClear`) or non-empty string (`OverrideSet`).
func ParseConfigureArgs(raw any) (ConfigureArgs, error) {
	obj, ok := raw.(map[string]any)
	if !ok || obj == nil {
		return ConfigureArgs{}, errors.NewService("invalid-arguments", 400, "", nil)
	}
	if err := util.OnlyKeys(obj, configureArgumentKeys, "invalid-arguments"); err != nil {
		return ConfigureArgs{}, err
	}

	targetID, ok := obj["targetId"].(string)
	if !ok || len(targetID) == 0 {
		return ConfigureArgs{}, errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "targetId"})
	}

	rawModel, hasModel := obj["model"]
	rawEffort, hasEffort := obj["effort"]
	if !hasModel && !hasEffort {
		return ConfigureArgs{}, errors.NewService("invalid-arguments", 400, "", map[string]any{
			"reason": "empty-configure-patch",
		})
	}

	args := ConfigureArgs{
		TargetID: targetID,
	}

	if hasModel {
		s, ok := rawModel.(string)
		if !ok || len(s) == 0 {
			return ConfigureArgs{}, errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "model"})
		}
		// Golden parity: NEVER trim model!
		args.Model = s
		args.HasModel = true
	}

	if hasEffort {
		if rawEffort == nil {
			args.Effort = definitions.Clear[string]()
		} else if s, ok := rawEffort.(string); ok && len(s) > 0 {
			args.Effort = definitions.Set(s)
		} else {
			return ConfigureArgs{}, errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "effort"})
		}
	}

	return args, nil
}

// ConfigurePatchFromArgs converts validated ConfigureArgs into a definitions.ConversationConfigurePatch.
func ConfigurePatchFromArgs(args ConfigureArgs) definitions.ConversationConfigurePatch {
	patch := definitions.ConversationConfigurePatch{
		Effort: args.Effort,
	}
	if args.HasModel {
		patch.Model = args.Model
	}
	return patch
}

// ExecuteConfigure runs non-waking safe-boundary configuration for targetID (handling both
// built-in `conversation_configure` when requiredAncestor != "" and host `handle.Configure`
// when requiredAncestor == "").
//
// When targetID is `paused` while its driver is still unwinding, waits unlocked via
// `hostHooks.WaitDriverStopped` and retries until the driver has settled.
func ExecuteConfigure(
	ctx context.Context,
	core *host.SessionCore,
	hostHooks *CollaborationHost,
	targetID string,
	patch definitions.ConversationConfigurePatch,
	requiredAncestor string,
) (ConfigureResult, error) {
	if core == nil {
		return ConfigureResult{}, errors.NewService("session-closed", 503, "", nil)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if _, err := buildConfigureBehaviors(patch); err != nil {
		return ConfigureResult{}, err
	}

	for {
		var (
			result       ConfigureResult
			waitUnwindID string
		)
		err := core.WithState(ctx, func(st *host.SessionState) error {
			conv := st.GetConversation(targetID)
			if conv != nil && strField(conv, "lifecycle") == string(records.LifecyclePaused) &&
				hostHooks != nil && hostHooks.isDriverRunningLocked(st, targetID) && hostHooks.WaitDriverStopped != nil {
				waitUnwindID = targetID
				return nil
			}
			r, err := ExecuteConfigureLocked(core, st, hostHooks, targetID, patch, requiredAncestor)
			if err != nil {
				return err
			}
			result = r
			return nil
		})
		if err != nil {
			return ConfigureResult{}, err
		}
		if waitUnwindID != "" {
			if err := hostHooks.WaitDriverStopped(ctx, waitUnwindID); err != nil {
				return ConfigureResult{}, err
			}
			continue
		}
		return result, nil
	}
}

// ExecuteConfigureLocked performs atomic non-waking safe-boundary configuration under SessionCore.mu:
//   - Existence (`404 conversation-not-found`) -> optional descendant check (`403 not-descendant`) ->
//     closed/closing check (`409 target-closed` when requiredAncestor != "", else `409 conversation-closed`);
//   - Active turn: projects `activeBinding -> queued pending-directives`, dual-validates against BOTH
//     turn-pinned surface and live surface, queues non-interruptive config-only `steer` (`applied: "queued"`);
//   - Paused: updates `activeBinding` in-place preserving `lifecycle: "paused"`, `pauseReason`, `pauseNote`,
//     and `activeTurnId` (NEVER wakes; `applied: "immediate"`);
//   - Idle: replays persisted FIFO queued directives; if any queued directive carries a message or
//     delegation, queues config-only `followUp` (`applied: "queued"`); otherwise folds all queued config
//     directives + patch in one atomic batch with safe point, staying `idle` (`applied: "immediate"`).
func ExecuteConfigureLocked(
	core *host.SessionCore,
	st *host.SessionState,
	hostHooks *CollaborationHost,
	targetID string,
	patch definitions.ConversationConfigurePatch,
	requiredAncestor string,
) (ConfigureResult, error) {
	if core == nil || st == nil || st.Journal == nil {
		return ConfigureResult{}, errors.NewService("session-closed", 503, "", nil)
	}
	if err := core.EnsureCompatibleLocked(st); err != nil {
		return ConfigureResult{}, err
	}

	behaviors, err := buildConfigureBehaviors(patch)
	if err != nil {
		return ConfigureResult{}, err
	}

	ws := st.Journal.WorkingSet()
	conv := st.GetConversation(targetID)
	if conv == nil {
		return ConfigureResult{}, errors.NewService("conversation-not-found", 404, "", map[string]any{
			"conversationId": targetID,
		})
	}
	if requiredAncestor != "" && !IsDescendantInRecords(ws, requiredAncestor, targetID) {
		return ConfigureResult{}, errors.NewService("not-descendant", 403, "", map[string]any{
			"callerId": requiredAncestor,
			"targetId": targetID,
		})
	}
	if st.IsConvRecordClosedOrClosing(targetID, conv) {
		if requiredAncestor != "" {
			return ConfigureResult{}, core.IsTargetBlockedLocked(st, targetID)
		}
		return ConfigureResult{}, core.IsConversationBlockedLocked(st, targetID)
	}

	liveSnap := st.Surface
	profileKey := strField(conv, "profileKey")
	liveProfile, err := core.GetProfileLocked(st, profileKey)
	if err != nil {
		return ConfigureResult{}, err
	}

	baseBinding, _ := conv["activeBinding"].(map[string]any)
	lifecycle := records.ConversationLifecycle(strField(conv, "lifecycle"))
	driverRunning := hostHooks.isDriverRunningLocked(st, targetID)

	// 1. Active turn: dual-validate against pinned core surface AND live surface, enqueue config steer.
	if lifecycle == records.LifecycleActive || driverRunning {
		pinnedSnap := liveSnap
		if hostHooks != nil && hostHooks.EffectiveTurnSurface != nil {
			if eff := hostHooks.EffectiveTurnSurface(targetID); eff != nil && eff.Core != nil {
				pinnedSnap = eff.Core
			}
		}
		pinnedProfile, ok := pinnedSnap.ProfileMap[profileKey]
		if !ok || pinnedProfile == nil {
			return ConfigureResult{}, errors.NewService("profile-not-found", 404, "", map[string]any{
				"profileId": profileKey,
			})
		}

		// Project any persisted queued interrupt/steer directives onto baseBinding first.
		projected := cloneMap(baseBinding)
		for _, pd := range LoadQueuedPendingDirectives(ws, targetID) {
			ctrl := strField(pd, "control")
			if ctrl != "interrupt" && ctrl != "steer" {
				continue
			}
			if nb, ok := pd["nextBinding"].(map[string]any); ok && nb != nil {
				projected = cloneMap(nb)
				continue
			}
			if pdBehaviors := extractDirectiveBehaviors(pd); len(pdBehaviors) > 0 {
				projected = ApplyBindingBehaviors(projected, pdBehaviors, pinnedProfile, pinnedSnap.ProviderMap)
			}
		}

		nextPinned, _, err := validateAndProjectConfigure(
			st, pinnedSnap, pinnedProfile, targetID, projected, behaviors,
		)
		if err != nil {
			return ConfigureResult{}, err
		}
		if _, _, err := validateAndProjectConfigure(
			st, liveSnap, liveProfile, targetID, projected, behaviors,
		); err != nil {
			return ConfigureResult{}, err
		}

		reqID := util.NewUUID()
		st.PendingDirectiveSeq++
		seq := st.PendingDirectiveSeq
		stamp := util.NowISO()
		pdRec := map[string]any{
			"requestId":      reqID,
			"conversationId": targetID,
			"control":        "steer",
			"status":         string(records.PendingDirectiveQueued),
			"order":          seq,
			"sequence":       seq,
			"reduced": map[string]any{
				"behaviors":  behaviors,
				"hasMessage": false,
			},
			"nextBinding": nextPinned,
			"createdAt":   stamp,
		}
		if _, err := core.CommitWithTimelineLocked(st, []storage.Change{{
			ID:    records.PendingDirectiveKey(targetID, reqID),
			Value: pdRec,
		}}, host.CommitOptions{}); err != nil {
			return ConfigureResult{}, err
		}
		if hostHooks != nil && hostHooks.StageConfigSteerLocked != nil {
			hostHooks.StageConfigSteerLocked(targetID, reqID, behaviors, cloneMap(nextPinned))
		}
		return formatConfigureResult(targetID, strField(conv, "lifecycle"), "queued", nextPinned, pinnedProfile, conv), nil
	}

	// 2. Paused: update `activeBinding` in-place while preserving `lifecycle: "paused"`,
	//    `pauseReason`, `pauseNote`, and `activeTurnId` (NEVER wakes!).
	if lifecycle == records.LifecyclePaused {
		nextBinding, fbReason, err := validateAndProjectConfigure(
			st, liveSnap, liveProfile, targetID, baseBinding, behaviors,
		)
		if err != nil {
			return ConfigureResult{}, err
		}
		updatedConv := cloneMap(conv)
		updatedConv["activeBinding"] = nextBinding
		updatedConv["updatedAt"] = util.NowISO()

		var fbMap map[string]string
		if fbReason != nil {
			fbMap = map[string]string{targetID: string(*fbReason)}
		}
		if _, err := core.CommitWithTimelineLocked(st, []storage.Change{{
			ID:    records.ConversationKey(targetID),
			Value: updatedConv,
		}}, host.CommitOptions{
			FallbackReasons: fbMap,
		}); err != nil {
			return ConfigureResult{}, err
		}
		return formatConfigureResult(targetID, string(records.LifecyclePaused), "immediate", nextBinding, liveProfile, updatedConv), nil
	}

	// 3. Idle: inspect durable queued directives in strict persisted FIFO order.
	durableQueued := LoadQueuedPendingDirectives(ws, targetID)
	if len(durableQueued) == 0 {
		nextBinding, fbReason, err := validateAndProjectConfigure(
			st, liveSnap, liveProfile, targetID, baseBinding, behaviors,
		)
		if err != nil {
			return ConfigureResult{}, err
		}
		updatedConv := cloneMap(conv)
		updatedConv["activeBinding"] = nextBinding
		updatedConv["lifecycle"] = string(records.LifecycleIdle)
		delete(updatedConv, "pauseReason")
		delete(updatedConv, "pauseNote")
		updatedConv["activeTurnId"] = nil
		updatedConv["updatedAt"] = util.NowISO()

		var fbMap map[string]string
		if fbReason != nil {
			fbMap = map[string]string{targetID: string(*fbReason)}
		}
		if _, err := core.CommitWithTimelineLocked(st, []storage.Change{{
			ID:    records.ConversationKey(targetID),
			Value: updatedConv,
		}}, host.CommitOptions{
			EmitSafePoint:   true,
			FallbackReasons: fbMap,
		}); err != nil {
			return ConfigureResult{}, err
		}
		return formatConfigureResult(targetID, string(records.LifecycleIdle), "immediate", nextBinding, liveProfile, updatedConv), nil
	}

	// Replay persisted FIFO queued directives against liveSurface.
	var lastFallback *surface.BindingFallbackReason
	initRes, err := surface.ResolveBindingWithFallback(
		liveSnap, st.BindingFallback, surface.PhaseExecution, st.SessionID, targetID, liveProfile, baseBinding,
	)
	if err != nil {
		return ConfigureResult{}, err
	}
	projected := cloneMap(baseBinding)
	if initRes.UpdatedActiveBinding != nil {
		projected = initRes.UpdatedActiveBinding
	}
	if initRes.FallbackReason != nil {
		lastFallback = initRes.FallbackReason
	}

	hasAnyMessageOrDelegation := false
	for _, pd := range durableQueued {
		if pendingDirectiveHasMessageOrDelegation(pd) {
			hasAnyMessageOrDelegation = true
		}
		if nb, ok := pd["nextBinding"].(map[string]any); ok && nb != nil {
			projected = cloneMap(nb)
		} else if pdBehaviors := extractDirectiveBehaviors(pd); len(pdBehaviors) > 0 {
			resBase, fb, err := surface.ResolveBaselineBeforeExplicitBehaviors(
				liveSnap, st.BindingFallback, surface.PhaseExecution, st.SessionID, targetID, liveProfile, projected, pdBehaviors,
			)
			if err != nil {
				return ConfigureResult{}, err
			}
			if fb != nil {
				lastFallback = fb
			}
			projected = ApplyBindingBehaviors(resBase, pdBehaviors, liveProfile, liveSnap.ProviderMap)
		}
	}

	nextBinding, fbReason, err := validateAndProjectConfigure(
		st, liveSnap, liveProfile, targetID, projected, behaviors,
	)
	if err != nil {
		return ConfigureResult{}, err
	}
	if fbReason != nil {
		lastFallback = fbReason
	}

	if !hasAnyMessageOrDelegation {
		// Fold all queued config-only directives + patch in ONE atomic batch, staying idle with safe point!
		stamp := util.NowISO()
		changes := make([]storage.Change, 0, len(durableQueued)+2)
		absorbedIDs := make(map[string]struct{}, len(durableQueued))

		var nextMeta map[string]any
		for _, pd := range durableQueued {
			reqID := strField(pd, "requestId")
			if rawMax, exists := pd["nextMaxSessionTokens"]; exists {
				if nextMeta == nil {
					if m, ok := ws[records.SessionMetaKey].(map[string]any); ok && m != nil {
						nextMeta = cloneMap(m)
					}
				}
				if nextMeta != nil {
					nextMeta["maxSessionTokens"] = util.DeepCloneJSON(rawMax)
					nextMeta["updatedAt"] = stamp
				}
			}
			settledPD := cloneMap(pd)
			settledPD["status"] = string(records.PendingDirectiveIncluded)
			settledPD["settledAt"] = stamp
			changes = append(changes, storage.Change{
				ID:    records.PendingDirectiveKey(targetID, reqID),
				Value: settledPD,
			})
			absorbedIDs[reqID] = struct{}{}
		}
		if nextMeta != nil {
			changes = append(changes, storage.Change{
				ID:    records.SessionMetaKey,
				Value: nextMeta,
			})
		}

		updatedConv := cloneMap(conv)
		updatedConv["activeBinding"] = nextBinding
		updatedConv["lifecycle"] = string(records.LifecycleIdle)
		delete(updatedConv, "pauseReason")
		delete(updatedConv, "pauseNote")
		updatedConv["activeTurnId"] = nil
		updatedConv["updatedAt"] = stamp
		changes = append(changes, storage.Change{
			ID:    records.ConversationKey(targetID),
			Value: updatedConv,
		})

		var fbMap map[string]string
		if lastFallback != nil {
			fbMap = map[string]string{targetID: string(*lastFallback)}
		}
		if _, err := core.CommitWithTimelineLocked(st, changes, host.CommitOptions{
			EmitSafePoint:   true,
			FallbackReasons: fbMap,
		}); err != nil {
			return ConfigureResult{}, err
		}
		if hostHooks != nil && hostHooks.PruneAbsorbedDirectivesLocked != nil {
			hostHooks.PruneAbsorbedDirectivesLocked(targetID, absorbedIDs)
		}
		return formatConfigureResult(targetID, string(records.LifecycleIdle), "immediate", nextBinding, liveProfile, updatedConv), nil
	}

	// Queued message/delegation exists on idle conversation: queue config-only followUp.
	reqID := util.NewUUID()
	st.PendingDirectiveSeq++
	seq := st.PendingDirectiveSeq
	stamp := util.NowISO()
	pdRec := map[string]any{
		"requestId":      reqID,
		"conversationId": targetID,
		"control":        "followUp",
		"status":         string(records.PendingDirectiveQueued),
		"order":          seq,
		"sequence":       seq,
		"reduced": map[string]any{
			"behaviors":  behaviors,
			"hasMessage": false,
		},
		"nextBinding": nextBinding,
		"createdAt":   stamp,
	}
	if _, err := core.CommitWithTimelineLocked(st, []storage.Change{{
		ID:    records.PendingDirectiveKey(targetID, reqID),
		Value: pdRec,
	}}, host.CommitOptions{}); err != nil {
		return ConfigureResult{}, err
	}
	return formatConfigureResult(targetID, string(records.LifecycleIdle), "queued", nextBinding, liveProfile, conv), nil
}

func buildConfigureBehaviors(patch definitions.ConversationConfigurePatch) ([]map[string]any, error) {
	if patch.IsEmpty() {
		return nil, errors.NewService("invalid-arguments", 400, "", map[string]any{
			"reason": "empty-configure-patch",
		})
	}
	var behaviors []map[string]any
	if patch.Model != "" {
		behaviors = append(behaviors, map[string]any{
			"type":  "model",
			"model": patch.Model,
		})
	}
	switch patch.Effort.State() {
	case definitions.OverrideClear:
		behaviors = append(behaviors, map[string]any{
			"type":   "effort",
			"effort": nil,
		})
	case definitions.OverrideSet:
		eff, _ := patch.Effort.Value()
		if eff == "" {
			return nil, errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "effort"})
		}
		behaviors = append(behaviors, map[string]any{
			"type":   "effort",
			"effort": eff,
		})
	}
	switch patch.MaxOutputTokens.State() {
	case definitions.OverrideClear:
		behaviors = append(behaviors, map[string]any{
			"type":            "maxOutputTokens",
			"maxOutputTokens": nil,
		})
	case definitions.OverrideSet:
		v, _ := patch.MaxOutputTokens.Value()
		if v < 1 || v > util.MaxSafeInt {
			return nil, errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "maxOutputTokens"})
		}
		behaviors = append(behaviors, map[string]any{
			"type":            "maxOutputTokens",
			"maxOutputTokens": v,
		})
	}
	return behaviors, nil
}

func validateAndProjectConfigure(
	st *host.SessionState,
	snap *surface.HostSurfaceSnapshot,
	profile *definitions.ProfileDefinition,
	cid string,
	baseBinding map[string]any,
	behaviors []map[string]any,
) (map[string]any, *surface.BindingFallbackReason, error) {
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

	nextBinding := ApplyBindingBehaviors(resolvedBase, behaviors, profile, snap.ProviderMap)
	nextModel := cmp.Or(strField(nextBinding, "model"), profile.Models.Default)
	nextEffort := surface.BindingEffectiveEffort(nextBinding)
	var nextMaxOut *uint64
	if rawMax, exists := nextBinding["maxOutputTokens"]; exists && rawMax != nil {
		if n, ok := util.ParseSafeNonNegInt(rawMax); ok {
			nextMaxOut = &n
		}
	}

	if _, _, _, err := rtcontext.ValidateModelForProfile(
		profile,
		snap.ProviderMap,
		nextModel,
		nextEffort,
		nextMaxOut,
	); err != nil {
		return nil, nil, err
	}

	return nextBinding, fbReason, nil
}

func formatConfigureResult(
	cid string,
	lifecycle string,
	applied string,
	binding map[string]any,
	profile *definitions.ProfileDefinition,
	conv map[string]any,
) ConfigureResult {
	model := cmp.Or(strField(binding, "model"), "")
	if model == "" && profile != nil {
		model = profile.Models.Default
	}
	var effStr string
	if eff := surface.BindingEffectiveEffort(binding); eff != nil {
		effStr = *eff
	}
	var maxOut *uint64
	if rawMax, exists := binding["maxOutputTokens"]; exists && rawMax != nil {
		if n, ok := util.ParseSafeNonNegInt(rawMax); ok && n >= 1 {
			maxOut = &n
		}
	}
	return ConfigureResult{
		ConversationID:  cid,
		Lifecycle:       lifecycle,
		Applied:         applied,
		Model:           model,
		Effort:          effStr,
		MaxOutputTokens: maxOut,
		Projected:       cloneMap(binding),
		Conversation:    cloneMap(conv),
	}
}

func extractDirectiveBehaviors(pd map[string]any) []map[string]any {
	reduced, ok := pd["reduced"].(map[string]any)
	if !ok || reduced == nil {
		return nil
	}
	rawList, ok := reduced["behaviors"].([]any)
	if !ok || len(rawList) == 0 {
		return nil
	}
	out := make([]map[string]any, 0, len(rawList))
	for _, item := range rawList {
		if m, ok := item.(map[string]any); ok && m != nil {
			out = append(out, m)
		}
	}
	return out
}

func pendingDirectiveHasMessageOrDelegation(pd map[string]any) bool {
	if pd == nil {
		return false
	}
	if PendingDirectiveDelegationRef(pd) != "" || pd["delegation"] != nil {
		return true
	}
	reduced, ok := pd["reduced"].(map[string]any)
	if !ok || reduced == nil {
		return false
	}
	if hasMsg, _ := reduced["hasMessage"].(bool); hasMsg {
		return true
	}
	if msg, ok := reduced["message"].(string); ok && strings.TrimSpace(msg) != "" {
		return true
	}
	if parts, ok := reduced["parts"].([]any); ok && len(parts) > 0 {
		return true
	}
	for _, b := range extractDirectiveBehaviors(pd) {
		if strField(b, "type") == "message" {
			return true
		}
	}
	return false
}
