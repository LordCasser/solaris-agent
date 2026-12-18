package collaboration

import (
	"cmp"
	"context"
	"strings"

	"github.com/LordCasser/solaris-agent/go/v2/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	rtcontext "github.com/LordCasser/solaris-agent/go/v2/internal/runtime/context"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/host"
	"github.com/LordCasser/solaris-agent/go/v2/internal/storage"
	"github.com/LordCasser/solaris-agent/go/v2/internal/surface"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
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
	ConversationID      string         `json:"conversationId"`
	Lifecycle           string         `json:"lifecycle"`
	Applied             string         `json:"applied"` // "immediate" | "queued"
	Model               string         `json:"model"`
	Effort              string         `json:"effort,omitempty"`
	MaxOutputTokens     *uint64        `json:"maxOutputTokens,omitempty"`
	Projected           map[string]any `json:"-"`
	Conversation        map[string]any `json:"-"`
	ShouldScheduleDrain bool           `json:"-"`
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
// When targetID is `paused` or `idle` while its driver is still unwinding, waits unlocked via
// `hostHooks.WaitDriverStopped` and retries until the driver has settled.
// When queueing a config-only `followUp` behind an existing `idle` backlog, triggers
// `hostHooks.ScheduleDrain` strictly OUTSIDE `SessionCore.mu` so compatible idle queues never stall.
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
			if conv != nil {
				lc := records.ConversationLifecycle(strField(conv, "lifecycle"))
				if (lc == records.LifecyclePaused || lc == records.LifecycleIdle) &&
					hostHooks != nil && hostHooks.isDriverRunningLocked(st, targetID) && hostHooks.WaitDriverStopped != nil {
					waitUnwindID = targetID
					return nil
				}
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
		if result.ShouldScheduleDrain && hostHooks != nil && hostHooks.ScheduleDrain != nil {
			hostHooks.ScheduleDrain(targetID)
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

		// Project persisted queued directives in `interrupt` before `steer` priority order
		// using delta behaviors + `bindingFallback` (never blind `nextBinding` clobber).
		allQueued := LoadQueuedPendingDirectives(ws, targetID)
		orderedQueued := make([]map[string]any, 0, len(allQueued))
		for _, pd := range allQueued {
			if strField(pd, "control") == "interrupt" {
				orderedQueued = append(orderedQueued, pd)
			}
		}
		for _, pd := range allQueued {
			if strField(pd, "control") == "steer" {
				orderedQueued = append(orderedQueued, pd)
			}
		}

		projected := cloneMap(baseBinding)
		if len(orderedQueued) > 0 {
			initRes, fbErr := surface.ResolveBindingWithFallback(
				pinnedSnap, st.BindingFallback, surface.PhaseExecution, st.SessionID, targetID, pinnedProfile, projected,
			)
			if fbErr != nil {
				return ConfigureResult{}, fbErr
			}
			if initRes.UpdatedActiveBinding != nil {
				projected = initRes.UpdatedActiveBinding
			}
			for _, pd := range orderedQueued {
				var rErr error
				projected, _, rErr = replaySingleQueuedDirectiveBinding(
					st, pinnedSnap, pinnedProfile, targetID, projected, pd,
				)
				if rErr != nil {
					return ConfigureResult{}, rErr
				}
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
		rawBehaviors := behaviorsToAnySlice(behaviors)
		pdRec := map[string]any{
			"requestId":      reqID,
			"conversationId": targetID,
			"control":        "steer",
			"status":         string(records.PendingDirectiveQueued),
			"order":          seq,
			"sequence":       seq,
			"behaviors":      rawBehaviors,
			"reduced": map[string]any{
				"behaviors":  behaviorsToAnySlice(behaviors),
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
		var fb *surface.BindingFallbackReason
		projected, fb, err = replaySingleQueuedDirectiveBinding(
			st, liveSnap, liveProfile, targetID, projected, pd,
		)
		if err != nil {
			return ConfigureResult{}, err
		}
		if fb != nil {
			lastFallback = fb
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

		var (
			nextMeta               map[string]any
			hasMaxSessionTokensUpd bool
			maxSessionTokensVal    any
		)
		for _, pd := range durableQueued {
			reqID := strField(pd, "requestId")
			if rawMax, hasMax := extractMaxSessionTokensFromPendingDirective(pd); hasMax {
				if nextMeta == nil {
					if m, ok := ws[records.SessionMetaKey].(map[string]any); ok && m != nil {
						nextMeta = cloneMap(m)
					} else {
						nextMeta = map[string]any{}
					}
				}
				applySessionMetaMaxSessionTokens(nextMeta, rawMax, stamp)
				hasMaxSessionTokensUpd = true
				maxSessionTokensVal = rawMax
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
		if hasMaxSessionTokensUpd {
			syncStateLimitOverrideMaxSessionTokens(st, maxSessionTokensVal)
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
		"behaviors":      behaviorsToAnySlice(behaviors),
		"reduced": map[string]any{
			"behaviors":  behaviorsToAnySlice(behaviors),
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
	res := formatConfigureResult(targetID, string(records.LifecycleIdle), "queued", nextBinding, liveProfile, conv)
	res.ShouldScheduleDrain = st.Compatible
	return res, nil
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

func behaviorsToAnySlice(behaviors []map[string]any) []any {
	out := make([]any, len(behaviors))
	for i, b := range behaviors {
		out[i] = cloneMap(b)
	}
	return out
}

func extractBehaviorList(raw any) []map[string]any {
	switch list := raw.(type) {
	case []map[string]any:
		if len(list) == 0 {
			return nil
		}
		out := make([]map[string]any, 0, len(list))
		for _, m := range list {
			if m != nil {
				out = append(out, m)
			}
		}
		return out
	case []any:
		if len(list) == 0 {
			return nil
		}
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

func extractDirectiveBehaviors(pd map[string]any) []map[string]any {
	if pd == nil {
		return nil
	}
	if top := extractBehaviorList(pd["behaviors"]); len(top) > 0 {
		return top
	}
	if reduced, ok := pd["reduced"].(map[string]any); ok && reduced != nil {
		return extractBehaviorList(reduced["behaviors"])
	}
	return nil
}

// replaySingleQueuedDirectiveBinding replays one queued pending-directive onto current using
// its delta behaviors + `bindingFallback` (never blindly overwriting with stale `nextBinding`).
// Only falls back to `pd["nextBinding"]` through `ResolveBindingWithFallback` when a legacy
// record carries no `behaviors`.
func replaySingleQueuedDirectiveBinding(
	st *host.SessionState,
	snap *surface.HostSurfaceSnapshot,
	profile *definitions.ProfileDefinition,
	cid string,
	current map[string]any,
	pd map[string]any,
) (map[string]any, *surface.BindingFallbackReason, error) {
	if pdBehaviors := extractDirectiveBehaviors(pd); len(pdBehaviors) > 0 {
		merged := ApplyBindingBehaviors(current, pdBehaviors, profile, snap.ProviderMap)
		res, err := surface.ResolveBindingWithFallback(
			snap, st.BindingFallback, surface.PhaseExecution, st.SessionID, cid, profile, merged,
		)
		if err != nil {
			return nil, nil, err
		}
		if res.UpdatedActiveBinding != nil {
			return res.UpdatedActiveBinding, res.FallbackReason, nil
		}
		return merged, res.FallbackReason, nil
	}
	if nb, ok := pd["nextBinding"].(map[string]any); ok && nb != nil {
		candidate := cloneMap(nb)
		res, err := surface.ResolveBindingWithFallback(
			snap, st.BindingFallback, surface.PhaseExecution, st.SessionID, cid, profile, candidate,
		)
		if err != nil {
			return nil, nil, err
		}
		if res.UpdatedActiveBinding != nil {
			return res.UpdatedActiveBinding, res.FallbackReason, nil
		}
		return candidate, res.FallbackReason, nil
	}
	return current, nil, nil
}

// extractMaxSessionTokensFromPendingDirective inspects BOTH `behaviors` (`maxSessionTokens` /
// `sessionQuota`) AND top-level `nextMaxSessionTokens` on a queued pending-directive.
func extractMaxSessionTokensFromPendingDirective(pd map[string]any) (any, bool) {
	var (
		found bool
		val   any
	)
	for _, b := range extractDirectiveBehaviors(pd) {
		bt := strField(b, "type")
		if bt == "maxSessionTokens" || bt == "sessionQuota" {
			if raw, exists := b["maxSessionTokens"]; exists {
				found = true
				val = util.DeepCloneJSON(raw)
			}
		}
	}
	if found {
		return val, true
	}
	if rawMax, exists := pd["nextMaxSessionTokens"]; exists {
		return util.DeepCloneJSON(rawMax), true
	}
	return nil, false
}

func applySessionMetaMaxSessionTokens(meta map[string]any, rawVal any, stamp string) {
	if meta == nil {
		return
	}
	overrides, _ := meta["limitOverrides"].(map[string]any)
	if overrides == nil {
		overrides = map[string]any{}
	} else {
		overrides = cloneMap(overrides)
	}
	if rawVal == nil {
		meta["maxSessionTokens"] = nil
		overrides["maxSessionTokens"] = nil
	} else if n, ok := util.ParseSafeNonNegInt(rawVal); ok {
		meta["maxSessionTokens"] = n
		overrides["maxSessionTokens"] = n
	} else {
		cloned := util.DeepCloneJSON(rawVal)
		meta["maxSessionTokens"] = cloned
		overrides["maxSessionTokens"] = util.DeepCloneJSON(rawVal)
	}
	meta["limitOverrides"] = overrides
	meta["updatedAt"] = stamp
}

func syncStateLimitOverrideMaxSessionTokens(st *host.SessionState, rawVal any) {
	if st == nil {
		return
	}
	st.EnsureMapsInitialized()
	if rawVal == nil {
		st.LimitOverrides["maxSessionTokens"] = nil
		return
	}
	if n, ok := util.ParseSafeNonNegInt(rawVal); ok {
		v := n
		st.LimitOverrides["maxSessionTokens"] = &v
	}
}

func pendingDirectiveHasMessageOrDelegation(pd map[string]any) bool {
	if pd == nil {
		return false
	}
	if PendingDirectiveDelegationRef(pd) != "" || pd["delegation"] != nil {
		return true
	}
	if reduced, ok := pd["reduced"].(map[string]any); ok && reduced != nil {
		if hasMsg, _ := reduced["hasMessage"].(bool); hasMsg {
			return true
		}
		if msg, ok := reduced["message"].(string); ok && strings.TrimSpace(msg) != "" {
			return true
		}
		if parts, ok := reduced["parts"].([]any); ok && len(parts) > 0 {
			return true
		}
		if parts, ok := reduced["messageParts"].([]any); ok && len(parts) > 0 {
			return true
		}
	}
	for _, b := range extractDirectiveBehaviors(pd) {
		if strField(b, "type") == "message" {
			return true
		}
	}
	return false
}
