package execution

import (
	"cmp"
	"context"

	"github.com/LordCasser/solaris-agent/go/v2/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/collaboration"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/host"
	"github.com/LordCasser/solaris-agent/go/v2/internal/storage"
	"github.com/LordCasser/solaris-agent/go/v2/internal/surface"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

// DirectiveAdmissionOptions carries validated directive admission inputs supplied by Session / Handle
// (L5) or collaboration tools when invoking driver control entrypoints under SessionCore.mu.
type DirectiveAdmissionOptions struct {
	RequestID               string
	Behaviors               []map[string]any
	Reduced                 ReducedBehaviorSet
	NextBinding             map[string]any
	NextMaxSessionTokens    definitions.Override[uint64]
	Delegation              *records.PendingDelegationPayload
	ReclaimQueuedInputs     bool
	CancelRunningTools      bool
	DiscardUncommittedDraft bool
	Fingerprint             string
	PayloadHash             string
	BuildExtraChanges       func(conv map[string]any, turnID string) []storage.Change
}

// DirectiveAdmissionResult returns the committed outcome PLUS an unlocked Launch function
// that the caller MUST invoke outside SessionCore.mu to wake/start the driver.
type DirectiveAdmissionResult struct {
	Outcome DirectiveApplyOutcome
	Queued  bool
	Launch  func()
}

// ResumeOptions configures atomic paused-conversation resumption (`Session.Resume` / `ResumeAll`).
type ResumeOptions struct {
	RequestID            string
	Behaviors            []map[string]any
	Reduced              ReducedBehaviorSet
	NextBinding          map[string]any
	NextMaxSessionTokens definitions.Override[uint64]
	CancelRunningTools   bool
	// SkipDirectMessage suppresses appending a direct `role: "user"` message during resume even
	// when `Reduced`/`Behaviors` carry a message (used when surviving unpaired HITL calls exist
	// so the caller can deliver the message after HITL pairing without breaking transcript order).
	SkipDirectMessage bool
	// FallbackReason, when non-empty, is emitted as the binding fallback reason on commit.
	FallbackReason string
	// Stamp optionally pins the ISO timestamp shared across atomic multi-conversation ResumeAll.
	Stamp             string
	BuildExtraChanges func(conv map[string]any, turnID string) []storage.Change
}

// ResumeOutcome returns the committed turn ID and unlocked Launch function for Resume.
type ResumeOutcome struct {
	TurnID           string
	RequestID        string
	Lifecycle        records.ConversationLifecycle
	HasSurvivingHitl bool
	Launch           func()
}

// PreparedPausedResume holds the pure, uncommitted durable changes and post-commit activation
// plan produced by PreparePausedResumeLocked so Session.ResumeAll can atomically commit
// multiple paused conversations in ONE `CommitWithTimelineLocked` batch before activating drivers.
type PreparedPausedResume struct {
	Driver                   *ConversationTurnDriver
	ConversationID           string
	TurnID                   string
	RequestID                string
	IsNewTurn                bool
	SurvivingCalls           []RecoveredPendingCall
	Changes                  []storage.Change
	UpdatedConversation      map[string]any
	MaxSessionTokensOverride definitions.Override[uint64]
	FallbackReason           string
}

// SubmitFollowUpLocked admits a `followUp` directive under SessionCore.mu:
//   - If idle with no running driver and no queued directives:
//   - binding-only -> applies binding delta immediately and emits safe point;
//   - message / delegation -> starts a fresh turn atomically and returns Launch().
//   - If active or paused or queued backlog exists -> persists `conv:<cid>:pending-directive:<reqId>`
//     in strict monotonic FIFO order and mirrors it in `d.followUpQueue`.
func (d *ConversationTurnDriver) SubmitFollowUpLocked(
	st *host.SessionState,
	opts DirectiveAdmissionOptions,
) (DirectiveAdmissionResult, error) {
	if st == nil || st.Journal == nil {
		return DirectiveAdmissionResult{}, errors.NewService("session-closed", 503, "", nil)
	}
	conv := st.GetConversation(d.cid)
	if conv == nil {
		return DirectiveAdmissionResult{}, errors.NewService("conversation-not-found", 404, "", map[string]any{"conversationId": d.cid})
	}
	if st.IsConvRecordClosedOrClosing(d.cid, conv) {
		return DirectiveAdmissionResult{}, errors.NewService("conversation-closed", 409, "", map[string]any{"conversationId": d.cid})
	}

	ws := st.Journal.WorkingSet()
	lc := records.ConversationLifecycle(strField(conv, "lifecycle"))
	queued := collaboration.LoadQueuedPendingDirectives(ws, d.cid)
	driverRunning := d.IsRunning() || st.IsDriverActive(d.cid)

	item := d.buildDirectiveItem(DirectiveFollowUp, opts)
	hasWork := item.HasMessage() || item.Delegation != nil

	// Fast path: idle, no running driver, no queued backlog.
	if lc == records.LifecycleIdle && !driverRunning && len(queued) == 0 {
		if !hasWork {
			outcome, err := d.ApplyIdleBindingOnlyLocked(st, opts)
			if err != nil {
				return DirectiveAdmissionResult{}, err
			}
			return DirectiveAdmissionResult{Outcome: outcome}, nil
		}
		return d.startFreshTurnLocked(st, conv, item, opts.BuildExtraChanges)
	}

	// Queue path: persist durable pending-directive in monotonic FIFO order.
	seq := d.allocatePendingSeqLocked(st)
	stamp := util.NowISO()
	pdRec := d.buildPendingDirectiveRecord(item, seq, opts.Fingerprint, opts.PayloadHash, stamp)
	changes := []storage.Change{
		pendingDirectiveChange(d.cid, item.RequestID, pdRec),
	}
	if opts.BuildExtraChanges != nil {
		changes = append(changes, opts.BuildExtraChanges(conv, strField(conv, "activeTurnId"))...)
	}
	if _, err := d.core.CommitWithTimelineLocked(st, changes, host.CommitOptions{}); err != nil {
		return DirectiveAdmissionResult{}, err
	}

	d.mu.Lock()
	d.followUpQueue = append(d.followUpQueue, item)
	d.mu.Unlock()

	var launch func()
	if lc == records.LifecycleIdle && !driverRunning {
		launch = func() { d.host.SchedulePostTurnDrain(d.cid) }
	}
	return DirectiveAdmissionResult{
		Outcome: DirectiveApplyOutcome{
			TurnID:        strField(conv, "activeTurnId"),
			Lifecycle:     lc,
			PauseReason:   records.PauseReason(strField(conv, "pauseReason")),
			ActiveBinding: cloneMap(mapField(conv, "activeBinding")),
		},
		Queued: true,
		Launch: launch,
	}, nil
}

// SubmitSteerLocked admits a `steer` directive under SessionCore.mu:
//   - When idle with no running driver: behaves identically to SubmitFollowUpLocked (binding-only
//     applies immediately; message starts a turn).
//   - When active: persists durable pending-directive (`control: "steer"`) and stages into
//     `d.steerQueue`; if the steer carries a message, returns Launch() that notifies boundary.
//   - When paused: rejects or queues per caller policy (persists as queued steer and wakes on resume).
func (d *ConversationTurnDriver) SubmitSteerLocked(
	st *host.SessionState,
	opts DirectiveAdmissionOptions,
) (DirectiveAdmissionResult, error) {
	if st == nil || st.Journal == nil {
		return DirectiveAdmissionResult{}, errors.NewService("session-closed", 503, "", nil)
	}
	conv := st.GetConversation(d.cid)
	if conv == nil {
		return DirectiveAdmissionResult{}, errors.NewService("conversation-not-found", 404, "", map[string]any{"conversationId": d.cid})
	}
	if st.IsConvRecordClosedOrClosing(d.cid, conv) {
		return DirectiveAdmissionResult{}, errors.NewService("conversation-closed", 409, "", map[string]any{"conversationId": d.cid})
	}

	lc := records.ConversationLifecycle(strField(conv, "lifecycle"))
	driverRunning := d.IsRunning() || st.IsDriverActive(d.cid)
	item := d.buildDirectiveItem(DirectiveSteer, opts)

	if lc == records.LifecycleIdle && !driverRunning {
		return d.SubmitFollowUpLocked(st, opts)
	}

	seq := d.allocatePendingSeqLocked(st)
	stamp := util.NowISO()
	pdRec := d.buildPendingDirectiveRecord(item, seq, opts.Fingerprint, opts.PayloadHash, stamp)
	changes := []storage.Change{
		pendingDirectiveChange(d.cid, item.RequestID, pdRec),
	}
	if opts.BuildExtraChanges != nil {
		changes = append(changes, opts.BuildExtraChanges(conv, strField(conv, "activeTurnId"))...)
	}
	if _, err := d.core.CommitWithTimelineLocked(st, changes, host.CommitOptions{}); err != nil {
		return DirectiveAdmissionResult{}, err
	}

	d.StageSteerLocked(item)

	var launch func()
	if item.HasMessage() {
		launch = func() { d.NotifyBoundary() }
	}
	return DirectiveAdmissionResult{
		Outcome: DirectiveApplyOutcome{
			TurnID:        strField(conv, "activeTurnId"),
			Lifecycle:     lc,
			PauseReason:   records.PauseReason(strField(conv, "pauseReason")),
			ActiveBinding: cloneMap(mapField(conv, "activeBinding")),
		},
		Queued: true,
		Launch: launch,
	}, nil
}

// SubmitInterruptLocked admits an `interrupt` directive under SessionCore.mu:
//   - When idle with no running driver:
//   - empty `interrupt([])` -> commits no-op (stays idle) or applies extras;
//   - non-empty -> starts fresh turn / applies binding immediately.
//   - When active: persists durable pending-directive (`control: "interrupt"`), stages into
//     `d.interruptQueue`, and returns Launch() firing the 0ms interrupt signal (aborting live
//     sampling/waits and optionally aborting running tools when `CancelRunningTools` is set).
func (d *ConversationTurnDriver) SubmitInterruptLocked(
	st *host.SessionState,
	opts DirectiveAdmissionOptions,
) (DirectiveAdmissionResult, error) {
	if st == nil || st.Journal == nil {
		return DirectiveAdmissionResult{}, errors.NewService("session-closed", 503, "", nil)
	}
	conv := st.GetConversation(d.cid)
	if conv == nil {
		return DirectiveAdmissionResult{}, errors.NewService("conversation-not-found", 404, "", map[string]any{"conversationId": d.cid})
	}
	if st.IsConvRecordClosedOrClosing(d.cid, conv) {
		return DirectiveAdmissionResult{}, errors.NewService("conversation-closed", 409, "", map[string]any{"conversationId": d.cid})
	}

	lc := records.ConversationLifecycle(strField(conv, "lifecycle"))
	driverRunning := d.IsRunning() || st.IsDriverActive(d.cid)
	item := d.buildDirectiveItem(DirectiveInterrupt, opts)

	if lc == records.LifecycleIdle && !driverRunning {
		if item.IsEmptyBehaviorSet() {
			if opts.BuildExtraChanges != nil {
				if extras := opts.BuildExtraChanges(conv, ""); len(extras) > 0 {
					if _, err := d.core.CommitWithTimelineLocked(st, extras, host.CommitOptions{}); err != nil {
						return DirectiveAdmissionResult{}, err
					}
				}
			}
			return DirectiveAdmissionResult{
				Outcome: DirectiveApplyOutcome{
					Lifecycle:     lc,
					ActiveBinding: cloneMap(mapField(conv, "activeBinding")),
				},
			}, nil
		}
		return d.SubmitFollowUpLocked(st, opts)
	}

	seq := d.allocatePendingSeqLocked(st)
	stamp := util.NowISO()
	pdRec := d.buildPendingDirectiveRecord(item, seq, opts.Fingerprint, opts.PayloadHash, stamp)
	changes := []storage.Change{
		pendingDirectiveChange(d.cid, item.RequestID, pdRec),
	}
	if opts.BuildExtraChanges != nil {
		changes = append(changes, opts.BuildExtraChanges(conv, strField(conv, "activeTurnId"))...)
	}
	if _, err := d.core.CommitWithTimelineLocked(st, changes, host.CommitOptions{}); err != nil {
		return DirectiveAdmissionResult{}, err
	}

	d.StageInterruptLocked(item)

	cancelTools := item.CancelRunningTools
	launch := func() {
		d.FireInterruptSignal(cancelTools)
	}
	return DirectiveAdmissionResult{
		Outcome: DirectiveApplyOutcome{
			TurnID:        strField(conv, "activeTurnId"),
			Lifecycle:     lc,
			PauseReason:   records.PauseReason(strField(conv, "pauseReason")),
			ActiveBinding: cloneMap(mapField(conv, "activeBinding")),
		},
		Queued: true,
		Launch: launch,
	}, nil
}

// EnqueueConfigSteerLocked mirrors a newly committed non-interruptive config-only steer
// (such as from `conversation_configure`) into the active driver's in-memory steerQueue without
// firing an interrupt or boundary preemption.
func (d *ConversationTurnDriver) EnqueueConfigSteerLocked(
	requestID string,
	behaviors []map[string]any,
	nextBinding map[string]any,
) {
	item := PendingDirectiveItem{
		RequestID:   requestID,
		Control:     DirectiveSteer,
		Behaviors:   behaviors,
		Reduced:     ReducedBehaviorSetFromBehaviors(behaviors),
		NextBinding: cloneMap(nextBinding),
	}
	d.StageSteerLocked(item)
}

// EnqueueConfigFollowUpLocked mirrors a newly committed followUp (e.g., queued delegation)
// into the driver's in-memory followUpQueue.
func (d *ConversationTurnDriver) EnqueueConfigFollowUpLocked(item PendingDirectiveItem) {
	d.mu.Lock()
	d.followUpQueue = append(d.followUpQueue, item)
	d.mu.Unlock()
}

// ApplyIdleBindingOnlyLocked applies a non-message binding/limit directive directly to an idle
// (or paused) conversation under SessionCore.mu, without opening a ghost turn.
func (d *ConversationTurnDriver) ApplyIdleBindingOnlyLocked(
	st *host.SessionState,
	opts DirectiveAdmissionOptions,
) (DirectiveApplyOutcome, error) {
	conv := st.GetConversation(d.cid)
	if conv == nil {
		return DirectiveApplyOutcome{}, errors.NewService("conversation-not-found", 404, "", map[string]any{"conversationId": d.cid})
	}
	if st.IsConvRecordClosedOrClosing(d.cid, conv) {
		return DirectiveApplyOutcome{}, errors.NewService("conversation-closed", 409, "", map[string]any{"conversationId": d.cid})
	}

	stamp := util.NowISO()
	var changes []storage.Change
	if opts.NextBinding != nil {
		conv["activeBinding"] = cloneMap(opts.NextBinding)
	} else if len(opts.Behaviors) > 0 || !opts.Reduced.IsEmpty() {
		profile, err := d.core.GetProfileLocked(st, strField(conv, "profileKey"))
		if err != nil {
			return DirectiveApplyOutcome{}, err
		}
		effSurface := surface.SingleEffectiveSurface(st.Surface)
		behaviors := opts.Behaviors
		if len(behaviors) == 0 {
			behaviors = opts.Reduced.ToBehaviors()
		}
		nextAB, err := projectDirectiveBindingLocked(st, effSurface, conv, profile, behaviors)
		if err != nil {
			return DirectiveApplyOutcome{}, err
		}
		conv["activeBinding"] = nextAB
	}

	// Apply maxSessionTokens behavior if present.
	red := opts.Reduced
	if red.IsEmpty() && len(opts.Behaviors) > 0 {
		red = ReducedBehaviorSetFromBehaviors(opts.Behaviors)
	}
	if red.MaxSessionTokens.State() != definitions.OverrideUnspecified {
		applyMaxSessionTokensOverrideLocked(st, red.MaxSessionTokens, &changes)
	} else if opts.NextMaxSessionTokens.State() != definitions.OverrideUnspecified {
		applyMaxSessionTokensOverrideLocked(st, opts.NextMaxSessionTokens, &changes)
	}

	conv["updatedAt"] = stamp
	changes = append(changes, conversationChange(conv))
	if opts.BuildExtraChanges != nil {
		changes = append(changes, opts.BuildExtraChanges(conv, strField(conv, "activeTurnId"))...)
	}

	if _, err := d.core.CommitWithTimelineLocked(st, changes, host.CommitOptions{
		EmitSafePoint: true,
		PointReason:   records.PointKindConversationTurn,
	}); err != nil {
		return DirectiveApplyOutcome{}, err
	}

	return DirectiveApplyOutcome{
		TurnID:        strField(conv, "activeTurnId"),
		Lifecycle:     records.ConversationLifecycle(strField(conv, "lifecycle")),
		PauseReason:   records.PauseReason(strField(conv, "pauseReason")),
		ActiveBinding: cloneMap(mapField(conv, "activeBinding")),
	}, nil
}

// PreparePausedResumeLocked validates a `paused` conversation and builds all durable resume
// mutations purely (without committing or mutating in-memory `st.LimitOverrides` / driver run
// state) so callers such as `Session.ResumeAll` can commit multiple paused conversations in ONE
// atomic `CommitWithTimelineLocked` batch and then call `(*PreparedPausedResume).ActivateLocked`
// for each prepared entry.
func (d *ConversationTurnDriver) PreparePausedResumeLocked(
	st *host.SessionState,
	opts ResumeOptions,
) (*PreparedPausedResume, error) {
	if st == nil || st.Journal == nil {
		return nil, errors.NewService("session-closed", 503, "", nil)
	}
	if err := d.core.EnsureCompatibleLocked(st); err != nil {
		return nil, err
	}
	rawConv := st.GetConversation(d.cid)
	if rawConv == nil {
		return nil, errors.NewService("conversation-not-found", 404, "", map[string]any{"conversationId": d.cid})
	}
	if st.IsConvRecordClosedOrClosing(d.cid, rawConv) {
		return nil, errors.NewService("conversation-closed", 409, "", map[string]any{"conversationId": d.cid})
	}
	lc := records.ConversationLifecycle(strField(rawConv, "lifecycle"))
	if lc != records.LifecyclePaused {
		return nil, errors.NewService("not-paused", 409, "", map[string]any{
			"conversationId": d.cid,
			"lifecycle":      string(lc),
		})
	}
	if d.IsRunning() || st.IsDriverActive(d.cid) {
		return nil, errors.NewService("turn-already-active", 409, "", map[string]any{
			"conversationId": d.cid,
		})
	}

	conv := cloneMap(rawConv)
	stamp := cmp.Or(opts.Stamp, util.NowISO())
	turnID := strField(conv, "activeTurnId")
	reqID := cmp.Or(opts.RequestID, util.NewUUID())
	isNewTurn := false

	// Check if existing turn is still running; otherwise open a fresh turn.
	ws := st.Journal.WorkingSet()
	if turnID == "" {
		isNewTurn = true
	} else {
		rawTurn, _ := ws[records.TurnKey(d.cid, turnID)].(map[string]any)
		if rawTurn == nil || strField(rawTurn, "status") != "running" {
			isNewTurn = true
		} else if existingReq := strField(rawTurn, "requestId"); existingReq != "" {
			reqID = cmp.Or(opts.RequestID, existingReq)
		}
	}

	// Prepare any paused unpaired HITL interactions cleanly before transitioning back to active.
	hitlPlan, err := PreparePausedUnpairedHitlForResumeLocked(st, d.cid, opts.CancelRunningTools, stamp)
	if err != nil {
		return nil, err
	}

	var changes []storage.Change
	changes = append(changes, hitlPlan.Changes...)

	cursor, _ := u64Field(conv, "messageCount")
	if hitlPlan.NextMsgCount > cursor {
		cursor = hitlPlan.NextMsgCount
	}

	// Apply optional resume behaviors (binding changes, maxSessionTokens, user message).
	red := opts.Reduced
	if red.IsEmpty() && len(opts.Behaviors) > 0 {
		red = ReducedBehaviorSetFromBehaviors(opts.Behaviors)
	}
	if opts.NextBinding != nil {
		conv["activeBinding"] = cloneMap(opts.NextBinding)
	} else if len(opts.Behaviors) > 0 || !red.IsEmpty() {
		profile, err := d.core.GetProfileLocked(st, strField(conv, "profileKey"))
		if err != nil {
			return nil, err
		}
		effSurface := surface.SingleEffectiveSurface(st.Surface)
		behaviors := opts.Behaviors
		if len(behaviors) == 0 {
			behaviors = red.ToBehaviors()
		}
		nextAB, err := projectDirectiveBindingLocked(st, effSurface, conv, profile, behaviors)
		if err != nil {
			return nil, err
		}
		conv["activeBinding"] = nextAB
	}

	var maxTokensOv definitions.Override[uint64]
	if opts.NextMaxSessionTokens.State() != definitions.OverrideUnspecified {
		maxTokensOv = opts.NextMaxSessionTokens
	} else if red.MaxSessionTokens.State() != definitions.OverrideUnspecified {
		maxTokensOv = red.MaxSessionTokens
	}
	if maxTokensOv.State() != definitions.OverrideUnspecified {
		buildMaxSessionTokensMetaChangeLocked(st, maxTokensOv, &changes)
	}

	if isNewTurn {
		turnID = util.NewUUID()
		turnRec := map[string]any{
			"turnId":         turnID,
			"conversationId": d.cid,
			"requestId":      reqID,
			"status":         "running",
			"createdAt":      stamp,
		}
		changes = append(changes, turnChange(d.cid, turnID, turnRec))
	}

	// Never append a direct `role: "user"` message when surviving unpaired HITL calls exist
	// (doing so would place a user message between `assistant.toolCalls` and its `role: "tool"`
	// receipts). Callers inspecting `SurvivingCalls` / `HasSurvivingHitl` deliver the message
	// after HITL pairing (e.g., via steer/interrupt queue).
	if red.HasMessage() && !opts.SkipDirectMessage && len(hitlPlan.SurvivingCalls) == 0 {
		userMsg := map[string]any{
			"index":     cursor,
			"role":      "user",
			"content":   derefStr(red.Message),
			"turnId":    turnID,
			"requestId": reqID,
			"createdAt": stamp,
		}
		if len(red.MessageParts) > 0 {
			userMsg["parts"] = storedPartsToAnySlice(red.MessageParts)
		}
		changes = append(changes, messageChange(d.cid, userMsg))
		cursor++
	}

	conv["lifecycle"] = string(records.LifecycleActive)
	conv["activeTurnId"] = turnID
	delete(conv, "pauseReason")
	delete(conv, "pauseNote")
	conv["messageCount"] = cursor
	conv["updatedAt"] = stamp
	changes = append(changes, conversationChange(conv))

	if opts.BuildExtraChanges != nil {
		changes = append(changes, opts.BuildExtraChanges(conv, turnID)...)
	}

	return &PreparedPausedResume{
		Driver:                   d,
		ConversationID:           d.cid,
		TurnID:                   turnID,
		RequestID:                reqID,
		IsNewTurn:                isNewTurn,
		SurvivingCalls:           hitlPlan.SurvivingCalls,
		Changes:                  changes,
		UpdatedConversation:      conv,
		MaxSessionTokensOverride: maxTokensOv,
		FallbackReason:           opts.FallbackReason,
	}, nil
}

// ActivateLocked applies post-commit in-memory overrides and synchronously reserves the driver
// under SessionCore.mu after `p.Changes` have been durably committed.
func (p *PreparedPausedResume) ActivateLocked(st *host.SessionState) ResumeOutcome {
	if p == nil || p.Driver == nil {
		return ResumeOutcome{}
	}
	if st != nil && p.MaxSessionTokensOverride.State() != definitions.OverrideUnspecified {
		if st.LimitOverrides == nil {
			st.LimitOverrides = make(map[string]*uint64)
		}
		switch p.MaxSessionTokensOverride.State() {
		case definitions.OverrideClear:
			st.LimitOverrides["maxSessionTokens"] = nil
		case definitions.OverrideSet:
			if v, ok := p.MaxSessionTokensOverride.Value(); ok {
				cp := v
				st.LimitOverrides["maxSessionTokens"] = &cp
			}
		}
	}

	surviving := p.SurvivingCalls
	turnIDCopy := p.TurnID
	reqIDCopy := p.RequestID
	isResumeExisting := !p.IsNewTurn

	// Reserve driver active state synchronously while still under SessionCore.mu.
	gen, reserved := p.Driver.ReserveRunLocked(st)
	pinnedSnap := st.Surface

	var launch func()
	if reserved {
		launch = func() {
			if len(surviving) > 0 {
				p.Driver.launchRecoveredHitlTurn(gen, turnIDCopy, reqIDCopy, pinnedSnap, surviving)
			} else {
				p.Driver.launchCommittedTurn(gen, turnIDCopy, reqIDCopy, pinnedSnap, isResumeExisting)
			}
		}
	}

	return ResumeOutcome{
		TurnID:           p.TurnID,
		RequestID:        p.RequestID,
		Lifecycle:        records.LifecycleActive,
		HasSurvivingHitl: len(surviving) > 0,
		Launch:           launch,
	}
}

// CommitPausedResumeLocked atomically transitions a `paused` conversation back to `active` under
// SessionCore.mu (for Session.Resume / ResumeAll), handling any paused unpaired HITL interactions
// via PreparePausedUnpairedHitlForResumeLocked, applying optional resume behaviors, and returning
// an unlocked Launch() closure that resumes the turn driver loop (or pending HITL resumption).
func (d *ConversationTurnDriver) CommitPausedResumeLocked(
	st *host.SessionState,
	opts ResumeOptions,
) (ResumeOutcome, error) {
	prep, err := d.PreparePausedResumeLocked(st, opts)
	if err != nil {
		return ResumeOutcome{}, err
	}

	var commitOpts host.CommitOptions
	if prep.FallbackReason != "" {
		commitOpts.FallbackReasons = map[string]string{d.cid: prep.FallbackReason}
	}
	if _, err := d.core.CommitWithTimelineLocked(st, prep.Changes, commitOpts); err != nil {
		return ResumeOutcome{}, err
	}

	// Re-sync waitGraph for restored active turn if any delegations remain open.
	if wg := d.host.WaitGraph(); wg != nil {
		wg.SyncDelegationEdgesFromState(st)
	}

	return prep.ActivateLocked(st), nil
}

// SubmitCancel cancels active work on this conversation without EVER closing `persistent`
// conversations (auto-closing non-root `ephemeral` conversations). Safe to call outside
// SessionCore.mu; coordinates live stream/tool abort before settling durable state.
// Concurrent calls on the same driver are serialized via `d.cancelMu` so overlapping cancels
// cannot clobber `d.pendingCancel` or accidentally cancel a newly drained preserved `followUp`.
func (d *ConversationTurnDriver) SubmitCancel(ctx context.Context, state PendingCancelState) error {
	if ctx == nil {
		ctx = context.Background()
	}

	d.cancelMu.Lock()
	defer d.cancelMu.Unlock()

	reclaimQueued := state.ShouldReclaimQueuedInputs()

	d.mu.Lock()
	d.pendingCancel = &state
	d.closeCancelChLocked()
	if reclaimQueued {
		d.followUpQueue = nil
	}
	d.steerQueue = nil
	d.interruptQueue = nil
	d.resetInterruptSignalLocked()
	d.mu.Unlock()

	// Abort any running driver loop and wait for clean unwind strictly outside SessionCore.mu.
	if err := d.AbortForCancel(ctx); err != nil {
		d.mu.Lock()
		if d.pendingCancel == &state {
			d.pendingCancel = nil
			d.resetCancelSignalLocked()
		}
		d.mu.Unlock()
		return err
	}

	// Cancel any in-flight compaction on this conversation and wait for quiescence.
	if comp := d.host.Compactor(); comp != nil {
		comp.CancelConversation(d.cid)
		_ = comp.WaitForInFlight(ctx, d.cid)
	}

	wg := d.host.WaitGraph()
	collabHost := d.host.BuildCollaborationHost()

	d.mu.Lock()
	alreadySettled := state.Settled
	becameClosed := state.BecameClosed
	hasPreservedFollowUps := state.HasPreservedFollowUps
	extraCommitted := state.ExtraCommitted
	d.mu.Unlock()

	// Settle durable conversation state ONLY if cancelTurn did not already commit it during unwind
	// (preventing a redundant stop settlement from clobbering a preserved followUp!).
	if !alreadySettled {
		err := d.core.WithState(ctx, func(st *host.SessionState) error {
			conv := st.GetConversation(d.cid)
			if conv == nil {
				return errors.NewService("conversation-not-found", 404, "", map[string]any{"conversationId": d.cid})
			}
			if st.IsConvRecordClosedOrClosing(d.cid, conv) {
				return errors.NewService("conversation-closed", 409, "", map[string]any{"conversationId": d.cid})
			}
			var buildExtra func(conv map[string]any, commitSeq uint64) []storage.Change
			if !extraCommitted {
				buildExtra = state.BuildExtraChanges
			}
			summary, didExtra, err := d.settleConversationForCancelLocked(
				st,
				wg,
				collabHost,
				reclaimQueued,
				buildExtra,
				util.NowISO(),
			)
			if err != nil {
				return err
			}
			becameClosed = summary.Closed
			hasPreservedFollowUps = summary.HasPreservedFollowUps
			var onExtra func(uint64)
			d.mu.Lock()
			if didExtra {
				state.ExtraCommitted = true
				state.CommittedSeq = summary.FinalCommitSeq
				onExtra = state.OnExtraCommitted
			}
			state.Settled = true
			state.BecameClosed = becameClosed
			state.HasPreservedFollowUps = hasPreservedFollowUps
			d.mu.Unlock()
			if onExtra != nil {
				onExtra(summary.FinalCommitSeq)
			}
			return nil
		})
		if err != nil {
			d.mu.Lock()
			if d.pendingCancel == &state {
				d.pendingCancel = nil
				d.resetCancelSignalLocked()
			}
			d.mu.Unlock()
			return err
		}
	}

	d.mu.Lock()
	if d.pendingCancel == &state {
		d.pendingCancel = nil
		d.resetCancelSignalLocked()
	}
	d.mu.Unlock()

	if becameClosed || reclaimQueued {
		d.ClearPendingQueuesLocked()
	} else {
		d.ClearSteerQueueLocked()
	}
	if becameClosed {
		d.setPhase(PhaseClosed)
	} else {
		d.setPhase(PhaseIdle)
	}
	d.stopConversationBackgroundTasksUnlocked()

	// Schedule preserved post-turn drain BEFORE waking WhenIdle waiters so WaitUntilIdle
	// never observes a false idle window while a preserved followUp is about to start.
	if !becameClosed && !state.DeferPostTurnDrain && (!reclaimQueued || hasPreservedFollowUps) {
		d.host.SchedulePostTurnDrain(d.cid)
	}
	if wg != nil {
		wg.Notify()
	}
	d.core.NotifyStateChange()
	d.host.OnIdleChange()
	return nil
}

// StageSteerLocked appends a steer directive into the driver's in-memory steerQueue.
// Safe to invoke while holding SessionCore.mu (respects `SessionCore.mu -> driver.mu`).
func (d *ConversationTurnDriver) StageSteerLocked(item PendingDirectiveItem) {
	d.mu.Lock()
	d.steerQueue = append(d.steerQueue, item)
	d.mu.Unlock()
}

// StageInterruptLocked appends an interrupt directive into the driver's in-memory interruptQueue
// and closes `interruptChVal` so any in-flight Sampling / Coalescing / SuspendedWait wakes at 0ms.
// Safe to invoke while holding SessionCore.mu (respects `SessionCore.mu -> driver.mu`).
func (d *ConversationTurnDriver) StageInterruptLocked(item PendingDirectiveItem) {
	d.mu.Lock()
	d.interruptQueue = append(d.interruptQueue, item)
	d.closeInterruptChLocked()
	d.mu.Unlock()
}

// FireInterruptSignal wakes all waiting loops and aborts the active model stream (and active tool
// batch if cancelRunningTools is true). Invoked strictly OUTSIDE SessionCore.mu.
func (d *ConversationTurnDriver) FireInterruptSignal(cancelRunningTools bool) {
	d.mu.Lock()
	d.closeInterruptChLocked()
	streamCancel := d.activeStreamCancel
	var batchAbort func()
	if cancelRunningTools {
		batchAbort = d.activeBatchAbort
	}
	d.mu.Unlock()

	if streamCancel != nil {
		streamCancel(errors.NewService("cancelled", 499, "interrupted", nil))
	}
	if batchAbort != nil {
		batchAbort()
	}
	d.NotifyBoundary()
}

// ==================== Internal Admission Helpers ====================

func (d *ConversationTurnDriver) startFreshTurnLocked(
	st *host.SessionState,
	conv map[string]any,
	item PendingDirectiveItem,
	buildExtra func(conv map[string]any, turnID string) []storage.Change,
) (DirectiveAdmissionResult, error) {
	stamp := util.NowISO()
	turnID := util.NewUUID()
	reqID := cmp.Or(item.RequestID, util.NewUUID())
	cursor, _ := u64Field(conv, "messageCount")

	var changes []storage.Change

	// Apply binding delta if present.
	red := item.EffectiveReduced()
	if item.NextBinding != nil {
		conv["activeBinding"] = cloneMap(item.NextBinding)
	} else if len(item.EffectiveBehaviors()) > 0 {
		profile, err := d.core.GetProfileLocked(st, strField(conv, "profileKey"))
		if err != nil {
			return DirectiveAdmissionResult{}, err
		}
		effSurface := surface.SingleEffectiveSurface(st.Surface)
		nextAB, err := projectDirectiveBindingLocked(st, effSurface, conv, profile, item.EffectiveBehaviors())
		if err != nil {
			return DirectiveAdmissionResult{}, err
		}
		conv["activeBinding"] = nextAB
	}

	if red.MaxSessionTokens.State() != definitions.OverrideUnspecified {
		applyMaxSessionTokensOverrideLocked(st, red.MaxSessionTokens, &changes)
	} else if item.NextMaxSessionTokens.State() != definitions.OverrideUnspecified {
		applyMaxSessionTokensOverrideLocked(st, item.NextMaxSessionTokens, &changes)
	}

	if item.Delegation != nil {
		assigned := collaboration.BuildDelegationAssignedEventMessage(
			cursor,
			item.Delegation.DelegationRef,
			item.Delegation.FromConversationID,
			item.Delegation.FromTurnID,
			item.Delegation.Prompt,
			item.Delegation.ArtifactRefs,
			turnID,
			reqID,
			stamp,
		)
		changes = append(changes, messageChange(d.cid, assigned))
		cursor++
	} else if red.HasMessage() {
		userMsg := map[string]any{
			"index":     cursor,
			"role":      "user",
			"content":   derefStr(red.Message),
			"turnId":    turnID,
			"requestId": reqID,
			"createdAt": stamp,
		}
		if len(red.MessageParts) > 0 {
			userMsg["parts"] = storedPartsToAnySlice(red.MessageParts)
		}
		changes = append(changes, messageChange(d.cid, userMsg))
		cursor++
	}

	turnRec := map[string]any{
		"turnId":         turnID,
		"conversationId": d.cid,
		"requestId":      reqID,
		"status":         "running",
		"createdAt":      stamp,
	}
	conv["lifecycle"] = string(records.LifecycleActive)
	conv["activeTurnId"] = turnID
	delete(conv, "pauseReason")
	delete(conv, "pauseNote")
	conv["messageCount"] = cursor
	conv["updatedAt"] = stamp

	changes = append(changes, turnChange(d.cid, turnID, turnRec))
	changes = append(changes, conversationChange(conv))
	if buildExtra != nil {
		changes = append(changes, buildExtra(conv, turnID)...)
	}

	if _, err := d.core.CommitWithTimelineLocked(st, changes, host.CommitOptions{}); err != nil {
		return DirectiveAdmissionResult{}, err
	}

	// Reserve driver active synchronously under SessionCore.mu (linearizable close-vs-start!).
	gen, reserved := d.ReserveRunLocked(st)
	pinnedSnap := st.Surface

	var launch func()
	if reserved {
		launch = func() {
			d.launchCommittedTurn(gen, turnID, reqID, pinnedSnap, false)
		}
	}
	return DirectiveAdmissionResult{
		Outcome: DirectiveApplyOutcome{
			TurnID:        turnID,
			Lifecycle:     records.LifecycleActive,
			ActiveBinding: cloneMap(mapField(conv, "activeBinding")),
		},
		Queued: false,
		Launch: launch,
	}, nil
}

func (d *ConversationTurnDriver) buildDirectiveItem(control DirectiveControl, opts DirectiveAdmissionOptions) PendingDirectiveItem {
	reqID := cmp.Or(opts.RequestID, util.NewUUID())
	item := PendingDirectiveItem{
		RequestID:               reqID,
		Control:                 control,
		Behaviors:               opts.Behaviors,
		Reduced:                 opts.Reduced,
		NextBinding:             cloneMap(opts.NextBinding),
		NextMaxSessionTokens:    opts.NextMaxSessionTokens,
		Delegation:              opts.Delegation,
		ReclaimQueuedInputs:     opts.ReclaimQueuedInputs,
		CancelRunningTools:      opts.CancelRunningTools,
		DiscardUncommittedDraft: opts.DiscardUncommittedDraft,
	}
	if item.Reduced.IsEmpty() && len(item.Behaviors) > 0 {
		item.Reduced = ReducedBehaviorSetFromBehaviors(item.Behaviors)
	}
	return item
}

func (d *ConversationTurnDriver) allocatePendingSeqLocked(st *host.SessionState) uint64 {
	st.PendingDirectiveSeq++
	d.mu.Lock()
	if st.PendingDirectiveSeq <= d.nextDirectiveOrder {
		st.PendingDirectiveSeq = d.nextDirectiveOrder + 1
	}
	d.nextDirectiveOrder = st.PendingDirectiveSeq
	d.mu.Unlock()
	return st.PendingDirectiveSeq
}

func (d *ConversationTurnDriver) buildPendingDirectiveRecord(
	item PendingDirectiveItem,
	seq uint64,
	fingerprint string,
	payloadHash string,
	stamp string,
) map[string]any {
	rec := map[string]any{
		"requestId":      item.RequestID,
		"conversationId": d.cid,
		"control":        string(item.Control),
		"status":         string(records.PendingDirectiveQueued),
		"order":          seq,
		"sequence":       seq,
		"createdAt":      stamp,
	}
	behaviors := item.EffectiveBehaviors()
	if len(behaviors) > 0 {
		bSlice := make([]any, len(behaviors))
		for i, b := range behaviors {
			bSlice[i] = cloneMap(b)
		}
		rec["behaviors"] = bSlice
	}
	if item.NextBinding != nil {
		rec["nextBinding"] = cloneMap(item.NextBinding)
	}
	if item.NextMaxSessionTokens.State() == definitions.OverrideClear {
		rec["nextMaxSessionTokens"] = nil
	} else if v, ok := item.NextMaxSessionTokens.Value(); ok {
		rec["nextMaxSessionTokens"] = v
	}
	if item.ReclaimQueuedInputs {
		rec["reclaimQueuedInputs"] = true
	}
	if item.CancelRunningTools {
		rec["cancelRunningTools"] = true
	}
	if item.DiscardUncommittedDraft {
		rec["discardUncommittedDraft"] = true
	}
	if item.Delegation != nil {
		rec["delegation"] = structToMap(item.Delegation)
		rec["delegationRef"] = item.Delegation.DelegationRef
	}
	if fingerprint != "" {
		rec["fingerprint"] = fingerprint
	}
	if payloadHash != "" {
		rec["payloadHash"] = payloadHash
	}
	return rec
}

func derefStr(p *string) string {
	if p == nil {
		return ""
	}
	return *p
}

func buildMaxSessionTokensMetaChangeLocked(
	st *host.SessionState,
	ov definitions.Override[uint64],
	changes *[]storage.Change,
) {
	if st == nil || st.Journal == nil || ov.State() == definitions.OverrideUnspecified {
		return
	}
	var meta map[string]any
	for _, ch := range *changes {
		if ch.ID == records.SessionMetaKey {
			if m, ok := ch.Value.(map[string]any); ok {
				meta = cloneMap(m)
			}
		}
	}
	if meta == nil {
		if raw, ok := st.Journal.WorkingSet()[records.SessionMetaKey].(map[string]any); ok && raw != nil {
			meta = cloneMap(raw)
		} else {
			meta = map[string]any{}
		}
	}
	overrides := cloneMap(mapField(meta, "limitOverrides"))
	if overrides == nil {
		overrides = map[string]any{}
	}
	switch ov.State() {
	case definitions.OverrideClear:
		meta["maxSessionTokens"] = nil
		overrides["maxSessionTokens"] = nil
	case definitions.OverrideSet:
		if v, ok := ov.Value(); ok {
			meta["maxSessionTokens"] = v
			overrides["maxSessionTokens"] = v
		}
	}
	meta["limitOverrides"] = overrides
	upsertChange(changes, storage.Change{
		ID:    records.SessionMetaKey,
		Value: meta,
	})
}

func applyMaxSessionTokensOverrideLocked(
	st *host.SessionState,
	ov definitions.Override[uint64],
	changes *[]storage.Change,
) {
	switch ov.State() {
	case definitions.OverrideClear:
		applyMaxSessionTokensBehaviorLocked(st, []map[string]any{{"type": "maxSessionTokens", "maxSessionTokens": nil}}, changes)
	case definitions.OverrideSet:
		if v, ok := ov.Value(); ok {
			applyMaxSessionTokensBehaviorLocked(st, []map[string]any{{"type": "maxSessionTokens", "maxSessionTokens": v}}, changes)
		}
	}
}

// projectDirectiveBindingLocked applies a slice of canonical directive behavior maps onto
// conv's activeBinding using `collaboration.ApplyBindingBehaviors` (covering canonical model,
// effort, maxOutputTokens, tools, allowAskUser, instructions, settlePolicy, skills, and timeout
// deltas while preserving explicit `nil` clears).
func projectDirectiveBindingLocked(
	st *host.SessionState,
	effSurface *surface.EffectiveSurface,
	conv map[string]any,
	profile *definitions.ProfileDefinition,
	behaviors []map[string]any,
) (map[string]any, error) {
	curAB := cloneMap(mapField(conv, "activeBinding"))
	if curAB == nil {
		curAB = map[string]any{}
	}
	if len(behaviors) == 0 {
		return curAB, nil
	}
	var providers map[string]map[string]any
	if effSurface != nil && effSurface.Core != nil {
		providers = effSurface.Core.ProviderMap
	} else if st != nil && st.Surface != nil {
		providers = st.Surface.ProviderMap
	}
	nextAB := collaboration.ApplyBindingBehaviors(curAB, behaviors, profile, providers)
	return nextAB, nil
}
