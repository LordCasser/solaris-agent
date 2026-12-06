package execution

import (
	"cmp"
	"context"
	stderrors "errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/LordCasser/solaris-agent/go/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/internal/errors"
	"github.com/LordCasser/solaris-agent/go/internal/records"
	"github.com/LordCasser/solaris-agent/go/internal/runtime/collaboration"
	rtcontext "github.com/LordCasser/solaris-agent/go/internal/runtime/context"
	"github.com/LordCasser/solaris-agent/go/internal/runtime/host"
	"github.com/LordCasser/solaris-agent/go/internal/runtime/interaction"
	"github.com/LordCasser/solaris-agent/go/internal/runtime/scheduler"
	"github.com/LordCasser/solaris-agent/go/internal/runtime/sideband"
	"github.com/LordCasser/solaris-agent/go/internal/runtime/taskboard"
	"github.com/LordCasser/solaris-agent/go/internal/runtime/tools"
	"github.com/LordCasser/solaris-agent/go/internal/storage"
	"github.com/LordCasser/solaris-agent/go/internal/surface"
	"github.com/LordCasser/solaris-agent/go/internal/util"
)

// completionGateOutcome directs runTurnBody after Phase 8 CompletionGate executes.
type completionGateOutcome int

const (
	gateOutcomeFinished       completionGateOutcome = iota // Turn settled, paused, cancelled, or closed.
	gateOutcomeKeepCandidate                               // Preempted by boundary/inbox; keep pendingSettleCandidate.
	gateOutcomeClearCandidate                              // Nudge/reminder/feedback committed; clear candidate & continue sampling.
)

// turnSettleCandidate tracks the pending reply or contract candidate awaiting Phase 8 CompletionGate.
type turnSettleCandidate struct {
	Kind             definitions.SettleCandidateKind
	Text             string
	Model            string
	ModelBindingHash string
	Blocks           []map[string]any
	ResponseRef      string
	Output           any
	AlreadyCommitted bool
}

// executeCompletionGate executes Phase 8 CompletionGate for the active turn:
//  1. Step ①: drains active SchedulingTurn background work and checks late-settled tool results.
//  2. Step ②: O(turn delegations) delegation gate with strict 4-level priority and POSIX SIGTTIN
//     strict non-empty transitive HITL clock freeze.
//  3. Step ③: strict_mode_nudge, task_board_settle_reminder, and unified settlePresets /
//     OnBeforeSettle evaluation (with SettleCancelGuard-wrapped SettleProbeFn and Paused(host_pause)).
//  4. Step ④: atomic terminal turn settlement (preserving real delegation outcome before ephemeral
//     auto-close, enforcing `idle => stagedEvents == []`, cleaning waitGraph mirror edges).
func (d *ConversationTurnDriver) executeCompletionGate(
	ctx context.Context,
	turnID string,
	requestID string,
	cand turnSettleCandidate,
) (completionGateOutcome, error) {
	d.setPhase(PhaseCompletionGate)

	// Step ①: Drain asynchronous scheduling turn & re-check undelivered late tool results.
	lateOutcome, err := d.runScheduledToolGate(ctx, turnID)
	if err != nil {
		return gateOutcomeFinished, err
	}
	if lateOutcome != gateOutcomeFinished {
		return lateOutcome, nil
	}

	// Step ②: O(turn delegations) formal delegation gate with 4-level priority & SIGTTIN clock freeze.
	delOutcome, err := d.drainDelegationsForGate(ctx, turnID)
	if err != nil {
		return gateOutcomeFinished, err
	}
	if delOutcome != gateOutcomeFinished {
		return delOutcome, nil
	}

	// Check preemption before Step ③ / ④.
	if d.shouldPreemptCompletionGate(ctx) {
		return gateOutcomeKeepCandidate, nil
	}

	// Snapshot conversation, profile, taskboard, and effective settle policy under SessionCore.mu.
	var (
		convSnapshot     map[string]any
		profile          *definitions.ProfileDefinition
		board            *records.TaskBoardRecord
		effectivePreset  string
		policyFn         definitions.SettlePolicyFn
		maxBounces       int
		sessionID        string
		closedOrNotReady bool
	)
	if err := d.core.WithState(ctx, func(st *host.SessionState) error {
		conv := st.GetConversation(d.cid)
		if conv == nil || st.IsConvRecordClosedOrClosing(d.cid, conv) {
			closedOrNotReady = true
			return nil
		}
		if strField(conv, "lifecycle") != string(records.LifecycleActive) || strField(conv, "activeTurnId") != turnID {
			closedOrNotReady = true
			return nil
		}
		sessionID = st.SessionID
		convSnapshot = conv
		pk := strField(conv, "profileKey")
		prof, pErr := d.core.GetProfileLocked(st, pk)
		if pErr != nil {
			return pErr
		}
		profile = prof
		board, _ = taskboard.LoadBoardFromMap(st.Journal.WorkingSet(), d.cid)
		effectivePreset, policyFn, maxBounces = resolveEffectiveSettlePolicy(conv, profile)
		return nil
	}); err != nil {
		return gateOutcomeFinished, err
	}
	if closedOrNotReady {
		return gateOutcomeFinished, nil
	}

	// Step ③a: Strict completion mode nudge if candidate is a plain reply (not contract).
	if profile != nil && profile.Completion.Mode == definitions.CompletionModeStrict &&
		cand.Kind == definitions.SettleCandidateReply {
		committed, err := d.commitGateBounceEvent(ctx, turnID, requestID, cand, buildStrictModeNudgeEvent(util.NowISO()))
		if err != nil {
			return gateOutcomeFinished, err
		}
		if !committed {
			return gateOutcomeFinished, nil
		}
		return gateOutcomeClearCandidate, nil
	}

	// Step ③b: TaskBoard requireCleanOnSettle reminder (at most once per board rev).
	if profile != nil && profile.TaskBoard != nil {
		requireClean := true
		if profile.TaskBoard.RequireCleanOnSettle != nil {
			requireClean = *profile.TaskBoard.RequireCleanOnSettle
		}
		if requireClean && board != nil {
			d.mu.Lock()
			lastRem := d.cleanBoardRemindedRev
			d.mu.Unlock()
			if reminder := taskboard.CheckCleanOnSettle(board, lastRem); reminder != nil {
				revCopy := reminder.Rev
				d.mu.Lock()
				d.cleanBoardRemindedRev = &revCopy
				d.mu.Unlock()
				ev := buildTaskBoardSettleReminderEvent(reminder, util.NowISO())
				committed, err := d.commitGateBounceEvent(ctx, turnID, requestID, cand, ev)
				if err != nil {
					return gateOutcomeFinished, err
				}
				if !committed {
					return gateOutcomeFinished, nil
				}
				return gateOutcomeClearCandidate, nil
			}
		}
	}

	// Step ③c: Unified settlePresets[activeBinding.settlePreset] / OnBeforeSettle hook.
	resolvedOutput := cand.Output
	if policyFn != nil {
		outcome, nextOutput, err := d.evaluateSettlePolicy(
			ctx,
			sessionID,
			turnID,
			requestID,
			convSnapshot,
			board,
			cand,
			effectivePreset,
			policyFn,
			maxBounces,
		)
		if err != nil {
			return gateOutcomeFinished, err
		}
		if outcome != gateOutcomeFinished {
			return outcome, nil
		}
		// If evaluateSettlePolicy returned gateOutcomeFinished because of Paused(host_pause) or closed:
		if d.Phase() == PhasePaused || d.Phase() == PhaseClosed {
			return gateOutcomeFinished, nil
		}
		resolvedOutput = nextOutput
	}

	// Step ④: Atomic terminal turn completion.
	if err := d.completeTurn(ctx, turnID, requestID, cand, resolvedOutput); err != nil {
		return gateOutcomeFinished, err
	}
	return gateOutcomeFinished, nil
}

// runScheduledToolGate drains any in-flight SchedulingTurn tasks and checks for undelivered late tool results.
func (d *ConversationTurnDriver) runScheduledToolGate(ctx context.Context, turnID string) (completionGateOutcome, error) {
	sturn := d.currentSchedulingTurn()
	if sturn != nil && len(sturn.RunningRefs()) > 0 {
		d.setPhase(PhaseSuspendedWait)
		waitCtx, cancelWait := d.deriveCancelContext(ctx)
		defer cancelWait()

		for len(sturn.RunningRefs()) > 0 {
			if d.shouldPreemptCompletionGate(ctx) {
				d.setPhase(PhaseCompletionGate)
				return gateOutcomeKeepCandidate, nil
			}
			waitReason, err := sturn.DrainForCompletionGate(waitCtx, scheduler.GateDrainOptions{
				RunningRefs:   sturn.RunningRefs,
				HasNewFailure: sturn.HasPendingDeferredFailure,
				RemainingBudget: func() *time.Duration {
					rem, bounded := d.quotaTracker.RemainingDuration(d.effectiveTurnDurationMS())
					if !bounded {
						return nil
					}
					return &rem
				},
				WakeCheck: func() scheduler.BoundaryState {
					return scheduler.BoundaryState{
						HasInterruptiveBoundary: d.hasInterruptiveBoundary(),
						HasWakeableInbox:        d.hasWakeableInbox(),
					}
				},
			})
			if err != nil {
				d.setPhase(PhaseCompletionGate)
				if d.isCancelled() || ctx.Err() != nil {
					return gateOutcomeKeepCandidate, nil
				}
				return gateOutcomeFinished, err
			}
			if d.isTurnDurationExceeded() {
				d.setPhase(PhaseCompletionGate)
				return gateOutcomeFinished, errors.NewService("turn-duration-exceeded", 408, "turn duration exceeded while waiting for scheduled tools", nil)
			}
			if waitReason == scheduler.GateDrainBoundaryPreempted || waitReason == scheduler.GateDrainFailurePreempted || d.shouldPreemptCompletionGate(ctx) {
				d.setPhase(PhaseCompletionGate)
				return gateOutcomeKeepCandidate, nil
			}
			if waitReason == scheduler.GateDrainDrained || waitReason == scheduler.GateDrainCancelled {
				break
			}
		}
		d.setPhase(PhaseCompletionGate)
	}

	// Check for any undelivered late-settled tool results in journal (zero full-history pread).
	hasLate := false
	err := d.core.WithState(ctx, func(st *host.SessionState) error {
		late := rtcontext.CollectUndeliveredLateSettled(st.Journal.WorkingSet(), d.cid, turnID)
		hasLate = len(late) > 0
		return nil
	})
	if err != nil {
		return gateOutcomeFinished, err
	}
	if hasLate {
		return gateOutcomeKeepCandidate, nil
	}
	return gateOutcomeFinished, nil
}

// drainDelegationsForGate implements CompletionGate Step ② using O(turn delegations)
// Journal.LoadTurnDelegations with strict 4-level priority and POSIX SIGTTIN transitive HITL freeze:
//  1. Unseen abnormal/paused settled delegation -> immediate preemption (`gateOutcomeKeepCandidate`);
//  2. Open (`queued` | `running`) delegations -> SuspendedWait + DelegationGateWaitGuard + SIGTTIN clock freeze;
//  3. All settled, any unseen -> single-batch delivery (`gateOutcomeKeepCandidate`);
//  4. Zero open & zero unseen -> proceed to Step ③ (`gateOutcomeFinished`).
func (d *ConversationTurnDriver) drainDelegationsForGate(ctx context.Context, turnID string) (completionGateOutcome, error) {
	wg := d.host.WaitGraph()

	var hitlFreeze *HitlWaitGuard
	releaseFreeze := func() {
		if hitlFreeze != nil {
			hitlFreeze.Release()
			hitlFreeze = nil
		}
	}
	defer releaseFreeze()

	enteredGateWait := false
	leaveGateWait := func() {
		if enteredGateWait {
			enteredGateWait = false
			d.inDelegationGateWait.Store(false)
			if wg != nil {
				wg.LeaveDelegationGateWait(d.cid)
			}
		}
	}
	defer leaveGateWait()

	isInGateWait := func(targetCID string) bool {
		if targetCID == d.cid {
			return d.inDelegationGateWait.Load()
		}
		if drv := d.host.DriverIfExists(targetCID); drv != nil && drv.IsInDelegationGateWait() {
			return true
		}
		if wg != nil && wg.IsInDelegationGateWait(targetCID) {
			return true
		}
		return false
	}

	for {
		if d.shouldPreemptCompletionGate(ctx) {
			return gateOutcomeKeepCandidate, nil
		}

		// Capture wait channels BEFORE reading state to prevent missed wakeups.
		stateCh := d.core.StateNotifyCh()
		boundaryCh := d.boundaryWaitCh()
		var wgCh <-chan struct{}
		if wg != nil {
			wgCh = wg.WaitChan()
		}

		var (
			closedOrInactive   bool
			hasUnseenAbnormal  bool
			hasUnseenAny       bool
			openCount          int
			allOpenHitlBlocked bool
		)
		err := d.core.WithState(ctx, func(st *host.SessionState) error {
			conv := st.GetConversation(d.cid)
			if conv == nil || st.IsConvRecordClosedOrClosing(d.cid, conv) {
				closedOrInactive = true
				return nil
			}
			if strField(conv, "lifecycle") != string(records.LifecycleActive) || strField(conv, "activeTurnId") != turnID {
				closedOrInactive = true
				return nil
			}
			dels, dErr := st.Journal.LoadTurnDelegations(d.cid, turnID)
			if dErr != nil {
				return dErr
			}
			if len(dels) == 0 {
				return nil
			}
			var openDels []*records.DelegationRecord
			for _, del := range dels {
				if records.IsDelegationUnsettled(del.Status) {
					openDels = append(openDels, del)
				} else if !del.DeliveredToDelegator && !del.ObservedByDelegator {
					hasUnseenAny = true
					if del.Status != records.DelegationStatusCompleted {
						hasUnseenAbnormal = true
					}
				}
			}
			openCount = len(openDels)
			if openCount > 0 {
				// Strict non-empty universal quantifier: every open delegation MUST be HITL-blocked.
				allBlocked := true
				for _, del := range openDels {
					visited := make(map[string]struct{})
					if !collaboration.IsDelegationHitlBlocked(st.Journal, del, isInGateWait, visited) {
						allBlocked = false
						break
					}
				}
				allOpenHitlBlocked = allBlocked
			}
			return nil
		})
		if err != nil {
			return gateOutcomeFinished, err
		}
		if closedOrInactive {
			return gateOutcomeFinished, nil
		}

		// Priority 1: Unseen abnormal or paused settled delegation -> immediate preemption!
		if hasUnseenAbnormal {
			return gateOutcomeKeepCandidate, nil
		}

		// Priority 4: Zero open & zero unseen -> proceed to Step ③.
		if openCount == 0 && !hasUnseenAny {
			return gateOutcomeFinished, nil
		}

		// Priority 3: All delegations settled and >= 1 unseen -> single-batch delivery.
		if openCount == 0 && hasUnseenAny {
			return gateOutcomeKeepCandidate, nil
		}

		// Priority 2: Open delegations remain -> enter SuspendedWait & manage SIGTTIN HITL clock freeze.
		if !enteredGateWait {
			enteredGateWait = true
			d.inDelegationGateWait.Store(true)
			d.setPhase(PhaseSuspendedWait)
			if wg != nil {
				wg.EnterDelegationGateWait(d.cid)
			}
		}

		if allOpenHitlBlocked {
			if hitlFreeze == nil {
				hitlFreeze = d.quotaTracker.EnterHitlWait()
			}
		} else {
			releaseFreeze()
		}

		// Check turn duration expiry if NOT frozen.
		if !allOpenHitlBlocked && d.isTurnDurationExceeded() {
			return gateOutcomeFinished, errors.NewService("turn-duration-exceeded", 408, "turn duration exceeded while waiting for delegations", nil)
		}

		// Wait for any state transition, waitGraph notify, boundary/cancel/interrupt, or turnDurationMs timeout.
		remCh := d.turnDurationTimer()
		select {
		case <-ctx.Done():
			return gateOutcomeKeepCandidate, nil
		case <-d.cancelCh():
			return gateOutcomeKeepCandidate, nil
		case <-d.interruptCh():
			return gateOutcomeKeepCandidate, nil
		case <-boundaryCh:
		case <-stateCh:
		case <-wgCh:
		case <-remCh:
			if !allOpenHitlBlocked && d.isTurnDurationExceeded() {
				return gateOutcomeFinished, errors.NewService("turn-duration-exceeded", 408, "turn duration exceeded while waiting for delegations", nil)
			}
		}
	}
}

func (d *ConversationTurnDriver) evaluateSettlePolicy(
	ctx context.Context,
	sessionID string,
	turnID string,
	requestID string,
	convSnapshot map[string]any,
	board *records.TaskBoardRecord,
	cand turnSettleCandidate,
	effectivePreset string,
	policyFn definitions.SettlePolicyFn,
	maxBounces int,
) (completionGateOutcome, any, error) {
	// SettleCancelGuard: child context cancelled immediately on return, cancel, interrupt, or turnDurationMs.
	settleCtx, settleCancel := context.WithCancelCause(surface.WithoutCommitLock(ctx))
	defer settleCancel(errors.NewService("cancelled", 499, "", nil))

	d.setActiveStreamCancel(settleCancel)
	defer d.clearActiveStreamCancel(settleCancel)

	// Watch cancel / interrupt / interruptive steer / wakeable inbox / turnDurationMs in a bounded watcher goroutine.
	var boundaryPreempted atomic.Bool
	stopWatch := make(chan struct{})
	watchDone := make(chan struct{})
	go func() {
		defer close(watchDone)
		remCh := d.turnDurationTimer()
		for {
			bCh := d.boundaryWaitCh()
			if d.isCancelled() || d.isInterrupted() || d.hasInterruptiveBoundaryOrInbox() {
				boundaryPreempted.Store(true)
				settleCancel(errors.NewService("cancelled", 499, "", nil))
				return
			}
			select {
			case <-stopWatch:
				return
			case <-settleCtx.Done():
				return
			case <-d.cancelCh():
				boundaryPreempted.Store(true)
				settleCancel(errors.NewService("cancelled", 499, "", nil))
				return
			case <-d.interruptCh():
				boundaryPreempted.Store(true)
				settleCancel(errors.NewService("cancelled", 499, "", nil))
				return
			case <-bCh:
				if d.hasInterruptiveBoundaryOrInbox() {
					boundaryPreempted.Store(true)
					settleCancel(errors.NewService("cancelled", 499, "", nil))
					return
				}
			case <-remCh:
				if d.isTurnDurationExceeded() {
					settleCancel(errors.NewService("turn-duration-exceeded", 408, "turn duration exceeded during settle policy", nil))
					return
				}
				remCh = d.turnDurationTimer()
			}
		}
	}()

	var parentPtr *string
	if pid := strField(convSnapshot, "parentId"); pid != "" {
		parentPtr = &pid
	}
	var depth uint32
	if n, ok := u64Field(convSnapshot, "depth"); ok {
		depth = uint32(n)
	}
	var convMeta map[string]any
	if m := mapField(convSnapshot, "metadata"); m != nil {
		convMeta = cloneMap(m)
	}
	var boardMap map[string]any
	if board != nil {
		boardMap = structToMap(board)
	}

	pubCand := definitions.SettleCandidate{
		Kind:        cand.Kind,
		Model:       cand.Model,
		ResponseRef: cand.ResponseRef,
	}
	if cand.Kind == definitions.SettleCandidateReply {
		pubCand.Text = cand.Text
	} else {
		pubCand.Output = util.DeepCloneJSON(cand.Output)
	}

	d.mu.Lock()
	bounceCount := d.settleBounceCount
	d.mu.Unlock()

	probeFn := func(probeCtx context.Context, opts definitions.SettleProbeOptions) (*definitions.SettleProbeResult, error) {
		if probeCtx == nil {
			probeCtx = settleCtx
		}
		// Link probeCtx with settleCtx so settleCancel immediately aborts any in-flight probe!
		linkedCtx, cancelLinked := context.WithCancelCause(surface.WithoutCommitLock(probeCtx))
		defer cancelLinked(nil)
		stopLink := context.AfterFunc(settleCtx, func() {
			cancelLinked(context.Cause(settleCtx))
		})
		defer stopLink()

		var effortOv definitions.Override[string]
		if opts.Effort != "" {
			effortOv = definitions.Set(opts.Effort)
		}
		var maxOutOv definitions.Override[uint64]
		if opts.MaxOutputTokens != nil {
			maxOutOv = definitions.Set(*opts.MaxOutputTokens)
		}
		res, err := sideband.RunProbe(linkedCtx, d.core, d.cid, sideband.ProbeOptions{
			Prompt:          opts.Prompt,
			OutputSchema:    opts.OutputSchema,
			Model:           opts.Model,
			Effort:          effortOv,
			MaxOutputTokens: maxOutOv,
			ToolsMode:       opts.ToolsMode,
		})
		if err != nil {
			return nil, err
		}
		var usageMap map[string]any
		if !res.Output.Usage.IsEmpty() {
			usageMap = res.Output.Usage.ToMap()
		}
		return &definitions.SettleProbeResult{
			Output:      res.Output.ParsedOutput,
			RawText:     res.Output.Text,
			SnapshotSeq: res.Output.SnapshotSeq,
			RequestRef:  res.RequestRef,
			Usage:       usageMap,
		}, nil
	}

	turnSettleCtx := definitions.TurnSettleContext{
		SessionID:            sessionID,
		ConversationID:       d.cid,
		ParentConversationID: parentPtr,
		Depth:                depth,
		ProfileKey:           strField(convSnapshot, "profileKey"),
		TurnID:               turnID,
		Candidate:            pubCand,
		BounceCount:          bounceCount,
		MaxSettleBounces:     maxBounces,
		Preset:               effectivePreset,
		ConversationMetadata: convMeta,
		TaskBoard:            boardMap,
		Probe:                probeFn,
	}

	var (
		decision definitions.SettleDecision
		cbErr    error
	)
	func() {
		defer func() {
			if r := recover(); r != nil {
				cbErr = errors.NewService("settle-policy-failed", 500, fmt.Sprintf("settle policy panicked: %v", r), nil)
			}
		}()
		decision, cbErr = policyFn(settleCtx, turnSettleCtx)
	}()

	// Immediately cancel SettleCancelGuard and join watcher goroutine before inspecting decision.
	settleCancel(errors.NewService("cancelled", 499, "", nil))
	close(stopWatch)
	<-watchDone

	if cbErr != nil {
		if d.isCancelled() || d.isInterrupted() || ctx.Err() != nil || boundaryPreempted.Load() || d.hasInterruptiveBoundaryOrInbox() {
			return gateOutcomeKeepCandidate, nil, nil
		}
		if cause := context.Cause(settleCtx); errors.IsCode(cause, "turn-duration-exceeded") {
			return gateOutcomeFinished, nil, cause
		}
		return gateOutcomeFinished, nil, cbErr
	}

	if d.shouldPreemptCompletionGate(ctx) {
		return gateOutcomeKeepCandidate, nil, nil
	}

	switch decision.Action {
	case definitions.SettleActionContinue:
		feedback := strings.TrimSpace(decision.Feedback)
		if feedback == "" {
			return gateOutcomeFinished, nil, errors.NewService("invalid-settle-decision", 500, "settle continue requires non-empty feedback", map[string]any{"reason": "missing-feedback"})
		}
		d.mu.Lock()
		curBounce := d.settleBounceCount
		d.mu.Unlock()
		if curBounce < maxBounces {
			nextBounce := curBounce + 1
			d.mu.Lock()
			d.settleBounceCount = nextBounce
			d.mu.Unlock()
			ev := buildCompletionSettleFeedbackEvent(
				feedback,
				nextBounce,
				maxBounces,
				strings.TrimSpace(decision.Source),
				effectivePreset,
				util.NowISO(),
			)
			committed, err := d.commitGateBounceEvent(ctx, turnID, requestID, cand, ev)
			if err != nil {
				return gateOutcomeFinished, nil, err
			}
			if !committed {
				return gateOutcomeFinished, nil, nil
			}
			return gateOutcomeClearCandidate, nil, nil
		}
		// Bounce budget exhausted -> converge and settle normally.
		return gateOutcomeFinished, cand.Output, nil

	case definitions.SettleActionPause:
		pauseNote := strings.TrimSpace(decision.Reason)
		if pauseNote == "" {
			pauseNote = strings.TrimSpace(decision.Feedback)
		}
		if err := d.commitHostPause(ctx, turnID, requestID, cand, pauseNote); err != nil {
			return gateOutcomeFinished, nil, err
		}
		return gateOutcomeFinished, nil, nil

	case definitions.SettleActionSettle:
		resolved := cand.Output
		if decision.NormalizedOutput != nil {
			if _, err := util.CanonicalJSONBytes(decision.NormalizedOutput); err != nil {
				return gateOutcomeFinished, nil, errors.NewService("invalid-normalized-output", 500, "normalizedOutput must be JSON-serializable", nil)
			}
			resolved = util.DeepCloneJSON(decision.NormalizedOutput)
		}
		return gateOutcomeFinished, resolved, nil

	default:
		return gateOutcomeFinished, nil, errors.NewService("invalid-settle-decision", 500, fmt.Sprintf("invalid settle action %q", decision.Action), nil)
	}
}

func (d *ConversationTurnDriver) commitGateBounceEvent(
	ctx context.Context,
	turnID string,
	requestID string,
	cand turnSettleCandidate,
	eventMsgTemplate map[string]any,
) (bool, error) {
	committed := false
	err := d.core.WithState(ctx, func(st *host.SessionState) error {
		conv := st.GetConversation(d.cid)
		if conv == nil || st.IsConvRecordClosedOrClosing(d.cid, conv) {
			return nil
		}
		if strField(conv, "lifecycle") != string(records.LifecycleActive) || strField(conv, "activeTurnId") != turnID {
			return nil
		}
		stamp := util.NowISO()
		cursor, _ := u64Field(conv, "messageCount")
		var changes []storage.Change

		if cand.Kind == definitions.SettleCandidateReply && !cand.AlreadyCommitted {
			changes = append(changes, messageChange(d.cid, buildAssistantCandidateMsg(cursor, cand, turnID, requestID, stamp)))
			cursor++
		}
		evMsg := cloneMap(eventMsgTemplate)
		evMsg["index"] = cursor
		evMsg["turnId"] = turnID
		evMsg["requestId"] = requestID
		if strField(evMsg, "createdAt") == "" {
			evMsg["createdAt"] = stamp
		}
		changes = append(changes, messageChange(d.cid, evMsg))
		cursor++

		conv["messageCount"] = cursor
		conv["updatedAt"] = stamp
		changes = append(changes, conversationChange(conv))

		if _, err := d.core.CommitWithTimelineLocked(st, changes, host.CommitOptions{}); err != nil {
			return err
		}
		committed = true
		return nil
	})
	return committed, err
}

func (d *ConversationTurnDriver) commitHostPause(
	ctx context.Context,
	turnID string,
	requestID string,
	cand turnSettleCandidate,
	pauseNote string,
) error {
	var (
		affectedDelegators map[string]struct{}
		reclaimedIDs       map[string]struct{}
		paused             bool
	)
	wg := d.host.WaitGraph()

	err := d.core.WithState(ctx, func(st *host.SessionState) error {
		conv := st.GetConversation(d.cid)
		if conv == nil || st.IsConvRecordClosedOrClosing(d.cid, conv) {
			return nil
		}
		if strField(conv, "lifecycle") != string(records.LifecycleActive) || strField(conv, "activeTurnId") != turnID {
			return nil
		}
		stamp := util.NowISO()
		cursor, _ := u64Field(conv, "messageCount")
		var changes []storage.Change

		if cand.Kind == definitions.SettleCandidateReply && !cand.AlreadyCommitted {
			changes = append(changes, messageChange(d.cid, buildAssistantCandidateMsg(cursor, cand, turnID, requestID, stamp)))
			cursor++
		}

		ws := st.Journal.WorkingSet()
		pausedDels := collaboration.SettleTargetPausedDelegationsChanges(ws, d.cid, records.PauseReasonHostPause, stamp)
		ownedOpenRefs := collaboration.CollectDelegatorTurnOpenCallRefs(st.Journal, d.cid, turnID)

		conv["lifecycle"] = string(records.LifecyclePaused)
		conv["pauseReason"] = string(records.PauseReasonHostPause)
		if pauseNote != "" {
			conv["pauseNote"] = pauseNote
		} else {
			delete(conv, "pauseNote")
		}
		conv["messageCount"] = cursor
		conv["updatedAt"] = stamp

		if rawTurn, ok := ws[records.TurnKey(d.cid, turnID)].(map[string]any); ok && rawTurn != nil &&
			strField(rawTurn, "status") == "running" {
			updTurn := cloneMap(rawTurn)
			updTurn["activeComputeMs"] = d.quotaTracker.ElapsedComputeMS()
			changes = append(changes, turnChange(d.cid, turnID, updTurn))
		}

		changes = append(changes, pausedDels.AllChanges()...)
		changes = append(changes, conversationChange(conv))

		if _, err := d.core.CommitWithTimelineLocked(st, changes, host.CommitOptions{}); err != nil {
			return err
		}

		removeRefs := make([]string, 0, len(pausedDels.SettledCallRefs)+len(ownedOpenRefs))
		removeRefs = append(removeRefs, pausedDels.SettledCallRefs...)
		removeRefs = append(removeRefs, ownedOpenRefs...)
		if wg != nil && len(removeRefs) > 0 {
			wg.RemoveDelegationEdges(removeRefs)
		}
		affectedDelegators = pausedDels.AffectedDelegators
		reclaimedIDs = pausedDels.ReclaimedDirectiveIDs
		paused = true
		return nil
	})
	if err != nil {
		return err
	}
	if paused {
		d.quotaTracker.PauseClock()
		d.pruneFollowUpIDs(reclaimedIDs)
		d.setPhase(PhasePaused)
		d.notifyDelegatorsUnlocked(affectedDelegators)
	}
	return nil
}

// completeTurn atomically commits a completed turn, settling any running delegation bound to this
// turn FIRST so ephemeral auto-close preserves real outcome `completed` (never clobbered by `closed`),
// enforcing `idle => stagedEvents == []` on persistent/root conversations, and cleaning waitGraph edges.
func (d *ConversationTurnDriver) completeTurn(
	ctx context.Context,
	turnID string,
	requestID string,
	cand turnSettleCandidate,
	resolvedOutput any,
) error {
	var (
		affectedDelegators map[string]struct{}
		becameClosed       bool
		committed          bool
	)
	wg := d.host.WaitGraph()

	err := d.core.WithState(ctx, func(st *host.SessionState) error {
		conv := st.GetConversation(d.cid)
		ws := st.Journal.WorkingSet()
		rawTurn, _ := ws[records.TurnKey(d.cid, turnID)].(map[string]any)
		if conv == nil || st.IsConvRecordClosedOrClosing(d.cid, conv) || rawTurn == nil || strField(rawTurn, "status") != "running" {
			return nil
		}

		stamp := util.NowISO()
		origMsgCount, _ := u64Field(conv, "messageCount")
		cursor := origMsgCount
		var msgChanges []storage.Change
		if cand.Kind == definitions.SettleCandidateReply && !cand.AlreadyCommitted {
			msgChanges = append(msgChanges, messageChange(d.cid, buildAssistantCandidateMsg(cursor, cand, turnID, requestID, stamp)))
			cursor++
		}

		updTurn := cloneMap(rawTurn)
		updTurn["status"] = "completed"
		updTurn["finishedAt"] = stamp
		if cand.Kind == definitions.SettleCandidateContract {
			updTurn["output"] = util.DeepCloneJSON(resolvedOutput)
			updTurn["outputKind"] = "contract"
			delete(updTurn, "responseRef")
		} else {
			updTurn["outputKind"] = "reply"
			var turnOut any = cand.Text
			if resolvedOutput != nil {
				turnOut = util.DeepCloneJSON(resolvedOutput)
			}
			updTurn["output"] = turnOut
			if cand.Model != "" {
				updTurn["model"] = cand.Model
			}
			// Only attach `responseRef` when `output` matches the referenced assistant reply text
			// (required by storage response deduplication invariant `valObj["output"] == res["text"]`).
			if outStr, ok := turnOut.(string); ok && outStr == cand.Text && cand.ResponseRef != "" {
				updTurn["responseRef"] = cand.ResponseRef
			} else {
				delete(updTurn, "responseRef")
			}
		}

		// Build bounded terminal delegation outcome BEFORE any ephemeral auto-close.
		var delOutcome records.DelegationOutcome
		if cand.Kind == definitions.SettleCandidateContract {
			delOutcome = records.BuildCompletedDelegationOutcome("contract", cand.Text, resolvedOutput)
		} else if resolvedOutput != nil {
			if outStr, ok := resolvedOutput.(string); ok {
				delOutcome = records.BuildCompletedDelegationOutcome("reply", outStr, nil)
			} else {
				delOutcome = records.BuildCompletedDelegationOutcome("contract", cand.Text, resolvedOutput)
			}
		} else {
			delOutcome = records.BuildCompletedDelegationOutcome("reply", cand.Text, nil)
		}

		runningDelBatch := collaboration.SettleTargetRunningDelegationChanges(
			ws,
			d.cid,
			turnID,
			records.DelegationStatusCompleted,
			delOutcome,
			stamp,
		)
		alreadySettledRefs := make(map[string]struct{}, len(runningDelBatch.SettledCallRefs))
		for _, ref := range runningDelBatch.SettledCallRefs {
			alreadySettledRefs[ref] = struct{}{}
		}
		ownedOpenRefs := collaboration.CollectDelegatorTurnOpenCallRefs(st.Journal, d.cid, turnID)

		rootID := d.core.RootConversationIDLocked(st)
		isEphemeral := strField(conv, "retention") == string(definitions.RetentionEphemeral) && d.cid != rootID

		if isEphemeral {
			// Auto-close non-root ephemeral via bounded settlement plan (`<= 512 KiB` chunks).
			// Keep `messageCount` at `origMsgCount` in Phase1CloseSeals so that when chunked,
			// `messageCount` advances strictly in the same atomic commit as `msgChanges` (Phase2).
			closingSet := map[string]struct{}{d.cid: {}}
			downBatch := collaboration.SettleClosedSubtreeDelegationsChanges(ws, closingSet, alreadySettledRefs, stamp)

			closedConv := cloneMap(conv)
			closedConv["lifecycle"] = string(records.LifecycleClosed)
			closedConv["activeTurnId"] = nil
			delete(closedConv, "pauseReason")
			delete(closedConv, "pauseNote")
			closedConv["stagedEvents"] = []any{}
			closedConv["messageCount"] = origMsgCount
			closedConv["closedAt"] = stamp
			closedConv["updatedAt"] = stamp

			var phase1 []storage.Change
			phase1 = append(phase1, conversationChange(closedConv))
			d.core.MaybeResetForegroundOnCloseLocked(st, closingSet, &phase1)

			var phase2 []host.PairedReceiptGroup
			if len(msgChanges) > 0 {
				phase2 = append(phase2, host.PairedReceiptGroup{
					Receipts:             msgChanges,
					ConversationTemplate: cloneMap(closedConv),
				})
			}

			var phase3 []storage.Change
			phase3 = append(phase3, turnChange(d.cid, turnID, updTurn))
			phase3 = append(phase3, runningDelBatch.Changes...)
			phase3 = append(phase3, downBatch.Changes...)
			host.AppendCloseCleanupLocked(ws, d.cid, stamp, &phase3)

			plan := host.BoundedSettlementPlan{
				Phase1CloseSeals:          phase1,
				Phase2PairedReceiptGroups: phase2,
				Phase3Settlements:         phase3,
				EmitSafePoint:             true,
				PointReason:               records.PointKindConversationTurn,
			}
			if _, err := d.core.CommitBoundedSettlementLocked(st, plan); err != nil {
				return err
			}

			removeRefs := make([]string, 0, len(runningDelBatch.SettledCallRefs)+len(downBatch.SettledCallRefs)+len(ownedOpenRefs))
			removeRefs = append(removeRefs, runningDelBatch.SettledCallRefs...)
			removeRefs = append(removeRefs, downBatch.SettledCallRefs...)
			removeRefs = append(removeRefs, ownedOpenRefs...)
			if wg != nil && len(removeRefs) > 0 {
				wg.RemoveDelegationEdges(removeRefs)
			}
			affectedDelegators = mergeStringSets(runningDelBatch.AffectedDelegators, downBatch.AffectedDelegators)
			becameClosed = true
			committed = true
			return nil
		}

		// Persistent or root conversation: return to `idle` and materialize any `stagedEvents`.
		conv["messageCount"] = cursor
		changes := make([]storage.Change, 0, len(msgChanges)+len(runningDelBatch.Changes)+4)
		changes = append(changes, msgChanges...)
		collaboration.MaterializeStagedEventsIntoChanges(d.cid, conv, turnID, requestID, stamp, &changes)

		conv["lifecycle"] = string(records.LifecycleIdle)
		conv["activeTurnId"] = nil
		delete(conv, "pauseReason")
		delete(conv, "pauseNote")
		conv["updatedAt"] = stamp

		changes = append(changes, turnChange(d.cid, turnID, updTurn))
		changes = append(changes, runningDelBatch.Changes...)
		changes = append(changes, conversationChange(conv))

		if _, err := d.core.CommitWithTimelineLocked(st, changes, host.CommitOptions{
			EmitSafePoint: true,
			PointReason:   records.PointKindConversationTurn,
		}); err != nil {
			return err
		}

		removeRefs := make([]string, 0, len(runningDelBatch.SettledCallRefs)+len(ownedOpenRefs))
		removeRefs = append(removeRefs, runningDelBatch.SettledCallRefs...)
		removeRefs = append(removeRefs, ownedOpenRefs...)
		if wg != nil && len(removeRefs) > 0 {
			wg.RemoveDelegationEdges(removeRefs)
		}
		affectedDelegators = runningDelBatch.AffectedDelegators
		committed = true
		return nil
	})
	if err != nil {
		return err
	}

	if committed {
		d.quotaTracker.Reset()
		if becameClosed {
			d.setPhase(PhaseClosed)
			d.stopConversationBackgroundTasksUnlocked()
		} else {
			d.setPhase(PhaseIdle)
		}
		d.notifyDelegatorsUnlocked(affectedDelegators)
	}
	return nil
}

// failTurn atomically settles a running turn as `failed`, settling running target delegations FIRST
// with real error outcome before ephemeral auto-close, materializing `stagedEvents` on `idle`, and
// cleaning waitGraph mirror edges.
func (d *ConversationTurnDriver) failTurn(turnID string, requestID string, cause error) error {
	code := "internal-error"
	errMsg := "Turn failed."
	var details map[string]any
	if cause != nil {
		errMsg = cause.Error()
		var se *errors.ServiceError
		var me *errors.ModelError
		switch {
		case stderrors.As(cause, &se):
			code = cmp.Or(se.Code, code)
			if se.Message != "" {
				errMsg = se.Message
			}
			if len(se.Details) > 0 {
				if _, isKnownModel := errors.ModelRetryable(code); isKnownModel || se.IsModelError {
					details = errors.PublicDiagnostics(code, se.Details)
				} else {
					details = cloneMap(se.Details)
				}
			}
		case stderrors.As(cause, &me):
			code = cmp.Or(me.Code, code)
			errMsg = cmp.Or(me.Message, me.Code)
			if len(me.Details) > 0 {
				details = errors.PublicDiagnostics(code, me.Details)
			}
		}
	}

	var (
		affectedDelegators map[string]struct{}
		becameClosed       bool
		committed          bool
	)
	wg := d.host.WaitGraph()

	err := d.core.WithStateForShutdown(func(st *host.SessionState) error {
		conv := st.GetConversation(d.cid)
		ws := st.Journal.WorkingSet()
		rawTurn, _ := ws[records.TurnKey(d.cid, turnID)].(map[string]any)
		if conv == nil || st.IsConvRecordClosedOrClosing(d.cid, conv) || rawTurn == nil || strField(rawTurn, "status") != "running" {
			return nil
		}

		stamp := util.NowISO()
		origMsgCount, _ := u64Field(conv, "messageCount")
		msgCursor := origMsgCount

		// 1. Cancel all pending HITL interactions, stray pending turn/compaction/recall attempts,
		//    and running compaction/recall sidebands so IsPointReadyWithOverlayLocked returns true.
		var failSettlementChanges []storage.Change
		interaction.CancelByConversationsLocked(st, map[string]struct{}{d.cid: {}}, "cancelled", &failSettlementChanges)
		failSettlementChanges = append(failSettlementChanges, collectStopAttemptsForConvLocked(st, d.cid, "failed", stamp)...)
		failSettlementChanges = append(failSettlementChanges, collectStopSidebandsForConvLocked(st, d.cid, "failed", stamp)...)

		// 2. Transition ALL open `"running"` `call:*` records belonging to this conversation to
		//    `"failed"` atomically alongside chunked receipt pairing.
		settledRunningCalls := make(map[string]map[string]any)
		for _, key := range slices.Sorted(maps.Keys(ws)) {
			if !strings.HasPrefix(key, records.CallPrefix) {
				continue
			}
			callObj, ok := ws[key].(map[string]any)
			if !ok || callObj == nil {
				continue
			}
			if strField(callObj, "conversationId") != d.cid || strField(callObj, "status") != "running" {
				continue
			}
			cref := strings.TrimPrefix(key, records.CallPrefix)
			updCall := buildFailedRunningCallForTurnFailure(st, callObj, code, errMsg)
			settledRunningCalls[cref] = updCall
			failSettlementChanges = append(failSettlementChanges, storage.Change{
				ID:    key,
				Value: updCall,
			})
		}

		// 3. Pair all unpaired `assistant.toolCalls` using newly settled calls (or existing terminal calls).
		pairedReceipts, extraCallChanges, err := collectUnpairedReceiptsForFailureLocked(
			st,
			d.cid,
			turnID,
			requestID,
			code,
			errMsg,
			settledRunningCalls,
			&msgCursor,
			stamp,
		)
		if err != nil {
			return err
		}
		failSettlementChanges = append(failSettlementChanges, extraCallChanges...)

		errObj := map[string]any{
			"code":    code,
			"message": errMsg,
		}
		if len(details) > 0 {
			errObj["details"] = details
		}
		updTurn := cloneMap(rawTurn)
		updTurn["status"] = "failed"
		updTurn["error"] = errObj
		updTurn["finishedAt"] = stamp

		delOutcome := records.BuildTerminalDelegationOutcome(records.DelegationStatusFailed, code, errMsg, "")
		runningDelBatch := collaboration.SettleTargetRunningDelegationChanges(
			ws,
			d.cid,
			turnID,
			records.DelegationStatusFailed,
			delOutcome,
			stamp,
		)
		alreadySettledRefs := make(map[string]struct{}, len(runningDelBatch.SettledCallRefs))
		for _, ref := range runningDelBatch.SettledCallRefs {
			alreadySettledRefs[ref] = struct{}{}
		}
		ownedOpenRefs := collaboration.CollectDelegatorTurnOpenCallRefs(st.Journal, d.cid, turnID)

		rootID := d.core.RootConversationIDLocked(st)
		isEphemeral := strField(conv, "retention") == string(definitions.RetentionEphemeral) && d.cid != rootID

		if isEphemeral {
			closingSet := map[string]struct{}{d.cid: {}}
			downBatch := collaboration.SettleClosedSubtreeDelegationsChanges(ws, closingSet, alreadySettledRefs, stamp)

			closedConv := cloneMap(conv)
			closedConv["lifecycle"] = string(records.LifecycleClosed)
			closedConv["activeTurnId"] = nil
			delete(closedConv, "pauseReason")
			delete(closedConv, "pauseNote")
			closedConv["stagedEvents"] = []any{}
			closedConv["messageCount"] = origMsgCount
			closedConv["closedAt"] = stamp
			closedConv["updatedAt"] = stamp

			var phase1 []storage.Change
			phase1 = append(phase1, conversationChange(closedConv))
			d.core.MaybeResetForegroundOnCloseLocked(st, closingSet, &phase1)

			var phase2 []host.PairedReceiptGroup
			if len(pairedReceipts) > 0 {
				phase2 = append(phase2, host.PairedReceiptGroup{
					Receipts:             pairedReceipts,
					ConversationTemplate: cloneMap(closedConv),
				})
			}

			var phase3 []storage.Change
			phase3 = append(phase3, failSettlementChanges...)
			phase3 = append(phase3, turnChange(d.cid, turnID, updTurn))
			phase3 = append(phase3, runningDelBatch.Changes...)
			phase3 = append(phase3, downBatch.Changes...)
			host.AppendCloseCleanupLocked(ws, d.cid, stamp, &phase3)

			plan := host.BoundedSettlementPlan{
				Phase1CloseSeals:          phase1,
				Phase2PairedReceiptGroups: phase2,
				Phase3Settlements:         phase3,
				EmitSafePoint:             true,
				PointReason:               records.PointKindConversationTurn,
			}
			if _, err := d.core.CommitBoundedSettlementLocked(st, plan); err != nil {
				return err
			}

			removeRefs := make([]string, 0, len(runningDelBatch.SettledCallRefs)+len(downBatch.SettledCallRefs)+len(ownedOpenRefs))
			removeRefs = append(removeRefs, runningDelBatch.SettledCallRefs...)
			removeRefs = append(removeRefs, downBatch.SettledCallRefs...)
			removeRefs = append(removeRefs, ownedOpenRefs...)
			if wg != nil && len(removeRefs) > 0 {
				wg.RemoveDelegationEdges(removeRefs)
			}
			affectedDelegators = mergeStringSets(runningDelBatch.AffectedDelegators, downBatch.AffectedDelegators)
			becameClosed = true
			committed = true
			return nil
		}

		// Persistent or root conversation: materialize stagedEvents alongside paired receipts
		// and commit via BoundedSettlementPlan so large batches stay <= 512 KiB while small
		// batches land in ONE atomic commit with safe point.
		convTemplate := cloneMap(conv)
		convTemplate["messageCount"] = origMsgCount
		convTemplate["updatedAt"] = stamp

		finalConv := cloneMap(conv)
		finalConv["messageCount"] = msgCursor
		var stagedChanges []storage.Change
		collaboration.MaterializeStagedEventsIntoChanges(d.cid, finalConv, turnID, requestID, stamp, &stagedChanges)
		if len(stagedChanges) > 0 {
			pairedReceipts = append(pairedReceipts, stagedChanges...)
			msgCursor, _ = u64Field(finalConv, "messageCount")
		}
		finalConv["lifecycle"] = string(records.LifecycleIdle)
		finalConv["activeTurnId"] = nil
		delete(finalConv, "pauseReason")
		delete(finalConv, "pauseNote")
		finalConv["stagedEvents"] = []any{}
		finalConv["messageCount"] = msgCursor
		finalConv["updatedAt"] = stamp

		var phase2 []host.PairedReceiptGroup
		if len(pairedReceipts) > 0 {
			phase2 = append(phase2, host.PairedReceiptGroup{
				Receipts:             pairedReceipts,
				ConversationTemplate: convTemplate,
			})
		}

		var phase3 []storage.Change
		phase3 = append(phase3, failSettlementChanges...)
		phase3 = append(phase3, turnChange(d.cid, turnID, updTurn))
		phase3 = append(phase3, runningDelBatch.Changes...)

		plan := host.BoundedSettlementPlan{
			Phase2PairedReceiptGroups: phase2,
			Phase3Settlements:         phase3,
			FinalOnlyChanges:          []storage.Change{conversationChange(finalConv)},
			EmitSafePoint:             true,
			PointReason:               records.PointKindConversationTurn,
		}
		if _, err := d.core.CommitBoundedSettlementLocked(st, plan); err != nil {
			return err
		}

		removeRefs := make([]string, 0, len(runningDelBatch.SettledCallRefs)+len(ownedOpenRefs))
		removeRefs = append(removeRefs, runningDelBatch.SettledCallRefs...)
		removeRefs = append(removeRefs, ownedOpenRefs...)
		if wg != nil && len(removeRefs) > 0 {
			wg.RemoveDelegationEdges(removeRefs)
		}
		affectedDelegators = runningDelBatch.AffectedDelegators
		committed = true
		return nil
	})
	if err != nil {
		return err
	}

	if committed {
		d.quotaTracker.Reset()
		if becameClosed {
			d.setPhase(PhaseClosed)
			d.stopConversationBackgroundTasksUnlocked()
		} else {
			d.setPhase(PhaseIdle)
		}
		d.notifyDelegatorsUnlocked(affectedDelegators)
	}
	return nil
}

// cancelTurn atomically settles a cancelled turn without ever closing `persistent` conversations
// (while auto-closing non-root `ephemeral` conversations), preserving real `cancelled` delegation
// outcomes and committing any pending cancel BuildExtraChanges atomically in the final settlement batch.
func (d *ConversationTurnDriver) cancelTurn(turnID string, requestID string) error {
	d.mu.Lock()
	pc := d.pendingCancel
	d.mu.Unlock()

	reclaimQueued := pc.ShouldReclaimQueuedInputs()
	wg := d.host.WaitGraph()
	collabHost := d.host.BuildCollaborationHost()

	var (
		becameClosed          bool
		hasPreservedFollowUps bool
		committed             bool
	)

	err := d.core.WithStateForShutdown(func(st *host.SessionState) error {
		conv := st.GetConversation(d.cid)
		if conv == nil || st.IsConvRecordClosedOrClosing(d.cid, conv) {
			return nil
		}
		// Only attach pc.BuildExtraChanges if pc is still the active pendingCancel (never if
		// SubmitCancel already timed out on AbortForCancel and cleared d.pendingCancel).
		d.mu.Lock()
		activePC := d.pendingCancel
		var buildExtra func(conv map[string]any, commitSeq uint64) []storage.Change
		if pc != nil && activePC == pc && !pc.ExtraCommitted {
			buildExtra = pc.BuildExtraChanges
		}
		d.mu.Unlock()

		summary, extraCommitted, err := d.settleConversationForCancelLocked(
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
		committed = true

		if pc != nil {
			d.mu.Lock()
			if extraCommitted {
				pc.ExtraCommitted = true
			}
			pc.Settled = true
			pc.BecameClosed = becameClosed
			pc.HasPreservedFollowUps = hasPreservedFollowUps
			d.mu.Unlock()
		}
		return nil
	})
	if err != nil {
		return err
	}

	if committed {
		d.quotaTracker.Reset()
		if becameClosed {
			d.setPhase(PhaseClosed)
			d.stopConversationBackgroundTasksUnlocked()
		} else {
			d.setPhase(PhaseIdle)
		}
		if wg != nil {
			wg.Notify()
		}
		d.core.NotifyStateChange()
	}
	return nil
}

// settleConversationForCancelLocked settles a single conversation for `cancel` (`closePermanently=false`)
// under SessionCore.mu. When buildExtra is non-nil (e.g. carrying `directive:<cid>:<reqId>`), its
// returned changes are placed atomically inside the final commit batch of `CommitBoundedSettlementLocked`
// (`FinalDirectiveReceipt` / `FinalOnlyChanges`) so the idempotency receipt and safe point commit atomically.
func (d *ConversationTurnDriver) settleConversationForCancelLocked(
	st *host.SessionState,
	wg *collaboration.DependencyWaitGraph,
	collabHost *collaboration.CollaborationHost,
	reclaimQueued bool,
	buildExtra func(conv map[string]any, commitSeq uint64) []storage.Change,
	stamp string,
) (collaboration.StopSettleSummary, bool, error) {
	if stamp == "" {
		stamp = util.NowISO()
	}
	if buildExtra == nil {
		summary, err := collaboration.SettleConversationForStopLocked(
			d.core,
			st,
			wg,
			collabHost,
			d.cid,
			false,
			reclaimQueued,
			stamp,
		)
		return summary, false, err
	}

	ws := st.Journal.WorkingSet()
	conv := st.GetConversation(d.cid)
	if conv == nil {
		return collaboration.StopSettleSummary{ConversationID: d.cid}, false, nil
	}

	rootID := d.core.RootConversationIDLocked(st)
	retention := cmp.Or(strField(conv, "retention"), string(definitions.RetentionPersistent))
	prevLifecycle := records.ConversationLifecycle(strField(conv, "lifecycle"))
	becomesClosed := retention == string(definitions.RetentionEphemeral) && d.cid != rootID

	reason := "cancelled"
	if becomesClosed {
		reason = "conversation-closed"
	}

	var (
		phase3Changes         []storage.Change
		settledDelegationRefs []string
		outboundOpenRefs      []string
		cancelledInteractions int
		hasBusinessSettlement bool
		hasPreservedFollowUps bool
	)
	alreadySettledRefs := make(map[string]struct{})

	// 1. Pending HITL interactions.
	cancelledHitl := interaction.CancelByConversationsLocked(st, map[string]struct{}{d.cid: {}}, reason, &phase3Changes)
	if len(cancelledHitl) > 0 {
		cancelledInteractions = len(cancelledHitl)
		hasBusinessSettlement = true
	}

	// 2. Orphan pending `attempt:*` ONLY for purpose ∈ {"turn", "compaction", "recall"}.
	if attChanges := collectStopAttemptsForConvLocked(st, d.cid, "cancelled", stamp); len(attChanges) > 0 {
		phase3Changes = append(phase3Changes, attChanges...)
		hasBusinessSettlement = true
	}

	// 3. Orphan running `sideband:*` ONLY for purpose ∈ {"compaction", "recall"}.
	if sbChanges := collectStopSidebandsForConvLocked(st, d.cid, "cancelled", stamp); len(sbChanges) > 0 {
		phase3Changes = append(phase3Changes, sbChanges...)
		hasBusinessSettlement = true
	}

	// 4. Queued `pending-directive:*` tombstones + settlement of queued delegations they carried.
	effectiveReclaim := becomesClosed || reclaimQueued
	queuedDirectives := collaboration.LoadQueuedPendingDirectives(ws, d.cid)
	if len(queuedDirectives) > 0 {
		var reclaimedDirectives []map[string]any
		for _, pd := range queuedDirectives {
			if !effectiveReclaim && strField(pd, "control") == "followUp" {
				hasPreservedFollowUps = true
				continue
			}
			reclaimedDirectives = append(reclaimedDirectives, pd)
			reqID := strField(pd, "requestId")
			tombstone := collaboration.CompactCancelledPendingDirectiveMap(pd, stamp, reason)
			phase3Changes = append(phase3Changes, storage.Change{
				ID:    records.PendingDirectiveKey(d.cid, reqID),
				Value: tombstone,
			})
		}
		if len(reclaimedDirectives) > 0 {
			hasBusinessSettlement = true
			reclaimedDels := collaboration.SettleReclaimedDelegationDirectivesChanges(ws, reclaimedDirectives, alreadySettledRefs, stamp)
			if len(reclaimedDels.Changes) > 0 {
				phase3Changes = append(phase3Changes, reclaimedDels.Changes...)
				for _, ref := range reclaimedDels.SettledCallRefs {
					alreadySettledRefs[ref] = struct{}{}
					settledDelegationRefs = append(settledDelegationRefs, ref)
				}
			}
		}
	}

	// 5. Queued `inbox:*` compact tombstones when closing or reclaiming queued inputs.
	if effectiveReclaim {
		if inboxCancels := collaboration.CancelQueuedInboxChanges(ws, d.cid, stamp); len(inboxCancels) > 0 {
			phase3Changes = append(phase3Changes, inboxCancels...)
			hasBusinessSettlement = true
		}
	}

	// 6. Outbound open delegation refs owned by cid's active turn.
	activeTurnID := strField(conv, "activeTurnId")
	if activeTurnID != "" {
		outboundOpenRefs = collaboration.CollectDelegatorTurnOpenCallRefs(st.Journal, d.cid, activeTurnID)
	}

	// 7. Running `conv:<cid>:turn:*` cancellation + target running delegation settlement.
	settledTurnIDs := make(map[string]struct{})
	cancelRunningTurn := func(turnObj map[string]any) {
		tid := strField(turnObj, "turnId")
		if tid == "" {
			return
		}
		if _, dup := settledTurnIDs[tid]; dup {
			return
		}
		settledTurnIDs[tid] = struct{}{}
		updTurn := cloneMap(turnObj)
		updTurn["status"] = "cancelled"
		updTurn["error"] = map[string]any{"code": "cancelled"}
		updTurn["finishedAt"] = stamp
		phase3Changes = append(phase3Changes, storage.Change{
			ID:    records.TurnKey(d.cid, tid),
			Value: updTurn,
		})
		hasBusinessSettlement = true

		delBatch := collaboration.SettleTargetRunningDelegationChanges(
			ws,
			d.cid,
			tid,
			records.DelegationStatusCancelled,
			records.BuildTerminalDelegationOutcome(records.DelegationStatusCancelled, "cancelled", "", ""),
			stamp,
		)
		for _, ch := range delBatch.Changes {
			ref := strings.TrimPrefix(ch.ID, records.DelegationPrefix)
			if _, skip := alreadySettledRefs[ref]; skip {
				continue
			}
			alreadySettledRefs[ref] = struct{}{}
			phase3Changes = append(phase3Changes, ch)
			settledDelegationRefs = append(settledDelegationRefs, ref)
		}
	}
	if activeTurnID != "" {
		if rawTurn, ok := ws[records.TurnKey(d.cid, activeTurnID)].(map[string]any); ok && rawTurn != nil &&
			strField(rawTurn, "status") == "running" {
			cancelRunningTurn(rawTurn)
		}
	}
	for _, key := range slices.Sorted(maps.Keys(ws)) {
		tCID, _, ok := records.ParseTurnKey(key)
		if !ok || tCID != d.cid {
			continue
		}
		if rawTurn, ok := ws[key].(map[string]any); ok && rawTurn != nil &&
			strField(rawTurn, "status") == "running" {
			cancelRunningTurn(rawTurn)
		}
	}

	// 8. Unpaired `assistant.toolCalls` + running `call:*` settlement with paired receipts.
	origMsgCount, _ := u64Field(conv, "messageCount")
	msgCursor := origMsgCount

	pairedReceipts, callChanges, hadCalls, err := collectCancelCallsAndReceiptsLocked(st, d.cid, becomesClosed, &msgCursor, stamp)
	if err != nil {
		return collaboration.StopSettleSummary{}, false, err
	}
	if hadCalls {
		hasBusinessSettlement = true
	}
	phase3Changes = append(phase3Changes, callChanges...)

	// 9. Build initial close/stop conversation template and final conversation record.
	stagedLen := 0
	if staged, ok := conv["stagedEvents"].([]any); ok {
		stagedLen = len(staged)
	}
	if stagedLen > 0 {
		hasBusinessSettlement = true
	}

	initialSeal := cloneMap(conv)
	delete(initialSeal, "pauseReason")
	delete(initialSeal, "pauseNote")
	initialSeal["activeTurnId"] = nil
	initialSeal["updatedAt"] = stamp
	if becomesClosed {
		initialSeal["lifecycle"] = string(records.LifecycleClosed)
		initialSeal["stagedEvents"] = []any{}
		if strField(initialSeal, "closedAt") == "" {
			initialSeal["closedAt"] = stamp
		}
	} else {
		initialSeal["lifecycle"] = string(records.LifecycleIdle)
	}

	finalConv := cloneMap(initialSeal)
	finalConv["messageCount"] = msgCursor
	if !becomesClosed && stagedLen > 0 {
		var stagedMsgChanges []storage.Change
		if materialized := collaboration.MaterializeStagedEventsIntoChanges(d.cid, finalConv, activeTurnID, "", stamp, &stagedMsgChanges); materialized > 0 {
			pairedReceipts = append(pairedReceipts, stagedMsgChanges...)
			msgCursor, _ = u64Field(finalConv, "messageCount")
		}
	}

	isNewlyClosed := becomesClosed && prevLifecycle != records.LifecycleClosed
	needsCleanup := prevLifecycle == records.LifecycleActive ||
		prevLifecycle == records.LifecyclePaused ||
		activeTurnID != "" ||
		strField(conv, "pauseReason") != "" ||
		strField(conv, "pauseNote") != "" ||
		stagedLen > 0 ||
		msgCursor != origMsgCount
	if isNewlyClosed {
		hasBusinessSettlement = true
	}

	var plan host.BoundedSettlementPlan
	if becomesClosed {
		closingSet := map[string]struct{}{d.cid: {}}
		downBatch := collaboration.SettleClosedSubtreeDelegationsChanges(ws, closingSet, alreadySettledRefs, stamp)
		if len(downBatch.Changes) > 0 {
			phase3Changes = append(phase3Changes, downBatch.Changes...)
			settledDelegationRefs = append(settledDelegationRefs, downBatch.SettledCallRefs...)
			hasBusinessSettlement = true
		}
		if isNewlyClosed || needsCleanup {
			plan.Phase1CloseSeals = append(plan.Phase1CloseSeals, storage.Change{
				ID:    records.ConversationKey(d.cid),
				Value: initialSeal,
			})
		}
		d.core.MaybeResetForegroundOnCloseLocked(st, closingSet, &plan.Phase1CloseSeals)
	}

	if len(pairedReceipts) > 0 {
		plan.Phase2PairedReceiptGroups = append(plan.Phase2PairedReceiptGroups, host.PairedReceiptGroup{
			Receipts:             pairedReceipts,
			ConversationTemplate: cloneMap(initialSeal),
		})
	}
	plan.Phase3Settlements = append(plan.Phase3Settlements, phase3Changes...)
	if isNewlyClosed || needsCleanup {
		plan.Phase3Settlements = append(plan.Phase3Settlements, storage.Change{
			ID:    records.ConversationKey(d.cid),
			Value: finalConv,
		})
	}
	plan.EmitSafePoint = hasBusinessSettlement

	// Attach BuildExtraChanges (including `directive:<cid>:<reqId>` idempotency receipt) strictly
	// onto the FINAL batch so idempotency receipt and safe point commit atomically.
	convForExtra := conv
	if isNewlyClosed || needsCleanup {
		convForExtra = finalConv
	}
	extras := buildExtra(cloneMap(convForExtra), st.Journal.Seq()+1)
	extraCommitted := false
	for _, ch := range extras {
		if plan.FinalDirectiveReceipt == nil && strings.HasPrefix(ch.ID, records.DirectivePrefix) {
			cp := ch
			plan.FinalDirectiveReceipt = &cp
		} else {
			plan.FinalOnlyChanges = append(plan.FinalOnlyChanges, ch)
		}
	}

	if !plan.IsEmpty() {
		if _, err := d.core.CommitBoundedSettlementLocked(st, plan); err != nil {
			return collaboration.StopSettleSummary{}, false, err
		}
		if len(extras) > 0 {
			extraCommitted = true
		}
	}

	if collabHost != nil {
		if effectiveReclaim {
			if collabHost.ClearDriverQueuesLocked != nil {
				collabHost.ClearDriverQueuesLocked(d.cid)
			}
		} else if collabHost.ClearDriverSteerQueuesLocked != nil {
			collabHost.ClearDriverSteerQueuesLocked(d.cid)
		}
	}

	removeRefs := make([]string, 0, len(settledDelegationRefs)+len(outboundOpenRefs))
	removeRefs = append(removeRefs, settledDelegationRefs...)
	removeRefs = append(removeRefs, outboundOpenRefs...)
	if wg != nil && len(removeRefs) > 0 {
		wg.RemoveDelegationEdges(removeRefs)
	}

	return collaboration.StopSettleSummary{
		ConversationID:        d.cid,
		Closed:                becomesClosed,
		CancelledInteractions: cancelledInteractions,
		SettledDelegationRefs: settledDelegationRefs,
		OutboundOpenRefs:      outboundOpenRefs,
		HasBusinessSettlement: hasBusinessSettlement,
		HasPreservedFollowUps: hasPreservedFollowUps,
	}, extraCommitted, nil
}

// ==================== Settle / Failure / Cancel Helpers ====================

var stopAttemptPurposes = map[string]struct{}{
	"turn":       {},
	"compaction": {},
	"recall":     {},
}

var stopSidebandPurposes = map[string]struct{}{
	"compaction": {},
	"recall":     {},
}

func collectStopAttemptsForConvLocked(st *host.SessionState, cid, terminalStatus, stamp string) []storage.Change {
	ws := st.Journal.WorkingSet()
	var changes []storage.Change
	for _, key := range slices.Sorted(maps.Keys(ws)) {
		if !strings.HasPrefix(key, records.AttemptPrefix) {
			continue
		}
		att, ok := ws[key].(map[string]any)
		if !ok || att == nil || strField(att, "status") != "pending" {
			continue
		}
		attCID := strField(att, "conversationId")
		attPurpose := strField(att, "purpose")
		if reqRef := strField(att, "requestRef"); reqRef != "" && (attCID == "" || attPurpose == "") {
			if rawReq, err := st.Journal.GetRecord(records.RequestKey(reqRef)); err == nil {
				if reqObj, ok := rawReq.(map[string]any); ok && reqObj != nil {
					attCID = cmp.Or(attCID, strField(reqObj, "conversationId"))
					attPurpose = cmp.Or(attPurpose, strField(reqObj, "purpose"))
				}
			}
		}
		if attCID != cid {
			continue
		}
		if _, allowed := stopAttemptPurposes[attPurpose]; !allowed {
			continue
		}
		upd := cloneMap(att)
		upd["status"] = terminalStatus
		upd["finishedAt"] = stamp
		changes = append(changes, storage.Change{ID: key, Value: upd})
	}
	return changes
}

func collectStopSidebandsForConvLocked(st *host.SessionState, cid, terminalStatus, stamp string) []storage.Change {
	ws := st.Journal.WorkingSet()
	var changes []storage.Change
	for _, key := range slices.Sorted(maps.Keys(ws)) {
		if !strings.HasPrefix(key, records.SidebandPrefix) {
			continue
		}
		run, ok := ws[key].(map[string]any)
		if !ok || run == nil || strField(run, "status") != "running" {
			continue
		}
		if strField(run, "conversationId") != cid {
			continue
		}
		purpose := strField(run, "purpose")
		if purpose == "" {
			if reqRef := strField(run, "requestRef"); reqRef != "" {
				if rawReq, err := st.Journal.GetRecord(records.RequestKey(reqRef)); err == nil {
					if reqObj, ok := rawReq.(map[string]any); ok && reqObj != nil {
						purpose = strField(reqObj, "purpose")
					}
				}
			}
		}
		purpose = cmp.Or(purpose, strField(run, "kind"))
		if _, allowed := stopSidebandPurposes[purpose]; !allowed {
			continue
		}
		upd := cloneMap(run)
		upd["status"] = terminalStatus
		upd["finishedAt"] = stamp
		changes = append(changes, storage.Change{ID: key, Value: upd})
	}
	return changes
}

func buildFailedRunningCallForTurnFailure(st *host.SessionState, callObj map[string]any, code, errMsg string) map[string]any {
	name := strField(callObj, "name")
	dispatchStarted, _ := callObj["dispatchStarted"].(bool)
	var def *definitions.ToolDefinition
	if st != nil && st.Surface != nil {
		def = st.Surface.RegisteredTools[name]
		if def == nil {
			def = st.Surface.CoreTools[name]
		}
	}
	isUncertain := dispatchStarted && (def == nil || (!def.Idempotent && def.System == ""))
	callCode := cmp.Or(code, "internal-error")
	callMsg := cmp.Or(errMsg, fmt.Sprintf(`Tool %q failed because turn failed.`, name))
	if isUncertain {
		callMsg = fmt.Sprintf(`Tool %q aborted after dispatch started (%s); external effect is uncertain.`, name, callCode)
	}
	bounded := tools.BoundedErrorReceiptAndRecord(callCode, callMsg, nil, 0)
	errRec := cloneMap(bounded.Error)
	if isUncertain {
		errRec["effectUncertain"] = true
	}

	upd := cloneMap(callObj)
	upd["status"] = "failed"
	upd["receiptContent"] = bounded.Content
	upd["receiptIsError"] = true
	upd["error"] = errRec
	if isUncertain {
		upd["effectUncertain"] = true
	}
	if sched, ok := upd["schedule"].(map[string]any); ok && sched != nil && strField(sched, "ack") != "" {
		sched["delivered"] = true
	}
	return upd
}

func collectUnpairedReceiptsForFailureLocked(
	st *host.SessionState,
	cid string,
	turnID string,
	requestID string,
	code string,
	errMsg string,
	settledRunningCalls map[string]map[string]any,
	msgCursor *uint64,
	stamp string,
) ([]storage.Change, []storage.Change, error) {
	unpaired := st.Journal.UnpairedAssistantMsgIndices(cid)
	if len(unpaired) == 0 {
		return nil, nil, nil
	}
	pairedRefs := make(map[string]struct{})
	for _, slot := range st.Journal.ActiveConversationMessagesMeta(cid) {
		if slot.Meta.Role == "tool" {
			if ref := cmp.Or(slot.Meta.CallRef, slot.Meta.CallID); ref != "" {
				pairedRefs[ref] = struct{}{}
			}
		}
	}

	var receipts []storage.Change
	var extraCallChanges []storage.Change
	for _, pair := range unpaired {
		msg, err := st.Journal.ReadMessageAtSeq(cid, pair[0], pair[1])
		if err != nil {
			return nil, nil, err
		}
		if msg == nil || msg["role"] != "assistant" {
			continue
		}
		tcs, ok := msg["toolCalls"].([]any)
		if !ok {
			continue
		}
		msgTurnID := strField(msg, "turnId")
		msgReqID := strField(msg, "requestId")
		for _, rawTC := range tcs {
			tc, ok := rawTC.(map[string]any)
			if !ok || tc == nil {
				continue
			}
			callRef := cmp.Or(strField(tc, "callRef"), strField(tc, "id"))
			callID := cmp.Or(strField(tc, "id"), callRef)
			name := strField(tc, "name")
			if callRef == "" {
				continue
			}
			if _, already := pairedRefs[callRef]; already {
				continue
			}
			pairedRefs[callRef] = struct{}{}

			callObj := settledRunningCalls[callRef]
			fromSettled := callObj != nil
			if callObj == nil {
				if raw, err := st.Journal.GetRecord(records.CallKey(callRef)); err != nil {
					return nil, nil, err
				} else if obj, ok := raw.(map[string]any); ok {
					callObj = obj
				}
			}

			var receiptContent string
			var isErr bool
			var parts any
			if callObj != nil && strField(callObj, "status") != "running" {
				receiptContent = strField(callObj, "receiptContent")
				if receiptContent == "" {
					bounded := tools.BoundedErrorReceiptAndRecord(cmp.Or(code, "internal-error"), cmp.Or(errMsg, "Turn failed."), nil, 0)
					receiptContent = bounded.Content
				}
				if b, ok := callObj["receiptIsError"].(bool); ok {
					isErr = b
				} else {
					stStr := strField(callObj, "status")
					isErr = stStr == "failed" || stStr == "not-executed"
				}
				if !isErr {
					if rp, exists := callObj["receiptParts"]; exists && rp != nil {
						parts = util.DeepCloneJSON(rp)
					}
				}
				if !fromSettled {
					if sched, ok := callObj["schedule"].(map[string]any); ok && sched != nil {
						ack := strField(sched, "ack")
						delivered, _ := sched["delivered"].(bool)
						if (ack == "running" || ack == "queued") && !delivered {
							updCall := cloneMap(callObj)
							if us, ok := updCall["schedule"].(map[string]any); ok {
								us["delivered"] = true
							}
							extraCallChanges = append(extraCallChanges, tools.CallChange(updCall))
						}
					}
				}
			} else {
				bounded := tools.BoundedErrorReceiptAndRecord(cmp.Or(code, "internal-error"), cmp.Or(errMsg, fmt.Sprintf(`Tool %q failed because turn failed.`, name)), nil, 0)
				receiptContent = bounded.Content
				isErr = true
			}

			mrec := map[string]any{
				"index":     *msgCursor,
				"role":      "tool",
				"content":   receiptContent,
				"callRef":   callRef,
				"callId":    callID,
				"name":      name,
				"isError":   isErr,
				"turnId":    cmp.Or(msgTurnID, turnID),
				"requestId": cmp.Or(msgReqID, requestID),
				"createdAt": stamp,
			}
			if parts != nil {
				mrec["parts"] = parts
			}
			receipts = append(receipts, storage.Change{
				ID:    records.MessageKey(cid, *msgCursor),
				Value: mrec,
			})
			*msgCursor++
		}
	}
	return receipts, extraCallChanges, nil
}

func collectCancelCallsAndReceiptsLocked(
	st *host.SessionState,
	cid string,
	becomesClosed bool,
	msgCursor *uint64,
	stamp string,
) ([]storage.Change, []storage.Change, bool, error) {
	ws := st.Journal.WorkingSet()
	pairedRefs := make(map[string]struct{})
	for _, slot := range st.Journal.ActiveConversationMessagesMeta(cid) {
		if slot.Meta.Role == "tool" {
			if ref := cmp.Or(slot.Meta.CallRef, slot.Meta.CallID); ref != "" {
				pairedRefs[ref] = struct{}{}
			}
		}
	}

	type unpairedDecl struct {
		callRef   string
		callID    string
		name      string
		turnID    string
		requestID string
	}
	var unpairedDecls []unpairedDecl
	callIDByRef := make(map[string]string)

	for _, pair := range st.Journal.UnpairedAssistantMsgIndices(cid) {
		msg, err := st.Journal.ReadMessageAtSeq(cid, pair[0], pair[1])
		if err != nil {
			return nil, nil, false, err
		}
		if msg == nil {
			continue
		}
		msgTurnID := strField(msg, "turnId")
		msgReqID := strField(msg, "requestId")
		if tcs, ok := msg["toolCalls"].([]any); ok {
			for _, rawTC := range tcs {
				tc, ok := rawTC.(map[string]any)
				if !ok || tc == nil {
					continue
				}
				cref := cmp.Or(strField(tc, "callRef"), strField(tc, "id"))
				cidVal := cmp.Or(strField(tc, "id"), cref)
				name := strField(tc, "name")
				if cref == "" {
					continue
				}
				callIDByRef[cref] = cidVal
				if _, paired := pairedRefs[cref]; !paired {
					unpairedDecls = append(unpairedDecls, unpairedDecl{
						callRef:   cref,
						callID:    cidVal,
						name:      name,
						turnID:    msgTurnID,
						requestID: msgReqID,
					})
				}
			}
		}
	}

	settleRunningCall := func(call map[string]any) (updCall map[string]any, receipt string) {
		name := strField(call, "name")
		dispatchStarted, _ := call["dispatchStarted"].(bool)
		var def *definitions.ToolDefinition
		if st.Surface != nil {
			def = st.Surface.RegisteredTools[name]
			if def == nil {
				def = st.Surface.CoreTools[name]
			}
		}
		notStarted := !dispatchStarted
		isUncertain := !notStarted && (def == nil || (!def.Idempotent && def.System == ""))
		code := "cancelled"
		status := "failed"
		if notStarted {
			status = "not-executed"
		}
		var msg string
		if isUncertain {
			code = "result-unknown"
			if becomesClosed {
				msg = fmt.Sprintf(`Tool %q cancelled because conversation closed after dispatch started; external effect is uncertain.`, name)
			} else {
				msg = fmt.Sprintf(`Tool %q cancelled after dispatch started; external effect is uncertain.`, name)
			}
		} else if becomesClosed {
			msg = fmt.Sprintf(`Tool %q cancelled because conversation closed.`, name)
		} else {
			msg = fmt.Sprintf(`Tool %q cancelled.`, name)
		}
		bounded := tools.BoundedErrorReceiptAndRecord(code, msg, nil, 0)
		receipt = bounded.Content
		errObj := cloneMap(bounded.Error)
		if isUncertain {
			errObj["effectUncertain"] = true
		}

		updCall = cloneMap(call)
		updCall["status"] = status
		updCall["receiptContent"] = receipt
		updCall["receiptIsError"] = true
		if isUncertain {
			updCall["effectUncertain"] = true
		}
		updCall["error"] = errObj
		if sched, ok := updCall["schedule"].(map[string]any); ok && sched != nil && strField(sched, "ack") != "" {
			sched["delivered"] = true
		}
		return updCall, receipt
	}

	buildReceiptMsg := func(idx uint64, callRef, callID, name, content string, parts any, isErr bool, turnID, reqID string) map[string]any {
		m := map[string]any{
			"index":     idx,
			"role":      "tool",
			"content":   content,
			"callRef":   callRef,
			"callId":    callID,
			"name":      name,
			"isError":   isErr,
			"createdAt": stamp,
		}
		if parts != nil {
			m["parts"] = parts
		}
		if turnID != "" {
			m["turnId"] = turnID
		}
		if reqID != "" {
			m["requestId"] = reqID
		}
		return m
	}

	var pairedReceipts []storage.Change
	var callChanges []storage.Change
	hadBusiness := false
	processedCallRefs := make(map[string]struct{}, len(unpairedDecls))

	for _, decl := range unpairedDecls {
		processedCallRefs[decl.callRef] = struct{}{}
		rawCall, _ := ws[records.CallKey(decl.callRef)].(map[string]any)
		if rawCall == nil {
			if loaded, err := st.Journal.GetRecord(records.CallKey(decl.callRef)); err == nil {
				rawCall, _ = loaded.(map[string]any)
			}
		}

		if rawCall == nil {
			cancelMsg := fmt.Sprintf(`Tool %q cancelled.`, decl.name)
			if becomesClosed {
				cancelMsg = fmt.Sprintf(`Tool %q cancelled because conversation closed.`, decl.name)
			}
			receipt := tools.BoundedErrorReceiptAndRecord("cancelled", cancelMsg, nil, 0).Content
			pairedReceipts = append(pairedReceipts, storage.Change{
				ID:    records.MessageKey(cid, *msgCursor),
				Value: buildReceiptMsg(*msgCursor, decl.callRef, decl.callID, decl.name, receipt, nil, true, decl.turnID, decl.requestID),
			})
			*msgCursor++
			pairedRefs[decl.callRef] = struct{}{}
			hadBusiness = true
			continue
		}

		if strField(rawCall, "status") == "running" {
			updCall, receipt := settleRunningCall(rawCall)
			callChanges = append(callChanges, storage.Change{
				ID:    records.CallKey(decl.callRef),
				Value: updCall,
			})
			pairedReceipts = append(pairedReceipts, storage.Change{
				ID: records.MessageKey(cid, *msgCursor),
				Value: buildReceiptMsg(
					*msgCursor, decl.callRef, decl.callID, cmp.Or(strField(rawCall, "name"), decl.name),
					receipt, nil, true,
					cmp.Or(strField(rawCall, "turnId"), decl.turnID),
					cmp.Or(strField(rawCall, "requestId"), decl.requestID),
				),
			})
			*msgCursor++
			pairedRefs[decl.callRef] = struct{}{}
			hadBusiness = true
			continue
		}

		receipt := strField(rawCall, "receiptContent")
		if receipt == "" {
			cancelMsg := fmt.Sprintf(`Tool %q cancelled.`, cmp.Or(strField(rawCall, "name"), decl.name))
			if becomesClosed {
				cancelMsg = fmt.Sprintf(`Tool %q cancelled because conversation closed.`, cmp.Or(strField(rawCall, "name"), decl.name))
			}
			receipt = tools.BoundedErrorReceiptAndRecord("cancelled", cancelMsg, nil, 0).Content
		}
		isErr := strField(rawCall, "status") != "succeeded"
		if b, ok := rawCall["receiptIsError"].(bool); ok {
			isErr = b
		}
		var parts any
		if !isErr {
			if rp, exists := rawCall["receiptParts"]; exists && rp != nil {
				parts = util.DeepCloneJSON(rp)
			}
		}
		if sched, ok := rawCall["schedule"].(map[string]any); ok && sched != nil && strField(sched, "ack") != "" {
			if deliv, _ := sched["delivered"].(bool); !deliv {
				updCall := cloneMap(rawCall)
				if us, ok := updCall["schedule"].(map[string]any); ok {
					us["delivered"] = true
				}
				callChanges = append(callChanges, storage.Change{
					ID:    records.CallKey(decl.callRef),
					Value: updCall,
				})
			}
		}
		pairedReceipts = append(pairedReceipts, storage.Change{
			ID: records.MessageKey(cid, *msgCursor),
			Value: buildReceiptMsg(
				*msgCursor, decl.callRef, decl.callID, cmp.Or(strField(rawCall, "name"), decl.name),
				receipt, parts, isErr,
				cmp.Or(strField(rawCall, "turnId"), decl.turnID),
				cmp.Or(strField(rawCall, "requestId"), decl.requestID),
			),
		})
		*msgCursor++
		pairedRefs[decl.callRef] = struct{}{}
		hadBusiness = true
	}

	// Stray running `call:*` records belonging to cid not listed in unpairedDecls.
	for _, key := range slices.Sorted(maps.Keys(ws)) {
		if !strings.HasPrefix(key, records.CallPrefix) {
			continue
		}
		cref := strings.TrimPrefix(key, records.CallPrefix)
		if _, done := processedCallRefs[cref]; done {
			continue
		}
		callObj, ok := ws[key].(map[string]any)
		if !ok || callObj == nil {
			continue
		}
		if strField(callObj, "conversationId") != cid || strField(callObj, "status") != "running" {
			continue
		}
		updCall, receipt := settleRunningCall(callObj)
		callChanges = append(callChanges, storage.Change{
			ID:    key,
			Value: updCall,
		})
		if _, paired := pairedRefs[cref]; !paired {
			cidVal := cmp.Or(callIDByRef[cref], strField(callObj, "callId"), cref)
			if sched, ok := callObj["schedule"].(map[string]any); ok && sched != nil {
				cidVal = cmp.Or(callIDByRef[cref], strField(callObj, "callId"), strField(sched, "callId"), cref)
			}
			pairedReceipts = append(pairedReceipts, storage.Change{
				ID: records.MessageKey(cid, *msgCursor),
				Value: buildReceiptMsg(
					*msgCursor, cref, cidVal, strField(callObj, "name"),
					receipt, nil, true, strField(callObj, "turnId"), strField(callObj, "requestId"),
				),
			})
			*msgCursor++
			pairedRefs[cref] = struct{}{}
		}
		hadBusiness = true
	}

	return pairedReceipts, callChanges, hadBusiness, nil
}

func (d *ConversationTurnDriver) shouldPreemptCompletionGate(ctx context.Context) bool {
	if ctx.Err() != nil {
		return true
	}
	return d.hasExternalBoundary()
}

func (d *ConversationTurnDriver) effectiveTurnDurationMS() *uint64 {
	var durMS *uint64
	_ = d.core.WithState(context.Background(), func(st *host.SessionState) error {
		conv := st.GetConversation(d.cid)
		if conv == nil {
			return nil
		}
		prof, _ := d.core.GetProfileLocked(st, strField(conv, "profileKey"))
		durMS = ResolveTurnDurationMS(mapField(conv, "activeBinding"), st.EffectiveLimits(prof))
		return nil
	})
	return durMS
}

func (d *ConversationTurnDriver) isTurnDurationExceeded() bool {
	rem, bounded := d.quotaTracker.RemainingDuration(d.effectiveTurnDurationMS())
	return bounded && rem <= 0
}

func (d *ConversationTurnDriver) turnDurationTimer() <-chan time.Time {
	rem, ok := d.quotaTracker.RemainingDuration(d.effectiveTurnDurationMS())
	if !ok {
		return nil
	}
	if rem <= 0 {
		ch := make(chan time.Time, 1)
		ch <- util.CurrentClock().Now()
		return ch
	}
	return util.CurrentClock().After(rem)
}

func (d *ConversationTurnDriver) notifyDelegatorsUnlocked(delegators map[string]struct{}) {
	if wg := d.host.WaitGraph(); wg != nil {
		wg.Notify()
	}
	d.core.NotifyStateChange()
	for _, delegatorID := range slices.Sorted(maps.Keys(delegators)) {
		if delegatorID == "" || delegatorID == d.cid {
			continue
		}
		if drv := d.host.DriverIfExists(delegatorID); drv != nil {
			drv.NotifyBoundary()
		}
	}
}

func (d *ConversationTurnDriver) stopConversationBackgroundTasksUnlocked() {
	st, unlock := d.core.LockStateRaw()
	bg := st.Background
	unlock()
	if bg != nil {
		_ = bg.StopConversations(context.Background(), []string{d.cid})
	}
}

func resolveEffectiveSettlePolicy(
	conv map[string]any,
	profile *definitions.ProfileDefinition,
) (effectivePreset string, fn definitions.SettlePolicyFn, maxBounces int) {
	maxBounces = definitions.DefaultMaxSettleBounces
	if profile == nil {
		return "", nil, maxBounces
	}
	if profile.Completion.MaxSettleBounces != nil {
		maxBounces = *profile.Completion.MaxSettleBounces
	}
	if ab := mapField(conv, "activeBinding"); ab != nil {
		if rawPreset, hasPreset := ab["settlePreset"]; hasPreset {
			if rawPreset == nil {
				// Explicit `settlePreset: nil` disables profile default `OnBeforeSettle`.
				return "", nil, maxBounces
			}
			if p, ok := rawPreset.(string); ok && p != "" {
				if presetFn, ok := profile.Completion.SettlePresets[p]; ok && presetFn != nil {
					return p, presetFn, maxBounces
				}
			}
		}
	}
	if profile.Completion.OnBeforeSettle != nil {
		return "", profile.Completion.OnBeforeSettle, maxBounces
	}
	return "", nil, maxBounces
}

func buildAssistantCandidateMsg(
	index uint64,
	cand turnSettleCandidate,
	turnID string,
	requestID string,
	stamp string,
) map[string]any {
	msg := map[string]any{
		"index":       index,
		"role":        "assistant",
		"content":     cand.Text,
		"model":       cand.Model,
		"responseRef": cand.ResponseRef,
		"turnId":      turnID,
		"requestId":   requestID,
		"createdAt":   stamp,
	}
	if cand.ModelBindingHash != "" {
		msg["modelBindingHash"] = cand.ModelBindingHash
	}
	if len(cand.Blocks) > 0 {
		blocks := make([]any, len(cand.Blocks))
		for i, b := range cand.Blocks {
			blocks[i] = cloneMap(b)
		}
		msg["blocks"] = blocks
	}
	return msg
}

func buildStrictModeNudgeEvent(stamp string) map[string]any {
	return map[string]any{
		"role":      "event",
		"event":     records.EventStrictModeNudge,
		"content":   fmt.Sprintf("Strict completion mode is active. You MUST finish this turn by calling %q with a valid structured output matching the required schema rather than replying with plain text.", tools.SubmitTurnOutputToolName),
		"meta":      map[string]any{"toolName": tools.SubmitTurnOutputToolName},
		"createdAt": stamp,
	}
}

func buildTaskBoardSettleReminderEvent(rem *taskboard.SettleReminder, stamp string) map[string]any {
	ids := make([]any, len(rem.InProgressIDs))
	for i, id := range rem.InProgressIDs {
		ids[i] = id
	}
	return map[string]any{
		"role":    "event",
		"event":   records.EventTaskBoardSettleReminder,
		"content": rem.Message,
		"meta": map[string]any{
			"rev":           rem.Rev,
			"inProgressIds": ids,
		},
		"createdAt": stamp,
	}
}

type completionSettleFeedbackPayload struct {
	Action      string `json:"action"`
	Feedback    string `json:"feedback"`
	BounceCount int    `json:"bounceCount"`
	MaxBounces  int    `json:"maxBounces"`
	Preset      string `json:"preset,omitempty"`
}

func buildCompletionSettleFeedbackEvent(
	feedback string,
	bounceCount int,
	maxBounces int,
	source string,
	preset string,
	stamp string,
) map[string]any {
	meta := map[string]any{
		"bounceCount": bounceCount,
		"maxBounces":  maxBounces,
	}
	if source != "" {
		meta["source"] = source
	}
	if preset != "" {
		meta["preset"] = preset
	}
	payload := completionSettleFeedbackPayload{
		Action:      "continue",
		Feedback:    feedback,
		BounceCount: bounceCount,
		MaxBounces:  maxBounces,
		Preset:      preset,
	}
	content := feedback
	if raw, err := util.MarshalNoEscape(payload); err == nil {
		content = string(raw)
	}
	return map[string]any{
		"role":      "event",
		"event":     records.EventCompletionSettleFeedback,
		"content":   content,
		"meta":      meta,
		"createdAt": stamp,
	}
}

func mergeStringSets(a, b map[string]struct{}) map[string]struct{} {
	out := make(map[string]struct{}, len(a)+len(b))
	for k := range a {
		out[k] = struct{}{}
	}
	for k := range b {
		out[k] = struct{}{}
	}
	return out
}
