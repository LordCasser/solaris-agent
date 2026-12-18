package execution

import (
	"context"
	stderrors "errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/LordCasser/solaris-agent/go/v2/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/collaboration"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/host"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/scheduler"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/tools"
	"github.com/LordCasser/solaris-agent/go/v2/internal/surface"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

// ConversationTurnDriver executes the complete 11-phase ReActLoop for a single conversation
// (`Idle -> BoundaryCommit -> BlockingCompact -> Sampling -> BatchAdmit -> Coalescing ->
// SuspendedWait -> PairReceipts -> CompletionGate -> Paused / Closed / Idle`).
//
// Global lock ordering invariant (strictly acyclic):
//
//	SessionCore.mu -> drivers.mu -> driver.mu
//
// NEVER invoke SessionCore methods while holding `d.mu` or `d.abortMu`!
type ConversationTurnDriver struct {
	core         *host.SessionCore
	host         ExecutionHost
	cid          string
	quotaTracker *TurnQuotaTracker

	running              atomic.Bool
	inDelegationGateWait atomic.Bool
	activeSuspendCount   atomic.Int32

	cancelMu sync.Mutex
	abortMu  sync.Mutex

	mu                          sync.Mutex
	runGen                      uint64
	launchedGen                 uint64
	phase                       TurnPhase
	activeTurnID                string
	activeRequestID             string
	pinnedCoreSurface           *surface.HostSurfaceSnapshot
	schedulingTurn              *scheduler.SchedulingTurn
	activeStreamCancel          context.CancelCauseFunc
	activeBatchAbort            func()
	followUpQueue               []PendingDirectiveItem
	steerQueue                  []PendingDirectiveItem
	interruptQueue              []PendingDirectiveItem
	pendingCancel               *PendingCancelState
	nextDirectiveOrder          uint64
	hasAcceptedContract         bool
	acceptedContractOutput      any
	acceptedContractModel       string
	acceptedContractBindingHash string
	acceptedContractResponseRef string
	pendingSettleCandidate      *turnSettleCandidate
	seenFailedCallRefs          map[string]struct{}
	settleBounceCount           int
	cleanBoardRemindedRev       *uint64
	activeToolCallRefs          map[string]struct{}
	cancelledPartialTurnID      string
	cancelledPartialDraft       *records.TurnPartialOutputDraft

	cancelChVal     chan struct{}
	cancelClosed    bool
	interruptChVal  chan struct{}
	interruptClosed bool

	boundaryBroadcaster *scheduler.Broadcaster
	doneBroadcaster     *scheduler.Broadcaster

	drainRunning     bool
	drainNeedsRescan bool
	drainDone        chan struct{}
}

// NewConversationTurnDriver creates a new ConversationTurnDriver bound to core, host, and cid.
func NewConversationTurnDriver(core *host.SessionCore, h ExecutionHost, cid string) *ConversationTurnDriver {
	return &ConversationTurnDriver{
		core:                core,
		host:                h,
		cid:                 cid,
		quotaTracker:        NewTurnQuotaTracker(),
		phase:               PhaseIdle,
		seenFailedCallRefs:  make(map[string]struct{}),
		activeToolCallRefs:  make(map[string]struct{}),
		cancelChVal:         make(chan struct{}),
		interruptChVal:      make(chan struct{}),
		boundaryBroadcaster: scheduler.NewBroadcaster(),
		doneBroadcaster:     scheduler.NewBroadcaster(),
	}
}

// ConversationID returns the conversation ID owned by this driver.
func (d *ConversationTurnDriver) ConversationID() string {
	return d.cid
}

// Phase returns the driver's current 11-phase ReActLoop state.
func (d *ConversationTurnDriver) Phase() TurnPhase {
	d.mu.Lock()
	p := d.phase
	d.mu.Unlock()
	return p
}

// IsRunning reports whether this driver currently has a live turn loop goroutine executing.
func (d *ConversationTurnDriver) IsRunning() bool {
	return d.running.Load()
}

// IsDraining reports whether this driver has an active background FIFO drain goroutine.
func (d *ConversationTurnDriver) IsDraining() bool {
	d.mu.Lock()
	dr := d.drainRunning
	d.mu.Unlock()
	return dr
}

// IsInDelegationGateWait reports whether this driver is currently suspended in CompletionGate Step ②.
func (d *ConversationTurnDriver) IsInDelegationGateWait() bool {
	return d.inDelegationGateWait.Load()
}

// ActivePinnedCore returns the immutable core surface snapshot pinned when the active turn started.
func (d *ConversationTurnDriver) ActivePinnedCore() *surface.HostSurfaceSnapshot {
	d.mu.Lock()
	snap := d.pinnedCoreSurface
	d.mu.Unlock()
	return snap
}

// EffectiveSurfaceForTurnLocked returns the effective surface combining the turn's pinned core
// snapshot (or live st.Surface when idle) with live dynamic toolGroups.
func (d *ConversationTurnDriver) EffectiveSurfaceForTurnLocked(st *host.SessionState) *surface.EffectiveSurface {
	return d.effectiveSurfaceForLocked(st, d.ActivePinnedCore())
}

// SyncFromRecordLocked aligns the driver's phase and in-memory queues with the durable
// conversation record and workingSet (called on open, recovery, and rewind while idle).
func (d *ConversationTurnDriver) SyncFromRecordLocked(st *host.SessionState, conv map[string]any) {
	if conv == nil {
		return
	}
	lc := records.ConversationLifecycle(strField(conv, "lifecycle"))
	d.mu.Lock()
	switch lc {
	case records.LifecycleClosed:
		d.phase = PhaseClosed
		d.activeTurnID = ""
	case records.LifecyclePaused:
		d.phase = PhasePaused
		d.activeTurnID = strField(conv, "activeTurnId")
	case records.LifecycleIdle:
		if !d.running.Load() {
			d.phase = PhaseIdle
			d.activeTurnID = ""
		}
	}
	d.mu.Unlock()

	if st != nil && st.Journal != nil {
		d.SyncPendingDirectivesFromWorkingSetLocked(st.Journal.WorkingSet())
	}
}

// ReserveRunLocked atomically marks both `d.running` and `st.ActiveDrivers[d.cid]` active
// while holding `SessionCore.mu` (respecting `SessionCore.mu -> driver.mu`) and allocates a
// monotonic per-driver run generation. Returns `(gen, true)` if reserved, or `(0, false)` if
// a turn is already active.
func (d *ConversationTurnDriver) ReserveRunLocked(st *host.SessionState) (uint64, bool) {
	if st == nil {
		return 0, false
	}
	d.mu.Lock()
	if d.running.Load() {
		d.mu.Unlock()
		return 0, false
	}
	d.runGen++
	gen := d.runGen
	d.running.Store(true)
	d.mu.Unlock()

	st.EnsureMapsInitialized()
	st.ActiveDrivers[d.cid] = true
	return gen, true
}

// StartTurn starts a turn loop goroutine for an already-committed running turn `(turnID, requestID)`
// outside SessionCore.mu, enforcing a linearizable close-vs-start check under SessionCore.mu.
func (d *ConversationTurnDriver) StartTurn(turnID, requestID string) {
	var (
		pinnedSnap *surface.HostSurfaceSnapshot
		gen        uint64
		allowed    bool
	)
	_ = d.core.WithState(context.Background(), func(st *host.SessionState) error {
		conv := st.GetConversation(d.cid)
		if conv == nil || st.IsConvRecordClosedOrClosing(d.cid, conv) {
			return nil
		}
		if strField(conv, "lifecycle") != string(records.LifecycleActive) || strField(conv, "activeTurnId") != turnID {
			return nil
		}
		var ok bool
		gen, ok = d.ReserveRunLocked(st)
		if !ok {
			return nil
		}
		pinnedSnap = st.Surface
		allowed = true
		return nil
	})
	if !allowed {
		return
	}
	d.launchCommittedTurn(gen, turnID, requestID, pinnedSnap, false)
}

// AttachRunningTurnLocked marks this driver active under SessionCore.mu for a committed running
// turn and returns an unlocked Launch closure (preserving linearizable close-vs-start!).
func (d *ConversationTurnDriver) AttachRunningTurnLocked(
	st *host.SessionState,
	turnID string,
	requestID string,
	isResume bool,
) func() {
	if st == nil {
		return nil
	}
	conv := st.GetConversation(d.cid)
	if conv == nil || st.IsConvRecordClosedOrClosing(d.cid, conv) {
		return nil
	}
	gen, ok := d.ReserveRunLocked(st)
	if !ok {
		return nil
	}
	pinnedSnap := st.Surface
	return func() {
		d.launchCommittedTurn(gen, turnID, requestID, pinnedSnap, isResume)
	}
}

// launchCommittedTurn spawns the 11-phase turn loop goroutine for a turn whose `st.ActiveDrivers[cid]`
// slot and run generation `gen` were already linearly reserved under SessionCore.mu.
func (d *ConversationTurnDriver) launchCommittedTurn(
	gen uint64,
	turnID string,
	requestID string,
	pinnedSnap *surface.HostSurfaceSnapshot,
	isResume bool,
) {
	d.mu.Lock()
	if d.runGen != gen || d.launchedGen == gen || !d.running.Load() {
		d.mu.Unlock()
		return
	}
	d.launchedGen = gen
	d.mu.Unlock()

	d.prepareTurnState(turnID, requestID, pinnedSnap, isResume)

	go func() {
		d.runTurnLoop(gen, turnID, requestID, nil)
	}()
}

// launchRecoveredHitlTurn spawns a turn loop goroutine that FIRST resolves surviving pending HITL
// calls (`ask_user` / `tool_approval`), pairs their tool receipts, and then continues `runTurnBody`.
func (d *ConversationTurnDriver) launchRecoveredHitlTurn(
	gen uint64,
	turnID string,
	requestID string,
	pinnedSnap *surface.HostSurfaceSnapshot,
	recoveredCalls []RecoveredPendingCall,
) {
	d.mu.Lock()
	if d.runGen != gen || d.launchedGen == gen || !d.running.Load() {
		d.mu.Unlock()
		return
	}
	d.launchedGen = gen
	d.mu.Unlock()

	d.prepareTurnState(turnID, requestID, pinnedSnap, true)

	go func() {
		d.runTurnLoop(gen, turnID, requestID, recoveredCalls)
	}()
}

func (d *ConversationTurnDriver) prepareTurnState(
	turnID string,
	requestID string,
	pinnedSnap *surface.HostSurfaceSnapshot,
	isResume bool,
) {
	d.mu.Lock()
	d.activeTurnID = turnID
	d.activeRequestID = requestID
	d.pinnedCoreSurface = pinnedSnap
	d.pendingCancel = nil
	d.activeStreamCancel = nil
	d.activeBatchAbort = nil
	d.schedulingTurn = nil
	if !isResume {
		d.hasAcceptedContract = false
		d.acceptedContractOutput = nil
		d.acceptedContractModel = ""
		d.acceptedContractBindingHash = ""
		d.acceptedContractResponseRef = ""
		d.pendingSettleCandidate = nil
		d.seenFailedCallRefs = make(map[string]struct{})
		d.settleBounceCount = 0
		d.cleanBoardRemindedRev = nil
		d.quotaTracker.Reset()
	} else if d.seenFailedCallRefs == nil {
		d.seenFailedCallRefs = make(map[string]struct{})
	}
	d.activeToolCallRefs = make(map[string]struct{})
	d.cancelledPartialTurnID = ""
	d.cancelledPartialDraft = nil
	// Reset cancel signal for the new/resumed turn.
	if d.cancelClosed || d.cancelChVal == nil {
		d.cancelChVal = make(chan struct{})
		d.cancelClosed = false
	}
	// Preserve any already-staged interrupt signal if interruptQueue is non-empty.
	if len(d.interruptQueue) == 0 && (d.interruptClosed || d.interruptChVal == nil) {
		d.interruptChVal = make(chan struct{})
		d.interruptClosed = false
	}
	d.mu.Unlock()

	// Rehydrate paused candidate & persisted active compute clock on resume.
	var (
		persistedComputeMS *uint64
		offloadEvidence    *records.CallEvidence
		offloadArtifacts   string
	)
	_ = d.core.WithState(context.Background(), func(st *host.SessionState) error {
		conv := st.GetConversation(d.cid)
		if conv == nil {
			return nil
		}
		if isResume {
			ws := st.Journal.WorkingSet()
			rawTurn, _ := ws[records.TurnKey(d.cid, turnID)].(map[string]any)
			if rawTurn == nil {
				if loaded, err := st.Journal.GetRecord(records.TurnKey(d.cid, turnID)); err == nil {
					rawTurn, _ = loaded.(map[string]any)
				}
			}
			if ms, ok := u64Field(rawTurn, "activeComputeMs"); ok {
				v := ms
				persistedComputeMS = &v
			}
			if !d.hasCachedSettleCandidate() {
				offloadEvidence, offloadArtifacts = d.rehydrateResumeCandidateLocked(st, turnID)
			}
		}
		return nil
	})

	// Hydrate any offloaded submit_turn_output contract evidence strictly outside SessionCore.mu.
	if offloadEvidence != nil && offloadEvidence.ArtifactRef != "" {
		if val, err := tools.LoadEvidenceValue(offloadArtifacts, offloadEvidence); err == nil {
			d.mu.Lock()
			if d.hasAcceptedContract {
				d.acceptedContractOutput = util.DeepCloneJSON(val)
			}
			if d.pendingSettleCandidate != nil && d.pendingSettleCandidate.Kind == definitions.SettleCandidateContract {
				d.pendingSettleCandidate.Output = util.DeepCloneJSON(val)
			}
			d.mu.Unlock()
		}
	}

	if isResume {
		if persistedComputeMS != nil {
			d.quotaTracker.RestoreElapsedComputeMS(*persistedComputeMS)
		}
		d.quotaTracker.ResumeClock()
	} else {
		d.quotaTracker.ResetForFreshTurn()
	}
}

// rehydrateResumeCandidateLocked inspects the tail message of a resumed paused turn so a
// `host_pause` or `user_interrupt` after a reply OR accepted `submit_turn_output` contract
// can settle cleanly across cold restarts without forcing a duplicate model call when no
// new user input was supplied.
// Returns an offloaded CallEvidence + artifactsDir if contract evidence must be hydrated off-lock.
func (d *ConversationTurnDriver) rehydrateResumeCandidateLocked(st *host.SessionState, turnID string) (*records.CallEvidence, string) {
	if st == nil || st.Journal == nil {
		return nil, ""
	}
	slots := st.Journal.ActiveConversationMessagesMeta(d.cid)
	if len(slots) == 0 {
		return nil, ""
	}
	tail := slots[len(slots)-1]
	if tail.Meta.Role == "assistant" && !tail.Meta.HasToolCalls {
		msg, err := st.Journal.ReadMessageAtSeq(d.cid, tail.Meta.Index, tail.Seq)
		if err != nil || msg == nil || strField(msg, "turnId") != turnID {
			return nil, ""
		}
		cand := &turnSettleCandidate{
			Kind:             definitions.SettleCandidateReply,
			Text:             strField(msg, "content"),
			Model:            strField(msg, "model"),
			ModelBindingHash: strField(msg, "modelBindingHash"),
			Blocks:           sliceOfMaps(msg["blocks"]),
			ResponseRef:      strField(msg, "responseRef"),
			AlreadyCommitted: true,
		}
		d.mu.Lock()
		d.pendingSettleCandidate = cand
		d.mu.Unlock()
		return nil, ""
	}

	// Check for accepted `submit_turn_output` tool receipt at the tail of this paused turn.
	if tail.Meta.Role != "tool" {
		return nil, ""
	}
	tailMsg, err := st.Journal.ReadMessageAtSeq(d.cid, tail.Meta.Index, tail.Seq)
	if err != nil || tailMsg == nil || strField(tailMsg, "turnId") != turnID {
		return nil, ""
	}
	if strField(tailMsg, "name") != tools.SubmitTurnOutputToolName || boolField(tailMsg, "isError") {
		return nil, ""
	}
	callRef := strField(tailMsg, "callRef")
	if callRef == "" {
		callRef = tail.Meta.CallRef
	}
	if callRef == "" {
		return nil, ""
	}
	rawCall, err := st.Journal.GetRecord(records.CallKey(callRef))
	if err != nil {
		return nil, ""
	}
	callObj, ok := rawCall.(map[string]any)
	if !ok || callObj == nil || strField(callObj, "status") != string(CallStatusSucceeded) ||
		strField(callObj, "turnId") != turnID {
		return nil, ""
	}

	// Recover model, modelBindingHash, and responseRef from the immediately preceding assistant message.
	var (
		modelKey    string
		bindingHash string
		responseRef string
	)
	if len(slots) >= 2 {
		prev := slots[len(slots)-2]
		if prev.Meta.Role == "assistant" && prev.Meta.HasToolCalls {
			if asstMsg, aErr := st.Journal.ReadMessageAtSeq(d.cid, prev.Meta.Index, prev.Seq); aErr == nil && asstMsg != nil &&
				strField(asstMsg, "turnId") == turnID {
				modelKey = strField(asstMsg, "model")
				bindingHash = strField(asstMsg, "modelBindingHash")
				responseRef = strField(asstMsg, "responseRef")
			}
		}
	}

	var (
		contractOut any
		offloadEv   *records.CallEvidence
	)
	if evMap := mapField(callObj, "evidence"); evMap != nil {
		if artRef := strField(evMap, "artifactRef"); artRef != "" {
			bytesVal, _ := u64Field(evMap, "bytes")
			offloadEv = &records.CallEvidence{
				ArtifactRef: artRef,
				Bytes:       bytesVal,
			}
		} else if val, exists := evMap["value"]; exists {
			contractOut = util.DeepCloneJSON(val)
		}
	}

	cand := &turnSettleCandidate{
		Kind:             definitions.SettleCandidateContract,
		Output:           util.DeepCloneJSON(contractOut),
		Model:            modelKey,
		ModelBindingHash: bindingHash,
		ResponseRef:      responseRef,
		AlreadyCommitted: true,
	}
	d.mu.Lock()
	d.hasAcceptedContract = true
	d.acceptedContractOutput = util.DeepCloneJSON(contractOut)
	d.acceptedContractModel = modelKey
	d.acceptedContractBindingHash = bindingHash
	d.acceptedContractResponseRef = responseRef
	d.pendingSettleCandidate = cand
	d.mu.Unlock()
	if offloadEv != nil {
		return offloadEv, st.ArtifactsDir
	}
	return nil, ""
}

// stopActiveBatchAndScheduler aborts any live tool batch and closes/drains the turn's SchedulingTurn
// strictly outside SessionCore.mu so no live tool goroutines keep mutating state during/after failTurn.
func (d *ConversationTurnDriver) stopActiveBatchAndScheduler() {
	d.mu.Lock()
	batchAbort := d.activeBatchAbort
	sturn := d.schedulingTurn
	d.activeBatchAbort = nil
	d.schedulingTurn = nil
	d.mu.Unlock()

	if batchAbort != nil {
		batchAbort()
	}
	if sturn != nil {
		_ = sturn.Close(context.Background())
	}
}

// runTurnLoop is the top-level goroutine body managing turn lifecycle, panic containment,
// driver registration cleanup, post-turn FIFO draining, and zero-polling idle notification.
func (d *ConversationTurnDriver) runTurnLoop(
	gen uint64,
	turnID string,
	requestID string,
	recoveredCalls []RecoveredPendingCall,
) {
	ctx := context.Background()
	if ic := d.core.InternalContext(); ic != nil {
		ctx = ic
	}

	var shouldDrainAfter bool

	defer func() {
		if r := recover(); r != nil {
			d.stopActiveBatchAndScheduler()
			panicErr := errors.NewService("internal-error", 500, fmt.Sprintf("turn driver panicked: %v", r), nil)
			_ = d.failTurn(turnID, requestID, panicErr)
			shouldDrainAfter = d.isIdleNotClosed()
		}

		// Clean up in-memory active turn references & SchedulingTurn.
		d.mu.Lock()
		sturn := d.schedulingTurn
		d.schedulingTurn = nil
		d.activeStreamCancel = nil
		d.activeBatchAbort = nil
		d.activeTurnID = ""
		d.activeRequestID = ""
		d.pinnedCoreSurface = nil
		d.mu.Unlock()

		if sturn != nil {
			_ = sturn.Close(context.Background())
		}

		d.inDelegationGateWait.Store(false)
		if wg := d.host.WaitGraph(); wg != nil {
			wg.LeaveDelegationGateWait(d.cid)
		}

		// Atomically clear d.running and st.ActiveDrivers[d.cid] under SessionCore.mu -> driver.mu,
		// verifying gen so an exiting turn goroutine can NEVER clear a newer turn's ActiveDrivers slot!
		st, unlock := d.core.LockStateRaw()
		d.mu.Lock()
		if d.runGen == gen {
			d.running.Store(false)
			delete(st.ActiveDrivers, d.cid)
		}
		d.mu.Unlock()
		unlock()

		// Schedule post-turn drain BEFORE notifying WhenIdle waiters so queued work sets drainRunning=true first.
		// Skip draining here while SubmitCancel is still in progress (SubmitCancel schedules drain after settling).
		if shouldDrainAfter && !d.isCancelled() {
			d.host.SchedulePostTurnDrain(d.cid)
		}

		d.doneBroadcaster.Broadcast()
		d.core.NotifyStateChange()
		d.host.OnIdleChange()
	}()

	// If resuming surviving HITL calls (from RecoverSessionState or Resume), complete and pair them first.
	if len(recoveredCalls) > 0 {
		proceed, err := ResumeDriverRecoveredPendingInteractions(ctx, d, turnID, requestID, recoveredCalls)
		if err != nil {
			if d.isCancelled() {
				_ = d.cancelTurn(turnID, requestID)
			} else {
				d.stopActiveBatchAndScheduler()
				_ = d.failTurn(turnID, requestID, err)
			}
			shouldDrainAfter = d.isIdleNotClosed()
			return
		}
		if !proceed {
			if d.isCancelled() {
				_ = d.cancelTurn(turnID, requestID)
			}
			shouldDrainAfter = d.isIdleNotClosed()
			return
		}
	}

	err := d.runTurnBody(ctx, turnID, requestID)
	if err != nil {
		if d.isCancelled() || errors.IsCode(err, "cancelled") {
			_ = d.cancelTurn(turnID, requestID)
		} else {
			d.stopActiveBatchAndScheduler()
			_ = d.failTurn(turnID, requestID, err)
		}
	} else if d.isCancelled() {
		// Ensure cancellation commits even if loop exited cleanly upon noticing cancel.
		_ = d.cancelTurn(turnID, requestID)
	}

	shouldDrainAfter = d.isIdleNotClosed()
}

// runTurnBody implements the core 11-phase ReActLoop iteration:
// Phase 1 BoundaryCommit -> Phase 2/3 BlockingCompact + Sampling -> Phase 4-7 BatchAdmit /
// Coalescing / SuspendedWait / PairReceipts -> Phase 8 CompletionGate -> Terminal / Paused.
func (d *ConversationTurnDriver) runTurnBody(ctx context.Context, turnID, requestID string) error {
	pinnedCore := d.ActivePinnedCore()
	curRequestID := requestID

	ensureSchedTurn := func(prof *definitions.ProfileDefinition) (*scheduler.SchedulingTurn, bool) {
		var (
			toolSchedOpts *definitions.ToolSchedulingOptions
			serial        []string
		)
		if prof != nil {
			toolSchedOpts = prof.ToolScheduling
			if toolSchedOpts != nil {
				serial = toolSchedOpts.SerialTools
			}
		}
		schedulingEnabled := toolSchedOpts != nil
		d.mu.Lock()
		sturn := d.schedulingTurn
		if sturn == nil {
			maxConc := scheduler.ResolveMaxConcurrentTools(toolSchedOpts)
			sturn = scheduler.NewSchedulingTurn(turnID, maxConc, serial)
			d.schedulingTurn = sturn
		}
		d.mu.Unlock()
		return sturn, schedulingEnabled
	}

	for {
		if d.isCancelled() {
			return errors.NewService("cancelled", 499, "", nil)
		}
		if ctx.Err() != nil {
			return nil
		}

		// Phase 1: BoundaryCommit single funnel.
		bRes, err := d.executeBoundaryCommit(ctx, turnID, curRequestID, pinnedCore)
		if err != nil {
			return err
		}
		if bRes.RequestID != "" {
			curRequestID = bRes.RequestID
		}
		switch bRes.Action {
		case BoundaryPause:
			d.quotaTracker.PauseClock()
			d.setPhase(PhasePaused)
			return nil
		case BoundaryCancelled:
			return errors.NewService("cancelled", 499, "", nil)
		}

		if bRes.HasNewWork {
			d.clearCachedSettleCandidate()
		}

		// If BoundaryCommit ran with NO new user/event wakeups and we ALREADY hold a cached settle
		// candidate (e.g., after pause-resume or CompletionGate preemption), enter CompletionGate directly!
		if !bRes.HasNewWork {
			if cand, ok := d.takeOrPeekCachedSettleCandidate(); ok {
				gateOutcome, gErr := d.executeCompletionGate(ctx, turnID, curRequestID, cand)
				if gErr != nil {
					return gErr
				}
				switch gateOutcome {
				case gateOutcomeFinished:
					return nil
				case gateOutcomeKeepCandidate:
					continue
				case gateOutcomeClearCandidate:
					d.clearCachedSettleCandidate()
					continue
				}
			}
		}

		if bRes.Conv == nil || bRes.Profile == nil {
			return nil
		}
		schedTurn, schedulingEnabled := ensureSchedTurn(bRes.Profile)

		// Phase 2 & 3: BlockingCompact + Sampling (with bounded retry & upstream context-overflow recovery).
		sOut, err := d.executeSamplingStep(ctx, turnID, curRequestID, bRes.Conv, bRes.Profile, schedulingEnabled, pinnedCore)
		if err != nil {
			return err
		}
		switch sOut.kind {
		case stepSamplingCancelled:
			return errors.NewService("cancelled", 499, "", nil)
		case stepSamplingRetryBoundary:
			continue
		case stepSamplingReply:
			cand := turnSettleCandidate{
				Kind:             definitions.SettleCandidateReply,
				Text:             sOut.replyText,
				Model:            sOut.replyModel,
				ModelBindingHash: sOut.replyBindingHash,
				Blocks:           sOut.replyBlocks,
				ResponseRef:      sOut.reqRef,
				AlreadyCommitted: true, // Commit 1 in sampling.go already persisted assistant msg!
			}
			d.mu.Lock()
			d.pendingSettleCandidate = &cand
			d.mu.Unlock()

			gateOutcome, gErr := d.executeCompletionGate(ctx, turnID, curRequestID, cand)
			if gErr != nil {
				return gErr
			}
			switch gateOutcome {
			case gateOutcomeFinished:
				return nil
			case gateOutcomeKeepCandidate:
				continue
			case gateOutcomeClearCandidate:
				d.clearCachedSettleCandidate()
				continue
			}
		case stepSamplingToolBatch:
			// Phase 4–7: 5-lane concurrent tool dispatch, coalescing, approval/ask_user suspension, PairReceipts.
			batchErr := d.executeToolBatch(
				ctx,
				turnID,
				curRequestID,
				sOut.reqRef,
				sOut.batchEntries,
				sOut.remainingInputTokens,
				schedulingEnabled,
				bRes.Profile,
				schedTurn,
				pinnedCore,
			)
			if batchErr != nil {
				return batchErr
			}
			if d.isCancelled() {
				return errors.NewService("cancelled", 499, "", nil)
			}

			// Check if Lane 5 `submit_turn_output` was accepted during this batch!
			d.mu.Lock()
			accepted := d.hasAcceptedContract
			acceptedOut := d.acceptedContractOutput
			d.mu.Unlock()

			if accepted {
				cand := turnSettleCandidate{
					Kind:             definitions.SettleCandidateContract,
					Output:           util.DeepCloneJSON(acceptedOut),
					Model:            sOut.replyModel,
					ModelBindingHash: sOut.replyBindingHash,
					ResponseRef:      sOut.reqRef,
					AlreadyCommitted: true,
				}
				d.mu.Lock()
				d.acceptedContractModel = sOut.replyModel
				d.acceptedContractBindingHash = sOut.replyBindingHash
				d.acceptedContractResponseRef = sOut.reqRef
				d.pendingSettleCandidate = &cand
				d.mu.Unlock()

				gateOutcome, gErr := d.executeCompletionGate(ctx, turnID, curRequestID, cand)
				if gErr != nil {
					return gErr
				}
				switch gateOutcome {
				case gateOutcomeFinished:
					return nil
				case gateOutcomeKeepCandidate:
					continue
				case gateOutcomeClearCandidate:
					d.clearCachedSettleCandidate()
					continue
				}
			}
		}
	}
}

func (d *ConversationTurnDriver) takeOrPeekCachedSettleCandidate() (turnSettleCandidate, bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.pendingSettleCandidate != nil {
		cp := *d.pendingSettleCandidate
		if cp.Output != nil {
			cp.Output = util.DeepCloneJSON(cp.Output)
		}
		return cp, true
	}
	if d.hasAcceptedContract {
		return turnSettleCandidate{
			Kind:             definitions.SettleCandidateContract,
			Output:           util.DeepCloneJSON(d.acceptedContractOutput),
			Model:            d.acceptedContractModel,
			ModelBindingHash: d.acceptedContractBindingHash,
			ResponseRef:      d.acceptedContractResponseRef,
			AlreadyCommitted: true,
		}, true
	}
	return turnSettleCandidate{}, false
}

func (d *ConversationTurnDriver) clearCachedSettleCandidate() {
	d.mu.Lock()
	d.hasAcceptedContract = false
	d.acceptedContractOutput = nil
	d.acceptedContractModel = ""
	d.acceptedContractBindingHash = ""
	d.acceptedContractResponseRef = ""
	d.pendingSettleCandidate = nil
	d.mu.Unlock()
}

func (d *ConversationTurnDriver) isIdleNotClosed() bool {
	idle := false
	_ = d.core.WithState(context.Background(), func(st *host.SessionState) error {
		conv := st.GetConversation(d.cid)
		if conv != nil && !st.IsConvRecordClosedOrClosing(d.cid, conv) &&
			strField(conv, "lifecycle") == string(records.LifecycleIdle) {
			idle = true
		}
		return nil
	})
	return idle
}

// ==================== Lifecycle, Abort, Idle & Signal Methods ====================

// WaitUntilStopped blocks until this driver's turn loop goroutine exits or ctx is cancelled.
func (d *ConversationTurnDriver) WaitUntilStopped(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	for {
		ch := d.doneBroadcaster.WaitChan()
		if !d.running.Load() {
			return nil
		}
		select {
		case <-ch:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// WhenIdle blocks zero-polling until this driver is neither running nor draining, or ctx cancels.
func (d *ConversationTurnDriver) WhenIdle(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	for {
		doneCh := d.doneBroadcaster.WaitChan()
		stateCh := d.core.StateNotifyCh()

		d.mu.Lock()
		draining := d.drainRunning
		drainCh := d.drainDone
		d.mu.Unlock()

		if !d.running.Load() && !draining {
			return nil
		}

		select {
		case <-doneCh:
		case <-drainCh:
		case <-stateCh:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// AbortForCancel aborts any active model stream, tool batch, and SchedulingTurn, then waits
// until the running turn loop goroutine fully exits (serialized via abortMu, never holding SessionCore.mu).
func (d *ConversationTurnDriver) AbortForCancel(ctx context.Context) error {
	d.abortMu.Lock()
	defer d.abortMu.Unlock()

	d.mu.Lock()
	d.closeCancelChLocked()
	streamCancel := d.activeStreamCancel
	batchAbort := d.activeBatchAbort
	sturn := d.schedulingTurn
	d.mu.Unlock()

	if streamCancel != nil {
		streamCancel(errors.NewService("cancelled", 499, "", nil))
	}
	if batchAbort != nil {
		batchAbort()
	}
	if sturn != nil {
		_ = sturn.Close(context.Background())
	}
	d.NotifyBoundary()

	return d.WaitUntilStopped(ctx)
}

// AbortForClose aborts live execution for permanent conversation/session closure and waits until
// the turn loop goroutine stops.
func (d *ConversationTurnDriver) AbortForClose(ctx context.Context) error {
	return d.AbortForCancel(ctx)
}

// StopForClose aborts live execution, clears pending queues, and transitions phase to PhaseClosed.
func (d *ConversationTurnDriver) StopForClose(ctx context.Context) error {
	if err := d.AbortForClose(ctx); err != nil {
		return err
	}
	d.MarkClosedSynchronized()
	return nil
}

// MarkClosedSynchronized resets queues and sets phase to PhaseClosed after durable closure.
func (d *ConversationTurnDriver) MarkClosedSynchronized() {
	d.mu.Lock()
	d.followUpQueue = nil
	d.steerQueue = nil
	d.interruptQueue = nil
	d.pendingCancel = nil
	d.hasAcceptedContract = false
	d.acceptedContractOutput = nil
	d.acceptedContractModel = ""
	d.acceptedContractBindingHash = ""
	d.acceptedContractResponseRef = ""
	d.pendingSettleCandidate = nil
	d.activeTurnID = ""
	d.activeRequestID = ""
	d.cancelledPartialTurnID = ""
	d.cancelledPartialDraft = nil
	d.phase = PhaseClosed
	d.mu.Unlock()
	d.doneBroadcaster.Broadcast()
	d.NotifyBoundary()
}

// PruneAbsorbedLocked removes request IDs that were committed/absorbed from in-memory queues.
// Safe to invoke while holding SessionCore.mu (`SessionCore.mu -> driver.mu`).
func (d *ConversationTurnDriver) PruneAbsorbedLocked(ids map[string]struct{}) {
	if len(ids) == 0 {
		return
	}
	d.mu.Lock()
	d.followUpQueue = filterOutRequestIDs(d.followUpQueue, ids)
	d.steerQueue = filterOutRequestIDs(d.steerQueue, ids)
	d.interruptQueue = filterOutRequestIDs(d.interruptQueue, ids)
	if len(d.interruptQueue) == 0 {
		d.resetInterruptSignalLocked()
	}
	d.mu.Unlock()
}

// ClearPendingQueuesLocked drops all queued followUp, steer, and interrupt items in memory.
// Safe to invoke while holding SessionCore.mu (`SessionCore.mu -> driver.mu`).
func (d *ConversationTurnDriver) ClearPendingQueuesLocked() {
	d.mu.Lock()
	d.followUpQueue = nil
	d.steerQueue = nil
	d.interruptQueue = nil
	d.cancelledPartialTurnID = ""
	d.cancelledPartialDraft = nil
	d.resetInterruptSignalLocked()
	d.mu.Unlock()
}

// ClearSteerQueueLocked drops queued steer and interrupt items (used during cancel/terminate).
func (d *ConversationTurnDriver) ClearSteerQueueLocked() {
	d.mu.Lock()
	d.steerQueue = nil
	d.interruptQueue = nil
	d.cancelledPartialTurnID = ""
	d.cancelledPartialDraft = nil
	d.resetInterruptSignalLocked()
	d.mu.Unlock()
}

func (d *ConversationTurnDriver) setCancelledPartialOutput(turnID string, draft *records.TurnPartialOutputDraft) {
	d.mu.Lock()
	if turnID == "" || draft == nil || len(draft.Blocks) == 0 {
		d.cancelledPartialTurnID = ""
		d.cancelledPartialDraft = nil
	} else {
		d.cancelledPartialTurnID = turnID
		d.cancelledPartialDraft = draft
	}
	d.mu.Unlock()
}

// TakeCancelledPartialOutput atomically consumes and clears any captured mid-stream partial
// output draft matching turnID. Safe under `SessionCore.mu -> drivers.mu -> driver.mu`.
func (d *ConversationTurnDriver) TakeCancelledPartialOutput(turnID string) *records.TurnPartialOutputDraft {
	d.mu.Lock()
	defer d.mu.Unlock()
	if turnID == "" || d.cancelledPartialDraft == nil || d.cancelledPartialTurnID != turnID {
		return nil
	}
	draft := d.cancelledPartialDraft
	d.cancelledPartialTurnID = ""
	d.cancelledPartialDraft = nil
	return draft
}

// ClearCancelledPartialOutput discards any buffered cancelled partial output draft.
func (d *ConversationTurnDriver) ClearCancelledPartialOutput() {
	d.mu.Lock()
	d.cancelledPartialTurnID = ""
	d.cancelledPartialDraft = nil
	d.mu.Unlock()
}

// NotifyBoundary wakes any goroutine waiting on Coalescing, SuspendedWait, or CompletionGate.
func (d *ConversationTurnDriver) NotifyBoundary() {
	d.boundaryBroadcaster.Broadcast()
	if st := d.currentSchedulingTurn(); st != nil {
		st.Notify()
	}
}

// NotifyIdleChange propagates idle-state notifications to the ExecutionHost.
func (d *ConversationTurnDriver) NotifyIdleChange() {
	if d.host != nil {
		d.host.OnIdleChange()
	}
}

// ==================== Internal Phase, Signal & Wait Helpers ====================

func (d *ConversationTurnDriver) setPhase(p TurnPhase) {
	d.mu.Lock()
	prev := d.phase
	if prev == p {
		d.mu.Unlock()
		return
	}
	d.phase = p
	turnID := d.activeTurnID
	d.mu.Unlock()

	// Emit ephemeral `conversation_state` watch event for in-flight ReAct phase transitions.
	if d.core != nil && d.core.HasWatchSubscribersFor("conversation_state") {
		d.core.EmitTransientIfOpen(map[string]any{
			"type":           "conversation_state",
			"conversationId": d.cid,
			"turnId":         turnID,
			"phase":          string(p),
			"timestamp":      util.NowISO(),
		})
	}
}

func (d *ConversationTurnDriver) enterSuspendPhase() func() {
	n := d.activeSuspendCount.Add(1)
	if n == 1 {
		d.setPhase(PhaseSuspendedWait)
	}
	return sync.OnceFunc(func() {
		if d.activeSuspendCount.Add(-1) == 0 {
			d.mu.Lock()
			isSuspended := d.phase == PhaseSuspendedWait
			d.mu.Unlock()
			if isSuspended {
				d.setPhase(PhaseCoalescing)
			}
		}
	})
}

func (d *ConversationTurnDriver) isCancelled() bool {
	d.mu.Lock()
	c := d.cancelClosed || d.pendingCancel != nil
	d.mu.Unlock()
	return c
}

func (d *ConversationTurnDriver) cancelCh() <-chan struct{} {
	d.mu.Lock()
	ch := d.cancelChVal
	d.mu.Unlock()
	return ch
}

func (d *ConversationTurnDriver) closeCancelChLocked() {
	if !d.cancelClosed && d.cancelChVal != nil {
		close(d.cancelChVal)
		d.cancelClosed = true
	}
}

func (d *ConversationTurnDriver) resetCancelSignalLocked() {
	if d.cancelClosed || d.cancelChVal == nil {
		d.cancelChVal = make(chan struct{})
		d.cancelClosed = false
	}
}

func (d *ConversationTurnDriver) hasCancelRunningToolsInterrupt() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, it := range d.interruptQueue {
		if it.CancelRunningTools {
			return true
		}
	}
	return false
}

func (d *ConversationTurnDriver) isInterrupted() bool {
	d.mu.Lock()
	v := d.interruptClosed || len(d.interruptQueue) > 0
	d.mu.Unlock()
	return v
}

func (d *ConversationTurnDriver) interruptCh() <-chan struct{} {
	d.mu.Lock()
	ch := d.interruptChVal
	d.mu.Unlock()
	return ch
}

func (d *ConversationTurnDriver) closeInterruptChLocked() {
	if !d.interruptClosed && d.interruptChVal != nil {
		close(d.interruptChVal)
		d.interruptClosed = true
	}
}

func (d *ConversationTurnDriver) resetInterruptSignalLocked() {
	if d.interruptClosed || d.interruptChVal == nil {
		d.interruptChVal = make(chan struct{})
		d.interruptClosed = false
	}
}

func (d *ConversationTurnDriver) setActiveStreamCancel(cancel context.CancelCauseFunc) {
	d.mu.Lock()
	d.activeStreamCancel = cancel
	d.mu.Unlock()
}

func (d *ConversationTurnDriver) clearActiveStreamCancel(cancel context.CancelCauseFunc) {
	d.mu.Lock()
	// Compare via nil check; caller always pairs set/clear on one goroutine.
	if d.activeStreamCancel != nil {
		d.activeStreamCancel = nil
	}
	_ = cancel
	d.mu.Unlock()
}

func (d *ConversationTurnDriver) setActiveBatchAbort(fn func()) {
	d.mu.Lock()
	d.activeBatchAbort = fn
	d.mu.Unlock()
}

func (d *ConversationTurnDriver) clearActiveBatchAbort() {
	d.mu.Lock()
	d.activeBatchAbort = nil
	d.mu.Unlock()
}

func (d *ConversationTurnDriver) currentSchedulingTurn() *scheduler.SchedulingTurn {
	d.mu.Lock()
	st := d.schedulingTurn
	d.mu.Unlock()
	return st
}

func (d *ConversationTurnDriver) hasCachedSettleCandidate() bool {
	d.mu.Lock()
	v := d.hasAcceptedContract || d.pendingSettleCandidate != nil
	d.mu.Unlock()
	return v
}

func (d *ConversationTurnDriver) pruneFollowUpIDs(ids map[string]struct{}) {
	if len(ids) == 0 {
		return
	}
	d.mu.Lock()
	d.followUpQueue = filterOutRequestIDs(d.followUpQueue, ids)
	d.mu.Unlock()
}

func (d *ConversationTurnDriver) hasInterruptiveBoundary() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.cancelClosed || d.pendingCancel != nil || len(d.interruptQueue) > 0 {
		return true
	}
	for _, it := range d.steerQueue {
		if it.HasMessage() {
			return true
		}
	}
	return false
}

func (d *ConversationTurnDriver) hasWakeableInbox() bool {
	if d.core == nil {
		return false
	}
	has := false
	_ = d.core.WithState(context.Background(), func(st *host.SessionState) error {
		has = collaboration.HasWakeableInbox(st.Journal.WorkingSet(), d.cid)
		return nil
	})
	return has
}

func (d *ConversationTurnDriver) hasInterruptiveBoundaryOrInbox() bool {
	return d.hasInterruptiveBoundary() || d.hasWakeableInbox()
}

func (d *ConversationTurnDriver) hasExternalBoundary() bool {
	d.mu.Lock()
	hasQueue := d.cancelClosed || d.pendingCancel != nil || len(d.interruptQueue) > 0 || len(d.steerQueue) > 0
	d.mu.Unlock()
	if hasQueue {
		return true
	}
	return d.hasWakeableInbox()
}

func (d *ConversationTurnDriver) boundaryWaitCh() <-chan struct{} {
	return d.boundaryBroadcaster.WaitChan()
}

func (d *ConversationTurnDriver) addActiveToolRef(callRef string) {
	if callRef == "" {
		return
	}
	d.mu.Lock()
	d.activeToolCallRefs[callRef] = struct{}{}
	d.mu.Unlock()
}

func (d *ConversationTurnDriver) removeActiveToolRef(callRef string) {
	if callRef == "" {
		return
	}
	d.mu.Lock()
	delete(d.activeToolCallRefs, callRef)
	d.mu.Unlock()
}

// deriveCancelContext creates a child context cancelled whenever parent or d.cancelCh() closes,
// guaranteeing zero goroutine leaks once the returned cancel function is called.
func (d *ConversationTurnDriver) deriveCancelContext(parent context.Context) (context.Context, context.CancelFunc) {
	return d.deriveCallContext(parent, nil)
}

// deriveCallContext creates a child context cancelled whenever parent, d.cancelCh(), or extraStopCh
// closes. Calling the returned cancel function cleans up the watcher goroutine deterministically.
func (d *ConversationTurnDriver) deriveCallContext(
	parent context.Context,
	extraStopCh <-chan struct{},
) (context.Context, context.CancelFunc) {
	if parent == nil {
		parent = context.Background()
	}
	cctx, cancel := context.WithCancel(surface.WithoutCommitLock(parent))
	cch := d.cancelCh()

	if isClosed(cch) || isClosed(extraStopCh) {
		cancel()
		return cctx, cancel
	}

	stopDone := make(chan struct{})
	var once sync.Once
	cleanup := func() {
		once.Do(func() {
			cancel()
			<-stopDone
		})
	}

	go func() {
		defer close(stopDone)
		select {
		case <-cctx.Done():
		case <-cch:
			cancel()
		case <-extraStopCh:
			cancel()
		}
	}()
	return cctx, cleanup
}

// awaitAskUserOrInterrupt waits for interactionID to settle while racing against callCtx,
// batchAbortCh, cancelCh, interruptCh, and interruptive steer/inbox arrival.
// Returns the authoritative settled InteractionRecord, or nil when interrupted/aborted before settlement.
func (d *ConversationTurnDriver) awaitAskUserOrInterrupt(
	callCtx context.Context,
	interactionID string,
	batchAbortCh <-chan struct{},
) *records.InteractionRecord {
	interactions := d.host.Interactions()
	if interactions == nil {
		return nil
	}
	waitCtx, cancelWait := context.WithCancel(surface.WithoutCommitLock(callCtx))
	defer cancelWait()

	// Monitor cancel / interrupt / batchAbort / interruptive steer while AwaitResolution blocks.
	stopMon := make(chan struct{})
	monDone := make(chan struct{})
	go func() {
		defer close(monDone)
		cch := d.cancelCh()
		ich := d.interruptCh()
		for {
			bCh := d.boundaryWaitCh()
			if d.hasInterruptiveBoundary() || isClosed(batchAbortCh) {
				cancelWait()
				return
			}
			select {
			case <-stopMon:
				return
			case <-waitCtx.Done():
				return
			case <-cch:
				cancelWait()
				return
			case <-ich:
				cancelWait()
				return
			case <-batchAbortCh:
				cancelWait()
				return
			case <-bCh:
				if d.hasInterruptiveBoundary() {
					cancelWait()
					return
				}
			}
		}
	}()

	rec, err := interactions.AwaitResolution(waitCtx, interactionID)
	close(stopMon)
	<-monDone

	if err != nil {
		if stderrors.Is(err, context.Canceled) || errors.IsCode(err, "cancelled") {
			return nil
		}
		return nil
	}
	return rec
}

// awaitToolApprovalWithAbort waits for a recovered pending `tool_approval` interaction
// bound strictly to turn cancel (`ctx` / `d.cancelCh()`) and the shared `batchAbortCh`
// (`cancelRunningTools: true` interrupts), so plain `steer` and non-tool-cancelling
// `interrupt` directives NEVER cancel a pending tool approval.
func (d *ConversationTurnDriver) awaitToolApprovalWithAbort(
	callCtx context.Context,
	interactionID string,
	batchAbortCh <-chan struct{},
) *records.InteractionRecord {
	interactions := d.host.Interactions()
	if interactions == nil {
		return nil
	}
	monCtx, monCancel := d.deriveCallContext(callCtx, batchAbortCh)
	defer monCancel()

	rec, err := interactions.AwaitResolution(monCtx, interactionID)
	if err != nil {
		return nil
	}
	return rec
}

func filterOutRequestIDs(items []PendingDirectiveItem, drop map[string]struct{}) []PendingDirectiveItem {
	if len(items) == 0 || len(drop) == 0 {
		return items
	}
	out := items[:0]
	for _, it := range items {
		if _, rm := drop[it.RequestID]; !rm {
			out = append(out, it)
		}
	}
	return out
}

// SnapshotActiveToolCallRefs returns a sorted snapshot of currently active tool callRefs (diagnostics/tests).
func (d *ConversationTurnDriver) SnapshotActiveToolCallRefs() []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	return slices.Sorted(maps.Keys(d.activeToolCallRefs))
}
