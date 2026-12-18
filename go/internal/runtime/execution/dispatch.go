package execution

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/LordCasser/solaris-agent/go/v2/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/collaboration"
	rtcontext "github.com/LordCasser/solaris-agent/go/v2/internal/runtime/context"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/host"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/interaction"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/scheduler"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/tools"
	"github.com/LordCasser/solaris-agent/go/v2/internal/storage"
	"github.com/LordCasser/solaris-agent/go/v2/internal/surface"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

const (
	pairReceiptsRowCapBytes = 768 * 1024
	pairReceiptsAckChunkCap = 512 * 1024
)

// batchDispatchContext coordinates admission, terminal commits, and receipt pairing for one tool batch.
type batchDispatchContext struct {
	driver            *ConversationTurnDriver
	turnID            string
	requestID         string
	responseRef       string
	schedTurn         *scheduler.SchedulingTurn
	schedulingEnabled bool
	profile           *definitions.ProfileDefinition
	pinnedCore        *surface.HostSurfaceSnapshot
	limits               definitions.ProfileLimits
	batchSize            int
	recallBatchCount     int
	effectiveLimit       int
	remainingInputTokens int64
	serialSet            map[string]struct{}
	batchAbortCh      <-chan struct{}
	abortBatch        func()

	mu              sync.Mutex
	terminal        map[string]TerminalReceipt
	committedRefs   map[string]struct{}
	nonAckRefs      map[string]struct{}
	doneChs         []chan struct{}
	scheduled       []scheduler.ScheduledCall
	observedChanges []storage.Change
	commitErr       error
}

func (b *batchDispatchContext) trackCall() func() {
	ch := make(chan struct{})
	b.mu.Lock()
	b.doneChs = append(b.doneChs, ch)
	b.mu.Unlock()
	return sync.OnceFunc(func() {
		close(ch)
	})
}

func (b *batchDispatchContext) markNonAck(callRef string) {
	b.mu.Lock()
	b.nonAckRefs[callRef] = struct{}{}
	b.mu.Unlock()
	if b.schedTurn != nil {
		b.schedTurn.MarkNonAck(callRef)
	}
}

func (b *batchDispatchContext) unmarkNonAck(callRef string) {
	b.mu.Lock()
	_, had := b.nonAckRefs[callRef]
	delete(b.nonAckRefs, callRef)
	b.mu.Unlock()
	if b.schedTurn != nil {
		b.schedTurn.ClearNonAck(callRef)
		if had {
			b.schedTurn.Notify()
		}
	}
}

func (b *batchDispatchContext) isNonAck(callRef string) bool {
	b.mu.Lock()
	_, inBatch := b.nonAckRefs[callRef]
	b.mu.Unlock()
	if inBatch {
		return true
	}
	return b.schedTurn != nil && b.schedTurn.IsAwaitingApproval(callRef)
}

func (b *batchDispatchContext) recordObservedChanges(changes []storage.Change) {
	if len(changes) == 0 {
		return
	}
	b.mu.Lock()
	b.observedChanges = append(b.observedChanges, changes...)
	b.mu.Unlock()
}

func (b *batchDispatchContext) snapshotObservedChanges() []storage.Change {
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(b.observedChanges) == 0 {
		return nil
	}
	return slices.Clone(b.observedChanges)
}

func (b *batchDispatchContext) getCommitErr() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.commitErr
}

func (b *batchDispatchContext) recordCommitErr(err error) {
	if err == nil {
		return
	}
	b.mu.Lock()
	if b.commitErr == nil {
		b.commitErr = err
	}
	b.mu.Unlock()
	if b.abortBatch != nil {
		b.abortBatch()
	}
	if b.schedTurn != nil {
		b.schedTurn.Notify()
	}
}

func (b *batchDispatchContext) isTerminal(callRef string) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	_, ok := b.terminal[callRef]
	return ok
}

func (b *batchDispatchContext) isTerminalError(callRef string) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	t, ok := b.terminal[callRef]
	return ok && t.IsError
}

func (b *batchDispatchContext) commitTerminal(entry BatchEntry, update CallTerminalUpdate) error {
	// Prevent duplicate terminal commits if scheduler OnNotExecuted and an approval monitor race on Stop.
	b.mu.Lock()
	if _, already := b.committedRefs[entry.CallRef]; already {
		b.mu.Unlock()
		return nil
	}
	b.committedRefs[entry.CallRef] = struct{}{}
	b.mu.Unlock()

	committed := false
	err := b.driver.core.WithState(context.Background(), func(st *host.SessionState) error {
		if st.IsConversationClosedOrClosing(b.driver.cid) {
			return nil
		}
		rawExisting, _ := st.Journal.GetRecord(tools.CallKey(entry.CallRef))
		existing := asMap(rawExisting)
		stamp := util.NowISO()
		createdAt := strField(existing, "createdAt")
		if createdAt == "" {
			createdAt = stamp
		}

		var prepVal any
		if update.HasPrepared {
			p, pErr := tools.PersistPreparedArguments(st.ArtifactsDir, update.Prepared)
			if pErr == nil {
				prepVal = p
			} else {
				prepVal = update.Prepared
			}
		} else if existing != nil {
			prepVal = existing["prepared"]
		}

		disp := boolField(existing, "dispatchStarted")
		if update.DispatchStarted != nil {
			disp = *update.DispatchStarted
		}

		fp := entry.ToolFingerprint
		if fp == "" {
			fp = strField(existing, "toolFingerprint")
		}
		replay := strField(existing, "replay")
		if replay == "" {
			replay = tools.ReplayForTool(entry.Def)
		}

		callRec := map[string]any{
			"callRef":         entry.CallRef,
			"callId":          entry.CallID,
			"conversationId":  b.driver.cid,
			"name":            entry.Name,
			"rawArguments":    entry.PersistedRawArguments,
			"prepared":        prepVal,
			"status":          string(update.Status),
			"replay":          replay,
			"dispatchStarted": disp,
			"turnId":          b.turnID,
			"requestId":       b.requestID,
			"receiptContent":  update.Content,
			"receiptIsError":  update.IsError,
			"createdAt":       createdAt,
			"finishedAt":      stamp,
		}
		if fp != "" {
			callRec["toolFingerprint"] = fp
		}
		if len(update.Parts) > 0 && !update.IsError {
			callRec["receiptParts"] = storedPartsToAnySlice(update.Parts)
		}
		if entry.IsOversized {
			callRec["argumentsOversized"] = true
		}
		if entry.IsOversized || entry.RawArtifactRef != "" {
			callRec["argumentsBytes"] = len(entry.RawArguments)
		} else if existing != nil {
			if ab, ok := existing["argumentsBytes"]; ok && ab != nil {
				callRec["argumentsBytes"] = ab
			}
		}
		if update.EffectUncertain {
			callRec["effectUncertain"] = true
		}
		if update.Evidence != nil {
			callRec["evidence"] = structToMap(*update.Evidence)
		}
		if update.Continuation != nil {
			callRec["continuation"] = structToMap(*update.Continuation)
		}
		if update.Error != nil {
			callRec["error"] = update.Error
		}
		if update.Discovery != nil {
			callRec["discovery"] = update.Discovery
		}
		if update.ProducerCallRef != "" {
			callRec["producerCallRef"] = update.ProducerCallRef
		}
		iid := update.InteractionID
		if iid == "" {
			iid = strField(existing, "interactionId")
		}
		if iid != "" {
			callRec["interactionId"] = iid
		}

		isNonAckSystem := entry.Def != nil && entry.Def.System != "" && entry.Name != "conversation_ask"
		if b.schedulingEnabled {
			if !isNonAckSystem {
				prevSched := cloneMap(mapField(existing, "schedule"))
				if prevSched == nil {
					prevSched = map[string]any{
						"batchRef": b.responseRef,
						"callId":   entry.CallID,
					}
				}
				delete(prevSched, "content")
				prevSched["terminalOrder"] = st.Journal.NextScheduleTerminalOrder(b.turnID)
				callRec["schedule"] = prevSched
			} else if prevSched := cloneMap(mapField(existing, "schedule")); prevSched != nil {
				callRec["schedule"] = prevSched
			}
		}

		if _, cErr := b.driver.core.CommitWithTimelineLocked(st, []storage.Change{
			tools.CallChange(callRec),
		}, host.CommitOptions{}); cErr != nil {
			return cErr
		}
		committed = true
		return nil
	})
	if err != nil {
		b.mu.Lock()
		delete(b.committedRefs, entry.CallRef)
		if b.commitErr == nil {
			b.commitErr = err
		}
		b.mu.Unlock()
		b.driver.removeActiveToolRef(entry.CallRef)
		if b.abortBatch != nil {
			b.abortBatch()
		}
		if b.schedTurn != nil {
			b.schedTurn.Notify()
		}
		return err
	}
	if !committed {
		b.driver.removeActiveToolRef(entry.CallRef)
		if b.schedTurn != nil {
			b.schedTurn.Notify()
		}
		return nil
	}

	b.mu.Lock()
	b.terminal[entry.CallRef] = TerminalReceipt{
		Content: update.Content,
		Parts:   slices.Clone(update.Parts),
		IsError: update.IsError,
	}
	b.mu.Unlock()
	b.driver.removeActiveToolRef(entry.CallRef)
	if b.schedTurn != nil {
		b.schedTurn.RecordCompleted(scheduler.CompletedCall{
			CallRef: entry.CallRef,
			Status:  string(update.Status),
			Content: update.Content,
			IsError: update.IsError,
		})
		b.schedTurn.Notify()
	}
	return nil
}

func (b *batchDispatchContext) failImmediately(entry BatchEntry, code, message string, details map[string]any) {
	bounded := tools.BoundedErrorReceiptAndRecord(code, message, details, definitions.ErrorContentMaxBytes)
	_ = b.commitTerminal(entry, CallTerminalUpdate{
		Status:          CallStatusFailed,
		Content:         bounded.Content,
		IsError:         true,
		Error:           bounded.Error,
		DispatchStarted: boolPtr(false),
	})
}

func (b *batchDispatchContext) makeOnNotExecuted(
	entry BatchEntry,
	prepared any,
	closeDone func(),
	cleanup func(),
) scheduler.NotExecutedFn {
	return func(_ string, err error) {
		defer closeDone()
		defer b.unmarkNonAck(entry.CallRef)
		if b.schedTurn != nil {
			b.schedTurn.ClearAwaitingApproval(entry.CallRef)
		}
		if cleanup != nil {
			cleanup()
		}
		if b.driver.isCancelled() || b.isTerminal(entry.CallRef) {
			return
		}
		code := "cancelled"
		msg := "Queued tool call was cancelled."
		if se, ok := errors.AsServiceError(err); ok && se.Code != "" {
			code = se.Code
			if se.Message != "" {
				msg = se.Message
			}
		}
		bounded := tools.BoundedErrorReceiptAndRecord(code, msg, nil, definitions.ErrorContentMaxBytes)
		_ = b.commitTerminal(entry, CallTerminalUpdate{
			Status:          CallStatusNotExecuted,
			Content:         bounded.Content,
			IsError:         true,
			HasPrepared:     prepared != nil,
			Prepared:        prepared,
			Error:           bounded.Error,
			DispatchStarted: boolPtr(false),
		})
	}
}

// CheckToolDispatchAllowedLocked performs the single shared 3-point atomic pre-dispatch
// authorization & declaration-stability recheck under `SessionCore.mu`:
//   - Point 1: before `EvaluateToolApproval`
//   - Point 2: inside `SessionCore.mu` right before writing `dispatchStarted: true`
//   - Point 3: inside `SessionCore.mu` before resuming an approved recovered pending interaction
//
// Evaluates the turn-pinned core surface + live dynamic `toolGroups` + 3-layer overrides,
// verifying active binding validity (`ResolveActiveBindingWithFallbackLocked`), tool availability
// (`tool-disabled`), and declaration stability (`tool-changed`). When a core tool's live snapshot
// holds a refreshed closure with an IDENTICAL fingerprint, adopts the live closure so `Retired` drains.
func (d *ConversationTurnDriver) CheckToolDispatchAllowedLocked(
	st *host.SessionState,
	pinnedCore *surface.HostSurfaceSnapshot,
	toolName string,
	expectedFingerprint string,
) (tools.ToolDispatchCheckResult, uint64) {
	convMap := st.GetConversation(d.cid)
	if convMap == nil || st.IsConvRecordClosedOrClosing(d.cid, convMap) {
		return tools.ToolDispatchCheckResult{
			Allowed: false,
			Code:    "tool-disabled",
			Message: "Conversation is closed or unavailable before dispatch.",
		}, 0
	}

	// Verify active binding remains valid / fallback-resolvable under live policy.
	if _, err := d.core.ResolveActiveBindingWithFallbackLocked(st, d.cid, surface.PhaseExecution, false); err != nil {
		return tools.ToolDispatchCheckResult{
			Allowed: false,
			Code:    "tool-disabled",
			Message: err.Error(),
		}, 0
	}

	effSurface := d.effectiveSurfaceForLocked(st, pinnedCore)
	pk := strField(convMap, "profileKey")
	profile := effSurface.Profiles()[pk]
	if profile == nil {
		return tools.ToolDispatchCheckResult{
			Allowed: false,
			Code:    "tool-disabled",
			Message: "Profile is no longer available before dispatch.",
		}, 0
	}

	convRec := conversationRecordFromMap(convMap)
	compView := loadActiveCompactionView(st.Journal.WorkingSet(), d.cid)
	hasBG := st.Background != nil && st.Background.HasActiveForConversation(d.cid)
	res := tools.RecheckDomainToolBeforeDispatch(tools.ResolveToolsInput{
		Surface:           effSurface,
		Profile:           profile,
		Conversation:      convRec,
		SessionOverrides:  st.SessionOverridesLayer(),
		MemoryOverrides:   *st.MemoryOverrides,
		Journal:           st.Journal,
		HasCompactionView: rtcontext.HasCompactEntry(compView),
		HasActiveBGTask:   hasBG,
	}, toolName, expectedFingerprint)
	if !res.Allowed || res.Def == nil {
		return res, 0
	}

	// Adopt live core closure when fingerprint is identical so UpdateSurface.Retired drains cleanly.
	execToken := uint64(0)
	if res.Def.EffectiveGroup() == definitions.DefaultToolGroup {
		if liveDef, ok := st.Surface.CoreTools[toolName]; ok && liveDef != nil {
			if liveFP, err := liveDef.Fingerprint(); err == nil && liveFP == res.LiveFingerprint {
				res.Def = liveDef
				execToken = st.Surface.ToolExecToken(toolName)
			}
		}
		if execToken == 0 && pinnedCore != nil {
			execToken = pinnedCore.ToolExecToken(toolName)
		}
	} else {
		execToken = st.Surface.ToolExecToken(toolName)
	}
	return res, execToken
}

// executeToolBatch runs Phases 4-7 (`BatchAdmit`, `Coalescing` / `SuspendedWait`, `PairReceipts`)
// across all 5 scheduling lanes for one model-emitted tool call batch.
func (d *ConversationTurnDriver) executeToolBatch(
	ctx context.Context,
	turnID string,
	requestID string,
	responseRef string,
	batchEntries []BatchEntry,
	remainingInputTokens int64,
	schedulingEnabled bool,
	profile *definitions.ProfileDefinition,
	schedTurn *scheduler.SchedulingTurn,
	pinnedCore *surface.HostSurfaceSnapshot,
) error {
	d.setPhase(PhaseBatchAdmit)

	batchAbortCh := make(chan struct{})
	var batchAbortOnce sync.Once
	abortBatch := func() {
		batchAbortOnce.Do(func() { close(batchAbortCh) })
	}
	d.setActiveBatchAbort(abortBatch)
	defer d.clearActiveBatchAbort()

	serialSet := make(map[string]struct{})
	if profile != nil && profile.ToolScheduling != nil {
		for _, name := range profile.ToolScheduling.SerialTools {
			serialSet[name] = struct{}{}
		}
	}

	batchSize := max(1, len(batchEntries))
	recallBatchCount := 0
	for _, e := range batchEntries {
		if e.Name == tools.RecallContextToolName {
			recallBatchCount++
		}
	}
	var (
		limits         definitions.ProfileLimits
		effectiveLimit int
	)
	if err := d.core.WithState(ctx, func(st *host.SessionState) error {
		limits = st.EffectiveLimits(profile)
		conv := st.GetConversation(d.cid)
		var modelEntry map[string]any
		if effBind, err := d.core.ResolveActiveBindingWithFallbackLocked(st, d.cid, surface.PhaseExecution, false); err == nil {
			if _, entry, lErr := definitions.LookupCatalogModel(pinnedCore.ProviderMap, effBind.Model); lErr == nil {
				modelEntry = entry
			}
		} else if conv != nil {
			if m := strField(mapField(conv, "activeBinding"), "model"); m != "" {
				if _, entry, lErr := definitions.LookupCatalogModel(pinnedCore.ProviderMap, m); lErr == nil {
					modelEntry = entry
				}
			}
		}
		effectiveLimit = rtcontext.ResolveConversationToolOutputLimit(profile, modelEntry, batchSize)
		return nil
	}); err != nil {
		return err
	}

	bctx := &batchDispatchContext{
		driver:            d,
		turnID:            turnID,
		requestID:         requestID,
		responseRef:       responseRef,
		schedTurn:         schedTurn,
		schedulingEnabled: schedulingEnabled,
		profile:           profile,
		pinnedCore:        pinnedCore,
		limits:               limits,
		batchSize:            batchSize,
		recallBatchCount:     recallBatchCount,
		effectiveLimit:       effectiveLimit,
		remainingInputTokens: remainingInputTokens,
		serialSet:            serialSet,
		batchAbortCh:      batchAbortCh,
		abortBatch:        abortBatch,
		terminal:          make(map[string]TerminalReceipt, len(batchEntries)),
		committedRefs:     make(map[string]struct{}, len(batchEntries)),
		nonAckRefs:        make(map[string]struct{}),
	}

	// Lane 5 exclusivity: `submit_turn_output` MUST be called alone in its own batch.
	hasSubmit := false
	for _, e := range batchEntries {
		if e.Name == tools.SubmitTurnOutputToolName {
			hasSubmit = true
			break
		}
	}
	if hasSubmit && len(batchEntries) > 1 {
		for _, entry := range batchEntries {
			msg := "Cannot mix sibling tool calls with submit_turn_output in the same batch."
			if entry.Name == tools.SubmitTurnOutputToolName {
				msg = "submit_turn_output must be called alone in its own tool batch without sibling tool calls."
			}
			bctx.failImmediately(entry, "invalid-tool-batch", msg, nil)
		}
		if cErr := bctx.getCommitErr(); cErr != nil {
			return cErr
		}
		return d.commitBatchReceipts(ctx, turnID, requestID, batchEntries, bctx, schedulingEnabled)
	}

	for _, entry := range batchEntries {
		if entry.IsOversized {
			bctx.failImmediately(entry, "tool-arguments-too-large", "Tool arguments exceed the 1 MiB byte bound.", nil)
			continue
		}
		if entry.Def == nil {
			bctx.failImmediately(entry, "unknown-tool", `Tool "`+entry.Name+`" is not available on this conversation.`, nil)
			continue
		}

		// 1. Lane 5 ExclusiveTerminal (`submit_turn_output`)
		if entry.Def.System == "submit-output" || entry.Name == tools.SubmitTurnOutputToolName {
			d.admitSubmitTurnOutput(bctx, entry)
			continue
		}

		var rawParsed any
		if err := json.Unmarshal([]byte(entry.RawArguments), &rawParsed); err != nil {
			bctx.failImmediately(entry, "invalid-arguments", "Tool arguments must be valid JSON.", nil)
			continue
		}

		// 2. Lane 2 SuspendWait (`ask_user`)
		if entry.Def.System == "ask-user" || entry.Name == "ask_user" {
			d.admitAskUser(bctx, entry, rawParsed)
			continue
		}

		// 3. All 8 Cross-Conversation Collaboration Built-ins (`conversation_*`)
		if entry.Def.System == "conversation" {
			d.admitCollaborationTool(bctx, entry, rawParsed)
			continue
		}

		// 4. All 7 Runtime Utility Built-ins (`read_artifact`, `recall_context`, `search_tools`, `search_skills`, `load_skill`, `task_board`, `background_task`)
		if entry.Def.System != "" {
			d.admitSystemBuiltin(bctx, entry, entry.Def.System, rawParsed)
			continue
		}

		// 5. Domain Tools (Lane 3 ConcurrentPool / Lane 4 ExclusiveSerial + ApprovalGate + Background + Tier 2 Watchdog)
		d.admitDomainTool(bctx, entry, rawParsed, entry.Def)
	}

	if cErr := bctx.getCommitErr(); cErr != nil {
		return cErr
	}

	if len(bctx.scheduled) > 0 {
		if schedTurn != nil {
			for _, task := range bctx.scheduled {
				schedTurn.MarkRunning(task.CallRef)
			}
		}
		if err := schedTurn.Scheduler().Admit(bctx.scheduled); err != nil {
			return err
		}
	}

	// ==================== PHASE 5-6: Coalescing / SuspendedWait ====================
	if d.activeSuspendCount.Load() > 0 {
		d.setPhase(PhaseSuspendedWait)
	} else {
		d.setPhase(PhaseCoalescing)
	}

	batchRefs := make([]string, len(batchEntries))
	for i, e := range batchEntries {
		batchRefs[i] = e.CallRef
	}
	getTurnDurationMS := func() *uint64 {
		var dur *uint64
		_ = d.core.WithState(context.Background(), func(st *host.SessionState) error {
			eff := st.EffectiveLimits(profile)
			if c := st.GetConversation(d.cid); c != nil {
				dur = ResolveTurnDurationMS(mapField(c, "activeBinding"), eff)
			} else {
				dur = eff.TurnDurationMS
			}
			return nil
		})
		return dur
	}

	awaitAllDone := func() <-chan struct{} {
		allDone := make(chan struct{})
		chs := slices.Clone(bctx.doneChs)
		go func() {
			defer close(allDone)
			for _, ch := range chs {
				<-ch
			}
		}()
		return allDone
	}

	abortAndDrain := func() {
		abortBatch()
		if schedTurn != nil {
			_ = schedTurn.Close(context.Background())
		}
		<-awaitAllDone()
	}

	if schedulingEnabled {
		waitCtx, waitCancel := d.deriveCancelContext(ctx)
		defer waitCancel()
		_, waitErr := schedTurn.WaitForRoundWithOptions(waitCtx, scheduler.RoundWaitOptions{
			BatchRefs:  batchRefs,
			IsNonAck:   bctx.isNonAck,
			IsTerminal: bctx.isTerminal,
			IsError:    bctx.isTerminalError,
			RemainingBudget: func() *time.Duration {
				rem, bounded := d.quotaTracker.RemainingDuration(getTurnDurationMS())
				if !bounded {
					return nil
				}
				return &rem
			},
			BatchAbort: batchAbortCh,
			WakeCheck: func() scheduler.BoundaryState {
				return scheduler.BoundaryState{
					HasInterruptiveBoundary: d.hasInterruptiveBoundary(),
					HasWakeableInbox:        d.hasWakeableInbox(),
				}
			},
		})
		commitErr := bctx.getCommitErr()
		if waitErr != nil || commitErr != nil {
			if d.isCancelled() || (commitErr == nil && errors.IsCode(waitErr, "cancelled")) {
				return nil
			}
			abortAndDrain()
			return cmp.Or(commitErr, waitErr)
		}
		if isClosed(batchAbortCh) && !d.isCancelled() {
			<-awaitAllDone()
			if cErr := bctx.getCommitErr(); cErr != nil {
				return cErr
			}
		}
	} else {
		allDone := awaitAllDone()
		waitErr := d.quotaTracker.WaitForWorkWithTurnDuration(
			ctx,
			allDone,
			getTurnDurationMS,
			d.cancelCh(),
			nil,
		)
		commitErr := bctx.getCommitErr()
		if waitErr != nil || commitErr != nil {
			if d.isCancelled() || (commitErr == nil && errors.IsCode(waitErr, "cancelled")) {
				return nil
			}
			abortBatch()
			if schedTurn != nil {
				_ = schedTurn.Close(context.Background())
			}
			<-allDone
			return cmp.Or(commitErr, waitErr)
		}
	}

	if d.isCancelled() {
		return nil
	}
	if cErr := bctx.getCommitErr(); cErr != nil {
		return cErr
	}

	// ==================== PHASE 7: PairReceipts ====================
	d.setPhase(PhasePairReceipts)
	return d.commitBatchReceipts(ctx, turnID, requestID, batchEntries, bctx, schedulingEnabled)
}

func (d *ConversationTurnDriver) admitDomainTool(
	bctx *batchDispatchContext,
	entry BatchEntry,
	rawParsed any,
	tdef *definitions.ToolDefinition,
) {
	if viol, err := tools.ArgumentViolation(tdef.Parameters, rawParsed); err != nil {
		bctx.failImmediately(entry, "invalid-arguments", err.Error(), nil)
		return
	} else if viol != nil {
		bctx.failImmediately(entry, "invalid-arguments", viol.Field+": "+viol.Message, nil)
		return
	}

	preparedArgs := rawParsed
	if tdef.Parse != nil {
		var (
			parsed   any
			parseErr error
		)
		func() {
			defer func() {
				if r := recover(); r != nil {
					parseErr = errors.NewService("invalid-arguments", 400, fmt.Sprintf("tool %q parse panicked: %v", entry.Name, r), nil)
				}
			}()
			parsed, parseErr = tdef.Parse(util.DeepCloneJSON(rawParsed))
		}()
		if parseErr != nil {
			code := "invalid-arguments"
			if se, ok := errors.AsServiceError(parseErr); ok && se.Code != "" {
				code = se.Code
			}
			bctx.failImmediately(entry, code, parseErr.Error(), nil)
			return
		}
		preparedArgs = parsed
	}

	lane := scheduler.ClassifyToolLane(tdef, bctx.profile.ToolScheduling, false)
	if _, isSerial := bctx.serialSet[tdef.Name]; isSerial {
		lane = scheduler.LaneExclusive
	}

	effPolicy := tdef.ApprovalPolicy
	if effPolicy == "" && tdef.DynamicApproval != nil {
		effPolicy = definitions.ApprovalPolicyDynamic
	}
	if effPolicy == "" && bctx.profile.HumanInteraction != nil {
		effPolicy = bctx.profile.HumanInteraction.ApprovalPolicy
		if effPolicy == "" && bctx.profile.HumanInteraction.DynamicApproval != nil {
			effPolicy = definitions.ApprovalPolicyDynamic
		}
	}
	needsApprovalGuard := effPolicy != "" && effPolicy != definitions.ApprovalPolicyNever
	if needsApprovalGuard || lane == scheduler.LaneExclusive {
		bctx.markNonAck(entry.CallRef)
	}

	closeDone := bctx.trackCall()
	bctx.scheduled = append(bctx.scheduled, scheduler.ScheduledCall{
		CallRef: entry.CallRef,
		Lane:    lane,
		Start: func(callCtx context.Context) {
			handedOff := false
			defer func() {
				if !handedOff {
					bctx.unmarkNonAck(entry.CallRef)
					closeDone()
				}
			}()

			if callCtx.Err() != nil || isClosed(bctx.batchAbortCh) || d.isCancelled() {
				if !d.isCancelled() {
					bounded := tools.BoundedErrorReceiptAndRecord("cancelled", "Tool call cancelled before approval evaluation.", nil, definitions.ErrorContentMaxBytes)
					_ = bctx.commitTerminal(entry, CallTerminalUpdate{
						Status:          CallStatusNotExecuted,
						Content:         bounded.Content,
						IsError:         true,
						HasPrepared:     true,
						Prepared:        preparedArgs,
						Error:           bounded.Error,
						DispatchStarted: boolPtr(false),
					})
				}
				return
			}

			// Point 1 atomic pre-dispatch recheck BEFORE approval evaluation.
			var (
				convSnap map[string]any
				preCheck tools.ToolDispatchCheckResult
			)
			_ = d.core.WithState(context.Background(), func(st *host.SessionState) error {
				convSnap = st.GetConversation(d.cid)
				preCheck, _ = d.CheckToolDispatchAllowedLocked(st, bctx.pinnedCore, entry.Name, entry.ToolFingerprint)
				return nil
			})
			if !preCheck.Allowed || preCheck.Def == nil {
				bounded := tools.BoundedErrorReceiptAndRecord(preCheck.Code, preCheck.Message, nil, definitions.ErrorContentMaxBytes)
				_ = bctx.commitTerminal(entry, CallTerminalUpdate{
					Status:          CallStatusNotExecuted,
					Content:         bounded.Content,
					IsError:         true,
					HasPrepared:     true,
					Prepared:        preparedArgs,
					Error:           bounded.Error,
					DispatchStarted: boolPtr(false),
				})
				return
			}
			approvalDef := preCheck.Def

			var parentPtr *string
			if pid := strField(convSnap, "parentId"); pid != "" {
				parentPtr = &pid
			}
			depth, _ := u64Field(convSnap, "depth")
			evalCtx := definitions.ApprovalEvaluationContext{
				SessionID:            d.core.SessionID(),
				ConversationID:       d.cid,
				ParentConversationID: parentPtr,
				Depth:                uint32(depth),
				ProfileKey:           strField(convSnap, "profileKey"),
				ConversationMetadata: cloneMap(mapField(convSnap, "metadata")),
				TurnID:               bctx.turnID,
				CallID:               entry.CallID,
				CallRef:              entry.CallRef,
				Name:                 approvalDef.Name,
			}

			appEvalCtx, appEvalCancel := d.deriveCallContext(surface.WithoutCommitLock(callCtx), bctx.batchAbortCh)
			decision, evalErr := interaction.EvaluateToolApproval(appEvalCtx, bctx.profile, approvalDef, preparedArgs, evalCtx)
			appEvalCancel()

			if callCtx.Err() != nil || isClosed(bctx.batchAbortCh) || d.isCancelled() {
				if !d.isCancelled() {
					bounded := tools.BoundedErrorReceiptAndRecord("cancelled", "Tool call cancelled during approval evaluation.", nil, definitions.ErrorContentMaxBytes)
					_ = bctx.commitTerminal(entry, CallTerminalUpdate{
						Status:          CallStatusNotExecuted,
						Content:         bounded.Content,
						IsError:         true,
						HasPrepared:     true,
						Prepared:        preparedArgs,
						Error:           bounded.Error,
						DispatchStarted: boolPtr(false),
					})
				}
				return
			}
			if evalErr != nil {
				bounded := tools.BoundedErrorReceiptAndRecord("approval-error", evalErr.Error(), nil, definitions.ErrorContentMaxBytes)
				_ = bctx.commitTerminal(entry, CallTerminalUpdate{
					Status:          CallStatusFailed,
					Content:         bounded.Content,
					IsError:         true,
					HasPrepared:     true,
					Prepared:        preparedArgs,
					Error:           bounded.Error,
					DispatchStarted: boolPtr(false),
				})
				return
			}

			switch decision.Status {
			case definitions.ApprovalDecisionDeny:
				bounded := tools.BoundedErrorReceiptAndRecord("approval-denied", decision.Reason, nil, definitions.ErrorContentMaxBytes)
				_ = bctx.commitTerminal(entry, CallTerminalUpdate{
					Status:          CallStatusFailed,
					Content:         interaction.ApprovalDeniedReceipt(decision.Reason),
					IsError:         true,
					HasPrepared:     true,
					Prepared:        preparedArgs,
					Error:           bounded.Error,
					DispatchStarted: boolPtr(false),
				})
				return

			case definitions.ApprovalDecisionRequireApproval:
				exitSuspend := d.enterSuspendPhase()
				hitlGuard := d.quotaTracker.EnterHitlWait()

				var timeoutMS *uint64
				if bctx.profile.HumanInteraction != nil && bctx.profile.HumanInteraction.ApprovalTimeoutMS != nil {
					v := *bctx.profile.HumanInteraction.ApprovalTimeoutMS
					timeoutMS = &v
				}
				payload := map[string]any{
					"toolName":  approvalDef.Name,
					"arguments": util.DeepCloneJSON(preparedArgs),
					"summary":   decision.Summary,
				}
				if len(decision.Metadata) > 0 {
					payload["metadata"] = util.DeepCloneJSON(decision.Metadata)
				}

				interRec, openErr := d.host.Interactions().OpenPending(callCtx, interaction.OpenInteractionRequest{
					ConversationID:  d.cid,
					TurnID:          bctx.turnID,
					CallRef:         entry.CallRef,
					Kind:            records.InteractionKindToolApproval,
					Payload:         payload,
					Profile:         bctx.profile,
					TimeoutMS:       timeoutMS,
					TimeoutBehavior: records.InteractionTimeoutDenyAndFail,
					BuildExtraChanges: func(interactionID string, st *host.SessionState) ([]storage.Change, error) {
						if st.IsConversationClosedOrClosing(d.cid) {
							return nil, errors.NewService("conversation-closed", 409, "", map[string]any{"conversationId": d.cid})
						}
						prepRef, pErr := tools.PersistPreparedArguments(st.ArtifactsDir, preparedArgs)
						if pErr != nil {
							return nil, pErr
						}
						rawExisting, _ := st.Journal.GetRecord(tools.CallKey(entry.CallRef))
						existing := asMap(rawExisting)
						createdAt := strField(existing, "createdAt")
						if createdAt == "" {
							createdAt = util.NowISO()
						}
						replay := strField(existing, "replay")
						if replay == "" {
							replay = tools.ReplayForTool(entry.Def)
						}
						callRec := map[string]any{
							"callRef":         entry.CallRef,
							"callId":          entry.CallID,
							"conversationId":  d.cid,
							"name":            entry.Name,
							"rawArguments":    entry.PersistedRawArguments,
							"prepared":        prepRef,
							"status":          string(CallStatusRunning),
							"replay":          replay,
							"dispatchStarted": false,
							"interactionId":   interactionID,
							"turnId":          bctx.turnID,
							"requestId":       bctx.requestID,
							"createdAt":       createdAt,
						}
						if entry.ToolFingerprint != "" {
							callRec["toolFingerprint"] = entry.ToolFingerprint
						}
						if entry.IsOversized {
							callRec["argumentsOversized"] = true
						}
						if entry.IsOversized || entry.RawArtifactRef != "" {
							callRec["argumentsBytes"] = len(entry.RawArguments)
						} else if existing != nil {
							if ab, ok := existing["argumentsBytes"]; ok && ab != nil {
								callRec["argumentsBytes"] = ab
							}
						}
						if bctx.schedulingEnabled {
							sched := cloneMap(mapField(existing, "schedule"))
							if sched == nil {
								sched = map[string]any{"batchRef": bctx.responseRef, "callId": entry.CallID}
							}
							callRec["schedule"] = sched
						}
						return []storage.Change{tools.CallChange(callRec)}, nil
					},
				})
				if openErr != nil {
					hitlGuard.Release()
					exitSuspend()
					if !errors.IsCode(openErr, "conversation-closed") && !errors.IsCode(openErr, "session-closed") {
						code := "tool-error"
						if se, ok := errors.AsServiceError(openErr); ok && se.Code != "" {
							code = se.Code
						}
						bounded := tools.BoundedErrorReceiptAndRecord(code, "Failed to create tool approval request.", nil, definitions.ErrorContentMaxBytes)
						_ = bctx.commitTerminal(entry, CallTerminalUpdate{
							Status:          CallStatusFailed,
							Content:         bounded.Content,
							IsError:         true,
							HasPrepared:     true,
							Prepared:        preparedArgs,
							Error:           bounded.Error,
							DispatchStarted: boolPtr(false),
						})
					}
					return
				}

				iid := interRec.InteractionID

				// Mark awaiting approval dynamically on SchedulingTurn so WaitForRound never
				// emits a premature interim ACK while approval is pending.
				bctx.schedTurn.MarkAwaitingApproval(entry.CallRef)

				// Atomically release concurrency slot AND spawn tracked approval monitor!
				// If false (scheduler closed concurrently), do NOT set handedOff=true so defer
				// unmarks non-ack and closes doneCh cleanly without deadlocking awaitAllDone!
				spawned := bctx.schedTurn.Scheduler().SuspendAndSpawnApprovalMonitor(entry.CallRef, func(schedMonCtx context.Context) {
					monCtx, monCancel := d.deriveCallContext(schedMonCtx, bctx.batchAbortCh)
					defer monCancel()
					monHandedOff := false
					defer func() {
						if !monHandedOff {
							bctx.schedTurn.ClearAwaitingApproval(entry.CallRef)
							bctx.unmarkNonAck(entry.CallRef)
							closeDone()
						}
					}()

					settled, awaitErr := d.host.Interactions().AwaitResolution(monCtx, iid)
					hitlGuard.Release()
					exitSuspend()
					bctx.schedTurn.ClearAwaitingApproval(entry.CallRef)

					if d.isCancelled() {
						bctx.schedTurn.Scheduler().FinishWithoutSlot(entry.CallRef, scheduler.CallStateNotExecuted, nil)
						return
					}
					if awaitErr != nil || settled == nil {
						// Atomically cancel pending interaction (matching builtins.go:275) so
						// interrupt(cancelRunningTools: true) or timeout leaves zero pending HITL.
						cancelRec, _ := d.host.Interactions().CancelOne(iid, "interrupted")
						if isClosed(bctx.batchAbortCh) {
							settled = nil
						} else if cancelRec != nil && cancelRec.Status != records.InteractionStatusCancelled {
							settled = cancelRec
							awaitErr = nil
						} else {
							settled = cancelRec
						}
					}
					if awaitErr != nil || settled == nil || settled.Status == records.InteractionStatusCancelled || isClosed(bctx.batchAbortCh) {
						bounded := tools.BoundedErrorReceiptAndRecord("cancelled", "Tool approval was cancelled.", nil, definitions.ErrorContentMaxBytes)
						_ = bctx.commitTerminal(entry, CallTerminalUpdate{
							Status:          CallStatusFailed,
							Content:         bounded.Content,
							IsError:         true,
							HasPrepared:     true,
							Prepared:        preparedArgs,
							Error:           bounded.Error,
							InteractionID:   iid,
							DispatchStarted: boolPtr(false),
						})
						bctx.schedTurn.Scheduler().FinishWithoutSlot(entry.CallRef, scheduler.CallStateNotExecuted, nil)
						return
					}

					appOut, appErr := interaction.FormatApprovalOutcome(settled)
					if !appOut.Approved {
						errObj := cloneMap(appOut.ErrorObj)
						if len(errObj) == 0 {
							code := "approval-denied"
							if se, ok := errors.AsServiceError(appErr); ok && se.Code != "" {
								code = se.Code
							}
							bounded := tools.BoundedErrorReceiptAndRecord(code, appOut.Reason, nil, definitions.ErrorContentMaxBytes)
							errObj = bounded.Error
						}
						_ = bctx.commitTerminal(entry, CallTerminalUpdate{
							Status:          CallStatusFailed,
							Content:         appOut.Content,
							IsError:         true,
							HasPrepared:     true,
							Prepared:        preparedArgs,
							Error:           errObj,
							InteractionID:   iid,
							DispatchStarted: boolPtr(false),
						})
						bctx.schedTurn.Scheduler().FinishWithoutSlot(entry.CallRef, scheduler.CallStateNotExecuted, appErr)
						return
					}

					// Approved! Unmark non-ack for parallel tools, re-admit via ResumeApproved.
					if lane != scheduler.LaneExclusive {
						bctx.unmarkNonAck(entry.CallRef)
					}
					resumed := bctx.schedTurn.Scheduler().ResumeApproved(
						entry.CallRef,
						func(approvedCtx context.Context) {
							defer closeDone()
							defer bctx.unmarkNonAck(entry.CallRef)
							d.runDomainBody(approvedCtx, bctx, entry, preparedArgs)
						},
						nil,
						bctx.makeOnNotExecuted(entry, preparedArgs, closeDone, nil),
					)
					if resumed {
						monHandedOff = true
					} else if !d.isCancelled() {
						bounded := tools.BoundedErrorReceiptAndRecord("cancelled", "Scheduler closed before approved tool ran.", nil, definitions.ErrorContentMaxBytes)
						_ = bctx.commitTerminal(entry, CallTerminalUpdate{
							Status:          CallStatusFailed,
							Content:         bounded.Content,
							IsError:         true,
							HasPrepared:     true,
							Prepared:        preparedArgs,
							Error:           bounded.Error,
							InteractionID:   iid,
							DispatchStarted: boolPtr(false),
						})
					}
				})
				if !spawned {
					bctx.schedTurn.ClearAwaitingApproval(entry.CallRef)
					hitlGuard.Release()
					exitSuspend()
					_, _ = d.host.Interactions().CancelOne(iid, "cancelled")
					if !d.isCancelled() {
						bounded := tools.BoundedErrorReceiptAndRecord("cancelled", "Scheduler closed before tool approval wait started.", nil, definitions.ErrorContentMaxBytes)
						_ = bctx.commitTerminal(entry, CallTerminalUpdate{
							Status:          CallStatusNotExecuted,
							Content:         bounded.Content,
							IsError:         true,
							HasPrepared:     true,
							Prepared:        preparedArgs,
							Error:           bounded.Error,
							InteractionID:   iid,
							DispatchStarted: boolPtr(false),
						})
					}
					return
				}
				handedOff = true
				return

			default:
				// Allowed: clear non-ack for parallel tools and run body directly.
				if lane != scheduler.LaneExclusive {
					bctx.unmarkNonAck(entry.CallRef)
				}
				d.runDomainBody(callCtx, bctx, entry, preparedArgs)
			}
		},
		OnNotExecuted: bctx.makeOnNotExecuted(entry, preparedArgs, closeDone, nil),
	})
}

func (d *ConversationTurnDriver) runDomainBody(
	callCtx context.Context,
	bctx *batchDispatchContext,
	entry BatchEntry,
	preparedArgs any,
) {
	if callCtx.Err() != nil || isClosed(bctx.batchAbortCh) || d.isCancelled() {
		if !d.isCancelled() {
			bounded := tools.BoundedErrorReceiptAndRecord("cancelled", "Tool call cancelled before execution started.", nil, definitions.ErrorContentMaxBytes)
			_ = bctx.commitTerminal(entry, CallTerminalUpdate{
				Status:          CallStatusNotExecuted,
				Content:         bounded.Content,
				IsError:         true,
				HasPrepared:     true,
				Prepared:        preparedArgs,
				Error:           bounded.Error,
				DispatchStarted: boolPtr(false),
			})
		}
		return
	}

	// Point 2 atomic pre-dispatch recheck + `dispatchStarted = true` + `InFlightCallLease`
	// ALL inside ONE commit-lock critical section!
	var (
		liveDef      *definitions.ToolDefinition
		execLease    *surface.InFlightCallLease
		convSnap     map[string]any
		artifactsDir string
		bgMgr        *scheduler.BackgroundTaskManager
		blockedCode  string
		blockedMsg   string
		closedAbort  bool
	)
	err := d.core.WithState(context.Background(), func(st *host.SessionState) error {
		if st.IsConversationClosedOrClosing(d.cid) {
			closedAbort = true
			return nil
		}
		artifactsDir = st.ArtifactsDir
		bgMgr = st.Background
		chk, execToken := d.CheckToolDispatchAllowedLocked(st, bctx.pinnedCore, entry.Name, entry.ToolFingerprint)
		if !chk.Allowed || chk.Def == nil {
			blockedCode = chk.Code
			blockedMsg = chk.Message
			return nil
		}
		prepRef, pErr := tools.PersistPreparedArguments(st.ArtifactsDir, preparedArgs)
		if pErr != nil {
			return pErr
		}
		rawBase, _ := st.Journal.GetRecord(tools.CallKey(entry.CallRef))
		base := asMap(rawBase)
		if base == nil {
			base = map[string]any{
				"callRef":        entry.CallRef,
				"callId":         entry.CallID,
				"conversationId": d.cid,
				"name":           entry.Name,
				"rawArguments":   entry.PersistedRawArguments,
				"status":         string(CallStatusRunning),
				"turnId":         bctx.turnID,
				"requestId":      bctx.requestID,
				"createdAt":      util.NowISO(),
			}
		} else {
			base = cloneMap(base)
		}
		base["prepared"] = prepRef
		base["replay"] = tools.ReplayForTool(chk.Def)
		base["dispatchStarted"] = true
		if _, err := d.core.CommitWithTimelineLocked(st, []storage.Change{
			tools.CallChange(base),
		}, host.CommitOptions{}); err != nil {
			return err
		}
		if st.InFlightTools != nil {
			execLease = st.InFlightTools.Register(chk.Def.Name, execToken)
		}
		liveDef = chk.Def
		convSnap = st.GetConversation(d.cid)
		return nil
	})
	if err != nil || closedAbort {
		if execLease != nil {
			execLease.Release()
		}
		if err != nil {
			bctx.recordCommitErr(err)
		}
		return
	}
	if blockedCode != "" || liveDef == nil {
		if execLease != nil {
			execLease.Release()
		}
		bounded := tools.BoundedErrorReceiptAndRecord(blockedCode, blockedMsg, nil, definitions.ErrorContentMaxBytes)
		_ = bctx.commitTerminal(entry, CallTerminalUpdate{
			Status:          CallStatusNotExecuted,
			Content:         bounded.Content,
			IsError:         true,
			HasPrepared:     true,
			Prepared:        preparedArgs,
			Error:           bounded.Error,
			DispatchStarted: boolPtr(false),
		})
		return
	}

	d.addActiveToolRef(entry.CallRef)
	defer d.removeActiveToolRef(entry.CallRef)

	var parentPtr *string
	if pid := strField(convSnap, "parentId"); pid != "" {
		parentPtr = &pid
	}
	depth, _ := u64Field(convSnap, "depth")
	profileKey := strField(convSnap, "profileKey")
	convMeta := cloneMap(mapField(convSnap, "metadata"))

	emitToolProgress := func(summary string) {
		bounded := util.TruncateUTF8Codepoints(summary, 512)
		d.core.EmitTransientIfOpen(map[string]any{
			"type":           "tool_progress",
			"conversationId": d.cid,
			"turnId":         bctx.turnID,
			"callRef":        entry.CallRef,
			"name":           liveDef.Name,
			"summary":        bounded,
			"progress":       bounded,
		})
	}

	// Background-eligible domain tool.
	if liveDef.Background != nil && bgMgr != nil {
		fgMS, lifeMS, allowDetach, bgKind := scheduler.ResolveToolBackgroundPolicy(liveDef.Background, bctx.profile.Background)
		startedBG, bgErr := bgMgr.Start(scheduler.BackgroundStartRequest{
			TaskID:              entry.CallRef,
			ConversationID:      d.cid,
			TurnID:              bctx.turnID,
			ToolName:            liveDef.Name,
			AllowDetach:         allowDetach,
			ForegroundTimeoutMS: fgMS,
			MaxLifetimeMS:       lifeMS,
			Kind:                bgKind,
			// Wire WatchStream emission ONLY in OnProgress (bgCtx.ReportProgress invokes OnProgress once).
			OnProgress: emitToolProgress,
			Work: func(bgCtx scheduler.BackgroundWorkContext) (any, error) {
				// Hold execLease across the ENTIRE background task lifetime so UpdateSurface.Retired
				// never resolves prematurely on foreground handoff!
				defer func() {
					if execLease != nil {
						execLease.Release()
					}
				}()
				tctx := definitions.ToolContext{
					SessionID:            d.core.SessionID(),
					ConversationID:       d.cid,
					ParentConversationID: parentPtr,
					Depth:                uint32(depth),
					ProfileKey:           profileKey,
					ConversationMetadata: cloneMap(convMeta),
					TurnID:               bctx.turnID,
					CallID:               entry.CallID,
					CallRef:              entry.CallRef,
					Name:                 liveDef.Name,
					ExpiresAt:            bgCtx.ExpiresAt,
					Heartbeat:            func() {},
					ReportProgress:       bgCtx.ReportProgress,
					Ready:                bgCtx.Ready,
				}
				return liveDef.Execute(surface.WithoutCommitLock(bgCtx.Ctx), util.DeepCloneJSON(preparedArgs), tctx)
			},
		})
		if bgErr != nil {
			if execLease != nil {
				execLease.Release()
			}
			code := "background-capacity"
			if se, ok := errors.AsServiceError(bgErr); ok && se.Code != "" {
				code = se.Code
			}
			bounded := tools.BoundedErrorReceiptAndRecord(code, bgErr.Error(), nil, definitions.ErrorContentMaxBytes)
			_ = bctx.commitTerminal(entry, CallTerminalUpdate{
				Status:          CallStatusFailed,
				Content:         bounded.Content,
				IsError:         true,
				HasPrepared:     true,
				Prepared:        preparedArgs,
				Error:           bounded.Error,
				DispatchStarted: boolPtr(true),
			})
			return
		}

		fgCtx, fgCancel := d.deriveCallContext(callCtx, bctx.batchAbortCh)
		fg := startedBG.WaitForeground(fgCtx)
		fgCancel()

		if fgCtx.Err() != nil && fg.Kind != scheduler.ForegroundFinished && fg.Kind != scheduler.ForegroundHandoff && fg.Kind != scheduler.ForegroundReady {
			_ = bgMgr.CancelTask(context.Background(), entry.CallRef)
			if !d.isCancelled() {
				isUncertain := tools.ReplayForTool(liveDef) != "safe"
				code := "cancelled"
				msg := `Tool "` + liveDef.Name + `" was cancelled.`
				if isUncertain {
					code = "result-unknown"
					msg = `Tool "` + liveDef.Name + `" was cancelled after dispatch started; external effect is uncertain.`
				}
				bounded := tools.BoundedErrorReceiptAndRecord(code, msg, nil, definitions.ErrorContentMaxBytes)
				errObj := cloneMap(bounded.Error)
				if isUncertain {
					errObj["effectUncertain"] = true
				}
				_ = bctx.commitTerminal(entry, CallTerminalUpdate{
					Status:          CallStatusFailed,
					Content:         bounded.Content,
					IsError:         true,
					HasPrepared:     true,
					Prepared:        preparedArgs,
					Error:           errObj,
					DispatchStarted: boolPtr(true),
					EffectUncertain: isUncertain,
				})
			}
			return
		}

		switch fg.Kind {
		case scheduler.ForegroundFinished:
			d.commitDomainSuccess(bctx, entry, liveDef, preparedArgs, fg.Value, CallStatusSucceeded, artifactsDir)
		case scheduler.ForegroundHandoff:
			startedBG.Publish()
			raw, _ := util.MarshalNoEscape(map[string]any{"status": "backgrounded", "taskId": entry.CallRef})
			_ = bctx.commitTerminal(entry, CallTerminalUpdate{
				Status:          CallStatusBackgrounded,
				Content:         string(raw),
				IsError:         false,
				HasPrepared:     true,
				Prepared:        preparedArgs,
				DispatchStarted: boolPtr(true),
			})
		case scheduler.ForegroundReady:
			startedBG.Publish()
			// Service tool remains running in the background: status is ALWAYS "backgrounded"
			// (never "succeeded") and reports taskId when omitted from the ready payload.
			readyVal := fg.Value
			if readyVal == nil {
				readyVal = map[string]any{"status": "ready", "taskId": entry.CallRef}
			} else if liveDef.ToModel == nil && liveDef.ToModelParts == nil {
				if m, ok := readyVal.(map[string]any); ok {
					if _, hasTaskID := m["taskId"]; !hasTaskID {
						cp := cloneMap(m)
						cp["taskId"] = entry.CallRef
						readyVal = cp
					}
				}
			}
			d.commitDomainSuccess(bctx, entry, liveDef, preparedArgs, readyVal, CallStatusBackgrounded, artifactsDir)
		default:
			code := fg.Code
			if code == "" {
				code = "tool-error"
			}
			msg := fg.Message
			if msg == "" {
				msg = `Tool "` + liveDef.Name + `" failed.`
			}
			bounded := tools.BoundedErrorReceiptAndRecord(code, msg, nil, definitions.ErrorContentMaxBytes)
			_ = bctx.commitTerminal(entry, CallTerminalUpdate{
				Status:          CallStatusFailed,
				Content:         bounded.Content,
				IsError:         true,
				HasPrepared:     true,
				Prepared:        preparedArgs,
				Error:           bounded.Error,
				DispatchStarted: boolPtr(true),
			})
		}
		return
	}

	// Standard domain tool with Tier 2 isolated ToolWatchdog + Heartbeat() + ReportProgress().
	// Release execLease here ONLY on early exit before the execution goroutine starts; once
	// spawned, ownership transfers to the goroutine so UpdateSurfaceResult.Retired cannot
	// resolve before a timed-out/cancelled Execute handler actually returns.
	leaseTransferred := false
	defer func() {
		if !leaseTransferred && execLease != nil {
			execLease.Release()
		}
	}()

	parentExecCtx, parentExecCancel := d.deriveCallContext(callCtx, bctx.batchAbortCh)
	defer parentExecCancel()
	watchdog := NewToolWatchdog(parentExecCtx, bctx.limits.ToolExecutionTimeoutMS)
	defer watchdog.Dispose()

	tctx := definitions.ToolContext{
		SessionID:            d.core.SessionID(),
		ConversationID:       d.cid,
		ParentConversationID: parentPtr,
		Depth:                uint32(depth),
		ProfileKey:           profileKey,
		ConversationMetadata: convMeta,
		TurnID:               bctx.turnID,
		CallID:               entry.CallID,
		CallRef:              entry.CallRef,
		Name:                 liveDef.Name,
		Heartbeat:            watchdog.Heartbeat,
		ReportProgress:       emitToolProgress,
	}

	type execRes struct {
		val any
		err error
	}
	resCh := make(chan execRes, 1)
	leaseTransferred = true
	go func(lease *surface.InFlightCallLease) {
		defer func() {
			if lease != nil {
				lease.Release()
			}
		}()
		var (
			v any
			e error
		)
		func() {
			defer func() {
				if r := recover(); r != nil {
					e = errors.NewService("tool-error", 500, fmt.Sprintf("tool %q panicked: %v", liveDef.Name, r), nil)
				}
			}()
			v, e = liveDef.Execute(surface.WithoutCommitLock(watchdog.Context()), util.DeepCloneJSON(preparedArgs), tctx)
		}()
		resCh <- execRes{val: v, err: e}
	}(execLease)

	var res execRes
	select {
	case res = <-resCh:
	case <-watchdog.Context().Done():
		if watchdog.TimedOut() {
			res.err = errors.NewService("tool-timeout", 408, `Tool "`+liveDef.Name+`" exceeded toolExecutionTimeoutMs.`, nil)
		} else {
			res.err = errors.NewService("cancelled", 499, "", nil)
		}
	}

	timedOut := watchdog.TimedOut()
	watchdog.Dispose()
	if d.isCancelled() {
		return
	}

	if res.err == nil {
		d.commitDomainSuccess(bctx, entry, liveDef, preparedArgs, res.val, CallStatusSucceeded, artifactsDir)
		return
	}

	abortedByCall := callCtx.Err() != nil || isClosed(bctx.batchAbortCh)
	isUncertain := (timedOut || abortedByCall) && tools.ReplayForTool(liveDef) != "safe"
	code := "tool-error"
	msg := res.err.Error()
	switch {
	case timedOut:
		code = "tool-timeout"
		msg = `Tool "` + liveDef.Name + `" exceeded toolExecutionTimeoutMs.`
	case abortedByCall:
		if isUncertain {
			code = "result-unknown"
			msg = `Tool "` + liveDef.Name + `" was cancelled after dispatch started; external effect is uncertain.`
		} else {
			code = "cancelled"
			msg = `Tool "` + liveDef.Name + `" was cancelled.`
		}
	default:
		if se, ok := errors.AsServiceError(res.err); ok && se.Code != "" {
			code = se.Code
		}
		if msg == "" {
			msg = `Tool "` + liveDef.Name + `" failed.`
		}
	}

	bounded := tools.BoundedErrorReceiptAndRecord(code, msg, nil, definitions.ErrorContentMaxBytes)
	errObj := cloneMap(bounded.Error)
	if isUncertain {
		errObj["effectUncertain"] = true
	}
	_ = bctx.commitTerminal(entry, CallTerminalUpdate{
		Status:          CallStatusFailed,
		Content:         bounded.Content,
		IsError:         true,
		HasPrepared:     true,
		Prepared:        preparedArgs,
		Error:           errObj,
		DispatchStarted: boolPtr(true),
		EffectUncertain: isUncertain,
	})
}

func (d *ConversationTurnDriver) commitDomainSuccess(
	bctx *batchDispatchContext,
	entry BatchEntry,
	liveDef *definitions.ToolDefinition,
	preparedArgs any,
	rawValue any,
	status CallStatus,
	artifactsDir string,
) {
	ev, evErr := tools.StoreEvidence(artifactsDir, d.core.SessionID(), entry.CallRef, rawValue)
	if evErr != nil {
		code := "tool-error"
		if se, ok := errors.AsServiceError(evErr); ok && se.Code != "" {
			code = se.Code
		}
		bounded := tools.BoundedErrorReceiptAndRecord(code, "Failed to store tool evidence.", nil, definitions.ErrorContentMaxBytes)
		_ = bctx.commitTerminal(entry, CallTerminalUpdate{
			Status:          CallStatusFailed,
			Content:         bounded.Content,
			IsError:         true,
			HasPrepared:     true,
			Prepared:        preparedArgs,
			Error:           bounded.Error,
			DispatchStarted: boolPtr(true),
		})
		return
	}

	proj, projErr := tools.ProjectToolResult(
		liveDef,
		rawValue,
		bctx.effectiveLimit,
		artifactsDir,
		d.core.SessionID(),
		entry.CallRef,
	)
	if projErr != nil {
		code := "tool-error"
		if se, ok := errors.AsServiceError(projErr); ok && se.Code != "" {
			code = se.Code
		}
		bounded := tools.BoundedErrorReceiptAndRecord(code, projErr.Error(), nil, definitions.ErrorContentMaxBytes)
		_ = bctx.commitTerminal(entry, CallTerminalUpdate{
			Status:          CallStatusFailed,
			Content:         bounded.Content,
			IsError:         true,
			HasPrepared:     true,
			Prepared:        preparedArgs,
			Evidence:        &ev,
			Error:           bounded.Error,
			DispatchStarted: boolPtr(true),
		})
		return
	}

	_ = bctx.commitTerminal(entry, CallTerminalUpdate{
		Status:          status,
		Content:         proj.Content,
		Parts:           proj.Parts,
		IsError:         false,
		HasPrepared:     true,
		Prepared:        preparedArgs,
		Evidence:        &ev,
		Continuation:    proj.Continuation,
		DispatchStarted: boolPtr(true),
	})
}

// commitBatchReceipts commits Phase 7 PairReceipts in exact original declaration order,
// chunking sibling ACK `call:<ref>` updates (`<= 512 KiB` per chunk) whenever the combined
// row exceeds `768 KiB`, and atomically marking `observedByDelegator = true` for succeeded
// non-timeout/non-cancelled `conversation_observe` receipts.
func (d *ConversationTurnDriver) commitBatchReceipts(
	ctx context.Context,
	turnID string,
	requestID string,
	batchEntries []BatchEntry,
	bctx *batchDispatchContext,
	schedulingEnabled bool,
) error {
	// Also bound early-aborted commitTerminal in runDomainBody: check line right above Point 2.
	// Merge deferred `observedByDelegator` mutations atomically into the PairReceipts batch!
	deferredObserved := bctx.snapshotObservedChanges()
	bctx.mu.Lock()
	termSnap := maps.Clone(bctx.terminal)
	bctx.mu.Unlock()

	return d.core.WithState(ctx, func(st *host.SessionState) error {
		conv := st.GetConversation(d.cid)
		if conv == nil || st.IsConvRecordClosedOrClosing(d.cid, conv) {
			return nil
		}

		var (
			ackCallChanges     []storage.Change
			msgAndConvChanges  []storage.Change
			observeItemsToMark []collaboration.ObserveItem
		)
		cursor, _ := u64Field(conv, "messageCount")
		stamp := util.NowISO()

		for _, entry := range batchEntries {
			if term, ok := termSnap[entry.CallRef]; ok {
				msg := map[string]any{
					"index":     cursor,
					"role":      "tool",
					"content":   term.Content,
					"callRef":   entry.CallRef,
					"callId":    entry.CallID,
					"name":      entry.Name,
					"isError":   term.IsError,
					"turnId":    turnID,
					"requestId": requestID,
					"createdAt": stamp,
				}
				if len(term.Parts) > 0 && !term.IsError {
					msg["parts"] = storedPartsToAnySlice(term.Parts)
				}
				msgAndConvChanges = append(msgAndConvChanges, messageChange(d.cid, msg))
				cursor++

				// Collect observe items from succeeded non-timeout/non-cancelled conversation_observe receipts
				// as fallback if any were not already deferred via ExecuteObserve.ObservedChanges.
				if len(deferredObserved) == 0 && entry.Name == "conversation_observe" && !term.IsError {
					var obsRes collaboration.ObserveResult
					if json.Unmarshal([]byte(term.Content), &obsRes) == nil &&
						obsRes.Reason != collaboration.ObserveReasonTimeout &&
						obsRes.Reason != collaboration.ObserveReasonBoundary &&
						obsRes.Reason != "cancelled" {
						observeItemsToMark = append(observeItemsToMark, obsRes.Conversations...)
					}
				}
				continue
			}

			// Still running under async scheduling: emit compact ACK (`running` | `queued`).
			rawCallAny, _ := st.Journal.GetRecord(tools.CallKey(entry.CallRef))
			rawCall := asMap(rawCallAny)
			ack := "queued"
			if boolField(rawCall, "dispatchStarted") {
				ack = "running"
			}
			ackContent, _ := util.MarshalNoEscape(map[string]any{"status": ack})
			if schedulingEnabled && rawCall != nil {
				sched := cloneMap(mapField(rawCall, "schedule"))
				if sched == nil {
					sched = map[string]any{
						"batchRef": bctx.responseRef,
						"callId":   entry.CallID,
					}
				}
				updCall := cloneMap(rawCall)
				sched["ack"] = ack
				updCall["schedule"] = sched
				ackCallChanges = append(ackCallChanges, tools.CallChange(updCall))
			}
			if bctx.schedTurn != nil {
				bctx.schedTurn.MarkAckSent(entry.CallRef, ack)
			}
			msgAndConvChanges = append(msgAndConvChanges, messageChange(d.cid, map[string]any{
				"index":     cursor,
				"role":      "tool",
				"content":   string(ackContent),
				"callRef":   entry.CallRef,
				"callId":    entry.CallID,
				"name":      entry.Name,
				"isError":   false,
				"turnId":    turnID,
				"requestId": requestID,
				"createdAt": stamp,
			}))
			cursor++
		}

		// Atomically mark `observedByDelegator = true` for observed delegations in this PairReceipts commit!
		if len(deferredObserved) > 0 {
			for _, ch := range deferredObserved {
				upsertChange(&msgAndConvChanges, ch)
			}
		} else if len(observeItemsToMark) > 0 {
			obsChanges, err := collaboration.MarkObservedDelegationsChanges(st.Journal, d.cid, turnID, observeItemsToMark)
			if err != nil {
				return err
			}
			for _, ch := range obsChanges {
				upsertChange(&msgAndConvChanges, ch)
			}
		}

		updConv := cloneMap(conv)
		updConv["messageCount"] = cursor
		updConv["updatedAt"] = stamp
		msgAndConvChanges = append(msgAndConvChanges, conversationChange(updConv))

		ackBytes := 0
		for _, ch := range ackCallChanges {
			ackBytes += encodedChangeLen(ch) + 1
		}
		msgConvBytes := 0
		for _, ch := range msgAndConvChanges {
			msgConvBytes += encodedChangeLen(ch) + 1
		}

		if len(ackCallChanges) == 0 || ackBytes+msgConvBytes <= pairReceiptsRowCapBytes {
			combined := make([]storage.Change, 0, len(ackCallChanges)+len(msgAndConvChanges))
			combined = append(combined, ackCallChanges...)
			combined = append(combined, msgAndConvChanges...)
			_, err := d.core.CommitWithTimelineLocked(st, combined, host.CommitOptions{})
			return err
		}

		// Chunk sibling ACK `call:<ref>` updates (<= 512 KiB per chunk) inside the same commit lock
		// immediately prior to committing paired `role: "tool"` messages + conversation update.
		var chunk []storage.Change
		chunkBytes := 0
		for _, ch := range ackCallChanges {
			sz := encodedChangeLen(ch) + 1
			if len(chunk) > 0 && chunkBytes+sz > pairReceiptsAckChunkCap {
				if _, err := d.core.CommitWithTimelineLocked(st, chunk, host.CommitOptions{}); err != nil {
					return err
				}
				chunk = chunk[:0]
				chunkBytes = 0
			}
			chunk = append(chunk, ch)
			chunkBytes += sz
		}
		if len(chunk) > 0 {
			if _, err := d.core.CommitWithTimelineLocked(st, chunk, host.CommitOptions{}); err != nil {
				return err
			}
		}
		_, err := d.core.CommitWithTimelineLocked(st, msgAndConvChanges, host.CommitOptions{})
		return err
	})
}
