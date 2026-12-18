package collaboration

import (
	"cmp"
	"context"
	"slices"
	"strings"
	"time"

	"github.com/LordCasser/solaris-agent/go/v2/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/host"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/taskboard"
	"github.com/LordCasser/solaris-agent/go/v2/internal/storage"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

const (
	// DefaultObserveTimeoutMS is the default wait timeout for `conversation_observe({ wait: true })`.
	DefaultObserveTimeoutMS uint64 = 30_000
	// MaxObserveTimeoutMS is the maximum permitted wait timeout (1 hour).
	MaxObserveTimeoutMS uint64 = 3_600_000
)

var observeArgumentKeys = []string{
	"conversationIds",
	"wait",
	"timeoutMs",
}

// ObserveArgs holds validated arguments for the built-in `conversation_observe` tool.
type ObserveArgs struct {
	ConversationIDs []string
	Wait            bool
	TimeoutMS       uint64
}

// ObserveWakeReason identifies why `conversation_observe` returned.
type ObserveWakeReason string

const (
	ObserveReasonSnapshot   ObserveWakeReason = "snapshot"
	ObserveReasonSettled    ObserveWakeReason = "settled"
	ObserveReasonReparented ObserveWakeReason = "reparented"
	ObserveReasonInbox      ObserveWakeReason = "inbox"
	ObserveReasonBoundary   ObserveWakeReason = "boundary"
	ObserveReasonTimeout    ObserveWakeReason = "timeout"
)

// ObserveItem is the zero-sampling structured snapshot of one conversation returned by `conversation_observe`.
type ObserveItem struct {
	ConversationID       string                    `json:"conversationId"`
	ParentID             *string                   `json:"parentId"`
	ProfileKey           string                    `json:"profileKey"`
	Retention            string                    `json:"retention"`
	Model                string                    `json:"model"`
	Effort               string                    `json:"effort,omitempty"`
	Lifecycle            string                    `json:"lifecycle"`
	AcceptsSend          bool                      `json:"acceptsSend"`
	ClosedAt             string                    `json:"closedAt,omitempty"`
	PauseReason          string                    `json:"pauseReason,omitempty"`
	PauseNote            string                    `json:"pauseNote,omitempty"`
	ActiveTurnID         *string                   `json:"activeTurnId"`
	LastTurnID           string                    `json:"lastTurnId,omitempty"`
	LastTurnStatus       string                    `json:"lastTurnStatus,omitempty"`
	LastTurnOutput       any                       `json:"lastTurnOutput,omitempty"`
	LastTurnError        map[string]any            `json:"lastTurnError,omitempty"`
	LastAssistantPreview string                    `json:"lastAssistantPreview,omitempty"`
	ActiveHeadline       *string                   `json:"activeHeadline,omitempty"`
	TaskBoard            *records.TaskBoardSummary `json:"taskBoard,omitempty"`
}

// MarshalJSON omits `activeHeadline` when no TaskBoard is visible (`TaskBoard == nil`),
// while emitting explicit `"activeHeadline": null` whenever a visible TaskBoard has no
// `in_progress` item.
func (it ObserveItem) MarshalJSON() ([]byte, error) {
	type observeItemBase struct {
		ConversationID       string         `json:"conversationId"`
		ParentID             *string        `json:"parentId"`
		ProfileKey           string         `json:"profileKey"`
		Retention            string         `json:"retention"`
		Model                string         `json:"model"`
		Effort               string         `json:"effort,omitempty"`
		Lifecycle            string         `json:"lifecycle"`
		AcceptsSend          bool           `json:"acceptsSend"`
		ClosedAt             string         `json:"closedAt,omitempty"`
		PauseReason          string         `json:"pauseReason,omitempty"`
		PauseNote            string         `json:"pauseNote,omitempty"`
		ActiveTurnID         *string        `json:"activeTurnId"`
		LastTurnID           string         `json:"lastTurnId,omitempty"`
		LastTurnStatus       string         `json:"lastTurnStatus,omitempty"`
		LastTurnOutput       any            `json:"lastTurnOutput,omitempty"`
		LastTurnError        map[string]any `json:"lastTurnError,omitempty"`
		LastAssistantPreview string         `json:"lastAssistantPreview,omitempty"`
	}
	base := observeItemBase{
		ConversationID:       it.ConversationID,
		ParentID:             it.ParentID,
		ProfileKey:           it.ProfileKey,
		Retention:            it.Retention,
		Model:                it.Model,
		Effort:               it.Effort,
		Lifecycle:            it.Lifecycle,
		AcceptsSend:          it.AcceptsSend,
		ClosedAt:             it.ClosedAt,
		PauseReason:          it.PauseReason,
		PauseNote:            it.PauseNote,
		ActiveTurnID:         it.ActiveTurnID,
		LastTurnID:           it.LastTurnID,
		LastTurnStatus:       it.LastTurnStatus,
		LastTurnOutput:       it.LastTurnOutput,
		LastTurnError:        it.LastTurnError,
		LastAssistantPreview: it.LastAssistantPreview,
	}
	if it.TaskBoard == nil {
		return util.MarshalNoEscape(base)
	}
	type observeItemWithBoard struct {
		observeItemBase
		ActiveHeadline *string                   `json:"activeHeadline"`
		TaskBoard      *records.TaskBoardSummary `json:"taskBoard"`
	}
	return util.MarshalNoEscape(observeItemWithBoard{
		observeItemBase: base,
		ActiveHeadline:  it.ActiveHeadline,
		TaskBoard:       it.TaskBoard,
	})
}

// ObserveResult is the structured JSON receipt returned by `conversation_observe`.
type ObserveResult struct {
	Reason          ObserveWakeReason `json:"reason"`
	Conversations   []ObserveItem     `json:"conversations"`
	ObservedChanges []storage.Change  `json:"-"`
}

// ObserveOptions supplies caller identity, optional pre-acquired wait lease, external boundary hooks,
// and whether `observedByDelegator` mutations should be deferred for atomic PairReceipts commit.
type ObserveOptions struct {
	CallerID            string
	CallerTurnID        string
	PreAcquiredLease    *WaitLease
	HasExternalBoundary func() bool
	BoundaryNotifyCh    func() <-chan struct{}
	// DeferObservedCommit returns computed `MarkObservedDelegationsChanges` on
	// `ObserveResult.ObservedChanges` instead of committing them inside ExecuteObserve
	// so callers (e.g. PairReceipts) can commit them atomically with the tool receipt.
	DeferObservedCommit bool
}

// ParseObserveArgs strictly validates `conversation_observe` arguments.
func ParseObserveArgs(raw any) (ObserveArgs, error) {
	obj, ok := raw.(map[string]any)
	if !ok || obj == nil {
		return ObserveArgs{}, errors.NewService("invalid-arguments", 400, "", nil)
	}
	if err := util.OnlyKeys(obj, observeArgumentKeys, "invalid-arguments"); err != nil {
		return ObserveArgs{}, err
	}

	args := ObserveArgs{
		TimeoutMS: DefaultObserveTimeoutMS,
	}

	if rawIDs, exists := obj["conversationIds"]; exists {
		var list []string
		switch arr := rawIDs.(type) {
		case []string:
			list = arr
		case []any:
			list = make([]string, len(arr))
			for i, item := range arr {
				s, ok := item.(string)
				if !ok {
					return ObserveArgs{}, errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "conversationIds"})
				}
				list[i] = s
			}
		default:
			return ObserveArgs{}, errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "conversationIds"})
		}
		if len(list) == 0 {
			return ObserveArgs{}, errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "conversationIds"})
		}
		seen := make(map[string]struct{}, len(list))
		dedup := make([]string, 0, len(list))
		for _, id := range list {
			trimmed := strings.TrimSpace(id)
			if trimmed == "" {
				return ObserveArgs{}, errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "conversationIds"})
			}
			if _, dup := seen[trimmed]; !dup {
				seen[trimmed] = struct{}{}
				dedup = append(dedup, trimmed)
			}
		}
		args.ConversationIDs = dedup
	}

	if rawWait, exists := obj["wait"]; exists {
		b, ok := rawWait.(bool)
		if !ok {
			return ObserveArgs{}, errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "wait"})
		}
		args.Wait = b
	}

	if rawTimeout, exists := obj["timeoutMs"]; exists {
		n, ok := util.ParseSafeNonNegInt(rawTimeout)
		if !ok || n < 1 || n > MaxObserveTimeoutMS {
			return ObserveArgs{}, errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "timeoutMs"})
		}
		args.TimeoutMS = n
	}

	return args, nil
}

// ResolveObserveTargets resolves the ordered list of target conversation IDs for `conversation_observe`:
// explicit `requested` IDs if non-empty, otherwise all direct children of callerID sorted deterministically
// by `(createdAt ASC, conversationId ASC)`.
func ResolveObserveTargets(ws map[string]any, callerID string, requested []string) []string {
	if len(requested) > 0 {
		return slices.Clone(requested)
	}
	children := ChildrenOfInRecords(ws, callerID, true)
	out := make([]string, 0, len(children))
	for _, ch := range children {
		if cid := strField(ch, "conversationId"); cid != "" {
			out = append(out, cid)
		}
	}
	return out
}

// SnapshotObserveItem constructs the zero-sampling ObserveItem for targetID as seen by callerID:
//   - `acceptsSend` is false whenever targetID is `closed` OR inside an in-memory/durable `subtree-close` barrier;
//   - `lastTurnId` / `lastTurnStatus` / `lastTurnOutput` / `lastTurnError` use O(1) TurnMeta index + at most 1 pread;
//   - `lastAssistantPreview` reads at most 1 assistant message via ActiveConversationMessagesMeta;
//   - `taskBoard` & `activeHeadline` are attached ONLY when `taskboard.CanReadConversationTaskBoard` authorizes callerID.
func SnapshotObserveItem(st *host.SessionState, callerID, targetID string) (*ObserveItem, bool) {
	if st == nil || st.Journal == nil || targetID == "" {
		return nil, false
	}
	conv := st.GetConversation(targetID)
	if conv == nil {
		return nil, false
	}
	ws := st.Journal.WorkingSet()

	var parentPtr *string
	if pid := strField(conv, "parentId"); pid != "" {
		parentPtr = &pid
	}
	var activeTurnPtr *string
	if tid := strField(conv, "activeTurnId"); tid != "" {
		activeTurnPtr = &tid
	}

	profileKey := strField(conv, "profileKey")
	var targetProfile *definitions.ProfileDefinition
	var callerProfile *definitions.ProfileDefinition
	if st.Surface != nil {
		targetProfile = st.Surface.ProfileMap[profileKey]
		if callerConv := st.GetConversation(callerID); callerConv != nil {
			callerProfile = st.Surface.ProfileMap[strField(callerConv, "profileKey")]
		}
	}

	model, effortPtr, _ := EffectiveBindingValues(conv, targetProfile)
	effortStr := ""
	if effortPtr != nil {
		effortStr = *effortPtr
	}

	item := &ObserveItem{
		ConversationID: targetID,
		ParentID:       parentPtr,
		ProfileKey:     profileKey,
		Retention:      cmp.Or(strField(conv, "retention"), string(definitions.RetentionPersistent)),
		Model:          model,
		Effort:         effortStr,
		Lifecycle:      strField(conv, "lifecycle"),
		AcceptsSend:    !st.IsConvRecordClosedOrClosing(targetID, conv),
		ClosedAt:       strField(conv, "closedAt"),
		PauseReason:    strField(conv, "pauseReason"),
		PauseNote:      strField(conv, "pauseNote"),
		ActiveTurnID:   activeTurnPtr,
	}

	// Latest turn summary via SecondaryMetaIndex + shallow single-record read.
	if turnKey, turnSeq, turnMeta, found := st.Journal.FindLastTurnMeta(targetID, nil); found && turnMeta != nil {
		item.LastTurnID = turnMeta.TurnID
		item.LastTurnStatus = turnMeta.Status
		if rawTurn, err := st.Journal.ReadRecordAtSeq(turnSeq, turnKey); err == nil {
			if tObj, ok := rawTurn.(map[string]any); ok && tObj != nil {
				if outVal, exists := tObj["output"]; exists && outVal != nil {
					item.LastTurnOutput = util.DeepCloneJSON(outVal)
				}
				if errObj, ok := tObj["error"].(map[string]any); ok && errObj != nil {
					item.LastTurnError = cloneMap(errObj)
				}
			}
		}
	}

	// Latest assistant preview via ActiveConversationMessagesMeta backwards scan (at most 1 shallow pread).
	slots := st.Journal.ActiveConversationMessagesMeta(targetID)
	for i := len(slots) - 1; i >= 0; i-- {
		if slots[i].Meta.Role != "assistant" {
			continue
		}
		if msg, err := st.Journal.ReadMessageAtSeq(targetID, slots[i].Meta.Index, slots[i].Seq); err == nil && msg != nil {
			if preview := extractAssistantPreview(msg); preview != "" {
				item.LastAssistantPreview = preview
			}
		}
		break
	}

	// TaskBoard summary subject to strict topological visibility isolation.
	if callerID == "" || taskboard.CanReadConversationTaskBoard(
		callerID,
		targetID,
		callerProfile,
		targetProfile,
		func(ancestorID, descendantID string) bool {
			return IsDescendantInRecords(ws, ancestorID, descendantID)
		},
	) {
		if board, err := taskboard.LoadBoardFromMap(ws, targetID); err == nil && board != nil {
			sumCopy := board.Summary
			item.TaskBoard = &sumCopy
			if board.ActiveHeadline != nil {
				h := *board.ActiveHeadline
				item.ActiveHeadline = &h
			}
		}
	}

	return item, true
}

func extractAssistantPreview(msg map[string]any) string {
	if content := strField(msg, "content"); strings.TrimSpace(content) != "" {
		return util.TruncateUTF8Codepoints(strings.TrimSpace(content), records.DefaultPreviewChars)
	}
	if blocks, ok := msg["blocks"].([]any); ok {
		var parts []string
		for _, item := range blocks {
			b, ok := item.(map[string]any)
			if !ok || b == nil {
				continue
			}
			if strField(b, "type") == "text" {
				if t := strings.TrimSpace(strField(b, "text")); t != "" {
					parts = append(parts, t)
				}
			}
		}
		if len(parts) > 0 {
			return util.TruncateUTF8Codepoints(strings.Join(parts, "\n"), records.DefaultPreviewChars)
		}
	}
	return ""
}

// ExecuteObserve runs `conversation_observe` (`wait: false` immediate snapshot OR `wait: true`
// zero-slot SuspendWait with WaitGraph deadlock detection, 4-source wakeups, and atomic
// `observedByDelegator` marking on non-timeout/non-cancelled settled receipts).
func ExecuteObserve(
	ctx context.Context,
	core *host.SessionCore,
	wg *DependencyWaitGraph,
	opts ObserveOptions,
	args ObserveArgs,
) (ObserveResult, error) {
	if core == nil {
		return ObserveResult{}, errors.NewService("session-closed", 503, "", nil)
	}
	if ctx == nil {
		ctx = context.Background()
	}

	// Phase 1: resolve targets and validate existence + initial snapshot under short commit lock.
	var (
		targetIDs              []string
		initialItems           []ObserveItem
		initialObservedChanges []storage.Change
	)
	err := core.WithState(ctx, func(st *host.SessionState) error {
		ws := st.Journal.WorkingSet()
		targetIDs = ResolveObserveTargets(ws, opts.CallerID, args.ConversationIDs)
		initialItems = make([]ObserveItem, 0, len(targetIDs))
		for _, id := range targetIDs {
			snap, ok := SnapshotObserveItem(st, opts.CallerID, id)
			if !ok {
				return errors.NewService("conversation-not-found", 404, "", map[string]any{
					"conversationId": id,
				})
			}
			initialItems = append(initialItems, *snap)
		}
		// Immediate snapshot path computes observed delegations right inside the same lock!
		if (!args.Wait || len(targetIDs) == 0) && opts.CallerTurnID != "" && len(initialItems) > 0 {
			changes, mErr := MarkObservedDelegationsChanges(st.Journal, opts.CallerID, opts.CallerTurnID, initialItems)
			if mErr != nil {
				return mErr
			}
			if len(changes) > 0 {
				if opts.DeferObservedCommit {
					initialObservedChanges = changes
				} else if _, err := core.CommitWithTimelineLocked(st, changes, host.CommitOptions{}); err != nil {
					return err
				}
			}
		}
		return nil
	})
	if err != nil {
		if opts.PreAcquiredLease != nil {
			opts.PreAcquiredLease.Release()
		}
		return ObserveResult{}, err
	}

	if !args.Wait || len(targetIDs) == 0 {
		if opts.PreAcquiredLease != nil {
			opts.PreAcquiredLease.Release()
		}
		return ObserveResult{
			Reason:          ObserveReasonSnapshot,
			Conversations:   initialItems,
			ObservedChanges: initialObservedChanges,
		}, nil
	}

	// Acquire explicit wait edge on `explicit ∪ activeDelegation` (or adopt pre-acquired lease).
	lease := opts.PreAcquiredLease
	if lease == nil && wg != nil {
		var acqErr error
		lease, acqErr = wg.AcquireObserve(opts.CallerID, targetIDs)
		if acqErr != nil {
			return ObserveResult{}, acqErr
		}
	}
	if lease != nil {
		defer lease.Release()
	}

	initialParents := make(map[string]string, len(initialItems))
	for _, it := range initialItems {
		if it.ParentID != nil {
			initialParents[it.ConversationID] = *it.ParentID
		} else {
			initialParents[it.ConversationID] = ""
		}
	}

	waitUntil := util.DeadlineAfterMS(args.TimeoutMS)

	for {
		// Capture ALL broadcast channels BEFORE acquiring SessionCore.mu so zero concurrent
		// notifications can be lost between state inspection and blocking select!
		stateCh := core.StateNotifyCh()
		var wgCh <-chan struct{}
		if wg != nil {
			wgCh = wg.WaitChan()
		}
		var boundaryCh <-chan struct{}
		if opts.BoundaryNotifyCh != nil {
			boundaryCh = opts.BoundaryNotifyCh()
		}

		var (
			done            bool
			reason          ObserveWakeReason
			items           []ObserveItem
			observedChanges []storage.Change
		)
		err := core.WithState(ctx, func(st *host.SessionState) error {
			if err := checkCallerCancelled(ctx, core.InternalContext()); err != nil {
				return err
			}
			ws := st.Journal.WorkingSet()
			items = make([]ObserveItem, 0, len(targetIDs))
			anySettled := false
			anyReparented := false
			for _, id := range targetIDs {
				snap, ok := SnapshotObserveItem(st, opts.CallerID, id)
				if !ok {
					anySettled = true
					continue
				}
				items = append(items, *snap)
				if snap.Lifecycle != string(records.LifecycleActive) {
					anySettled = true
				}
				curParent := ""
				if snap.ParentID != nil {
					curParent = *snap.ParentID
				}
				if curParent != initialParents[id] {
					anyReparented = true
				}
			}

			// Evaluate 4 wake sources deterministically:
			switch {
			case anySettled:
				done = true
				reason = ObserveReasonSettled
			case anyReparented:
				done = true
				reason = ObserveReasonReparented
			case opts.CallerTurnID != "" && HasUnseenSettledDelegationForTargets(st.Journal, opts.CallerID, opts.CallerTurnID, targetIDs):
				done = true
				reason = ObserveReasonSettled
			case opts.CallerID != "" && HasWakeableInbox(ws, opts.CallerID):
				done = true
				reason = ObserveReasonInbox
			case opts.HasExternalBoundary != nil && opts.HasExternalBoundary():
				done = true
				reason = ObserveReasonBoundary
			case util.Expired(waitUntil):
				done = true
				reason = ObserveReasonTimeout
			}

			// Mark `observedByDelegator = true` ONLY on non-timeout / non-cancelled observe receipts!
			if done && reason != ObserveReasonTimeout && opts.CallerTurnID != "" && len(items) > 0 {
				changes, mErr := MarkObservedDelegationsChanges(st.Journal, opts.CallerID, opts.CallerTurnID, items)
				if mErr != nil {
					return mErr
				}
				if len(changes) > 0 {
					if opts.DeferObservedCommit {
						observedChanges = changes
					} else if _, err := core.CommitWithTimelineLocked(st, changes, host.CommitOptions{}); err != nil {
						return err
					}
				}
			}
			return nil
		})
		if err != nil {
			return ObserveResult{}, err
		}
		if done {
			return ObserveResult{
				Reason:          reason,
				Conversations:   items,
				ObservedChanges: observedChanges,
			}, nil
		}

		// Compute remaining wait duration via injectable util.CurrentClock().
		deadlineMS, okMS := util.EpochMS(waitUntil)
		if !okMS {
			continue
		}
		remMS := deadlineMS - util.NowMS()
		if remMS <= 0 {
			continue
		}
		timerCh, stopTimer := startObserveTimer(time.Duration(remMS) * time.Millisecond)

		select {
		case <-stateCh:
			stopTimer()
		case <-wgCh:
			stopTimer()
		case <-boundaryCh:
			stopTimer()
		case <-timerCh:
			stopTimer()
		case <-core.InternalContext().Done():
			stopTimer()
			return ObserveResult{}, errors.NewService("session-closed", 503, "", nil)
		case <-ctx.Done():
			stopTimer()
			return ObserveResult{}, errors.NewService("cancelled", 499, "", nil)
		}
	}
}

func startObserveTimer(d time.Duration) (<-chan time.Time, func()) {
	clk := util.CurrentClock()
	if d <= 0 {
		ch := make(chan time.Time, 1)
		ch <- clk.Now()
		return ch, func() {}
	}
	if _, isSys := clk.(util.SystemClock); isSys {
		t := time.NewTimer(d)
		return t.C, func() { t.Stop() }
	}
	return clk.After(d), func() {}
}
