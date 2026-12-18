// Package interaction implements Solaris Go SDK's L4.2 Human-in-the-Loop (HITL)
// runtime plane: durable non-destructive InteractionChannel, bounded replayable
// InteractionSubscription, built-in ask_user argument parsing & outcome formatting,
// and fail-closed tool approval policy evaluation & receipts.
//
// Layer 4.2 (subRank 2): depends ONLY on stdlib, L0 (errors, util), L1 (definitions, records),
// L2 (storage), L3 (surface), L4.0 (scheduler, tools), and L4.1 (host).
// Strictly forbids importing context, sideband, collaboration, execution, or L5.
package interaction

import (
	"bytes"
	"cmp"
	"context"
	stderrors "errors"
	"io"
	"iter"
	"maps"
	"math"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/LordCasser/solaris-agent/go/v2/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/host"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/scheduler"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/tools"
	"github.com/LordCasser/solaris-agent/go/v2/internal/storage"
	"github.com/LordCasser/solaris-agent/go/v2/internal/surface"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

const (
	// DefaultSubscriptionBufferSize is the default ring buffer capacity for an InteractionSubscription.
	DefaultSubscriptionBufferSize = 256

	// maxTimerStepMS bounds individual timer sleep steps to 24 hours so large safe-int
	// deadlines never overflow int64 time.Duration nanoseconds.
	maxTimerStepMS int64 = 24 * 60 * 60 * 1000

	// maxDurationMS caps millisecond-to-time.Duration conversions to prevent int64 overflow.
	maxDurationMS int64 = math.MaxInt64 / int64(time.Millisecond)

	// maxRFC3339ISO is the maximum valid 4-digit RFC 3339 millisecond UTC timestamp.
	maxRFC3339ISO = "9999-12-31T23:59:59.999Z"
)

var maxRFC3339EpochMS = time.Date(9999, time.December, 31, 23, 59, 59, 999_000_000, time.UTC).UnixMilli()

// OpenInteractionRequest describes a new durable pending HITL interaction to persist.
type OpenInteractionRequest struct {
	ConversationID  string
	TurnID          string
	CallRef         string
	Kind            records.InteractionKind
	Payload         map[string]any
	Profile         *definitions.ProfileDefinition
	TimeoutMS       *uint64
	TimeoutBehavior records.InteractionTimeoutBehavior
	ExtraChanges    []storage.Change
	// BuildExtraChanges is optionally invoked under SessionCore's short commit lock with the
	// generated interactionID to emit atomic sibling changes (e.g. call:<callRef>) in the same batch.
	BuildExtraChanges func(interactionID string, st *host.SessionState) ([]storage.Change, error)
}

// PendingFilter optionally restricts pending/all interaction reads or subscriptions.
type PendingFilter struct {
	ConversationID string
	Kind           records.InteractionKind
}

func (f PendingFilter) matches(rec records.InteractionRecord) bool {
	if f.ConversationID != "" && rec.ConversationID != f.ConversationID {
		return false
	}
	if f.Kind != "" && rec.Kind != f.Kind {
		return false
	}
	return true
}

// SubscribeOptions configures an InteractionSubscription.
type SubscribeOptions struct {
	ConversationID string
	Kind           records.InteractionKind
	ReplayPending  bool
	BufferSize     int
}

type interactionWaiter struct {
	broadcaster *scheduler.Broadcaster
	refs        int
}

type timerEntry struct {
	seq    uint64
	cancel context.CancelFunc
}

// InteractionChannel provides a transport-agnostic, durable, non-destructive HITL pending-reply
// queue backed by host.SessionCore (`interaction:<id>` records).
//
// Lock ordering (strictly acyclic):
//
//	SessionCore.mu -> InteractionChannel.mu -> InteractionSubscription.mu -> Broadcaster.mu
type InteractionChannel struct {
	core          *host.SessionCore
	onInteraction func(records.InteractionRecord)

	closeCtx    context.Context
	closeCancel context.CancelFunc
	closeOnce   sync.Once

	mu              sync.Mutex
	closed          bool
	lastBatchSeq    uint64
	notifiedInBatch map[string]struct{}
	inCommitHint    map[string]records.InteractionRecord
	inOwnOpen       map[string]struct{}
	livePending     map[string]string
	waiters         map[string]*interactionWaiter
	timers          map[string]timerEntry
	timerSeq        uint64
	subscribers     map[*InteractionSubscription]struct{}

	wg sync.WaitGroup
}

// NewInteractionChannel creates a durable InteractionChannel bound to core and registers
// SessionState.InteractionNotifyHook so every committed `interaction:*` change automatically
// wakes waiters/subscribers and dispatches onInteraction lock-free with panic recovery.
func NewInteractionChannel(core *host.SessionCore, onInteraction func(records.InteractionRecord)) *InteractionChannel {
	baseCtx := context.Background()
	if core != nil && core.InternalContext() != nil {
		baseCtx = core.InternalContext()
	}
	closeCtx, closeCancel := context.WithCancel(baseCtx)
	ch := &InteractionChannel{
		core:            core,
		onInteraction:   onInteraction,
		closeCtx:        closeCtx,
		closeCancel:     closeCancel,
		notifiedInBatch: make(map[string]struct{}),
		inCommitHint:    make(map[string]records.InteractionRecord),
		inOwnOpen:       make(map[string]struct{}),
		livePending:     make(map[string]string),
		waiters:         make(map[string]*interactionWaiter),
		timers:          make(map[string]timerEntry),
		subscribers:     make(map[*InteractionSubscription]struct{}),
	}
	if core != nil {
		st, unlock := core.LockStateRaw()
		prevHook := st.InteractionNotifyHook
		st.InteractionNotifyHook = func(interactionID string) {
			if prevHook != nil {
				prevHook(interactionID)
			}
			ch.onCommitInteractionNotifyLocked(st, interactionID)
		}
		unlock()
	}
	return ch
}

func (ch *InteractionChannel) isClosed() bool {
	if ch == nil || ch.core == nil {
		return true
	}
	ch.mu.Lock()
	closed := ch.closed
	ch.mu.Unlock()
	return closed
}

// Close cancels all expiration timers and subscriptions cleanly and drains all background
// goroutines via sync.WaitGroup. Idempotent.
func (ch *InteractionChannel) Close() {
	if ch == nil {
		return
	}
	ch.closeOnce.Do(func() {
		ch.closeCancel()

		ch.mu.Lock()
		ch.closed = true
		timerCancels := make([]context.CancelFunc, 0, len(ch.timers))
		for _, t := range ch.timers {
			if t.cancel != nil {
				timerCancels = append(timerCancels, t.cancel)
			}
		}
		clear(ch.timers)

		subs := make([]*InteractionSubscription, 0, len(ch.subscribers))
		for sub := range ch.subscribers {
			subs = append(subs, sub)
		}
		clear(ch.subscribers)

		waiters := make([]*scheduler.Broadcaster, 0, len(ch.waiters))
		for _, w := range ch.waiters {
			waiters = append(waiters, w.broadcaster)
		}
		clear(ch.livePending)
		clear(ch.inCommitHint)
		clear(ch.inOwnOpen)
		ch.mu.Unlock()

		for _, cancelFn := range timerCancels {
			cancelFn()
		}
		for _, sub := range subs {
			sub.markChannelClosed()
		}
		for _, b := range waiters {
			b.Broadcast()
		}

		ch.wg.Wait()
	})
}

// OpenPending durably persists a new pending `ask_user` or `tool_approval` interaction with a
// mandatory finite ExpiresAt, starts a bounded WaitGroup-tracked expiration timer, notifies
// subscribers and onInteraction lock-free, and returns an independent copy of the record.
func (ch *InteractionChannel) OpenPending(ctx context.Context, req OpenInteractionRequest) (*records.InteractionRecord, error) {
	if ch == nil || ch.core == nil || ch.isClosed() {
		return nil, errors.NewService("session-closed", 503, "", nil)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if req.ConversationID == "" {
		return nil, errors.NewService("invalid-arguments", 400, "conversationId is required", map[string]any{"field": "conversationId"})
	}
	if !req.Kind.IsValid() {
		return nil, errors.NewService("invalid-arguments", 400, "invalid interaction kind", map[string]any{"field": "kind"})
	}
	if req.TimeoutMS != nil && (*req.TimeoutMS < 1 || *req.TimeoutMS > util.MaxSafeInt) {
		return nil, errors.NewService("invalid-arguments", 400, "timeoutMs must be a positive safe integer", map[string]any{"field": "timeoutMs"})
	}
	if req.TimeoutBehavior != "" {
		if !isValidTimeoutBehaviorForKind(req.Kind, req.TimeoutBehavior) {
			return nil, errors.NewService("invalid-arguments", 400, "invalid timeoutBehavior for interaction kind", map[string]any{"field": "timeoutBehavior"})
		}
	}

	var committed records.InteractionRecord
	err := ch.core.WithState(ctx, func(st *host.SessionState) error {
		if ch.isClosed() {
			return errors.NewService("session-closed", 503, "", nil)
		}
		conv := st.GetConversation(req.ConversationID)
		if conv == nil || st.IsConvRecordClosedOrClosing(req.ConversationID, conv) {
			return errors.NewService("conversation-closed", 409, "", map[string]any{
				"conversationId": req.ConversationID,
			})
		}

		profile := req.Profile
		if profile == nil && st.Surface != nil {
			if pk, ok := conv["profileKey"].(string); ok && pk != "" {
				profile = st.Surface.ProfileMap[pk]
			}
		}

		timeoutMS := resolveTimeoutMS(req.Kind, req.TimeoutMS, profile)
		timeoutBehavior := resolveTimeoutBehavior(req.Kind, req.TimeoutBehavior, profile)

		iid := util.NewUUID()
		createdAt := util.NowISO()
		expiresAt := safeDeadlineAfterMS(timeoutMS)

		payload := clonePayloadMap(req.Payload)
		rec := records.InteractionRecord{
			InteractionID:   iid,
			SessionID:       st.SessionID,
			ConversationID:  req.ConversationID,
			TurnID:          req.TurnID,
			CallRef:         req.CallRef,
			Kind:            req.Kind,
			Payload:         payload,
			CreatedAt:       createdAt,
			ExpiresAt:       expiresAt,
			TimeoutBehavior: timeoutBehavior,
			Status:          records.InteractionStatusPending,
		}

		changes := make([]storage.Change, 0, 1+len(req.ExtraChanges))
		changes = append(changes, storage.Change{
			ID:    records.InteractionKey(iid),
			Value: rec,
		})
		if len(req.ExtraChanges) > 0 {
			changes = append(changes, req.ExtraChanges...)
		}
		if req.BuildExtraChanges != nil {
			extra, err := req.BuildExtraChanges(iid, st)
			if err != nil {
				return err
			}
			changes = append(changes, extra...)
		}

		ch.setCommitHint(rec, true)
		defer ch.clearCommitHint(iid)

		if _, err := ch.core.CommitWithTimelineLocked(st, changes, host.CommitOptions{}); err != nil {
			return err
		}
		committed = cloneInteractionRecord(rec)
		return nil
	})
	if err != nil {
		return nil, err
	}

	// Arm expiration timer outside SessionCore.mu so injectable fake clocks register synchronously
	// before OpenPending returns, without holding any commit lock across clock.After.
	ch.ensureTimerArmed(committed.InteractionID, committed.ExpiresAt)
	return &committed, nil
}

// ListPending performs a pure non-destructive read of all currently pending interactions
// matching filter, returning sorted deep copies (`CreatedAt ASC`, `InteractionID ASC`).
func (ch *InteractionChannel) ListPending(ctx context.Context, filter PendingFilter) ([]records.InteractionRecord, error) {
	if ch == nil || ch.core == nil || ch.isClosed() {
		return nil, errors.NewService("session-closed", 503, "", nil)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if filter.Kind != "" && !filter.Kind.IsValid() {
		return nil, errors.NewService("invalid-arguments", 400, "invalid interaction kind", map[string]any{"field": "kind"})
	}

	var out []records.InteractionRecord
	err := ch.core.WithState(ctx, func(st *host.SessionState) error {
		if ch.isClosed() {
			return errors.NewService("session-closed", 503, "", nil)
		}
		items, err := loadPendingLocked(st, filter)
		if err != nil {
			return err
		}
		out = items
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// ListAll performs a pure non-destructive read of all live interactions (pending and settled)
// matching filter, sorted deterministically by (`CreatedAt ASC`, `InteractionID ASC`).
func (ch *InteractionChannel) ListAll(ctx context.Context, filter PendingFilter) ([]records.InteractionRecord, error) {
	if ch == nil || ch.core == nil || ch.isClosed() {
		return nil, errors.NewService("session-closed", 503, "", nil)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if filter.Kind != "" && !filter.Kind.IsValid() {
		return nil, errors.NewService("invalid-arguments", 400, "invalid interaction kind", map[string]any{"field": "kind"})
	}

	var out []records.InteractionRecord
	err := ch.core.WithState(ctx, func(st *host.SessionState) error {
		if ch.isClosed() {
			return errors.NewService("session-closed", 503, "", nil)
		}
		rawList, err := st.Journal.LoadAllInteractions(filter.ConversationID)
		if err != nil {
			return err
		}
		items := make([]records.InteractionRecord, 0, len(rawList))
		for _, m := range rawList {
			rec, err := parseInteractionRecord("", m)
			if err != nil {
				return err
			}
			if !filter.matches(rec) {
				continue
			}
			items = append(items, rec)
		}
		sortInteractionRecords(items)
		out = items
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// Get fetches a single interaction record (pending or settled) by ID without modifying state.
// Returns `404 interaction-not-found` if absent.
func (ch *InteractionChannel) Get(ctx context.Context, interactionID string) (*records.InteractionRecord, error) {
	if ch == nil || ch.core == nil || ch.isClosed() {
		return nil, errors.NewService("session-closed", 503, "", nil)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if interactionID == "" {
		return nil, errors.NewService("interaction-not-found", 404, "", map[string]any{"interactionId": interactionID})
	}

	var found records.InteractionRecord
	err := ch.core.WithState(ctx, func(st *host.SessionState) error {
		if ch.isClosed() {
			return errors.NewService("session-closed", 503, "", nil)
		}
		rec, ok, err := getInteractionLocked(st, interactionID)
		if err != nil {
			return err
		}
		if !ok {
			return errors.NewService("interaction-not-found", 404, "", map[string]any{"interactionId": interactionID})
		}
		found = rec
		return nil
	})
	if err != nil {
		return nil, err
	}
	return &found, nil
}

// Resolve validates resolution, commits a pending interaction as `resolved` atomically, and wakes
// all waiters, subscribers, and state-change observers.
//
// Semantics:
//   - Unknown ID -> `404 interaction-not-found`.
//   - Malformed/invalid resolution payload -> `400 invalid-interaction-resolution`.
//   - Exact idempotent replay of an already `resolved` interaction -> returns existing settled record.
//   - Conflicting replay, or already `expired`/`cancelled`, or overdue at commit time -> `409 interaction-already-settled`.
//   - Conversation closed or under closing barrier -> `409 conversation-closed`.
func (ch *InteractionChannel) Resolve(
	ctx context.Context,
	interactionID string,
	resolution records.InteractionResolution,
) (*records.InteractionRecord, error) {
	if ch == nil || ch.core == nil || ch.isClosed() {
		return nil, errors.NewService("session-closed", 503, "", nil)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if resolution == nil {
		return nil, errors.NewService("invalid-interaction-resolution", 400, "resolution must be a JSON object", map[string]any{
			"interactionId": interactionID,
		})
	}

	var result records.InteractionRecord
	err := ch.core.WithState(ctx, func(st *host.SessionState) error {
		if ch.isClosed() {
			return errors.NewService("session-closed", 503, "", nil)
		}
		existing, ok, err := getInteractionLocked(st, interactionID)
		if err != nil {
			return err
		}
		if !ok {
			return errors.NewService("interaction-not-found", 404, "", map[string]any{"interactionId": interactionID})
		}

		normalized, err := validateAndNormalizeResolution(existing, resolution)
		if err != nil {
			return err
		}

		if existing.Status == records.InteractionStatusResolved {
			if resolutionsEqual(existing, normalized) {
				result = cloneInteractionRecord(existing)
				return nil
			}
			return errors.NewService("interaction-already-settled", 409, "", map[string]any{
				"interactionId": interactionID,
				"status":        string(existing.Status),
			})
		}
		if existing.Status != records.InteractionStatusPending {
			return errors.NewService("interaction-already-settled", 409, "", map[string]any{
				"interactionId": interactionID,
				"status":        string(existing.Status),
			})
		}
		if st.IsConversationClosedOrClosing(existing.ConversationID) {
			return errors.NewService("conversation-closed", 409, "", map[string]any{
				"conversationId": existing.ConversationID,
				"interactionId":  interactionID,
			})
		}

		// Inline clock-expiry guard before accepting a late resolution.
		if util.Expired(existing.ExpiresAt) {
			expRec := cloneInteractionRecord(existing)
			expRec.Status = records.InteractionStatusExpired
			expRec.SettledAt = util.NowISO()
			ch.setCommitHint(expRec, false)
			defer ch.clearCommitHint(interactionID)
			if _, err := ch.core.CommitWithTimelineLocked(st, []storage.Change{{
				ID:    records.InteractionKey(interactionID),
				Value: expRec,
			}}, host.CommitOptions{}); err != nil {
				return err
			}
			return errors.NewService("interaction-already-settled", 409, "", map[string]any{
				"interactionId": interactionID,
				"status":        string(records.InteractionStatusExpired),
			})
		}

		settled := cloneInteractionRecord(existing)
		settled.Status = records.InteractionStatusResolved
		settled.Resolution = normalized
		settled.SettledAt = util.NowISO()

		ch.setCommitHint(settled, false)
		defer ch.clearCommitHint(interactionID)

		if _, err := ch.core.CommitWithTimelineLocked(st, []storage.Change{{
			ID:    records.InteractionKey(interactionID),
			Value: settled,
		}}, host.CommitOptions{}); err != nil {
			return err
		}
		result = cloneInteractionRecord(settled)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return &result, nil
}

// CancelOne atomically cancels a pending interaction OR returns its authoritative already-settled
// record (`resolved` / `expired` / `cancelled`) without overwriting an already-acknowledged answer.
func (ch *InteractionChannel) CancelOne(interactionID, reason string) (*records.InteractionRecord, error) {
	if ch == nil || ch.core == nil || ch.isClosed() {
		return nil, errors.NewService("session-closed", 503, "", nil)
	}
	if interactionID == "" {
		return nil, errors.NewService("interaction-not-found", 404, "", map[string]any{"interactionId": interactionID})
	}

	var authoritative records.InteractionRecord
	err := ch.core.WithState(context.Background(), func(st *host.SessionState) error {
		if ch.isClosed() {
			return errors.NewService("session-closed", 503, "", nil)
		}
		existing, ok, err := getInteractionLocked(st, interactionID)
		if err != nil {
			return err
		}
		if !ok {
			return errors.NewService("interaction-not-found", 404, "", map[string]any{"interactionId": interactionID})
		}
		// CRITICAL RACE INVARIANT: never overwrite an already-settled record!
		if existing.Status != records.InteractionStatusPending {
			authoritative = cloneInteractionRecord(existing)
			return nil
		}

		cancelled := cloneInteractionRecord(existing)
		cancelled.Status = records.InteractionStatusCancelled
		cancelled.CancelReason = cmp.Or(reason, "cancelled")
		cancelled.SettledAt = util.NowISO()

		ch.setCommitHint(cancelled, false)
		defer ch.clearCommitHint(interactionID)

		if _, err := ch.core.CommitWithTimelineLocked(st, []storage.Change{{
			ID:    records.InteractionKey(interactionID),
			Value: cancelled,
		}}, host.CommitOptions{}); err != nil {
			return err
		}
		authoritative = cloneInteractionRecord(cancelled)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return &authoritative, nil
}

// AwaitResolution blocks zero-slot until interactionID reaches a terminal status
// (`resolved`, `expired`, or `cancelled`), returning the authoritative committed record.
// Respects ctx cancellation/deadline and channel/session closure.
func (ch *InteractionChannel) AwaitResolution(ctx context.Context, interactionID string) (*records.InteractionRecord, error) {
	if ch == nil || ch.core == nil || ch.isClosed() {
		return nil, errors.NewService("session-closed", 503, "", nil)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if interactionID == "" {
		return nil, errors.NewService("interaction-not-found", 404, "", map[string]any{"interactionId": interactionID})
	}

	waiter := ch.acquireWaiter(interactionID)
	defer ch.releaseWaiter(interactionID, waiter)

	for {
		if ch.closeCtx.Err() != nil {
			return nil, errors.NewService("session-closed", 503, "", nil)
		}
		if ctx.Err() != nil {
			return nil, contextCancelError(ctx)
		}
		// Capture close-and-replace wait channel BEFORE inspecting state to avoid missed wakeups.
		waitCh := waiter.broadcaster.WaitChan()

		rec, err := ch.Get(ctx, interactionID)
		if err != nil {
			return nil, err
		}
		if rec.Status.IsTerminal() {
			return rec, nil
		}

		if util.Expired(rec.ExpiresAt) {
			settled, expErr := ch.expireOne(ctx, interactionID)
			if expErr != nil {
				return nil, expErr
			}
			if settled != nil && settled.Status.IsTerminal() {
				return settled, nil
			}
			if settled != nil && !util.Expired(settled.ExpiresAt) {
				rec = settled
			} else {
				// Avoid busy-spinning when expireOne defers to a closed/closing conversation's
				// close barrier: block until state changes, channel closes, or caller cancels.
				select {
				case <-waitCh:
				case <-ch.closeCtx.Done():
					return nil, errors.NewService("session-closed", 503, "", nil)
				case <-ctx.Done():
					return nil, contextCancelError(ctx)
				}
				continue
			}
		}

		remDur := remainingStepDuration(rec.ExpiresAt)
		timerCh, stopTimer := startWaitTimer(util.CurrentClock(), remDur)

		select {
		case <-waitCh:
			stopTimer()
		case <-timerCh:
			stopTimer()
		case <-ch.closeCtx.Done():
			stopTimer()
			return nil, errors.NewService("session-closed", 503, "", nil)
		case <-ctx.Done():
			stopTimer()
			return nil, contextCancelError(ctx)
		}
	}
}

// ExpireOverdue atomically transitions all overdue pending interactions (excluding conversations
// under an active close barrier) to `expired` in a single commit batch and returns them.
func (ch *InteractionChannel) ExpireOverdue(ctx context.Context) ([]records.InteractionRecord, error) {
	if ch == nil || ch.core == nil || ch.isClosed() {
		return nil, errors.NewService("session-closed", 503, "", nil)
	}
	if ctx == nil {
		ctx = context.Background()
	}

	var expiredRecs []records.InteractionRecord
	err := ch.core.WithState(ctx, func(st *host.SessionState) error {
		if ch.isClosed() {
			return errors.NewService("session-closed", 503, "", nil)
		}
		changes, expiredList, err := BuildRecoveryExpiryChangesLocked(st)
		if err != nil {
			return err
		}
		if len(changes) == 0 {
			return nil
		}
		for _, rec := range expiredList {
			ch.setCommitHint(rec, false)
		}
		defer func() {
			for _, rec := range expiredList {
				ch.clearCommitHint(rec.InteractionID)
			}
		}()
		if _, err := ch.core.CommitWithTimelineLocked(st, changes, host.CommitOptions{}); err != nil {
			return err
		}
		expiredRecs = expiredList
		return nil
	})
	if err != nil {
		return nil, err
	}
	return expiredRecs, nil
}

// ArmPendingTimers re-arms bounded expiration timers for all currently pending interactions in
// workingSet (used after session recovery once overdue interactions have been settled).
func (ch *InteractionChannel) ArmPendingTimers(ctx context.Context) error {
	if ch == nil || ch.core == nil || ch.isClosed() {
		return errors.NewService("session-closed", 503, "", nil)
	}
	if ctx == nil {
		ctx = context.Background()
	}

	var pending []records.InteractionRecord
	err := ch.core.WithState(ctx, func(st *host.SessionState) error {
		if ch.isClosed() {
			return errors.NewService("session-closed", 503, "", nil)
		}
		items, err := loadPendingLocked(st, PendingFilter{})
		if err != nil {
			return err
		}
		ch.mu.Lock()
		if !ch.closed {
			for _, rec := range items {
				ch.livePending[rec.InteractionID] = rec.ExpiresAt
			}
		}
		ch.mu.Unlock()
		pending = items
		return nil
	})
	if err != nil {
		return err
	}

	for _, rec := range pending {
		ch.ensureTimerArmed(rec.InteractionID, rec.ExpiresAt)
	}
	return nil
}

// Subscribe creates a replayable, bounded ring-queue subscription over interaction lifecycle
// transitions (`pending`, `resolved`, `expired`, `cancelled`).
//
// When opts.ReplayPending is true, currently pending interactions matching the filter are
// snapshotted atomically under SessionCore.mu BEFORE registering the live subscriber so zero
// concurrent OpenPending transitions can be missed or duplicated.
func (ch *InteractionChannel) Subscribe(ctx context.Context, opts SubscribeOptions) (*InteractionSubscription, error) {
	if ch == nil || ch.core == nil || ch.isClosed() {
		return nil, errors.NewService("session-closed", 503, "", nil)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, contextCancelError(ctx)
	}
	if opts.Kind != "" && !opts.Kind.IsValid() {
		return nil, errors.NewService("invalid-arguments", 400, "invalid interaction kind", map[string]any{"field": "kind"})
	}

	bufSize := opts.BufferSize
	if bufSize <= 0 {
		bufSize = DefaultSubscriptionBufferSize
	}
	filter := PendingFilter{
		ConversationID: opts.ConversationID,
		Kind:           opts.Kind,
	}

	sub := &InteractionSubscription{
		ch:          ch,
		filter:      filter,
		notify:      scheduler.NewBroadcaster(),
		replayedIDs: make(map[string]struct{}),
		ring:        make([]records.InteractionRecord, bufSize),
	}

	err := ch.core.WithState(ctx, func(st *host.SessionState) error {
		var replay []records.InteractionRecord
		if opts.ReplayPending {
			items, err := loadPendingLocked(st, filter)
			if err != nil {
				return err
			}
			replay = items
		}

		ch.mu.Lock()
		defer ch.mu.Unlock()
		if ch.closed {
			return errors.NewService("session-closed", 503, "", nil)
		}
		if len(replay) > 0 {
			sub.replay = replay
			for _, rec := range replay {
				sub.replayedIDs[rec.InteractionID] = struct{}{}
			}
		}
		ch.subscribers[sub] = struct{}{}
		return nil
	})
	if err != nil {
		return nil, err
	}

	if ctx.Done() != nil {
		stop := context.AfterFunc(ctx, func() {
			_ = sub.Close()
		})
		sub.mu.Lock()
		if sub.closed {
			sub.mu.Unlock()
			stop()
		} else {
			sub.stopCtx = stop
			sub.mu.Unlock()
		}
	}
	return sub, nil
}

// CancelByConversationsLocked appends atomic `cancelled` interaction changes for all pending
// interactions owned by any conversation in cids. Used by Terminate / Cancel to settle HITL
// waits inside the same commit batch.
func (ch *InteractionChannel) CancelByConversationsLocked(
	st *host.SessionState,
	cids map[string]struct{},
	reason string,
	changes *[]storage.Change,
) []records.InteractionRecord {
	return CancelByConversationsLocked(st, cids, reason, changes)
}

// HasPendingForConversationLocked reports whether cid has any pending interaction (zero pread).
func (ch *InteractionChannel) HasPendingForConversationLocked(st *host.SessionState, cid string) bool {
	return HasPendingForConversationLocked(st, cid)
}

// HasPendingAskUserLocked reports whether cid has any pending `ask_user` interaction (zero pread).
func (ch *InteractionChannel) HasPendingAskUserLocked(st *host.SessionState, cid string) bool {
	return HasPendingAskUserLocked(st, cid)
}

// ==================== Package-Level Locked Helpers ====================

// CancelByConversationsLocked appends atomic `cancelled` interaction changes for all pending
// interactions owned by any conversation ID in cids to *changes (deterministic sorted order).
// When the caller subsequently commits *changes via SessionCore, InteractionNotifyHook
// automatically cancels timers, wakes AwaitResolution waiters, and notifies subscribers.
func CancelByConversationsLocked(
	st *host.SessionState,
	cids map[string]struct{},
	reason string,
	changes *[]storage.Change,
) []records.InteractionRecord {
	if st == nil || st.Journal == nil || len(cids) == 0 || changes == nil {
		return nil
	}
	pending, err := loadPendingLocked(st, PendingFilter{})
	if err != nil || len(pending) == 0 {
		return nil
	}
	stamp := util.NowISO()
	effectiveReason := cmp.Or(reason, "cancelled")
	var cancelled []records.InteractionRecord
	for _, rec := range pending {
		if _, ok := cids[rec.ConversationID]; !ok {
			continue
		}
		upd := cloneInteractionRecord(rec)
		upd.Status = records.InteractionStatusCancelled
		upd.SettledAt = stamp
		upd.CancelReason = effectiveReason
		*changes = append(*changes, storage.Change{
			ID:    records.InteractionKey(upd.InteractionID),
			Value: upd,
		})
		cancelled = append(cancelled, upd)
	}
	return cancelled
}

// BuildRecoveryExpiryChangesLocked collects atomic `expired` changes for all overdue pending
// interactions in workingSet whose conversation is not currently closed or closing.
func BuildRecoveryExpiryChangesLocked(st *host.SessionState) ([]storage.Change, []records.InteractionRecord, error) {
	if st == nil || st.Journal == nil {
		return nil, nil, nil
	}
	pending, err := loadPendingLocked(st, PendingFilter{})
	if err != nil {
		return nil, nil, err
	}
	stamp := util.NowISO()
	var changes []storage.Change
	var expiredList []records.InteractionRecord
	for _, rec := range pending {
		if st.IsConversationClosedOrClosing(rec.ConversationID) {
			continue
		}
		if !util.Expired(rec.ExpiresAt) {
			continue
		}
		upd := cloneInteractionRecord(rec)
		upd.Status = records.InteractionStatusExpired
		upd.SettledAt = stamp
		changes = append(changes, storage.Change{
			ID:    records.InteractionKey(upd.InteractionID),
			Value: upd,
		})
		expiredList = append(expiredList, upd)
	}
	return changes, expiredList, nil
}

// HasPendingForConversationLocked reports whether cid currently owns any pending interaction
// in workingSet (zero disk pread; used by postToInbox, drain, and transitive SIGTTIN clock freeze).
func HasPendingForConversationLocked(st *host.SessionState, cid string) bool {
	if st == nil || st.Journal == nil || cid == "" {
		return false
	}
	ws := st.Journal.WorkingSet()
	for key, raw := range ws {
		if !strings.HasPrefix(key, records.InteractionPrefix) {
			continue
		}
		obj, ok := raw.(map[string]any)
		if !ok || obj == nil {
			continue
		}
		if obj["status"] == string(records.InteractionStatusPending) && obj["conversationId"] == cid {
			return true
		}
	}
	return false
}

// HasPendingAskUserLocked reports whether cid currently owns any pending `ask_user` interaction
// in workingSet (zero disk pread; used by postToInbox, conversation_delegate, drain, and SIGTTIN).
func HasPendingAskUserLocked(st *host.SessionState, cid string) bool {
	if st == nil || st.Journal == nil || cid == "" {
		return false
	}
	ws := st.Journal.WorkingSet()
	for key, raw := range ws {
		if !strings.HasPrefix(key, records.InteractionPrefix) {
			continue
		}
		obj, ok := raw.(map[string]any)
		if !ok || obj == nil {
			continue
		}
		if obj["status"] == string(records.InteractionStatusPending) &&
			obj["kind"] == string(records.InteractionKindAskUser) &&
			obj["conversationId"] == cid {
			return true
		}
	}
	return false
}

// ==================== InteractionSubscription ====================

// InteractionSubscription is a bounded, replayable stream of interaction lifecycle transitions
// backed by a circular ring buffer and a close-and-replace notify broadcaster.
type InteractionSubscription struct {
	ch     *InteractionChannel
	filter PendingFilter
	notify *scheduler.Broadcaster

	mu          sync.Mutex
	replay      []records.InteractionRecord
	replayHead  int
	replayedIDs map[string]struct{}
	ring        []records.InteractionRecord
	ringHead    int
	ringCount   int
	closed      bool
	stopCtx     func() bool
	closeOnce   sync.Once
}

// Next returns the next interaction lifecycle record (replayed pending records first, then live
// transitions). Returns io.EOF once closed and drained, or ctx.Err() if ctx cancels while waiting.
func (s *InteractionSubscription) Next(ctx context.Context) (records.InteractionRecord, error) {
	if s == nil {
		return records.InteractionRecord{}, io.EOF
	}
	if ctx == nil {
		ctx = context.Background()
	}
	for {
		waitCh := s.notify.WaitChan()

		s.mu.Lock()
		if s.replayHead < len(s.replay) {
			rec := s.replay[s.replayHead]
			s.replay[s.replayHead] = records.InteractionRecord{}
			s.replayHead++
			if s.replayHead == len(s.replay) {
				s.replay = nil
				s.replayHead = 0
			}
			s.mu.Unlock()
			return cloneInteractionRecord(rec), nil
		}
		if s.ringCount > 0 {
			rec := s.ring[s.ringHead]
			s.ring[s.ringHead] = records.InteractionRecord{}
			s.ringHead = (s.ringHead + 1) % len(s.ring)
			s.ringCount--
			s.mu.Unlock()
			return cloneInteractionRecord(rec), nil
		}
		if s.closed {
			s.mu.Unlock()
			return records.InteractionRecord{}, io.EOF
		}
		s.mu.Unlock()

		select {
		case <-waitCh:
		case <-ctx.Done():
			return records.InteractionRecord{}, ctx.Err()
		}
	}
}

// Events returns a Go 1.24 iter.Seq2 iterator yielding interaction lifecycle transitions until
// the subscription closes cleanly (io.EOF stops iteration without yielding an error), ctx is
// cancelled (yields the cancellation error and stops), or the caller breaks out of the loop.
func (s *InteractionSubscription) Events(ctx context.Context) iter.Seq2[records.InteractionRecord, error] {
	if ctx == nil {
		ctx = context.Background()
	}
	return func(yield func(records.InteractionRecord, error) bool) {
		for {
			rec, err := s.Next(ctx)
			if err != nil {
				if stderrors.Is(err, io.EOF) {
					return
				}
				yield(records.InteractionRecord{}, err)
				return
			}
			if !yield(rec, nil) {
				return
			}
		}
	}
}

// Close closes the subscription idempotently, removes it from the channel, and unblocks any
// goroutine waiting in Next.
func (s *InteractionSubscription) Close() error {
	if s == nil {
		return nil
	}
	s.closeOnce.Do(func() {
		s.mu.Lock()
		stop := s.stopCtx
		s.stopCtx = nil
		s.mu.Unlock()
		if stop != nil {
			stop()
		}

		if s.ch != nil {
			s.ch.removeSubscriber(s)
		}

		s.mu.Lock()
		s.closed = true
		clear(s.replay)
		s.replay = nil
		s.replayHead = 0
		clear(s.replayedIDs)
		clear(s.ring)
		s.ringHead = 0
		s.ringCount = 0
		s.mu.Unlock()

		s.notify.Broadcast()
	})
	return nil
}

func (s *InteractionSubscription) markChannelClosed() {
	s.mu.Lock()
	stop := s.stopCtx
	s.stopCtx = nil
	s.closed = true
	s.mu.Unlock()
	if stop != nil {
		stop()
	}
	s.notify.Broadcast()
}

func (s *InteractionSubscription) push(rec records.InteractionRecord) {
	if !s.filter.matches(rec) {
		return
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	if rec.Status == records.InteractionStatusPending {
		if _, dup := s.replayedIDs[rec.InteractionID]; dup {
			delete(s.replayedIDs, rec.InteractionID)
			s.mu.Unlock()
			return
		}
	}
	capacity := len(s.ring)
	if capacity > 0 {
		copied := cloneInteractionRecord(rec)
		if s.ringCount == capacity {
			// Bounded ring buffer: evict oldest unread entry to prevent unbounded memory growth.
			s.ring[s.ringHead] = copied
			s.ringHead = (s.ringHead + 1) % capacity
		} else {
			idx := (s.ringHead + s.ringCount) % capacity
			s.ring[idx] = copied
			s.ringCount++
		}
	}
	s.mu.Unlock()
	s.notify.Broadcast()
}

// ==================== Internal Hook, Waiter & Timer Machinery ====================

// onCommitInteractionNotifyLocked runs synchronously from host.CommitWithTimelineLocked's
// fireInteractionNotifyHook WHILE SessionCore.mu is held.
// MUST NEVER acquire SessionCore.mu or invoke user callbacks synchronously!
func (ch *InteractionChannel) onCommitInteractionNotifyLocked(st *host.SessionState, interactionID string) {
	if ch == nil || st == nil || st.Journal == nil || interactionID == "" {
		return
	}
	seq := st.Journal.Seq()

	ch.mu.Lock()
	if ch.closed {
		ch.mu.Unlock()
		return
	}
	if seq > ch.lastBatchSeq {
		ch.lastBatchSeq = seq
		clear(ch.notifiedInBatch)
	} else if seq < ch.lastBatchSeq {
		ch.mu.Unlock()
		return
	}
	if _, already := ch.notifiedInBatch[interactionID]; already {
		ch.mu.Unlock()
		return
	}

	rec, hasHint := ch.inCommitHint[interactionID]
	_, isOwnOpen := ch.inOwnOpen[interactionID]
	ch.mu.Unlock()

	if !hasHint {
		var ok bool
		var err error
		rec, ok, err = getInteractionLocked(st, interactionID)
		if err != nil || !ok {
			return
		}
	}

	var timerToCancel context.CancelFunc
	var waiterToWake *scheduler.Broadcaster
	var subs []*InteractionSubscription

	ch.mu.Lock()
	if ch.closed {
		ch.mu.Unlock()
		return
	}
	if _, already := ch.notifiedInBatch[interactionID]; already {
		ch.mu.Unlock()
		return
	}
	ch.notifiedInBatch[interactionID] = struct{}{}

	if rec.Status == records.InteractionStatusPending {
		ch.livePending[interactionID] = rec.ExpiresAt
		// If an external caller committed a pending interaction directly via SessionCore
		// (outside OpenPending), arm its expiration timer asynchronously outside SessionCore.mu.
		if !isOwnOpen && rec.ExpiresAt != "" {
			iidCopy := interactionID
			expCopy := rec.ExpiresAt
			ch.wg.Add(1)
			go func() {
				defer ch.wg.Done()
				defer func() { _ = recover() }()
				ch.ensureTimerArmed(iidCopy, expCopy)
			}()
		}
	} else {
		delete(ch.livePending, interactionID)
		if entry, exists := ch.timers[interactionID]; exists {
			timerToCancel = entry.cancel
			delete(ch.timers, interactionID)
		}
		if w, exists := ch.waiters[interactionID]; exists {
			waiterToWake = w.broadcaster
		}
	}

	if len(ch.subscribers) > 0 {
		subs = make([]*InteractionSubscription, 0, len(ch.subscribers))
		for sub := range ch.subscribers {
			subs = append(subs, sub)
		}
	}

	if rec.Status == records.InteractionStatusPending && ch.onInteraction != nil {
		cb := ch.onInteraction
		recCopy := cloneInteractionRecord(rec)
		ch.wg.Add(1)
		go func() {
			defer ch.wg.Done()
			defer func() { _ = recover() }()
			// Detached goroutine: never holds SessionCore.mu or EnterCommitCallbackScope;
			// surface.WithoutCommitLock guarantees zero commit-lock context inheritance.
			_ = surface.WithoutCommitLock(ch.closeCtx)
			cb(recCopy)
		}()
	}
	ch.mu.Unlock()

	if timerToCancel != nil {
		timerToCancel()
	}
	if waiterToWake != nil {
		waiterToWake.Broadcast()
	}
	for _, sub := range subs {
		sub.push(rec)
	}
}

func (ch *InteractionChannel) setCommitHint(rec records.InteractionRecord, isOwnOpen bool) {
	ch.mu.Lock()
	ch.inCommitHint[rec.InteractionID] = cloneInteractionRecord(rec)
	if isOwnOpen {
		ch.inOwnOpen[rec.InteractionID] = struct{}{}
	}
	ch.mu.Unlock()
}

func (ch *InteractionChannel) clearCommitHint(interactionID string) {
	ch.mu.Lock()
	delete(ch.inCommitHint, interactionID)
	delete(ch.inOwnOpen, interactionID)
	ch.mu.Unlock()
}

func (ch *InteractionChannel) removeSubscriber(sub *InteractionSubscription) {
	ch.mu.Lock()
	delete(ch.subscribers, sub)
	ch.mu.Unlock()
}

func (ch *InteractionChannel) acquireWaiter(interactionID string) *interactionWaiter {
	ch.mu.Lock()
	defer ch.mu.Unlock()
	w, ok := ch.waiters[interactionID]
	if !ok {
		w = &interactionWaiter{broadcaster: scheduler.NewBroadcaster()}
		ch.waiters[interactionID] = w
	}
	w.refs++
	return w
}

func (ch *InteractionChannel) releaseWaiter(interactionID string, w *interactionWaiter) {
	ch.mu.Lock()
	defer ch.mu.Unlock()
	w.refs--
	if w.refs <= 0 {
		if cur, ok := ch.waiters[interactionID]; ok && cur == w {
			delete(ch.waiters, interactionID)
		}
	}
}

func (ch *InteractionChannel) ensureTimerArmed(iid, expiresAt string) {
	if iid == "" || expiresAt == "" {
		return
	}
	ch.mu.Lock()
	if ch.closed {
		ch.mu.Unlock()
		return
	}
	if _, stillPending := ch.livePending[iid]; !stillPending {
		ch.mu.Unlock()
		return
	}
	if _, exists := ch.timers[iid]; exists {
		ch.mu.Unlock()
		return
	}
	ch.mu.Unlock()

	var initialCh <-chan time.Time
	var initialStop func()
	if rem := remainingStepDuration(expiresAt); rem > 0 {
		initialCh, initialStop = startWaitTimer(util.CurrentClock(), rem)
	}

	ch.mu.Lock()
	if ch.closed {
		ch.mu.Unlock()
		if initialStop != nil {
			initialStop()
		}
		return
	}
	if _, stillPending := ch.livePending[iid]; !stillPending {
		ch.mu.Unlock()
		if initialStop != nil {
			initialStop()
		}
		return
	}
	if _, exists := ch.timers[iid]; exists {
		ch.mu.Unlock()
		if initialStop != nil {
			initialStop()
		}
		return
	}
	timerCtx, timerCancel := context.WithCancel(ch.closeCtx)
	ch.timerSeq++
	mySeq := ch.timerSeq
	ch.timers[iid] = timerEntry{seq: mySeq, cancel: timerCancel}
	ch.wg.Add(1)
	ch.mu.Unlock()

	go func() {
		defer ch.wg.Done()
		defer timerCancel()
		defer func() {
			_ = recover()
			ch.mu.Lock()
			if cur, ok := ch.timers[iid]; ok && cur.seq == mySeq {
				delete(ch.timers, iid)
			}
			ch.mu.Unlock()
		}()
		ch.runExpiryTimer(timerCtx, iid, expiresAt, initialCh, initialStop)
	}()
}

func (ch *InteractionChannel) runExpiryTimer(
	ctx context.Context,
	iid string,
	expiresAt string,
	initialCh <-chan time.Time,
	initialStop func(),
) {
	waitCh := initialCh
	stopFn := initialStop
	defer func() {
		if stopFn != nil {
			stopFn()
		}
	}()

	for {
		if waitCh == nil && !util.Expired(expiresAt) {
			if rem := remainingStepDuration(expiresAt); rem > 0 {
				waitCh, stopFn = startWaitTimer(util.CurrentClock(), rem)
			}
		}
		if waitCh != nil {
			select {
			case <-waitCh:
				if stopFn != nil {
					stopFn()
					stopFn = nil
				}
				waitCh = nil
			case <-ctx.Done():
				return
			}
			if ctx.Err() != nil {
				return
			}
			if !util.Expired(expiresAt) {
				continue
			}
		}

		rec, err := ch.expireOne(ctx, iid)
		if err != nil || rec == nil || rec.Status.IsTerminal() {
			return
		}
		expiresAt = rec.ExpiresAt
	}
}

func (ch *InteractionChannel) expireOne(ctx context.Context, interactionID string) (*records.InteractionRecord, error) {
	if ch == nil || ch.core == nil || ch.isClosed() {
		return nil, errors.NewService("session-closed", 503, "", nil)
	}
	if ctx == nil {
		ctx = context.Background()
	}

	var result *records.InteractionRecord
	err := ch.core.WithState(ctx, func(st *host.SessionState) error {
		if ch.isClosed() {
			return errors.NewService("session-closed", 503, "", nil)
		}
		existing, ok, err := getInteractionLocked(st, interactionID)
		if err != nil || !ok {
			return err
		}
		if existing.Status != records.InteractionStatusPending {
			cp := cloneInteractionRecord(existing)
			result = &cp
			return nil
		}
		if st.IsConversationClosedOrClosing(existing.ConversationID) {
			return nil
		}
		if !util.Expired(existing.ExpiresAt) {
			cp := cloneInteractionRecord(existing)
			result = &cp
			return nil
		}

		expRec := cloneInteractionRecord(existing)
		expRec.Status = records.InteractionStatusExpired
		expRec.SettledAt = util.NowISO()

		ch.setCommitHint(expRec, false)
		defer ch.clearCommitHint(interactionID)

		if _, err := ch.core.CommitWithTimelineLocked(st, []storage.Change{{
			ID:    records.InteractionKey(interactionID),
			Value: expRec,
		}}, host.CommitOptions{}); err != nil {
			return err
		}
		cp := cloneInteractionRecord(expRec)
		result = &cp
		return nil
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}

// ==================== Resolution Validation & Parsing Helpers ====================

func validateAndNormalizeResolution(
	rec records.InteractionRecord,
	raw records.InteractionResolution,
) (records.InteractionResolution, error) {
	if raw == nil {
		return nil, errors.NewService("invalid-interaction-resolution", 400, "resolution must be an object", map[string]any{
			"interactionId": rec.InteractionID,
		})
	}
	if rawKind, exists := raw["kind"]; exists && rawKind != nil {
		ks, ok := rawKind.(string)
		if !ok || ks != string(rec.Kind) {
			return nil, errors.NewService("invalid-interaction-resolution", 400, "resolution kind mismatch", map[string]any{
				"interactionId": rec.InteractionID,
				"expectedKind":  string(rec.Kind),
				"actualKind":    rawKind,
			})
		}
	}

	if rec.Kind == records.InteractionKindToolApproval {
		approvedRaw, exists := raw["approved"]
		approved, ok := approvedRaw.(bool)
		if !exists || !ok {
			return nil, errors.NewService("invalid-interaction-resolution", 400, "tool_approval resolution requires boolean approved field", map[string]any{
				"interactionId": rec.InteractionID,
				"field":         "approved",
			})
		}
		out := records.InteractionResolution{
			"kind":     string(records.InteractionKindToolApproval),
			"approved": approved,
		}
		if reasonRaw, hasReason := raw["reason"]; hasReason && reasonRaw != nil {
			reason, ok := reasonRaw.(string)
			if !ok {
				return nil, errors.NewService("invalid-interaction-resolution", 400, "reason must be a string", map[string]any{
					"interactionId": rec.InteractionID,
					"field":         "reason",
				})
			}
			out["reason"] = reason
		}
		return out, nil
	}

	// ask_user validation
	_, hasAnswer := raw["answer"]
	if hasAnswer && raw["answer"] == nil {
		hasAnswer = false
	}
	_, hasSelectedOption := raw["selectedOption"]
	if hasSelectedOption && raw["selectedOption"] == nil {
		hasSelectedOption = false
	}
	_, hasSelectedOptionIDs := raw["selectedOptionIds"]
	if hasSelectedOptionIDs && raw["selectedOptionIds"] == nil {
		hasSelectedOptionIDs = false
	}
	_, hasSelected := raw["selected"]
	if hasSelected && raw["selected"] == nil {
		hasSelected = false
	}
	_, hasData := raw["data"]
	if hasData && raw["data"] == nil {
		hasData = false
	}

	if !hasAnswer && !hasSelectedOption && !hasSelectedOptionIDs && !hasSelected && !hasData {
		return nil, errors.NewService("invalid-interaction-resolution", 400, "ask_user resolution requires answer, selectedOption, selectedOptionIds, selected, or data", map[string]any{
			"interactionId": rec.InteractionID,
			"reason":        "empty-resolution",
		})
	}

	out := records.InteractionResolution{
		"kind": string(records.InteractionKindAskUser),
	}

	validOpts, hasOptions := extractValidOptionIDs(rec.Payload)
	multiSelect, _ := rec.Payload["multiSelect"].(bool)
	freeTextDisallowed := false
	if aft, ok := rec.Payload["allowFreeText"].(bool); ok && !aft {
		freeTextDisallowed = true
	}

	var ans string
	nonEmptyAnswer := false
	if hasAnswer {
		var ok bool
		ans, ok = raw["answer"].(string)
		if !ok {
			return nil, errors.NewService("invalid-interaction-resolution", 400, "answer must be a string", map[string]any{
				"interactionId": rec.InteractionID,
				"field":         "answer",
			})
		}
		nonEmptyAnswer = strings.TrimSpace(ans) != ""
		if freeTextDisallowed && nonEmptyAnswer {
			return nil, errors.NewService("invalid-interaction-resolution", 400, "free-text answer is disallowed for this question", map[string]any{
				"interactionId": rec.InteractionID,
				"field":         "answer",
				"reason":        "free-text-not-allowed",
			})
		}
	}

	var canonicalSelected []string
	seenSelected := make(map[string]struct{})
	addSelected := func(field, id string) error {
		if hasOptions {
			if _, valid := validOpts[id]; !valid {
				return errors.NewService("invalid-interaction-resolution", 400, "unknown option id", map[string]any{
					"interactionId":   rec.InteractionID,
					"field":           field,
					"invalidOptionId": id,
				})
			}
		}
		if _, dup := seenSelected[id]; !dup {
			seenSelected[id] = struct{}{}
			canonicalSelected = append(canonicalSelected, id)
		}
		return nil
	}

	if hasSelectedOption {
		sel, ok := raw["selectedOption"].(string)
		if !ok || strings.TrimSpace(sel) == "" {
			return nil, errors.NewService("invalid-interaction-resolution", 400, "selectedOption must be a non-empty string", map[string]any{
				"interactionId": rec.InteractionID,
				"field":         "selectedOption",
			})
		}
		if err := addSelected("selectedOption", sel); err != nil {
			return nil, err
		}
	}

	if hasSelectedOptionIDs {
		ids, ok := parseNonEmptyStringSlice(raw["selectedOptionIds"])
		if !ok {
			return nil, errors.NewService("invalid-interaction-resolution", 400, "selectedOptionIds must be an array of non-empty strings", map[string]any{
				"interactionId": rec.InteractionID,
				"field":         "selectedOptionIds",
			})
		}
		for _, id := range ids {
			if err := addSelected("selectedOptionIds", id); err != nil {
				return nil, err
			}
		}
	}

	if hasSelected {
		ids, ok := parseNonEmptyStringSlice(raw["selected"])
		if !ok {
			return nil, errors.NewService("invalid-interaction-resolution", 400, "selected must be an array of non-empty strings", map[string]any{
				"interactionId": rec.InteractionID,
				"field":         "selected",
			})
		}
		for _, id := range ids {
			if err := addSelected("selected", id); err != nil {
				return nil, err
			}
		}
	}

	if !multiSelect && len(canonicalSelected) > 1 {
		return nil, errors.NewService("invalid-interaction-resolution", 400, "multi-select is not allowed", map[string]any{
			"interactionId": rec.InteractionID,
			"field":         "selectedOptionIds",
			"reason":        "multi-select-not-allowed",
		})
	}

	if !nonEmptyAnswer && len(canonicalSelected) == 0 && !hasData {
		switch {
		case hasAnswer:
			return nil, errors.NewService("invalid-interaction-resolution", 400, "answer must not be empty", map[string]any{
				"interactionId": rec.InteractionID,
				"field":         "answer",
			})
		case hasSelectedOptionIDs:
			return nil, errors.NewService("invalid-interaction-resolution", 400, "selectedOptionIds must not be empty", map[string]any{
				"interactionId": rec.InteractionID,
				"field":         "selectedOptionIds",
			})
		case hasSelected:
			return nil, errors.NewService("invalid-interaction-resolution", 400, "selected must not be empty", map[string]any{
				"interactionId": rec.InteractionID,
				"field":         "selected",
			})
		default:
			return nil, errors.NewService("invalid-interaction-resolution", 400, "ask_user resolution requires answer, selectedOption, selectedOptionIds, selected, or data", map[string]any{
				"interactionId": rec.InteractionID,
				"reason":        "empty-resolution",
			})
		}
	}

	if nonEmptyAnswer {
		out["answer"] = ans
	}
	if len(canonicalSelected) > 0 {
		out["selectedOptionIds"] = canonicalSelected
	}

	if hasData {
		dataVal := raw["data"]
		if _, err := util.CanonicalJSONBytes(dataVal); err != nil {
			return nil, errors.NewService("invalid-interaction-resolution", 400, "data must be JSON-serializable", map[string]any{
				"interactionId": rec.InteractionID,
				"field":         "data",
			}).WithCause(err)
		}
		if schema, ok := rec.Payload["responseSchema"].(map[string]any); ok && schema != nil {
			violation, err := tools.ArgumentViolation(schema, dataVal)
			if err != nil {
				return nil, errors.NewService("invalid-interaction-resolution", 400, "invalid responseSchema", map[string]any{
					"interactionId": rec.InteractionID,
					"field":         "data",
				}).WithCause(err)
			}
			if violation != nil {
				return nil, errors.NewService("invalid-interaction-resolution", 400, violation.Message, map[string]any{
					"interactionId": rec.InteractionID,
					"field":         violation.Field,
				})
			}
		}
		out["data"] = util.DeepCloneJSON(dataVal)
	}

	return out, nil
}

func extractValidOptionIDs(payload map[string]any) (map[string]struct{}, bool) {
	if payload == nil {
		return nil, false
	}
	rawOpts, exists := payload["options"]
	if !exists || rawOpts == nil {
		return nil, false
	}
	valid := make(map[string]struct{})
	switch opts := rawOpts.(type) {
	case []string:
		for _, s := range opts {
			if s != "" {
				valid[s] = struct{}{}
			}
		}
		return valid, true
	case []AskUserOption:
		for _, o := range opts {
			if o.ID != "" {
				valid[o.ID] = struct{}{}
			}
		}
		return valid, true
	case []any:
		for _, item := range opts {
			switch x := item.(type) {
			case string:
				if x != "" {
					valid[x] = struct{}{}
				}
			case map[string]any:
				if id, ok := x["id"].(string); ok && id != "" {
					valid[id] = struct{}{}
				}
			}
		}
		return valid, true
	default:
		return nil, false
	}
}

func parseNonEmptyStringSlice(raw any) ([]string, bool) {
	switch list := raw.(type) {
	case []string:
		for _, s := range list {
			if strings.TrimSpace(s) == "" {
				return nil, false
			}
		}
		return list, true
	case []any:
		out := make([]string, len(list))
		for i, item := range list {
			s, ok := item.(string)
			if !ok || strings.TrimSpace(s) == "" {
				return nil, false
			}
			out[i] = s
		}
		return out, true
	default:
		return nil, false
	}
}

func resolutionsEqual(existing records.InteractionRecord, normalized records.InteractionResolution) bool {
	if existing.Resolution == nil {
		return false
	}
	// Normalize existing resolution when comparing so cross-language records omitting "kind" still match idempotently.
	existingCanon := existing.Resolution
	if _, hasKind := existingCanon["kind"]; !hasKind {
		cp := make(map[string]any, len(existingCanon)+1)
		maps.Copy(cp, existingCanon)
		cp["kind"] = string(existing.Kind)
		existingCanon = cp
	}
	aBytes, errA := util.CanonicalJSONBytes(map[string]any(existingCanon))
	bBytes, errB := util.CanonicalJSONBytes(map[string]any(normalized))
	return errA == nil && errB == nil && bytes.Equal(aBytes, bBytes)
}

func loadPendingLocked(st *host.SessionState, filter PendingFilter) ([]records.InteractionRecord, error) {
	if st == nil || st.Journal == nil {
		return nil, nil
	}
	ws := st.Journal.WorkingSet()
	var out []records.InteractionRecord
	for key, raw := range ws {
		iid, ok := strings.CutPrefix(key, records.InteractionPrefix)
		if !ok || iid == "" {
			continue
		}
		rec, err := parseInteractionRecord(iid, raw)
		if err != nil {
			return nil, err
		}
		if rec.Status != records.InteractionStatusPending {
			continue
		}
		if !filter.matches(rec) {
			continue
		}
		out = append(out, rec)
	}
	sortInteractionRecords(out)
	return out, nil
}

func getInteractionLocked(st *host.SessionState, interactionID string) (records.InteractionRecord, bool, error) {
	if st == nil || st.Journal == nil || interactionID == "" {
		return records.InteractionRecord{}, false, nil
	}
	raw, err := st.Journal.GetRecord(records.InteractionKey(interactionID))
	if err != nil {
		return records.InteractionRecord{}, false, err
	}
	if raw == nil {
		return records.InteractionRecord{}, false, nil
	}
	rec, err := parseInteractionRecord(interactionID, raw)
	if err != nil {
		return records.InteractionRecord{}, false, err
	}
	return rec, true, nil
}

func parseInteractionRecord(expectedID string, raw any) (records.InteractionRecord, error) {
	switch v := raw.(type) {
	case records.InteractionRecord:
		if expectedID != "" && v.InteractionID != expectedID {
			return records.InteractionRecord{}, errors.NewService("corrupt-session", 503, "interactionId mismatch", nil)
		}
		return cloneInteractionRecord(v), nil
	case *records.InteractionRecord:
		if v == nil {
			return records.InteractionRecord{}, errors.NewService("corrupt-session", 503, "nil interaction record", nil)
		}
		if expectedID != "" && v.InteractionID != expectedID {
			return records.InteractionRecord{}, errors.NewService("corrupt-session", 503, "interactionId mismatch", nil)
		}
		return cloneInteractionRecord(*v), nil
	}

	obj, ok := raw.(map[string]any)
	if !ok || obj == nil {
		return records.InteractionRecord{}, errors.NewService("corrupt-session", 503, "interaction record is not an object", nil)
	}

	iid, _ := obj["interactionId"].(string)
	if iid == "" || (expectedID != "" && iid != expectedID) {
		return records.InteractionRecord{}, errors.NewService("corrupt-session", 503, "invalid interactionId", nil)
	}
	sid, _ := obj["sessionId"].(string)
	cid, _ := obj["conversationId"].(string)
	turnID, _ := obj["turnId"].(string)
	callRef, _ := obj["callRef"].(string)
	kind := records.InteractionKind(strField(obj, "kind"))
	status := records.InteractionStatus(strField(obj, "status"))
	createdAt, _ := obj["createdAt"].(string)
	expiresAt, _ := obj["expiresAt"].(string)
	tb := records.InteractionTimeoutBehavior(strField(obj, "timeoutBehavior"))
	if tb == "" {
		if kind == records.InteractionKindToolApproval {
			tb = records.InteractionTimeoutDenyAndFail
		} else {
			tb = records.InteractionTimeoutReturnNotice
		}
	}

	if sid == "" || cid == "" || !kind.IsValid() || !status.IsValid() || !tb.IsValid() || createdAt == "" || expiresAt == "" {
		return records.InteractionRecord{}, errors.NewService("corrupt-session", 503, "corrupt interaction record fields", nil)
	}

	var payload map[string]any
	if rawPayload, exists := obj["payload"]; exists && rawPayload != nil {
		pm, ok := rawPayload.(map[string]any)
		if !ok {
			return records.InteractionRecord{}, errors.NewService("corrupt-session", 503, "corrupt interaction payload", nil)
		}
		payload = clonePayloadMap(pm)
	} else {
		payload = map[string]any{}
	}

	var resolution records.InteractionResolution
	if rawRes, exists := obj["resolution"]; exists && rawRes != nil {
		rm, ok := rawRes.(map[string]any)
		if !ok {
			return records.InteractionRecord{}, errors.NewService("corrupt-session", 503, "corrupt interaction resolution", nil)
		}
		cloned, _ := util.DeepCloneJSON(rm).(map[string]any)
		resolution = records.InteractionResolution(cloned)
	}

	return records.InteractionRecord{
		InteractionID:   iid,
		SessionID:       sid,
		ConversationID:  cid,
		TurnID:          turnID,
		CallRef:         callRef,
		Kind:            kind,
		Payload:         payload,
		CreatedAt:       createdAt,
		ExpiresAt:       expiresAt,
		TimeoutBehavior: tb,
		Status:          status,
		Resolution:      resolution,
		SettledAt:       strField(obj, "settledAt"),
		CancelReason:    strField(obj, "cancelReason"),
	}, nil
}

func cloneInteractionRecord(rec records.InteractionRecord) records.InteractionRecord {
	cp := rec
	cp.Payload = clonePayloadMap(rec.Payload)
	if rec.Resolution != nil {
		cloned, _ := util.DeepCloneJSON(map[string]any(rec.Resolution)).(map[string]any)
		cp.Resolution = records.InteractionResolution(cloned)
	}
	return cp
}

func clonePayloadMap(m map[string]any) map[string]any {
	if m == nil {
		return map[string]any{}
	}
	cloned, _ := util.DeepCloneJSON(m).(map[string]any)
	if cloned == nil {
		return map[string]any{}
	}
	return cloned
}

func sortInteractionRecords(items []records.InteractionRecord) {
	slices.SortFunc(items, func(a, b records.InteractionRecord) int {
		if c := cmp.Compare(a.CreatedAt, b.CreatedAt); c != 0 {
			return c
		}
		return cmp.Compare(a.InteractionID, b.InteractionID)
	})
}

func resolveTimeoutMS(kind records.InteractionKind, explicit *uint64, profile *definitions.ProfileDefinition) uint64 {
	if explicit != nil && *explicit >= 1 {
		return *explicit
	}
	if kind == records.InteractionKindToolApproval {
		if profile != nil && profile.HumanInteraction != nil && profile.HumanInteraction.ApprovalTimeoutMS != nil && *profile.HumanInteraction.ApprovalTimeoutMS >= 1 {
			return *profile.HumanInteraction.ApprovalTimeoutMS
		}
		return definitions.DefaultApprovalTimeoutMS
	}
	if profile != nil && profile.HumanInteraction != nil && profile.HumanInteraction.AskTimeoutMS != nil && *profile.HumanInteraction.AskTimeoutMS >= 1 {
		return *profile.HumanInteraction.AskTimeoutMS
	}
	return definitions.DefaultAskTimeoutMS
}

func resolveTimeoutBehavior(
	kind records.InteractionKind,
	explicit records.InteractionTimeoutBehavior,
	profile *definitions.ProfileDefinition,
) records.InteractionTimeoutBehavior {
	if explicit != "" {
		return explicit
	}
	if kind == records.InteractionKindToolApproval {
		return records.InteractionTimeoutDenyAndFail
	}
	if profile != nil && profile.HumanInteraction != nil {
		if profile.HumanInteraction.OnAskTimeout == string(records.InteractionTimeoutFailTool) {
			return records.InteractionTimeoutFailTool
		}
	}
	return records.InteractionTimeoutReturnNotice
}

func isValidTimeoutBehaviorForKind(kind records.InteractionKind, b records.InteractionTimeoutBehavior) bool {
	switch kind {
	case records.InteractionKindAskUser:
		return b == records.InteractionTimeoutReturnNotice || b == records.InteractionTimeoutFailTool
	case records.InteractionKindToolApproval:
		return b == records.InteractionTimeoutDenyAndFail
	default:
		return false
	}
}

// safeDeadlineAfterMS computes a bounded RFC 3339 millisecond UTC expiry timestamp that never
// overflows int64 or exceeds year 9999 (`9999-12-31T23:59:59.999Z`), ensuring huge safe-int
// timeouts never collapse into unparsable timestamps that immediately expire.
func safeDeadlineAfterMS(timeoutMS uint64) string {
	nowMS := util.NowMS()
	if nowMS >= maxRFC3339EpochMS {
		return maxRFC3339ISO
	}
	var maxDelta uint64
	if nowMS >= 0 {
		maxDelta = uint64(maxRFC3339EpochMS - nowMS)
	} else {
		maxDelta = uint64(maxRFC3339EpochMS) + uint64(-(nowMS + 1)) + 1
	}
	if timeoutMS >= maxDelta {
		return maxRFC3339ISO
	}
	return util.ISOAtMS(nowMS + int64(timeoutMS))
}

func remainingStepDuration(expiresAt string) time.Duration {
	expMS, ok := util.EpochMS(expiresAt)
	if !ok {
		return 0
	}
	nowMS := util.NowMS()
	if expMS <= nowMS {
		return 0
	}
	var remMS int64
	if nowMS < 0 && expMS > math.MaxInt64+nowMS {
		remMS = maxDurationMS
	} else {
		remMS = expMS - nowMS
	}
	stepMS := min(remMS, maxTimerStepMS, maxDurationMS)
	return time.Duration(stepMS) * time.Millisecond
}

func startWaitTimer(clock util.Clock, d time.Duration) (<-chan time.Time, func()) {
	if d <= 0 {
		ch := make(chan time.Time, 1)
		ch <- clock.Now()
		return ch, func() {}
	}
	if _, isSystem := clock.(util.SystemClock); isSystem {
		t := time.NewTimer(d)
		return t.C, func() {
			t.Stop()
		}
	}
	return clock.After(d), func() {}
}

func contextCancelError(ctx context.Context) error {
	err := ctx.Err()
	if stderrors.Is(err, context.DeadlineExceeded) {
		return errors.NewService("timeout", 408, "interaction wait timed out", nil).WithCause(err)
	}
	return errors.NewService("cancelled", 499, "interaction wait cancelled", nil).WithCause(err)
}

func strField(m map[string]any, key string) string {
	s, _ := m[key].(string)
	return s
}
