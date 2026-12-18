package session

import (
	"context"
	stderrors "errors"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/LordCasser/solaris-agent/go/v2/internal/llm/wire"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/collaboration"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/host"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/sideband"
	"github.com/LordCasser/solaris-agent/go/v2/internal/storage"
)

func TestZeroLegacyAliasesAndPrivateJournal(t *testing.T) {
	// Verify ConversationHandle exposes NO Close() and NO FollowUp().
	handleType := reflect.TypeFor[*ConversationHandle]()
	for _, forbidden := range []string{"Close", "FollowUp"} {
		if _, exists := handleType.MethodByName(forbidden); exists {
			t.Fatalf("ConversationHandle must NOT expose legacy alias %q", forbidden)
		}
	}
	for _, required := range []string{"Submit", "Steer", "Interrupt", "Directive", "Cancel", "Terminate", "PostToInbox", "Configure", "Resume", "WhenIdle"} {
		if _, exists := handleType.MethodByName(required); !exists {
			t.Fatalf("ConversationHandle missing required method %q", required)
		}
	}

	// Verify ConversationRegistry exposes NO Close() (uses Terminate()).
	regType := reflect.TypeFor[*ConversationRegistry]()
	if _, exists := regType.MethodByName("Close"); exists {
		t.Fatal("ConversationRegistry must NOT expose legacy Close() method")
	}
	if _, exists := regType.MethodByName("Terminate"); !exists {
		t.Fatal("ConversationRegistry missing required Terminate() method")
	}

	// Verify Session & SessionInspector NEVER expose *storage.Journal publicly.
	journalType := reflect.TypeFor[*storage.Journal]()
	for _, typ := range []reflect.Type{reflect.TypeFor[*Session](), reflect.TypeFor[*SessionInspector]()} {
		for i := range typ.NumMethod() {
			m := typ.Method(i)
			for j := range m.Type.NumOut() {
				if m.Type.Out(j) == journalType {
					t.Fatalf("%v.%s leaks private *storage.Journal!", typ, m.Name)
				}
			}
		}
	}

	// Verify Session exposes NO legacy PostEvent method (uses PostToInbox).
	sessType := reflect.TypeFor[*Session]()
	if _, exists := sessType.MethodByName("PostEvent"); exists {
		t.Fatal("Session must NOT expose legacy PostEvent method")
	}
}

func TestSessionLifecycleCloseDrainsBeforeLockRelease(t *testing.T) {
	started := make(chan struct{}, 1)
	release := make(chan struct{})
	var closingCalls, closedCalls atomic.Int32

	env := newTestSessionEnv(t, testSessionOpts{
		acquireLock: true,
		handlers:    []streamHandler{blockingStreamHandler(started, release, "never")},
		onClosing:   func() { closingCalls.Add(1) },
		onClosed:    func() { closedCalls.Add(1) },
	})

	// While open, a second AcquireLock MUST fail because Session holds the VolumeLock.
	if _, err := storage.AcquireLock(env.dir, "session.lock", storage.LockScopeSession, env.sessionID, false); err == nil {
		t.Fatal("expected AcquireLock to fail while Session is open")
	}

	mainHandle, err := env.session.Conversation("main")
	if err != nil {
		t.Fatalf("Conversation(main): %v", err)
	}
	if _, err := mainHandle.Submit(t.Context(), "block me"); err != nil {
		t.Fatalf("Submit: %v", err)
	}
	<-started

	// Concurrent WhenIdle waiter MUST wake immediately with 503 session-closed on Close!
	idleErrCh := make(chan error, 1)
	go func() {
		idleErrCh <- env.session.WhenIdle(t.Context())
	}()

	// Singleflight concurrent Close calls must both succeed cleanly and invoke hooks once.
	var wg sync.WaitGroup
	errs := make([]error, 2)
	for i := range 2 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			errs[idx] = env.session.Close(t.Context())
		}(i)
	}
	wg.Wait()
	for i, e := range errs {
		if e != nil {
			t.Fatalf("Close[%d] returned error: %v", i, e)
		}
	}

	assertServiceErr(t, <-idleErrCh, "session-closed", 503)
	if closingCalls.Load() != 1 || closedCalls.Load() != 1 {
		t.Fatalf("expected onClosing=1, onClosed=1; got %d, %d", closingCalls.Load(), closedCalls.Load())
	}

	// Lock MUST have been released strictly AFTER Close finished draining.
	reLock, err := storage.AcquireLock(env.dir, "session.lock", storage.LockScopeSession, env.sessionID, false)
	if err != nil {
		t.Fatalf("expected AcquireLock to succeed after Session.Close: %v", err)
	}
	_ = reLock.Release()

	// Subsequent queries after Close return 503 session-closed.
	_, err = env.session.View()
	assertServiceErr(t, err, "session-closed", 503)

	// ReserveForDeletion is atomic single-winner.
	if !env.session.ReserveForDeletion() {
		t.Fatal("first ReserveForDeletion should return true")
	}
	if env.session.ReserveForDeletion() {
		t.Fatal("second ReserveForDeletion should return false")
	}
	if !env.session.IsDeleteReserved() {
		t.Fatal("IsDeleteReserved should be true")
	}
}

func TestWhenIdleAndWhenConversationIdleZeroPolling(t *testing.T) {
	started := make(chan struct{}, 1)
	release := make(chan struct{})
	env := newTestSessionEnv(t, testSessionOpts{
		handlers: []streamHandler{blockingStreamHandler(started, release, "main-done")},
	})

	child, err := env.session.Conversations().Create(t.Context(), CreateConversationOptions{
		ConversationID: "child_idle",
		ParentID:       "main",
		ProfileID:      "worker",
	})
	if err != nil {
		t.Fatalf("Create child: %v", err)
	}

	// Persist an unrecovered durable `subtree-close:*` record to verify WhenIdle NEVER waits on it!
	if err := env.session.Core().WithState(t.Context(), func(st *host.SessionState) error {
		_, err := env.session.Core().CommitWithTimelineLocked(st, []storage.Change{{
			ID: records.SubtreeCloseKey("ghost_conv"),
			Value: records.SubtreeCloseRecord{
				TargetConversationID: "ghost_conv",
				Status:               records.SubtreeCloseClosing,
				StartedAt:            "2026-01-01T00:00:00.000Z",
			},
		}}, host.CommitOptions{})
		return err
	}); err != nil {
		t.Fatalf("persist unrecovered subtree-close: %v", err)
	}

	// WhenIdle MUST return immediately even with persisted unrecovered `subtree-close:*`!
	if err := env.session.WhenIdle(t.Context()); err != nil {
		t.Fatalf("WhenIdle should NOT wait on persisted subtree-close:*: %v", err)
	}

	// Start a blocking turn on main.
	mainH, err := env.session.Conversation("main")
	if err != nil {
		t.Fatalf("Conversation(main): %v", err)
	}
	if _, err := mainH.Submit(t.Context(), "work"); err != nil {
		t.Fatalf("Submit main: %v", err)
	}
	<-started

	// Sibling isolation: WhenConversationIdle(child_idle) MUST return immediately while main is busy!
	if err := child.WhenIdle(t.Context()); err != nil {
		t.Fatalf("child.WhenIdle must NOT be blocked by busy sibling main: %v", err)
	}

	// Deadline expiration MUST return ServiceError(timeout, 408) wrapping context.DeadlineExceeded!
	shortCtx, cancel := context.WithTimeout(t.Context(), 30*time.Millisecond)
	defer cancel()
	timeoutErr := env.session.WhenIdle(shortCtx)
	assertServiceErr(t, timeoutErr, "timeout", 408)
	if !stderrors.Is(timeoutErr, context.DeadlineExceeded) {
		t.Fatalf("WhenIdle timeout MUST wrap context.DeadlineExceeded; got %v", timeoutErr)
	}

	// Release main turn -> WhenIdle settles promptly.
	close(release)
	if err := env.session.WhenIdle(t.Context()); err != nil {
		t.Fatalf("WhenIdle after release: %v", err)
	}

	// In-memory close barrier blocks ONLY that conversation (not siblings) and wakes on release!
	relBarrier := env.session.Core().EnterCloseBarrier([]string{"child_idle"})
	if err := mainH.WhenIdle(t.Context()); err != nil {
		t.Fatalf("mainH.WhenIdle must not be blocked by child close barrier: %v", err)
	}
	barrierDone := make(chan error, 1)
	go func() {
		barrierDone <- child.WhenIdle(t.Context())
	}()
	time.Sleep(15 * time.Millisecond)
	select {
	case err := <-barrierDone:
		t.Fatalf("child.WhenIdle returned early while in-memory close barrier held: %v", err)
	default:
	}
	relBarrier()
	if err := <-barrierDone; err != nil {
		t.Fatalf("child.WhenIdle after barrier release: %v", err)
	}

	// Per-cid in-flight sideband/probe blocks WhenConversationIdle(cid) and WhenIdle, not siblings!
	sbStarted := make(chan struct{}, 1)
	sbRelease := make(chan struct{})
	env.proto.Push(blockingStreamHandler(sbStarted, sbRelease, "sideband-answer"))

	sbDone := make(chan error, 1)
	go func() {
		_, sbErr := child.Sideband(t.Context(), sideband.SidebandOptions{
			Prompt: "summarize",
		})
		sbDone <- sbErr
	}()
	<-sbStarted

	// Main is still idle while child runs sideband!
	if err := mainH.WhenIdle(t.Context()); err != nil {
		t.Fatalf("mainH.WhenIdle should ignore sibling sideband: %v", err)
	}
	childWait := make(chan error, 1)
	go func() {
		childWait <- child.WhenIdle(t.Context())
	}()
	time.Sleep(15 * time.Millisecond)
	select {
	case err := <-childWait:
		t.Fatalf("child.WhenIdle returned early while sideband in-flight: %v", err)
	default:
	}
	close(sbRelease)
	if err := <-sbDone; err != nil {
		t.Fatalf("child.Sideband: %v", err)
	}
	if err := <-childWait; err != nil {
		t.Fatalf("child.WhenIdle after sideband: %v", err)
	}

	// Unknown conversation returns 404 conversation-not-found.
	assertServiceErr(t, env.session.WhenConversationIdle(t.Context(), "no_such_conv"), "conversation-not-found", 404)
}

func TestConversationHandleVerbsAndProjections(t *testing.T) {
	env := newTestSessionEnv(t, testSessionOpts{
		handlers: []streamHandler{
			func(context.Context, wire.ModelRequest) (wire.ModelStream, error) {
				return textReplyStream("hello from model", 100, 40), nil
			},
		},
	})

	mainH, err := env.session.Conversations().Foreground()
	if err != nil {
		t.Fatalf("Foreground: %v", err)
	}
	if mainH.ID() != "main" {
		t.Fatalf("expected foreground=main, got %q", mainH.ID())
	}

	// Subscribe to WatchStream before submit.
	stream, err := mainH.Watch(t.Context(), WatchOptions{})
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	defer func() { _ = stream.Close() }()
	firstEv, err := stream.Next(t.Context())
	if err != nil || strField(firstEv, "type") != "snapshot" {
		t.Fatalf("expected initial snapshot watch event, got %v err=%v", firstEv, err)
	}

	// Submit text message and await completion.
	res, err := mainH.Submit(t.Context(), "hello world", SubmitOptions{RequestID: "req-1"})
	if err != nil {
		t.Fatalf("Submit: %v", err)
	}
	if !res.Accepted || res.TurnID == "" {
		t.Fatalf("unexpected submit result: %+v", res)
	}
	if err := mainH.WhenIdle(t.Context()); err != nil {
		t.Fatalf("WhenIdle: %v", err)
	}

	// Verify read-only projections.
	msgs, err := mainH.Messages()
	if err != nil || len(msgs) < 2 {
		t.Fatalf("Messages: got %d err=%v", len(msgs), err)
	}
	resp, err := mainH.Response()
	if err != nil || strField(resp, "output") != "hello from model" {
		t.Fatalf("Response: got %v err=%v", resp, err)
	}
	turns, err := mainH.Turns()
	if err != nil || len(turns) != 1 {
		t.Fatalf("Turns: got %d err=%v", len(turns), err)
	}
	usage, err := mainH.Usage()
	if err != nil || usage == nil || usage.Totals.Tokens.Input.Observed == nil || *usage.Totals.Tokens.Input.Observed == 0 {
		t.Fatalf("Usage: got %+v err=%v", usage, err)
	}
	budget, err := mainH.ContextBudget()
	if err != nil || budget.Model != "p/m1" || budget.AvailableInputBudget == 0 {
		t.Fatalf("ContextBudget: got %+v err=%v", budget, err)
	}
	ctxView, err := mainH.Context()
	if err != nil || ctxView.ConversationID != "main" || ctxView.MessageCount < 2 {
		t.Fatalf("Context: got %+v err=%v", ctxView, err)
	}
	view, err := env.session.View()
	if err != nil || !view.Compatible || view.SessionID != env.sessionID {
		t.Fatalf("View: got %+v err=%v", view, err)
	}

	// Cancel on persistent conversation keeps it idle (NEVER closes persistent!).
	cancelRes, err := mainH.Cancel(t.Context(), CancelOptions{RequestID: "cancel-req-1"})
	if err != nil {
		t.Fatalf("Cancel: %v", err)
	}
	if cancelRes.Lifecycle != string(records.LifecycleIdle) {
		t.Fatalf("persistent conversation must remain idle on cancel, got %q", cancelRes.Lifecycle)
	}

	// Cancel on non-root ephemeral conversation auto-closes it!
	ephH, err := env.session.Conversations().Create(t.Context(), CreateConversationOptions{
		ConversationID: "eph_1",
		ParentID:       "main",
		ProfileID:      "ephemeral_worker",
	})
	if err != nil {
		t.Fatalf("Create ephemeral_worker: %v", err)
	}
	ephCancel, err := ephH.Cancel(t.Context())
	if err != nil {
		t.Fatalf("ephH.Cancel: %v", err)
	}
	if ephCancel.Lifecycle != string(records.LifecycleClosed) {
		t.Fatalf("non-root ephemeral conversation must auto-close on cancel, got %q", ephCancel.Lifecycle)
	}
}

func TestRegistryCreateReparentTerminateAndQuotas(t *testing.T) {
	env := newTestSessionEnv(t, testSessionOpts{maxOpenChildren: 2})
	reg := env.session.Conversations()

	// Create 2 children under main (limit = 2).
	c1, err := reg.Create(t.Context(), CreateConversationOptions{
		ConversationID: "c1",
		ParentID:       "main",
		ProfileID:      "worker",
	})
	if err != nil {
		t.Fatalf("Create c1: %v", err)
	}
	c2, err := reg.Create(t.Context(), CreateConversationOptions{
		ConversationID: "c2",
		ParentID:       "main",
		ProfileID:      "worker",
	})
	if err != nil {
		t.Fatalf("Create c2: %v", err)
	}

	// 3rd child exceeds maxOpenChildren -> 409 max-open-children { parentId, limit }!
	_, err = reg.Create(t.Context(), CreateConversationOptions{
		ConversationID: "c3",
		ParentID:       "main",
		ProfileID:      "worker",
	})
	se := assertServiceErr(t, err, "max-open-children", 409)
	if se.Details["parentId"] != "main" {
		t.Fatalf("expected parentId=main in details, got %v", se.Details)
	}

	// HasAnyDescendants on main is true, on c1 is false.
	hasDesc, err := reg.HasAnyDescendants("main")
	if err != nil || !hasDesc {
		t.Fatalf("expected main HasAnyDescendants=true, got %v err=%v", hasDesc, err)
	}
	hasDescC1, err := reg.HasAnyDescendants("c1")
	if err != nil || hasDescC1 {
		t.Fatalf("expected c1 HasAnyDescendants=false, got %v err=%v", hasDescC1, err)
	}

	// Create grandchild g1 under c1.
	g1, err := reg.Create(t.Context(), CreateConversationOptions{
		ConversationID: "g1",
		ParentID:       "c1",
		ProfileID:      "worker",
	})
	if err != nil {
		t.Fatalf("Create g1: %v", err)
	}

	// Reparent precheck 1: not-found.
	_, err = reg.Reparent(t.Context(), "missing", "main")
	assertServiceErr(t, err, "conversation-not-found", 404)

	// Reparent precheck 2: cannot-reparent-root.
	_, err = reg.Reparent(t.Context(), "main", "c1")
	se = assertServiceErr(t, err, "invalid-reparent", 409)
	if se.Details["reason"] != "cannot-reparent-root" {
		t.Fatalf("expected reason=cannot-reparent-root, got %v", se.Details)
	}

	// Reparent precheck 3: cycle / self-reparent.
	_, err = reg.Reparent(t.Context(), "c1", "c1")
	assertServiceErr(t, err, "reparent-cycle", 409)
	_, err = reg.Reparent(t.Context(), "c1", "g1")
	assertServiceErr(t, err, "reparent-cycle", 409)

	// Reparent precheck 4: active subtree closing barrier -> 409 conversation-closed!
	relBarrier := env.session.Core().EnterCloseBarrier([]string{"g1"})
	_, err = reg.Reparent(t.Context(), "c1", "c2")
	assertServiceErr(t, err, "conversation-closed", 409)
	relBarrier()

	// Valid reparent: move c1 (with grandchild g1) under c2 -> monotonic remainingDepth tightening!
	rep, err := reg.Reparent(t.Context(), "c1", "c2")
	if err != nil {
		t.Fatalf("Reparent c1 -> c2: %v", err)
	}
	if strField(rep, "parentId") != "c2" {
		t.Fatalf("expected parentId=c2, got %v", rep["parentId"])
	}
	g1Snap, err := g1.Snapshot()
	if err != nil {
		t.Fatalf("g1.Snapshot: %v", err)
	}
	if d, _ := u64Field(g1Snap, "depth"); d != 3 {
		t.Fatalf("expected g1 depth=3 after reparent, got %d", d)
	}
	if rem, _ := u64Field(g1Snap, "remainingDepth"); rem != 0 {
		t.Fatalf("expected g1 remainingDepth=0 (monotonically tightened), got %d", rem)
	}

	// Move foreground to g1, then terminate c2 (which closes c2 -> c1 -> g1 and resets foreground to main!).
	if err := reg.SetForeground(t.Context(), "g1"); err != nil {
		t.Fatalf("SetForeground(g1): %v", err)
	}

	// Root cannot be terminated -> 409 cannot-close-root.
	_, err = reg.Terminate(t.Context(), "main")
	assertServiceErr(t, err, "cannot-close-root", 409)

	termRes, err := c2.Terminate(t.Context())
	if err != nil {
		t.Fatalf("c2.Terminate: %v", err)
	}
	if termRes.AlreadyClosed || termRes.ClosedSubtreeCount != 3 || termRes.Lifecycle != string(records.LifecycleClosed) {
		t.Fatalf("unexpected terminate result: %+v", termRes)
	}

	// Displaced foreground MUST have been reset back to main!
	fg, err := reg.Foreground()
	if err != nil || fg.ID() != "main" {
		t.Fatalf("expected displaced foreground reset to main, got %v err=%v", fg, err)
	}

	// Idempotent second Terminate returns AlreadyClosed=true, ClosedSubtreeCount=0.
	termAgain, err := c2.Terminate(t.Context())
	if err != nil || !termAgain.AlreadyClosed || termAgain.ClosedSubtreeCount != 0 {
		t.Fatalf("unexpected idempotent second terminate: %+v err=%v", termAgain, err)
	}

	// Reparent on already-closed target -> 409 invalid-reparent.
	_, err = reg.Reparent(t.Context(), "c1", "main")
	assertServiceErr(t, err, "invalid-reparent", 409)

	// Parent maxOpenChildren slot is now free -> creating c3 under main succeeds!
	if _, err := reg.Create(t.Context(), CreateConversationOptions{
		ConversationID: "c3",
		ParentID:       "main",
		ProfileID:      "worker",
	}); err != nil {
		t.Fatalf("expected c3 creation after c2 termination freed slot: %v", err)
	}
	_ = c1
}

func TestPostToInboxIdempotencyCoalesceWakeAndClosed(t *testing.T) {
	env := newTestSessionEnv(t, testSessionOpts{})
	reg := env.session.Conversations()
	child, err := reg.Create(t.Context(), CreateConversationOptions{
		ConversationID: "inbox_target",
		ParentID:       "main",
		ProfileID:      "worker",
	})
	if err != nil {
		t.Fatalf("Create inbox_target: %v", err)
	}

	// 1. wake=if_active does NOT wake an idle target.
	r1, err := child.PostToInbox(t.Context(), PostToInboxOptions{
		Source:      "webhook",
		Content:     "event-1",
		CoalesceKey: "k1",
		Wake:        records.PostToInboxWakeIfActive,
		RequestID:   "evt-req-1",
	})
	if err != nil {
		t.Fatalf("PostToInbox 1: %v", err)
	}
	if r1.Delivery != collaboration.PostToInboxDeliveryQueuedIdle || r1.Replayed || r1.Status != "queued" || r1.Woke || r1.CommitSeq == 0 {
		t.Fatalf("unexpected r1: %+v", r1)
	}

	// 2. Idempotent replay with same requestId -> Replayed=true!
	r1Replay, err := child.PostToInbox(t.Context(), PostToInboxOptions{
		Source:      "webhook",
		Content:     "event-1",
		CoalesceKey: "k1",
		Wake:        records.PostToInboxWakeIfActive,
		RequestID:   "evt-req-1",
	})
	if err != nil || !r1Replay.Replayed || r1Replay.MessageID != r1.MessageID || r1Replay.CommitSeq != r1.CommitSeq {
		t.Fatalf("expected idempotent replay, got %+v err=%v", r1Replay, err)
	}

	// 3. Different payload with same requestId -> 409 request-id-conflict!
	_, err = child.PostToInbox(t.Context(), PostToInboxOptions{
		Source:    "webhook",
		Content:   "different-content",
		Wake:      records.PostToInboxWakeIfActive,
		RequestID: "evt-req-1",
	})
	assertServiceErr(t, err, "request-id-conflict", 409)

	// 4. Same coalesceKey with new requestId coalesces into existing queued inbox message!
	rCoalesced, err := child.PostToInbox(t.Context(), PostToInboxOptions{
		Source:      "webhook",
		Content:     "event-1-updated",
		CoalesceKey: "k1",
		Wake:        records.PostToInboxWakeNever,
		RequestID:   "evt-req-2",
	})
	if err != nil || !rCoalesced.Coalesced || rCoalesced.CoalesceCount != 2 || rCoalesced.Delivery != collaboration.PostToInboxDeliveryQueuedIdle {
		t.Fatalf("expected coalesced inbox write, got %+v err=%v", rCoalesced, err)
	}

	// 5. wake=always wakes an idle target atomically in ONE commit and runs its turn!
	rWake, err := child.PostToInbox(t.Context(), PostToInboxOptions{
		Source:  "scheduler",
		Content: "wake up now",
		Wake:    records.PostToInboxWakeAlways,
	})
	if err != nil {
		t.Fatalf("PostToInbox wake=always: %v", err)
	}
	if rWake.Delivery != collaboration.PostToInboxDeliveryWokeIdleTurn || rWake.Status != "woken" || !rWake.Woke || rWake.TurnID == "" {
		t.Fatalf("expected delivery=woke_idle_turn with turnId, got %+v", rWake)
	}
	if err := child.WhenIdle(t.Context()); err != nil {
		t.Fatalf("child.WhenIdle after inbox wake: %v", err)
	}

	// 6. Paused target is NEVER woken by wake=always (`delivery: queued_paused`).
	if err := env.session.Core().WithState(t.Context(), func(st *host.SessionState) error {
		conv := st.GetConversation("inbox_target")
		conv["lifecycle"] = string(records.LifecyclePaused)
		conv["pauseReason"] = string(records.PauseReasonUserInterrupt)
		_, err := env.session.Core().CommitWithTimelineLocked(st, []storage.Change{{
			ID:    records.ConversationKey("inbox_target"),
			Value: conv,
		}}, host.CommitOptions{})
		return err
	}); err != nil {
		t.Fatalf("pause inbox_target: %v", err)
	}
	rPaused, err := child.PostToInbox(t.Context(), PostToInboxOptions{
		Source:  "scheduler",
		Content: "while paused",
		Wake:    records.PostToInboxWakeAlways,
	})
	if err != nil || rPaused.Delivery != collaboration.PostToInboxDeliveryQueuedPaused {
		t.Fatalf("expected queued_paused, got %+v err=%v", rPaused, err)
	}

	// 7. Terminated target returns 409 target-closed with `{ conversationId, canAsk: true }`!
	if _, err := child.Terminate(t.Context()); err != nil {
		t.Fatalf("Terminate inbox_target: %v", err)
	}
	_, err = child.PostToInbox(t.Context(), PostToInboxOptions{
		Source:  "scheduler",
		Content: "after close",
	})
	se := assertServiceErr(t, err, "target-closed", 409)
	if se.Details["conversationId"] != "inbox_target" || se.Details["canAsk"] != true {
		t.Fatalf("expected target-closed details {conversationId, canAsk:true}, got %v", se.Details)
	}
}
