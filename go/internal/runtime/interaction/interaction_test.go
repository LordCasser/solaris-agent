package interaction

import (
	"context"
	"encoding/json"
	stderrors "errors"
	"io"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/LordCasser/solaris-agent/go/v2/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/host"
	"github.com/LordCasser/solaris-agent/go/v2/internal/storage"
	"github.com/LordCasser/solaris-agent/go/v2/internal/surface"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

// ==================== Test Fixtures ====================

type fakeTimerWaiter struct {
	deadline time.Time
	ch       chan time.Time
	fired    bool
}

type testFakeClock struct {
	mu      sync.Mutex
	now     time.Time
	waiters []*fakeTimerWaiter
}

func newTestFakeClock(start time.Time) *testFakeClock {
	return &testFakeClock{now: start.UTC()}
}

func (c *testFakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *testFakeClock) NowISO() string {
	return util.FormatISO(c.Now())
}

func (c *testFakeClock) After(d time.Duration) <-chan time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	ch := make(chan time.Time, 1)
	if d <= 0 {
		ch <- c.now
		return ch
	}
	c.waiters = append(c.waiters, &fakeTimerWaiter{
		deadline: c.now.Add(d),
		ch:       ch,
	})
	return ch
}

func (c *testFakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	now := c.now
	var toFire []*fakeTimerWaiter
	remaining := c.waiters[:0]
	for _, w := range c.waiters {
		if !w.fired && !w.deadline.After(now) {
			w.fired = true
			toFire = append(toFire, w)
		} else if !w.fired {
			remaining = append(remaining, w)
		}
	}
	c.waiters = remaining
	c.mu.Unlock()

	for _, w := range toFire {
		w.ch <- now
	}
}

func (c *testFakeClock) JumpWithoutFiring(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

func newTestSessionCore(t *testing.T, hitl *definitions.HumanInteractionOptions) (*host.SessionCore, *definitions.ProfileDefinition) {
	t.Helper()
	prof, err := definitions.DefineProfile(definitions.ProfileOptions{
		ID: "default",
		Models: definitions.ProfileModelsOptions{
			Default: "p/m1",
			Allowed: []string{"p/m1"},
		},
		HumanInteraction: hitl,
	})
	if err != nil {
		t.Fatalf("DefineProfile: %v", err)
	}
	snap, err := surface.BuildSurfaceSnapshot(surface.BuildSurfaceOptions{
		Generation: 1,
		Providers: []map[string]any{{
			"id":      "p",
			"type":    "chat-completions",
			"baseUrl": "https://example.invalid/v1",
			"auth": map[string]any{
				"scheme":        "bearer",
				"credentialRef": "secret",
			},
			"models": []any{map[string]any{
				"id":              "m1",
				"contextTokens":   32768,
				"maxOutputTokens": 4096,
			}},
		}},
		Profiles: []*definitions.ProfileDefinition{prof},
	})
	if err != nil {
		t.Fatalf("BuildSurfaceSnapshot: %v", err)
	}

	dir := t.TempDir()
	j, err := storage.OpenJournal(filepath.Join(dir, "journal.jsonl"), storage.JournalOpenOptions{
		SessionID:    "sess-hitl",
		ArtifactsDir: filepath.Join(dir, "artifacts"),
		IndexDir:     filepath.Join(dir, "index"),
	})
	if err != nil {
		t.Fatalf("OpenJournal: %v", err)
	}
	t.Cleanup(func() {
		_ = j.Close()
	})

	core, err := host.NewSessionCore(host.SessionCoreConfig{
		SessionID:    "sess-hitl",
		DataDir:      dir,
		ArtifactsDir: filepath.Join(dir, "artifacts"),
		Journal:      j,
		Surface:      snap,
	})
	if err != nil {
		t.Fatalf("NewSessionCore: %v", err)
	}
	t.Cleanup(func() {
		core.FinalizeClosed()
	})

	stamp := util.NowISO()
	makeConv := func(cid string, parent any, depth uint32) map[string]any {
		return map[string]any{
			"conversationId":  cid,
			"parentId":        parent,
			"depth":           depth,
			"remainingDepth":  uint32(2),
			"maxDepthCeiling": uint32(2),
			"profileKey":      "default",
			"createdBy":       map[string]any{"kind": "host"},
			"toolPool":        map[string]any{"mode": "locked", "tools": []any{}},
			"retention":       "persistent",
			"activeBinding": map[string]any{
				"model":        "p/m1",
				"allowAskUser": true,
				"loadedSkills": []any{},
			},
			"lifecycle":      "idle",
			"activeTurnId":   nil,
			"activeBranchId": "b-init",
			"messageCount":   uint64(0),
			"stagedEvents":   []any{},
			"createdAt":      stamp,
		}
	}
	meta := map[string]any{
		"sessionId":                "sess-hitl",
		"schemaVersion":            records.SessionSchemaVersion,
		"rootConversationId":       "main",
		"rootProfileId":            "default",
		"foregroundConversationId": "main",
		"createdAt":                stamp,
	}
	initInfo, err := surface.ComputeImplementationHash(snap, surface.ActiveBranchSeeds{
		RootProfileID:  "default",
		SeedProfileIDs: []string{"default"},
		BoundModelKeys: []string{"p/m1"},
	})
	if err != nil {
		t.Fatalf("ComputeImplementationHash: %v", err)
	}

	err = core.WithState(t.Context(), func(st *host.SessionState) error {
		_, err := core.CommitWithTimelineLocked(st, []storage.Change{
			{ID: records.SessionMetaKey, Value: meta},
			{ID: records.ConversationKey("main"), Value: makeConv("main", nil, 0)},
			{ID: records.ConversationKey("child-1"), Value: makeConv("child-1", "main", 1)},
			{ID: records.BindingKey, Value: records.BindingRecord{
				BoundHash:     initInfo.Hash,
				AvailableHash: initInfo.Hash,
				BoundAt:       stamp,
			}},
		}, host.CommitOptions{
			EmitSafePoint:   true,
			PointReason:     records.PointKindSessionStart,
			InitialBranchID: "b-init",
		})
		return err
	})
	if err != nil {
		t.Fatalf("seed core: %v", err)
	}
	return core, prof
}

func u64Ptr(v uint64) *uint64 { return &v }

// ==================== 1. Durable Non-Destructive Queue, Idempotency & Conflicts ====================

func TestOpenPendingListPendingNonDestructiveResolveIdempotencyAndConflict(t *testing.T) {
	ctx := t.Context()
	core, prof := newTestSessionCore(t, &definitions.HumanInteractionOptions{
		AllowAskUser:      true,
		AskTimeoutMS:      u64Ptr(15_000),
		ApprovalTimeoutMS: u64Ptr(20_000),
	})

	hookCh := make(chan records.InteractionRecord, 4)
	ch := NewInteractionChannel(core, func(rec records.InteractionRecord) {
		hookCh <- rec
	})
	defer ch.Close()

	// Closed / closing conversation barrier rejects OpenPending with 409 conversation-closed.
	releaseBarrier := core.EnterCloseBarrier([]string{"child-1"})
	_, err := ch.OpenPending(ctx, OpenInteractionRequest{
		ConversationID: "child-1",
		TurnID:         "t-1",
		CallRef:        "c-closed",
		Kind:           records.InteractionKindAskUser,
		Payload:        map[string]any{"question": "blocked?"},
		Profile:        prof,
	})
	if !errors.IsCode(err, "conversation-closed") {
		t.Fatalf("expected 409 conversation-closed under barrier, got %v", err)
	}
	releaseBarrier()

	// Open an ask_user interaction with structured options & schema.
	askRec, err := ch.OpenPending(ctx, OpenInteractionRequest{
		ConversationID: "main",
		TurnID:         "t-1",
		CallRef:        "c-ask-1",
		Kind:           records.InteractionKindAskUser,
		Payload: map[string]any{
			"question": "Pick target environment",
			"options": []any{
				map[string]any{"id": "staging", "label": "Staging"},
				map[string]any{"id": "prod", "label": "Production"},
			},
			"multiSelect":   false,
			"allowFreeText": false,
			"responseSchema": map[string]any{
				"type":       "object",
				"required":   []any{"confirm"},
				"properties": map[string]any{"confirm": map[string]any{"type": "boolean"}},
			},
		},
		Profile: prof,
	})
	if err != nil {
		t.Fatalf("OpenPending ask_user: %v", err)
	}
	if askRec.Status != records.InteractionStatusPending || askRec.ExpiresAt == "" {
		t.Fatalf("unexpected askRec: %+v", askRec)
	}

	// Open a tool_approval interaction on child-1.
	appRec, err := ch.OpenPending(ctx, OpenInteractionRequest{
		ConversationID: "child-1",
		TurnID:         "t-2",
		CallRef:        "c-app-1",
		Kind:           records.InteractionKindToolApproval,
		Payload:        map[string]any{"toolName": "drop_db", "summary": "Confirm drop_db"},
		Profile:        prof,
	})
	if err != nil {
		t.Fatalf("OpenPending tool_approval: %v", err)
	}

	// onInteraction received both pending interactions lock-free.
	seenHook := make(map[string]records.InteractionStatus, 2)
	for range 2 {
		select {
		case rec := <-hookCh:
			seenHook[rec.InteractionID] = rec.Status
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for onInteraction callbacks")
		}
	}
	if seenHook[askRec.InteractionID] != records.InteractionStatusPending ||
		seenHook[appRec.InteractionID] != records.InteractionStatusPending {
		t.Fatalf("unexpected onInteraction records: %+v", seenHook)
	}

	// Verify locked pending helpers (zero pread).
	if err := core.WithState(ctx, func(st *host.SessionState) error {
		if !HasPendingForConversationLocked(st, "main") || !HasPendingAskUserLocked(st, "main") {
			t.Fatal("expected pending ask_user on main")
		}
		if !HasPendingForConversationLocked(st, "child-1") || HasPendingAskUserLocked(st, "child-1") {
			t.Fatal("expected pending tool_approval (not ask_user) on child-1")
		}
		if HasPendingForConversationLocked(st, "unknown") {
			t.Fatal("unexpected pending on unknown conversation")
		}
		return nil
	}); err != nil {
		t.Fatalf("WithState check: %v", err)
	}

	// Non-destructive ListPending reads (repeated reads + mutation isolation).
	list1, err := ch.ListPending(ctx, PendingFilter{})
	if err != nil || len(list1) != 2 {
		t.Fatalf("ListPending all: len=%d err=%v", len(list1), err)
	}
	list1[0].Payload["question"] = "MUTATED"
	list2, err := ch.ListPending(ctx, PendingFilter{ConversationID: "main", Kind: records.InteractionKindAskUser})
	if err != nil || len(list2) != 1 || list2[0].Payload["question"] != "Pick target environment" {
		t.Fatalf("ListPending filtered / deep copy broken: %+v err=%v", list2, err)
	}

	// Unknown ID -> 404 interaction-not-found.
	if _, err := ch.Get(ctx, "no-such-id"); !errors.IsCode(err, "interaction-not-found") {
		t.Fatalf("expected 404 interaction-not-found from Get, got %v", err)
	}
	if _, err := ch.Resolve(ctx, "no-such-id", records.InteractionResolution{"answer": "x"}); !errors.IsCode(err, "interaction-not-found") {
		t.Fatalf("expected 404 interaction-not-found from Resolve, got %v", err)
	}

	// Validation errors -> 400 invalid-interaction-resolution.
	badResolutions := []records.InteractionResolution{
		nil,
		{},
		{"kind": "tool_approval", "answer": "wrong-kind"},
		{"answer": "free text disallowed"},
		{"selectedOption": "unknown"},
		{"selectedOptionIds": []string{"unknown"}},
		{"selectedOptionIds": []string{"staging", "prod"}}, // multiSelect=false
		{"data": map[string]any{"confirm": "not-bool"}},
	}
	for i, bad := range badResolutions {
		if _, err := ch.Resolve(ctx, askRec.InteractionID, bad); !errors.IsCode(err, "invalid-interaction-resolution") {
			t.Fatalf("case %d: expected 400 invalid-interaction-resolution, got %v", i, err)
		}
	}
	if _, err := ch.Resolve(ctx, appRec.InteractionID, records.InteractionResolution{"approved": "yes"}); !errors.IsCode(err, "invalid-interaction-resolution") {
		t.Fatalf("expected 400 invalid-interaction-resolution for non-bool approved, got %v", err)
	}

	// Start AwaitResolution + capture StateNotifyCh BEFORE Resolve to verify wakeup.
	stateCh := core.StateNotifyCh()
	awaitDone := make(chan *records.InteractionRecord, 1)
	awaitErr := make(chan error, 1)
	go func() {
		r, e := ch.AwaitResolution(ctx, askRec.InteractionID)
		if e != nil {
			awaitErr <- e
			return
		}
		awaitDone <- r
	}()

	// Valid resolve commits atomically.
	resolved1, err := ch.Resolve(ctx, askRec.InteractionID, records.InteractionResolution{
		"selectedOptionIds": []string{"staging"},
		"data":              map[string]any{"confirm": true},
	})
	if err != nil {
		t.Fatalf("Resolve ask_user: %v", err)
	}
	if resolved1.Status != records.InteractionStatusResolved || resolved1.SettledAt == "" {
		t.Fatalf("unexpected resolved1: %+v", resolved1)
	}

	// StateNotifyCh woke up for SIGTTIN / WhenIdle observers.
	select {
	case <-stateCh:
	case <-time.After(time.Second):
		t.Fatal("expected SessionCore.StateNotifyCh wakeup on Resolve")
	}

	// AwaitResolution woke up with authoritative resolved record.
	select {
	case e := <-awaitErr:
		t.Fatalf("AwaitResolution error: %v", e)
	case awaited := <-awaitDone:
		if awaited.Status != records.InteractionStatusResolved || awaited.InteractionID != askRec.InteractionID {
			t.Fatalf("unexpected awaited record: %+v", awaited)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("AwaitResolution timed out")
	}

	// Identical repeat Resolve is strictly idempotent (with or without explicit "kind").
	resolved2, err := ch.Resolve(ctx, askRec.InteractionID, records.InteractionResolution{
		"kind":              "ask_user",
		"selectedOptionIds": []string{"staging"},
		"data":              map[string]any{"confirm": true},
	})
	if err != nil {
		t.Fatalf("idempotent replay failed: %v", err)
	}
	if resolved2.SettledAt != resolved1.SettledAt || resolved2.Status != records.InteractionStatusResolved {
		t.Fatalf("idempotent replay returned different record: got %+v want %+v", resolved2, resolved1)
	}

	// Conflicting replay -> 409 interaction-already-settled.
	_, err = ch.Resolve(ctx, askRec.InteractionID, records.InteractionResolution{
		"selectedOptionIds": []string{"prod"},
	})
	if !errors.IsCode(err, "interaction-already-settled") {
		t.Fatalf("expected 409 interaction-already-settled on conflict, got %v", err)
	}
	if se, ok := errors.AsServiceError(err); !ok || se.Status != 409 {
		t.Fatalf("expected HTTP status 409, got %+v", se)
	}

	// Pending list now has only appRec; ListAll has both.
	remPending, err := ch.ListPending(ctx, PendingFilter{})
	if err != nil || len(remPending) != 1 || remPending[0].InteractionID != appRec.InteractionID {
		t.Fatalf("unexpected remaining pending: %+v err=%v", remPending, err)
	}
	allRecs, err := ch.ListAll(ctx, PendingFilter{})
	if err != nil || len(allRecs) != 2 {
		t.Fatalf("unexpected ListAll: len=%d err=%v", len(allRecs), err)
	}

	// Resolve tool_approval denied -> FormatApprovalOutcome returns 403 approval-denied.
	deniedRec, err := ch.Resolve(ctx, appRec.InteractionID, records.InteractionResolution{
		"approved": false,
		"reason":   "too risky in prod",
	})
	if err != nil {
		t.Fatalf("Resolve tool_approval deny: %v", err)
	}
	appOut, appErr := FormatApprovalOutcome(deniedRec)
	if appOut.Approved || !appOut.IsError || !errors.IsCode(appErr, "approval-denied") {
		t.Fatalf("expected 403 approval-denied, got out=%+v err=%v", appOut, appErr)
	}
	if se, ok := errors.AsServiceError(appErr); !ok || se.Status != 403 {
		t.Fatalf("expected status 403, got %+v", se)
	}
}

// ==================== 2. Lock-Free onInteraction: Panic Isolation & Synchronous Resolve ====================

func TestOnInteractionPanicRecoveryAndSynchronousResolve(t *testing.T) {
	ctx := t.Context()
	core, prof := newTestSessionCore(t, &definitions.HumanInteractionOptions{AllowAskUser: true})

	var calls atomic.Int32
	var inCommitLock atomic.Bool
	var ch *InteractionChannel

	ch = NewInteractionChannel(core, func(rec records.InteractionRecord) {
		n := calls.Add(1)
		if surface.IsInCommitLock(context.Background()) {
			inCommitLock.Store(true)
		}
		if n == 1 {
			panic("host webhook exploded")
		}
		// Second interaction: synchronously resolve right inside onInteraction callback!
		_, _ = ch.Resolve(ctx, rec.InteractionID, records.InteractionResolution{"answer": "auto-resolved"})
	})
	defer ch.Close()

	// Interaction 1: panicking callback must not break OpenPending or drop the pending record.
	r1, err := ch.OpenPending(ctx, OpenInteractionRequest{
		ConversationID: "main",
		TurnID:         "t-1",
		CallRef:        "c-1",
		Kind:           records.InteractionKindAskUser,
		Payload:        map[string]any{"question": "first?"},
		Profile:        prof,
	})
	if err != nil {
		t.Fatalf("OpenPending r1: %v", err)
	}
	// Still pending in non-destructive queue!
	got1, err := ch.Get(ctx, r1.InteractionID)
	if err != nil || got1.Status != records.InteractionStatusPending {
		t.Fatalf("expected r1 still pending after hook panic, got %+v err=%v", got1, err)
	}

	// Interaction 2: hook synchronously resolves without deadlock.
	r2, err := ch.OpenPending(ctx, OpenInteractionRequest{
		ConversationID: "main",
		TurnID:         "t-1",
		CallRef:        "c-2",
		Kind:           records.InteractionKindAskUser,
		Payload:        map[string]any{"question": "second?"},
		Profile:        prof,
	})
	if err != nil {
		t.Fatalf("OpenPending r2: %v", err)
	}
	awaitCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	settled2, err := ch.AwaitResolution(awaitCtx, r2.InteractionID)
	if err != nil {
		t.Fatalf("AwaitResolution r2: %v", err)
	}
	if settled2.Status != records.InteractionStatusResolved || settled2.Resolution["answer"] != "auto-resolved" {
		t.Fatalf("unexpected settled2: %+v", settled2)
	}
	if inCommitLock.Load() {
		t.Fatal("onInteraction observed commit lock held!")
	}
}

// ==================== 3. Concurrent Resolve vs CancelOne Race Invariant (-race) ====================

func TestConcurrentResolveVsCancelOneRaceInvariant(t *testing.T) {
	ctx := t.Context()
	core, prof := newTestSessionCore(t, &definitions.HumanInteractionOptions{
		AllowAskUser: true,
		AskTimeoutMS: u64Ptr(60_000),
	})
	ch := NewInteractionChannel(core, nil)
	defer ch.Close()

	var resolveWins, cancelWins int
	const iterations = 40
	for i := range iterations {
		rec, err := ch.OpenPending(ctx, OpenInteractionRequest{
			ConversationID: "main",
			TurnID:         "t-race",
			CallRef:        "c-race",
			Kind:           records.InteractionKindAskUser,
			Payload:        map[string]any{"question": "race question"},
			Profile:        prof,
		})
		if err != nil {
			t.Fatalf("iter %d OpenPending: %v", i, err)
		}

		start := make(chan struct{})
		var wg sync.WaitGroup
		var resRec *records.InteractionRecord
		var resErr error
		var cancelRec *records.InteractionRecord
		var cancelErr error

		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			resRec, resErr = ch.Resolve(ctx, rec.InteractionID, records.InteractionResolution{
				"answer": "human-answer",
			})
		}()
		go func() {
			defer wg.Done()
			<-start
			cancelRec, cancelErr = ch.CancelOne(rec.InteractionID, "steered")
		}()

		close(start)
		wg.Wait()

		if cancelErr != nil {
			t.Fatalf("iter %d CancelOne unexpected error: %v", i, cancelErr)
		}
		if cancelRec == nil {
			t.Fatalf("iter %d CancelOne returned nil record", i)
		}

		stored, err := ch.Get(ctx, rec.InteractionID)
		if err != nil {
			t.Fatalf("iter %d Get: %v", i, err)
		}

		if resErr == nil {
			// Resolve won! CancelOne MUST return the authoritative resolved record and NEVER overwrite it!
			resolveWins++
			if resRec.Status != records.InteractionStatusResolved {
				t.Fatalf("iter %d Resolve returned non-resolved status %s", i, resRec.Status)
			}
			if cancelRec.Status != records.InteractionStatusResolved {
				t.Fatalf("iter %d RACE VIOLATION: Resolve won, but CancelOne returned %s instead of resolved!", i, cancelRec.Status)
			}
			if cancelRec.Resolution["answer"] != "human-answer" {
				t.Fatalf("iter %d RACE VIOLATION: CancelOne lost human answer: %+v", i, cancelRec.Resolution)
			}
			if stored.Status != records.InteractionStatusResolved || stored.Resolution["answer"] != "human-answer" {
				t.Fatalf("iter %d RACE VIOLATION: persisted record overwritten: %+v", i, stored)
			}
		} else {
			// CancelOne won! Resolve MUST fail with 409 interaction-already-settled!
			cancelWins++
			if !errors.IsCode(resErr, "interaction-already-settled") {
				t.Fatalf("iter %d expected 409 interaction-already-settled when CancelOne won, got %v", i, resErr)
			}
			if cancelRec.Status != records.InteractionStatusCancelled || cancelRec.CancelReason != "steered" {
				t.Fatalf("iter %d unexpected cancelRec: %+v", i, cancelRec)
			}
			if stored.Status != records.InteractionStatusCancelled {
				t.Fatalf("iter %d unexpected stored status: %+v", i, stored)
			}
		}
	}
	t.Logf("Concurrent Resolve vs CancelOne (%d iters): resolveWins=%d cancelWins=%d", iterations, resolveWins, cancelWins)
}

// ==================== 4. CancelByConversationsLocked Atomic Settlement ====================

func TestCancelByConversationsLockedAtomicCommitWakesWaitersAndSubscribers(t *testing.T) {
	ctx := t.Context()
	core, prof := newTestSessionCore(t, &definitions.HumanInteractionOptions{AllowAskUser: true})
	ch := NewInteractionChannel(core, nil)
	defer ch.Close()

	mainRec, err := ch.OpenPending(ctx, OpenInteractionRequest{
		ConversationID: "main",
		TurnID:         "t-1",
		CallRef:        "c-main",
		Kind:           records.InteractionKindAskUser,
		Payload:        map[string]any{"question": "main question"},
		Profile:        prof,
	})
	if err != nil {
		t.Fatalf("OpenPending main: %v", err)
	}
	childRec, err := ch.OpenPending(ctx, OpenInteractionRequest{
		ConversationID: "child-1",
		TurnID:         "t-2",
		CallRef:        "c-child",
		Kind:           records.InteractionKindToolApproval,
		Payload:        map[string]any{"toolName": "write_file"},
		Profile:        prof,
	})
	if err != nil {
		t.Fatalf("OpenPending child-1: %v", err)
	}

	sub, err := ch.Subscribe(ctx, SubscribeOptions{ConversationID: "child-1", ReplayPending: false})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	defer sub.Close()

	awaitCh := make(chan *records.InteractionRecord, 1)
	go func() {
		r, err := ch.AwaitResolution(ctx, childRec.InteractionID)
		if err == nil {
			awaitCh <- r
		}
	}()

	// Simulate Terminate committing CancelByConversationsLocked in the same atomic batch.
	var cancelled []records.InteractionRecord
	err = core.WithState(ctx, func(st *host.SessionState) error {
		var changes []storage.Change
		cancelled = ch.CancelByConversationsLocked(st, map[string]struct{}{"child-1": {}}, "conversation-terminated", &changes)
		if len(cancelled) != 1 || len(changes) != 1 {
			t.Fatalf("expected 1 cancelled change for child-1, got cancelled=%d changes=%d", len(cancelled), len(changes))
		}
		_, err := core.CommitWithTimelineLocked(st, changes, host.CommitOptions{})
		return err
	})
	if err != nil {
		t.Fatalf("atomic cancel commit: %v", err)
	}

	// AwaitResolution must wake automatically via InteractionNotifyHook!
	select {
	case settled := <-awaitCh:
		if settled.Status != records.InteractionStatusCancelled || settled.CancelReason != "conversation-terminated" {
			t.Fatalf("unexpected settled child record: %+v", settled)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("AwaitResolution did not wake after CancelByConversationsLocked commit")
	}

	// Subscriber must receive the cancelled transition automatically!
	evCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	ev, err := sub.Next(evCtx)
	if err != nil {
		t.Fatalf("sub.Next: %v", err)
	}
	if ev.InteractionID != childRec.InteractionID || ev.Status != records.InteractionStatusCancelled {
		t.Fatalf("unexpected subscriber event: %+v", ev)
	}

	// main's pending interaction must remain untouched.
	pending, err := ch.ListPending(ctx, PendingFilter{})
	if err != nil || len(pending) != 1 || pending[0].InteractionID != mainRec.InteractionID {
		t.Fatalf("expected only main pending, got %+v err=%v", pending, err)
	}
}

// ==================== 5. Injectable Clock Expiration & Deterministic Fallback ====================

func TestExpiresAtTimeoutDeterministicFallbackWithInjectableClock(t *testing.T) {
	fakeClock := newTestFakeClock(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC))
	restore := util.UseClock(fakeClock)
	defer restore()

	ctx := t.Context()
	core, prof := newTestSessionCore(t, &definitions.HumanInteractionOptions{
		AllowAskUser:      true,
		AskTimeoutMS:      u64Ptr(5_000),
		OnAskTimeout:      string(records.InteractionTimeoutReturnNotice),
		ApprovalTimeoutMS: u64Ptr(3_000),
		OnApprovalTimeout: string(records.InteractionTimeoutDenyAndFail),
	})
	ch := NewInteractionChannel(core, nil)
	defer ch.Close()

	askNoticeRec, err := ch.OpenPending(ctx, OpenInteractionRequest{
		ConversationID: "main",
		TurnID:         "t-1",
		CallRef:        "c-ask-notice",
		Kind:           records.InteractionKindAskUser,
		Payload:        map[string]any{"question": "Anyone home?"},
		Profile:        prof,
	})
	if err != nil {
		t.Fatalf("OpenPending ask notice: %v", err)
	}
	askFailRec, err := ch.OpenPending(ctx, OpenInteractionRequest{
		ConversationID:  "main",
		TurnID:          "t-1",
		CallRef:         "c-ask-fail",
		Kind:            records.InteractionKindAskUser,
		Payload:         map[string]any{"question": "Strict timeout?"},
		TimeoutMS:       u64Ptr(5_000),
		TimeoutBehavior: records.InteractionTimeoutFailTool,
		Profile:         prof,
	})
	if err != nil {
		t.Fatalf("OpenPending ask fail: %v", err)
	}
	appRec, err := ch.OpenPending(ctx, OpenInteractionRequest{
		ConversationID: "main",
		TurnID:         "t-1",
		CallRef:        "c-app",
		Kind:           records.InteractionKindToolApproval,
		Payload:        map[string]any{"toolName": "rm_rf"},
		Profile:        prof,
	})
	if err != nil {
		t.Fatalf("OpenPending tool_approval: %v", err)
	}

	// Advance 3.1s: tool_approval expires, ask_user stays pending!
	fakeClock.Advance(3100 * time.Millisecond)

	waitCtx, cancelWait := context.WithTimeout(ctx, 2*time.Second)
	defer cancelWait()
	expApp, err := ch.AwaitResolution(waitCtx, appRec.InteractionID)
	if err != nil {
		t.Fatalf("AwaitResolution expired approval: %v", err)
	}
	if expApp.Status != records.InteractionStatusExpired {
		t.Fatalf("expected tool_approval expired, got %s", expApp.Status)
	}
	appOutcome, appErr := FormatApprovalOutcome(expApp)
	if appOutcome.Approved || !appOutcome.IsError || !errors.IsCode(appErr, "approval-timed-out") {
		t.Fatalf("expected 408 approval-timed-out fail-closed outcome, got %+v err=%v", appOutcome, appErr)
	}
	if se, ok := errors.AsServiceError(appErr); !ok || se.Status != 408 {
		t.Fatalf("expected HTTP 408, got %+v", se)
	}

	// Late resolve after expiry MUST fail with 409 interaction-already-settled.
	if _, err := ch.Resolve(ctx, appRec.InteractionID, records.InteractionResolution{"approved": true}); !errors.IsCode(err, "interaction-already-settled") {
		t.Fatalf("expected 409 interaction-already-settled on expired approval, got %v", err)
	}

	// ask_user records should still be pending at +3.1s.
	stillPending, err := ch.ListPending(ctx, PendingFilter{Kind: records.InteractionKindAskUser})
	if err != nil || len(stillPending) != 2 {
		t.Fatalf("expected 2 pending ask_user at +3.1s, got %d err=%v", len(stillPending), err)
	}

	// Advance another 2s (total +5.1s): both ask_user records expire deterministically!
	fakeClock.Advance(2000 * time.Millisecond)

	expAskNotice, err := ch.AwaitResolution(waitCtx, askNoticeRec.InteractionID)
	if err != nil || expAskNotice.Status != records.InteractionStatusExpired {
		t.Fatalf("expected askNoticeRec expired, got %+v err=%v", expAskNotice, err)
	}
	noticeOut, noticeErr := FormatAskUserOutcome(expAskNotice, records.InteractionTimeoutReturnNotice)
	if noticeErr != nil || noticeOut.IsError || noticeOut.Status != "succeeded" {
		t.Fatalf("expected graceful non-error timeout notice, got out=%+v err=%v", noticeOut, noticeErr)
	}
	var parsedNotice map[string]any
	if err := json.Unmarshal([]byte(noticeOut.Content), &parsedNotice); err != nil || parsedNotice["status"] != "timed_out" {
		t.Fatalf("unexpected timeout notice JSON: %s", noticeOut.Content)
	}

	expAskFail, err := ch.AwaitResolution(waitCtx, askFailRec.InteractionID)
	if err != nil || expAskFail.Status != records.InteractionStatusExpired {
		t.Fatalf("expected askFailRec expired, got %+v err=%v", expAskFail, err)
	}
	failOut, failErr := FormatAskUserOutcome(expAskFail, records.InteractionTimeoutFailTool)
	if !failOut.IsError || failOut.Status != "failed" || !errors.IsCode(failErr, "ask-user-timed-out") {
		t.Fatalf("expected 408 ask-user-timed-out for fail_tool, got out=%+v err=%v", failOut, failErr)
	}
	if se, ok := errors.AsServiceError(failErr); !ok || se.Status != 408 {
		t.Fatalf("expected HTTP 408, got %+v", se)
	}

	// Test inline expiry in Resolve & batch ExpireOverdue when clock jumps without firing timers.
	inlineRec, err := ch.OpenPending(ctx, OpenInteractionRequest{
		ConversationID: "main",
		TurnID:         "t-2",
		CallRef:        "c-inline",
		Kind:           records.InteractionKindToolApproval,
		Payload:        map[string]any{"toolName": "deploy"},
		TimeoutMS:      u64Ptr(2_000),
		Profile:        prof,
	})
	if err != nil {
		t.Fatalf("OpenPending inlineRec: %v", err)
	}
	overdueRec, err := ch.OpenPending(ctx, OpenInteractionRequest{
		ConversationID: "main",
		TurnID:         "t-2",
		CallRef:        "c-overdue",
		Kind:           records.InteractionKindAskUser,
		Payload:        map[string]any{"question": "overdue batch?"},
		TimeoutMS:      u64Ptr(2_000),
		Profile:        prof,
	})
	if err != nil {
		t.Fatalf("OpenPending overdueRec: %v", err)
	}

	fakeClock.JumpWithoutFiring(3 * time.Second)
	if _, err := ch.Resolve(ctx, inlineRec.InteractionID, records.InteractionResolution{"approved": true}); !errors.IsCode(err, "interaction-already-settled") {
		t.Fatalf("expected inline expiry 409 interaction-already-settled, got %v", err)
	}
	expiredBatch, err := ch.ExpireOverdue(ctx)
	if err != nil || len(expiredBatch) != 1 || expiredBatch[0].InteractionID != overdueRec.InteractionID {
		t.Fatalf("expected ExpireOverdue to settle overdueRec, got %+v err=%v", expiredBatch, err)
	}
}

// ==================== 6. Subscribe Replay, Live Delivery, Events(ctx) Iterator & Zero Leaks ====================

func TestSubscribeReplayLiveEventsIteratorAndZeroGoroutineLeaks(t *testing.T) {
	ctx := t.Context()
	// Warm up runtime and capture baseline goroutine count.
	runtime.GC()
	baseGoroutines := runtime.NumGoroutine()

	core, prof := newTestSessionCore(t, &definitions.HumanInteractionOptions{
		AllowAskUser: true,
		AskTimeoutMS: u64Ptr(30_000),
	})
	ch := NewInteractionChannel(core, nil)

	// Open p1 BEFORE subscribing.
	p1, err := ch.OpenPending(ctx, OpenInteractionRequest{
		ConversationID: "main",
		TurnID:         "t-1",
		CallRef:        "c-p1",
		Kind:           records.InteractionKindAskUser,
		Payload:        map[string]any{"question": "replay me"},
		Profile:        prof,
	})
	if err != nil {
		t.Fatalf("OpenPending p1: %v", err)
	}

	sub, err := ch.Subscribe(ctx, SubscribeOptions{
		ConversationID: "main",
		ReplayPending:  true,
	})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}

	// Open p2, resolve p1, cancel p2 concurrently while consuming via Go 1.24 Events(ctx) iterator.
	iterCtx, cancelIter := context.WithTimeout(ctx, 3*time.Second)
	defer cancelIter()

	doneProducer := make(chan error, 1)
	go func() {
		p2, err := ch.OpenPending(ctx, OpenInteractionRequest{
			ConversationID: "main",
			TurnID:         "t-1",
			CallRef:        "c-p2",
			Kind:           records.InteractionKindToolApproval,
			Payload:        map[string]any{"toolName": "exec"},
			Profile:        prof,
		})
		if err != nil {
			doneProducer <- err
			return
		}
		// Noise on child-1 must be filtered out by ConversationID="main".
		if _, err := ch.OpenPending(ctx, OpenInteractionRequest{
			ConversationID: "child-1",
			TurnID:         "t-2",
			CallRef:        "c-child",
			Kind:           records.InteractionKindAskUser,
			Payload:        map[string]any{"question": "ignored"},
			Profile:        prof,
		}); err != nil {
			doneProducer <- err
			return
		}
		if _, err := ch.Resolve(ctx, p1.InteractionID, records.InteractionResolution{"answer": "ok"}); err != nil {
			doneProducer <- err
			return
		}
		if _, err := ch.CancelOne(p2.InteractionID, "aborted"); err != nil {
			doneProducer <- err
			return
		}
		doneProducer <- nil
	}()

	var received []records.InteractionRecord
	for rec, err := range sub.Events(iterCtx) {
		if err != nil {
			t.Fatalf("Events iterator error: %v", err)
		}
		if rec.ConversationID != "main" {
			t.Fatalf("subscription leaked event from %s", rec.ConversationID)
		}
		received = append(received, rec)
		if len(received) == 4 {
			break
		}
	}

	if err := <-doneProducer; err != nil {
		t.Fatalf("producer failed: %v", err)
	}
	if len(received) != 4 {
		t.Fatalf("expected 4 events (p1 pending replay, p2 pending, p1 resolved, p2 cancelled), got %d: %+v", len(received), received)
	}
	if received[0].InteractionID != p1.InteractionID || received[0].Status != records.InteractionStatusPending {
		t.Fatalf("first event must be replayed pending p1, got %+v", received[0])
	}
	if received[1].Status != records.InteractionStatusPending || received[2].Status != records.InteractionStatusResolved || received[3].Status != records.InteractionStatusCancelled {
		t.Fatalf("unexpected lifecycle ordering: %+v", received)
	}

	// Test bounded ring buffer (BufferSize=2): pushing 4 live events never blocks and retains newest 2.
	ringSub, err := ch.Subscribe(ctx, SubscribeOptions{BufferSize: 2, ReplayPending: false})
	if err != nil {
		t.Fatalf("Subscribe ringSub: %v", err)
	}
	var ids []string
	for i := range 4 {
		r, err := ch.OpenPending(ctx, OpenInteractionRequest{
			ConversationID: "main",
			TurnID:         "t-ring",
			CallRef:        "c-ring",
			Kind:           records.InteractionKindAskUser,
			Payload:        map[string]any{"question": "q", "seq": i},
			Profile:        prof,
		})
		if err != nil {
			t.Fatalf("OpenPending ring %d: %v", i, err)
		}
		ids = append(ids, r.InteractionID)
	}
	evA, err := ringSub.Next(ctx)
	if err != nil {
		t.Fatalf("ringSub.Next A: %v", err)
	}
	evB, err := ringSub.Next(ctx)
	if err != nil {
		t.Fatalf("ringSub.Next B: %v", err)
	}
	if evA.InteractionID != ids[2] || evB.InteractionID != ids[3] {
		t.Fatalf("expected ring to retain newest 2 (%s, %s), got (%s, %s)", ids[2], ids[3], evA.InteractionID, evB.InteractionID)
	}

	// Idempotent sub.Close unblocks waiting Next(ctx) with io.EOF.
	eofCh := make(chan error, 1)
	go func() {
		_, err := ringSub.Next(ctx)
		eofCh <- err
	}()
	time.Sleep(15 * time.Millisecond)
	if err := ringSub.Close(); err != nil {
		t.Fatalf("ringSub.Close #1: %v", err)
	}
	if err := ringSub.Close(); err != nil {
		t.Fatalf("ringSub.Close #2 (idempotent): %v", err)
	}
	select {
	case err := <-eofCh:
		if !stderrors.Is(err, io.EOF) {
			t.Fatalf("expected io.EOF after ringSub.Close, got %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("ringSub.Next did not unblock on Close")
	}

	// Closing channel cleanly drains ALL timers and unblocks remaining subscriptions.
	if err := sub.Close(); err != nil {
		t.Fatalf("sub.Close: %v", err)
	}
	ch.Close()
	ch.Close() // idempotent

	// Verify operations after Close return 503 session-closed.
	if _, err := ch.ListPending(ctx, PendingFilter{}); !errors.IsCode(err, "session-closed") {
		t.Fatalf("expected 503 session-closed after Close, got %v", err)
	}

	// Verify zero goroutine leaks (allow brief scheduling settle).
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		runtime.GC()
		if runtime.NumGoroutine() <= baseGoroutines+1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if leaked := runtime.NumGoroutine() - baseGoroutines; leaked > 1 {
		t.Fatalf("goroutine leak detected after Close(): baseline=%d after=%d (+%d)", baseGoroutines, runtime.NumGoroutine(), leaked)
	}
}

// ==================== 7. ParseAskUserArguments & FormatAskUserOutcome ====================

func TestParseAskUserArgumentsAndFormatOutcome(t *testing.T) {
	// Valid string options + allowFreeText + context + timeoutMs + responseSchema.
	parsed1, err := ParseAskUserArguments(map[string]any{
		"question":      "  Which region?  ",
		"options":       []any{"us-east", "eu-west"},
		"multiSelect":   true,
		"allowFreeText": false,
		"context":       "Deploying edge workers",
		"timeoutMs":     json.Number("12000"),
		"responseSchema": map[string]any{
			"type": "object",
		},
	})
	if err != nil {
		t.Fatalf("ParseAskUserArguments valid string options: %v", err)
	}
	if parsed1.Question != "Which region?" || len(parsed1.Options) != 2 ||
		parsed1.Options[0].ID != "us-east" || parsed1.Options[0].Label != "us-east" ||
		parsed1.AllowFreeText == nil || *parsed1.AllowFreeText ||
		parsed1.MultiSelect == nil || !*parsed1.MultiSelect ||
		parsed1.Context != "Deploying edge workers" ||
		parsed1.TimeoutMS == nil || *parsed1.TimeoutMS != 12_000 {
		t.Fatalf("unexpected parsed1: %+v", parsed1)
	}
	payload := parsed1.ToPayload()
	if payload["question"] != "Which region?" || payload["allowFreeText"] != false || payload["context"] != "Deploying edge workers" {
		t.Fatalf("unexpected ToPayload: %+v", payload)
	}

	// Valid object options.
	parsed2, err := ParseAskUserArguments(map[string]any{
		"question": "Select mode",
		"options": []any{
			map[string]any{"id": "fast", "label": "Fast", "description": "Lower accuracy"},
			map[string]any{"id": "safe", "label": "Safe"},
		},
	})
	if err != nil || len(parsed2.Options) != 2 || parsed2.Options[0].Description != "Lower accuracy" {
		t.Fatalf("ParseAskUserArguments object options: %+v err=%v", parsed2, err)
	}

	// Invalid inputs -> 400 invalid-arguments.
	invalidCases := []map[string]any{
		nil,
		{},
		{"question": "   "},
		{"question": 123},
		{"question": "q", "options": []any{}},
		{"question": "q", "options": []any{"dup", "dup"}},
		{"question": "q", "options": []any{map[string]any{"id": "a"}}},
		{"question": "q", "allowFreeText": "no"},
		{"question": "q", "context": 42},
		{"question": "q", "multiSelect": "yes"},
		{"question": "q", "timeoutMs": 0},
		{"question": "q", "responseSchema": "not-obj"},
		{"question": "q", "responseSchema": map[string]any{"type": 123}},
	}
	for i, tc := range invalidCases {
		if _, err := ParseAskUserArguments(tc); !errors.IsCode(err, "invalid-arguments") {
			t.Fatalf("invalid case %d: expected 400 invalid-arguments, got %v", i, err)
		}
	}

	// FormatAskUserOutcome on resolved record.
	resolved := &records.InteractionRecord{
		InteractionID: "int-1",
		Kind:          records.InteractionKindAskUser,
		Status:        records.InteractionStatusResolved,
		Resolution: records.InteractionResolution{
			"kind":           "ask_user",
			"selectedOption": "fast",
			"answer":         "use fast mode",
		},
	}
	out, err := FormatAskUserOutcome(resolved, records.InteractionTimeoutReturnNotice)
	if err != nil || out.IsError || out.Status != "succeeded" {
		t.Fatalf("FormatAskUserOutcome resolved: out=%+v err=%v", out, err)
	}
	if !strings.Contains(out.Content, `"status":"answered"`) || !strings.Contains(out.Content, `"selectedOption":"fast"`) {
		t.Fatalf("unexpected resolved content: %s", out.Content)
	}

	// FormatAskUserOutcome on cancelled record -> 499 cancelled.
	cancelled := &records.InteractionRecord{
		InteractionID: "int-2",
		Kind:          records.InteractionKindAskUser,
		Status:        records.InteractionStatusCancelled,
		CancelReason:  "steered",
	}
	cOut, cErr := FormatAskUserOutcome(cancelled, "")
	if !cOut.IsError || !errors.IsCode(cErr, "cancelled") {
		t.Fatalf("expected 499 cancelled, got out=%+v err=%v", cOut, cErr)
	}
}

// ==================== 8. EvaluateToolApproval Static, Dynamic & Panic Recovery ====================

func TestEvaluateToolApprovalStaticDynamicAndPanicRecovery(t *testing.T) {
	ctx := t.Context()
	evalCtx := definitions.ApprovalEvaluationContext{
		SessionID:            "sess-1",
		ConversationID:       "main",
		ProfileKey:           "default",
		ConversationMetadata: map[string]any{"tenant": "acme"},
		TurnID:               "turn-1",
		CallID:               "call-1",
		CallRef:              "ref-1",
		Name:                 "deploy",
	}

	profAlways := &definitions.ProfileDefinition{
		ID: "p",
		HumanInteraction: &definitions.HumanInteractionOptions{
			ApprovalPolicy: definitions.ApprovalPolicyAlways,
		},
	}
	profNever := &definitions.ProfileDefinition{
		ID: "p",
		HumanInteraction: &definitions.HumanInteractionOptions{
			ApprovalPolicy: definitions.ApprovalPolicyNever,
		},
	}

	// Default (nil profile + unspecified tool) -> Allow.
	dec, err := EvaluateToolApproval(ctx, nil, &definitions.ToolDefinition{Name: "read_only"}, nil, evalCtx)
	if err != nil || dec.Status != definitions.ApprovalDecisionAllow {
		t.Fatalf("expected Allow by default, got %+v err=%v", dec, err)
	}

	// Profile always + tool unspecified -> RequireApproval.
	dec, err = EvaluateToolApproval(ctx, profAlways, &definitions.ToolDefinition{Name: "deploy"}, nil, evalCtx)
	if err != nil || dec.Status != definitions.ApprovalDecisionRequireApproval || dec.Summary == "" {
		t.Fatalf("expected RequireApproval from profile always, got %+v err=%v", dec, err)
	}

	// Tool precedence overrides Profile: Tool never overrides Profile always -> Allow.
	dec, err = EvaluateToolApproval(ctx, profAlways, &definitions.ToolDefinition{
		Name:           "safe_read",
		ApprovalPolicy: definitions.ApprovalPolicyNever,
	}, nil, evalCtx)
	if err != nil || dec.Status != definitions.ApprovalDecisionAllow {
		t.Fatalf("expected Tool never to override Profile always, got %+v err=%v", dec, err)
	}

	// Tool auto without dynamic fn -> Allow.
	dec, err = EvaluateToolApproval(ctx, profAlways, &definitions.ToolDefinition{
		Name:           "auto_tool",
		ApprovalPolicy: definitions.ApprovalPolicy("auto"),
	}, nil, evalCtx)
	if err != nil || dec.Status != definitions.ApprovalDecisionAllow {
		t.Fatalf("expected Allow for auto policy without dynamic fn, got %+v err=%v", dec, err)
	}

	// Dynamic approval receives stripped commit-lock context (surface.WithoutCommitLock) & isolated clones.
	origArgs := map[string]any{"env": "prod"}
	var sawCommitLock bool
	dynTool := &definitions.ToolDefinition{
		Name:           "deploy",
		ApprovalPolicy: definitions.ApprovalPolicyDynamic,
		DynamicApproval: func(cbCtx context.Context, args any, ec definitions.ApprovalEvaluationContext) (definitions.ApprovalDecision, error) {
			sawCommitLock = surface.IsInCommitLock(cbCtx)
			// Attempt to mutate args & metadata; caller's originals must stay clean.
			m := args.(map[string]any)
			env := m["env"]
			m["env"] = "mutated"
			ec.ConversationMetadata["tenant"] = "mutated"
			if env == "prod" {
				return definitions.ApprovalDecision{
					Status:   definitions.ApprovalDecisionRequireApproval,
					Summary:  "Approve prod deploy",
					Metadata: map[string]any{"risk": "high"},
				}, nil
			}
			return definitions.ApprovalDecision{Status: definitions.ApprovalDecisionAllow}, nil
		},
	}
	lockedCtx := surface.WithCommitLock(ctx)
	dec, err = EvaluateToolApproval(lockedCtx, profNever, dynTool, origArgs, evalCtx)
	if err != nil || dec.Status != definitions.ApprovalDecisionRequireApproval || dec.Summary != "Approve prod deploy" || dec.Metadata["risk"] != "high" {
		t.Fatalf("unexpected dynamic RequireApproval decision: %+v err=%v", dec, err)
	}
	if sawCommitLock {
		t.Fatal("DynamicApprovalFn saw commit-lock marker; expected surface.WithoutCommitLock")
	}
	if origArgs["env"] != "prod" || evalCtx.ConversationMetadata["tenant"] != "acme" {
		t.Fatal("DynamicApprovalFn mutated caller arguments or metadata!")
	}

	// Panic recovery inside DynamicApprovalFn -> fail-closed Deny (never panics caller!).
	panicTool := &definitions.ToolDefinition{
		Name:           "danger",
		ApprovalPolicy: definitions.ApprovalPolicyDynamic,
		DynamicApproval: func(cbCtx context.Context, args any, ec definitions.ApprovalEvaluationContext) (definitions.ApprovalDecision, error) {
			panic("boom inside approval policy")
		},
	}
	dec, err = EvaluateToolApproval(ctx, nil, panicTool, nil, evalCtx)
	if err != nil || dec.Status != definitions.ApprovalDecisionDeny || !strings.Contains(dec.Reason, "boom inside approval policy") {
		t.Fatalf("expected fail-closed Deny on panic, got %+v err=%v", dec, err)
	}

	// Non-cancellation error inside DynamicApprovalFn -> fail-closed Deny.
	errTool := &definitions.ToolDefinition{
		Name:           "danger",
		ApprovalPolicy: definitions.ApprovalPolicyDynamic,
		DynamicApproval: func(cbCtx context.Context, args any, ec definitions.ApprovalEvaluationContext) (definitions.ApprovalDecision, error) {
			return definitions.ApprovalDecision{}, stderrors.New("policy service unreachable")
		},
	}
	dec, err = EvaluateToolApproval(ctx, nil, errTool, nil, evalCtx)
	if err != nil || dec.Status != definitions.ApprovalDecisionDeny || !strings.Contains(dec.Reason, "policy service unreachable") {
		t.Fatalf("expected fail-closed Deny on callback error, got %+v err=%v", dec, err)
	}

	// Cancelled context propagates cancellation error rather than turning into a Deny.
	cancelCtx, cancel := context.WithCancel(ctx)
	cancel()
	_, err = EvaluateToolApproval(cancelCtx, nil, dynTool, origArgs, evalCtx)
	if !stderrors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled on cancelled ctx, got %v", err)
	}

	// FormatApprovalOutcome for approved=true -> Allowed, err == nil.
	allowOut, allowErr := FormatApprovalOutcome(&records.InteractionRecord{
		InteractionID: "app-ok",
		Kind:          records.InteractionKindToolApproval,
		Status:        records.InteractionStatusResolved,
		Resolution:    records.InteractionResolution{"approved": true},
	})
	if allowErr != nil || !allowOut.Approved || allowOut.IsError {
		t.Fatalf("expected Allowed outcome, got %+v err=%v", allowOut, allowErr)
	}

	// Profile dynamic approval fallback when tool leaves policy unspecified.
	profDyn := &definitions.ProfileDefinition{
		ID: "p-dyn",
		HumanInteraction: &definitions.HumanInteractionOptions{
			ApprovalPolicy: definitions.ApprovalPolicyDynamic,
			DynamicApproval: func(cbCtx context.Context, args any, ec definitions.ApprovalEvaluationContext) (definitions.ApprovalDecision, error) {
				return definitions.ApprovalDecision{
					Status: definitions.ApprovalDecisionDeny,
					Reason: "blocked by profile policy",
				}, nil
			},
		},
	}
	dec, err = EvaluateToolApproval(ctx, profDyn, &definitions.ToolDefinition{Name: "unlisted_tool"}, nil, evalCtx)
	if err != nil || dec.Status != definitions.ApprovalDecisionDeny || dec.Reason != "blocked by profile policy" {
		t.Fatalf("expected profile dynamic Deny fallback, got %+v err=%v", dec, err)
	}
}

// ==================== 9. Recovery ArmPendingTimers, ExtraChanges & Await Cancel/Close ====================

func TestRecoveryArmPendingTimersExtraChangesAndAwaitCancellation(t *testing.T) {
	fakeClock := newTestFakeClock(time.Date(2026, 6, 2, 10, 0, 0, 0, time.UTC))
	restore := util.UseClock(fakeClock)
	defer restore()

	ctx := t.Context()
	core, prof := newTestSessionCore(t, &definitions.HumanInteractionOptions{
		AllowAskUser: true,
		AskTimeoutMS: u64Ptr(4_000),
	})

	// Seed a pending interaction BEFORE constructing InteractionChannel (simulating cold reopen).
	preID := util.NewUUID()
	preRec := records.InteractionRecord{
		InteractionID:   preID,
		SessionID:       "sess-hitl",
		ConversationID:  "main",
		TurnID:          "t-reopen",
		CallRef:         "c-reopen",
		Kind:            records.InteractionKindAskUser,
		Payload:         map[string]any{"question": "recovered?"},
		CreatedAt:       util.NowISO(),
		ExpiresAt:       util.DeadlineAfterMS(4_000),
		TimeoutBehavior: records.InteractionTimeoutReturnNotice,
		Status:          records.InteractionStatusPending,
	}
	if err := core.WithState(ctx, func(st *host.SessionState) error {
		_, err := core.CommitWithTimelineLocked(st, []storage.Change{{
			ID:    records.InteractionKey(preID),
			Value: preRec,
		}}, host.CommitOptions{})
		return err
	}); err != nil {
		t.Fatalf("seed recovered pending: %v", err)
	}

	ch := NewInteractionChannel(core, nil)
	defer ch.Close()

	// ArmPendingTimers re-arms timers for recovered unexpired interactions.
	if err := ch.ArmPendingTimers(ctx); err != nil {
		t.Fatalf("ArmPendingTimers: %v", err)
	}

	// OpenPending with BuildExtraChanges commits sibling record atomically in the same batch.
	var siblingCallKey string
	extraRec, err := ch.OpenPending(ctx, OpenInteractionRequest{
		ConversationID: "main",
		TurnID:         "t-extra",
		CallRef:        "c-extra",
		Kind:           records.InteractionKindAskUser,
		Payload:        map[string]any{"question": "with sibling?"},
		TimeoutMS:      u64Ptr(20_000),
		Profile:        prof,
		BuildExtraChanges: func(interactionID string, st *host.SessionState) ([]storage.Change, error) {
			siblingCallKey = records.CallKey("c-extra")
			return []storage.Change{{
				ID: siblingCallKey,
				Value: map[string]any{
					"callRef":       "c-extra",
					"status":        "running",
					"interactionId": interactionID,
				},
			}}, nil
		},
	})
	if err != nil {
		t.Fatalf("OpenPending with BuildExtraChanges: %v", err)
	}
	if err := core.WithState(ctx, func(st *host.SessionState) error {
		raw, err := st.Journal.GetRecord(siblingCallKey)
		if err != nil || raw == nil {
			t.Fatalf("expected atomic sibling call record, got %v err=%v", raw, err)
		}
		if raw.(map[string]any)["interactionId"] != extraRec.InteractionID {
			t.Fatalf("sibling call interactionId mismatch: %+v", raw)
		}
		return nil
	}); err != nil {
		t.Fatalf("verify sibling change: %v", err)
	}

	// Advancing clock by 4.1s expires the recovered pending interaction via ArmPendingTimers.
	fakeClock.Advance(4100 * time.Millisecond)
	waitCtx, cancelWait := context.WithTimeout(ctx, 2*time.Second)
	defer cancelWait()
	settledPre, err := ch.AwaitResolution(waitCtx, preID)
	if err != nil || settledPre.Status != records.InteractionStatusExpired {
		t.Fatalf("expected recovered pending interaction to expire, got %+v err=%v", settledPre, err)
	}

	// AwaitResolution respects ctx cancellation (499 cancelled wrapping context.Canceled).
	cancelCtx, cancel := context.WithCancel(ctx)
	cancel()
	_, err = ch.AwaitResolution(cancelCtx, extraRec.InteractionID)
	if !errors.IsCode(err, "cancelled") || !stderrors.Is(err, context.Canceled) {
		t.Fatalf("expected 499 cancelled wrapping context.Canceled, got %v", err)
	}

	// AwaitResolution unblocks with 503 session-closed on ch.Close().
	closeErrCh := make(chan error, 1)
	go func() {
		_, err := ch.AwaitResolution(ctx, extraRec.InteractionID)
		closeErrCh <- err
	}()
	time.Sleep(15 * time.Millisecond)
	ch.Close()
	select {
	case err := <-closeErrCh:
		if !errors.IsCode(err, "session-closed") {
			t.Fatalf("expected 503 session-closed on Close, got %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("AwaitResolution did not unblock on ch.Close()")
	}
}

// ==================== 8. Wave 1C Regression Tests (B-P0-2, B-P2-1, B-P2-2) ====================

func TestAwaitResolutionNoLivelockOnClosingOverdueInteraction(t *testing.T) {
	ctx := t.Context()
	fakeClock := newTestFakeClock(time.Date(2026, 5, 1, 10, 0, 0, 0, time.UTC))
	restore := util.UseClock(fakeClock)
	defer restore()

	core, prof := newTestSessionCore(t, &definitions.HumanInteractionOptions{AllowAskUser: true})
	ch := NewInteractionChannel(core, nil)
	defer ch.Close()

	rec, err := ch.OpenPending(ctx, OpenInteractionRequest{
		ConversationID: "main",
		TurnID:         "t-overdue",
		CallRef:        "c-overdue",
		Kind:           records.InteractionKindAskUser,
		Payload:        map[string]any{"question": "Proceed?"},
		TimeoutMS:      u64Ptr(1_000),
		Profile:        prof,
	})
	if err != nil {
		t.Fatalf("OpenPending: %v", err)
	}

	// Activate close barrier on "main", then advance clock past ExpiresAt so expireOne returns (nil, nil).
	releaseBarrier := core.EnterCloseBarrier([]string{"main"})
	defer releaseBarrier()
	fakeClock.Advance(5 * time.Second)
	if !util.Expired(rec.ExpiresAt) {
		t.Fatalf("expected interaction to be overdue")
	}

	// 1) AwaitResolution with cancellable ctx blocks cleanly (no livelock) and exits on ctx cancel.
	waitCtx, cancelWait := context.WithCancel(ctx)
	cancelDone := make(chan error, 1)
	go func() {
		_, err := ch.AwaitResolution(waitCtx, rec.InteractionID)
		cancelDone <- err
	}()

	// 2) Second AwaitResolution waits for the close barrier to commit cancellation.
	settledCh := make(chan *records.InteractionRecord, 1)
	settledErrCh := make(chan error, 1)
	go func() {
		r, err := ch.AwaitResolution(ctx, rec.InteractionID)
		if err != nil {
			settledErrCh <- err
			return
		}
		settledCh <- r
	}()

	time.Sleep(30 * time.Millisecond)
	cancelWait()
	select {
	case err := <-cancelDone:
		if !errors.IsCode(err, "cancelled") {
			t.Fatalf("expected 499 cancelled, got %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("AwaitResolution did not unblock promptly on ctx cancel")
	}

	// Commit close-barrier cancellation -> second AwaitResolution wakes with status=cancelled.
	if err := core.WithState(ctx, func(st *host.SessionState) error {
		var changes []storage.Change
		CancelByConversationsLocked(st, map[string]struct{}{"main": {}}, "conversation-closing", &changes)
		_, err := core.CommitWithTimelineLocked(st, changes, host.CommitOptions{})
		return err
	}); err != nil {
		t.Fatalf("commit cancel: %v", err)
	}

	select {
	case err := <-settledErrCh:
		t.Fatalf("second AwaitResolution error: %v", err)
	case r := <-settledCh:
		if r == nil || r.Status != records.InteractionStatusCancelled {
			t.Fatalf("expected cancelled interaction, got %+v", r)
		}
	case <-time.After(time.Second):
		t.Fatal("second AwaitResolution did not wake on close-barrier cancellation")
	}
}

func TestAskUserResolutionValidationEdgeCases(t *testing.T) {
	ctx := t.Context()
	core, prof := newTestSessionCore(t, &definitions.HumanInteractionOptions{AllowAskUser: true})
	ch := NewInteractionChannel(core, nil)
	defer ch.Close()

	openQuestion := func(callRef string, multiSelect, allowFreeText bool) *records.InteractionRecord {
		t.Helper()
		rec, err := ch.OpenPending(ctx, OpenInteractionRequest{
			ConversationID: "main",
			TurnID:         "t-val",
			CallRef:        callRef,
			Kind:           records.InteractionKindAskUser,
			Payload: map[string]any{
				"question": "Pick target",
				"options": []any{
					map[string]any{"id": "staging", "label": "Staging"},
					map[string]any{"id": "prod", "label": "Production"},
				},
				"multiSelect":   multiSelect,
				"allowFreeText": allowFreeText,
			},
			Profile: prof,
		})
		if err != nil {
			t.Fatalf("OpenPending %s: %v", callRef, err)
		}
		return rec
	}

	// Case A: allowFreeText=false, multiSelect=false.
	recStrict := openQuestion("c-strict", false, false)
	rejectCases := []records.InteractionResolution{
		{"answer": "   "},
		{"answer": "   ", "selectedOptionIds": []string{}},
		{"answer": "", "selected": []string{}},
		{"selectedOptionIds": []string{}},
		{"answer": "custom text", "selectedOptionIds": []string{"staging"}},
		{"answer": "custom text", "data": map[string]any{"k": 1}},
		{"selectedOption": "staging", "selectedOptionIds": []string{"prod"}},
		{"selectedOption": "staging", "selected": []string{"prod"}},
		{"selectedOptionIds": []string{"staging", "prod"}},
	}
	for i, bad := range rejectCases {
		if _, err := ch.Resolve(ctx, recStrict.InteractionID, bad); !errors.IsCode(err, "invalid-interaction-resolution") {
			t.Fatalf("strict case %d (%v): expected 400 invalid-interaction-resolution, got %v", i, bad, err)
		}
	}

	// Duplicate single option + whitespace-only answer MUST canonicalize/deduplicate BEFORE multiSelect check and succeed!
	resolvedStrict, err := ch.Resolve(ctx, recStrict.InteractionID, records.InteractionResolution{
		"answer":            "   ",
		"selectedOption":    "staging",
		"selectedOptionIds": []string{"staging", "staging"},
	})
	if err != nil {
		t.Fatalf("expected deduplicated single option to pass: %v", err)
	}
	if _, hasAns := resolvedStrict.Resolution["answer"]; hasAns {
		t.Fatalf("whitespace-only answer should be omitted from normalized resolution: %+v", resolvedStrict.Resolution)
	}
	gotIDs, ok := resolvedStrict.Resolution["selectedOptionIds"].([]any)
	if !ok {
		if strIDs, okStr := resolvedStrict.Resolution["selectedOptionIds"].([]string); okStr {
			if len(strIDs) != 1 || strIDs[0] != "staging" {
				t.Fatalf("expected deduplicated [staging], got %v", strIDs)
			}
		} else {
			t.Fatalf("expected selectedOptionIds, got %#v", resolvedStrict.Resolution)
		}
	} else if len(gotIDs) != 1 || gotIDs[0] != "staging" {
		t.Fatalf("expected deduplicated [staging], got %v", gotIDs)
	}

	// Case B: allowFreeText=true, multiSelect=true -> empty answer + empty selectedOptionIds still rejected,
	// while duplicate multi-select options deduplicate cleanly preserving order.
	recMulti := openQuestion("c-multi", true, true)
	if _, err := ch.Resolve(ctx, recMulti.InteractionID, records.InteractionResolution{
		"answer":            " \t\n ",
		"selectedOptionIds": []string{},
	}); !errors.IsCode(err, "invalid-interaction-resolution") {
		t.Fatalf("expected 400 invalid-interaction-resolution for whitespace answer + empty selectedOptionIds, got %v", err)
	}
	resolvedMulti, err := ch.Resolve(ctx, recMulti.InteractionID, records.InteractionResolution{
		"selectedOptionIds": []string{"prod", "staging", "prod"},
		"answer":            "both please",
	})
	if err != nil {
		t.Fatalf("expected multiSelect resolve to pass: %v", err)
	}
	if resolvedMulti.Resolution["answer"] != "both please" {
		t.Fatalf("expected answer preserved, got %+v", resolvedMulti.Resolution)
	}
	wantOrder := []string{"prod", "staging"}
	switch ids := resolvedMulti.Resolution["selectedOptionIds"].(type) {
	case []string:
		if !slices.Equal(ids, wantOrder) {
			t.Fatalf("expected deduplicated %v, got %v", wantOrder, ids)
		}
	case []any:
		if len(ids) != 2 || ids[0] != "prod" || ids[1] != "staging" {
			t.Fatalf("expected deduplicated %v, got %v", wantOrder, ids)
		}
	default:
		t.Fatalf("unexpected selectedOptionIds type: %#v", resolvedMulti.Resolution["selectedOptionIds"])
	}
}

func TestOpenPendingHugeSafeIntTimeoutDoesNotExpireImmediately(t *testing.T) {
	ctx := t.Context()
	core, prof := newTestSessionCore(t, &definitions.HumanInteractionOptions{AllowAskUser: true})
	ch := NewInteractionChannel(core, nil)
	defer ch.Close()

	huge := util.MaxSafeInt
	rec, err := ch.OpenPending(ctx, OpenInteractionRequest{
		ConversationID: "main",
		TurnID:         "t-huge",
		CallRef:        "c-huge",
		Kind:           records.InteractionKindAskUser,
		Payload:        map[string]any{"question": "Long wait?"},
		TimeoutMS:      &huge,
		Profile:        prof,
	})
	if err != nil {
		t.Fatalf("OpenPending huge timeout: %v", err)
	}
	if rec.ExpiresAt != maxRFC3339ISO {
		t.Fatalf("expected capped ExpiresAt %q, got %q", maxRFC3339ISO, rec.ExpiresAt)
	}
	if util.Expired(rec.ExpiresAt) {
		t.Fatalf("huge safe-int timeout MUST NOT be expired immediately: %q", rec.ExpiresAt)
	}
	if step := remainingStepDuration(rec.ExpiresAt); step <= 0 {
		t.Fatalf("expected positive remainingStepDuration, got %v", step)
	}

	// Give background expiry timer a chance to run; interaction MUST remain pending!
	time.Sleep(40 * time.Millisecond)
	fetched, err := ch.Get(ctx, rec.InteractionID)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if fetched.Status != records.InteractionStatusPending {
		t.Fatalf("brand-new huge-timeout interaction expired prematurely: %+v", fetched)
	}
}
