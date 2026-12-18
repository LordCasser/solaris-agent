package host

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/LordCasser/solaris-agent/go/v2/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	"github.com/LordCasser/solaris-agent/go/v2/internal/storage"
	"github.com/LordCasser/solaris-agent/go/v2/internal/surface"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

// ==================== Test Fixtures ====================

type commitDelivery struct {
	batch *storage.CommitBatch
	prev  WatchCommitSnapshot
	next  WatchCommitSnapshot
}

type recordingWatchSink struct {
	mu         sync.Mutex
	commits    []commitDelivery
	transients []map[string]any
	closeCount int
}

func (s *recordingWatchSink) EmitFromCommit(batch *storage.CommitBatch, prevState WatchCommitSnapshot, nextState WatchCommitSnapshot) {
	s.mu.Lock()
	s.commits = append(s.commits, commitDelivery{
		batch: batch,
		prev:  prevState,
		next:  nextState,
	})
	s.mu.Unlock()
}

func (s *recordingWatchSink) EmitTransient(event map[string]any) {
	s.mu.Lock()
	s.transients = append(s.transients, cloneMap(event))
	s.mu.Unlock()
}

func (s *recordingWatchSink) HasSubscribers() bool { return true }

func (s *recordingWatchSink) HasSubscribersFor(string) bool { return true }

func (s *recordingWatchSink) Close() {
	s.mu.Lock()
	s.closeCount++
	s.mu.Unlock()
}

func (s *recordingWatchSink) snapshotCommits() []commitDelivery {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]commitDelivery, len(s.commits))
	copy(out, s.commits)
	return out
}

func makeProvider(id string, models ...map[string]any) map[string]any {
	rawModels := make([]any, len(models))
	for i, m := range models {
		rawModels[i] = m
	}
	return map[string]any{
		"id":      id,
		"type":    "chat-completions",
		"baseUrl": "https://example.invalid/v1",
		"auth": map[string]any{
			"scheme":        "bearer",
			"credentialRef": "secret-key",
		},
		"models": rawModels,
	}
}

func mustBuildSurface(t *testing.T, models []map[string]any, profiles []*definitions.ProfileDefinition) *surface.HostSurfaceSnapshot {
	t.Helper()
	snap, err := surface.BuildSurfaceSnapshot(surface.BuildSurfaceOptions{
		Generation: 1,
		Providers:  []map[string]any{makeProvider("p", models...)},
		Profiles:   profiles,
	})
	if err != nil {
		t.Fatalf("BuildSurfaceSnapshot: %v", err)
	}
	return snap
}

func mustDefineProfile(t *testing.T, id, defaultModel string, allowed []string) *definitions.ProfileDefinition {
	t.Helper()
	prof, err := definitions.DefineProfile(definitions.ProfileOptions{
		ID: id,
		Models: definitions.ProfileModelsOptions{
			Default: defaultModel,
			Allowed: allowed,
		},
	})
	if err != nil {
		t.Fatalf("DefineProfile(%q): %v", id, err)
	}
	return prof
}

func defaultTestSurface(t *testing.T) *surface.HostSurfaceSnapshot {
	t.Helper()
	models := []map[string]any{
		{
			"id":               "m1",
			"contextTokens":    32768,
			"maxOutputTokens":  4096,
			"reasoningEfforts": []any{"low", "medium", "high"},
		},
		{
			"id":               "m2",
			"contextTokens":    65536,
			"maxOutputTokens":  8192,
			"reasoningEfforts": []any{"high"},
		},
	}
	mainProf := mustDefineProfile(t, "default", "p/m1", []string{"p/m1", "p/m2"})
	workerProf := mustDefineProfile(t, "worker", "p/m2", []string{"p/m1", "p/m2"})
	return mustBuildSurface(t, models, []*definitions.ProfileDefinition{mainProf, workerProf})
}

func openTestJournal(t *testing.T, sessionID string) (*storage.Journal, string) {
	t.Helper()
	dir := t.TempDir()
	jPath := filepath.Join(dir, "journal.jsonl")
	j, err := storage.OpenJournal(jPath, storage.JournalOpenOptions{
		SessionID:    sessionID,
		ArtifactsDir: filepath.Join(dir, "artifacts"),
		IndexDir:     filepath.Join(dir, "index"),
	})
	if err != nil {
		t.Fatalf("OpenJournal: %v", err)
	}
	t.Cleanup(func() {
		_ = j.Close()
	})
	return j, dir
}

func seedSessionCore(t *testing.T, snap *surface.HostSurfaceSnapshot, policy surface.BindingFallbackPolicy, model string) (*SessionCore, *recordingWatchSink, string) {
	t.Helper()
	j, dir := openTestJournal(t, "sess-1")
	sink := &recordingWatchSink{}
	core, err := NewSessionCore(SessionCoreConfig{
		SessionID:       "sess-1",
		DataDir:         dir,
		ArtifactsDir:    filepath.Join(dir, "artifacts"),
		Journal:         j,
		Surface:         snap,
		BindingFallback: policy,
		WatchSink:       sink,
	})
	if err != nil {
		t.Fatalf("NewSessionCore: %v", err)
	}

	stamp := util.NowISO()
	conv := map[string]any{
		"conversationId":  "main",
		"parentId":        nil,
		"depth":           uint32(0),
		"remainingDepth":  uint32(2),
		"maxDepthCeiling": uint32(2),
		"profileKey":      "default",
		"createdBy":       map[string]any{"kind": "host"},
		"toolPool":        map[string]any{"mode": "locked", "tools": []any{}},
		"retention":       "persistent",
		"activeBinding": map[string]any{
			"model":        model,
			"allowAskUser": false,
			"loadedSkills": []any{},
		},
		"lifecycle":      "idle",
		"activeTurnId":   nil,
		"activeBranchId": "b-init",
		"messageCount":   uint64(0),
		"stagedEvents":   []any{},
		"createdAt":      stamp,
	}
	meta := map[string]any{
		"sessionId":                "sess-1",
		"schemaVersion":            records.SessionSchemaVersion,
		"rootConversationId":       "main",
		"rootProfileId":            "default",
		"foregroundConversationId": "main",
		"createdAt":                stamp,
	}

	initInfo, err := surface.ComputeImplementationHash(snap, surface.ActiveBranchSeeds{
		RootProfileID:  "default",
		SeedProfileIDs: []string{"default"},
		BoundModelKeys: []string{model},
	})
	if err != nil {
		t.Fatalf("ComputeImplementationHash: %v", err)
	}

	err = core.WithState(t.Context(), func(st *SessionState) error {
		_, err := core.CommitWithTimelineLocked(st, []storage.Change{
			{ID: records.SessionMetaKey, Value: meta},
			{ID: records.ConversationKey("main"), Value: conv},
			{ID: records.BindingKey, Value: records.BindingRecord{
				BoundHash:     initInfo.Hash,
				AvailableHash: initInfo.Hash,
				BoundAt:       stamp,
			}},
		}, CommitOptions{
			EmitSafePoint:   true,
			PointReason:     records.PointKindSessionStart,
			InitialBranchID: "b-init",
		})
		return err
	})
	if err != nil {
		t.Fatalf("seed initial commit: %v", err)
	}
	return core, sink, dir
}

// ==================== 1. WithState vs WithStateForShutdown & Reentrancy ====================

func TestWithStateVsWithStateForShutdownAndReentrancy(t *testing.T) {
	snap := defaultTestSurface(t)
	core, sink, _ := seedSessionCore(t, snap, surface.DefaultBindingFallbackPolicy(), "p/m1")

	// Open session: WithState succeeds and trips hybrid reentrancy guard even on context.Background().
	err := core.WithState(t.Context(), func(st *SessionState) error {
		reErr := surface.CheckNotReentrant(context.Background())
		if !errors.IsCode(reErr, "reentrant-surface-update") {
			t.Fatalf("expected 409 reentrant-surface-update inside WithState, got %v", reErr)
		}
		if st.SessionID != "sess-1" {
			t.Fatalf("unexpected SessionID %q", st.SessionID)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("WithState open: %v", err)
	}
	if surface.IsInCommitLock(t.Context()) {
		t.Fatal("commit lock reentrancy scope leaked after WithState returned")
	}

	// Verify WithStateCtx attaches O(1) commit lock token.
	err = core.WithStateCtx(t.Context(), func(lockCtx context.Context, st *SessionState) error {
		if !surface.IsInCommitLock(lockCtx) {
			t.Fatal("expected IsInCommitLock(lockCtx) == true")
		}
		if surface.IsInCommitLock(surface.WithoutCommitLock(lockCtx)) == false {
			// Active goroutine callback scope still guards synchronous calls on same goroutine!
			t.Fatal("expected active callback scope on same goroutine")
		}
		return nil
	})
	if err != nil {
		t.Fatalf("WithStateCtx: %v", err)
	}

	// BeginShutdown: wakes StateNotifyCh, rejects WithState (503), permits WithStateForShutdown.
	notifyCh := core.StateNotifyCh()
	if !core.BeginShutdown(nil) {
		t.Fatal("expected BeginShutdown first call to return true")
	}
	if core.BeginShutdown(nil) {
		t.Fatal("expected duplicate BeginShutdown to return false")
	}
	select {
	case <-notifyCh:
	case <-time.After(time.Second):
		t.Fatal("BeginShutdown did not broadcast StateNotifyCh")
	}
	if core.InternalContext().Err() == nil {
		t.Fatal("expected InternalContext to be cancelled by BeginShutdown")
	}

	err = core.WithState(t.Context(), func(st *SessionState) error {
		t.Fatal("WithState must not invoke fn during ResourcesClosing")
		return nil
	})
	se, ok := errors.AsServiceError(err)
	if !ok || se.Code != "session-closed" || se.Status != 503 {
		t.Fatalf("expected 503 session-closed from WithState during ResourcesClosing, got %v", err)
	}

	shutdownRan := false
	err = core.WithStateForShutdown(func(st *SessionState) error {
		shutdownRan = true
		if !st.ResourcesClosing || st.Closed {
			t.Fatalf("expected ResourcesClosing=true, Closed=false; got %+v", st)
		}
		if !errors.IsCode(surface.CheckNotReentrant(context.Background()), "reentrant-surface-update") {
			t.Fatal("expected reentrancy guard inside WithStateForShutdown")
		}
		return nil
	})
	if err != nil || !shutdownRan {
		t.Fatalf("WithStateForShutdown during ResourcesClosing failed: err=%v ran=%v", err, shutdownRan)
	}

	// FinalizeClosed: closes WatchSink once, rejects BOTH WithState and WithStateForShutdown.
	notifyCh2 := core.StateNotifyCh()
	core.FinalizeClosed()
	core.FinalizeClosed() // idempotent
	select {
	case <-notifyCh2:
	case <-time.After(time.Second):
		t.Fatal("FinalizeClosed did not broadcast StateNotifyCh")
	}

	if err := core.WithState(t.Context(), func(*SessionState) error { return nil }); !errors.IsCode(err, "session-closed") {
		t.Fatalf("expected session-closed after FinalizeClosed, got %v", err)
	}
	if err := core.WithStateForShutdown(func(*SessionState) error { return nil }); !errors.IsCode(err, "session-closed") {
		t.Fatalf("expected session-closed from WithStateForShutdown after FinalizeClosed, got %v", err)
	}
	sink.mu.Lock()
	closes := sink.closeCount
	sink.mu.Unlock()
	if closes != 1 {
		t.Fatalf("expected WatchSink.Close called exactly once, got %d", closes)
	}
}

func TestResolveCredentialRunsUnlocked(t *testing.T) {
	snap := defaultTestSurface(t)
	j, dir := openTestJournal(t, "sess-cred")
	var sawCommitLock atomic.Bool
	core, err := NewSessionCore(SessionCoreConfig{
		SessionID: "sess-cred",
		DataDir:   dir,
		Journal:   j,
		Surface:   snap,
		ResolveCredential: func(ctx context.Context, ref string) (string, error) {
			sawCommitLock.Store(surface.IsInCommitLock(ctx))
			if ref == "empty" {
				return "", nil
			}
			return "tok-" + ref, nil
		},
	})
	if err != nil {
		t.Fatalf("NewSessionCore: %v", err)
	}

	tok, err := core.ResolveCredential(surface.WithCommitLock(t.Context()), "k1")
	if err != nil || tok != "tok-k1" {
		t.Fatalf("ResolveCredential(k1) = (%q, %v)", tok, err)
	}
	if sawCommitLock.Load() {
		t.Fatal("ResolveCredential must strip commit-lock marker and run unlocked")
	}
	if _, err := core.ResolveCredential(t.Context(), "empty"); !errors.IsCode(err, "invalid-credential") {
		t.Fatalf("expected 503 invalid-credential for empty secret, got %v", err)
	}
}

// ==================== 2. CloseBarrier, Spawn Reservations, InFlight Trackers ====================

func TestCloseBarrierRefCountAndIdempotentRelease(t *testing.T) {
	snap := defaultTestSurface(t)
	core, _, _ := seedSessionCore(t, snap, surface.DefaultBindingFallbackPolicy(), "p/m1")

	rel1 := core.EnterCloseBarrier([]string{"c1", "c2", "c2", ""})
	rel2 := core.EnterCloseBarrier([]string{"c2", "c3"})

	if !core.IsConversationClosing("c1") || !core.IsConversationClosing("c2") || !core.IsConversationClosing("c3") {
		t.Fatal("expected c1, c2, c3 all closing")
	}

	err := core.WithState(t.Context(), func(st *SessionState) error {
		if st.ClosingConversations["c2"] != 2 {
			t.Fatalf("expected refcount 2 for c2, got %d", st.ClosingConversations["c2"])
		}
		if bErr := core.IsConversationBlockedLocked(st, "c2"); !errors.IsCode(bErr, "conversation-closed") {
			t.Fatalf("expected 409 conversation-closed, got %v", bErr)
		}
		if tErr := core.IsTargetBlockedLocked(st, "c2"); !errors.IsCode(tErr, "target-closed") {
			t.Fatalf("expected 409 target-closed, got %v", tErr)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("WithState: %v", err)
	}

	ch := core.StateNotifyCh()
	rel1()
	rel1() // idempotent! must NOT decrement c2 a second time
	select {
	case <-ch:
	case <-time.After(time.Second):
		t.Fatal("EnterCloseBarrier release did not broadcast StateNotifyCh")
	}

	if core.IsConversationClosing("c1") {
		t.Fatal("c1 should no longer be closing after rel1")
	}
	if !core.IsConversationClosing("c2") {
		t.Fatal("c2 should still be closing with refcount 1 after duplicate rel1()")
	}

	ch2 := core.StateNotifyCh()
	rel2()
	select {
	case <-ch2:
	case <-time.After(time.Second):
		t.Fatal("second release did not broadcast StateNotifyCh")
	}
	if core.IsConversationClosing("c2") || core.IsConversationClosing("c3") {
		t.Fatal("expected all closing barriers cleared")
	}
}

func TestSubtreeCloseAncestorBarrierBlocksDescendant(t *testing.T) {
	snap := defaultTestSurface(t)
	core, _, _ := seedSessionCore(t, snap, surface.DefaultBindingFallbackPolicy(), "p/m1")

	stamp := util.NowISO()
	err := core.WithState(t.Context(), func(st *SessionState) error {
		_, err := core.CommitWithTimelineLocked(st, []storage.Change{
			{ID: records.ConversationKey("parent-c"), Value: map[string]any{
				"conversationId": "parent-c",
				"parentId":       "main",
				"profileKey":     "default",
				"retention":      "persistent",
				"lifecycle":      "closed",
				"closedAt":       stamp,
				"stagedEvents":   []any{},
				"activeBinding":  map[string]any{"model": "p/m1", "allowAskUser": false, "loadedSkills": []any{}},
			}},
			{ID: records.ConversationKey("child-c"), Value: map[string]any{
				"conversationId": "child-c",
				"parentId":       "parent-c",
				"profileKey":     "default",
				"retention":      "ephemeral",
				"lifecycle":      "idle",
				"stagedEvents":   []any{},
				"activeBinding":  map[string]any{"model": "p/m1", "allowAskUser": false, "loadedSkills": []any{}},
			}},
			{ID: records.SubtreeCloseKey("parent-c"), Value: records.SubtreeCloseRecord{
				TargetConversationID: "parent-c",
				Status:               records.SubtreeCloseClosing,
				StartedAt:            stamp,
			}},
		}, CommitOptions{})
		if err != nil {
			return err
		}

		if !st.IsConversationClosing("child-c") {
			t.Fatal("expected strict descendant child-c to be blocked by active subtree-close:parent-c")
		}
		if err := core.IsConversationBlockedLocked(st, "child-c"); !errors.IsCode(err, "conversation-closed") {
			t.Fatalf("expected 409 conversation-closed for descendant under subtree-close, got %v", err)
		}
		tErr := core.IsTargetBlockedLocked(st, "parent-c")
		se, ok := errors.AsServiceError(tErr)
		if !ok || se.Code != "target-closed" || se.Status != 409 {
			t.Fatalf("expected 409 target-closed, got %v", tErr)
		}
		if se.Details["canAsk"] != true || se.Details["retention"] != "persistent" || se.Details["closedAt"] != stamp {
			t.Fatalf("unexpected target-closed details: %+v", se.Details)
		}
		if _, hasHint := se.Details["hint"]; hasHint {
			t.Fatal("target-closed details must never contain hint")
		}
		return nil
	})
	if err != nil {
		t.Fatalf("WithState: %v", err)
	}
}

func TestSpawnReservationAndInFlightTrackers(t *testing.T) {
	snap := defaultTestSurface(t)
	core, _, _ := seedSessionCore(t, snap, surface.DefaultBindingFallbackPolicy(), "p/m1")

	eff := "high"
	relA, err := core.ReserveSpawn("child-a", "main", PendingSpawnBinding{
		ProfileKey: "worker",
		Model:      "p/m2",
		Effort:     &eff,
	})
	if err != nil {
		t.Fatalf("ReserveSpawn(child-a): %v", err)
	}
	if _, err := core.ReserveSpawn("child-a", "main", PendingSpawnBinding{ProfileKey: "worker", Model: "p/m2"}); !errors.IsCode(err, "conversation-already-exists") {
		t.Fatalf("expected duplicate childCID to fail with 409 conversation-already-exists, got %v", err)
	}
	relB, err := core.ReserveSpawn("child-b", "main", PendingSpawnBinding{
		ProfileKey: "worker",
		Model:      "p/m2",
	})
	if err != nil {
		t.Fatalf("ReserveSpawn(child-b): %v", err)
	}

	_ = core.WithState(t.Context(), func(st *SessionState) error {
		if st.PendingSpawnProfiles["worker"] != 2 {
			t.Fatalf("expected PendingSpawnProfiles[worker]=2, got %d", st.PendingSpawnProfiles["worker"])
		}
		if st.PendingSpawnCountsByParent["main"] != 2 {
			t.Fatalf("expected PendingSpawnCountsByParent[main]=2, got %d", st.PendingSpawnCountsByParent["main"])
		}
		return nil
	})
	relA()
	relA() // idempotent
	relB()
	_ = core.WithState(t.Context(), func(st *SessionState) error {
		if len(st.PendingSpawnIDs) != 0 || len(st.PendingSpawnProfiles) != 0 || len(st.PendingSpawnCountsByParent) != 0 || len(st.PendingSpawnBindings) != 0 {
			t.Fatalf("spawn maps not fully cleaned: ids=%v profs=%v parents=%v bindings=%v",
				st.PendingSpawnIDs, st.PendingSpawnProfiles, st.PendingSpawnCountsByParent, st.PendingSpawnBindings)
		}
		return nil
	})

	// InFlightSidebands & InFlightCompactions per-cid broadcasts and isolation.
	sb1 := core.EnterInFlightSideband("main")
	sb2 := core.EnterInFlightSideband("main")
	cmp1 := core.EnterInFlightCompaction("child-x")

	_ = core.WithState(t.Context(), func(st *SessionState) error {
		if !st.IsConversationBusyInMemory("main") || !st.HasInFlightSideband("main") {
			t.Fatal("expected main busy with in-flight sideband")
		}
		if !st.IsConversationBusyInMemory("child-x") || !st.HasInFlightCompaction("child-x") {
			t.Fatal("expected child-x busy with in-flight compaction")
		}
		if st.IsConversationBusyInMemory("other") {
			t.Fatal("unrelated conversation must not appear busy")
		}
		return nil
	})

	ch := core.StateNotifyCh()
	sb1()
	sb1() // idempotent
	select {
	case <-ch:
	case <-time.After(time.Second):
		t.Fatal("sideband release did not broadcast")
	}
	_ = core.WithState(t.Context(), func(st *SessionState) error {
		if st.InFlightSidebands["main"] != 1 {
			t.Fatalf("expected main sideband refcount 1, got %d", st.InFlightSidebands["main"])
		}
		return nil
	})

	ch2 := core.StateNotifyCh()
	sb2()
	select {
	case <-ch2:
	case <-time.After(time.Second):
		t.Fatal("second sideband release did not broadcast")
	}

	ch3 := core.StateNotifyCh()
	cmp1()
	cmp1() // idempotent
	select {
	case <-ch3:
	case <-time.After(time.Second):
		t.Fatal("compaction release did not broadcast")
	}
	_ = core.WithState(t.Context(), func(st *SessionState) error {
		if st.HasAnyInFlightSideband() || st.HasAnyInFlightCompaction() {
			t.Fatalf("expected all in-flight maps empty: sb=%v cmp=%v", st.InFlightSidebands, st.InFlightCompactions)
		}
		return nil
	})
}

// ==================== 3. IsPointReadyWithOverlayLocked ====================

func TestIsPointReadyWithOverlayLockedAllBlockersZeroPread(t *testing.T) {
	snap := defaultTestSurface(t)
	core, _, _ := seedSessionCore(t, snap, surface.DefaultBindingFallbackPolicy(), "p/m1")

	err := core.WithState(t.Context(), func(st *SessionState) error {
		st.Journal.ResetPreadCount()

		if !core.IsPointReadyWithOverlayLocked(st, nil) {
			t.Fatal("expected freshly seeded idle session to be pointReady")
		}

		// 1. Active or paused conversation blocks pointReady; closed is allowed.
		mainConv := st.GetConversation("main")
		activeMain := cloneMap(mainConv)
		activeMain["lifecycle"] = "active"
		if core.IsPointReadyWithOverlayLocked(st, map[string]any{records.ConversationKey("main"): activeMain}) {
			t.Fatal("active conversation must block pointReady")
		}

		pausedMain := cloneMap(mainConv)
		pausedMain["lifecycle"] = "paused"
		if core.IsPointReadyWithOverlayLocked(st, map[string]any{records.ConversationKey("main"): pausedMain}) {
			t.Fatal("paused conversation must block pointReady")
		}

		closedChild := cloneMap(mainConv)
		closedChild["conversationId"] = "child-done"
		closedChild["lifecycle"] = "closed"
		if !core.IsPointReadyWithOverlayLocked(st, map[string]any{records.ConversationKey("child-done"): closedChild}) {
			t.Fatal("closed conversation must NOT block pointReady")
		}

		// 2. Non-empty stagedEvents blocks pointReady.
		stagedMain := cloneMap(mainConv)
		stagedMain["stagedEvents"] = []any{map[string]any{"event": "host_directive", "content": "hi"}}
		if core.IsPointReadyWithOverlayLocked(st, map[string]any{records.ConversationKey("main"): stagedMain}) {
			t.Fatal("non-empty stagedEvents must block pointReady")
		}

		// 3. Queued pending-directive blocks pointReady.
		if core.IsPointReadyWithOverlayLocked(st, map[string]any{
			records.PendingDirectiveKey("main", "req-1"): map[string]any{"status": "queued"},
		}) {
			t.Fatal("queued pending-directive must block pointReady")
		}

		// 4. Queued inbox wake=="always" blocks; wake=="if_active" / "never" does NOT block.
		if core.IsPointReadyWithOverlayLocked(st, map[string]any{
			records.InboxKey("main", "inb-1"): map[string]any{"status": "queued", "wake": "always"},
		}) {
			t.Fatal("wake==always queued inbox must block pointReady")
		}
		if !core.IsPointReadyWithOverlayLocked(st, map[string]any{
			records.InboxKey("main", "inb-2"): map[string]any{"status": "queued", "wake": "if_active"},
			records.InboxKey("main", "inb-3"): map[string]any{"status": "queued", "wake": "never"},
		}) {
			t.Fatal("if_active / never queued inbox must NOT block pointReady")
		}

		// 5. Active delegations (queued / running) block; settled delegations do NOT block.
		for _, status := range []string{"queued", "running"} {
			if core.IsPointReadyWithOverlayLocked(st, map[string]any{
				records.DelegationKey("del-1"): map[string]any{"status": status},
			}) {
				t.Fatalf("delegation status %q must block pointReady", status)
			}
		}
		if !core.IsPointReadyWithOverlayLocked(st, map[string]any{
			records.DelegationKey("del-1"): map[string]any{"status": "completed"},
		}) {
			t.Fatal("completed delegation must NOT block pointReady")
		}

		// 6. Active subtree-close:* ("closing") blocks; "completed" clears it.
		if core.IsPointReadyWithOverlayLocked(st, map[string]any{
			records.SubtreeCloseKey("c1"): records.SubtreeCloseRecord{
				TargetConversationID: "c1",
				Status:               records.SubtreeCloseClosing,
				StartedAt:            util.NowISO(),
			},
		}) {
			t.Fatal("closing subtree-close must block pointReady")
		}
		if !core.IsPointReadyWithOverlayLocked(st, map[string]any{
			records.SubtreeCloseKey("c1"): records.SubtreeCloseRecord{
				TargetConversationID: "c1",
				Status:               records.SubtreeCloseCompleted,
				StartedAt:            util.NowISO(),
			},
		}) {
			t.Fatal("completed subtree-close must NOT block pointReady")
		}

		// 7. Pending interaction:* blocks; resolved clears it.
		if core.IsPointReadyWithOverlayLocked(st, map[string]any{
			records.InteractionKey("int-1"): map[string]any{"status": "pending"},
		}) {
			t.Fatal("pending interaction must block pointReady")
		}
		if !core.IsPointReadyWithOverlayLocked(st, map[string]any{
			records.InteractionKey("int-1"): map[string]any{"status": "resolved"},
		}) {
			t.Fatal("resolved interaction must NOT block pointReady")
		}

		// 8. Unpaired assistant tool call blocks until paired with tool receipt in overlay.
		unpairedMsg := map[string]any{
			"index": uint64(0),
			"role":  "assistant",
			"toolCalls": []any{
				map[string]any{"id": "tc1", "callRef": "cref-1", "name": "echo"},
			},
		}
		if core.IsPointReadyWithOverlayLocked(st, map[string]any{
			records.MessageKey("main", 0): unpairedMsg,
		}) {
			t.Fatal("unpaired assistant tool call must block pointReady")
		}
		if !core.IsPointReadyWithOverlayLocked(st, map[string]any{
			records.MessageKey("main", 0): unpairedMsg,
			records.MessageKey("main", 1): map[string]any{
				"index":   uint64(1),
				"role":    "tool",
				"callRef": "cref-1",
				"content": "ok",
			},
		}) {
			t.Fatal("paired assistant+tool messages should allow pointReady")
		}

		if preads := st.Journal.PreadCount(); preads != 0 {
			t.Fatalf("IsPointReadyWithOverlayLocked performed %d preads; expected 0", preads)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("WithState: %v", err)
	}
}

// ==================== 4. CommitAccountingChangesLocked Usage Deduplication ====================

func TestCommitAccountingChangesLockedUsageDeduplication(t *testing.T) {
	snap := defaultTestSurface(t)
	core, sink, _ := seedSessionCore(t, snap, surface.DefaultBindingFallbackPolicy(), "p/m1")

	var headBefore string
	err := core.WithState(t.Context(), func(st *SessionState) error {
		cur, _ := st.Journal.WorkingSet()[records.CurrentKey].(map[string]any)
		headBefore, _ = cur["head"].(string)

		// Commit 1: request + pending attempt -> 0 usage events, timeline head unchanged.
		_, err := core.CommitAccountingChangesLocked(st, []storage.Change{
			{ID: records.RequestKey("req-1"), Value: map[string]any{
				"requestRef": "req-1",
				"owner":      map[string]any{"conversationId": "main", "turnId": "t-1"},
				"model":      "p/m1",
				"purpose":    "turn",
				"createdAt":  util.NowISO(),
			}},
			{ID: records.AttemptKey("req-1", 1), Value: map[string]any{
				"requestRef": "req-1",
				"number":     uint64(1),
				"status":     "pending",
				"createdAt":  util.NowISO(),
			}},
		})
		if err != nil {
			return err
		}

		// Commit 2: pending -> succeeded with usage -> emits exactly 1 usage event!
		b2, err := core.CommitAccountingChangesLocked(st, []storage.Change{
			{ID: records.AttemptKey("req-1", 1), Value: map[string]any{
				"requestRef":  "req-1",
				"number":      uint64(1),
				"status":      "succeeded",
				"usage":       map[string]any{"input": uint64(150), "output": uint64(45)},
				"finalFields": []any{"input", "output"},
				"createdAt":   util.NowISO(),
				"finishedAt":  util.NowISO(),
			}},
		})
		if err != nil {
			return err
		}

		// Confirm attempt:req-1:1 was evicted from workingSet (terminal), while LatestAttemptStatus remembers it.
		if _, inWS := st.Journal.WorkingSet()[records.AttemptKey("req-1", 1)]; inWS {
			t.Fatal("expected terminal attempt to be evicted from workingSet")
		}
		if latest, ok := st.Journal.LatestAttemptStatus(records.AttemptKey("req-1", 1)); !ok || latest != "succeeded" {
			t.Fatalf("expected LatestAttemptStatus=succeeded, got (%q, %v)", latest, ok)
		}

		// Commit 3: duplicate terminal commit succeeded -> succeeded MUST deduplicate to 0 usage events!
		_, err = core.CommitAccountingChangesLocked(st, []storage.Change{
			{ID: records.AttemptKey("req-1", 1), Value: map[string]any{
				"requestRef":  "req-1",
				"number":      uint64(1),
				"status":      "succeeded",
				"usage":       map[string]any{"input": uint64(150), "output": uint64(45)},
				"finalFields": []any{"input", "output"},
				"createdAt":   util.NowISO(),
				"finishedAt":  util.NowISO(),
			}},
		})
		if err != nil {
			return err
		}

		// Timeline head MUST NOT have moved on accounting commits!
		curAfter, _ := st.Journal.WorkingSet()[records.CurrentKey].(map[string]any)
		if curAfter["head"] != headBefore {
			t.Fatalf("accounting commits advanced timeline head: %v -> %v", headBefore, curAfter["head"])
		}

		commits := sink.snapshotCommits()
		// commits[0] is initial seed; commits[1..3] are accounting commits 1..3.
		if len(commits) != 4 {
			t.Fatalf("expected 4 total sink commits, got %d", len(commits))
		}
		if len(commits[1].next.UsageEvents) != 0 {
			t.Fatalf("pending attempt should emit 0 usage events, got %+v", commits[1].next.UsageEvents)
		}
		if len(commits[2].next.UsageEvents) != 1 {
			t.Fatalf("transition pending->succeeded should emit 1 usage event, got %+v", commits[2].next.UsageEvents)
		}
		ev := commits[2].next.UsageEvents[0]
		if ev["type"] != "usage" || ev["commitSeq"] != b2.Seq || ev["conversationId"] != "main" ||
			ev["turnId"] != "t-1" || ev["requestRef"] != "req-1" || ev["model"] != "p/m1" ||
			ev["purpose"] != "turn" || ev["status"] != "succeeded" {
			t.Fatalf("unexpected usage watch event: %+v", ev)
		}
		if commits[3].prev.AttemptStatuses[records.AttemptKey("req-1", 1)] != "succeeded" {
			t.Fatalf("expected prevState.AttemptStatuses to recover evicted terminal status, got %+v", commits[3].prev.AttemptStatuses)
		}
		if len(commits[3].next.UsageEvents) != 0 {
			t.Fatalf("duplicate succeeded attempt must be deduplicated to 0 usage events, got %+v", commits[3].next.UsageEvents)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("WithState: %v", err)
	}
}

// ==================== 5. CommitWithTimelineLocked Binding Reconciliation & Interaction Hook ====================

func TestCommitWithTimelineLockedBindingReconcileAndInteractionHook(t *testing.T) {
	snap := defaultTestSurface(t)
	core, sink, _ := seedSessionCore(t, snap, surface.DefaultBindingFallbackPolicy(), "p/m1")

	var notifiedIDs []string
	err := core.WithState(t.Context(), func(st *SessionState) error {
		st.InteractionNotifyHook = func(iid string) {
			notifiedIDs = append(notifiedIDs, iid)
		}
		prevHash := st.ImplementationInfo.Hash

		// Switch model from p/m1 -> p/m2 AND write a pending interaction.
		conv := st.GetConversation("main")
		conv["activeBinding"].(map[string]any)["model"] = "p/m2"
		batch, err := core.CommitWithTimelineLocked(st, []storage.Change{
			{ID: records.ConversationKey("main"), Value: conv},
			{ID: records.InteractionKey("hitl-1"), Value: map[string]any{
				"interactionId":  "hitl-1",
				"conversationId": "main",
				"status":         "pending",
			}},
		}, CommitOptions{
			EmitSafePoint:   true,
			FallbackReasons: map[string]string{"main": string(surface.ReasonModelUnavailable)},
		})
		if err != nil {
			return err
		}

		// Binding should have been reconciled automatically to include p/m2!
		if st.ImplementationInfo.Hash == prevHash {
			t.Fatal("expected implementationHash v7 binding reconciliation when active model changed p/m1 -> p/m2")
		}
		hasBindingChange := false
		hasPointChange := false
		for _, ch := range batch.Changes {
			if ch.ID == records.BindingKey {
				hasBindingChange = true
			}
			if strings.HasPrefix(ch.ID, records.PointPrefix) {
				hasPointChange = true
			}
		}
		if !hasBindingChange {
			t.Fatal("expected reconciled binding change in committed batch")
		}
		if hasPointChange {
			t.Fatal("pending interaction must suppress safe point emission")
		}
		return nil
	})
	if err != nil {
		t.Fatalf("WithState: %v", err)
	}

	if len(notifiedIDs) != 1 || notifiedIDs[0] != "hitl-1" {
		t.Fatalf("expected InteractionNotifyHook([hitl-1]), got %v", notifiedIDs)
	}
	commits := sink.snapshotCommits()
	last := commits[len(commits)-1]
	if last.next.FallbackReasons["main"] != string(surface.ReasonModelUnavailable) {
		t.Fatalf("expected fallbackReason propagated to WatchCommitSnapshot, got %+v", last.next.FallbackReasons)
	}
}

// ==================== 6. MaybeResetForegroundOnCloseLocked & RootConversationIDLocked ====================

func TestMaybeResetForegroundOnCloseLocked(t *testing.T) {
	snap := defaultTestSurface(t)
	core, _, _ := seedSessionCore(t, snap, surface.DefaultBindingFallbackPolicy(), "p/m1")

	err := core.WithState(t.Context(), func(st *SessionState) error {
		if rootID := core.RootConversationIDLocked(st); rootID != "main" {
			t.Fatalf("expected rootConversationId=main, got %q", rootID)
		}

		// Focus child conversation as foreground.
		meta := cloneMap(st.Journal.WorkingSet()[records.SessionMetaKey].(map[string]any))
		meta["foregroundConversationId"] = "child-fg"
		_, err := core.CommitWithTimelineLocked(st, []storage.Change{
			{ID: records.SessionMetaKey, Value: meta},
			{ID: records.ConversationKey("child-fg"), Value: map[string]any{
				"conversationId": "child-fg",
				"parentId":       "main",
				"profileKey":     "default",
				"retention":      "persistent",
				"lifecycle":      "idle",
				"stagedEvents":   []any{},
				"activeBinding":  map[string]any{"model": "p/m1", "allowAskUser": false, "loadedSkills": []any{}},
			}},
		}, CommitOptions{})
		if err != nil {
			return err
		}

		// Closing unrelated conversation does not reset foreground.
		var changes []storage.Change
		if core.MaybeResetForegroundOnCloseLocked(st, map[string]struct{}{"other": {}}, &changes) {
			t.Fatal("closing non-foreground must not reset foreground")
		}
		if len(changes) != 0 {
			t.Fatalf("expected 0 changes, got %d", len(changes))
		}

		// Closing current foreground resets back to rootConversationId ("main").
		if !core.MaybeResetForegroundOnCloseLocked(st, map[string]struct{}{"child-fg": {}}, &changes) {
			t.Fatal("expected foreground reset when closing current foreground")
		}
		if len(changes) != 1 || changes[0].ID != records.SessionMetaKey {
			t.Fatalf("unexpected reset changes: %+v", changes)
		}
		nextMeta := changes[0].Value.(map[string]any)
		if nextMeta["foregroundConversationId"] != "main" {
			t.Fatalf("expected foreground reset to main, got %v", nextMeta["foregroundConversationId"])
		}

		// Closing set containing root itself must not reset to closed root.
		var rootChanges []storage.Change
		if core.MaybeResetForegroundOnCloseLocked(st, map[string]struct{}{"child-fg": {}, "main": {}}, &rootChanges) {
			t.Fatal("must not reset foreground to root when root is in closingSet")
		}
		return nil
	})
	if err != nil {
		t.Fatalf("WithState: %v", err)
	}
}

// ==================== 7. CommitBoundedSettlementLocked (Single & Multi-Batch > 512 KiB) ====================

func TestCommitBoundedSettlementLockedSingleAndMultiBatch(t *testing.T) {
	snap := defaultTestSurface(t)
	core, sink, _ := seedSessionCore(t, snap, surface.DefaultBindingFallbackPolicy(), "p/m1")
	stamp := util.NowISO()

	// Seed a foreground child `sub-root` to terminate.
	err := core.WithState(t.Context(), func(st *SessionState) error {
		meta := cloneMap(st.Journal.WorkingSet()[records.SessionMetaKey].(map[string]any))
		meta["foregroundConversationId"] = "sub-root"
		_, err := core.CommitWithTimelineLocked(st, []storage.Change{
			{ID: records.SessionMetaKey, Value: meta},
			{ID: records.ConversationKey("sub-root"), Value: map[string]any{
				"conversationId": "sub-root",
				"parentId":       "main",
				"profileKey":     "default",
				"retention":      "persistent",
				"lifecycle":      "active",
				"messageCount":   uint64(0),
				"stagedEvents":   []any{},
				"activeBinding":  map[string]any{"model": "p/m1", "allowAskUser": false, "loadedSkills": []any{}},
			}},
		}, CommitOptions{})
		return err
	})
	if err != nil {
		t.Fatalf("seed sub-root: %v", err)
	}

	// Build a > 512 KiB multi-batch settlement plan!
	var batches []*storage.CommitBatch
	commitsBefore := len(sink.snapshotCommits())

	err = core.WithState(t.Context(), func(st *SessionState) error {
		subClosed := st.GetConversation("sub-root")
		subClosed["lifecycle"] = "closed"
		subClosed["closedAt"] = stamp

		phase1 := []storage.Change{
			{ID: records.ConversationKey("sub-root"), Value: subClosed},
		}
		if !core.MaybeResetForegroundOnCloseLocked(st, map[string]struct{}{"sub-root": {}}, &phase1) {
			t.Fatal("expected foreground reset in phase1")
		}

		// Phase 2: 20 paired tool cancel receipts (~120 KiB) paired with sub-root messageCount.
		var receipts []storage.Change
		padReceipt := strings.Repeat("r", 6_000)
		for i := range 20 {
			receipts = append(receipts, storage.Change{
				ID: records.MessageKey("sub-root", uint64(i)),
				Value: map[string]any{
					"index":   uint64(i),
					"role":    "tool",
					"callRef": fmt.Sprintf("cref-%d", i),
					"content": padReceipt,
				},
			})
		}

		// Phase 3: 150 compact settlement records (~600 KiB total > 512 KiB).
		var phase3 []storage.Change
		padSettlement := strings.Repeat("x", 4_200)
		for i := range 150 {
			phase3 = append(phase3, storage.Change{
				ID: fmt.Sprintf("call:settled-%03d", i),
				Value: map[string]any{
					"callRef":        fmt.Sprintf("settled-%03d", i),
					"conversationId": "sub-root",
					"status":         "not-executed",
					"receiptContent": padSettlement,
				},
			})
		}

		directiveCh := storage.Change{
			ID: records.DirectiveKey("sub-root", "req-term-1"),
			Value: map[string]any{
				"requestId":      "req-term-1",
				"conversationId": "sub-root",
				"status":         "terminated",
			},
		}

		plan := BoundedSettlementPlan{
			Phase1CloseSeals: phase1,
			Phase2PairedReceiptGroups: []PairedReceiptGroup{
				{
					Receipts:             receipts,
					ConversationTemplate: subClosed,
				},
			},
			Phase3Settlements: phase3,
			ChunkedSubtreeCloseIntent: &SubtreeCloseIntent{
				TargetConversationID: "sub-root",
				StartedAt:            stamp,
			},
			FinalDirectiveReceipt: &directiveCh,
			EmitSafePoint:         true,
			PointReason:           records.PointKindConversationTurn,
		}

		var err error
		batches, err = core.CommitBoundedSettlementLocked(st, plan)
		if err != nil {
			return err
		}

		// After final batch: subtree-close:sub-root MUST be removed from workingSet and pointReady == true!
		if _, exists := st.Journal.WorkingSet()[records.SubtreeCloseKey("sub-root")]; exists {
			t.Fatal("subtree-close:sub-root must be evicted from workingSet after final completed batch")
		}
		if !core.IsPointReadyWithOverlayLocked(st, nil) {
			t.Fatal("expected session pointReady == true after multi-batch bounded settlement")
		}
		if fg := core.ForegroundConversationIDLocked(st); fg != "main" {
			t.Fatalf("expected foreground reset to main, got %q", fg)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("CommitBoundedSettlementLocked: %v", err)
	}

	if len(batches) < 3 {
		t.Fatalf("expected multi-batch (> 512 KiB) settlement to split into >= 3 batches, got %d", len(batches))
	}

	// Verify EVERY physical JSONL line is <= 512 KiB (524,288 bytes).
	for i, b := range batches {
		if b.Length > BoundedSettlementChunkBytes {
			t.Fatalf("batch %d length %d exceeds BoundedSettlementChunkBytes (%d)", i, b.Length, BoundedSettlementChunkBytes)
		}
	}

	// Verify Batch 1 invariants: subtree-close ("closing") + root close seal + foreground reset, NO safe point.
	b1HasIntent := false
	b1HasRootClose := false
	b1HasFGReset := false
	b1HasPoint := false
	for _, ch := range batches[0].Changes {
		switch ch.ID {
		case records.SubtreeCloseKey("sub-root"):
			obj, _ := ch.Value.(map[string]any)
			if obj["status"] == string(records.SubtreeCloseClosing) {
				b1HasIntent = true
			}
		case records.ConversationKey("sub-root"):
			obj, _ := ch.Value.(map[string]any)
			if obj["lifecycle"] == "closed" {
				b1HasRootClose = true
			}
		case records.SessionMetaKey:
			obj, _ := ch.Value.(map[string]any)
			if obj["foregroundConversationId"] == "main" {
				b1HasFGReset = true
			}
		default:
			if strings.HasPrefix(ch.ID, records.PointPrefix) {
				b1HasPoint = true
			}
		}
	}
	if !b1HasIntent || !b1HasRootClose || !b1HasFGReset || b1HasPoint {
		t.Fatalf("Batch 1 invariant violation: intent=%v rootClose=%v fgReset=%v point=%v",
			b1HasIntent, b1HasRootClose, b1HasFGReset, b1HasPoint)
	}

	// Verify intermediate batches NEVER emit a safe point, and every receipt batch pairs messageCount!
	for i := 1; i < len(batches)-1; i++ {
		hasReceipt := false
		maxReceiptIdx := uint64(0)
		var convMsgCount *uint64
		for _, ch := range batches[i].Changes {
			if strings.HasPrefix(ch.ID, records.PointPrefix) {
				t.Fatalf("intermediate batch %d must not emit safe point", i)
			}
			if _, idx, ok := records.ParseMessageKey(ch.ID); ok {
				hasReceipt = true
				if idx > maxReceiptIdx {
					maxReceiptIdx = idx
				}
			}
			if ch.ID == records.ConversationKey("sub-root") {
				if obj, ok := ch.Value.(map[string]any); ok {
					if cnt, ok := util.ParseSafeNonNegInt(obj["messageCount"]); ok {
						v := cnt
						convMsgCount = &v
					}
				}
			}
		}
		if hasReceipt {
			if convMsgCount == nil || *convMsgCount != maxReceiptIdx+1 {
				t.Fatalf("receipt batch %d did not atomically pair messageCount=%d (got %v)", i, maxReceiptIdx+1, convMsgCount)
			}
		}
	}

	// Verify Final batch: subtree-close ("completed") + stamped directive commitSeq + safe point!
	finalBatch := batches[len(batches)-1]
	finalHasCompleted := false
	finalHasDirective := false
	finalHasPoint := false
	for _, ch := range finalBatch.Changes {
		switch ch.ID {
		case records.SubtreeCloseKey("sub-root"):
			obj, _ := ch.Value.(map[string]any)
			if obj["status"] == string(records.SubtreeCloseCompleted) {
				finalHasCompleted = true
			}
		case records.DirectiveKey("sub-root", "req-term-1"):
			obj, _ := ch.Value.(map[string]any)
			if seq, ok := util.ParseSafeNonNegInt(obj["commitSeq"]); ok && seq == finalBatch.Seq {
				finalHasDirective = true
			}
		default:
			if strings.HasPrefix(ch.ID, records.PointPrefix) {
				finalHasPoint = true
			}
		}
	}
	if !finalHasCompleted || !finalHasDirective || !finalHasPoint {
		t.Fatalf("Final batch invariant violation: completed=%v directive=%v point=%v",
			finalHasCompleted, finalHasDirective, finalHasPoint)
	}

	// Verify WatchSink received one delivery per batch.
	allDeliveries := sink.snapshotCommits()
	if len(allDeliveries)-commitsBefore != len(batches) {
		t.Fatalf("expected %d watch deliveries for multi-batch settlement, got %d", len(batches), len(allDeliveries)-commitsBefore)
	}

	// Also verify single-batch fast path (<= 512 KiB) skips subtree-close:<targetId> and emits 1 batch!
	err = core.WithState(t.Context(), func(st *SessionState) error {
		smallBatches, err := core.CommitBoundedSettlementLocked(st, BoundedSettlementPlan{
			Phase1CloseSeals: []storage.Change{
				{ID: records.ConversationKey("small-c"), Value: map[string]any{
					"conversationId": "small-c",
					"parentId":       "main",
					"profileKey":     "default",
					"retention":      "ephemeral",
					"lifecycle":      "closed",
					"stagedEvents":   []any{},
					"activeBinding":  map[string]any{"model": "p/m1", "allowAskUser": false, "loadedSkills": []any{}},
				}},
			},
			ChunkedSubtreeCloseIntent: &SubtreeCloseIntent{
				TargetConversationID: "small-c",
				StartedAt:            stamp,
			},
			EmitSafePoint: true,
		})
		if err != nil {
			return err
		}
		if len(smallBatches) != 1 {
			t.Fatalf("expected single-batch fast path for <= 512 KiB, got %d batches", len(smallBatches))
		}
		for _, ch := range smallBatches[0].Changes {
			if ch.ID == records.SubtreeCloseKey("small-c") {
				t.Fatal("single-batch fast path must not write subtree-close intent")
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("single-batch settlement: %v", err)
	}
}

// ==================== 8. ResolveActiveBindingWithFallbackLocked Phase Fidelity & EnsureCompatibleLocked ====================

func TestResolveActiveBindingWithFallbackLockedPhaseFidelity(t *testing.T) {
	// Surface v1 has p/m1 and p/m2; seed a session bound to p/m2.
	snapV1 := defaultTestSurface(t)
	coreV1, _, dir := seedSessionCore(t, snapV1, surface.DefaultBindingFallbackPolicy(), "p/m2")
	_ = coreV1.WithState(t.Context(), func(st *SessionState) error {
		return st.Journal.Close()
	})

	// Surface v2 retires p/m2 (only p/m1 remains!).
	snapV2 := mustBuildSurface(t, []map[string]any{
		{
			"id":               "m1",
			"contextTokens":    32768,
			"maxOutputTokens":  4096,
			"reasoningEfforts": []any{"low", "medium", "high"},
		},
	}, []*definitions.ProfileDefinition{
		mustDefineProfile(t, "default", "p/m1", []string{"p/m1"}),
	})

	// Cold-open on snapV2 with a Custom policy that records observed phases and rejects PhaseOpen
	// (so the session cold-opens drifted!), while falling back on other phases.
	var observedPhases []surface.BindingFallbackPhase
	customPolicy := surface.CustomBindingFallbackPolicy(func(fbCtx surface.BindingFallbackContext) (surface.BindingFallbackDecision, error) {
		observedPhases = append(observedPhases, fbCtx.Phase)
		if fbCtx.Phase == surface.PhaseOpen {
			return surface.RejectDecision(), nil
		}
		return surface.FallbackDecision().WithModel("p/m1"), nil
	})

	jCold, err := storage.OpenJournal(filepath.Join(dir, "journal.jsonl"), storage.JournalOpenOptions{
		SessionID:    "sess-1",
		ArtifactsDir: filepath.Join(dir, "artifacts"),
		IndexDir:     filepath.Join(dir, "index"),
	})
	if err != nil {
		t.Fatalf("cold OpenJournal: %v", err)
	}
	defer func() { _ = jCold.Close() }()

	coreCold, err := NewSessionCore(SessionCoreConfig{
		SessionID:       "sess-1",
		DataDir:         dir,
		Journal:         jCold,
		Surface:         snapV2,
		BindingFallback: customPolicy,
		IsColdOpen:      true,
	})
	if err != nil {
		t.Fatalf("cold NewSessionCore: %v", err)
	}

	err = coreCold.WithState(t.Context(), func(st *SessionState) error {
		if !st.ColdOpenDrifted || st.Compatible {
			t.Fatalf("expected ColdOpenDrifted=true, Compatible=false; got drifted=%v compat=%v",
				st.ColdOpenDrifted, st.Compatible)
		}
		if cErr := coreCold.EnsureCompatibleLocked(st); !errors.IsCode(cErr, "implementation-incompatible") {
			t.Fatalf("expected 409 implementation-incompatible, got %v", cErr)
		}

		// allowColdOpen=true with PhaseExecution on drifted session MUST evaluate in PhaseOpen!
		observedPhases = nil
		if _, err := coreCold.ResolveActiveBindingWithFallbackLocked(st, "main", surface.PhaseExecution, true); !errors.IsCode(err, "implementation-incompatible") {
			t.Fatalf("expected PhaseOpen rejection -> 409 implementation-incompatible, got %v", err)
		}
		if len(observedPhases) != 1 || observedPhases[0] != surface.PhaseOpen {
			t.Fatalf("expected PhaseOpen observed when ColdOpenDrifted && allowColdOpen, got %v", observedPhases)
		}

		// allowColdOpen=false with PhaseExecution MUST stay PhaseExecution (not PhaseOpen)!
		observedPhases = nil
		resExec, err := coreCold.ResolveActiveBindingWithFallbackLocked(st, "main", surface.PhaseExecution, false)
		if err != nil {
			t.Fatalf("PhaseExecution with allowColdOpen=false: %v", err)
		}
		if resExec.Phase != surface.PhaseExecution || resExec.Model != "p/m1" || !resExec.Changed {
			t.Fatalf("unexpected PhaseExecution resolution: %+v", resExec)
		}
		if resExec.FallbackReason == nil || *resExec.FallbackReason != surface.ReasonModelUnavailable {
			t.Fatalf("expected ReasonModelUnavailable, got %v", resExec.FallbackReason)
		}
		if len(observedPhases) != 1 || observedPhases[0] != surface.PhaseExecution {
			t.Fatalf("expected PhaseExecution observed, got %v", observedPhases)
		}

		// Explicit PhaseSurfaceUpdate is ALWAYS preserved verbatim even when ColdOpenDrifted && allowColdOpen!
		observedPhases = nil
		resSU, err := coreCold.ResolveActiveBindingWithFallbackLocked(st, "main", surface.PhaseSurfaceUpdate, true)
		if err != nil {
			t.Fatalf("PhaseSurfaceUpdate: %v", err)
		}
		if resSU.Phase != surface.PhaseSurfaceUpdate || len(observedPhases) != 1 || observedPhases[0] != surface.PhaseSurfaceUpdate {
			t.Fatalf("expected PhaseSurfaceUpdate preserved verbatim, got res.Phase=%v observed=%v", resSU.Phase, observedPhases)
		}

		// Live non-drifted session: allowColdOpen=false downgrades accidental PhaseOpen -> PhaseExecution!
		st.ColdOpenDrifted = false
		observedPhases = nil
		resLive, err := coreCold.ResolveActiveBindingWithFallbackLocked(st, "main", surface.PhaseOpen, false)
		if err != nil {
			t.Fatalf("live session allowColdOpen=false: %v", err)
		}
		if resLive.Phase != surface.PhaseExecution || len(observedPhases) != 1 || observedPhases[0] != surface.PhaseExecution {
			t.Fatalf("expected live session to normalize PhaseOpen -> PhaseExecution, got %v / %v", resLive.Phase, observedPhases)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("WithState: %v", err)
	}
}

// ==================== 9. Concurrent Race Safety & Shutdown ====================

func TestSessionCoreConcurrentBarriersAndShutdownRace(t *testing.T) {
	snap := defaultTestSurface(t)
	core, _, _ := seedSessionCore(t, snap, surface.DefaultBindingFallbackPolicy(), "p/m1")

	var wg sync.WaitGroup
	for i := range 8 {
		cid := fmt.Sprintf("worker-%d", i%3)
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 20 {
				relB := core.EnterCloseBarrier([]string{cid})
				relS := core.EnterInFlightSideband(cid)
				relC := core.EnterInFlightCompaction(cid)
				core.SetDriverActive(cid, true)
				_ = core.IsConversationClosing(cid)
				core.EmitTransientIfOpen(map[string]any{"type": "delta", "conversationId": cid})
				core.SetDriverActive(cid, false)
				relC()
				relS()
				relB()
			}
		}()
	}

	// Spawn a tracked background goroutine via core.Go (including panic recovery check).
	bgDone := make(chan struct{})
	core.Go(func(ctx context.Context) {
		defer close(bgDone)
		<-ctx.Done()
	})
	core.Go(func(ctx context.Context) {
		panic("simulated user callback panic")
	})

	wg.Wait()
	core.BeginShutdown(nil)
	select {
	case <-bgDone:
	case <-time.After(time.Second):
		t.Fatal("background goroutine did not exit after BeginShutdown")
	}
	core.WaitBackground()
	core.FinalizeClosed()
}

// ==================== 10. AppendCloseCleanupLocked, PairUnpairedCallsLocked & EffectiveLimits ====================

func TestCloseCleanupPairUnpairedAndEffectiveLimits(t *testing.T) {
	snap := defaultTestSurface(t)
	core, _, _ := seedSessionCore(t, snap, surface.DefaultBindingFallbackPolicy(), "p/m1")
	stamp := util.NowISO()

	err := core.WithState(t.Context(), func(st *SessionState) error {
		// Seed queued pending-directive, queued inbox, and an unpaired assistant toolCall with schedule.ack.
		_, err := core.CommitWithTimelineLocked(st, []storage.Change{
			{ID: records.PendingDirectiveKey("main", "pd-1"), Value: map[string]any{
				"requestId":      "pd-1",
				"conversationId": "main",
				"control":        "followUp",
				"status":         "queued",
				"sequence":       uint64(1),
				"createdAt":      stamp,
			}},
			{ID: records.InboxKey("main", "inb-1"), Value: map[string]any{
				"messageId":        "inb-1",
				"toConversationId": "main",
				"content":          "large payload to strip",
				"wake":             "always",
				"status":           "queued",
				"createdAt":        stamp,
			}},
			{ID: records.MessageKey("main", 0), Value: map[string]any{
				"index":     uint64(0),
				"role":      "assistant",
				"turnId":    "turn-1",
				"requestId": "req-1",
				"toolCalls": []any{
					map[string]any{"id": "call-id-1", "callRef": "cref-1", "name": "echo"},
				},
			}},
			{ID: records.CallKey("cref-1"), Value: map[string]any{
				"callRef":        "cref-1",
				"conversationId": "main",
				"status":         "succeeded",
				"receiptContent": `{"ok":true}`,
				"receiptIsError": false,
				"schedule": map[string]any{
					"batchRef":  "b1",
					"callId":    "call-id-1",
					"ack":       "running",
					"delivered": false,
				},
			}},
			{ID: records.ConversationKey("main"), Value: func() map[string]any {
				c := st.GetConversation("main")
				c["messageCount"] = uint64(1)
				return c
			}()},
		}, CommitOptions{})
		if err != nil {
			return err
		}

		if core.IsPointReadyWithOverlayLocked(st, nil) {
			t.Fatal("expected pointReady == false with queued directive, inbox, and unpaired call")
		}

		// Pair unpaired calls: writes tool receipt at index 1 and sets schedule.delivered = true.
		if err := core.PairUnpairedCallsLocked(st, "main", "turn-1", "req-1"); err != nil {
			return err
		}
		if len(st.Journal.UnpairedAssistantMsgIndices("main")) != 0 {
			t.Fatal("expected 0 unpaired assistant messages after PairUnpairedCallsLocked")
		}
		callRec, err := st.Journal.GetRecord(records.CallKey("cref-1"))
		if err != nil {
			return err
		}
		sched, _ := callRec.(map[string]any)["schedule"].(map[string]any)
		if sched["delivered"] != true {
			t.Fatalf("expected schedule.delivered == true after pairing, got %+v", sched)
		}

		// AppendCloseCleanupLocked cancels queued pending-directive and queued inbox using compact tombstones.
		var cleanup []storage.Change
		if !AppendCloseCleanupLocked(st.Journal.WorkingSet(), "main", stamp, &cleanup) {
			t.Fatal("expected AppendCloseCleanupLocked to produce cleanup tombstones")
		}
		if len(cleanup) != 2 {
			t.Fatalf("expected 2 cleanup tombstones (pd-1 + inb-1), got %d", len(cleanup))
		}
		if _, err := core.CommitWithTimelineLocked(st, cleanup, CommitOptions{EmitSafePoint: true}); err != nil {
			return err
		}
		if !core.IsPointReadyWithOverlayLocked(st, nil) {
			t.Fatal("expected pointReady == true after pairing and close cleanup")
		}

		// EffectiveLimits: verify profile limit cleared by explicit nil maxSessionTokens override.
		capTokens := uint64(10_000)
		prof := &definitions.ProfileDefinition{
			ID: "default",
			Limits: definitions.ProfileLimits{
				MaxSessionTokens: &capTokens,
			},
		}
		if lim := st.EffectiveLimits(prof); lim.MaxSessionTokens == nil || *lim.MaxSessionTokens != 10_000 {
			t.Fatalf("expected inherited MaxSessionTokens=10000, got %v", lim.MaxSessionTokens)
		}
		st.LimitOverrides["maxSessionTokens"] = nil
		if lim := st.EffectiveLimits(prof); lim.MaxSessionTokens != nil {
			t.Fatalf("expected explicit nil LimitOverrides[maxSessionTokens] to clear profile cap, got %d", *lim.MaxSessionTokens)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("WithState: %v", err)
	}
}

func TestP2_5_CommitWithTimelineLockedUsesO1TimelineHead(t *testing.T) {
	snap := defaultTestSurface(t)
	core, _, _ := seedSessionCore(t, snap, surface.DefaultBindingFallbackPolicy(), "p/m1")

	// Append 25 sequential commits and verify exact depth/seq/branch progression matching CheckedTimeline.
	if err := core.WithState(t.Context(), func(st *SessionState) error {
		for i := range 25 {
			if _, err := core.CommitWithTimelineLocked(st, []storage.Change{
				{
					ID: records.MessageKey("main", uint64(i)),
					Value: map[string]any{
						"index":     uint64(i),
						"role":      "user",
						"content":   "msg",
						"createdAt": "2026-01-01T00:00:00.000Z",
					},
				},
			}, CommitOptions{}); err != nil {
				return err
			}
		}

		ws := st.Journal.WorkingSet()
		fastHead, err := records.LoadCurrentTimelineHead(ws)
		if err != nil || fastHead == nil {
			t.Fatalf("LoadCurrentTimelineHead: head=%+v err=%v", fastHead, err)
		}
		fullIdx, err := records.CheckedTimeline(ws)
		if err != nil || fullIdx.Current == nil {
			t.Fatalf("CheckedTimeline: idx=%+v err=%v", fullIdx, err)
		}
		if fastHead.Current != *fullIdx.Current || fastHead.Head.Depth != fullIdx.Nodes[fullIdx.Current.Head].Depth {
			t.Fatalf("timeline head diverged: fast=%+v full=%+v", fastHead, fullIdx.Current)
		}

		// Corrupt current marker -> CommitWithTimelineLocked MUST reject with 503 corrupt-session!
		ws[records.CurrentKey] = map[string]any{"branchId": fastHead.Current.BranchID, "head": "nonexistent-node"}
		_, corruptErr := core.CommitWithTimelineLocked(st, []storage.Change{
			{ID: records.MessageKey("main", 99), Value: map[string]any{"index": uint64(99), "role": "user", "content": "fail"}},
		}, CommitOptions{})
		if !errors.IsCode(corruptErr, "corrupt-session") {
			t.Fatalf("expected 503 corrupt-session on missing current head node, got %v", corruptErr)
		}
		return nil
	}); err != nil {
		t.Fatalf("WithState: %v", err)
	}
}

func TestB_P1_34_PairUnpairedCallsLockedChunkedLargeBatch(t *testing.T) {
	runCase := func(t *testing.T, withDeliveredCalls bool, emitSafePoint bool) {
		t.Helper()
		snap := defaultTestSurface(t)
		core, sink, _ := seedSessionCore(t, snap, surface.DefaultBindingFallbackPolicy(), "p/m1")
		stamp := util.NowISO()

		// 30 unpaired tool calls × ~40 KiB receiptContent = ~1.2 MiB (> 1 MiB MaxRecordBytes and
		// > 512 KiB BoundedSettlementChunkBytes), guaranteeing an unbounded single-batch commit
		// would fail with 413 record-too-large!
		const numCalls = 30
		largePayload := strings.Repeat("Z", 40_000)

		err := core.WithState(t.Context(), func(st *SessionState) error {
			toolCalls := make([]any, 0, numCalls)
			for i := range numCalls {
				callRef := fmt.Sprintf("cref-big-%02d", i)
				callID := fmt.Sprintf("call-big-%02d", i)
				toolCalls = append(toolCalls, map[string]any{
					"id":      callID,
					"callRef": callRef,
					"name":    "big_tool",
				})
				callVal := map[string]any{
					"callRef":        callRef,
					"conversationId": "main",
					"status":         "succeeded",
					"receiptContent": fmt.Sprintf(`{"idx":%d,"data":"%s"}`, i, largePayload),
					"receiptIsError": false,
				}
				if withDeliveredCalls && i%2 == 0 {
					callVal["schedule"] = map[string]any{
						"batchRef":  "b-big",
						"callId":    callID,
						"ack":       "running",
						"delivered": false,
					}
				}
				if _, err := core.CommitWithTimelineLocked(st, []storage.Change{
					{ID: records.CallKey(callRef), Value: callVal},
				}, CommitOptions{}); err != nil {
					return err
				}
			}

			conv := st.GetConversation("main")
			conv["messageCount"] = uint64(1)
			if _, err := core.CommitWithTimelineLocked(st, []storage.Change{
				{ID: records.MessageKey("main", 0), Value: map[string]any{
					"index":     uint64(0),
					"role":      "assistant",
					"turnId":    "turn-big",
					"requestId": "req-big",
					"toolCalls": toolCalls,
					"createdAt": stamp,
				}},
				{ID: records.ConversationKey("main"), Value: conv},
			}, CommitOptions{}); err != nil {
				return err
			}

			sink.mu.Lock()
			commitsBefore := len(sink.commits)
			sink.mu.Unlock()

			var pairErr error
			if emitSafePoint {
				pairErr = core.PairUnpairedCallsWithOptionsLocked(st, "main", "turn-big", "req-big", CommitOptions{
					EmitSafePoint: true,
					PointReason:   records.PointKindConversationTurn,
				})
			} else {
				pairErr = core.PairUnpairedCallsLocked(st, "main", "turn-big", "req-big")
			}
			if pairErr != nil {
				return pairErr
			}

			sink.mu.Lock()
			pairCommits := append([]commitDelivery(nil), sink.commits[commitsBefore:]...)
			sink.mu.Unlock()

			if len(pairCommits) < 3 {
				t.Fatalf("expected >= 3 bounded chunks for ~1.2 MiB unpaired batch, got %d", len(pairCommits))
			}

			var prevMsgCount uint64 = 1
			for ci, deliv := range pairCommits {
				isFinal := ci+1 == len(pairCommits)
				if deliv.batch.Length > BoundedSettlementChunkBytes {
					t.Fatalf("chunk %d physical JSONL length %d exceeds 512 KiB budget %d",
						ci, deliv.batch.Length, BoundedSettlementChunkBytes)
				}
				hasMsg := false
				hasConv := false
				hasPoint := false
				var maxMsgIdx uint64
				var convMsgCount uint64
				for _, ch := range deliv.batch.Changes {
					if cid, idx, ok := records.ParseMessageKey(ch.ID); ok && cid == "main" {
						if !hasMsg || idx > maxMsgIdx {
							maxMsgIdx = idx
						}
						hasMsg = true
					}
					if ch.ID == records.ConversationKey("main") {
						hasConv = true
						if obj, ok := ch.Value.(map[string]any); ok {
							convMsgCount, _ = util.ParseSafeNonNegInt(obj["messageCount"])
						}
					}
					if strings.HasPrefix(ch.ID, records.PointPrefix) {
						hasPoint = true
					}
				}
				if hasMsg {
					if !hasConv {
						t.Fatalf("chunk %d wrote tool receipts without paired conversation:<cid>.messageCount update", ci)
					}
					if convMsgCount != maxMsgIdx+1 || convMsgCount <= prevMsgCount {
						t.Fatalf("chunk %d messageCount=%d did not monotonically match maxMsgIdx+1=%d (prev=%d)",
							ci, convMsgCount, maxMsgIdx+1, prevMsgCount)
					}
					prevMsgCount = convMsgCount
				}
				if !isFinal && hasPoint {
					t.Fatalf("non-final chunk %d MUST NOT emit safe point", ci)
				}
				if isFinal && emitSafePoint && !hasPoint {
					t.Fatalf("final chunk %d expected safe point when EmitSafePoint=true", ci)
				}
				if !emitSafePoint && hasPoint {
					t.Fatalf("chunk %d must not emit safe point when EmitSafePoint=false", ci)
				}
			}

			if len(st.Journal.UnpairedAssistantMsgIndices("main")) != 0 {
				t.Fatal("expected 0 unpaired assistant messages after chunked pairing")
			}
			liveConv := st.GetConversation("main")
			if cnt, _ := util.ParseSafeNonNegInt(liveConv["messageCount"]); cnt != 1+numCalls {
				t.Fatalf("expected final messageCount=%d, got %d", 1+numCalls, cnt)
			}
			if withDeliveredCalls {
				for i := 0; i < numCalls; i += 2 {
					raw, err := st.Journal.GetRecord(records.CallKey(fmt.Sprintf("cref-big-%02d", i)))
					if err != nil {
						return err
					}
					sched, _ := raw.(map[string]any)["schedule"].(map[string]any)
					if sched["delivered"] != true {
						t.Fatalf("call %d expected schedule.delivered == true, got %+v", i, sched)
					}
				}
			}
			if !core.IsPointReadyWithOverlayLocked(st, nil) {
				t.Fatal("expected session pointReady == true after chunked pairing")
			}
			return nil
		})
		if err != nil {
			t.Fatalf("WithState: %v", err)
		}
	}

	t.Run("LargeReceiptsWithDeliveredCallUpdatesAndSafePoint", func(t *testing.T) {
		runCase(t, true, true)
	})
	t.Run("LargeReceiptsWithoutDeliveredCallUpdates", func(t *testing.T) {
		runCase(t, false, false)
	})
}

func TestCommitBoundedReparentLeafSingleBatchAndLargeBatch0Split(t *testing.T) {
	ctx := t.Context()

	t.Run("LeafOver512KiBCommitsSingleBatchWithoutBarrier", func(t *testing.T) {
		snap := defaultTestSurface(t)
		core, _, _ := seedSessionCore(t, snap, surface.DefaultBindingFallbackPolicy(), "p/m1")
		bigInstr := strings.Repeat("L", 650*1024)
		err := core.WithState(ctx, func(st *SessionState) error {
			leaf := map[string]any{
				"conversationId":  "leaf1",
				"parentId":        "p2",
				"depth":           uint64(2),
				"remainingDepth":  uint64(1),
				"maxDepthCeiling": uint64(3),
				"profileKey":      "root",
				"retention":       "persistent",
				"lifecycle":       "idle",
				"activeBinding": map[string]any{
					"model":        "p/m1",
					"instructions": bigInstr,
				},
				"stagedEvents": []any{},
				"messageCount": uint64(0),
				"createdAt":    util.NowISO(),
				"updatedAt":    util.NowISO(),
			}
			batches, err := core.CommitBoundedReparentLocked(
				st, "leaf1", "p2", 2, 1, 3, util.NowISO(),
				storage.Change{ID: records.ConversationKey("leaf1"), Value: leaf},
				nil,
			)
			if err != nil {
				return err
			}
			if len(batches) != 1 {
				t.Fatalf("leaf reparent committed %d batches, want 1", len(batches))
			}
			for _, ch := range batches[0].Changes {
				if strings.HasPrefix(ch.ID, records.SubtreeReparentPrefix) {
					t.Fatalf("leaf reparent MUST NOT write subtree-reparent barrier, found %q", ch.ID)
				}
			}
			return nil
		})
		if err != nil {
			t.Fatalf("leaf reparent failed: %v", err)
		}
	})

	t.Run("LargeNonLeafSplitsBatch0IntentAndHandles700KiBDescendant", func(t *testing.T) {
		snap := defaultTestSurface(t)
		core, _, _ := seedSessionCore(t, snap, surface.DefaultBindingFallbackPolicy(), "p/m1")
		// Construct rootChange slightly above singleRowSafeLimit - intentBytes so [intent, rootChange]
		// exceeds singleRowSafeLimit (1044480) while rootChange alone stays safely < storage.MaxRecordBytes (1048576).
		// Timeline overhead for one batch is ~600 B, so ~1,044,500 B rootChange triggers Batch 0 split cleanly!
		hugeRootInstr := strings.Repeat("R", 1_044_200)
		bigDescInstr := strings.Repeat("D", 700*1024)
		stamp := util.NowISO()

		err := core.WithState(ctx, func(st *SessionState) error {
			rootCh := storage.Change{
				ID: records.ConversationKey("parentA"),
				Value: map[string]any{
					"conversationId":  "parentA",
					"parentId":        "p2",
					"depth":           uint64(2),
					"remainingDepth":  uint64(2),
					"maxDepthCeiling": uint64(4),
					"profileKey":      "root",
					"retention":       "persistent",
					"lifecycle":       "idle",
					"activeBinding": map[string]any{
						"model":        "p/m1",
						"instructions": hugeRootInstr,
					},
					"stagedEvents": []any{},
					"messageCount": uint64(0),
					"createdAt":    stamp,
					"updatedAt":    stamp,
				},
			}
			desc1 := storage.Change{
				ID: records.ConversationKey("descBig"),
				Value: map[string]any{
					"conversationId":  "descBig",
					"parentId":        "parentA",
					"depth":           uint64(3),
					"remainingDepth":  uint64(1),
					"maxDepthCeiling": uint64(4),
					"profileKey":      "root",
					"retention":       "persistent",
					"lifecycle":       "idle",
					"activeBinding": map[string]any{
						"model":        "p/m1",
						"instructions": bigDescInstr,
					},
					"stagedEvents": []any{},
					"messageCount": uint64(0),
					"createdAt":    stamp,
					"updatedAt":    stamp,
				},
			}
			desc2 := storage.Change{
				ID: records.ConversationKey("descSmall"),
				Value: map[string]any{
					"conversationId":  "descSmall",
					"parentId":        "parentA",
					"depth":           uint64(3),
					"remainingDepth":  uint64(1),
					"maxDepthCeiling": uint64(4),
					"profileKey":      "root",
					"retention":       "persistent",
					"lifecycle":       "idle",
					"activeBinding":   map[string]any{"model": "p/m1"},
					"stagedEvents":    []any{},
					"messageCount":    uint64(0),
					"createdAt":       stamp,
					"updatedAt":       stamp,
				},
			}

			batches, err := core.CommitBoundedReparentLocked(
				st, "parentA", "p2", 2, 2, 4, stamp,
				rootCh, []storage.Change{desc1, desc2},
			)
			if err != nil {
				return err
			}
			// Expect: Batch 0 [intent], Batch 1 [rootChange], Batch 2 [descBig], Batch 3 [descSmall, tombstone].
			if len(batches) < 4 {
				t.Fatalf("expected >= 4 split batches (Batch 0 intent, Batch 1 root, Batch 2 big desc, Batch 3 small+tombstone), got %d", len(batches))
			}

			// Verify Batch 0 contains ONLY intent (with persisted maxDepthCeiling=4) and NOT rootChange.
			var sawIntent, sawRootInB0 bool
			for _, ch := range batches[0].Changes {
				if ch.ID == records.SubtreeReparentKey("parentA") {
					sawIntent = true
					m, _ := normalizeOverlayValue(ch.Value).(map[string]any)
					if ceil, ok := util.ParseSafeNonNegInt(m["maxDepthCeiling"]); !ok || ceil != 4 {
						t.Fatalf("expected intent maxDepthCeiling=4, got %#v", m)
					}
				}
				if ch.ID == records.ConversationKey("parentA") {
					sawRootInB0 = true
				}
			}
			if !sawIntent || sawRootInB0 {
				t.Fatalf("Batch 0 split mismatch: sawIntent=%v sawRootInB0=%v", sawIntent, sawRootInB0)
			}
			// Verify barrier is tombstoned in working set after final batch.
			if records.HasActiveSubtreeReparent(st.Journal.WorkingSet()) {
				t.Fatal("expected active subtree-reparent barrier to be tombstoned after completion")
			}
			return nil
		})
		if err != nil {
			t.Fatalf("large non-leaf reparent failed: %v", err)
		}
	})
}
