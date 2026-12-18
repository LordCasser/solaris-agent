package collaboration

import (
	"sync"
	"testing"

	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/host"
	"github.com/LordCasser/solaris-agent/go/v2/internal/storage"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

func TestWaitGraphObserveAndDelegationUnionCycleDetection(t *testing.T) {
	wg := NewDependencyWaitGraph()

	// Self-cycle rejected immediately.
	_, err := wg.AcquireObserve("A", []string{"A"})
	assertServiceErrorCode(t, err, "deadlock-detected", 409)

	// Delegation edge A -> B.
	if err := wg.TryInsertDelegationEdge("A", "B", "d1"); err != nil {
		t.Fatalf("insert A->B: %v", err)
	}
	if !wg.HasDelegationEdge("d1") || wg.ActiveDelegationCount() != 1 {
		t.Fatalf("expected active delegation d1")
	}

	// B observe(wait=true) A forms cycle on explicit ∪ activeDelegation -> 409 deadlock-detected!
	_, err = wg.AcquireObserve("B", []string{"A"})
	assertServiceErrorCode(t, err, "deadlock-detected", 409)

	// Transitive 3-hop cycle: A --deleg--> B --explicit--> C, then C --deleg--> A rejected!
	leaseBC, err := wg.AcquireObserve("B", []string{"C"})
	if err != nil {
		t.Fatalf("AcquireObserve B->C: %v", err)
	}
	defer leaseBC.Release()

	err = wg.TryInsertDelegationEdge("C", "A", "d2")
	assertServiceErrorCode(t, err, "deadlock-detected", 409)

	// Releasing B->C allows C->A!
	leaseBC.Release()
	if err := wg.TryInsertDelegationEdge("C", "A", "d2"); err != nil {
		t.Fatalf("expected C->A after releasing B->C, got %v", err)
	}
	wg.RemoveDelegationEdge("d1")
	wg.RemoveDelegationEdge("d2")
	if wg.ActiveDelegationCount() != 0 {
		t.Fatalf("expected 0 delegations after removal, got %d", wg.ActiveDelegationCount())
	}
}

func TestWaitGraphAskIgnoresDelegationEdgesButRejectsExplicitCycles(t *testing.T) {
	wg := NewDependencyWaitGraph()

	// Parent A delegates to Child B (`activeDelegation`: A -> B).
	if err := wg.TryInsertDelegationEdge("A", "B", "del-ab"); err != nil {
		t.Fatalf("TryInsertDelegationEdge: %v", err)
	}

	// Child B read-only `conversation_ask` Parent A MUST succeed (explicit-only check)!
	askLease, err := wg.AcquireAsk("B", "A")
	if err != nil {
		t.Fatalf("expected child->delegator AcquireAsk to succeed, got %v", err)
	}
	if !wg.HasExplicitEdge("B", "A") {
		t.Fatalf("expected explicit edge B->A while ask lease held")
	}

	// While B is actively asking A (explicit B -> A), A asking B MUST fail with 409 deadlock-detected!
	_, err = wg.AcquireAsk("A", "B")
	assertServiceErrorCode(t, err, "deadlock-detected", 409)

	// And A observing B while explicit B -> A exists also fails with 409 deadlock-detected!
	_, err = wg.AcquireObserve("A", []string{"B"})
	assertServiceErrorCode(t, err, "deadlock-detected", 409)

	askLease.Release()
	if wg.HasExplicitEdge("B", "A") {
		t.Fatalf("expected explicit edge B->A cleared after Release")
	}
}

func TestWaitLeaseConcurrentIdempotentReleaseAndNotifyOutsideLock(t *testing.T) {
	wg := NewDependencyWaitGraph()

	// Verify notify hook executes OUTSIDE wg.mu (calling back into wg inside hook must not deadlock).
	hookCalled := 0
	wg.SetNotifyHook(func() {
		_ = wg.IsInDelegationGateWait("main")
		hookCalled++
	})

	ch := wg.WaitChan()
	if !wg.EnterDelegationGateWait("main") {
		t.Fatalf("expected EnterDelegationGateWait to return true on first entry")
	}
	if wg.EnterDelegationGateWait("main") {
		t.Fatalf("expected second EnterDelegationGateWait to be no-op false")
	}
	select {
	case <-ch:
	default:
		t.Fatalf("expected WaitChan closed after EnterDelegationGateWait")
	}
	if !wg.IsInDelegationGateWait("main") || hookCalled != 1 {
		t.Fatalf("gate wait state or notify hook mismatch (hookCalled=%d)", hookCalled)
	}
	if !wg.LeaveDelegationGateWait("main") || hookCalled != 2 {
		t.Fatalf("LeaveDelegationGateWait mismatch (hookCalled=%d)", hookCalled)
	}

	// Concurrent Release() idempotency under -race with two overlapping leases on same edge.
	l1, err := wg.AcquireObserve("P", []string{"C1", "C2"})
	if err != nil {
		t.Fatalf("l1: %v", err)
	}
	l2, err := wg.AcquireObserve("P", []string{"C1"})
	if err != nil {
		t.Fatalf("l2: %v", err)
	}

	var waitGrp sync.WaitGroup
	for range 8 {
		waitGrp.Add(1)
		go func() {
			defer waitGrp.Done()
			l1.Release()
		}()
	}
	waitGrp.Wait()

	// P->C1 must still have refcount 1 from l2, P->C2 must be gone.
	if !wg.HasExplicitEdge("P", "C1") || wg.HasExplicitEdge("P", "C2") {
		t.Fatalf("unexpected refcount after releasing l1")
	}
	l2.Release()
	if wg.HasExplicitEdge("P", "C1") {
		t.Fatalf("expected P->C1 removed after releasing l2")
	}
}

func TestWaitGraphSyncDelegationEdgesFromState(t *testing.T) {
	env := newCollabTestEnv(t, collabEnvOpts{})
	env.setMainActive("t-main-1")
	env.seedConversation("c1", "main", "worker", "persistent", records.LifecycleActive, "t-c1")
	env.seedConversation("c2", "main", "worker", "persistent", records.LifecycleIdle, "")

	stamp := util.NowISO()
	c1Turn := "t-c1"
	err := env.core.WithState(t.Context(), func(st *host.SessionState) error {
		_, err := env.core.CommitWithTimelineLocked(st, []storage.Change{
			// Open delegation owned by live main turn -> MUST be mirrored.
			{
				ID: records.DelegationKey("del-live"),
				Value: records.DelegationRecord{
					DelegationRef:           "del-live",
					Kind:                    records.DelegationKindDelegate,
					DelegatorConversationID: "main",
					DelegatorTurnID:         "t-main-1",
					TargetConversationID:    "c1",
					TargetTurnID:            &c1Turn,
					Status:                  records.DelegationStatusRunning,
					CreatedAt:               stamp,
				},
			},
			// Open delegation owned by stale main turn -> MUST NOT be mirrored (QNX isolation).
			{
				ID: records.DelegationKey("del-stale"),
				Value: records.DelegationRecord{
					DelegationRef:           "del-stale",
					Kind:                    records.DelegationKindDelegate,
					DelegatorConversationID: "main",
					DelegatorTurnID:         "t-main-old",
					TargetConversationID:    "c2",
					Status:                  records.DelegationStatusQueued,
					CreatedAt:               stamp,
				},
			},
			// Already settled delegation -> MUST NOT be mirrored.
			{
				ID: records.DelegationKey("del-done"),
				Value: records.DelegationRecord{
					DelegationRef:           "del-done",
					Kind:                    records.DelegationKindDelegate,
					DelegatorConversationID: "main",
					DelegatorTurnID:         "t-main-1",
					TargetConversationID:    "c2",
					Status:                  records.DelegationStatusCompleted,
					CreatedAt:               stamp,
				},
			},
		}, host.CommitOptions{})
		if err != nil {
			return err
		}
		env.wg.SyncDelegationEdgesFromState(st)
		return nil
	})
	if err != nil {
		t.Fatalf("commit/sync: %v", err)
	}

	if !env.wg.HasDelegationEdge("del-live") {
		t.Fatalf("expected del-live mirrored")
	}
	if env.wg.HasDelegationEdge("del-stale") || env.wg.HasDelegationEdge("del-done") {
		t.Fatalf("unexpected stale or settled delegation mirrored")
	}
	if env.wg.ActiveDelegationCount() != 1 {
		t.Fatalf("ActiveDelegationCount = %d, want 1", env.wg.ActiveDelegationCount())
	}
}
