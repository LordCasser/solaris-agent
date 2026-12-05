package scheduler

import (
	"context"
	stderrors "errors"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/LordCasser/solaris-agent/go/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/internal/errors"
)

func boolPtr(v bool) *bool    { return &v }
func u64Ptr(v uint64) *uint64 { return &v }
func intPtr(v int) *int       { return &v }

func TestToolSchedulerFiveLaneConcurrency(t *testing.T) {
	ctx := t.Context()

	t.Run("LaneRead overlaps up to limit", func(t *testing.T) {
		sched := NewToolScheduler(3)
		defer func() { _ = sched.Stop(ctx) }()

		var active atomic.Int32
		var peak atomic.Int32
		bothStarted := make(chan struct{})
		release := make(chan struct{})

		makeRead := func(ref string) ScheduledCall {
			return ScheduledCall{
				CallRef: ref,
				Lane:    LaneRead,
				Start: func(c context.Context) {
					cur := active.Add(1)
					for {
						old := peak.Load()
						if cur <= old || peak.CompareAndSwap(old, cur) {
							break
						}
					}
					if cur == 3 {
						close(bothStarted)
					}
					select {
					case <-release:
					case <-c.Done():
					}
					active.Add(-1)
				},
			}
		}

		if err := sched.Admit([]ScheduledCall{
			makeRead("r1"),
			makeRead("r2"),
			makeRead("r3"),
			makeRead("r4"),
		}); err != nil {
			t.Fatalf("Admit: %v", err)
		}

		select {
		case <-bothStarted:
		case <-time.After(2 * time.Second):
			t.Fatalf("expected 3 reads to overlap concurrently, peak=%d", peak.Load())
		}

		if got := sched.QueuedCount(); got != 1 {
			t.Fatalf("expected 1 queued read while 3 running, got %d", got)
		}
		if got := peak.Load(); got != 3 {
			t.Fatalf("expected peak concurrency 3, got %d", got)
		}

		close(release)
		if err := sched.Drain(ctx); err != nil {
			t.Fatalf("Drain: %v", err)
		}
		if got := peak.Load(); got > 3 {
			t.Fatalf("peak concurrency exceeded cap 3: %d", got)
		}
	})

	t.Run("LaneWrite serializes same ResourceKey and overlaps distinct keys", func(t *testing.T) {
		sched := NewToolScheduler(4)
		defer func() { _ = sched.Stop(ctx) }()

		var mu sync.Mutex
		var orderA []string
		var activeA atomic.Int32
		var maxActiveA atomic.Int32
		a1Started := make(chan struct{})
		b1Started := make(chan struct{})
		releaseA1 := make(chan struct{})
		releaseB1 := make(chan struct{})

		err := sched.Admit([]ScheduledCall{
			{
				CallRef:     "w-a1",
				Lane:        LaneWrite,
				ResourceKey: "repo-a",
				Start: func(c context.Context) {
					cur := activeA.Add(1)
					for {
						old := maxActiveA.Load()
						if cur <= old || maxActiveA.CompareAndSwap(old, cur) {
							break
						}
					}
					mu.Lock()
					orderA = append(orderA, "a1-start")
					mu.Unlock()
					close(a1Started)
					select {
					case <-releaseA1:
					case <-c.Done():
					}
					mu.Lock()
					orderA = append(orderA, "a1-end")
					mu.Unlock()
					activeA.Add(-1)
				},
			},
			{
				CallRef:     "w-a2",
				Lane:        LaneWrite,
				ResourceKey: "repo-a",
				Start: func(c context.Context) {
					cur := activeA.Add(1)
					for {
						old := maxActiveA.Load()
						if cur <= old || maxActiveA.CompareAndSwap(old, cur) {
							break
						}
					}
					mu.Lock()
					orderA = append(orderA, "a2-start")
					mu.Unlock()
					activeA.Add(-1)
				},
			},
			{
				CallRef:     "w-b1",
				Lane:        LaneWrite,
				ResourceKey: "repo-b",
				Start: func(c context.Context) {
					close(b1Started)
					select {
					case <-releaseB1:
					case <-c.Done():
					}
				},
			},
		})
		if err != nil {
			t.Fatalf("Admit: %v", err)
		}

		// Both w-a1 and w-b1 must start concurrently (distinct ResourceKeys).
		select {
		case <-a1Started:
		case <-time.After(2 * time.Second):
			t.Fatal("w-a1 did not start")
		}
		select {
		case <-b1Started:
		case <-time.After(2 * time.Second):
			t.Fatal("w-b1 did not overlap with w-a1 on distinct ResourceKey")
		}

		// w-a2 must remain queued while w-a1 holds "repo-a".
		snap, ok := sched.StateOf("w-a2")
		if !ok || snap.State != CallStateQueued {
			t.Fatalf("expected w-a2 queued while w-a1 runs, got %+v", snap)
		}

		close(releaseA1)
		close(releaseB1)
		if err := sched.Drain(ctx); err != nil {
			t.Fatalf("Drain: %v", err)
		}

		if maxActiveA.Load() != 1 {
			t.Fatalf("same-key writes overlapped! maxActiveA=%d", maxActiveA.Load())
		}
		wantOrder := []string{"a1-start", "a1-end", "a2-start"}
		if !slices.Equal(orderA, wantOrder) {
			t.Fatalf("write order = %v, want %v", orderA, wantOrder)
		}
	})

	t.Run("LaneExclusive drains before and holds after while LaneBuiltin runs zero-slot", func(t *testing.T) {
		sched := NewToolScheduler(2)
		defer func() { _ = sched.Stop(ctx) }()

		var mu sync.Mutex
		var timeline []string
		record := func(ev string) {
			mu.Lock()
			timeline = append(timeline, ev)
			mu.Unlock()
		}

		r1Started := make(chan struct{})
		releaseR1 := make(chan struct{})
		exStarted := make(chan struct{})
		releaseEx := make(chan struct{})
		builtinDone := make(chan struct{})

		err := sched.Admit([]ScheduledCall{
			{
				CallRef: "r1",
				Lane:    LaneRead,
				Start: func(c context.Context) {
					record("r1-start")
					close(r1Started)
					select {
					case <-releaseR1:
					case <-c.Done():
					}
					record("r1-end")
				},
			},
			{
				CallRef: "ex1",
				Lane:    LaneExclusive,
				Start: func(c context.Context) {
					record("ex1-start")
					close(exStarted)
					select {
					case <-releaseEx:
					case <-c.Done():
					}
					record("ex1-end")
				},
			},
			{
				CallRef: "r2",
				Lane:    LaneRead,
				Start: func(c context.Context) {
					record("r2-start")
					record("r2-end")
				},
			},
			{
				CallRef: "unclass1",
				Lane:    LaneUnclassified,
				Start: func(c context.Context) {
					record("unclass1-start")
					record("unclass1-end")
				},
			},
		})
		if err != nil {
			t.Fatalf("Admit: %v", err)
		}

		<-r1Started
		// ex1, r2, unclass1 must all be queued while r1 runs.
		for _, ref := range []string{"ex1", "r2", "unclass1"} {
			if st, _ := sched.StateOf(ref); st.State != CallStateQueued {
				t.Fatalf("expected %s queued while r1 runs, got %s", ref, st.State)
			}
		}

		// Release r1 -> ex1 starts exclusively (r2 must NOT leapfrog!).
		close(releaseR1)
		select {
		case <-exStarted:
		case <-time.After(2 * time.Second):
			t.Fatal("ex1 did not start after r1 finished")
		}
		if st, _ := sched.StateOf("r2"); st.State != CallStateQueued {
			t.Fatalf("expected r2 held behind running ex1, got %s", st.State)
		}

		// Admit zero-slot LaneBuiltin WHILE LaneExclusive is running -> must execute immediately!
		if err := sched.Admit([]ScheduledCall{
			{
				CallRef: "builtin1",
				Lane:    LaneBuiltin,
				Start: func(c context.Context) {
					close(builtinDone)
				},
			},
		}); err != nil {
			t.Fatalf("Admit builtin: %v", err)
		}
		select {
		case <-builtinDone:
		case <-time.After(2 * time.Second):
			t.Fatal("LaneBuiltin zero-slot call was blocked by running LaneExclusive")
		}

		close(releaseEx)
		if err := sched.Drain(ctx); err != nil {
			t.Fatalf("Drain: %v", err)
		}

		want := []string{
			"r1-start", "r1-end",
			"ex1-start", "ex1-end",
			"r2-start", "r2-end",
			"unclass1-start", "unclass1-end",
		}
		if !slices.Equal(timeline, want) {
			t.Fatalf("exclusive drain timeline = %v, want %v", timeline, want)
		}
	})

	t.Run("ClassifyToolLane and ResolveMaxConcurrentTools", func(t *testing.T) {
		if got := ResolveMaxConcurrentTools(nil); got != 1 {
			t.Fatalf("nil ToolSchedulingOptions => %d, want 1", got)
		}
		opts := &definitions.ToolSchedulingOptions{
			MaxConcurrentTools: u64Ptr(6),
			SerialTools:        []string{"write_db"},
		}
		if got := ResolveMaxConcurrentTools(opts); got != 6 {
			t.Fatalf("ResolveMaxConcurrentTools = %d, want 6", got)
		}
		if got := ClassifyToolLane(nil, opts, false); got != LaneUnclassified {
			t.Fatalf("nil def => %s, want unclassified", got)
		}
		if got := ClassifyToolLane(&definitions.ToolDefinition{Name: "task_board", System: "task-board"}, opts, false); got != LaneBuiltin {
			t.Fatalf("task_board => %s, want builtin", got)
		}
		if got := ClassifyToolLane(&definitions.ToolDefinition{Name: "ask_user", System: "ask-user"}, opts, false); got != LaneSuspend {
			t.Fatalf("ask_user => %s, want suspend", got)
		}
		if got := ClassifyToolLane(&definitions.ToolDefinition{Name: "background_task", System: "background-task"}, opts, true); got != LaneSuspend {
			t.Fatalf("background_task wait => %s, want suspend", got)
		}
		if got := ClassifyToolLane(&definitions.ToolDefinition{Name: "background_task", System: "background-task"}, opts, false); got != LaneBuiltin {
			t.Fatalf("background_task status => %s, want builtin", got)
		}
		if got := ClassifyToolLane(&definitions.ToolDefinition{Name: "read_artifact", System: "read-artifact"}, opts, false); got != LaneExclusive {
			t.Fatalf("read_artifact => %s, want exclusive", got)
		}
		if got := ClassifyToolLane(&definitions.ToolDefinition{Name: "submit_turn_output", System: "submit-output"}, opts, false); got != LaneExclusive {
			t.Fatalf("submit_turn_output => %s, want exclusive", got)
		}
		if got := ClassifyToolLane(&definitions.ToolDefinition{Name: "recall_context", System: "recall"}, opts, false); got != LaneExclusive {
			t.Fatalf("recall_context => %s, want exclusive", got)
		}
		if got := ClassifyToolLane(&definitions.ToolDefinition{Name: "write_db"}, opts, false); got != LaneExclusive {
			t.Fatalf("serial domain tool => %s, want exclusive", got)
		}
		if got := ClassifyToolLane(&definitions.ToolDefinition{Name: "fetch_doc"}, opts, false); got != LaneRead {
			t.Fatalf("normal domain tool => %s, want read", got)
		}
	})
}

func TestToolSchedulerCancelAllLiveMax2With4SlowCalls(t *testing.T) {
	ctx := t.Context()
	sched := NewToolScheduler(2)
	defer func() { _ = sched.Stop(ctx) }()

	// Simulated caller commit lock: OnNotExecuted acquires it to prove CancelAllLive
	// never deadlocks with caller locks or reentrant scheduler queries.
	var callerCommitMu sync.Mutex
	var runningStarted atomic.Int32
	twoRunning := make(chan struct{})
	var abortedRunning atomic.Int32
	var queuedExecuted atomic.Int32
	var notExecMu sync.Mutex
	notExecRefs := make(map[string]error)

	makeSlow := func(ref string, isExpectedQueued bool) ScheduledCall {
		return ScheduledCall{
			CallRef: ref,
			Lane:    LaneRead,
			Start: func(c context.Context) {
				if isExpectedQueued {
					queuedExecuted.Add(1)
					return
				}
				if runningStarted.Add(1) == 2 {
					close(twoRunning)
				}
				<-c.Done()
				abortedRunning.Add(1)
			},
			OnNotExecuted: func(cr string, err error) {
				// Re-enter scheduler AND acquire caller commit lock to verify zero deadlock.
				callerCommitMu.Lock()
				_ = sched.Snapshot()
				callerCommitMu.Unlock()

				notExecMu.Lock()
				notExecRefs[cr] = err
				notExecMu.Unlock()
			},
		}
	}

	if err := sched.Admit([]ScheduledCall{
		makeSlow("c1", false),
		makeSlow("c2", false),
		makeSlow("c3", true),
		makeSlow("c4", true),
	}); err != nil {
		t.Fatalf("Admit: %v", err)
	}

	select {
	case <-twoRunning:
	case <-time.After(2 * time.Second):
		t.Fatal("first 2 slow calls did not start")
	}

	if got := sched.QueuedCount(); got != 2 {
		t.Fatalf("expected 2 queued calls, got %d", got)
	}

	// Track an approval monitor hook as well to ensure CancelAllLive aborts it too.
	var monitorAborted atomic.Bool
	sched.TrackApprovalMonitor("hitl-call", func() {
		monitorAborted.Store(true)
	})

	// CancelAllLive MUST run outside callerCommitMu (never deadlock!).
	sched.CancelAllLive("user-interrupt")

	if err := sched.Drain(ctx); err != nil {
		t.Fatalf("Drain after CancelAllLive: %v", err)
	}

	if got := abortedRunning.Load(); got != 2 {
		t.Fatalf("expected 2 running calls aborted, got %d", got)
	}
	if got := queuedExecuted.Load(); got != 0 {
		t.Fatalf("queued calls MUST NOT execute, got %d executions", got)
	}
	if !monitorAborted.Load() {
		t.Fatal("expected tracked approval monitor hook to be aborted on CancelAllLive")
	}

	notExecMu.Lock()
	defer notExecMu.Unlock()
	for _, ref := range []string{"c3", "c4"} {
		err, ok := notExecRefs[ref]
		if !ok {
			t.Fatalf("expected OnNotExecuted callback for queued call %s", ref)
		}
		if !errors.IsCode(err, "cancelled") {
			t.Fatalf("expected cancelled error for %s, got %v", ref, err)
		}
		snap, exists := sched.StateOf(ref)
		if !exists || snap.State != CallStateNotExecuted {
			t.Fatalf("expected state not-executed for %s, got %+v", ref, snap)
		}
	}

	// Scheduler remains open after CancelAllLive and can run a subsequent batch.
	nextRan := make(chan struct{})
	if err := sched.Admit([]ScheduledCall{
		{
			CallRef: "c5-after-cancel",
			Lane:    LaneRead,
			Start: func(c context.Context) {
				close(nextRan)
			},
		},
	}); err != nil {
		t.Fatalf("Admit after CancelAllLive: %v", err)
	}
	select {
	case <-nextRan:
	case <-time.After(2 * time.Second):
		t.Fatal("scheduler did not remain usable after CancelAllLive")
	}
}

func TestToolSchedulerRecheckAndApprovalAndPanicSafety(t *testing.T) {
	ctx := t.Context()

	t.Run("3-point RecheckFn blocks disabled queued call and changed approved call without executing host Start", func(t *testing.T) {
		sched := NewToolScheduler(1)
		defer func() { _ = sched.Stop(ctx) }()

		var disabledHostRan atomic.Bool
		var changedHostRan atomic.Bool
		var disabledErr, changedErr error
		var mu sync.Mutex

		c1Started := make(chan struct{})
		releaseC1 := make(chan struct{})
		approvalSuspended := make(chan struct{})

		err := sched.Admit([]ScheduledCall{
			{
				CallRef: "c1-hitl",
				Lane:    LaneRead,
				Start: func(c context.Context) {
					close(c1Started)
					<-releaseC1
					// Suspend for approval, freeing the single pool slot for c2!
					if !sched.SuspendForApproval("c1-hitl") {
						return
					}
					close(approvalSuspended)
				},
			},
			{
				CallRef: "c2-disabled",
				Lane:    LaneRead,
				Recheck: func(callRef string) error {
					return errors.NewService("tool-disabled", 409, "tool disabled before dispatch", nil)
				},
				Start: func(c context.Context) {
					disabledHostRan.Store(true)
				},
				OnNotExecuted: func(callRef string, err error) {
					mu.Lock()
					disabledErr = err
					mu.Unlock()
				},
			},
		})
		if err != nil {
			t.Fatalf("Admit: %v", err)
		}

		<-c1Started
		close(releaseC1)
		<-approvalSuspended

		// Spawn an approval monitor for c1-hitl and verify it exits cleanly when approved.
		monStarted := make(chan struct{})
		monExited := make(chan struct{})
		if !sched.SpawnApprovalMonitor("c1-hitl", func(mctx context.Context) {
			close(monStarted)
			<-mctx.Done()
			close(monExited)
		}) {
			t.Fatal("SpawnApprovalMonitor returned false")
		}
		<-monStarted

		// Resume c1-hitl with a recheck that reports tool-changed!
		resumed := sched.ResumeApproved(
			"c1-hitl",
			func(c context.Context) { changedHostRan.Store(true) },
			func(callRef string) error {
				return errors.NewService("tool-changed", 409, "tool fingerprint changed", nil)
			},
			func(callRef string, err error) {
				mu.Lock()
				changedErr = err
				mu.Unlock()
			},
		)
		if !resumed {
			t.Fatal("expected ResumeApproved to return true")
		}
		select {
		case <-monExited:
		case <-time.After(2 * time.Second):
			t.Fatal("approval monitor goroutine was not cancelled on ResumeApproved")
		}

		// Wait for c2 and resumed c1 to settle, then stop (which also aborts monitor if still running).
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			if sched.ActiveCount() == 0 {
				break
			}
			time.Sleep(5 * time.Millisecond)
		}
		if err := sched.Stop(ctx); err != nil {
			t.Fatalf("Stop: %v", err)
		}

		if disabledHostRan.Load() {
			t.Fatal("c2-disabled host Start MUST NOT run after tool-disabled recheck")
		}
		if changedHostRan.Load() {
			t.Fatal("c1-hitl host Start MUST NOT run after tool-changed recheck")
		}

		mu.Lock()
		defer mu.Unlock()
		if !errors.IsCode(disabledErr, "tool-disabled") {
			t.Fatalf("expected tool-disabled error, got %v", disabledErr)
		}
		if !errors.IsCode(changedErr, "tool-changed") {
			t.Fatalf("expected tool-changed error, got %v", changedErr)
		}
		if st, _ := sched.StateOf("c2-disabled"); st.State != CallStateNotExecuted {
			t.Fatalf("c2-disabled state = %s, want not-executed", st.State)
		}
		if st, _ := sched.StateOf("c1-hitl"); st.State != CallStateNotExecuted {
			t.Fatalf("c1-hitl state = %s, want not-executed", st.State)
		}
	})

	t.Run("Panic inside tool goroutine is recovered and frees slot for queued sibling", func(t *testing.T) {
		var caughtRef atomic.Value
		sched := NewToolScheduler(1, WithPanicHandler(func(callRef string, recovered any) {
			caughtRef.Store(callRef)
		}))
		defer func() { _ = sched.Stop(ctx) }()

		siblingRan := make(chan struct{})
		if err := sched.Admit([]ScheduledCall{
			{
				CallRef: "panicker",
				Lane:    LaneRead,
				Start: func(c context.Context) {
					panic("boom-in-tool")
				},
			},
			{
				CallRef: "after-panic",
				Lane:    LaneRead,
				Start: func(c context.Context) {
					close(siblingRan)
				},
			},
		}); err != nil {
			t.Fatalf("Admit: %v", err)
		}

		select {
		case <-siblingRan:
		case <-time.After(2 * time.Second):
			t.Fatal("queued sibling did not run after panicking tool")
		}
		if err := sched.Drain(ctx); err != nil {
			t.Fatalf("Drain: %v", err)
		}
		if got, _ := caughtRef.Load().(string); got != "panicker" {
			t.Fatalf("panic handler got %q, want panicker", got)
		}
	})
}

func TestSchedulingTurnWaitForRoundAndBoundaries(t *testing.T) {
	ctx := t.Context()

	t.Run("Pure config steer does NOT prematurely wake slow tool", func(t *testing.T) {
		st := NewSchedulingTurn("turn-1", 4, nil, WithCoalesceConfig(CoalesceConfig{
			QuietWindow: 40 * time.Millisecond,
			MaxWindow:   120 * time.Millisecond,
			ErrorWindow: 25 * time.Millisecond,
			MinWait:     5 * time.Millisecond,
		}))
		defer func() { _ = st.Close(ctx) }()

		st.MarkRunning("slow-1")

		// Simulate pure config steer notifications arriving while slow-1 is running:
		// HasInterruptiveBoundary = false, HasWakeableInbox = false.
		var pureConfigSteerCount atomic.Int32
		wakeCheck := func() BoundaryState {
			return BoundaryState{
				HasInterruptiveBoundary: false,
				HasWakeableInbox:        false,
			}
		}

		go func() {
			for range 3 {
				time.Sleep(15 * time.Millisecond)
				pureConfigSteerCount.Add(1)
				st.Notify()
			}
			time.Sleep(25 * time.Millisecond)
			st.RecordCompleted(CompletedCall{
				CallRef: "slow-1",
				Status:  "succeeded",
				Content: `{"ok":true}`,
			})
		}()

		reason, err := st.WaitForRound(ctx, []string{"slow-1"}, wakeCheck)
		if err != nil {
			t.Fatalf("WaitForRound: %v", err)
		}
		if reason != RoundWaitAllTerminal {
			t.Fatalf("expected RoundWaitAllTerminal (pure config steer must not preempt), got %s", reason)
		}
		if !st.IsCompleted("slow-1") {
			t.Fatal("slow-1 should have completed naturally")
		}
		if pureConfigSteerCount.Load() < 3 {
			t.Fatalf("expected pure config steer notifications during wait, got %d", pureConfigSteerCount.Load())
		}
	})

	t.Run("Interruptive boundary and wakeable inbox immediately wake WaitForRound", func(t *testing.T) {
		for _, tc := range []struct {
			name  string
			state BoundaryState
		}{
			{name: "interruptive boundary", state: BoundaryState{HasInterruptiveBoundary: true}},
			{name: "wakeable inbox", state: BoundaryState{HasWakeableInbox: true}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				st := NewSchedulingTurn("turn-2", 2, nil)
				defer func() { _ = st.Close(ctx) }()
				st.MarkRunning("slow-a")

				var triggered atomic.Bool
				go func() {
					time.Sleep(20 * time.Millisecond)
					triggered.Store(true)
					st.Notify()
				}()

				reason, err := st.WaitForRound(ctx, []string{"slow-a"}, func() BoundaryState {
					if triggered.Load() {
						return tc.state
					}
					return BoundaryState{}
				})
				if err != nil {
					t.Fatalf("WaitForRound: %v", err)
				}
				if reason != RoundWaitBoundary {
					t.Fatalf("reason = %s, want %s", reason, RoundWaitBoundary)
				}
			})
		}
	})

	t.Run("Coalesce quiet window, deferred results tracking, and CompletionGate failure preemption", func(t *testing.T) {
		st := NewSchedulingTurn("turn-3", 4, nil, WithCoalesceConfig(CoalesceConfig{
			QuietWindow: 30 * time.Millisecond,
			MaxWindow:   90 * time.Millisecond,
			ErrorWindow: 20 * time.Millisecond,
			MinWait:     5 * time.Millisecond,
		}))
		defer func() { _ = st.Close(ctx) }()

		st.MarkRunning("fast-1")
		st.MarkRunning("slow-2")

		// fast-1 completes quickly; slow-2 stays running past quiet window -> coalesces.
		go func() {
			time.Sleep(10 * time.Millisecond)
			st.RecordCompleted(CompletedCall{CallRef: "fast-1", Status: "succeeded", Content: "fast"})
		}()

		reason, err := st.WaitForRound(ctx, []string{"fast-1", "slow-2"}, nil)
		if err != nil {
			t.Fatalf("WaitForRound: %v", err)
		}
		if reason != RoundWaitCoalesced {
			t.Fatalf("reason = %s, want coalesced", reason)
		}

		// PairReceipts sends "running" ACK for slow-2.
		st.MarkAckSent("slow-2", "running")
		if ack, ok := st.AckStatus("slow-2"); !ok || ack != "running" {
			t.Fatalf("AckStatus(slow-2) = (%q, %v)", ack, ok)
		}

		// CompletionGate drains while slow-2 fails -> MUST immediately preempt without waiting for slow-3!
		st.MarkRunning("slow-3")
		st.MarkAckSent("slow-3", "running")
		go func() {
			time.Sleep(15 * time.Millisecond)
			st.RecordCompleted(CompletedCall{
				CallRef: "slow-2",
				Status:  "failed",
				Content: `{"error":"boom"}`,
				IsError: true,
			})
		}()

		gateReason, err := st.DrainForCompletionGate(ctx, GateDrainOptions{})
		if err != nil {
			t.Fatalf("DrainForCompletionGate: %v", err)
		}
		if gateReason != GateDrainFailurePreempted {
			t.Fatalf("gateReason = %s, want failure-preempted", gateReason)
		}

		deferred := st.PendingDeferredResults()
		if len(deferred) != 1 || deferred[0].CallRef != "slow-2" {
			t.Fatalf("PendingDeferredResults = %+v, want [slow-2]", deferred)
		}
		st.MarkDelivered("slow-2")
		if !st.IsDelivered("slow-2") || len(st.PendingDeferredResults()) != 0 {
			t.Fatal("MarkDelivered did not clear deferred result")
		}
	})

	t.Run("WaitForRound returns 408 turn-duration-exceeded when budget hits zero", func(t *testing.T) {
		st := NewSchedulingTurn("turn-budget", 2, nil)
		defer func() { _ = st.Close(ctx) }()
		st.MarkRunning("slow-1")

		zero := time.Duration(0)
		_, err := st.WaitForRoundWithOptions(ctx, RoundWaitOptions{
			BatchRefs:       []string{"slow-1"},
			RemainingBudget: func() *time.Duration { return &zero },
		})
		if !errors.IsCode(err, "turn-duration-exceeded") {
			t.Fatalf("expected turn-duration-exceeded, got %v", err)
		}
		if se, ok := errors.AsServiceError(err); !ok || se.Status != 408 {
			t.Fatalf("expected status 408, got %+v", se)
		}
	})
}

func TestBackgroundTaskManagerCapacityActionsStopRaceAndDrainAll(t *testing.T) {
	ctx := t.Context()

	t.Run("Capacity limit 429, builtin actions, detach policy 403, and HasActiveForConversation", func(t *testing.T) {
		mgr := NewBackgroundTaskManager(2)
		defer func() {
			if err := mgr.DrainAll(ctx); err != nil {
				t.Errorf("DrainAll: %v", err)
			}
		}()

		release1 := make(chan struct{})
		release2 := make(chan struct{})

		sb1, err := mgr.Start(BackgroundStartRequest{
			TaskID:              "bg-1",
			ConversationID:      "main",
			TurnID:              "t1",
			ToolName:            "long_build",
			AllowDetach:         true,
			ForegroundTimeoutMS: 20,
			MaxLifetimeMS:       5_000,
			Work: func(bgCtx BackgroundWorkContext) (any, error) {
				bgCtx.ReportProgress("compiling 50%")
				select {
				case <-release1:
					return map[string]any{"ok": true}, nil
				case <-bgCtx.Ctx.Done():
					return nil, bgCtx.Ctx.Err()
				}
			},
		})
		if err != nil {
			t.Fatalf("Start bg-1: %v", err)
		}
		if fg := sb1.WaitForeground(ctx); fg.Kind != ForegroundHandoff {
			t.Fatalf("bg-1 foreground = %+v, want handoff", fg)
		}
		// Unpublished task must return 404 on status!
		if _, err := mgr.HandleBuiltinAction(ctx, "main", "status", map[string]any{"taskId": "bg-1"}); !errors.IsCode(err, "background-task-not-found") {
			t.Fatalf("expected 404 before publish, got %v", err)
		}
		sb1.Publish()

		sb2, err := mgr.Start(BackgroundStartRequest{
			TaskID:              "bg-2",
			ConversationID:      "main",
			TurnID:              "t1",
			ToolName:            "no_detach_job",
			AllowDetach:         false,
			ForegroundTimeoutMS: 20,
			MaxLifetimeMS:       5_000,
			Work: func(bgCtx BackgroundWorkContext) (any, error) {
				select {
				case <-release2:
					return "done-2", nil
				case <-bgCtx.Ctx.Done():
					return nil, bgCtx.Ctx.Err()
				}
			},
		})
		if err != nil {
			t.Fatalf("Start bg-2: %v", err)
		}
		sb2.Publish()

		// 3rd concurrent task MUST fail with 429 background-capacity!
		_, capErr := mgr.Start(BackgroundStartRequest{
			TaskID:         "bg-3",
			ConversationID: "main",
			TurnID:         "t1",
			ToolName:       "overflow",
			Work:           func(bgCtx BackgroundWorkContext) (any, error) { return nil, nil },
		})
		if se, ok := errors.AsServiceError(capErr); !ok || se.Code != "background-capacity" || se.Status != 429 {
			t.Fatalf("expected 429 background-capacity, got %v", capErr)
		}

		// Detach on bg-2 (allowDetach=false) MUST fail with 403 background-detach-not-allowed!
		_, detErr := mgr.HandleBuiltinAction(ctx, "main", "detach", map[string]any{"taskId": "bg-2"})
		if se, ok := errors.AsServiceError(detErr); !ok || se.Code != "background-detach-not-allowed" || se.Status != 403 {
			t.Fatalf("expected 403 background-detach-not-allowed, got %v", detErr)
		}

		// Detach on bg-1 (allowDetach=true) succeeds and survives StopTurn!
		detView, err := mgr.HandleBuiltinAction(ctx, "main", "detach", map[string]any{"taskId": "bg-1"})
		if err != nil {
			t.Fatalf("detach bg-1: %v", err)
		}
		if detView["detached"] != true {
			t.Fatalf("expected detached=true, got %+v", detView)
		}

		// Cross-conversation isolation -> 404 background-task-not-found!
		if _, err := mgr.HandleBuiltinAction(ctx, "other-conv", "status", map[string]any{"taskId": "bg-1"}); !errors.IsCode(err, "background-task-not-found") {
			t.Fatalf("expected 404 for cross-conversation status, got %v", err)
		}

		// List returns 2 tasks for main.
		listRes, err := mgr.HandleBuiltinAction(ctx, "main", "list", nil)
		if err != nil {
			t.Fatalf("list: %v", err)
		}
		tasks, _ := listRes["tasks"].([]map[string]any)
		if len(tasks) != 2 {
			t.Fatalf("expected 2 listed tasks, got %d", len(tasks))
		}

		// StopTurn cancels non-detached bg-2, leaves detached bg-1 active!
		if err := mgr.StopTurn(ctx, "main", "t1"); err != nil {
			t.Fatalf("StopTurn: %v", err)
		}
		if !mgr.HasActiveForConversation("main") {
			t.Fatal("HasActiveForConversation MUST stay true while detached bg-1 runs")
		}

		// Wait on bg-1 times out cleanly without cancelling bg-1.
		waitOut, err := mgr.HandleBuiltinAction(ctx, "main", "wait", map[string]any{
			"taskIds":   []string{"bg-1"},
			"timeoutMs": 20,
		})
		if err != nil {
			t.Fatalf("wait timeout: %v", err)
		}
		if waitOut["status"] != "timed_out" {
			t.Fatalf("expected timed_out, got %+v", waitOut)
		}

		// Finish bg-1 -> wait returns settled with result!
		close(release1)
		waitSettled, err := mgr.HandleBuiltinAction(ctx, "main", "wait", map[string]any{
			"taskIds":   []string{"bg-1"},
			"timeoutMs": 1000,
		})
		if err != nil {
			t.Fatalf("wait settled: %v", err)
		}
		if waitSettled["status"] != "settled" {
			t.Fatalf("expected settled, got %+v", waitSettled)
		}
		if mgr.HasActiveForConversation("main") {
			t.Fatal("HasActiveForConversation should be false once all tasks finished")
		}

		// Invalid action & bad arguments -> 400 invalid-arguments.
		if _, err := mgr.HandleBuiltinAction(ctx, "main", "bogus", nil); !errors.IsCode(err, "invalid-arguments") {
			t.Fatalf("expected 400 invalid-arguments for bogus action, got %v", err)
		}
		if _, err := mgr.HandleBuiltinAction(ctx, "main", "status", map[string]any{}); !errors.IsCode(err, "invalid-arguments") {
			t.Fatalf("expected 400 invalid-arguments for missing taskId, got %v", err)
		}
		close(release2)
	})

	t.Run("Stop action cancels running task cleanly", func(t *testing.T) {
		mgr := NewBackgroundTaskManager(4)
		defer func() { _ = mgr.DrainAll(ctx) }()

		sb, err := mgr.Start(BackgroundStartRequest{
			TaskID:              "stoppable-1",
			ConversationID:      "c1",
			TurnID:              "t1",
			ToolName:            "svc",
			AllowDetach:         true,
			ForegroundTimeoutMS: 20,
			MaxLifetimeMS:       5_000,
			Work: func(bgCtx BackgroundWorkContext) (any, error) {
				<-bgCtx.Ctx.Done()
				return nil, bgCtx.Ctx.Err()
			},
		})
		if err != nil {
			t.Fatalf("Start: %v", err)
		}
		sb.Publish()

		view, err := mgr.HandleBuiltinAction(ctx, "c1", "stop", map[string]any{"taskId": "stoppable-1"})
		if err != nil {
			t.Fatalf("stop action: %v", err)
		}
		if view["status"] != string(BackgroundStatusCancelled) {
			t.Fatalf("expected cancelled status, got %+v", view)
		}
	})

	t.Run("StopConversations handles late-arriving registration race and cancel-safe DrainAll leaks zero goroutines", func(t *testing.T) {
		runtime.GC()
		time.Sleep(20 * time.Millisecond)
		baseGoroutines := runtime.NumGoroutine()

		mgr := NewBackgroundTaskManager(8)

		// 1. Force StopConversations to interleave right between Start's map insert and goroutine launch.
		enteredHook := make(chan struct{})
		proceedHook := make(chan struct{})
		var workInvoked atomic.Bool

		mgr.testBeforeSpawnHook = func(taskID string) {
			if taskID == "race-task" {
				close(enteredHook)
				<-proceedHook
			}
		}

		startDone := make(chan error, 1)
		go func() {
			_, err := mgr.Start(BackgroundStartRequest{
				TaskID:              "race-task",
				ConversationID:      "conv-race",
				TurnID:              "t1",
				ToolName:            "slow",
				AllowDetach:         true,
				ForegroundTimeoutMS: 50,
				MaxLifetimeMS:       5_000,
				Work: func(bgCtx BackgroundWorkContext) (any, error) {
					workInvoked.Store(true)
					<-bgCtx.Ctx.Done()
					return nil, bgCtx.Ctx.Err()
				},
			})
			startDone <- err
		}()

		<-enteredHook

		// Run StopConversations with a short cancelled context while Start is paused at the hook!
		stopCtx, stopCancel := context.WithCancel(ctx)
		stopDone := make(chan error, 1)
		go func() {
			stopDone <- mgr.StopConversations(stopCtx, []string{"conv-race"})
		}()

		// Give StopConversations time to synchronously remove & cancel race-task, then cancel its caller ctx!
		time.Sleep(20 * time.Millisecond)
		stopCancel()
		if err := <-stopDone; !stderrors.Is(err, context.Canceled) {
			t.Fatalf("expected StopConversations to return context.Canceled on early caller cancel, got %v", err)
		}

		// Now let Start proceed to launch its goroutine — it MUST see taskCtx already cancelled!
		close(proceedHook)
		if err := <-startDone; err != nil {
			t.Fatalf("Start returned unexpected error: %v", err)
		}

		// 2. Also test late RegisterHandle after StopConversations -> abortFn called immediately!
		var lateHookAborted atomic.Bool
		if mgr.RegisterHandle("race-task", func() { lateHookAborted.Store(true) }) {
			t.Fatal("RegisterHandle for already-stopped task MUST return false")
		}
		if !lateHookAborted.Load() {
			t.Fatal("late-arriving handle MUST be aborted immediately")
		}

		// 3. Start a few active tasks + late hooks, then call DrainAll and check zero goroutine leaks!
		for i := range 4 {
			id := "drain-" + string(rune('a'+i))
			_, err := mgr.Start(BackgroundStartRequest{
				TaskID:              id,
				ConversationID:      "conv-drain",
				TurnID:              "t2",
				ToolName:            "svc",
				AllowDetach:         true,
				ForegroundTimeoutMS: 50,
				MaxLifetimeMS:       10_000,
				Work: func(bgCtx BackgroundWorkContext) (any, error) {
					<-bgCtx.Ctx.Done()
					return nil, bgCtx.Ctx.Err()
				},
			})
			if err != nil {
				t.Fatalf("Start %s: %v", id, err)
			}
		}

		drainCtx, drainCancel := context.WithTimeout(ctx, 2*time.Second)
		defer drainCancel()
		if err := mgr.DrainAll(drainCtx); err != nil {
			t.Fatalf("DrainAll: %v", err)
		}
		if workInvoked.Load() {
			t.Fatal("race-task Work MUST NOT run after StopConversations aborted it before launch")
		}
		if mgr.ActiveCount() != 0 || mgr.DrainingCount() != 0 {
			t.Fatalf("expected 0 active and 0 draining after DrainAll, got active=%d draining=%d", mgr.ActiveCount(), mgr.DrainingCount())
		}

		// Verify Start after DrainAll fails cleanly with 503 session-closed.
		if _, err := mgr.Start(BackgroundStartRequest{
			TaskID:         "after-close",
			ConversationID: "conv-drain",
			Work:           func(bgCtx BackgroundWorkContext) (any, error) { return nil, nil },
		}); !errors.IsCode(err, "session-closed") {
			t.Fatalf("expected session-closed after DrainAll, got %v", err)
		}

		// Verify zero goroutine leaks (allow small runtime slack of +2 for GC/finalizers).
		var afterGoroutines int
		for range 20 {
			runtime.GC()
			afterGoroutines = runtime.NumGoroutine()
			if afterGoroutines <= baseGoroutines+2 {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		if afterGoroutines > baseGoroutines+2 {
			t.Fatalf("goroutine leak detected after DrainAll: before=%d after=%d", baseGoroutines, afterGoroutines)
		}
	})

	t.Run("Service Ready outcome and maxLifetimeMs timeout", func(t *testing.T) {
		mgr := NewBackgroundTaskManager(4)
		defer func() { _ = mgr.DrainAll(ctx) }()

		sb, err := mgr.Start(BackgroundStartRequest{
			TaskID:              "svc-1",
			ConversationID:      "main",
			TurnID:              "t1",
			ToolName:            "dev_server",
			AllowDetach:         true,
			Kind:                "service",
			ForegroundTimeoutMS: 500,
			MaxLifetimeMS:       5_000,
			Work: func(bgCtx BackgroundWorkContext) (any, error) {
				if bgCtx.Ready != nil {
					bgCtx.Ready(map[string]any{"port": 8080})
				}
				<-bgCtx.Ctx.Done()
				return nil, bgCtx.Ctx.Err()
			},
		})
		if err != nil {
			t.Fatalf("Start svc-1: %v", err)
		}
		fg := sb.WaitForeground(ctx)
		if fg.Kind != ForegroundReady {
			t.Fatalf("expected ForegroundReady, got %+v", fg)
		}

		// Short maxLifetimeMs task times out cleanly.
		sbTimeout, err := mgr.Start(BackgroundStartRequest{
			TaskID:              "life-1",
			ConversationID:      "main",
			TurnID:              "t1",
			ToolName:            "hang",
			ForegroundTimeoutMS: 500,
			MaxLifetimeMS:       30,
			Work: func(bgCtx BackgroundWorkContext) (any, error) {
				<-bgCtx.Ctx.Done()
				return nil, bgCtx.Ctx.Err()
			},
		})
		if err != nil {
			t.Fatalf("Start life-1: %v", err)
		}
		fgT := sbTimeout.WaitForeground(ctx)
		if fgT.Kind != ForegroundFailed || fgT.Code != "tool-timeout" {
			t.Fatalf("expected ForegroundFailed tool-timeout, got %+v", fgT)
		}
	})

	t.Run("ResolveMaxBackgroundTasks and ResolveToolBackgroundPolicy", func(t *testing.T) {
		if got := ResolveMaxBackgroundTasks(nil); got != DefaultMaxBackgroundTasks {
			t.Fatalf("nil options => %d, want %d", got, DefaultMaxBackgroundTasks)
		}
		if got := ResolveMaxBackgroundTasks(&definitions.BackgroundOptions{MaxTasks: intPtr(12)}); got != 12 {
			t.Fatalf("MaxTasks=12 => %d", got)
		}
		fg, life, detach, kind := ResolveToolBackgroundPolicy(
			&definitions.ToolBackground{
				ForegroundTimeoutMS: u64Ptr(500),
				MaxLifetimeMS:       u64Ptr(10_000),
				AllowDetach:         boolPtr(true),
				Kind:                "service",
			},
			&definitions.BackgroundOptions{AllowDetach: boolPtr(false)},
		)
		if fg != 500 || life != 10_000 || detach != false || kind != "service" {
			t.Fatalf("profile AllowDetach=false should block detach: fg=%d life=%d detach=%v kind=%q", fg, life, detach, kind)
		}
		fg2, life2, detach2, _ := ResolveToolBackgroundPolicy(&definitions.ToolBackground{AllowDetach: boolPtr(true)}, nil)
		if fg2 != definitions.DefaultToolForegroundTimeoutMS || life2 != definitions.DefaultToolMaxLifetimeMS || !detach2 {
			t.Fatalf("defaults mismatch: fg=%d life=%d detach=%v", fg2, life2, detach2)
		}
	})
}
