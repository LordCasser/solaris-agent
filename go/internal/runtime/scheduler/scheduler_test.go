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

	"github.com/LordCasser/solaris-agent/go/v2/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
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

// ==================== Wave 1C Regression Tests (B-P1-22, B-P2-8, B-P1-24, B-P1-25, B-P1-26, B-P2-7) ====================

type recordingFakeClock struct {
	mu          sync.Mutex
	now         time.Time
	afterCalls  []time.Duration
	pendingChs  []chan time.Time
	pendingWhen []time.Time
}

func newRecordingFakeClock(start time.Time) *recordingFakeClock {
	return &recordingFakeClock{now: start.UTC()}
}

func (c *recordingFakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *recordingFakeClock) NowISO() string {
	return util.FormatISO(c.Now())
}

func (c *recordingFakeClock) After(d time.Duration) <-chan time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.afterCalls = append(c.afterCalls, d)
	ch := make(chan time.Time, 1)
	if d <= 0 {
		ch <- c.now
		return ch
	}
	c.pendingChs = append(c.pendingChs, ch)
	c.pendingWhen = append(c.pendingWhen, c.now.Add(d))
	return ch
}

func (c *recordingFakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	now := c.now
	var keptChs []chan time.Time
	var keptWhen []time.Time
	var fire []chan time.Time
	for i, when := range c.pendingWhen {
		if !when.After(now) {
			fire = append(fire, c.pendingChs[i])
		} else {
			keptChs = append(keptChs, c.pendingChs[i])
			keptWhen = append(keptWhen, when)
		}
	}
	c.pendingChs = keptChs
	c.pendingWhen = keptWhen
	c.mu.Unlock()

	for _, ch := range fire {
		select {
		case ch <- now:
		default:
		}
	}
}

func TestSchedulingTurnLiveAwaitingApprovalAndErrorGraceCappedByMaxWindow(t *testing.T) {
	ctx := t.Context()

	t.Run("Live MarkAwaitingApproval and IsNonAck override frozen NonAckRefs", func(t *testing.T) {
		st := NewSchedulingTurn("t-live-nonack", 2, nil, WithCoalesceConfig(CoalesceConfig{
			QuietWindow: 25 * time.Millisecond,
			MaxWindow:   60 * time.Millisecond,
			ErrorWindow: 20 * time.Millisecond,
			MinWait:     5 * time.Millisecond,
		}))
		defer func() { _ = st.Close(ctx) }()

		// c1 finishes immediately; c2 dynamically enters awaiting-approval (not in frozen NonAckRefs!).
		st.MarkRunning("c1")
		st.MarkRunning("c2")
		st.MarkAwaitingApproval("c2")
		st.RecordCompleted(CompletedCall{CallRef: "c1", Status: "succeeded"})

		waitDone := make(chan RoundWaitReason, 1)
		go func() {
			reason, _ := st.WaitForRoundWithOptions(ctx, RoundWaitOptions{
				BatchRefs:  []string{"c1", "c2"},
				NonAckRefs: map[string]struct{}{}, // frozen empty snapshot!
			})
			waitDone <- reason
		}()

		// Even after > MaxWindow (90ms > 60ms), WaitForRound MUST remain blocked while c2 awaits approval.
		select {
		case r := <-waitDone:
			t.Fatalf("WaitForRound returned prematurely (%s) while c2 was dynamically awaiting approval", r)
		case <-time.After(90 * time.Millisecond):
		}

		// Clearing approval allows coalescing to proceed and return cleanly.
		st.ClearAwaitingApproval("c2")
		select {
		case r := <-waitDone:
			if r != RoundWaitCoalesced {
				t.Fatalf("expected RoundWaitCoalesced after ClearAwaitingApproval, got %s", r)
			}
		case <-time.After(time.Second):
			t.Fatal("WaitForRound did not finish after ClearAwaitingApproval")
		}

		// Also verify dynamic IsNonAck predicate works live.
		var liveHold atomic.Bool
		liveHold.Store(true)
		st2 := NewSchedulingTurn("t-live-pred", 2, nil, WithCoalesceConfig(CoalesceConfig{
			QuietWindow: 20 * time.Millisecond,
			MaxWindow:   40 * time.Millisecond,
			ErrorWindow: 15 * time.Millisecond,
			MinWait:     5 * time.Millisecond,
		}))
		defer func() { _ = st2.Close(ctx) }()
		st2.RecordCompleted(CompletedCall{CallRef: "a1", Status: "succeeded"})
		st2.MarkRunning("a2")

		predDone := make(chan RoundWaitReason, 1)
		go func() {
			r, _ := st2.WaitForRoundWithOptions(ctx, RoundWaitOptions{
				BatchRefs: []string{"a1", "a2"},
				IsNonAck: func(ref string) bool {
					return ref == "a2" && liveHold.Load()
				},
			})
			predDone <- r
		}()
		select {
		case r := <-predDone:
			t.Fatalf("expected live IsNonAck to block WaitForRound, got %s", r)
		case <-time.After(70 * time.Millisecond):
		}
		liveHold.Store(false)
		st2.Notify()
		select {
		case r := <-predDone:
			if r != RoundWaitCoalesced {
				t.Fatalf("expected RoundWaitCoalesced after IsNonAck cleared, got %s", r)
			}
		case <-time.After(time.Second):
			t.Fatal("WaitForRound did not finish after live IsNonAck cleared")
		}
	})

	t.Run("Error grace timer capped strictly at MaxWindow (B-P2-8)", func(t *testing.T) {
		fc := newRecordingFakeClock(time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC))
		st := NewSchedulingTurn("t-cap", 4, nil, WithClock(fc), WithCoalesceConfig(CoalesceConfig{
			QuietWindow: 500 * time.Millisecond,
			MaxWindow:   100 * time.Millisecond, // normalized to max(MaxWindow, QuietWindow)=500ms if < Quiet, so keep Quiet <= Max!
			ErrorWindow: 200 * time.Millisecond,
			MinWait:     5 * time.Millisecond,
		}))
		defer func() { _ = st.Close(ctx) }()
		// Override exact windows where ErrorWindow (200ms) can exceed remaining MaxWindow (100ms).
		st.coalesce = CoalesceConfig{
			QuietWindow: 80 * time.Millisecond,
			MaxWindow:   100 * time.Millisecond,
			ErrorWindow: 200 * time.Millisecond,
			MinWait:     5 * time.Millisecond,
		}

		// c1 succeeds at t=0 -> firstTerminalAt=0, maxWindowDeadline=100ms.
		st.MarkRunning("c1")
		st.MarkRunning("c2")
		st.MarkRunning("c3")
		st.RecordCompleted(CompletedCall{CallRef: "c1", Status: "succeeded"})

		done := make(chan RoundWaitReason, 1)
		go func() {
			r, _ := st.WaitForRoundWithOptions(ctx, RoundWaitOptions{
				BatchRefs: []string{"c1", "c2", "c3"},
			})
			done <- r
		}()

		// Wait for initial QuietWindow timer (80ms) to register.
		for range 50 {
			fc.mu.Lock()
			n := len(fc.afterCalls)
			fc.mu.Unlock()
			if n >= 1 {
				break
			}
			time.Sleep(2 * time.Millisecond)
		}

		// At t=70ms, c2 fails (sawErrorAt=70ms, graceDeadline=270ms > maxWindowDeadline=100ms!).
		fc.Advance(70 * time.Millisecond)
		st.RecordCompleted(CompletedCall{CallRef: "c2", Status: "failed", IsError: true})

		// Wait for the capped timer after error to register.
		var lastAfter time.Duration
		for range 50 {
			fc.mu.Lock()
			if len(fc.afterCalls) >= 2 {
				lastAfter = fc.afterCalls[len(fc.afterCalls)-1]
			}
			fc.mu.Unlock()
			if lastAfter > 0 {
				break
			}
			time.Sleep(2 * time.Millisecond)
		}
		// Remaining MaxWindow is 30ms (100ms - 70ms); timer MUST NOT oversleep to 200ms!
		if lastAfter != 30*time.Millisecond {
			t.Fatalf("expected error grace timer capped at remaining MaxWindow (30ms), got %v", lastAfter)
		}

		// Advancing 30ms reaches exact MaxWindow (100ms) and exits with RoundWaitCoalesced!
		fc.Advance(30 * time.Millisecond)
		select {
		case r := <-done:
			if r != RoundWaitCoalesced {
				t.Fatalf("expected RoundWaitCoalesced at MaxWindow cap, got %s", r)
			}
		case <-time.After(time.Second):
			t.Fatal("WaitForRound did not return at capped MaxWindow")
		}
	})
}

func TestResolveMaxConcurrentToolsAndSerialDefault(t *testing.T) {
	// ToolScheduling == nil -> serial default (1) and domain tools classified LaneExclusive.
	if got := ResolveMaxConcurrentTools(nil); got != 1 {
		t.Fatalf("ResolveMaxConcurrentTools(nil) = %d, want 1", got)
	}
	if got := ClassifyToolLane(&definitions.ToolDefinition{Name: "fetch_doc"}, nil, false); got != LaneExclusive {
		t.Fatalf("ClassifyToolLane(domain, nil) = %s, want exclusive", got)
	}
	// Built-ins keep their zero-slot lanes even when ToolScheduling == nil.
	if got := ClassifyToolLane(&definitions.ToolDefinition{Name: "task_board", System: "task-board"}, nil, false); got != LaneBuiltin {
		t.Fatalf("ClassifyToolLane(task_board, nil) = %s, want builtin", got)
	}

	// ToolScheduling != nil && MaxConcurrentTools == nil -> canonical default (DefaultMaxConcurrentTools = 1 per OpenSpec).
	enabledOpts := &definitions.ToolSchedulingOptions{}
	if got := ResolveMaxConcurrentTools(enabledOpts); got != DefaultMaxConcurrentTools {
		t.Fatalf("ResolveMaxConcurrentTools(enabled, nil cap) = %d, want %d", got, DefaultMaxConcurrentTools)
	}
	if got := ClassifyToolLane(&definitions.ToolDefinition{Name: "fetch_doc"}, enabledOpts, false); got != LaneRead {
		t.Fatalf("ClassifyToolLane(domain, enabled) = %s, want read", got)
	}
}

func TestToolSchedulerAtomicSuspendAndAwaitingApprovalOnNotExecuted(t *testing.T) {
	ctx := t.Context()

	t.Run("SuspendAndSpawnApprovalMonitor and SpawnApprovalMonitor guard after cancel", func(t *testing.T) {
		sched := NewToolScheduler(1)
		defer func() { _ = sched.Stop(ctx) }()

		monStarted := make(chan struct{})
		monCancelled := make(chan struct{})
		sibRan := make(chan struct{})
		var notExecCalled atomic.Int32
		var c1StateInCallback CallState

		if err := sched.Admit([]ScheduledCall{
			{
				CallRef: "c1",
				Lane:    LaneRead,
				Start: func(c context.Context) {
					ok := sched.SuspendAndSpawnApprovalMonitor("c1", func(mctx context.Context) {
						close(monStarted)
						<-mctx.Done()
						close(monCancelled)
					})
					if !ok {
						t.Errorf("SuspendAndSpawnApprovalMonitor returned false")
					}
				},
				OnNotExecuted: func(callRef string, err error) {
					// Calling StateOf inside OnNotExecuted proves s.mu is NOT held (zero deadlock).
					if snap, ok := sched.StateOf(callRef); ok {
						c1StateInCallback = snap.State
					}
					notExecCalled.Add(1)
				},
			},
			{
				CallRef: "c2-sibling",
				Lane:    LaneRead,
				Start: func(c context.Context) {
					close(sibRan)
				},
			},
		}); err != nil {
			t.Fatalf("Admit: %v", err)
		}

		// Sibling MUST run immediately after c1 releases slot, and monitor MUST be active.
		select {
		case <-sibRan:
		case <-time.After(time.Second):
			t.Fatal("sibling did not acquire freed slot")
		}
		select {
		case <-monStarted:
		case <-time.After(time.Second):
			t.Fatal("approval monitor did not start")
		}
		if !sched.IsAwaitingApproval("c1") {
			t.Fatal("expected IsAwaitingApproval(c1) == true")
		}

		// Cancel("c1") MUST cancel monitor AND invoke aw.onNotExecuted cleanly outside s.mu!
		if !sched.Cancel("c1", "user-cancelled") {
			t.Fatal("expected Cancel(c1) to return true")
		}
		select {
		case <-monCancelled:
		case <-time.After(time.Second):
			t.Fatal("approval monitor was not cancelled")
		}
		if notExecCalled.Load() != 1 || c1StateInCallback != CallStateNotExecuted {
			t.Fatalf("expected aw.onNotExecuted called once with state=not-executed, got calls=%d state=%s", notExecCalled.Load(), c1StateInCallback)
		}

		// Late SpawnApprovalMonitor after c1 is no longer awaiting MUST return false without running fn!
		var lateRan atomic.Bool
		if sched.SpawnApprovalMonitor("c1", func(context.Context) { lateRan.Store(true) }) {
			t.Fatal("SpawnApprovalMonitor MUST return false when callRef is not in awaitingApproval")
		}
		if lateRan.Load() {
			t.Fatal("late monitor fn MUST NOT run")
		}
	})

	t.Run("CancelAllLive and Stop invoke onNotExecuted for awaitingApproval entries", func(t *testing.T) {
		// 1. CancelAllLive
		sched1 := NewToolScheduler(2)
		defer func() { _ = sched1.Stop(ctx) }()
		suspended1 := make(chan struct{})
		var called1 atomic.Int32
		if err := sched1.Admit([]ScheduledCall{{
			CallRef: "aw-live",
			Lane:    LaneRead,
			Start: func(c context.Context) {
				if sched1.SuspendForApproval("aw-live") {
					close(suspended1)
				}
			},
			OnNotExecuted: func(callRef string, err error) {
				_, _ = sched1.StateOf(callRef)
				called1.Add(1)
			},
		}}); err != nil {
			t.Fatalf("Admit sched1: %v", err)
		}
		<-suspended1
		sched1.CancelAllLive("turn-cancelled")
		if called1.Load() != 1 {
			t.Fatalf("CancelAllLive MUST invoke aw.onNotExecuted once, got %d", called1.Load())
		}

		// 2. Stop
		sched2 := NewToolScheduler(2)
		suspended2 := make(chan struct{})
		var called2 atomic.Int32
		if err := sched2.Admit([]ScheduledCall{{
			CallRef: "aw-stop",
			Lane:    LaneRead,
			Start: func(c context.Context) {
				if sched2.SuspendForApproval("aw-stop") {
					close(suspended2)
				}
			},
			OnNotExecuted: func(callRef string, err error) {
				_, _ = sched2.StateOf(callRef)
				called2.Add(1)
			},
		}}); err != nil {
			t.Fatalf("Admit sched2: %v", err)
		}
		<-suspended2
		if err := sched2.Stop(ctx); err != nil {
			t.Fatalf("Stop sched2: %v", err)
		}
		if called2.Load() != 1 {
			t.Fatalf("Stop MUST invoke aw.onNotExecuted once, got %d", called2.Load())
		}
	})
}

func TestBackgroundTaskManagerWave1CRegressions(t *testing.T) {
	ctx := t.Context()

	t.Run("Context-cancelled task returning custom error classifies as cancelled", func(t *testing.T) {
		mgr := NewBackgroundTaskManager(4)
		defer func() { _ = mgr.DrainAll(ctx) }()

		sb, err := mgr.Start(BackgroundStartRequest{
			TaskID:              "cancel-custom-err",
			ConversationID:      "c1",
			TurnID:              "t1",
			ToolName:            "shell",
			ForegroundTimeoutMS: 10,
			MaxLifetimeMS:       5_000,
			Work: func(bgCtx BackgroundWorkContext) (any, error) {
				<-bgCtx.Ctx.Done()
				// Return a non-context.Canceled error (like subprocess SIGKILL error).
				return nil, stderrors.New("signal: killed")
			},
		})
		if err != nil {
			t.Fatalf("Start: %v", err)
		}
		sb.Publish()

		view, err := mgr.HandleBuiltinAction(ctx, "c1", "cancel", map[string]any{"taskId": "cancel-custom-err"})
		if err != nil {
			t.Fatalf("cancel action: %v", err)
		}
		if view["status"] != string(BackgroundStatusCancelled) {
			t.Fatalf("expected status=cancelled on cancelled task returning custom error, got %+v", view)
		}
		errObj, _ := view["error"].(map[string]any)
		if errObj["code"] != "cancelled" {
			t.Fatalf("expected error.code=cancelled, got %+v", view)
		}
	})

	t.Run("StopTurn removes non-detached tasks so next turn default wait never leaks them", func(t *testing.T) {
		mgr := NewBackgroundTaskManager(4)
		defer func() { _ = mgr.DrainAll(ctx) }()

		sb, err := mgr.Start(BackgroundStartRequest{
			TaskID:              "turn1-task",
			ConversationID:      "c1",
			TurnID:              "turn-1",
			ToolName:            "worker",
			AllowDetach:         false,
			ForegroundTimeoutMS: 10,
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

		if err := mgr.StopTurn(ctx, "c1", "turn-1"); err != nil {
			t.Fatalf("StopTurn: %v", err)
		}

		// Default wait (no taskIds) on next turn MUST return empty (NOT settled with leaked turn-1 task!).
		waitRes, err := mgr.HandleBuiltinAction(ctx, "c1", "wait", map[string]any{"timeoutMs": 50})
		if err != nil {
			t.Fatalf("default wait after StopTurn: %v", err)
		}
		if waitRes["status"] != "empty" {
			t.Fatalf("expected empty after StopTurn removed non-detached tasks, got %+v", waitRes)
		}
	})

	t.Run("Detach rejects already-terminal tasks with 409 invalid-state", func(t *testing.T) {
		mgr := NewBackgroundTaskManager(4)
		defer func() { _ = mgr.DrainAll(ctx) }()

		sb, err := mgr.Start(BackgroundStartRequest{
			TaskID:              "done-task",
			ConversationID:      "c1",
			TurnID:              "t1",
			ToolName:            "quick",
			AllowDetach:         true,
			ForegroundTimeoutMS: 500,
			MaxLifetimeMS:       5_000,
			Work: func(bgCtx BackgroundWorkContext) (any, error) {
				return map[string]any{"ok": true}, nil
			},
		})
		if err != nil {
			t.Fatalf("Start: %v", err)
		}
		if fg := sb.WaitForeground(ctx); fg.Kind != ForegroundFinished {
			t.Fatalf("expected ForegroundFinished, got %+v", fg)
		}
		sb.Publish()

		_, detErr := mgr.HandleBuiltinAction(ctx, "c1", "detach", map[string]any{"taskId": "done-task"})
		if se, ok := errors.AsServiceError(detErr); !ok || se.Code != "invalid-state" || se.Status != 409 {
			t.Fatalf("expected 409 invalid-state when detaching terminal task, got %v", detErr)
		}
		stView, err := mgr.HandleBuiltinAction(ctx, "c1", "status", map[string]any{"taskId": "done-task"})
		if err != nil || stView["detached"] != false {
			t.Fatalf("terminal task detached flag must stay false, got %+v err=%v", stView, err)
		}
	})

	t.Run("wait(until=progress) baselines against progressSeq so stale progress does not spin", func(t *testing.T) {
		mgr := NewBackgroundTaskManager(4)
		defer func() { _ = mgr.DrainAll(ctx) }()

		firstReported := make(chan struct{})
		emitSecond := make(chan struct{})
		finishTask := make(chan struct{})

		sb, err := mgr.Start(BackgroundStartRequest{
			TaskID:              "prog-task",
			ConversationID:      "c1",
			TurnID:              "t1",
			ToolName:            "builder",
			ForegroundTimeoutMS: 10,
			MaxLifetimeMS:       5_000,
			Work: func(bgCtx BackgroundWorkContext) (any, error) {
				bgCtx.ReportProgress("step 1")
				close(firstReported)
				select {
				case <-emitSecond:
					bgCtx.ReportProgress("step 2")
				case <-bgCtx.Ctx.Done():
					return nil, bgCtx.Ctx.Err()
				}
				select {
				case <-finishTask:
					return "done", nil
				case <-bgCtx.Ctx.Done():
					return nil, bgCtx.Ctx.Err()
				}
			},
		})
		if err != nil {
			t.Fatalf("Start: %v", err)
		}
		sb.Publish()
		<-firstReported

		// Prior "step 1" progress is ALREADY stale before wait begins -> wait MUST time out, NOT spin immediately!
		res1, err := mgr.HandleBuiltinAction(ctx, "c1", "wait", map[string]any{
			"taskIds":   []string{"prog-task"},
			"until":     "progress",
			"timeoutMs": 30,
		})
		if err != nil {
			t.Fatalf("wait(until=progress) with stale progress: %v", err)
		}
		if res1["status"] != "timed_out" {
			t.Fatalf("expected timed_out when only stale progress exists, got %+v", res1)
		}

		// Emitting NEW progress ("step 2") during wait MUST wake wait(until=progress) with settled!
		waitDone := make(chan map[string]any, 1)
		waitErr := make(chan error, 1)
		go func() {
			r, e := mgr.HandleBuiltinAction(ctx, "c1", "wait", map[string]any{
				"taskIds":   []string{"prog-task"},
				"until":     "progress",
				"timeoutMs": 2_000,
			})
			if e != nil {
				waitErr <- e
				return
			}
			waitDone <- r
		}()
		time.Sleep(20 * time.Millisecond)
		close(emitSecond)
		select {
		case e := <-waitErr:
			t.Fatalf("wait(until=progress) error: %v", e)
		case res2 := <-waitDone:
			if res2["status"] != "settled" {
				t.Fatalf("expected settled on new progress, got %+v", res2)
			}
			tasks := res2["tasks"].([]map[string]any)
			if len(tasks) != 1 || tasks[0]["progress"] != "step 2" {
				t.Fatalf("expected progress='step 2', got %+v", tasks)
			}
		case <-time.After(time.Second):
			t.Fatal("wait(until=progress) did not wake on new progress")
		}
		close(finishTask)
	})

	t.Run("Huge safe-int timeoutMs, MaxLifetimeMS, ForegroundTimeoutMS clamp safely without 0ms overflow", func(t *testing.T) {
		fc := newRecordingFakeClock(time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC))
		mgr := NewBackgroundTaskManager(4, WithBackgroundClock(fc))
		defer func() { _ = mgr.DrainAll(ctx) }()

		started := make(chan struct{})
		release := make(chan struct{})
		sb, err := mgr.Start(BackgroundStartRequest{
			TaskID:              "huge-timeouts",
			ConversationID:      "c1",
			TurnID:              "t1",
			ToolName:            "long",
			ForegroundTimeoutMS: util.MaxSafeInt,
			MaxLifetimeMS:       util.MaxSafeInt,
			Work: func(bgCtx BackgroundWorkContext) (any, error) {
				close(started)
				select {
				case <-release:
					return "ok", nil
				case <-bgCtx.Ctx.Done():
					return nil, bgCtx.Ctx.Err()
				}
			},
		})
		if err != nil {
			t.Fatalf("Start huge timeouts: %v", err)
		}
		<-started
		sb.Publish()

		// WaitForeground with huge ForegroundTimeoutMS MUST NOT immediately handoff or timeout!
		fgDone := make(chan ForegroundOutcome, 1)
		go func() {
			fgDone <- sb.WaitForeground(ctx)
		}()
		// wait(timeoutMs = MaxSafeInt) MUST NOT immediately time out!
		waitCtx, cancelWait := context.WithCancel(ctx)
		waitErr := make(chan error, 1)
		go func() {
			_, e := mgr.HandleBuiltinAction(waitCtx, "c1", "wait", map[string]any{
				"taskIds":   []string{"huge-timeouts"},
				"timeoutMs": util.MaxSafeInt,
			})
			waitErr <- e
		}()

		time.Sleep(30 * time.Millisecond)
		select {
		case out := <-fgDone:
			t.Fatalf("WaitForeground overflowed and returned early: %+v", out)
		default:
		}
		select {
		case e := <-waitErr:
			t.Fatalf("wait(timeoutMs=MaxSafeInt) overflowed and returned early: %v", e)
		default:
		}

		// Verify every clock.After call received a strictly positive clamped duration.
		fc.mu.Lock()
		for i, d := range fc.afterCalls {
			if d <= 0 {
				t.Fatalf("afterCalls[%d] = %v <= 0 (int64 overflow!)", i, d)
			}
		}
		fc.mu.Unlock()

		cancelWait()
		if err := <-waitErr; !errors.IsCode(err, "cancelled") {
			t.Fatalf("expected cancelled after waitCtx cancel, got %v", err)
		}
		close(release)
		select {
		case out := <-fgDone:
			if out.Kind != ForegroundFinished {
				t.Fatalf("expected ForegroundFinished, got %+v", out)
			}
		case <-time.After(time.Second):
			t.Fatal("WaitForeground did not finish after release")
		}
	})
}
