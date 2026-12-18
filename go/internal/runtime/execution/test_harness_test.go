package execution

import (
	"context"
	"io"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/LordCasser/solaris-agent/go/v2/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/v2/internal/llm/wire"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/collaboration"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/host"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/interaction"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/scheduler"
	"github.com/LordCasser/solaris-agent/go/v2/internal/storage"
	"github.com/LordCasser/solaris-agent/go/v2/internal/surface"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

// ==================== Scriptable Mock Wire Protocol ====================

type mockStream struct {
	events []wire.ModelEvent
	idx    int
}

func (s *mockStream) Next(ctx context.Context) (wire.ModelEvent, error) {
	if err := ctx.Err(); err != nil {
		return wire.ModelEvent{}, err
	}
	if s.idx < len(s.events) {
		ev := s.events[s.idx]
		s.idx++
		return ev, nil
	}
	return wire.ModelEvent{}, io.EOF
}

func (s *mockStream) Close() error { return nil }

type streamHandler func(ctx context.Context, req wire.ModelRequest) (wire.ModelStream, error)

type scriptProtocol struct {
	mu       sync.Mutex
	requests []wire.ModelRequest
	handlers []streamHandler
	fallback streamHandler
}

func newScriptProtocol(handlers ...streamHandler) *scriptProtocol {
	return &scriptProtocol{handlers: handlers}
}

func (p *scriptProtocol) Stream(ctx context.Context, req wire.ModelRequest) (wire.ModelStream, error) {
	p.mu.Lock()
	p.requests = append(p.requests, req)
	var h streamHandler
	if len(p.handlers) > 0 {
		h = p.handlers[0]
		p.handlers = p.handlers[1:]
	} else {
		h = p.fallback
	}
	p.mu.Unlock()
	if h == nil {
		return textReplyStream("default-reply", 40, 10), nil
	}
	return h(ctx, req)
}

func (p *scriptProtocol) RequestCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.requests)
}

func (p *scriptProtocol) Requests() []wire.ModelRequest {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]wire.ModelRequest, len(p.requests))
	copy(out, p.requests)
	return out
}

func textReplyStream(text string, inTok, outTok uint64) wire.ModelStream {
	inCopy := inTok
	outCopy := outTok
	return &mockStream{
		events: []wire.ModelEvent{
			{Kind: wire.EventTextDelta, Text: text, BlockIndex: 0},
			{
				Kind:        wire.EventDone,
				Text:        text,
				Blocks:      []map[string]any{{"type": "text", "text": text}},
				StopReason:  "stop",
				Usage:       &wire.Usage{Input: &inCopy, Output: &outCopy},
				FinalFields: []string{"input", "output"},
			},
		},
	}
}

func toolCallsStream(calls []wire.ModelToolCall, inTok, outTok uint64) wire.ModelStream {
	inCopy := inTok
	outCopy := outTok
	return &mockStream{
		events: []wire.ModelEvent{
			{
				Kind:        wire.EventDone,
				Text:        "",
				StopReason:  "tools",
				ToolCalls:   calls,
				Usage:       &wire.Usage{Input: &inCopy, Output: &outCopy},
				FinalFields: []string{"input", "output"},
			},
		},
	}
}

// ==================== Watch Sink Recorder ====================

type recordingWatchSink struct {
	mu         sync.Mutex
	transients []map[string]any
	commits    []*storage.CommitBatch
}

func (w *recordingWatchSink) EmitFromCommit(batch *storage.CommitBatch, _ host.WatchCommitSnapshot, _ host.WatchCommitSnapshot) {
	w.mu.Lock()
	w.commits = append(w.commits, batch)
	w.mu.Unlock()
}

func (w *recordingWatchSink) EmitTransient(ev map[string]any) {
	w.mu.Lock()
	w.transients = append(w.transients, cloneMap(ev))
	w.mu.Unlock()
}

func (w *recordingWatchSink) HasSubscribers() bool { return true }

func (w *recordingWatchSink) HasSubscribersFor(string) bool { return true }

func (w *recordingWatchSink) Close() {}

func (w *recordingWatchSink) TransientEventsOfType(typ string) []map[string]any {
	w.mu.Lock()
	defer w.mu.Unlock()
	var out []map[string]any
	for _, ev := range w.transients {
		if strField(ev, "type") == typ {
			out = append(out, cloneMap(ev))
		}
	}
	return out
}

// ==================== Fake Clock Helper ====================

type testFakeClock struct {
	mu      sync.Mutex
	now     time.Time
	waiters []testFakeTimer
}

type testFakeTimer struct {
	deadline time.Time
	ch       chan time.Time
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
	return c.Now().Format(util.ISO8601Millis)
}

func (c *testFakeClock) After(d time.Duration) <-chan time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	ch := make(chan time.Time, 1)
	if d <= 0 {
		ch <- c.now
		return ch
	}
	c.waiters = append(c.waiters, testFakeTimer{deadline: c.now.Add(d), ch: ch})
	return ch
}

func (c *testFakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	now := c.now
	remaining := c.waiters[:0]
	var fire []chan time.Time
	for _, w := range c.waiters {
		if !w.deadline.After(now) {
			fire = append(fire, w.ch)
		} else {
			remaining = append(remaining, w)
		}
	}
	c.waiters = remaining
	c.mu.Unlock()
	for _, ch := range fire {
		select {
		case ch <- now:
		default:
		}
	}
}

// ==================== Test ExecutionHost ====================

type testExecutionHost struct {
	t            *testing.T
	dir          string
	core         *host.SessionCore
	interactions *interaction.InteractionChannel
	compactor    *ConversationCompactor
	waitGraph    *collaboration.DependencyWaitGraph
	proto        *scriptProtocol
	watch        *recordingWatchSink

	mu      sync.Mutex
	drivers map[string]*ConversationTurnDriver
	idleB   *scheduler.Broadcaster
}

func (h *testExecutionHost) Core() *host.SessionCore                       { return h.core }
func (h *testExecutionHost) Interactions() *interaction.InteractionChannel { return h.interactions }
func (h *testExecutionHost) Compactor() *ConversationCompactor             { return h.compactor }
func (h *testExecutionHost) WaitGraph() *collaboration.DependencyWaitGraph {
	return h.waitGraph
}

func (h *testExecutionHost) DriverFor(cid string) *ConversationTurnDriver {
	h.mu.Lock()
	defer h.mu.Unlock()
	if drv, ok := h.drivers[cid]; ok {
		return drv
	}
	drv := NewConversationTurnDriver(h.core, h, cid)
	h.drivers[cid] = drv
	return drv
}

func (h *testExecutionHost) DriverIfExists(cid string) *ConversationTurnDriver {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.drivers[cid]
}

func (h *testExecutionHost) LiveRunningCIDs() map[string]struct{} {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make(map[string]struct{})
	for cid, drv := range h.drivers {
		if drv.IsRunning() {
			out[cid] = struct{}{}
		}
	}
	return out
}

func (h *testExecutionHost) SchedulePostTurnDrain(cid string) {
	h.DriverFor(cid).ScheduleDrain()
}

func (h *testExecutionHost) DrainOneFollowUp(ctx context.Context, cid string) error {
	return h.DriverFor(cid).DrainOneFollowUp(ctx)
}

func (h *testExecutionHost) OnIdleChange() {
	h.idleB.Broadcast()
}

func (h *testExecutionHost) IsConversationClosedOrClosing(cid string) bool {
	closed := false
	_ = h.core.WithState(context.Background(), func(st *host.SessionState) error {
		closed = st.IsConversationClosedOrClosing(cid)
		return nil
	})
	return closed
}

func (h *testExecutionHost) BuildCollaborationHost() *collaboration.CollaborationHost {
	return &collaboration.CollaborationHost{
		IsDriverRunning: func(cid string) bool {
			if drv := h.DriverIfExists(cid); drv != nil {
				return drv.IsRunning()
			}
			return false
		},
		WaitDriverStopped: func(ctx context.Context, cid string) error {
			if drv := h.DriverIfExists(cid); drv != nil {
				return drv.WaitUntilStopped(ctx)
			}
			return nil
		},
		StartTurn: func(cid, turnID, reqID string) {
			h.DriverFor(cid).StartTurn(turnID, reqID)
		},
		NotifyBoundary: func(cid string) {
			if drv := h.DriverIfExists(cid); drv != nil {
				drv.NotifyBoundary()
			}
		},
		WakePeer: func(cid string, mode collaboration.WakeMode) {
			drv := h.DriverFor(cid)
			switch mode {
			case collaboration.WakeModeAutoWake, collaboration.WakeModeAlways:
				drv.WakeForPendingWork("inbox")
			default:
				drv.NotifyBoundary()
			}
		},
		ScheduleDrain: func(cid string) {
			h.SchedulePostTurnDrain(cid)
		},
		EffectiveTurnSurface: func(cid string) *surface.EffectiveSurface {
			st, unlock := h.core.LockStateRaw()
			defer unlock()
			if drv := h.DriverIfExists(cid); drv != nil {
				return drv.EffectiveSurfaceForTurnLocked(st)
			}
			return surface.SingleEffectiveSurface(st.Surface)
		},
		StageConfigSteerLocked: func(cid, reqID string, behaviors []map[string]any, nextBinding map[string]any) {
			if drv := h.DriverIfExists(cid); drv != nil {
				drv.EnqueueConfigSteerLocked(reqID, behaviors, nextBinding)
			}
		},
		PruneAbsorbedDirectivesLocked: func(cid string, ids map[string]struct{}) {
			if drv := h.DriverIfExists(cid); drv != nil {
				drv.PruneAbsorbedLocked(ids)
			}
		},
		AbortDriver: func(ctx context.Context, cid string) error {
			if drv := h.DriverIfExists(cid); drv != nil {
				return drv.AbortForCancel(ctx)
			}
			return nil
		},
		IsCompactionRunning: func(cid string) bool {
			return h.compactor.IsRunning(cid)
		},
		CancelCompaction: func(_ context.Context, cid string) error {
			h.compactor.CancelConversation(cid)
			return nil
		},
		ClearDriverQueuesLocked: func(cid string) {
			if drv := h.DriverIfExists(cid); drv != nil {
				drv.ClearPendingQueuesLocked()
			}
		},
		ClearDriverSteerQueuesLocked: func(cid string) {
			if drv := h.DriverIfExists(cid); drv != nil {
				drv.ClearSteerQueueLocked()
			}
		},
		TakeCancelledPartialOutputLocked: func(cid, turnID string) *records.TurnPartialOutputDraft {
			if drv := h.DriverIfExists(cid); drv != nil {
				return drv.TakeCancelledPartialOutput(turnID)
			}
			return nil
		},
		ClearCancelledPartialOutputLocked: func(cid string) {
			if drv := h.DriverIfExists(cid); drv != nil {
				drv.ClearCancelledPartialOutput()
			}
		},
	}
}

func (h *testExecutionHost) WaitAllIdle(t *testing.T, timeout time.Duration) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), timeout)
	defer cancel()
	for {
		idleCh := h.idleB.WaitChan()
		stateCh := h.core.StateNotifyCh()

		busy := h.compactor.HasInFlight()
		if !busy {
			h.mu.Lock()
			for _, drv := range h.drivers {
				if drv.IsRunning() || drv.IsDraining() {
					busy = true
					break
				}
			}
			h.mu.Unlock()
		}
		if !busy {
			_ = h.core.WithState(ctx, func(st *host.SessionState) error {
				if st.HasAnyActiveDriver() || st.HasAnyInFlightCompaction() || st.HasAnyInFlightSideband() {
					busy = true
				}
				return nil
			})
		}
		if !busy {
			return
		}
		select {
		case <-idleCh:
		case <-stateCh:
		case <-ctx.Done():
			t.Fatalf("WaitAllIdle timed out after %v", timeout)
		}
	}
}

func (h *testExecutionHost) SendUserMessage(t *testing.T, cid, text string, control DirectiveControl) DirectiveAdmissionResult {
	t.Helper()
	drv := h.DriverFor(cid)
	var res DirectiveAdmissionResult
	err := h.core.WithState(t.Context(), func(st *host.SessionState) error {
		opts := DirectiveAdmissionOptions{
			RequestID: util.NewUUID(),
			Behaviors: []map[string]any{{"type": "message", "content": text}},
		}
		var err error
		switch control {
		case DirectiveSteer:
			res, err = drv.SubmitSteerLocked(st, opts)
		case DirectiveInterrupt:
			res, err = drv.SubmitInterruptLocked(st, opts)
		default:
			res, err = drv.SubmitFollowUpLocked(st, opts)
		}
		return err
	})
	if err != nil {
		t.Fatalf("SendUserMessage(%s, %s): %v", cid, control, err)
	}
	if res.Launch != nil {
		res.Launch()
	}
	return res
}

func (h *testExecutionHost) GetConversation(t *testing.T, cid string) map[string]any {
	t.Helper()
	var conv map[string]any
	if err := h.core.WithState(t.Context(), func(st *host.SessionState) error {
		conv = st.GetConversation(cid)
		return nil
	}); err != nil {
		t.Fatalf("GetConversation(%s): %v", cid, err)
	}
	return conv
}

func (h *testExecutionHost) GetMessages(t *testing.T, cid string) []map[string]any {
	t.Helper()
	var msgs []map[string]any
	if err := h.core.WithState(t.Context(), func(st *host.SessionState) error {
		var err error
		msgs, err = st.Journal.LoadConversationMessages(cid)
		return err
	}); err != nil {
		t.Fatalf("GetMessages(%s): %v", cid, err)
	}
	return msgs
}

func (h *testExecutionHost) GetTurn(t *testing.T, cid, turnID string) map[string]any {
	t.Helper()
	var turn map[string]any
	if err := h.core.WithState(t.Context(), func(st *host.SessionState) error {
		raw, err := st.Journal.GetRecord(records.TurnKey(cid, turnID))
		if err != nil {
			return err
		}
		turn = cloneMap(asMap(raw))
		return nil
	}); err != nil {
		t.Fatalf("GetTurn(%s, %s): %v", cid, turnID, err)
	}
	return turn
}

// ==================== Harness Builder ====================

type testHarnessOpts struct {
	rootProfileOpts  func(o *definitions.ProfileOptions)
	extraProfiles    []*definitions.ProfileDefinition
	extraTools       []*definitions.ToolDefinition
	handlers         []streamHandler
	resolveCred      definitions.CredentialResolverFn
	contextTokens    uint64
	maxOutputTokens  uint64
	maxSessionTokens *uint64
	allowAskUser     bool
}

func newTestHarness(t *testing.T, opts testHarnessOpts) *testExecutionHost {
	t.Helper()

	boolTrue := true
	boolFalse := false
	echoTool, err := definitions.DefineTool(definitions.ToolOptions{
		Name:        "echo_tool",
		Description: "Idempotent echo tool",
		Parameters: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"value": map[string]any{"type": "string"},
			},
		},
		Idempotent: &boolTrue,
		Execute: func(_ context.Context, args any, _ definitions.ToolContext) (any, error) {
			m, _ := args.(map[string]any)
			return map[string]any{"echo": m["value"]}, nil
		},
	})
	if err != nil {
		t.Fatalf("DefineTool echo_tool: %v", err)
	}

	mutateTool, err := definitions.DefineTool(definitions.ToolOptions{
		Name:        "mutate_tool",
		Description: "Non-idempotent mutating tool",
		Parameters: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"op": map[string]any{"type": "string"},
			},
		},
		Idempotent: &boolFalse,
		Execute: func(_ context.Context, args any, _ definitions.ToolContext) (any, error) {
			m, _ := args.(map[string]any)
			return map[string]any{"mutated": m["op"]}, nil
		},
	})
	if err != nil {
		t.Fatalf("DefineTool mutate_tool: %v", err)
	}

	allTools := []*definitions.ToolDefinition{echoTool, mutateTool}
	toolNames := []string{"echo_tool", "mutate_tool"}
	for _, et := range opts.extraTools {
		allTools = append(allTools, et)
		toolNames = append(toolNames, et.Name)
	}

	rootOpts := definitions.ProfileOptions{
		ID:           "root",
		Instructions: "You are a helpful test assistant.",
		Models: definitions.ProfileModelsOptions{
			Default: "p/m1",
			Allowed: []string{"p/m1", "p/m2"},
		},
		Tools: toolNames,
		Delegation: &definitions.DelegationOptions{
			AllowedProfiles:    []string{"worker", "ephemeral_worker"},
			MaxDepth:           3,
			MaxOpenChildren:    4,
			DefaultRetention:   definitions.RetentionPersistent,
			AllowCommunication: &boolTrue,
			AllowConfigure:     &boolTrue,
		},
		TaskBoard: &definitions.TaskBoardConfig{
			Visibility: definitions.TaskBoardVisibilityTree,
		},
		Knowledge: &definitions.KnowledgeOptions{
			AllowedSkills: []string{"sk_a"},
		},
	}
	if opts.allowAskUser {
		rootOpts.HumanInteraction = &definitions.HumanInteractionOptions{
			AllowAskUser: true,
		}
	}
	if opts.rootProfileOpts != nil {
		opts.rootProfileOpts(&rootOpts)
	}
	rootProf, err := definitions.DefineProfile(rootOpts)
	if err != nil {
		t.Fatalf("DefineProfile root: %v", err)
	}

	workerProf, err := definitions.DefineProfile(definitions.ProfileOptions{
		ID:           "worker",
		Instructions: "Persistent worker.",
		Models: definitions.ProfileModelsOptions{
			Default: "p/m1",
			Allowed: []string{"p/m1", "p/m2"},
		},
		Tools:     toolNames,
		Retention: definitions.RetentionPersistent,
		HumanInteraction: &definitions.HumanInteractionOptions{
			AllowAskUser: true,
		},
		Delegation: &definitions.DelegationOptions{
			AllowedProfiles:    []string{"worker", "ephemeral_worker"},
			MaxDepth:           2,
			MaxOpenChildren:    4,
			AllowCommunication: &boolTrue,
		},
	})
	if err != nil {
		t.Fatalf("DefineProfile worker: %v", err)
	}

	ephProf, err := definitions.DefineProfile(definitions.ProfileOptions{
		ID:           "ephemeral_worker",
		Instructions: "Ephemeral worker.",
		Models: definitions.ProfileModelsOptions{
			Default: "p/m1",
			Allowed: []string{"p/m1", "p/m2"},
		},
		Tools:     []string{"echo_tool"},
		Retention: definitions.RetentionEphemeral,
		Delegation: &definitions.DelegationOptions{
			AllowedProfiles:    []string{"worker"},
			MaxDepth:           2,
			MaxOpenChildren:    4,
			AllowCommunication: &boolTrue,
		},
	})
	if err != nil {
		t.Fatalf("DefineProfile ephemeral_worker: %v", err)
	}

	profiles := []*definitions.ProfileDefinition{rootProf, workerProf, ephProf}
	profiles = append(profiles, opts.extraProfiles...)

	ctxTok := opts.contextTokens
	if ctxTok == 0 {
		ctxTok = 32_768
	}
	maxOut := opts.maxOutputTokens
	if maxOut == 0 {
		maxOut = 2_048
	}

	provider := map[string]any{
		"id":      "p",
		"type":    "chat-completions",
		"baseUrl": "https://example.invalid/v1",
		"auth": map[string]any{
			"scheme":        "bearer",
			"credentialRef": "api-key",
		},
		"models": []any{
			map[string]any{
				"id":               "m1",
				"contextTokens":    ctxTok,
				"maxOutputTokens":  maxOut,
				"reasoningEfforts": []any{"low", "medium", "high"},
			},
			map[string]any{
				"id":               "m2",
				"contextTokens":    ctxTok * 2,
				"maxOutputTokens":  maxOut,
				"reasoningEfforts": []any{"high"},
			},
		},
	}

	snap, err := surface.BuildSurfaceSnapshot(surface.BuildSurfaceOptions{
		Generation:      1,
		Providers:       []map[string]any{provider},
		Profiles:        profiles,
		RegisteredTools: allTools,
		Skills: []definitions.SkillDefinition{
			{ID: "sk_a", Name: "Skill A", Description: "Test skill A", Body: "Skill A body content."},
		},
	})
	if err != nil {
		t.Fatalf("BuildSurfaceSnapshot: %v", err)
	}

	dir := t.TempDir()
	artDir := filepath.Join(dir, "artifacts")
	j, err := storage.OpenJournal(filepath.Join(dir, "journal.jsonl"), storage.JournalOpenOptions{
		SessionID:    "sess-exec",
		ArtifactsDir: artDir,
		IndexDir:     filepath.Join(dir, "index"),
	})
	if err != nil {
		t.Fatalf("OpenJournal: %v", err)
	}

	proto := newScriptProtocol(opts.handlers...)
	watch := &recordingWatchSink{}

	resolveCred := opts.resolveCred
	if resolveCred == nil {
		resolveCred = func(context.Context, string) (string, error) { return "test-secret", nil }
	}
	core, err := host.NewSessionCore(host.SessionCoreConfig{
		SessionID:         "sess-exec",
		DataDir:           dir,
		ArtifactsDir:      artDir,
		Journal:           j,
		Surface:           snap,
		BindingFallback:   surface.DefaultBindingFallbackPolicy(),
		Protocol:          proto,
		ResolveCredential: resolveCred,
		WatchSink:         watch,
	})
	if err != nil {
		t.Fatalf("NewSessionCore: %v", err)
	}

	ic := interaction.NewInteractionChannel(core, nil)
	wg := collaboration.NewDependencyWaitGraph()
	wg.SetNotifyHook(core.NotifyStateChange)

	h := &testExecutionHost{
		t:            t,
		dir:          dir,
		core:         core,
		interactions: ic,
		waitGraph:    wg,
		proto:        proto,
		watch:        watch,
		drivers:      make(map[string]*ConversationTurnDriver),
		idleB:        scheduler.NewBroadcaster(),
	}
	h.compactor = NewConversationCompactor(h.OnIdleChange)

	t.Cleanup(func() {
		// Abort all drivers first, then close compactor, interaction channel, core, journal.
		h.mu.Lock()
		drvs := make([]*ConversationTurnDriver, 0, len(h.drivers))
		for _, drv := range h.drivers {
			drvs = append(drvs, drv)
		}
		h.mu.Unlock()
		for _, drv := range drvs {
			_ = drv.AbortForClose(context.Background())
		}
		h.compactor.Close()
		ic.Close()
		core.FinalizeClosed()
		_ = j.Close()
	})

	stamp := util.NowISO()
	mainConv := map[string]any{
		"conversationId":  "main",
		"parentId":        nil,
		"depth":           uint64(0),
		"remainingDepth":  uint64(3),
		"maxDepthCeiling": uint64(3),
		"profileKey":      "root",
		"createdBy":       map[string]any{"kind": "host"},
		"retention":       string(definitions.RetentionPersistent),
		"lifecycle":       string(records.LifecycleIdle),
		"activeTurnId":    nil,
		"activeBranchId":  "b1",
		"toolPool": map[string]any{
			"mode":  "locked",
			"tools": toolNames,
		},
		"activeBinding": map[string]any{
			"model":        "p/m1",
			"allowAskUser": opts.allowAskUser,
			"loadedSkills": []string{},
		},
		"stagedEvents": []any{},
		"messageCount": uint64(0),
		"createdAt":    stamp,
		"updatedAt":    stamp,
	}

	metaRec := records.SessionMetaRecord{
		SessionID:                "sess-exec",
		SchemaVersion:            records.SessionSchemaVersion,
		RootConversationID:       "main",
		RootProfileID:            "root",
		ForegroundConversationID: "main",
		MaxSessionTokens:         opts.maxSessionTokens,
		CreatedAt:                stamp,
		UpdatedAt:                stamp,
	}

	seedMap := map[string]any{
		records.SessionMetaKey:          map[string]any{"rootProfileId": "root"},
		records.ConversationKey("main"): mainConv,
	}
	seeds := surface.ExtractActiveBranchSeeds(seedMap, "root", nil)
	implInfo, err := surface.ComputeImplementationHash(snap, seeds)
	if err != nil {
		t.Fatalf("ComputeImplementationHash: %v", err)
	}

	if err := core.WithState(t.Context(), func(st *host.SessionState) error {
		_, err := core.CommitWithTimelineLocked(st, []storage.Change{
			{ID: records.SessionMetaKey, Value: metaRec},
			{ID: records.ConversationKey("main"), Value: mainConv},
			{ID: records.BindingKey, Value: records.BindingRecord{
				BoundHash:     implInfo.Hash,
				AvailableHash: implInfo.Hash,
				BoundAt:       stamp,
			}},
		}, host.CommitOptions{InitialBranchID: "b1", SkipBindingSync: true})
		if err != nil {
			return err
		}
		_, err = core.RefreshImplementationInfoLocked(st)
		return err
	}); err != nil {
		t.Fatalf("bootstrap session: %v", err)
	}

	return h
}
