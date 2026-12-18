package session

import (
	"context"
	stderrors "errors"
	"io"
	"path/filepath"
	"sync"
	"testing"

	"github.com/LordCasser/solaris-agent/go/v2/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/llm/wire"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/host"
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
		return textReplyStream("ok-reply", 30, 10), nil
	}
	return h(ctx, req)
}

func (p *scriptProtocol) Push(h ...streamHandler) {
	p.mu.Lock()
	p.handlers = append(p.handlers, h...)
	p.mu.Unlock()
}

func (p *scriptProtocol) RequestCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.requests)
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

func blockingStreamHandler(started chan<- struct{}, release <-chan struct{}, reply string) streamHandler {
	return func(ctx context.Context, _ wire.ModelRequest) (wire.ModelStream, error) {
		if started != nil {
			select {
			case started <- struct{}{}:
			default:
			}
		}
		select {
		case <-release:
			return textReplyStream(reply, 25, 10), nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

// ==================== Test Session Harness ====================

type testSessionEnv struct {
	t            *testing.T
	dir          string
	journalPath  string
	indexDir     string
	artifactsDir string
	sessionID    string
	proto        *scriptProtocol
	surface      *surface.HostSurfaceSnapshot
	session      *Session
}

type testSessionOpts struct {
	sessionID        string
	handlers         []streamHandler
	bindingFallback  *surface.BindingFallbackPolicy
	rootProfileOpts  func(*definitions.ProfileOptions)
	extraProfiles    []*definitions.ProfileDefinition
	extraTools       []*definitions.ToolDefinition
	extraModels      []map[string]any
	acquireLock      bool
	onClosing        func()
	onClosed         func()
	maxOpenChildren  int
	maxSessionTokens *uint64
	initialMeta      map[string]any
}

func buildTestSurface(t *testing.T, opts testSessionOpts) *surface.HostSurfaceSnapshot {
	t.Helper()
	boolTrue := true

	echoTool, err := definitions.DefineTool(definitions.ToolOptions{
		Name:        "echo_tool",
		Description: "Echo test tool",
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

	defTool, err := definitions.DefineTool(definitions.ToolOptions{
		Name:        "deferred_tool",
		Description: "Deferred test tool",
		Delivery:    definitions.ToolDeliveryDeferred,
		Parameters: map[string]any{
			"type":       "object",
			"properties": map[string]any{},
		},
		Execute: func(_ context.Context, _ any, _ definitions.ToolContext) (any, error) {
			return map[string]any{"ok": true}, nil
		},
	})
	if err != nil {
		t.Fatalf("DefineTool deferred_tool: %v", err)
	}

	allTools := []*definitions.ToolDefinition{echoTool, defTool}
	allTools = append(allTools, opts.extraTools...)

	maxOpen := opts.maxOpenChildren
	if maxOpen <= 0 {
		maxOpen = 4
	}

	rootOpts := definitions.ProfileOptions{
		ID:           "root",
		Instructions: "Root system instructions.",
		InstructionPresets: map[string]string{
			"strict": "Strict mode instructions.",
		},
		Models: definitions.ProfileModelsOptions{
			Default: "p/m1",
			Allowed: []string{"p/m1", "p/m2", "p/m3"},
		},
		Tools:         []string{"echo_tool", "deferred_tool"},
		DeferredTools: []string{"deferred_tool"},
		ToolPool: &definitions.ToolPoolConfig{
			Mode:   definitions.ToolPoolDynamic,
			Groups: []string{"grp_a", "grp_b"},
		},
		Delegation: &definitions.DelegationOptions{
			AllowedProfiles:    []string{"worker", "ephemeral_worker", "quota_worker"},
			MaxDepth:           3,
			MaxOpenChildren:    uint32(maxOpen),
			DefaultRetention:   definitions.RetentionPersistent,
			AllowCommunication: &boolTrue,
			AllowConfigure:     &boolTrue,
		},
		TaskBoard: &definitions.TaskBoardConfig{
			Visibility: definitions.TaskBoardVisibilityTree,
		},
		Knowledge: &definitions.KnowledgeOptions{
			AllowedSkills: []string{"sk_a", "sk_b"},
		},
		HumanInteraction: &definitions.HumanInteractionOptions{
			AllowAskUser: true,
		},
		Limits: definitions.ProfileLimits{
			MaxSessionTokens: opts.maxSessionTokens,
		},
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
		Instructions: "Worker instructions.",
		Models: definitions.ProfileModelsOptions{
			Default: "p/m1",
			Allowed: []string{"p/m1", "p/m2", "p/m3"},
		},
		Tools: []string{"echo_tool"},
		Delegation: &definitions.DelegationOptions{
			AllowedProfiles:    []string{"worker", "ephemeral_worker"},
			MaxDepth:           2,
			MaxOpenChildren:    2,
			DefaultRetention:   definitions.RetentionPersistent,
			AllowCommunication: &boolTrue,
			AllowConfigure:     &boolTrue,
		},
	})
	if err != nil {
		t.Fatalf("DefineProfile worker: %v", err)
	}

	ephProf, err := definitions.DefineProfile(definitions.ProfileOptions{
		ID:           "ephemeral_worker",
		Instructions: "Ephemeral worker instructions.",
		Retention:    definitions.RetentionEphemeral,
		Models: definitions.ProfileModelsOptions{
			Default: "p/m1",
			Allowed: []string{"p/m1", "p/m2"},
		},
		Tools: []string{"echo_tool"},
	})
	if err != nil {
		t.Fatalf("DefineProfile ephemeral_worker: %v", err)
	}

	lowQuota := uint64(50)
	quotaProf, err := definitions.DefineProfile(definitions.ProfileOptions{
		ID:           "quota_worker",
		Instructions: "Quota-limited worker.",
		Models: definitions.ProfileModelsOptions{
			Default: "p/m1",
			Allowed: []string{"p/m1", "p/m2"},
		},
		Tools: []string{"echo_tool"},
		Limits: definitions.ProfileLimits{
			MaxSessionTokens: &lowQuota,
		},
	})
	if err != nil {
		t.Fatalf("DefineProfile quota_worker: %v", err)
	}

	profiles := []*definitions.ProfileDefinition{rootProf, workerProf, ephProf, quotaProf}
	profiles = append(profiles, opts.extraProfiles...)

	models := []any{
		map[string]any{
			"id":               "m1",
			"contextTokens":    uint64(32_768),
			"maxOutputTokens":  uint64(2_048),
			"reasoningEfforts": []any{"low", "medium"},
			"inputModalities":  []any{"text", "image"},
		},
		map[string]any{
			"id":               "m2",
			"contextTokens":    uint64(65_536),
			"maxOutputTokens":  uint64(4_096),
			"reasoningEfforts": []any{"low", "medium", "high"},
			"inputModalities":  []any{"text", "image"},
		},
		map[string]any{
			"id":              "m3",
			"contextTokens":   uint64(32_768),
			"maxOutputTokens": uint64(1_024),
		},
	}
	for _, em := range opts.extraModels {
		models = append(models, em)
	}

	provider := map[string]any{
		"id":      "p",
		"type":    "chat-completions",
		"baseUrl": "https://example.invalid/v1",
		"auth": map[string]any{
			"scheme":        "bearer",
			"credentialRef": "api-key",
		},
		"models": models,
	}

	snap, err := surface.BuildSurfaceSnapshot(surface.BuildSurfaceOptions{
		Generation:      1,
		Providers:       []map[string]any{provider},
		Profiles:        profiles,
		RegisteredTools: allTools,
		Skills: []definitions.SkillDefinition{
			{ID: "sk_a", Name: "Skill A", Description: "Skill A desc", Body: "Skill A body"},
			{ID: "sk_b", Name: "Skill B", Description: "Skill B desc", Body: "Skill B body"},
		},
	})
	if err != nil {
		t.Fatalf("BuildSurfaceSnapshot: %v", err)
	}
	return snap
}

func newTestSessionEnv(t *testing.T, opts testSessionOpts) *testSessionEnv {
	t.Helper()
	sid := opts.sessionID
	if sid == "" {
		sid = "sess-test"
	}
	dir := t.TempDir()
	jPath := filepath.Join(dir, "journal.jsonl")
	idxDir := filepath.Join(dir, "index")
	artDir := filepath.Join(dir, "artifacts")

	var volLock *storage.VolumeLock
	if opts.acquireLock {
		var err error
		volLock, err = storage.AcquireLock(dir, "session.lock", storage.LockScopeSession, sid, true)
		if err != nil {
			t.Fatalf("AcquireLock: %v", err)
		}
	}

	snap := buildTestSurface(t, opts)
	j, err := storage.OpenJournal(jPath, storage.JournalOpenOptions{
		SessionID:    sid,
		ArtifactsDir: artDir,
		IndexDir:     idxDir,
	})
	if err != nil {
		t.Fatalf("OpenJournal: %v", err)
	}

	// Bootstrap valid v7 session timeline + root conversation + binding + initial safe point.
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
		"activeBranchId":  "branch-main",
		"toolPool": map[string]any{
			"mode":          string(definitions.ToolPoolDynamic),
			"allowedTools":  []any{"echo_tool", "deferred_tool"},
			"allowedGroups": []any{"grp_a", "grp_b"},
		},
		"activeBinding": map[string]any{
			"model":        "p/m1",
			"allowAskUser": true,
			"loadedSkills": []any{},
		},
		"stagedEvents": []any{},
		"messageCount": uint64(0),
		"createdAt":    stamp,
		"updatedAt":    stamp,
	}
	meta := map[string]any{
		"sessionId":                sid,
		"schemaVersion":            records.SessionSchemaVersion,
		"rootProfileId":            "root",
		"rootConversationId":       "main",
		"foregroundConversationId": "main",
		"createdAt":                stamp,
		"updatedAt":                stamp,
	}
	if opts.initialMeta != nil {
		meta["metadata"] = cloneMap(opts.initialMeta)
	}
	if opts.maxSessionTokens != nil {
		meta["maxSessionTokens"] = *opts.maxSessionTokens
	}

	node0, err := records.NewTimelineNode("node-0", nil, 1, "")
	if err != nil {
		t.Fatalf("NewTimelineNode: %v", err)
	}
	branch0, err := records.NewBranch("branch-main", "node-0", "node-0", 1)
	if err != nil {
		t.Fatalf("NewBranch: %v", err)
	}
	cur0 := records.CurrentMarker{BranchID: "branch-main", Head: "node-0"}
	pt0, err := records.NewSafePoint("pt-start", "node-0", records.PointKindSessionStart)
	if err != nil {
		t.Fatalf("NewSafePoint: %v", err)
	}

	bootstrapWS := map[string]any{
		records.SessionMetaKey:          meta,
		records.ConversationKey("main"): mainConv,
	}
	seeds := surface.ExtractActiveBranchSeeds(bootstrapWS, "root", nil)
	implInfo, err := surface.ComputeImplementationHash(snap, seeds)
	if err != nil {
		t.Fatalf("ComputeImplementationHash: %v", err)
	}

	if _, err := j.Append([]storage.Change{
		{ID: records.NodePrefix + "node-0", Value: node0},
		{ID: records.BranchPrefix + "branch-main", Value: branch0},
		{ID: records.CurrentKey, Value: cur0},
		{ID: records.PointPrefix + "pt-start", Value: pt0},
		{ID: records.SessionMetaKey, Value: meta},
		{ID: records.ConversationKey("main"), Value: mainConv},
		{ID: records.BindingKey, Value: records.BindingRecord{BoundHash: implInfo.Hash, BoundAt: stamp}},
	}); err != nil {
		t.Fatalf("bootstrap Append: %v", err)
	}

	policy := surface.DefaultBindingFallbackPolicy()
	if opts.bindingFallback != nil {
		policy = *opts.bindingFallback
	}
	proto := newScriptProtocol(opts.handlers...)

	sess, err := NewSession(SessionConfig{
		CoreConfig: host.SessionCoreConfig{
			SessionID:         sid,
			DataDir:           dir,
			ArtifactsDir:      artDir,
			Journal:           j,
			Surface:           snap,
			BindingFallback:   policy,
			Protocol:          proto,
			ResolveCredential: func(context.Context, string) (string, error) { return "secret-key", nil },
		},
		Lock:      volLock,
		OnClosing: opts.onClosing,
		OnClosed:  opts.onClosed,
	})
	if err != nil {
		t.Fatalf("NewSession: %v", err)
	}

	env := &testSessionEnv{
		t:            t,
		dir:          dir,
		journalPath:  jPath,
		indexDir:     idxDir,
		artifactsDir: artDir,
		sessionID:    sid,
		proto:        proto,
		surface:      snap,
		session:      sess,
	}
	t.Cleanup(func() {
		_ = sess.Close(context.Background())
	})
	return env
}

func assertServiceErr(t *testing.T, err error, wantCode string, wantStatus int) *errors.ServiceError {
	t.Helper()
	if err == nil {
		t.Fatalf("expected ServiceError(%s, %d), got nil", wantCode, wantStatus)
	}
	var se *errors.ServiceError
	if !stderrors.As(err, &se) {
		t.Fatalf("expected *errors.ServiceError(%s, %d), got %T: %v", wantCode, wantStatus, err, err)
	}
	if se.Code != wantCode || se.Status != wantStatus {
		t.Fatalf("expected ServiceError(%s, %d), got (%s, %d) details=%v", wantCode, wantStatus, se.Code, se.Status, se.Details)
	}
	return se
}
