package server

import (
	"context"
	stderrors "errors"
	"io"
	"os"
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
	"github.com/LordCasser/solaris-agent/go/v2/internal/llm/wire"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/host"
	"github.com/LordCasser/solaris-agent/go/v2/internal/session"
	"github.com/LordCasser/solaris-agent/go/v2/internal/storage"
	"github.com/LordCasser/solaris-agent/go/v2/internal/surface"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

// ==================== Shared Test Fixtures ====================

type testMockStream struct {
	events []wire.ModelEvent
	idx    int
}

func (s *testMockStream) Next(ctx context.Context) (wire.ModelEvent, error) {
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

func (s *testMockStream) Close() error { return nil }

type testScriptProtocol struct {
	mu       sync.Mutex
	handlers []func(context.Context, wire.ModelRequest) (wire.ModelStream, error)
}

func (p *testScriptProtocol) Stream(ctx context.Context, req wire.ModelRequest) (wire.ModelStream, error) {
	p.mu.Lock()
	var fn func(context.Context, wire.ModelRequest) (wire.ModelStream, error)
	if len(p.handlers) > 0 {
		fn = p.handlers[0]
		p.handlers = p.handlers[1:]
	}
	p.mu.Unlock()
	if fn != nil {
		return fn(ctx, req)
	}
	return simpleTextStream("ok"), nil
}

func simpleTextStream(text string) wire.ModelStream {
	inTok := uint64(20)
	outTok := uint64(8)
	return &testMockStream{
		events: []wire.ModelEvent{
			{Kind: wire.EventTextDelta, Text: text},
			{
				Kind:        wire.EventDone,
				Text:        text,
				Blocks:      []map[string]any{{"type": "text", "text": text}},
				StopReason:  "stop",
				Usage:       &wire.Usage{Input: &inTok, Output: &outTok},
				FinalFields: []string{"input", "output"},
			},
		},
	}
}

func baseProviders() []map[string]any {
	return []map[string]any{
		{
			"id":      "p",
			"type":    "chat-completions",
			"baseUrl": "https://api.example.invalid/v1",
			"auth": map[string]any{
				"scheme":        "bearer",
				"credentialRef": "api-key",
			},
			"models": []any{
				map[string]any{
					"id":               "m1",
					"contextTokens":    uint64(32_768),
					"maxOutputTokens":  uint64(2_048),
					"reasoningEfforts": []any{"low", "medium"},
				},
				map[string]any{
					"id":               "m2",
					"contextTokens":    uint64(65_536),
					"maxOutputTokens":  uint64(4_096),
					"reasoningEfforts": []any{"low", "medium", "high"},
				},
				map[string]any{
					"id":               "single_tier",
					"contextTokens":    uint64(32_768),
					"maxOutputTokens":  uint64(2_048),
					"reasoningEfforts": []any{"medium"},
				},
			},
		},
	}
}

func mustDefineEchoTool(t *testing.T, name string, tag string) *definitions.ToolDefinition {
	t.Helper()
	td, err := definitions.DefineTool(definitions.ToolOptions{
		Name:        name,
		Description: "Echo tool " + name,
		Parameters: map[string]any{
			"type":       "object",
			"properties": map[string]any{"x": map[string]any{"type": "string"}},
		},
		Execute: func(_ context.Context, args any, _ definitions.ToolContext) (any, error) {
			return map[string]any{"tag": tag, "args": args}, nil
		},
	})
	if err != nil {
		t.Fatalf("DefineTool(%s): %v", name, err)
	}
	return td
}

func baseProfiles(t *testing.T) []*definitions.ProfileDefinition {
	t.Helper()
	boolTrue := true
	rootProf, err := definitions.DefineProfile(definitions.ProfileOptions{
		ID:           "root",
		Instructions: "Root profile instructions.",
		InstructionPresets: map[string]string{
			"brief": "Be brief.",
		},
		Models: definitions.ProfileModelsOptions{
			Default: "p/m1",
			Allowed: []string{"p/m1", "p/m2", "p/single_tier"},
		},
		Tools: []string{"echo_tool"},
		ToolPool: &definitions.ToolPoolConfig{
			Mode:   definitions.ToolPoolDynamic,
			Groups: []string{"ext:*"},
		},
		Delegation: &definitions.DelegationOptions{
			AllowedProfiles:    []string{"worker", "ephemeral_worker"},
			MaxDepth:           2,
			MaxOpenChildren:    4,
			DefaultRetention:   definitions.RetentionPersistent,
			AllowCommunication: &boolTrue,
			AllowConfigure:     &boolTrue,
		},
		Knowledge: &definitions.KnowledgeOptions{
			AllowedSkills: []string{"domain/*"},
		},
		TaskBoard: &definitions.TaskBoardConfig{},
	})
	if err != nil {
		t.Fatalf("DefineProfile root: %v", err)
	}

	workerProf, err := definitions.DefineProfile(definitions.ProfileOptions{
		ID:           "worker",
		Instructions: "Worker instructions.",
		Models: definitions.ProfileModelsOptions{
			Default: "p/m1",
			Allowed: []string{"p/m1", "p/m2"},
		},
		Tools: []string{"echo_tool"},
		Knowledge: &definitions.KnowledgeOptions{
			AllowedSkills: []string{"ops/*"},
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
		Knowledge: &definitions.KnowledgeOptions{
			AllowedSkills: []string{"domain/*"},
		},
	})
	if err != nil {
		t.Fatalf("DefineProfile ephemeral_worker: %v", err)
	}

	return []*definitions.ProfileDefinition{rootProf, workerProf, ephProf}
}

func baseServerOptions(t *testing.T, dir string) AgentServerOptions {
	t.Helper()
	return AgentServerOptions{
		DataDir:         dir,
		Providers:       baseProviders(),
		Profiles:        baseProfiles(t),
		RegisteredTools: []*definitions.ToolDefinition{mustDefineEchoTool(t, "echo_tool", "v1")},
		ResolveCredential: func(context.Context, string) (string, error) {
			return "test-secret", nil
		},
		Protocol: &testScriptProtocol{},
	}
}

type fakeMCPClient struct {
	closed atomic.Bool
}

func (c *fakeMCPClient) ListTools(context.Context, string) (*definitions.MCPToolPage, error) {
	return &definitions.MCPToolPage{}, nil
}

func (c *fakeMCPClient) CallTool(_ context.Context, name string, args map[string]any) (*definitions.MCPCallResult, error) {
	if name == "boom" {
		return &definitions.MCPCallResult{
			IsError: true,
			Content: []definitions.MCPContent{{Type: "text", Text: "mcp-upstream-boom"}},
		}, nil
	}
	return &definitions.MCPCallResult{
		Content: []definitions.MCPContent{{Type: "text", Text: "ok:" + name}},
	}, nil
}

func (c *fakeMCPClient) Close(context.Context) error {
	c.closed.Store(true)
	return nil
}

type fakeMCPConnector struct {
	conn   *definitions.MCPConnection
	called atomic.Int32
}

func (fc *fakeMCPConnector) Connect(context.Context, *definitions.MCPToolSource) (*definitions.MCPConnection, error) {
	fc.called.Add(1)
	return fc.conn, nil
}

// ==================== Startup Validation, MCP & Dual Lock Scope Tests ====================

func TestCreateAgentServerValidationLayoutMismatchAndMCP(t *testing.T) {
	ctx := t.Context()

	// 1. Empty DataDir -> 400 invalid-server-config.
	opts := baseServerOptions(t, "   ")
	if _, err := CreateAgentServer(ctx, opts); !errors.IsCode(err, "invalid-server-config") {
		t.Fatalf("expected invalid-server-config for blank dataDir, got %v", err)
	}

	// 2. Invalid StorageOptions fails synchronously with ZERO disk touch.
	badDir := filepath.Join(t.TempDir(), "never-created")
	badOpts := baseServerOptions(t, badDir)
	badOpts.Storage = &storage.StorageOptions{
		LockFile: "CON", // Windows reserved device name
	}
	_, err := CreateAgentServer(ctx, badOpts)
	if se, ok := errors.AsServiceError(err); !ok || se.Code != "invalid-server-config" || se.Status != 400 {
		t.Fatalf("expected 400 invalid-server-config, got %v", err)
	}
	if _, statErr := os.Stat(badDir); !stderrors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("invalid storage config must not create dataDir, statErr=%v", statErr)
	}

	// 3. Mutually exclusive Skills + SkillLoader -> 400 invalid-server-config (even when Skills is empty with HasSkills=true).
	loader, err := surface.CreateSkillLoader(surface.SkillLoaderOptions{})
	if err != nil {
		t.Fatalf("CreateSkillLoader: %v", err)
	}
	defer func() { _ = loader.Close(ctx) }()

	exclOpts := baseServerOptions(t, t.TempDir())
	exclOpts.SkillLoader = loader
	exclOpts.HasSkills = true
	if _, err := CreateAgentServer(ctx, exclOpts); !errors.IsCode(err, "invalid-server-config") {
		t.Fatalf("expected 400 invalid-server-config for Skills+SkillLoader, got %v", err)
	}

	// 4. Unbound MCPToolSource with nil Connection and nil Connector -> 400 unsupported-capability { capability: "mcp" }.
	mcpSrcUnbound, err := definitions.DefineMCPTools(definitions.MCPToolSourceOptions{
		Command:    []string{"fake-mcp"},
		NamePrefix: "ext",
	})
	if err != nil {
		t.Fatalf("DefineMCPTools: %v", err)
	}
	mcpUnboundDir := filepath.Join(t.TempDir(), "mcp-unbound")
	mcpUnboundOpts := baseServerOptions(t, mcpUnboundDir)
	mcpUnboundOpts.MCPSources = []*definitions.MCPToolSource{mcpSrcUnbound}
	_, err = CreateAgentServer(ctx, mcpUnboundOpts)
	if se, ok := errors.AsServiceError(err); !ok || se.Code != "unsupported-capability" || se.Status != 400 || se.Details["capability"] != "mcp" {
		t.Fatalf("expected 400 unsupported-capability {capability: mcp}, got %v", err)
	}
	if _, statErr := os.Stat(mcpUnboundDir); !stderrors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("unbound MCP rejection must not create dataDir")
	}

	// 5. Connected MCPToolSource via Connector registers tools, survives startup, and closes on AgentServer.Close.
	mcpClient := &fakeMCPClient{}
	mcpConn := &definitions.MCPConnection{
		ServerID: "fake-srv",
		Client:   mcpClient,
		Tools: []definitions.MCPToolListing{
			{Name: "ping", Description: "Ping", InputSchema: map[string]any{"type": "object"}},
			{Name: "boom", Description: "Boom", InputSchema: map[string]any{"type": "object"}},
		},
	}
	connector := &fakeMCPConnector{conn: mcpConn}
	mcpSrc, err := definitions.DefineMCPTools(definitions.MCPToolSourceOptions{
		Command:    []string{"fake-mcp"},
		NamePrefix: "ext",
		Connector:  connector,
	})
	if err != nil {
		t.Fatalf("DefineMCPTools: %v", err)
	}
	mcpDir := t.TempDir()
	mcpOpts := baseServerOptions(t, mcpDir)
	mcpOpts.MCPSources = []*definitions.MCPToolSource{mcpSrc}
	// Reference the MCP tool directly on root profile to prove dry-run allows MCP-supplied tools!
	mcpOpts.Profiles[0].Tools = append(mcpOpts.Profiles[0].Tools, "ext_ping")

	srv, err := CreateAgentServer(ctx, mcpOpts)
	if err != nil {
		t.Fatalf("CreateAgentServer with MCP: %v", err)
	}
	if connector.called.Load() != 1 {
		t.Fatalf("expected Connector.Connect called once, got %d", connector.called.Load())
	}
	tools, err := srv.ListTools(&surface.ToolListFilter{Kind: "mcp"})
	if err != nil || len(tools) != 2 {
		t.Fatalf("expected 2 MCP tools, got %d (err=%v)", len(tools), err)
	}
	if mcpClient.closed.Load() {
		t.Fatalf("MCP client must remain open until AgentServer.Close")
	}
	if err := srv.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if !mcpClient.closed.Load() {
		t.Fatalf("AgentServer.Close MUST close managed MCP connections")
	}

	// 6. Storage layout mismatch detection (both directions) releases volume lock cleanly.
	mismatchDir := t.TempDir()
	flatSessions := filepath.Join(mismatchDir, "sessions")
	if err := os.MkdirAll(flatSessions, 0o700); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	if err := os.WriteFile(filepath.Join(flatSessions, "legacy.jsonl"), []byte("{}\n"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	_, err = CreateAgentServer(ctx, baseServerOptions(t, mismatchDir))
	if se, ok := errors.AsServiceError(err); !ok || se.Code != "storage-layout-mismatch" || se.Status != 409 {
		t.Fatalf("expected 409 storage-layout-mismatch, got %v", err)
	}
	// Volume lock MUST have been released so opening with matching flat layout immediately succeeds!
	flatOpts := baseServerOptions(t, mismatchDir)
	flatOpts.Storage = &storage.StorageOptions{Layout: storage.LayoutFlat}
	flatSrv, err := CreateAgentServer(ctx, flatOpts)
	if err != nil {
		t.Fatalf("matching flat layout after mismatch should succeed (lock released), got %v", err)
	}
	if err := flatSrv.Close(ctx); err != nil {
		t.Fatalf("flatSrv.Close: %v", err)
	}
}

func TestDualLockScopeVolumeAndSession(t *testing.T) {
	ctx := t.Context()

	// Volume scope: second server on same dataDir -> 409 volume-already-open; succeeds after Close.
	volDir := t.TempDir()
	s1, err := CreateAgentServer(ctx, baseServerOptions(t, volDir))
	if err != nil {
		t.Fatalf("CreateAgentServer s1: %v", err)
	}
	_, err = CreateAgentServer(ctx, baseServerOptions(t, volDir))
	if se, ok := errors.AsServiceError(err); !ok || se.Code != "volume-already-open" || se.Status != 409 {
		t.Fatalf("expected 409 volume-already-open, got %v", err)
	}
	if err := s1.Close(ctx); err != nil {
		t.Fatalf("s1.Close: %v", err)
	}
	s2, err := CreateAgentServer(ctx, baseServerOptions(t, volDir))
	if err != nil {
		t.Fatalf("second server after Close must succeed, got %v", err)
	}
	_ = s2.Close(ctx)

	// Session scope: two servers share same dataDir concurrently on distinct sessions,
	// collide with 409 session-already-open on same session, and hand over cleanly on Session.Close!
	sessDir := t.TempDir()
	optA := baseServerOptions(t, sessDir)
	optA.Storage = &storage.StorageOptions{LockScope: storage.LockScopeSession}
	optB := baseServerOptions(t, sessDir)
	optB.Storage = &storage.StorageOptions{LockScope: storage.LockScopeSession}

	srvA, err := CreateAgentServer(ctx, optA)
	if err != nil {
		t.Fatalf("srvA: %v", err)
	}
	defer func() { _ = srvA.Close(ctx) }()

	srvB, err := CreateAgentServer(ctx, optB)
	if err != nil {
		t.Fatalf("srvB: %v", err)
	}
	defer func() { _ = srvB.Close(ctx) }()

	sess1, err := srvA.CreateSession(ctx, CreateSessionOptions{SessionID: "sess-a"})
	if err != nil {
		t.Fatalf("srvA.CreateSession: %v", err)
	}
	sess2, err := srvB.CreateSession(ctx, CreateSessionOptions{SessionID: "sess-b"})
	if err != nil {
		t.Fatalf("srvB.CreateSession: %v", err)
	}
	defer func() { _ = sess2.Close(ctx) }()

	if _, err := srvB.OpenSession(ctx, "sess-a", OpenSessionOptions{}); !errors.IsCode(err, "session-already-open") {
		t.Fatalf("expected 409 session-already-open across servers, got %v", err)
	}

	if err := sess1.Close(ctx); err != nil {
		t.Fatalf("sess1.Close: %v", err)
	}
	takeover, err := srvB.OpenSession(ctx, "sess-a", OpenSessionOptions{})
	if err != nil {
		t.Fatalf("srvB takeover after sess1.Close failed: %v", err)
	}
	_ = takeover.Close(ctx)
}

// ==================== CreateSession, OpenSession, Coalescing, Cancel & APFS Tests ====================

func TestCreateSessionValidationAndGoldenG1(t *testing.T) {
	ctx := t.Context()
	srv, err := CreateAgentServer(ctx, baseServerOptions(t, t.TempDir()))
	if err != nil {
		t.Fatalf("CreateAgentServer: %v", err)
	}
	defer func() { _ = srv.Close(ctx) }()

	// Reject ephemeral root profile with 400 invalid-input.
	_, err = srv.CreateSession(ctx, CreateSessionOptions{
		SessionID: "eph-root",
		ProfileID: "ephemeral_worker",
	})
	if se, ok := errors.AsServiceError(err); !ok || se.Code != "invalid-input" || se.Status != 400 {
		t.Fatalf("expected 400 invalid-input for ephemeral root profile, got %v", err)
	}

	// Golden G1: single-tier effort model with unset profile DefaultEffort leaves effort omitted!
	sess, err := srv.CreateSession(ctx, CreateSessionOptions{
		SessionID:         "g1-sess",
		Model:             "p/single_tier",
		HasModel:          true,
		InstructionPreset: "brief",
		Metadata:          map[string]any{"env": "test"},
	})
	if err != nil {
		t.Fatalf("CreateSession g1: %v", err)
	}
	defer func() { _ = sess.Close(ctx) }()

	view, err := sess.View()
	if err != nil {
		t.Fatalf("View: %v", err)
	}
	if view.SchemaVersion != records.SessionSchemaVersion || view.RootConversationID != "main" || !view.Compatible {
		t.Fatalf("unexpected view: %+v", view)
	}
	if len(view.Conversations) != 1 {
		t.Fatalf("expected 1 root conversation, got %d", len(view.Conversations))
	}
	if view.Conversations[0]["effort"] != nil {
		t.Fatalf("Golden G1 violation: single-tier model must NOT auto-bind effort on birth, got %v", view.Conversations[0]["effort"])
	}
	// Check stagedEvents == [] in workingSet.
	st, unlock := sess.LockStateRaw()
	conv := st.GetConversation("main")
	unlock()
	if staged, ok := conv["stagedEvents"].([]any); !ok || len(staged) != 0 {
		t.Fatalf("expected stagedEvents: [], got %#v", conv["stagedEvents"])
	}

	// Duplicate session ID -> 409 session-already-exists.
	if _, err := srv.CreateSession(ctx, CreateSessionOptions{SessionID: "g1-sess"}); !errors.IsCode(err, "session-already-exists") {
		t.Fatalf("expected 409 session-already-exists, got %v", err)
	}
}

func TestOpenSessionConcurrentConvergenceCancelAndColdDrift(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	opts := baseServerOptions(t, dir)
	opts.Storage = &storage.StorageOptions{LockScope: storage.LockScopeSession}

	srv, err := CreateAgentServer(ctx, opts)
	if err != nil {
		t.Fatalf("CreateAgentServer: %v", err)
	}

	s, err := srv.CreateSession(ctx, CreateSessionOptions{SessionID: "conv-open"})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	if err := s.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// 1. 8-way concurrent double-open converges cleanly onto the EXACT SAME *session.Session pointer!
	const N = 8
	results := make([]*session.Session, N)
	errs := make([]error, N)
	var wg sync.WaitGroup
	startCh := make(chan struct{})
	for i := range N {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-startCh
			results[idx], errs[idx] = srv.OpenSession(ctx, "conv-open", OpenSessionOptions{})
		}(i)
	}
	close(startCh)
	wg.Wait()

	for i := range N {
		if errs[i] != nil {
			t.Fatalf("concurrent OpenSession[%d] failed: %v", i, errs[i])
		}
		if results[i] != results[0] {
			t.Fatalf("concurrent OpenSession[%d] returned distinct handle (%p vs %p)", i, results[i], results[0])
		}
	}
	if err := results[0].Close(ctx); err != nil {
		t.Fatalf("Close converged session: %v", err)
	}

	// 2. Pre-cancelled OpenSession returns 499 cancelled and releases lock immediately.
	cancelCtx, cancel := context.WithCancel(ctx)
	cancel()
	_, err = srv.OpenSession(cancelCtx, "conv-open", OpenSessionOptions{})
	if se, ok := errors.AsServiceError(err); !ok || se.Code != "cancelled" || se.Status != 499 {
		t.Fatalf("expected 499 cancelled, got %v", err)
	}
	// Immediate follow-up open succeeds with zero 409 session-already-open!
	reopened, err := srv.OpenSession(ctx, "conv-open", OpenSessionOptions{})
	if err != nil {
		t.Fatalf("OpenSession after cancelled open must succeed, got %v", err)
	}
	_ = reopened.Close(ctx)

	// 3. Schema v6 rejection -> 409 session-schema-unsupported { found: 6, supported: 7 }.
	v6Dir := filepath.Join(dir, "sessions", "old-v6")
	if err := os.MkdirAll(v6Dir, 0o700); err != nil {
		t.Fatalf("MkdirAll v6: %v", err)
	}
	v6Line := `{"version":1,"seq":1,"changes":[{"id":"session:meta","value":{"schemaVersion":6,"sessionId":"old-v6","rootProfileId":"root","rootConversationId":"main","foregroundConversationId":"main","createdAt":"2026-01-01T00:00:00.000Z","updatedAt":"2026-01-01T00:00:00.000Z"}}]}` + "\n"
	if err := os.WriteFile(filepath.Join(v6Dir, "journal.jsonl"), []byte(v6Line), 0o600); err != nil {
		t.Fatalf("WriteFile v6: %v", err)
	}
	_, err = srv.OpenSession(ctx, "old-v6", OpenSessionOptions{})
	if se, ok := errors.AsServiceError(err); !ok || se.Code != "session-schema-unsupported" || se.Status != 409 {
		t.Fatalf("expected 409 session-schema-unsupported, got %v", err)
	} else if se.Details["supported"] != records.SessionSchemaVersion {
		t.Fatalf("expected supported=7, got %#v", se.Details)
	}

	if err := srv.Close(ctx); err != nil {
		t.Fatalf("srv.Close: %v", err)
	}

	// 4. Cold-open with invalid/panicking custom BindingFallbackFn:
	//    MUST NOT fail OpenSession — marks compatible=false + coldOpenDrifted=true so
	//    read-only inspection and Cancel remain usable!
	driftDir := t.TempDir()
	srv1, err := CreateAgentServer(ctx, baseServerOptions(t, driftDir))
	if err != nil {
		t.Fatalf("srv1: %v", err)
	}
	sDrift, err := srv1.CreateSession(ctx, CreateSessionOptions{
		SessionID: "drifted",
		Model:     "p/m2",
		HasModel:  true,
	})
	if err != nil {
		t.Fatalf("CreateSession drifted: %v", err)
	}
	_ = sDrift.Close(ctx)
	_ = srv1.Close(ctx)

	// Reopen server without p/m2 AND with a panicking custom fallback callback!
	opts2 := baseServerOptions(t, driftDir)
	opts2.Providers[0]["models"] = []any{
		map[string]any{
			"id":               "m1",
			"contextTokens":    uint64(32_768),
			"maxOutputTokens":  uint64(2_048),
			"reasoningEfforts": []any{"low", "medium"},
		},
	}
	opts2.Profiles[0].Models.Allowed = []string{"p/m1"}
	opts2.Profiles[1].Models.Allowed = []string{"p/m1"}
	opts2.Profiles[2].Models.Allowed = []string{"p/m1"}
	panicPol := surface.CustomBindingFallbackPolicy(func(surface.BindingFallbackContext) (surface.BindingFallbackDecision, error) {
		panic("host callback boom")
	})
	opts2.BindingFallback = &panicPol

	srv2, err := CreateAgentServer(ctx, opts2)
	if err != nil {
		t.Fatalf("srv2: %v", err)
	}
	defer func() { _ = srv2.Close(ctx) }()

	openedDrifted, err := srv2.OpenSession(ctx, "drifted", OpenSessionOptions{})
	if err != nil {
		t.Fatalf("cold OpenSession with invalid fallback callback MUST NOT fail open, got %v", err)
	}
	defer func() { _ = openedDrifted.Close(ctx) }()

	if !openedDrifted.IsColdOpenDrifted() {
		t.Fatalf("expected IsColdOpenDrifted == true")
	}
	implStatus, err := openedDrifted.ImplementationInfo()
	if err != nil {
		t.Fatalf("ImplementationInfo: %v", err)
	}
	if implStatus.Compatible || len(implStatus.InvalidFallbackBindings) == 0 {
		t.Fatalf("expected Compatible=false with InvalidFallbackBindings diagnostics, got %+v", implStatus)
	}
	// Read-only View() and CancelConversation() still succeed on cold-drifted session!
	v, err := openedDrifted.View()
	if err != nil || v.Compatible {
		t.Fatalf("expected readable View with Compatible=false, got v=%+v err=%v", v, err)
	}
	if _, err := openedDrifted.CancelConversation(ctx, "main"); err != nil {
		t.Fatalf("CancelConversation must still work on cold-drifted session, got %v", err)
	}
}

func TestAPFSCaseAliasGuardOpenInspectAndDelete(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()

	// Detect whether this filesystem is case-insensitive (e.g. macOS APFS).
	probeLower := filepath.Join(dir, "case_probe_a")
	probeUpper := filepath.Join(dir, "CASE_PROBE_A")
	if err := os.WriteFile(probeLower, []byte("x"), 0o600); err != nil {
		t.Fatalf("probe write: %v", err)
	}
	_, upperErr := os.Stat(probeUpper)
	_ = os.Remove(probeLower)
	if upperErr != nil {
		t.Skipf("case-sensitive filesystem (%s); skipping case-insensitive alias test", runtime.GOOS)
	}

	srv, err := CreateAgentServer(ctx, baseServerOptions(t, dir))
	if err != nil {
		t.Fatalf("CreateAgentServer: %v", err)
	}
	defer func() { _ = srv.Close(ctx) }()

	sess, err := srv.CreateSession(ctx, CreateSessionOptions{SessionID: "abc"})
	if err != nil {
		t.Fatalf("CreateSession abc: %v", err)
	}

	// While "abc" is OPEN: OpenSession("ABC") & DeleteSession("ABC") MUST return 409 session-already-open!
	if _, err := srv.OpenSession(ctx, "ABC", OpenSessionOptions{}); !errors.IsCode(err, "session-already-open") {
		t.Fatalf("expected 409 session-already-open for open alias ABC, got %v", err)
	}
	if err := srv.DeleteSession(ctx, "ABC"); !errors.IsCode(err, "session-already-open") {
		t.Fatalf("expected 409 session-already-open for DeleteSession(ABC) while abc is open, got %v", err)
	}
	// Lock-free InspectSession("ABC") checks persisted session:meta.sessionId -> 404 session-not-found!
	if _, err := srv.InspectSession(ctx, "ABC"); !errors.IsCode(err, "session-not-found") {
		t.Fatalf("expected 404 session-not-found for InspectSession(ABC), got %v", err)
	}

	if err := sess.Close(ctx); err != nil {
		t.Fatalf("sess.Close: %v", err)
	}

	// While "abc" is CLOSED: OpenSession("ABC"), InspectSession("ABC"), ForkSession("ABC"), DeleteSession("ABC") -> 404!
	if _, err := srv.OpenSession(ctx, "ABC", OpenSessionOptions{}); !errors.IsCode(err, "session-not-found") {
		t.Fatalf("expected 404 session-not-found for closed alias OpenSession(ABC), got %v", err)
	}
	if _, err := srv.InspectSession(ctx, "ABC"); !errors.IsCode(err, "session-not-found") {
		t.Fatalf("expected 404 session-not-found for closed alias InspectSession(ABC), got %v", err)
	}
	if _, err := srv.ForkSession(ctx, "ABC", ForkSessionOptions{}); !errors.IsCode(err, "session-not-found") {
		t.Fatalf("expected 404 session-not-found for closed alias ForkSession(ABC), got %v", err)
	}
	if err := srv.DeleteSession(ctx, "ABC"); !errors.IsCode(err, "session-not-found") {
		t.Fatalf("expected 404 session-not-found for closed alias DeleteSession(ABC), got %v", err)
	}

	// Original "abc" must still be 100% intact!
	reopened, err := srv.OpenSession(ctx, "abc", OpenSessionOptions{})
	if err != nil {
		t.Fatalf("original abc must remain intact, got %v", err)
	}
	_ = reopened.Close(ctx)
}

// ==================== ForkSession, DeleteSession & Server Close Guard Tests ====================

func TestForkSessionOnlineColdHistoricalAndConcurrentDelete(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	started := make(chan struct{})
	release := make(chan struct{})

	proto := &testScriptProtocol{
		handlers: []func(context.Context, wire.ModelRequest) (wire.ModelStream, error){
			// Turn 1: quick reply to establish safePoint 1.
			func(context.Context, wire.ModelRequest) (wire.ModelStream, error) {
				return simpleTextStream("first-turn"), nil
			},
			// Turn 2: blocks while we test live head fork rejection + historical safePoint fork!
			func(rctx context.Context, _ wire.ModelRequest) (wire.ModelStream, error) {
				select {
				case started <- struct{}{}:
				default:
				}
				select {
				case <-release:
					return simpleTextStream("second-turn"), nil
				case <-rctx.Done():
					return nil, rctx.Err()
				}
			},
		},
	}

	opts := baseServerOptions(t, dir)
	opts.Protocol = proto
	opts.Storage = &storage.StorageOptions{LockScope: storage.LockScopeSession}

	srv, err := CreateAgentServer(ctx, opts)
	if err != nil {
		t.Fatalf("CreateAgentServer: %v", err)
	}
	defer func() { _ = srv.Close(ctx) }()

	src, err := srv.CreateSession(ctx, CreateSessionOptions{
		SessionID: "src-sess",
		Metadata:  map[string]any{"origin": "root"},
	})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}

	// Complete Turn 1 so we have a historical safePoint.
	if _, err := src.Submit(ctx, "main", "hello 1"); err != nil {
		t.Fatalf("Submit 1: %v", err)
	}
	if err := src.WhenIdle(ctx); err != nil {
		t.Fatalf("WhenIdle 1: %v", err)
	}
	pts, err := src.SafePoints("")
	if err != nil || len(pts) < 2 {
		t.Fatalf("expected >= 2 safePoints, got %+v (err=%v)", pts, err)
	}
	histPoint := pts[len(pts)-1].PointID

	// Start blocking Turn 2 on src.
	if _, err := src.Submit(ctx, "main", "hello 2"); err != nil {
		t.Fatalf("Submit 2: %v", err)
	}
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for turn 2 to start")
	}

	// Head fork on busy open source -> 409 session-busy!
	if _, err := srv.ForkSession(ctx, "src-sess", ForkSessionOptions{NewSessionID: "busy-head-fork"}); !errors.IsCode(err, "session-busy") {
		t.Fatalf("expected 409 session-busy for head fork on busy source, got %v", err)
	}
	// DeleteSession on busy open source -> 409 session-busy!
	if err := srv.DeleteSession(ctx, "src-sess"); !errors.IsCode(err, "session-busy") {
		t.Fatalf("expected 409 session-busy for DeleteSession on busy source, got %v", err)
	}

	// Historical safePoint fork on BUSY open source -> MUST SUCCEED cleanly & override ONLY session:meta.metadata!
	forkMeta := map[string]any{"forked": true}
	histFork, err := srv.ForkSession(ctx, "src-sess", ForkSessionOptions{
		PointID:      histPoint,
		HasPointID:   true,
		NewSessionID: "hist-fork",
		Metadata:     &forkMeta,
	})
	if err != nil {
		t.Fatalf("historical ForkSession while source busy failed: %v", err)
	}
	if histFork.IsColdOpenDrifted() {
		t.Fatalf("online fork from non-drifted source must not be coldOpenDrifted")
	}
	hfView, err := histFork.View()
	if err != nil {
		t.Fatalf("histFork.View: %v", err)
	}
	if hfView.Metadata["forked"] != true {
		t.Fatalf("expected session:meta.metadata overridden to {forked:true}, got %#v", hfView.Metadata)
	}
	// Verify conversation:main.metadata was NOT overwritten!
	stHF, unlockHF := histFork.LockStateRaw()
	mainConvHF := stHF.GetConversation("main")
	unlockHF()
	if cm, _ := mainConvHF["metadata"].(map[string]any); cm["origin"] != "root" {
		t.Fatalf("ForkSession must NEVER overwrite conversation:main.metadata, got %#v", cm)
	}
	_ = histFork.Close(ctx)

	// Let Turn 2 settle, close src, and test cold head fork + concurrent ForkSession vs DeleteSession!
	close(release)
	if err := src.WhenIdle(ctx); err != nil {
		t.Fatalf("WhenIdle 2: %v", err)
	}
	if err := src.Close(ctx); err != nil {
		t.Fatalf("src.Close: %v", err)
	}

	// Drop legacy skills.json to verify DeleteSession cleans it up.
	legacySkillsPath := filepath.Join(dir, "sessions", "src-sess", "skills.json")
	if err := os.WriteFile(legacySkillsPath, []byte(`{"legacy":true}`), 0o600); err != nil {
		t.Fatalf("WriteFile legacy skills.json: %v", err)
	}

	// Run concurrent ForkSession(src-sess) and DeleteSession(src-sess):
	// ForkSession must either finish cleanly before DeleteSession removes src-sess,
	// or fail cleanly with 404 session-not-found if DeleteSession went first — zero race/corrupt!
	var wg sync.WaitGroup
	var forkSess *session.Session
	var forkErr, delErr error
	gate := make(chan struct{})
	wg.Add(2)
	go func() {
		defer wg.Done()
		<-gate
		forkSess, forkErr = srv.ForkSession(ctx, "src-sess", ForkSessionOptions{NewSessionID: "cold-fork"})
	}()
	go func() {
		defer wg.Done()
		<-gate
		delErr = srv.DeleteSession(ctx, "src-sess")
	}()
	close(gate)
	wg.Wait()

	if delErr != nil {
		t.Fatalf("DeleteSession failed: %v", delErr)
	}
	if forkErr != nil && !errors.IsCode(forkErr, "session-not-found") {
		t.Fatalf("unexpected ForkSession error vs concurrent DeleteSession: %v", forkErr)
	}
	if forkSess != nil {
		_ = forkSess.Close(ctx)
	}
	if _, statErr := os.Stat(filepath.Join(dir, "sessions", "src-sess")); !stderrors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("expected src-sess directory (and legacy skills.json) fully deleted, statErr=%v", statErr)
	}
}

func TestForkSessionMissingContinuationDigestReturns503ArtifactUnavailable(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	srv, err := CreateAgentServer(ctx, baseServerOptions(t, dir))
	if err != nil {
		t.Fatalf("CreateAgentServer: %v", err)
	}
	defer func() { _ = srv.Close(ctx) }()

	src, err := srv.CreateSession(ctx, CreateSessionOptions{SessionID: "cont-src"})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}

	// Append a call record referencing a continuation.digest artifact that is missing on disk.
	missingDigest := strings.Repeat("a", 64)
	err = src.Core().WithState(ctx, func(st *host.SessionState) error {
		_, cErr := src.Core().CommitWithTimelineLocked(st, []storage.Change{
			{
				ID: records.CallKey("call-ref-1"),
				Value: map[string]any{
					"callRef":        "call-ref-1",
					"callId":         "c1",
					"conversationId": "main",
					"turnId":         "t1",
					"name":           "echo_tool",
					"status":         "completed",
					"continuation": map[string]any{
						"digest": missingDigest,
					},
				},
			},
		}, host.CommitOptions{EmitSafePoint: true})
		return cErr
	})
	if err != nil {
		t.Fatalf("commit call continuation: %v", err)
	}
	if err := src.Close(ctx); err != nil {
		t.Fatalf("src.Close: %v", err)
	}

	_, err = srv.ForkSession(ctx, "cont-src", ForkSessionOptions{NewSessionID: "cont-dst"})
	if se, ok := errors.AsServiceError(err); !ok || se.Code != "artifact-unavailable" || se.Status != 503 {
		t.Fatalf("expected 503 artifact-unavailable for missing continuation.digest, got %v", err)
	}
	if _, statErr := os.Stat(filepath.Join(dir, "sessions", "cont-dst")); !stderrors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("failed fork must clean up destination directory, statErr=%v", statErr)
	}
}

func TestServerInspectionIsolationAndClosedGuards(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	opts := baseServerOptions(t, dir)
	opts.Skills = []definitions.SkillDefinition{
		{ID: "domain/a", Name: "A", Description: "Desc A", Body: "Body A"},
	}

	srv, err := CreateAgentServer(ctx, opts)
	if err != nil {
		t.Fatalf("CreateAgentServer: %v", err)
	}

	if srv.IsClosed() {
		t.Fatal("fresh server must not be closed")
	}
	if srv.DataDir() != dir || srv.Generation() != 1 {
		t.Fatalf("unexpected DataDir=%q Generation=%d", srv.DataDir(), srv.Generation())
	}

	// Verify isolation: mutating returned copies never affects live snapshot.
	md, err := srv.ModelDefaults()
	if err != nil {
		t.Fatalf("ModelDefaults: %v", err)
	}
	md.DefaultProfileID = "hacked"
	md2, err := srv.ModelDefaults()
	if err != nil || md2.DefaultProfileID != "root" {
		t.Fatalf("ModelDefaults must be mutation-isolated, got %+v (err=%v)", md2, err)
	}

	profs, err := srv.Profiles()
	if err != nil || len(profs) != 3 {
		t.Fatalf("Profiles: %v len=%d", err, len(profs))
	}
	// Profiles must be sorted ascending by ASCII ID.
	ids := []string{profs[0].ID, profs[1].ID, profs[2].ID}
	if !slices.IsSorted(ids) {
		t.Fatalf("expected Profiles sorted ascending by ID, got %v", ids)
	}
	profs[0].Instructions = "tampered"
	profs2, _ := srv.Profiles()
	if profs2[0].Instructions == "tampered" {
		t.Fatal("Profiles() must return deep-cloned isolated copies")
	}

	provs, err := srv.Providers()
	if err != nil || len(provs) != 1 {
		t.Fatalf("Providers: %v", err)
	}
	provs[0]["id"] = "tampered"
	provs2, _ := srv.Providers()
	if provs2[0]["id"] != "p" {
		t.Fatal("Providers() must return deep-cloned isolated copies")
	}

	// System owner filter on ListTools returns empty slice.
	sysTools, err := srv.ListTools(&surface.ToolListFilter{Owner: definitions.ToolOwnerSystem})
	if err != nil || len(sysTools) != 0 {
		t.Fatalf("expected empty slice for ToolOwnerSystem filter, got %+v err=%v", sysTools, err)
	}

	skills, err := srv.ListSkills("domain/")
	if err != nil || len(skills) != 1 || skills[0].ID != "domain/a" {
		t.Fatalf("ListSkills: %+v err=%v", skills, err)
	}

	// Concurrent singleflight Close.
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if cErr := srv.Close(ctx); cErr != nil {
				t.Errorf("concurrent Close: %v", cErr)
			}
		}()
	}
	wg.Wait()

	if !srv.IsClosed() {
		t.Fatal("IsClosed() must return true after Close")
	}

	// Every operational & catalog method MUST return 503 server-closed after Close!
	assertServerClosed := func(name string, err error) {
		t.Helper()
		if se, ok := errors.AsServiceError(err); !ok || se.Code != "server-closed" || se.Status != 503 {
			t.Errorf("%s after Close: expected 503 server-closed, got %v", name, err)
		}
	}
	_, err = srv.ModelDefaults()
	assertServerClosed("ModelDefaults", err)
	_, err = srv.Profiles()
	assertServerClosed("Profiles", err)
	_, err = srv.Providers()
	assertServerClosed("Providers", err)
	_, err = srv.ListTools(nil)
	assertServerClosed("ListTools", err)
	_, err = srv.ListSkills("")
	assertServerClosed("ListSkills", err)
	_, err = srv.ListSessions()
	assertServerClosed("ListSessions", err)
	_, err = srv.ListSessionSummaries(ctx)
	assertServerClosed("ListSessionSummaries", err)
	_, err = srv.InspectSession(ctx, "any")
	assertServerClosed("InspectSession", err)
	_, err = srv.CreateSession(ctx, CreateSessionOptions{})
	assertServerClosed("CreateSession", err)
	_, err = srv.OpenSession(ctx, "any", OpenSessionOptions{})
	assertServerClosed("OpenSession", err)
	_, err = srv.ForkSession(ctx, "any", ForkSessionOptions{})
	assertServerClosed("ForkSession", err)
	assertServerClosed("DeleteSession", srv.DeleteSession(ctx, "any"))
	_, err = srv.UpdateSurface(ctx, UpdateSurfacePatch{})
	assertServerClosed("UpdateSurface", err)
}

type blockingCloseMCPClient struct {
	fakeMCPClient
	entered  chan struct{}
	release  chan struct{}
	finished *atomic.Bool
}

func (c *blockingCloseMCPClient) Close(context.Context) error {
	close(c.entered)
	<-c.release
	c.finished.Store(true)
	return nil
}

func TestAgentServerCloseCancelFirstCallerSecondWaitsForFullTeardown(t *testing.T) {
	ctx := t.Context()
	dataDir := t.TempDir()

	// Create a server with a blocking MCP connection close so teardown stays in progress
	// across the first caller's context cancellation.
	closeEntered := make(chan struct{})
	releaseClose := make(chan struct{})
	var closeFinished atomic.Bool

	opts := baseServerOptions(t, dataDir)
	srv, err := CreateAgentServer(ctx, opts)
	if err != nil {
		t.Fatalf("CreateAgentServer: %v", err)
	}
	srv.mcpMu.Lock()
	srv.mcpConnections = append(srv.mcpConnections, &definitions.MCPConnection{
		ServerID: "slow-close",
		Client: &blockingCloseMCPClient{
			entered:  closeEntered,
			release:  releaseClose,
			finished: &closeFinished,
		},
	})
	srv.mcpMu.Unlock()

	// 1. First caller passes a short cancellable context -> MUST return 499 cancelled promptly
	//    while teardown continues in the background without releasing the lock prematurely!
	cancelCtx, cancel := context.WithCancel(ctx)
	firstErrCh := make(chan error, 1)
	go func() {
		firstErrCh <- srv.Close(cancelCtx)
	}()

	select {
	case <-closeEntered:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for executeClose to begin")
	}
	cancel()

	select {
	case firstErr := <-firstErrCh:
		if se, ok := errors.AsServiceError(firstErr); !ok || se.Code != "cancelled" || se.Status != 499 {
			t.Fatalf("first cancelled Close err = %v, want 499 cancelled", firstErr)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("first Close did not unblock promptly after ctx cancellation")
	}

	if closeFinished.Load() {
		t.Fatal("teardown finished before releaseClose")
	}

	// 2. Second caller calls Close(context.Background()) -> MUST wait until full teardown
	//    and volume lock release complete!
	secondErrCh := make(chan error, 1)
	go func() {
		secondErrCh <- srv.Close(context.Background())
	}()

	select {
	case err := <-secondErrCh:
		t.Fatalf("second Close returned prematurely before teardown finished: %v", err)
	case <-time.After(40 * time.Millisecond):
	}

	close(releaseClose)

	select {
	case secondErr := <-secondErrCh:
		if secondErr != nil {
			t.Fatalf("second Close(context.Background()) returned error: %v", secondErr)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("second Close did not complete after releaseClose")
	}
	if !closeFinished.Load() {
		t.Fatal("expected full teardown to finish before second Close returned")
	}

	// 3. Volume lock MUST be fully released: opening a new server on the same dataDir succeeds!
	srv2, err := CreateAgentServer(ctx, baseServerOptions(t, dataDir))
	if err != nil {
		t.Fatalf("reopen CreateAgentServer after second Close failed (lock leaked?): %v", err)
	}
	if err := srv2.Close(context.Background()); err != nil {
		t.Fatalf("srv2.Close: %v", err)
	}
}

// Keep util referenced if needed for future helpers.
var _ = util.NewUUID
