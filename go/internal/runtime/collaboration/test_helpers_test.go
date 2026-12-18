package collaboration

import (
	"context"
	"io"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/LordCasser/solaris-agent/go/v2/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/llm/wire"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/host"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/tools"
	"github.com/LordCasser/solaris-agent/go/v2/internal/storage"
	"github.com/LordCasser/solaris-agent/go/v2/internal/surface"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

type fakeSliceStream struct {
	events []wire.ModelEvent
	idx    int
}

func (s *fakeSliceStream) Next(ctx context.Context) (wire.ModelEvent, error) {
	if ctx.Err() != nil {
		return wire.ModelEvent{}, ctx.Err()
	}
	if s.idx < len(s.events) {
		ev := s.events[s.idx]
		s.idx++
		return ev, nil
	}
	return wire.ModelEvent{}, io.EOF
}

func (s *fakeSliceStream) Close() error { return nil }

type fakeProtocol struct {
	mu       sync.Mutex
	requests []wire.ModelRequest
	reply    func(ctx context.Context, req wire.ModelRequest) (string, error)
}

func (p *fakeProtocol) Stream(ctx context.Context, req wire.ModelRequest) (wire.ModelStream, error) {
	p.mu.Lock()
	p.requests = append(p.requests, req)
	fn := p.reply
	p.mu.Unlock()
	text := "sideband-answer"
	if fn != nil {
		var err error
		text, err = fn(ctx, req)
		if err != nil {
			return nil, err
		}
	}
	inTok := uint64(32)
	outTok := uint64(12)
	return &fakeSliceStream{
		events: []wire.ModelEvent{
			{
				Kind:        wire.EventDone,
				Text:        text,
				StopReason:  "stop",
				Usage:       &wire.Usage{Input: &inTok, Output: &outTok},
				FinalFields: []string{"input", "output"},
			},
		},
	}, nil
}

type fakeClock struct {
	mu      sync.Mutex
	now     time.Time
	waiters []fakeTimer
}

type fakeTimer struct {
	deadline time.Time
	ch       chan time.Time
}

func newFakeClock(start time.Time) *fakeClock {
	return &fakeClock{now: start.UTC()}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) NowISO() string {
	return c.Now().Format(util.ISO8601Millis)
}

func (c *fakeClock) After(d time.Duration) <-chan time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	ch := make(chan time.Time, 1)
	if d <= 0 {
		ch <- c.now
		return ch
	}
	c.waiters = append(c.waiters, fakeTimer{deadline: c.now.Add(d), ch: ch})
	return ch
}

func (c *fakeClock) Advance(d time.Duration) {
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

type collabTestEnv struct {
	t     *testing.T
	core  *host.SessionCore
	wg    *DependencyWaitGraph
	proto *fakeProtocol
	snap  *surface.HostSurfaceSnapshot
	dir   string
}

type collabEnvOpts struct {
	resolveSpawn    definitions.ResolveSpawnFn
	maxOpenChildren uint32
	maxDepth        uint32
	inheritSkills   definitions.InheritSkillsMode
	reply           func(ctx context.Context, req wire.ModelRequest) (string, error)
}

func newCollabTestEnv(t *testing.T, opts collabEnvOpts) *collabTestEnv {
	t.Helper()

	maxOpen := opts.maxOpenChildren
	if maxOpen == 0 {
		maxOpen = 4
	}
	maxDepth := opts.maxDepth
	if maxDepth == 0 {
		maxDepth = 3
	}
	inherit := opts.inheritSkills
	if inherit == "" {
		inherit = definitions.InheritSkillsNone
	}

	boolTrue := true
	boolFalse := false
	idempTool, err := definitions.DefineTool(definitions.ToolOptions{
		Name:        "read_data",
		Description: "Read-only tool",
		Parameters:  map[string]any{"type": "object"},
		Idempotent:  &boolTrue,
		Execute:     func(context.Context, any, definitions.ToolContext) (any, error) { return "ok", nil },
	})
	if err != nil {
		t.Fatalf("DefineTool idemp: %v", err)
	}
	sideEffectTool, err := definitions.DefineTool(definitions.ToolOptions{
		Name:        "write_data",
		Description: "Mutating tool",
		Parameters:  map[string]any{"type": "object"},
		Idempotent:  &boolFalse,
		Execute:     func(context.Context, any, definitions.ToolContext) (any, error) { return "ok", nil },
	})
	if err != nil {
		t.Fatalf("DefineTool side-effect: %v", err)
	}

	rootProf, err := definitions.DefineProfile(definitions.ProfileOptions{
		ID:           "root",
		Instructions: "Root supervisor",
		Models: definitions.ProfileModelsOptions{
			Default: "p/m1",
			Allowed: []string{"p/m1", "p/m2"},
		},
		Tools: []string{"read_data", "write_data"},
		Delegation: &definitions.DelegationOptions{
			AllowedProfiles:    []string{"worker", "ephemeral_worker", "private_tb", "ancestors_tb"},
			MaxDepth:           maxDepth,
			MaxOpenChildren:    maxOpen,
			DefaultRetention:   definitions.RetentionPersistent,
			AllowCommunication: &boolTrue,
			AllowConfigure:     &boolTrue,
			InheritSkills:      inherit,
		},
		Knowledge: &definitions.KnowledgeOptions{
			DefaultSkills: []string{"sk_a"},
			AllowedSkills: []string{"sk_a", "sk_b"},
		},
		TaskBoard: &definitions.TaskBoardConfig{
			Visibility: definitions.TaskBoardVisibilityTree,
		},
	})
	if err != nil {
		t.Fatalf("DefineProfile root: %v", err)
	}

	workerProf, err := definitions.DefineProfile(definitions.ProfileOptions{
		ID:           "worker",
		Instructions: "Worker agent",
		InstructionPresets: map[string]string{
			"strict": "Follow strict checklist.",
		},
		Models: definitions.ProfileModelsOptions{
			Default:       "p/m1",
			Allowed:       []string{"p/m1", "p/m2"},
			DefaultEffort: "medium",
		},
		Tools:     []string{"read_data", "write_data"},
		Retention: definitions.RetentionPersistent,
		Delegation: &definitions.DelegationOptions{
			AllowedProfiles:    []string{"worker", "ephemeral_worker"},
			MaxDepth:           2,
			MaxOpenChildren:    4,
			AllowCommunication: &boolTrue,
			AllowConfigure:     &boolTrue,
		},
		Knowledge: &definitions.KnowledgeOptions{
			DefaultSkills: []string{"sk_a"},
			AllowedSkills: []string{"sk_a", "sk_b", "sk_child_only"},
		},
		TaskBoard: &definitions.TaskBoardConfig{
			Visibility: definitions.TaskBoardVisibilityTree,
		},
	})
	if err != nil {
		t.Fatalf("DefineProfile worker: %v", err)
	}

	ephProf, err := definitions.DefineProfile(definitions.ProfileOptions{
		ID:           "ephemeral_worker",
		Instructions: "Ephemeral worker",
		Models: definitions.ProfileModelsOptions{
			Default: "p/m1",
			Allowed: []string{"p/m1", "p/m2"},
		},
		Tools:     []string{"read_data"},
		Retention: definitions.RetentionEphemeral,
	})
	if err != nil {
		t.Fatalf("DefineProfile ephemeral_worker: %v", err)
	}

	privTBProf, err := definitions.DefineProfile(definitions.ProfileOptions{
		ID:           "private_tb",
		Instructions: "Private TaskBoard worker",
		Models: definitions.ProfileModelsOptions{
			Default: "p/m1",
		},
		TaskBoard: &definitions.TaskBoardConfig{
			Visibility: definitions.TaskBoardVisibilitySelf,
		},
	})
	if err != nil {
		t.Fatalf("DefineProfile private_tb: %v", err)
	}

	ancTBProf, err := definitions.DefineProfile(definitions.ProfileOptions{
		ID:           "ancestors_tb",
		Instructions: "Ancestors-only TaskBoard worker",
		Models: definitions.ProfileModelsOptions{
			Default: "p/m1",
		},
		TaskBoard: &definitions.TaskBoardConfig{
			Visibility: definitions.TaskBoardVisibilityAncestors,
		},
	})
	if err != nil {
		t.Fatalf("DefineProfile ancestors_tb: %v", err)
	}

	disallowedProf, err := definitions.DefineProfile(definitions.ProfileOptions{
		ID:           "forbidden_prof",
		Instructions: "Not in root allowedProfiles",
		Models: definitions.ProfileModelsOptions{
			Default: "p/m1",
		},
	})
	if err != nil {
		t.Fatalf("DefineProfile forbidden_prof: %v", err)
	}

	skills := []definitions.SkillDefinition{
		{ID: "sk_a", Name: "Skill A", Description: "A", Body: "body A"},
		{ID: "sk_b", Name: "Skill B", Description: "B", Body: "body B"},
		{ID: "sk_child_only", Name: "Child Only", Description: "C", Body: "body C"},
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
				"contextTokens":    32_768,
				"maxOutputTokens":  4_096,
				"reasoningEfforts": []any{"low", "medium", "high"},
			},
			map[string]any{
				"id":               "m2",
				"contextTokens":    65_536,
				"maxOutputTokens":  8_192,
				"reasoningEfforts": []any{"high"},
			},
		},
	}

	snap, err := surface.BuildSurfaceSnapshot(surface.BuildSurfaceOptions{
		Generation:      1,
		Providers:       []map[string]any{provider},
		Profiles:        []*definitions.ProfileDefinition{rootProf, workerProf, ephProf, privTBProf, ancTBProf, disallowedProf},
		RegisteredTools: []*definitions.ToolDefinition{idempTool, sideEffectTool},
		Skills:          skills,
	})
	if err != nil {
		t.Fatalf("BuildSurfaceSnapshot: %v", err)
	}

	dir := t.TempDir()
	artDir := filepath.Join(dir, "artifacts")
	j, err := storage.OpenJournal(filepath.Join(dir, "journal.jsonl"), storage.JournalOpenOptions{
		SessionID:    "sess-collab",
		ArtifactsDir: artDir,
		IndexDir:     filepath.Join(dir, "index"),
	})
	if err != nil {
		t.Fatalf("OpenJournal: %v", err)
	}
	t.Cleanup(func() { _ = j.Close() })

	proto := &fakeProtocol{reply: opts.reply}
	core, err := host.NewSessionCore(host.SessionCoreConfig{
		SessionID:         "sess-collab",
		DataDir:           dir,
		ArtifactsDir:      artDir,
		Journal:           j,
		Surface:           snap,
		BindingFallback:   surface.DefaultBindingFallbackPolicy(),
		Protocol:          proto,
		ResolveCredential: func(context.Context, string) (string, error) { return "secret", nil },
		ResolveSpawn:      opts.resolveSpawn,
	})
	if err != nil {
		t.Fatalf("NewSessionCore: %v", err)
	}
	t.Cleanup(func() { core.FinalizeClosed() })

	wg := NewDependencyWaitGraph()
	wg.SetNotifyHook(core.NotifyStateChange)

	stamp := util.NowISO()
	mainConv := map[string]any{
		"conversationId":  "main",
		"parentId":        nil,
		"depth":           uint64(0),
		"remainingDepth":  uint64(maxDepth),
		"maxDepthCeiling": uint64(maxDepth),
		"profileKey":      "root",
		"createdBy":       map[string]any{"kind": "host"},
		"retention":       string(definitions.RetentionPersistent),
		"lifecycle":       string(records.LifecycleIdle),
		"activeTurnId":    nil,
		"activeBranchId":  "b1",
		"toolPool": map[string]any{
			"mode":  "locked",
			"tools": []string{"read_data", "write_data"},
		},
		"activeBinding": map[string]any{
			"model":        "p/m1",
			"allowAskUser": false,
			"loadedSkills": []string{"sk_a", "sk_b"},
		},
		"stagedEvents": []any{},
		"messageCount": uint64(0),
		"metadata":     map[string]any{"tenant": "acme"},
		"createdAt":    stamp,
		"updatedAt":    stamp,
	}
	metaRec := records.SessionMetaRecord{
		SessionID:                "sess-collab",
		SchemaVersion:            records.SessionSchemaVersion,
		RootConversationID:       "main",
		RootProfileID:            "root",
		ForegroundConversationID: "main",
		CreatedAt:                stamp,
		UpdatedAt:                stamp,
	}

	// Compute matching binding record so EnsureCompatibleLocked passes.
	seedMap := map[string]any{
		records.SessionMetaKey:          map[string]any{"rootProfileId": "root"},
		records.ConversationKey("main"): mainConv,
	}
	seeds := surface.ExtractActiveBranchSeeds(seedMap, "root", nil)
	implInfo, err := surface.ComputeImplementationHash(snap, seeds)
	if err != nil {
		t.Fatalf("ComputeImplementationHash: %v", err)
	}

	err = core.WithState(t.Context(), func(st *host.SessionState) error {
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
	})
	if err != nil {
		t.Fatalf("bootstrap commit: %v", err)
	}

	return &collabTestEnv{
		t:     t,
		core:  core,
		wg:    wg,
		proto: proto,
		snap:  snap,
		dir:   dir,
	}
}

func (e *collabTestEnv) setMainActive(turnID string) {
	e.t.Helper()
	stamp := util.NowISO()
	err := e.core.WithState(e.t.Context(), func(st *host.SessionState) error {
		mainConv := cloneMap(st.GetConversation("main"))
		mainConv["lifecycle"] = string(records.LifecycleActive)
		mainConv["activeTurnId"] = turnID
		mainConv["updatedAt"] = stamp
		turnRec := records.TurnRecord{
			TurnID:         turnID,
			ConversationID: "main",
			RequestID:      "req-" + turnID,
			BranchID:       "b1",
			Status:         "running",
			StartedAt:      stamp,
			CreatedAt:      stamp,
		}
		_, err := e.core.CommitWithTimelineLocked(st, []storage.Change{
			{ID: records.ConversationKey("main"), Value: mainConv},
			{ID: records.TurnKey("main", turnID), Value: turnRec},
		}, host.CommitOptions{})
		return err
	})
	if err != nil {
		e.t.Fatalf("setMainActive: %v", err)
	}
}

func (e *collabTestEnv) seedConversation(cid, parentID, profileID, retention string, lc records.ConversationLifecycle, activeTurnID string) {
	e.t.Helper()
	stamp := util.NowISO()
	err := e.core.WithState(e.t.Context(), func(st *host.SessionState) error {
		conv, err := PrepareConversationLocked(st, CreateConversationOptions{
			ConversationID: cid,
			ParentID:       parentID,
			ProfileID:      profileID,
			Retention:      retention,
		}, false, nil, nil)
		if err != nil {
			return err
		}
		conv["lifecycle"] = string(lc)
		if lc == records.LifecycleClosed {
			conv["closedAt"] = stamp
		}
		if lc == records.LifecyclePaused {
			conv["pauseReason"] = string(records.PauseReasonHostPause)
		}
		changes := []storage.Change{}
		if activeTurnID != "" {
			conv["activeTurnId"] = activeTurnID
			if lc == records.LifecycleActive {
				changes = append(changes, storage.Change{
					ID: records.TurnKey(cid, activeTurnID),
					Value: records.TurnRecord{
						TurnID:         activeTurnID,
						ConversationID: cid,
						RequestID:      "req-" + activeTurnID,
						BranchID:       "b1",
						Status:         "running",
						StartedAt:      stamp,
						CreatedAt:      stamp,
					},
				})
			}
		}
		changes = append(changes, storage.Change{
			ID:    records.ConversationKey(cid),
			Value: conv,
		})
		_, err = e.core.CommitWithTimelineLocked(st, changes, host.CommitOptions{})
		return err
	})
	if err != nil {
		e.t.Fatalf("seedConversation(%s): %v", cid, err)
	}
}

func (e *collabTestEnv) seedArtifactCall(ownerCID, callRef, text string) (p1Ref, digest string) {
	e.t.Helper()
	err := e.core.WithState(e.t.Context(), func(st *host.SessionState) error {
		cont, err := tools.AddressDisplayWithKind(st.ArtifactsDir, st.SessionID, callRef, "projection", text)
		if err != nil {
			return err
		}
		p1Ref = cont.P1
		digest = cont.Digest
		callRec := records.CallRecord{
			CallRef:        callRef,
			CallID:         "tc-" + callRef,
			ConversationID: ownerCID,
			Name:           "read_data",
			RawArguments:   "{}",
			Prepared:       map[string]any{},
			Status:         "succeeded",
			Continuation:   &cont,
			ReceiptContent: "truncated",
			TurnID:         "t-art",
			RequestID:      "r-art",
		}
		_, err = e.core.CommitWithTimelineLocked(st, []storage.Change{
			tools.CallRecordChange(callRec),
		}, host.CommitOptions{})
		return err
	})
	if err != nil {
		e.t.Fatalf("seedArtifactCall: %v", err)
	}
	return p1Ref, digest
}

func (e *collabTestEnv) seedPendingInteraction(iid, cid string, kind records.InteractionKind) {
	e.t.Helper()
	stamp := util.NowISO()
	rec := records.InteractionRecord{
		InteractionID:   iid,
		SessionID:       "sess-collab",
		ConversationID:  cid,
		TurnID:          "t-hitl",
		CallRef:         "c-hitl-" + iid,
		Kind:            kind,
		Payload:         map[string]any{"question": "ok?"},
		CreatedAt:       stamp,
		ExpiresAt:       util.DeadlineAfterMS(60_000),
		TimeoutBehavior: records.InteractionTimeoutFailTool,
		Status:          records.InteractionStatusPending,
	}
	err := e.core.WithState(e.t.Context(), func(st *host.SessionState) error {
		_, err := e.core.CommitWithTimelineLocked(st, []storage.Change{{
			ID:    records.InteractionKey(iid),
			Value: rec,
		}}, host.CommitOptions{})
		return err
	})
	if err != nil {
		e.t.Fatalf("seedPendingInteraction: %v", err)
	}
}

func assertServiceErrorCode(t *testing.T, err error, wantCode string, wantStatus int) *errors.ServiceError {
	t.Helper()
	if err == nil {
		t.Fatalf("expected ServiceError %q (%d), got nil", wantCode, wantStatus)
	}
	se, ok := errors.AsServiceError(err)
	if !ok {
		t.Fatalf("expected *errors.ServiceError %q, got %T (%v)", wantCode, err, err)
	}
	if se.Code != wantCode {
		t.Fatalf("ServiceError.Code = %q, want %q (details=%v, msg=%q)", se.Code, wantCode, se.Details, se.Message)
	}
	if wantStatus != 0 && se.Status != wantStatus {
		t.Fatalf("ServiceError.Status = %d, want %d (code=%q)", se.Status, wantStatus, se.Code)
	}
	return se
}
