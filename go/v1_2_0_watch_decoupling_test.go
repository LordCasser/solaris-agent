package solarisagent_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	solarisagent "github.com/LordCasser/solaris-agent/go/v2"
)

func wdIntPtr(v int) *int       { return &v }
func wdBoolPtr(v bool) *bool    { return &v }
func wdU32Ptr(v uint32) *uint32 { return &v }
func wdU64Ptr(v uint64) *uint64 { return &v }

func wdProvider() map[string]any {
	return map[string]any{
		"id":      "mock",
		"type":    "chat-completions",
		"baseUrl": "https://api.example.com/v1",
		"auth": map[string]any{
			"scheme":        "bearer",
			"credentialRef": "MOCK_KEY",
		},
		"models": []any{
			map[string]any{
				"id":              "fast",
				"contextTokens":   128_000,
				"maxOutputTokens": 4_096,
			},
		},
	}
}

func wdProfile(t *testing.T, retryOpts *solarisagent.ModelRetryOptions) *solarisagent.ProfileDefinition {
	t.Helper()
	p, err := solarisagent.DefineProfile(solarisagent.ProfileOptions{
		ID:           "assistant",
		Instructions: "Watch decoupling test profile.",
		Models: solarisagent.ProfileModelsOptions{
			Default: "mock/fast",
		},
		Limits: solarisagent.ProfileLimits{
			ModelRetry: retryOpts,
		},
		Delegation: &solarisagent.DelegationOptions{
			MaxDepth:        2,
			MaxOpenChildren: 8,
			AllowedProfiles: []string{"assistant"},
		},
	})
	if err != nil {
		t.Fatalf("DefineProfile: %v", err)
	}
	return p
}

type wdScriptedStream struct {
	events []solarisagent.ModelEvent
	errAt  int // -1 means no error; >= 0 returns err after events[errAt]
	err    error
	idx    int
	delay  time.Duration
}

func (s *wdScriptedStream) Next(ctx context.Context) (solarisagent.ModelEvent, error) {
	if s.errAt >= 0 && s.idx == s.errAt {
		s.errAt = -1
		return solarisagent.ModelEvent{}, s.err
	}
	if s.idx >= len(s.events) {
		return solarisagent.ModelEvent{}, io.EOF
	}
	if s.delay > 0 {
		select {
		case <-time.After(s.delay):
		case <-ctx.Done():
			return solarisagent.ModelEvent{}, ctx.Err()
		}
	}
	ev := s.events[s.idx]
	s.idx++
	return ev, nil
}

func (s *wdScriptedStream) Close() error { return nil }

type wdStreamProto struct {
	fn func(ctx context.Context, req solarisagent.ModelRequest) (solarisagent.ModelStream, error)
}

func (p *wdStreamProto) Stream(ctx context.Context, req solarisagent.ModelRequest) (solarisagent.ModelStream, error) {
	return p.fn(ctx, req)
}

type wdTrackingMCPConnector struct {
	calls atomic.Int32
}

func (c *wdTrackingMCPConnector) Connect(context.Context, *solarisagent.MCPToolSource) (*solarisagent.MCPConnection, error) {
	c.calls.Add(1)
	return nil, errors.New("connector must not be invoked on invalid watch server config")
}

func wdNextEvent(t *testing.T, ctx context.Context, ws *solarisagent.WatchStream) solarisagent.WatchEvent {
	t.Helper()
	ev, err := ws.Next(ctx)
	if err != nil {
		t.Fatalf("WatchStream.Next unexpected error: %v", err)
	}
	return ev
}

func wdCollectUntil(
	t *testing.T,
	ctx context.Context,
	ws *solarisagent.WatchStream,
	done func(evs []solarisagent.WatchEvent) bool,
) []solarisagent.WatchEvent {
	t.Helper()
	var out []solarisagent.WatchEvent
	for !done(out) {
		ev, err := ws.Next(ctx)
		if err != nil {
			t.Fatalf("WatchStream.Next failed after %d events: %v", len(out), err)
		}
		out = append(out, ev)
	}
	return out
}

// Scenario 8: AgentServerOptions.Watch validation -> 400 invalid-server-config with ZERO disk/lock/MCP/SkillLoader side effects.
func TestV120WatchServerConfigValidationAndZeroSideEffects(t *testing.T) {
	ctx := t.Context()
	profile := wdProfile(t, nil)

	loader, err := solarisagent.CreateSkillLoader(solarisagent.SkillLoaderOptions{
		StaticSkills: []solarisagent.SkillDefinition{
			{ID: "watch-test-skill", Description: "desc", Body: "body"},
		},
	})
	if err != nil {
		t.Fatalf("CreateSkillLoader: %v", err)
	}
	defer func() { _ = loader.Close(context.Background()) }()

	mcpConn := &wdTrackingMCPConnector{}
	mcpSrc, err := solarisagent.DefineMCPTools(solarisagent.MCPToolSourceOptions{
		Command:   []string{"noop"},
		Connector: mcpConn,
	})
	if err != nil {
		t.Fatalf("DefineMCPTools: %v", err)
	}

	cases := []struct {
		name      string
		watch     *solarisagent.WatchServerOptions
		wantField string
		wantMin   int
		wantMax   int
	}{
		{"items-zero", &solarisagent.WatchServerOptions{MaxQueueItems: wdIntPtr(0)}, "watch.maxQueueItems", 1, 16_384},
		{"items-neg", &solarisagent.WatchServerOptions{MaxQueueItems: wdIntPtr(-7)}, "watch.maxQueueItems", 1, 16_384},
		{"items-over", &solarisagent.WatchServerOptions{MaxQueueItems: wdIntPtr(16_385)}, "watch.maxQueueItems", 1, 16_384},
		{"bytes-zero", &solarisagent.WatchServerOptions{MaxQueueBytes: wdIntPtr(0)}, "watch.maxQueueBytes", 1_024, 67_108_864},
		{"bytes-under", &solarisagent.WatchServerOptions{MaxQueueBytes: wdIntPtr(1_023)}, "watch.maxQueueBytes", 1_024, 67_108_864},
		{"bytes-over", &solarisagent.WatchServerOptions{MaxQueueBytes: wdIntPtr(67_108_865)}, "watch.maxQueueBytes", 1_024, 67_108_864},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dataDir := filepath.Join(t.TempDir(), "must-not-be-created")
			_, err := solarisagent.CreateAgentServer(ctx, solarisagent.AgentServerOptions{
				DataDir:          dataDir,
				Providers:        []map[string]any{wdProvider()},
				Profiles:         []*solarisagent.ProfileDefinition{profile},
				DefaultProfileID: "assistant",
				MCPSources:       []*solarisagent.MCPToolSource{mcpSrc},
				SkillLoader:      loader,
				Watch:            tc.watch,
			})
			se, ok := solarisagent.AsServiceError(err)
			if !ok || se.Code != "invalid-server-config" || se.Status != 400 {
				t.Fatalf("expected 400 invalid-server-config, got %v", err)
			}
			if se.Details["field"] != tc.wantField || se.Details["min"] != tc.wantMin || se.Details["max"] != tc.wantMax {
				t.Fatalf("unexpected error details: %+v", se.Details)
			}
			// Zero disk side effects!
			if _, statErr := os.Stat(dataDir); !os.IsNotExist(statErr) {
				t.Fatalf("invalid watch config must not create dataDir %q (statErr=%v)", dataDir, statErr)
			}
			// Zero MCP connect side effects!
			if mcpConn.calls.Load() != 0 {
				t.Fatalf("invalid watch config must not invoke MCP connector (calls=%d)", mcpConn.calls.Load())
			}
		})
	}

	// SkillLoader must remain unbound and usable on a valid server with boundary values!
	validMin, err := solarisagent.CreateAgentServer(ctx, solarisagent.AgentServerOptions{
		DataDir:          filepath.Join(t.TempDir(), "valid-min"),
		Providers:        []map[string]any{wdProvider()},
		Profiles:         []*solarisagent.ProfileDefinition{profile},
		DefaultProfileID: "assistant",
		SkillLoader:      loader,
		Watch: &solarisagent.WatchServerOptions{
			MaxQueueItems:  wdIntPtr(solarisagent.MinWatchQueueItems),
			MaxQueueBytes:  wdIntPtr(solarisagent.MinWatchQueueBytes),
			CoalesceDeltas: wdBoolPtr(true),
		},
	})
	if err != nil {
		t.Fatalf("CreateAgentServer with min watch bounds + previously-failed SkillLoader failed: %v", err)
	}
	if err := validMin.Close(ctx); err != nil {
		t.Fatalf("validMin.Close: %v", err)
	}

	validMax, err := solarisagent.CreateAgentServer(ctx, solarisagent.AgentServerOptions{
		DataDir:          filepath.Join(t.TempDir(), "valid-max"),
		Providers:        []map[string]any{wdProvider()},
		Profiles:         []*solarisagent.ProfileDefinition{profile},
		DefaultProfileID: "assistant",
		Watch: &solarisagent.WatchServerOptions{
			MaxQueueItems:  wdIntPtr(solarisagent.MaxConfiguredWatchQueueItems),
			MaxQueueBytes:  wdIntPtr(solarisagent.MaxConfiguredWatchQueueBytes),
			CoalesceDeltas: wdBoolPtr(false),
		},
	})
	if err != nil {
		t.Fatalf("CreateAgentServer with max watch bounds failed: %v", err)
	}
	if err := validMax.Close(ctx); err != nil {
		t.Fatalf("validMax.Close: %v", err)
	}
}

// Scenarios 3 & 9: WatchOptions validation (400 invalid-input), uniform snapshot exclusion + 404 conversation-not-found, and 503 session-closed precedence.
func TestV120WatchOptionsValidationAndClosedPrecedence(t *testing.T) {
	ctx := t.Context()
	srv, err := solarisagent.CreateAgentServer(ctx, solarisagent.AgentServerOptions{
		DataDir:          filepath.Join(t.TempDir(), "watch-opts-validation"),
		Providers:        []map[string]any{wdProvider()},
		Profiles:         []*solarisagent.ProfileDefinition{wdProfile(t, nil)},
		DefaultProfileID: "assistant",
		ResolveCredential: func(context.Context, string) (string, error) {
			return "sk-test", nil
		},
	})
	if err != nil {
		t.Fatalf("CreateAgentServer: %v", err)
	}
	defer func() { _ = srv.Close(context.Background()) }()

	sess, err := srv.CreateSession(ctx, solarisagent.CreateSessionOptions{SessionID: "s-val"})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}

	invalidCases := []struct {
		name      string
		opts      solarisagent.WatchOptions
		wantField string
		wantKey   string
		wantVal   any
	}{
		{"items-0", solarisagent.WatchOptions{MaxQueueItems: wdIntPtr(0)}, "maxQueueItems", "min", 1},
		{"items-neg", solarisagent.WatchOptions{MaxQueueItems: wdIntPtr(-2)}, "maxQueueItems", "max", 16_384},
		{"items-over", solarisagent.WatchOptions{MaxQueueItems: wdIntPtr(16_385)}, "maxQueueItems", "max", 16_384},
		{"bytes-under", solarisagent.WatchOptions{MaxQueueBytes: wdIntPtr(1_023)}, "maxQueueBytes", "min", 1_024},
		{"bytes-over", solarisagent.WatchOptions{MaxQueueBytes: wdIntPtr(67_108_865)}, "maxQueueBytes", "max", 67_108_864},
		{
			"mutually-exclusive",
			solarisagent.WatchOptions{IncludeTypes: []string{"usage"}, ExcludeTypes: []string{"delta"}},
			"includeTypes", "reason", "mutually-exclusive-with-excludeTypes",
		},
		{
			"mutually-exclusive-empty-exclude",
			solarisagent.WatchOptions{IncludeTypes: []string{"usage"}, ExcludeTypes: []string{}},
			"includeTypes", "reason", "mutually-exclusive-with-excludeTypes",
		},
		{
			"empty-include",
			solarisagent.WatchOptions{IncludeTypes: []string{}},
			"includeTypes", "reason", "empty",
		},
		{
			"unknown-include",
			solarisagent.WatchOptions{IncludeTypes: []string{"usage", "not_a_type"}},
			"includeTypes", "eventType", "not_a_type",
		},
		{
			"unknown-exclude",
			solarisagent.WatchOptions{ExcludeTypes: []string{"delta", "unknown"}},
			"excludeTypes", "eventType", "unknown",
		},
		{
			"exclude-all-19",
			solarisagent.WatchOptions{ExcludeTypes: slices.Clone(solarisagent.AllWatchEventTypes)},
			"excludeTypes", "reason", "excludes-all-types",
		},
		{
			// Validation happens BEFORE conversation lookup!
			"invalid-opts-beat-missing-conv",
			solarisagent.WatchOptions{ConversationID: "missing-conv", IncludeTypes: []string{}},
			"includeTypes", "reason", "empty",
		},
	}

	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := sess.Watch(ctx, tc.opts)
			se, ok := solarisagent.AsServiceError(err)
			if !ok || se.Code != "invalid-input" || se.Status != 400 {
				t.Fatalf("expected 400 invalid-input, got %v", err)
			}
			if se.Details["field"] != tc.wantField || se.Details[tc.wantKey] != tc.wantVal {
				t.Fatalf("unexpected details: %+v (want field=%q %s=%v)", se.Details, tc.wantField, tc.wantKey, tc.wantVal)
			}
		})
	}

	// Valid empty ExcludeTypes & valid "activity" filter & duplicate deduplication.
	wsEmptyEx, err := sess.Watch(ctx, solarisagent.WatchOptions{ExcludeTypes: []string{}})
	if err != nil {
		t.Fatalf("ExcludeTypes:[]string{} must be valid: %v", err)
	}
	if ev := wdNextEvent(t, ctx, wsEmptyEx); ev["type"] != solarisagent.WatchEventTypeSnapshot {
		t.Fatalf("expected snapshot on empty ExcludeTypes, got %+v", ev)
	}
	_ = wsEmptyEx.Close()

	wsAct, err := sess.Watch(ctx, solarisagent.WatchOptions{
		IncludeTypes: []string{solarisagent.WatchEventTypeActivity, solarisagent.WatchEventTypeActivity},
	})
	if err != nil {
		t.Fatalf("IncludeTypes:[activity, activity] must be valid: %v", err)
	}
	_ = wsAct.Close()

	// Uniform snapshot exclusion STILL enforces 404 conversation-not-found!
	for _, opts := range []solarisagent.WatchOptions{
		{ConversationID: "nonexistent", ExcludeTypes: []string{solarisagent.WatchEventTypeSnapshot}},
		{ConversationID: "nonexistent", IncludeTypes: []string{solarisagent.WatchEventTypeTurnCompleted}},
	} {
		_, err := sess.Watch(ctx, opts)
		se, ok := solarisagent.AsServiceError(err)
		if !ok || se.Code != "conversation-not-found" || se.Status != 404 {
			t.Fatalf("expected 404 conversation-not-found with snapshot excluded, got %v", err)
		}
	}

	// Closed session + invalid WatchOptions MUST return 503 session-closed (open checked BEFORE validation)!
	if err := sess.Close(ctx); err != nil {
		t.Fatalf("sess.Close: %v", err)
	}
	_, err = sess.Watch(ctx, solarisagent.WatchOptions{
		IncludeTypes:  []string{},
		MaxQueueItems: wdIntPtr(0),
	})
	se, ok := solarisagent.AsServiceError(err)
	if !ok || se.Code != "session-closed" || se.Status != 503 {
		t.Fatalf("expected 503 session-closed before invalid-input on closed session, got %v", err)
	}
}

// Scenarios 1, 2 & 12: excludeTypes:["delta"], includeTypes allowlists (with/without snapshot), and hadDelta / retryOnMidStream invariance under zero delta subscribers.
func TestV120WatchExcludeDeltaIncludeTypesAndMidStreamRetryInvariance(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	// Part A: Mid-stream retry enabled (`RetryOnMidStream: true`) with 200 deltas per attempt!
	var attemptCount atomic.Int32
	proto := &wdStreamProto{
		fn: func(_ context.Context, _ solarisagent.ModelRequest) (solarisagent.ModelStream, error) {
			n := attemptCount.Add(1)
			evs := make([]solarisagent.ModelEvent, 0, 205)
			for i := range 200 {
				evs = append(evs, solarisagent.ModelEvent{
					Kind:       solarisagent.EventTextDelta,
					Text:       fmt.Sprintf("a%d-%03d ", n, i),
					BlockIndex: 0,
				})
			}
			if n == 1 {
				evs = append(evs, solarisagent.ModelEvent{
					Kind:        solarisagent.EventUsage,
					Usage:       &solarisagent.Usage{Input: wdU64Ptr(10), Output: wdU64Ptr(5)},
					FinalFields: []string{"input", "output"},
				})
				return &wdScriptedStream{
					events: evs,
					errAt:  len(evs),
					err: solarisagent.NewModelError("transport", true, "stream drop", map[string]any{
						"transport": map[string]any{"source": "stream-read-exception", "elapsedMs": 12},
					}),
				}, nil
			}
			var full strings.Builder
			for i := range 200 {
				fmt.Fprintf(&full, "a%d-%03d ", n, i)
			}
			evs = append(evs, solarisagent.ModelEvent{
				Kind:        solarisagent.EventDone,
				Text:        full.String(),
				StopReason:  "stop",
				Blocks:      []map[string]any{{"type": "text", "text": full.String()}},
				Usage:       &solarisagent.Usage{Input: wdU64Ptr(20), Output: wdU64Ptr(40)},
				FinalFields: []string{"input", "output"},
			})
			return &wdScriptedStream{events: evs, errAt: -1}, nil
		},
	}

	srv, err := solarisagent.CreateAgentServer(ctx, solarisagent.AgentServerOptions{
		DataDir:   filepath.Join(t.TempDir(), "watch-exclude-delta"),
		Providers: []map[string]any{wdProvider()},
		Profiles: []*solarisagent.ProfileDefinition{
			wdProfile(t, &solarisagent.ModelRetryOptions{
				MaxAttempts:      wdU32Ptr(3),
				InitialDelayMS:   wdU64Ptr(5),
				MaxDelayMS:       wdU64Ptr(10),
				RetryOnMidStream: wdBoolPtr(true),
			}),
		},
		DefaultProfileID: "assistant",
		ResolveCredential: func(context.Context, string) (string, error) {
			return "sk-test", nil
		},
		Protocol: proto,
	})
	if err != nil {
		t.Fatalf("CreateAgentServer: %v", err)
	}
	defer func() { _ = srv.Close(context.Background()) }()

	sess, err := srv.CreateSession(ctx, solarisagent.CreateSessionOptions{SessionID: "s-nodelta"})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}

	// Sub A: excludeTypes:["delta"] with default 128-item cap (would overflow on 400 deltas if not excluded!).
	subNoDelta, err := sess.Watch(ctx, solarisagent.WatchOptions{
		ExcludeTypes: []string{solarisagent.WatchEventTypeDelta},
	})
	if err != nil {
		t.Fatalf("Watch exclude delta: %v", err)
	}
	defer func() { _ = subNoDelta.Close() }()

	// Sub B: includeTypes:["usage","turn_completed","usage"] (omits snapshot + deduplicates!).
	subUsageDone, err := sess.Watch(ctx, solarisagent.WatchOptions{
		IncludeTypes: []string{
			solarisagent.WatchEventTypeUsage,
			solarisagent.WatchEventTypeTurnCompleted,
			solarisagent.WatchEventTypeUsage,
		},
	})
	if err != nil {
		t.Fatalf("Watch include usage/turn_completed: %v", err)
	}
	defer func() { _ = subUsageDone.Close() }()

	// Sub C: includeTypes:["snapshot","attempt_retry"].
	subRetry, err := sess.Watch(ctx, solarisagent.WatchOptions{
		IncludeTypes: []string{solarisagent.WatchEventTypeSnapshot, solarisagent.WatchEventTypeAttemptRetry},
	})
	if err != nil {
		t.Fatalf("Watch include snapshot/attempt_retry: %v", err)
	}
	defer func() { _ = subRetry.Close() }()

	if _, err := sess.Submit(ctx, "", "go"); err != nil {
		t.Fatalf("Submit: %v", err)
	}
	if err := sess.WhenIdle(ctx); err != nil {
		t.Fatalf("WhenIdle: %v", err)
	}

	// Drain Sub A — MUST receive snapshot, attempt_retry(hadDelta=true), usage(1 & 2), turn_completed, ZERO delta, ZERO slow-observer!
	evsA := wdCollectUntil(t, ctx, subNoDelta, func(evs []solarisagent.WatchEvent) bool {
		return len(evs) > 0 && evs[len(evs)-1]["type"] == solarisagent.WatchEventTypeTurnCompleted
	})
	if evsA[0]["type"] != solarisagent.WatchEventTypeSnapshot {
		t.Fatalf("Sub A frame 0 must be snapshot, got %+v", evsA[0])
	}
	var sawRetryHadDelta bool
	usageCountA := 0
	for _, ev := range evsA {
		if ev["type"] == solarisagent.WatchEventTypeDelta {
			t.Fatalf("Sub A must receive ZERO delta events, got %+v", ev)
		}
		if ev["type"] == solarisagent.WatchEventTypeAttemptRetry {
			if ev["hadDelta"] == true && ev["failedAttempt"] == uint64(1) && ev["nextAttempt"] == uint64(2) {
				sawRetryHadDelta = true
			}
		}
		if ev["type"] == solarisagent.WatchEventTypeUsage {
			usageCountA++
		}
	}
	if !sawRetryHadDelta || usageCountA != 2 {
		t.Fatalf("Sub A expected attempt_retry(hadDelta=true) and 2 usage events, got retry=%v usage=%d", sawRetryHadDelta, usageCountA)
	}

	// Drain Sub B — MUST skip snapshot and deliver ONLY [usage(failed), usage(succeeded), turn_completed]!
	evsB := wdCollectUntil(t, ctx, subUsageDone, func(evs []solarisagent.WatchEvent) bool {
		return len(evs) >= 3
	})
	gotTypesB := []string{evsB[0]["type"].(string), evsB[1]["type"].(string), evsB[2]["type"].(string)}
	wantTypesB := []string{
		solarisagent.WatchEventTypeUsage,
		solarisagent.WatchEventTypeUsage,
		solarisagent.WatchEventTypeTurnCompleted,
	}
	if !slices.Equal(gotTypesB, wantTypesB) {
		t.Fatalf("Sub B event sequence = %v, want %v", gotTypesB, wantTypesB)
	}

	// Drain Sub C — MUST receive [snapshot, attempt_retry(hadDelta: true)].
	evsC := wdCollectUntil(t, ctx, subRetry, func(evs []solarisagent.WatchEvent) bool { return len(evs) >= 2 })
	if evsC[0]["type"] != solarisagent.WatchEventTypeSnapshot ||
		evsC[1]["type"] != solarisagent.WatchEventTypeAttemptRetry ||
		evsC[1]["hadDelta"] != true {
		t.Fatalf("Sub C unexpected events: %+v", evsC)
	}

	// Part B: Verify `retryOnMidStream: false` STILL blocks retry when ZERO subscribers want `delta`!
	var noSubAttempts atomic.Int32
	noSubProto := &wdStreamProto{
		fn: func(_ context.Context, _ solarisagent.ModelRequest) (solarisagent.ModelStream, error) {
			noSubAttempts.Add(1)
			return &wdScriptedStream{
				events: []solarisagent.ModelEvent{
					{Kind: solarisagent.EventTextDelta, Text: "partial-chunk", BlockIndex: 0},
				},
				errAt: 1,
				err: solarisagent.NewModelError("transport", true, "midstream boom", map[string]any{
					"transport": map[string]any{"source": "stream-read-exception"},
				}),
			}, nil
		},
	}
	srvNoRetry, err := solarisagent.CreateAgentServer(ctx, solarisagent.AgentServerOptions{
		DataDir:   filepath.Join(t.TempDir(), "watch-had-delta-invariant"),
		Providers: []map[string]any{wdProvider()},
		Profiles: []*solarisagent.ProfileDefinition{
			wdProfile(t, &solarisagent.ModelRetryOptions{
				MaxAttempts:      wdU32Ptr(3),
				InitialDelayMS:   wdU64Ptr(5),
				MaxDelayMS:       wdU64Ptr(10),
				RetryOnMidStream: wdBoolPtr(false),
			}),
		},
		DefaultProfileID: "assistant",
		ResolveCredential: func(context.Context, string) (string, error) {
			return "sk-test", nil
		},
		Protocol: noSubProto,
	})
	if err != nil {
		t.Fatalf("CreateAgentServer noRetry: %v", err)
	}
	defer func() { _ = srvNoRetry.Close(context.Background()) }()

	sessNoSub, err := srvNoRetry.CreateSession(ctx, solarisagent.CreateSessionOptions{SessionID: "s-nosub"})
	if err != nil {
		t.Fatalf("CreateSession noSub: %v", err)
	}
	// Subscribe with excludeTypes:["delta"] (so HasWatchSubscribersFor("delta") == false!).
	subNoDelta2, err := sessNoSub.Watch(ctx, solarisagent.WatchOptions{
		ExcludeTypes: []string{solarisagent.WatchEventTypeDelta},
	})
	if err != nil {
		t.Fatalf("Watch noDelta2: %v", err)
	}
	defer func() { _ = subNoDelta2.Close() }()

	if _, err := sessNoSub.Submit(ctx, "", "fail midstream"); err != nil {
		t.Fatalf("Submit noSub: %v", err)
	}
	if err := sessNoSub.WhenIdle(ctx); err != nil {
		t.Fatalf("WhenIdle noSub: %v", err)
	}
	if got := noSubAttempts.Load(); got != 1 {
		t.Fatalf("retryOnMidStream=false MUST abort after 1 attempt even with zero delta subscribers, got %d attempts", got)
	}
}

// Scenarios 4, 5 & 6: 4 concurrent sub-agents interleaved streaming with causal-barrier delta coalescing, explicit false override, and byte-cap slow-observer.
func TestV120WatchMultiSubAgentInterleavedCoalescingAndCausalOrder(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()

	// Build expected per-conversation streams (4 concurrent conversations: main, c1, c2, c3).
	// - main: 50 text chunks
	// - c1: attempt 1 emits 25 text chunks + partial usage -> mid-stream error -> attempt 2 emits 30 text chunks -> done
	// - c2: 20 reasoning chunks (block 0) + 30 text chunks (block 1) -> done
	// - c3: 50 text chunks -> done
	var c1Attempt atomic.Int32
	expectedReply := map[string]string{}
	{
		var b strings.Builder
		for i := range 50 {
			fmt.Fprintf(&b, "m%02d|", i)
		}
		expectedReply["main"] = b.String()

		b.Reset()
		for i := range 30 {
			fmt.Fprintf(&b, "c1b-%02d|", i)
		}
		expectedReply["c1"] = b.String()

		b.Reset()
		for i := range 30 {
			fmt.Fprintf(&b, "c2t-%02d|", i)
		}
		expectedReply["c2"] = b.String()

		b.Reset()
		for i := range 50 {
			fmt.Fprintf(&b, "c3-%02d|", i)
		}
		expectedReply["c3"] = b.String()
	}
	var expectedC1Attempt1 strings.Builder
	for i := range 25 {
		fmt.Fprintf(&expectedC1Attempt1, "c1a-%02d|", i)
	}
	var expectedC2Reasoning strings.Builder
	for i := range 20 {
		fmt.Fprintf(&expectedC2Reasoning, "c2r-%02d|", i)
	}

	proto := &wdStreamProto{
		fn: func(_ context.Context, req solarisagent.ModelRequest) (solarisagent.ModelStream, error) {
			prompt := findFirstUserText(req)
			switch {
			case strings.Contains(prompt, "TASK:main"):
				evs := make([]solarisagent.ModelEvent, 0, 51)
				for i := range 50 {
					evs = append(evs, solarisagent.ModelEvent{
						Kind: solarisagent.EventTextDelta, Text: fmt.Sprintf("m%02d|", i), BlockIndex: 0,
					})
				}
				evs = append(evs, solarisagent.ModelEvent{
					Kind: solarisagent.EventDone, Text: expectedReply["main"], StopReason: "stop",
					Blocks:      []map[string]any{{"type": "text", "text": expectedReply["main"]}},
					Usage:       &solarisagent.Usage{Input: wdU64Ptr(10), Output: wdU64Ptr(50)},
					FinalFields: []string{"input", "output"},
				})
				return &wdScriptedStream{events: evs, errAt: -1, delay: 200 * time.Microsecond}, nil

			case strings.Contains(prompt, "TASK:c1"):
				if c1Attempt.Add(1) == 1 {
					evs := make([]solarisagent.ModelEvent, 0, 26)
					for i := range 25 {
						evs = append(evs, solarisagent.ModelEvent{
							Kind: solarisagent.EventTextDelta, Text: fmt.Sprintf("c1a-%02d|", i), BlockIndex: 0,
						})
					}
					evs = append(evs, solarisagent.ModelEvent{
						Kind:        solarisagent.EventUsage,
						Usage:       &solarisagent.Usage{Input: wdU64Ptr(5), Output: wdU64Ptr(12)},
						FinalFields: []string{"input", "output"},
					})
					return &wdScriptedStream{
						events: evs, errAt: len(evs), delay: 200 * time.Microsecond,
						err: solarisagent.NewModelError("transport", true, "c1 stream drop", map[string]any{
							"transport": map[string]any{"source": "stream-read-exception"},
						}),
					}, nil
				}
				evs := make([]solarisagent.ModelEvent, 0, 31)
				for i := range 30 {
					evs = append(evs, solarisagent.ModelEvent{
						Kind: solarisagent.EventTextDelta, Text: fmt.Sprintf("c1b-%02d|", i), BlockIndex: 0,
					})
				}
				evs = append(evs, solarisagent.ModelEvent{
					Kind: solarisagent.EventDone, Text: expectedReply["c1"], StopReason: "stop",
					Blocks:      []map[string]any{{"type": "text", "text": expectedReply["c1"]}},
					Usage:       &solarisagent.Usage{Input: wdU64Ptr(10), Output: wdU64Ptr(30)},
					FinalFields: []string{"input", "output"},
				})
				return &wdScriptedStream{events: evs, errAt: -1, delay: 200 * time.Microsecond}, nil

			case strings.Contains(prompt, "TASK:c2"):
				evs := make([]solarisagent.ModelEvent, 0, 51)
				for i := range 20 {
					evs = append(evs, solarisagent.ModelEvent{
						Kind: solarisagent.EventReasoningDelta, Text: fmt.Sprintf("c2r-%02d|", i), BlockIndex: 0,
					})
				}
				for i := range 30 {
					evs = append(evs, solarisagent.ModelEvent{
						Kind: solarisagent.EventTextDelta, Text: fmt.Sprintf("c2t-%02d|", i), BlockIndex: 1,
					})
				}
				evs = append(evs, solarisagent.ModelEvent{
					Kind: solarisagent.EventDone, Text: expectedReply["c2"], StopReason: "stop",
					Blocks: []map[string]any{
						{"type": "reasoning", "text": expectedC2Reasoning.String()},
						{"type": "text", "text": expectedReply["c2"]},
					},
					Usage:       &solarisagent.Usage{Input: wdU64Ptr(10), Output: wdU64Ptr(50)},
					FinalFields: []string{"input", "output"},
				})
				return &wdScriptedStream{events: evs, errAt: -1, delay: 200 * time.Microsecond}, nil

			default:
				evs := make([]solarisagent.ModelEvent, 0, 51)
				for i := range 50 {
					evs = append(evs, solarisagent.ModelEvent{
						Kind: solarisagent.EventTextDelta, Text: fmt.Sprintf("c3-%02d|", i), BlockIndex: 0,
					})
				}
				evs = append(evs, solarisagent.ModelEvent{
					Kind: solarisagent.EventDone, Text: expectedReply["c3"], StopReason: "stop",
					Blocks:      []map[string]any{{"type": "text", "text": expectedReply["c3"]}},
					Usage:       &solarisagent.Usage{Input: wdU64Ptr(10), Output: wdU64Ptr(50)},
					FinalFields: []string{"input", "output"},
				})
				return &wdScriptedStream{events: evs, errAt: -1, delay: 200 * time.Microsecond}, nil
			}
		},
	}

	srv, err := solarisagent.CreateAgentServer(ctx, solarisagent.AgentServerOptions{
		DataDir:   filepath.Join(t.TempDir(), "watch-multi-coalesce"),
		Providers: []map[string]any{wdProvider()},
		Profiles: []*solarisagent.ProfileDefinition{
			wdProfile(t, &solarisagent.ModelRetryOptions{
				MaxAttempts:      wdU32Ptr(3),
				InitialDelayMS:   wdU64Ptr(5),
				MaxDelayMS:       wdU64Ptr(10),
				RetryOnMidStream: wdBoolPtr(true),
			}),
		},
		DefaultProfileID: "assistant",
		ResolveCredential: func(context.Context, string) (string, error) {
			return "sk-test", nil
		},
		Protocol: proto,
		Watch: &solarisagent.WatchServerOptions{
			MaxQueueItems:  wdIntPtr(512),
			MaxQueueBytes:  wdIntPtr(4_194_304),
			CoalesceDeltas: wdBoolPtr(true),
		},
	})
	if err != nil {
		t.Fatalf("CreateAgentServer: %v", err)
	}
	defer func() { _ = srv.Close(context.Background()) }()

	sess, err := srv.CreateSession(ctx, solarisagent.CreateSessionOptions{SessionID: "s-multi"})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}

	// Create 3 child conversations (total 4 active streams: main, c1, c2, c3).
	for _, cid := range []string{"c1", "c2", "c3"} {
		if _, err := sess.Conversations().Create(ctx, solarisagent.CreateConversationOptions{
			ConversationID: cid,
			ParentID:       solarisagent.RootConversationID,
			ProfileID:      "assistant",
		}); err != nil {
			t.Fatalf("Create conversation %s: %v", cid, err)
		}
	}

	// Sub 1: Inherits server coalesceDeltas=true, overrides maxQueueItems=64 (small enough that 205 raw deltas would overflow without coalescing!).
	subCoalesce, err := sess.Watch(ctx, solarisagent.WatchOptions{
		MaxQueueItems: wdIntPtr(64),
	})
	if err != nil {
		t.Fatalf("Watch subCoalesce: %v", err)
	}
	defer func() { _ = subCoalesce.Close() }()

	// Sub 2: Explicit CoalesceDeltas: false overrides server true (larger queue 512 so we observe uncoalesced deltas).
	subRaw, err := sess.Watch(ctx, solarisagent.WatchOptions{
		CoalesceDeltas: wdBoolPtr(false),
		MaxQueueItems:  wdIntPtr(512),
	})
	if err != nil {
		t.Fatalf("Watch subRaw: %v", err)
	}
	defer func() { _ = subRaw.Close() }()

	// Sub 3: Small byte cap (1024 B) + coalesceDeltas=true -> MUST hit 503 slow-observer on byte cap with exact lastCommitSeq!
	subByteCap, err := sess.Watch(ctx, solarisagent.WatchOptions{
		MaxQueueBytes:  wdIntPtr(solarisagent.MinWatchQueueBytes),
		CoalesceDeltas: wdBoolPtr(true),
	})
	if err != nil {
		t.Fatalf("Watch subByteCap: %v", err)
	}
	defer func() { _ = subByteCap.Close() }()

	// Read frame-0 snapshot on subByteCap so its lastDeliveredSeq advances to initial snapshot commitSeq!
	byteSnap := wdNextEvent(t, ctx, subByteCap)
	snapSeq, _ := byteSnap["commitSeq"].(uint64)
	if byteSnap["type"] != solarisagent.WatchEventTypeSnapshot || snapSeq == 0 {
		t.Fatalf("expected non-zero snapshot commitSeq on subByteCap, got %+v", byteSnap)
	}

	// Launch all 4 conversations concurrently WITHOUT draining subCoalesce/subRaw/subByteCap until all turns finish!
	for _, cid := range []string{"main", "c1", "c2", "c3"} {
		if _, err := sess.Submit(ctx, cid, "TASK:"+cid); err != nil {
			t.Fatalf("Submit %s: %v", cid, err)
		}
	}
	if err := sess.WhenIdle(ctx); err != nil {
		t.Fatalf("WhenIdle: %v", err)
	}

	// 1. Drain subCoalesce: ALL 4 conversations complete with ZERO slow-observer, 100% lossless text, and strict causal order!
	completed := map[string]bool{}
	evsCoalesced := wdCollectUntil(t, ctx, subCoalesce, func(evs []solarisagent.WatchEvent) bool {
		if len(evs) > 0 && evs[len(evs)-1]["type"] == solarisagent.WatchEventTypeTurnCompleted {
			completed[evs[len(evs)-1]["conversationId"].(string)] = true
		}
		return len(completed) == 4
	})

	textByConv := map[string]*strings.Builder{}
	var c1Att1Text, c1Att2Text, c2ReasonText strings.Builder
	var c1Order []string
	coalescedDeltaCount := 0
	for _, ev := range evsCoalesced {
		cid, _ := ev["conversationId"].(string)
		typ, _ := ev["type"].(string)
		if typ == solarisagent.WatchEventTypeDelta {
			coalescedDeltaCount++
			kind, _ := ev["kind"].(string)
			txt, _ := ev["text"].(string)
			att, _ := ev["attempt"].(uint64)
			if cid == "c1" {
				if att == 1 {
					c1Att1Text.WriteString(txt)
					c1Order = append(c1Order, "delta:1")
				} else {
					c1Att2Text.WriteString(txt)
					c1Order = append(c1Order, "delta:2")
				}
			} else if cid == "c2" && kind == "reasoning" {
				c2ReasonText.WriteString(txt)
			} else {
				if textByConv[cid] == nil {
					textByConv[cid] = &strings.Builder{}
				}
				textByConv[cid].WriteString(txt)
			}
		} else if cid == "c1" {
			switch typ {
			case solarisagent.WatchEventTypeUsage:
				c1Order = append(c1Order, fmt.Sprintf("usage:%v", ev["attempt"]))
			case solarisagent.WatchEventTypeAttemptRetry:
				c1Order = append(c1Order, "attempt_retry")
			case solarisagent.WatchEventTypeTurnCompleted:
				c1Order = append(c1Order, "turn_completed")
			}
		}
	}

	if textByConv["main"] == nil || textByConv["main"].String() != expectedReply["main"] {
		t.Fatalf("main lossless mismatch: got len=%d want len=%d", len(textByConv["main"].String()), len(expectedReply["main"]))
	}
	if textByConv["c3"] == nil || textByConv["c3"].String() != expectedReply["c3"] {
		t.Fatalf("c3 lossless mismatch")
	}
	if textByConv["c2"] == nil || textByConv["c2"].String() != expectedReply["c2"] || c2ReasonText.String() != expectedC2Reasoning.String() {
		t.Fatalf("c2 reasoning/text separation mismatch: reason=%q text=%q", c2ReasonText.String(), textByConv["c2"].String())
	}
	if c1Att1Text.String() != expectedC1Attempt1.String() || c1Att2Text.String() != expectedReply["c1"] {
		t.Fatalf("c1 attempt 1/2 lossless mismatch: att1=%q att2=%q", c1Att1Text.String(), c1Att2Text.String())
	}
	// Verify strict causal order for c1: delta:1 -> usage:1 -> attempt_retry -> delta:2 -> usage:2 -> turn_completed.
	wantC1Order := []string{"delta:1", "usage:1", "attempt_retry", "delta:2", "usage:2", "turn_completed"}
	if !slices.Equal(c1Order, wantC1Order) {
		t.Fatalf("c1 causal order violated: got %v, want %v", c1Order, wantC1Order)
	}
	// Verify dramatic coalescing compaction (205 raw deltas collapsed into ~6 slots!).
	if coalescedDeltaCount > 20 {
		t.Fatalf("expected coalescing to collapse 205 raw deltas dramatically, got %d delta frames", coalescedDeltaCount)
	}

	// 2. Drain subRaw: explicit CoalesceDeltas: false overrides server true -> receives ALL 205 individual deltas!
	completedRaw := map[string]bool{}
	evsRaw := wdCollectUntil(t, ctx, subRaw, func(evs []solarisagent.WatchEvent) bool {
		if len(evs) > 0 && evs[len(evs)-1]["type"] == solarisagent.WatchEventTypeTurnCompleted {
			completedRaw[evs[len(evs)-1]["conversationId"].(string)] = true
		}
		return len(completedRaw) == 4
	})
	rawDeltaCount := 0
	for _, ev := range evsRaw {
		if ev["type"] == solarisagent.WatchEventTypeDelta {
			rawDeltaCount++
		}
	}
	if rawDeltaCount != 205 {
		t.Fatalf("explicit CoalesceDeltas:false must deliver all 205 individual deltas, got %d", rawDeltaCount)
	}

	// 3. subByteCap: MUST fail with 503 slow-observer carrying lastCommitSeq == snapSeq!
	_, bErr := subByteCap.Next(ctx)
	se, ok := solarisagent.AsServiceError(bErr)
	if !ok || se.Code != "slow-observer" || se.Status != 503 || se.Details["constraint"] != "observation" {
		t.Fatalf("expected 503 slow-observer on subByteCap, got %v", bErr)
	}
	if se.Details["lastCommitSeq"] != snapSeq {
		t.Fatalf("subByteCap lastCommitSeq = %v, want %d", se.Details["lastCommitSeq"], snapSeq)
	}
}

// Scenarios 7, 10, 11 & 13: Precedence across Create/Open/Fork, ConversationHandle.Watch parity, oversized frame-0 snapshot, filtered commitSeq invariance, and zero implementationHash v7 / UpdateSurface drift.
func TestV120WatchPrecedenceLifecycleHandleAndZeroFingerprintDrift(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	// Emit 10 chunks per call so we can test server default `CoalesceDeltas: true` & `MaxQueueItems: 4`.
	proto := &wdStreamProto{
		fn: func(_ context.Context, _ solarisagent.ModelRequest) (solarisagent.ModelStream, error) {
			evs := make([]solarisagent.ModelEvent, 0, 11)
			var full strings.Builder
			for i := range 10 {
				chunk := fmt.Sprintf("k%d-", i)
				full.WriteString(chunk)
				evs = append(evs, solarisagent.ModelEvent{
					Kind: solarisagent.EventTextDelta, Text: chunk, BlockIndex: 0,
				})
			}
			evs = append(evs, solarisagent.ModelEvent{
				Kind: solarisagent.EventDone, Text: full.String(), StopReason: "stop",
				Blocks:      []map[string]any{{"type": "text", "text": full.String()}},
				Usage:       &solarisagent.Usage{Input: wdU64Ptr(8), Output: wdU64Ptr(10)},
				FinalFields: []string{"input", "output"},
			})
			return &wdScriptedStream{events: evs, errAt: -1}, nil
		},
	}

	dataDir := filepath.Join(t.TempDir(), "watch-lifecycle")
	srv1, err := solarisagent.CreateAgentServer(ctx, solarisagent.AgentServerOptions{
		DataDir:          dataDir,
		Providers:        []map[string]any{wdProvider()},
		Profiles:         []*solarisagent.ProfileDefinition{wdProfile(t, nil)},
		DefaultProfileID: "assistant",
		ResolveCredential: func(context.Context, string) (string, error) {
			return "sk-test", nil
		},
		Protocol: proto,
		Watch: &solarisagent.WatchServerOptions{
			MaxQueueItems:  wdIntPtr(16),
			MaxQueueBytes:  wdIntPtr(65_536),
			CoalesceDeltas: wdBoolPtr(true),
		},
	})
	if err != nil {
		t.Fatalf("CreateAgentServer srv1: %v", err)
	}

	sess1, err := srv1.CreateSession(ctx, solarisagent.CreateSessionOptions{
		SessionID: "s-life",
		Metadata:  map[string]any{"pad": strings.Repeat("M", 1_500)},
	})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	view1, err := sess1.View()
	if err != nil {
		t.Fatalf("View 1: %v", err)
	}
	hash1, _ := view1.Implementation["boundHash"].(string)
	if hash1 == "" {
		t.Fatalf("expected non-empty boundHash, got %+v", view1.Implementation)
	}

	childH, err := sess1.Conversations().Create(ctx, solarisagent.CreateConversationOptions{
		ConversationID: "child-scope",
		ParentID:       solarisagent.RootConversationID,
		ProfileID:      "assistant",
	})
	if err != nil {
		t.Fatalf("Create child-scope: %v", err)
	}

	// ConversationHandle.Watch pins ConversationID = h.ID() (overriding bogus opts.ConversationID!)
	// while forwarding ExcludeTypes and CoalesceDeltas!
	childWatch, err := childH.Watch(ctx, solarisagent.WatchOptions{
		ConversationID: "main", // MUST be overridden to "child-scope"!
		ExcludeTypes:   []string{solarisagent.WatchEventTypeSnapshot},
	})
	if err != nil {
		t.Fatalf("ConversationHandle.Watch: %v", err)
	}

	// Oversized frame-0 snapshot test: create 6 conversations so serialized snapshot JSON > 1024 B!
	for i := range 6 {
		cid := fmt.Sprintf("oversized-snap-%d-aaaaaaaaaaaaaaaaaaaaaa", i)
		if _, err := sess1.Conversations().Create(ctx, solarisagent.CreateConversationOptions{
			ConversationID: cid,
			ParentID:       solarisagent.RootConversationID,
			ProfileID:      "assistant",
		}); err != nil {
			t.Fatalf("Create %s: %v", cid, err)
		}
	}
	overSnapWatch, err := sess1.Watch(ctx, solarisagent.WatchOptions{
		MaxQueueBytes: wdIntPtr(solarisagent.MinWatchQueueBytes),
	})
	if err != nil {
		t.Fatalf("Watch oversized frame-0 snapshot: %v", err)
	}
	overSnap := wdNextEvent(t, ctx, overSnapWatch)
	if overSnap["type"] != solarisagent.WatchEventTypeSnapshot {
		t.Fatalf("expected oversized frame-0 snapshot delivered unconditionally, got %+v", overSnap)
	}
	rawSnapBytes, err := json.Marshal(overSnap)
	if err != nil || len(rawSnapBytes) <= solarisagent.MinWatchQueueBytes {
		t.Fatalf("expected snapshot JSON > %d bytes, got %d (err=%v)", solarisagent.MinWatchQueueBytes, len(rawSnapBytes), err)
	}
	_ = overSnapWatch.Close()

	// Unread oversized frame-0 snapshot overflows on first subsequent event with lastCommitSeq == 0.
	overSnapUnread, err := sess1.Watch(ctx, solarisagent.WatchOptions{
		MaxQueueBytes: wdIntPtr(solarisagent.MinWatchQueueBytes),
	})
	if err != nil {
		t.Fatalf("Watch overSnapUnread: %v", err)
	}

	// Test filtered committed events NOT advancing lastCommitSeq!
	filteredWatch, err := sess1.Watch(ctx, solarisagent.WatchOptions{
		IncludeTypes:   []string{solarisagent.WatchEventTypeDelta},
		MaxQueueItems:  wdIntPtr(1),
		CoalesceDeltas: wdBoolPtr(false),
	})
	if err != nil {
		t.Fatalf("Watch filteredWatch: %v", err)
	}

	// Run turns on BOTH main and child-scope!
	if _, err := sess1.Submit(ctx, "main", "main msg"); err != nil {
		t.Fatalf("Submit main: %v", err)
	}
	if _, err := childH.Submit(ctx, "child msg"); err != nil {
		t.Fatalf("childH.Submit: %v", err)
	}
	if err := sess1.WhenIdle(ctx); err != nil {
		t.Fatalf("WhenIdle: %v", err)
	}

	// childWatch MUST ONLY see "child-scope" events (zero "main" events, zero "snapshot") and coalesced deltas!
	childEvs := wdCollectUntil(t, ctx, childWatch, func(evs []solarisagent.WatchEvent) bool {
		return len(evs) > 0 && evs[len(evs)-1]["type"] == solarisagent.WatchEventTypeTurnCompleted
	})
	childDeltaFrames := 0
	var childText strings.Builder
	for _, ev := range childEvs {
		if ev["type"] == solarisagent.WatchEventTypeSnapshot {
			t.Fatalf("childWatch excluded snapshot, got %+v", ev)
		}
		if ev["conversationId"] != "child-scope" {
			t.Fatalf("childWatch leaked foreign conversationId=%v: %+v", ev["conversationId"], ev)
		}
		if ev["type"] == solarisagent.WatchEventTypeDelta {
			childDeltaFrames++
			childText.WriteString(ev["text"].(string))
		}
	}
	if childText.String() != "k0-k1-k2-k3-k4-k5-k6-k7-k8-k9-" || childDeltaFrames > 2 {
		t.Fatalf("childWatch coalescing mismatch: frames=%d text=%q", childDeltaFrames, childText.String())
	}
	_ = childWatch.Close()

	// overSnapUnread had an unread >1024 B snapshot when main/child turns emitted -> MUST fail with 503 slow-observer & lastCommitSeq == 0!
	_, osErr := overSnapUnread.Next(ctx)
	ose, ok := solarisagent.AsServiceError(osErr)
	if !ok || ose.Code != "slow-observer" || ose.Details["lastCommitSeq"] != uint64(0) {
		t.Fatalf("expected 503 slow-observer with lastCommitSeq=0 on unread oversized snapshot, got %+v (err=%v)", ose, osErr)
	}
	_ = overSnapUnread.Close()

	// filteredWatch (includeTypes:["delta"], maxQueueItems:1, coalesce:false) overflowed on 10 deltas ->
	// ALL committed events (turn_started, usage, turn_completed, etc.) were filtered out so lastCommitSeq MUST be 0!
	_, fErr := filteredWatch.Next(ctx)
	fse, ok := solarisagent.AsServiceError(fErr)
	if !ok || fse.Code != "slow-observer" || fse.Details["lastCommitSeq"] != uint64(0) {
		t.Fatalf("filtered-out committed events must NOT advance lastCommitSeq, got %+v (err=%v)", fse, fErr)
	}
	_ = filteredWatch.Close()

	// UpdateSurface MUST NOT change watch defaults or cause fingerprint mismatch!
	if _, err := srv1.UpdateSurface(ctx, solarisagent.UpdateSurfacePatch{
		WorkspaceInstructions: solarisagent.Set("updated instructions"),
	}); err != nil {
		t.Fatalf("UpdateSurface: %v", err)
	}

	// ForkSession MUST inherit server watch defaults (coalesceDeltas=true)!
	forked, err := srv1.ForkSession(ctx, "s-life", solarisagent.ForkSessionOptions{NewSessionID: "s-forked"})
	if err != nil {
		t.Fatalf("ForkSession: %v", err)
	}
	forkWatch, err := forked.Watch(ctx, solarisagent.WatchOptions{
		ExcludeTypes: []string{solarisagent.WatchEventTypeSnapshot},
	})
	if err != nil {
		t.Fatalf("forked.Watch: %v", err)
	}
	if _, err := forked.Submit(ctx, "main", "fork turn"); err != nil {
		t.Fatalf("forked.Submit: %v", err)
	}
	if err := forked.WhenIdle(ctx); err != nil {
		t.Fatalf("forked.WhenIdle: %v", err)
	}
	forkEvs := wdCollectUntil(t, ctx, forkWatch, func(evs []solarisagent.WatchEvent) bool {
		return len(evs) > 0 && evs[len(evs)-1]["type"] == solarisagent.WatchEventTypeTurnCompleted
	})
	forkDeltaFrames := 0
	for _, ev := range forkEvs {
		if ev["type"] == solarisagent.WatchEventTypeDelta {
			forkDeltaFrames++
		}
	}
	if forkDeltaFrames > 2 {
		t.Fatalf("ForkSession must inherit server coalesceDeltas=true, got %d delta frames", forkDeltaFrames)
	}
	_ = forkWatch.Close()

	if err := srv1.Close(ctx); err != nil {
		t.Fatalf("srv1.Close: %v", err)
	}

	// Cold reopen with DIFFERENT AgentServerOptions.Watch -> implementationHash v7 MUST be 100% identical (compatible: true),
	// AND OpenSession MUST inherit the new server's watch defaults (coalesceDeltas=false)!
	srv2, err := solarisagent.CreateAgentServer(ctx, solarisagent.AgentServerOptions{
		DataDir:          dataDir,
		Providers:        []map[string]any{wdProvider()},
		Profiles:         []*solarisagent.ProfileDefinition{wdProfile(t, nil)},
		DefaultProfileID: "assistant",
		ResolveCredential: func(context.Context, string) (string, error) {
			return "sk-test", nil
		},
		Protocol: proto,
		Watch: &solarisagent.WatchServerOptions{
			MaxQueueItems:  wdIntPtr(256),
			MaxQueueBytes:  wdIntPtr(2_097_152),
			CoalesceDeltas: wdBoolPtr(false),
		},
	})
	if err != nil {
		t.Fatalf("CreateAgentServer srv2: %v", err)
	}
	defer func() { _ = srv2.Close(context.Background()) }()

	reopened, err := srv2.OpenSession(ctx, "s-life", solarisagent.OpenSessionOptions{})
	if err != nil {
		t.Fatalf("OpenSession: %v", err)
	}
	view2, err := reopened.View()
	if err != nil {
		t.Fatalf("View 2: %v", err)
	}
	bound2, _ := view2.Implementation["boundHash"].(string)
	avail2, _ := view2.Implementation["availableHash"].(string)
	if !view2.Compatible || bound2 != hash1 || avail2 != hash1 {
		t.Fatalf("Watch options must NOT affect implementationHash v7: compat=%v bound=%q avail=%q want=%q",
			view2.Compatible, bound2, avail2, hash1)
	}

	openWatch, err := reopened.Watch(ctx, solarisagent.WatchOptions{
		ExcludeTypes: []string{solarisagent.WatchEventTypeSnapshot},
	})
	if err != nil {
		t.Fatalf("reopened.Watch: %v", err)
	}
	if _, err := reopened.Submit(ctx, "main", "reopened turn"); err != nil {
		t.Fatalf("reopened.Submit: %v", err)
	}
	if err := reopened.WhenIdle(ctx); err != nil {
		t.Fatalf("reopened.WhenIdle: %v", err)
	}
	openEvs := wdCollectUntil(t, ctx, openWatch, func(evs []solarisagent.WatchEvent) bool {
		return len(evs) > 0 && evs[len(evs)-1]["type"] == solarisagent.WatchEventTypeTurnCompleted
	})
	openDeltas := 0
	for _, ev := range openEvs {
		if ev["type"] == solarisagent.WatchEventTypeDelta {
			openDeltas++
		}
	}
	if openDeltas != 10 {
		t.Fatalf("OpenSession must inherit srv2 coalesceDeltas=false (10 deltas), got %d", openDeltas)
	}
	_ = openWatch.Close()
}

// Scenario 14: Dynamic growable ring > 128 items & high-concurrency -race stress across subscribe/emit/coalesce/overflow/close.
func TestV120WatchGrowableRingOverDefaultAndConcurrentRaceStress(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()

	// Emit 300 uncoalesced deltas in a single turn to prove growable ring scales cleanly beyond 128 items!
	proto := &wdStreamProto{
		fn: func(_ context.Context, _ solarisagent.ModelRequest) (solarisagent.ModelStream, error) {
			evs := make([]solarisagent.ModelEvent, 0, 301)
			var full strings.Builder
			for i := range 300 {
				chunk := fmt.Sprintf("w%03d ", i)
				full.WriteString(chunk)
				evs = append(evs, solarisagent.ModelEvent{
					Kind: solarisagent.EventTextDelta, Text: chunk, BlockIndex: 0,
				})
			}
			evs = append(evs, solarisagent.ModelEvent{
				Kind: solarisagent.EventDone, Text: full.String(), StopReason: "stop",
				Blocks:      []map[string]any{{"type": "text", "text": full.String()}},
				Usage:       &solarisagent.Usage{Input: wdU64Ptr(5), Output: wdU64Ptr(300)},
				FinalFields: []string{"input", "output"},
			})
			return &wdScriptedStream{events: evs, errAt: -1}, nil
		},
	}

	srv, err := solarisagent.CreateAgentServer(ctx, solarisagent.AgentServerOptions{
		DataDir:          filepath.Join(t.TempDir(), "watch-grow-race"),
		Providers:        []map[string]any{wdProvider()},
		Profiles:         []*solarisagent.ProfileDefinition{wdProfile(t, nil)},
		DefaultProfileID: "assistant",
		ResolveCredential: func(context.Context, string) (string, error) {
			return "sk-test", nil
		},
		Protocol: proto,
	})
	if err != nil {
		t.Fatalf("CreateAgentServer: %v", err)
	}
	defer func() { _ = srv.Close(context.Background()) }()

	sess, err := srv.CreateSession(ctx, solarisagent.CreateSessionOptions{SessionID: "s-grow"})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}

	// Subscribe with MaxQueueItems=512 (4x legacy 128 limit), CoalesceDeltas=false; do NOT read until turn finishes!
	bigStream, err := sess.Watch(ctx, solarisagent.WatchOptions{
		MaxQueueItems:  wdIntPtr(512),
		CoalesceDeltas: wdBoolPtr(false),
	})
	if err != nil {
		t.Fatalf("Watch bigStream: %v", err)
	}
	if _, err := sess.Submit(ctx, "", "burst 300"); err != nil {
		t.Fatalf("Submit: %v", err)
	}
	if err := sess.WhenIdle(ctx); err != nil {
		t.Fatalf("WhenIdle: %v", err)
	}
	evs := wdCollectUntil(t, ctx, bigStream, func(evs []solarisagent.WatchEvent) bool {
		return len(evs) > 0 && evs[len(evs)-1]["type"] == solarisagent.WatchEventTypeTurnCompleted
	})
	deltaSeq := 0
	for _, ev := range evs {
		if ev["type"] == solarisagent.WatchEventTypeDelta {
			want := fmt.Sprintf("w%03d ", deltaSeq)
			if ev["text"] != want {
				t.Fatalf("FIFO mismatch at delta #%d: got %q want %q", deltaSeq, ev["text"], want)
			}
			deltaSeq++
		}
	}
	if deltaSeq != 300 {
		t.Fatalf("expected all 300 uncoalesced deltas in grown 512-item ring, got %d", deltaSeq)
	}
	_ = bigStream.Close()

	// Concurrent -race stress: 3 conversations submitting turns while 8 concurrent watch goroutines
	// subscribe, read, coalesce, overflow, and close simultaneously!
	for _, cid := range []string{"r1", "r2"} {
		if _, err := sess.Conversations().Create(ctx, solarisagent.CreateConversationOptions{
			ConversationID: cid,
			ParentID:       solarisagent.RootConversationID,
			ProfileID:      "assistant",
		}); err != nil {
			t.Fatalf("Create %s: %v", cid, err)
		}
	}

	var wg sync.WaitGroup
	stopStress := make(chan struct{})

	watchConfigs := []solarisagent.WatchOptions{
		{MaxQueueItems: wdIntPtr(64), CoalesceDeltas: wdBoolPtr(true)},
		{MaxQueueItems: wdIntPtr(4), CoalesceDeltas: wdBoolPtr(false)}, // intentionally overflows
		{ExcludeTypes: []string{solarisagent.WatchEventTypeDelta}},
		{IncludeTypes: []string{solarisagent.WatchEventTypeUsage, solarisagent.WatchEventTypeTurnCompleted}},
		{ConversationID: "r1", MaxQueueItems: wdIntPtr(32), CoalesceDeltas: wdBoolPtr(true)},
		{ConversationID: "r2", ExcludeTypes: []string{solarisagent.WatchEventTypeSnapshot}},
		{MaxQueueItems: wdIntPtr(256), MaxQueueBytes: wdIntPtr(4096), CoalesceDeltas: wdBoolPtr(true)},
		{MaxQueueItems: wdIntPtr(1), MaxQueueBytes: wdIntPtr(1024), CoalesceDeltas: wdBoolPtr(true)},
	}

	for idx, wcfg := range watchConfigs {
		wg.Add(1)
		go func(i int, cfg solarisagent.WatchOptions) {
			defer wg.Done()
			for round := range 3 {
				select {
				case <-stopStress:
					return
				default:
				}
				ws, wErr := sess.Watch(ctx, cfg)
				if wErr != nil {
					if !solarisagent.IsErrorCode(wErr, "session-closed") {
						t.Errorf("stress watcher %d round %d Watch err: %v", i, round, wErr)
					}
					return
				}
				readCtx, readCancel := context.WithTimeout(ctx, 150*time.Millisecond)
				count := 0
				for _, evErr := range ws.Events(readCtx) {
					if evErr != nil {
						if !solarisagent.IsErrorCode(evErr, "slow-observer") &&
							!errors.Is(evErr, context.DeadlineExceeded) &&
							!errors.Is(evErr, context.Canceled) {
							t.Errorf("stress watcher %d round %d unexpected err: %v", i, round, evErr)
						}
						break
					}
					count++
					if i%3 == 0 && count >= 15 {
						break
					}
				}
				readCancel()
				_ = ws.Close()
			}
		}(idx, wcfg)
	}

	for _, cid := range []string{"main", "r1", "r2"} {
		wg.Add(1)
		go func(c string) {
			defer wg.Done()
			for k := range 2 {
				if _, err := sess.Submit(ctx, c, fmt.Sprintf("stress-%s-%d", c, k)); err != nil {
					t.Errorf("Submit %s-%d: %v", c, k, err)
					return
				}
			}
		}(cid)
	}

	if err := sess.WhenIdle(ctx); err != nil {
		t.Fatalf("WhenIdle stress: %v", err)
	}
	close(stopStress)
	wg.Wait()
}
