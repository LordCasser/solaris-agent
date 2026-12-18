package solarisagent_test

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	solarisagent "github.com/LordCasser/solaris-agent/go/v2"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	"github.com/LordCasser/solaris-agent/go/v2/internal/storage"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

// v150GatedStream yields initial events immediately, signals `readyCh` once every initial event
// has been delivered to Next(), and then blocks until `ctx.Done()` or `releaseCh` closes,
// after which it yields trailing events (or returns trailingErr / ctx.Err()).
type v150GatedStream struct {
	initial     []solarisagent.ModelEvent
	trailing    []solarisagent.ModelEvent
	trailingErr error
	idx         int
	phase       int // 0 = initial, 1 = waiting, 2 = trailing
	readyOnce   sync.Once
	readyCh     chan struct{}
	releaseCh   <-chan struct{}
	onCancelErr error
}

func newV150GatedStream(
	initial []solarisagent.ModelEvent,
	readyCh chan struct{},
	releaseCh <-chan struct{},
	trailing []solarisagent.ModelEvent,
	trailingErr error,
) *v150GatedStream {
	return &v150GatedStream{
		initial:     initial,
		trailing:    trailing,
		trailingErr: trailingErr,
		readyCh:     readyCh,
		releaseCh:   releaseCh,
	}
}

func (s *v150GatedStream) Next(ctx context.Context) (solarisagent.ModelEvent, error) {
	if s.phase == 0 {
		if s.idx < len(s.initial) {
			ev := s.initial[s.idx]
			s.idx++
			return ev, nil
		}
		s.phase = 1
		s.idx = 0
		if s.readyCh != nil {
			s.readyOnce.Do(func() { close(s.readyCh) })
		}
	}
	if s.phase == 1 {
		select {
		case <-ctx.Done():
			if s.onCancelErr != nil {
				return solarisagent.ModelEvent{}, s.onCancelErr
			}
			return solarisagent.ModelEvent{}, ctx.Err()
		case <-s.releaseCh:
			s.phase = 2
		}
	}
	if s.trailingErr != nil {
		return solarisagent.ModelEvent{}, s.trailingErr
	}
	if s.idx < len(s.trailing) {
		ev := s.trailing[s.idx]
		s.idx++
		return ev, nil
	}
	return solarisagent.ModelEvent{}, io.EOF
}

func (s *v150GatedStream) Close() error { return nil }

type v150ScriptProto struct {
	mu       sync.Mutex
	requests []solarisagent.ModelRequest
	handlers []func(ctx context.Context, req solarisagent.ModelRequest) (solarisagent.ModelStream, error)
}

func (p *v150ScriptProto) Stream(ctx context.Context, req solarisagent.ModelRequest) (solarisagent.ModelStream, error) {
	p.mu.Lock()
	p.requests = append(p.requests, req)
	var h func(context.Context, solarisagent.ModelRequest) (solarisagent.ModelStream, error)
	if len(p.handlers) > 0 {
		h = p.handlers[0]
		p.handlers = p.handlers[1:]
	}
	p.mu.Unlock()
	if h == nil {
		return v150DoneTextStream("fallback-reply"), nil
	}
	return h(ctx, req)
}

func (p *v150ScriptProto) Requests() []solarisagent.ModelRequest {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]solarisagent.ModelRequest, len(p.requests))
	copy(out, p.requests)
	return out
}

func v150DoneTextStream(text string) solarisagent.ModelStream {
	inTok := uint64(25)
	outTok := uint64(10)
	return &smokeStaticStream{
		events: []solarisagent.ModelEvent{
			{Kind: solarisagent.EventTextDelta, Text: text, BlockIndex: 0},
			{
				Kind:        solarisagent.EventDone,
				Text:        text,
				StopReason:  "stop",
				Blocks:      []map[string]any{{"type": "text", "text": text}},
				Usage:       &solarisagent.Usage{Input: &inTok, Output: &outTok},
				FinalFields: []string{"input", "output"},
			},
		},
	}
}

func v150Provider() map[string]any {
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

func v150NewServer(
	t *testing.T,
	dataDir string,
	proto solarisagent.Protocol,
	profiles []*solarisagent.ProfileDefinition,
	extraTools ...*solarisagent.ToolDefinition,
) *solarisagent.AgentServer {
	t.Helper()
	srv, err := solarisagent.CreateAgentServer(t.Context(), solarisagent.AgentServerOptions{
		DataDir:          dataDir,
		Providers:        []map[string]any{v150Provider()},
		Profiles:         profiles,
		DefaultProfileID: profiles[0].ID,
		RegisteredTools:  extraTools,
		ResolveCredential: func(context.Context, string) (string, error) {
			return "sk-test", nil
		},
		Protocol: proto,
	})
	if err != nil {
		t.Fatalf("CreateAgentServer: %v", err)
	}
	return srv
}

func v150AsInt(t *testing.T, v any) int {
	t.Helper()
	switch x := v.(type) {
	case int:
		return x
	case int64:
		return int(x)
	case uint64:
		return int(x)
	case float64:
		return int(x)
	case json.Number:
		n, err := x.Int64()
		if err != nil {
			t.Fatalf("json.Number.Int64(%v): %v", x, err)
		}
		return int(n)
	default:
		t.Fatalf("expected integer value, got %T (%#v)", v, v)
		return 0
	}
}

func v150PartialOutput(t *testing.T, turn map[string]any) map[string]any {
	t.Helper()
	po, ok := turn["partialOutput"].(map[string]any)
	if !ok || po == nil {
		t.Fatalf("expected non-nil partialOutput on turn %+v", turn)
	}
	return po
}

func v150AssertNoPartialOutput(t *testing.T, turn map[string]any) {
	t.Helper()
	if po, exists := turn["partialOutput"]; exists && po != nil {
		t.Fatalf("expected partialOutput omitted on turn %q (status=%v), got %#v", turn["turnId"], turn["status"], po)
	}
}

func v150Blocks(t *testing.T, po map[string]any) []map[string]any {
	t.Helper()
	raw, ok := po["blocks"].([]any)
	if !ok {
		t.Fatalf("expected partialOutput.blocks []any, got %T (%#v)", po["blocks"], po["blocks"])
	}
	out := make([]map[string]any, len(raw))
	for i, item := range raw {
		m, ok := item.(map[string]any)
		if !ok {
			t.Fatalf("block[%d] = %T, want map[string]any", i, item)
		}
		// Every block MUST only have {"type", "text"} — zero wire metadata!
		if len(m) != 2 {
			t.Fatalf("block[%d] MUST have exact 2 keys {type, text}, got %#v", i, m)
		}
		if _, hasType := m["type"].(string); !hasType {
			t.Fatalf("block[%d] missing string type: %#v", i, m)
		}
		if txt, hasText := m["text"].(string); !hasText || txt == "" {
			t.Fatalf("block[%d] missing non-empty text: %#v", i, m)
		}
		out[i] = m
	}
	return out
}

func v150WaitCh(t *testing.T, ch <-chan struct{}, desc string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for %s", desc)
	}
}

func v150RequestContainsString(req solarisagent.ModelRequest, needle string) bool {
	raw, err := json.Marshal(req.Messages)
	if err != nil {
		return false
	}
	return strings.Contains(string(raw), needle)
}

// =========================================================================
// 1. Single-Step Reasoning + Text Cancel:
//   - Live / Cold Reopen / Lock-free Inspector parity
//   - Deep-clone isolation
//   - WatchEvent(turn_cancelled) remains lightweight (zero partialOutput/text/blocks)
//   - Next turn LLM request AND CompactionView exclude partialOutput
//   - Also verifies capture with ZERO delta watch subscribers & >32KiB reasoning independence
//
// =========================================================================
func TestV150_SingleStepReasoningAndTextCancelParityAndIsolation(t *testing.T) {
	ctx := t.Context()
	dataDir := filepath.Join(t.TempDir(), "single-step-cancel")

	profile, err := solarisagent.DefineProfile(solarisagent.ProfileOptions{
		ID:           "assistant",
		Instructions: "Helpful test assistant.",
		Models:       solarisagent.ProfileModelsOptions{Default: "mock/fast"},
		Context: &solarisagent.ContextOptions{
			Compaction: &solarisagent.CompactionOptions{},
		},
	})
	if err != nil {
		t.Fatalf("DefineProfile: %v", err)
	}

	readyCh := make(chan struct{})
	releaseCh := make(chan struct{})

	const (
		secretReasoning = "INTERNAL_REASONING_DRAFT_9911"
		secretText1     = "PARTIAL_LINE_ONE_7722\n"
		secretText2     = "PARTIAL_LINE_TWO_8833"
	)

	proto := &v150ScriptProto{
		handlers: []func(context.Context, solarisagent.ModelRequest) (solarisagent.ModelStream, error){
			// Turn 1: emits reasoning + 2 text chunks, then waits to be cancelled.
			func(context.Context, solarisagent.ModelRequest) (solarisagent.ModelStream, error) {
				return newV150GatedStream(
					[]solarisagent.ModelEvent{
						{Kind: solarisagent.EventReasoningDelta, Text: secretReasoning, BlockIndex: 0},
						{Kind: solarisagent.EventTextDelta, Text: secretText1, BlockIndex: 1},
						{Kind: solarisagent.EventTextDelta, Text: secretText2, BlockIndex: 1},
					},
					readyCh,
					releaseCh,
					nil,
					nil,
				), nil
			},
			// Turn 2: normal follow-up turn.
			func(context.Context, solarisagent.ModelRequest) (solarisagent.ModelStream, error) {
				return v150DoneTextStream("fresh clean answer"), nil
			},
			// Turn 3 (compaction sideband): returns valid compaction plan JSON.
			func(_ context.Context, req solarisagent.ModelRequest) (solarisagent.ModelStream, error) {
				var promptStr string
				if len(req.Messages) > 0 {
					promptStr, _ = req.Messages[len(req.Messages)-1]["content"].(string)
				}
				return v150DoneTextStream(v140CompactionPlanJSON(promptStr)), nil
			},
		},
	}

	srv := v150NewServer(t, dataDir, proto, []*solarisagent.ProfileDefinition{profile})
	defer func() { _ = srv.Close(context.Background()) }()

	sess, err := srv.CreateSession(ctx, solarisagent.CreateSessionOptions{SessionID: "s-single"})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}

	// Watch ONLY turn_cancelled (excluding delta!) so we simultaneously prove:
	// (a) PartialOutputBuffer still captures when HasWatchSubscribersFor("delta") == false, AND
	// (b) WatchEvent(turn_cancelled) stays lightweight without partialOutput/text/blocks.
	watch, err := sess.Watch(ctx, solarisagent.WatchOptions{
		IncludeTypes: []string{solarisagent.WatchEventTypeTurnCancelled},
	})
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	defer func() { _ = watch.Close() }()

	fg, err := sess.Conversations().Foreground()
	if err != nil {
		t.Fatalf("Foreground: %v", err)
	}
	if _, err := fg.Submit(ctx, "Write a detailed guide"); err != nil {
		t.Fatalf("Submit: %v", err)
	}

	v150WaitCh(t, readyCh, "initial deltas delivered")
	// Give the sampling goroutine a brief tick to finish processing the last returned event before cancelling.
	if _, err := fg.Cancel(ctx); err != nil {
		t.Fatalf("Cancel: %v", err)
	}
	if err := fg.WhenIdle(ctx); err != nil {
		t.Fatalf("WhenIdle: %v", err)
	}

	// Verify WatchEvent(turn_cancelled) is lightweight.
	cancelEvCtx, cancelEvStop := context.WithTimeout(ctx, 3*time.Second)
	defer cancelEvStop()
	cancelEv, err := watch.Next(cancelEvCtx)
	if err != nil {
		t.Fatalf("Watch.Next(turn_cancelled): %v", err)
	}
	if cancelEv["type"] != solarisagent.WatchEventTypeTurnCancelled {
		t.Fatalf("watch event type = %v, want %s", cancelEv["type"], solarisagent.WatchEventTypeTurnCancelled)
	}
	for _, forbidden := range []string{"partialOutput", "text", "blocks"} {
		if _, exists := cancelEv[forbidden]; exists {
			t.Fatalf("WatchEvent(turn_cancelled) MUST NOT include %q, got %#v", forbidden, cancelEv)
		}
	}

	// Verify live Turns() & fg.Turns().
	liveTurns, err := sess.Turns("main")
	if err != nil || len(liveTurns) != 1 {
		t.Fatalf("live Turns() = (%d, err=%v), want 1", len(liveTurns), err)
	}
	if liveTurns[0]["status"] != "cancelled" {
		t.Fatalf("turn status = %v, want cancelled", liveTurns[0]["status"])
	}
	po := v150PartialOutput(t, liveTurns[0])
	wantText := secretText1 + secretText2
	if po["text"] != wantText {
		t.Fatalf("partialOutput.text = %q, want %q", po["text"], wantText)
	}
	if v150AsInt(t, po["attempt"]) != 1 {
		t.Fatalf("partialOutput.attempt = %v, want 1", po["attempt"])
	}
	if v150AsInt(t, po["afterMessageIndex"]) != 0 {
		t.Fatalf("partialOutput.afterMessageIndex = %v, want 0", po["afterMessageIndex"])
	}
	if trunc, ok := po["truncated"].(bool); !ok || trunc {
		t.Fatalf("partialOutput.truncated = %#v, want false", po["truncated"])
	}
	reqRef, _ := po["requestRef"].(string)
	if reqRef == "" {
		t.Fatalf("partialOutput.requestRef must be non-empty: %#v", po)
	}
	blocks := v150Blocks(t, po)
	if len(blocks) != 2 ||
		blocks[0]["type"] != "reasoning" || blocks[0]["text"] != secretReasoning ||
		blocks[1]["type"] != "text" || blocks[1]["text"] != wantText {
		t.Fatalf("unexpected partialOutput.blocks: %#v", blocks)
	}

	// Deep-clone isolation: mutating returned partialOutput & blocks MUST NOT affect future reads.
	po["text"] = "MUTATED"
	blocks[0]["text"] = "MUTATED_BLOCK"
	liveTurns2, err := fg.Turns()
	if err != nil {
		t.Fatalf("fg.Turns(): %v", err)
	}
	po2 := v150PartialOutput(t, liveTurns2[0])
	if po2["text"] != wantText || v150Blocks(t, po2)[0]["text"] != secretReasoning {
		t.Fatalf("deep-clone isolation broken: got %#v", po2)
	}

	// Lock-free SessionInspector.Turns() parity.
	ins, err := srv.InspectSession(ctx, "s-single")
	if err != nil {
		t.Fatalf("InspectSession: %v", err)
	}
	insTurns, err := ins.Turns("main")
	if err != nil || len(insTurns) != 1 {
		t.Fatalf("Inspector.Turns() = (%d, err=%v)", len(insTurns), err)
	}
	_ = ins.Close()
	if !reflect.DeepEqual(v150PartialOutput(t, insTurns[0]), po2) {
		t.Fatalf("Inspector partialOutput mismatch:\ngot:  %#v\nwant: %#v", insTurns[0]["partialOutput"], po2)
	}

	// Verify MessagesPage O(1) positioning via afterMessageIndex.
	page, err := fg.MessagesPage(solarisagent.MessagesPageLatest(10), solarisagent.MessagesPageOptions{})
	if err != nil || len(page.Items) != 1 || v150AsInt(t, page.Items[0]["index"]) != v150AsInt(t, po2["afterMessageIndex"]) {
		t.Fatalf("MessagesPage anchor mismatch: page=%+v err=%v", page, err)
	}

	// Next turn LLM request + CompactionView MUST exclude partialOutput.
	if _, err := fg.Submit(ctx, "Next question"); err != nil {
		t.Fatalf("Submit turn 2: %v", err)
	}
	if err := fg.WhenIdle(ctx); err != nil {
		t.Fatalf("WhenIdle turn 2: %v", err)
	}

	compRes, err := fg.Compact(ctx, solarisagent.CompactOptions{})
	if err != nil {
		t.Fatalf("Compact: %v", err)
	}
	if !compRes.Compacted {
		t.Fatalf("expected Compacted=true, got %+v", compRes)
	}
	ctxView, err := fg.Context()
	if err != nil {
		t.Fatalf("fg.Context(): %v", err)
	}
	ctxViewJSON, _ := json.Marshal(ctxView)
	for _, leaked := range []string{secretReasoning, secretText1, secretText2} {
		if strings.Contains(string(ctxViewJSON), leaked) {
			t.Fatalf("ContextView / CompactionView leaked cancelled partialOutput substring %q", leaked)
		}
	}

	reqs := proto.Requests()
	if len(reqs) < 3 {
		t.Fatalf("expected >= 3 model requests (cancelled + turn2 + compaction), got %d", len(reqs))
	}
	// Request 1 (Turn 2) and Request 2 (Compaction) must NOT contain cancelled draft text or reasoning.
	for _, idx := range []int{1, 2} {
		for _, leaked := range []string{secretReasoning, secretText1, secretText2} {
			if v150RequestContainsString(reqs[idx], leaked) {
				t.Fatalf("request[%d] leaked cancelled partialOutput substring %q", idx, leaked)
			}
		}
	}

	// Close & cold reopen via OpenSession -> verify full parity.
	if err := sess.Close(ctx); err != nil {
		t.Fatalf("sess.Close: %v", err)
	}
	reopened, err := srv.OpenSession(ctx, "s-single", solarisagent.OpenSessionOptions{})
	if err != nil {
		t.Fatalf("OpenSession: %v", err)
	}
	defer func() { _ = reopened.Close(context.Background()) }()

	coldTurns, err := reopened.Turns("main")
	if err != nil || len(coldTurns) != 2 {
		t.Fatalf("cold Turns() = (%d, err=%v), want 2", len(coldTurns), err)
	}
	if !reflect.DeepEqual(v150PartialOutput(t, coldTurns[0]), po2) {
		t.Fatalf("cold reopen partialOutput mismatch:\ngot:  %#v\nwant: %#v", coldTurns[0]["partialOutput"], po2)
	}
	v150AssertNoPartialOutput(t, coldTurns[1])
}

func TestV150_ReasoningOnlyAndOver32KiBReasoningNoCrowdingNo413(t *testing.T) {
	ctx := t.Context()
	dataDir := filepath.Join(t.TempDir(), "long-reasoning-cancel")

	profile, err := solarisagent.DefineProfile(solarisagent.ProfileOptions{
		ID:           "assistant",
		Instructions: "Reasoning test.",
		Models:       solarisagent.ProfileModelsOptions{Default: "mock/fast"},
	})
	if err != nil {
		t.Fatalf("DefineProfile: %v", err)
	}

	ready1 := make(chan struct{})
	release1 := make(chan struct{})
	ready2 := make(chan struct{})
	release2 := make(chan struct{})

	hugeReasoning := strings.Repeat("思考", 10_000) // 60,000 UTF-8 bytes > 32,768
	visibleText := "Visible final draft survives long reasoning"

	proto := &v150ScriptProto{
		handlers: []func(context.Context, solarisagent.ModelRequest) (solarisagent.ModelStream, error){
			// Turn 1: reasoning-only cancel.
			func(context.Context, solarisagent.ModelRequest) (solarisagent.ModelStream, error) {
				return newV150GatedStream(
					[]solarisagent.ModelEvent{
						{Kind: solarisagent.EventReasoningDelta, Text: "only reasoning here", BlockIndex: 0},
					},
					ready1,
					release1,
					nil,
					nil,
				), nil
			},
			// Turn 2: >32 KiB reasoning + text cancel (must not crowd out text, must not 413).
			func(context.Context, solarisagent.ModelRequest) (solarisagent.ModelStream, error) {
				return newV150GatedStream(
					[]solarisagent.ModelEvent{
						{Kind: solarisagent.EventReasoningDelta, Text: hugeReasoning, BlockIndex: 0},
						{Kind: solarisagent.EventTextDelta, Text: visibleText, BlockIndex: 1},
					},
					ready2,
					release2,
					nil,
					nil,
				), nil
			},
		},
	}

	srv := v150NewServer(t, dataDir, proto, []*solarisagent.ProfileDefinition{profile})
	defer func() { _ = srv.Close(context.Background()) }()

	sess, err := srv.CreateSession(ctx, solarisagent.CreateSessionOptions{SessionID: "s-reason"})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	fg, err := sess.Conversations().Foreground()
	if err != nil {
		t.Fatalf("Foreground: %v", err)
	}

	// Turn 1: reasoning-only.
	if _, err := fg.Submit(ctx, "think only"); err != nil {
		t.Fatalf("Submit 1: %v", err)
	}
	v150WaitCh(t, ready1, "turn 1 reasoning delta")
	if _, err := fg.Cancel(ctx); err != nil {
		t.Fatalf("Cancel 1: %v", err)
	}
	if err := fg.WhenIdle(ctx); err != nil {
		t.Fatalf("WhenIdle 1: %v", err)
	}

	// Turn 2: >32 KiB reasoning + text.
	if _, err := fg.Submit(ctx, "think huge then write"); err != nil {
		t.Fatalf("Submit 2: %v", err)
	}
	v150WaitCh(t, ready2, "turn 2 huge reasoning + text deltas")
	if _, err := fg.Cancel(ctx); err != nil {
		t.Fatalf("Cancel 2 (must succeed without 413): %v", err)
	}
	if err := fg.WhenIdle(ctx); err != nil {
		t.Fatalf("WhenIdle 2: %v", err)
	}

	turns, err := fg.Turns()
	if err != nil || len(turns) != 2 {
		t.Fatalf("Turns() = (%d, err=%v), want 2", len(turns), err)
	}

	// Assert Turn 1: reasoning-only.
	po1 := v150PartialOutput(t, turns[0])
	if po1["text"] != "" {
		t.Fatalf("turn 1 reasoning-only text = %q, want empty string", po1["text"])
	}
	if trunc, _ := po1["truncated"].(bool); trunc {
		t.Fatalf("turn 1 expected truncated=false")
	}
	b1 := v150Blocks(t, po1)
	if len(b1) != 1 || b1[0]["type"] != "reasoning" || b1[0]["text"] != "only reasoning here" {
		t.Fatalf("turn 1 unexpected blocks: %#v", b1)
	}

	// Assert Turn 2: reasoning truncated to <= 32,768 serialized bytes, text intact.
	po2 := v150PartialOutput(t, turns[1])
	if trunc, _ := po2["truncated"].(bool); !trunc {
		t.Fatalf("turn 2 expected truncated=true")
	}
	if po2["text"] != visibleText {
		t.Fatalf("turn 2 text = %q, want %q (must not be crowded out by reasoning)", po2["text"], visibleText)
	}
	b2 := v150Blocks(t, po2)
	if len(b2) != 2 || b2[0]["type"] != "reasoning" || b2[1]["type"] != "text" || b2[1]["text"] != visibleText {
		t.Fatalf("turn 2 unexpected blocks: %#v", b2)
	}
	if got := util.SerializedInnerJSONBytes(b2[0]["text"].(string)); got > solarisagent.MaxPartialOutputReasoningBytes || got == 0 {
		t.Fatalf("turn 2 reasoning serialized bytes = %d, want (0, %d]", got, solarisagent.MaxPartialOutputReasoningBytes)
	}
}

// =========================================================================
//  2. Multi-Step Tool Loop:
//     Step 1 commits assistant(toolCalls) + role:"tool" receipt;
//     Step 2 streams partial summary and is cancelled -> Step 1 intact,
//     Step 2 partialOutput has exact afterMessageIndex == 2.
//
// =========================================================================
func TestV150_MultiStepToolLoopStep2CancelledAfterMessageIndex(t *testing.T) {
	ctx := t.Context()
	dataDir := filepath.Join(t.TempDir(), "multistep-tool-cancel")

	idem := true
	lookupTool, err := solarisagent.DefineTool(solarisagent.ToolOptions{
		Name:        "lookup_info",
		Description: "Returns static info.",
		Parameters: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"key": map[string]any{"type": "string"},
			},
		},
		Idempotent: &idem,
		Execute: func(_ context.Context, args any, _ solarisagent.ToolContext) (any, error) {
			return map[string]any{"value": "42"}, nil
		},
	})
	if err != nil {
		t.Fatalf("DefineTool: %v", err)
	}

	profile, err := solarisagent.DefineProfile(solarisagent.ProfileOptions{
		ID:           "assistant",
		Instructions: "Use lookup_info then summarize.",
		Models:       solarisagent.ProfileModelsOptions{Default: "mock/fast"},
		Tools:        []string{"lookup_info"},
	})
	if err != nil {
		t.Fatalf("DefineProfile: %v", err)
	}

	step2Ready := make(chan struct{})
	step2Release := make(chan struct{})
	inTok := uint64(30)
	outTok := uint64(12)

	proto := &v150ScriptProto{
		handlers: []func(context.Context, solarisagent.ModelRequest) (solarisagent.ModelStream, error){
			// Step 1: emits text + tool call and completes cleanly.
			func(context.Context, solarisagent.ModelRequest) (solarisagent.ModelStream, error) {
				return &smokeStaticStream{
					events: []solarisagent.ModelEvent{
						{Kind: solarisagent.EventTextDelta, Text: "Step 1 calling tool", BlockIndex: 0},
						{
							Kind:       solarisagent.EventDone,
							Text:       "Step 1 calling tool",
							StopReason: "tools",
							Blocks:     []map[string]any{{"type": "text", "text": "Step 1 calling tool"}},
							ToolCalls: []solarisagent.ModelToolCall{
								{ID: "call-1", Name: "lookup_info", Arguments: `{"key":"answer"}`},
							},
							Usage:       &solarisagent.Usage{Input: &inTok, Output: &outTok},
							FinalFields: []string{"input", "output"},
						},
					},
				}, nil
			},
			// Step 2: streams reasoning + summary text then blocks for cancel.
			func(context.Context, solarisagent.ModelRequest) (solarisagent.ModelStream, error) {
				return newV150GatedStream(
					[]solarisagent.ModelEvent{
						{Kind: solarisagent.EventReasoningDelta, Text: "Step 2 thinking", BlockIndex: 0},
						{Kind: solarisagent.EventTextDelta, Text: "Step 2 partial summary", BlockIndex: 1},
					},
					step2Ready,
					step2Release,
					nil,
					nil,
				), nil
			},
		},
	}

	srv := v150NewServer(t, dataDir, proto, []*solarisagent.ProfileDefinition{profile}, lookupTool)
	defer func() { _ = srv.Close(context.Background()) }()

	sess, err := srv.CreateSession(ctx, solarisagent.CreateSessionOptions{SessionID: "s-multistep"})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	fg, err := sess.Conversations().Foreground()
	if err != nil {
		t.Fatalf("Foreground: %v", err)
	}

	if _, err := fg.Submit(ctx, "Lookup and explain"); err != nil {
		t.Fatalf("Submit: %v", err)
	}
	v150WaitCh(t, step2Ready, "step 2 deltas")
	if _, err := fg.Cancel(ctx); err != nil {
		t.Fatalf("Cancel: %v", err)
	}
	if err := fg.WhenIdle(ctx); err != nil {
		t.Fatalf("WhenIdle: %v", err)
	}

	// Step 1 messages MUST be intact: msg:0 (user), msg:1 (assistant toolCalls), msg:2 (tool receipt).
	msgs, err := fg.Messages()
	if err != nil || len(msgs) != 3 {
		t.Fatalf("Messages() = (%d, err=%v), want 3", len(msgs), err)
	}
	if msgs[0]["role"] != "user" || msgs[1]["role"] != "assistant" || msgs[2]["role"] != "tool" {
		t.Fatalf("unexpected message roles: %v, %v, %v", msgs[0]["role"], msgs[1]["role"], msgs[2]["role"])
	}

	facts, err := fg.ToolFacts()
	if err != nil || len(facts) != 1 || facts[0]["status"] != "succeeded" {
		t.Fatalf("Step 1 tool fact must remain succeeded, got %+v err=%v", facts, err)
	}

	// Cancelled turn partialOutput MUST hold ONLY Step 2 draft with afterMessageIndex == 2.
	turns, err := fg.Turns()
	if err != nil || len(turns) != 1 {
		t.Fatalf("Turns() = (%d, err=%v), want 1", len(turns), err)
	}
	po := v150PartialOutput(t, turns[0])
	if po["text"] != "Step 2 partial summary" {
		t.Fatalf("partialOutput.text = %q, want %q", po["text"], "Step 2 partial summary")
	}
	if v150AsInt(t, po["afterMessageIndex"]) != 2 {
		t.Fatalf("partialOutput.afterMessageIndex = %v, want 2 (Step 1 last tool msg)", po["afterMessageIndex"])
	}
	if v150AsInt(t, po["attempt"]) != 1 {
		t.Fatalf("partialOutput.attempt = %v, want 1", po["attempt"])
	}
	blocks := v150Blocks(t, po)
	if len(blocks) != 2 || blocks[0]["text"] != "Step 2 thinking" || blocks[1]["text"] != "Step 2 partial summary" {
		t.Fatalf("unexpected Step 2 blocks: %#v", blocks)
	}
}

// =========================================================================
// 3. All Exclusion Paths:
//   - attempt:1 fails -> cancel during retry backoff -> NO partialOutput
//   - attempt:1 fails -> attempt:2 streams -> cancel -> ONLY attempt:2
//   - tool_call-only stream -> cancel -> NO partialOutput
//   - interrupt([]) -> Paused -> cancel -> NO partialOutput
//   - interrupt([message]) -> NO partialOutput
//   - 0-delta cancel -> NO partialOutput
//   - crash Recover() -> NO partialOutput
//
// =========================================================================
func TestV150_ExclusionsRetryInterruptToolCallZeroDeltaAndRecover(t *testing.T) {
	t.Run("Attempt1FailCancelInBackoffOmitsPartialOutput", func(t *testing.T) {
		ctx := t.Context()
		dataDir := filepath.Join(t.TempDir(), "retry-backoff-cancel")

		retryOnMid := true
		profile, err := solarisagent.DefineProfile(solarisagent.ProfileOptions{
			ID:           "assistant",
			Instructions: "Retry backoff test.",
			Models:       solarisagent.ProfileModelsOptions{Default: "mock/fast"},
			Limits: solarisagent.ProfileLimits{
				ModelRetry: &solarisagent.ModelRetryOptions{
					MaxAttempts:      u32p(3),
					InitialDelayMS:   u64p(30_000),
					MaxDelayMS:       u64p(30_000),
					RetryOnMidStream: &retryOnMid,
				},
			},
		})
		if err != nil {
			t.Fatalf("DefineProfile: %v", err)
		}

		var attempts atomic.Int32
		proto := &v150ScriptProto{
			handlers: []func(context.Context, solarisagent.ModelRequest) (solarisagent.ModelStream, error){
				func(context.Context, solarisagent.ModelRequest) (solarisagent.ModelStream, error) {
					attempts.Add(1)
					closedCh := make(chan struct{})
					close(closedCh)
					return newV150GatedStream(
						[]solarisagent.ModelEvent{
							{Kind: solarisagent.EventTextDelta, Text: "discarded attempt 1 draft", BlockIndex: 0},
						},
						nil,
						closedCh,
						nil,
						solarisagent.NewModelError("transport", true, "connection reset mid-stream", nil),
					), nil
				},
			},
		}

		srv := v150NewServer(t, dataDir, proto, []*solarisagent.ProfileDefinition{profile})
		defer func() { _ = srv.Close(context.Background()) }()

		sess, err := srv.CreateSession(ctx, solarisagent.CreateSessionOptions{SessionID: "s-backoff"})
		if err != nil {
			t.Fatalf("CreateSession: %v", err)
		}
		watch, err := sess.Watch(ctx, solarisagent.WatchOptions{
			IncludeTypes: []string{solarisagent.WatchEventTypeAttemptRetry},
		})
		if err != nil {
			t.Fatalf("Watch: %v", err)
		}
		defer func() { _ = watch.Close() }()

		fg, err := sess.Conversations().Foreground()
		if err != nil {
			t.Fatalf("Foreground: %v", err)
		}
		if _, err := fg.Submit(ctx, "trigger retry backoff"); err != nil {
			t.Fatalf("Submit: %v", err)
		}

		// Wait until attempt_retry fires (proving attempt:1 failed with hadDelta:true and entered backoff).
		retryCtx, retryCancel := context.WithTimeout(ctx, 5*time.Second)
		defer retryCancel()
		retryEv, err := watch.Next(retryCtx)
		if err != nil || retryEv["type"] != solarisagent.WatchEventTypeAttemptRetry {
			t.Fatalf("expected attempt_retry event, got ev=%v err=%v", retryEv, err)
		}

		if _, err := fg.Cancel(ctx); err != nil {
			t.Fatalf("Cancel in backoff: %v", err)
		}
		if err := fg.WhenIdle(ctx); err != nil {
			t.Fatalf("WhenIdle: %v", err)
		}
		if attempts.Load() != 1 {
			t.Fatalf("expected 1 attempt (zero ghost attempt:2), got %d", attempts.Load())
		}

		turns, err := fg.Turns()
		if err != nil || len(turns) != 1 || turns[0]["status"] != "cancelled" {
			t.Fatalf("unexpected turns: %+v err=%v", turns, err)
		}
		v150AssertNoPartialOutput(t, turns[0])
	})

	t.Run("Attempt1FailAttempt2StreamsCancelKeepsOnlyAttempt2", func(t *testing.T) {
		ctx := t.Context()
		dataDir := filepath.Join(t.TempDir(), "retry-attempt2-cancel")

		retryOnMid := true
		profile, err := solarisagent.DefineProfile(solarisagent.ProfileOptions{
			ID:           "assistant",
			Instructions: "Retry attempt 2 test.",
			Models:       solarisagent.ProfileModelsOptions{Default: "mock/fast"},
			Limits: solarisagent.ProfileLimits{
				ModelRetry: &solarisagent.ModelRetryOptions{
					MaxAttempts:      u32p(3),
					InitialDelayMS:   u64p(1),
					MaxDelayMS:       u64p(5),
					RetryOnMidStream: &retryOnMid,
				},
			},
		})
		if err != nil {
			t.Fatalf("DefineProfile: %v", err)
		}

		att2Ready := make(chan struct{})
		att2Release := make(chan struct{})

		proto := &v150ScriptProto{
			handlers: []func(context.Context, solarisagent.ModelRequest) (solarisagent.ModelStream, error){
				// Attempt 1: emits stale draft then fails with retryable transport error.
				func(context.Context, solarisagent.ModelRequest) (solarisagent.ModelStream, error) {
					closedCh := make(chan struct{})
					close(closedCh)
					return newV150GatedStream(
						[]solarisagent.ModelEvent{
							{Kind: solarisagent.EventTextDelta, Text: "STALE_ATTEMPT_1_TEXT", BlockIndex: 0},
						},
						nil,
						closedCh,
						nil,
						solarisagent.NewModelError("transport", true, "reset", nil),
					), nil
				},
				// Attempt 2: emits fresh draft then waits to be cancelled.
				func(context.Context, solarisagent.ModelRequest) (solarisagent.ModelStream, error) {
					return newV150GatedStream(
						[]solarisagent.ModelEvent{
							{Kind: solarisagent.EventReasoningDelta, Text: "ATTEMPT_2_REASONING", BlockIndex: 0},
							{Kind: solarisagent.EventTextDelta, Text: "FRESH_ATTEMPT_2_TEXT", BlockIndex: 1},
						},
						att2Ready,
						att2Release,
						nil,
						nil,
					), nil
				},
			},
		}

		srv := v150NewServer(t, dataDir, proto, []*solarisagent.ProfileDefinition{profile})
		defer func() { _ = srv.Close(context.Background()) }()

		sess, err := srv.CreateSession(ctx, solarisagent.CreateSessionOptions{SessionID: "s-att2"})
		if err != nil {
			t.Fatalf("CreateSession: %v", err)
		}
		fg, err := sess.Conversations().Foreground()
		if err != nil {
			t.Fatalf("Foreground: %v", err)
		}

		if _, err := fg.Submit(ctx, "retry then cancel on attempt 2"); err != nil {
			t.Fatalf("Submit: %v", err)
		}
		v150WaitCh(t, att2Ready, "attempt 2 deltas")
		if _, err := fg.Cancel(ctx); err != nil {
			t.Fatalf("Cancel: %v", err)
		}
		if err := fg.WhenIdle(ctx); err != nil {
			t.Fatalf("WhenIdle: %v", err)
		}

		turns, err := fg.Turns()
		if err != nil || len(turns) != 1 || turns[0]["status"] != "cancelled" {
			t.Fatalf("unexpected turns: %+v err=%v", turns, err)
		}
		po := v150PartialOutput(t, turns[0])
		if v150AsInt(t, po["attempt"]) != 2 {
			t.Fatalf("partialOutput.attempt = %v, want 2", po["attempt"])
		}
		if po["text"] != "FRESH_ATTEMPT_2_TEXT" {
			t.Fatalf("partialOutput.text = %q, want %q", po["text"], "FRESH_ATTEMPT_2_TEXT")
		}
		blocks := v150Blocks(t, po)
		if len(blocks) != 2 || blocks[0]["text"] != "ATTEMPT_2_REASONING" || blocks[1]["text"] != "FRESH_ATTEMPT_2_TEXT" {
			t.Fatalf("unexpected attempt 2 blocks: %#v", blocks)
		}
	})

	t.Run("ToolCallOnlyAndZeroDeltaCancelOmitPartialOutput", func(t *testing.T) {
		ctx := t.Context()
		dataDir := filepath.Join(t.TempDir(), "toolcall-and-zero-delta")

		profile, err := solarisagent.DefineProfile(solarisagent.ProfileOptions{
			ID:           "assistant",
			Instructions: "Tool call / zero delta test.",
			Models:       solarisagent.ProfileModelsOptions{Default: "mock/fast"},
		})
		if err != nil {
			t.Fatalf("DefineProfile: %v", err)
		}

		toolReady := make(chan struct{})
		toolRelease := make(chan struct{})
		zeroReady := make(chan struct{})
		zeroRelease := make(chan struct{})

		proto := &v150ScriptProto{
			handlers: []func(context.Context, solarisagent.ModelRequest) (solarisagent.ModelStream, error){
				// Turn 1: tool_call-only stream (zero text/reasoning delta).
				func(context.Context, solarisagent.ModelRequest) (solarisagent.ModelStream, error) {
					return newV150GatedStream(
						[]solarisagent.ModelEvent{
							{
								Kind: solarisagent.EventToolCall,
								ToolCall: &solarisagent.ModelToolCall{
									ID:        "tc-1",
									Name:      "some_tool",
									Arguments: `{"partial":"json"}`,
								},
							},
						},
						toolReady,
						toolRelease,
						nil,
						nil,
					), nil
				},
				// Turn 2: 0-delta stream (blocks immediately before any delta).
				func(context.Context, solarisagent.ModelRequest) (solarisagent.ModelStream, error) {
					return newV150GatedStream(nil, zeroReady, zeroRelease, nil, nil), nil
				},
			},
		}

		srv := v150NewServer(t, dataDir, proto, []*solarisagent.ProfileDefinition{profile})
		defer func() { _ = srv.Close(context.Background()) }()

		sess, err := srv.CreateSession(ctx, solarisagent.CreateSessionOptions{SessionID: "s-zero"})
		if err != nil {
			t.Fatalf("CreateSession: %v", err)
		}
		fg, err := sess.Conversations().Foreground()
		if err != nil {
			t.Fatalf("Foreground: %v", err)
		}

		// Turn 1: tool_call-only cancel.
		if _, err := fg.Submit(ctx, "tool call only"); err != nil {
			t.Fatalf("Submit 1: %v", err)
		}
		v150WaitCh(t, toolReady, "tool call event")
		if _, err := fg.Cancel(ctx); err != nil {
			t.Fatalf("Cancel 1: %v", err)
		}
		if err := fg.WhenIdle(ctx); err != nil {
			t.Fatalf("WhenIdle 1: %v", err)
		}

		// Turn 2: 0-delta cancel.
		if _, err := fg.Submit(ctx, "zero delta"); err != nil {
			t.Fatalf("Submit 2: %v", err)
		}
		v150WaitCh(t, zeroReady, "zero delta stream opened")
		if _, err := fg.Cancel(ctx); err != nil {
			t.Fatalf("Cancel 2: %v", err)
		}
		if err := fg.WhenIdle(ctx); err != nil {
			t.Fatalf("WhenIdle 2: %v", err)
		}

		turns, err := fg.Turns()
		if err != nil || len(turns) != 2 {
			t.Fatalf("Turns() = (%d, err=%v), want 2", len(turns), err)
		}
		v150AssertNoPartialOutput(t, turns[0])
		v150AssertNoPartialOutput(t, turns[1])
	})

	t.Run("InterruptEmptyToPausedThenCancelAndInterruptWithMessageOmitPartialOutput", func(t *testing.T) {
		ctx := t.Context()
		dataDir := filepath.Join(t.TempDir(), "interrupt-exclusions")

		profile, err := solarisagent.DefineProfile(solarisagent.ProfileOptions{
			ID:           "assistant",
			Instructions: "Interrupt test.",
			Models:       solarisagent.ProfileModelsOptions{Default: "mock/fast"},
		})
		if err != nil {
			t.Fatalf("DefineProfile: %v", err)
		}

		ready1 := make(chan struct{})
		release1 := make(chan struct{})
		ready2 := make(chan struct{})
		release2 := make(chan struct{})
		ready3 := make(chan struct{})
		release3 := make(chan struct{})

		proto := &v150ScriptProto{
			handlers: []func(context.Context, solarisagent.ModelRequest) (solarisagent.ModelStream, error){
				// Turn 1: streams text, then receives interrupt([]) -> Paused -> Cancel.
				func(context.Context, solarisagent.ModelRequest) (solarisagent.ModelStream, error) {
					return newV150GatedStream(
						[]solarisagent.ModelEvent{
							{Kind: solarisagent.EventTextDelta, Text: "paused draft must be discarded", BlockIndex: 0},
						},
						ready1,
						release1,
						nil,
						nil,
					), nil
				},
				// Turn 2 Step 1: streams text, then receives interrupt([message("pivot")]).
				func(context.Context, solarisagent.ModelRequest) (solarisagent.ModelStream, error) {
					return newV150GatedStream(
						[]solarisagent.ModelEvent{
							{Kind: solarisagent.EventTextDelta, Text: "interrupted draft must be discarded", BlockIndex: 0},
						},
						ready2,
						release2,
						nil,
						nil,
					), nil
				},
				// Turn 2 Step 2 (after interrupt([message])): blocks with 0 deltas, then cancelled!
				func(context.Context, solarisagent.ModelRequest) (solarisagent.ModelStream, error) {
					return newV150GatedStream(nil, ready3, release3, nil, nil), nil
				},
			},
		}

		srv := v150NewServer(t, dataDir, proto, []*solarisagent.ProfileDefinition{profile})
		defer func() { _ = srv.Close(context.Background()) }()

		sess, err := srv.CreateSession(ctx, solarisagent.CreateSessionOptions{SessionID: "s-int"})
		if err != nil {
			t.Fatalf("CreateSession: %v", err)
		}
		fg, err := sess.Conversations().Foreground()
		if err != nil {
			t.Fatalf("Foreground: %v", err)
		}

		// Sub-case A: interrupt([]) -> Paused -> Cancel.
		if _, err := fg.Submit(ctx, "start turn 1"); err != nil {
			t.Fatalf("Submit 1: %v", err)
		}
		v150WaitCh(t, ready1, "turn 1 delta")
		if _, err := fg.Interrupt(ctx, solarisagent.InterruptOptions{}); err != nil {
			t.Fatalf("Interrupt([]): %v", err)
		}
		if err := fg.WhenIdle(ctx); err != nil {
			t.Fatalf("WhenIdle paused: %v", err)
		}
		snap, err := fg.Snapshot()
		if err != nil || snap["lifecycle"] != "paused" {
			t.Fatalf("expected paused lifecycle, got %+v err=%v", snap["lifecycle"], err)
		}
		if _, err := fg.Cancel(ctx); err != nil {
			t.Fatalf("Cancel from paused: %v", err)
		}
		if err := fg.WhenIdle(ctx); err != nil {
			t.Fatalf("WhenIdle after paused cancel: %v", err)
		}

		// Sub-case B: interrupt([message("pivot")]) -> new step cancelled at 0 delta.
		if _, err := fg.Submit(ctx, "start turn 2"); err != nil {
			t.Fatalf("Submit 2: %v", err)
		}
		v150WaitCh(t, ready2, "turn 2 step 1 delta")
		if _, err := fg.Interrupt(ctx, solarisagent.InterruptOptions{
			Behaviors: []solarisagent.DirectiveBehavior{
				solarisagent.BehaviorMessage("pivot direction"),
			},
		}); err != nil {
			t.Fatalf("Interrupt([message]): %v", err)
		}
		v150WaitCh(t, ready3, "turn 2 step 2 stream opened")
		if _, err := fg.Cancel(ctx); err != nil {
			t.Fatalf("Cancel turn 2 step 2: %v", err)
		}
		if err := fg.WhenIdle(ctx); err != nil {
			t.Fatalf("WhenIdle turn 2: %v", err)
		}

		turns, err := fg.Turns()
		if err != nil || len(turns) != 2 {
			t.Fatalf("Turns() = (%d, err=%v), want 2", len(turns), err)
		}
		v150AssertNoPartialOutput(t, turns[0])
		v150AssertNoPartialOutput(t, turns[1])
	})

	t.Run("CrashRecoverOmitsPartialOutput", func(t *testing.T) {
		ctx := t.Context()
		dataDir := filepath.Join(t.TempDir(), "crash-recover")

		profile, err := solarisagent.DefineProfile(solarisagent.ProfileOptions{
			ID:           "assistant",
			Instructions: "Crash recovery test.",
			Models:       solarisagent.ProfileModelsOptions{Default: "mock/fast"},
		})
		if err != nil {
			t.Fatalf("DefineProfile: %v", err)
		}

		srv := v150NewServer(t, dataDir, &v150ScriptProto{}, []*solarisagent.ProfileDefinition{profile})
		sess, err := srv.CreateSession(ctx, solarisagent.CreateSessionOptions{SessionID: "s-crash"})
		if err != nil {
			t.Fatalf("CreateSession: %v", err)
		}
		if err := sess.Close(ctx); err != nil {
			t.Fatalf("sess.Close: %v", err)
		}

		// Inject a simulated crash state directly into the journal (active conversation + running turn + pending attempt).
		jPath := filepath.Join(dataDir, "sessions", "s-crash", "journal.jsonl")
		j, err := storage.OpenJournal(jPath, storage.JournalOpenOptions{
			SessionID:    "s-crash",
			ArtifactsDir: filepath.Join(dataDir, "sessions", "s-crash", "artifacts"),
			IndexDir:     filepath.Join(dataDir, "sessions", "s-crash", "index"),
		})
		if err != nil {
			t.Fatalf("OpenJournal: %v", err)
		}
		ws := j.WorkingSet()
		conv, _ := util.DeepCloneJSON(ws[records.ConversationKey("main")]).(map[string]any)
		stamp := util.NowISO()
		turnID := "turn-crashed-1"
		reqRef := "req-crashed-1"
		conv["lifecycle"] = string(records.LifecycleActive)
		conv["activeTurnId"] = turnID
		conv["messageCount"] = uint64(1)
		conv["updatedAt"] = stamp

		head, err := records.LoadCurrentTimelineHead(ws)
		if err != nil || head == nil {
			t.Fatalf("LoadCurrentTimelineHead: head=%v err=%v", head, err)
		}
		nextSeq := j.Seq() + 1
		nodeID := util.NewUUID()
		parent := head.Head
		node, _ := records.NewTimelineNode(nodeID, &parent, nextSeq, "")
		branch, _ := records.WithBranchHead(head.Branch, nodeID)
		if _, err := j.Append([]storage.Change{
			{ID: records.MessageKey("main", 0), Value: map[string]any{
				"index": uint64(0), "role": "user", "content": "crashed prompt", "turnId": turnID, "requestId": "req-u1", "createdAt": stamp,
			}},
			{ID: records.TurnKey("main", turnID), Value: map[string]any{
				"turnId": turnID, "conversationId": "main", "requestId": "req-u1", "status": "running", "createdAt": stamp,
			}},
			{ID: records.ConversationKey("main"), Value: conv},
			{ID: records.AttemptKey(reqRef, 1), Value: map[string]any{
				"requestRef": reqRef, "number": uint64(1), "status": "pending", "conversationId": "main", "turnId": turnID, "purpose": "turn", "model": "mock/fast", "createdAt": stamp,
			}},
			{ID: records.NodePrefix + nodeID, Value: node},
			{ID: records.BranchPrefix + head.Current.BranchID, Value: branch},
			{ID: records.CurrentKey, Value: records.CurrentMarker{BranchID: head.Current.BranchID, Head: nodeID}},
		}); err != nil {
			t.Fatalf("j.Append crash state: %v", err)
		}
		_ = j.Close()

		reopened, err := srv.OpenSession(ctx, "s-crash", solarisagent.OpenSessionOptions{})
		if err != nil {
			t.Fatalf("OpenSession: %v", err)
		}
		defer func() {
			_ = reopened.Close(context.Background())
			_ = srv.Close(context.Background())
		}()

		rec, err := reopened.Recover(ctx)
		if err != nil {
			t.Fatalf("Recover: %v", err)
		}
		if len(rec.RecoveredConversations) == 0 {
			t.Fatalf("expected main conversation recovered, got %+v", rec)
		}

		turns, err := reopened.Turns("main")
		if err != nil || len(turns) != 1 {
			t.Fatalf("Turns() after crash recover = (%d, err=%v)", len(turns), err)
		}
		v150AssertNoPartialOutput(t, turns[0])
	})
}

// =========================================================================
//  4. Conversations().Terminate(...) on Active Streaming Child:
//     Closed child's cancelled turn preserves partialOutput across live,
//     inspector, and cold reopen views.
//
// =========================================================================
func TestV150_TerminateActiveStreamingChildPreservesPartialOutput(t *testing.T) {
	ctx := t.Context()
	dataDir := filepath.Join(t.TempDir(), "terminate-streaming-child")

	allowComm := true
	rootProf, err := solarisagent.DefineProfile(solarisagent.ProfileOptions{
		ID:           "root",
		Instructions: "Root orchestrator.",
		Models:       solarisagent.ProfileModelsOptions{Default: "mock/fast"},
		Delegation: &solarisagent.DelegationOptions{
			AllowedProfiles:    []string{"worker"},
			MaxDepth:           2,
			MaxOpenChildren:    4,
			DefaultRetention:   solarisagent.RetentionPersistent,
			AllowCommunication: &allowComm,
		},
	})
	if err != nil {
		t.Fatalf("DefineProfile root: %v", err)
	}
	workerProf, err := solarisagent.DefineProfile(solarisagent.ProfileOptions{
		ID:           "worker",
		Instructions: "Worker.",
		Models:       solarisagent.ProfileModelsOptions{Default: "mock/fast"},
		Retention:    solarisagent.RetentionPersistent,
	})
	if err != nil {
		t.Fatalf("DefineProfile worker: %v", err)
	}

	childReady := make(chan struct{})
	childRelease := make(chan struct{})

	proto := &v150ScriptProto{
		handlers: []func(context.Context, solarisagent.ModelRequest) (solarisagent.ModelStream, error){
			func(context.Context, solarisagent.ModelRequest) (solarisagent.ModelStream, error) {
				return newV150GatedStream(
					[]solarisagent.ModelEvent{
						{Kind: solarisagent.EventReasoningDelta, Text: "child reasoning before terminate", BlockIndex: 0},
						{Kind: solarisagent.EventTextDelta, Text: "child partial reply", BlockIndex: 1},
					},
					childReady,
					childRelease,
					nil,
					nil,
				), nil
			},
		},
	}

	srv := v150NewServer(t, dataDir, proto, []*solarisagent.ProfileDefinition{rootProf, workerProf})
	defer func() { _ = srv.Close(context.Background()) }()

	sess, err := srv.CreateSession(ctx, solarisagent.CreateSessionOptions{SessionID: "s-term"})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	child, err := sess.Conversations().Create(ctx, solarisagent.CreateConversationOptions{
		ConversationID: "child-stream",
		ParentID:       "main",
		ProfileID:      "worker",
	})
	if err != nil {
		t.Fatalf("Create child: %v", err)
	}

	if _, err := child.Submit(ctx, "do long streaming work"); err != nil {
		t.Fatalf("child.Submit: %v", err)
	}
	v150WaitCh(t, childReady, "child streaming deltas")

	termRes, err := sess.Conversations().Terminate(ctx, "child-stream")
	if err != nil {
		t.Fatalf("Conversations().Terminate: %v", err)
	}
	if termRes.Lifecycle != "closed" || termRes.ClosedSubtreeCount != 1 {
		t.Fatalf("unexpected TerminateResult: %+v", termRes)
	}

	childTurns, err := sess.Turns("child-stream")
	if err != nil || len(childTurns) != 1 {
		t.Fatalf("sess.Turns(child-stream) = (%d, err=%v), want 1", len(childTurns), err)
	}
	if childTurns[0]["status"] != "cancelled" {
		t.Fatalf("child turn status = %v, want cancelled", childTurns[0]["status"])
	}
	po := v150PartialOutput(t, childTurns[0])
	if po["text"] != "child partial reply" {
		t.Fatalf("child partialOutput.text = %q, want %q", po["text"], "child partial reply")
	}
	if v150AsInt(t, po["attempt"]) != 1 || v150AsInt(t, po["afterMessageIndex"]) != 0 {
		t.Fatalf("unexpected child partialOutput attempt/afterMessageIndex: %#v", po)
	}
	blocks := v150Blocks(t, po)
	if len(blocks) != 2 || blocks[0]["text"] != "child reasoning before terminate" || blocks[1]["text"] != "child partial reply" {
		t.Fatalf("unexpected child blocks: %#v", blocks)
	}

	// Verify lock-free Inspector and cold reopen also preserve the terminated child's partialOutput.
	ins, err := srv.InspectSession(ctx, "s-term")
	if err != nil {
		t.Fatalf("InspectSession: %v", err)
	}
	insTurns, err := ins.Turns("child-stream")
	_ = ins.Close()
	if err != nil || len(insTurns) != 1 || !reflect.DeepEqual(v150PartialOutput(t, insTurns[0]), po) {
		t.Fatalf("Inspector child turns mismatch: %#v err=%v", insTurns, err)
	}

	if err := sess.Close(ctx); err != nil {
		t.Fatalf("sess.Close: %v", err)
	}
	reopened, err := srv.OpenSession(ctx, "s-term", solarisagent.OpenSessionOptions{})
	if err != nil {
		t.Fatalf("OpenSession: %v", err)
	}
	defer func() { _ = reopened.Close(context.Background()) }()
	coldTurns, err := reopened.Turns("child-stream")
	if err != nil || len(coldTurns) != 1 || !reflect.DeepEqual(v150PartialOutput(t, coldTurns[0]), po) {
		t.Fatalf("cold reopen child turns mismatch: %#v err=%v", coldTurns, err)
	}
}

// =========================================================================
//  5. ForkSession, Rewind (active vs frozen branch TurnsInBranch),
//     stagedEvents materialized on cancel advancing afterMessageIndex,
//     and implementationHash v7 invariance.
//
// =========================================================================
func TestV150_ForkRewindStagedEventsAndImplHashInvariance(t *testing.T) {
	ctx := t.Context()
	dataDir := filepath.Join(t.TempDir(), "fork-rewind-staged")

	profile, err := solarisagent.DefineProfile(solarisagent.ProfileOptions{
		ID:           "assistant",
		Instructions: "Timeline & stagedEvents test.",
		Models:       solarisagent.ProfileModelsOptions{Default: "mock/fast"},
	})
	if err != nil {
		t.Fatalf("DefineProfile: %v", err)
	}

	turn2Ready := make(chan struct{})
	turn2Release := make(chan struct{})

	proto := &v150ScriptProto{
		handlers: []func(context.Context, solarisagent.ModelRequest) (solarisagent.ModelStream, error){
			// Turn 1: completes normally -> msg:0 (user), msg:1 (assistant).
			func(context.Context, solarisagent.ModelRequest) (solarisagent.ModelStream, error) {
				return v150DoneTextStream("Turn 1 complete"), nil
			},
			// Turn 2: streams reasoning + text -> msg:2 (user), waits while sideband stages an event, then cancels!
			func(context.Context, solarisagent.ModelRequest) (solarisagent.ModelStream, error) {
				return newV150GatedStream(
					[]solarisagent.ModelEvent{
						{Kind: solarisagent.EventReasoningDelta, Text: "turn 2 reasoning", BlockIndex: 0},
						{Kind: solarisagent.EventTextDelta, Text: "turn 2 partial text", BlockIndex: 1},
					},
					turn2Ready,
					turn2Release,
					nil,
					nil,
				), nil
			},
			// Concurrent Sideband during Turn 2: returns a simple reply whose OnComplete calls RecordEvent.
			func(context.Context, solarisagent.ModelRequest) (solarisagent.ModelStream, error) {
				return v150DoneTextStream("sideband consult note"), nil
			},
		},
	}

	srv := v150NewServer(t, dataDir, proto, []*solarisagent.ProfileDefinition{profile})
	defer func() { _ = srv.Close(context.Background()) }()

	sess, err := srv.CreateSession(ctx, solarisagent.CreateSessionOptions{SessionID: "s-timeline"})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	fg, err := sess.Conversations().Foreground()
	if err != nil {
		t.Fatalf("Foreground: %v", err)
	}

	// Capture baseline implementationHash v7 before any cancelled turn.
	viewBefore, err := sess.View()
	if err != nil {
		t.Fatalf("View before: %v", err)
	}
	if viewBefore.SchemaVersion != solarisagent.SessionSchemaVersion {
		t.Fatalf("SchemaVersion = %d, want %d", viewBefore.SchemaVersion, solarisagent.SessionSchemaVersion)
	}
	boundHashBefore, _ := viewBefore.Implementation["boundHash"].(string)
	if boundHashBefore == "" {
		t.Fatalf("missing baseline boundHash: %#v", viewBefore.Implementation)
	}
	origBranchID := viewBefore.BranchID

	// Turn 1 completes -> capture safe point P1.
	if _, err := fg.Submit(ctx, "Turn 1 prompt"); err != nil {
		t.Fatalf("Submit turn 1: %v", err)
	}
	if err := fg.WhenIdle(ctx); err != nil {
		t.Fatalf("WhenIdle turn 1: %v", err)
	}
	points, err := sess.SafePoints("")
	if err != nil || len(points) == 0 {
		t.Fatalf("SafePoints after Turn 1: len=%d err=%v", len(points), err)
	}
	p1 := points[len(points)-1].PointID

	// Turn 2 starts streaming -> msg:2 (user).
	if _, err := fg.Submit(ctx, "Turn 2 prompt"); err != nil {
		t.Fatalf("Submit turn 2: %v", err)
	}
	v150WaitCh(t, turn2Ready, "turn 2 streaming deltas")

	// While Turn 2 is active, run a concurrent Sideband that stages a persistent runtime event onto stagedEvents!
	sbRes, err := fg.Sideband(ctx, solarisagent.SidebandOptions{
		Prompt: "consult while active",
		OnComplete: func(_ context.Context, _ solarisagent.SidebandOutput, commit *solarisagent.SidebandCommit) error {
			return commit.RecordEvent(solarisagent.RuntimeEventSpec{
				Event:   solarisagent.EventConversationConsulted,
				Content: "staged during active streaming turn",
			})
		},
	})
	if err != nil || !sbRes.Committed {
		t.Fatalf("Sideband RecordEvent failed: res=%+v err=%v", sbRes, err)
	}

	// Cancel Turn 2: cancel settlement materializes stagedEvents as msg:3 (role: "event"),
	// advancing messageCount to 4 -> afterMessageIndex MUST be 3!
	if _, err := fg.Cancel(ctx); err != nil {
		t.Fatalf("Cancel turn 2: %v", err)
	}
	if err := fg.WhenIdle(ctx); err != nil {
		t.Fatalf("WhenIdle turn 2: %v", err)
	}

	msgs, err := fg.Messages()
	if err != nil || len(msgs) != 4 {
		t.Fatalf("Messages() after cancel with stagedEvents = (%d, err=%v), want 4", len(msgs), err)
	}
	if msgs[3]["role"] != "event" || msgs[3]["event"] != solarisagent.EventConversationConsulted {
		t.Fatalf("msg[3] = %#v, want materialized stagedEvent", msgs[3])
	}

	turnsAfterCancel, err := fg.Turns()
	if err != nil || len(turnsAfterCancel) != 2 {
		t.Fatalf("Turns() after cancel = (%d, err=%v), want 2", len(turnsAfterCancel), err)
	}
	po2 := v150PartialOutput(t, turnsAfterCancel[1])
	if po2["text"] != "turn 2 partial text" {
		t.Fatalf("turn 2 partialOutput.text = %q, want %q", po2["text"], "turn 2 partial text")
	}
	if v150AsInt(t, po2["afterMessageIndex"]) != 3 {
		t.Fatalf("turn 2 partialOutput.afterMessageIndex = %v, want 3 (materialized stagedEvent index)", po2["afterMessageIndex"])
	}

	// Verify implementationHash v7 invariance.
	viewAfter, err := sess.View()
	if err != nil {
		t.Fatalf("View after cancel: %v", err)
	}
	if viewAfter.Implementation["boundHash"] != boundHashBefore || !viewAfter.Compatible {
		t.Fatalf("implementationHash v7 drifted: before=%q after=%#v compatible=%v",
			boundHashBefore, viewAfter.Implementation, viewAfter.Compatible)
	}

	// ForkSession() at head -> forked session MUST preserve Turn 2's partialOutput verbatim!
	forked, err := srv.ForkSession(ctx, "s-timeline", solarisagent.ForkSessionOptions{
		NewSessionID: "s-timeline-fork",
	})
	if err != nil {
		t.Fatalf("ForkSession: %v", err)
	}
	defer func() { _ = forked.Close(context.Background()) }()

	forkTurns, err := forked.Turns("main")
	if err != nil || len(forkTurns) != 2 {
		t.Fatalf("forked.Turns() = (%d, err=%v), want 2", len(forkTurns), err)
	}
	if !reflect.DeepEqual(v150PartialOutput(t, forkTurns[1]), po2) {
		t.Fatalf("forked partialOutput mismatch:\ngot:  %#v\nwant: %#v", forkTurns[1]["partialOutput"], po2)
	}

	// Rewind() back to P1 (before Turn 2):
	//  - New active branch Turns() MUST NOT contain Turn 2 or its partialOutput.
	//  - Frozen old branch via TurnsInBranch(origBranchID, "main") AND Inspector MUST still return Turn 2's partialOutput!
	rwRes, err := sess.Rewind(ctx, solarisagent.RewindOptions{PointID: p1})
	if err != nil {
		t.Fatalf("Rewind(P1): %v", err)
	}
	if rwRes.BranchID == origBranchID {
		t.Fatalf("expected new branch after rewind, still on %q", origBranchID)
	}

	activeTurnsAfterRewind, err := sess.Turns("main")
	if err != nil || len(activeTurnsAfterRewind) != 1 {
		t.Fatalf("active branch Turns() after rewind = (%d, err=%v), want 1", len(activeTurnsAfterRewind), err)
	}
	v150AssertNoPartialOutput(t, activeTurnsAfterRewind[0])

	frozenTurns, err := sess.TurnsInBranch(origBranchID, "main")
	if err != nil || len(frozenTurns) != 2 {
		t.Fatalf("frozen branch TurnsInBranch(%q) = (%d, err=%v), want 2", origBranchID, len(frozenTurns), err)
	}
	if !reflect.DeepEqual(v150PartialOutput(t, frozenTurns[1]), po2) {
		t.Fatalf("frozen branch partialOutput mismatch:\ngot:  %#v\nwant: %#v", frozenTurns[1]["partialOutput"], po2)
	}

	ins, err := srv.InspectSession(ctx, "s-timeline")
	if err != nil {
		t.Fatalf("InspectSession after rewind: %v", err)
	}
	defer func() { _ = ins.Close() }()
	insActive, err := ins.Turns("main")
	if err != nil || len(insActive) != 1 {
		t.Fatalf("Inspector active Turns() = (%d, err=%v), want 1", len(insActive), err)
	}
	insFrozen, err := ins.TurnsInBranch(origBranchID, "main")
	if err != nil || len(insFrozen) != 2 || !reflect.DeepEqual(v150PartialOutput(t, insFrozen[1]), po2) {
		t.Fatalf("Inspector frozen TurnsInBranch mismatch: %#v err=%v", insFrozen, err)
	}
}

type v150RouterProto struct {
	route func(ctx context.Context, req solarisagent.ModelRequest) (solarisagent.ModelStream, error)
}

func (p *v150RouterProto) Stream(ctx context.Context, req solarisagent.ModelRequest) (solarisagent.ModelStream, error) {
	return p.route(ctx, req)
}

func v150LastUserContent(req solarisagent.ModelRequest) string {
	for i := len(req.Messages) - 1; i >= 0; i-- {
		if role, _ := req.Messages[i]["role"].(string); role == "user" {
			if txt, ok := req.Messages[i]["content"].(string); ok {
				return txt
			}
		}
	}
	return ""
}

type v150JournalLine struct {
	RawLen  int
	Seq     uint64
	Changes []struct {
		ID    string `json:"id"`
		Value any    `json:"value"`
	}
}

func v150ReadJournalLines(t *testing.T, journalPath string) []v150JournalLine {
	t.Helper()
	f, err := os.Open(journalPath)
	if err != nil {
		t.Fatalf("open journal %q: %v", journalPath, err)
	}
	defer func() { _ = f.Close() }()

	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 64*1024), 4*1024*1024)

	var out []v150JournalLine
	lineNo := 0
	for sc.Scan() {
		lineNo++
		raw := sc.Bytes()
		if len(raw) == 0 {
			continue
		}
		var env struct {
			Seq     uint64 `json:"seq"`
			Changes []struct {
				ID    string `json:"id"`
				Value any    `json:"value"`
			} `json:"changes"`
		}
		if err := json.Unmarshal(raw, &env); err != nil {
			t.Fatalf("unmarshal journal line %d: %v", lineNo, err)
		}
		out = append(out, v150JournalLine{
			RawLen:  len(raw),
			Seq:     env.Seq,
			Changes: env.Changes,
		})
	}
	if err := sc.Err(); err != nil {
		t.Fatalf("scan journal %q: %v", journalPath, err)
	}
	return out
}

// =========================================================================
//  6. P1-1: Session.Close() and Server.Close() during active streaming MUST
//     NOT persist TurnRecord.partialOutput (only explicit cancel/terminate does).
//
// =========================================================================
func TestV150_SessionAndServerCloseDuringStreamingOmitPartialOutput(t *testing.T) {
	t.Run("SessionCloseDuringActiveStreaming", func(t *testing.T) {
		ctx := t.Context()
		dataDir := filepath.Join(t.TempDir(), "session-close-streaming")

		profile, err := solarisagent.DefineProfile(solarisagent.ProfileOptions{
			ID:           "assistant",
			Instructions: "Close-during-stream test.",
			Models:       solarisagent.ProfileModelsOptions{Default: "mock/fast"},
		})
		if err != nil {
			t.Fatalf("DefineProfile: %v", err)
		}

		readyCh := make(chan struct{})
		releaseCh := make(chan struct{})
		proto := &v150ScriptProto{
			handlers: []func(context.Context, solarisagent.ModelRequest) (solarisagent.ModelStream, error){
				func(context.Context, solarisagent.ModelRequest) (solarisagent.ModelStream, error) {
					return newV150GatedStream(
						[]solarisagent.ModelEvent{
							{Kind: solarisagent.EventReasoningDelta, Text: "reasoning during session close", BlockIndex: 0},
							{Kind: solarisagent.EventTextDelta, Text: "text during session close", BlockIndex: 1},
						},
						readyCh,
						releaseCh,
						nil,
						nil,
					), nil
				},
			},
		}

		srv := v150NewServer(t, dataDir, proto, []*solarisagent.ProfileDefinition{profile})
		defer func() { _ = srv.Close(context.Background()) }()

		sess, err := srv.CreateSession(ctx, solarisagent.CreateSessionOptions{SessionID: "s-close-sess"})
		if err != nil {
			t.Fatalf("CreateSession: %v", err)
		}
		fg, err := sess.Conversations().Foreground()
		if err != nil {
			t.Fatalf("Foreground: %v", err)
		}
		if _, err := fg.Submit(ctx, "stream until session close"); err != nil {
			t.Fatalf("Submit: %v", err)
		}
		v150WaitCh(t, readyCh, "streaming deltas before Session.Close")

		if err := sess.Close(ctx); err != nil {
			t.Fatalf("sess.Close: %v", err)
		}

		reopened, err := srv.OpenSession(ctx, "s-close-sess", solarisagent.OpenSessionOptions{})
		if err != nil {
			t.Fatalf("OpenSession after Session.Close: %v", err)
		}
		defer func() { _ = reopened.Close(context.Background()) }()

		if _, err := reopened.Recover(ctx); err != nil {
			t.Fatalf("Recover after Session.Close: %v", err)
		}

		turns, err := reopened.Turns("main")
		if err != nil || len(turns) != 1 {
			t.Fatalf("reopened.Turns() = (%d, err=%v), want 1", len(turns), err)
		}
		v150AssertNoPartialOutput(t, turns[0])

		ins, err := srv.InspectSession(ctx, "s-close-sess")
		if err != nil {
			t.Fatalf("InspectSession: %v", err)
		}
		insTurns, err := ins.Turns("main")
		_ = ins.Close()
		if err != nil || len(insTurns) != 1 {
			t.Fatalf("Inspector.Turns() = (%d, err=%v), want 1", len(insTurns), err)
		}
		v150AssertNoPartialOutput(t, insTurns[0])
	})

	t.Run("ServerCloseDuringActiveStreaming", func(t *testing.T) {
		ctx := t.Context()
		dataDir := filepath.Join(t.TempDir(), "server-close-streaming")

		profile, err := solarisagent.DefineProfile(solarisagent.ProfileOptions{
			ID:           "assistant",
			Instructions: "Server-close-during-stream test.",
			Models:       solarisagent.ProfileModelsOptions{Default: "mock/fast"},
		})
		if err != nil {
			t.Fatalf("DefineProfile: %v", err)
		}

		readyCh := make(chan struct{})
		releaseCh := make(chan struct{})
		proto := &v150ScriptProto{
			handlers: []func(context.Context, solarisagent.ModelRequest) (solarisagent.ModelStream, error){
				func(context.Context, solarisagent.ModelRequest) (solarisagent.ModelStream, error) {
					return newV150GatedStream(
						[]solarisagent.ModelEvent{
							{Kind: solarisagent.EventReasoningDelta, Text: "reasoning during server close", BlockIndex: 0},
							{Kind: solarisagent.EventTextDelta, Text: "text during server close", BlockIndex: 1},
						},
						readyCh,
						releaseCh,
						nil,
						nil,
					), nil
				},
			},
		}

		srv1 := v150NewServer(t, dataDir, proto, []*solarisagent.ProfileDefinition{profile})
		sess, err := srv1.CreateSession(ctx, solarisagent.CreateSessionOptions{SessionID: "s-close-srv"})
		if err != nil {
			t.Fatalf("CreateSession: %v", err)
		}
		fg, err := sess.Conversations().Foreground()
		if err != nil {
			t.Fatalf("Foreground: %v", err)
		}
		if _, err := fg.Submit(ctx, "stream until server close"); err != nil {
			t.Fatalf("Submit: %v", err)
		}
		v150WaitCh(t, readyCh, "streaming deltas before Server.Close")

		if err := srv1.Close(ctx); err != nil {
			t.Fatalf("srv1.Close: %v", err)
		}

		srv2 := v150NewServer(t, dataDir, &v150ScriptProto{}, []*solarisagent.ProfileDefinition{profile})
		defer func() { _ = srv2.Close(context.Background()) }()

		reopened, err := srv2.OpenSession(ctx, "s-close-srv", solarisagent.OpenSessionOptions{})
		if err != nil {
			t.Fatalf("OpenSession after Server.Close: %v", err)
		}
		defer func() { _ = reopened.Close(context.Background()) }()

		if _, err := reopened.Recover(ctx); err != nil {
			t.Fatalf("Recover after Server.Close: %v", err)
		}

		turns, err := reopened.Turns("main")
		if err != nil || len(turns) != 1 {
			t.Fatalf("reopened.Turns() = (%d, err=%v), want 1", len(turns), err)
		}
		v150AssertNoPartialOutput(t, turns[0])

		ins, err := srv2.InspectSession(ctx, "s-close-srv")
		if err != nil {
			t.Fatalf("InspectSession: %v", err)
		}
		insTurns, err := ins.Turns("main")
		_ = ins.Close()
		if err != nil || len(insTurns) != 1 {
			t.Fatalf("Inspector.Turns() = (%d, err=%v), want 1", len(insTurns), err)
		}
		v150AssertNoPartialOutput(t, insTurns[0])
	})
}

// =========================================================================
//  7. P2-1: Single-turn non-closing cancel with large stagedEvents + full
//     ~166 KiB partialOutput crossing 512 KiB:
//     - Zero 413, multi-batch chunking triggered (>= 2 batches)
//     - EVERY committed conversation:main batch in journal.jsonl satisfies
//     `lifecycle == "idle" => stagedEvents == []`
//     - DirectiveResult.CommitSeq matches final batch seq & idempotent replay
//     - Final turns() has exact capped partialOutput + afterMessageIndex
//
// =========================================================================
func TestV150_LargeStagedEventsAndPartialOutputMultiBatchCancelInvariant(t *testing.T) {
	ctx := t.Context()
	dataDir := filepath.Join(t.TempDir(), "large-staged-multibatch-cancel")

	profile, err := solarisagent.DefineProfile(solarisagent.ProfileOptions{
		ID:           "assistant",
		Instructions: "Large stagedEvents cancel test.",
		Models:       solarisagent.ProfileModelsOptions{Default: "mock/fast"},
	})
	if err != nil {
		t.Fatalf("DefineProfile: %v", err)
	}

	readyCh := make(chan struct{})
	releaseCh := make(chan struct{})
	hugeReasoning := "R-MAIN-" + strings.Repeat("r", 40_000) // > 32 KiB cap
	hugeText := "T-MAIN-" + strings.Repeat("t", 70_000)      // > 64 KiB cap

	proto := &v150ScriptProto{
		handlers: []func(context.Context, solarisagent.ModelRequest) (solarisagent.ModelStream, error){
			// Turn 1: fills both reasoning (32 KiB) & text (64 KiB) partialOutput caps (~164 KiB serialized).
			func(context.Context, solarisagent.ModelRequest) (solarisagent.ModelStream, error) {
				return newV150GatedStream(
					[]solarisagent.ModelEvent{
						{Kind: solarisagent.EventReasoningDelta, Text: hugeReasoning, BlockIndex: 0},
						{Kind: solarisagent.EventTextDelta, Text: hugeText, BlockIndex: 1},
					},
					readyCh,
					releaseCh,
					nil,
					nil,
				), nil
			},
			// Sideband: triggers OnComplete that stages ~420 KiB of stagedEvents onto main.
			func(context.Context, solarisagent.ModelRequest) (solarisagent.ModelStream, error) {
				return v150DoneTextStream("sideband ok"), nil
			},
		},
	}

	srv := v150NewServer(t, dataDir, proto, []*solarisagent.ProfileDefinition{profile})
	defer func() { _ = srv.Close(context.Background()) }()

	sess, err := srv.CreateSession(ctx, solarisagent.CreateSessionOptions{SessionID: "s-large-staged"})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	fg, err := sess.Conversations().Foreground()
	if err != nil {
		t.Fatalf("Foreground: %v", err)
	}

	if _, err := fg.Submit(ctx, "stream large partial output"); err != nil {
		t.Fatalf("Submit: %v", err)
	}
	v150WaitCh(t, readyCh, "large reasoning + text deltas")

	// Stage 8 events x ~70 KiB = ~560 KiB so Phase 2 itself splits across multiple chunks
	// (including an intermediate batch with non-empty remaining stagedEvents) AND total cancel
	// settlement (~560 KiB + ~164 KiB > 512 KiB) takes CommitBoundedSettlementLocked's chunked path.
	const stagedCount = 8
	sbRes, err := fg.Sideband(ctx, solarisagent.SidebandOptions{
		Prompt: "stage large runtime events",
		OnComplete: func(_ context.Context, _ solarisagent.SidebandOutput, commit *solarisagent.SidebandCommit) error {
			for i := range stagedCount {
				payload := fmt.Sprintf("STAGED-EVENT-%d-%s", i, strings.Repeat("e", 70_000))
				if err := commit.RecordEvent(solarisagent.RuntimeEventSpec{
					Event:   solarisagent.EventConversationConsulted,
					Content: payload,
				}); err != nil {
					return err
				}
			}
			return nil
		},
	})
	if err != nil || !sbRes.Committed {
		t.Fatalf("Sideband RecordEvent failed: res=%+v err=%v", sbRes, err)
	}

	journalPath := filepath.Join(dataDir, "sessions", "s-large-staged", "journal.jsonl")
	beforeLines := v150ReadJournalLines(t, journalPath)
	var seqBeforeCancel uint64
	if len(beforeLines) > 0 {
		seqBeforeCancel = beforeLines[len(beforeLines)-1].Seq
	}

	const cancelReqID = "req-large-staged-cancel-1"
	cancelRes, err := fg.Cancel(ctx, solarisagent.CancelOptions{RequestID: cancelReqID})
	if err != nil {
		t.Fatalf("Cancel with >512 KiB stagedEvents + partialOutput failed (must not 413): %v", err)
	}
	if err := fg.WhenIdle(ctx); err != nil {
		t.Fatalf("WhenIdle: %v", err)
	}

	// Inspect EVERY committed batch in journal.jsonl!
	allLines := v150ReadJournalLines(t, journalPath)
	cancelBatchCount := 0
	var maxCancelSeq uint64
	var directiveSeq uint64
	foundDirective := false
	sawIntermediateActiveWithStaged := false

	for _, line := range allLines {
		if line.RawLen >= storage.MaxRecordBytes {
			t.Fatalf("journal line seq=%d length %d >= MaxRecordBytes %d", line.Seq, line.RawLen, storage.MaxRecordBytes)
		}
		if line.Seq > seqBeforeCancel {
			cancelBatchCount++
			if line.Seq > maxCancelSeq {
				maxCancelSeq = line.Seq
			}
		}
		for _, ch := range line.Changes {
			if ch.ID == records.ConversationKey("main") {
				convObj, ok := ch.Value.(map[string]any)
				if !ok || convObj == nil {
					continue
				}
				lc, _ := convObj["lifecycle"].(string)
				staged, _ := convObj["stagedEvents"].([]any)
				if lc == string(records.LifecycleIdle) && len(staged) > 0 {
					t.Fatalf("P2-1 invariant violated at seq=%d: conversation:main committed lifecycle=%q with len(stagedEvents)=%d",
						line.Seq, lc, len(staged))
				}
				if line.Seq > seqBeforeCancel && lc == string(records.LifecycleActive) && len(staged) > 0 {
					sawIntermediateActiveWithStaged = true
				}
			}
			if ch.ID == records.DirectiveKey("main", cancelReqID) {
				dirObj, ok := ch.Value.(map[string]any)
				if !ok || dirObj == nil {
					t.Fatalf("directive change at seq=%d not an object: %#v", line.Seq, ch.Value)
				}
				directiveSeq = uint64(v150AsInt(t, dirObj["commitSeq"]))
				foundDirective = true
				if directiveSeq != line.Seq {
					t.Fatalf("directive commitSeq=%d != batch seq=%d", directiveSeq, line.Seq)
				}
			}
		}
	}

	if cancelBatchCount < 3 || !sawIntermediateActiveWithStaged {
		t.Fatalf("expected multi-batch chunked cancel with intermediate active+stagedEvents batch (>= 3 batches after seq %d), got batches=%d sawIntermediateActiveWithStaged=%v",
			seqBeforeCancel, cancelBatchCount, sawIntermediateActiveWithStaged)
	}
	if !foundDirective {
		t.Fatalf("missing directive receipt %q in journal.jsonl", records.DirectiveKey("main", cancelReqID))
	}
	if cancelRes.CommitSeq != maxCancelSeq || cancelRes.CommitSeq != directiveSeq {
		t.Fatalf("DirectiveResult.CommitSeq=%d, want final batch seq=%d (directive=%d)", cancelRes.CommitSeq, maxCancelSeq, directiveSeq)
	}

	// Idempotent replay MUST return the exact same final CommitSeq.
	replayRes, err := fg.Cancel(ctx, solarisagent.CancelOptions{RequestID: cancelReqID})
	if err != nil {
		t.Fatalf("idempotent Cancel replay: %v", err)
	}
	if replayRes.CommitSeq != cancelRes.CommitSeq {
		t.Fatalf("replay CommitSeq=%d != original CommitSeq=%d", replayRes.CommitSeq, cancelRes.CommitSeq)
	}

	// Verify final messages (1 user + 6 materialized stagedEvents = 7) and TurnRecord.partialOutput.
	msgs, err := fg.Messages()
	if err != nil || len(msgs) != 1+stagedCount {
		t.Fatalf("Messages() = (%d, err=%v), want %d", len(msgs), err, 1+stagedCount)
	}
	for i := range stagedCount {
		m := msgs[1+i]
		if m["role"] != "event" || m["event"] != solarisagent.EventConversationConsulted {
			t.Fatalf("msg[%d] = %#v, want materialized stagedEvent", 1+i, m)
		}
		if content, _ := m["content"].(string); !strings.HasPrefix(content, fmt.Sprintf("STAGED-EVENT-%d-", i)) {
			t.Fatalf("msg[%d] unexpected content prefix", 1+i)
		}
	}

	turns, err := fg.Turns()
	if err != nil || len(turns) != 1 || turns[0]["status"] != "cancelled" {
		t.Fatalf("Turns() = (%+v, err=%v)", turns, err)
	}
	po := v150PartialOutput(t, turns[0])
	if v150AsInt(t, po["afterMessageIndex"]) != stagedCount {
		t.Fatalf("partialOutput.afterMessageIndex = %v, want %d", po["afterMessageIndex"], stagedCount)
	}
	if trunc, _ := po["truncated"].(bool); !trunc {
		t.Fatalf("expected partialOutput.truncated == true")
	}
	textStr, _ := po["text"].(string)
	if !strings.HasPrefix(textStr, "T-MAIN-") || util.SerializedInnerJSONBytes(textStr) != solarisagent.MaxPartialOutputTextBytes {
		t.Fatalf("partialOutput.text serialized bytes=%d prefixOK=%v, want %d",
			util.SerializedInnerJSONBytes(textStr), strings.HasPrefix(textStr, "T-MAIN-"), solarisagent.MaxPartialOutputTextBytes)
	}
	blocks := v150Blocks(t, po)
	if len(blocks) != 2 || blocks[0]["type"] != "reasoning" || blocks[1]["type"] != "text" {
		t.Fatalf("unexpected blocks: len=%d", len(blocks))
	}
	reasonStr, _ := blocks[0]["text"].(string)
	if !strings.HasPrefix(reasonStr, "R-MAIN-") || util.SerializedInnerJSONBytes(reasonStr) != solarisagent.MaxPartialOutputReasoningBytes {
		t.Fatalf("partialOutput.reasoning serialized bytes=%d prefixOK=%v, want %d",
			util.SerializedInnerJSONBytes(reasonStr), strings.HasPrefix(reasonStr, "R-MAIN-"), solarisagent.MaxPartialOutputReasoningBytes)
	}

	// Cold reopen parity.
	if err := sess.Close(ctx); err != nil {
		t.Fatalf("sess.Close: %v", err)
	}
	reopened, err := srv.OpenSession(ctx, "s-large-staged", solarisagent.OpenSessionOptions{})
	if err != nil {
		t.Fatalf("OpenSession: %v", err)
	}
	defer func() { _ = reopened.Close(context.Background()) }()
	coldTurns, err := reopened.Turns("main")
	if err != nil || len(coldTurns) != 1 || !reflect.DeepEqual(v150PartialOutput(t, coldTurns[0]), po) {
		t.Fatalf("cold reopen partialOutput mismatch: err=%v", err)
	}
}

// =========================================================================
//  8. P2-5a: CancelConversation("main", cascadeChildren: true) with 5
//     simultaneously streaming children each > 64 KiB text + > 32 KiB
//     reasoning (> 800 KiB total) -> zero 413, ALL 5 preserve partialOutput
//     across live and cold reopen.
//
// =========================================================================
func TestV150_CascadeCancelFiveLargeStreamingChildrenNo413(t *testing.T) {
	ctx := t.Context()
	dataDir := filepath.Join(t.TempDir(), "cascade-cancel-5-children")

	allowComm := true
	rootProf, err := solarisagent.DefineProfile(solarisagent.ProfileOptions{
		ID:           "root",
		Instructions: "Root orchestrator.",
		Models:       solarisagent.ProfileModelsOptions{Default: "mock/fast"},
		Delegation: &solarisagent.DelegationOptions{
			AllowedProfiles:    []string{"worker"},
			MaxDepth:           2,
			MaxOpenChildren:    6,
			DefaultRetention:   solarisagent.RetentionPersistent,
			AllowCommunication: &allowComm,
		},
	})
	if err != nil {
		t.Fatalf("DefineProfile root: %v", err)
	}
	workerProf, err := solarisagent.DefineProfile(solarisagent.ProfileOptions{
		ID:           "worker",
		Instructions: "Persistent worker.",
		Models:       solarisagent.ProfileModelsOptions{Default: "mock/fast"},
		Retention:    solarisagent.RetentionPersistent,
	})
	if err != nil {
		t.Fatalf("DefineProfile worker: %v", err)
	}

	const numChildren = 5
	childIDs := make([]string, numChildren)
	readyChs := make(map[string]chan struct{}, numChildren)
	releaseCh := make(chan struct{})
	for i := range numChildren {
		cid := fmt.Sprintf("child-%d", i)
		childIDs[i] = cid
		readyChs[cid] = make(chan struct{})
	}

	proto := &v150RouterProto{
		route: func(_ context.Context, req solarisagent.ModelRequest) (solarisagent.ModelStream, error) {
			prompt := v150LastUserContent(req)
			cid, ok := strings.CutPrefix(prompt, "stream:")
			if !ok {
				return v150DoneTextStream("ok"), nil
			}
			readyCh := readyChs[cid]
			return newV150GatedStream(
				[]solarisagent.ModelEvent{
					{Kind: solarisagent.EventReasoningDelta, Text: fmt.Sprintf("R-%s-%s", cid, strings.Repeat("r", 40_000)), BlockIndex: 0},
					{Kind: solarisagent.EventTextDelta, Text: fmt.Sprintf("T-%s-%s", cid, strings.Repeat("t", 70_000)), BlockIndex: 1},
				},
				readyCh,
				releaseCh,
				nil,
				nil,
			), nil
		},
	}

	srv := v150NewServer(t, dataDir, proto, []*solarisagent.ProfileDefinition{rootProf, workerProf})
	defer func() { _ = srv.Close(context.Background()) }()

	sess, err := srv.CreateSession(ctx, solarisagent.CreateSessionOptions{SessionID: "s-cascade-5"})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}

	for _, cid := range childIDs {
		ch, err := sess.Conversations().Create(ctx, solarisagent.CreateConversationOptions{
			ConversationID: cid,
			ParentID:       "main",
			ProfileID:      "worker",
		})
		if err != nil {
			t.Fatalf("Create %s: %v", cid, err)
		}
		if _, err := ch.Submit(ctx, "stream:"+cid); err != nil {
			t.Fatalf("Submit %s: %v", cid, err)
		}
	}
	for _, cid := range childIDs {
		v150WaitCh(t, readyChs[cid], cid+" streaming deltas")
	}

	cascadeTrue := true
	if _, err := sess.CancelConversation(ctx, "main", solarisagent.CancelOptions{
		CascadeChildren: &cascadeTrue,
	}); err != nil {
		t.Fatalf("CancelConversation(main, cascadeChildren=true) failed: %v", err)
	}
	if err := sess.WhenIdle(ctx); err != nil {
		t.Fatalf("WhenIdle: %v", err)
	}

	livePOs := make(map[string]map[string]any, numChildren)
	for _, cid := range childIDs {
		turns, err := sess.Turns(cid)
		if err != nil || len(turns) != 1 || turns[0]["status"] != "cancelled" {
			t.Fatalf("live Turns(%s) = (%d, err=%v)", cid, len(turns), err)
		}
		po := v150PartialOutput(t, turns[0])
		livePOs[cid] = po

		if trunc, _ := po["truncated"].(bool); !trunc {
			t.Fatalf("%s expected truncated=true", cid)
		}
		if v150AsInt(t, po["afterMessageIndex"]) != 0 || v150AsInt(t, po["attempt"]) != 1 {
			t.Fatalf("%s unexpected anchor/attempt: after=%v attempt=%v", cid, po["afterMessageIndex"], po["attempt"])
		}
		textStr, _ := po["text"].(string)
		wantTextPrefix := fmt.Sprintf("T-%s-", cid)
		if !strings.HasPrefix(textStr, wantTextPrefix) || util.SerializedInnerJSONBytes(textStr) != solarisagent.MaxPartialOutputTextBytes {
			t.Fatalf("%s text bytes=%d prefixOK=%v, want %d", cid, util.SerializedInnerJSONBytes(textStr), strings.HasPrefix(textStr, wantTextPrefix), solarisagent.MaxPartialOutputTextBytes)
		}
		blocks := v150Blocks(t, po)
		if len(blocks) != 2 || blocks[0]["type"] != "reasoning" || blocks[1]["type"] != "text" {
			t.Fatalf("%s unexpected blocks len=%d", cid, len(blocks))
		}
		reasonStr, _ := blocks[0]["text"].(string)
		wantReasonPrefix := fmt.Sprintf("R-%s-", cid)
		if !strings.HasPrefix(reasonStr, wantReasonPrefix) || util.SerializedInnerJSONBytes(reasonStr) != solarisagent.MaxPartialOutputReasoningBytes {
			t.Fatalf("%s reasoning bytes=%d prefixOK=%v, want %d", cid, util.SerializedInnerJSONBytes(reasonStr), strings.HasPrefix(reasonStr, wantReasonPrefix), solarisagent.MaxPartialOutputReasoningBytes)
		}
	}

	// Close and cold reopen -> ALL 5 children MUST preserve identical partialOutput!
	if err := sess.Close(ctx); err != nil {
		t.Fatalf("sess.Close: %v", err)
	}
	reopened, err := srv.OpenSession(ctx, "s-cascade-5", solarisagent.OpenSessionOptions{})
	if err != nil {
		t.Fatalf("OpenSession: %v", err)
	}
	defer func() { _ = reopened.Close(context.Background()) }()

	for _, cid := range childIDs {
		coldTurns, err := reopened.Turns(cid)
		if err != nil || len(coldTurns) != 1 {
			t.Fatalf("cold Turns(%s) = (%d, err=%v)", cid, len(coldTurns), err)
		}
		if !reflect.DeepEqual(v150PartialOutput(t, coldTurns[0]), livePOs[cid]) {
			t.Fatalf("cold reopen partialOutput mismatch for %s", cid)
		}
	}
}

// =========================================================================
//  9. P2-5b: 2-level subtree (child + 4 streaming grandchildren > 600 KiB
//     total) Terminate -> zero 413, chunked subtree-close completes cleanly,
//     ALL descendants preserve partialOutput across live, inspector, & cold reopen.
//
// =========================================================================
func TestV150_TerminateTwoLevelSubtreeLargeStreamingNo413(t *testing.T) {
	ctx := t.Context()
	dataDir := filepath.Join(t.TempDir(), "terminate-2level-subtree")

	allowComm := true
	rootProf, err := solarisagent.DefineProfile(solarisagent.ProfileOptions{
		ID:           "root",
		Instructions: "Root orchestrator.",
		Models:       solarisagent.ProfileModelsOptions{Default: "mock/fast"},
		Delegation: &solarisagent.DelegationOptions{
			AllowedProfiles:    []string{"mid"},
			MaxDepth:           3,
			MaxOpenChildren:    4,
			DefaultRetention:   solarisagent.RetentionPersistent,
			AllowCommunication: &allowComm,
		},
	})
	if err != nil {
		t.Fatalf("DefineProfile root: %v", err)
	}
	midProf, err := solarisagent.DefineProfile(solarisagent.ProfileOptions{
		ID:           "mid",
		Instructions: "Mid-level persistent manager.",
		Models:       solarisagent.ProfileModelsOptions{Default: "mock/fast"},
		Retention:    solarisagent.RetentionPersistent,
		Delegation: &solarisagent.DelegationOptions{
			AllowedProfiles:    []string{"leaf"},
			MaxDepth:           2,
			MaxOpenChildren:    6,
			DefaultRetention:   solarisagent.RetentionPersistent,
			AllowCommunication: &allowComm,
		},
	})
	if err != nil {
		t.Fatalf("DefineProfile mid: %v", err)
	}
	leafProf, err := solarisagent.DefineProfile(solarisagent.ProfileOptions{
		ID:           "leaf",
		Instructions: "Leaf persistent worker.",
		Models:       solarisagent.ProfileModelsOptions{Default: "mock/fast"},
		Retention:    solarisagent.RetentionPersistent,
	})
	if err != nil {
		t.Fatalf("DefineProfile leaf: %v", err)
	}

	subtreeIDs := []string{"mid-1", "gc-0", "gc-1", "gc-2", "gc-3"}
	readyChs := make(map[string]chan struct{}, len(subtreeIDs))
	releaseCh := make(chan struct{})
	for _, cid := range subtreeIDs {
		readyChs[cid] = make(chan struct{})
	}

	proto := &v150RouterProto{
		route: func(_ context.Context, req solarisagent.ModelRequest) (solarisagent.ModelStream, error) {
			prompt := v150LastUserContent(req)
			cid, ok := strings.CutPrefix(prompt, "work:")
			if !ok {
				return v150DoneTextStream("ok"), nil
			}
			return newV150GatedStream(
				[]solarisagent.ModelEvent{
					{Kind: solarisagent.EventReasoningDelta, Text: fmt.Sprintf("R-%s-%s", cid, strings.Repeat("r", 40_000)), BlockIndex: 0},
					{Kind: solarisagent.EventTextDelta, Text: fmt.Sprintf("T-%s-%s", cid, strings.Repeat("t", 70_000)), BlockIndex: 1},
				},
				readyChs[cid],
				releaseCh,
				nil,
				nil,
			), nil
		},
	}

	srv := v150NewServer(t, dataDir, proto, []*solarisagent.ProfileDefinition{rootProf, midProf, leafProf})
	defer func() { _ = srv.Close(context.Background()) }()

	sess, err := srv.CreateSession(ctx, solarisagent.CreateSessionOptions{SessionID: "s-term-2level"})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}

	midHandle, err := sess.Conversations().Create(ctx, solarisagent.CreateConversationOptions{
		ConversationID: "mid-1",
		ParentID:       "main",
		ProfileID:      "mid",
	})
	if err != nil {
		t.Fatalf("Create mid-1: %v", err)
	}
	gcHandles := make([]*solarisagent.ConversationHandle, 0, 4)
	for i := range 4 {
		gcID := fmt.Sprintf("gc-%d", i)
		h, err := sess.Conversations().Create(ctx, solarisagent.CreateConversationOptions{
			ConversationID: gcID,
			ParentID:       "mid-1",
			ProfileID:      "leaf",
		})
		if err != nil {
			t.Fatalf("Create %s: %v", gcID, err)
		}
		gcHandles = append(gcHandles, h)
	}

	if _, err := midHandle.Submit(ctx, "work:mid-1"); err != nil {
		t.Fatalf("Submit mid-1: %v", err)
	}
	for i, h := range gcHandles {
		gcID := fmt.Sprintf("gc-%d", i)
		if _, err := h.Submit(ctx, "work:"+gcID); err != nil {
			t.Fatalf("Submit %s: %v", gcID, err)
		}
	}
	for _, cid := range subtreeIDs {
		v150WaitCh(t, readyChs[cid], cid+" streaming deltas")
	}

	journalPath := filepath.Join(dataDir, "sessions", "s-term-2level", "journal.jsonl")
	beforeLines := v150ReadJournalLines(t, journalPath)
	var seqBeforeTerm uint64
	if len(beforeLines) > 0 {
		seqBeforeTerm = beforeLines[len(beforeLines)-1].Seq
	}

	termRes, err := sess.Conversations().Terminate(ctx, "mid-1")
	if err != nil {
		t.Fatalf("Terminate(mid-1) with >800 KiB subtree partialOutput failed (must not 413): %v", err)
	}
	if termRes.Lifecycle != "closed" || termRes.ClosedSubtreeCount != len(subtreeIDs) {
		t.Fatalf("unexpected TerminateResult: %+v", termRes)
	}

	// Verify chunked subtree-close actually crossed >512 KiB without exceeding 1 MiB per batch.
	allLines := v150ReadJournalLines(t, journalPath)
	termBatches := 0
	sawSubtreeClosing := false
	sawSubtreeCompleted := false
	for _, line := range allLines {
		if line.RawLen >= storage.MaxRecordBytes {
			t.Fatalf("journal line seq=%d length %d >= MaxRecordBytes %d", line.Seq, line.RawLen, storage.MaxRecordBytes)
		}
		if line.Seq > seqBeforeTerm {
			termBatches++
			for _, ch := range line.Changes {
				if ch.ID == records.SubtreeCloseKey("mid-1") {
					if m, ok := ch.Value.(map[string]any); ok {
						switch m["status"] {
						case string(records.SubtreeCloseClosing):
							sawSubtreeClosing = true
						case string(records.SubtreeCloseCompleted):
							sawSubtreeCompleted = true
						}
					}
				}
			}
		}
	}
	if termBatches < 2 || !sawSubtreeClosing || !sawSubtreeCompleted {
		t.Fatalf("expected chunked subtree-close (>= 2 batches, closing+completed), got batches=%d closing=%v completed=%v",
			termBatches, sawSubtreeClosing, sawSubtreeCompleted)
	}

	livePOs := make(map[string]map[string]any, len(subtreeIDs))
	for _, cid := range subtreeIDs {
		turns, err := sess.Turns(cid)
		if err != nil || len(turns) != 1 || turns[0]["status"] != "cancelled" {
			t.Fatalf("live Turns(%s) = (%d, err=%v)", cid, len(turns), err)
		}
		po := v150PartialOutput(t, turns[0])
		livePOs[cid] = po

		if trunc, _ := po["truncated"].(bool); !trunc {
			t.Fatalf("%s expected truncated=true", cid)
		}
		if v150AsInt(t, po["afterMessageIndex"]) != 0 || v150AsInt(t, po["attempt"]) != 1 {
			t.Fatalf("%s unexpected anchor/attempt: after=%v attempt=%v", cid, po["afterMessageIndex"], po["attempt"])
		}
		textStr, _ := po["text"].(string)
		wantTextPrefix := fmt.Sprintf("T-%s-", cid)
		if !strings.HasPrefix(textStr, wantTextPrefix) || util.SerializedInnerJSONBytes(textStr) != solarisagent.MaxPartialOutputTextBytes {
			t.Fatalf("%s text bytes=%d prefixOK=%v", cid, util.SerializedInnerJSONBytes(textStr), strings.HasPrefix(textStr, wantTextPrefix))
		}
		blocks := v150Blocks(t, po)
		if len(blocks) != 2 || blocks[0]["type"] != "reasoning" || blocks[1]["type"] != "text" {
			t.Fatalf("%s unexpected blocks len=%d", cid, len(blocks))
		}
		reasonStr, _ := blocks[0]["text"].(string)
		wantReasonPrefix := fmt.Sprintf("R-%s-", cid)
		if !strings.HasPrefix(reasonStr, wantReasonPrefix) || util.SerializedInnerJSONBytes(reasonStr) != solarisagent.MaxPartialOutputReasoningBytes {
			t.Fatalf("%s reasoning bytes=%d prefixOK=%v", cid, util.SerializedInnerJSONBytes(reasonStr), strings.HasPrefix(reasonStr, wantReasonPrefix))
		}
	}

	// Verify lock-free Inspector & cold reopen preserve partialOutput for ALL subtree descendants.
	ins, err := srv.InspectSession(ctx, "s-term-2level")
	if err != nil {
		t.Fatalf("InspectSession: %v", err)
	}
	for _, cid := range subtreeIDs {
		insTurns, err := ins.Turns(cid)
		if err != nil || len(insTurns) != 1 || !reflect.DeepEqual(v150PartialOutput(t, insTurns[0]), livePOs[cid]) {
			_ = ins.Close()
			t.Fatalf("Inspector Turns(%s) mismatch: err=%v", cid, err)
		}
	}
	_ = ins.Close()

	if err := sess.Close(ctx); err != nil {
		t.Fatalf("sess.Close: %v", err)
	}
	reopened, err := srv.OpenSession(ctx, "s-term-2level", solarisagent.OpenSessionOptions{})
	if err != nil {
		t.Fatalf("OpenSession: %v", err)
	}
	defer func() { _ = reopened.Close(context.Background()) }()

	for _, cid := range subtreeIDs {
		coldTurns, err := reopened.Turns(cid)
		if err != nil || len(coldTurns) != 1 {
			t.Fatalf("cold Turns(%s) = (%d, err=%v)", cid, len(coldTurns), err)
		}
		if !reflect.DeepEqual(v150PartialOutput(t, coldTurns[0]), livePOs[cid]) {
			t.Fatalf("cold reopen partialOutput mismatch for %s", cid)
		}
	}
}
