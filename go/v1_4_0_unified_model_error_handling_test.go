package solarisagent_test

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	solarisagent "github.com/LordCasser/solaris-agent/go"
)

func u32p(v uint32) *uint32 { return &v }
func u64p(v uint64) *uint64 { return &v }
func boolp(v bool) *bool    { return &v }

func v140Provider(baseURL string, protoType string) map[string]any {
	if baseURL == "" {
		baseURL = "https://api.example.com/v1"
	}
	if protoType == "" {
		protoType = "chat-completions"
	}
	return map[string]any{
		"id":      "mock",
		"type":    protoType,
		"baseUrl": baseURL,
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

func v140Profile(t *testing.T, modify func(*solarisagent.ProfileOptions)) *solarisagent.ProfileDefinition {
	t.Helper()
	opts := solarisagent.ProfileOptions{
		ID:           "assistant",
		Instructions: "Unified model error handling test profile.",
		Models: solarisagent.ProfileModelsOptions{
			Default: "mock/fast",
		},
	}
	if modify != nil {
		modify(&opts)
	}
	p, err := solarisagent.DefineProfile(opts)
	if err != nil {
		t.Fatalf("DefineProfile: %v", err)
	}
	return p
}

type v140ProtoFn func(ctx context.Context, req solarisagent.ModelRequest) (solarisagent.ModelStream, error)

type v140FuncProto struct {
	fn v140ProtoFn
}

func (p *v140FuncProto) Stream(ctx context.Context, req solarisagent.ModelRequest) (solarisagent.ModelStream, error) {
	return p.fn(ctx, req)
}

func v140CompactionPlanJSON(directive string) string {
	startID, endID := "u_1", "u_1"
	const marker = "contiguously from "
	if _, after, ok := strings.Cut(directive, marker); ok {
		if s, rest, ok2 := strings.Cut(after, " to "); ok2 {
			endPart := rest
			if e, _, ok3 := strings.Cut(endPart, "."); ok3 {
				startID = strings.TrimSpace(s)
				endID = strings.TrimSpace(e)
			}
		}
	}
	return fmt.Sprintf(`{"spans":[{"action":"compact","startUnitId":%q,"endUnitId":%q,"summary":"Compacted summary.","preservedRefs":[]}]}`, startID, endID)
}

func v140TextStream(text string, inTok, outTok uint64) solarisagent.ModelStream {
	in := inTok
	out := outTok
	return &wdScriptedStream{
		errAt: -1,
		events: []solarisagent.ModelEvent{
			{Kind: solarisagent.EventTextDelta, Text: text, BlockIndex: 0},
			{
				Kind:        solarisagent.EventDone,
				Text:        text,
				StopReason:  "stop",
				Blocks:      []map[string]any{{"type": "text", "text": text}},
				Usage:       &solarisagent.Usage{Input: &in, Output: &out},
				FinalFields: []string{"input", "output"},
			},
		},
	}
}

func v140FailStream(err error, delta string, partialIn, partialOut uint64) solarisagent.ModelStream {
	var events []solarisagent.ModelEvent
	if partialIn > 0 || partialOut > 0 {
		u := &solarisagent.Usage{}
		var ff []string
		if partialIn > 0 {
			in := partialIn
			u.Input = &in
			ff = append(ff, "input")
		}
		if partialOut > 0 {
			out := partialOut
			u.Output = &out
			ff = append(ff, "output")
		}
		events = append(events, solarisagent.ModelEvent{
			Kind:        solarisagent.EventUsage,
			Usage:       u,
			FinalFields: ff,
		})
	}
	if delta != "" {
		events = append(events, solarisagent.ModelEvent{
			Kind:       solarisagent.EventTextDelta,
			Text:       delta,
			BlockIndex: 0,
		})
	}
	return &wdScriptedStream{
		events: events,
		errAt:  len(events),
		err:    err,
	}
}

// readJournalRecords parses all committed JSONL batches from a per-session journal into a
// key -> latest value map (only for inspecting persisted attempt/sideband records in tests).
func readJournalRecords(t *testing.T, dataDir, sessionID string) map[string]map[string]any {
	t.Helper()
	jPath := filepath.Join(dataDir, "sessions", sessionID, "journal.jsonl")
	f, err := os.Open(jPath)
	if err != nil {
		t.Fatalf("open journal %s: %v", jPath, err)
	}
	defer func() { _ = f.Close() }()

	records := make(map[string]map[string]any)
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 64*1024), 4*1024*1024)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		var batch struct {
			Changes []struct {
				ID    string         `json:"id"`
				Value map[string]any `json:"value"`
			} `json:"changes"`
		}
		if err := json.Unmarshal([]byte(line), &batch); err != nil {
			continue
		}
		for _, ch := range batch.Changes {
			if ch.ID != "" && ch.Value != nil {
				records[ch.ID] = ch.Value
			}
		}
	}
	if err := sc.Err(); err != nil {
		t.Fatalf("scan journal: %v", err)
	}
	return records
}

func v140StartWatchCollector(t *testing.T, ctx context.Context, sess *solarisagent.Session) (func() []solarisagent.WatchEvent, func()) {
	t.Helper()
	ws, err := sess.Watch(ctx, solarisagent.WatchOptions{})
	if err != nil {
		t.Fatalf("Session.Watch: %v", err)
	}
	// Consume initial snapshot synchronously so subsequent actions are guaranteed observed.
	snap, err := ws.Next(ctx)
	if err != nil || snap["type"] != solarisagent.WatchEventTypeSnapshot {
		_ = ws.Close()
		t.Fatalf("expected snapshot event, got ev=%v err=%v", snap, err)
	}
	var (
		mu   sync.Mutex
		evs  []solarisagent.WatchEvent
		done = make(chan struct{})
	)
	go func() {
		defer close(done)
		for {
			ev, err := ws.Next(ctx)
			if err != nil {
				return
			}
			mu.Lock()
			evs = append(evs, ev)
			mu.Unlock()
		}
	}()
	stop := func() {
		_ = ws.Close()
		<-done
	}
	snapshot := func() []solarisagent.WatchEvent {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(evs)
	}
	return snapshot, stop
}

func filterWatchByType(evs []solarisagent.WatchEvent, typ string) []solarisagent.WatchEvent {
	var out []solarisagent.WatchEvent
	for _, ev := range evs {
		if ev["type"] == typ {
			out = append(out, ev)
		}
	}
	return out
}

// ============================================================================
// 1. Layer 1a E2E: Live httptest SSE `provider_protocol_error` Classification
// ============================================================================

func TestV140_Layer1a_LiveSSEProviderProtocolErrorE2E(t *testing.T) {
	t.Run("MidStreamRetryRecoveryAndAttemptRetryDiagnostics", func(t *testing.T) {
		ctx := t.Context()
		var reqCount atomic.Int32
		srvHTTP := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			n := reqCount.Add(1)
			w.Header().Set("Content-Type", "text/event-stream")
			w.Header().Set("X-Request-Id", fmt.Sprintf("req-ppe-%d", n))
			flusher := w.(http.Flusher)
			if n == 1 {
				_, _ = io.WriteString(w, "data: {\"id\":\"cmpl-1\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"partial-\"}}]}\n\n")
				flusher.Flush()
				_, _ = io.WriteString(w, "data: {\"error\":{\"type\":\"provider_protocol_error\",\"message\":\"Provider returned an invalid or incomplete event stream.\"}}\n\n")
				flusher.Flush()
				return
			}
			_, _ = io.WriteString(w, "data: {\"id\":\"cmpl-2\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"recovered\"}}]}\n\n")
			_, _ = io.WriteString(w, "data: {\"id\":\"cmpl-2\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":10,\"completion_tokens\":4}}\n\n")
			_, _ = io.WriteString(w, "data: [DONE]\n\n")
			flusher.Flush()
		}))
		defer srvHTTP.Close()

		profile := v140Profile(t, func(o *solarisagent.ProfileOptions) {
			o.Limits.ModelRetry = &solarisagent.ModelRetryOptions{
				MaxAttempts:      u32p(2),
				InitialDelayMS:   u64p(5),
				MaxDelayMS:       u64p(20),
				RetryOnMidStream: boolp(true),
			}
		})
		srv, err := solarisagent.CreateAgentServer(ctx, solarisagent.AgentServerOptions{
			DataDir:          filepath.Join(t.TempDir(), "data"),
			Providers:        []map[string]any{v140Provider(srvHTTP.URL, "chat-completions")},
			Profiles:         []*solarisagent.ProfileDefinition{profile},
			DefaultProfileID: "assistant",
			ResolveCredential: func(context.Context, string) (string, error) {
				return "sk-live", nil
			},
			Protocol: solarisagent.NewDefaultProtocol(),
		})
		if err != nil {
			t.Fatalf("CreateAgentServer: %v", err)
		}
		defer func() { _ = srv.Close(context.Background()) }()

		sess, err := srv.CreateSession(ctx, solarisagent.CreateSessionOptions{SessionID: "s-ppe-recover"})
		if err != nil {
			t.Fatalf("CreateSession: %v", err)
		}
		getWatch, stopWatch := v140StartWatchCollector(t, ctx, sess)
		defer stopWatch()

		fg, _ := sess.Conversations().Foreground()
		if _, err := fg.Submit(ctx, "hello"); err != nil {
			t.Fatalf("Submit: %v", err)
		}
		if err := fg.WhenIdle(ctx); err != nil {
			t.Fatalf("WhenIdle: %v", err)
		}
		if reqCount.Load() != 2 {
			t.Fatalf("HTTP request count = %d, want 2", reqCount.Load())
		}
		resp, err := fg.Response()
		if err != nil || resp["output"] != "recovered" {
			t.Fatalf("Response = %v (err=%v), want output=recovered", resp, err)
		}

		// Wait briefly for watch delivery then inspect attempt_retry.
		deadline := time.Now().Add(2 * time.Second)
		var retries []solarisagent.WatchEvent
		for time.Now().Before(deadline) {
			retries = filterWatchByType(getWatch(), solarisagent.WatchEventTypeAttemptRetry)
			if len(retries) >= 1 {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		if len(retries) != 1 {
			t.Fatalf("attempt_retry count = %d, want 1", len(retries))
		}
		ev := retries[0]
		if ev["code"] != "transport" || ev["hadDelta"] != true {
			t.Fatalf("attempt_retry = %+v, want code=transport hadDelta=true", ev)
		}
		details, _ := ev["details"].(map[string]any)
		tr, _ := details["transport"].(map[string]any)
		up, _ := details["upstream"].(map[string]any)
		if tr["source"] != "sse-error-token" || up["type"] != "provider_protocol_error" {
			t.Fatalf("attempt_retry details = %#v, want source=sse-error-token upstream.type=provider_protocol_error", details)
		}
	})

	t.Run("StructuredFieldsVariantsBudgetExhaustionAndPolicySuppression", func(t *testing.T) {
		ctx := t.Context()
		frames := []struct {
			name string
			data string
		}{
			{"error_type", `{"error":{"error_type":"provider_protocol_error","message":"broken"}}`},
			{"string_code", `{"error":{"code":"provider_protocol_error","message":"broken"}}`},
			{"flat_envelope", `{"type":"error","code":"provider_protocol_error","message":"broken"}`},
		}
		for _, tc := range frames {
			t.Run(tc.name, func(t *testing.T) {
				var calls atomic.Int32
				srvHTTP := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					calls.Add(1)
					w.Header().Set("Content-Type", "text/event-stream")
					_, _ = fmt.Fprintf(w, "data: %s\n\n", tc.data)
				}))
				defer srvHTTP.Close()

				// Budget exhaustion: maxAttempts=2 -> exactly 2 calls, surfaces transport(sse-error-token).
				profile := v140Profile(t, func(o *solarisagent.ProfileOptions) {
					o.Limits.ModelRetry = &solarisagent.ModelRetryOptions{
						MaxAttempts:    u32p(2),
						InitialDelayMS: u64p(5),
						MaxDelayMS:     u64p(10),
					}
				})
				srv, err := solarisagent.CreateAgentServer(ctx, solarisagent.AgentServerOptions{
					DataDir:           filepath.Join(t.TempDir(), "data-exhaust"),
					Providers:         []map[string]any{v140Provider(srvHTTP.URL, "chat-completions")},
					Profiles:          []*solarisagent.ProfileDefinition{profile},
					DefaultProfileID:  "assistant",
					ResolveCredential: func(context.Context, string) (string, error) { return "sk", nil },
					Protocol:          solarisagent.NewDefaultProtocol(),
				})
				if err != nil {
					t.Fatalf("CreateAgentServer: %v", err)
				}
				defer func() { _ = srv.Close(context.Background()) }()
				sess, _ := srv.CreateSession(ctx, solarisagent.CreateSessionOptions{SessionID: "s-exh"})
				fg, _ := sess.Conversations().Foreground()
				_, _ = fg.Submit(ctx, "hi")
				_ = fg.WhenIdle(ctx)
				if calls.Load() != 2 {
					t.Fatalf("budget exhaustion calls = %d, want 2", calls.Load())
				}
				turns, _ := fg.Turns()
				errObj, _ := turns[0]["error"].(map[string]any)
				if errObj["code"] != "transport" {
					t.Fatalf("turn error = %#v, want code=transport", errObj)
				}

				// Policy suppression: ModelErrorPolicy -> Fail -> exactly 1 call!
				calls.Store(0)
				supPolicy := solarisagent.CustomModelErrorPolicy(func(mctx solarisagent.ModelErrorContext) (solarisagent.ModelErrorDecision, error) {
					if mctx.Error.Code != "transport" || mctx.Error.TransportSource() != "sse-error-token" {
						t.Errorf("unexpected error in policy: %+v", mctx.Error)
					}
					return solarisagent.FailErrorDecision(), nil
				})
				srv2, err := solarisagent.CreateAgentServer(ctx, solarisagent.AgentServerOptions{
					DataDir:           filepath.Join(t.TempDir(), "data-sup"),
					Providers:         []map[string]any{v140Provider(srvHTTP.URL, "chat-completions")},
					Profiles:          []*solarisagent.ProfileDefinition{profile},
					DefaultProfileID:  "assistant",
					ResolveCredential: func(context.Context, string) (string, error) { return "sk", nil },
					Protocol:          solarisagent.NewDefaultProtocol(),
					ModelErrorPolicy:  &supPolicy,
				})
				if err != nil {
					t.Fatalf("CreateAgentServer suppress: %v", err)
				}
				defer func() { _ = srv2.Close(context.Background()) }()
				sess2, _ := srv2.CreateSession(ctx, solarisagent.CreateSessionOptions{SessionID: "s-sup"})
				fg2, _ := sess2.Conversations().Foreground()
				_, _ = fg2.Submit(ctx, "hi")
				_ = fg2.WhenIdle(ctx)
				if calls.Load() != 1 {
					t.Fatalf("suppressed calls = %d, want 1", calls.Load())
				}
			})
		}
	})

	t.Run("BackoffPreemptionByCancelZeroGhostAttempt", func(t *testing.T) {
		ctx := t.Context()
		var calls atomic.Int32
		srvHTTP := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			calls.Add(1)
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, `data: {"error":{"type":"provider_protocol_error","message":"retry me"}}`+"\n\n")
		}))
		defer srvHTTP.Close()

		dataDir := filepath.Join(t.TempDir(), "data-cancel")
		profile := v140Profile(t, func(o *solarisagent.ProfileOptions) {
			o.Limits.ModelRetry = &solarisagent.ModelRetryOptions{
				MaxAttempts:    u32p(3),
				InitialDelayMS: u64p(5_000),
				MaxDelayMS:     u64p(5_000),
			}
		})
		srv, err := solarisagent.CreateAgentServer(ctx, solarisagent.AgentServerOptions{
			DataDir:           dataDir,
			Providers:         []map[string]any{v140Provider(srvHTTP.URL, "chat-completions")},
			Profiles:          []*solarisagent.ProfileDefinition{profile},
			DefaultProfileID:  "assistant",
			ResolveCredential: func(context.Context, string) (string, error) { return "sk", nil },
			Protocol:          solarisagent.NewDefaultProtocol(),
		})
		if err != nil {
			t.Fatalf("CreateAgentServer: %v", err)
		}
		defer func() { _ = srv.Close(context.Background()) }()
		sess, _ := srv.CreateSession(ctx, solarisagent.CreateSessionOptions{SessionID: "s-cancel-ppe"})
		getWatch, stopWatch := v140StartWatchCollector(t, ctx, sess)
		defer stopWatch()

		fg, _ := sess.Conversations().Foreground()
		_, _ = fg.Submit(ctx, "hi")

		// Wait until attempt_retry is emitted (entering 5s backoff sleep), then Cancel immediately!
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			if len(filterWatchByType(getWatch(), solarisagent.WatchEventTypeAttemptRetry)) > 0 {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		t0 := time.Now()
		if _, err := fg.Cancel(ctx); err != nil {
			t.Fatalf("Cancel: %v", err)
		}
		if err := fg.WhenIdle(ctx); err != nil {
			t.Fatalf("WhenIdle: %v", err)
		}
		if elapsed := time.Since(t0); elapsed > 1500*time.Millisecond {
			t.Fatalf("Cancel during backoff took %v, want fast preemption", elapsed)
		}
		if calls.Load() != 1 {
			t.Fatalf("HTTP calls after cancel during backoff = %d, want 1", calls.Load())
		}
		recs := readJournalRecords(t, dataDir, "s-cancel-ppe")
		attCount := 0
		for k := range recs {
			if strings.HasPrefix(k, "attempt:") {
				attCount++
			}
		}
		if attCount != 1 {
			t.Fatalf("persisted attempt count = %d, want 1 (zero ghost attempt:2)", attCount)
		}
	})

	t.Run("ExclusionControls", func(t *testing.T) {
		ctx := t.Context()
		cases := []struct {
			name        string
			contentType string
			body        string
			wantCode    string
			wantCalls   int32
		}{
			{
				name:        "ExplicitAPIErrorNotOverridden",
				contentType: "text/event-stream",
				body:        `data: {"error":{"type":"api_error","code":"provider_protocol_error","message":"api error"}}` + "\n\n",
				wantCode:    "model-error",
				wantCalls:   1,
			},
			{
				name:        "EmbeddedStatus401NotOverridden",
				contentType: "text/event-stream",
				body:        `data: {"error":{"type":"provider_protocol_error","code":401,"message":"unauthorized"}}` + "\n\n",
				wantCode:    "model-auth",
				wantCalls:   1,
			},
			{
				name:        "ProseOnlyNotMatched",
				contentType: "text/event-stream",
				body:        `data: {"error":{"type":"other_error","message":"provider_protocol_error occurred"}}` + "\n\n",
				wantCode:    "model-error",
				wantCalls:   1,
			},
			{
				name:        "MalformedSSEInvalidStream",
				contentType: "text/event-stream",
				body:        "data: {not-valid-json\n\n",
				wantCode:    "invalid-stream",
				wantCalls:   1,
			},
			{
				name:        "MidStreamEOFIncompleteStream",
				contentType: "text/event-stream",
				body:        `data: {"id":"c1","choices":[{"index":0,"delta":{"content":"hi"}}]}` + "\n\n",
				wantCode:    "incomplete-stream",
				wantCalls:   2,
			},
			{
				name:        "HTTP200NonSSEUnchanged",
				contentType: "application/json",
				body:        `{"error":{"type":"provider_protocol_error","message":"not sse"}}`,
				wantCode:    "invalid-request",
				wantCalls:   1,
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				var calls atomic.Int32
				srvHTTP := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					calls.Add(1)
					w.Header().Set("Content-Type", tc.contentType)
					w.WriteHeader(http.StatusOK)
					_, _ = io.WriteString(w, tc.body)
				}))
				defer srvHTTP.Close()

				profile := v140Profile(t, func(o *solarisagent.ProfileOptions) {
					o.Limits.ModelRetry = &solarisagent.ModelRetryOptions{
						MaxAttempts:      u32p(2),
						InitialDelayMS:   u64p(5),
						MaxDelayMS:       u64p(10),
						RetryOnMidStream: boolp(true),
					}
				})
				srv, err := solarisagent.CreateAgentServer(ctx, solarisagent.AgentServerOptions{
					DataDir:           filepath.Join(t.TempDir(), "data"),
					Providers:         []map[string]any{v140Provider(srvHTTP.URL, "chat-completions")},
					Profiles:          []*solarisagent.ProfileDefinition{profile},
					DefaultProfileID:  "assistant",
					ResolveCredential: func(context.Context, string) (string, error) { return "sk", nil },
					Protocol:          solarisagent.NewDefaultProtocol(),
				})
				if err != nil {
					t.Fatalf("CreateAgentServer: %v", err)
				}
				defer func() { _ = srv.Close(context.Background()) }()
				sess, _ := srv.CreateSession(ctx, solarisagent.CreateSessionOptions{SessionID: "s-excl"})
				fg, _ := sess.Conversations().Foreground()
				_, _ = fg.Submit(ctx, "hello")
				_ = fg.WhenIdle(ctx)
				if calls.Load() != tc.wantCalls {
					t.Fatalf("calls = %d, want %d", calls.Load(), tc.wantCalls)
				}
				turns, _ := fg.Turns()
				errObj, _ := turns[0]["error"].(map[string]any)
				if errObj["code"] != tc.wantCode {
					t.Fatalf("turn error code = %v, want %q (full=%#v)", errObj["code"], tc.wantCode, errObj)
				}
			})
		}
	})
}

// ============================================================================
// 2. Layer 1b E2E: UpstreamRawError Zero-Barrier Passthrough
// ============================================================================

func TestV140_Layer1b_UpstreamRawErrorPassthroughE2E(t *testing.T) {
	ctx := t.Context()

	t.Run("OpenRouterMetadataAndFastAPIAndHTML502AndMalformedSSE", func(t *testing.T) {
		var mode atomic.Int32
		srvHTTP := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch mode.Load() {
			case 1: // OpenRouter metadata + x-request-id + Retry-After
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set("X-Request-Id", "or-req-9988")
				w.Header().Set("Retry-After", "3")
				w.WriteHeader(http.StatusTooManyRequests)
				_, _ = io.WriteString(w, `{"error":{"code":429,"message":"upstream limited","metadata":{"provider_name":"DeepInfra","raw":"custom-vendor-payload"}}}`)
			case 2: // FastAPI 422 detail array
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set("Request-Id", "fastapi-422")
				w.WriteHeader(http.StatusUnprocessableEntity)
				_, _ = io.WriteString(w, `{"detail":[{"loc":["body","messages",0],"msg":"field required","type":"value_error.missing"}]}`)
			case 3: // HTML 502 Bad Gateway
				w.Header().Set("Content-Type", "text/html; charset=utf-8")
				w.Header().Set("CF-Ray", "cf-ray-502")
				w.WriteHeader(http.StatusBadGateway)
				_, _ = io.WriteString(w, `<html><body><h1>502 Bad Gateway</h1></body></html>`)
			case 4: // Malformed SSE <html>502</html>
				w.Header().Set("Content-Type", "text/event-stream")
				w.Header().Set("Anthropic-Request-Id", "anth-sse-502")
				w.WriteHeader(http.StatusOK)
				_, _ = io.WriteString(w, "data: <html>502 Bad Gateway</html>\n\n")
			}
		}))
		defer srvHTTP.Close()

		var (
			mu       sync.Mutex
			captured []solarisagent.ModelErrorSnapshot
		)
		pol := solarisagent.CustomModelErrorPolicy(func(mctx solarisagent.ModelErrorContext) (solarisagent.ModelErrorDecision, error) {
			mu.Lock()
			captured = append(captured, mctx.Error)
			mu.Unlock()
			return solarisagent.FailErrorDecision(), nil
		})
		profile := v140Profile(t, func(o *solarisagent.ProfileOptions) {
			o.Limits.ModelRetry = &solarisagent.ModelRetryOptions{MaxAttempts: u32p(2), InitialDelayMS: u64p(5), MaxDelayMS: u64p(20)}
		})
		srv, err := solarisagent.CreateAgentServer(ctx, solarisagent.AgentServerOptions{
			DataDir:           filepath.Join(t.TempDir(), "data"),
			Providers:         []map[string]any{v140Provider(srvHTTP.URL, "chat-completions")},
			Profiles:          []*solarisagent.ProfileDefinition{profile},
			DefaultProfileID:  "assistant",
			ResolveCredential: func(context.Context, string) (string, error) { return "sk", nil },
			Protocol:          solarisagent.NewDefaultProtocol(),
			ModelErrorPolicy:  &pol,
		})
		if err != nil {
			t.Fatalf("CreateAgentServer: %v", err)
		}
		defer func() { _ = srv.Close(context.Background()) }()
		sess, _ := srv.CreateSession(ctx, solarisagent.CreateSessionOptions{SessionID: "s-raw"})
		fg, _ := sess.Conversations().Foreground()

		// Case 1: OpenRouter via Sideband (also checks caller-side AsModelError(err).Raw!)
		mode.Store(1)
		_, sbErr := fg.Sideband(ctx, solarisagent.SidebandOptions{Prompt: "test-or"})
		me, ok := solarisagent.AsModelError(sbErr)
		if !ok || me.Raw == nil {
			t.Fatalf("Sideband AsModelError = %v (ok=%v), want ModelError with Raw", sbErr, ok)
		}
		if me.Raw.HTTPStatus == nil || *me.Raw.HTTPStatus != 429 || me.Raw.RequestID != "or-req-9988" || me.Raw.RetryAfter != "3" || me.Raw.Truncated {
			t.Fatalf("OpenRouter Raw metadata mismatch: %+v", me.Raw)
		}
		rawObj, _ := me.Raw.JSON.(map[string]any)
		errMap, _ := rawObj["error"].(map[string]any)
		metaMap, _ := errMap["metadata"].(map[string]any)
		if metaMap["provider_name"] != "DeepInfra" || metaMap["raw"] != "custom-vendor-payload" {
			t.Fatalf("OpenRouter Raw.JSON stripped metadata: %#v", me.Raw.JSON)
		}

		// Case 2: FastAPI 422
		mode.Store(2)
		_, sbErr2 := fg.Sideband(ctx, solarisagent.SidebandOptions{Prompt: "test-fastapi"})
		me2, ok := solarisagent.AsModelError(sbErr2)
		if !ok || me2.Raw == nil || me2.Raw.RequestID != "fastapi-422" {
			t.Fatalf("FastAPI Raw mismatch: %+v", me2)
		}
		faObj, _ := me2.Raw.JSON.(map[string]any)
		detailArr, _ := faObj["detail"].([]any)
		if len(detailArr) != 1 {
			t.Fatalf("FastAPI Raw.JSON detail array not preserved: %#v", me2.Raw.JSON)
		}

		// Case 3: HTML 502
		mode.Store(3)
		_, sbErr3 := fg.Sideband(ctx, solarisagent.SidebandOptions{Prompt: "test-html502"})
		me3, ok := solarisagent.AsModelError(sbErr3)
		if !ok || me3.Raw == nil || me3.Raw.HTTPStatus == nil || *me3.Raw.HTTPStatus != 502 ||
			me3.Raw.RequestID != "cf-ray-502" || !strings.Contains(me3.Raw.Body, "502 Bad Gateway") || me3.Raw.JSON != nil {
			t.Fatalf("HTML 502 Raw mismatch: %+v", me3.Raw)
		}

		// Case 4: Malformed SSE <html>502</html>
		mode.Store(4)
		_, sbErr4 := fg.Sideband(ctx, solarisagent.SidebandOptions{Prompt: "test-bad-sse"})
		me4, ok := solarisagent.AsModelError(sbErr4)
		if !ok || me4.Code != "invalid-stream" || me4.Raw == nil || me4.Raw.HTTPStatus == nil || *me4.Raw.HTTPStatus != 200 ||
			me4.Raw.RequestID != "anth-sse-502" || me4.Raw.Body != "<html>502 Bad Gateway</html>" || me4.Raw.JSON != nil {
			t.Fatalf("Malformed SSE Raw mismatch: code=%v raw=%+v", me4.Code, me4.Raw)
		}

		mu.Lock()
		gotCount := len(captured)
		mu.Unlock()
		if gotCount != 4 {
			t.Fatalf("ModelErrorPolicy captured %d snapshots, want 4", gotCount)
		}
		if st, ok := captured[0].HTTPStatus(); !ok || st != 429 {
			t.Fatalf("captured[0].HTTPStatus() = (%d, %v), want (429, true)", st, ok)
		}
		if st, ok := captured[3].HTTPStatus(); !ok || st != 200 {
			t.Fatalf("captured[3].HTTPStatus() = (%d, %v), want (200, true)", st, ok)
		}
	})

	t.Run("ProxyCauseCredentialScrubbingAndHTTP407ZeroBodyRead", func(t *testing.T) {
		// 1) Proxy send-exception scrubs proxy userinfo credentials in Raw.Cause.
		dp, err := solarisagent.NewDefaultProtocolWithProxy(solarisagent.ProxyConfig{
			Mode: solarisagent.ProxyCustom,
			Custom: solarisagent.CustomProxyConfig{
				HTTPProxy: "http://proxy-secret-user:proxy-secret-pass@127.0.0.1:1",
			},
		})
		if err != nil {
			t.Fatalf("NewDefaultProtocolWithProxy: %v", err)
		}
		profile := v140Profile(t, func(o *solarisagent.ProfileOptions) {
			o.Limits.ModelRetry = &solarisagent.ModelRetryOptions{MaxAttempts: u32p(1)}
		})
		srv, err := solarisagent.CreateAgentServer(ctx, solarisagent.AgentServerOptions{
			DataDir:           filepath.Join(t.TempDir(), "data-proxy"),
			Providers:         []map[string]any{v140Provider("http://127.0.0.1:1/v1", "chat-completions")},
			Profiles:          []*solarisagent.ProfileDefinition{profile},
			DefaultProfileID:  "assistant",
			ResolveCredential: func(context.Context, string) (string, error) { return "sk", nil },
			Protocol:          dp,
		})
		if err != nil {
			t.Fatalf("CreateAgentServer proxy: %v", err)
		}
		defer func() { _ = srv.Close(context.Background()) }()
		sess, _ := srv.CreateSession(ctx, solarisagent.CreateSessionOptions{SessionID: "s-proxy"})
		fg, _ := sess.Conversations().Foreground()
		_, pErr := fg.Sideband(ctx, solarisagent.SidebandOptions{Prompt: "hello"})
		pme, ok := solarisagent.AsModelError(pErr)
		if !ok || pme.Raw == nil || pme.Raw.Cause == "" {
			t.Fatalf("expected ModelError with non-empty Raw.Cause on proxy error, got %v (raw=%+v)", pErr, pme)
		}
		if strings.Contains(pme.Raw.Cause, "proxy-secret-user") || strings.Contains(pme.Raw.Cause, "proxy-secret-pass") {
			t.Fatalf("Raw.Cause leaked proxy credentials: %q", pme.Raw.Cause)
		}

		// 2) HTTP 407 keeps zero body read, Details == nil, Raw == {HTTPStatus: 407} ONLY.
		var bodyServed atomic.Bool
		srv407 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/plain")
			w.Header().Set("X-Request-Id", "should-not-capture")
			w.Header().Set("Retry-After", "99")
			w.WriteHeader(http.StatusProxyAuthRequired)
			if fl, ok := w.(http.Flusher); ok {
				fl.Flush()
			}
			// Large payload so a reader would notice; also verify body not captured.
			_, err := w.Write([]byte(strings.Repeat("TOP-SECRET-PROXY-BODY ", 4096)))
			if err == nil {
				bodyServed.Store(true)
			}
		}))
		defer srv407.Close()

		srv2, err := solarisagent.CreateAgentServer(ctx, solarisagent.AgentServerOptions{
			DataDir:           filepath.Join(t.TempDir(), "data-407"),
			Providers:         []map[string]any{v140Provider(srv407.URL, "chat-completions")},
			Profiles:          []*solarisagent.ProfileDefinition{profile},
			DefaultProfileID:  "assistant",
			ResolveCredential: func(context.Context, string) (string, error) { return "sk", nil },
			Protocol:          solarisagent.NewDefaultProtocol(),
		})
		if err != nil {
			t.Fatalf("CreateAgentServer 407: %v", err)
		}
		defer func() { _ = srv2.Close(context.Background()) }()
		sess2, _ := srv2.CreateSession(ctx, solarisagent.CreateSessionOptions{SessionID: "s-407"})
		fg2, _ := sess2.Conversations().Foreground()
		_, err407 := fg2.Sideband(ctx, solarisagent.SidebandOptions{Prompt: "hello"})
		me407, ok := solarisagent.AsModelError(err407)
		if !ok || me407.Code != "invalid-request" || me407.Details != nil {
			t.Fatalf("HTTP 407 ModelError mismatch: %+v", me407)
		}
		if me407.Raw == nil || me407.Raw.HTTPStatus == nil || *me407.Raw.HTTPStatus != 407 ||
			me407.Raw.Body != "" || me407.Raw.ContentType != "" || me407.Raw.RequestID != "" ||
			me407.Raw.RetryAfter != "" || me407.Raw.JSON != nil || me407.Raw.Cause != "" || me407.Raw.Truncated {
			t.Fatalf("HTTP 407 Raw must contain ONLY HTTPStatus=407, got %+v", me407.Raw)
		}
	})
}

// ============================================================================
// 3. Layer 2 Startup Validation (Zero Side Effects) & implementationHash v7
// ============================================================================

func TestV140_Layer2_StartupValidationAndImplementationHashInvariance(t *testing.T) {
	ctx := t.Context()
	profile := v140Profile(t, nil)

	loader, err := solarisagent.CreateSkillLoader(solarisagent.SkillLoaderOptions{
		StaticSkills: []solarisagent.SkillDefinition{
			{ID: "err-policy-skill", Description: "desc", Body: "body"},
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

	noopFn := func(solarisagent.ModelErrorContext) (solarisagent.ModelErrorDecision, error) {
		return solarisagent.DefaultErrorDecision(), nil
	}
	invalidPolicies := []struct {
		name   string
		policy solarisagent.ModelErrorPolicy
	}{
		{"UnknownMode", solarisagent.ModelErrorPolicy{Mode: "bogus"}},
		{"DefaultWithCustomFn", solarisagent.ModelErrorPolicy{Mode: solarisagent.ModelErrorPolicyModeDefault, CustomFn: noopFn}},
		{"CustomWithNilFn", solarisagent.ModelErrorPolicy{Mode: solarisagent.ModelErrorPolicyModeCustom, CustomFn: nil}},
	}
	for _, tc := range invalidPolicies {
		t.Run("Invalid_"+tc.name, func(t *testing.T) {
			dataDir := filepath.Join(t.TempDir(), "should-not-exist-"+tc.name)
			pol := tc.policy
			_, err := solarisagent.CreateAgentServer(ctx, solarisagent.AgentServerOptions{
				DataDir:          dataDir,
				Providers:        []map[string]any{v140Provider("", "")},
				Profiles:         []*solarisagent.ProfileDefinition{profile},
				DefaultProfileID: "assistant",
				MCPSources:       []*solarisagent.MCPToolSource{mcpSrc},
				SkillLoader:      loader,
				ModelErrorPolicy: &pol,
			})
			se, ok := solarisagent.AsServiceError(err)
			if !ok || se.Status != 400 || se.Code != "invalid-server-config" || se.Details["field"] != "modelErrorPolicy" {
				t.Fatalf("got err=%v, want 400 invalid-server-config {field: modelErrorPolicy}", err)
			}
			if _, statErr := os.Stat(dataDir); !os.IsNotExist(statErr) {
				t.Fatalf("DataDir %s MUST NOT be created on invalid ModelErrorPolicy", dataDir)
			}
			if mcpConn.calls.Load() != 0 {
				t.Fatalf("MCP connector called %d times, want 0", mcpConn.calls.Load())
			}
		})
	}

	// Verify SkillLoader remained unbound & usable, AND verify implementationHash v7 invariance across restart!
	sharedDir := filepath.Join(t.TempDir(), "impl-hash-v7")
	srv1, err := solarisagent.CreateAgentServer(ctx, solarisagent.AgentServerOptions{
		DataDir:           sharedDir,
		Providers:         []map[string]any{v140Provider("", "")},
		Profiles:          []*solarisagent.ProfileDefinition{profile},
		DefaultProfileID:  "assistant",
		SkillLoader:       loader,
		ResolveCredential: func(context.Context, string) (string, error) { return "sk", nil },
		Protocol:          &v140FuncProto{fn: func(context.Context, solarisagent.ModelRequest) (solarisagent.ModelStream, error) { return v140TextStream("ok-1", 10, 5), nil }},
	})
	if err != nil {
		t.Fatalf("CreateAgentServer valid (with previously untouched SkillLoader): %v", err)
	}
	sess1, err := srv1.CreateSession(ctx, solarisagent.CreateSessionOptions{SessionID: "s-hash"})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	v1, err := sess1.View()
	if err != nil {
		t.Fatalf("View 1: %v", err)
	}
	hash1, _ := v1.Implementation["boundHash"].(string)
	if !v1.Compatible || hash1 == "" {
		t.Fatalf("unexpected initial implementation view: %+v", v1.Implementation)
	}
	if err := srv1.Close(ctx); err != nil {
		t.Fatalf("srv1.Close: %v", err)
	}

	// Reopen same DataDir with Custom ModelErrorPolicy (implicit empty Mode + non-nil CustomFn also normalized).
	customPol := solarisagent.ModelErrorPolicy{CustomFn: noopFn}
	srv2, err := solarisagent.CreateAgentServer(ctx, solarisagent.AgentServerOptions{
		DataDir:           sharedDir,
		Providers:         []map[string]any{v140Provider("", "")},
		Profiles:          []*solarisagent.ProfileDefinition{profile},
		DefaultProfileID:  "assistant",
		Skills:            []solarisagent.SkillDefinition{{ID: "err-policy-skill", Description: "desc", Body: "body"}},
		ResolveCredential: func(context.Context, string) (string, error) { return "sk", nil },
		Protocol:          &v140FuncProto{fn: func(context.Context, solarisagent.ModelRequest) (solarisagent.ModelStream, error) { return v140TextStream("ok-2", 10, 5), nil }},
		ModelErrorPolicy:  &customPol,
	})
	if err != nil {
		t.Fatalf("CreateAgentServer reopen with CustomModelErrorPolicy: %v", err)
	}
	defer func() { _ = srv2.Close(context.Background()) }()

	sess2, err := srv2.OpenSession(ctx, "s-hash", solarisagent.OpenSessionOptions{})
	if err != nil {
		t.Fatalf("OpenSession across policy switch: %v", err)
	}
	v2, err := sess2.View()
	if err != nil {
		t.Fatalf("View 2: %v", err)
	}
	hash2, _ := v2.Implementation["availableHash"].(string)
	if !v2.Compatible || hash2 != hash1 {
		t.Fatalf("implementationHash v7 drifted on ModelErrorPolicy change: hash1=%q hash2=%q compat=%v", hash1, hash2, v2.Compatible)
	}
	fg2, _ := sess2.Conversations().Foreground()
	if _, err := fg2.Submit(ctx, "after-reopen"); err != nil {
		t.Fatalf("Submit after reopen: %v", err)
	}
	if err := fg2.WhenIdle(ctx); err != nil {
		t.Fatalf("WhenIdle after reopen: %v", err)
	}
	resp, _ := fg2.Response()
	if resp["output"] != "ok-2" {
		t.Fatalf("Response after reopen = %v, want ok-2", resp)
	}
}

// ============================================================================
// 4. Layer 2 Unstripped Custom Protocol Details + Raw + Message vs PublicDiagnostics
// ============================================================================

func TestV140_Layer2_UnstrippedCustomProtocolDetailsAndBoundedPersistence(t *testing.T) {
	ctx := t.Context()
	dataDir := filepath.Join(t.TempDir(), "data-unstripped")

	rawStatus := 529
	customErr := solarisagent.NewModelError("model-error", false, "raw custom vendor failure message", map[string]any{
		"upstream":    map[string]any{"type": "gateway_reset", "code": "GW_529", "message": "gateway dropped"},
		"vendor_hint": "retry-on-shard-7",
		"nested":      map[string]any{"shard": 7},
	}).WithRaw(&solarisagent.UpstreamRawError{
		HTTPStatus:  &rawStatus,
		ContentType: "application/json",
		RequestID:   "gw-trace-77",
		Body:        `{"vendor_hint":"retry-on-shard-7"}`,
		JSON:        map[string]any{"vendor_hint": "retry-on-shard-7"},
	})

	var calls atomic.Int32
	proto := &v140FuncProto{
		fn: func(context.Context, solarisagent.ModelRequest) (solarisagent.ModelStream, error) {
			if calls.Add(1) == 1 {
				return v140FailStream(customErr, "", 12, 0), nil
			}
			return v140TextStream("recovered-after-custom-hint", 12, 6), nil
		},
	}

	var sawUnstripped atomic.Bool
	pol := solarisagent.CustomModelErrorPolicy(func(mctx solarisagent.ModelErrorContext) (solarisagent.ModelErrorDecision, error) {
		nested, _ := mctx.Error.Details["nested"].(map[string]any)
		st, hasSt := mctx.Error.HTTPStatus()
		if mctx.Error.Message == "raw custom vendor failure message" &&
			mctx.Error.Details["vendor_hint"] == "retry-on-shard-7" &&
			nested["shard"] == 7 &&
			mctx.Error.UpstreamType() == "gateway_reset" &&
			mctx.Error.UpstreamCode() == "GW_529" &&
			mctx.Error.Raw != nil &&
			mctx.Error.Raw.RequestID == "gw-trace-77" &&
			hasSt && st == 529 {
			sawUnstripped.Store(true)
		}
		// Mutate snapshot to prove isolation (must NEVER affect SDK persisted records!).
		mctx.Error.Details["vendor_hint"] = "MUTATED"
		mctx.Error.Raw.Body = "MUTATED"
		return solarisagent.RetryErrorDecision().WithDelay(5 * time.Millisecond), nil
	})

	profile := v140Profile(t, func(o *solarisagent.ProfileOptions) {
		o.Limits.ModelRetry = &solarisagent.ModelRetryOptions{MaxAttempts: u32p(2), InitialDelayMS: u64p(10), MaxDelayMS: u64p(50)}
	})
	srv, err := solarisagent.CreateAgentServer(ctx, solarisagent.AgentServerOptions{
		DataDir:           dataDir,
		Providers:         []map[string]any{v140Provider("", "")},
		Profiles:          []*solarisagent.ProfileDefinition{profile},
		DefaultProfileID:  "assistant",
		ResolveCredential: func(context.Context, string) (string, error) { return "sk", nil },
		Protocol:          proto,
		ModelErrorPolicy:  &pol,
	})
	if err != nil {
		t.Fatalf("CreateAgentServer: %v", err)
	}
	defer func() { _ = srv.Close(context.Background()) }()

	sess, _ := srv.CreateSession(ctx, solarisagent.CreateSessionOptions{SessionID: "s-unstripped"})
	getWatch, stopWatch := v140StartWatchCollector(t, ctx, sess)
	defer stopWatch()

	fg, _ := sess.Conversations().Foreground()
	_, _ = fg.Submit(ctx, "hello")
	_ = fg.WhenIdle(ctx)

	if !sawUnstripped.Load() {
		t.Fatal("ModelErrorPolicyFn did not receive full unstripped Details + Raw + Message")
	}
	// Verify honest attempt_retry emits real code ("model-error", NOT forged "transport") and strips vendor_hint via PublicDiagnostics.
	deadline := time.Now().Add(2 * time.Second)
	var retries []solarisagent.WatchEvent
	for time.Now().Before(deadline) {
		retries = filterWatchByType(getWatch(), solarisagent.WatchEventTypeAttemptRetry)
		if len(retries) >= 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if len(retries) != 1 {
		t.Fatalf("attempt_retry len = %d, want 1", len(retries))
	}
	if retries[0]["code"] != "model-error" || retries[0]["delayMs"] != uint64(5) {
		t.Fatalf("attempt_retry = %+v, want honest code=model-error delayMs=5", retries[0])
	}
	rDet, _ := retries[0]["details"].(map[string]any)
	if _, leaked := rDet["vendor_hint"]; leaked {
		t.Fatalf("attempt_retry leaked non-whitelisted vendor_hint: %#v", rDet)
	}
	if up, _ := rDet["upstream"].(map[string]any); up["type"] != "gateway_reset" {
		t.Fatalf("attempt_retry missing bounded upstream diagnostics: %#v", rDet)
	}

	// Verify persisted attempt:1 also strips vendor_hint & never stores Raw.
	recs := readJournalRecords(t, dataDir, "s-unstripped")
	foundFailed := false
	for k, v := range recs {
		if strings.HasPrefix(k, "attempt:") && v["status"] == "failed" {
			foundFailed = true
			eMap, _ := v["error"].(map[string]any)
			det, _ := eMap["details"].(map[string]any)
			if _, leaked := det["vendor_hint"]; leaked {
				t.Fatalf("persisted attempt leaked vendor_hint: %#v", det)
			}
			if _, hasRaw := eMap["raw"]; hasRaw {
				t.Fatalf("persisted attempt MUST NOT embed Raw: %#v", eMap)
			}
		}
	}
	if !foundFailed {
		t.Fatal("failed attempt:1 record not found in journal")
	}
}

// ============================================================================
// 5. Layer 2 All 5 Sampling Purposes (turn, sideband, probe, compaction, recall)
// ============================================================================

func TestV140_Layer2_AllFiveSamplingPurposes(t *testing.T) {
	ctx := t.Context()

	var (
		mu       sync.Mutex
		seenByP  = make(map[solarisagent.ModelErrorPurpose]solarisagent.ModelErrorContext)
		failOnce = map[string]bool{
			"turn":       true,
			"sideband":   true,
			"probe":      true,
			"compaction": true,
			"recall":     true,
		}
		recallToolTriggered atomic.Bool
	)

	proto := &v140FuncProto{
		fn: func(_ context.Context, req solarisagent.ModelRequest) (solarisagent.ModelStream, error) {
			// Detect which sampling purpose this request belongs to via trailing user prompt.
			lastContent := ""
			if len(req.Messages) > 0 {
				if s, ok := req.Messages[len(req.Messages)-1]["content"].(string); ok {
					lastContent = s
				}
			}
			kind := "turn"
			switch {
			case strings.Contains(lastContent, "SIDEBAND-MARKER"):
				kind = "sideband"
			case strings.Contains(lastContent, "PROBE-MARKER"):
				kind = "probe"
			case strings.Contains(lastContent, "Recall synthesis request over archived messages"):
				kind = "recall"
			case strings.Contains(lastContent, "COMPACT-FOCUS-MARKER") || strings.Contains(lastContent, "CompactionPlanSchema"):
				kind = "compaction"
			}

			mu.Lock()
			shouldFail := failOnce[kind]
			if shouldFail {
				failOnce[kind] = false
			}
			mu.Unlock()
			if shouldFail {
				return v140FailStream(
					solarisagent.NewModelError("model-error", false, "transient-"+kind, map[string]any{
						"upstream": map[string]any{"type": "custom_retry_" + kind},
					}),
					"",
					5,
					0,
				), nil
			}
			if kind == "compaction" {
				return v140TextStream(v140CompactionPlanJSON(lastContent), 10, 8), nil
			}

			// For the recall trigger turn, emit a single recall_context tool call first!
			if kind == "turn" && strings.Contains(lastContent, "TRIGGER-RECALL-TURN") && !recallToolTriggered.Swap(true) {
				in, out := uint64(15), uint64(10)
				return &wdScriptedStream{
					errAt: -1,
					events: []solarisagent.ModelEvent{
						{
							Kind: solarisagent.EventToolCall,
							ToolCall: &solarisagent.ModelToolCall{
								ID:        "tc-recall-1",
								Name:      "recall_context",
								Arguments: `{"startUnitId":"u_1","endUnitId":"u_1","question":"summarize archived entry"}`,
							},
						},
						{
							Kind:        solarisagent.EventDone,
							StopReason:  "tools",
							Usage:       &solarisagent.Usage{Input: &in, Output: &out},
							FinalFields: []string{"input", "output"},
						},
					},
				}, nil
			}

			return v140TextStream("ok-"+kind, 10, 5), nil
		},
	}

	pol := solarisagent.CustomModelErrorPolicy(func(mctx solarisagent.ModelErrorContext) (solarisagent.ModelErrorDecision, error) {
		mu.Lock()
		seenByP[mctx.Purpose] = mctx
		mu.Unlock()
		return solarisagent.RetryErrorDecision().WithDelayMS(1), nil
	})

	profile := v140Profile(t, func(o *solarisagent.ProfileOptions) {
		o.Limits.ModelRetry = &solarisagent.ModelRetryOptions{MaxAttempts: u32p(2), InitialDelayMS: u64p(5), MaxDelayMS: u64p(20)}
		o.Context = &solarisagent.ContextOptions{
			RecallSynthesis: boolp(true),
			Compaction:      &solarisagent.CompactionOptions{},
		}
	})

	srv, err := solarisagent.CreateAgentServer(ctx, solarisagent.AgentServerOptions{
		DataDir:           filepath.Join(t.TempDir(), "data-5purposes"),
		Providers:         []map[string]any{v140Provider("", "chat-completions")},
		Profiles:          []*solarisagent.ProfileDefinition{profile},
		DefaultProfileID:  "assistant",
		ResolveCredential: func(context.Context, string) (string, error) { return "sk", nil },
		Protocol:          proto,
		ModelErrorPolicy:  &pol,
	})
	if err != nil {
		t.Fatalf("CreateAgentServer: %v", err)
	}
	defer func() { _ = srv.Close(context.Background()) }()

	sess, _ := srv.CreateSession(ctx, solarisagent.CreateSessionOptions{SessionID: "s-5p"})
	fg, _ := sess.Conversations().Foreground()

	// 1. turn (with >12k chars payload so later recall_context triggers recall synthesis!)
	bigMsg := "archived-data-" + strings.Repeat("0123456789abcdef ", 850) // >14,000 chars (> 12,000 InlineRecallMaxChars)
	if _, err := fg.Submit(ctx, bigMsg); err != nil {
		t.Fatalf("Submit 1: %v", err)
	}
	if err := fg.WhenIdle(ctx); err != nil {
		t.Fatalf("WhenIdle 1: %v", err)
	}

	// 2. sideband
	if _, err := fg.Sideband(ctx, solarisagent.SidebandOptions{Prompt: "SIDEBAND-MARKER"}); err != nil {
		t.Fatalf("Sideband: %v", err)
	}

	// 3. probe
	if _, err := fg.Probe(ctx, solarisagent.ProbeOptions{Prompt: "PROBE-MARKER"}); err != nil {
		t.Fatalf("Probe: %v", err)
	}

	// 4. compaction (compacts u_1 so recall_context tool becomes active!)
	compRes, err := fg.Compact(ctx, solarisagent.CompactOptions{Focus: "COMPACT-FOCUS-MARKER", HasFocus: true})
	if err != nil || !compRes.Compacted {
		t.Fatalf("Compact: res=%+v err=%v", compRes, err)
	}

	// 5. recall (triggered via recall_context tool call in turn 2)
	if _, err := fg.Submit(ctx, "TRIGGER-RECALL-TURN"); err != nil {
		t.Fatalf("Submit recall turn: %v", err)
	}
	if err := fg.WhenIdle(ctx); err != nil {
		t.Fatalf("WhenIdle recall turn: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	for _, p := range []solarisagent.ModelErrorPurpose{
		solarisagent.ModelErrorPurposeTurn,
		solarisagent.ModelErrorPurposeSideband,
		solarisagent.ModelErrorPurposeProbe,
		solarisagent.ModelErrorPurposeCompaction,
		solarisagent.ModelErrorPurposeRecall,
	} {
		mc, ok := seenByP[p]
		if !ok {
			t.Fatalf("purpose %q was never delivered to ModelErrorPolicyFn (seen=%v)", p, seenByP)
		}
		if mc.SessionID != "s-5p" || mc.ConversationID != "main" || mc.ProfileID != "assistant" ||
			mc.ProviderID != "mock" || mc.Protocol != solarisagent.ModelProtocolChatCompletions {
			t.Fatalf("purpose %q metadata mismatch: %+v", p, mc)
		}
		if p == solarisagent.ModelErrorPurposeTurn {
			if mc.TurnID == "" {
				t.Fatalf("turn purpose MUST have non-empty TurnID")
			}
		} else {
			if mc.TurnID != "" || mc.HadDelta || mc.CompactionAvailable {
				t.Fatalf("non-turn purpose %q must have empty TurnID and false HadDelta/CompactionAvailable: %+v", p, mc)
			}
		}
	}
}

// ============================================================================
// 6. Layer 2 All 4 Decisions: Default exact delay reuse, Retry clamping,
//    CompactAndRetry (custom phrase + degradation), Fail suppression
// ============================================================================

func TestV140_Layer2_AllFourDecisions(t *testing.T) {
	ctx := t.Context()

	t.Run("DefaultDecisionReusesExactPrecomputedDelayMS", func(t *testing.T) {
		var calls atomic.Int32
		var observedDefaultDelay atomic.Uint64
		proto := &v140FuncProto{
			fn: func(context.Context, solarisagent.ModelRequest) (solarisagent.ModelStream, error) {
				if calls.Add(1) == 1 {
					return v140FailStream(solarisagent.NewModelError("transport", true, "flap", nil), "", 0, 0), nil
				}
				return v140TextStream("ok", 5, 5), nil
			},
		}
		pol := solarisagent.CustomModelErrorPolicy(func(mctx solarisagent.ModelErrorContext) (solarisagent.ModelErrorDecision, error) {
			if mctx.DefaultDecision.Action != solarisagent.ModelErrorActionRetry {
				t.Errorf("DefaultDecision.Action = %q, want retry", mctx.DefaultDecision.Action)
			}
			observedDefaultDelay.Store(mctx.DefaultDecision.DelayMS)
			return solarisagent.DefaultErrorDecision(), nil
		})
		profile := v140Profile(t, func(o *solarisagent.ProfileOptions) {
			o.Limits.ModelRetry = &solarisagent.ModelRetryOptions{MaxAttempts: u32p(2), InitialDelayMS: u64p(30), MaxDelayMS: u64p(60)}
		})
		srv, _ := solarisagent.CreateAgentServer(ctx, solarisagent.AgentServerOptions{
			DataDir:           filepath.Join(t.TempDir(), "data"),
			Providers:         []map[string]any{v140Provider("", "")},
			Profiles:          []*solarisagent.ProfileDefinition{profile},
			DefaultProfileID:  "assistant",
			ResolveCredential: func(context.Context, string) (string, error) { return "sk", nil },
			Protocol:          proto,
			ModelErrorPolicy:  &pol,
		})
		defer func() { _ = srv.Close(context.Background()) }()
		sess, _ := srv.CreateSession(ctx, solarisagent.CreateSessionOptions{SessionID: "s-def-reuse"})
		getWatch, stopWatch := v140StartWatchCollector(t, ctx, sess)
		defer stopWatch()
		fg, _ := sess.Conversations().Foreground()
		_, _ = fg.Submit(ctx, "hi")
		_ = fg.WhenIdle(ctx)

		deadline := time.Now().Add(2 * time.Second)
		var retries []solarisagent.WatchEvent
		for time.Now().Before(deadline) {
			retries = filterWatchByType(getWatch(), solarisagent.WatchEventTypeAttemptRetry)
			if len(retries) >= 1 {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		if len(retries) != 1 {
			t.Fatalf("attempt_retry count = %d, want 1", len(retries))
		}
		if retries[0]["delayMs"] != observedDefaultDelay.Load() {
			t.Fatalf("attempt_retry delayMs = %v, want exact DefaultDecision.DelayMS = %d (no jitter re-roll!)", retries[0]["delayMs"], observedDefaultDelay.Load())
		}
	})

	t.Run("RetryDelayClampedToMaxDelayMS", func(t *testing.T) {
		var calls atomic.Int32
		proto := &v140FuncProto{
			fn: func(context.Context, solarisagent.ModelRequest) (solarisagent.ModelStream, error) {
				if calls.Add(1) == 1 {
					return v140FailStream(solarisagent.NewModelError("model-error", false, "custom", nil), "", 0, 0), nil
				}
				return v140TextStream("ok", 5, 5), nil
			},
		}
		pol := solarisagent.CustomModelErrorPolicy(func(solarisagent.ModelErrorContext) (solarisagent.ModelErrorDecision, error) {
			return solarisagent.RetryErrorDecision().WithDelay(10 * time.Hour), nil
		})
		profile := v140Profile(t, func(o *solarisagent.ProfileOptions) {
			o.Limits.ModelRetry = &solarisagent.ModelRetryOptions{MaxAttempts: u32p(2), InitialDelayMS: u64p(5), MaxDelayMS: u64p(15)}
		})
		srv, _ := solarisagent.CreateAgentServer(ctx, solarisagent.AgentServerOptions{
			DataDir:           filepath.Join(t.TempDir(), "data"),
			Providers:         []map[string]any{v140Provider("", "")},
			Profiles:          []*solarisagent.ProfileDefinition{profile},
			DefaultProfileID:  "assistant",
			ResolveCredential: func(context.Context, string) (string, error) { return "sk", nil },
			Protocol:          proto,
			ModelErrorPolicy:  &pol,
		})
		defer func() { _ = srv.Close(context.Background()) }()
		sess, _ := srv.CreateSession(ctx, solarisagent.CreateSessionOptions{SessionID: "s-clamp"})
		getWatch, stopWatch := v140StartWatchCollector(t, ctx, sess)
		defer stopWatch()
		fg, _ := sess.Conversations().Foreground()
		_, _ = fg.Submit(ctx, "hi")
		_ = fg.WhenIdle(ctx)

		deadline := time.Now().Add(2 * time.Second)
		var retries []solarisagent.WatchEvent
		for time.Now().Before(deadline) {
			retries = filterWatchByType(getWatch(), solarisagent.WatchEventTypeAttemptRetry)
			if len(retries) >= 1 {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		if len(retries) != 1 || retries[0]["delayMs"] != uint64(15) {
			t.Fatalf("expected clamped delayMs=15, got %+v", retries)
		}
	})

	t.Run("CompactAndRetryCustomOverflowPhraseAndSingleShotDegradation", func(t *testing.T) {
		var turnCalls atomic.Int32
		var sawCompactThenNoCompact [2]bool
		proto := &v140FuncProto{
			fn: func(_ context.Context, req solarisagent.ModelRequest) (solarisagent.ModelStream, error) {
				// Compaction sideband call succeeds.
				last := ""
				if len(req.Messages) > 0 {
					last, _ = req.Messages[len(req.Messages)-1]["content"].(string)
				}
				if strings.Contains(last, "CompactionPlanSchema") {
					return v140TextStream(v140CompactionPlanJSON(last), 10, 8), nil
				}
				n := turnCalls.Add(1)
				if n == 1 {
					return v140TextStream("seed-reply-1", 10, 5), nil
				}
				// Turn 2: call 2 fails with non-builtin custom overflow phrase -> compact_and_retry -> call 3 succeeds!
				if n == 2 {
					return v140FailStream(solarisagent.NewModelError("model-error", false, "gateway_input_too_big", nil), "", 0, 0), nil
				}
				if n == 3 {
					return v140TextStream("recovered-after-custom-compact", 10, 5), nil
				}
				// Turn 3: call 4 AND call 5 both fail with custom phrase -> single-shot compact runs once, 2nd degrades to fail!
				return v140FailStream(solarisagent.NewModelError("model-error", false, "gateway_input_too_big", nil), "", 0, 0), nil
			},
		}
		var polCalls atomic.Int32
		pol := solarisagent.CustomModelErrorPolicy(func(mctx solarisagent.ModelErrorContext) (solarisagent.ModelErrorDecision, error) {
			c := polCalls.Add(1)
			if c == 2 {
				sawCompactThenNoCompact[0] = mctx.CompactionAvailable && !mctx.OverflowCompacted
			}
			if c == 3 {
				sawCompactThenNoCompact[1] = !mctx.CompactionAvailable && mctx.OverflowCompacted
			}
			return solarisagent.CompactAndRetryErrorDecision(), nil
		})
		profile := v140Profile(t, func(o *solarisagent.ProfileOptions) {
			o.Limits.ModelRetry = &solarisagent.ModelRetryOptions{MaxAttempts: u32p(2), InitialDelayMS: u64p(5), MaxDelayMS: u64p(10)}
			o.Context = &solarisagent.ContextOptions{Compaction: &solarisagent.CompactionOptions{}}
		})
		srv, _ := solarisagent.CreateAgentServer(ctx, solarisagent.AgentServerOptions{
			DataDir:           filepath.Join(t.TempDir(), "data-compact"),
			Providers:         []map[string]any{v140Provider("", "")},
			Profiles:          []*solarisagent.ProfileDefinition{profile},
			DefaultProfileID:  "assistant",
			ResolveCredential: func(context.Context, string) (string, error) { return "sk", nil },
			Protocol:          proto,
			ModelErrorPolicy:  &pol,
		})
		defer func() { _ = srv.Close(context.Background()) }()
		sess, _ := srv.CreateSession(ctx, solarisagent.CreateSessionOptions{SessionID: "s-cr"})
		fg, _ := sess.Conversations().Foreground()

		// Seed 1 unit of history so BlockingCompact has something to compact.
		_, _ = fg.Submit(ctx, "seed message")
		_ = fg.WhenIdle(ctx)

		// Turn 2: custom phrase triggers BlockingCompact -> rebuilds fresh request -> succeeds!
		_, _ = fg.Submit(ctx, "turn 2")
		_ = fg.WhenIdle(ctx)
		resp, _ := fg.Response()
		if resp["output"] != "recovered-after-custom-compact" {
			t.Fatalf("Turn 2 Response = %v, want recovered-after-custom-compact", resp)
		}

		// Turn 3: persistent custom phrase -> 1st failure compacts & retries, 2nd degrades to fail!
		_, _ = fg.Submit(ctx, "turn 3")
		_ = fg.WhenIdle(ctx)
		turns, _ := fg.Turns()
		lastTurn := turns[len(turns)-1]
		if errObj, _ := lastTurn["error"].(map[string]any); errObj["code"] != "model-error" {
			t.Fatalf("Turn 3 expected degraded fail with model-error, got %#v", lastTurn)
		}
		if !sawCompactThenNoCompact[0] || !sawCompactThenNoCompact[1] {
			t.Fatalf("expected CompactionAvailable transition true->false on Turn 3, got %v", sawCompactThenNoCompact)
		}

		// Sideband returning CompactAndRetry degrades cleanly to fail!
		_, sbErr := fg.Sideband(ctx, solarisagent.SidebandOptions{Prompt: "sideband-compact-degrade"})
		if !solarisagent.IsErrorCode(sbErr, "model-error") {
			t.Fatalf("sideband CompactAndRetry expected degraded model-error, got %v", sbErr)
		}
	})

	t.Run("FailSuppressesDefaultRetryable429Quota", func(t *testing.T) {
		var calls atomic.Int32
		proto := &v140FuncProto{
			fn: func(context.Context, solarisagent.ModelRequest) (solarisagent.ModelStream, error) {
				calls.Add(1)
				return v140FailStream(
					solarisagent.NewModelError("rate-limit", true, "quota exceeded", map[string]any{
						"status":   429,
						"upstream": map[string]any{"code": "insufficient_quota"},
					}),
					"", 0, 0,
				), nil
			},
		}
		pol := solarisagent.CustomModelErrorPolicy(func(mctx solarisagent.ModelErrorContext) (solarisagent.ModelErrorDecision, error) {
			if mctx.Error.UpstreamCode() == "insufficient_quota" {
				return solarisagent.FailErrorDecision(), nil
			}
			return solarisagent.DefaultErrorDecision(), nil
		})
		profile := v140Profile(t, func(o *solarisagent.ProfileOptions) {
			o.Limits.ModelRetry = &solarisagent.ModelRetryOptions{MaxAttempts: u32p(4), InitialDelayMS: u64p(5), MaxDelayMS: u64p(20)}
		})
		srv, _ := solarisagent.CreateAgentServer(ctx, solarisagent.AgentServerOptions{
			DataDir:           filepath.Join(t.TempDir(), "data-fail"),
			Providers:         []map[string]any{v140Provider("", "")},
			Profiles:          []*solarisagent.ProfileDefinition{profile},
			DefaultProfileID:  "assistant",
			ResolveCredential: func(context.Context, string) (string, error) { return "sk", nil },
			Protocol:          proto,
			ModelErrorPolicy:  &pol,
		})
		defer func() { _ = srv.Close(context.Background()) }()
		sess, _ := srv.CreateSession(ctx, solarisagent.CreateSessionOptions{SessionID: "s-fail429"})
		fg, _ := sess.Conversations().Foreground()
		_, _ = fg.Submit(ctx, "hi")
		_ = fg.WhenIdle(ctx)
		if calls.Load() != 1 {
			t.Fatalf("calls = %d, want 1 (429 suppressed)", calls.Load())
		}
		turns, _ := fg.Turns()
		if errObj, _ := turns[0]["error"].(map[string]any); errObj["code"] != "rate-limit" {
			t.Fatalf("turn error = %#v, want rate-limit", errObj)
		}
	})
}

// ============================================================================
// 7. Layer 2 Hard Ceilings & Preemption (Non-Bypassable Safety Invariants)
// ============================================================================

func TestV140_Layer2_HardCeilingsAndPreemption(t *testing.T) {
	ctx := t.Context()

	alwaysRetry := solarisagent.CustomModelErrorPolicy(func(solarisagent.ModelErrorContext) (solarisagent.ModelErrorDecision, error) {
		return solarisagent.RetryErrorDecision().WithDelayMS(5), nil
	})

	t.Run("MaxAttemptsCeilingCannotBeBypassed", func(t *testing.T) {
		var calls atomic.Int32
		proto := &v140FuncProto{
			fn: func(context.Context, solarisagent.ModelRequest) (solarisagent.ModelStream, error) {
				calls.Add(1)
				return v140FailStream(solarisagent.NewModelError("transport", true, "err", nil), "", 0, 0), nil
			},
		}
		profile := v140Profile(t, func(o *solarisagent.ProfileOptions) {
			o.Limits.ModelRetry = &solarisagent.ModelRetryOptions{MaxAttempts: u32p(1)}
		})
		srv, _ := solarisagent.CreateAgentServer(ctx, solarisagent.AgentServerOptions{
			DataDir:           filepath.Join(t.TempDir(), "data"),
			Providers:         []map[string]any{v140Provider("", "")},
			Profiles:          []*solarisagent.ProfileDefinition{profile},
			DefaultProfileID:  "assistant",
			ResolveCredential: func(context.Context, string) (string, error) { return "sk", nil },
			Protocol:          proto,
			ModelErrorPolicy:  &alwaysRetry,
		})
		defer func() { _ = srv.Close(context.Background()) }()
		sess, _ := srv.CreateSession(ctx, solarisagent.CreateSessionOptions{SessionID: "s-maxatt"})
		fg, _ := sess.Conversations().Foreground()
		_, _ = fg.Submit(ctx, "hi")
		_ = fg.WhenIdle(ctx)
		if calls.Load() != 1 {
			t.Fatalf("calls = %d, want 1", calls.Load())
		}
	})

	t.Run("RetryOnMidStreamFalseCannotBeBypassed", func(t *testing.T) {
		var calls atomic.Int32
		proto := &v140FuncProto{
			fn: func(context.Context, solarisagent.ModelRequest) (solarisagent.ModelStream, error) {
				calls.Add(1)
				return v140FailStream(solarisagent.NewModelError("transport", true, "mid-err", nil), "already-streamed", 0, 0), nil
			},
		}
		profile := v140Profile(t, func(o *solarisagent.ProfileOptions) {
			o.Limits.ModelRetry = &solarisagent.ModelRetryOptions{
				MaxAttempts:      u32p(3),
				RetryOnMidStream: boolp(false),
			}
		})
		srv, _ := solarisagent.CreateAgentServer(ctx, solarisagent.AgentServerOptions{
			DataDir:           filepath.Join(t.TempDir(), "data"),
			Providers:         []map[string]any{v140Provider("", "")},
			Profiles:          []*solarisagent.ProfileDefinition{profile},
			DefaultProfileID:  "assistant",
			ResolveCredential: func(context.Context, string) (string, error) { return "sk", nil },
			Protocol:          proto,
			ModelErrorPolicy:  &alwaysRetry,
		})
		defer func() { _ = srv.Close(context.Background()) }()
		sess, _ := srv.CreateSession(ctx, solarisagent.CreateSessionOptions{SessionID: "s-mid"})
		fg, _ := sess.Conversations().Foreground()
		_, _ = fg.Submit(ctx, "hi")
		_ = fg.WhenIdle(ctx)
		if calls.Load() != 1 {
			t.Fatalf("calls = %d, want 1 (mid-stream ceiling enforced)", calls.Load())
		}
	})

	t.Run("MaxTurnModelCallsSurfacesOriginalModelErrorNotTurnModelLimit", func(t *testing.T) {
		var calls atomic.Int32
		proto := &v140FuncProto{
			fn: func(context.Context, solarisagent.ModelRequest) (solarisagent.ModelStream, error) {
				calls.Add(1)
				return v140FailStream(solarisagent.NewModelError("model-error", false, "orig-err", nil), "", 0, 0), nil
			},
		}
		profile := v140Profile(t, func(o *solarisagent.ProfileOptions) {
			o.Limits.MaxTurnModelCalls = u64p(1)
			o.Limits.ModelRetry = &solarisagent.ModelRetryOptions{MaxAttempts: u32p(3)}
		})
		srv, _ := solarisagent.CreateAgentServer(ctx, solarisagent.AgentServerOptions{
			DataDir:           filepath.Join(t.TempDir(), "data"),
			Providers:         []map[string]any{v140Provider("", "")},
			Profiles:          []*solarisagent.ProfileDefinition{profile},
			DefaultProfileID:  "assistant",
			ResolveCredential: func(context.Context, string) (string, error) { return "sk", nil },
			Protocol:          proto,
			ModelErrorPolicy:  &alwaysRetry,
		})
		defer func() { _ = srv.Close(context.Background()) }()
		sess, _ := srv.CreateSession(ctx, solarisagent.CreateSessionOptions{SessionID: "s-mcalls"})
		fg, _ := sess.Conversations().Foreground()
		_, _ = fg.Submit(ctx, "hi")
		_ = fg.WhenIdle(ctx)
		if calls.Load() != 1 {
			t.Fatalf("calls = %d, want 1", calls.Load())
		}
		turns, _ := fg.Turns()
		if errObj, _ := turns[0]["error"].(map[string]any); errObj["code"] != "model-error" {
			t.Fatalf("turn error = %#v, want original model-error (NEVER turn-model-limit)", errObj)
		}
	})

	t.Run("TurnDurationMsShorterCustomDelaySucceedsAndOversizedDegradesToFail", func(t *testing.T) {
		// Subcase A: DefaultDelay (~1000ms) > turnDurationMs (400ms), so DefaultDecision == fail;
		// Custom policy returns WithDelay(5ms) < remaining -> SUCCEEDS!
		var callsA atomic.Int32
		var sawDefaultFail atomic.Bool
		protoA := &v140FuncProto{
			fn: func(context.Context, solarisagent.ModelRequest) (solarisagent.ModelStream, error) {
				if callsA.Add(1) == 1 {
					return v140FailStream(solarisagent.NewModelError("transport", true, "short-flap", nil), "", 0, 0), nil
				}
				return v140TextStream("short-delay-ok", 5, 5), nil
			},
		}
		polA := solarisagent.CustomModelErrorPolicy(func(mctx solarisagent.ModelErrorContext) (solarisagent.ModelErrorDecision, error) {
			if mctx.DefaultDecision.Action == solarisagent.ModelErrorActionFail {
				sawDefaultFail.Store(true)
			}
			return solarisagent.RetryErrorDecision().WithDelay(5 * time.Millisecond), nil
		})
		profileA := v140Profile(t, func(o *solarisagent.ProfileOptions) {
			o.Limits.TurnDurationMS = u64p(400)
			o.Limits.ModelRetry = &solarisagent.ModelRetryOptions{MaxAttempts: u32p(2), InitialDelayMS: u64p(2_000), MaxDelayMS: u64p(2_000)}
		})
		srvA, _ := solarisagent.CreateAgentServer(ctx, solarisagent.AgentServerOptions{
			DataDir:           filepath.Join(t.TempDir(), "data-td-ok"),
			Providers:         []map[string]any{v140Provider("", "")},
			Profiles:          []*solarisagent.ProfileDefinition{profileA},
			DefaultProfileID:  "assistant",
			ResolveCredential: func(context.Context, string) (string, error) { return "sk", nil },
			Protocol:          protoA,
			ModelErrorPolicy:  &polA,
		})
		defer func() { _ = srvA.Close(context.Background()) }()
		sessA, _ := srvA.CreateSession(ctx, solarisagent.CreateSessionOptions{SessionID: "s-td-a"})
		fgA, _ := sessA.Conversations().Foreground()
		_, _ = fgA.Submit(ctx, "hi")
		_ = fgA.WhenIdle(ctx)
		if !sawDefaultFail.Load() || callsA.Load() != 2 {
			t.Fatalf("subcase A: sawDefaultFail=%v calls=%d, want true & 2", sawDefaultFail.Load(), callsA.Load())
		}
		respA, _ := fgA.Response()
		if respA["output"] != "short-delay-ok" {
			t.Fatalf("subcase A output = %v, want short-delay-ok", respA)
		}

		// Subcase B: Custom delay (1500ms) >= remaining (300ms) -> degrades to fail surfacing original ModelError!
		var callsB atomic.Int32
		protoB := &v140FuncProto{
			fn: func(context.Context, solarisagent.ModelRequest) (solarisagent.ModelStream, error) {
				callsB.Add(1)
				return v140FailStream(solarisagent.NewModelError("transport", true, "too-long", nil), "", 0, 0), nil
			},
		}
		polB := solarisagent.CustomModelErrorPolicy(func(solarisagent.ModelErrorContext) (solarisagent.ModelErrorDecision, error) {
			return solarisagent.RetryErrorDecision().WithDelay(1500 * time.Millisecond), nil
		})
		profileB := v140Profile(t, func(o *solarisagent.ProfileOptions) {
			o.Limits.TurnDurationMS = u64p(300)
			o.Limits.ModelRetry = &solarisagent.ModelRetryOptions{MaxAttempts: u32p(2), InitialDelayMS: u64p(50), MaxDelayMS: u64p(2_000)}
		})
		srvB, _ := solarisagent.CreateAgentServer(ctx, solarisagent.AgentServerOptions{
			DataDir:           filepath.Join(t.TempDir(), "data-td-fail"),
			Providers:         []map[string]any{v140Provider("", "")},
			Profiles:          []*solarisagent.ProfileDefinition{profileB},
			DefaultProfileID:  "assistant",
			ResolveCredential: func(context.Context, string) (string, error) { return "sk", nil },
			Protocol:          protoB,
			ModelErrorPolicy:  &polB,
		})
		defer func() { _ = srvB.Close(context.Background()) }()
		sessB, _ := srvB.CreateSession(ctx, solarisagent.CreateSessionOptions{SessionID: "s-td-b"})
		fgB, _ := sessB.Conversations().Foreground()
		_, _ = fgB.Submit(ctx, "hi")
		_ = fgB.WhenIdle(ctx)
		if callsB.Load() != 1 {
			t.Fatalf("subcase B calls = %d, want 1", callsB.Load())
		}
		turnsB, _ := fgB.Turns()
		if errObj, _ := turnsB[0]["error"].(map[string]any); errObj["code"] != "transport" {
			t.Fatalf("subcase B error = %#v, want original transport", errObj)
		}

		// Subcase C: Remaining <= 0 when custom callback returns Retry -> 408 turn-duration-exceeded!
		var callsC atomic.Int32
		protoC := &v140FuncProto{
			fn: func(context.Context, solarisagent.ModelRequest) (solarisagent.ModelStream, error) {
				callsC.Add(1)
				return v140FailStream(solarisagent.NewModelError("transport", true, "slow-cb", nil), "", 0, 0), nil
			},
		}
		polC := solarisagent.CustomModelErrorPolicy(func(solarisagent.ModelErrorContext) (solarisagent.ModelErrorDecision, error) {
			time.Sleep(180 * time.Millisecond) // push remaining <= 0
			return solarisagent.RetryErrorDecision().WithDelayMS(0), nil
		})
		profileC := v140Profile(t, func(o *solarisagent.ProfileOptions) {
			o.Limits.TurnDurationMS = u64p(120)
			o.Limits.ModelRetry = &solarisagent.ModelRetryOptions{MaxAttempts: u32p(2), InitialDelayMS: u64p(5), MaxDelayMS: u64p(20)}
		})
		srvC, _ := solarisagent.CreateAgentServer(ctx, solarisagent.AgentServerOptions{
			DataDir:           filepath.Join(t.TempDir(), "data-td-408"),
			Providers:         []map[string]any{v140Provider("", "")},
			Profiles:          []*solarisagent.ProfileDefinition{profileC},
			DefaultProfileID:  "assistant",
			ResolveCredential: func(context.Context, string) (string, error) { return "sk", nil },
			Protocol:          protoC,
			ModelErrorPolicy:  &polC,
		})
		defer func() { _ = srvC.Close(context.Background()) }()
		sessC, _ := srvC.CreateSession(ctx, solarisagent.CreateSessionOptions{SessionID: "s-td-c"})
		fgC, _ := sessC.Conversations().Foreground()
		_, _ = fgC.Submit(ctx, "hi")
		_ = fgC.WhenIdle(ctx)
		if callsC.Load() != 1 {
			t.Fatalf("subcase C calls = %d, want 1", callsC.Load())
		}
		turnsC, _ := fgC.Turns()
		if errObj, _ := turnsC[0]["error"].(map[string]any); errObj["code"] != "turn-duration-exceeded" {
			t.Fatalf("subcase C error = %#v, want turn-duration-exceeded", errObj)
		}
	})

	t.Run("CancelPreemptionNeverCallsPolicy", func(t *testing.T) {
		startedCh := make(chan struct{})
		var policyCalls atomic.Int32
		proto := &v140FuncProto{
			fn: func(sctx context.Context, _ solarisagent.ModelRequest) (solarisagent.ModelStream, error) {
				close(startedCh)
				<-sctx.Done()
				// Even if custom protocol returns a ModelError upon cancel, cancel preemption MUST skip policy!
				return nil, solarisagent.NewModelError("transport", true, "aborted", nil)
			},
		}
		pol := solarisagent.CustomModelErrorPolicy(func(solarisagent.ModelErrorContext) (solarisagent.ModelErrorDecision, error) {
			policyCalls.Add(1)
			return solarisagent.RetryErrorDecision(), nil
		})
		profile := v140Profile(t, func(o *solarisagent.ProfileOptions) {
			o.Limits.ModelRetry = &solarisagent.ModelRetryOptions{MaxAttempts: u32p(3)}
		})
		srv, _ := solarisagent.CreateAgentServer(ctx, solarisagent.AgentServerOptions{
			DataDir:           filepath.Join(t.TempDir(), "data-preempt"),
			Providers:         []map[string]any{v140Provider("", "")},
			Profiles:          []*solarisagent.ProfileDefinition{profile},
			DefaultProfileID:  "assistant",
			ResolveCredential: func(context.Context, string) (string, error) { return "sk", nil },
			Protocol:          proto,
			ModelErrorPolicy:  &pol,
		})
		defer func() { _ = srv.Close(context.Background()) }()
		sess, _ := srv.CreateSession(ctx, solarisagent.CreateSessionOptions{SessionID: "s-preempt"})
		fg, _ := sess.Conversations().Foreground()
		_, _ = fg.Submit(ctx, "hi")
		<-startedCh
		_, _ = fg.Cancel(ctx)
		_ = fg.WhenIdle(ctx)
		if policyCalls.Load() != 0 {
			t.Fatalf("policyCalls = %d after Cancel preemption, want 0", policyCalls.Load())
		}
	})
}

// ============================================================================
// 8. Layer 2 Fail-Closed Policy Errors (Panic, Go Error, Invalid Decision incl.
//    Negative Sub-ms Duration) + Persistence + Turns() + Recall/Compaction Degrade
// ============================================================================

func TestV140_Layer2_FailClosedPolicyErrorsAndGracefulSubcallDegradation(t *testing.T) {
	ctx := t.Context()

	cases := []struct {
		name       string
		fn         solarisagent.ModelErrorPolicyFn
		wantReason string
	}{
		{
			name: "CallbackPanics",
			fn: func(solarisagent.ModelErrorContext) (solarisagent.ModelErrorDecision, error) {
				panic("boom in policy")
			},
			wantReason: "callback-threw",
		},
		{
			name: "CallbackReturnsGoError",
			fn: func(solarisagent.ModelErrorContext) (solarisagent.ModelErrorDecision, error) {
				return solarisagent.DefaultErrorDecision(), errors.New("policy boom")
			},
			wantReason: "callback-threw",
		},
		{
			name: "InvalidAction",
			fn: func(solarisagent.ModelErrorContext) (solarisagent.ModelErrorDecision, error) {
				return solarisagent.ModelErrorDecision{Action: "unknown-action"}, nil
			},
			wantReason: "invalid-decision",
		},
		{
			name: "DelayOnFail",
			fn: func(solarisagent.ModelErrorContext) (solarisagent.ModelErrorDecision, error) {
				return solarisagent.FailErrorDecision().WithDelayMS(10), nil
			},
			wantReason: "invalid-decision",
		},
		{
			name: "NegativeSubMillisecondDuration",
			fn: func(solarisagent.ModelErrorContext) (solarisagent.ModelErrorDecision, error) {
				return solarisagent.RetryErrorDecision().WithDelay(-500 * time.Microsecond), nil
			},
			wantReason: "invalid-decision",
		},
	}

	for _, tc := range cases {
		t.Run("TurnAndSideband_"+tc.name, func(t *testing.T) {
			dataDir := filepath.Join(t.TempDir(), "data-"+tc.name)
			proto := &v140FuncProto{
				fn: func(context.Context, solarisagent.ModelRequest) (solarisagent.ModelStream, error) {
					return v140FailStream(
						solarisagent.NewModelError("rate-limit", true, "upstream 429", map[string]any{"status": 429}),
						"", 33, 7,
					), nil
				},
			}
			pol := solarisagent.CustomModelErrorPolicy(tc.fn)
			profile := v140Profile(t, func(o *solarisagent.ProfileOptions) {
				o.Limits.ModelRetry = &solarisagent.ModelRetryOptions{MaxAttempts: u32p(3)}
			})
			srv, err := solarisagent.CreateAgentServer(ctx, solarisagent.AgentServerOptions{
				DataDir:           dataDir,
				Providers:         []map[string]any{v140Provider("", "")},
				Profiles:          []*solarisagent.ProfileDefinition{profile},
				DefaultProfileID:  "assistant",
				ResolveCredential: func(context.Context, string) (string, error) { return "sk", nil },
				Protocol:          proto,
				ModelErrorPolicy:  &pol,
			})
			if err != nil {
				t.Fatalf("CreateAgentServer: %v", err)
			}
			defer func() { _ = srv.Close(context.Background()) }()

			sess, _ := srv.CreateSession(ctx, solarisagent.CreateSessionOptions{SessionID: "s-fc"})
			getWatch, stopWatch := v140StartWatchCollector(t, ctx, sess)
			defer stopWatch()

			// 1) Turn fails closed with 400 invalid-model-error-policy { reason }.
			fg, _ := sess.Conversations().Foreground()
			_, _ = fg.Submit(ctx, "hello")
			_ = fg.WhenIdle(ctx)

			turns, err := fg.Turns()
			if err != nil || len(turns) != 1 {
				t.Fatalf("Turns = %+v (err=%v)", turns, err)
			}
			errObj, _ := turns[0]["error"].(map[string]any)
			det, _ := errObj["details"].(map[string]any)
			if errObj["code"] != "invalid-model-error-policy" || det["reason"] != tc.wantReason {
				t.Fatalf("Turns()[0].error = %#v, want code=invalid-model-error-policy reason=%q", errObj, tc.wantReason)
			}
			if _, hasRetryable := errObj["retryable"]; hasRetryable {
				t.Fatalf("Turns()[0].error MUST omit retryable for invalid-model-error-policy, got %#v", errObj)
			}

			// Verify turn_failed WatchEvent carries code & reason.
			deadline := time.Now().Add(2 * time.Second)
			var failedEvs []solarisagent.WatchEvent
			for time.Now().Before(deadline) {
				failedEvs = filterWatchByType(getWatch(), solarisagent.WatchEventTypeTurnFailed)
				if len(failedEvs) >= 1 {
					break
				}
				time.Sleep(10 * time.Millisecond)
			}
			if len(failedEvs) != 1 || failedEvs[0]["code"] != "invalid-model-error-policy" {
				t.Fatalf("turn_failed WatchEvents = %+v", failedEvs)
			}

			// 2) Sideband fails closed with 400 invalid-model-error-policy { reason }.
			_, sbErr := fg.Sideband(ctx, solarisagent.SidebandOptions{Prompt: "sb-fail-closed"})
			se, ok := solarisagent.AsServiceError(sbErr)
			if !ok || se.Status != 400 || se.Code != "invalid-model-error-policy" || se.Details["reason"] != tc.wantReason {
				t.Fatalf("Sideband err = %v, want 400 invalid-model-error-policy reason=%q", sbErr, tc.wantReason)
			}

			// 3) Inspect persisted journal: BOTH turn attempt:1 and sideband attempt:1 MUST preserve
			//    original ModelError ("rate-limit") + partial usage (input=33, output=7), AND sideband=failed!
			recs := readJournalRecords(t, dataDir, "s-fc")
			attVerified := 0
			sbFailedVerified := 0
			for k, v := range recs {
				if strings.HasPrefix(k, "attempt:") {
					eMap, _ := v["error"].(map[string]any)
					uMap, _ := v["usage"].(map[string]any)
					if eMap["code"] != "rate-limit" {
						t.Fatalf("persisted %s error.code = %v, want original rate-limit (NEVER overwritten!)", k, eMap["code"])
					}
					if uMap["input"] != float64(33) || uMap["output"] != float64(7) {
						t.Fatalf("persisted %s partial usage lost: %#v", k, uMap)
					}
					attVerified++
				}
				if strings.HasPrefix(k, "sideband:") && v["status"] == "failed" {
					sbFailedVerified++
				}
			}
			if attVerified != 2 || sbFailedVerified != 1 {
				t.Fatalf("persisted records check: attVerified=%d (want 2) sbFailedVerified=%d (want 1)", attVerified, sbFailedVerified)
			}
		})
	}

	t.Run("RecallAndCompactionDegradeGracefullyOnPolicyError", func(t *testing.T) {
		var recallToolSent atomic.Bool
		var compactShouldFail atomic.Bool
		proto := &v140FuncProto{
			fn: func(_ context.Context, req solarisagent.ModelRequest) (solarisagent.ModelStream, error) {
				last := ""
				if len(req.Messages) > 0 {
					last, _ = req.Messages[len(req.Messages)-1]["content"].(string)
				}
				if strings.Contains(last, "Recall synthesis request over archived messages") {
					return v140FailStream(solarisagent.NewModelError("transport", true, "recall-err", nil), "", 10, 0), nil
				}
				if strings.Contains(last, "CompactionPlanSchema") {
					if compactShouldFail.Load() {
						return v140FailStream(solarisagent.NewModelError("transport", true, "compact-err", nil), "", 10, 0), nil
					}
					return v140TextStream(v140CompactionPlanJSON(last), 10, 8), nil
				}
				if strings.Contains(last, "RUN-RECALL-DEGRADE") && !recallToolSent.Swap(true) {
					in, out := uint64(15), uint64(10)
					return &wdScriptedStream{
						errAt: -1,
						events: []solarisagent.ModelEvent{
							{
								Kind: solarisagent.EventToolCall,
								ToolCall: &solarisagent.ModelToolCall{
									ID:        "tc-recall-deg",
									Name:      "recall_context",
									Arguments: `{"startUnitId":"u_1","endUnitId":"u_1","question":"what was archived?"}`,
								},
							},
							{
								Kind:        solarisagent.EventDone,
								StopReason:  "tools",
								Usage:       &solarisagent.Usage{Input: &in, Output: &out},
								FinalFields: []string{"input", "output"},
							},
						},
					}, nil
				}
				return v140TextStream("parent-turn-survived", 10, 5), nil
			},
		}

		// Policy panics specifically on recall & compaction purposes!
		pol := solarisagent.CustomModelErrorPolicy(func(mctx solarisagent.ModelErrorContext) (solarisagent.ModelErrorDecision, error) {
			if mctx.Purpose == solarisagent.ModelErrorPurposeRecall || mctx.Purpose == solarisagent.ModelErrorPurposeCompaction {
				panic("subcall policy boom")
			}
			return solarisagent.DefaultErrorDecision(), nil
		})
		profile := v140Profile(t, func(o *solarisagent.ProfileOptions) {
			o.Context = &solarisagent.ContextOptions{
				RecallSynthesis: boolp(true),
				Compaction:      &solarisagent.CompactionOptions{},
			}
		})
		srv, _ := solarisagent.CreateAgentServer(ctx, solarisagent.AgentServerOptions{
			DataDir:           filepath.Join(t.TempDir(), "data-degrade"),
			Providers:         []map[string]any{v140Provider("", "")},
			Profiles:          []*solarisagent.ProfileDefinition{profile},
			DefaultProfileID:  "assistant",
			ResolveCredential: func(context.Context, string) (string, error) { return "sk", nil },
			Protocol:          proto,
			ModelErrorPolicy:  &pol,
		})
		defer func() { _ = srv.Close(context.Background()) }()
		sess, _ := srv.CreateSession(ctx, solarisagent.CreateSessionOptions{SessionID: "s-deg"})
		getWatch, stopWatch := v140StartWatchCollector(t, ctx, sess)
		defer stopWatch()

		fg, _ := sess.Conversations().Foreground()
		bigMsg := "archived-" + strings.Repeat("abcdefghij0123456789 ", 700)
		_, _ = fg.Submit(ctx, bigMsg)
		_ = fg.WhenIdle(ctx)

		// First compaction succeeds so u_1 is archived and recall_context is active.
		if cr, err := fg.Compact(ctx, solarisagent.CompactOptions{}); err != nil || !cr.Compacted {
			t.Fatalf("seed Compact: res=%+v err=%v", cr, err)
		}

		// Recall synthesis encounters policy panic -> recall_context degrades to verbatim, parent turn SUCCEEDS!
		_, _ = fg.Submit(ctx, "RUN-RECALL-DEGRADE")
		_ = fg.WhenIdle(ctx)
		resp, _ := fg.Response()
		if resp["output"] != "parent-turn-survived" {
			t.Fatalf("parent turn did not survive recall policy error: resp=%v", resp)
		}
		facts, _ := fg.ToolFacts()
		if len(facts) != 1 || facts[0]["status"] != "succeeded" {
			t.Fatalf("recall_context should degrade cleanly to succeeded verbatim receipt, got facts=%+v", facts)
		}
		callRef, _ := facts[0]["callRef"].(string)
		valRaw, err := sess.ToolValue(callRef)
		if err != nil {
			t.Fatalf("sess.ToolValue(%q): %v", callRef, err)
		}
		valMap, ok := valRaw.(map[string]any)
		if !ok || valMap["mode"] != "verbatim" || valMap["synthesized"] != false || valMap["synthesisStatus"] != "unavailable" {
			t.Fatalf("recall_context degraded ToolValue mismatch: got %#v, want mode=verbatim synthesized=false synthesisStatus=unavailable", valRaw)
		}
		msgs, _ := fg.Messages()
		foundVerbatim := false
		for _, m := range msgs {
			if m["role"] == "tool" {
				if c, _ := m["content"].(string); strings.Contains(c, `"mode":"verbatim"`) {
					var receipt map[string]any
					if err := json.Unmarshal([]byte(c), &receipt); err != nil {
						t.Fatalf("recall tool receipt not valid JSON: %v", err)
					}
					if receipt["mode"] != "verbatim" || receipt["synthesisStatus"] != "unavailable" {
						t.Fatalf("expected verbatim tool receipt with synthesisStatus=unavailable, got %#v", receipt)
					}
					foundVerbatim = true
				}
			}
		}
		if !foundVerbatim {
			t.Fatalf("expected verbatim tool receipt in conversation messages, got %+v", msgs)
		}

		// Compaction encounters policy panic -> emits compaction_settled(status: "failed", reason: "invalid-model-error-policy") without crashing!
		compactShouldFail.Store(true)
		_, _ = fg.Compact(ctx, solarisagent.CompactOptions{Focus: "second-compact", HasFocus: true})
		deadline := time.Now().Add(2 * time.Second)
		foundFailedCompact := false
		for time.Now().Before(deadline) {
			for _, ev := range filterWatchByType(getWatch(), solarisagent.WatchEventTypeCompactionSettled) {
				if ev["status"] == "failed" && ev["reason"] == "invalid-model-error-policy" {
					foundFailedCompact = true
					break
				}
			}
			if foundFailedCompact {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		if !foundFailedCompact {
			t.Fatalf("expected compaction_settled(status=failed, reason=invalid-model-error-policy), got %+v",
				filterWatchByType(getWatch(), solarisagent.WatchEventTypeCompactionSettled))
		}
	})
}
