package solarisagent_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	solarisagent "github.com/LordCasser/solaris-agent/go/v2"
)

// ==================== Shared Test Helpers (Public API Only) ====================

func u64Ptr(v uint64) *uint64   { return &v }
func u32Ptr(v uint32) *uint32   { return &v }
func f64Ptr(v float64) *float64 { return &v }
func boolPtr(v bool) *bool      { return &v }

func mustJSON(t *testing.T, v any) string {
	t.Helper()
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		t.Fatalf("json.Encode: %v", err)
	}
	return strings.TrimSuffix(buf.String(), "\n")
}

func decodeRequestJSON(t *testing.T, r *http.Request) map[string]any {
	t.Helper()
	raw, err := io.ReadAll(r.Body)
	if err != nil {
		t.Fatalf("read request body: %v", err)
	}
	var out map[string]any
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatalf("unmarshal request json: %v\nbody=%s", err, string(raw))
	}
	return out
}

func writeSSEHeaders(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
	w.Header().Set("Cache-Control", "no-cache")
	w.WriteHeader(http.StatusOK)
}

func writeSSEData(w http.ResponseWriter, eventName, data string) {
	if eventName != "" {
		_, _ = fmt.Fprintf(w, "event: %s\n", eventName)
	}
	_, _ = fmt.Fprintf(w, "data: %s\n\n", data)
	if f, ok := w.(http.Flusher); ok {
		f.Flush()
	}
}

func asNumUint64(v any) (uint64, bool) {
	switch x := v.(type) {
	case uint64:
		return x, true
	case int:
		if x < 0 {
			return 0, false
		}
		return uint64(x), true
	case int64:
		if x < 0 {
			return 0, false
		}
		return uint64(x), true
	case float64:
		if x < 0 {
			return 0, false
		}
		return uint64(x), true
	case json.Number:
		n, err := x.Int64()
		if err != nil || n < 0 {
			return 0, false
		}
		return uint64(n), true
	default:
		return 0, false
	}
}

// watchCollector drains a WatchStream via Go 1.24 iter.Seq2 (`Events(ctx)`) in a background
// goroutine and lets callers deterministically wait for specific WatchEvents before closing.
type watchCollector struct {
	watch  *solarisagent.WatchStream
	mu     sync.Mutex
	events []solarisagent.WatchEvent
	gotErr error
	notify chan struct{}
	done   chan struct{}
}

func startWatchCollector(ctx context.Context, watch *solarisagent.WatchStream) *watchCollector {
	c := &watchCollector{
		watch:  watch,
		notify: make(chan struct{}, 1),
		done:   make(chan struct{}),
	}
	go func() {
		defer close(c.done)
		for ev, err := range watch.Events(ctx) {
			if err != nil {
				c.mu.Lock()
				c.gotErr = err
				c.mu.Unlock()
				select {
				case c.notify <- struct{}{}:
				default:
				}
				return
			}
			c.mu.Lock()
			c.events = append(c.events, ev)
			c.mu.Unlock()
			select {
			case c.notify <- struct{}{}:
			default:
			}
		}
	}()
	return c
}

func (c *watchCollector) waitUntil(ctx context.Context, pred func([]solarisagent.WatchEvent) bool) bool {
	for {
		c.mu.Lock()
		ok := pred(c.events)
		err := c.gotErr
		c.mu.Unlock()
		if ok {
			return true
		}
		if err != nil {
			return false
		}
		select {
		case <-c.notify:
		case <-c.done:
			c.mu.Lock()
			ok = pred(c.events)
			c.mu.Unlock()
			return ok
		case <-ctx.Done():
			return false
		}
	}
}

func (c *watchCollector) stop() ([]solarisagent.WatchEvent, error) {
	_ = c.watch.Close()
	<-c.done
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.events), c.gotErr
}

var unitIDPattern = regexp.MustCompile(`\bu_(\d+)\b`)

// extractCompactionUnitSpan scans the incoming compaction request JSON for unit IDs (`u_1`, `u_2`, ...)
// and returns (firstUnitID, lastUnitID) so an httptest compaction stub always returns a valid span.
func extractCompactionUnitSpan(body map[string]any) (string, string) {
	raw, _ := json.Marshal(body)
	matches := unitIDPattern.FindAllStringSubmatch(string(raw), -1)
	if len(matches) == 0 {
		return "u_1", "u_1"
	}
	var minN, maxN int
	first := true
	for _, m := range matches {
		var n int
		_, _ = fmt.Sscanf(m[1], "%d", &n)
		if n <= 0 {
			continue
		}
		if first || n < minN {
			minN = n
		}
		if first || n > maxN {
			maxN = n
		}
		first = false
	}
	if first {
		return "u_1", "u_1"
	}
	return fmt.Sprintf("u_%d", minN), fmt.Sprintf("u_%d", maxN)
}

// ==================== 1. Chat Completions Live httptest E2E ====================

func TestProtocolE2EChatCompletionsFullLoopRetryAndOverflowCompaction(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	var (
		mu              sync.Mutex
		requests        []map[string]any
		turn2FailedOnce atomic.Bool
		overflowOnce    atomic.Bool
		compactionHits  atomic.Int64
		toolInvocations atomic.Int64
	)

	srvHTTP := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/v1/chat/completions" {
			http.Error(w, "unexpected path: "+r.URL.Path, http.StatusNotFound)
			return
		}
		if gotAuth := r.Header.Get("Authorization"); gotAuth != "Bearer sk-chat-live" {
			http.Error(w, "bad auth: "+gotAuth, http.StatusUnauthorized)
			return
		}
		body := decodeRequestJSON(t, r)
		mu.Lock()
		requests = append(requests, body)
		mu.Unlock()

		// Detect selective compaction call via strict JSON schema response_format.
		if rf, ok := body["response_format"].(map[string]any); ok && rf["type"] == "json_schema" {
			compactionHits.Add(1)
			startU, endU := extractCompactionUnitSpan(body)
			var spans []map[string]any
			var endNum int
			_, _ = fmt.Sscanf(endU, "u_%d", &endNum)
			if endNum >= 2 {
				spans = []map[string]any{
					{
						"action":        "compact",
						"startUnitId":   startU,
						"endUnitId":     fmt.Sprintf("u_%d", endNum-1),
						"summary":       "Compacted summary.",
						"preservedRefs": nil,
					},
					{
						"action":        "keep",
						"startUnitId":   endU,
						"endUnitId":     endU,
						"summary":       nil,
						"preservedRefs": nil,
					},
				}
			} else {
				spans = []map[string]any{
					{
						"action":        "compact",
						"startUnitId":   startU,
						"endUnitId":     endU,
						"summary":       "Compacted summary.",
						"preservedRefs": nil,
					},
				}
			}
			planJSON := mustJSON(t, map[string]any{"spans": spans})
			writeSSEHeaders(w)
			writeSSEData(w, "", mustJSON(t, map[string]any{
				"choices": []map[string]any{
					{"index": 0, "delta": map[string]any{"content": planJSON}, "finish_reason": nil},
				},
			}))
			writeSSEData(w, "", mustJSON(t, map[string]any{
				"choices": []map[string]any{
					{"index": 0, "delta": map[string]any{}, "finish_reason": "stop"},
				},
			}))
			writeSSEData(w, "", mustJSON(t, map[string]any{
				"choices": []map[string]any{},
				"usage": map[string]any{
					"prompt_tokens":     80,
					"completion_tokens": 35,
				},
			}))
			writeSSEData(w, "", "[DONE]")
			return
		}

		// Inspect latest message role/content to drive deterministic multi-turn phases.
		msgs, _ := body["messages"].([]any)
		var lastRole, lastContent string
		if len(msgs) > 0 {
			if m, ok := msgs[len(msgs)-1].(map[string]any); ok {
				lastRole, _ = m["role"].(string)
				lastContent, _ = m["content"].(string)
			}
		}

		switch {
		case lastRole == "user" && strings.Contains(lastContent, "TURN3_OVERFLOW"):
			if !overflowOnce.Swap(true) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"error":{"type":"invalid_request_error","code":"context_length_exceeded","message":"This model's maximum context length is 32000 tokens."}}`))
				return
			}
			// Verify fresh retried request carries compacted context anchor text!
			rawBody := mustJSON(t, body)
			reply := "Recovered after BlockingCompact!"
			if !strings.Contains(rawBody, "Compacted summary.") {
				reply = "MISSING_COMPACTION_ANCHOR"
			}
			writeSSEHeaders(w)
			writeSSEData(w, "", mustJSON(t, map[string]any{
				"choices": []map[string]any{
					{"index": 0, "delta": map[string]any{"content": reply}, "finish_reason": "stop"},
				},
			}))
			writeSSEData(w, "", mustJSON(t, map[string]any{
				"choices": []map[string]any{},
				"usage": map[string]any{
					"prompt_tokens":     95,
					"completion_tokens": 12,
				},
			}))
			writeSSEData(w, "", "[DONE]")

		case lastRole == "user" && strings.Contains(lastContent, "TURN2_RETRY"):
			if !turn2FailedOnce.Swap(true) {
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set("Retry-After", "1")
				w.WriteHeader(http.StatusTooManyRequests)
				_, _ = w.Write([]byte(`{"error":{"type":"rate_limit_error","code":"rate_limit_exceeded","message":"slow down"}}`))
				return
			}
			writeSSEHeaders(w)
			writeSSEData(w, "", mustJSON(t, map[string]any{
				"choices": []map[string]any{
					{"index": 0, "delta": map[string]any{"content": "Recovered after 429 retry."}, "finish_reason": "stop"},
				},
			}))
			writeSSEData(w, "", mustJSON(t, map[string]any{
				"choices": []map[string]any{},
				"usage": map[string]any{
					"prompt_tokens":     210,
					"completion_tokens": 14,
				},
			}))
			writeSSEData(w, "", "[DONE]")

		case lastRole == "user" && strings.Contains(lastContent, "TURN1_TOOL"):
			writeSSEHeaders(w)
			writeSSEData(w, "", mustJSON(t, map[string]any{
				"choices": []map[string]any{
					{
						"index": 0,
						"delta": map[string]any{
							"content": "Checking price... ",
							"tool_calls": []map[string]any{
								{
									"index": 0,
									"id":    "call_price_1",
									"type":  "function",
									"function": map[string]any{
										"name":      "lookup_price",
										"arguments": `{"sku":`,
									},
								},
							},
						},
						"finish_reason": nil,
					},
				},
			}))
			writeSSEData(w, "", mustJSON(t, map[string]any{
				"choices": []map[string]any{
					{
						"index": 0,
						"delta": map[string]any{
							"tool_calls": []map[string]any{
								{
									"index": 0,
									"function": map[string]any{
										"arguments": `"SOL-42"}`,
									},
								},
							},
						},
						"finish_reason": "tool_calls",
					},
				},
			}))
			writeSSEData(w, "", mustJSON(t, map[string]any{
				"choices": []map[string]any{},
				"usage": map[string]any{
					"prompt_tokens":     120,
					"completion_tokens": 25,
				},
			}))
			writeSSEData(w, "", "[DONE]")

		case lastRole == "tool":
			writeSSEHeaders(w)
			writeSSEData(w, "", mustJSON(t, map[string]any{
				"choices": []map[string]any{
					{"index": 0, "delta": map[string]any{"content": "Price for SOL-42 is $42.00."}, "finish_reason": nil},
				},
			}))
			writeSSEData(w, "", mustJSON(t, map[string]any{
				"choices": []map[string]any{
					{"index": 0, "delta": map[string]any{}, "finish_reason": "stop"},
				},
			}))
			writeSSEData(w, "", mustJSON(t, map[string]any{
				"choices": []map[string]any{},
				"usage": map[string]any{
					"prompt_tokens":     180,
					"completion_tokens": 18,
				},
			}))
			writeSSEData(w, "", "[DONE]")

		default:
			http.Error(w, "unexpected message: "+lastRole+":"+lastContent, http.StatusInternalServerError)
		}
	}))
	defer srvHTTP.Close()

	lookupTool, err := solarisagent.DefineTool(solarisagent.ToolOptions{
		Name:        "lookup_price",
		Description: "Look up SKU price",
		Parameters: map[string]any{
			"type":     "object",
			"required": []any{"sku"},
			"properties": map[string]any{
				"sku": map[string]any{"type": "string"},
			},
		},
		Execute: func(_ context.Context, args any, _ solarisagent.ToolContext) (any, error) {
			toolInvocations.Add(1)
			m, _ := args.(map[string]any)
			return map[string]any{"sku": m["sku"], "price": "$42.00"}, nil
		},
	})
	if err != nil {
		t.Fatalf("DefineTool: %v", err)
	}

	provider := map[string]any{
		"id":      "chatprov",
		"type":    "chat-completions",
		"baseUrl": srvHTTP.URL + "/v1",
		"auth": map[string]any{
			"scheme":        "bearer",
			"credentialRef": "CHAT_KEY",
		},
		"models": []any{
			map[string]any{
				"id":              "gpt-live",
				"contextTokens":   32_000,
				"maxOutputTokens": 4_096,
			},
		},
	}

	profile, err := solarisagent.DefineProfile(solarisagent.ProfileOptions{
		ID:           "main",
		Instructions: "You are a chat-completions E2E test agent.",
		Models:       solarisagent.ProfileModelsOptions{Default: "chatprov/gpt-live"},
		Tools:        []string{"lookup_price"},
		Context: &solarisagent.ContextOptions{
			Compaction: &solarisagent.CompactionOptions{
				BackgroundTriggerRatio: f64Ptr(0.70),
				BlockingLimitRatio:     f64Ptr(0.90),
			},
		},
		Limits: solarisagent.ProfileLimits{
			ModelRetry: &solarisagent.ModelRetryOptions{
				MaxAttempts:    u32Ptr(3),
				InitialDelayMS: u64Ptr(10),
				MaxDelayMS:     u64Ptr(80),
			},
		},
	})
	if err != nil {
		t.Fatalf("DefineProfile: %v", err)
	}

	srv, err := solarisagent.CreateAgentServer(ctx, solarisagent.AgentServerOptions{
		DataDir:          filepath.Join(t.TempDir(), "chat-e2e"),
		Providers:        []map[string]any{provider},
		Profiles:         []*solarisagent.ProfileDefinition{profile},
		DefaultProfileID: "main",
		RegisteredTools:  []*solarisagent.ToolDefinition{lookupTool},
		Protocol:         solarisagent.NewDefaultProtocol(),
		ResolveCredential: func(_ context.Context, ref string) (string, error) {
			if ref != "CHAT_KEY" {
				return "", fmt.Errorf("unexpected credential ref %q", ref)
			}
			return "sk-chat-live", nil
		},
	})
	if err != nil {
		t.Fatalf("CreateAgentServer: %v", err)
	}
	defer func() { _ = srv.Close(context.Background()) }()

	sess, err := srv.CreateSession(ctx, solarisagent.CreateSessionOptions{SessionID: "chat-e2e-1"})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	defer func() { _ = sess.Close(context.Background()) }()

	watch, err := sess.Watch(ctx, solarisagent.WatchOptions{})
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	wc := startWatchCollector(ctx, watch)

	// Turn 1: Full tool call -> domain tool execution -> second model turn -> completed reply.
	verbosePad := strings.Repeat("detailed catalog context entry for pricing analysis; ", 30)
	if _, err := sess.Submit(ctx, "", "TURN1_TOOL: what is the price of SOL-42? "+verbosePad); err != nil {
		t.Fatalf("Submit Turn 1: %v", err)
	}
	if err := sess.WhenIdle(ctx); err != nil {
		t.Fatalf("WhenIdle Turn 1: %v", err)
	}
	if toolInvocations.Load() != 1 {
		t.Fatalf("toolInvocations = %d, want 1", toolInvocations.Load())
	}
	resp1, err := sess.LastResponse("main")
	if err != nil || resp1["output"] != "Price for SOL-42 is $42.00." {
		t.Fatalf("Turn 1 LastResponse = %v err=%v", resp1, err)
	}
	facts, err := sess.ToolFacts("main")
	if err != nil || len(facts) != 1 || facts[0]["name"] != "lookup_price" || facts[0]["status"] != "succeeded" {
		t.Fatalf("unexpected Turn 1 ToolFacts: %v err=%v", facts, err)
	}

	// Turn 2: HTTP 429 + Retry-After -> step-local ModelRetry -> attempt_retry WatchEvent + succeeds on attempt 2.
	if _, err := sess.Submit(ctx, "", "TURN2_RETRY: test 429 retry "+verbosePad); err != nil {
		t.Fatalf("Submit Turn 2: %v", err)
	}
	if err := sess.WhenIdle(ctx); err != nil {
		t.Fatalf("WhenIdle Turn 2: %v", err)
	}
	resp2, err := sess.LastResponse("main")
	if err != nil || resp2["output"] != "Recovered after 429 retry." {
		t.Fatalf("Turn 2 LastResponse = %v err=%v", resp2, err)
	}

	// Turn 3: HTTP 400 context_length_exceeded -> single BlockingCompact -> fresh retry succeeds.
	if _, err := sess.Submit(ctx, "", "TURN3_OVERFLOW: trigger upstream overflow compaction"); err != nil {
		t.Fatalf("Submit Turn 3: %v", err)
	}
	if err := sess.WhenIdle(ctx); err != nil {
		t.Fatalf("WhenIdle Turn 3: %v", err)
	}
	resp3, err := sess.LastResponse("main")
	if err != nil || resp3["output"] != "Recovered after BlockingCompact!" {
		t.Fatalf("Turn 3 LastResponse = %v err=%v", resp3, err)
	}
	if compactionHits.Load() != 1 {
		t.Fatalf("compactionHits = %d, want 1", compactionHits.Load())
	}

	wc.waitUntil(ctx, func(evs []solarisagent.WatchEvent) bool {
		var r, cs, ce bool
		for _, ev := range evs {
			switch ev["type"] {
			case solarisagent.WatchEventTypeAttemptRetry:
				r = true
			case solarisagent.WatchEventTypeCompactionStarted:
				cs = true
			case solarisagent.WatchEventTypeCompactionSettled:
				if ev["status"] == "committed" {
					ce = true
				}
			}
		}
		return r && cs && ce
	})
	events, watchErr := wc.stop()
	if watchErr != nil {
		t.Fatalf("WatchStream error: %v", watchErr)
	}

	var sawRetry, sawCompactStart, sawCompactSettled bool
	for _, ev := range events {
		switch ev["type"] {
		case solarisagent.WatchEventTypeAttemptRetry:
			sawRetry = true
			if ev["code"] != "rate-limit" {
				t.Errorf("attempt_retry code = %v, want rate-limit", ev["code"])
			}
			if att, ok := asNumUint64(ev["failedAttempt"]); !ok || att != 1 {
				t.Errorf("attempt_retry failedAttempt = %v, want 1", ev["failedAttempt"])
			}
			if nxt, ok := asNumUint64(ev["nextAttempt"]); !ok || nxt != 2 {
				t.Errorf("attempt_retry nextAttempt = %v, want 2", ev["nextAttempt"])
			}
			if details, ok := ev["details"].(map[string]any); !ok || details == nil {
				t.Errorf("attempt_retry missing details: %v", ev)
			} else if ra, ok := asNumUint64(details["retryAfterMs"]); !ok || ra != 1000 {
				t.Errorf("attempt_retry details.retryAfterMs = %v, want 1000", details["retryAfterMs"])
			}
			// Retry-After: 1 (1000ms) lifted delay to MaxDelayMS (80ms).
			if dms, ok := asNumUint64(ev["delayMs"]); !ok || dms != 80 {
				t.Errorf("attempt_retry delayMs = %v, want 80 (clamped Retry-After)", ev["delayMs"])
			}
		case solarisagent.WatchEventTypeCompactionStarted:
			sawCompactStart = true
		case solarisagent.WatchEventTypeCompactionSettled:
			if ev["status"] == "committed" {
				sawCompactSettled = true
			}
		}
	}
	if !sawRetry {
		t.Fatalf("expected attempt_retry WatchEvent on 429 retry, saw %d events", len(events))
	}
	if !sawCompactStart || !sawCompactSettled {
		t.Fatalf("expected compaction_started and compaction_settled(committed), got start=%v settled=%v", sawCompactStart, sawCompactSettled)
	}

	// Verify Usage accounting covers Turn 1 (2 attempts) + Turn 2 (failed 429 + succeeded) +
	// Turn 3 (failed 400 + compaction + succeeded fresh retry) = 7 attempts total (5 succeeded, 2 failed with no usage).
	usage, err := sess.Usage()
	if err != nil {
		t.Fatalf("Session.Usage: %v", err)
	}
	if usage.Totals.Attempts != 7 {
		t.Fatalf("Usage.Totals.Attempts = %d, want 7 (5 complete + 2 failed attempts)", usage.Totals.Attempts)
	}
	if usage.Totals.IncompleteAttempts != 2 {
		t.Fatalf("Usage.Totals.IncompleteAttempts = %d, want 2", usage.Totals.IncompleteAttempts)
	}
	// Confirmed sum of input tokens across the 5 complete attempts: 120 + 180 + 210 + 80 + 95 = 685.
	if usage.Totals.Tokens.Input.Observed == nil || *usage.Totals.Tokens.Input.Observed != 685 {
		t.Fatalf("Usage.Totals.Tokens.Input.Observed = %v, want 685", usage.Totals.Tokens.Input.Observed)
	}
	// Output tokens: 25 + 18 + 14 + 35 + 12 = 104.
	if usage.Totals.Tokens.Output.Observed == nil || *usage.Totals.Tokens.Output.Observed != 104 {
		t.Fatalf("Usage.Totals.Tokens.Output.Observed = %v, want 104", usage.Totals.Tokens.Output.Observed)
	}
}

// ==================== 2. OpenAI Responses Live httptest E2E ====================

func TestProtocolE2EOpenAIResponsesStatelessReasoningAndTools(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	var (
		mu       sync.Mutex
		requests []map[string]any
		step     atomic.Int64
	)

	srvHTTP := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/v1/responses" {
			http.Error(w, "unexpected path: "+r.URL.Path, http.StatusNotFound)
			return
		}
		body := decodeRequestJSON(t, r)
		mu.Lock()
		requests = append(requests, body)
		mu.Unlock()

		// Enforce stateless wire contract on EVERY call.
		if storeVal, ok := body["store"].(bool); !ok || storeVal {
			http.Error(w, "missing store:false", http.StatusBadRequest)
			return
		}

		cur := step.Add(1)
		writeSSEHeaders(w)
		switch cur {
		case 1:
			// Turn 1 Step 1: reasoningFormat == "content" (reasoning_text) + function_call tool call.
			writeSSEData(w, "response.output_item.added", mustJSON(t, map[string]any{
				"type":         "response.output_item.added",
				"output_index": 0,
				"item": map[string]any{
					"id":   "rs_content_1",
					"type": "reasoning",
				},
			}))
			writeSSEData(w, "response.reasoning_text.delta", mustJSON(t, map[string]any{
				"type":         "response.reasoning_text.delta",
				"output_index": 0,
				"item_id":      "rs_content_1",
				"delta":        "Deriving tool query... ",
			}))
			writeSSEData(w, "response.reasoning_text.done", mustJSON(t, map[string]any{
				"type":         "response.reasoning_text.done",
				"output_index": 0,
				"item_id":      "rs_content_1",
				"text":         "Deriving tool query... ",
			}))
			writeSSEData(w, "response.output_item.done", mustJSON(t, map[string]any{
				"type":         "response.output_item.done",
				"output_index": 0,
				"item": map[string]any{
					"id":                "rs_content_1",
					"type":              "reasoning",
					"encrypted_content": "enc_content_blob_1",
					"summary":           []map[string]any{{"type": "summary_text", "text": "Short summary"}},
					"content":           []map[string]any{{"type": "reasoning_text", "text": "Deriving tool query... "}},
				},
			}))
			writeSSEData(w, "response.output_item.added", mustJSON(t, map[string]any{
				"type":         "response.output_item.added",
				"output_index": 1,
				"item": map[string]any{
					"id":      "fc_item_1",
					"type":    "function_call",
					"call_id": "call_resp_1",
					"name":    "echo_metric",
				},
			}))
			writeSSEData(w, "response.function_call_arguments.delta", mustJSON(t, map[string]any{
				"type":         "response.function_call_arguments.delta",
				"output_index": 1,
				"item_id":      "fc_item_1",
				"delta":        `{"metric":"latency"}`,
			}))
			writeSSEData(w, "response.output_item.done", mustJSON(t, map[string]any{
				"type":         "response.output_item.done",
				"output_index": 1,
				"item": map[string]any{
					"id":        "fc_item_1",
					"type":      "function_call",
					"call_id":   "call_resp_1",
					"name":      "echo_metric",
					"arguments": `{"metric":"latency"}`,
				},
			}))
			writeSSEData(w, "response.completed", mustJSON(t, map[string]any{
				"type": "response.completed",
				"response": map[string]any{
					"status": "completed",
					"usage": map[string]any{
						"input_tokens":  100,
						"output_tokens": 40,
						"input_tokens_details": map[string]any{
							"cached_tokens": 30,
						},
						"output_tokens_details": map[string]any{
							"reasoning_tokens": 15,
						},
					},
				},
			}))

		case 2:
			// Turn 1 Step 2: reasoningFormat == "summary" (summary + encrypted_content) + final output_text.
			writeSSEData(w, "response.output_item.added", mustJSON(t, map[string]any{
				"type":         "response.output_item.added",
				"output_index": 0,
				"item": map[string]any{
					"id":                "rs_summary_2",
					"type":              "reasoning",
					"encrypted_content": "enc_summary_blob_2",
				},
			}))
			writeSSEData(w, "response.reasoning_summary_text.delta", mustJSON(t, map[string]any{
				"type":          "response.reasoning_summary_text.delta",
				"output_index":  0,
				"summary_index": 0,
				"item_id":       "rs_summary_2",
				"delta":         "Latency metric confirmed.",
			}))
			writeSSEData(w, "response.output_item.done", mustJSON(t, map[string]any{
				"type":         "response.output_item.done",
				"output_index": 0,
				"item": map[string]any{
					"id":                "rs_summary_2",
					"type":              "reasoning",
					"encrypted_content": "enc_summary_blob_2",
					"summary":           []map[string]any{{"type": "summary_text", "text": "Latency metric confirmed."}},
				},
			}))
			writeSSEData(w, "response.output_text.delta", mustJSON(t, map[string]any{
				"type":          "response.output_text.delta",
				"output_index":  1,
				"content_index": 0,
				"delta":         "Metric latency=12ms.",
			}))
			writeSSEData(w, "response.completed", mustJSON(t, map[string]any{
				"type": "response.completed",
				"response": map[string]any{
					"status": "completed",
					"usage": map[string]any{
						"input_tokens":  160,
						"output_tokens": 30,
						"input_tokens_details": map[string]any{
							"cached_tokens": 90,
						},
						"output_tokens_details": map[string]any{
							"reasoning_tokens": 10,
						},
					},
				},
			}))

		default:
			// Turn 2: Final response after replaying both reasoning formats in wire input!
			writeSSEData(w, "response.output_text.delta", mustJSON(t, map[string]any{
				"type":          "response.output_text.delta",
				"output_index":  0,
				"content_index": 0,
				"delta":         "Follow-up confirmed.",
			}))
			writeSSEData(w, "response.completed", mustJSON(t, map[string]any{
				"type": "response.completed",
				"response": map[string]any{
					"status": "completed",
					"usage": map[string]any{
						"input_tokens":  200,
						"output_tokens": 10,
					},
				},
			}))
		}
	}))
	defer srvHTTP.Close()

	echoTool, err := solarisagent.DefineTool(solarisagent.ToolOptions{
		Name:        "echo_metric",
		Description: "Read a metric",
		Parameters: map[string]any{
			"type":     "object",
			"required": []any{"metric"},
			"properties": map[string]any{
				"metric": map[string]any{"type": "string"},
			},
		},
		Execute: func(_ context.Context, args any, _ solarisagent.ToolContext) (any, error) {
			m, _ := args.(map[string]any)
			return map[string]any{"metric": m["metric"], "value": "12ms"}, nil
		},
	})
	if err != nil {
		t.Fatalf("DefineTool: %v", err)
	}

	provider := map[string]any{
		"id":      "oai",
		"type":    "openai-responses",
		"baseUrl": srvHTTP.URL + "/v1",
		"auth": map[string]any{
			"scheme":        "bearer",
			"credentialRef": "OAI_KEY",
		},
		"models": []any{
			map[string]any{
				"id":               "o4-mini",
				"contextTokens":    128_000,
				"maxOutputTokens":  8_192,
				"reasoningEfforts": []any{"low", "medium", "high"},
			},
		},
	}
	profile, err := solarisagent.DefineProfile(solarisagent.ProfileOptions{
		ID:           "main",
		Instructions: "Responses API E2E test.",
		Models: solarisagent.ProfileModelsOptions{
			Default:       "oai/o4-mini",
			DefaultEffort: "medium",
		},
		Tools: []string{"echo_metric"},
	})
	if err != nil {
		t.Fatalf("DefineProfile: %v", err)
	}

	srv, err := solarisagent.CreateAgentServer(ctx, solarisagent.AgentServerOptions{
		DataDir:          filepath.Join(t.TempDir(), "resp-e2e"),
		Providers:        []map[string]any{provider},
		Profiles:         []*solarisagent.ProfileDefinition{profile},
		DefaultProfileID: "main",
		RegisteredTools:  []*solarisagent.ToolDefinition{echoTool},
		Protocol:         solarisagent.NewDefaultProtocol(),
		ResolveCredential: func(context.Context, string) (string, error) {
			return "sk-oai-live", nil
		},
	})
	if err != nil {
		t.Fatalf("CreateAgentServer: %v", err)
	}
	defer func() { _ = srv.Close(context.Background()) }()

	sess, err := srv.CreateSession(ctx, solarisagent.CreateSessionOptions{SessionID: "resp-e2e-1"})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	defer func() { _ = sess.Close(context.Background()) }()

	if _, err := sess.Submit(ctx, "", "Check latency"); err != nil {
		t.Fatalf("Submit Turn 1: %v", err)
	}
	if err := sess.WhenIdle(ctx); err != nil {
		t.Fatalf("WhenIdle Turn 1: %v", err)
	}
	resp1, err := sess.LastResponse("main")
	if err != nil || resp1["output"] != "Metric latency=12ms." {
		t.Fatalf("Turn 1 LastResponse = %v err=%v", resp1, err)
	}

	if _, err := sess.Submit(ctx, "", "Confirm follow-up"); err != nil {
		t.Fatalf("Submit Turn 2: %v", err)
	}
	if err := sess.WhenIdle(ctx); err != nil {
		t.Fatalf("WhenIdle Turn 2: %v", err)
	}

	mu.Lock()
	reqs := slices.Clone(requests)
	mu.Unlock()
	if len(reqs) != 3 {
		t.Fatalf("captured %d requests, want 3", len(reqs))
	}

	// Verify request 1 has `store: false`, `reasoning.effort == "medium"`, `include: ["reasoning.encrypted_content"]`.
	req1Reasoning, _ := reqs[0]["reasoning"].(map[string]any)
	if req1Reasoning["effort"] != "medium" || req1Reasoning["summary"] != "auto" {
		t.Fatalf("req1 reasoning = %#v, want effort=medium summary=auto", req1Reasoning)
	}
	req1Raw := mustJSON(t, reqs[0])
	if !strings.Contains(req1Raw, "reasoning.encrypted_content") {
		t.Fatalf("req1 missing include reasoning.encrypted_content: %s", req1Raw)
	}

	// Verify request 2 replays `reasoningFormat: "content"` (`reasoning_text` + `encrypted_content`) AND `function_call_output`.
	req2Raw := mustJSON(t, reqs[1])
	for _, want := range []string{`"type":"reasoning"`, `"type":"reasoning_text"`, `"enc_content_blob_1"`, `"type":"function_call_output"`, `"call_resp_1"`} {
		if !strings.Contains(req2Raw, want) {
			t.Fatalf("req2 missing %s:\n%s", want, req2Raw)
		}
	}

	// Verify request 3 replays `reasoningFormat: "summary"` (`summary_text` + `enc_summary_blob_2`).
	req3Raw := mustJSON(t, reqs[2])
	for _, want := range []string{`"type":"summary_text"`, `"Latency metric confirmed."`, `"enc_summary_blob_2"`} {
		if !strings.Contains(req3Raw, want) {
			t.Fatalf("req3 missing %s:\n%s", want, req3Raw)
		}
	}

	// Verify persisted Messages record distinct `reasoningFormat: "content"` (content track)
	// and default summary track (`encryptedContent` + summary text, omitting `reasoningFormat` or `"summary"`).
	msgs, err := sess.Messages("main")
	if err != nil {
		t.Fatalf("Messages: %v", err)
	}
	var sawContentFmt, sawSummaryFmt bool
	for _, m := range msgs {
		blocks, _ := m["blocks"].([]any)
		for _, rb := range blocks {
			b, _ := rb.(map[string]any)
			if b["type"] == "reasoning" {
				if b["reasoningFormat"] == solarisagent.ReasoningFormatContent && b["encryptedContent"] == "enc_content_blob_1" {
					sawContentFmt = true
				}
				rf, _ := b["reasoningFormat"].(string)
				if (rf == "" || rf == solarisagent.ReasoningFormatSummary) && b["encryptedContent"] == "enc_summary_blob_2" && b["text"] == "Latency metric confirmed." {
					sawSummaryFmt = true
				}
			}
		}
	}
	if !sawContentFmt || !sawSummaryFmt {
		t.Fatalf("expected persisted reasoning content=%v and summary=%v", sawContentFmt, sawSummaryFmt)
	}

	// Verify 5-field Usage projection (input: 100+160+200=460, output: 40+30+10=80, cacheRead: 30+90=120, reasoning: 15+10=25).
	usage, err := sess.Usage()
	if err != nil {
		t.Fatalf("Usage: %v", err)
	}
	if usage.Totals.Attempts != 3 || usage.Totals.IncompleteAttempts != 0 {
		t.Fatalf("unexpected usage attempts: %+v", usage.Totals)
	}
	if usage.Totals.Tokens.Input.Observed == nil || *usage.Totals.Tokens.Input.Observed != 460 {
		t.Fatalf("usage input = %v, want 460", usage.Totals.Tokens.Input.Observed)
	}
	if usage.Totals.Tokens.Output.Observed == nil || *usage.Totals.Tokens.Output.Observed != 80 {
		t.Fatalf("usage output = %v, want 80", usage.Totals.Tokens.Output.Observed)
	}
	if usage.Totals.Tokens.CacheRead.Observed == nil || *usage.Totals.Tokens.CacheRead.Observed != 120 {
		t.Fatalf("usage cacheRead = %v, want 120", usage.Totals.Tokens.CacheRead.Observed)
	}
	if usage.Totals.Tokens.Reasoning.Observed == nil || *usage.Totals.Tokens.Reasoning.Observed != 25 {
		t.Fatalf("usage reasoning = %v, want 25", usage.Totals.Tokens.Reasoning.Observed)
	}
	if usage.Totals.Tokens.Total == nil || *usage.Totals.Tokens.Total != 540 {
		t.Fatalf("usage total = %v, want 540", usage.Totals.Tokens.Total)
	}
}

// ==================== 3. Anthropic Messages Live httptest E2E ====================

func TestProtocolE2EAnthropicMessagesCacheThinkingLastPureUserAndTools(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	var (
		mu       sync.Mutex
		requests []map[string]any
		headers  []http.Header
		step     atomic.Int64
	)
	var toolEntered = make(chan struct{})
	var toolRelease = make(chan struct{})

	srvHTTP := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/v1/messages" {
			http.Error(w, "unexpected path: "+r.URL.Path, http.StatusNotFound)
			return
		}
		if r.Header.Get("anthropic-version") != "2023-06-01" {
			http.Error(w, "missing anthropic-version", http.StatusBadRequest)
			return
		}
		if r.Header.Get("x-api-key") != "sk-ant-live" {
			http.Error(w, "bad x-api-key", http.StatusUnauthorized)
			return
		}
		body := decodeRequestJSON(t, r)
		mu.Lock()
		requests = append(requests, body)
		headers = append(headers, r.Header.Clone())
		mu.Unlock()

		cur := step.Add(1)
		writeSSEHeaders(w)
		switch cur {
		case 1:
			// Turn 1 Step 1 (claude-a): signed thinking + tool_use `anth_tool`.
			writeSSEData(w, "message_start", mustJSON(t, map[string]any{
				"type": "message_start",
				"message": map[string]any{
					"id": "msg_1",
					"usage": map[string]any{
						"input_tokens":                100,
						"cache_read_input_tokens":     200,
						"cache_creation_input_tokens": 50,
					},
				},
			}))
			writeSSEData(w, "content_block_start", mustJSON(t, map[string]any{
				"type":          "content_block_start",
				"index":         0,
				"content_block": map[string]any{"type": "thinking", "thinking": ""},
			}))
			writeSSEData(w, "content_block_delta", mustJSON(t, map[string]any{
				"type":  "content_block_delta",
				"index": 0,
				"delta": map[string]any{"type": "thinking_delta", "thinking": "Thinking on claude-a step 1"},
			}))
			writeSSEData(w, "content_block_delta", mustJSON(t, map[string]any{
				"type":  "content_block_delta",
				"index": 0,
				"delta": map[string]any{"type": "signature_delta", "signature": "sig_claude_a_1"},
			}))
			writeSSEData(w, "content_block_stop", mustJSON(t, map[string]any{"type": "content_block_stop", "index": 0}))
			writeSSEData(w, "content_block_start", mustJSON(t, map[string]any{
				"type":  "content_block_start",
				"index": 1,
				"content_block": map[string]any{
					"type":  "tool_use",
					"id":    "toolu_anth_1",
					"name":  "anth_tool",
					"input": map[string]any{},
				},
			}))
			writeSSEData(w, "content_block_delta", mustJSON(t, map[string]any{
				"type":  "content_block_delta",
				"index": 1,
				"delta": map[string]any{"type": "input_json_delta", "partial_json": `{"mode":"fast"}`},
			}))
			writeSSEData(w, "content_block_stop", mustJSON(t, map[string]any{"type": "content_block_stop", "index": 1}))
			writeSSEData(w, "message_delta", mustJSON(t, map[string]any{
				"type":  "message_delta",
				"delta": map[string]any{"stop_reason": "tool_use"},
				"usage": map[string]any{
					"output_tokens": 45,
					"output_tokens_details": map[string]any{
						"thinking_tokens": 20,
					},
				},
			}))
			writeSSEData(w, "message_stop", mustJSON(t, map[string]any{"type": "message_stop"}))

		case 2:
			// Turn 1 Step 2 (still same-origin claude-a): signed thinking + text reply.
			writeSSEData(w, "message_start", mustJSON(t, map[string]any{
				"type": "message_start",
				"message": map[string]any{
					"id": "msg_2",
					"usage": map[string]any{
						"input_tokens":                50,
						"cache_read_input_tokens":     350,
						"cache_creation_input_tokens": 0,
					},
				},
			}))
			writeSSEData(w, "content_block_start", mustJSON(t, map[string]any{
				"type":          "content_block_start",
				"index":         0,
				"content_block": map[string]any{"type": "thinking", "thinking": ""},
			}))
			writeSSEData(w, "content_block_delta", mustJSON(t, map[string]any{
				"type":  "content_block_delta",
				"index": 0,
				"delta": map[string]any{"type": "thinking_delta", "thinking": "Finalizing on claude-a"},
			}))
			writeSSEData(w, "content_block_delta", mustJSON(t, map[string]any{
				"type":  "content_block_delta",
				"index": 0,
				"delta": map[string]any{"type": "signature_delta", "signature": "sig_claude_a_2"},
			}))
			writeSSEData(w, "content_block_stop", mustJSON(t, map[string]any{"type": "content_block_stop", "index": 0}))
			writeSSEData(w, "content_block_start", mustJSON(t, map[string]any{
				"type":          "content_block_start",
				"index":         1,
				"content_block": map[string]any{"type": "text", "text": ""},
			}))
			writeSSEData(w, "content_block_delta", mustJSON(t, map[string]any{
				"type":  "content_block_delta",
				"index": 1,
				"delta": map[string]any{"type": "text_delta", "text": "Anthropic tool done."},
			}))
			writeSSEData(w, "content_block_stop", mustJSON(t, map[string]any{"type": "content_block_stop", "index": 1}))
			writeSSEData(w, "message_delta", mustJSON(t, map[string]any{
				"type":  "message_delta",
				"delta": map[string]any{"stop_reason": "end_turn"},
				"usage": map[string]any{"output_tokens": 30},
			}))
			writeSSEData(w, "message_stop", mustJSON(t, map[string]any{"type": "message_stop"}))

		case 3:
			// Turn 2 Step 1 (claude-a): calls `hold_switch` tool; while tool runs, host switches model to `claude-b`!
			writeSSEData(w, "message_start", mustJSON(t, map[string]any{
				"type":    "message_start",
				"message": map[string]any{"id": "msg_3", "usage": map[string]any{"input_tokens": 100, "cache_read_input_tokens": 100}},
			}))
			writeSSEData(w, "content_block_start", mustJSON(t, map[string]any{
				"type":          "content_block_start",
				"index":         0,
				"content_block": map[string]any{"type": "thinking", "thinking": ""},
			}))
			writeSSEData(w, "content_block_delta", mustJSON(t, map[string]any{
				"type":  "content_block_delta",
				"index": 0,
				"delta": map[string]any{"type": "thinking_delta", "thinking": "Switching soon"},
			}))
			writeSSEData(w, "content_block_delta", mustJSON(t, map[string]any{
				"type":  "content_block_delta",
				"index": 0,
				"delta": map[string]any{"type": "signature_delta", "signature": "sig_foreign_a"},
			}))
			writeSSEData(w, "content_block_stop", mustJSON(t, map[string]any{"type": "content_block_stop", "index": 0}))
			writeSSEData(w, "content_block_start", mustJSON(t, map[string]any{
				"type":  "content_block_start",
				"index": 1,
				"content_block": map[string]any{
					"type":  "tool_use",
					"id":    "toolu_hold_2",
					"name":  "hold_switch",
					"input": map[string]any{},
				},
			}))
			writeSSEData(w, "content_block_stop", mustJSON(t, map[string]any{"type": "content_block_stop", "index": 1}))
			writeSSEData(w, "message_delta", mustJSON(t, map[string]any{
				"type":  "message_delta",
				"delta": map[string]any{"stop_reason": "tool_use"},
				"usage": map[string]any{"output_tokens": 25},
			}))
			writeSSEData(w, "message_stop", mustJSON(t, map[string]any{"type": "message_stop"}))

		case 4:
			// Turn 2 Step 2 (claude-b after mid-turn route_handoff): must strip sig_foreign_a AND omit thinking!
			writeSSEData(w, "message_start", mustJSON(t, map[string]any{
				"type":    "message_start",
				"message": map[string]any{"id": "msg_4", "usage": map[string]any{"input_tokens": 120, "cache_read_input_tokens": 0}},
			}))
			writeSSEData(w, "content_block_start", mustJSON(t, map[string]any{
				"type":          "content_block_start",
				"index":         0,
				"content_block": map[string]any{"type": "text", "text": "Handoff to claude-b complete."},
			}))
			writeSSEData(w, "content_block_stop", mustJSON(t, map[string]any{"type": "content_block_stop", "index": 0}))
			writeSSEData(w, "message_delta", mustJSON(t, map[string]any{
				"type":  "message_delta",
				"delta": map[string]any{"stop_reason": "end_turn"},
				"usage": map[string]any{"output_tokens": 15},
			}))
			writeSSEData(w, "message_stop", mustJSON(t, map[string]any{"type": "message_stop"}))

		default:
			// Turn 3 (claude-b after fresh pure user turn): last_pure_user_idx refreshed -> thinking RE-ENABLED!
			writeSSEData(w, "message_start", mustJSON(t, map[string]any{
				"type":    "message_start",
				"message": map[string]any{"id": "msg_5", "usage": map[string]any{"input_tokens": 80, "cache_read_input_tokens": 120}},
			}))
			writeSSEData(w, "content_block_start", mustJSON(t, map[string]any{
				"type":          "content_block_start",
				"index":         0,
				"content_block": map[string]any{"type": "text", "text": "Fresh pure user turn re-enabled thinking."},
			}))
			writeSSEData(w, "content_block_stop", mustJSON(t, map[string]any{"type": "content_block_stop", "index": 0}))
			writeSSEData(w, "message_delta", mustJSON(t, map[string]any{
				"type":  "message_delta",
				"delta": map[string]any{"stop_reason": "end_turn"},
				"usage": map[string]any{"output_tokens": 20},
			}))
			writeSSEData(w, "message_stop", mustJSON(t, map[string]any{"type": "message_stop"}))
		}
	}))
	defer srvHTTP.Close()

	anthTool, err := solarisagent.DefineTool(solarisagent.ToolOptions{
		Name:        "anth_tool",
		Description: "Anthropic tool",
		Parameters: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"mode": map[string]any{"type": "string"},
			},
		},
		Execute: func(_ context.Context, args any, _ solarisagent.ToolContext) (any, error) {
			return map[string]any{"ok": true, "args": args}, nil
		},
	})
	if err != nil {
		t.Fatalf("DefineTool anth_tool: %v", err)
	}
	holdTool, err := solarisagent.DefineTool(solarisagent.ToolOptions{
		Name:        "hold_switch",
		Description: "Holds until host configures claude-b",
		Parameters:  map[string]any{"type": "object"},
		Execute: func(tctx context.Context, _ any, _ solarisagent.ToolContext) (any, error) {
			close(toolEntered)
			select {
			case <-toolRelease:
			case <-tctx.Done():
				return nil, tctx.Err()
			}
			return map[string]any{"switched": true}, nil
		},
	})
	if err != nil {
		t.Fatalf("DefineTool hold_switch: %v", err)
	}

	provider := map[string]any{
		"id":      "anth",
		"type":    "anthropic-messages",
		"baseUrl": srvHTTP.URL + "/v1",
		"auth": map[string]any{
			"scheme":        "x-api-key",
			"credentialRef": "ANTH_KEY",
		},
		"models": []any{
			map[string]any{
				"id":               "claude-a",
				"contextTokens":    200_000,
				"maxOutputTokens":  8_192,
				"reasoningEfforts": []any{"low", "medium", "high"},
			},
			map[string]any{
				"id":               "claude-b",
				"contextTokens":    200_000,
				"maxOutputTokens":  8_192,
				"reasoningEfforts": []any{"low", "medium", "high"},
			},
		},
	}
	profile, err := solarisagent.DefineProfile(solarisagent.ProfileOptions{
		ID:           "main",
		Instructions: "Anthropic Messages E2E test.",
		Models: solarisagent.ProfileModelsOptions{
			Default:       "anth/claude-a",
			Allowed:       []string{"anth/claude-a", "anth/claude-b"},
			DefaultEffort: "medium",
		},
		Tools: []string{"anth_tool", "hold_switch"},
	})
	if err != nil {
		t.Fatalf("DefineProfile: %v", err)
	}

	srv, err := solarisagent.CreateAgentServer(ctx, solarisagent.AgentServerOptions{
		DataDir:          filepath.Join(t.TempDir(), "anth-e2e"),
		Providers:        []map[string]any{provider},
		Profiles:         []*solarisagent.ProfileDefinition{profile},
		DefaultProfileID: "main",
		RegisteredTools:  []*solarisagent.ToolDefinition{anthTool, holdTool},
		Protocol:         solarisagent.NewDefaultProtocol(),
		ResolveCredential: func(context.Context, string) (string, error) {
			return "sk-ant-live", nil
		},
	})
	if err != nil {
		t.Fatalf("CreateAgentServer: %v", err)
	}
	defer func() { _ = srv.Close(context.Background()) }()

	sess, err := srv.CreateSession(ctx, solarisagent.CreateSessionOptions{SessionID: "anth-e2e-1"})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	defer func() { _ = sess.Close(context.Background()) }()

	// Turn 1: Same-origin signed thinking + tool call + tool_result + cache breakpoints.
	if _, err := sess.Submit(ctx, "", "Run anth_tool please"); err != nil {
		t.Fatalf("Submit Turn 1: %v", err)
	}
	if err := sess.WhenIdle(ctx); err != nil {
		t.Fatalf("WhenIdle Turn 1: %v", err)
	}

	// Turn 2: Start on claude-a, switch mid-turn to claude-b while `hold_switch` runs!
	if _, err := sess.Submit(ctx, "", "Run hold_switch and handoff"); err != nil {
		t.Fatalf("Submit Turn 2: %v", err)
	}
	select {
	case <-toolEntered:
	case <-ctx.Done():
		t.Fatalf("timed out waiting for hold_switch tool entry")
	}
	cfgRes, err := sess.ConfigureConversation(ctx, "main", solarisagent.ConfigureConversationPatch{
		Model:  "anth/claude-b",
		Effort: solarisagent.Set("high"),
	})
	if err != nil {
		t.Fatalf("ConfigureConversation mid-turn: %v", err)
	}
	if cfgRes.Applied != "queued" {
		t.Fatalf("mid-turn Configure applied = %q, want queued", cfgRes.Applied)
	}
	close(toolRelease)
	if err := sess.WhenIdle(ctx); err != nil {
		t.Fatalf("WhenIdle Turn 2: %v", err)
	}

	// Turn 3: Fresh pure user turn on claude-b -> refreshes last_pure_user_idx -> thinking re-enabled!
	if _, err := sess.Submit(ctx, "", "Fresh pure user question on claude-b"); err != nil {
		t.Fatalf("Submit Turn 3: %v", err)
	}
	if err := sess.WhenIdle(ctx); err != nil {
		t.Fatalf("WhenIdle Turn 3: %v", err)
	}

	mu.Lock()
	reqs := slices.Clone(requests)
	hdrs := slices.Clone(headers)
	mu.Unlock()
	if len(reqs) != 5 {
		t.Fatalf("captured %d anthropic requests, want 5", len(reqs))
	}

	// 1. Verify anthropic-version header on all requests.
	for i, h := range hdrs {
		if h.Get("anthropic-version") != "2023-06-01" {
			t.Errorf("req[%d] anthropic-version = %q, want 2023-06-01", i, h.Get("anthropic-version"))
		}
	}

	// 2. Verify cache_control breakpoints on req[1] (tools tail + system[0] + rolling history <= 4).
	req2 := reqs[1]
	req2Raw := mustJSON(t, req2)
	if count := strings.Count(req2Raw, `"cache_control":{"type":"ephemeral"}`); count < 3 || count > 4 {
		t.Fatalf("req2 ephemeral cache_control breakpoint count = %d, want 3..4:\n%s", count, req2Raw)
	}
	// Verify same-origin signed thinking block replayed verbatim in req[1] AND thinking remains enabled!
	if !strings.Contains(req2Raw, `"signature":"sig_claude_a_1"`) {
		t.Fatalf("req2 missing same-origin signed thinking replay:\n%s", req2Raw)
	}
	if _, hasThinking := req2["thinking"]; !hasThinking {
		t.Fatalf("req2 expected thinking enabled on same-origin continuation")
	}

	// 3. Verify req[3] (claude-b after mid-turn route_handoff following foreign tool_use):
	//    - Foreign signature `sig_foreign_a` MUST be stripped (same-origin signature gate)!
	//    - `route_handoff` merged onto tool_result user message MUST NOT refresh last_pure_user_idx -> `thinking` MUST be omitted!
	req4 := reqs[3]
	req4Raw := mustJSON(t, req4)
	if req4["model"] != "claude-b" {
		t.Fatalf("req4 model = %v, want claude-b", req4["model"])
	}
	if strings.Contains(req4Raw, "sig_foreign_a") || strings.Contains(req4Raw, "sig_claude_a_1") {
		t.Fatalf("req4 leaked foreign thinking signature across model switch:\n%s", req4Raw)
	}
	if _, hasThinking := req4["thinking"]; hasThinking {
		t.Fatalf("req4 MUST omit thinking when foreign unsigned assistant sits after last_pure_user_idx: %#v", req4["thinking"])
	}

	// 4. Verify req[4] (claude-b on Turn 3 after pure user message):
	//    - `last_pure_user_idx` advanced -> `thinking: {"type":"enabled",...}` RE-ENABLED!
	req5 := reqs[4]
	th5, ok := req5["thinking"].(map[string]any)
	if !ok || th5["type"] != "enabled" {
		t.Fatalf("req5 expected thinking re-enabled after pure user message, got %#v", req5["thinking"])
	}

	// 5. Verify 7-field `Usage().Totals.Cache` projection across all 5 Anthropic attempts!
	// Anthropic total input = input_tokens + cache_read_input_tokens + cache_creation_input_tokens:
	//   Att 1: rawIn=100, read=200, write=50 -> input=350, cacheRead=200, cacheWrite=50
	//   Att 2: rawIn=50,  read=350, write=0  -> input=400, cacheRead=350, cacheWrite=0
	//   Att 3: rawIn=100, read=100           -> input=200, cacheRead=100
	//   Att 4: rawIn=120, read=0             -> input=120, cacheRead=0
	//   Att 5: rawIn=80,  read=120           -> input=200, cacheRead=120
	// Total eligibleAttempts = 5, eligibleInputTokens = 1270, hitTokens = 770, nonReadInputTokens = 500.
	usage, err := sess.Usage()
	if err != nil {
		t.Fatalf("Usage: %v", err)
	}
	cache := usage.Totals.Cache
	if cache.EligibleAttempts != 5 {
		t.Fatalf("Cache.EligibleAttempts = %d, want 5", cache.EligibleAttempts)
	}
	if cache.EligibleInputTokens != 1270 {
		t.Fatalf("Cache.EligibleInputTokens = %d, want 1270", cache.EligibleInputTokens)
	}
	if cache.HitTokens != 770 {
		t.Fatalf("Cache.HitTokens = %d, want 770", cache.HitTokens)
	}
	if cache.NonReadInputTokens == nil || *cache.NonReadInputTokens != 500 {
		t.Fatalf("Cache.NonReadInputTokens = %v, want 500", cache.NonReadInputTokens)
	}
	if cache.HitRate == nil || *cache.HitRate < 0.606 || *cache.HitRate > 0.607 {
		t.Fatalf("Cache.HitRate = %v, want ~770/1270 (0.6063)", cache.HitRate)
	}
	if cache.AttemptCoverage == nil || *cache.AttemptCoverage != 1.0 {
		t.Fatalf("Cache.AttemptCoverage = %v, want 1.0", cache.AttemptCoverage)
	}
	if cache.InputCoverage == nil || *cache.InputCoverage != 1.0 {
		t.Fatalf("Cache.InputCoverage = %v, want 1.0", cache.InputCoverage)
	}
}

// ==================== 4. Single-Provider Multi-Protocol Override + Live Route Handoff ====================

func TestProtocolE2ESingleProviderMultiProtocolOverrideAndRouteHandoff(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	var (
		mu          sync.Mutex
		pathsHit    []string
		respBodies  []map[string]any
		anthHeaders []http.Header
	)
	toolEntered := make(chan struct{})
	toolRelease := make(chan struct{})

	srvHTTP := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body := decodeRequestJSON(t, r)
		mu.Lock()
		pathsHit = append(pathsHit, r.URL.Path)
		mu.Unlock()

		writeSSEHeaders(w)
		switch r.URL.Path {
		case "/chat/chat/completions":
			if r.Header.Get("Authorization") != "Bearer sk-default-bearer" {
				http.Error(w, "wrong chat auth", http.StatusUnauthorized)
				return
			}
			// Emit tool call so we can switch mid-turn to openai-responses -> route_handoff!
			writeSSEData(w, "", mustJSON(t, map[string]any{
				"choices": []map[string]any{
					{
						"index": 0,
						"delta": map[string]any{
							"tool_calls": []map[string]any{
								{
									"index": 0,
									"id":    "call_handoff_1",
									"type":  "function",
									"function": map[string]any{
										"name":      "bridge_tool",
										"arguments": `{}`,
									},
								},
							},
						},
						"finish_reason": "tool_calls",
					},
				},
			}))
			writeSSEData(w, "", mustJSON(t, map[string]any{
				"choices": []map[string]any{},
				"usage":   map[string]any{"prompt_tokens": 30, "completion_tokens": 10},
			}))
			writeSSEData(w, "", "[DONE]")

		case "/resp/responses":
			mu.Lock()
			respBodies = append(respBodies, body)
			mu.Unlock()
			writeSSEData(w, "response.output_text.delta", mustJSON(t, map[string]any{
				"type":          "response.output_text.delta",
				"output_index":  0,
				"content_index": 0,
				"delta":         "Completed on openai-responses after handoff.",
			}))
			writeSSEData(w, "response.completed", mustJSON(t, map[string]any{
				"type": "response.completed",
				"response": map[string]any{
					"status": "completed",
					"usage":  map[string]any{"input_tokens": 45, "output_tokens": 12},
				},
			}))

		case "/anth/messages":
			mu.Lock()
			anthHeaders = append(anthHeaders, r.Header.Clone())
			mu.Unlock()
			writeSSEData(w, "message_start", mustJSON(t, map[string]any{
				"type":    "message_start",
				"message": map[string]any{"id": "msg_u1", "usage": map[string]any{"input_tokens": 55}},
			}))
			writeSSEData(w, "content_block_start", mustJSON(t, map[string]any{
				"type":          "content_block_start",
				"index":         0,
				"content_block": map[string]any{"type": "text", "text": "Completed on anthropic-messages override."},
			}))
			writeSSEData(w, "content_block_stop", mustJSON(t, map[string]any{"type": "content_block_stop", "index": 0}))
			writeSSEData(w, "message_delta", mustJSON(t, map[string]any{
				"type":  "message_delta",
				"delta": map[string]any{"stop_reason": "end_turn"},
				"usage": map[string]any{"output_tokens": 14},
			}))
			writeSSEData(w, "message_stop", mustJSON(t, map[string]any{"type": "message_stop"}))

		default:
			http.Error(w, "unknown route: "+r.URL.Path, http.StatusNotFound)
		}
	}))
	defer srvHTTP.Close()

	chatEntry := map[string]any{
		"id":              "chat-m",
		"contextTokens":   64_000,
		"maxOutputTokens": 4_096,
	}
	respEntry := map[string]any{
		"id":               "resp-m",
		"contextTokens":    128_000,
		"maxOutputTokens":  8_192,
		"type":             "openai-responses",
		"baseUrl":          srvHTTP.URL + "/resp",
		"outputLimitField": "max_output_tokens",
	}
	anthEntry := map[string]any{
		"id":               "anth-m",
		"contextTokens":    200_000,
		"maxOutputTokens":  8_192,
		"type":             "anthropic-messages",
		"baseUrl":          srvHTTP.URL + "/anth",
		"outputLimitField": "max_tokens",
		"auth": map[string]any{
			"scheme":        "x-api-key",
			"credentialRef": "UNIFIED_ANTH_KEY",
		},
	}

	unifiedProvider := map[string]any{
		"id":      "unified",
		"type":    "chat-completions",
		"baseUrl": srvHTTP.URL + "/chat",
		"auth": map[string]any{
			"scheme":        "bearer",
			"credentialRef": "UNIFIED_BEARER_KEY",
		},
		"models": []any{chatEntry, respEntry, anthEntry},
	}

	// 1. Verify ResolveEffectiveProvider and ModelBindingHash directly on the public API!
	effChat := solarisagent.ResolveEffectiveProvider(unifiedProvider, chatEntry)
	effResp := solarisagent.ResolveEffectiveProvider(unifiedProvider, respEntry)
	effAnth := solarisagent.ResolveEffectiveProvider(unifiedProvider, anthEntry)
	if effChat["type"] != "chat-completions" || effResp["type"] != "openai-responses" || effAnth["type"] != "anthropic-messages" {
		t.Fatalf("unexpected resolved provider types: chat=%v resp=%v anth=%v", effChat["type"], effResp["type"], effAnth["type"])
	}
	if effResp["baseUrl"] != srvHTTP.URL+"/resp" || effAnth["baseUrl"] != srvHTTP.URL+"/anth" {
		t.Fatalf("unexpected resolved baseUrls: resp=%v anth=%v", effResp["baseUrl"], effAnth["baseUrl"])
	}
	// Verify idempotency of ResolveEffectiveProvider.
	effRespAgain := solarisagent.ResolveEffectiveProvider(effResp, solarisagent.StripModelTransportOverrides(respEntry))
	if effRespAgain["type"] != "openai-responses" || effRespAgain["baseUrl"] != srvHTTP.URL+"/resp" {
		t.Fatalf("ResolveEffectiveProvider not idempotent: %#v", effRespAgain)
	}

	hChat, err := solarisagent.ModelBindingHash("unified/chat-m", unifiedProvider, chatEntry)
	if err != nil {
		t.Fatalf("ModelBindingHash chat: %v", err)
	}
	hResp, err := solarisagent.ModelBindingHash("unified/resp-m", unifiedProvider, respEntry)
	if err != nil {
		t.Fatalf("ModelBindingHash resp: %v", err)
	}
	hAnth, err := solarisagent.ModelBindingHash("unified/anth-m", unifiedProvider, anthEntry)
	if err != nil {
		t.Fatalf("ModelBindingHash anth: %v", err)
	}
	if hChat == "" || hResp == "" || hAnth == "" || hChat == hResp || hResp == hAnth || hChat == hAnth {
		t.Fatalf("expected 3 distinct non-empty model binding hashes, got %q %q %q", hChat, hResp, hAnth)
	}

	bridgeTool, err := solarisagent.DefineTool(solarisagent.ToolOptions{
		Name:        "bridge_tool",
		Description: "Pauses mid-turn for live protocol handoff",
		Parameters:  map[string]any{"type": "object"},
		Execute: func(tctx context.Context, _ any, _ solarisagent.ToolContext) (any, error) {
			close(toolEntered)
			select {
			case <-toolRelease:
			case <-tctx.Done():
				return nil, tctx.Err()
			}
			return map[string]any{"bridged": true}, nil
		},
	})
	if err != nil {
		t.Fatalf("DefineTool: %v", err)
	}

	profile, err := solarisagent.DefineProfile(solarisagent.ProfileOptions{
		ID:           "main",
		Instructions: "Single-provider multi-protocol test.",
		Models: solarisagent.ProfileModelsOptions{
			Default: "unified/chat-m",
			Allowed: []string{"unified/chat-m", "unified/resp-m", "unified/anth-m"},
		},
		Tools: []string{"bridge_tool"},
	})
	if err != nil {
		t.Fatalf("DefineProfile: %v", err)
	}

	srv, err := solarisagent.CreateAgentServer(ctx, solarisagent.AgentServerOptions{
		DataDir:          filepath.Join(t.TempDir(), "multi-proto-e2e"),
		Providers:        []map[string]any{unifiedProvider},
		Profiles:         []*solarisagent.ProfileDefinition{profile},
		DefaultProfileID: "main",
		RegisteredTools:  []*solarisagent.ToolDefinition{bridgeTool},
		Protocol:         solarisagent.NewDefaultProtocol(),
		ResolveCredential: func(_ context.Context, ref string) (string, error) {
			switch ref {
			case "UNIFIED_BEARER_KEY":
				return "sk-default-bearer", nil
			case "UNIFIED_ANTH_KEY":
				return "sk-override-anth", nil
			default:
				return "", fmt.Errorf("unexpected credential ref %q", ref)
			}
		},
	})
	if err != nil {
		t.Fatalf("CreateAgentServer: %v", err)
	}
	defer func() { _ = srv.Close(context.Background()) }()

	// Verify ModelDefaults exposes effective per-model protocol accurately.
	md, err := srv.ModelDefaults()
	if err != nil {
		t.Fatalf("ModelDefaults: %v", err)
	}
	if md.Models["unified/chat-m"].Protocol != "chat-completions" ||
		md.Models["unified/resp-m"].Protocol != "openai-responses" ||
		md.Models["unified/anth-m"].Protocol != "anthropic-messages" {
		t.Fatalf("unexpected ModelDefaults protocols: %+v", md.Models)
	}

	sess, err := srv.CreateSession(ctx, solarisagent.CreateSessionOptions{SessionID: "multi-proto-1"})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	defer func() { _ = sess.Close(context.Background()) }()

	mainConv, err := sess.Conversation("main")
	if err != nil {
		t.Fatalf("Conversation(main): %v", err)
	}

	// Turn 1: Start on chat-completions -> during bridge_tool Configure to openai-responses -> triggers route_handoff!
	if _, err := mainConv.Submit(ctx, "Start on chat and switch mid-turn"); err != nil {
		t.Fatalf("Submit Turn 1: %v", err)
	}
	select {
	case <-toolEntered:
	case <-ctx.Done():
		t.Fatalf("timed out waiting for bridge_tool")
	}
	qCfg, err := mainConv.Configure(ctx, solarisagent.ConfigureConversationPatch{Model: "unified/resp-m"})
	if err != nil || qCfg.Applied != "queued" {
		t.Fatalf("mid-turn Configure(resp-m) = %+v err=%v", qCfg, err)
	}
	close(toolRelease)
	if err := mainConv.WhenIdle(ctx); err != nil {
		t.Fatalf("WhenIdle Turn 1: %v", err)
	}
	r1, err := mainConv.Response()
	if err != nil || r1["output"] != "Completed on openai-responses after handoff." {
		t.Fatalf("Turn 1 Response = %v err=%v", r1, err)
	}

	// Verify durable `role: "event"` `route_handoff` persisted in Messages AND projected onto openai-responses wire input!
	msgs, err := mainConv.Messages()
	if err != nil {
		t.Fatalf("Messages: %v", err)
	}
	var sawRouteHandoff bool
	for _, m := range msgs {
		if m["role"] == "event" && m["event"] == solarisagent.EventRouteHandoff {
			sawRouteHandoff = true
		}
	}
	if !sawRouteHandoff {
		t.Fatalf("expected persisted role=event event=route_handoff in Messages, got %v", msgs)
	}

	// Turn 2: Idle Configure to `unified/anth-m` -> hits `/anth/messages` with `x-api-key: sk-override-anth`!
	immCfg, err := mainConv.Configure(ctx, solarisagent.ConfigureConversationPatch{Model: "unified/anth-m"})
	if err != nil || immCfg.Applied != "immediate" || immCfg.Model != "unified/anth-m" {
		t.Fatalf("idle Configure(anth-m) = %+v err=%v", immCfg, err)
	}
	if _, err := mainConv.Submit(ctx, "Now answer via anthropic override"); err != nil {
		t.Fatalf("Submit Turn 2: %v", err)
	}
	if err := mainConv.WhenIdle(ctx); err != nil {
		t.Fatalf("WhenIdle Turn 2: %v", err)
	}
	r2, err := mainConv.Response()
	if err != nil || r2["output"] != "Completed on anthropic-messages override." {
		t.Fatalf("Turn 2 Response = %v err=%v", r2, err)
	}

	mu.Lock()
	gotPaths := slices.Clone(pathsHit)
	gotRespBodies := slices.Clone(respBodies)
	gotAnthHdrs := slices.Clone(anthHeaders)
	mu.Unlock()

	wantPaths := []string{"/chat/chat/completions", "/resp/responses", "/anth/messages"}
	if !slices.Equal(gotPaths, wantPaths) {
		t.Fatalf("endpoint paths hit = %v, want %v", gotPaths, wantPaths)
	}
	if len(gotRespBodies) != 1 || !strings.Contains(mustJSON(t, gotRespBodies[0]), `<runtime_event name=\"route_handoff\">`) {
		t.Fatalf("expected route_handoff projected onto openai-responses wire input, got %v", gotRespBodies)
	}
	if len(gotAnthHdrs) != 1 || gotAnthHdrs[0].Get("x-api-key") != "sk-override-anth" || gotAnthHdrs[0].Get("anthropic-version") != "2023-06-01" {
		t.Fatalf("unexpected anthropic override headers: %v", gotAnthHdrs)
	}
}
