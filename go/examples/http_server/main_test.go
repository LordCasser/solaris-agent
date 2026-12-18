package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	solarisagent "github.com/LordCasser/solaris-agent/go/v2"
)

type sseFrame struct {
	Event string
	Data  map[string]any
}

type scriptedStream struct {
	events []solarisagent.ModelEvent
	idx    int
}

func (s *scriptedStream) Next(context.Context) (solarisagent.ModelEvent, error) {
	if s.idx >= len(s.events) {
		return solarisagent.ModelEvent{}, io.EOF
	}
	ev := s.events[s.idx]
	s.idx++
	return ev, nil
}

func (s *scriptedStream) Close() error { return nil }

type blockingStream struct {
	startedOnce sync.Once
	started     chan struct{}
}

func (s *blockingStream) Next(ctx context.Context) (solarisagent.ModelEvent, error) {
	s.startedOnce.Do(func() { close(s.started) })
	<-ctx.Done()
	return solarisagent.ModelEvent{}, ctx.Err()
}

func (s *blockingStream) Close() error { return nil }

type testProtocol struct {
	mu          sync.Mutex
	calls       int
	slowStarted chan struct{}
	normalReply string
}

func (p *testProtocol) Stream(_ context.Context, _ solarisagent.ModelRequest) (solarisagent.ModelStream, error) {
	p.mu.Lock()
	p.calls++
	call := p.calls
	p.mu.Unlock()

	if call == 2 {
		return &blockingStream{started: p.slowStarted}, nil
	}

	in := uint64(16)
	out := uint64(6)
	return &scriptedStream{
		events: []solarisagent.ModelEvent{
			{Kind: solarisagent.EventTextDelta, Text: p.normalReply, BlockIndex: 0},
			{
				Kind:        solarisagent.EventDone,
				Text:        p.normalReply,
				StopReason:  "stop",
				Blocks:      []map[string]any{{"type": "text", "text": p.normalReply}},
				Usage:       &solarisagent.Usage{Input: &in, Output: &out},
				FinalFields: []string{"input", "output"},
			},
		},
	}, nil
}

func newTestAgentServer(t *testing.T, proto solarisagent.Protocol) *solarisagent.AgentServer {
	t.Helper()
	profile, err := solarisagent.DefineProfile(solarisagent.ProfileOptions{
		ID:           "assistant",
		Instructions: "You are a concise test assistant.",
		Models: solarisagent.ProfileModelsOptions{
			Default: "mock/test-model",
		},
		Retention: solarisagent.RetentionPersistent,
	})
	if err != nil {
		t.Fatalf("DefineProfile: %v", err)
	}

	srv, err := solarisagent.CreateAgentServer(t.Context(), solarisagent.AgentServerOptions{
		DataDir: filepath.Join(t.TempDir(), "solaris-http-test"),
		Providers: []map[string]any{
			{
				"id":      "mock",
				"type":    "chat-completions",
				"baseUrl": "https://api.example.invalid/v1",
				"auth": map[string]any{
					"scheme":        "bearer",
					"credentialRef": "MOCK_KEY",
				},
				"models": []any{
					map[string]any{
						"id":              "test-model",
						"contextTokens":   128_000,
						"maxOutputTokens": 4_096,
					},
				},
			},
		},
		Profiles:         []*solarisagent.ProfileDefinition{profile},
		DefaultProfileID: profile.ID,
		ResolveCredential: func(context.Context, string) (string, error) {
			return "sk-test", nil
		},
		Protocol: proto,
	})
	if err != nil {
		t.Fatalf("CreateAgentServer: %v", err)
	}
	t.Cleanup(func() {
		if err := srv.Close(context.Background()); err != nil {
			t.Errorf("AgentServer.Close: %v", err)
		}
	})
	return srv
}

func doJSONRequest(t *testing.T, client *http.Client, method, url string, body any) (*http.Response, []byte) {
	t.Helper()
	var reader io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatalf("marshal request body: %v", err)
		}
		reader = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(t.Context(), method, url, reader)
	if err != nil {
		t.Fatalf("NewRequestWithContext(%s %s): %v", method, url, err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("%s %s failed: %v", method, url, err)
	}
	defer func() { _ = resp.Body.Close() }()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read response body (%s %s): %v", method, url, err)
	}
	return resp, data
}

func startSSEReader(resp *http.Response) (<-chan sseFrame, <-chan error) {
	frames := make(chan sseFrame, 64)
	errCh := make(chan error, 1)
	go func() {
		defer close(frames)
		defer close(errCh)
		scanner := bufio.NewScanner(resp.Body)
		scanner.Buffer(make([]byte, 0, 16*1024), 1024*1024)
		var eventName string
		var dataLines []string
		for scanner.Scan() {
			line := scanner.Text()
			if line == "" {
				if len(dataLines) > 0 {
					raw := strings.Join(dataLines, "\n")
					var payload map[string]any
					if err := json.Unmarshal([]byte(raw), &payload); err == nil {
						frames <- sseFrame{Event: eventName, Data: payload}
					}
				}
				eventName = ""
				dataLines = nil
				continue
			}
			if v, ok := strings.CutPrefix(line, "event:"); ok {
				eventName = strings.TrimSpace(v)
			} else if v, ok := strings.CutPrefix(line, "data:"); ok {
				dataLines = append(dataLines, strings.TrimSpace(v))
			}
		}
		if err := scanner.Err(); err != nil {
			errCh <- err
		}
	}()
	return frames, errCh
}

func waitForSSEEvent(t *testing.T, frames <-chan sseFrame, wantType string, timeout time.Duration) sseFrame {
	t.Helper()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	for {
		select {
		case frame, ok := <-frames:
			if !ok {
				t.Fatalf("SSE stream closed before receiving event %q", wantType)
			}
			if frame.Event == wantType {
				return frame
			}
		case <-timer.C:
			t.Fatalf("timed out waiting for SSE event %q", wantType)
		}
	}
}

func TestHTTPServerLifecycleSSECancelAndErrors(t *testing.T) {
	proto := &testProtocol{
		slowStarted: make(chan struct{}),
		normalReply: "hello over http sse",
	}
	srv := newTestAgentServer(t, proto)
	ts := httptest.NewServer(NewHandler(srv))
	defer ts.Close()
	client := ts.Client()

	// 1. POST /sessions -> 201 Created.
	resp, body := doJSONRequest(t, client, http.MethodPost, ts.URL+"/sessions", map[string]any{
		"sessionId": "http-sess-1",
		"profileId": "assistant",
		"metadata":  map[string]any{"source": "http-test"},
	})
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("POST /sessions status = %d, want 201; body=%s", resp.StatusCode, body)
	}
	var createdView map[string]any
	if err := json.Unmarshal(body, &createdView); err != nil {
		t.Fatalf("decode POST /sessions response: %v", err)
	}
	if createdView["sessionId"] != "http-sess-1" {
		t.Fatalf("created sessionId = %v, want %q", createdView["sessionId"], "http-sess-1")
	}

	// 2. GET /sessions -> 200 OK with summaries list.
	resp, body = doJSONRequest(t, client, http.MethodGet, ts.URL+"/sessions", nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /sessions status = %d, want 200; body=%s", resp.StatusCode, body)
	}
	var listResp struct {
		Sessions []solarisagent.SessionSummary `json:"sessions"`
	}
	if err := json.Unmarshal(body, &listResp); err != nil {
		t.Fatalf("decode GET /sessions response: %v", err)
	}
	if len(listResp.Sessions) != 1 || listResp.Sessions[0].SessionID != "http-sess-1" ||
		listResp.Sessions[0].Status != solarisagent.SessionSummaryStatusOK || !listResp.Sessions[0].IsOpen {
		t.Fatalf("unexpected GET /sessions summaries: %+v", listResp.Sessions)
	}

	// 3. Subscribe to GET /sessions/{id}/watch SSE stream and receive initial snapshot.
	watchCtx, cancelWatch := context.WithCancel(t.Context())
	watchReq, err := http.NewRequestWithContext(watchCtx, http.MethodGet, ts.URL+"/sessions/http-sess-1/watch", nil)
	if err != nil {
		t.Fatalf("build watch request: %v", err)
	}
	watchResp, err := client.Do(watchReq)
	if err != nil {
		t.Fatalf("GET /sessions/http-sess-1/watch failed: %v", err)
	}
	if watchResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /watch status = %d, want 200", watchResp.StatusCode)
	}
	if ct := watchResp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
		t.Fatalf("GET /watch Content-Type = %q, want text/event-stream", ct)
	}
	frames, _ := startSSEReader(watchResp)
	snapFrame := waitForSSEEvent(t, frames, solarisagent.WatchEventTypeSnapshot, 5*time.Second)
	if snapFrame.Data["type"] != solarisagent.WatchEventTypeSnapshot {
		t.Fatalf("unexpected snapshot SSE payload: %+v", snapFrame.Data)
	}

	// 4. POST /sessions/{id}/submit -> 202 Accepted + live SSE events through turn_completed.
	resp, body = doJSONRequest(t, client, http.MethodPost, ts.URL+"/sessions/http-sess-1/submit", map[string]any{
		"text":      "say hi",
		"requestId": "req-http-1",
	})
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("POST /submit status = %d, want 202; body=%s", resp.StatusCode, body)
	}
	var submitReceipt solarisagent.DirectiveResult
	if err := json.Unmarshal(body, &submitReceipt); err != nil {
		t.Fatalf("decode submit receipt: %v", err)
	}
	if !submitReceipt.Accepted || submitReceipt.RequestID != "req-http-1" {
		t.Fatalf("unexpected submit receipt: %+v", submitReceipt)
	}

	var sawTurnStarted, sawDelta, sawCompleted bool
	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	for !sawCompleted {
		select {
		case frame, ok := <-frames:
			if !ok {
				t.Fatalf("SSE stream closed before turn_completed")
			}
			switch frame.Event {
			case solarisagent.WatchEventTypeTurnStarted:
				sawTurnStarted = true
			case solarisagent.WatchEventTypeDelta:
				if frame.Data["text"] == "hello over http sse" {
					sawDelta = true
				}
			case solarisagent.WatchEventTypeTurnCompleted:
				sawCompleted = true
			}
		case <-deadline.C:
			t.Fatalf("timed out waiting for SSE turn lifecycle events (started=%v delta=%v completed=%v)",
				sawTurnStarted, sawDelta, sawCompleted)
		}
	}
	if !sawTurnStarted || !sawDelta {
		t.Fatalf("missing expected SSE events: started=%v delta=%v completed=%v",
			sawTurnStarted, sawDelta, sawCompleted)
	}

	// 5. GET /sessions/{id} -> 200 OK lock-free session inspection reflects committed state.
	resp, body = doJSONRequest(t, client, http.MethodGet, ts.URL+"/sessions/http-sess-1", nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /sessions/{id} status = %d, want 200; body=%s", resp.StatusCode, body)
	}
	var inspectView solarisagent.InspectorSessionView
	if err := json.Unmarshal(body, &inspectView); err != nil {
		t.Fatalf("decode inspect view: %v", err)
	}
	if inspectView.SessionID != "http-sess-1" ||
		inspectView.SchemaVersion != solarisagent.SessionSchemaVersion ||
		inspectView.CommitSeq == 0 {
		t.Fatalf("unexpected inspect view: %+v", inspectView)
	}

	// 6. POST /sessions/{id}/cancel stops a second in-flight blocking turn cleanly.
	resp, body = doJSONRequest(t, client, http.MethodPost, ts.URL+"/sessions/http-sess-1/submit", map[string]any{
		"text":      "start slow turn",
		"requestId": "req-http-2",
	})
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("POST /submit (slow) status = %d, want 202; body=%s", resp.StatusCode, body)
	}
	select {
	case <-proto.slowStarted:
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for slow model stream to start")
	}

	// Verify DELETE on an active session maps 409 session-busy with structured JSON body.
	resp, body = doJSONRequest(t, client, http.MethodDelete, ts.URL+"/sessions/http-sess-1", nil)
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("DELETE busy session status = %d, want 409; body=%s", resp.StatusCode, body)
	}
	var busyErr errorResponse
	if err := json.Unmarshal(body, &busyErr); err != nil {
		t.Fatalf("decode busy error body: %v", err)
	}
	if busyErr.Code != "session-busy" || busyErr.Message == "" {
		t.Fatalf("unexpected busy error body: %+v", busyErr)
	}

	resp, body = doJSONRequest(t, client, http.MethodPost, ts.URL+"/sessions/http-sess-1/cancel", map[string]any{
		"requestId": "req-cancel-1",
	})
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("POST /cancel status = %d, want 202; body=%s", resp.StatusCode, body)
	}
	var cancelReceipt solarisagent.DirectiveResult
	if err := json.Unmarshal(body, &cancelReceipt); err != nil {
		t.Fatalf("decode cancel receipt: %v", err)
	}
	if !cancelReceipt.Accepted || cancelReceipt.Control != solarisagent.DirectiveCancel {
		t.Fatalf("unexpected cancel receipt: %+v", cancelReceipt)
	}
	waitForSSEEvent(t, frames, solarisagent.WatchEventTypeTurnCancelled, 5*time.Second)

	// Close SSE watch stream cleanly before deleting session.
	cancelWatch()
	_ = watchResp.Body.Close()
	for range frames {
	}

	// Wait for the live session to settle idle before deleting it.
	liveSess, err := srv.OpenSession(t.Context(), "http-sess-1", solarisagent.OpenSessionOptions{})
	if err != nil {
		t.Fatalf("OpenSession before delete: %v", err)
	}
	if err := liveSess.WhenIdle(t.Context()); err != nil {
		t.Fatalf("Session.WhenIdle before delete: %v", err)
	}

	// 7. DELETE /sessions/{id} -> 204 No Content.
	resp, body = doJSONRequest(t, client, http.MethodDelete, ts.URL+"/sessions/http-sess-1", nil)
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("DELETE /sessions/{id} status = %d, want 204; body=%s", resp.StatusCode, body)
	}

	// 8. Structured 404 JSON error mapping on deleted / missing session.
	for _, tc := range []struct {
		name   string
		method string
		path   string
		body   any
	}{
		{name: "inspect deleted", method: http.MethodGet, path: "/sessions/http-sess-1"},
		{name: "inspect missing", method: http.MethodGet, path: "/sessions/no-such-session"},
		{name: "submit missing", method: http.MethodPost, path: "/sessions/no-such-session/submit", body: map[string]any{"text": "hi"}},
		{name: "watch missing", method: http.MethodGet, path: "/sessions/no-such-session/watch"},
		{name: "delete missing", method: http.MethodDelete, path: "/sessions/no-such-session"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			resp, body := doJSONRequest(t, client, tc.method, ts.URL+tc.path, tc.body)
			if resp.StatusCode != http.StatusNotFound {
				t.Fatalf("%s status = %d, want 404; body=%s", tc.name, resp.StatusCode, body)
			}
			var errBody errorResponse
			if err := json.Unmarshal(body, &errBody); err != nil {
				t.Fatalf("%s decode error body: %v (raw=%s)", tc.name, err, body)
			}
			if errBody.Code != "session-not-found" || errBody.Message == "" {
				t.Fatalf("%s unexpected error body: %+v", tc.name, errBody)
			}
			if errBody.Details == nil || errBody.Details["sessionId"] == nil {
				t.Fatalf("%s expected details.sessionId in error body, got %+v", tc.name, errBody)
			}
		})
	}

	// 9. Structured 400 JSON error mapping on missing submit text.
	resp, body = doJSONRequest(t, client, http.MethodPost, ts.URL+"/sessions/no-such-session/submit", map[string]any{
		"text": "   ",
	})
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("POST /submit blank text status = %d, want 400; body=%s", resp.StatusCode, body)
	}
	var badReqErr errorResponse
	if err := json.Unmarshal(body, &badReqErr); err != nil {
		t.Fatalf("decode 400 error body: %v", err)
	}
	if badReqErr.Code != "invalid-input" || badReqErr.Details["field"] != "text" {
		t.Fatalf("unexpected 400 error body: %+v", badReqErr)
	}
}
