package wire

import (
	"context"
	"encoding/json"
	stderrors "errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/LordCasser/solaris-agent/go/internal/errors"
)

type noopSSEDecoder struct{}

func (noopSSEDecoder) Push(_ SSEEvent, _ *[]ModelEvent) *DecoderError { return nil }
func (noopSSEDecoder) Finish(_ *[]ModelEvent) *DecoderError           { return nil }

type recordingSSEDecoder struct{}

func (recordingSSEDecoder) Push(ev SSEEvent, out *[]ModelEvent) *DecoderError {
	if strings.HasPrefix(ev.Data, "usage:") {
		n := uint64(42)
		*out = append(*out, ModelEvent{
			Kind:       EventUsage,
			BlockIndex: -1,
			Usage:      &Usage{Input: &n},
		})
		return nil
	}
	*out = append(*out, ModelEvent{
		Kind:       EventTextDelta,
		Text:       ev.Data,
		BlockIndex: 0,
	})
	return nil
}

func (recordingSSEDecoder) Finish(_ *[]ModelEvent) *DecoderError { return nil }

type dataAndErrReader struct {
	payload []byte
	err     error
	done    bool
	closed  bool
}

func (r *dataAndErrReader) Read(p []byte) (int, error) {
	if r.done {
		return 0, r.err
	}
	r.done = true
	n := copy(p, r.payload)
	return n, r.err
}

func (r *dataAndErrReader) Close() error {
	r.closed = true
	return nil
}

func TestP2_2_SSEModelStreamConcurrentNextAndCloseRace(t *testing.T) {
	for range 25 {
		pr, pw := io.Pipe()
		reqCtx, cancelReq := context.WithCancelCause(t.Context())
		opened := &OpenedSSEResponse{
			Response:  &http.Response{Body: pr},
			ReqCtx:    reqCtx,
			CancelReq: cancelReq,
			Started:   time.Now(),
		}
		stream := RunSSEStream(opened, 64*1024, 5_000, noopSSEDecoder{})

		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			for {
				_, err := stream.Next(t.Context())
				if err != nil {
					return
				}
			}
		}()
		go func() {
			defer wg.Done()
			_, _ = pw.Write([]byte("data: hello\n\n"))
			_ = stream.Close()
			_ = pw.Close()
		}()
		wg.Wait()
		_ = stream.Close()
		cancelReq(nil)
	}
}

func TestD_P1_1_SSEModelStreamDrainsQueuedEventsOnDataPlusReadError(t *testing.T) {
	t.Run("TransportReadErrorDrainsQueuedEventsFirst", func(t *testing.T) {
		body := &dataAndErrReader{
			payload: []byte("data: hello\n\ndata: usage:42\n\n"),
			err:     io.ErrUnexpectedEOF,
		}
		reqCtx, cancelReq := context.WithCancelCause(t.Context())
		defer cancelReq(nil)
		stream := RunSSEStream(&OpenedSSEResponse{
			Response:  &http.Response{Body: body},
			ReqCtx:    reqCtx,
			CancelReq: cancelReq,
			Started:   time.Now(),
		}, 64*1024, 5_000, recordingSSEDecoder{})
		defer stream.Close()

		ev1, err := stream.Next(t.Context())
		if err != nil || ev1.Kind != EventTextDelta || ev1.Text != "hello" {
			t.Fatalf("expected queued text delta first, got ev=%+v err=%v", ev1, err)
		}
		ev2, err := stream.Next(t.Context())
		if err != nil || ev2.Kind != EventUsage || ev2.Usage == nil || ev2.Usage.Input == nil || *ev2.Usage.Input != 42 {
			t.Fatalf("expected queued usage second, got ev=%+v err=%v", ev2, err)
		}
		_, err = stream.Next(t.Context())
		me, ok := errors.AsModelError(err)
		if !ok || me.Code != "transport" || !me.Retryable {
			t.Fatalf("expected retryable transport after draining queue, got %v", err)
		}
		if !body.closed {
			t.Fatal("expected body to be closed")
		}
	})

	t.Run("ParentCancelWinsOverIdleCauseAndStillDrainsQueuedEvents", func(t *testing.T) {
		parentCtx, cancelParent := context.WithCancel(t.Context())
		reqCtx, cancelReq := context.WithCancelCause(parentCtx)
		defer cancelReq(nil)

		body := &dataAndErrReader{
			payload: []byte("data: usage:42\n\n"),
			err:     context.Canceled,
		}
		stream := RunSSEStream(&OpenedSSEResponse{
			Response:  &http.Response{Body: body},
			ReqCtx:    reqCtx,
			CancelReq: cancelReq,
			Started:   time.Now(),
		}, 64*1024, 5_000, recordingSSEDecoder{})
		defer stream.Close()

		// Wrap body so it cancels both reqCtx (idle cause) and parentCtx during Read while returning n > 0.
		dualBody := &funcReadCloser{
			readFn: func(p []byte) (int, error) {
				n := copy(p, []byte("data: usage:42\n\n"))
				cancelReq(errInternalIdleTimeout)
				cancelParent()
				return n, context.Canceled
			},
		}
		stream2 := RunSSEStream(&OpenedSSEResponse{
			Response:  &http.Response{Body: dualBody},
			ReqCtx:    reqCtx,
			CancelReq: cancelReq,
			Started:   time.Now(),
		}, 64*1024, 5_000, recordingSSEDecoder{})
		defer stream2.Close()

		ev, err := stream2.Next(parentCtx)
		if err != nil || ev.Kind != EventUsage || ev.Usage == nil || *ev.Usage.Input != 42 {
			t.Fatalf("expected drained usage event before cancel error, got ev=%+v err=%v", ev, err)
		}
		_, err = stream2.Next(parentCtx)
		if !stderrors.Is(err, context.Canceled) {
			t.Fatalf("expected parent context.Canceled to preempt idle timeout, got %v", err)
		}
		_ = body
	})
}

type funcReadCloser struct {
	readFn func([]byte) (int, error)
}

func (f *funcReadCloser) Read(p []byte) (int, error) { return f.readFn(p) }
func (f *funcReadCloser) Close() error               { return nil }

func TestD_P1_2_OpenSSEResponseBodyIdleTimeoutAndPreemption(t *testing.T) {
	t.Run("Non2xxStallingBodyHitsStreamIdleTimeout", func(t *testing.T) {
		release := make(chan struct{})
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadRequest)
			_, _ = io.WriteString(w, `{"error":`)
			if fl, ok := w.(http.Flusher); ok {
				fl.Flush()
			}
			select {
			case <-release:
			case <-r.Context().Done():
			}
		}))
		defer func() {
			close(release)
			srv.Close()
		}()

		_, err := OpenSSEResponse(t.Context(), srv.Client(), ModelRequest{
			Provider: map[string]any{
				"id":      "p",
				"type":    "chat-completions",
				"baseUrl": srv.URL,
				"auth":    map[string]any{"scheme": "bearer"},
			},
			Credential:          "tok",
			StreamIdleTimeoutMS: 60,
		}, "chat/completions", nil, map[string]any{"model": "m"})
		me, ok := errors.AsModelError(err)
		if !ok || me.Code != "stream-idle-timeout" || !me.Retryable {
			t.Fatalf("expected retryable stream-idle-timeout on stalled non-2xx body, got %+v", err)
		}
	})

	t.Run("Non2xxStallingBodyParentCancelPreemptsStatus", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		release := make(chan struct{})
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = io.WriteString(w, `{"error":`)
			if fl, ok := w.(http.Flusher); ok {
				fl.Flush()
			}
			time.Sleep(25 * time.Millisecond)
			cancel()
			select {
			case <-release:
			case <-r.Context().Done():
			}
		}))
		defer func() {
			close(release)
			srv.Close()
		}()

		_, err := OpenSSEResponse(ctx, srv.Client(), ModelRequest{
			Provider: map[string]any{
				"id":      "p",
				"type":    "chat-completions",
				"baseUrl": srv.URL,
				"auth":    map[string]any{"scheme": "bearer"},
			},
			Credential:          "tok",
			StreamIdleTimeoutMS: 2_000,
		}, "chat/completions", nil, map[string]any{"model": "m"})
		if !stderrors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled on canceled non-2xx body read, got %+v", err)
		}
	})

	t.Run("Non2xxSlowChunkedBodyResetsIdleTimerAndClassifiesOverflow", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadRequest)
			fl, _ := w.(http.Flusher)
			chunks := []string{`{"error":{`, `"type":"invalid_request_error",`, `"message":"prompt is too long"}}`}
			for _, c := range chunks {
				time.Sleep(35 * time.Millisecond)
				_, _ = io.WriteString(w, c)
				if fl != nil {
					fl.Flush()
				}
			}
		}))
		defer srv.Close()

		_, err := OpenSSEResponse(t.Context(), srv.Client(), ModelRequest{
			Provider: map[string]any{
				"id":      "p",
				"type":    "chat-completions",
				"baseUrl": srv.URL,
				"auth":    map[string]any{"scheme": "bearer"},
			},
			Credential:          "tok",
			StreamIdleTimeoutMS: 90,
		}, "chat/completions", nil, map[string]any{"model": "m"})
		me, ok := errors.AsModelError(err)
		if !ok || me.Code != "context-overflow" {
			t.Fatalf("expected context-overflow after chunked idle reset, got %+v", err)
		}
	})

	t.Run("2xxNonSSEStallingBodyHitsStreamIdleTimeout", func(t *testing.T) {
		release := make(chan struct{})
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, `{"error":`)
			if fl, ok := w.(http.Flusher); ok {
				fl.Flush()
			}
			select {
			case <-release:
			case <-r.Context().Done():
			}
		}))
		defer func() {
			close(release)
			srv.Close()
		}()

		_, err := OpenSSEResponse(t.Context(), srv.Client(), ModelRequest{
			Provider: map[string]any{
				"id":      "p",
				"type":    "chat-completions",
				"baseUrl": srv.URL,
				"auth":    map[string]any{"scheme": "bearer"},
			},
			Credential:          "tok",
			StreamIdleTimeoutMS: 60,
		}, "chat/completions", nil, map[string]any{"model": "m"})
		me, ok := errors.AsModelError(err)
		if !ok || me.Code != "stream-idle-timeout" || !me.Retryable {
			t.Fatalf("expected retryable stream-idle-timeout on stalled 2xx non-SSE body, got %+v", err)
		}
	})

	t.Run("2xxNonSSEStallingBodyParentCancelPreemptsTransport", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		release := make(chan struct{})
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, `{"error":`)
			if fl, ok := w.(http.Flusher); ok {
				fl.Flush()
			}
			time.Sleep(25 * time.Millisecond)
			cancel()
			select {
			case <-release:
			case <-r.Context().Done():
			}
		}))
		defer func() {
			close(release)
			srv.Close()
		}()

		_, err := OpenSSEResponse(ctx, srv.Client(), ModelRequest{
			Provider: map[string]any{
				"id":      "p",
				"type":    "chat-completions",
				"baseUrl": srv.URL,
				"auth":    map[string]any{"scheme": "bearer"},
			},
			Credential:          "tok",
			StreamIdleTimeoutMS: 2_000,
		}, "chat/completions", nil, map[string]any{"model": "m"})
		if !stderrors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled on canceled 2xx non-SSE body read, got %+v", err)
		}
	})

	t.Run("DoErrParentCancelPreemptsIdleTimeout", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		rt := roundTripFunc(func(req *http.Request) (*http.Response, error) {
			// Wait until the idle timer cancels req.Context(), then cancel parent ctx too before returning.
			<-req.Context().Done()
			cancel()
			return nil, req.Context().Err()
		})
		client := &http.Client{Transport: rt}
		_, err := OpenSSEResponse(ctx, client, ModelRequest{
			Provider: map[string]any{
				"id":      "p",
				"type":    "chat-completions",
				"baseUrl": "http://127.0.0.1:1",
				"auth":    map[string]any{"scheme": "bearer"},
			},
			Credential:          "tok",
			StreamIdleTimeoutMS: 20,
		}, "chat/completions", nil, map[string]any{"model": "m"})
		if !stderrors.Is(err, context.Canceled) {
			t.Fatalf("expected parent context.Canceled to beat idle timeout on DoErr, got %+v", err)
		}
	})
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

type countingReadCloser struct {
	data  []byte
	reads atomic.Int64
}

func (c *countingReadCloser) Read(p []byte) (int, error) {
	c.reads.Add(1)
	if len(c.data) == 0 {
		return 0, io.EOF
	}
	n := copy(p, c.data)
	c.data = c.data[n:]
	return n, nil
}

func (c *countingReadCloser) Close() error { return nil }

func TestV1_1_0_UpstreamDiagnosticsAndOverflowParity(t *testing.T) {
	t.Run("HTTPNon2xxAllClassesAndPlainTextVsHTMLAnd407ZeroRead", func(t *testing.T) {
		midMsg := "Bearer sk-raw-secret https://internal.example.com/v1 " + strings.Repeat("x", 1500)
		overEmoji := "Bearer sk-live " + strings.Repeat("🚀", 1100) // > 4096 bytes, 4-byte runes

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/http400-schema/chat/completions":
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusBadRequest)
				_ = json.NewEncoder(w).Encode(map[string]any{
					"error": map[string]any{
						"type":    "invalid_request_error",
						"code":    "invalid_schema",
						"message": "  " + midMsg + "  ",
					},
				})
			case "/http400-detail/chat/completions":
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusBadRequest)
				_, _ = io.WriteString(w, `{"message":"   ","detail":"FastAPI validation detail"}`)
			case "/http400-overflow-lower/chat/completions":
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusBadRequest)
				_, _ = io.WriteString(w, `{"error":{"type":"invalid_request","message":"prompt is too long: 150000 tokens > 128000 maximum"}}`)
			case "/http400-overflow-upper/chat/completions":
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusBadRequest)
				_, _ = io.WriteString(w, `{"error":{"type":"INVALID_REQUEST","message":"prompt is too long: 150000 tokens > 128000 maximum"}}`)
			case "/http400-num422/chat/completions":
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusBadRequest)
				_, _ = io.WriteString(w, `{"error":{"code":422,"message":"prompt is too long: 150000 tokens > 128000 maximum"}}`)
			case "/http401/chat/completions":
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusUnauthorized)
				_, _ = io.WriteString(w, `{"error":{"type":"authentication_error","code":"invalid_api_key","message":"bad key sk-123"}}`)
			case "/http403/chat/completions":
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusForbidden)
				_, _ = io.WriteString(w, `{"error":{"type":"permission_error","message":"org disabled"}}`)
			case "/http429/chat/completions":
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set("Retry-After", "2")
				w.WriteHeader(http.StatusTooManyRequests)
				_, _ = io.WriteString(w, `{"error":{"type":"rate_limit_error","message":"rpm exceeded"}}`)
			case "/http502-json/chat/completions":
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusBadGateway)
				_ = json.NewEncoder(w).Encode(map[string]any{
					"error": map[string]any{
						"type":    "bad_gateway",
						"message": overEmoji,
					},
				})
			case "/http502-plain/chat/completions":
				w.Header().Set("Content-Type", "text/plain")
				w.WriteHeader(http.StatusBadGateway)
				_, _ = io.WriteString(w, "  upstream connect error before headers  ")
			case "/http502-doctype/chat/completions":
				w.Header().Set("Content-Type", "text/html")
				w.WriteHeader(http.StatusBadGateway)
				_, _ = io.WriteString(w, "  <!DOCTYPE html><html><body>502 Bad Gateway</body></html>")
			case "/http502-html/chat/completions":
				w.Header().Set("Content-Type", "text/html")
				w.WriteHeader(http.StatusBadGateway)
				_, _ = io.WriteString(w, "\n<HTML><head><title>Error</title></head></html>")
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		}))
		defer srv.Close()

		call := func(path string) *errors.ModelError {
			t.Helper()
			_, err := OpenSSEResponse(t.Context(), srv.Client(), ModelRequest{
				Provider: map[string]any{
					"id":      "p",
					"type":    "chat-completions",
					"baseUrl": srv.URL + path,
					"auth":    map[string]any{"scheme": "bearer"},
				},
				Credential: "tok",
			}, "chat/completions", nil, map[string]any{"model": "m"})
			me, ok := errors.AsModelError(err)
			if !ok {
				t.Fatalf("%s: expected *errors.ModelError, got %T (%v)", path, err, err)
			}
			return me
		}

		// HTTP 400 invalid-request with 1500+ byte message between 512 and 4096 preserved intact & unredacted.
		me := call("/http400-schema")
		up, _ := me.Details["upstream"].(map[string]any)
		if me.Code != "invalid-request" || me.Retryable || me.Details["status"] != uint64(400) ||
			up["type"] != "invalid_request_error" || up["code"] != "invalid_schema" || up["message"] != midMsg {
			t.Fatalf("unexpected /http400-schema: %+v details=%#v", me, me.Details)
		}

		// HTTP 400 detail fallback when message is whitespace-only.
		me = call("/http400-detail")
		up, _ = me.Details["upstream"].(map[string]any)
		if me.Code != "invalid-request" || me.Details["status"] != uint64(400) || up["message"] != "FastAPI validation detail" {
			t.Fatalf("unexpected /http400-detail: %#v", me.Details)
		}

		// HTTP 400 invalid_request & INVALID_REQUEST + overflow phrase -> context-overflow with status 400 + upstream (zero retryAfterMs/transport).
		for _, tc := range []struct {
			path     string
			wantType string
		}{
			{"/http400-overflow-lower", "invalid_request"},
			{"/http400-overflow-upper", "INVALID_REQUEST"},
		} {
			me = call(tc.path)
			up, _ = me.Details["upstream"].(map[string]any)
			if me.Code != "context-overflow" || me.Retryable || me.RetryAfterMS != nil ||
				me.Details["status"] != uint64(400) || me.Details["retryAfterMs"] != nil || me.Details["transport"] != nil ||
				up["type"] != tc.wantType || !strings.Contains(up["message"].(string), "prompt is too long") {
				t.Fatalf("unexpected %s: %+v details=%#v", tc.path, me, me.Details)
			}
		}

		// Numeric code 422 rejected from context-overflow -> invalid-request with status 400, no numeric upstream.code.
		me = call("/http400-num422")
		up, _ = me.Details["upstream"].(map[string]any)
		if me.Code != "invalid-request" || me.Details["status"] != uint64(400) || up["code"] != nil || up["message"] == nil {
			t.Fatalf("unexpected /http400-num422: %+v details=%#v", me, me.Details)
		}

		// HTTP 401 & 403 -> model-auth with status + upstream.
		me = call("/http401")
		up, _ = me.Details["upstream"].(map[string]any)
		if me.Code != "model-auth" || me.Details["status"] != uint64(401) || up["type"] != "authentication_error" || up["code"] != "invalid_api_key" || up["message"] != "bad key sk-123" {
			t.Fatalf("unexpected /http401: %#v", me.Details)
		}
		me = call("/http403")
		up, _ = me.Details["upstream"].(map[string]any)
		if me.Code != "model-auth" || me.Details["status"] != uint64(403) || up["type"] != "permission_error" || up["message"] != "org disabled" {
			t.Fatalf("unexpected /http403: %#v", me.Details)
		}

		// HTTP 429 -> rate-limit with status + retryAfterMs + upstream.
		me = call("/http429")
		up, _ = me.Details["upstream"].(map[string]any)
		if me.Code != "rate-limit" || !me.Retryable || me.Details["status"] != uint64(429) || me.Details["retryAfterMs"] != uint64(2000) ||
			up["type"] != "rate_limit_error" || up["message"] != "rpm exceeded" {
			t.Fatalf("unexpected /http429: %#v", me.Details)
		}

		// HTTP 502 JSON > 4096 bytes multi-byte emoji -> transport http-response-5xx + truncated valid UTF-8 upstream.message.
		me = call("/http502-json")
		tr, _ := me.Details["transport"].(map[string]any)
		up, _ = me.Details["upstream"].(map[string]any)
		msg502, _ := up["message"].(string)
		if me.Code != "transport" || !me.Retryable || tr["source"] != "http-response-5xx" || tr["status"] != uint64(502) ||
			up["type"] != "bad_gateway" || !utf8.ValidString(msg502) || len(msg502) > errors.MaxUpstreamMessageBytes || !strings.HasPrefix(msg502, "Bearer sk-live 🚀") {
			t.Fatalf("unexpected /http502-json: tr=%#v up=%#v len=%d", tr, up, len(msg502))
		}

		// Non-JSON plain-text vs HTML skip.
		me = call("/http502-plain")
		up, _ = me.Details["upstream"].(map[string]any)
		if me.Code != "transport" || up["message"] != "upstream connect error before headers" {
			t.Fatalf("unexpected /http502-plain: %#v", me.Details)
		}
		for _, htmlPath := range []string{"/http502-doctype", "/http502-html"} {
			me = call(htmlPath)
			if me.Code != "transport" || me.Details["upstream"] != nil {
				t.Fatalf("%s must skip raw HTML upstream message, got %#v", htmlPath, me.Details)
			}
		}

		// HTTP 407 fast-return: ZERO body read AND ZERO details.
		bodySpy := &countingReadCloser{data: []byte(`{"error":{"type":"proxy_auth","message":"should never be read"}}`)}
		client407 := &http.Client{
			Transport: roundTripFunc(func(_ *http.Request) (*http.Response, error) {
				return &http.Response{
					StatusCode: http.StatusProxyAuthRequired,
					Header:     http.Header{"Content-Type": []string{"application/json"}},
					Body:       bodySpy,
				}, nil
			}),
		}
		_, err407 := OpenSSEResponse(t.Context(), client407, ModelRequest{
			Provider: map[string]any{
				"id":      "p",
				"type":    "chat-completions",
				"baseUrl": "http://127.0.0.1:1",
				"auth":    map[string]any{"scheme": "bearer"},
			},
			Credential: "tok",
		}, "chat/completions", nil, map[string]any{"model": "m"})
		me407, ok := errors.AsModelError(err407)
		if !ok || me407.Code != "invalid-request" || me407.Retryable || me407.Details != nil || bodySpy.reads.Load() != 0 {
			t.Fatalf("HTTP 407 invariant broken: me=%+v reads=%d", me407, bodySpy.reads.Load())
		}
	})

	t.Run("NonSSEAndSSEAllErrorClassesAndMultiByteTruncation", func(t *testing.T) {
		now := time.Now()
		midMsg := strings.Repeat("测", 500)                         // 1500 UTF-8 bytes (between 512 and 4096 -> intact!)
		overCJK := "sk-raw-" + strings.Repeat("汉", 1500) + "🚀tail" // > 4500 bytes -> truncated <= 4096

		// 2xx non-SSE: transport, context-overflow (invalid_request), model-auth (embedded 401),
		// rate-limit (embedded 429), model-error (api_error with >4096 CJK), invalid-request (flat envelope).
		nonSSE := func(payload map[string]any) *errors.ModelError {
			raw, err := json.Marshal(payload)
			if err != nil {
				t.Fatalf("marshal: %v", err)
			}
			return ClassifyNonSSEError(200, raw, false, now, uint64(len(raw)))
		}

		me := nonSSE(map[string]any{"error": map[string]any{"type": "overloaded_error", "message": midMsg}})
		if me.Code != "transport" || me.Details["transport"].(map[string]any)["source"] != "non-sse-error-token" ||
			me.Details["upstream"].(map[string]any)["message"] != midMsg {
			t.Fatalf("non-SSE transport failed: %#v", me.Details)
		}

		me = nonSSE(map[string]any{"error": map[string]any{"type": "invalid_request", "message": "prompt is too long"}})
		if me.Code != "context-overflow" || me.Details["upstream"].(map[string]any)["type"] != "invalid_request" ||
			me.Details["upstream"].(map[string]any)["message"] != "prompt is too long" {
			t.Fatalf("non-SSE context-overflow failed: %+v details=%#v", me, me.Details)
		}

		me = nonSSE(map[string]any{"error": map[string]any{"code": 401, "message": "expired jwt"}})
		if me.Code != "model-auth" || me.Details["status"] != uint64(401) ||
			me.Details["upstream"].(map[string]any)["message"] != "expired jwt" || me.Details["upstream"].(map[string]any)["code"] != nil {
			t.Fatalf("non-SSE embedded 401 failed: %+v details=%#v", me, me.Details)
		}

		me = nonSSE(map[string]any{"error": map[string]any{"code": 429, "message": "too fast"}})
		if me.Code != "rate-limit" || me.Details["status"] != uint64(429) || me.Details["upstream"].(map[string]any)["message"] != "too fast" {
			t.Fatalf("non-SSE embedded 429 failed: %+v details=%#v", me, me.Details)
		}

		me = nonSSE(map[string]any{"error": map[string]any{"type": "api_error", "message": overCJK}})
		msg, _ := me.Details["upstream"].(map[string]any)["message"].(string)
		if me.Code != "model-error" || me.Details["upstream"].(map[string]any)["type"] != "api_error" ||
			!utf8.ValidString(msg) || len(msg) > errors.MaxUpstreamMessageBytes || !strings.HasPrefix(msg, "sk-raw-汉") {
			t.Fatalf("non-SSE model-error failed: %+v len=%d", me.Details, len(msg))
		}

		// Flat envelope: type=="error" skipped; code becomes upstream.type without duplicating upstream.code.
		me = nonSSE(map[string]any{"type": "error", "code": "invalid_schema", "detail": "bad flat schema"})
		upFlat, _ := me.Details["upstream"].(map[string]any)
		if me.Code != "invalid-request" || upFlat["type"] != "invalid_schema" || upFlat["code"] != nil || upFlat["message"] != "bad flat schema" {
			t.Fatalf("non-SSE flat invalid-request failed: %+v details=%#v", me, me.Details)
		}

		// SSE error frames: transport, context-overflow (INVALID_REQUEST), embedded 403/429/503, model-error >4096 CJK/emoji, numeric 404 rejected from overflow.
		me = ClassifySSEErrorFrame(map[string]any{"error": map[string]any{"type": "server_error", "message": "backend reset"}}, now, 128)
		if me.Code != "transport" || me.Details["transport"].(map[string]any)["source"] != "sse-error-token" ||
			me.Details["upstream"].(map[string]any)["type"] != "server_error" || me.Details["upstream"].(map[string]any)["message"] != "backend reset" {
			t.Fatalf("SSE transport failed: %#v", me.Details)
		}

		me = ClassifySSEErrorFrame(map[string]any{"error": map[string]any{"type": "INVALID_REQUEST", "message": "prompt is too long: 200000 tokens > 128000 maximum"}}, now, 128)
		if me.Code != "context-overflow" || me.Details["upstream"].(map[string]any)["type"] != "INVALID_REQUEST" {
			t.Fatalf("SSE INVALID_REQUEST overflow failed: %+v details=%#v", me, me.Details)
		}

		me = ClassifySSEErrorFrame(map[string]any{"error": map[string]any{"code": 403, "message": "forbidden key"}}, now, 128)
		if me.Code != "model-auth" || me.Details["status"] != uint64(403) || me.Details["upstream"].(map[string]any)["message"] != "forbidden key" {
			t.Fatalf("SSE embedded 403 failed: %+v details=%#v", me, me.Details)
		}

		me = ClassifySSEErrorFrame(map[string]any{"error": map[string]any{"code": 429, "message": "burst limit"}}, now, 128)
		if me.Code != "rate-limit" || me.Details["status"] != uint64(429) || me.Details["upstream"].(map[string]any)["message"] != "burst limit" {
			t.Fatalf("SSE embedded 429 failed: %+v details=%#v", me, me.Details)
		}

		me = ClassifySSEErrorFrame(map[string]any{"error": map[string]any{"code": 503, "message": "maint window"}}, now, 128)
		if me.Code != "transport" || me.Details["transport"].(map[string]any)["source"] != "sse-embedded-status" ||
			me.Details["transport"].(map[string]any)["status"] != uint64(503) || me.Details["upstream"].(map[string]any)["message"] != "maint window" {
			t.Fatalf("SSE embedded 503 failed: %+v details=%#v", me, me.Details)
		}

		me = ClassifySSEErrorFrame(map[string]any{"error": map[string]any{"type": "api_error", "code": "output_budget", "message": overCJK}}, now, 128)
		upSSE, _ := me.Details["upstream"].(map[string]any)
		sseMsg, _ := upSSE["message"].(string)
		if me.Code != "model-error" || upSSE["type"] != "api_error" || upSSE["code"] != "output_budget" ||
			!utf8.ValidString(sseMsg) || len(sseMsg) > errors.MaxUpstreamMessageBytes || !strings.HasPrefix(sseMsg, "sk-raw-汉") {
			t.Fatalf("SSE model-error truncation failed: %#v len=%d", upSSE, len(sseMsg))
		}

		me = ClassifySSEErrorFrame(map[string]any{"error": map[string]any{"code": 404, "message": "prompt is too long"}}, now, 128)
		if me.Code != "model-error" || me.Details["upstream"].(map[string]any)["message"] != "prompt is too long" {
			t.Fatalf("SSE numeric 404 must not be context-overflow: %+v details=%#v", me, me.Details)
		}
	})
}

func TestNon2xxErrorBody64KiBCapAndJSONTruncationGuard(t *testing.T) {
	if NonOKErrorBodyLimit != 65_536 {
		t.Fatalf("NonOKErrorBodyLimit = %d, want 65536", NonOKErrorBodyLimit)
	}

	pad12K := strings.Repeat("x", 12*1024)
	pad70K := strings.Repeat("z", 70*1024)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/json-12k-overflow/chat/completions":
			w.Header().Set("Content-Type", "application/json; charset=utf-8")
			w.WriteHeader(http.StatusBadRequest)
			_, _ = io.WriteString(w, `{"padding":"`+pad12K+`","error":{"type":"invalid_request_error","message":"prompt is too long: 150000 tokens > 128000 maximum"}}`)
		case "/json-12k-schema/chat/completions":
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadRequest)
			_, _ = io.WriteString(w, `{"padding":"`+pad12K+`","error":{"type":"invalid_request_error","code":"invalid_schema","message":"missing required parameter foo"}}`)
		case "/json-70k-truncated-echo/chat/completions":
			w.Header().Set("Content-Type", "application/json; charset=utf-8")
			w.WriteHeader(http.StatusBadRequest)
			// Echoes overflow phrase in first few bytes, then exceeds 64 KiB cap so body is truncated!
			_, _ = io.WriteString(w, `{"error":{"type":"invalid_request_error","code":"invalid_schema","message":"prompt is too long in user echo","echo":"`+pad70K+`"}}`)
		case "/problem-json-malformed/chat/completions":
			w.Header().Set("Content-Type", "APPLICATION/PROBLEM+JSON; charset=utf-8")
			w.WriteHeader(http.StatusBadRequest)
			_, _ = io.WriteString(w, `{"detail":"prompt is too long: malformed json`)
		case "/text-json-prefix-truncated/chat/completions":
			w.Header().Set("Content-Type", "text/plain")
			w.WriteHeader(http.StatusBadRequest)
			_, _ = io.WriteString(w, `  {"error":{"message":"prompt is too long","echo":"`+pad70K+`"}}`)
		case "/plain-overflow/chat/completions":
			w.Header().Set("Content-Type", "text/plain; charset=utf-8")
			w.WriteHeader(http.StatusBadRequest)
			_, _ = io.WriteString(w, "prompt is too long: 200000 tokens > 128000 maximum")
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	call := func(prefix string) *errors.ModelError {
		t.Helper()
		_, err := OpenSSEResponse(t.Context(), srv.Client(), ModelRequest{
			Provider: map[string]any{
				"id":      "p",
				"type":    "chat-completions",
				"baseUrl": srv.URL + prefix,
				"auth":    map[string]any{"scheme": "bearer"},
			},
			Credential: "tok",
		}, "chat/completions", nil, map[string]any{"model": "m"})
		me, ok := errors.AsModelError(err)
		if !ok {
			t.Fatalf("%s expected *ModelError, got %v", prefix, err)
		}
		return me
	}

	// 1. > 8 KiB and <= 64 KiB valid JSON overflow -> parsed cleanly as context-overflow!
	me := call("/json-12k-overflow")
	up, _ := me.Details["upstream"].(map[string]any)
	if me.Code != "context-overflow" || me.Details["status"] != uint64(400) || up["type"] != "invalid_request_error" {
		t.Fatalf("12 KiB JSON overflow failed: code=%q details=%#v", me.Code, me.Details)
	}

	// 2. > 8 KiB and <= 64 KiB valid JSON non-overflow -> parsed cleanly with upstream.code!
	me = call("/json-12k-schema")
	up, _ = me.Details["upstream"].(map[string]any)
	if me.Code != "invalid-request" || up["code"] != "invalid_schema" || up["message"] != "missing required parameter foo" {
		t.Fatalf("12 KiB JSON schema failed: code=%q details=%#v", me.Code, me.Details)
	}

	// 3. > 64 KiB truncated application/json echoing overflow text -> NEVER plain-text fallback!
	for _, path := range []string{"/json-70k-truncated-echo", "/problem-json-malformed", "/text-json-prefix-truncated"} {
		me = call(path)
		if me.Code != "invalid-request" {
			t.Fatalf("%s MUST NOT misclassify truncated/malformed JSON as %q (details=%#v)", path, me.Code, me.Details)
		}
		if me.Details["status"] != uint64(400) || me.Details["upstream"] != nil {
			t.Fatalf("%s MUST keep status=400 and nil upstream, got %#v", path, me.Details)
		}
	}

	// 4. Genuine non-JSON, non-HTML plain text still classifies as context-overflow with upstream.message.
	me = call("/plain-overflow")
	up, _ = me.Details["upstream"].(map[string]any)
	if me.Code != "context-overflow" || up["message"] != "prompt is too long: 200000 tokens > 128000 maximum" {
		t.Fatalf("genuine plain-text overflow failed: code=%q details=%#v", me.Code, me.Details)
	}
}
