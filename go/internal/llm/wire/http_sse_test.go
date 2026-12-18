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

	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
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

func TestV1_4_0_Layer1a_SSEProviderProtocolErrorClassification(t *testing.T) {
	now := time.Now()

	// 1. All 4 structured SSE forms match exact "provider_protocol_error" -> retryable transport (sse-error-token).
	matchCases := []struct {
		name     string
		frame    map[string]any
		wantType string
		wantCode string
	}{
		{
			name:     "nested_type",
			frame:    map[string]any{"error": map[string]any{"type": "provider_protocol_error", "message": "Provider returned an invalid or incomplete event stream."}},
			wantType: "provider_protocol_error",
		},
		{
			name:     "nested_error_type",
			frame:    map[string]any{"error": map[string]any{"error_type": "provider_protocol_error", "message": "stream reset"}},
			wantType: "provider_protocol_error",
		},
		{
			name:     "nested_string_code",
			frame:    map[string]any{"error": map[string]any{"code": "provider_protocol_error", "message": "protocol error"}},
			wantCode: "provider_protocol_error",
		},
		{
			name:     "flat_envelope_skips_shell_type_error",
			frame:    map[string]any{"type": "error", "code": "provider_protocol_error", "message": "flat reset"},
			wantType: "provider_protocol_error",
		},
	}

	for _, tc := range matchCases {
		t.Run(tc.name, func(t *testing.T) {
			me := ClassifySSEErrorFrame(tc.frame, now, 256)
			if me.Code != "transport" || !me.Retryable {
				t.Fatalf("got code=%q retryable=%v, want transport/true", me.Code, me.Retryable)
			}
			tr, _ := me.Details["transport"].(map[string]any)
			if tr["source"] != "sse-error-token" || tr["bytes"] != uint64(256) {
				t.Fatalf("unexpected transport details: %#v", me.Details)
			}
			up, _ := me.Details["upstream"].(map[string]any)
			if tc.wantType != "" && up["type"] != tc.wantType {
				t.Fatalf("upstream.type = %v, want %q (details=%#v)", up["type"], tc.wantType, me.Details)
			}
			if tc.wantCode != "" && up["code"] != tc.wantCode {
				t.Fatalf("upstream.code = %v, want %q (details=%#v)", up["code"], tc.wantCode, me.Details)
			}
		})
	}

	// 2. Exclusions & precedence guards.
	t.Run("ProseOnlyDoesNotMatch", func(t *testing.T) {
		me := ClassifySSEErrorFrame(map[string]any{
			"error": map[string]any{
				"type":    "unknown_gateway_err",
				"message": "upstream reported provider_protocol_error during stream",
				"detail":  "provider_protocol_error",
			},
		}, now, 64)
		if me.Code != "model-error" || me.Retryable {
			t.Fatalf("prose mention must stay model-error, got code=%q retryable=%v", me.Code, me.Retryable)
		}
	})

	t.Run("ExplicitApiErrorTakesPrecedence", func(t *testing.T) {
		me := ClassifySSEErrorFrame(map[string]any{
			"error": map[string]any{
				"type": "api_error",
				"code": "provider_protocol_error",
			},
		}, now, 64)
		if me.Code != "model-error" || me.Retryable {
			t.Fatalf("explicit api_error must take precedence, got code=%q retryable=%v", me.Code, me.Retryable)
		}
	})

	t.Run("EmbeddedStatus401TakesPrecedence", func(t *testing.T) {
		me := ClassifySSEErrorFrame(map[string]any{
			"error": map[string]any{
				"type": "provider_protocol_error",
				"code": 401,
			},
		}, now, 64)
		if me.Code != "model-auth" || me.Retryable || me.Details["status"] != uint64(401) {
			t.Fatalf("embedded 401 must take precedence, got code=%q retryable=%v details=%#v", me.Code, me.Retryable, me.Details)
		}
	})

	t.Run("NonSSEHTTP200Unchanged", func(t *testing.T) {
		raw := []byte(`{"error":{"type":"provider_protocol_error","message":"non-sse"}}`)
		me := ClassifyNonSSEError(200, raw, false, now, uint64(len(raw)))
		if me.Code != "invalid-request" || me.Retryable {
			t.Fatalf("HTTP 200 non-SSE must stay invalid-request, got code=%q retryable=%v", me.Code, me.Retryable)
		}
	})

	t.Run("MalformedSSEJSONStaysInvalidStream", func(t *testing.T) {
		_, err := ParseJSONObjectFrame(`{"error":{"type":"provider_protocol_error"`)
		me, ok := errors.AsModelError(err)
		if !ok || me.Code != "invalid-stream" || me.Details["reason"] != "malformed-json" {
			t.Fatalf("malformed SSE JSON must stay invalid-stream/malformed-json, got %+v", err)
		}
	})
}

func TestV1_4_0_Layer1b_UpstreamRawErrorPassthrough(t *testing.T) {
	t.Run("HTTPNon2xx_FastAPI_HTML502_RetryAfter_RequestIDPriority_Truncation_And407", func(t *testing.T) {
		over70K := strings.Repeat("a", 70_000)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/fastapi/chat/completions":
				w.Header().Set("Content-Type", "application/json; charset=utf-8")
				w.Header().Set("Retry-After", "45")
				w.Header().Set("OpenAI-Request-Id", "openai-req-2")
				w.Header().Set("X-Request-Id", "x-req-1")
				w.WriteHeader(http.StatusBadRequest)
				_, _ = io.WriteString(w, `{"detail":[{"loc":["body","messages"],"msg":"bad field"}]}`)
			case "/html502/chat/completions":
				w.Header().Set("Content-Type", "text/html")
				w.Header().Set("Cf-Ray", "cf-ray-999")
				w.Header().Set("Retry-After", "12")
				w.WriteHeader(http.StatusBadGateway)
				_, _ = io.WriteString(w, "<!DOCTYPE html><html><body>502 Bad Gateway</body></html>")
			case "/trunc400/chat/completions":
				w.Header().Set("Content-Type", "text/plain")
				w.Header().Set("Anthropic-Request-Id", "anth-req-4")
				w.WriteHeader(http.StatusBadRequest)
				_, _ = io.WriteString(w, over70K)
			case "/nonsse200/chat/completions":
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set("Request-Id", "req-id-2")
				w.Header().Set("Retry-After", "5")
				w.WriteHeader(http.StatusOK)
				_, _ = io.WriteString(w, `{"error":{"type":"custom_gw","metadata":{"provider_name":"Bedrock"}}}`)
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
				t.Fatalf("%s: expected *ModelError, got %T (%v)", path, err, err)
			}
			return me
		}

		// FastAPI 400: Raw keeps detail array, x-request-id priority, Retry-After on non-429.
		me := call("/fastapi")
		if me.Code != "invalid-request" || me.Raw == nil || me.Raw.HTTPStatus == nil || *me.Raw.HTTPStatus != 400 {
			t.Fatalf("unexpected fastapi raw: %+v", me.Raw)
		}
		if me.Raw.RequestID != "x-req-1" || me.Raw.RetryAfter != "45" || !strings.HasPrefix(me.Raw.ContentType, "application/json") || me.Raw.Truncated {
			t.Fatalf("unexpected fastapi raw headers/trunc: %+v", me.Raw)
		}
		fastJSON, _ := me.Raw.JSON.(map[string]any)
		detailArr, _ := fastJSON["detail"].([]any)
		if len(detailArr) != 1 || detailArr[0].(map[string]any)["msg"] != "bad field" {
			t.Fatalf("expected unstripped FastAPI detail array in Raw.JSON, got %#v", me.Raw.JSON)
		}

		// HTML 502: Details has no upstream, Raw keeps full HTML body + cf-ray + Retry-After.
		me = call("/html502")
		if me.Code != "transport" || me.Details["upstream"] != nil || me.Raw == nil {
			t.Fatalf("unexpected html502: details=%#v raw=%+v", me.Details, me.Raw)
		}
		if *me.Raw.HTTPStatus != 502 || me.Raw.RequestID != "cf-ray-999" || me.Raw.RetryAfter != "12" ||
			me.Raw.Body != "<!DOCTYPE html><html><body>502 Bad Gateway</body></html>" || me.Raw.JSON != nil {
			t.Fatalf("unexpected html502 raw: %+v", me.Raw)
		}

		// > 64 KiB body sets Truncated=true, len(Body) <= 64 KiB, JSON=nil.
		me = call("/trunc400")
		if me.Raw == nil || !me.Raw.Truncated || len(me.Raw.Body) != errors.MaxRawErrorBodyBytes || me.Raw.JSON != nil || me.Raw.RequestID != "anth-req-4" {
			t.Fatalf("unexpected truncated raw: trunc=%v len=%d reqId=%q json=%v", me.Raw.Truncated, len(me.Raw.Body), me.Raw.RequestID, me.Raw.JSON)
		}

		// 2xx non-SSE keeps HTTPStatus=200, ContentType, RetryAfter, RequestID, Body, full JSON.
		me = call("/nonsse200")
		if me.Raw == nil || *me.Raw.HTTPStatus != 200 || me.Raw.RequestID != "req-id-2" || me.Raw.RetryAfter != "5" || me.Raw.Truncated {
			t.Fatalf("unexpected non-sse raw: %+v", me.Raw)
		}
		nonSSEMeta := me.Raw.JSON.(map[string]any)["error"].(map[string]any)["metadata"].(map[string]any)["provider_name"]
		if nonSSEMeta != "Bedrock" {
			t.Fatalf("expected non-sse metadata.provider_name=Bedrock, got %v", nonSSEMeta)
		}

		// HTTP 407: zero body read, Details == nil, Raw has ONLY HTTPStatus == 407.
		bodySpy := &countingReadCloser{data: []byte(`{"error":"secret-proxy-body"}`)}
		client407 := &http.Client{
			Transport: roundTripFunc(func(_ *http.Request) (*http.Response, error) {
				return &http.Response{
					StatusCode: http.StatusProxyAuthRequired,
					Header:     http.Header{"Content-Type": []string{"application/json"}, "X-Request-Id": []string{"should-not-capture"}},
					Body:       bodySpy,
				}, nil
			}),
		}
		_, err407 := OpenSSEResponse(t.Context(), client407, ModelRequest{
			Provider:   map[string]any{"id": "p", "type": "chat-completions", "baseUrl": "http://127.0.0.1:1", "auth": map[string]any{"scheme": "bearer"}},
			Credential: "tok",
		}, "chat/completions", nil, map[string]any{"model": "m"})
		me407, ok := errors.AsModelError(err407)
		if !ok || me407.Details != nil || bodySpy.reads.Load() != 0 || me407.Raw == nil ||
			me407.Raw.HTTPStatus == nil || *me407.Raw.HTTPStatus != 407 ||
			me407.Raw.Body != "" || me407.Raw.ContentType != "" || me407.Raw.RequestID != "" || me407.Raw.JSON != nil {
			t.Fatalf("HTTP 407 raw invariant violated: details=%#v raw=%+v reads=%d", me407.Details, me407.Raw, bodySpy.reads.Load())
		}
	})

	t.Run("SSEErrorFrame_MalformedFrame_AndStreamReadCause", func(t *testing.T) {
		// OpenRouter-style SSE error frame via RunSSEStream preserves HTTPStatus=200, x-request-id, Body, full JSON.
		rawFrame := `{"error":{"type":"gateway_reset","code":502,"metadata":{"provider_name":"Bedrock","raw":"upstream reset"}}}`
		ssePayload := "data: " + rawFrame + "\n\n"
		reqCtx, cancelReq := context.WithCancelCause(t.Context())
		defer cancelReq(nil)

		var openRouterDec SSEStreamDecoder = funcSSEDecoder{
			pushFn: func(ev SSEEvent, _ *[]ModelEvent) *DecoderError {
				obj, err := ParseJSONObjectFrame(ev.Data)
				if err != nil {
					return NewDecoderInvalid(err)
				}
				if DetectSSEErrorFrame(obj) {
					return NewDecoderStreamError(obj)
				}
				return nil
			},
		}
		stream := RunSSEStream(&OpenedSSEResponse{
			Response: &http.Response{
				StatusCode: http.StatusOK,
				Header: http.Header{
					"Content-Type": []string{"text/event-stream; charset=utf-8"},
					"X-Request-Id": []string{"req-xyz"},
				},
				Body: io.NopCloser(strings.NewReader(ssePayload)),
			},
			ReqCtx:    reqCtx,
			CancelReq: cancelReq,
			Started:   time.Now(),
		}, 64*1024, 5_000, openRouterDec)
		defer stream.Close()

		_, err := stream.Next(t.Context())
		me, ok := errors.AsModelError(err)
		if !ok || me.Code != "transport" || me.Raw == nil || me.Raw.HTTPStatus == nil || *me.Raw.HTTPStatus != 200 {
			t.Fatalf("unexpected OpenRouter SSE error: %+v raw=%+v", me, me.Raw)
		}
		if me.Raw.RequestID != "req-xyz" || me.Raw.Body != rawFrame || me.Raw.Truncated {
			t.Fatalf("unexpected OpenRouter SSE raw fields: %+v", me.Raw)
		}
		meta := me.Raw.JSON.(map[string]any)["error"].(map[string]any)["metadata"].(map[string]any)
		if meta["provider_name"] != "Bedrock" || meta["raw"] != "upstream reset" {
			t.Fatalf("expected OpenRouter metadata in Raw.JSON, got %#v", meta)
		}

		// Malformed SSE frame `data: <html>502</html>` preserves Body + HTTPStatus=200 + RequestID.
		reqCtx2, cancelReq2 := context.WithCancelCause(t.Context())
		defer cancelReq2(nil)
		stream2 := RunSSEStream(&OpenedSSEResponse{
			Response: &http.Response{
				StatusCode: http.StatusOK,
				Header: http.Header{
					"Content-Type": []string{"text/event-stream"},
					"X-Request-Id": []string{"req-html-sse"},
				},
				Body: io.NopCloser(strings.NewReader("data: <html>502</html>\n\n")),
			},
			ReqCtx:    reqCtx2,
			CancelReq: cancelReq2,
			Started:   time.Now(),
		}, 64*1024, 5_000, openRouterDec)
		defer stream2.Close()

		_, err2 := stream2.Next(t.Context())
		me2, ok := errors.AsModelError(err2)
		if !ok || me2.Code != "invalid-stream" || me2.Details["reason"] != "malformed-json" || me2.Raw == nil {
			t.Fatalf("unexpected malformed SSE error: %+v", err2)
		}
		if *me2.Raw.HTTPStatus != 200 || me2.Raw.RequestID != "req-html-sse" || me2.Raw.Body != "<html>502</html>" || me2.Raw.JSON != nil {
			t.Fatalf("unexpected malformed SSE raw: %+v", me2.Raw)
		}

		// stream-read-exception scrubs proxy userinfo credentials in Raw.Cause and preserves HTTP headers.
		reqCtx3, cancelReq3 := context.WithCancelCause(t.Context())
		defer cancelReq3(nil)
		stream3 := RunSSEStream(&OpenedSSEResponse{
			Response: &http.Response{
				StatusCode: http.StatusOK,
				Header: http.Header{
					"Content-Type": []string{"text/event-stream"},
					"X-Request-Id": []string{"req-read-err"},
				},
				Body: &funcReadCloser{readFn: func(_ []byte) (int, error) {
					return 0, stderrors.New("read tcp via http://alice:supersecret@proxy.internal:8080: connection reset")
				}},
			},
			ReqCtx:    reqCtx3,
			CancelReq: cancelReq3,
			Started:   time.Now(),
		}, 64*1024, 5_000, openRouterDec)
		defer stream3.Close()

		_, err3 := stream3.Next(t.Context())
		me3, ok := errors.AsModelError(err3)
		if !ok || me3.Code != "transport" || me3.Raw == nil || *me3.Raw.HTTPStatus != 200 || me3.Raw.RequestID != "req-read-err" {
			t.Fatalf("unexpected stream-read-exception: %+v raw=%+v", me3, me3.Raw)
		}
		if strings.Contains(me3.Raw.Cause, "alice") || strings.Contains(me3.Raw.Cause, "supersecret") ||
			!strings.Contains(me3.Raw.Cause, "http://***@proxy.internal:8080") {
			t.Fatalf("proxy credentials not properly scrubbed in stream-read Cause: %q", me3.Raw.Cause)
		}
	})

	t.Run("SendExceptionScrubsProxyCredentialsInCause", func(t *testing.T) {
		client := &http.Client{
			Transport: roundTripFunc(func(_ *http.Request) (*http.Response, error) {
				return nil, stderrors.New(`proxyconnect tcp: dial tcp http://bob:top-secret-pw@127.0.0.1:9999: connect: connection refused`)
			}),
		}
		_, err := OpenSSEResponse(t.Context(), client, ModelRequest{
			Provider:   map[string]any{"id": "p", "type": "chat-completions", "baseUrl": "https://api.example.com/v1", "auth": map[string]any{"scheme": "bearer"}},
			Credential: "tok",
		}, "chat/completions", nil, map[string]any{"model": "m"})
		me, ok := errors.AsModelError(err)
		if !ok || me.Code != "transport" || me.Raw == nil {
			t.Fatalf("expected transport ModelError with Raw, got %+v", err)
		}
		if strings.Contains(me.Raw.Cause, "bob") || strings.Contains(me.Raw.Cause, "top-secret-pw") ||
			!strings.Contains(me.Raw.Cause, "http://***@127.0.0.1:9999") {
			t.Fatalf("send-exception Raw.Cause failed scrubbing: %q", me.Raw.Cause)
		}
	})

	t.Run("ScrubCauseCredentialsLinearAuthorityScanner", func(t *testing.T) {
		cases := []struct {
			name string
			in   string
			want string
		}{
			{
				name: "UnencodedAtInPassword",
				in:   "dial tcp https://user:p@ss@word@proxy.example.com:3128/path: connection refused",
				want: "dial tcp https://***@proxy.example.com:3128/path: connection refused",
			},
			{
				name: "PathlessURLCommaAdjacentToProxyURL",
				in:   "target=https://api.openai.com,proxy=http://alice:s3cr3t@proxy:8080/v1",
				want: "target=https://api.openai.com,proxy=http://***@proxy:8080/v1",
			},
			{
				name: "PathlessURLNextSchemeBoundary",
				in:   "target=https://api.openai.com&proxy=http://alice:s3cr3t@proxy:8080/v1",
				want: "target=https://api.openai.com&proxy=http://***@proxy:8080/v1",
			},
			{
				name: "IPv6WithUnencodedAtInPassword",
				in:   "proxyconnect http://user:p@ss@[::1]:8080/v1 failed",
				want: "proxyconnect http://***@[::1]:8080/v1 failed",
			},
			{
				name: "IPv6WithoutUserinfoUntouched",
				in:   "proxyconnect http://[::1]:8080/v1 failed",
				want: "proxyconnect http://[::1]:8080/v1 failed",
			},
			{
				name: "PercentEncodedAtInPassword",
				in:   "proxy http://user:p%40ss@proxy.example.com:8080/v1 timeout",
				want: "proxy http://***@proxy.example.com:8080/v1 timeout",
			},
			{
				name: "AtInQueryUntouched",
				in:   "GET https://api.example.com?user=a@b.com failed",
				want: "GET https://api.example.com?user=a@b.com failed",
			},
			{
				name: "AtInFragmentUntouched",
				in:   "GET https://api.example.com#user=a@b.com failed",
				want: "GET https://api.example.com#user=a@b.com failed",
			},
			{
				name: "QuotedSemicolonParenAngleAndUnicodeSpaceDelimiters",
				in:   `a="https://api.openai.com";b='http://u:p@w@proxy:3128';c=<https://ok.test> (http://x:y@127.0.0.1:8080)` + "\u3000" + `https://k:v@p2:9000`,
				want: `a="https://api.openai.com";b='http://***@proxy:3128';c=<https://ok.test> (http://***@127.0.0.1:8080)` + "\u3000" + `https://***@p2:9000`,
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				got := scrubCauseCredentials(tc.in)
				if got != tc.want {
					t.Fatalf("scrubCauseCredentials(%q) = %q, want %q", tc.in, got, tc.want)
				}
			})
		}
	})

	t.Run("OversizedSSEFramesNeverRetainRawJSON", func(t *testing.T) {
		var dec SSEStreamDecoder = funcSSEDecoder{
			pushFn: func(ev SSEEvent, _ *[]ModelEvent) *DecoderError {
				obj, err := ParseJSONObjectFrame(ev.Data)
				if err != nil {
					return NewDecoderInvalid(err)
				}
				if DetectSSEErrorFrame(obj) {
					return NewDecoderStreamError(obj)
				}
				return nil
			},
		}

		// 1. 70 KiB valid JSON SSE error frame -> Truncated=true, len(Body) <= 65536, JSON=nil.
		hugeErrorFrame := `{"error":{"type":"gateway_reset","code":502,"detail":"` + strings.Repeat("x", 70_000) + `"}}`
		reqCtx1, cancel1 := context.WithCancelCause(t.Context())
		defer cancel1(nil)
		s1 := RunSSEStream(&OpenedSSEResponse{
			Response: &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": []string{"text/event-stream"}, "X-Request-Id": []string{"req-huge-err"}},
				Body:       io.NopCloser(strings.NewReader("data: " + hugeErrorFrame + "\n\n")),
			},
			ReqCtx:    reqCtx1,
			CancelReq: cancel1,
			Started:   time.Now(),
		}, 1024*1024, 5_000, dec)
		defer s1.Close()

		_, err1 := s1.Next(t.Context())
		me1, ok := errors.AsModelError(err1)
		if !ok || me1.Code != "transport" || me1.Raw == nil {
			t.Fatalf("expected transport ModelError with Raw for 70 KiB SSE error frame, got %+v", err1)
		}
		if !me1.Raw.Truncated || len(me1.Raw.Body) > errors.MaxRawErrorBodyBytes || len(me1.Raw.Body) == 0 || me1.Raw.JSON != nil {
			t.Fatalf("70 KiB SSE error frame raw invariant violated: trunc=%v len=%d jsonNil=%v", me1.Raw.Truncated, len(me1.Raw.Body), me1.Raw.JSON == nil)
		}

		// 2. Compact JSON <= 64 KiB padded with whitespace to > 64 KiB -> enrichSSEModelError MUST clear pre-set Raw.JSON!
		paddedErrorFrame := `{"error":{"type":"gateway_reset","code":502,"msg":"ok"}}` + strings.Repeat(" ", 70_000)
		reqCtxPad, cancelPad := context.WithCancelCause(t.Context())
		defer cancelPad(nil)
		sPad := RunSSEStream(&OpenedSSEResponse{
			Response: &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
				Body:       io.NopCloser(strings.NewReader("data: " + paddedErrorFrame + "\n\n")),
			},
			ReqCtx:    reqCtxPad,
			CancelReq: cancelPad,
			Started:   time.Now(),
		}, 1024*1024, 5_000, dec)
		defer sPad.Close()

		_, errPad := sPad.Next(t.Context())
		mePad, ok := errors.AsModelError(errPad)
		if !ok || mePad.Raw == nil || !mePad.Raw.Truncated || len(mePad.Raw.Body) > errors.MaxRawErrorBodyBytes || mePad.Raw.JSON != nil {
			t.Fatalf("whitespace-padded 70 KiB SSE frame must clear pre-set Raw.JSON: raw=%+v", mePad.Raw)
		}

		// 3. 70 KiB JSON array SSE frame (non-object-frame) via ParseJSONObjectFrame AND RunSSEStream -> Truncated=true, len(Body) <= 65536, JSON=nil.
		hugeArrayFrame := `["` + strings.Repeat("a", 70_000) + `"]`
		_, parseErr := ParseJSONObjectFrame(hugeArrayFrame)
		meArrDirect, ok := errors.AsModelError(parseErr)
		if !ok || meArrDirect.Code != "invalid-stream" || meArrDirect.Details["reason"] != "non-object-frame" || meArrDirect.Raw == nil {
			t.Fatalf("expected non-object-frame ModelError, got %+v", parseErr)
		}
		if !meArrDirect.Raw.Truncated || len(meArrDirect.Raw.Body) > errors.MaxRawErrorBodyBytes || meArrDirect.Raw.JSON != nil {
			t.Fatalf("ParseJSONObjectFrame 70 KiB array raw invariant violated: trunc=%v len=%d jsonNil=%v", meArrDirect.Raw.Truncated, len(meArrDirect.Raw.Body), meArrDirect.Raw.JSON == nil)
		}

		reqCtx2, cancel2 := context.WithCancelCause(t.Context())
		defer cancel2(nil)
		s2 := RunSSEStream(&OpenedSSEResponse{
			Response: &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": []string{"text/event-stream"}, "X-Request-Id": []string{"req-huge-arr"}},
				Body:       io.NopCloser(strings.NewReader("data: " + hugeArrayFrame + "\n\n")),
			},
			ReqCtx:    reqCtx2,
			CancelReq: cancel2,
			Started:   time.Now(),
		}, 1024*1024, 5_000, dec)
		defer s2.Close()

		_, err2 := s2.Next(t.Context())
		me2, ok := errors.AsModelError(err2)
		if !ok || me2.Code != "invalid-stream" || me2.Details["reason"] != "non-object-frame" || me2.Raw == nil {
			t.Fatalf("expected non-object-frame via RunSSEStream, got %+v", err2)
		}
		if !me2.Raw.Truncated || len(me2.Raw.Body) > errors.MaxRawErrorBodyBytes || me2.Raw.JSON != nil {
			t.Fatalf("70 KiB JSON array SSE frame raw invariant violated: trunc=%v len=%d jsonNil=%v", me2.Raw.Truncated, len(me2.Raw.Body), me2.Raw.JSON == nil)
		}
	})

	t.Run("NonSSE2xxStreamReadExceptionPreservesRetryAfterAndScrubsCause", func(t *testing.T) {
		var readOnce atomic.Bool
		client := &http.Client{
			Transport: roundTripFunc(func(_ *http.Request) (*http.Response, error) {
				return &http.Response{
					StatusCode: http.StatusOK,
					Header: http.Header{
						"Content-Type": []string{"application/json"},
						"Retry-After":  []string{"17"},
						"X-Request-Id": []string{"req-nonsse-read"},
					},
					Body: &funcReadCloser{readFn: func(p []byte) (int, error) {
						if !readOnce.Swap(true) {
							return copy(p, `{"partial":`), nil
						}
						return 0, stderrors.New("read tcp via https://user:p@ss@proxy.example.com:3128: connection reset")
					}},
				}, nil
			}),
		}
		_, err := OpenSSEResponse(t.Context(), client, ModelRequest{
			Provider:   map[string]any{"id": "p", "type": "chat-completions", "baseUrl": "https://api.example.com/v1", "auth": map[string]any{"scheme": "bearer"}},
			Credential: "tok",
		}, "chat/completions", nil, map[string]any{"model": "m"})
		me, ok := errors.AsModelError(err)
		if !ok || me.Code != "transport" || me.Raw == nil {
			t.Fatalf("expected transport ModelError with Raw, got %+v", err)
		}
		tr, _ := me.Details["transport"].(map[string]any)
		if tr["source"] != "stream-read-exception" {
			t.Fatalf("expected stream-read-exception, got details=%#v", me.Details)
		}
		if me.Raw.HTTPStatus == nil || *me.Raw.HTTPStatus != 200 ||
			me.Raw.ContentType != "application/json" ||
			me.Raw.RetryAfter != "17" ||
			me.Raw.RequestID != "req-nonsse-read" {
			t.Fatalf("2xx non-SSE stream-read-exception raw headers mismatch: %+v", me.Raw)
		}
		if strings.Contains(me.Raw.Cause, "p@ss") || !strings.Contains(me.Raw.Cause, "https://***@proxy.example.com:3128") {
			t.Fatalf("2xx non-SSE stream-read-exception Cause not scrubbed: %q", me.Raw.Cause)
		}
	})
}

type funcSSEDecoder struct {
	pushFn func(SSEEvent, *[]ModelEvent) *DecoderError
}

func (f funcSSEDecoder) Push(ev SSEEvent, out *[]ModelEvent) *DecoderError { return f.pushFn(ev, out) }
func (f funcSSEDecoder) Finish(_ *[]ModelEvent) *DecoderError              { return nil }
