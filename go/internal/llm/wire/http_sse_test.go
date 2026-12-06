package wire

import (
	"context"
	stderrors "errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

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
