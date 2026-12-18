package wire

import (
	"bytes"
	"context"
	stderrors "errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/llm/projection"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

var errInternalIdleTimeout = stderrors.New("wire: stream-idle-timeout")

type idleTimer struct {
	mu       sync.Mutex
	timeout  time.Duration
	cancel   context.CancelCauseFunc
	timer    *time.Timer
	gen      uint64
	active   bool
	timedOut atomic.Bool
}

func startIdleTimer(timeoutMS uint64, cancel context.CancelCauseFunc) *idleTimer {
	if timeoutMS == 0 {
		return nil
	}
	t := &idleTimer{
		timeout: time.Duration(timeoutMS) * time.Millisecond,
		cancel:  cancel,
		active:  true,
		gen:     1,
	}
	t.timer = time.AfterFunc(t.timeout, func() { t.onFire(1) })
	return t
}

func (t *idleTimer) onFire(gen uint64) {
	t.mu.Lock()
	if !t.active || t.gen != gen {
		t.mu.Unlock()
		return
	}
	t.active = false
	t.timedOut.Store(true)
	t.mu.Unlock()
	t.cancel(errInternalIdleTimeout)
}

func (t *idleTimer) Reset() {
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if !t.active {
		return
	}
	if t.timer != nil {
		t.timer.Stop()
	}
	t.gen++
	gen := t.gen
	t.timer = time.AfterFunc(t.timeout, func() { t.onFire(gen) })
}

func (t *idleTimer) Stop() {
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.active = false
	t.gen++
	if t.timer != nil {
		t.timer.Stop()
		t.timer = nil
	}
}

func (t *idleTimer) TimedOut() bool {
	if t == nil {
		return false
	}
	return t.timedOut.Load()
}

type idleResetContextKey struct{}

// WithIdleReset attaches an idle-timeout activity callback to ctx so underlying streaming
// transports (such as sseModelStream) can reset an outer attempt-level streamIdleTimeoutMs
// watchdog whenever valid wire progress arrives (e.g. tool-call argument deltas or SSE
// keepalive comments) before a complete ModelEvent is emitted.
func WithIdleReset(ctx context.Context, fn func()) context.Context {
	if fn == nil {
		return ctx
	}
	return context.WithValue(ctx, idleResetContextKey{}, fn)
}

// NotifyIdleActivity invokes any idle-reset callback attached to ctx via WithIdleReset.
func NotifyIdleActivity(ctx context.Context) {
	if ctx == nil {
		return
	}
	if fn, ok := ctx.Value(idleResetContextKey{}).(func()); ok && fn != nil {
		fn()
	}
}

// RequestURLWithSuffix resolves the effective POST URL from provider["endpoint"]["url"]
// or provider["baseUrl"] + defaultSuffix, appending any provider["endpoint"]["query"] entries.
func RequestURLWithSuffix(provider map[string]any, defaultSuffix string) (*url.URL, error) {
	if provider == nil {
		return nil, errors.NewService("invalid-request", 400, "", nil)
	}
	ep, _ := projection.MapField(provider, "endpoint")
	var u *url.URL
	if exact := projection.StringField(ep, "url"); exact != "" {
		parsed, err := url.Parse(exact)
		if err != nil {
			return nil, errors.NewModel("invalid-request", false, "", nil)
		}
		u = parsed
	} else {
		base := projection.StringField(provider, "baseUrl")
		if base == "" {
			return nil, errors.NewService("invalid-request", 400, "", nil)
		}
		if !strings.HasSuffix(base, "/") {
			base += "/"
		}
		baseURL, err := url.Parse(base)
		if err != nil {
			return nil, errors.NewModel("invalid-request", false, "", nil)
		}
		rel, err := url.Parse(defaultSuffix)
		if err != nil {
			return nil, errors.NewModel("invalid-request", false, "", nil)
		}
		u = baseURL.ResolveReference(rel)
	}

	if ep != nil {
		q := u.Query()
		changed := false
		switch rawQuery := ep["query"].(type) {
		case map[string]any:
			for k, v := range rawQuery {
				if s, ok := v.(string); ok {
					q.Add(k, s)
					changed = true
				}
			}
		case map[string]string:
			for k, v := range rawQuery {
				q.Add(k, v)
				changed = true
			}
		}
		if changed {
			u.RawQuery = q.Encode()
		}
	}
	return u, nil
}

// OpenedSSEResponse carries the validated HTTP SSE response together with its lifecycle context
// cancel function and start timestamp for RunSSEStream.
type OpenedSSEResponse struct {
	Response  *http.Response
	ReqCtx    context.Context
	CancelReq context.CancelCauseFunc
	Started   time.Time
}

// OpenSSEResponse sends a POST JSON request expecting `text/event-stream`, handling:
//   - Auth header injection (`bearer` vs `x-api-key` / custom `auth.header`)
//   - Query and custom endpoint header merging (custom overrides defaultHeaders case-insensitively)
//   - Connect/header idle timeout (`req.StreamIdleTimeoutMS`)
//   - Non-2xx status classification (407 fast-return zero details, 429/503/529 Retry-After,
//     400/413 context-overflow JSON + plain-text fallback, 401/403 model-auth, >=500 transport)
//   - Strict `;`-prefix `text/event-stream` validation and bounded 64 KiB 2xx non-SSE envelope classification.
func OpenSSEResponse(
	ctx context.Context,
	client *http.Client,
	req ModelRequest,
	defaultSuffix string,
	defaultHeaders [][2]string,
	body map[string]any,
) (*OpenedSSEResponse, error) {
	u, err := RequestURLWithSuffix(req.Provider, defaultSuffix)
	if err != nil {
		return nil, err
	}
	if client == nil {
		client = DefaultDirectClient()
	}

	bodyBytes, err := util.MarshalNoEscape(body)
	if err != nil {
		return nil, errors.NewModel("invalid-request", false, "", nil).WithCause(err)
	}

	started := time.Now()
	reqCtx, cancelReq := context.WithCancelCause(ctx)

	httpReq, err := http.NewRequestWithContext(reqCtx, http.MethodPost, u.String(), bytes.NewReader(bodyBytes))
	if err != nil {
		cancelReq(nil)
		return nil, errors.NewModel("invalid-request", false, "", nil).WithCause(err)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Accept", "text/event-stream")

	ep, _ := projection.MapField(req.Provider, "endpoint")
	customHeaders := extractHeaderStrings(ep)
	for _, dh := range defaultHeaders {
		overridden := false
		for k := range customHeaders {
			if strings.EqualFold(k, dh[0]) {
				overridden = true
				break
			}
		}
		if !overridden {
			httpReq.Header.Set(dh[0], dh[1])
		}
	}
	for k, v := range customHeaders {
		httpReq.Header.Set(k, v)
	}

	authMap, _ := projection.MapField(req.Provider, "auth")
	scheme := projection.StringField(authMap, "scheme")
	if scheme == "" {
		scheme = "bearer"
	}
	if scheme == "bearer" {
		httpReq.Header.Set("Authorization", "Bearer "+req.Credential)
	} else {
		hdrName := projection.StringField(authMap, "header")
		if hdrName == "" {
			hdrName = "x-api-key"
		}
		httpReq.Header.Set(hdrName, req.Credential)
	}

	timer := startIdleTimer(req.StreamIdleTimeoutMS, cancelReq)

	resp, doErr := client.Do(httpReq)
	if doErr != nil {
		timer.Stop()
		cancelReq(nil)
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if timer.TimedOut() || stderrors.Is(context.Cause(reqCtx), errInternalIdleTimeout) {
			return nil, StreamIdleTimeoutError(req.StreamIdleTimeoutMS, started)
		}
		return nil, AttachTransportError("send-exception", started, nil, nil).WithRaw(&errors.UpstreamRawError{
			Cause: scrubAndBoundCause(doErr),
		})
	}

	status := resp.StatusCode
	if status < 200 || status >= 300 {
		defer timer.Stop()
		defer resp.Body.Close()
		defer cancelReq(nil)

		// Direct HTTP forward proxy 407 fast-return: non-retryable `invalid-request`, zero body read, zero details.
		if status == 407 {
			return nil, errors.NewModel("invalid-request", false, "", nil).WithRaw(&errors.UpstreamRawError{
				HTTPStatus: intPtr(407),
			})
		}
		var retryAfterMS *uint64
		if status == 429 || status == 503 || status == 529 {
			if ms, ok := ParseRetryAfterMS(resp.Header.Get("Retry-After"), util.NowMS()); ok {
				retryAfterMS = &ms
			}
		}

		timer.Reset()
		NotifyIdleActivity(ctx)
		bodyBuf, readErr := readBounded(resp.Body, NonOKErrorBodyLimit+1, func() {
			timer.Reset()
			NotifyIdleActivity(ctx)
		})
		timer.Stop()
		var (
			contextCode string
			upstream    map[string]any
		)
		if readErr != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			if timer.TimedOut() || stderrors.Is(context.Cause(reqCtx), errInternalIdleTimeout) {
				return nil, StreamIdleTimeoutError(req.StreamIdleTimeoutMS, started)
			}
			// Non-cancel, non-idle transport read error on non-2xx error body:
			// fall back safely to HTTP status classification without trusting partial body bytes.
		} else {
			contextCode, upstream = InspectNon2xxBody(status, resp.Header.Get("Content-Type"), bodyBuf)
		}
		failure := ClassifyResponseError(status, contextCode)

		switch failure.Code {
		case "transport":
			failure = attachTransportError("http-response-5xx", started, nil, &status, upstream)
			if (status == 503 || status == 529) && retryAfterMS != nil {
				failure.WithRetryAfterMS(*retryAfterMS)
			}
		case "rate-limit":
			details := map[string]any{"status": uint64(429)}
			if retryAfterMS != nil {
				failure.WithRetryAfterMS(*retryAfterMS)
				details["retryAfterMs"] = *retryAfterMS
			}
			if len(upstream) > 0 {
				details["upstream"] = upstream
			}
			failure.Details = errors.PublicDiagnostics("rate-limit", details)
		case "context-overflow":
			details := map[string]any{"status": uint64(status)}
			if len(upstream) > 0 {
				details["upstream"] = upstream
			}
			failure.Details = errors.PublicDiagnostics("context-overflow", details)
		case "model-auth":
			details := map[string]any{"status": uint64(status)}
			if len(upstream) > 0 {
				details["upstream"] = upstream
			}
			failure.Details = errors.PublicDiagnostics("model-auth", details)
		case "invalid-request":
			details := map[string]any{"status": uint64(status)}
			if len(upstream) > 0 {
				details["upstream"] = upstream
			}
			failure.Details = errors.PublicDiagnostics("invalid-request", details)
		}
		failure.WithRaw(buildHTTPRawError(status, resp.Header, bodyBuf, len(bodyBuf) > NonOKErrorBodyLimit, readErr))
		return nil, failure
	}

	if !IsSSEContentType(resp.Header.Get("Content-Type")) {
		defer timer.Stop()
		defer resp.Body.Close()
		defer cancelReq(nil)

		timer.Reset()
		NotifyIdleActivity(ctx)
		sample, readErr := readBounded(resp.Body, NonSSELimit+1, func() {
			timer.Reset()
			NotifyIdleActivity(ctx)
		})
		timer.Stop()
		if readErr != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			if timer.TimedOut() || stderrors.Is(context.Cause(reqCtx), errInternalIdleTimeout) {
				return nil, StreamIdleTimeoutError(req.StreamIdleTimeoutMS, started)
			}
			n := uint64(len(sample))
			return nil, AttachTransportError("stream-read-exception", started, &n, nil).WithRaw(&errors.UpstreamRawError{
				HTTPStatus:  intPtr(status),
				ContentType: extractContentType(resp.Header),
				RetryAfter:  extractRetryAfter(resp.Header),
				RequestID:   extractRequestID(resp.Header),
				Cause:       scrubAndBoundCause(readErr),
			})
		}
		truncated := len(sample) > NonSSELimit
		failure := ClassifyNonSSEError(status, sample, truncated, started, uint64(len(sample)))
		enrichNonSSERawError(failure, resp.Header)
		return nil, failure
	}

	timer.Stop()
	NotifyIdleActivity(ctx)
	return &OpenedSSEResponse{
		Response:  resp,
		ReqCtx:    reqCtx,
		CancelReq: cancelReq,
		Started:   started,
	}, nil
}

func extractHeaderStrings(ep map[string]any) map[string]string {
	if ep == nil {
		return nil
	}
	switch h := ep["headers"].(type) {
	case map[string]string:
		return h
	case map[string]any:
		out := make(map[string]string, len(h))
		for k, v := range h {
			if s, ok := v.(string); ok {
				out[k] = s
			}
		}
		return out
	default:
		return nil
	}
}

func readBounded(r io.Reader, maxBytes int, onChunk func()) ([]byte, error) {
	if maxBytes <= 0 {
		return nil, nil
	}
	buf := make([]byte, 0, min(maxBytes, 4096))
	tmp := make([]byte, min(maxBytes, 4096))
	for len(buf) < maxBytes {
		room := maxBytes - len(buf)
		if room < len(tmp) {
			tmp = tmp[:room]
		}
		n, err := r.Read(tmp)
		if n > 0 {
			buf = append(buf, tmp[:n]...)
			if onChunk != nil {
				onChunk()
			}
		}
		if err != nil {
			if stderrors.Is(err, io.EOF) {
				return buf, nil
			}
			return buf, err
		}
	}
	return buf, nil
}

// ==================== Generic SSE ModelStream Driver ====================

type sseModelStream struct {
	resp          *http.Response
	reqCtx        context.Context
	cancelReq     context.CancelCauseFunc
	started       time.Time
	idleTimeoutMS uint64
	parser        *SSEParser
	decoder       SSEStreamDecoder
	readBuf       []byte

	queue      []ModelEvent
	queueHead  int
	pendingErr error
	eof        bool
	closed     atomic.Bool
	closeOnce  sync.Once
}

// RunSSEStream drives an OpenedSSEResponse through bounded StreamChunk (8 KiB) reads ->
// SSEParser -> pure SSEStreamDecoder, guaranteeing terminal done/tool_call events are emitted
// only after clean EOF and translating framing/decoding/idle errors deterministically.
func RunSSEStream(
	opened *OpenedSSEResponse,
	streamLimit uint64,
	idleTimeoutMS uint64,
	decoder SSEStreamDecoder,
) ModelStream {
	return &sseModelStream{
		resp:          opened.Response,
		reqCtx:        opened.ReqCtx,
		cancelReq:     opened.CancelReq,
		started:       opened.Started,
		idleTimeoutMS: idleTimeoutMS,
		parser:        NewSSEParser(streamLimit, FrameLimit),
		decoder:       decoder,
		readBuf:       make([]byte, StreamChunk),
	}
}

func (s *sseModelStream) Close() error {
	var err error
	s.closeOnce.Do(func() {
		s.closed.Store(true)
		if s.cancelReq != nil {
			s.cancelReq(nil)
		}
		if s.resp != nil && s.resp.Body != nil {
			err = s.resp.Body.Close()
		}
	})
	return err
}

func (s *sseModelStream) popQueued() (ModelEvent, bool) {
	if s.queueHead < len(s.queue) {
		ev := s.queue[s.queueHead]
		s.queue[s.queueHead] = ModelEvent{}
		s.queueHead++
		if s.queueHead == len(s.queue) {
			s.queue = s.queue[:0]
			s.queueHead = 0
		}
		return ev, true
	}
	return ModelEvent{}, false
}

func (s *sseModelStream) Next(ctx context.Context) (ModelEvent, error) {
	for {
		if ev, ok := s.popQueued(); ok {
			return ev, nil
		}
		if s.pendingErr != nil {
			err := s.pendingErr
			s.pendingErr = nil
			_ = s.Close()
			return ModelEvent{}, err
		}
		if s.eof || s.closed.Load() {
			return ModelEvent{}, io.EOF
		}
		if err := ctx.Err(); err != nil {
			_ = s.Close()
			return ModelEvent{}, err
		}

		// Read one bounded sub-chunk (<= StreamChunk = 8 KiB) with per-chunk idle timeout & ctx watch.
		timer := startIdleTimer(s.idleTimeoutMS, s.cancelReq)
		var stopNext func() bool
		if ctx != s.reqCtx && ctx.Done() != nil {
			stopNext = context.AfterFunc(ctx, func() {
				s.cancelReq(context.Cause(ctx))
			})
		}

		n, readErr := s.resp.Body.Read(s.readBuf)

		timer.Stop()
		if stopNext != nil {
			stopNext()
		}

		if n > 0 {
			if err := s.feedChunk(s.readBuf[:n]); err != nil {
				s.pendingErr = err
				// Drain any events produced prior to the error (e.g. usage before response.failed).
				continue
			}
			NotifyIdleActivity(ctx)
		}

		if readErr != nil {
			if stderrors.Is(readErr, io.EOF) {
				s.eof = true
				if err := s.finishStream(); err != nil {
					s.pendingErr = err
				}
				continue
			}
			var termErr error
			if ctx.Err() != nil {
				termErr = ctx.Err()
			} else if timer.TimedOut() || stderrors.Is(context.Cause(s.reqCtx), errInternalIdleTimeout) {
				termErr = StreamIdleTimeoutError(s.idleTimeoutMS, s.started)
			} else {
				tb := s.parser.TotalBytes()
				var header http.Header
				if s.resp != nil {
					header = s.resp.Header
				}
				termErr = AttachTransportError("stream-read-exception", s.started, &tb, nil).WithRaw(&errors.UpstreamRawError{
					HTTPStatus:  intPtr(sseHTTPStatus(s.resp)),
					ContentType: extractContentType(header),
					RequestID:   extractRequestID(header),
					Cause:       scrubAndBoundCause(readErr),
				})
			}
			s.pendingErr = termErr
			_ = s.Close()
			continue
		}
	}
}

func (s *sseModelStream) feedChunk(chunk []byte) error {
	sseEvents, err := s.parser.Push(chunk)
	if err != nil {
		return s.translateSSEError(err)
	}
	for _, sseEv := range sseEvents {
		if derr := s.decoder.Push(sseEv, &s.queue); derr != nil {
			translated := translateDecoderError(derr, s.started, s.parser.TotalBytes())
			enrichSSEModelError(translated, s.resp, sseEv.Data, true, derr.Raw)
			return translated
		}
	}
	return nil
}

func (s *sseModelStream) finishStream() error {
	fin, err := s.parser.Finish()
	if err != nil {
		return s.translateSSEError(err)
	}
	if fin.TruncatedTail {
		tb := s.parser.TotalBytes()
		inc := IncompleteStreamError(s.started, &tb)
		enrichSSEModelError(inc, s.resp, "", false, nil)
		return inc
	}
	if fin.TrailingEvent != nil {
		if derr := s.decoder.Push(*fin.TrailingEvent, &s.queue); derr != nil {
			translated := translateDecoderError(derr, s.started, s.parser.TotalBytes())
			enrichSSEModelError(translated, s.resp, fin.TrailingEvent.Data, true, derr.Raw)
			return translated
		}
	}
	if derr := s.decoder.Finish(&s.queue); derr != nil {
		translated := translateDecoderError(derr, s.started, s.parser.TotalBytes())
		enrichSSEModelError(translated, s.resp, "", false, derr.Raw)
		return translated
	}
	return nil
}

func (s *sseModelStream) translateSSEError(err error) error {
	var header http.Header
	if s.resp != nil {
		header = s.resp.Header
	}
	raw := &errors.UpstreamRawError{
		HTTPStatus:  intPtr(sseHTTPStatus(s.resp)),
		ContentType: extractContentType(header),
		RequestID:   extractRequestID(header),
		Cause:       scrubAndBoundCause(err),
	}
	switch {
	case stderrors.Is(err, ErrSSEInvalidUTF8):
		tb := s.parser.TotalBytes()
		return AttachTransportError("stream-read-exception", s.started, &tb, nil).WithRaw(raw)
	case stderrors.Is(err, ErrSSEStreamTooLarge), stderrors.Is(err, ErrSSEFrameTooLarge):
		return errors.NewModel("model-stream-too-large", false, "", nil).WithRaw(raw)
	default:
		tb := s.parser.TotalBytes()
		return AttachTransportError("stream-read-exception", s.started, &tb, nil).WithRaw(raw)
	}
}
