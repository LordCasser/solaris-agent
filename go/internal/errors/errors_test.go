package errors

import (
	stderrors "errors"
	"fmt"
	"strings"
	"testing"
	"unicode/utf8"
)

func TestServiceAndModelErrors(t *testing.T) {
	base := stderrors.New("root cause")
	se := NewService("invalid-input", 400, "", map[string]any{"field": "x"}).WithCause(base)
	if se.Error() != "invalid-input" {
		t.Fatalf("expected Error()=invalid-input, got %q", se.Error())
	}
	if !stderrors.Is(se, base) {
		t.Fatal("expected Unwrap to preserve cause")
	}
	if !IsCode(fmt.Errorf("wrapped: %w", se), "invalid-input") {
		t.Fatal("expected IsCode true for wrapped ServiceError")
	}

	cancelErr := NewService("cancelled", 0, "", nil)
	if cancelErr.Status != 499 {
		t.Fatalf("expected cancelled default status 499, got %d", cancelErr.Status)
	}

	me := NewModel("rate-limit", true, "", map[string]any{"status": 429}).WithRetryAfterMS(2500).WithCause(base)
	if me.Error() != "rate-limit" {
		t.Fatalf("expected ModelError.Error()=rate-limit, got %q", me.Error())
	}
	if !IsCode(me, "rate-limit") {
		t.Fatal("expected IsCode true for ModelError")
	}

	proj := me.AsServiceError()
	if proj.Status != 503 || !proj.IsModelError || proj.RetryAfterMS == nil || *proj.RetryAfterMS != 2500 {
		t.Fatalf("unexpected projected ServiceError: %+v", proj)
	}
	if gotME, ok := AsModelError(proj); !ok || gotME != me {
		t.Fatal("expected AsModelError to recover ModelError through projected ServiceError")
	}
	if !stderrors.Is(proj, base) {
		t.Fatal("expected errors.Is to traverse projected ServiceError -> ModelError -> cause")
	}

	nonRetry := NewModel("model-auth", false, "", nil).AsServiceError()
	if nonRetry.Status != 502 {
		t.Fatalf("expected non-retryable model error status 502, got %d", nonRetry.Status)
	}
}

func TestModelRetryableTable(t *testing.T) {
	if len(RetryableModelCodes) != 4 {
		t.Fatalf("expected 4 retryable codes, got %d", len(RetryableModelCodes))
	}
	if len(NonRetryableModelCodes) != 11 {
		t.Fatalf("expected 11 non-retryable codes, got %d", len(NonRetryableModelCodes))
	}
	if len(TransportSources) != 7 {
		t.Fatalf("expected 7 transport sources, got %d", len(TransportSources))
	}
	if len(StatusSources) != 3 {
		t.Fatalf("expected 3 status sources, got %d", len(StatusSources))
	}
	if len(InvalidStreamReasons) != 16 {
		t.Fatalf("expected 16 invalid-stream reasons, got %d", len(InvalidStreamReasons))
	}
	for _, code := range RetryableModelCodes {
		retryable, known := ModelRetryable(code)
		if !known || !retryable {
			t.Fatalf("code %q: got (%v, %v), want (true, true)", code, retryable, known)
		}
	}
	for _, code := range NonRetryableModelCodes {
		retryable, known := ModelRetryable(code)
		if !known || retryable {
			t.Fatalf("code %q: got (%v, %v), want (false, true)", code, retryable, known)
		}
	}
	if retryable, known := ModelRetryable("unknown-code"); known || retryable {
		t.Fatalf("unknown code: got (%v, %v), want (false, false)", retryable, known)
	}
}

func TestTruncateUpstreamMessageAndBounds(t *testing.T) {
	if MaxUpstreamMessageBytes != 4096 {
		t.Fatalf("MaxUpstreamMessageBytes = %d, want 4096", MaxUpstreamMessageBytes)
	}
	if got := TruncateUpstreamMessage("   \t\r\n  ", MaxUpstreamMessageBytes); got != "" {
		t.Fatalf("whitespace-only must return empty string, got %q", got)
	}
	// Zero SDK-side redaction: Bearer tokens, sk- keys, and URLs remain verbatim.
	rawSecret := "  Upstream rejected Bearer sk-live-secret-12345 at https://internal.example.com/v1/chat  "
	wantSecret := "Upstream rejected Bearer sk-live-secret-12345 at https://internal.example.com/v1/chat"
	if got := TruncateUpstreamMessage(rawSecret, MaxUpstreamMessageBytes); got != wantSecret {
		t.Fatalf("unexpected unredacted message: got %q, want %q", got, wantSecret)
	}

	// Messages between 512 and 4096 UTF-8 bytes MUST be preserved intact without truncation.
	midLen := strings.Repeat("a", 2048)
	if got := TruncateUpstreamMessage(midLen, MaxUpstreamMessageBytes); got != midLen {
		t.Fatalf("2048-byte message should not be truncated: got len=%d", len(got))
	}
	exactMax := strings.Repeat("b", 4096)
	if got := TruncateUpstreamMessage(exactMax, MaxUpstreamMessageBytes); got != exactMax {
		t.Fatalf("4096-byte message should not be truncated: got len=%d", len(got))
	}

	// > 4096 UTF-8 bytes of 3-byte CJK and 4-byte emoji truncate cleanly on UTF-8 rune boundaries.
	cjkOver := strings.Repeat("汉", 1500) // 4500 bytes
	gotCJK := TruncateUpstreamMessage(cjkOver, MaxUpstreamMessageBytes)
	if !utf8.ValidString(gotCJK) || len(gotCJK) > MaxUpstreamMessageBytes || len(gotCJK) != 4095 {
		t.Fatalf("CJK truncation invalid: valid=%v len=%d", utf8.ValidString(gotCJK), len(gotCJK))
	}

	emojiOver := "prefix-" + strings.Repeat("🚀", 1100) // 7 + 4400 = 4407 bytes
	gotEmoji := TruncateUpstreamMessage(emojiOver, MaxUpstreamMessageBytes)
	if !utf8.ValidString(gotEmoji) || len(gotEmoji) > MaxUpstreamMessageBytes || len(gotEmoji) != 4095 {
		t.Fatalf("emoji truncation invalid: valid=%v len=%d", utf8.ValidString(gotEmoji), len(gotEmoji))
	}
	if !strings.HasPrefix(gotEmoji, "prefix-🚀") {
		t.Fatalf("emoji truncation corrupted prefix: %q", gotEmoji[:20])
	}

	// Invalid UTF-8 bytes are replaced safely and still bounded <= 4096 bytes.
	gotInvalid := TruncateUpstreamMessage("bad\xff\xfe"+strings.Repeat("x", 4100), MaxUpstreamMessageBytes)
	if !utf8.ValidString(gotInvalid) || len(gotInvalid) > MaxUpstreamMessageBytes {
		t.Fatalf("invalid UTF-8 sanitization failed: valid=%v len=%d", utf8.ValidString(gotInvalid), len(gotInvalid))
	}
}

func TestPublicDiagnosticsAllowlist(t *testing.T) {
	// transport: requires valid transport object, allows status ONLY for StatusSources,
	// optionally preserves bounded unredacted upstream, and strips unknown keys.
	got := PublicDiagnostics("transport", map[string]any{
		"transport": map[string]any{
			"source":    "http-response-5xx",
			"elapsedMs": 120,
			"bytes":     4096,
			"status":    503,
			"url":       "https://secret.internal",
		},
		"upstream": map[string]any{
			"type":    "bad_gateway",
			"code":    "gw_timeout",
			"message": "  Bearer sk-secret upstream overloaded  ",
			"extra":   "strip-me",
		},
		"unknownTop": true,
	})
	tr := got["transport"].(map[string]any)
	if tr["source"] != "http-response-5xx" || tr["elapsedMs"] != uint64(120) || tr["bytes"] != uint64(4096) || tr["status"] != uint64(503) {
		t.Fatalf("unexpected transport diagnostics: %+v", got)
	}
	if _, leaked := tr["url"]; leaked {
		t.Fatal("url key leaked into transport diagnostics")
	}
	if _, leaked := got["unknownTop"]; leaked {
		t.Fatal("unknown top-level key leaked into transport diagnostics")
	}
	upTr := got["upstream"].(map[string]any)
	if upTr["type"] != "bad_gateway" || upTr["code"] != "gw_timeout" || upTr["message"] != "Bearer sk-secret upstream overloaded" || len(upTr) != 3 {
		t.Fatalf("unexpected transport upstream diagnostics: %+v", upTr)
	}

	// transport without valid transport object MUST return nil even if upstream is present.
	if got := PublicDiagnostics("transport", map[string]any{
		"upstream": map[string]any{"message": "orphan"},
	}); got != nil {
		t.Fatalf("expected nil for transport without transport object, got %+v", got)
	}

	// transport with non-status source strips status.
	got = PublicDiagnostics("transport", map[string]any{
		"transport": map[string]any{
			"source":    "send-exception",
			"elapsedMs": 5,
			"status":    503,
		},
	})
	if _, hasStatus := got["transport"].(map[string]any)["status"]; hasStatus {
		t.Fatal("status must not be included for send-exception")
	}

	// model-error: allows status 200..=599 and bounded unredacted upstream.{type,code,message}; strips unknown keys.
	longMsg := strings.Repeat("中", 1500) // 4500 bytes -> truncates to 4095 bytes
	got = PublicDiagnostics("model-error", map[string]any{
		"status": 502,
		"upstream": map[string]any{
			"type":      "server_error",
			"code":      "backend_fail",
			"message":   longMsg,
			"truncated": true,
		},
	})
	if got["status"] != uint64(502) {
		t.Fatalf("expected model-error status=502, got %+v", got)
	}
	up := got["upstream"].(map[string]any)
	if up["type"] != "server_error" || up["code"] != "backend_fail" || len(up) != 3 {
		t.Fatalf("unexpected model-error diagnostics: %+v", got)
	}
	if msg, ok := up["message"].(string); !ok || len(msg) != 4095 || !utf8.ValidString(msg) {
		t.Fatalf("expected 4095-byte valid UTF-8 truncated message, got ok=%v len=%d valid=%v", ok, len(msg), utf8.ValidString(msg))
	}
	// Unsafe upstream.type + empty message + out-of-range status returns nil.
	if got := PublicDiagnostics("model-error", map[string]any{
		"status":   199,
		"upstream": map[string]any{"type": "has space prose", "message": "   "},
	}); got != nil {
		t.Fatalf("expected nil for unsafe upstream.type & out-of-range status, got %+v", got)
	}

	// invalid-request: status 400..=499 + upstream.
	got = PublicDiagnostics("invalid-request", map[string]any{
		"status":   400,
		"upstream": map[string]any{"type": "invalid_request_error", "code": "invalid_schema", "message": "Invalid schema for foo"},
		"extra":    123,
	})
	if got["status"] != uint64(400) || len(got) != 2 {
		t.Fatalf("unexpected invalid-request diagnostics: %+v", got)
	}
	if got := PublicDiagnostics("invalid-request", map[string]any{"status": 500}); got != nil {
		t.Fatalf("expected nil for out-of-range invalid-request status 500, got %+v", got)
	}

	// model-auth: status 401 | 403 ONLY + upstream.
	for _, st := range []int{401, 403} {
		got = PublicDiagnostics("model-auth", map[string]any{
			"status":   st,
			"upstream": map[string]any{"type": "authentication_error", "message": "invalid api key"},
		})
		if got["status"] != uint64(st) || got["upstream"].(map[string]any)["message"] != "invalid api key" {
			t.Fatalf("unexpected model-auth diagnostics for %d: %+v", st, got)
		}
	}
	if got := PublicDiagnostics("model-auth", map[string]any{"status": 402}); got != nil {
		t.Fatalf("expected nil for model-auth status 402, got %+v", got)
	}

	// context-overflow: status 400 | 413 ONLY + upstream.
	for _, st := range []int{400, 413} {
		got = PublicDiagnostics("context-overflow", map[string]any{
			"status":       st,
			"retryAfterMs": 1000,
			"upstream":     map[string]any{"type": "invalid_request", "message": "prompt is too long"},
		})
		if got["status"] != uint64(st) || got["retryAfterMs"] != nil || len(got) != 2 {
			t.Fatalf("unexpected context-overflow diagnostics for %d: %+v", st, got)
		}
	}
	if got := PublicDiagnostics("context-overflow", map[string]any{"status": 404}); got != nil {
		t.Fatalf("expected nil for context-overflow status 404, got %+v", got)
	}
	if got := PublicDiagnostics("context-overflow", map[string]any{"status": 422}); got != nil {
		t.Fatalf("expected nil for context-overflow status 422, got %+v", got)
	}

	// invalid-stream: 2xx {status, code?, upstream?} and closed {reason} are strictly mutually exclusive.
	got = PublicDiagnostics("invalid-stream", map[string]any{
		"status":   200,
		"code":     "ERR_BAD_SHAPE",
		"upstream": map[string]any{"type": "bad_payload", "message": "not sse"},
		"reason":   "malformed-json",
	})
	if got["status"] != uint64(200) || got["code"] != "ERR_BAD_SHAPE" || got["upstream"].(map[string]any)["message"] != "not sse" {
		t.Fatalf("unexpected 2xx invalid-stream diagnostics: %+v", got)
	}
	if _, hasReason := got["reason"]; hasReason {
		t.Fatal("reason must be mutually exclusive with 2xx status")
	}

	got = PublicDiagnostics("invalid-stream", map[string]any{
		"reason":   "empty-tool-stop",
		"code":     "SHOULD_STRIP",
		"upstream": map[string]any{"message": "should strip"},
	})
	if got["reason"] != "empty-tool-stop" || len(got) != 1 {
		t.Fatalf("unexpected reason invalid-stream diagnostics: %+v", got)
	}
	if got := PublicDiagnostics("invalid-stream", map[string]any{"status": 500, "upstream": map[string]any{"message": "drop"}}); got != nil {
		t.Fatalf("expected nil for non-2xx invalid-stream status, got %+v", got)
	}

	// rate-limit: only 429, bounded retryAfterMs, and optional upstream.
	got = PublicDiagnostics("rate-limit", map[string]any{
		"status":       429,
		"retryAfterMs": 0,
		"upstream":     map[string]any{"type": "rate_limit_error", "message": "slow down"},
		"msg":          "LEAK",
	})
	if got["status"] != uint64(429) || got["retryAfterMs"] != uint64(0) || got["upstream"].(map[string]any)["message"] != "slow down" || len(got) != 3 {
		t.Fatalf("unexpected rate-limit diagnostics: %+v", got)
	}
	if got := PublicDiagnostics("rate-limit", map[string]any{"status": 500}); got != nil {
		t.Fatalf("expected nil for non-429 rate-limit status, got %+v", got)
	}

	// stream-idle-timeout: limit >= 1, strips upstream & unknown keys.
	if got := PublicDiagnostics("stream-idle-timeout", map[string]any{"limit": 0, "elapsedMs": 5}); got != nil {
		t.Fatalf("expected nil for limit=0, got %+v", got)
	}
	got = PublicDiagnostics("stream-idle-timeout", map[string]any{
		"limit":     500,
		"elapsedMs": 505,
		"upstream":  map[string]any{"message": "drop"},
		"x":         1,
	})
	if got["limit"] != uint64(500) || got["elapsedMs"] != uint64(505) || len(got) != 2 {
		t.Fatalf("unexpected stream-idle-timeout diagnostics: %+v", got)
	}

	// incomplete-stream: strips upstream & unknown keys.
	got = PublicDiagnostics("incomplete-stream", map[string]any{
		"elapsedMs": 42,
		"bytes":     100,
		"upstream":  map[string]any{"message": "drop"},
	})
	if got["elapsedMs"] != uint64(42) || got["bytes"] != uint64(100) || len(got) != 2 {
		t.Fatalf("unexpected incomplete-stream diagnostics: %+v", got)
	}

	// Unlisted model codes return nil.
	if got := PublicDiagnostics("context-budget", map[string]any{"status": 400, "upstream": map[string]any{"message": "x"}}); got != nil {
		t.Fatalf("expected nil for context-budget, got %+v", got)
	}

	// InvalidStreamError helper preserves Error() == "invalid-stream".
	ise := InvalidStreamError("missing-response-body")
	if ise.Error() != "invalid-stream" || ise.Retryable || ise.Details["reason"] != "missing-response-body" {
		t.Fatalf("unexpected InvalidStreamError: %+v", ise)
	}
}

func TestUpstreamRawErrorCloneAndWithRaw(t *testing.T) {
	var nilRaw *UpstreamRawError
	if nilRaw.Clone() != nil {
		t.Fatal("expected nil UpstreamRawError.Clone() to return nil")
	}

	status := 502
	orig := &UpstreamRawError{
		HTTPStatus:  &status,
		ContentType: "application/json",
		RetryAfter:  "30",
		RequestID:   "req-123",
		Body:        `{"error":{"metadata":{"provider":"Bedrock"}}}`,
		Truncated:   false,
		JSON: map[string]any{
			"error": map[string]any{
				"metadata": map[string]any{"provider": "Bedrock"},
				"list":     []any{"a", "b"},
			},
		},
		Cause: "dial tcp: reset",
	}

	me := NewModel("transport", true, "", map[string]any{"transport": map[string]any{"source": "http-response-5xx"}}).WithRaw(orig)
	if me.Raw == nil || me.Raw == orig || me.Raw.HTTPStatus == nil || *me.Raw.HTTPStatus != 502 {
		t.Fatalf("unexpected attached Raw: %+v", me.Raw)
	}

	// Mutating original must NOT mutate me.Raw (deep clone isolation).
	status = 400
	orig.JSON.(map[string]any)["error"].(map[string]any)["metadata"].(map[string]any)["provider"] = "MUTATED"
	orig.JSON.(map[string]any)["error"].(map[string]any)["list"].([]any)[0] = "MUTATED"

	if *me.Raw.HTTPStatus != 502 {
		t.Fatalf("HTTPStatus mutated through original pointer: got %d", *me.Raw.HTTPStatus)
	}
	gotMeta := me.Raw.JSON.(map[string]any)["error"].(map[string]any)["metadata"].(map[string]any)["provider"]
	gotFirst := me.Raw.JSON.(map[string]any)["error"].(map[string]any)["list"].([]any)[0]
	if gotMeta != "Bedrock" || gotFirst != "a" {
		t.Fatalf("JSON mutated through original: meta=%v first=%v", gotMeta, gotFirst)
	}

	// AsServiceError preserves *ModelError (including Raw) via Unwrap without bloating ServiceError.Details.
	se := me.AsServiceError()
	recovered, ok := AsModelError(se)
	if !ok || recovered.Raw == nil || recovered.Raw.RequestID != "req-123" {
		t.Fatalf("expected AsModelError(AsServiceError()) to preserve Raw, got %+v", recovered)
	}
}
