package errors

import (
	stderrors "errors"
	"fmt"
	"testing"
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

func TestPublicDiagnosticsAllowlist(t *testing.T) {
	// transport: allows status ONLY for StatusSources; strips prose/extra keys.
	got := PublicDiagnostics("transport", map[string]any{
		"transport": map[string]any{
			"source":    "http-response-5xx",
			"elapsedMs": 120,
			"bytes":     4096,
			"status":    503,
			"url":       "https://secret.internal",
		},
		"upstream": map[string]any{"message": "SECRET PROSE"},
	})
	tr := got["transport"].(map[string]any)
	if tr["source"] != "http-response-5xx" || tr["elapsedMs"] != uint64(120) || tr["bytes"] != uint64(4096) || tr["status"] != uint64(503) {
		t.Fatalf("unexpected transport diagnostics: %+v", got)
	}
	if _, leaked := tr["url"]; leaked {
		t.Fatal("url key leaked into transport diagnostics")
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

	// model-error: keeps safe upstream.type, NEVER leaks upstream.message.
	got = PublicDiagnostics("model-error", map[string]any{
		"upstream": map[string]any{
			"type":      "server_error",
			"message":   "secret upstream prose with api key",
			"truncated": true,
		},
	})
	up := got["upstream"].(map[string]any)
	if up["type"] != "server_error" || len(up) != 1 {
		t.Fatalf("unexpected model-error diagnostics: %+v", got)
	}
	if got := PublicDiagnostics("model-error", map[string]any{
		"upstream": map[string]any{"type": "has space prose"},
	}); got != nil {
		t.Fatalf("expected nil for unsafe upstream.type, got %+v", got)
	}

	// invalid-stream: 2xx status/code and closed reason are mutually exclusive.
	got = PublicDiagnostics("invalid-stream", map[string]any{
		"status": 200,
		"code":   "ERR_BAD_SHAPE",
		"reason": "malformed-json",
	})
	if got["status"] != uint64(200) || got["code"] != "ERR_BAD_SHAPE" {
		t.Fatalf("unexpected 2xx invalid-stream diagnostics: %+v", got)
	}
	if _, hasReason := got["reason"]; hasReason {
		t.Fatal("reason must be mutually exclusive with 2xx status")
	}

	got = PublicDiagnostics("invalid-stream", map[string]any{"reason": "empty-tool-stop"})
	if got["reason"] != "empty-tool-stop" || len(got) != 1 {
		t.Fatalf("unexpected reason invalid-stream diagnostics: %+v", got)
	}
	if got := PublicDiagnostics("invalid-stream", map[string]any{"status": 500}); got != nil {
		t.Fatalf("expected nil for non-2xx invalid-stream status, got %+v", got)
	}

	// rate-limit: only 429 and bounded retryAfterMs.
	got = PublicDiagnostics("rate-limit", map[string]any{
		"status":       429,
		"retryAfterMs": 0,
		"msg":          "LEAK",
	})
	if got["status"] != uint64(429) || got["retryAfterMs"] != uint64(0) || len(got) != 2 {
		t.Fatalf("unexpected rate-limit diagnostics: %+v", got)
	}
	if got := PublicDiagnostics("rate-limit", map[string]any{"status": 500}); got != nil {
		t.Fatalf("expected nil for non-429 rate-limit status, got %+v", got)
	}

	// stream-idle-timeout: limit >= 1.
	if got := PublicDiagnostics("stream-idle-timeout", map[string]any{"limit": 0, "elapsedMs": 5}); got != nil {
		t.Fatalf("expected nil for limit=0, got %+v", got)
	}
	got = PublicDiagnostics("stream-idle-timeout", map[string]any{"limit": 500, "elapsedMs": 505, "x": 1})
	if got["limit"] != uint64(500) || got["elapsedMs"] != uint64(505) || len(got) != 2 {
		t.Fatalf("unexpected stream-idle-timeout diagnostics: %+v", got)
	}

	// model-auth has no public diagnostic allowlist.
	if got := PublicDiagnostics("model-auth", map[string]any{"status": 401}); got != nil {
		t.Fatalf("expected nil for model-auth, got %+v", got)
	}

	// InvalidStreamError helper preserves Error() == "invalid-stream".
	ise := InvalidStreamError("missing-response-body")
	if ise.Error() != "invalid-stream" || ise.Retryable || ise.Details["reason"] != "missing-response-body" {
		t.Fatalf("unexpected InvalidStreamError: %+v", ise)
	}
}
