package llm_test

import (
	"context"
	"encoding/json"
	stderrors "errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/llm"
	"github.com/LordCasser/solaris-agent/go/v2/internal/llm/anthropic"
	"github.com/LordCasser/solaris-agent/go/v2/internal/llm/chat"
	"github.com/LordCasser/solaris-agent/go/v2/internal/llm/estimate"
	"github.com/LordCasser/solaris-agent/go/v2/internal/llm/projection"
	"github.com/LordCasser/solaris-agent/go/v2/internal/llm/responses"
	"github.com/LordCasser/solaris-agent/go/v2/internal/llm/wire"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

// ==================== 1. Projection Tests ====================

func TestProjectionHelpers(t *testing.T) {
	t.Run("StripTrailingLayer7Notices", func(t *testing.T) {
		msgs := []map[string]any{
			{"role": "user", "content": "hi"},
			{"role": "event", "event": "route_handoff", "content": "switch"},
			{"role": "event", "event": "task_board_notice", "content": "<task_board/>"},
			{"role": "event", "event": "tool_changes_notice", "content": "<tool_changes/>"},
		}
		stripped, notices := projection.StripTrailingLayer7Notices(msgs)
		if len(stripped) != 2 {
			t.Fatalf("expected 2 durable messages, got %d", len(stripped))
		}
		if len(notices) != 2 {
			t.Fatalf("expected 2 trailing notices, got %d", len(notices))
		}
		texts := projection.NoticeTexts(notices)
		if len(texts) != 2 || texts[0] != "<task_board/>" || texts[1] != "<tool_changes/>" {
			t.Fatalf("unexpected notice order: %v", texts)
		}
	})

	t.Run("ProjectRuntimeEventText_NeverLeaksMeta", func(t *testing.T) {
		anchor := map[string]any{
			"role":    "event",
			"event":   "compacted_context_anchor",
			"content": `{"scope":"replaced_history_only"}`,
			"meta":    map[string]any{"secretAudit": "never-on-wire"},
		}
		gotAnchor := projection.ProjectRuntimeEventText(anchor)
		if gotAnchor != `{"scope":"replaced_history_only"}` {
			t.Fatalf("expected raw anchor passthrough, got %q", gotAnchor)
		}

		handoff := map[string]any{
			"role":    "event",
			"event":   "route_handoff",
			"content": "handoff body",
			"meta":    map[string]any{"fromModel": "p/a", "toModel": "p/b"},
		}
		gotHandoff := projection.ProjectRuntimeEventText(handoff)
		wantHandoff := `<runtime_event name="route_handoff">handoff body</runtime_event>`
		if gotHandoff != wantHandoff {
			t.Fatalf("expected %q, got %q", wantHandoff, gotHandoff)
		}
		if strings.Contains(gotHandoff, "fromModel") || strings.Contains(gotHandoff, "never-on-wire") {
			t.Fatalf("meta leaked into wire projection: %q", gotHandoff)
		}
	})

	t.Run("LiveImagePart_RequiresNonEmptyMediaTypeAndData", func(t *testing.T) {
		if mime, data, ok := projection.LiveImagePart(map[string]any{
			"type": "image", "mediaType": "image/png", "data": "AAAA",
		}); !ok || mime != "image/png" || data != "AAAA" {
			t.Fatalf("expected valid live image, got (%q, %q, %v)", mime, data, ok)
		}
		for _, bad := range []map[string]any{
			{"type": "image", "mediaType": "", "data": "AAAA"},
			{"type": "image", "mediaType": "image/png", "data": ""},
			{"type": "image", "data": "AAAA"},
			{"type": "text", "text": "hi"},
		} {
			if _, _, ok := projection.LiveImagePart(bad); ok {
				t.Fatalf("expected invalid live image for %#v", bad)
			}
		}
		if projection.HasLiveImagePart(map[string]any{
			"role": "user",
			"parts": []map[string]any{
				{"type": "image", "mediaType": "image/png", "data": ""},
			},
		}) {
			t.Fatalf("expected HasLiveImagePart == false for empty data")
		}
	})

	t.Run("ExtractAssistantText_EmptyTextBlockDoesNotSuppressContentFallback", func(t *testing.T) {
		msg := map[string]any{
			"role":    "assistant",
			"content": "fallback content",
			"blocks": []map[string]any{
				{"type": "text", "text": ""},
				{"type": "reasoning", "text": "secret thought"},
			},
		}
		if got := projection.ExtractAssistantText(msg); got != "fallback content" {
			t.Fatalf("expected fallback content, got %q", got)
		}

		msg2 := map[string]any{
			"role":    "assistant",
			"content": "ignored fallback",
			"blocks": []map[string]any{
				{"type": "text", "text": "hello "},
				{"type": "text", "text": "world"},
			},
		}
		if got := projection.ExtractAssistantText(msg2); got != "hello world" {
			t.Fatalf("expected concatenated blocks, got %q", got)
		}
	})

	t.Run("IsSameOriginModel_ThreeArgGate", func(t *testing.T) {
		msg := map[string]any{"model": "oa/o3", "modelBindingHash": "hash_v1"}
		if !projection.IsSameOriginModel(msg, "oa/o3", "hash_v1") {
			t.Fatal("expected exact origin+hash match")
		}
		if projection.IsSameOriginModel(msg, "oa/o3", "hash_v2") {
			t.Fatal("expected hash mismatch to fail")
		}
		if projection.IsSameOriginModel(msg, "oa/o4", "hash_v1") {
			t.Fatal("expected model mismatch to fail")
		}
		if projection.IsSameOriginModel(msg, "", "hash_v1") {
			t.Fatal("expected empty activeModelKey to fail")
		}
		if !projection.IsSameOriginModel(msg, "oa/o3", "") {
			t.Fatal("expected missing active hash to fall back to model equality")
		}
		if !projection.IsSameOriginModel(map[string]any{"model": "oa/o3"}, "oa/o3", "hash_v1") {
			t.Fatal("expected missing msg hash to fall back to model equality")
		}
	})

	t.Run("BuildProtocolToolIDMap_FastPathAndDeterministicRemapWithCollision", func(t *testing.T) {
		compliant := []map[string]any{
			{"role": "assistant", "toolCalls": []map[string]any{{"id": "call_ok-1", "name": "f", "arguments": "{}"}}},
			{"role": "tool", "callId": "call_ok-1", "content": "ok"},
		}
		if m := projection.BuildProtocolToolIDMap(compliant, "anthropic-messages"); len(m) != 0 {
			t.Fatalf("expected empty map on compliant fast-path, got %v", m)
		}

		badID := "call:illegal/chars!"
		expectedBase := "tc_" + util.SHA256Hex([]byte(badID))[:24]
		withCollision := []map[string]any{
			{
				"role": "assistant",
				"toolCalls": []map[string]any{
					{"id": expectedBase, "name": "f0", "arguments": "{}"},
					{"id": badID, "name": "f1", "arguments": "{}"},
				},
			},
			{"role": "tool", "callId": badID, "content": "res"},
		}
		m := projection.BuildProtocolToolIDMap(withCollision, "anthropic-messages")
		if got := m[badID]; got != expectedBase+"_1" {
			t.Fatalf("expected collision-avoiding %q, got %q", expectedBase+"_1", got)
		}
		if _, remapped := m[expectedBase]; remapped {
			t.Fatalf("valid reserved ID must not be remapped")
		}

		// chat-completions enforces len <= 40; openai-responses enforces len <= 64.
		id45 := strings.Repeat("a", 45)
		msgs45 := []map[string]any{{"role": "tool", "callId": id45, "content": "ok"}}
		if mChat := projection.BuildProtocolToolIDMap(msgs45, "chat-completions"); len(mChat) != 1 {
			t.Fatalf("expected 45-char ID remapped in chat-completions, got %v", mChat)
		}
		if mResp := projection.BuildProtocolToolIDMap(msgs45, "openai-responses"); len(mResp) != 0 {
			t.Fatalf("expected 45-char ID compliant in openai-responses, got %v", mResp)
		}
	})

	t.Run("SanitizeWireToolArguments", func(t *testing.T) {
		// Valid object passthrough preserves exact KV cache bytes (including whitespace/key order).
		rawObj := `{ "b": 1, "a": "x" }`
		obj, enc := projection.SanitizeWireToolArguments(rawObj)
		if enc != rawObj {
			t.Fatalf("expected verbatim object passthrough %q, got %q", rawObj, enc)
		}
		if obj["a"] != "x" {
			t.Fatalf("expected parsed object, got %#v", obj)
		}

		// Non-object valid JSON -> {"_value": parsed}.
		obj2, enc2 := projection.SanitizeWireToolArguments(`[1,2,3]`)
		if _, ok := obj2["_value"]; !ok || !strings.Contains(enc2, `"_value"`) {
			t.Fatalf("expected _value wrap for non-object JSON, got obj=%#v enc=%q", obj2, enc2)
		}

		// Invalid/truncated JSON -> {"_raw": TruncateUTF8Bytes(raw, 8192)}, NEVER silent "{}".
		hugeInvalid := "{" + strings.Repeat("你", 9_000)
		obj3, enc3 := projection.SanitizeWireToolArguments(hugeInvalid)
		rawField, ok := obj3["_raw"].(string)
		if !ok || rawField == "" {
			t.Fatalf("expected non-empty _raw fallback, got obj=%#v enc=%q", obj3, enc3)
		}
		if len(rawField) > projection.WireRawArgumentsFallbackBytes || len(rawField) != 8_191 {
			t.Fatalf("expected <= 8192 UTF-8 bytes (8191 for '{'+2730*'你') in _raw, got %d bytes", len(rawField))
		}
		if enc3 == "{}" {
			t.Fatal("invalid JSON must NEVER silently degrade to {}")
		}

		// Empty / whitespace -> "{}".
		obj4, enc4 := projection.SanitizeWireToolArguments("   ")
		if len(obj4) != 0 || enc4 != "{}" {
			t.Fatalf("expected empty object for whitespace, got obj=%#v enc=%q", obj4, enc4)
		}
	})
}

// ==================== 2. Wire: SSE, Usage, Overflow, Retry-After, Proxy, Diagnostics ====================

func TestWireSSEParser(t *testing.T) {
	// Split-chunk byte-0 BOM stripped only at byte 0; mid-stream U+FEFF preserved.
	p := wire.NewSSEParser(1024, wire.FrameLimit)
	for _, b := range []byte{0xEF, 0xBB, 0xBF} {
		evs, err := p.Push([]byte{b})
		if err != nil || len(evs) != 0 {
			t.Fatalf("unexpected BOM push result: evs=%v err=%v", evs, err)
		}
	}
	evs, err := p.Push([]byte("event: msg\nid: 42\ndata: \uFEFFok\r\n\r\n"))
	if err != nil || len(evs) != 1 {
		t.Fatalf("expected 1 event, got evs=%v err=%v", evs, err)
	}
	if !evs[0].HasEvent || evs[0].Event != "msg" || !evs[0].HasID || evs[0].ID != "42" || evs[0].Data != "\uFEFFok" {
		t.Fatalf("unexpected parsed SSE event: %+v", evs[0])
	}

	// Multi-byte UTF-8 split byte-by-byte + CRLF/CR/LF mixed.
	p2 := wire.NewSSEParser(4096, wire.FrameLimit)
	payload := []byte("data: 你好😀\rdata: line2\r\n\n")
	var out []wire.SSEEvent
	for i := range len(payload) {
		e, err := p2.Push(payload[i : i+1])
		if err != nil {
			t.Fatalf("byte %d failed: %v", i, err)
		}
		out = append(out, e...)
	}
	if len(out) != 1 || out[0].Data != "你好😀\nline2" {
		t.Fatalf("unexpected multi-line UTF-8 SSE event: %+v", out)
	}

	// Invalid UTF-8 rejected with ErrSSEInvalidUTF8.
	pBad := wire.NewSSEParser(1024, wire.FrameLimit)
	if _, err := pBad.Push([]byte("data: \xff\n\n")); !stderrors.Is(err, wire.ErrSSEInvalidUTF8) {
		t.Fatalf("expected ErrSSEInvalidUTF8, got %v", err)
	}

	// Frame limit enforced; standalone comments do not exhaust frame limit.
	pFrame := wire.NewSSEParser(10_000, 32)
	for range 20 {
		if _, err := pFrame.Push([]byte(": keep-alive\n")); err != nil {
			t.Fatalf("standalone comment should not trip frame limit: %v", err)
		}
	}
	if _, err := pFrame.Push([]byte("data: " + strings.Repeat("x", 40) + "\n\n")); !stderrors.Is(err, wire.ErrSSEFrameTooLarge) {
		t.Fatalf("expected ErrSSEFrameTooLarge, got %v", err)
	}

	// Unterminated data line -> TruncatedTail = true.
	pTrunc := wire.NewSSEParser(1024, wire.FrameLimit)
	if _, err := pTrunc.Push([]byte("data: {\"half")); err != nil {
		t.Fatalf("push failed: %v", err)
	}
	fin, err := pTrunc.Finish()
	if err != nil || !fin.TruncatedTail || fin.TrailingEvent != nil {
		t.Fatalf("expected TruncatedTail=true, got %+v err=%v", fin, err)
	}
}

func TestWireContextOverflowAndRetryAfterAndErrorClassification(t *testing.T) {
	// Exclusion tokens checked FIRST must block misclassification even with overflow phrases.
	for _, excluded := range []string{
		"Request too large: exceeds tokens per minute (TPM) limit",
		"Too many tokens per minute",
		"RPM quota exceeded: prompt is too long",
		"Daily quota exceeded: token limit exceeded",
		"max_tokens exceeds context limit",
		"max_output_tokens is larger than context window exceeded",
		"max_completion_tokens exceeded maximum context length",
	} {
		if wire.IsContextOverflow(excluded) {
			t.Fatalf("exclusion guard failed for %q", excluded)
		}
	}

	// High-confidence, guarded, and size-guarded (with token/context/prompt evidence) phrases.
	for _, positive := range []string{
		"This model's maximum context length is 8192 tokens.",
		"Prompt is too long: 205000 tokens > 200000 maximum",
		"request too large",
		"request size exceeds limit for context window",
	} {
		if !wire.IsContextOverflow(positive) {
			t.Fatalf("expected context overflow for %q", positive)
		}
	}
	// Size-guarded WITHOUT token/context/prompt evidence must NOT classify as context-overflow.
	if wire.IsContextOverflow("request size exceeds 10MB body upload cap") {
		t.Fatal("size-guarded phrase without token/context/prompt evidence should not match")
	}

	// Retry-After parsing: delta-seconds capped at 300_000 ms + strict RFC 7231 IMF-fixdate.
	if ms, ok := wire.ParseRetryAfterMS("12", 1_000_000); !ok || ms != 12_000 {
		t.Fatalf("expected 12000ms, got (%d, %v)", ms, ok)
	}
	if ms, ok := wire.ParseRetryAfterMS("999999999999999999999", 1_000_000); !ok || ms != 300_000 {
		t.Fatalf("expected capped 300000ms, got (%d, %v)", ms, ok)
	}
	// Leap year 2024-02-29 12:00:30 GMT vs now = 2024-02-29 12:00:00 GMT -> 30_000 ms.
	nowBase := time.Date(2024, 2, 29, 12, 0, 0, 0, time.UTC).UnixMilli()
	if ms, ok := wire.ParseRetryAfterMS("Thu, 29 Feb 2024 12:00:30 GMT", nowBase); !ok || ms != 30_000 {
		t.Fatalf("expected 30000ms IMF-fixdate, got (%d, %v)", ms, ok)
	}
	// Valid past date -> (0, true).
	if ms, ok := wire.ParseRetryAfterMS("Thu, 29 Feb 2024 11:59:00 GMT", nowBase); !ok || ms != 0 {
		t.Fatalf("expected 0ms for past IMF-fixdate, got (%d, %v)", ms, ok)
	}
	// Non-leap Feb 29 -> rejected!
	if _, ok := wire.ParseRetryAfterMS("Fri, 29 Feb 2025 12:00:30 GMT", nowBase); ok {
		t.Fatal("expected invalid non-leap Feb 29 to be rejected")
	}

	// HTTP 407 fast-return: non-retryable invalid-request, zero details.
	e407 := wire.ClassifyResponseError(407, "context_length_exceeded")
	if e407.Code != "invalid-request" || e407.Retryable || e407.Details != nil {
		t.Fatalf("unexpected 407 error: %+v", e407)
	}

	// Google gRPC tokens MUST NOT map to retryable transport/rate-limit/auth.
	now := time.Now()
	for _, grpc := range []string{"RESOURCE_EXHAUSTED", "UNAVAILABLE", "UNAUTHENTICATED", "PERMISSION_DENIED"} {
		err := wire.ClassifySSEErrorFrame(map[string]any{"error": map[string]any{"type": grpc}}, now, 10)
		if err.Code != "model-error" || err.Retryable {
			t.Fatalf("gRPC token %s must map to non-retryable model-error, got %+v", grpc, err)
		}
	}

	// Gemini top-level array rejected on 2xx non-SSE; Cloudflare errors[] classified.
	geminiBody := []byte(`[{"error":{"code":"rate_limit_exceeded"}}]`)
	gErr := wire.ClassifyNonSSEError(200, geminiBody, false, now, uint64(len(geminiBody)))
	if gErr.Code != "invalid-stream" {
		t.Fatalf("expected Gemini array to be invalid-stream, got %+v", gErr)
	}
	cfBody := []byte(`{"errors":[{"code":"rate_limit_exceeded","message":"sk-raw-unredacted-upstream"}]}`)
	cfErr := wire.ClassifyNonSSEError(200, cfBody, false, now, uint64(len(cfBody)))
	cfUp, _ := cfErr.Details["upstream"].(map[string]any)
	if cfErr.Code != "rate-limit" || !cfErr.Retryable || cfUp["code"] != "rate_limit_exceeded" || cfUp["message"] != "sk-raw-unredacted-upstream" {
		t.Fatalf("unexpected Cloudflare classification: %+v", cfErr)
	}
}

func TestWireProxyConfigAndNoProxy(t *testing.T) {
	// Credential redaction in String() and GoString().
	cfg := wire.ProxyConfig{
		Mode: wire.ProxyCustom,
		Custom: wire.CustomProxyConfig{
			HTTPProxy:  "http://alice_secret:p4ssw0rd@proxy.corp:8080",
			HTTPSProxy: "https://bob_secret@proxy.corp:8443/",
			NoProxy:    []string{"localhost", "127.0.0.0/8"},
		},
	}
	for _, formatted := range []string{cfg.String(), fmt.Sprintf("%#v", cfg)} {
		if strings.Contains(formatted, "alice_secret") || strings.Contains(formatted, "p4ssw0rd") || strings.Contains(formatted, "bob_secret") {
			t.Fatalf("proxy credentials leaked in formatted string: %s", formatted)
		}
		if !strings.Contains(formatted, "http://***@proxy.corp:8080") {
			t.Fatalf("expected redacted userinfo in %s", formatted)
		}
	}

	// Eager validation returns 400 invalid-proxy.
	for _, bad := range []wire.ProxyConfig{
		{Mode: wire.ProxyCustom, Custom: wire.CustomProxyConfig{}},
		{Mode: wire.ProxyCustom, Custom: wire.CustomProxyConfig{HTTPProxy: "socks5://127.0.0.1:1080"}},
		{Mode: wire.ProxyCustom, Custom: wire.CustomProxyConfig{HTTPProxy: "http://127.0.0.1:8080/path"}},
		{Mode: wire.ProxyCustom, Custom: wire.CustomProxyConfig{HTTPProxy: "http://127.0.0.1:8080", NoProxy: []string{"*.example.com"}}},
		{Mode: wire.ProxyCustom, Custom: wire.CustomProxyConfig{HTTPProxy: "http://127.0.0.1:8080", NoProxy: []string{"10.0.0.0/33"}}},
	} {
		_, err := wire.BuildHTTPClient(bad)
		se, ok := errors.AsServiceError(err)
		if !ok || se.Code != "invalid-proxy" || se.Status != 400 {
			t.Fatalf("expected 400 invalid-proxy for %s, got %v", bad, err)
		}
	}

	// Unified MatchNoProxy: *, exact host/IP, [::1]/::1, :port, domain suffix (never IP), IPv4/IPv6 CIDR.
	if !wire.MatchNoProxy("127.0.0.1", 8080, []string{"*"}) || !wire.MatchNoProxy("::1", 8080, []string{"*"}) {
		t.Fatal("* must match IP literals")
	}
	if !wire.MatchNoProxy("api.Example.COM", 443, []string{".example.com:443"}) {
		t.Fatal("expected case-insensitive domain suffix + port match")
	}
	if wire.MatchNoProxy("api.example.com", 80, []string{".example.com:443"}) {
		t.Fatal("expected port mismatch")
	}
	if wire.MatchNoProxy("notexample.com", 443, []string{"example.com"}) {
		t.Fatal("domain suffix must respect dot boundary")
	}
	if wire.MatchNoProxy("127.0.0.1", 80, []string{"1", ".0.1"}) {
		t.Fatal("domain suffix must NEVER match IP literals")
	}
	if !wire.MatchNoProxy("[::1]", 9090, []string{"::1"}) || !wire.MatchNoProxy("::1", 8080, []string{"[::1]:8080"}) {
		t.Fatal("IPv6 bracketed/unbracketed matching failed")
	}
	if wire.MatchNoProxy("::1", 9090, []string{"[::1]:8080"}) {
		t.Fatal("IPv6 port mismatch should fail")
	}
	if !wire.MatchNoProxy("10.1.2.3", 80, []string{"10.0.0.0/8"}) || wire.MatchNoProxy("11.0.0.1", 80, []string{"10.0.0.0/8"}) {
		t.Fatal("IPv4 CIDR matching failed")
	}
	if !wire.MatchNoProxy("fe80::1", 80, []string{"fe80::/10"}) || wire.MatchNoProxy("2001:db8::1", 80, []string{"fe80::/10"}) {
		t.Fatal("IPv6 CIDR matching failed")
	}

	// ProxyEnv fail-closed on socks5:// -> retryable transport/send-exception with zero env leakage.
	t.Setenv("HTTP_PROXY", "socks5://secret_user:secret_pass@127.0.0.1:1080")
	t.Setenv("NO_PROXY", "")
	t.Setenv("no_proxy", "")
	t.Setenv("http_proxy", "")

	envProto, err := llm.NewDefaultProtocolWithProxy(wire.ProxyConfig{Mode: wire.ProxyEnv})
	if err != nil {
		t.Fatalf("NewDefaultProtocolWithProxy(ProxyEnv): %v", err)
	}
	_, streamErr := envProto.Stream(t.Context(), wire.ModelRequest{
		Provider: map[string]any{
			"id":      "p",
			"type":    "chat-completions",
			"baseUrl": "http://127.0.0.1:1/v1",
			"auth":    map[string]any{"scheme": "bearer", "credentialRef": "k"},
		},
		Model:           "m",
		MaxOutputTokens: 128,
		Messages:        []map[string]any{{"role": "user", "content": "hi"}},
		Credential:      "tok",
	})
	me, ok := errors.AsModelError(streamErr)
	if !ok || me.Code != "transport" || !me.Retryable {
		t.Fatalf("expected retryable transport for socks5 env proxy, got %v", streamErr)
	}
	trDetails, _ := me.Details["transport"].(map[string]any)
	if trDetails["source"] != "send-exception" {
		t.Fatalf("expected source=send-exception, got %#v", me.Details)
	}
	if strings.Contains(fmt.Sprintf("%+v", me), "secret_user") || strings.Contains(fmt.Sprintf("%+v", me), "socks5") {
		t.Fatalf("env proxy leaked into error: %+v", me)
	}

	// ProxyNone completely ignores HTTP_PROXY=socks5:// and talks directly to local httptest server!
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"direct\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n")
	}))
	defer srv.Close()

	directProto := llm.NewDefaultProtocol()
	out, err := llm.RunModelAttempt(t.Context(), directProto, wire.ModelRequest{
		Provider: map[string]any{
			"id":      "p",
			"type":    "chat-completions",
			"baseUrl": srv.URL,
			"auth":    map[string]any{"scheme": "bearer", "credentialRef": "k"},
		},
		Model:           "m",
		MaxOutputTokens: 128,
		Messages:        []map[string]any{{"role": "user", "content": "hi"}},
		Credential:      "tok",
	}, nil)
	if err != nil || out.Text != "direct" {
		t.Fatalf("ProxyNone should bypass env proxy; got out=%+v err=%v", out, err)
	}

	// Custom forward HTTP proxy routing + 407 fast-return.
	var proxyHits atomic.Int32
	proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		proxyHits.Add(1)
		if r.Header.Get("Proxy-Authorization") == "" {
			w.WriteHeader(http.StatusProxyAuthRequired)
			_, _ = io.WriteString(w, `{"error":{"code":"context_length_exceeded"}}`)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"via-proxy\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n")
	}))
	defer proxySrv.Close()

	// Unauthenticated proxy -> 407 fast-return invalid-request with ZERO details.
	p407, err := llm.NewDefaultProtocolWithProxy(wire.ProxyConfig{
		Mode:   wire.ProxyCustom,
		Custom: wire.CustomProxyConfig{HTTPProxy: proxySrv.URL},
	})
	if err != nil {
		t.Fatalf("BuildHTTPClient failed: %v", err)
	}
	_, err407 := llm.RunModelAttempt(t.Context(), p407, wire.ModelRequest{
		Provider: map[string]any{
			"id":      "p",
			"type":    "chat-completions",
			"baseUrl": "http://upstream.invalid/v1",
			"auth":    map[string]any{"scheme": "bearer", "credentialRef": "k"},
		},
		Model:           "m",
		MaxOutputTokens: 64,
		Messages:        []map[string]any{{"role": "user", "content": "hi"}},
		Credential:      "tok",
	}, nil)
	me407, ok := errors.AsModelError(err407)
	if !ok || me407.Code != "invalid-request" || me407.Retryable || me407.Details != nil {
		t.Fatalf("expected 407 -> non-retryable invalid-request zero details, got %+v", err407)
	}

	// Authenticated proxy URL -> succeeds via proxy!
	pu, _ := url.Parse(proxySrv.URL)
	pu.User = url.UserPassword("u", "p")
	pAuth, err := llm.NewDefaultProtocolWithProxy(wire.ProxyConfig{
		Mode:   wire.ProxyCustom,
		Custom: wire.CustomProxyConfig{HTTPProxy: pu.String()},
	})
	if err != nil {
		t.Fatalf("proxy auth protocol: %v", err)
	}
	outProxy, err := llm.RunModelAttempt(t.Context(), pAuth, wire.ModelRequest{
		Provider: map[string]any{
			"id":      "p",
			"type":    "chat-completions",
			"baseUrl": "http://upstream.invalid/v1",
			"auth":    map[string]any{"scheme": "bearer", "credentialRef": "k"},
		},
		Model:           "m",
		MaxOutputTokens: 64,
		Messages:        []map[string]any{{"role": "user", "content": "hi"}},
		Credential:      "tok",
	}, nil)
	if err != nil || outProxy.Text != "via-proxy" || proxyHits.Load() < 2 {
		t.Fatalf("expected proxied success, got out=%+v err=%v hits=%d", outProxy, err, proxyHits.Load())
	}
}

// ==================== 3. Chat Completions End-to-End & Wire Body Tests ====================

func TestChatCompletionsWireAndStreaming(t *testing.T) {
	// Verify BuildWireBody: same-origin gating, assistant merging, empty assistant skip,
	// in-place tool image fallback, Layer 7 notice folding, tool ID remapping, arg sanitization.
	req := wire.ModelRequest{
		Provider: map[string]any{
			"id":   "oa",
			"type": "chat-completions",
		},
		Model:                  "gpt-5",
		ActiveModelKey:         "oa/gpt-5",
		ActiveModelBindingHash: "h_new",
		System:                 "Base system",
		MaxOutputTokens:        1024,
		Messages: []map[string]any{
			{"role": "user", "content": "first"},
			// Foreign/different-hash assistant -> reasoning_content MUST be stripped!
			{
				"role":             "assistant",
				"model":            "oa/gpt-5",
				"modelBindingHash": "h_old",
				"content":          "part1",
				"blocks":           []map[string]any{{"type": "reasoning", "text": "foreign thought"}},
			},
			// Empty assistant -> MUST be skipped!
			{
				"role":    "assistant",
				"model":   "oa/gpt-5",
				"content": "",
			},
			// Adjacent same-origin assistant without toolCalls -> merged with part1 & carries reasoning_content!
			{
				"role":             "assistant",
				"model":            "oa/gpt-5",
				"modelBindingHash": "h_new",
				"content":          "part2",
				"blocks":           []map[string]any{{"type": "reasoning", "text": "same-origin thought"}},
			},
			// Tool call with malformed args + tool result with live image -> degraded in-place!
			{
				"role":             "assistant",
				"model":            "oa/gpt-5",
				"modelBindingHash": "h_new",
				"content":          "",
				"toolCalls": []map[string]any{
					{"id": strings.Repeat("x", 45), "name": "inspect", "arguments": `{"truncated`},
				},
			},
			{
				"role":    "tool",
				"callId":  strings.Repeat("x", 45),
				"content": "screenshot ready",
				"parts": []map[string]any{
					{"type": "image", "mediaType": "image/png", "data": "AAAA", "bytes": 3, "artifactRef": "ref123"},
				},
			},
			{"role": "user", "content": "now finish"},
			{"role": "event", "event": "task_board_notice", "content": "<tb/>"},
			{"role": "event", "event": "tool_changes_notice", "content": "<tc/>"},
		},
	}

	body, err := chat.BuildWireBody(req)
	if err != nil {
		t.Fatalf("BuildWireBody: %v", err)
	}
	if body["max_completion_tokens"] != uint64(1024) {
		t.Fatalf("expected default max_completion_tokens=1024, got %#v", body["max_completion_tokens"])
	}
	msgs := body["messages"].([]map[string]any)
	// Expected: system, user("first"), merged assistant("part1\n\npart2"), assistant(tool_calls), tool(in-place image), user("now finish\n\n<tb/>\n\n<tc/>")
	if len(msgs) != 6 {
		t.Fatalf("expected 6 wire messages, got %d: %#v", len(msgs), msgs)
	}
	if msgs[2]["content"] != "part1\n\npart2" || msgs[2]["reasoning_content"] != "same-origin thought" {
		t.Fatalf("unexpected merged assistant: %#v", msgs[2])
	}
	tcs := msgs[3]["tool_calls"].([]map[string]any)
	mappedID := tcs[0]["id"].(string)
	if !strings.HasPrefix(mappedID, "tc_") || len(mappedID) > 40 {
		t.Fatalf("expected remapped tool ID <= 40 chars, got %q", mappedID)
	}
	fnArgs := tcs[0]["function"].(map[string]any)["arguments"].(string)
	if !strings.Contains(fnArgs, `"_raw"`) {
		t.Fatalf("expected _raw sanitized args, got %q", fnArgs)
	}
	if msgs[4]["role"] != "tool" || msgs[4]["tool_call_id"] != mappedID {
		t.Fatalf("expected paired remapped tool message, got %#v", msgs[4])
	}
	if !strings.Contains(msgs[4]["content"].(string), "[Image omitted in chat-completions tool result: mediaType=image/png, bytes=3, ref=ref123]") {
		t.Fatalf("expected in-place image degradation in tool content, got %q", msgs[4]["content"])
	}
	if msgs[5]["content"] != "now finish\n\n<tb/>\n\n<tc/>" {
		t.Fatalf("expected Layer 7 notices folded onto tail user, got %q", msgs[5]["content"])
	}

	// Real httptest.NewServer streaming test: reasoning + text + tool_calls + usage finalFields.
	var capturedAuth string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		capturedAuth = r.Header.Get("Authorization")
		w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
		flusher, _ := w.(http.Flusher)
		chunks := []string{
			`data: {"choices":[{"index":0,"delta":{"reasoning_content":"step1 "}}]}` + "\n\n",
			`data: {"choices":[{"index":0,"delta":{"content":"calling tool"}}]}` + "\n\n",
			`data: {"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"call_1","type":"function","function":{"name":"lookup","arguments":"{\"q\":"}}]}}]}` + "\n\n",
			`data: {"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"\"go\"}"}}]}}]}` + "\n\n",
			`data: {"choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}]}` + "\n\n",
			`data: {"choices":[],"usage":{"prompt_tokens":120,"completion_tokens":30,"prompt_tokens_details":{"cached_tokens":40},"completion_tokens_details":{"reasoning_tokens":12}}}` + "\n\n",
			"data: [DONE]\n\n",
		}
		for _, c := range chunks {
			_, _ = io.WriteString(w, c)
			if flusher != nil {
				flusher.Flush()
			}
		}
	}))
	defer srv.Close()

	var deltas []wire.ModelEvent
	out, err := llm.RunModelAttempt(t.Context(), llm.NewDefaultProtocol(), wire.ModelRequest{
		Provider: map[string]any{
			"id":      "oa",
			"type":    "chat-completions",
			"baseUrl": srv.URL,
			"auth":    map[string]any{"scheme": "bearer", "credentialRef": "k"},
		},
		Model:           "gpt-5",
		MaxOutputTokens: 256,
		Messages:        []map[string]any{{"role": "user", "content": "go"}},
		Credential:      "secret-token",
	}, func(ev wire.ModelEvent) {
		deltas = append(deltas, ev)
	})
	if err != nil {
		t.Fatalf("Chat RunModelAttempt failed: %v", err)
	}
	if capturedAuth != "Bearer secret-token" {
		t.Fatalf("unexpected auth header: %q", capturedAuth)
	}
	if out.StopReason != "tools" || out.Text != "calling tool" || len(out.ToolCalls) != 1 {
		t.Fatalf("unexpected chat outcome: %+v", out)
	}
	if out.ToolCalls[0].ID != "call_1" || out.ToolCalls[0].Name != "lookup" || out.ToolCalls[0].Arguments != `{"q":"go"}` {
		t.Fatalf("unexpected tool call: %+v", out.ToolCalls[0])
	}
	if len(deltas) != 2 || deltas[0].Kind != wire.EventReasoningDelta || deltas[1].Kind != wire.EventTextDelta {
		t.Fatalf("unexpected deltas: %+v", deltas)
	}
	if out.Usage.Input == nil || *out.Usage.Input != 120 || out.Usage.CacheRead == nil || *out.Usage.CacheRead != 40 || out.Usage.Reasoning == nil || *out.Usage.Reasoning != 12 {
		t.Fatalf("unexpected usage: %+v", out.Usage)
	}
	if len(out.FinalFields) != 4 {
		t.Fatalf("expected 4 finalFields, got %v", out.FinalFields)
	}
}

func TestChatInvalidStreamReasons(t *testing.T) {
	cases := []struct {
		name         string
		disallowTool bool
		sse          string
		wantReason   string
	}{
		{
			name:       "malformed-json",
			sse:        "data: {not-json\n\n",
			wantReason: "malformed-json",
		},
		{
			name:       "non-object-frame",
			sse:        "data: [1,2]\n\n",
			wantReason: "non-object-frame",
		},
		{
			name:       "invalid-choices",
			sse:        "data: {\"choices\":\"bad\"}\n\n",
			wantReason: "invalid-choices",
		},
		{
			name:       "conflicting-tool-identity",
			sse:        "data: {\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"c1\",\"function\":{\"name\":\"a\"}}]}}]}\n\ndata: {\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"c2\",\"function\":{\"name\":\"a\"}}]}}]}\n\n",
			wantReason: "conflicting-tool-identity",
		},
		{
			name:         "disallowed-tool-call",
			disallowTool: true,
			sse:          "data: {\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"c1\",\"function\":{\"name\":\"a\",\"arguments\":\"{}\"}}]},\"finish_reason\":\"length\"}]}\n\ndata: [DONE]\n\n",
			wantReason:   "disallowed-tool-call",
		},
		{
			name:       "duplicate-tool-id",
			sse:        "data: {\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"dup\",\"function\":{\"name\":\"a\"}},{\"index\":1,\"id\":\"dup\",\"function\":{\"name\":\"b\"}}]},\"finish_reason\":\"tool_calls\"}]}\n\ndata: [DONE]\n\n",
			wantReason: "duplicate-tool-id",
		},
		{
			name:       "empty-tool-stop",
			sse:        "data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"tool_calls\"}]}\n\ndata: [DONE]\n\n",
			wantReason: "empty-tool-stop",
		},
		{
			name:       "unexpected-post-terminal-output",
			sse:        "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\n\ndata: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"late\"}}]}\n\n",
			wantReason: "unexpected-post-terminal-output",
		},
		{
			name:       "legacy-function-call",
			sse:        "data: {\"choices\":[{\"index\":0,\"delta\":{\"function_call\":{\"name\":\"old\"}},\"finish_reason\":\"function_call\"}]}\n\ndata: [DONE]\n\n",
			wantReason: "legacy-function-call",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = io.WriteString(w, tc.sse)
			}))
			defer srv.Close()

			choice := ""
			if tc.disallowTool {
				choice = "none"
			}
			_, err := llm.RunModelAttempt(t.Context(), llm.NewDefaultProtocol(), wire.ModelRequest{
				Provider: map[string]any{
					"id":      "p",
					"type":    "chat-completions",
					"baseUrl": srv.URL,
					"auth":    map[string]any{"scheme": "bearer", "credentialRef": "k"},
				},
				Model:           "m",
				ToolChoice:      choice,
				MaxOutputTokens: 64,
				Messages:        []map[string]any{{"role": "user", "content": "hi"}},
				Credential:      "tok",
			}, nil)
			me, ok := errors.AsModelError(err)
			if !ok || me.Code != "invalid-stream" || me.Details["reason"] != tc.wantReason {
				t.Fatalf("expected invalid-stream reason=%q, got %+v", tc.wantReason, err)
			}
		})
	}
}

// ==================== 4. OpenAI Responses End-to-End & Wire Body Tests ====================

func TestOpenAIResponsesWireAndStreaming(t *testing.T) {
	// Verify reasoningFormat "content" vs "summary", orphan encrypted_content block, effort "none" vs "high",
	// IsSameOriginModel stripping, empty output_text skipping, and Layer 7 notice folding.
	reqHigh := wire.ModelRequest{
		Provider:               map[string]any{"id": "oa", "type": "openai-responses"},
		Model:                  "o3",
		ActiveModelKey:         "oa/o3",
		ActiveModelBindingHash: "h1",
		System:                 "Be concise",
		ReasoningEffort:        "high",
		MaxOutputTokens:        2048,
		Messages: []map[string]any{
			{"role": "user", "content": "solve"},
			// Same-origin content format without encrypted_content -> id omitted, content emitted!
			{
				"role":             "assistant",
				"model":            "oa/o3",
				"modelBindingHash": "h1",
				"content":          "ans1",
				"blocks": []map[string]any{
					{
						"type":             "reasoning",
						"reasoningFormat":  "content",
						"reasoningId":      "rs_no_enc",
						"text":             "raw chain",
						"reasoningSummary": "short sum",
					},
					{"type": "text", "text": "ans1"},
				},
			},
			// Same-origin official summary WITH encrypted_content + orphan check:
			// This assistant has NO text and NO toolCalls -> orphan encrypted_content MUST be blocked!
			{
				"role":             "assistant",
				"model":            "oa/o3",
				"modelBindingHash": "h1",
				"content":          "",
				"blocks": []map[string]any{
					{
						"type":             "reasoning",
						"reasoningId":      "rs_orphan",
						"text":             "orphan summary",
						"encryptedContent": "enc_orphan",
					},
				},
			},
			// Same-origin official summary WITH encrypted_content AND following text -> emitted without `content`!
			{
				"role":             "assistant",
				"model":            "oa/o3",
				"modelBindingHash": "h1",
				"content":          "ans2",
				"blocks": []map[string]any{
					{
						"type":             "reasoning",
						"reasoningId":      "rs_sum",
						"text":             "official sum",
						"encryptedContent": "enc_ok",
					},
					{"type": "text", "text": "ans2"},
				},
			},
			// Cross-origin assistant -> reasoning stripped!
			{
				"role":             "assistant",
				"model":            "oa/other",
				"modelBindingHash": "h1",
				"content":          "foreign",
				"blocks": []map[string]any{
					{
						"type":             "reasoning",
						"reasoningFormat":  "content",
						"text":             "foreign chain",
						"encryptedContent": "enc_foreign",
					},
				},
			},
			{"role": "event", "event": "route_handoff", "content": "switched", "meta": map[string]any{"secret": "no"}},
			{"role": "event", "event": "task_board_notice", "content": "<tb/>"},
		},
	}

	body, err := responses.BuildWireBody(reqHigh)
	if err != nil {
		t.Fatalf("responses.BuildWireBody: %v", err)
	}
	if body["store"] != false {
		t.Fatalf("expected store=false, got %#v", body["store"])
	}
	if body["instructions"] != "Be concise" {
		t.Fatalf("unexpected instructions: %#v", body["instructions"])
	}
	inc, _ := body["include"].([]string)
	if len(inc) != 1 || inc[0] != "reasoning.encrypted_content" {
		t.Fatalf("expected include=[reasoning.encrypted_content], got %#v", body["include"])
	}
	rawJSON, _ := json.Marshal(body)
	jsonStr := string(rawJSON)
	if strings.Contains(jsonStr, "rs_no_enc") {
		t.Fatalf("reasoning id must be omitted when encryptedContent is absent: %s", jsonStr)
	}
	if strings.Contains(jsonStr, "enc_orphan") {
		t.Fatalf("orphan encrypted_content must be blocked: %s", jsonStr)
	}
	if strings.Contains(jsonStr, "foreign chain") || strings.Contains(jsonStr, "enc_foreign") {
		t.Fatalf("cross-origin reasoning must be stripped: %s", jsonStr)
	}
	if strings.Contains(jsonStr, `"secret":"no"`) {
		t.Fatalf("event meta leaked on wire: %s", jsonStr)
	}
	if !strings.Contains(jsonStr, `"type":"reasoning_text"`) || !strings.Contains(jsonStr, `"encrypted_content":"enc_ok"`) {
		t.Fatalf("missing expected content/summary reasoning items: %s", jsonStr)
	}

	// effort == "none" -> ONLY {"effort":"none"}, NO include!
	reqNone := reqHigh
	reqNone.ReasoningEffort = "none"
	bodyNone, err := responses.BuildWireBody(reqNone)
	if err != nil {
		t.Fatalf("responses.BuildWireBody(none): %v", err)
	}
	if _, hasInclude := bodyNone["include"]; hasInclude {
		t.Fatalf("effort=none must not set include: %#v", bodyNone)
	}
	rObj := bodyNone["reasoning"].(map[string]any)
	if len(rObj) != 1 || rObj["effort"] != "none" {
		t.Fatalf("effort=none must send only {effort:none}, got %#v", rObj)
	}

	// Streaming httptest server for Responses: reasoning_text + summary_text + encrypted_content + text + function_call.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		frames := []string{
			`{"type":"response.output_item.added","output_index":0,"item":{"type":"reasoning","id":"rs_1"}}`,
			`{"type":"response.reasoning_summary_text.delta","output_index":0,"item_id":"rs_1","summary_index":0,"delta":"sum part"}`,
			`{"type":"response.reasoning_text.delta","output_index":0,"item_id":"rs_1","delta":"chain part"}`,
			`{"type":"response.output_item.done","output_index":0,"item":{"type":"reasoning","id":"rs_1","encrypted_content":"enc_xyz"}}`,
			`{"type":"response.output_text.delta","output_index":1,"content_index":0,"delta":"hello responses"}`,
			`{"type":"response.output_item.added","output_index":2,"item":{"type":"function_call","id":"fc_1","call_id":"call_r1","name":"search","arguments":""}}`,
			`{"type":"response.function_call_arguments.delta","output_index":2,"item_id":"fc_1","delta":"{\"k\":1}"}`,
			`{"type":"response.output_item.done","output_index":2,"item":{"type":"function_call","id":"fc_1","call_id":"call_r1","name":"search","arguments":"{\"k\":1}"}}`,
			`{"type":"response.completed","response":{"status":"completed","usage":{"input_tokens":80,"output_tokens":20,"input_tokens_details":{"cached_tokens":10},"output_tokens_details":{"reasoning_tokens":7}}}}`,
		}
		for _, f := range frames {
			_, _ = io.WriteString(w, "data: "+f+"\n\n")
		}
	}))
	defer srv.Close()

	out, err := llm.RunModelAttempt(t.Context(), llm.NewDefaultProtocol(), wire.ModelRequest{
		Provider: map[string]any{
			"id":      "oa",
			"type":    "openai-responses",
			"baseUrl": srv.URL,
			"auth":    map[string]any{"scheme": "bearer", "credentialRef": "k"},
		},
		Model:           "o3",
		MaxOutputTokens: 512,
		Messages:        []map[string]any{{"role": "user", "content": "hi"}},
		Credential:      "tok",
	}, nil)
	if err != nil {
		t.Fatalf("Responses RunModelAttempt: %v", err)
	}
	if out.StopReason != "tools" || out.Text != "hello responses" || len(out.ToolCalls) != 1 {
		t.Fatalf("unexpected responses outcome: %+v", out)
	}
	if len(out.Blocks) != 2 || out.Blocks[0]["reasoningFormat"] != "content" || out.Blocks[0]["reasoningSummary"] != "sum part" || out.Blocks[0]["encryptedContent"] != "enc_xyz" {
		t.Fatalf("unexpected responses blocks: %#v", out.Blocks)
	}
	if out.Usage.Input == nil || *out.Usage.Input != 80 || out.Usage.Reasoning == nil || *out.Usage.Reasoning != 7 {
		t.Fatalf("unexpected responses usage: %+v", out.Usage)
	}
}

// ==================== 5. Anthropic Messages End-to-End & Wire Body Tests ====================

func TestAnthropicMessagesWireAndStreaming(t *testing.T) {
	// 5A. Double Layer 7 notices stripped BEFORE BP3 & Extended Thinking; BP1/BP2/BP3 verified.
	entry := map[string]any{
		"id":              "claude-sonnet-4-5",
		"maxOutputTokens": 64_000,
		"thinkingBudgets": map[string]any{"high": 10_000},
	}
	req1 := wire.ModelRequest{
		Provider:               map[string]any{"id": "anth", "type": "anthropic-messages"},
		Entry:                  entry,
		Model:                  "claude-sonnet-4-5",
		ActiveModelKey:         "anth/claude-sonnet-4-5",
		ActiveModelBindingHash: "h_anth",
		System:                 "Static system prompt",
		ReasoningEffort:        "high",
		MaxOutputTokens:        16_000,
		Tools: []wire.ModelTool{
			{Name: "t1", Description: "d1", Parameters: map[string]any{"type": "object"}},
			{Name: "t2", Description: "d2", Parameters: map[string]any{"type": "object"}},
		},
		ToolChoice: "auto",
		ResponseFormat: map[string]any{
			"name":   "out",
			"schema": map[string]any{"type": "object"},
		},
		Messages: []map[string]any{
			{"role": "user", "content": "Hello"},
			{
				"role":             "assistant",
				"model":            "anth/claude-sonnet-4-5",
				"modelBindingHash": "h_anth",
				"content":          "Let me check",
				"blocks": []map[string]any{
					{"type": "reasoning", "text": "thought", "signature": "sig_1"},
					{"type": "text", "text": "Let me check"},
				},
			},
			{"role": "user", "content": "Continue"},
			{"role": "event", "event": "task_board_notice", "content": "<tb/>"},
			{"role": "event", "event": "tool_changes_notice", "content": "<tc/>"},
		},
	}

	body1, err := anthropic.BuildWireBody(req1)
	if err != nil {
		t.Fatalf("anthropic.BuildWireBody: %v", err)
	}
	// Breakpoint 1: last tool has cache_control.
	wireTools := body1["tools"].([]map[string]any)
	if wireTools[0]["cache_control"] != nil || wireTools[1]["cache_control"] == nil {
		t.Fatalf("expected BP1 on last tool only: %#v", wireTools)
	}
	// Breakpoint 2: system[0] cached, system[1] (responseFormat) uncached.
	sysBlocks := body1["system"].([]map[string]any)
	if len(sysBlocks) != 2 || sysBlocks[0]["cache_control"] == nil || sysBlocks[1]["cache_control"] != nil {
		t.Fatalf("expected BP2 on system[0] only: %#v", sysBlocks)
	}
	// Breakpoint 3: sits on second-to-last durable message (index 1, assistant text block), NOT polluted by Layer 7!
	wMsgs := body1["messages"].([]map[string]any)
	if len(wMsgs) != 3 {
		t.Fatalf("expected 3 durable messages, got %d", len(wMsgs))
	}
	asstBlocks := wMsgs[1]["content"].([]map[string]any)
	if asstBlocks[1]["cache_control"] == nil {
		t.Fatalf("expected BP3 on second-to-last durable message block, got %#v", asstBlocks)
	}
	tailUserBlocks := wMsgs[2]["content"].([]map[string]any)
	if len(tailUserBlocks) != 3 || tailUserBlocks[1]["text"] != "<tb/>" || tailUserBlocks[2]["text"] != "<tc/>" {
		t.Fatalf("expected Layer 7 notices folded in order onto tail user: %#v", tailUserBlocks)
	}
	// Extended Thinking enabled with custom thinkingBudgets["high"] = 10_000.
	th, ok := body1["thinking"].(map[string]any)
	if !ok || th["type"] != "enabled" || th["budget_tokens"] != uint64(10_000) {
		t.Fatalf("expected thinking enabled budget=10000, got %#v", body1["thinking"])
	}

	// 5B. Merged `route_handoff` after `role:"tool"` MUST NOT update `last_pure_user_idx`!
	// Foreign unsigned assistant(tool_use) + tool + route_handoff -> Extended Thinking MUST stay disabled,
	// AND invalid tool_use arguments must wrap in `_raw` (never silent `{}`), AND cross-origin signature stripped!
	reqMergedHandoff := wire.ModelRequest{
		Provider:               map[string]any{"id": "anth", "type": "anthropic-messages"},
		Entry:                  entry,
		Model:                  "claude-sonnet-4-5",
		ActiveModelKey:         "anth/claude-sonnet-4-5",
		ActiveModelBindingHash: "h_anth",
		ReasoningEffort:        "high",
		MaxOutputTokens:        16_000,
		Messages: []map[string]any{
			{"role": "user", "content": "start"},
			{
				"role":             "assistant",
				"model":            "oa/gpt-5", // cross-origin!
				"modelBindingHash": "h_other",
				"content":          "calling",
				"blocks": []map[string]any{
					{"type": "reasoning", "text": "foreign", "signature": "sig_foreign"},
				},
				"toolCalls": []map[string]any{
					{"id": "call:bad/id", "name": "run", "arguments": `{broken`},
				},
			},
			{"role": "tool", "callId": "call:bad/id", "content": "ok"},
			{"role": "event", "event": "route_handoff", "content": "switched to claude"},
		},
	}
	body2, err := anthropic.BuildWireBody(reqMergedHandoff)
	if err != nil {
		t.Fatalf("anthropic.BuildWireBody(merged handoff): %v", err)
	}
	if _, hasThinking := body2["thinking"]; hasThinking {
		t.Fatalf("merged route_handoff into tool_result MUST NOT re-enable Extended Thinking: %#v", body2["thinking"])
	}
	m2 := body2["messages"].([]map[string]any)
	// Verify foreign signature stripped AND tool_use.input has _raw (not silent {}).
	a2Blocks := m2[1]["content"].([]map[string]any)
	for _, b := range a2Blocks {
		if b["type"] == "thinking" {
			t.Fatalf("cross-origin thinking signature must be stripped: %#v", a2Blocks)
		}
		if b["type"] == "tool_use" {
			inp := b["input"].(map[string]any)
			if inp["_raw"] != "{broken" {
				t.Fatalf("expected _raw fallback on invalid tool_use input, got %#v", inp)
			}
		}
	}

	// 5C. Standalone `role:"event"` (not preceded by `tool`) DOES update `last_pure_user_idx` -> thinking enabled!
	// Also test `[Conversation context]` shim when history starts with `assistant` -> `emittedAsstSigned` stays 1-to-1 aligned!
	reqShim := wire.ModelRequest{
		Provider:               map[string]any{"id": "anth", "type": "anthropic-messages"},
		Entry:                  entry,
		Model:                  "claude-sonnet-4-5",
		ActiveModelKey:         "anth/claude-sonnet-4-5",
		ActiveModelBindingHash: "h_anth",
		ReasoningEffort:        "high",
		MaxOutputTokens:        16_000,
		Messages: []map[string]any{
			{
				"role":    "assistant",
				"model":   "oa/gpt-5",
				"content": "foreign opening",
			},
			{"role": "event", "event": "strict_mode_nudge", "content": "please submit"},
		},
	}
	bodyShim, err := anthropic.BuildWireBody(reqShim)
	if err != nil {
		t.Fatalf("anthropic.BuildWireBody(shim): %v", err)
	}
	mShim := bodyShim["messages"].([]map[string]any)
	if mShim[0]["role"] != "user" || mShim[0]["content"].([]map[string]any)[0]["text"] != "[Conversation context]" {
		t.Fatalf("expected [Conversation context] shim at index 0, got %#v", mShim[0])
	}
	if _, hasThinking := bodyShim["thinking"]; !hasThinking {
		t.Fatalf("standalone role:event after foreign assistant MUST update last_pure_user_idx and enable thinking")
	}

	// 5D. Streaming httptest server for Anthropic: anthropic-version header, thinking + signature_delta +
	// redacted_thinking + text + tool_use + total input usage!
	var capturedVersion, capturedKey string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		capturedVersion = r.Header.Get("anthropic-version")
		capturedKey = r.Header.Get("x-api-key")
		w.Header().Set("Content-Type", "text/event-stream")
		frames := []string{
			`{"type":"message_start","message":{"usage":{"input_tokens":100,"cache_read_input_tokens":900,"cache_creation_input_tokens":50,"output_tokens":1}}}`,
			`{"type":"ping"}`,
			`{"type":"content_block_start","index":0,"content_block":{"type":"thinking","thinking":""}}`,
			`{"type":"content_block_delta","index":0,"delta":{"type":"thinking_delta","thinking":"deep thought"}}`,
			`{"type":"content_block_delta","index":0,"delta":{"type":"signature_delta","signature":"sig_abc"}}`,
			`{"type":"content_block_stop","index":0}`,
			`{"type":"content_block_start","index":1,"content_block":{"type":"redacted_thinking","data":"red_blob"}}`,
			`{"type":"content_block_stop","index":1}`,
			`{"type":"content_block_start","index":2,"content_block":{"type":"text","text":""}}`,
			`{"type":"content_block_delta","index":2,"delta":{"type":"text_delta","text":"final answer"}}`,
			`{"type":"content_block_stop","index":2}`,
			`{"type":"content_block_start","index":3,"content_block":{"type":"tool_use","id":"toolu_1","name":"calc","input":{"x":1}}}`,
			`{"type":"content_block_delta","index":3,"delta":{"type":"input_json_delta","partial_json":""}}`,
			`{"type":"content_block_stop","index":3}`,
			`{"type":"message_delta","delta":{"stop_reason":"tool_use"},"usage":{"output_tokens":45,"output_tokens_details":{"thinking_tokens":12}}}`,
			`{"type":"message_stop"}`,
		}
		for _, f := range frames {
			_, _ = io.WriteString(w, "data: "+f+"\n\n")
		}
	}))
	defer srv.Close()

	out, err := llm.RunModelAttempt(t.Context(), llm.NewDefaultProtocol(), wire.ModelRequest{
		Provider: map[string]any{
			"id":      "anth",
			"type":    "anthropic-messages",
			"baseUrl": srv.URL,
			"auth":    map[string]any{"scheme": "x-api-key", "credentialRef": "k"},
		},
		Entry:           entry,
		Model:           "claude-sonnet-4-5",
		MaxOutputTokens: 2048,
		Messages:        []map[string]any{{"role": "user", "content": "hi"}},
		Credential:      "ant-key",
	}, nil)
	if err != nil {
		t.Fatalf("Anthropic RunModelAttempt: %v", err)
	}
	if capturedVersion != "2023-06-01" || capturedKey != "ant-key" {
		t.Fatalf("unexpected headers version=%q key=%q", capturedVersion, capturedKey)
	}
	if out.StopReason != "tools" || out.Text != "final answer" || len(out.ToolCalls) != 1 {
		t.Fatalf("unexpected anthropic outcome: %+v", out)
	}
	// Empty partial_json preserved initial input {"x":1}!
	if out.ToolCalls[0].Arguments != `{"x":1}` {
		t.Fatalf("expected preserved initial tool input, got %q", out.ToolCalls[0].Arguments)
	}
	if len(out.Blocks) != 3 || out.Blocks[0]["signature"] != "sig_abc" || out.Blocks[1]["redactedData"] != "red_blob" {
		t.Fatalf("unexpected anthropic blocks: %#v", out.Blocks)
	}
	// Total input = 100 + 900 + 50 = 1050.
	if out.Usage.Input == nil || *out.Usage.Input != 1050 || out.Usage.Output == nil || *out.Usage.Output != 45 || out.Usage.Reasoning == nil || *out.Usage.Reasoning != 12 {
		t.Fatalf("unexpected anthropic usage: %+v", out.Usage)
	}
}

// ==================== 6. EstimateInputTokens Tests ====================

func TestEstimateInputTokens(t *testing.T) {
	// Live images stripped uniformly across all 3 protocols; tile cost for 512x512 = 255.
	hugeB64 := strings.Repeat("A", 30_000)
	for _, proto := range []string{"chat-completions", "openai-responses", "anthropic-messages"} {
		est, err := estimate.EstimateInputTokens(wire.ModelRequest{
			Provider:        map[string]any{"id": "p", "type": proto},
			Model:           "m1",
			MaxOutputTokens: 1024,
			Messages: []map[string]any{
				{
					"role":    "user",
					"content": "look",
					"parts": []map[string]any{
						{"type": "text", "text": "look"},
						{"type": "image", "mediaType": "image/png", "data": hugeB64, "width": 512, "height": 512},
					},
				},
			},
		})
		if err != nil {
			t.Fatalf("EstimateInputTokens(%s): %v", proto, err)
		}
		if est >= 1_000 || est < 255 {
			t.Fatalf("protocol %s expected 255 <= est < 1000 (base64 stripped), got %d", proto, est)
		}
	}

	// OpenAI Responses accurately reflects reasoningSummary growth.
	makeRespReq := func(sumLen int) wire.ModelRequest {
		return wire.ModelRequest{
			Provider:               map[string]any{"id": "oa", "type": "openai-responses"},
			Model:                  "o3",
			ActiveModelKey:         "oa/o3",
			ActiveModelBindingHash: "h1",
			MaxOutputTokens:        2048,
			Messages: []map[string]any{
				{"role": "user", "content": "solve"},
				{
					"role":             "assistant",
					"model":            "oa/o3",
					"modelBindingHash": "h1",
					"content":          "done",
					"blocks": []map[string]any{
						{
							"type":             "reasoning",
							"reasoningFormat":  "content",
							"text":             "chain",
							"reasoningSummary": strings.Repeat("s", sumLen),
						},
						{"type": "text", "text": "done"},
					},
				},
			},
		}
	}
	shortEst, err := estimate.EstimateInputTokens(makeRespReq(28))
	if err != nil {
		t.Fatalf("short estimate: %v", err)
	}
	longEst, err := estimate.EstimateInputTokens(makeRespReq(2_400))
	if err != nil {
		t.Fatalf("long estimate: %v", err)
	}
	if longEst <= shortEst+500 {
		t.Fatalf("expected reasoningSummary growth > 500 tokens: short=%d long=%d", shortEst, longEst)
	}

	// Missing dimensions fallback to 1600; huge dimensions cap at 2560.
	if got := estimate.EstimateImagePartTokens(map[string]any{"type": "image"}); got != 1_600 {
		t.Fatalf("expected fallback 1600, got %d", got)
	}
	if got := estimate.EstimateImagePartTokens(map[string]any{"width": 10_000, "height": 10_000}); got != 2_560 {
		t.Fatalf("expected capped 2560, got %d", got)
	}
}

// ==================== 7. DefaultProtocol Routing, Concurrency, Attempt Partial Usage & 0-Byte Stderr ====================

func TestDefaultProtocolAmbiguousWireModelAndOverrideAndConcurrency(t *testing.T) {
	// Ambiguous shared wireModelId rejected on direct calls with 400 invalid-model.
	proto := llm.NewDefaultProtocol()
	_, err := proto.Stream(t.Context(), wire.ModelRequest{
		Provider: map[string]any{
			"id":      "p",
			"type":    "chat-completions",
			"baseUrl": "http://127.0.0.1:1",
			"auth":    map[string]any{"scheme": "bearer", "credentialRef": "k"},
			"models": []map[string]any{
				{"id": "alias-a", "wireModelId": "shared-m"},
				{"id": "alias-b", "wireModelId": "shared-m"},
			},
		},
		Model:           "shared-m",
		MaxOutputTokens: 64,
		Credential:      "tok",
	})
	se, ok := errors.AsServiceError(err)
	if !ok || se.Code != "invalid-model" || se.Status != 400 {
		t.Fatalf("expected 400 invalid-model for ambiguous wireModelId, got %v", err)
	}

	// Per-model transport override dispatches chat provider -> anthropic-messages server concurrently!
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasSuffix(r.URL.Path, "/messages") || r.Header.Get("anthropic-version") == "" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"ok\"}}\n\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"}}\n\ndata: {\"type\":\"message_stop\"}\n\n")
	}))
	defer srv.Close()

	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			out, runErr := llm.RunModelAttempt(t.Context(), proto, wire.ModelRequest{
				Provider: map[string]any{
					"id":      "multi",
					"type":    "chat-completions",
					"baseUrl": "http://unused.invalid",
					"auth":    map[string]any{"scheme": "bearer", "credentialRef": "k"},
					"models": []map[string]any{
						{
							"id":      "claude-override",
							"type":    "anthropic-messages",
							"baseUrl": srv.URL,
							"auth":    map[string]any{"scheme": "x-api-key", "credentialRef": "k"},
						},
					},
				},
				Model:           "claude-override",
				MaxOutputTokens: 64,
				Messages:        []map[string]any{{"role": "user", "content": "hi"}},
				Credential:      "tok",
			}, nil)
			if runErr != nil {
				errCh <- runErr
				return
			}
			if out.Text != "ok" {
				errCh <- fmt.Errorf("unexpected text %q", out.Text)
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for runErr := range errCh {
		t.Fatalf("concurrent DefaultProtocol override failed: %v", runErr)
	}
}

func TestRunModelAttemptPartialUsageOnIdleTimeoutAndCancelAndZeroStderr(t *testing.T) {
	// Capture process stderr to assert 0 bytes written by transport diagnostics.
	origStderr := os.Stderr
	rPipe, wPipe, pipeErr := os.Pipe()
	if pipeErr != nil {
		t.Fatalf("os.Pipe: %v", pipeErr)
	}
	os.Stderr = wPipe
	defer func() {
		os.Stderr = origStderr
		_ = rPipe.Close()
	}()

	// Server sends initial usage frame then stalls -> hits StreamIdleTimeoutMS while preserving partial usage!
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		flusher, _ := w.(http.Flusher)
		_, _ = io.WriteString(w, "data: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":77,\"output_tokens\":3}}}\n\n")
		if flusher != nil {
			flusher.Flush()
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

	outcome, err := llm.RunModelAttempt(t.Context(), llm.NewDefaultProtocol(), wire.ModelRequest{
		Provider: map[string]any{
			"id":      "anth",
			"type":    "anthropic-messages",
			"baseUrl": srv.URL,
			"auth":    map[string]any{"scheme": "x-api-key", "credentialRef": "k"},
		},
		Model:               "claude-sonnet-4-5",
		MaxOutputTokens:     256,
		StreamIdleTimeoutMS: 80,
		Messages:            []map[string]any{{"role": "user", "content": "hi"}},
		Credential:          "tok",
	}, nil)
	me, ok := errors.AsModelError(err)
	if !ok || me.Code != "stream-idle-timeout" || !me.Retryable {
		t.Fatalf("expected retryable stream-idle-timeout, got %+v", err)
	}
	if outcome.Usage.Input == nil || *outcome.Usage.Input != 77 || outcome.Usage.Output == nil || *outcome.Usage.Output != 3 {
		t.Fatalf("expected partial usage preserved on idle timeout, got %+v", outcome.Usage)
	}

	// Trigger a transport send-exception too to verify 0 stderr output.
	_, _ = llm.RunModelAttempt(t.Context(), llm.NewDefaultProtocol(), wire.ModelRequest{
		Provider: map[string]any{
			"id":      "p",
			"type":    "chat-completions",
			"baseUrl": "http://127.0.0.1:1",
			"auth":    map[string]any{"scheme": "bearer", "credentialRef": "k"},
		},
		Model:           "m",
		MaxOutputTokens: 64,
		Messages:        []map[string]any{{"role": "user", "content": "hi"}},
		Credential:      "tok",
	}, nil)

	// Cancel mid-stream after usage -> preserves partial usage!
	cancelCtx, cancel := context.WithCancel(t.Context())
	release2 := make(chan struct{})
	srvCancel := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		flusher, _ := w.(http.Flusher)
		_, _ = io.WriteString(w, "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":55,\"completion_tokens\":9}}\n\n")
		if flusher != nil {
			flusher.Flush()
		}
		time.Sleep(30 * time.Millisecond)
		cancel()
		select {
		case <-release2:
		case <-r.Context().Done():
		}
	}))
	defer func() {
		close(release2)
		srvCancel.Close()
	}()

	cancelOut, cancelErr := llm.RunModelAttempt(cancelCtx, llm.NewDefaultProtocol(), wire.ModelRequest{
		Provider: map[string]any{
			"id":      "p",
			"type":    "chat-completions",
			"baseUrl": srvCancel.URL,
			"auth":    map[string]any{"scheme": "bearer", "credentialRef": "k"},
		},
		Model:           "m",
		MaxOutputTokens: 64,
		Messages:        []map[string]any{{"role": "user", "content": "hi"}},
		Credential:      "tok",
	}, nil)
	if !stderrors.Is(cancelErr, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", cancelErr)
	}
	if cancelOut.Usage.Input == nil || *cancelOut.Usage.Input != 55 || len(cancelOut.FinalFields) != 2 {
		t.Fatalf("expected partial usage + finalFields preserved on cancel, got %+v", cancelOut)
	}

	_ = wPipe.Close()
	stderrBytes, _ := io.ReadAll(rPipe)
	os.Stderr = origStderr
	if len(stderrBytes) != 0 {
		t.Fatalf("expected 0 bytes written to stderr, got %q", string(stderrBytes))
	}
}

func TestHTTPNon2xxRedirectsNonSSEAndInvalidUTF8Stream(t *testing.T) {
	var redirectTargetHits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/r429/chat/completions":
			w.Header().Set("Retry-After", "7")
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = io.WriteString(w, `{"error":{"message":"slow down"}}`)
		case "/r503/chat/completions":
			w.Header().Set("Retry-After", "15")
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = io.WriteString(w, `overloaded`)
		case "/r401/chat/completions":
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = io.WriteString(w, `{"error":{"message":"bad key"}}`)
		case "/r413/chat/completions":
			w.WriteHeader(http.StatusRequestEntityTooLarge)
			_, _ = io.WriteString(w, `Request too large`)
		case "/r302/chat/completions":
			w.Header().Set("Location", "/target")
			w.WriteHeader(http.StatusFound)
		case "/target":
			redirectTargetHits.Add(1)
			w.WriteHeader(http.StatusOK)
		case "/nonsse/chat/completions":
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"error":{"type":"overloaded_error"}}`)
		case "/badutf8/chat/completions":
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = w.Write([]byte("data: \xff\n\n"))
		case "/toobig/chat/completions":
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\""+strings.Repeat("a", 500)+"\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n")
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	runPath := func(path string, entry map[string]any) error {
		_, err := llm.RunModelAttempt(t.Context(), llm.NewDefaultProtocol(), wire.ModelRequest{
			Provider: map[string]any{
				"id":      "p",
				"type":    "chat-completions",
				"baseUrl": srv.URL + path,
				"auth":    map[string]any{"scheme": "bearer", "credentialRef": "k"},
			},
			Entry:           entry,
			Model:           "m",
			MaxOutputTokens: 64,
			Messages:        []map[string]any{{"role": "user", "content": "hi"}},
			Credential:      "tok",
		}, nil)
		return err
	}

	// 429 + Retry-After
	me429, ok := errors.AsModelError(runPath("/r429", nil))
	if !ok || me429.Code != "rate-limit" || !me429.Retryable || me429.RetryAfterMS == nil || *me429.RetryAfterMS != 7_000 {
		t.Fatalf("unexpected 429 error: %+v", me429)
	}
	if me429.Details["status"] != uint64(429) || me429.Details["retryAfterMs"] != uint64(7_000) {
		t.Fatalf("unexpected 429 details: %#v", me429.Details)
	}

	// 503 + Retry-After
	me503, ok := errors.AsModelError(runPath("/r503", nil))
	if !ok || me503.Code != "transport" || !me503.Retryable || me503.RetryAfterMS == nil || *me503.RetryAfterMS != 15_000 {
		t.Fatalf("unexpected 503 error: %+v", me503)
	}
	tr503, _ := me503.Details["transport"].(map[string]any)
	if tr503["source"] != "http-response-5xx" || tr503["status"] != uint64(503) {
		t.Fatalf("unexpected 503 details: %#v", me503.Details)
	}

	// 401 -> model-auth
	me401, ok := errors.AsModelError(runPath("/r401", nil))
	if !ok || me401.Code != "model-auth" || me401.Retryable {
		t.Fatalf("unexpected 401 error: %+v", me401)
	}

	// 413 plain-text fallback -> context-overflow
	me413, ok := errors.AsModelError(runPath("/r413", nil))
	if !ok || me413.Code != "context-overflow" || me413.Retryable {
		t.Fatalf("unexpected 413 error: %+v", me413)
	}

	// 302 MUST NOT auto-follow redirects
	me302, ok := errors.AsModelError(runPath("/r302", nil))
	if !ok || me302.Code != "invalid-request" || redirectTargetHits.Load() != 0 {
		t.Fatalf("redirect should not be followed: err=%+v targetHits=%d", me302, redirectTargetHits.Load())
	}

	// 200 non-SSE JSON error envelope -> transport / non-sse-error-token
	meNonSSE, ok := errors.AsModelError(runPath("/nonsse", nil))
	if !ok || meNonSSE.Code != "transport" || !meNonSSE.Retryable {
		t.Fatalf("unexpected 200 non-SSE error: %+v", meNonSSE)
	}
	trNonSSE, _ := meNonSSE.Details["transport"].(map[string]any)
	if trNonSSE["source"] != "non-sse-error-token" {
		t.Fatalf("expected non-sse-error-token, got %#v", meNonSSE.Details)
	}

	// Invalid UTF-8 in SSE stream -> transport / stream-read-exception
	meUTF8, ok := errors.AsModelError(runPath("/badutf8", nil))
	if !ok || meUTF8.Code != "transport" || !meUTF8.Retryable {
		t.Fatalf("unexpected bad UTF-8 error: %+v", meUTF8)
	}
	trUTF8, _ := meUTF8.Details["transport"].(map[string]any)
	if trUTF8["source"] != "stream-read-exception" {
		t.Fatalf("expected stream-read-exception, got %#v", meUTF8.Details)
	}

	// streamByteLimit -> model-stream-too-large
	meTooBig, ok := errors.AsModelError(runPath("/toobig", map[string]any{"id": "m", "streamByteLimit": 128}))
	if !ok || meTooBig.Code != "model-stream-too-large" || meTooBig.Retryable {
		t.Fatalf("expected model-stream-too-large, got %+v", meTooBig)
	}
}

func TestUsageAdversarialAndProtocolTerminals(t *testing.T) {
	// Usage strict safe int filtering & Anthropic total input overflow.
	if _, err := wire.OptionalSafeCount(util.MaxSafeInt + 1); !errors.IsCode(err, "invalid-usage") {
		t.Fatalf("expected invalid-usage for MaxSafeInt+1, got %v", err)
	}
	if _, err := wire.OptionalSafeCount(json.Number("9007199254740993")); !errors.IsCode(err, "invalid-usage") {
		t.Fatalf("expected invalid-usage for 2^53+1, got %v", err)
	}
	if n, err := wire.OptionalSafeCount(12.0); err != nil || n == nil || *n != 12 {
		t.Fatalf("expected 12 for whole float 12.0, got (%v, %v)", n, err)
	}

	var acc wire.AnthropicUsageAccumulator
	if _, err := acc.Ingest(map[string]any{
		"input_tokens":            util.MaxSafeInt,
		"cache_read_input_tokens": 1,
	}); !errors.IsCode(err, "invalid-usage") {
		t.Fatalf("expected invalid-usage on Anthropic total input overflow, got %v", err)
	}

	// Responses `response.failed` preserves partial usage AND classifies upstream error.
	// Responses `response.incomplete` drops truncated tool calls and returns stop="length".
	// Anthropic `model_context_window_exceeded` -> context-overflow; mismatched delta -> invalid-content-block.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		switch r.URL.Path {
		case "/resp-failed/responses":
			_, _ = io.WriteString(w, "data: {\"type\":\"response.failed\",\"response\":{\"status\":\"failed\",\"usage\":{\"input_tokens\":42,\"output_tokens\":5},\"error\":{\"code\":\"rate_limit_exceeded\",\"message\":\"busy\"}}}\n\n")
		case "/resp-inc/responses":
			_, _ = io.WriteString(w, "data: {\"type\":\"response.output_item.added\",\"output_index\":0,\"item\":{\"type\":\"function_call\",\"id\":\"fc_1\",\"call_id\":\"c1\",\"name\":\"tool\"}}\n\ndata: {\"type\":\"response.incomplete\",\"response\":{\"status\":\"incomplete\",\"incomplete_details\":{\"reason\":\"max_output_tokens\"}}}\n\n")
		case "/anth-ctx/messages":
			_, _ = io.WriteString(w, "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"model_context_window_exceeded\"}}\n\n")
		case "/anth-mismatch/messages":
			_, _ = io.WriteString(w, "data: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"thinking_delta\",\"thinking\":\"oops\"}}\n\n")
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	// response.failed
	failedOut, failedErr := llm.RunModelAttempt(t.Context(), llm.NewDefaultProtocol(), wire.ModelRequest{
		Provider: map[string]any{
			"id":      "oa",
			"type":    "openai-responses",
			"baseUrl": srv.URL + "/resp-failed",
			"auth":    map[string]any{"scheme": "bearer", "credentialRef": "k"},
		},
		Model:           "o3",
		MaxOutputTokens: 128,
		Messages:        []map[string]any{{"role": "user", "content": "hi"}},
		Credential:      "tok",
	}, nil)
	if !errors.IsCode(failedErr, "rate-limit") || failedOut.Usage.Input == nil || *failedOut.Usage.Input != 42 {
		t.Fatalf("expected rate-limit with partial usage 42, got out=%+v err=%v", failedOut, failedErr)
	}

	// response.incomplete -> stop="length", truncated tool calls omitted.
	incOut, incErr := llm.RunModelAttempt(t.Context(), llm.NewDefaultProtocol(), wire.ModelRequest{
		Provider: map[string]any{
			"id":      "oa",
			"type":    "openai-responses",
			"baseUrl": srv.URL + "/resp-inc",
			"auth":    map[string]any{"scheme": "bearer", "credentialRef": "k"},
		},
		Model:           "o3",
		MaxOutputTokens: 128,
		Messages:        []map[string]any{{"role": "user", "content": "hi"}},
		Credential:      "tok",
	}, nil)
	if incErr != nil || incOut.StopReason != "length" || len(incOut.ToolCalls) != 0 {
		t.Fatalf("expected stop=length with 0 tool calls, got out=%+v err=%v", incOut, incErr)
	}

	// Anthropic model_context_window_exceeded
	_, ctxErr := llm.RunModelAttempt(t.Context(), llm.NewDefaultProtocol(), wire.ModelRequest{
		Provider: map[string]any{
			"id":      "anth",
			"type":    "anthropic-messages",
			"baseUrl": srv.URL + "/anth-ctx",
			"auth":    map[string]any{"scheme": "x-api-key", "credentialRef": "k"},
		},
		Model:           "claude",
		MaxOutputTokens: 128,
		Messages:        []map[string]any{{"role": "user", "content": "hi"}},
		Credential:      "tok",
	}, nil)
	if !errors.IsCode(ctxErr, "context-overflow") {
		t.Fatalf("expected context-overflow, got %v", ctxErr)
	}

	// Anthropic mismatched delta type -> invalid-stream / invalid-content-block
	_, misErr := llm.RunModelAttempt(t.Context(), llm.NewDefaultProtocol(), wire.ModelRequest{
		Provider: map[string]any{
			"id":      "anth",
			"type":    "anthropic-messages",
			"baseUrl": srv.URL + "/anth-mismatch",
			"auth":    map[string]any{"scheme": "x-api-key", "credentialRef": "k"},
		},
		Model:           "claude",
		MaxOutputTokens: 128,
		Messages:        []map[string]any{{"role": "user", "content": "hi"}},
		Credential:      "tok",
	}, nil)
	meMis, ok := errors.AsModelError(misErr)
	if !ok || meMis.Code != "invalid-stream" || meMis.Details["reason"] != "invalid-content-block" {
		t.Fatalf("expected invalid-content-block, got %+v", misErr)
	}
}

func TestP2_3_StreamingToolArgumentChunksResetIdleTimeout(t *testing.T) {
	t.Run("TenToolArgumentChunksAcrossIdleWindowSucceed", func(t *testing.T) {
		chunks := []string{
			`{"part1":`,
			`"alpha",`,
			`"part2":`,
			`"bravo",`,
			`"part3":`,
			`"charlie",`,
			`"part4":`,
			`"delta",`,
			`"part5":`,
			`"echo"}`,
		}
		wantArgs := strings.Join(chunks, "")

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			fl, _ := w.(http.Flusher)

			// Initial tool_call header frame.
			_, _ = fmt.Fprint(w, `data: {"choices":[{"index":0,"delta":{"role":"assistant","tool_calls":[{"index":0,"id":"call_1","type":"function","function":{"name":"slow_args_tool","arguments":""}}]}}]}`+"\n\n")
			if fl != nil {
				fl.Flush()
			}

			// Stream 10 argument chunks spaced 30ms apart (> 300ms total > 100ms StreamIdleTimeoutMS),
			// plus an SSE keepalive comment in the middle.
			for i, piece := range chunks {
				time.Sleep(30 * time.Millisecond)
				if i == 5 {
					_, _ = fmt.Fprint(w, ": keepalive\n\n")
					if fl != nil {
						fl.Flush()
					}
					time.Sleep(30 * time.Millisecond)
				}
				escaped, _ := json.Marshal(piece)
				_, _ = fmt.Fprintf(w, `data: {"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":%s}}]}}]}`+"\n\n", string(escaped))
				if fl != nil {
					fl.Flush()
				}
			}

			time.Sleep(20 * time.Millisecond)
			_, _ = fmt.Fprint(w, `data: {"choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}],"usage":{"prompt_tokens":15,"completion_tokens":25}}`+"\n\n")
			_, _ = fmt.Fprint(w, "data: [DONE]\n\n")
			if fl != nil {
				fl.Flush()
			}
		}))
		defer srv.Close()

		req := wire.ModelRequest{
			Provider: map[string]any{
				"id":      "mock",
				"type":    "chat-completions",
				"baseUrl": srv.URL,
				"auth":    map[string]any{"scheme": "bearer", "credentialRef": "k"},
			},
			Entry: map[string]any{
				"id":              "gpt-stream",
				"contextTokens":   128_000,
				"maxOutputTokens": 4_096,
			},
			Model:               "gpt-stream",
			MaxOutputTokens:     256,
			Credential:          "sk-test",
			Messages:            []map[string]any{{"role": "user", "content": "call tool"}},
			StreamIdleTimeoutMS: 100,
		}

		proto := llm.NewDefaultProtocol()
		out, err := llm.RunModelAttempt(t.Context(), proto, req, nil)
		if err != nil {
			t.Fatalf("RunModelAttempt with active 30ms tool-arg chunks failed (should reset idle timeout): %v", err)
		}
		if out.StopReason != "tools" || len(out.ToolCalls) != 1 {
			t.Fatalf("unexpected outcome: stop=%q toolCalls=%+v", out.StopReason, out.ToolCalls)
		}
		if out.ToolCalls[0].Name != "slow_args_tool" || out.ToolCalls[0].Arguments != wantArgs {
			t.Fatalf("tool call = %+v, want name=slow_args_tool args=%s", out.ToolCalls[0], wantArgs)
		}
	})

	t.Run("StalledStreamBetweenChunksStillFailsWithStreamIdleTimeout", func(t *testing.T) {
		unblock := make(chan struct{})
		defer close(unblock)

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			fl, _ := w.(http.Flusher)

			_, _ = fmt.Fprint(w, `data: {"choices":[{"index":0,"delta":{"role":"assistant","tool_calls":[{"index":0,"id":"call_stall","type":"function","function":{"name":"stall_tool","arguments":"{\"a\":"}}]}}]}`+"\n\n")
			if fl != nil {
				fl.Flush()
			}
			time.Sleep(25 * time.Millisecond)
			_, _ = fmt.Fprint(w, `data: {"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"1"}}]}}]}`+"\n\n")
			if fl != nil {
				fl.Flush()
			}

			// Stall > 150ms (> 100ms StreamIdleTimeoutMS) between chunks.
			select {
			case <-r.Context().Done():
			case <-unblock:
			case <-time.After(400 * time.Millisecond):
			}
		}))
		defer srv.Close()

		req := wire.ModelRequest{
			Provider: map[string]any{
				"id":      "mock",
				"type":    "chat-completions",
				"baseUrl": srv.URL,
				"auth":    map[string]any{"scheme": "bearer", "credentialRef": "k"},
			},
			Entry: map[string]any{
				"id":              "gpt-stall",
				"contextTokens":   128_000,
				"maxOutputTokens": 4_096,
			},
			Model:               "gpt-stall",
			MaxOutputTokens:     256,
			Credential:          "sk-test",
			Messages:            []map[string]any{{"role": "user", "content": "stall"}},
			StreamIdleTimeoutMS: 100,
		}

		proto := llm.NewDefaultProtocol()
		_, err := llm.RunModelAttempt(t.Context(), proto, req, nil)
		me, ok := errors.AsModelError(err)
		if !ok || me.Code != "stream-idle-timeout" || !me.Retryable {
			t.Fatalf("expected retryable ModelError(stream-idle-timeout), got %#v", err)
		}
	})

	t.Run("CustomProtocolStillEnforcesStreamIdleTimeout", func(t *testing.T) {
		customProto := customBlockingProtocol{blockFor: 300 * time.Millisecond}
		req := wire.ModelRequest{
			Entry: map[string]any{
				"id":              "custom-model",
				"contextTokens":   128_000,
				"maxOutputTokens": 4_096,
			},
			Model:               "custom-model",
			MaxOutputTokens:     256,
			StreamIdleTimeoutMS: 80,
		}
		_, err := llm.RunModelAttempt(t.Context(), customProto, req, nil)
		me, ok := errors.AsModelError(err)
		if !ok || me.Code != "stream-idle-timeout" || !me.Retryable {
			t.Fatalf("expected custom protocol idle timeout ModelError(stream-idle-timeout), got %#v", err)
		}
	})
}

type customBlockingProtocol struct {
	blockFor time.Duration
}

func (p customBlockingProtocol) Stream(context.Context, wire.ModelRequest) (wire.ModelStream, error) {
	return &customBlockingStream{blockFor: p.blockFor}, nil
}

type customBlockingStream struct {
	blockFor time.Duration
}

func (s *customBlockingStream) Next(ctx context.Context) (wire.ModelEvent, error) {
	select {
	case <-ctx.Done():
		return wire.ModelEvent{}, ctx.Err()
	case <-time.After(s.blockFor):
		return wire.ModelEvent{Kind: wire.EventDone, StopReason: "stop", Text: "too late"}, nil
	}
}

func (s *customBlockingStream) Close() error { return nil }

func TestResponsesEncodeToolsExplicitStrictFalse(t *testing.T) {
	req := wire.ModelRequest{
		Model:           "gpt-5",
		MaxOutputTokens: 1024,
		Messages:        []map[string]any{{"role": "user", "content": "search alerts"}},
		Tools: []wire.ModelTool{
			{
				Name:        "search_tools",
				Description: "Search or admit deferred tools",
				Parameters: map[string]any{
					"type":                 "object",
					"additionalProperties": false,
					"properties": map[string]any{
						"query": map[string]any{"type": "string"},
						"group": map[string]any{"type": "string"},
						"limit": map[string]any{"type": "integer"},
						"names": map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
					},
				},
			},
			{
				Name:        "triage_alert",
				Description: "Triage alert with optional note",
				Parameters: map[string]any{
					"type": "object",
					"properties": map[string]any{
						"alert_id": map[string]any{"type": "string"},
						"note":     map[string]any{"type": "string"},
					},
					"required": []string{"alert_id"},
				},
			},
		},
		ResponseFormat: map[string]any{
			"type": "json_schema",
			"json_schema": map[string]any{
				"name": "triage_result",
				"schema": map[string]any{
					"type":                 "object",
					"additionalProperties": false,
					"properties":           map[string]any{"ok": map[string]any{"type": "boolean"}},
					"required":             []string{"ok"},
				},
			},
		},
	}

	body, err := responses.BuildWireBody(req)
	if err != nil {
		t.Fatalf("BuildWireBody failed: %v", err)
	}
	tools, ok := body["tools"].([]map[string]any)
	if !ok || len(tools) != 2 {
		t.Fatalf("expected 2 encoded responses tools, got %#v", body["tools"])
	}
	for _, tool := range tools {
		if tool["type"] != "function" {
			t.Fatalf("expected type=function, got %#v", tool["type"])
		}
		strict, hasStrict := tool["strict"].(bool)
		if !hasStrict || strict {
			t.Fatalf("tool %v MUST explicitly set strict=false on openai-responses, got %#v", tool["name"], tool["strict"])
		}
	}
	textObj, _ := body["text"].(map[string]any)
	fmtObj, _ := textObj["format"].(map[string]any)
	if fmtObj["type"] != "json_schema" || fmtObj["strict"] != true {
		t.Fatalf("expected text.format json_schema to retain strict=true, got %#v", fmtObj)
	}
}
