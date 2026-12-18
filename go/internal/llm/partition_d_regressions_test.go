package llm_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	stderrors "errors"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/llm"
	"github.com/LordCasser/solaris-agent/go/v2/internal/llm/anthropic"
	"github.com/LordCasser/solaris-agent/go/v2/internal/llm/chat"
	"github.com/LordCasser/solaris-agent/go/v2/internal/llm/estimate"
	"github.com/LordCasser/solaris-agent/go/v2/internal/llm/projection"
	"github.com/LordCasser/solaris-agent/go/v2/internal/llm/responses"
	"github.com/LordCasser/solaris-agent/go/v2/internal/llm/wire"
)

// ==================== D-P1-1: Queued SSE events drained on (n > 0, readErr != nil) ====================

type protoFunc func(context.Context, wire.ModelRequest) (wire.ModelStream, error)

func (f protoFunc) Stream(ctx context.Context, req wire.ModelRequest) (wire.ModelStream, error) {
	return f(ctx, req)
}

type chunkThenErrReader struct {
	data []byte
	err  error
	read bool
}

func (r *chunkThenErrReader) Read(p []byte) (int, error) {
	if r.read {
		return 0, r.err
	}
	r.read = true
	n := copy(p, r.data)
	return n, r.err
}

func (r *chunkThenErrReader) Close() error { return nil }

func TestD_P1_1_RunModelAttemptPreservesUsageOnDataAndReadError(t *testing.T) {
	proto := protoFunc(func(ctx context.Context, req wire.ModelRequest) (wire.ModelStream, error) {
		reqCtx, cancelReq := context.WithCancelCause(ctx)
		body := &chunkThenErrReader{
			data: []byte("data: {\"choices\":[],\"usage\":{\"prompt_tokens\":88,\"completion_tokens\":14}}\n\n"),
			err:  io.ErrUnexpectedEOF,
		}
		opened := &wire.OpenedSSEResponse{
			Response:  &http.Response{Body: body},
			ReqCtx:    reqCtx,
			CancelReq: cancelReq,
			Started:   time.Now(),
		}
		return wire.RunSSEStream(opened, 64*1024, req.StreamIdleTimeoutMS, chat.NewChatStreamDecoder(64*1024, false)), nil
	})

	out, err := llm.RunModelAttempt(t.Context(), proto, wire.ModelRequest{
		Model:               "m",
		MaxOutputTokens:     128,
		StreamIdleTimeoutMS: 5_000,
	}, nil)
	me, ok := errors.AsModelError(err)
	if !ok || me.Code != "transport" || !me.Retryable {
		t.Fatalf("expected retryable transport error, got %+v", err)
	}
	if out.Usage.Input == nil || *out.Usage.Input != 88 || out.Usage.Output == nil || *out.Usage.Output != 14 {
		t.Fatalf("expected queued partial usage to be drained and preserved, got %+v", out.Usage)
	}
	if len(out.FinalFields) != 2 {
		t.Fatalf("expected confirmed finalFields preserved, got %v", out.FinalFields)
	}
}

// ==================== D-P1-2: Preemption priority & non-idle ModelError conversion ====================

type funcStream struct {
	nextFn func(context.Context) (wire.ModelEvent, error)
}

func (s *funcStream) Next(ctx context.Context) (wire.ModelEvent, error) { return s.nextFn(ctx) }
func (s *funcStream) Close() error                                      { return nil }

func TestD_P1_2_AttemptPreemptionAndWatchdogModelErrorHandling(t *testing.T) {
	t.Run("ParentCancelPreemptsWatchdogDuringStreamOpen", func(t *testing.T) {
		parentCtx, cancelParent := context.WithCancel(t.Context())
		proto := protoFunc(func(ctx context.Context, _ wire.ModelRequest) (wire.ModelStream, error) {
			<-ctx.Done()
			cancelParent()
			return nil, errors.NewModel("transport", true, "", nil)
		})
		_, err := llm.RunModelAttempt(parentCtx, proto, wire.ModelRequest{
			Model:               "m",
			MaxOutputTokens:     64,
			StreamIdleTimeoutMS: 20,
		}, nil)
		if !stderrors.Is(err, context.Canceled) {
			t.Fatalf("expected parent context.Canceled to beat watchdog on Stream, got %+v", err)
		}
	})

	t.Run("ParentCancelPreemptsWatchdogDuringStreamNext", func(t *testing.T) {
		parentCtx, cancelParent := context.WithCancel(t.Context())
		proto := protoFunc(func(_ context.Context, _ wire.ModelRequest) (wire.ModelStream, error) {
			return &funcStream{
				nextFn: func(ctx context.Context) (wire.ModelEvent, error) {
					<-ctx.Done()
					cancelParent()
					return wire.ModelEvent{}, errors.NewModel("transport", true, "", nil)
				},
			}, nil
		})
		_, err := llm.RunModelAttempt(parentCtx, proto, wire.ModelRequest{
			Model:               "m",
			MaxOutputTokens:     64,
			StreamIdleTimeoutMS: 20,
		}, nil)
		if !stderrors.Is(err, context.Canceled) {
			t.Fatalf("expected parent context.Canceled to beat watchdog on Next, got %+v", err)
		}
	})

	t.Run("NonIdleModelErrorConvertedToIdleTimeoutWhenWatchdogFired", func(t *testing.T) {
		// During protocol.Stream
		protoStream := protoFunc(func(ctx context.Context, _ wire.ModelRequest) (wire.ModelStream, error) {
			<-ctx.Done()
			return nil, errors.NewModel("transport", true, "", nil)
		})
		_, err := llm.RunModelAttempt(t.Context(), protoStream, wire.ModelRequest{
			Model:               "m",
			MaxOutputTokens:     64,
			StreamIdleTimeoutMS: 20,
		}, nil)
		me, ok := errors.AsModelError(err)
		if !ok || me.Code != "stream-idle-timeout" {
			t.Fatalf("expected stream-idle-timeout when watchdog fired during Stream, got %+v", err)
		}

		// During stream.Next
		protoNext := protoFunc(func(_ context.Context, _ wire.ModelRequest) (wire.ModelStream, error) {
			return &funcStream{
				nextFn: func(ctx context.Context) (wire.ModelEvent, error) {
					<-ctx.Done()
					return wire.ModelEvent{}, errors.NewModel("transport", true, "", nil)
				},
			}, nil
		})
		_, err = llm.RunModelAttempt(t.Context(), protoNext, wire.ModelRequest{
			Model:               "m",
			MaxOutputTokens:     64,
			StreamIdleTimeoutMS: 20,
		}, nil)
		me, ok = errors.AsModelError(err)
		if !ok || me.Code != "stream-idle-timeout" {
			t.Fatalf("expected stream-idle-timeout when watchdog fired during Next, got %+v", err)
		}
	})

	t.Run("ExistingStreamIdleTimeoutPreservedWhenWatchdogFired", func(t *testing.T) {
		wantErr := wire.StreamIdleTimeoutError(777, time.Now())
		proto := protoFunc(func(ctx context.Context, _ wire.ModelRequest) (wire.ModelStream, error) {
			<-ctx.Done()
			return nil, wantErr
		})
		_, err := llm.RunModelAttempt(t.Context(), proto, wire.ModelRequest{
			Model:               "m",
			MaxOutputTokens:     64,
			StreamIdleTimeoutMS: 20,
		}, nil)
		if err != wantErr {
			t.Fatalf("expected original stream-idle-timeout error preserved, got %+v", err)
		}
	})
}

// ==================== D-P1-3: Estimable images, text hoisting, and Chat parts fallback ====================

func TestD_P1_3_EstimableImagePartsEstimateAndChatFallback(t *testing.T) {
	// 1. projection.EstimableImagePart & HasEstimableImagePart
	if mime, ok := projection.EstimableImagePart(map[string]any{
		"type": "image", "mediaType": "image/png", "artifactRef": "art_1", "width": 512, "height": 512,
	}); !ok || mime != "image/png" {
		t.Fatalf("expected artifactRef image to be estimable, got (%q, %v)", mime, ok)
	}
	if mime, ok := projection.EstimableImagePart(map[string]any{
		"type": "image", "mediaType": "image/jpeg", "data": "AAAA",
	}); !ok || mime != "image/jpeg" {
		t.Fatalf("expected inline data image to be estimable, got (%q, %v)", mime, ok)
	}
	for _, bad := range []map[string]any{
		{"type": "image", "mediaType": "image/png"},
		{"type": "image", "mediaType": "", "artifactRef": "art_1"},
		{"type": "image", "mediaType": "image/png", "data": "", "artifactRef": ""},
		{"type": "text", "text": "not an image"},
	} {
		if _, ok := projection.EstimableImagePart(bad); ok {
			t.Fatalf("expected non-estimable part for %#v", bad)
		}
	}
	if !projection.HasEstimableImagePart(map[string]any{
		"role":  "user",
		"parts": []map[string]any{{"type": "image", "mediaType": "image/png", "artifactRef": "art_1"}},
	}) {
		t.Fatal("expected HasEstimableImagePart == true for offloaded artifactRef image")
	}

	// 2. estimate.EstimateInputTokens: offloaded artifactRef images counted (zero disk I/O),
	//    and text alongside images is hoisted when content == "" across all 3 protocols.
	longText := strings.Repeat("detailed caption word ", 120) // ~2640 bytes -> ~880 tokens
	for _, proto := range []string{"chat-completions", "openai-responses", "anthropic-messages"} {
		// Offloaded image WITH dimensions (512x512 => 255 vision tokens) + long text in parts only (content == "").
		estOffloadedSized, err := estimate.EstimateInputTokens(wire.ModelRequest{
			Provider:        map[string]any{"id": "p", "type": proto},
			Model:           "m1",
			MaxOutputTokens: 1024,
			Messages: []map[string]any{
				{
					"role":    "user",
					"content": "",
					"parts": []map[string]any{
						{"type": "text", "text": longText},
						{"type": "image", "mediaType": "image/png", "artifactRef": "nonexistent/offloaded/ref", "width": 512, "height": 512},
					},
				},
			},
		})
		if err != nil {
			t.Fatalf("EstimateInputTokens(%s, offloaded sized): %v", proto, err)
		}

		// Same text WITHOUT image: offloaded image must add ~255 vision tokens, and text must not be dropped.
		estTextOnly, err := estimate.EstimateInputTokens(wire.ModelRequest{
			Provider:        map[string]any{"id": "p", "type": proto},
			Model:           "m1",
			MaxOutputTokens: 1024,
			Messages: []map[string]any{
				{"role": "user", "content": longText},
			},
		})
		if err != nil {
			t.Fatalf("EstimateInputTokens(%s, text only): %v", proto, err)
		}
		if estTextOnly < 800 {
			t.Fatalf("protocol %s expected text-only estimate >= 800, got %d", proto, estTextOnly)
		}
		diff := int64(estOffloadedSized) - int64(estTextOnly)
		if diff < 200 || diff > 350 {
			t.Fatalf("protocol %s expected offloaded 512x512 image + hoisted text delta ~255, got offloaded=%d textOnly=%d diff=%d",
				proto, estOffloadedSized, estTextOnly, diff)
		}

		// Offloaded image WITHOUT dimensions -> default 1600 fallback vision tokens.
		estOffloadedFallback, err := estimate.EstimateInputTokens(wire.ModelRequest{
			Provider:        map[string]any{"id": "p", "type": proto},
			Model:           "m1",
			MaxOutputTokens: 1024,
			Messages: []map[string]any{
				{
					"role":    "tool",
					"callId":  "call_1",
					"content": "",
					"parts": []map[string]any{
						{"type": "text", "text": longText},
						{"type": "image", "mediaType": "image/png", "artifactRef": "art_no_dims"},
					},
				},
			},
		})
		if err != nil {
			t.Fatalf("EstimateInputTokens(%s, tool offloaded fallback): %v", proto, err)
		}
		if estOffloadedFallback < 1_600+800 {
			t.Fatalf("protocol %s expected tool offloaded fallback (1600) + hoisted text (>=800), got %d", proto, estOffloadedFallback)
		}
	}

	// 3. chat.BuildWireInput: when content == "" and !HasLiveImagePart(msg), extract & join text parts.
	chatOut := chat.BuildWireInput(wire.ModelRequest{
		Provider: map[string]any{"id": "oa", "type": "chat-completions"},
		Model:    "gpt-5",
		Messages: []map[string]any{
			{
				"role":    "user",
				"content": "",
				"parts": []map[string]any{
					{"type": "text", "text": "part one"},
					{"type": "image", "mediaType": "image/png", "artifactRef": "art_offloaded"},
					{"type": "text", "text": "part two"},
				},
			},
			{
				"role":    "assistant",
				"content": "ack",
			},
			{
				"role":    "event",
				"event":   "compacted_context_anchor",
				"content": "",
				"parts": []map[string]any{
					{"type": "text", "text": "anchor summary"},
				},
			},
		},
	})
	wMsgs := chatOut["messages"].([]map[string]any)
	if len(wMsgs) != 3 {
		t.Fatalf("expected 3 messages, got %#v", wMsgs)
	}
	if wMsgs[0]["content"] != "part one\n\npart two" {
		t.Fatalf("expected joined text parts for user message, got %#v", wMsgs[0]["content"])
	}
	if wMsgs[2]["content"] != "anchor summary" {
		t.Fatalf("expected text parts for compacted_context_anchor, got %#v", wMsgs[2]["content"])
	}
}

// ==================== D-P1-4: Anthropic thinking block ordering preserved ====================

func TestD_P1_4_AnthropicThinkingBlockNotReorderedAfterText(t *testing.T) {
	t.Run("EmptyThinkingWithSignatureInterleavedWithText", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			frames := []string{
				`{"type":"content_block_start","index":0,"content_block":{"type":"thinking","thinking":""}}`,
				`{"type":"content_block_start","index":1,"content_block":{"type":"text","text":"hello"}}`,
				`{"type":"content_block_delta","index":0,"delta":{"type":"signature_delta","signature":"sig_ordered"}}`,
				`{"type":"content_block_stop","index":0}`,
				`{"type":"content_block_stop","index":1}`,
				`{"type":"message_delta","delta":{"stop_reason":"end_turn"}}`,
				`{"type":"message_stop"}`,
			}
			for _, f := range frames {
				_, _ = io.WriteString(w, "data: "+f+"\n\n")
			}
		}))
		defer srv.Close()

		var deltas []wire.ModelEvent
		out, err := llm.RunModelAttempt(t.Context(), llm.NewDefaultProtocol(), wire.ModelRequest{
			Provider: map[string]any{
				"id":      "anth",
				"type":    "anthropic-messages",
				"baseUrl": srv.URL,
				"auth":    map[string]any{"scheme": "x-api-key"},
			},
			Model:           "claude-sonnet-4-5",
			MaxOutputTokens: 1024,
			Messages:        []map[string]any{{"role": "user", "content": "hi"}},
			Credential:      "k",
		}, func(ev wire.ModelEvent) {
			deltas = append(deltas, ev)
		})
		if err != nil {
			t.Fatalf("RunModelAttempt failed: %v", err)
		}
		if len(out.Blocks) != 2 {
			t.Fatalf("expected 2 blocks, got %#v", out.Blocks)
		}
		if out.Blocks[0]["type"] != "reasoning" || out.Blocks[0]["text"] != "" || out.Blocks[0]["signature"] != "sig_ordered" {
			t.Fatalf("expected reasoning block at index 0 with signature, got %#v", out.Blocks[0])
		}
		if out.Blocks[1]["type"] != "text" || out.Blocks[1]["text"] != "hello" {
			t.Fatalf("expected text block at index 1, got %#v", out.Blocks[1])
		}
		// Must NOT emit empty EventReasoningDelta when initTh == "".
		for _, d := range deltas {
			if d.Kind == wire.EventReasoningDelta {
				t.Fatalf("unexpected reasoning delta for empty thinking: %+v", d)
			}
		}
	})

	t.Run("InitialThinkingAndInitialSignature", func(t *testing.T) {
		dec := anthropic.NewAnthropicStreamDecoder(64*1024, false)
		var out []wire.ModelEvent
		for _, frame := range []string{
			`{"type":"content_block_start","index":0,"content_block":{"type":"thinking","thinking":"first","signature":"sig_init"}}`,
			`{"type":"content_block_stop","index":0}`,
			`{"type":"message_delta","delta":{"stop_reason":"end_turn"}}`,
			`{"type":"message_stop"}`,
		} {
			if derr := dec.Push(wire.SSEEvent{Data: frame}, &out); derr != nil {
				t.Fatalf("Push failed: %v", derr)
			}
		}
		if derr := dec.Finish(&out); derr != nil {
			t.Fatalf("Finish failed: %v", derr)
		}
		var sawDelta bool
		var doneEv *wire.ModelEvent
		for i := range out {
			if out[i].Kind == wire.EventReasoningDelta && out[i].Text == "first" && out[i].BlockIndex == 0 {
				sawDelta = true
			}
			if out[i].Kind == wire.EventDone {
				doneEv = &out[i]
			}
		}
		if !sawDelta || doneEv == nil {
			t.Fatalf("expected reasoning delta and done event, got %+v", out)
		}
		if len(doneEv.Blocks) != 1 || doneEv.Blocks[0]["signature"] != "sig_init" || doneEv.Blocks[0]["text"] != "first" {
			t.Fatalf("unexpected blocks: %#v", doneEv.Blocks)
		}
	})
}

// ==================== D-P2-1: Anthropic message_stop confirmed usage on disallowTools ====================

func TestD_P2_1_AnthropicConfirmedUsagePreservedOnDisallowedToolCall(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		frames := []string{
			`{"type":"message_start","message":{"usage":{"input_tokens":100,"cache_read_input_tokens":25,"output_tokens":1}}}`,
			`{"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"toolu_1","name":"forbidden","input":{"a":1}}}`,
			`{"type":"content_block_stop","index":0}`,
			`{"type":"message_delta","delta":{"stop_reason":"tool_use"},"usage":{"output_tokens":19}}`,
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
			"auth":    map[string]any{"scheme": "x-api-key"},
		},
		Model:           "claude-sonnet-4-5",
		ToolChoice:      "none",
		MaxOutputTokens: 1024,
		Messages:        []map[string]any{{"role": "user", "content": "no tools"}},
		Credential:      "k",
	}, nil)
	me, ok := errors.AsModelError(err)
	if !ok || me.Code != "invalid-stream" || me.Details["reason"] != "disallowed-tool-call" {
		t.Fatalf("expected invalid-stream/disallowed-tool-call, got %+v", err)
	}
	if out.Usage.Input == nil || *out.Usage.Input != 125 || out.Usage.Output == nil || *out.Usage.Output != 19 {
		t.Fatalf("expected confirmed usage preserved on disallowed-tool-call, got %+v", out.Usage)
	}
	if len(out.FinalFields) < 3 {
		t.Fatalf("expected confirmed finalFields (input, output, cacheRead) preserved, got %v", out.FinalFields)
	}
}

// ==================== D-P2-2: Anthropic skips empty assistant steps without fabricating " " ====================

func TestD_P2_2_AnthropicSkipsEmptyAssistantSteps(t *testing.T) {
	body, err := anthropic.BuildWireBody(wire.ModelRequest{
		Provider:               map[string]any{"id": "anth", "type": "anthropic-messages"},
		Model:                  "claude-sonnet-4-5",
		ActiveModelKey:         "anth/claude-sonnet-4-5",
		ActiveModelBindingHash: "h1",
		ReasoningEffort:        "high",
		MaxOutputTokens:        16_000,
		Messages: []map[string]any{
			{"role": "user", "content": "hello"},
			// Empty assistant step: must be skipped, NOT turned into {"type":"text","text":" "}
			{"role": "assistant", "model": "anth/claude-sonnet-4-5", "content": ""},
			// Cross-origin reasoning-only assistant step: reasoning stripped -> 0 blocks -> skipped!
			{
				"role":    "assistant",
				"model":   "oa/gpt-5",
				"content": "",
				"blocks":  []map[string]any{{"type": "reasoning", "text": "foreign", "signature": "sig_x"}},
			},
			{"role": "user", "content": "next"},
		},
	})
	if err != nil {
		t.Fatalf("anthropic.BuildWireBody: %v", err)
	}
	msgs := body["messages"].([]map[string]any)
	// Both user messages merge into a single user message with 2 text blocks; zero fabricated " " assistant!
	if len(msgs) != 1 || msgs[0]["role"] != "user" {
		t.Fatalf("expected empty assistant steps skipped leaving 1 merged user message, got %#v", msgs)
	}
	if _, hasThinking := body["thinking"]; !hasThinking {
		t.Fatalf("skipping empty assistant steps must not disable Extended Thinking: %#v", body)
	}
}

// ==================== D-P2-3: Responses response.completed function_call reconciliation ====================

func TestD_P2_3_ResponsesCompletedFunctionCallIndexAndItemIDReconciliation(t *testing.T) {
	t.Run("IndexOnlyDeltaAtNonZeroOutputIndexReconcilesInPlace", func(t *testing.T) {
		dec := responses.NewResponsesStreamDecoder(64*1024, false)
		var out []wire.ModelEvent
		frames := []string{
			`{"type":"response.output_text.delta","output_index":0,"content_index":0,"delta":"working"}`,
			// Index-only argument delta at output_index=1 (no item_id, no call_id, no name)
			`{"type":"response.function_call_arguments.delta","output_index":1,"delta":"{\"k\":\"v\"}"}`,
			`{"type":"response.completed","response":{"status":"completed","output":[{"type":"message","id":"msg_0","content":[{"type":"output_text","text":"working"}]},{"type":"function_call","id":"fc_1","call_id":"call_1","name":"lookup","arguments":"{\"k\":\"v\"}"}]}}`,
		}
		for _, f := range frames {
			if derr := dec.Push(wire.SSEEvent{Data: f}, &out); derr != nil {
				t.Fatalf("Push failed on %s: %v", f, derr)
			}
		}
		if derr := dec.Finish(&out); derr != nil {
			t.Fatalf("Finish failed: %v", derr)
		}
		var doneEv *wire.ModelEvent
		for i := range out {
			if out[i].Kind == wire.EventDone {
				doneEv = &out[i]
			}
		}
		if doneEv == nil || doneEv.StopReason != "tools" || len(doneEv.ToolCalls) != 1 {
			t.Fatalf("expected 1 reconciled tool call, got %+v", doneEv)
		}
		if doneEv.ToolCalls[0].ID != "call_1" || doneEv.ToolCalls[0].Name != "lookup" || doneEv.ToolCalls[0].Arguments != `{"k":"v"}` {
			t.Fatalf("unexpected reconciled tool call: %+v", doneEv.ToolCalls[0])
		}
	})

	t.Run("SlotScanMatchesExistingItemID", func(t *testing.T) {
		dec := responses.NewResponsesStreamDecoder(64*1024, false)
		var out []wire.ModelEvent
		frames := []string{
			// Added at output_index=2 with item id "fc_2", no call_id yet; later completed output lists it at index 0.
			`{"type":"response.output_item.added","output_index":2,"item":{"type":"function_call","id":"fc_2","name":"run","arguments":""}}`,
			`{"type":"response.function_call_arguments.delta","output_index":2,"delta":"{\"x\":2}"}`,
			`{"type":"response.completed","response":{"status":"completed","output":[{"type":"function_call","id":"fc_2","call_id":"call_2","name":"run","arguments":"{\"x\":2}"}]}}`,
		}
		for _, f := range frames {
			if derr := dec.Push(wire.SSEEvent{Data: f}, &out); derr != nil {
				t.Fatalf("Push failed: %v", derr)
			}
		}
		if derr := dec.Finish(&out); derr != nil {
			t.Fatalf("Finish failed: %v", derr)
		}
		var doneEv *wire.ModelEvent
		for i := range out {
			if out[i].Kind == wire.EventDone {
				doneEv = &out[i]
			}
		}
		if doneEv == nil || len(doneEv.ToolCalls) != 1 || doneEv.ToolCalls[0].ID != "call_2" || doneEv.ToolCalls[0].Arguments != `{"x":2}` {
			t.Fatalf("expected itemID reconciliation without duplicate call, got %+v", doneEv)
		}
	})
}

// ==================== D-P2-4: _raw UTF-8 byte truncation & non-finite Go values ====================

func TestD_P2_4_SanitizeWireToolArgumentsUTF8BytesAndNonFiniteValues(t *testing.T) {
	// 1. Multi-byte UTF-8 string truncated by 8,192 UTF-8 bytes (NOT 8,192 codepoints = 24,576 bytes).
	huge := "{" + strings.Repeat("你", 5_000)
	obj, enc := projection.SanitizeWireToolArguments(huge)
	rawStr, ok := obj["_raw"].(string)
	if !ok || !utf8.ValidString(rawStr) {
		t.Fatalf("expected valid UTF-8 _raw string, got %#v (enc=%q)", obj, enc)
	}
	if len(rawStr) > projection.WireRawArgumentsFallbackBytes {
		t.Fatalf("expected _raw byte length <= %d, got %d bytes", projection.WireRawArgumentsFallbackBytes, len(rawStr))
	}
	if len(rawStr) != 8_191 { // 1 byte '{' + 2730 * 3 bytes '你'
		t.Fatalf("expected exact 8191 UTF-8 bytes, got %d", len(rawStr))
	}

	// 2. map[string]any containing NaN / Inf -> falls back to fmt.Sprint(v) inside {"_raw": ...}, non-empty!
	objNaN, encNaN := projection.SanitizeWireToolArgumentsAny(map[string]any{"x": math.NaN()})
	rawNaN, ok := objNaN["_raw"].(string)
	if !ok || !strings.Contains(rawNaN, "NaN") || encNaN == "{}" {
		t.Fatalf("expected non-empty _raw containing NaN, got obj=%#v enc=%q", objNaN, encNaN)
	}

	objInf, encInf := projection.SanitizeWireToolArgumentsAny(map[string]any{"x": math.Inf(1)})
	rawInf, ok := objInf["_raw"].(string)
	if !ok || !strings.Contains(rawInf, "Inf") || encInf == "{}" {
		t.Fatalf("expected non-empty _raw containing Inf, got obj=%#v enc=%q", objInf, encInf)
	}

	// 3. Non-finite default: values -> wrapped in {"_raw": ...} rather than silently returning {}.
	for _, nonFinite := range []any{
		math.NaN(),
		math.Inf(-1),
		[]any{1, math.NaN()},
	} {
		o, e := projection.SanitizeWireToolArgumentsAny(nonFinite)
		r, ok := o["_raw"].(string)
		if !ok || r == "" || e == "{}" {
			t.Fatalf("expected _raw wrap for non-finite default %v, got obj=%#v enc=%q", nonFinite, o, e)
		}
	}
}

// ==================== D-P2-5: isOverflowEligibleErrorObject numeric code & case-insensitivity ====================

func TestD_P2_5_OverflowEligibleNumericCodesAndCaseInsensitiveTypes(t *testing.T) {
	now := time.Now()
	overflowMsg := "This model's maximum context length is 8192 tokens."

	// Reject non-400/413 numeric codes and non-integer numeric codes.
	for _, code := range []any{
		404,
		422,
		1001,
		0,
		-1,
		400.5,
		json.Number("404"),
		json.Number("1001"),
		json.Number("400.5"),
	} {
		frame := map[string]any{
			"error": map[string]any{
				"code":    code,
				"message": overflowMsg,
			},
		}
		err := wire.ClassifySSEErrorFrame(frame, now, 10)
		if err.Code == "context-overflow" {
			t.Fatalf("numeric code %#v must NOT classify as context-overflow, got %+v", code, err)
		}
	}

	// Accept numeric 400 and 413 with overflow message.
	for _, code := range []any{400, 413, json.Number("400"), json.Number("413")} {
		frame := map[string]any{
			"error": map[string]any{
				"code":    code,
				"message": overflowMsg,
			},
		}
		err := wire.ClassifySSEErrorFrame(frame, now, 10)
		if err.Code != "context-overflow" {
			t.Fatalf("numeric code %#v with overflow message must classify as context-overflow, got %+v", code, err)
		}
	}

	// Case-insensitive match against genericOverflowErrorTypes (including v1.1.0 `invalid_request`).
	for _, typ := range []string{"INVALID_REQUEST_ERROR", "invalid_request", "INVALID_REQUEST", "Request_Too_Large", "Bad_Request", "API_ERROR"} {
		body := []byte(`{"error":{"type":"` + typ + `","message":"` + overflowMsg + `"}}`)
		if got := wire.ExtractNon2xxContextCode(400, body); got != "context_overflow" {
			t.Fatalf("expected case-insensitive type %q to match context_overflow on 400, got %q", typ, got)
		}
		sseErr := wire.ClassifySSEErrorFrame(map[string]any{
			"error": map[string]any{"type": typ, "message": overflowMsg},
		}, now, 10)
		if sseErr.Code != "context-overflow" {
			t.Fatalf("expected case-insensitive type %q to classify as context-overflow in SSE, got %+v", typ, sseErr)
		}
	}
}

// ==================== D-P2-6: Proxy IPv6 brackets, userinfo, UTF-8 Basic auth, non-zero Custom ====================

func TestD_P2_6_ProxyValidationUTF8AuthAndNonZeroCustomRejection(t *testing.T) {
	// 1. Reject [127.0.0.1], zoned IPv6 [::1%eth0], empty userinfo http://@host, extra @ http://a@b@host.
	for _, badURL := range []string{
		"http://[127.0.0.1]:8080",
		"http://[::1%eth0]:8080",
		"http://@proxy.corp:8080",
		"http://a@b@proxy.corp:8080",
		"http://[]",
	} {
		if u, err := wire.ValidateProxyURL(badURL, "url"); err == nil {
			t.Fatalf("expected 400 invalid-proxy for %q, got %v", badURL, u)
		}
	}

	// Valid bracketed IPv6 accepted.
	if u, err := wire.ValidateProxyURL("http://[::1]:8080", "url"); err != nil || u.Hostname() != "::1" || u.Port() != "8080" {
		t.Fatalf("expected valid IPv6 proxy URL, got u=%v err=%v", u, err)
	}

	// 2. Accept raw UTF-8 Basic auth credentials & verify Proxy-Authorization matches base64(utf8("用户:密码")).
	wantAuth := "Basic " + base64.StdEncoding.EncodeToString([]byte("用户:密码"))
	var gotAuth string
	proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Proxy-Authorization")
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"utf8-ok\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n")
	}))
	defer proxySrv.Close()

	srvURL, _ := url.Parse(proxySrv.URL)
	rawUTF8Proxy := "http://用户:密码@" + srvURL.Host
	protoUTF8, err := llm.NewDefaultProtocolWithProxy(wire.ProxyConfig{
		Mode:   wire.ProxyCustom,
		Custom: wire.CustomProxyConfig{HTTPProxy: rawUTF8Proxy},
	})
	if err != nil {
		t.Fatalf("expected raw UTF-8 proxy credentials accepted, got %v", err)
	}
	out, err := llm.RunModelAttempt(t.Context(), protoUTF8, wire.ModelRequest{
		Provider: map[string]any{
			"id":      "p",
			"type":    "chat-completions",
			"baseUrl": "http://upstream.invalid/v1",
			"auth":    map[string]any{"scheme": "bearer"},
		},
		Model:           "m",
		MaxOutputTokens: 64,
		Messages:        []map[string]any{{"role": "user", "content": "hi"}},
		Credential:      "tok",
	}, nil)
	if err != nil || out.Text != "utf8-ok" {
		t.Fatalf("proxied UTF-8 request failed: out=%+v err=%v", out, err)
	}
	if gotAuth != wantAuth {
		t.Fatalf("Proxy-Authorization = %q, want %q", gotAuth, wantAuth)
	}

	// Also verify ResolveEnvProxyWithLookup accepts raw UTF-8 Basic auth credentials.
	target, _ := url.Parse("http://example.com/v1")
	envU, err := wire.ResolveEnvProxyWithLookup(target, func(k string) (string, bool) {
		if k == "http_proxy" {
			return "http://用户:密码@127.0.0.1:8080", true
		}
		return "", false
	})
	if err != nil || envU == nil || envU.User == nil {
		t.Fatalf("ResolveEnvProxyWithLookup failed for raw UTF-8 credentials: u=%v err=%v", envU, err)
	}
	if pass, ok := envU.User.Password(); envU.User.Username() != "用户" || !ok || pass != "密码" {
		t.Fatalf("unexpected decoded UTF-8 env userinfo: user=%q pass=%q ok=%v", envU.User.Username(), pass, ok)
	}

	// 3. Reject non-zero Custom fields when Mode is ProxyNone, ProxyEnv, or empty.
	badConfigs := []wire.ProxyConfig{
		{Mode: "", Custom: wire.CustomProxyConfig{URL: "http://127.0.0.1:8080"}},
		{Mode: "", Custom: wire.CustomProxyConfig{NoProxy: []string{"localhost"}}},
		{Mode: wire.ProxyNone, Custom: wire.CustomProxyConfig{URL: "http://127.0.0.1:8080"}},
		{Mode: wire.ProxyNone, Custom: wire.CustomProxyConfig{HTTPProxy: "http://127.0.0.1:8080"}},
		{Mode: wire.ProxyNone, Custom: wire.CustomProxyConfig{HTTPSProxy: "http://127.0.0.1:8080"}},
		{Mode: wire.ProxyNone, Custom: wire.CustomProxyConfig{NoProxy: []string{"localhost"}}},
		{Mode: wire.ProxyEnv, Custom: wire.CustomProxyConfig{URL: "http://127.0.0.1:8080"}},
		{Mode: wire.ProxyEnv, Custom: wire.CustomProxyConfig{NoProxy: []string{"localhost"}}},
	}
	for _, cfg := range badConfigs {
		if _, err := wire.BuildHTTPClient(cfg); !errors.IsCode(err, "invalid-proxy") {
			t.Fatalf("BuildHTTPClient(%+v): expected 400 invalid-proxy, got %v", cfg, err)
		}
		if _, err := llm.NewDefaultProtocolWithProxy(cfg); !errors.IsCode(err, "invalid-proxy") {
			t.Fatalf("NewDefaultProtocolWithProxy(%+v): expected 400 invalid-proxy, got %v", cfg, err)
		}
	}
}

// ==================== D-P2-7: ResponseFormat json_object / text & explicit strict ====================

func TestD_P2_7_ResponseFormatChatAndResponses(t *testing.T) {
	schema := map[string]any{"type": "object", "properties": map[string]any{"a": map[string]any{"type": "string"}}}

	// 1. Chat Completions
	chatJSONObj := chat.BuildWireInput(wire.ModelRequest{
		Provider:       map[string]any{"id": "oa", "type": "chat-completions"},
		Model:          "gpt-5",
		Messages:       []map[string]any{{"role": "user", "content": "hi"}},
		ResponseFormat: map[string]any{"type": "json_object"},
	})
	rfObj := chatJSONObj["response_format"].(map[string]any)
	if len(rfObj) != 1 || rfObj["type"] != "json_object" {
		t.Fatalf("chat json_object mangled: %#v", rfObj)
	}

	chatText := chat.BuildWireInput(wire.ModelRequest{
		Provider:       map[string]any{"id": "oa", "type": "chat-completions"},
		Model:          "gpt-5",
		Messages:       []map[string]any{{"role": "user", "content": "hi"}},
		ResponseFormat: map[string]any{"type": "text"},
	})
	rfText := chatText["response_format"].(map[string]any)
	if len(rfText) != 1 || rfText["type"] != "text" {
		t.Fatalf("chat text mangled: %#v", rfText)
	}

	chatStrictFalse := chat.BuildWireInput(wire.ModelRequest{
		Provider:       map[string]any{"id": "oa", "type": "chat-completions"},
		Model:          "gpt-5",
		Messages:       []map[string]any{{"role": "user", "content": "hi"}},
		ResponseFormat: map[string]any{"name": "res", "schema": schema, "strict": false},
	})
	rfSF := chatStrictFalse["response_format"].(map[string]any)["json_schema"].(map[string]any)
	if rfSF["strict"] != false || rfSF["name"] != "res" {
		t.Fatalf("chat explicit strict=false not respected: %#v", rfSF)
	}

	chatStrictDefault := chat.BuildWireInput(wire.ModelRequest{
		Provider:       map[string]any{"id": "oa", "type": "chat-completions"},
		Model:          "gpt-5",
		Messages:       []map[string]any{{"role": "user", "content": "hi"}},
		ResponseFormat: map[string]any{"type": "json_schema", "json_schema": map[string]any{"name": "res", "schema": schema}},
	})
	rfSD := chatStrictDefault["response_format"].(map[string]any)["json_schema"].(map[string]any)
	if rfSD["strict"] != true {
		t.Fatalf("chat omitted strict should default to true: %#v", rfSD)
	}

	// 2. OpenAI Responses
	respJSONObj, err := responses.BuildWireBody(wire.ModelRequest{
		Provider:        map[string]any{"id": "oa", "type": "openai-responses"},
		Model:           "o3",
		MaxOutputTokens: 256,
		Messages:        []map[string]any{{"role": "user", "content": "hi"}},
		ResponseFormat:  map[string]any{"type": "json_object"},
	})
	if err != nil {
		t.Fatalf("responses json_object: %v", err)
	}
	rFmtObj := respJSONObj["text"].(map[string]any)["format"].(map[string]any)
	if len(rFmtObj) != 1 || rFmtObj["type"] != "json_object" {
		t.Fatalf("responses expected {format:{type:json_object}}, got %#v", respJSONObj["text"])
	}

	respText, err := responses.BuildWireBody(wire.ModelRequest{
		Provider:        map[string]any{"id": "oa", "type": "openai-responses"},
		Model:           "o3",
		MaxOutputTokens: 256,
		Messages:        []map[string]any{{"role": "user", "content": "hi"}},
		ResponseFormat:  map[string]any{"type": "text"},
	})
	if err != nil {
		t.Fatalf("responses text: %v", err)
	}
	rFmtText := respText["text"].(map[string]any)["format"].(map[string]any)
	if len(rFmtText) != 1 || rFmtText["type"] != "text" {
		t.Fatalf("responses expected {format:{type:text}}, got %#v", respText["text"])
	}

	respStrictFalse, err := responses.BuildWireBody(wire.ModelRequest{
		Provider:        map[string]any{"id": "oa", "type": "openai-responses"},
		Model:           "o3",
		MaxOutputTokens: 256,
		Messages:        []map[string]any{{"role": "user", "content": "hi"}},
		ResponseFormat:  map[string]any{"type": "json_schema", "json_schema": map[string]any{"name": "res", "schema": schema, "strict": false}},
	})
	if err != nil {
		t.Fatalf("responses strict=false: %v", err)
	}
	rFmtSF := respStrictFalse["text"].(map[string]any)["format"].(map[string]any)
	if rFmtSF["type"] != "json_schema" || rFmtSF["strict"] != false || rFmtSF["name"] != "res" {
		t.Fatalf("responses explicit strict=false not respected: %#v", rFmtSF)
	}

	respStrictDefault, err := responses.BuildWireBody(wire.ModelRequest{
		Provider:        map[string]any{"id": "oa", "type": "openai-responses"},
		Model:           "o3",
		MaxOutputTokens: 256,
		Messages:        []map[string]any{{"role": "user", "content": "hi"}},
		ResponseFormat:  map[string]any{"name": "res", "schema": schema},
	})
	if err != nil {
		t.Fatalf("responses strict default: %v", err)
	}
	rFmtSD := respStrictDefault["text"].(map[string]any)["format"].(map[string]any)
	if rFmtSD["strict"] != true {
		t.Fatalf("responses omitted strict should default to true: %#v", rFmtSD)
	}
}
