// Package responses implements the stateless OpenAI Responses (`POST .../responses`)
// streaming wire adapter (Layer 2, subRank 2).
//
// Enforces `store: false`, lossless round-tripping of both `reasoningFormat == "content"`
// (`reasoning_text`) and official summary + `encrypted_content` reasoning items gated by
// L2 same-origin checks, orphan `encrypted_content` prevention, and 5-field usage normalization.
//
// Disjoint from chat and anthropic: imports only stdlib, L0 (errors, util),
// L1 (definitions), internal/llm/projection, and internal/llm/wire.
package responses

import (
	"cmp"
	"context"
	"maps"
	"net/http"
	"slices"
	"strings"

	"github.com/LordCasser/solaris-agent/go/v2/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/llm/projection"
	"github.com/LordCasser/solaris-agent/go/v2/internal/llm/wire"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

// ==================== 1. Outbound Request Encoding ====================

func buildUserOrToolParts(content string, parts []map[string]any) []map[string]any {
	out := make([]map[string]any, 0, len(parts)+1)
	sawText := false
	for _, p := range parts {
		switch projection.StringField(p, "type") {
		case "text":
			if t := projection.StringField(p, "text"); t != "" {
				sawText = true
				out = append(out, map[string]any{"type": "input_text", "text": t})
			}
		case "image":
			if mime, data, ok := projection.LiveImagePart(p); ok {
				out = append(out, map[string]any{
					"type":      "input_image",
					"image_url": "data:" + mime + ";base64," + data,
				})
			}
		}
	}
	if !sawText && content != "" {
		out = slices.Insert(out, 0, map[string]any{"type": "input_text", "text": content})
	}
	if len(out) == 0 {
		out = append(out, map[string]any{"type": "input_text", "text": ""})
	}
	return out
}

func pushUserParts(inputItems *[]map[string]any, parts []map[string]any) {
	if len(parts) == 0 {
		return
	}
	if n := len(*inputItems); n > 0 {
		last := (*inputItems)[n-1]
		if projection.StringField(last, "type") == "message" && projection.StringField(last, "role") == "user" {
			if existing, ok := last["content"].([]map[string]any); ok {
				last["content"] = append(existing, parts...)
				return
			}
		}
	}
	*inputItems = append(*inputItems, map[string]any{
		"type":    "message",
		"role":    "user",
		"content": parts,
	})
}

// BuildWireBody builds the stateless OpenAI Responses POST JSON payload (`store: false`).
func BuildWireBody(req wire.ModelRequest) (map[string]any, error) {
	var sysParts []string
	if req.System != "" {
		sysParts = append(sysParts, req.System)
	}
	inputItems := make([]map[string]any, 0, len(req.Messages)+1)

	activeKey := projection.ActiveModelKey(req.Provider, req.Entry, req.ActiveModelKey, req.Model)
	activeHash := req.ActiveModelBindingHash

	// Step 1: Unconditionally strip ALL trailing transient Layer 7 notices.
	durableMsgs, trailingNotices := projection.StripTrailingLayer7Notices(req.Messages)
	// Step 2: Deterministic real tool ID compliance mapping.
	toolIDMap := projection.BuildProtocolToolIDMap(durableMsgs, "openai-responses")

	// Step 3: Encode durable messages.
	for _, msg := range durableMsgs {
		role := cmp.Or(projection.StringField(msg, "role"), "user")
		contentStr := projection.StringField(msg, "content")
		parts := projection.ExtractParts(msg)

		switch role {
		case "system":
			if contentStr != "" {
				sysParts = append(sysParts, contentStr)
			}
		case "user":
			pushUserParts(&inputItems, buildUserOrToolParts(contentStr, parts))
		case "event":
			if projection.IsCompactedContextAnchor(msg) {
				pushUserParts(&inputItems, buildUserOrToolParts(contentStr, parts))
			} else {
				wrapped := projection.ProjectRuntimeEventText(msg)
				eventParts := make([]map[string]any, 0, len(parts)+1)
				eventParts = append(eventParts, map[string]any{"type": "input_text", "text": wrapped})
				for _, p := range parts {
					if mime, data, ok := projection.LiveImagePart(p); ok {
						eventParts = append(eventParts, map[string]any{
							"type":      "input_image",
							"image_url": "data:" + mime + ";base64," + data,
						})
					}
				}
				pushUserParts(&inputItems, eventParts)
			}
		case "assistant":
			tcs := projection.MapSlice(msg["toolCalls"])
			finalText := projection.ExtractAssistantText(msg)
			hasFollowingOutput := finalText != "" || len(tcs) > 0
			sameOrigin := projection.IsSameOriginModel(msg, activeKey, activeHash)

			if sameOrigin {
				for _, b := range projection.MapSlice(msg["blocks"]) {
					if projection.StringField(b, "type") != "reasoning" {
						continue
					}
					rtext := projection.StringField(b, "text")
					enc := projection.StringField(b, "encryptedContent")
					rid := projection.StringField(b, "reasoningId")
					if projection.StringField(b, "reasoningFormat") == "content" {
						// Never emit an orphaned `encrypted_content` reasoning item without a
						// following `message` or `function_call` item; unencrypted `content`
						// reasoning replay remains unaffected.
						if enc != "" && !hasFollowingOutput {
							continue
						}
						if rtext != "" || enc != "" {
							rsum := projection.StringField(b, "reasoningSummary")
							item := map[string]any{
								"type": "reasoning",
							}
							if rid != "" && enc != "" {
								item["id"] = rid
							}
							if rsum != "" {
								item["summary"] = []map[string]any{{"type": "summary_text", "text": rsum}}
							} else {
								item["summary"] = []map[string]any{}
							}
							if rtext != "" {
								item["content"] = []map[string]any{{"type": "reasoning_text", "text": rtext}}
							}
							if enc != "" {
								item["encrypted_content"] = enc
							}
							inputItems = append(inputItems, item)
						}
					} else if enc != "" && hasFollowingOutput {
						// Stateless official OpenAI Responses (`store: false`) replays summary reasoning
						// ONLY when `encrypted_content` is present AND a following output item exists.
						item := map[string]any{
							"type":              "reasoning",
							"encrypted_content": enc,
						}
						if rid != "" {
							item["id"] = rid
						}
						if rtext != "" {
							item["summary"] = []map[string]any{{"type": "summary_text", "text": rtext}}
						} else {
							item["summary"] = []map[string]any{}
						}
						inputItems = append(inputItems, item)
					}
				}
			}

			// Skip empty `output_text`.
			if finalText != "" {
				inputItems = append(inputItems, map[string]any{
					"type": "message",
					"role": "assistant",
					"content": []map[string]any{
						{"type": "output_text", "text": finalText},
					},
				})
			}
			for _, tc := range tcs {
				var mappedID any
				if rawID, ok := tc["id"].(string); ok {
					mappedID = projection.MapWireToolID(rawID, toolIDMap)
				} else {
					mappedID = tc["id"]
				}
				_, safeArgs := projection.SanitizeWireToolArgumentsAny(tc["arguments"])
				inputItems = append(inputItems, map[string]any{
					"type":      "function_call",
					"call_id":   mappedID,
					"name":      tc["name"],
					"arguments": safeArgs,
				})
			}
		case "tool":
			var outputVal any
			if projection.HasLiveImagePart(msg) {
				outputVal = buildUserOrToolParts(contentStr, parts)
			} else {
				outputVal = contentStr
			}
			var mappedID any
			if rawCID, ok := msg["callId"].(string); ok {
				mappedID = projection.MapWireToolID(rawCID, toolIDMap)
			} else {
				mappedID = msg["callId"]
			}
			inputItems = append(inputItems, map[string]any{
				"type":    "function_call_output",
				"call_id": mappedID,
				"output":  outputVal,
			})
		}
	}

	// Step 4: Fold trailing Layer 7 notices in original order onto tail user input item.
	if notices := projection.NoticeTexts(trailingNotices); len(notices) > 0 {
		noticeParts := make([]map[string]any, len(notices))
		for i, n := range notices {
			noticeParts[i] = map[string]any{"type": "input_text", "text": n}
		}
		pushUserParts(&inputItems, noticeParts)
	}

	limitField := cmp.Or(
		projection.StringField(req.Provider, "outputLimitField"),
		definitions.DefaultOutputLimitField("openai-responses"),
	)

	body := map[string]any{
		"model":    req.Model,
		"stream":   true,
		"store":    false,
		limitField: req.MaxOutputTokens,
		"input":    inputItems,
	}
	if len(sysParts) > 0 {
		body["instructions"] = strings.Join(sysParts, "\n\n")
	}
	if len(req.Tools) > 0 {
		mapped := make([]map[string]any, len(req.Tools))
		for i, t := range req.Tools {
			mapped[i] = map[string]any{
				"type":        "function",
				"name":        t.Name,
				"description": t.Description,
				"parameters":  t.Parameters,
				"strict":      false,
			}
		}
		body["tools"] = mapped
		if req.ToolChoice != "" {
			body["tool_choice"] = req.ToolChoice
		}
	}

	if req.ReasoningEffort != "" {
		if req.ReasoningEffort == "none" {
			body["reasoning"] = map[string]any{"effort": "none"}
		} else {
			body["reasoning"] = map[string]any{
				"effort":  req.ReasoningEffort,
				"summary": "auto",
			}
			body["include"] = []string{"reasoning.encrypted_content"}
		}
	}

	if req.ResponseFormat != nil {
		switch rfType := projection.StringField(req.ResponseFormat, "type"); rfType {
		case "json_object", "text":
			body["text"] = map[string]any{
				"format": map[string]any{
					"type": rfType,
				},
			}
		default:
			js, _ := projection.MapField(req.ResponseFormat, "json_schema")
			name := cmp.Or(
				projection.StringField(js, "name"),
				projection.StringField(req.ResponseFormat, "name"),
				"structured_output",
			)
			var schema map[string]any
			if s, ok := projection.MapField(js, "schema"); ok {
				schema, _ = util.DeepCloneJSON(s).(map[string]any)
			} else if s, ok := projection.MapField(req.ResponseFormat, "schema"); ok {
				schema, _ = util.DeepCloneJSON(s).(map[string]any)
			} else {
				schema = map[string]any{"type": "object"}
			}
			strict := true
			if s, ok := projection.BoolField(js, "strict"); ok {
				strict = s
			} else if s, ok := projection.BoolField(req.ResponseFormat, "strict"); ok {
				strict = s
			}
			body["text"] = map[string]any{
				"format": map[string]any{
					"type":   "json_schema",
					"name":   name,
					"schema": schema,
					"strict": strict,
				},
			}
		}
	}

	return body, nil
}

// ==================== 2. Pure Synchronous ResponsesStreamDecoder ====================

type callAccum struct {
	itemID    string
	callID    string
	name      string
	arguments string
	sawDelta  bool
	finalized bool
}

type reasoningAccum struct {
	summaryText             string
	contentText             string
	capturedSummaryParts    map[uint64]struct{}
	sawContentDelta         bool
	sawContentDone          bool
	pendingSummarySeparator bool
	reasoningID             string
	encryptedContent        string
	blockIdx                int
	hasBlockIdx             bool
}

func newReasoningAccum() *reasoningAccum {
	return &reasoningAccum{
		capturedSummaryParts: make(map[uint64]struct{}),
		blockIdx:             -1,
	}
}

func claimIdx(idx uint64, nextOutIdx *uint64) uint64 {
	if idx+1 > *nextOutIdx {
		*nextOutIdx = idx + 1
	}
	return idx
}

func allocIdx(nextOutIdx *uint64) uint64 {
	idx := *nextOutIdx
	*nextOutIdx = idx + 1
	return idx
}

func resolveOutputIndex(ev map[string]any, itemIDToIdx map[string]uint64, nextOutIdx *uint64) uint64 {
	itemID := projection.StringField(ev, "item_id")
	if idx, ok := util.ParseSafeNonNegInt(ev["output_index"]); ok {
		outIdx := claimIdx(idx, nextOutIdx)
		if itemID != "" {
			itemIDToIdx[itemID] = outIdx
		}
		return outIdx
	}
	if itemID != "" {
		if outIdx, ok := itemIDToIdx[itemID]; ok {
			return outIdx
		}
		outIdx := allocIdx(nextOutIdx)
		itemIDToIdx[itemID] = outIdx
		return outIdx
	}
	return claimIdx(0, nextOutIdx)
}

func reasoningSlotCollides(existing *reasoningAccum, itemID, itemEnc, itemSummary, itemContent string) bool {
	if existing.reasoningID != "" && itemID != "" && existing.reasoningID != itemID {
		return true
	}
	if existing.contentText != "" && itemContent != "" && existing.contentText != itemContent {
		return true
	}
	if existing.summaryText != "" && itemSummary != "" && existing.summaryText != itemSummary {
		return true
	}
	if existing.encryptedContent != "" && itemEnc != "" && existing.encryptedContent != itemEnc {
		return true
	}
	if existing.reasoningID != "" && itemID == "" {
		sameContent := existing.contentText != "" && existing.contentText == itemContent
		sameSummary := existing.summaryText != "" && existing.summaryText == itemSummary
		sameEnc := existing.encryptedContent != "" && existing.encryptedContent == itemEnc
		if !sameContent && !sameSummary && !sameEnc {
			return true
		}
	}
	return false
}

func extractReasoningText(val any, expectedType string) string {
	if s, ok := val.(string); ok {
		return s
	}
	arr, ok := val.([]any)
	if !ok {
		return ""
	}
	var b strings.Builder
	for _, part := range arr {
		if s, ok := part.(string); ok {
			b.WriteString(s)
		} else if obj, ok := part.(map[string]any); ok && obj != nil {
			t := projection.StringField(obj, "type")
			if t == "" || t == expectedType || t == "text" {
				b.WriteString(projection.StringField(obj, "text"))
			}
		}
	}
	return b.String()
}

func resolveItemOutputIndex(
	ev map[string]any,
	item map[string]any,
	itemIDToIdx map[string]uint64,
	nextOutIdx *uint64,
	reconcileReasonings map[uint64]*reasoningAccum,
	reconcileCalls map[uint64]*callAccum,
) uint64 {
	evItemID := projection.StringField(ev, "item_id")
	objItemID := projection.StringField(item, "id")
	fallbackCallID := ""
	if projection.StringField(item, "type") == "function_call" {
		fallbackCallID = projection.StringField(item, "call_id")
	}
	effectiveID := cmp.Or(evItemID, objItemID, fallbackCallID)

	if idx, ok := util.ParseSafeNonNegInt(ev["output_index"]); ok {
		outIdx := claimIdx(idx, nextOutIdx)
		if evItemID != "" {
			itemIDToIdx[evItemID] = outIdx
		}
		if objItemID != "" {
			itemIDToIdx[objItemID] = outIdx
		}
		return outIdx
	}
	if effectiveID != "" {
		if outIdx, ok := itemIDToIdx[effectiveID]; ok {
			return outIdx
		}
		if reconcileReasonings != nil || reconcileCalls != nil {
			switch projection.StringField(item, "type") {
			case "reasoning":
				if r, ok := reconcileReasonings[0]; ok && r.reasoningID == "" && !reasoningSlotCollides(
					r,
					cmp.Or(objItemID, evItemID),
					projection.StringField(item, "encrypted_content"),
					extractReasoningText(item["summary"], "summary_text"),
					extractReasoningText(item["content"], "reasoning_text"),
				) {
					itemIDToIdx[effectiveID] = 0
					return claimIdx(0, nextOutIdx)
				}
			case "function_call":
				if len(reconcileCalls) == 1 {
					if c, ok := reconcileCalls[0]; ok && c.itemID == "" && c.callID == "" && c.name == "" {
						itemIDToIdx[effectiveID] = 0
						return claimIdx(0, nextOutIdx)
					}
				}
			}
		}
		outIdx := allocIdx(nextOutIdx)
		itemIDToIdx[effectiveID] = outIdx
		return outIdx
	}
	return claimIdx(0, nextOutIdx)
}

func ensureReasoningBlock(acc *reasoningAccum, blocks *[]map[string]any) int {
	if acc.hasBlockIdx {
		return acc.blockIdx
	}
	idx := len(*blocks)
	*blocks = append(*blocks, map[string]any{"type": "reasoning", "text": ""})
	acc.blockIdx = idx
	acc.hasBlockIdx = true
	return idx
}

func finalizeReasoningBlock(acc *reasoningAccum, blocks *[]map[string]any) {
	hasContent := acc.contentText != "" || acc.sawContentDelta
	hasSummary := acc.summaryText != ""
	hasEnc := acc.encryptedContent != ""
	if !hasContent && !hasSummary && !hasEnc {
		return
	}
	bidx := ensureReasoningBlock(acc, blocks)
	b := map[string]any{"type": "reasoning"}
	if hasContent {
		b["text"] = acc.contentText
		b["reasoningFormat"] = "content"
		if hasSummary {
			b["reasoningSummary"] = acc.summaryText
		}
	} else {
		b["text"] = acc.summaryText
	}
	if hasEnc {
		b["encryptedContent"] = acc.encryptedContent
	}
	if acc.reasoningID != "" {
		b["reasoningId"] = acc.reasoningID
	}
	(*blocks)[bidx] = b
}

func optionalStrWithReason(v any, reason string) (string, *wire.DecoderError) {
	if v == nil {
		return "", nil
	}
	s, ok := v.(string)
	if !ok {
		return "", wire.NewDecoderInvalid(errors.InvalidStreamError(reason))
	}
	return s, nil
}

type contentPartKey struct {
	outIdx     uint64
	contentIdx uint64
}

// ResponsesStreamDecoder is the pure synchronous SSE state machine for OpenAI Responses.
type ResponsesStreamDecoder struct {
	semanticLimit         uint64
	disallowTools         bool
	semantic              uint64
	text                  strings.Builder
	blocks                []map[string]any
	calls                 map[uint64]*callAccum
	itemIDToIdx           map[string]uint64
	nextOutIdx            uint64
	reasonings            map[uint64]*reasoningAccum
	capturedContentParts  map[contentPartKey]struct{}
	messageTextCaptured   map[uint64]struct{}
	sawUnindexedTextDelta bool
	usageTally            wire.UsageTally
	completed             bool
	pendingToolCalls      []wire.ModelToolCall
	pendingDone           *wire.ModelEvent
}

// NewResponsesStreamDecoder creates a pure synchronous ResponsesStreamDecoder.
func NewResponsesStreamDecoder(semanticLimit uint64, disallowTools bool) *ResponsesStreamDecoder {
	return &ResponsesStreamDecoder{
		semanticLimit:        semanticLimit,
		disallowTools:        disallowTools,
		calls:                make(map[uint64]*callAccum),
		itemIDToIdx:          make(map[string]uint64),
		reasonings:           make(map[uint64]*reasoningAccum),
		capturedContentParts: make(map[contentPartKey]struct{}),
		messageTextCaptured:  make(map[uint64]struct{}),
	}
}

func (d *ResponsesStreamDecoder) getOrCreateReasoning(outIdx uint64) *reasoningAccum {
	acc, ok := d.reasonings[outIdx]
	if !ok {
		acc = newReasoningAccum()
		d.reasonings[outIdx] = acc
	}
	return acc
}

func (d *ResponsesStreamDecoder) ensureCallSlot(outIdx uint64) (*callAccum, *wire.DecoderError) {
	c, ok := d.calls[outIdx]
	if !ok {
		if len(d.calls) >= wire.MaxToolCalls {
			return nil, wire.NewDecoderInvalid(errors.InvalidStreamError("tool-call-limit"))
		}
		c = &callAccum{}
		d.calls[outIdx] = c
	}
	return c, nil
}

func (d *ResponsesStreamDecoder) emitText(part string, out *[]wire.ModelEvent) *wire.DecoderError {
	nextSem, err := wire.AddSemantic(d.semantic, part, d.semanticLimit)
	if err != nil {
		return wire.NewDecoderInvalid(err)
	}
	d.semantic = nextSem
	d.text.WriteString(part)
	if n := len(d.blocks); n > 0 && projection.StringField(d.blocks[n-1], "type") == "text" {
		d.blocks[n-1]["text"] = projection.StringField(d.blocks[n-1], "text") + part
	} else {
		d.blocks = append(d.blocks, map[string]any{"type": "text", "text": part})
	}
	bidx := len(d.blocks) - 1
	*out = append(*out, wire.ModelEvent{
		Kind:       wire.EventTextDelta,
		Text:       part,
		BlockIndex: bidx,
	})
	return nil
}

func (d *ResponsesStreamDecoder) resolveTextEventIndices(ev map[string]any) (uint64, uint64, bool) {
	_, hasOutIdx := util.ParseSafeNonNegInt(ev["output_index"])
	hasExplicitOut := hasOutIdx || projection.StringField(ev, "item_id") != ""
	outIdx := resolveOutputIndex(ev, d.itemIDToIdx, &d.nextOutIdx)
	contentIdx, _ := util.ParseSafeNonNegInt(ev["content_index"])
	return outIdx, contentIdx, hasExplicitOut
}

func (d *ResponsesStreamDecoder) markTextCaptured(outIdx, contentIdx uint64, hasExplicitOut bool) {
	d.capturedContentParts[contentPartKey{outIdx: outIdx, contentIdx: contentIdx}] = struct{}{}
	d.messageTextCaptured[outIdx] = struct{}{}
	if !hasExplicitOut {
		d.sawUnindexedTextDelta = true
	}
}

func (d *ResponsesStreamDecoder) updateCallSlot(
	outIdx uint64,
	itemID, callID, name, fallbackArgs string,
	markFinalized bool,
) *wire.DecoderError {
	entryC, derr := d.ensureCallSlot(outIdx)
	if derr != nil {
		return derr
	}
	if err := wire.MergeToolIdentity(&entryC.itemID, itemID); err != nil {
		return wire.NewDecoderInvalid(err)
	}
	if err := wire.MergeToolIdentity(&entryC.callID, callID); err != nil {
		return wire.NewDecoderInvalid(err)
	}
	if err := wire.MergeToolIdentity(&entryC.name, name); err != nil {
		return wire.NewDecoderInvalid(err)
	}
	if markFinalized {
		entryC.finalized = true
	}
	if !entryC.sawDelta && entryC.arguments == "" && fallbackArgs != "" {
		nextSem, err := wire.AddSemantic(d.semantic, fallbackArgs, d.semanticLimit)
		if err != nil {
			return wire.NewDecoderInvalid(err)
		}
		d.semantic = nextSem
		entryC.arguments = fallbackArgs
	}
	return nil
}

func (d *ResponsesStreamDecoder) failFromResponse(resp, raw map[string]any) *wire.DecoderError {
	if _, _, ok := wire.ExtractErrorObject(resp, false); ok {
		return wire.NewDecoderStreamError(resp)
	}
	if _, _, ok := wire.ExtractErrorObject(raw, false); ok {
		return wire.NewDecoderStreamError(raw)
	}
	return wire.NewDecoderInvalid(errors.NewModel("model-error", false, "", map[string]any{
		"upstream": map[string]any{"type": "response_failed"},
	}))
}

// Push processes one completed SSE event frame and appends incremental delta/usage events to out.
func (d *ResponsesStreamDecoder) Push(ev wire.SSEEvent, out *[]wire.ModelEvent) *wire.DecoderError {
	trimmed := strings.TrimSpace(ev.Data)
	if trimmed == "" || trimmed == "[DONE]" {
		return nil
	}
	if d.completed {
		return wire.NewDecoderInvalid(errors.InvalidStreamError("unexpected-post-terminal-output"))
	}

	rawMap, err := wire.ParseJSONObjectFrame(ev.Data)
	if err != nil {
		return wire.NewDecoderInvalid(err)
	}
	evType := strings.TrimSpace(projection.StringField(rawMap, "type"))
	if evType == "" && ev.HasEvent {
		evType = strings.TrimSpace(ev.Event)
	}

	if evType == "response.failed" {
		resp := rawMap
		if r, ok := projection.MapField(rawMap, "response"); ok {
			resp = r
		}
		if norm, hasUsage, uErr := wire.NormalizeResponsesUsage(resp["usage"]); uErr != nil {
			return wire.NewDecoderInvalid(uErr)
		} else if hasUsage {
			if usageEv := d.usageTally.Fold(norm, false); usageEv != nil {
				*out = append(*out, *usageEv)
			}
		}
		return d.failFromResponse(resp, rawMap)
	}

	if evType == "error" || wire.DetectSSEErrorFrame(rawMap) {
		return wire.NewDecoderStreamError(rawMap)
	}

	switch evType {
	case "response.output_item.added":
		if item, ok := projection.MapField(rawMap, "item"); ok {
			outIdx := resolveItemOutputIndex(rawMap, item, d.itemIDToIdx, &d.nextOutIdx, nil, nil)
			if iid := projection.StringField(item, "id"); iid != "" {
				d.itemIDToIdx[iid] = outIdx
			}
			switch projection.StringField(item, "type") {
			case "function_call":
				itemID, derr := optionalStrWithReason(item["id"], "invalid-tool-call")
				if derr != nil {
					return derr
				}
				callID, derr := optionalStrWithReason(item["call_id"], "invalid-tool-call")
				if derr != nil {
					return derr
				}
				name, derr := optionalStrWithReason(item["name"], "invalid-tool-call")
				if derr != nil {
					return derr
				}
				initArgs, derr := optionalStrWithReason(item["arguments"], "invalid-tool-call")
				if derr != nil {
					return derr
				}
				if derr := d.updateCallSlot(outIdx, itemID, callID, name, initArgs, false); derr != nil {
					return derr
				}
			case "reasoning":
				acc := d.getOrCreateReasoning(outIdx)
				if rid := projection.StringField(item, "id"); rid != "" {
					acc.reasoningID = rid
				}
				if enc := projection.StringField(item, "encrypted_content"); enc != "" {
					acc.encryptedContent = enc
					ensureReasoningBlock(acc, &d.blocks)
				}
			}
		}

	case "response.content_part.added":
		if part, ok := projection.MapField(rawMap, "part"); ok && projection.StringField(part, "type") == "output_text" {
			textPart, derr := optionalStrWithReason(part["text"], "invalid-delta")
			if derr != nil {
				return derr
			}
			if textPart != "" {
				outIdx, contentIdx, hasExplicitOut := d.resolveTextEventIndices(rawMap)
				if _, seen := d.capturedContentParts[contentPartKey{outIdx, contentIdx}]; !seen {
					if derr := d.emitText(textPart, out); derr != nil {
						return derr
					}
					d.markTextCaptured(outIdx, contentIdx, hasExplicitOut)
				}
			}
		}

	case "response.output_text.delta":
		delta, derr := optionalStrWithReason(rawMap["delta"], "invalid-delta")
		if derr != nil {
			return derr
		}
		if delta != "" {
			outIdx, contentIdx, hasExplicitOut := d.resolveTextEventIndices(rawMap)
			if derr := d.emitText(delta, out); derr != nil {
				return derr
			}
			d.markTextCaptured(outIdx, contentIdx, hasExplicitOut)
		}

	case "response.output_text.done":
		doneText, derr := optionalStrWithReason(rawMap["text"], "invalid-delta")
		if derr != nil {
			return derr
		}
		if doneText != "" {
			outIdx, contentIdx, hasExplicitOut := d.resolveTextEventIndices(rawMap)
			if _, seen := d.capturedContentParts[contentPartKey{outIdx, contentIdx}]; !seen {
				if derr := d.emitText(doneText, out); derr != nil {
					return derr
				}
				d.markTextCaptured(outIdx, contentIdx, hasExplicitOut)
			}
		}

	case "response.content_part.done":
		if part, ok := projection.MapField(rawMap, "part"); ok && projection.StringField(part, "type") == "output_text" {
			doneText, derr := optionalStrWithReason(part["text"], "invalid-delta")
			if derr != nil {
				return derr
			}
			if doneText != "" {
				outIdx, contentIdx, hasExplicitOut := d.resolveTextEventIndices(rawMap)
				if _, seen := d.capturedContentParts[contentPartKey{outIdx, contentIdx}]; !seen {
					if derr := d.emitText(doneText, out); derr != nil {
						return derr
					}
					d.markTextCaptured(outIdx, contentIdx, hasExplicitOut)
				}
			}
		}

	case "response.reasoning_summary_part.added":
		outIdx := resolveOutputIndex(rawMap, d.itemIDToIdx, &d.nextOutIdx)
		if acc, ok := d.reasonings[outIdx]; ok && acc.summaryText != "" {
			acc.pendingSummarySeparator = true
		}

	case "response.reasoning_summary_text.delta":
		delta, derr := optionalStrWithReason(rawMap["delta"], "invalid-delta")
		if derr != nil {
			return derr
		}
		if delta != "" {
			outIdx := resolveOutputIndex(rawMap, d.itemIDToIdx, &d.nextOutIdx)
			summaryIdx, _ := util.ParseSafeNonNegInt(rawMap["summary_index"])
			acc := d.getOrCreateReasoning(outIdx)
			if acc.reasoningID == "" {
				if iid := projection.StringField(rawMap, "item_id"); iid != "" {
					acc.reasoningID = iid
				}
			}
			chunk := delta
			if acc.pendingSummarySeparator {
				acc.pendingSummarySeparator = false
				chunk = "\n\n" + delta
			}
			nextSem, err := wire.AddSemantic(d.semantic, chunk, d.semanticLimit)
			if err != nil {
				return wire.NewDecoderInvalid(err)
			}
			d.semantic = nextSem
			acc.summaryText += chunk
			acc.capturedSummaryParts[summaryIdx] = struct{}{}
			bidx := ensureReasoningBlock(acc, &d.blocks)
			*out = append(*out, wire.ModelEvent{
				Kind:       wire.EventReasoningDelta,
				Text:       chunk,
				BlockIndex: bidx,
			})
		}

	case "response.reasoning_text.delta":
		delta, derr := optionalStrWithReason(rawMap["delta"], "invalid-delta")
		if derr != nil {
			return derr
		}
		if delta != "" {
			nextSem, err := wire.AddSemantic(d.semantic, delta, d.semanticLimit)
			if err != nil {
				return wire.NewDecoderInvalid(err)
			}
			d.semantic = nextSem
			outIdx := resolveOutputIndex(rawMap, d.itemIDToIdx, &d.nextOutIdx)
			acc := d.getOrCreateReasoning(outIdx)
			if acc.reasoningID == "" {
				if iid := projection.StringField(rawMap, "item_id"); iid != "" {
					acc.reasoningID = iid
				}
			}
			acc.contentText += delta
			acc.sawContentDelta = true
			bidx := ensureReasoningBlock(acc, &d.blocks)
			*out = append(*out, wire.ModelEvent{
				Kind:       wire.EventReasoningDelta,
				Text:       delta,
				BlockIndex: bidx,
			})
		}

	case "response.reasoning_summary_text.done":
		doneText, derr := optionalStrWithReason(rawMap["text"], "invalid-delta")
		if derr != nil {
			return derr
		}
		if doneText != "" {
			outIdx := resolveOutputIndex(rawMap, d.itemIDToIdx, &d.nextOutIdx)
			summaryIdx, _ := util.ParseSafeNonNegInt(rawMap["summary_index"])
			acc := d.getOrCreateReasoning(outIdx)
			if acc.reasoningID == "" {
				if iid := projection.StringField(rawMap, "item_id"); iid != "" {
					acc.reasoningID = iid
				}
			}
			if _, seen := acc.capturedSummaryParts[summaryIdx]; !seen {
				chunk := doneText
				if acc.pendingSummarySeparator {
					acc.pendingSummarySeparator = false
					chunk = "\n\n" + doneText
				}
				nextSem, err := wire.AddSemantic(d.semantic, chunk, d.semanticLimit)
				if err != nil {
					return wire.NewDecoderInvalid(err)
				}
				d.semantic = nextSem
				acc.summaryText += chunk
				acc.capturedSummaryParts[summaryIdx] = struct{}{}
				bidx := ensureReasoningBlock(acc, &d.blocks)
				*out = append(*out, wire.ModelEvent{
					Kind:       wire.EventReasoningDelta,
					Text:       chunk,
					BlockIndex: bidx,
				})
			}
		}

	case "response.reasoning_text.done":
		if doneText := projection.StringField(rawMap, "text"); doneText != "" {
			outIdx := resolveOutputIndex(rawMap, d.itemIDToIdx, &d.nextOutIdx)
			acc := d.getOrCreateReasoning(outIdx)
			if acc.reasoningID == "" {
				if iid := projection.StringField(rawMap, "item_id"); iid != "" {
					acc.reasoningID = iid
				}
			}
			if !acc.sawContentDelta {
				nextSem, err := wire.AddSemantic(d.semantic, doneText, d.semanticLimit)
				if err != nil {
					return wire.NewDecoderInvalid(err)
				}
				d.semantic = nextSem
				acc.contentText += doneText
				acc.sawContentDone = true
				bidx := ensureReasoningBlock(acc, &d.blocks)
				*out = append(*out, wire.ModelEvent{
					Kind:       wire.EventReasoningDelta,
					Text:       doneText,
					BlockIndex: bidx,
				})
			}
		}

	case "response.function_call_arguments.delta":
		delta, derr := optionalStrWithReason(rawMap["delta"], "invalid-tool-call")
		if derr != nil {
			return derr
		}
		evItemID, derr := optionalStrWithReason(rawMap["item_id"], "invalid-tool-call")
		if derr != nil {
			return derr
		}
		// ONLY non-empty delta switches into incremental buffer (empty "" preserves initial arguments).
		if delta != "" {
			nextSem, err := wire.AddSemantic(d.semantic, delta, d.semanticLimit)
			if err != nil {
				return wire.NewDecoderInvalid(err)
			}
			d.semantic = nextSem
			outIdx := resolveOutputIndex(rawMap, d.itemIDToIdx, &d.nextOutIdx)
			entryC, derr := d.ensureCallSlot(outIdx)
			if derr != nil {
				return derr
			}
			if err := wire.MergeToolIdentity(&entryC.itemID, evItemID); err != nil {
				return wire.NewDecoderInvalid(err)
			}
			if !entryC.sawDelta {
				entryC.sawDelta = true
				entryC.arguments = ""
			}
			entryC.arguments += delta
		} else if evItemID != "" {
			if oidx, ok := util.ParseSafeNonNegInt(rawMap["output_index"]); ok {
				if entryC, exists := d.calls[oidx]; exists {
					if err := wire.MergeToolIdentity(&entryC.itemID, evItemID); err != nil {
						return wire.NewDecoderInvalid(err)
					}
				}
			}
		}

	case "response.function_call_arguments.done":
		doneArgs, derr := optionalStrWithReason(rawMap["arguments"], "invalid-tool-call")
		if derr != nil {
			return derr
		}
		doneName, derr := optionalStrWithReason(rawMap["name"], "invalid-tool-call")
		if derr != nil {
			return derr
		}
		evItemID, derr := optionalStrWithReason(rawMap["item_id"], "invalid-tool-call")
		if derr != nil {
			return derr
		}
		outIdx := resolveOutputIndex(rawMap, d.itemIDToIdx, &d.nextOutIdx)
		if derr := d.updateCallSlot(outIdx, evItemID, "", doneName, doneArgs, false); derr != nil {
			return derr
		}

	case "response.output_item.done":
		if item, ok := projection.MapField(rawMap, "item"); ok {
			outIdx := resolveItemOutputIndex(rawMap, item, d.itemIDToIdx, &d.nextOutIdx, d.reasonings, d.calls)
			if iid := projection.StringField(item, "id"); iid != "" {
				d.itemIDToIdx[iid] = outIdx
			}
			switch projection.StringField(item, "type") {
			case "function_call":
				itemID, derr := optionalStrWithReason(item["id"], "invalid-tool-call")
				if derr != nil {
					return derr
				}
				callID, derr := optionalStrWithReason(item["call_id"], "invalid-tool-call")
				if derr != nil {
					return derr
				}
				name, derr := optionalStrWithReason(item["name"], "invalid-tool-call")
				if derr != nil {
					return derr
				}
				args, derr := optionalStrWithReason(item["arguments"], "invalid-tool-call")
				if derr != nil {
					return derr
				}
				if derr := d.updateCallSlot(outIdx, itemID, callID, name, args, true); derr != nil {
					return derr
				}
			case "reasoning":
				acc := d.getOrCreateReasoning(outIdx)
				if rid := projection.StringField(item, "id"); rid != "" {
					acc.reasoningID = rid
				}
				if enc := projection.StringField(item, "encrypted_content"); enc != "" {
					acc.encryptedContent = enc
				}
				if len(acc.capturedSummaryParts) == 0 {
					if sTxt := extractReasoningText(item["summary"], "summary_text"); sTxt != "" {
						nextSem, err := wire.AddSemantic(d.semantic, sTxt, d.semanticLimit)
						if err != nil {
							return wire.NewDecoderInvalid(err)
						}
						d.semantic = nextSem
						acc.summaryText = sTxt
						acc.capturedSummaryParts[0] = struct{}{}
						bidx := ensureReasoningBlock(acc, &d.blocks)
						*out = append(*out, wire.ModelEvent{
							Kind:       wire.EventReasoningDelta,
							Text:       sTxt,
							BlockIndex: bidx,
						})
					}
				}
				if !acc.sawContentDelta && !acc.sawContentDone {
					if cTxt := extractReasoningText(item["content"], "reasoning_text"); cTxt != "" {
						nextSem, err := wire.AddSemantic(d.semantic, cTxt, d.semanticLimit)
						if err != nil {
							return wire.NewDecoderInvalid(err)
						}
						d.semantic = nextSem
						acc.contentText = cTxt
						acc.sawContentDone = true
						bidx := ensureReasoningBlock(acc, &d.blocks)
						*out = append(*out, wire.ModelEvent{
							Kind:       wire.EventReasoningDelta,
							Text:       cTxt,
							BlockIndex: bidx,
						})
					}
				}
				finalizeReasoningBlock(acc, &d.blocks)
			case "message":
				if _, captured := d.messageTextCaptured[outIdx]; !captured && !d.sawUnindexedTextDelta {
					if carr, ok := item["content"].([]any); ok {
						emitted := false
						for partIdx, rawC := range carr {
							c, ok := rawC.(map[string]any)
							if !ok {
								continue
							}
							if projection.StringField(c, "type") == "output_text" {
								if t := projection.StringField(c, "text"); t != "" {
									if derr := d.emitText(t, out); derr != nil {
										return derr
									}
									d.capturedContentParts[contentPartKey{outIdx, uint64(partIdx)}] = struct{}{}
									emitted = true
								}
							}
						}
						if emitted {
							d.messageTextCaptured[outIdx] = struct{}{}
						}
					}
				}
			}
		}

	case "response.completed", "response.incomplete":
		resp := rawMap
		if r, ok := projection.MapField(rawMap, "response"); ok {
			resp = r
		}
		status := cmp.Or(projection.StringField(resp, "status"), "completed")

		// 1. Extract optional usage FIRST (preserving usage even when status == "failed").
		if norm, hasUsage, uErr := wire.NormalizeResponsesUsage(resp["usage"]); uErr != nil {
			return wire.NewDecoderInvalid(uErr)
		} else if hasUsage {
			if usageEv := d.usageTally.Fold(norm, status != "failed"); usageEv != nil {
				*out = append(*out, *usageEv)
			}
		}

		// 2. Check `status == "failed"` BEFORE `response.output` fallback extraction.
		if status == "failed" {
			return d.failFromResponse(resp, rawMap)
		}

		// 3. Reconcile `response.output` fallback items.
		if outArr, ok := resp["output"].([]any); ok {
			streamedMsgSlots := maps.Clone(d.messageTextCaptured)
			hadStreamedMsgText := len(streamedMsgSlots) > 0
			matchedToolSlots := make(map[uint64]struct{})

			for i, rawItem := range outArr {
				item, ok := rawItem.(map[string]any)
				if !ok || item == nil {
					continue
				}
				switch projection.StringField(item, "type") {
				case "reasoning":
					itemID := projection.StringField(item, "id")
					itemEnc := projection.StringField(item, "encrypted_content")
					sTxt := extractReasoningText(item["summary"], "summary_text")
					cTxt := extractReasoningText(item["content"], "reasoning_text")

					var outIdx uint64
					if idx, ok := d.itemIDToIdx[itemID]; itemID != "" && ok {
						outIdx = idx
					} else {
						cand := uint64(i)
						_, inCalls := d.calls[cand]
						_, inMsgs := d.messageTextCaptured[cand]
						existingR, inR := d.reasonings[cand]
						collides := inCalls || inMsgs || (inR && reasoningSlotCollides(existingR, itemID, itemEnc, sTxt, cTxt))
						if collides {
							outIdx = allocIdx(&d.nextOutIdx)
						} else {
							outIdx = claimIdx(cand, &d.nextOutIdx)
						}
					}
					if itemID != "" {
						d.itemIDToIdx[itemID] = outIdx
					}
					acc := d.getOrCreateReasoning(outIdx)
					if acc.reasoningID == "" && itemID != "" {
						acc.reasoningID = itemID
					}
					if acc.encryptedContent == "" && itemEnc != "" {
						acc.encryptedContent = itemEnc
						ensureReasoningBlock(acc, &d.blocks)
					}
					if len(acc.capturedSummaryParts) == 0 && sTxt != "" {
						nextSem, err := wire.AddSemantic(d.semantic, sTxt, d.semanticLimit)
						if err != nil {
							return wire.NewDecoderInvalid(err)
						}
						d.semantic = nextSem
						acc.summaryText = sTxt
						acc.capturedSummaryParts[0] = struct{}{}
						bidx := ensureReasoningBlock(acc, &d.blocks)
						*out = append(*out, wire.ModelEvent{
							Kind:       wire.EventReasoningDelta,
							Text:       sTxt,
							BlockIndex: bidx,
						})
					}
					if !acc.sawContentDelta && !acc.sawContentDone && cTxt != "" {
						nextSem, err := wire.AddSemantic(d.semantic, cTxt, d.semanticLimit)
						if err != nil {
							return wire.NewDecoderInvalid(err)
						}
						d.semantic = nextSem
						acc.contentText = cTxt
						acc.sawContentDone = true
						bidx := ensureReasoningBlock(acc, &d.blocks)
						*out = append(*out, wire.ModelEvent{
							Kind:       wire.EventReasoningDelta,
							Text:       cTxt,
							BlockIndex: bidx,
						})
					}

				case "message":
					itemID := projection.StringField(item, "id")
					byID, hasByID := d.itemIDToIdx[itemID]
					if itemID == "" {
						hasByID = false
					}
					cand := uint64(i)
					_, inR := d.reasonings[cand]
					_, inC := d.calls[cand]
					collidesOther := inR || inC

					var shouldExtract bool
					switch {
					case d.sawUnindexedTextDelta:
						shouldExtract = false
					case hasByID:
						_, already := streamedMsgSlots[byID]
						shouldExtract = !already
					case collidesOther:
						shouldExtract = !hadStreamedMsgText
					default:
						_, already := streamedMsgSlots[cand]
						shouldExtract = !already
					}
					if shouldExtract {
						if carr, ok := item["content"].([]any); ok {
							var msgSlot uint64
							if hasByID {
								msgSlot = byID
							} else {
								_, alreadyCap := d.messageTextCaptured[cand]
								if collidesOther || alreadyCap {
									msgSlot = allocIdx(&d.nextOutIdx)
								} else {
									msgSlot = claimIdx(cand, &d.nextOutIdx)
								}
							}
							emitted := false
							for partIdx, rawC := range carr {
								c, ok := rawC.(map[string]any)
								if !ok {
									continue
								}
								if projection.StringField(c, "type") == "output_text" {
									if t := projection.StringField(c, "text"); t != "" {
										if derr := d.emitText(t, out); derr != nil {
											return derr
										}
										d.capturedContentParts[contentPartKey{msgSlot, uint64(partIdx)}] = struct{}{}
										emitted = true
									}
								}
							}
							if emitted {
								d.messageTextCaptured[msgSlot] = struct{}{}
							}
						}
					}

				case "function_call":
					itemID, derr := optionalStrWithReason(item["id"], "invalid-tool-call")
					if derr != nil {
						return derr
					}
					callID, derr := optionalStrWithReason(item["call_id"], "invalid-tool-call")
					if derr != nil {
						return derr
					}
					name, derr := optionalStrWithReason(item["name"], "invalid-tool-call")
					if derr != nil {
						return derr
					}
					args, derr := optionalStrWithReason(item["arguments"], "invalid-tool-call")
					if derr != nil {
						return derr
					}

					var outIdx uint64
					matched := false
					if itemID != "" {
						if idx, ok := d.itemIDToIdx[itemID]; ok {
							if _, used := matchedToolSlots[idx]; !used {
								if _, isCall := d.calls[idx]; isCall {
									outIdx = idx
									matched = true
								}
							}
						}
					}
					if !matched && (callID != "" || itemID != "") {
						for _, idx := range slices.Sorted(maps.Keys(d.calls)) {
							if _, used := matchedToolSlots[idx]; used {
								continue
							}
							c := d.calls[idx]
							if (callID != "" && c.callID == callID) || (itemID != "" && c.itemID == itemID) {
								outIdx = idx
								matched = true
								break
							}
						}
					}
					if !matched {
						cand := uint64(i)
						if _, used := matchedToolSlots[cand]; !used {
							if c, ok := d.calls[cand]; ok &&
								(callID == "" || c.callID == "" || c.callID == callID) &&
								(itemID == "" || c.itemID == "" || c.itemID == itemID) {
								outIdx = cand
								matched = true
							}
						}
					}
					if !matched {
						if _, used0 := matchedToolSlots[0]; !used0 && len(d.calls) == 1 {
							if c0, ok := d.calls[0]; ok && c0.itemID == "" && c0.callID == "" && c0.name == "" {
								outIdx = 0
								matched = true
							}
						}
					}
					if !matched {
						cand := uint64(i)
						_, inC := d.calls[cand]
						_, inR := d.reasonings[cand]
						_, inM := d.messageTextCaptured[cand]
						if inC || inR || inM {
							outIdx = allocIdx(&d.nextOutIdx)
						} else {
							outIdx = claimIdx(cand, &d.nextOutIdx)
						}
					}
					matchedToolSlots[outIdx] = struct{}{}
					if itemID != "" {
						if _, exists := d.itemIDToIdx[itemID]; !exists {
							d.itemIDToIdx[itemID] = outIdx
						}
					}
					if derr := d.updateCallSlot(outIdx, itemID, callID, name, args, true); derr != nil {
						return derr
					}
				}
			}
		}

		for _, idx := range slices.Sorted(maps.Keys(d.reasonings)) {
			finalizeReasoningBlock(d.reasonings[idx], &d.blocks)
		}

		var stop string
		if evType == "response.incomplete" || status == "incomplete" {
			incDetails, _ := projection.MapField(resp, "incomplete_details")
			var reasonVal any
			if incDetails != nil {
				reasonVal = incDetails["reason"]
			}
			switch r := reasonVal.(type) {
			case nil:
				stop = "length"
			case string:
				if r == "" || r == "max_output_tokens" {
					stop = "length"
				} else {
					return wire.NewDecoderInvalid(errors.NewModel("unsupported-finish-reason", false, "", nil))
				}
			default:
				return wire.NewDecoderInvalid(errors.NewModel("unsupported-finish-reason", false, "", nil))
			}
		} else if len(d.calls) > 0 {
			stop = "tools"
		} else {
			stop = "stop"
		}

		// Reject disallowed tool calls BEFORE `stop == "length"` clears truncated calls.
		if d.disallowTools && len(d.calls) > 0 {
			return wire.NewDecoderInvalid(errors.InvalidStreamError("disallowed-tool-call"))
		}

		var toolCalls []wire.ModelToolCall
		if stop != "length" {
			seenCallIDs := make(map[string]struct{}, len(d.calls))
			for _, idx := range slices.Sorted(maps.Keys(d.calls)) {
				c := d.calls[idx]
				finalID := cmp.Or(c.callID, c.itemID)
				if finalID == "" || c.name == "" {
					return wire.NewDecoderInvalid(errors.InvalidStreamError("incomplete-tool-call"))
				}
				if _, dup := seenCallIDs[finalID]; dup {
					return wire.NewDecoderInvalid(errors.InvalidStreamError("duplicate-tool-id"))
				}
				seenCallIDs[finalID] = struct{}{}
				args := c.arguments
				if strings.TrimSpace(args) == "" {
					args = "{}"
				}
				toolCalls = append(toolCalls, wire.ModelToolCall{
					ID:        finalID,
					Name:      c.name,
					Arguments: args,
				})
			}
			if stop == "tools" && len(toolCalls) == 0 {
				return wire.NewDecoderInvalid(errors.InvalidStreamError("empty-tool-stop"))
			}
		}

		blocks := d.blocks
		if blocks == nil {
			blocks = []map[string]any{}
		}
		doneEv := wire.ModelEvent{
			Kind:       wire.EventDone,
			Text:       d.text.String(),
			BlockIndex: -1,
			StopReason: stop,
			Blocks:     blocks,
			ToolCalls:  toolCalls,
		}
		if !d.usageTally.IsEmpty() {
			u := d.usageTally.Usage()
			doneEv.Usage = &u
			doneEv.FinalFields = d.usageTally.FinalFields()
		}
		d.pendingToolCalls = toolCalls
		d.pendingDone = &doneEv
		d.completed = true
	}

	return nil
}

// Finish emits the deferred tool_call and done events at clean EOF, or fails IncompleteStream.
func (d *ResponsesStreamDecoder) Finish(out *[]wire.ModelEvent) *wire.DecoderError {
	if d.pendingDone == nil {
		return wire.NewDecoderIncomplete()
	}
	for i := range d.pendingToolCalls {
		tc := d.pendingToolCalls[i]
		*out = append(*out, wire.ModelEvent{
			Kind:       wire.EventToolCall,
			BlockIndex: -1,
			ToolCall:   &tc,
		})
	}
	*out = append(*out, *d.pendingDone)
	d.pendingToolCalls = nil
	d.pendingDone = nil
	return nil
}

// ==================== 3. Thin HTTP Streaming Wrapper ====================

// Stream opens and streams a stateless OpenAI Responses SSE request over client.
func Stream(ctx context.Context, client *http.Client, req wire.ModelRequest) (wire.ModelStream, error) {
	body, err := BuildWireBody(req)
	if err != nil {
		return nil, err
	}
	opened, err := wire.OpenSSEResponse(ctx, client, req, "responses", nil, body)
	if err != nil {
		return nil, err
	}
	semanticLimit, streamLimit := wire.StreamLimits(req.Entry, req.MaxOutputTokens)
	decoder := NewResponsesStreamDecoder(semanticLimit, req.ToolChoice == "none")
	return wire.RunSSEStream(opened, streamLimit, req.StreamIdleTimeoutMS, decoder), nil
}
