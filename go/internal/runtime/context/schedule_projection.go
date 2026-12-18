package rtcontext

import (
	"cmp"
	"slices"
	"strings"

	"github.com/LordCasser/solaris-agent/go/v2/internal/llm/projection"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/tools"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

// MaxLateSettledRowBytes is the physical Journal row ceiling (768 KiB) enforced when
// materializing late-settled async tool scheduling results into a `tool_scheduling_results` event.
const MaxLateSettledRowBytes = 786_432

// LateSettledCandidate describes one settled async-scheduled tool call awaiting delivery
// into a `tool_scheduling_results` runtime event.
type LateSettledCandidate struct {
	CallRef       string
	CallID        string
	Name          string
	Status        string
	Content       string
	IsError       bool
	ReceiptParts  []records.StoredMessagePart
	TerminalOrder uint64
	// CallRecord optionally holds the full persisted `call:<callRef>` JSON map for accurate
	// physical `call_updates` row-byte accounting during BoundaryCommit materialization.
	CallRecord map[string]any
}

func readScheduleContent(rec map[string]any) string {
	if sched, ok := projection.MapField(rec, "schedule"); ok {
		if s, ok := sched["content"].(string); ok {
			return s
		}
	}
	if projection.StringField(rec, "status") != "running" {
		return projection.StringField(rec, "receiptContent")
	}
	return ""
}

func extractReceiptPartsFromMap(raw any) []records.StoredMessagePart {
	items := projection.MapSlice(raw)
	if len(items) == 0 {
		return nil
	}
	out := make([]records.StoredMessagePart, 0, len(items))
	for _, p := range items {
		out = append(out, storedPartFromMap(p))
	}
	return out
}

// CollectUndeliveredLateSettled scans workingSet for settled, undelivered async-scheduled calls
// belonging to (conversationID, turnID), ordered deterministically by (TerminalOrder ASC, CallRef ASC).
func CollectUndeliveredLateSettled(
	workingSet map[string]any,
	conversationID string,
	turnID string,
) []LateSettledCandidate {
	var found []LateSettledCandidate
	for key, val := range workingSet {
		if !strings.HasPrefix(key, records.CallPrefix) {
			continue
		}
		rec, ok := val.(map[string]any)
		if !ok || rec == nil {
			continue
		}
		if projection.StringField(rec, "conversationId") != conversationID ||
			projection.StringField(rec, "turnId") != turnID {
			continue
		}
		sched, ok := projection.MapField(rec, "schedule")
		if !ok {
			continue
		}
		ack := projection.StringField(sched, "ack")
		if ack != "running" && ack != "queued" {
			continue
		}
		status := projection.StringField(rec, "status")
		if status == "running" {
			continue
		}
		if delivered, ok := projection.BoolField(sched, "delivered"); ok && delivered {
			continue
		}
		order, _ := util.ParseSafeNonNegInt(sched["terminalOrder"])
		callID := cmp.Or(projection.StringField(sched, "callId"), projection.StringField(rec, "callId"))
		isErr, hasIsErr := projection.BoolField(rec, "receiptIsError")
		if !hasIsErr {
			isErr = status == "failed" || status == "not-executed"
		}
		clonedRec, _ := util.DeepCloneJSON(rec).(map[string]any)
		found = append(found, LateSettledCandidate{
			CallRef:       projection.StringField(rec, "callRef"),
			CallID:        callID,
			Name:          projection.StringField(rec, "name"),
			Status:        status,
			Content:       readScheduleContent(rec),
			IsError:       isErr,
			ReceiptParts:  extractReceiptPartsFromMap(rec["receiptParts"]),
			TerminalOrder: order,
			CallRecord:    clonedRec,
		})
	}
	slices.SortFunc(found, func(a, b LateSettledCandidate) int {
		if c := cmp.Compare(a.TerminalOrder, b.TerminalOrder); c != 0 {
			return c
		}
		return cmp.Compare(a.CallRef, b.CallRef)
	})
	return found
}

func candidateImageParts(c LateSettledCandidate) []records.StoredMessagePart {
	if c.IsError || len(c.ReceiptParts) == 0 {
		return nil
	}
	var imgs []records.StoredMessagePart
	for _, p := range c.ReceiptParts {
		if p.Type == "image" {
			imgs = append(imgs, p)
		}
	}
	return imgs
}

func candidateSettledItemMap(c LateSettledCandidate) map[string]any {
	return map[string]any{
		"callId":  c.CallID,
		"callRef": c.CallRef,
		"name":    c.Name,
		"status":  c.Status,
		"content": c.Content,
		"isError": c.IsError,
	}
}

func estimateCallUpdateBytes(c LateSettledCandidate) int {
	if c.CallRecord != nil {
		upd, _ := util.DeepCloneJSON(c.CallRecord).(map[string]any)
		if sched, ok := upd["schedule"].(map[string]any); ok && sched != nil {
			sched["delivered"] = true
		} else {
			upd["schedule"] = map[string]any{"delivered": true}
		}
		ch := tools.CallChange(upd)
		raw, err := util.MarshalNoEscape(ch)
		if err == nil {
			return len(raw) + 1
		}
	}
	synthetic := map[string]any{
		"callRef":        c.CallRef,
		"callId":         c.CallID,
		"name":           c.Name,
		"status":         c.Status,
		"receiptContent": c.Content,
		"receiptIsError": c.IsError,
		"schedule": map[string]any{
			"ack":           "running",
			"delivered":     true,
			"terminalOrder": c.TerminalOrder,
		},
	}
	if len(c.ReceiptParts) > 0 {
		synthetic["receiptParts"] = c.ReceiptParts
	}
	ch := tools.CallChange(synthetic)
	raw, err := util.MarshalNoEscape(ch)
	if err != nil {
		return len(c.Content) + 256
	}
	return len(raw) + 1
}

// SelectBoundedLateSettled selects the maximal prefix of candidates whose complete physical
// Journal row (`a_msg + t_msg [including JSON-in-JSON double escaping & parts text duplication]
// + call_updates + margin + baseOverheadBytes`) fits within `MaxLateSettledRowBytes` (768 KiB),
// while guaranteeing single-item forward progress whenever candidates is non-empty.
func SelectBoundedLateSettled(candidates []LateSettledCandidate, baseOverheadBytes int) []LateSettledCandidate {
	if len(candidates) == 0 {
		return nil
	}
	if baseOverheadBytes < 0 {
		baseOverheadBytes = 0
	}

	selected := make([]LateSettledCandidate, 0, len(candidates))
	contentSerBytes := 0
	imagesBytes := 0
	hasImages := false
	callUpdatesBytes := 0

	for _, cand := range candidates {
		itemMap := candidateSettledItemMap(cand)
		itemRaw, _ := util.MarshalNoEscape(itemMap)
		itemContentSer := util.SerializedInnerJSONBytes(string(itemRaw)) + 1

		itemImages := candidateImageParts(cand)
		itemImagesBytes := 0
		for _, img := range itemImages {
			if b, err := util.MarshalNoEscape(img); err == nil {
				itemImagesBytes += len(b) + 1
			}
		}

		updChangeBytes := estimateCallUpdateBytes(cand)

		nextContentSer := contentSerBytes + itemContentSer
		nextImagesBytes := imagesBytes + itemImagesBytes
		nextHasImages := hasImages || len(itemImages) > 0
		nextCallsBytes := callUpdatesBytes + updChangeBytes

		// Exact projected physical Journal row size:
		// `{"settled":[...]}` outer JSON-in-JSON escaping + optional `parts[0].text` duplication
		// + image parts + `a_msg` (512) + `call_updates` + envelope margin (4096) + baseOverheadBytes.
		escapedPayloadBytes := nextContentSer + 32
		tMsgBytes := 512 + escapedPayloadBytes
		if nextHasImages {
			tMsgBytes += escapedPayloadBytes + nextImagesBytes + 64
		}
		projectedRowBytes := 512 + tMsgBytes + nextCallsBytes + 4_096 + baseOverheadBytes

		if len(selected) > 0 && projectedRowBytes > MaxLateSettledRowBytes {
			break
		}

		contentSerBytes = nextContentSer
		imagesBytes = nextImagesBytes
		hasImages = nextHasImages
		callUpdatesBytes = nextCallsBytes
		selected = append(selected, cand)
	}
	return selected
}

// MaterializeLateSchedulingResults materializes selected late-settled async tool calls into a
// native `role: "event"` (`event: "tool_scheduling_results"`) RuntimeEventRecord, preserving
// non-error `receiptParts` images alongside the JSON `{"settled":[...]}` payload.
func MaterializeLateSchedulingResults(selected []LateSettledCandidate) records.RuntimeEventRecord {
	settledItems := make([]map[string]any, 0, len(selected))
	var extraImages []records.StoredMessagePart
	for _, cand := range selected {
		settledItems = append(settledItems, candidateSettledItemMap(cand))
		extraImages = append(extraImages, candidateImageParts(cand)...)
	}

	contentBytes, _ := util.MarshalNoEscape(map[string]any{
		"settled": settledItems,
	})
	content := string(contentBytes)

	var parts []records.StoredMessagePart
	if len(extraImages) > 0 {
		parts = make([]records.StoredMessagePart, 0, len(extraImages)+1)
		parts = append(parts, records.StoredMessagePart{
			Type: "text",
			Text: content,
		})
		parts = append(parts, extraImages...)
	}

	return records.RuntimeEventRecord{
		Event:   records.EventToolSchedulingResults,
		Content: content,
		Meta: map[string]any{
			"settledCount": len(settledItems),
			"view":         "settled",
		},
		Parts:     parts,
		CreatedAt: util.NowISO(),
	}
}

// BuildSchedulingDeliveryMessage builds a transient `tool_scheduling_results` preview event
// message combining the bounded undelivered settled subset and still-active scheduled calls.
// Returns (nil, false) when neither settled nor active items exist.
func BuildSchedulingDeliveryMessage(
	workingSet map[string]any,
	conversationID string,
	turnID string,
) (map[string]any, bool) {
	undelivered := CollectUndeliveredLateSettled(workingSet, conversationID, turnID)
	selected := SelectBoundedLateSettled(undelivered, 0)

	var stillActive []map[string]any
	for key, val := range workingSet {
		if !strings.HasPrefix(key, records.CallPrefix) {
			continue
		}
		rec, ok := val.(map[string]any)
		if !ok || rec == nil {
			continue
		}
		if projection.StringField(rec, "conversationId") != conversationID ||
			projection.StringField(rec, "turnId") != turnID {
			continue
		}
		sched, ok := projection.MapField(rec, "schedule")
		if !ok {
			continue
		}
		ack := projection.StringField(sched, "ack")
		if ack != "running" && ack != "queued" {
			continue
		}
		if projection.StringField(rec, "status") != "running" {
			continue
		}
		activeStatus := "queued"
		if started, ok := projection.BoolField(rec, "dispatchStarted"); ok && started {
			activeStatus = "running"
		}
		stillActive = append(stillActive, map[string]any{
			"callId":  cmp.Or(projection.StringField(sched, "callId"), projection.StringField(rec, "callId")),
			"callRef": projection.StringField(rec, "callRef"),
			"name":    projection.StringField(rec, "name"),
			"status":  activeStatus,
		})
	}
	slices.SortFunc(stillActive, func(a, b map[string]any) int {
		return cmp.Compare(projection.StringField(a, "callRef"), projection.StringField(b, "callRef"))
	})

	if len(selected) == 0 && len(stillActive) == 0 {
		return nil, false
	}

	settledItems := make([]map[string]any, 0, len(selected))
	var extraImages []records.StoredMessagePart
	for _, cand := range selected {
		settledItems = append(settledItems, candidateSettledItemMap(cand))
		extraImages = append(extraImages, candidateImageParts(cand)...)
	}

	payload := make(map[string]any, 2)
	if len(settledItems) > 0 {
		payload["settled"] = settledItems
	}
	if len(stillActive) > 0 {
		payload["active"] = stillActive
	}
	payloadBytes, _ := util.MarshalNoEscape(payload)
	payloadStr := string(payloadBytes)

	evMsg := map[string]any{
		"role":    "event",
		"event":   records.EventToolSchedulingResults,
		"content": payloadStr,
		"meta": map[string]any{
			"settledCount": len(settledItems),
			"activeCount":  len(stillActive),
		},
	}
	if len(extraImages) > 0 {
		parts := make([]map[string]any, 0, len(extraImages)+1)
		parts = append(parts, map[string]any{
			"type": "text",
			"text": payloadStr,
		})
		for _, img := range extraImages {
			parts = append(parts, storedPartToMap(img))
		}
		evMsg["parts"] = parts
	}
	return evMsg, true
}
