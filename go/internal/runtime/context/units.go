package rtcontext

import (
	"cmp"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	"github.com/LordCasser/solaris-agent/go/internal/llm/estimate"
	"github.com/LordCasser/solaris-agent/go/internal/llm/projection"
	"github.com/LordCasser/solaris-agent/go/internal/records"
	"github.com/LordCasser/solaris-agent/go/internal/util"
)

// ContextUnitKind is the closed 5-kind classification of self-contained ContextUnits.
type ContextUnitKind string

const (
	UnitKindUser         ContextUnitKind = "user"
	UnitKindAssistant    ContextUnitKind = "assistant"
	UnitKindToolExchange ContextUnitKind = "tool_exchange"
	UnitKindCompaction   ContextUnitKind = "compaction"
	UnitKindEvent        ContextUnitKind = "event"
)

// IndexedMessage pairs a logical message map with its physical index and journal commit seq.
type IndexedMessage struct {
	Index     uint64
	CommitSeq uint64
	Message   map[string]any
}

// ContextUnit is a closed, indivisible unit of conversation history used by selective compaction
// and compacted-history recall.
type ContextUnit struct {
	UnitID          string
	Kind            ContextUnitKind
	StartMsgIndex   uint64
	EndMsgIndex     uint64
	StartSeq        uint64
	EndSeq          uint64
	EstimatedTokens uint64
	Messages        []IndexedMessage
	// UnitRanges maps unitId -> [startMsgIndex, endMsgIndex] (including nested historical units for compaction anchors).
	UnitRanges     map[string][2]uint64
	SummaryID      string
	StartUnitID    string
	EndUnitID      string
	CoveredUnitIDs []string
	Summary        string
	PreservedRefs  []string
}

func msgIndexOf(im IndexedMessage) uint64 {
	if im.Index > 0 {
		return im.Index
	}
	if im.Message != nil {
		if idx, ok := util.ParseSafeNonNegInt(im.Message["index"]); ok {
			return idx
		}
	}
	return im.Index
}

func rawMessagesFromIndexed(items []IndexedMessage) []map[string]any {
	out := make([]map[string]any, 0, len(items))
	for _, it := range items {
		if it.Message != nil {
			out = append(out, it.Message)
		}
	}
	return out
}

// EstimateMessagesTokens estimates the token footprint of a slice of logical messages using the
// cross-language ceil(utf8JSONBytes / 3) + vision tile token heuristic. Counts BOTH inline `data`
// and offloaded `artifactRef` images via `projection.EstimableImagePart` (zero disk I/O), strips
// ONLY estimable image parts so base64 payloads never inflate text token estimates, and preserves
// all non-image text `parts` across every message.
func EstimateMessagesTokens(messages []map[string]any) uint64 {
	if len(messages) == 0 {
		return 0
	}
	var vision uint64
	hasImages := false
	for _, m := range messages {
		for _, p := range projection.ExtractParts(m) {
			if _, ok := projection.EstimableImagePart(p); ok {
				hasImages = true
				vision += estimate.EstimateImagePartTokens(p)
			}
		}
	}
	toEncode := messages
	if hasImages {
		stripped := make([]map[string]any, len(messages))
		for i, m := range messages {
			if m == nil || !projection.HasEstimableImagePart(m) {
				stripped[i] = m
				continue
			}
			cp := maps.Clone(m)
			parts := projection.ExtractParts(m)
			nonImage := make([]map[string]any, 0, len(parts))
			for _, p := range parts {
				if _, ok := projection.EstimableImagePart(p); !ok {
					nonImage = append(nonImage, p)
				}
			}
			if len(nonImage) == 0 {
				delete(cp, "parts")
			} else {
				cp["parts"] = nonImage
			}
			stripped[i] = cp
		}
		toEncode = stripped
	}
	raw, err := util.MarshalNoEscape(toEncode)
	if err != nil {
		return vision
	}
	return (uint64(len(raw))+2)/3 + vision
}

// ParseUnitOrdinal extracts the positive integer N from an atomic `"u_<N>"` unit ID.
func ParseUnitOrdinal(unitID string) (uint64, bool) {
	rest, ok := strings.CutPrefix(unitID, "u_")
	if !ok || rest == "" || rest[0] == '0' {
		return 0, false
	}
	n, err := strconv.ParseUint(rest, 10, 64)
	if err != nil || n < 1 {
		return 0, false
	}
	return n, true
}

// ParseSummaryOrdinal extracts the positive integer N from a compaction anchor `"c_<N>"` ID.
func ParseSummaryOrdinal(unitID string) (uint64, bool) {
	rest, ok := strings.CutPrefix(unitID, "c_")
	if !ok || rest == "" || rest[0] == '0' {
		return 0, false
	}
	n, err := strconv.ParseUint(rest, 10, 64)
	if err != nil || n < 1 {
		return 0, false
	}
	return n, true
}

// PartitionContextUnits partitions messages into closed, self-contained ContextUnits:
//   - An assistant message with `toolCalls` and ALL of its paired `role: "tool"` messages stay
//     atomically together in one `"tool_exchange"` unit (never splits a tool call from its result;
//     stops cleanly before an open/unpaired trailing tool call step).
//   - Each persisted `role: "event"` message forms its own standalone atomic `"event"` unit
//     (except prior `compacted_context_anchor` messages, which become `"compaction"` units with `c_N` IDs).
//   - `role: "user"` forms `"user"` units; plain `role: "assistant"` forms `"assistant"` units.
//   - Deterministic unit IDs `u_1`, `u_2`, ... (`c_1`, ... for prior compaction anchors) with
//     exact `StartSeq`/`EndSeq`, `StartMsgIndex`/`EndMsgIndex`, and `EstimatedTokens`.
func PartitionContextUnits(messages []IndexedMessage) []ContextUnit {
	units, _, _ := segmentRawUnits(messages, 1, 1)
	return units
}

func segmentRawUnits(messages []IndexedMessage, startUnitOrdinal, startSummaryOrdinal uint64) ([]ContextUnit, uint64, uint64) {
	units := make([]ContextUnit, 0, len(messages))
	unitOrd := max(startUnitOrdinal, uint64(1))
	sumOrd := max(startSummaryOrdinal, uint64(1))
	n := len(messages)

	for i := 0; i < n; {
		im := messages[i]
		msg := im.Message
		if msg == nil {
			i++
			continue
		}
		role := projection.StringField(msg, "role")
		if role == "system" {
			i++
			continue
		}

		if role == "assistant" {
			if tcs := projection.MapSlice(msg["toolCalls"]); len(tcs) > 0 {
				expected := make(map[string]struct{}, len(tcs))
				for _, tc := range tcs {
					ref := cmp.Or(projection.StringField(tc, "callRef"), projection.StringField(tc, "id"))
					if ref != "" {
						expected[ref] = struct{}{}
					}
				}
				if len(expected) > 0 {
					group := []IndexedMessage{im}
					seen := make(map[string]struct{}, len(expected))
					j := i + 1
					for j < n && len(seen) < len(expected) {
						nxt := messages[j]
						if nxt.Message != nil && projection.StringField(nxt.Message, "role") == "tool" {
							ref := cmp.Or(projection.StringField(nxt.Message, "callRef"), projection.StringField(nxt.Message, "callId"))
							if _, wanted := expected[ref]; wanted {
								seen[ref] = struct{}{}
								group = append(group, nxt)
								j++
								continue
							}
						}
						break
					}
					if len(seen) < len(expected) {
						// Stop cleanly before an open/unpaired assistant tool step.
						break
					}
					sIdx := msgIndexOf(group[0])
					eIdx := msgIndexOf(group[len(group)-1])
					sSeq, eSeq := group[0].CommitSeq, group[0].CommitSeq
					for _, g := range group[1:] {
						if g.CommitSeq > 0 && (sSeq == 0 || g.CommitSeq < sSeq) {
							sSeq = g.CommitSeq
						}
						if g.CommitSeq > eSeq {
							eSeq = g.CommitSeq
						}
					}
					uid := fmt.Sprintf("u_%d", unitOrd)
					unitOrd++
					units = append(units, ContextUnit{
						UnitID:          uid,
						Kind:            UnitKindToolExchange,
						StartMsgIndex:   sIdx,
						EndMsgIndex:     eIdx,
						StartSeq:        sSeq,
						EndSeq:          eSeq,
						EstimatedTokens: EstimateMessagesTokens(rawMessagesFromIndexed(group)),
						Messages:        group,
						UnitRanges:      map[string][2]uint64{uid: {sIdx, eIdx}},
					})
					i = j
					continue
				}
			}
		}

		idx := msgIndexOf(im)
		if role == "event" && projection.IsCompactedContextAnchor(msg) {
			meta, _ := projection.MapField(msg, "meta")
			sid := projection.StringField(meta, "summaryId")
			if sid == "" {
				sid = fmt.Sprintf("c_%d", sumOrd)
				sumOrd++
			} else if parsed, ok := ParseSummaryOrdinal(sid); ok && parsed >= sumOrd {
				sumOrd = parsed + 1
			}
			startUID := projection.StringField(meta, "startUnitId")
			endUID := projection.StringField(meta, "endUnitId")
			covered := extractStringSliceAny(meta["coveredUnits"])
			preserved := extractStringSliceAny(meta["preservedRefs"])
			summaryText := extractCompactionSummaryText(msg)
			units = append(units, ContextUnit{
				UnitID:          sid,
				Kind:            UnitKindCompaction,
				StartMsgIndex:   idx,
				EndMsgIndex:     idx,
				StartSeq:        im.CommitSeq,
				EndSeq:          im.CommitSeq,
				EstimatedTokens: EstimateMessagesTokens([]map[string]any{msg}),
				Messages:        []IndexedMessage{im},
				UnitRanges:      map[string][2]uint64{sid: {idx, idx}},
				SummaryID:       sid,
				StartUnitID:     startUID,
				EndUnitID:       endUID,
				CoveredUnitIDs:  covered,
				Summary:         summaryText,
				PreservedRefs:   preserved,
			})
			i++
			continue
		}

		var kind ContextUnitKind
		switch role {
		case "user":
			kind = UnitKindUser
		case "assistant":
			kind = UnitKindAssistant
		case "event":
			kind = UnitKindEvent
		case "tool":
			kind = UnitKindToolExchange
		default:
			kind = UnitKindUser
		}

		uid := fmt.Sprintf("u_%d", unitOrd)
		unitOrd++
		units = append(units, ContextUnit{
			UnitID:          uid,
			Kind:            kind,
			StartMsgIndex:   idx,
			EndMsgIndex:     idx,
			StartSeq:        im.CommitSeq,
			EndSeq:          im.CommitSeq,
			EstimatedTokens: EstimateMessagesTokens([]map[string]any{msg}),
			Messages:        []IndexedMessage{im},
			UnitRanges:      map[string][2]uint64{uid: {idx, idx}},
		})
		i++
	}
	return units, unitOrd, sumOrd
}

func extractStringSliceAny(raw any) []string {
	switch list := raw.(type) {
	case []string:
		return slices.Clone(list)
	case []any:
		out := make([]string, 0, len(list))
		for _, item := range list {
			if s, ok := item.(string); ok {
				out = append(out, s)
			}
		}
		return out
	default:
		return nil
	}
}

func extractCompactionSummaryText(msg map[string]any) string {
	content := projection.StringField(msg, "content")
	if decoded, err := util.DecodeStrictJSON([]byte(content)); err == nil {
		if obj, ok := decoded.(map[string]any); ok {
			if s, ok := obj["summary"].(string); ok {
				return s
			}
		}
	}
	return content
}

// BuildCompactedContextAnchorEvent constructs the transient `role: "event"`
// (`event: "compacted_context_anchor"`) message for one compacted summary span.
// Never carries legacy fields (`synthetic`, `toolCalls`, `callId`, `callRef`, `name`, `isError`).
func BuildCompactedContextAnchorEvent(
	summaryID string,
	startUnitID string,
	endUnitID string,
	summary string,
	preservedRefs []string,
	coveredUnitIDs []string,
) map[string]any {
	refs := preservedRefs
	if refs == nil {
		refs = []string{}
	}
	covered := coveredUnitIDs
	if covered == nil {
		covered = []string{}
	}
	body := map[string]any{
		"scope":     "replaced_history_only",
		"summaryId": summaryID,
		"coveredRange": map[string]any{
			"startUnitId":  startUnitID,
			"endUnitId":    endUnitID,
			"coveredUnits": covered,
		},
		"preservedRefs":    refs,
		"summary":          summary,
		"continuationNote": "Continue from this compacted summary. Call recall_context with summaryId/unitId if exact verbatim historical details are needed.",
		"recallHint": map[string]any{
			"tool":         "recall_context",
			"summaryId":    summaryID,
			"coveredUnits": covered,
		},
	}
	contentBytes, _ := util.MarshalNoEscape(body)
	return map[string]any{
		"role":    "event",
		"event":   records.EventCompactedContextAnchor,
		"content": string(contentBytes),
		"meta": map[string]any{
			"scope":         "replaced_history_only",
			"summaryId":     summaryID,
			"startUnitId":   startUnitID,
			"endUnitId":     endUnitID,
			"coveredUnits":  slices.Clone(covered),
			"preservedRefs": slices.Clone(refs),
		},
	}
}

func classifyUnitMessages(group []IndexedMessage) ContextUnitKind {
	if len(group) == 0 || group[0].Message == nil {
		return UnitKindUser
	}
	role := projection.StringField(group[0].Message, "role")
	switch role {
	case "event":
		if projection.IsCompactedContextAnchor(group[0].Message) {
			return UnitKindCompaction
		}
		return UnitKindEvent
	case "user":
		return UnitKindUser
	case "assistant":
		if len(group) > 1 || len(projection.MapSlice(group[0].Message["toolCalls"])) > 0 {
			return UnitKindToolExchange
		}
		return UnitKindAssistant
	case "tool":
		return UnitKindToolExchange
	default:
		return UnitKindUser
	}
}

// BuildLogicalUnits reconstructs the ordered ContextUnit list across an existing CompactionViewRecord
// (preserving historical `keep` unit IDs and `compact` summary anchors `c_N`) plus newly partitioned
// tail units beyond `CoveredThroughMsgIndex`.
func BuildLogicalUnits(
	messages []IndexedMessage,
	compactionView *records.CompactionViewRecord,
) (units []ContextUnit, nextUnitOrdinal uint64, nextSummaryOrdinal uint64) {
	if compactionView == nil {
		return segmentRawUnits(messages, 1, 1)
	}

	msgByIdx := make(map[uint64]IndexedMessage, len(messages))
	for _, im := range messages {
		msgByIdx[msgIndexOf(im)] = im
	}

	nextU := uint64(1)
	if compactionView.NextUnitOrdinal != nil && *compactionView.NextUnitOrdinal > nextU {
		nextU = *compactionView.NextUnitOrdinal
	}
	nextC := uint64(1)
	if compactionView.NextSummaryOrdinal != nil && *compactionView.NextSummaryOrdinal > nextC {
		nextC = *compactionView.NextSummaryOrdinal
	}

	units = make([]ContextUnit, 0, len(compactionView.Entries)+len(messages))
	for _, entry := range compactionView.Entries {
		switch entry.Action {
		case "keep":
			if len(entry.UnitRanges) > 0 {
				for _, ur := range entry.UnitRanges {
					if ord, ok := ParseUnitOrdinal(ur.UnitID); ok && ord >= nextU {
						nextU = ord + 1
					}
					grp := collectIndexedRange(msgByIdx, ur.StartMsgIndex, ur.EndMsgIndex)
					if len(grp) == 0 {
						continue
					}
					sSeq, eSeq := seqBounds(grp)
					units = append(units, ContextUnit{
						UnitID:          ur.UnitID,
						Kind:            classifyUnitMessages(grp),
						StartMsgIndex:   ur.StartMsgIndex,
						EndMsgIndex:     ur.EndMsgIndex,
						StartSeq:        sSeq,
						EndSeq:          eSeq,
						EstimatedTokens: EstimateMessagesTokens(rawMessagesFromIndexed(grp)),
						Messages:        grp,
						UnitRanges:      map[string][2]uint64{ur.UnitID: {ur.StartMsgIndex, ur.EndMsgIndex}},
					})
				}
			} else {
				grp := collectIndexedRange(msgByIdx, entry.StartMsgIndex, entry.EndMsgIndex)
				if len(grp) > 0 {
					uid := cmp.Or(entry.FromUnitID, fmt.Sprintf("u_%d", nextU))
					if ord, ok := ParseUnitOrdinal(uid); ok && ord >= nextU {
						nextU = ord + 1
					}
					sSeq, eSeq := seqBounds(grp)
					units = append(units, ContextUnit{
						UnitID:          uid,
						Kind:            classifyUnitMessages(grp),
						StartMsgIndex:   entry.StartMsgIndex,
						EndMsgIndex:     entry.EndMsgIndex,
						StartSeq:        sSeq,
						EndSeq:          eSeq,
						EstimatedTokens: EstimateMessagesTokens(rawMessagesFromIndexed(grp)),
						Messages:        grp,
						UnitRanges:      map[string][2]uint64{uid: {entry.StartMsgIndex, entry.EndMsgIndex}},
					})
				}
			}

		case "compact":
			sid := entry.SummaryUnitID
			if sid == "" {
				sid = fmt.Sprintf("c_%d", nextC)
				nextC++
			} else if ord, ok := ParseSummaryOrdinal(sid); ok && ord >= nextC {
				nextC = ord + 1
			}
			ranges := make(map[string][2]uint64, len(entry.UnitRanges)+1)
			covered := make([]string, 0, len(entry.UnitRanges))
			for _, ur := range entry.UnitRanges {
				ranges[ur.UnitID] = [2]uint64{ur.StartMsgIndex, ur.EndMsgIndex}
				if ur.UnitID != sid {
					covered = append(covered, ur.UnitID)
				}
				if ord, ok := ParseUnitOrdinal(ur.UnitID); ok && ord >= nextU {
					nextU = ord + 1
				}
				if ord, ok := ParseSummaryOrdinal(ur.UnitID); ok && ord >= nextC {
					nextC = ord + 1
				}
			}
			ranges[sid] = [2]uint64{entry.StartMsgIndex, entry.EndMsgIndex}
			anchor := BuildCompactedContextAnchorEvent(
				sid,
				entry.FromUnitID,
				entry.ToUnitID,
				entry.Summary,
				entry.PreservedRefs,
				covered,
			)
			sSeq, eSeq := compactionEntrySeqBounds(msgByIdx, entry.StartMsgIndex, entry.EndMsgIndex, compactionView.CoveredThroughSeq)
			units = append(units, ContextUnit{
				UnitID:          sid,
				Kind:            UnitKindCompaction,
				StartMsgIndex:   entry.StartMsgIndex,
				EndMsgIndex:     entry.EndMsgIndex,
				StartSeq:        sSeq,
				EndSeq:          eSeq,
				EstimatedTokens: EstimateMessagesTokens([]map[string]any{anchor}),
				Messages:        []IndexedMessage{{Index: entry.EndMsgIndex, CommitSeq: eSeq, Message: anchor}},
				UnitRanges:      ranges,
				SummaryID:       sid,
				StartUnitID:     entry.FromUnitID,
				EndUnitID:       entry.ToUnitID,
				CoveredUnitIDs:  covered,
				Summary:         entry.Summary,
				PreservedRefs:   slices.Clone(entry.PreservedRefs),
			})
		}
	}

	var tail []IndexedMessage
	for _, im := range messages {
		if msgIndexOf(im) > compactionView.CoveredThroughMsgIndex {
			tail = append(tail, im)
		}
	}
	if len(tail) > 0 {
		tailUnits, newNextU, newNextC := segmentRawUnits(tail, nextU, nextC)
		nextU = newNextU
		nextC = newNextC
		units = append(units, tailUnits...)
	}

	return units, nextU, nextC
}

func collectIndexedRange(msgByIdx map[uint64]IndexedMessage, startIdx, endIdx uint64) []IndexedMessage {
	if endIdx < startIdx {
		return nil
	}
	var out []IndexedMessage
	for idx := startIdx; idx <= endIdx; idx++ {
		if im, ok := msgByIdx[idx]; ok {
			out = append(out, im)
		}
	}
	return out
}

func seqBounds(group []IndexedMessage) (uint64, uint64) {
	if len(group) == 0 {
		return 0, 0
	}
	sSeq, eSeq := group[0].CommitSeq, group[0].CommitSeq
	for _, im := range group[1:] {
		if im.CommitSeq > 0 && (sSeq == 0 || im.CommitSeq < sSeq) {
			sSeq = im.CommitSeq
		}
		if im.CommitSeq > eSeq {
			eSeq = im.CommitSeq
		}
	}
	return sSeq, eSeq
}

func compactionEntrySeqBounds(msgByIdx map[uint64]IndexedMessage, startIdx, endIdx, fallbackSeq uint64) (uint64, uint64) {
	grp := collectIndexedRange(msgByIdx, startIdx, endIdx)
	if len(grp) > 0 {
		s, e := seqBounds(grp)
		if e > 0 {
			return s, e
		}
	}
	return fallbackSeq, fallbackSeq
}

// StagedEventToTransientMessage converts a persisted ConversationRecord.StagedEvents entry into
// a transient outbound `role: "event"` message map.
func StagedEventToTransientMessage(ev records.RuntimeEventRecord) map[string]any {
	name := cmp.Or(ev.Event, "runtime_event")
	out := map[string]any{
		"role":    "event",
		"event":   name,
		"content": ev.Content,
	}
	if len(ev.Meta) > 0 {
		out["meta"] = util.DeepCloneJSON(ev.Meta)
	}
	if len(ev.Parts) > 0 {
		parts := make([]map[string]any, len(ev.Parts))
		for i, p := range ev.Parts {
			parts[i] = storedPartToMap(p)
		}
		out["parts"] = parts
	}
	return out
}

func storedPartToMap(p records.StoredMessagePart) map[string]any {
	m := map[string]any{
		"type": p.Type,
	}
	if p.Text != "" {
		m["text"] = p.Text
	}
	if p.MediaType != "" {
		m["mediaType"] = p.MediaType
	}
	if p.Bytes > 0 {
		m["bytes"] = p.Bytes
	}
	if p.SHA256 != "" {
		m["sha256"] = p.SHA256
	}
	if p.Data != "" {
		m["data"] = p.Data
	}
	if p.ArtifactRef != "" {
		m["artifactRef"] = p.ArtifactRef
	}
	if p.Width > 0 {
		m["width"] = p.Width
	}
	if p.Height > 0 {
		m["height"] = p.Height
	}
	return m
}

// ProjectEffectiveMessages projects raw active-window messages through an optional active
// CompactionViewRecord (emitted keep ranges + transient compacted_context_anchor events + raw tail)
// followed by any staged runtime events.
func ProjectEffectiveMessages(
	messages []map[string]any,
	compactionView *records.CompactionViewRecord,
	stagedEvents []records.RuntimeEventRecord,
) []map[string]any {
	out := make([]map[string]any, 0, len(messages)+len(stagedEvents))
	if compactionView != nil {
		msgByIdx := make(map[uint64]map[string]any, len(messages))
		for _, m := range messages {
			if m == nil {
				continue
			}
			if idx, ok := util.ParseSafeNonNegInt(m["index"]); ok {
				msgByIdx[idx] = m
			}
		}
		for _, entry := range compactionView.Entries {
			switch entry.Action {
			case "keep":
				for idx := entry.StartMsgIndex; idx <= entry.EndMsgIndex; idx++ {
					if m, ok := msgByIdx[idx]; ok {
						cloned, _ := util.DeepCloneJSON(m).(map[string]any)
						out = append(out, cloned)
					}
				}
			case "compact":
				covered := make([]string, 0, len(entry.UnitRanges))
				for _, ur := range entry.UnitRanges {
					if ur.UnitID != entry.SummaryUnitID {
						covered = append(covered, ur.UnitID)
					}
				}
				out = append(out, BuildCompactedContextAnchorEvent(
					cmp.Or(entry.SummaryUnitID, entry.FromUnitID+".."+entry.ToUnitID),
					entry.FromUnitID,
					entry.ToUnitID,
					entry.Summary,
					entry.PreservedRefs,
					covered,
				))
			}
		}
		for _, m := range messages {
			if m == nil {
				continue
			}
			if idx, ok := util.ParseSafeNonNegInt(m["index"]); ok && idx > compactionView.CoveredThroughMsgIndex {
				cloned, _ := util.DeepCloneJSON(m).(map[string]any)
				out = append(out, cloned)
			}
		}
	} else {
		for _, m := range messages {
			if m == nil {
				continue
			}
			cloned, _ := util.DeepCloneJSON(m).(map[string]any)
			out = append(out, cloned)
		}
	}

	for _, ev := range stagedEvents {
		out = append(out, StagedEventToTransientMessage(ev))
	}
	return out
}

// TrimCompactionViewToMessages returns a shallow-cloned view retaining only entries ending
// at or before maxMsgIndex (returning nil if no `compact` span remains).
func TrimCompactionViewToMessages(view *records.CompactionViewRecord, maxMsgIndex int64) *records.CompactionViewRecord {
	if view == nil || maxMsgIndex < 0 {
		return nil
	}
	kept := make([]records.CompactionViewEntry, 0, len(view.Entries))
	var highest uint64
	hasCompact := false
	for _, entry := range view.Entries {
		if int64(entry.EndMsgIndex) <= maxMsgIndex {
			kept = append(kept, entry)
			if entry.EndMsgIndex > highest {
				highest = entry.EndMsgIndex
			}
			if entry.Action == "compact" {
				hasCompact = true
			}
		} else {
			break
		}
	}
	if len(kept) == 0 || !hasCompact {
		return nil
	}
	cp := *view
	cp.CoveredThroughMsgIndex = highest
	cp.Entries = kept
	return &cp
}

// ResolveUnitPhysicalRange resolves the inclusive [startMsgIndex, endMsgIndex] physical message
// range for unitID (supporting atomic `u_N` and multi-gen compacted `c_N` IDs).
func ResolveUnitPhysicalRange(
	unitID string,
	messages []IndexedMessage,
	compactionView *records.CompactionViewRecord,
) (startMsgIndex, endMsgIndex uint64, ok bool) {
	units, _, _ := BuildLogicalUnits(messages, compactionView)
	for _, u := range units {
		if u.UnitID == unitID {
			return u.StartMsgIndex, u.EndMsgIndex, true
		}
		if r, found := u.UnitRanges[unitID]; found {
			return r[0], r[1], true
		}
	}
	return 0, 0, false
}
