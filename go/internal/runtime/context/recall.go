package rtcontext

import (
	"cmp"
	"fmt"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/LordCasser/solaris-agent/go/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/internal/errors"
	"github.com/LordCasser/solaris-agent/go/internal/llm/projection"
	"github.com/LordCasser/solaris-agent/go/internal/records"
	"github.com/LordCasser/solaris-agent/go/internal/runtime/tools"
	"github.com/LordCasser/solaris-agent/go/internal/util"
)

const (
	// InlineRecallMaxChars is the character threshold at or below which verbatim recall returns
	// directly without invoking optional synthesis (12,000 characters).
	InlineRecallMaxChars = 12_000

	// DefaultRecallMaxHits is the default maximum number of unit hits returned by SearchCompactedUnits.
	DefaultRecallMaxHits = 8
)

// RecallUnitHit is one ranked unit match returned by SearchCompactedUnits.
type RecallUnitHit struct {
	UnitID        string          `json:"unitId"`
	Kind          ContextUnitKind `json:"kind"`
	StartMsgIndex uint64          `json:"startMsgIndex"`
	EndMsgIndex   uint64          `json:"endMsgIndex"`
	Score         int             `json:"score"`
	Preview       string          `json:"preview"`
}

// RecallResult is the structured payload produced by a verbatim or synthesized `recall_context` lookup.
type RecallResult struct {
	Mode            string           `json:"mode"` // "verbatim" | "synthesized"
	StartUnitID     string           `json:"startUnitId"`
	EndUnitID       string           `json:"endUnitId"`
	StartMsgIndex   uint64           `json:"startMsgIndex"`
	EndMsgIndex     uint64           `json:"endMsgIndex"`
	Messages        []map[string]any `json:"messages,omitempty"`
	Answer          string           `json:"answer,omitempty"`
	Synthesized     bool             `json:"synthesized"`
	SynthesisStatus string           `json:"synthesisStatus,omitempty"`
	RequestRef      string           `json:"requestRef,omitempty"`
}

// RecallFormattedReceipt pairs the bounded JSON receipt string with its persisted CallEvidence
// and optional `p1.<sha256>` continuation descriptor (non-nil when truncated).
type RecallFormattedReceipt struct {
	Content      string
	Evidence     records.CallEvidence
	Continuation *records.CallContinuation
}

// SearchCompactedUnits performs deterministic lexical search over units (supporting `"*"` wildcard
// and multi-token queries across UnitID, Summary, PreservedRefs, and message text/events/toolCalls),
// returning up to maxHits ranked by `(Score DESC, StartMsgIndex ASC, UnitID ASC)`.
func SearchCompactedUnits(units []ContextUnit, query string, maxHits int) []RecallUnitHit {
	trimmed := strings.TrimSpace(query)
	if trimmed == "" || len(units) == 0 {
		return nil
	}
	if maxHits <= 0 {
		maxHits = DefaultRecallMaxHits
	}

	qLower := strings.ToLower(trimmed)
	isWildcard := qLower == "*"
	tokens := strings.Fields(qLower)

	hits := make([]RecallUnitHit, 0, min(len(units), maxHits))
	for _, u := range units {
		score := 0
		if isWildcard {
			score = 1
		} else {
			metaText := strings.ToLower(u.UnitID + " " + u.Summary + " " + strings.Join(u.PreservedRefs, " "))
			bodyText := strings.ToLower(collectUnitSearchText(u))

			if strings.Contains(metaText, qLower) {
				score += 4
			} else if strings.Contains(bodyText, qLower) {
				score += 2
			}
			for _, tok := range tokens {
				if strings.Contains(metaText, tok) {
					score += 2
				} else if strings.Contains(bodyText, tok) {
					score++
				}
			}
		}
		if score > 0 {
			hits = append(hits, RecallUnitHit{
				UnitID:        u.UnitID,
				Kind:          u.Kind,
				StartMsgIndex: u.StartMsgIndex,
				EndMsgIndex:   u.EndMsgIndex,
				Score:         score,
				Preview:       unitPreview(u),
			})
		}
	}

	slices.SortFunc(hits, func(a, b RecallUnitHit) int {
		if c := cmp.Compare(b.Score, a.Score); c != 0 {
			return c
		}
		if c := cmp.Compare(a.StartMsgIndex, b.StartMsgIndex); c != 0 {
			return c
		}
		return cmp.Compare(a.UnitID, b.UnitID)
	})

	if len(hits) > maxHits {
		hits = hits[:maxHits]
	}
	return hits
}

func collectUnitSearchText(u ContextUnit) string {
	var b strings.Builder
	for _, im := range u.Messages {
		m := im.Message
		if m == nil {
			continue
		}
		if ev := projection.StringField(m, "event"); ev != "" {
			b.WriteString(ev)
			b.WriteByte(' ')
		}
		if name := projection.StringField(m, "name"); name != "" {
			b.WriteString(name)
			b.WriteByte(' ')
		}
		if content := projection.StringField(m, "content"); content != "" {
			b.WriteString(content)
			b.WriteByte(' ')
		}
		for _, tc := range projection.MapSlice(m["toolCalls"]) {
			b.WriteString(projection.StringField(tc, "name"))
			b.WriteByte(' ')
			b.WriteString(projection.StringField(tc, "arguments"))
			b.WriteByte(' ')
		}
	}
	return b.String()
}

// ReadCompactedUnitsByID retrieves deduplicated ContextUnits matching any ID in ids (matching
// either top-level `UnitID` or nested historical unit IDs recorded in `UnitRanges`), sorted in
// ascending physical order `(StartMsgIndex ASC, EndMsgIndex ASC, UnitID ASC)`.
func ReadCompactedUnitsByID(units []ContextUnit, ids []string) []ContextUnit {
	if len(units) == 0 || len(ids) == 0 {
		return nil
	}
	wanted := make(map[string]struct{}, len(ids))
	for _, id := range ids {
		if id != "" {
			wanted[id] = struct{}{}
		}
	}
	if len(wanted) == 0 {
		return nil
	}

	seen := make(map[string]struct{})
	matched := make([]ContextUnit, 0, len(wanted))
	for _, u := range units {
		hit := false
		if _, ok := wanted[u.UnitID]; ok {
			hit = true
		} else {
			for rid := range u.UnitRanges {
				if _, ok := wanted[rid]; ok {
					hit = true
					break
				}
			}
		}
		if !hit {
			continue
		}
		if _, dup := seen[u.UnitID]; dup {
			continue
		}
		seen[u.UnitID] = struct{}{}
		matched = append(matched, u)
	}

	slices.SortFunc(matched, func(a, b ContextUnit) int {
		if c := cmp.Compare(a.StartMsgIndex, b.StartMsgIndex); c != 0 {
			return c
		}
		if c := cmp.Compare(a.EndMsgIndex, b.EndMsgIndex); c != 0 {
			return c
		}
		return cmp.Compare(a.UnitID, b.UnitID)
	})
	return matched
}

// ShouldFallbackToVerbatim performs the pre-send context window budget preflight before
// launching a `sideband(purpose: "recall")` synthesis call. Returns true when the estimated
// synthesis input exceeds availableInputBudget (or budget is 0), signalling a graceful zero-LLM-call
// fallback to verbatim / `p1.` artifact continuation.
func ShouldFallbackToVerbatim(estimatedSynthesisInputTokens, availableInputBudget uint64) bool {
	return availableInputBudget == 0 || estimatedSynthesisInputTokens > availableInputBudget
}

// ShouldUseVerbatimRecall combines synthesis configuration, question presence, inline size
// threshold (`<= 12,000` chars), and pre-send window budget preflight (`ShouldFallbackToVerbatim`).
func ShouldUseVerbatimRecall(
	synthesisEnabled bool,
	question string,
	serializedChars int,
	estimatedSynthesisInputTokens uint64,
	availableInputBudget uint64,
) bool {
	if !synthesisEnabled || strings.TrimSpace(question) == "" || serializedChars <= InlineRecallMaxChars {
		return true
	}
	return ShouldFallbackToVerbatim(estimatedSynthesisInputTokens, availableInputBudget)
}

// RenderVerbatimMessages projects raw historical messages into clean verbatim recall entries
// (preserving `role: "event"` and its canonical `event` name alongside `name` and `toolCalls`).
func RenderVerbatimMessages(messages []map[string]any) []map[string]any {
	out := make([]map[string]any, 0, len(messages))
	for _, m := range messages {
		if m == nil {
			continue
		}
		item := map[string]any{
			"index":   m["index"],
			"role":    projection.StringField(m, "role"),
			"content": projection.StringField(m, "content"),
		}
		if projection.StringField(m, "role") == "event" {
			if ev := projection.StringField(m, "event"); ev != "" {
				item["event"] = ev
			}
		}
		if name := projection.StringField(m, "name"); name != "" {
			item["name"] = name
		}
		if tcs := projection.MapSlice(m["toolCalls"]); len(tcs) > 0 {
			mapped := make([]map[string]any, len(tcs))
			for i, tc := range tcs {
				mapped[i] = map[string]any{
					"id":        projection.StringField(tc, "id"),
					"name":      projection.StringField(tc, "name"),
					"arguments": projection.StringField(tc, "arguments"),
				}
			}
			item["toolCalls"] = mapped
		}
		out = append(out, item)
	}
	return out
}

// ParseRecallArguments strictly parses and validates coordinate-based `recall_context` arguments
// (`{ startUnitId, endUnitId, question? }`), rejecting unknown keys or invalid field types/values
// with `400 invalid-arguments`. An omitted or whitespace-only `question` normalizes to `""`
// (pure coordinate/range verbatim mode with zero model sampling).
func ParseRecallArguments(raw map[string]any) (startUnitID, endUnitID, question string, err error) {
	if raw == nil {
		return "", "", "", errors.NewService("invalid-arguments", 400, "", nil)
	}
	if err := util.OnlyKeys(raw, []string{"startUnitId", "endUnitId", "question"}, "invalid-arguments"); err != nil {
		return "", "", "", err
	}
	startID, okS := raw["startUnitId"].(string)
	if !okS || strings.TrimSpace(startID) == "" {
		return "", "", "", errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "startUnitId"})
	}
	endID, okE := raw["endUnitId"].(string)
	if !okE || strings.TrimSpace(endID) == "" {
		return "", "", "", errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "endUnitId"})
	}
	if qRaw, exists := raw["question"]; exists && qRaw != nil {
		qs, ok := qRaw.(string)
		if !ok {
			return "", "", "", errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "question"})
		}
		question = strings.TrimSpace(qs)
	}
	return startID, endID, question, nil
}

// BuildVerbatimRecallExcerpt deterministically extracts and projects the verbatim RecallResult
// (`Mode: "verbatim"`, `Synthesized: false`, zero model sampling) for the inclusive physical unit
// coordinate range `[startUnitID .. endUnitID]` over indexed messages and optional compactionView.
//
// Returns the verbatim RecallResult and its compact canonical JSON message serialization.
// Rejects unknown or empty ranges with `404 recall-not-found` and inverted physical ranges
// (`endEnd < startStart`) with `400 invalid-arguments` (`reason: "inverted-unit-range"`).
func BuildVerbatimRecallExcerpt(
	startUnitID string,
	endUnitID string,
	indexed []IndexedMessage,
	compactionView *records.CompactionViewRecord,
) (RecallResult, string, error) {
	units, _, _ := BuildLogicalUnits(indexed, compactionView)

	lookupRange := func(unitID string) (uint64, uint64, bool) {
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

	startStart, _, okS := lookupRange(startUnitID)
	_, endEnd, okE := lookupRange(endUnitID)
	if !okS || !okE {
		return RecallResult{}, "", errors.NewService("recall-not-found", 404, "", map[string]any{
			"startUnitId": startUnitID,
			"endUnitId":   endUnitID,
		})
	}
	if endEnd < startStart {
		return RecallResult{}, "", errors.NewService("invalid-arguments", 400, "", map[string]any{
			"reason":      "inverted-unit-range",
			"startUnitId": startUnitID,
			"endUnitId":   endUnitID,
		})
	}

	type idxMsg struct {
		idx uint64
		msg map[string]any
	}
	matched := make([]idxMsg, 0, len(indexed))
	for _, im := range indexed {
		if im.Message == nil {
			continue
		}
		idx := msgIndexOf(im)
		if idx >= startStart && idx <= endEnd {
			matched = append(matched, idxMsg{idx: idx, msg: im.Message})
		}
	}
	if len(matched) == 0 {
		return RecallResult{}, "", errors.NewService("recall-not-found", 404, "", map[string]any{
			"startUnitId": startUnitID,
			"endUnitId":   endUnitID,
		})
	}

	slices.SortFunc(matched, func(a, b idxMsg) int {
		return cmp.Compare(a.idx, b.idx)
	})
	rawSlice := make([]map[string]any, len(matched))
	for i, item := range matched {
		rawSlice[i] = item.msg
	}

	verbatim := RenderVerbatimMessages(rawSlice)
	encoded, err := util.MarshalNoEscape(verbatim)
	if err != nil {
		return RecallResult{}, "", err
	}

	return RecallResult{
		Mode:          "verbatim",
		StartUnitID:   startUnitID,
		EndUnitID:     endUnitID,
		StartMsgIndex: startStart,
		EndMsgIndex:   endEnd,
		Messages:      verbatim,
		Synthesized:   false,
	}, string(encoded), nil
}

func recallResultToMap(res RecallResult) map[string]any {
	mode := cmp.Or(res.Mode, "verbatim")
	out := map[string]any{
		"mode":          mode,
		"startUnitId":   res.StartUnitID,
		"endUnitId":     res.EndUnitID,
		"startMsgIndex": res.StartMsgIndex,
		"endMsgIndex":   res.EndMsgIndex,
		"synthesized":   res.Synthesized,
	}
	if res.Messages != nil {
		out["messages"] = res.Messages
	}
	if res.Answer != "" {
		out["answer"] = res.Answer
	}
	if res.SynthesisStatus != "" {
		out["synthesisStatus"] = res.SynthesisStatus
	}
	if res.RequestRef != "" {
		out["requestRef"] = res.RequestRef
	}
	return out
}

func buildRecallOverflowEnvelope(
	mode string,
	startUID string,
	endUID string,
	startIdx uint64,
	endIdx uint64,
	p1 string,
	totalBytes int,
	preview string,
	effectiveLimit int,
) (string, error) {
	nextOffset := len(preview)
	env := map[string]any{
		"mode":          mode,
		"startUnitId":   startUID,
		"endUnitId":     endUID,
		"startMsgIndex": startIdx,
		"endMsgIndex":   endIdx,
		"truncated":     true,
		"artifactRef":   p1,
		"totalBytes":    totalBytes,
		"nextOffset":    nextOffset,
		"preview":       preview,
		"hint": fmt.Sprintf(
			`Call read_artifact({"artifactRef":"%s","offset":%d,"limit":%d}) to read the rest.`,
			p1,
			nextOffset,
			effectiveLimit,
		),
	}
	raw, err := util.MarshalNoEscape(env)
	if err != nil {
		return "", err
	}
	return string(raw), nil
}

func utf8RuneBoundariesUpTo(s string, maxBytes int) []int {
	capHint := min(len(s), maxBytes) + 1
	if capHint < 1 {
		capHint = 1
	}
	boundaries := make([]int, 1, capHint)
	boundaries[0] = 0
	for i := 0; i < len(s); {
		_, size := utf8.DecodeRuneInString(s[i:])
		end := i + size
		if end > maxBytes {
			break
		}
		boundaries = append(boundaries, end)
		i = end
	}
	return boundaries
}

// FormatRecallReceipt persists recall evidence via `tools.StoreEvidence` (offloading large
// payloads to CAS artifacts) and bounds the returned model-visible JSON receipt strictly to
// `util.SerializedInnerJSONBytes(receipt) <= effectiveLimit`. When exceeding effectiveLimit,
// persists the full UTF-8 JSON via `tools.AddressDisplay` (`p1.<sha256>`) and returns a
// binary-searched preview envelope pointing to `read_artifact`.
func FormatRecallReceipt(
	artifactsDir string,
	sessionID string,
	callRef string,
	result RecallResult,
	effectiveLimit int,
) (string, error) {
	detailed, err := FormatRecallReceiptDetailed(artifactsDir, sessionID, callRef, result, effectiveLimit)
	if err != nil {
		return "", err
	}
	return detailed.Content, nil
}

// FormatRecallReceiptDetailed performs the same persistence and bounded projection as
// FormatRecallReceipt while also returning the persisted CallEvidence and optional CallContinuation.
func FormatRecallReceiptDetailed(
	artifactsDir string,
	sessionID string,
	callRef string,
	result RecallResult,
	effectiveLimit int,
) (RecallFormattedReceipt, error) {
	if effectiveLimit <= 0 {
		effectiveLimit = definitions.DefaultFallbackToolOutputBytes
	}
	effectiveLimit = max(effectiveLimit, definitions.MinBatchPerCallOutputBytes)

	resMap := recallResultToMap(result)
	ev, err := tools.StoreEvidence(artifactsDir, sessionID, callRef, resMap)
	if err != nil {
		return RecallFormattedReceipt{}, err
	}

	encodedBytes, err := util.MarshalNoEscape(resMap)
	if err != nil {
		return RecallFormattedReceipt{}, err
	}
	encoded := string(encodedBytes)

	if util.SerializedInnerJSONBytes(encoded) <= effectiveLimit {
		return RecallFormattedReceipt{
			Content:  encoded,
			Evidence: ev,
		}, nil
	}

	p1, digest, totalBytes, err := tools.AddressDisplay(artifactsDir, sessionID, callRef, encoded)
	if err != nil {
		return RecallFormattedReceipt{}, err
	}

	mode := cmp.Or(result.Mode, "verbatim")
	boundaries := utf8RuneBoundariesUpTo(encoded, effectiveLimit)
	lo, hi := 0, len(boundaries)
	for lo < hi {
		mid := lo + (hi-lo)/2
		end := boundaries[mid]
		envStr, encErr := buildRecallOverflowEnvelope(
			mode,
			result.StartUnitID,
			result.EndUnitID,
			result.StartMsgIndex,
			result.EndMsgIndex,
			p1,
			totalBytes,
			encoded[:end],
			effectiveLimit,
		)
		if encErr == nil && util.SerializedInnerJSONBytes(envStr) <= effectiveLimit {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	bestEnd := 0
	if lo > 0 {
		bestEnd = boundaries[lo-1]
	}
	previewStr, err := buildRecallOverflowEnvelope(
		mode,
		result.StartUnitID,
		result.EndUnitID,
		result.StartMsgIndex,
		result.EndMsgIndex,
		p1,
		totalBytes,
		encoded[:bestEnd],
		effectiveLimit,
	)
	if err != nil {
		return RecallFormattedReceipt{}, err
	}

	cont := records.CallContinuation{
		P1:     p1,
		Kind:   "projection",
		Bytes:  uint64(totalBytes),
		Digest: digest,
	}
	return RecallFormattedReceipt{
		Content:      previewStr,
		Evidence:     ev,
		Continuation: &cont,
	}, nil
}
