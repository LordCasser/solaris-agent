package rtcontext

import (
	"cmp"
	"fmt"
	"slices"
	"strings"

	"github.com/LordCasser/solaris-agent/go/v2/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/llm/projection"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/prompts"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

// CompactionSettledStatus is the closed 4-value WatchStream outcome status for compaction_settled.
type CompactionSettledStatus string

const (
	CompactionStatusCommitted CompactionSettledStatus = "committed"
	CompactionStatusNoop      CompactionSettledStatus = "noop"
	CompactionStatusCancelled CompactionSettledStatus = "cancelled"
	CompactionStatusFailed    CompactionSettledStatus = "failed"
)

// IsValid reports whether s is a valid CompactionSettledStatus.
func (s CompactionSettledStatus) IsValid() bool {
	switch s {
	case CompactionStatusCommitted, CompactionStatusNoop, CompactionStatusCancelled, CompactionStatusFailed:
		return true
	default:
		return false
	}
}

// CompactionPlanSchema returns the canonical selective compaction JSON Schema strictly
// compliant with OpenAI Structured Outputs (`strict: true`):
//   - Both root and span objects set `additionalProperties: false` and list ALL keys in `required`;
//   - `summary` uses `["string", "null"]`;
//   - `preservedRefs` uses `anyOf: [{type: "array", items: {type: "string"}}, {type: "null"}]`.
func CompactionPlanSchema() map[string]any {
	return map[string]any{
		"type":                 "object",
		"additionalProperties": false,
		"required":             []any{"spans"},
		"properties": map[string]any{
			"spans": map[string]any{
				"type": "array",
				"items": map[string]any{
					"type":                 "object",
					"additionalProperties": false,
					"required": []any{
						"action",
						"startUnitId",
						"endUnitId",
						"summary",
						"preservedRefs",
					},
					"properties": map[string]any{
						"action": map[string]any{
							"type": "string",
							"enum": []any{"keep", "compact"},
						},
						"startUnitId": map[string]any{"type": "string"},
						"endUnitId":   map[string]any{"type": "string"},
						"summary":     map[string]any{"type": []any{"string", "null"}},
						"preservedRefs": map[string]any{
							"anyOf": []any{
								map[string]any{
									"type":  "array",
									"items": map[string]any{"type": "string"},
								},
								map[string]any{"type": "null"},
							},
						},
					},
				},
			},
		},
	}
}

// DefaultCompactionMaxOutputTokens computes the default output token ceiling for
// `purpose == "compaction"` when neither manual nor profile compaction.maxOutputTokens is set:
//
//	min(32_768, entry.maxOutputTokens, max(1_024, entry.contextTokens / 4))
//
// Never hard-locks to 4,096 and never inherits the main conversation's reasoning effort.
func DefaultCompactionMaxOutputTokens(entry map[string]any) uint64 {
	entryMax := EntryMaxOutputTokens(entry)
	ctxTokens := EntryContextTokens(entry)
	quarterCtx := max(uint64(1_024), ctxTokens/4)
	return max(uint64(1), min(uint64(32_768), entryMax, quarterCtx))
}

// FindLongestFittingPrefix performs an O(log N) binary search to find the largest prefix length k
// (`0 <= k <= len(units)`) such that `estimateFn(units[:k]) <= budgetTokens`.
//
// Fast-paths when the entire slice fits (1 call). Returns `0, nil` when `len(units) == 0` OR when
// even `[u_1]` exceeds `budgetTokens` (caller emits `compaction_settled(failed, "compaction-input-too-large")`
// with zero model calls).
func FindLongestFittingPrefix(
	units []ContextUnit,
	budgetTokens uint64,
	estimateFn func(prefix []ContextUnit) (uint64, error),
) (int, error) {
	if len(units) == 0 {
		return 0, nil
	}
	if estimateFn == nil {
		return 0, errors.NewService("invalid-arguments", 400, "estimateFn is required", nil)
	}

	fullEst, err := estimateFn(units)
	if err != nil {
		return 0, err
	}
	if fullEst <= budgetTokens {
		return len(units), nil
	}
	if len(units) == 1 {
		return 0, nil
	}

	firstEst, err := estimateFn(units[:1])
	if err != nil {
		return 0, err
	}
	if firstEst > budgetTokens {
		return 0, nil
	}

	bestK := 1
	lo := 2
	hi := len(units) - 1
	for lo <= hi {
		mid := lo + (hi-lo)/2
		est, err := estimateFn(units[:mid])
		if err != nil {
			return 0, err
		}
		if est <= budgetTokens {
			bestK = mid
			lo = mid + 1
		} else {
			hi = mid - 1
		}
	}
	return bestK, nil
}

func unitPreview(u ContextUnit) string {
	if u.Kind == UnitKindCompaction {
		s := strings.ReplaceAll(u.Summary, "\n", " ")
		return util.TruncateUTF8Codepoints(s, 160)
	}
	parts := make([]string, 0, len(u.Messages))
	for _, im := range u.Messages {
		m := im.Message
		if m == nil {
			continue
		}
		role := projection.StringField(m, "role")
		if role == "" {
			role = "?"
		}
		if role == "assistant" {
			if tcs := projection.MapSlice(m["toolCalls"]); len(tcs) > 0 {
				names := make([]string, len(tcs))
				for i, tc := range tcs {
					n := projection.StringField(tc, "name")
					if n == "" {
						n = "?"
					}
					names[i] = n
				}
				parts = append(parts, fmt.Sprintf("assistant[tools:%s]", strings.Join(names, ",")))
				continue
			}
		}
		snip := strings.ReplaceAll(util.TruncateUTF8Codepoints(projection.StringField(m, "content"), 80), "\n", " ")
		if role == "event" {
			if ev := projection.StringField(m, "event"); ev != "" {
				parts = append(parts, fmt.Sprintf("event(%s):%s", ev, snip))
				continue
			}
		}
		parts = append(parts, fmt.Sprintf("%s:%s", role, snip))
	}
	return util.TruncateUTF8Codepoints(strings.Join(parts, " | "), 180)
}

// FormatCompactionDirective builds the sideband directive prompt combining the embedded selective
// compaction instructions, optional custom guidance and focus, and the ordered closed unit catalog.
func FormatCompactionDirective(units []ContextUnit, customPrompt, focus string) string {
	lines := []string{prompts.SelectivePlan()}
	if cp := strings.TrimSpace(customPrompt); cp != "" {
		lines = append(lines, "<custom_compaction_guidance>\n"+cp+"\n</custom_compaction_guidance>")
	}
	if f := strings.TrimSpace(focus); f != "" {
		lines = append(lines, "<compaction_focus>\n"+f+"\n</compaction_focus>")
	}
	lines = append(lines, "<context_units>")
	for _, u := range units {
		tok := u.EstimatedTokens
		if tok == 0 && len(u.Messages) > 0 {
			tok = EstimateMessagesTokens(rawMessagesFromIndexed(u.Messages))
		}
		lines = append(lines, fmt.Sprintf("- %s [%s, ~%d tok]: %s", u.UnitID, u.Kind, tok, unitPreview(u)))
	}
	lines = append(lines, "</context_units>")
	firstID, lastID := "", ""
	if len(units) > 0 {
		firstID = units[0].UnitID
		lastID = units[len(units)-1].UnitID
	}
	lines = append(lines, fmt.Sprintf(
		"Return JSON matching the CompactionPlanSchema covering EVERY unit contiguously from %s to %s.",
		firstID,
		lastID,
	))
	return strings.Join(lines, "\n")
}

// CompactionMaterializeOptions supplies optional metadata for MaterializeCompactionPlanWithContext.
type CompactionMaterializeOptions struct {
	ConversationID string
	BranchID       string
	ParentView     *records.CompactionViewRecord
	// RawMessages optionally supplies the underlying raw branch messages so projected
	// `<compacted_context>` anchors compute exact `<unit_spine>` lines and net token reduction
	// identically across single- and multi-generation compaction.
	RawMessages []map[string]any
	// SpineMaxBytes overrides the `<unit_spine>` byte ceiling (nil defaults to DefaultRecallSpineMaxBytes;
	// explicit pointer to 0 disables `<unit_spine>`).
	SpineMaxBytes *int
	// IsPrefix indicates prefix was truncated below the full snapshot unit list; when true,
	// any trailing already-compacted entries from ParentView beyond prefix's end are preserved.
	IsPrefix          bool
	SnapshotSeq       uint64
	CreatedAt         string
	SkipNetTokenCheck bool
}

// MaterializedCompactionPlan is the validated compaction view paired with its transient
// `compacted_context_anchor` `role: "event"` message(s) and projected prefix messages.
type MaterializedCompactionPlan struct {
	View           records.CompactionViewRecord
	AnchorMessages []map[string]any
	Projected      []map[string]any
	BeforeTokens   uint64
	AfterTokens    uint64
}

func planValidationErr(code string) error {
	return errors.NewService(code, 400, "", nil)
}

func sortUnitRanges(ranges []records.CompactionUnitRange) {
	slices.SortFunc(ranges, func(a, b records.CompactionUnitRange) int {
		if c := cmp.Compare(a.StartMsgIndex, b.StartMsgIndex); c != 0 {
			return c
		}
		if c := cmp.Compare(a.EndMsgIndex, b.EndMsgIndex); c != 0 {
			return c
		}
		return cmp.Compare(a.UnitID, b.UnitID)
	})
}

// collectSpanLeafAndSummaryRanges extracts strictly leaf `u_<N>` ranges (sorted ascending by
// StartMsgIndex) and optional absorbed ancestor `c_<N>` summary ranges from spanUnits.
func collectSpanLeafAndSummaryRanges(spanUnits []ContextUnit, currentSummaryID string) (leafRanges []records.CompactionUnitRange, summaryRanges []records.CompactionUnitRange) {
	seenLeaf := make(map[string]struct{}, len(spanUnits))
	seenSum := make(map[string]struct{})
	addLeaf := func(ur records.CompactionUnitRange) {
		if ur.UnitID == "" {
			return
		}
		if _, dup := seenLeaf[ur.UnitID]; dup {
			return
		}
		seenLeaf[ur.UnitID] = struct{}{}
		leafRanges = append(leafRanges, ur)
	}
	addSum := func(sr records.CompactionUnitRange) {
		if sr.UnitID == "" || sr.UnitID == currentSummaryID {
			return
		}
		if _, dup := seenSum[sr.UnitID]; dup {
			return
		}
		seenSum[sr.UnitID] = struct{}{}
		summaryRanges = append(summaryRanges, sr)
	}

	for _, u := range spanUnits {
		if u.Kind == UnitKindCompaction {
			sid := cmp.Or(u.SummaryID, u.UnitID)
			addSum(records.CompactionUnitRange{
				UnitID:        sid,
				StartMsgIndex: u.StartMsgIndex,
				EndMsgIndex:   u.EndMsgIndex,
			})
			for _, sr := range u.SummaryRanges {
				addSum(sr)
			}
			if len(u.LeafUnitRanges) > 0 {
				for _, lr := range u.LeafUnitRanges {
					addLeaf(lr)
				}
			} else {
				for rid, rng := range u.UnitRanges {
					if _, isLeaf := ParseUnitOrdinal(rid); isLeaf {
						addLeaf(records.CompactionUnitRange{
							UnitID:        rid,
							StartMsgIndex: rng[0],
							EndMsgIndex:   rng[1],
						})
					} else if _, isSum := ParseSummaryOrdinal(rid); isSum {
						addSum(records.CompactionUnitRange{
							UnitID:        rid,
							StartMsgIndex: rng[0],
							EndMsgIndex:   rng[1],
						})
					}
				}
			}
		} else {
			addLeaf(records.CompactionUnitRange{
				UnitID:        u.UnitID,
				StartMsgIndex: u.StartMsgIndex,
				EndMsgIndex:   u.EndMsgIndex,
			})
		}
	}

	sortUnitRanges(leafRanges)
	if len(summaryRanges) > 0 {
		sortUnitRanges(summaryRanges)
	} else {
		summaryRanges = nil
	}
	return leafRanges, summaryRanges
}

// ValidateAndMaterializeCompactionPlanForPrefix validates planRaw strictly against prefix `[u_1..u_k]`,
// anchors `CoveredThroughSeq` strictly to `u_k.EndSeq`, verifies contiguous full coverage, at least
// one `compact` span, and strict net token reduction, and materializes a compact
// `records.CompactionViewRecord` plus transient `compacted_context_anchor` `role: "event"` message(s).
func ValidateAndMaterializeCompactionPlanForPrefix(
	planRaw any,
	prefix []ContextUnit,
) (*MaterializedCompactionPlan, error) {
	return MaterializeCompactionPlanWithContext(planRaw, prefix, CompactionMaterializeOptions{})
}

// MaterializeCompactionPlanWithContext performs full plan validation and materialization with
// explicit conversation, branch, parent-view, and prefix-truncation metadata.
func MaterializeCompactionPlanWithContext(
	planRaw any,
	prefix []ContextUnit,
	opts CompactionMaterializeOptions,
) (*MaterializedCompactionPlan, error) {
	if len(prefix) == 0 {
		return nil, planValidationErr("no-units")
	}

	planObj, ok := planRaw.(map[string]any)
	if !ok || planObj == nil {
		return nil, planValidationErr("invalid-spans")
	}
	for k := range planObj {
		if k != "spans" {
			return nil, planValidationErr("invalid-spans")
		}
	}
	spans := projection.MapSlice(planObj["spans"])
	if len(spans) == 0 {
		return nil, planValidationErr("invalid-spans")
	}

	// Verify raw spans array did not contain non-object entries.
	if rawArr, ok := planObj["spans"].([]any); ok && len(rawArr) != len(spans) {
		return nil, planValidationErr("invalid-spans")
	}

	idToPos := make(map[string]int, len(prefix))
	var maxUnitOrd, maxSumOrd uint64
	if opts.ParentView != nil {
		if opts.ParentView.NextUnitOrdinal != nil && *opts.ParentView.NextUnitOrdinal > 1 {
			maxUnitOrd = max(maxUnitOrd, *opts.ParentView.NextUnitOrdinal-1)
		}
		if opts.ParentView.NextSummaryOrdinal != nil && *opts.ParentView.NextSummaryOrdinal > 1 {
			maxSumOrd = max(maxSumOrd, *opts.ParentView.NextSummaryOrdinal-1)
		}
	}
	for i, u := range prefix {
		idToPos[u.UnitID] = i
		if ord, ok := ParseUnitOrdinal(u.UnitID); ok {
			maxUnitOrd = max(maxUnitOrd, ord)
		}
		if ord, ok := ParseSummaryOrdinal(u.UnitID); ok {
			maxSumOrd = max(maxSumOrd, ord)
		}
		for rid := range u.UnitRanges {
			if ord, ok := ParseUnitOrdinal(rid); ok {
				maxUnitOrd = max(maxUnitOrd, ord)
			}
			if ord, ok := ParseSummaryOrdinal(rid); ok {
				maxSumOrd = max(maxSumOrd, ord)
			}
		}
	}
	nextUnitOrd := maxUnitOrd + 1
	nextSumOrd := maxSumOrd + 1

	spineMaxBytes := definitions.DefaultRecallSpineMaxBytes
	if opts.SpineMaxBytes != nil {
		spineMaxBytes = max(0, *opts.SpineMaxBytes)
	}

	// Build raw message lookup map for deterministic `<unit_spine>` anchor projection & afterTokens.
	rawByIdx := make(map[uint64]map[string]any, len(opts.RawMessages)+len(prefix))
	for _, u := range prefix {
		if u.Kind == UnitKindCompaction {
			continue
		}
		for _, im := range u.Messages {
			if im.Message != nil {
				rawByIdx[msgIndexOf(im)] = im.Message
			}
		}
	}
	for _, m := range opts.RawMessages {
		if m == nil {
			continue
		}
		if idx, ok := util.ParseSafeNonNegInt(m["index"]); ok {
			rawByIdx[idx] = m
		}
	}

	cursor := 0
	hasCompact := false
	entries := make([]records.CompactionViewEntry, 0, len(spans))
	anchorMessages := make([]map[string]any, 0)
	projectedMessages := make([]map[string]any, 0)

	for _, span := range spans {
		for k := range span {
			switch k {
			case "action", "startUnitId", "endUnitId", "summary", "preservedRefs":
			default:
				return nil, planValidationErr("invalid-spans")
			}
		}
		action, ok := span["action"].(string)
		if !ok || (action != "keep" && action != "compact") {
			return nil, planValidationErr("invalid-span-action")
		}
		startID, okS := span["startUnitId"].(string)
		endID, okE := span["endUnitId"].(string)
		if !okS || !okE {
			return nil, planValidationErr("unknown-unit-id")
		}
		sPos, existsS := idToPos[startID]
		ePos, existsE := idToPos[endID]
		if !existsS || !existsE {
			return nil, planValidationErr("unknown-unit-id")
		}
		if sPos != cursor || ePos < sPos {
			return nil, planValidationErr("non-contiguous-or-overlapping-span")
		}

		sliceUnits := prefix[sPos : ePos+1]
		sMsg := sliceUnits[0].StartMsgIndex
		eMsg := sliceUnits[len(sliceUnits)-1].EndMsgIndex

		switch action {
		case "keep":
			if rawSum, exists := span["summary"]; exists && rawSum != nil {
				if _, isStr := rawSum.(string); !isStr {
					return nil, planValidationErr("invalid-spans")
				}
			}
			if rawRefs, exists := span["preservedRefs"]; exists && rawRefs != nil {
				if _, ok := strictStringArray(rawRefs); !ok {
					return nil, planValidationErr("invalid-spans")
				}
			}

			var run []ContextUnit
			flushRun := func() {
				if len(run) == 0 {
					return
				}
				ranges := make([]records.CompactionUnitRange, len(run))
				for i, u := range run {
					ranges[i] = records.CompactionUnitRange{
						UnitID:        u.UnitID,
						StartMsgIndex: u.StartMsgIndex,
						EndMsgIndex:   u.EndMsgIndex,
					}
				}
				sortUnitRanges(ranges)
				entries = append(entries, records.CompactionViewEntry{
					Kind:          "keep",
					StartUnitID:   run[0].UnitID,
					EndUnitID:     run[len(run)-1].UnitID,
					StartMsgIndex: run[0].StartMsgIndex,
					EndMsgIndex:   run[len(run)-1].EndMsgIndex,
					UnitRanges:    ranges,
				})
				run = nil
			}

			for _, u := range sliceUnits {
				if u.Kind == UnitKindCompaction {
					flushRun()
					sid := cmp.Or(u.SummaryID, u.UnitID)
					fromID := cmp.Or(u.StartUnitID, u.UnitID)
					toID := cmp.Or(u.EndUnitID, u.UnitID)
					leafRanges, sumRanges := collectSpanLeafAndSummaryRanges([]ContextUnit{u}, sid)
					keptEntry := records.CompactionViewEntry{
						Kind:          "compact",
						SummaryID:     sid,
						StartUnitID:   fromID,
						EndUnitID:     toID,
						StartMsgIndex: u.StartMsgIndex,
						EndMsgIndex:   u.EndMsgIndex,
						Summary:       u.Summary,
						PreservedRefs: slices.Clone(u.PreservedRefs),
						UnitRanges:    leafRanges,
						SummaryRanges: sumRanges,
					}
					entries = append(entries, keptEntry)
					projectedMessages = append(projectedMessages, BuildCompactedContextAnchorEventIndexed(keptEntry, rawByIdx, spineMaxBytes))
				} else {
					run = append(run, u)
					projectedMessages = append(projectedMessages, rawMessagesFromIndexed(u.Messages)...)
				}
			}
			flushRun()

		case "compact":
			hasCompact = true
			rawSum, ok := span["summary"].(string)
			if !ok {
				return nil, planValidationErr("empty-compact-summary")
			}
			summary := strings.TrimSpace(rawSum)
			if summary == "" {
				return nil, planValidationErr("empty-compact-summary")
			}
			var preserved []string
			if rawRefs, exists := span["preservedRefs"]; exists && rawRefs != nil {
				arr, ok := strictStringArray(rawRefs)
				if !ok {
					return nil, planValidationErr("invalid-spans")
				}
				if len(arr) > 0 {
					preserved = arr
				}
			}
			summaryID := fmt.Sprintf("c_%d", nextSumOrd)
			nextSumOrd++
			leafRanges, sumRanges := collectSpanLeafAndSummaryRanges(sliceUnits, summaryID)
			startLeafID := sliceUnits[0].UnitID
			endLeafID := sliceUnits[len(sliceUnits)-1].UnitID
			if len(leafRanges) > 0 {
				startLeafID = leafRanges[0].UnitID
				endLeafID = leafRanges[len(leafRanges)-1].UnitID
			}
			compactEntry := records.CompactionViewEntry{
				Kind:          "compact",
				SummaryID:     summaryID,
				StartUnitID:   startLeafID,
				EndUnitID:     endLeafID,
				StartMsgIndex: sMsg,
				EndMsgIndex:   eMsg,
				Summary:       summary,
				PreservedRefs: preserved,
				UnitRanges:    leafRanges,
				SummaryRanges: sumRanges,
			}
			entries = append(entries, compactEntry)
			anchor := BuildCompactedContextAnchorEventIndexed(compactEntry, rawByIdx, spineMaxBytes)
			anchorMessages = append(anchorMessages, anchor)
			projectedMessages = append(projectedMessages, anchor)
		}

		cursor = ePos + 1
	}

	if cursor != len(prefix) {
		return nil, planValidationErr("incomplete-partition")
	}
	if !hasCompact {
		return nil, planValidationErr("no-compact-span")
	}

	beforeMsgs := make([]map[string]any, 0, len(prefix))
	for _, u := range prefix {
		beforeMsgs = append(beforeMsgs, rawMessagesFromIndexed(u.Messages)...)
	}
	beforeTokens := EstimateMessagesTokens(beforeMsgs)
	afterTokens := EstimateMessagesTokens(projectedMessages)
	if !opts.SkipNetTokenCheck && afterTokens >= beforeTokens {
		return nil, planValidationErr("no-net-token-reduction")
	}

	lastUnit := prefix[len(prefix)-1]
	coveredThroughMsgIndex := lastUnit.EndMsgIndex
	// Anchor CoveredThroughSeq strictly to u_k.EndSeq (falling back to SnapshotSeq only when EndSeq == 0).
	coveredThroughSeq := lastUnit.EndSeq
	if coveredThroughSeq == 0 {
		coveredThroughSeq = opts.SnapshotSeq
	}

	if opts.IsPrefix && opts.ParentView != nil {
		for _, trailing := range opts.ParentView.Entries {
			if trailing.StartMsgIndex > coveredThroughMsgIndex {
				entries = append(entries, trailing)
				coveredThroughMsgIndex = max(coveredThroughMsgIndex, trailing.EndMsgIndex)
			}
		}
		coveredThroughSeq = max(coveredThroughSeq, opts.ParentView.CoveredThroughSeq)
	}

	var parentViewID *string
	if opts.ParentView != nil && opts.ParentView.ViewID != "" {
		pid := opts.ParentView.ViewID
		parentViewID = &pid
	}
	createdAt := opts.CreatedAt
	if createdAt == "" {
		createdAt = util.NowISO()
	}
	nu := nextUnitOrd
	nc := nextSumOrd

	view := records.CompactionViewRecord{
		ViewID:                 util.NewID("cv_"),
		ConversationID:         opts.ConversationID,
		BranchID:               opts.BranchID,
		CoveredThroughSeq:      coveredThroughSeq,
		CoveredThroughMsgIndex: coveredThroughMsgIndex,
		ParentViewID:           parentViewID,
		Entries:                entries,
		NextUnitOrdinal:        &nu,
		NextSummaryOrdinal:     &nc,
		BeforeTokens:           beforeTokens,
		AfterTokens:            afterTokens,
		CreatedAt:              createdAt,
	}

	return &MaterializedCompactionPlan{
		View:           view,
		AnchorMessages: anchorMessages,
		Projected:      projectedMessages,
		BeforeTokens:   beforeTokens,
		AfterTokens:    afterTokens,
	}, nil
}

func strictStringArray(raw any) ([]string, bool) {
	switch list := raw.(type) {
	case []string:
		return slices.Clone(list), true
	case []any:
		out := make([]string, len(list))
		for i, item := range list {
			s, ok := item.(string)
			if !ok {
				return nil, false
			}
			out[i] = s
		}
		return out, true
	default:
		return nil, false
	}
}
