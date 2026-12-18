package records

import (
	"cmp"
	"math/big"
	"slices"
	"unicode/utf8"

	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

// UsageQuery filters `usage-statistics@1.0.0` projections by optional conversationId, turnId, or purpose.
type UsageQuery struct {
	ConversationID string `json:"conversationId,omitempty"`
	TurnID         string `json:"turnId,omitempty"`
	Purpose        string `json:"purpose,omitempty"`
}

// UsageSnapshotMeta records the journal commit sequence at which a UsageReport was projected.
type UsageSnapshotMeta struct {
	CommitSeq uint64 `json:"commitSeq"`
}

// UsageMetric is the per-dimension aggregate for one token field (`observed` is nil when unreported across >0 attempts).
type UsageMetric struct {
	Observed         *uint64 `json:"observed"`
	ReportedAttempts uint64  `json:"reportedAttempts"`
	FinalAttempts    uint64  `json:"finalAttempts"`
}

// UsageTokens aggregates the 5 token dimensions and exact Total (non-nil iff IncompleteAttempts == 0).
type UsageTokens struct {
	Input      UsageMetric `json:"input"`
	Output     UsageMetric `json:"output"`
	CacheRead  UsageMetric `json:"cacheRead"`
	CacheWrite UsageMetric `json:"cacheWrite"`
	Reasoning  UsageMetric `json:"reasoning"`
	Total      *uint64     `json:"total"`
}

// UsageCache is the 7-field cache hit rate and coverage projection (`usage-statistics@1.0.0`).
type UsageCache struct {
	EligibleAttempts    uint64   `json:"eligibleAttempts"`
	EligibleInputTokens uint64   `json:"eligibleInputTokens"`
	HitTokens           uint64   `json:"hitTokens"`
	HitRate             *float64 `json:"hitRate"`
	AttemptCoverage     *float64 `json:"attemptCoverage"`
	InputCoverage       *float64 `json:"inputCoverage"`
	NonReadInputTokens  *uint64  `json:"nonReadInputTokens"`
}

// UsageTotals is the core usage bucket shared by Totals, ByModel, ByPurpose, and ByConversation.
type UsageTotals struct {
	Attempts           uint64      `json:"attempts"`
	IncompleteAttempts uint64      `json:"incompleteAttempts"`
	Tokens             UsageTokens `json:"tokens"`
	Cache              UsageCache  `json:"cache"`
}

// UsageModelGroup aggregates usage for one frozen catalog `<providerId>/<modelId>`.
type UsageModelGroup struct {
	Model string      `json:"model"`
	Usage UsageTotals `json:"usage"`
}

// UsagePurposeGroup aggregates usage for one frozen request purpose.
type UsagePurposeGroup struct {
	Purpose string      `json:"purpose"`
	Usage   UsageTotals `json:"usage"`
}

// UsageConversationGroup aggregates usage for one conversationId.
type UsageConversationGroup struct {
	ConversationID string      `json:"conversationId"`
	Usage          UsageTotals `json:"usage"`
}

// UsageReport is the canonical `usage-statistics@1.0.0` projection returned by Session.Usage / SessionInspector.Usage.
type UsageReport struct {
	Scope          UsageQuery               `json:"scope"`
	Snapshot       UsageSnapshotMeta        `json:"snapshot"`
	Totals         UsageTotals              `json:"totals"`
	ByModel        []UsageModelGroup        `json:"byModel"`
	ByPurpose      []UsagePurposeGroup      `json:"byPurpose"`
	ByConversation []UsageConversationGroup `json:"byConversation"`
}

type attemptIdentity struct {
	requestRef string
	number     uint64
}

func corruptSessionErr() error {
	return errors.NewService("corrupt-session", 503, "", nil)
}

func usageOverflowErr() error {
	return errors.NewService("usage-overflow", 503, "", nil)
}

func isSuffixedAttemptKey(key string) bool {
	_, _, hasSuffix, ok := ParseAttemptKey(key)
	return ok && hasSuffix
}

func attemptsConflict(a, b *AttemptMeta) bool {
	if a.Digest != "" && b.Digest != "" {
		return a.Digest != b.Digest
	}
	return a.Status != b.Status ||
		!a.Usage.EqualDimensions(b.Usage) ||
		!slices.Equal(a.FinalFields, b.FinalFields) ||
		a.Model != b.Model ||
		a.Purpose != b.Purpose ||
		a.ConversationID != b.ConversationID ||
		a.TurnID != b.TurnID
}

// UniqueAttemptForms resolves unique authoritative attempt forms grouped by `(requestRef, number)`.
//
//   - Rejects any malformed attempt, invalid status, out-of-range usage value, or finalField naming an
//     absent usage dimension with `503 corrupt-session`.
//   - When both legacy (`attempt:<ref>`) and suffixed (`attempt:<ref>:<num>`) forms exist for the same
//     `(requestRef, number)`, the suffixed form wins; if two non-pending forms disagree, returns `503 corrupt-session`.
func UniqueAttemptForms(attempts []*AttemptMeta) ([]*AttemptMeta, error) {
	groups := make(map[attemptIdentity][]*AttemptMeta, len(attempts))
	order := make([]attemptIdentity, 0, len(attempts))

	for _, att := range attempts {
		if att == nil || att.Malformed || att.Number < 1 || att.RequestRef == "" || !slices.Contains(AttemptStatuses, att.Status) {
			return nil, corruptSessionErr()
		}
		for _, field := range UsageFields {
			if val, ok := att.Usage.Get(field); ok && val > util.MaxSafeInt {
				return nil, corruptSessionErr()
			}
		}
		for _, field := range att.FinalFields {
			if !slices.Contains(UsageFields, field) {
				return nil, corruptSessionErr()
			}
			if _, ok := att.Usage.Get(field); !ok {
				return nil, corruptSessionErr()
			}
		}
		id := attemptIdentity{requestRef: att.RequestRef, number: att.Number}
		if _, exists := groups[id]; !exists {
			order = append(order, id)
		}
		groups[id] = append(groups[id], att)
	}

	slices.SortFunc(order, func(a, b attemptIdentity) int {
		if c := compareUnicodeScalars(a.requestRef, b.requestRef); c != 0 {
			return c
		}
		return cmp.Compare(a.number, b.number)
	})

	out := make([]*AttemptMeta, 0, len(order))
	for _, id := range order {
		group := groups[id]
		chosen := group[0]
		for _, cand := range group {
			if isSuffixedAttemptKey(cand.Key) {
				chosen = cand
				break
			}
		}
		for _, other := range group {
			if other == chosen {
				continue
			}
			if chosen.Status == "pending" || other.Status == "pending" {
				continue
			}
			if attemptsConflict(chosen, other) {
				return nil, corruptSessionErr()
			}
		}
		out = append(out, chosen)
	}
	return out, nil
}

type usageRow struct {
	conversationID string
	turnID         string
	model          string
	purpose        string
	usage          UsageSnapshot
	finalFields    []string
}

func (r *usageRow) isFinal(field string) bool {
	return slices.Contains(r.finalFields, field)
}

func extractUsageRows(attempts []*AttemptMeta, requests map[string]*RequestMeta) ([]usageRow, error) {
	unique, err := UniqueAttemptForms(attempts)
	if err != nil {
		return nil, err
	}
	rows := make([]usageRow, 0, len(unique))
	for _, att := range unique {
		var req *RequestMeta
		if requests != nil {
			req = requests[RequestKey(att.RequestRef)]
		}
		model := att.Model
		if model == "" && req != nil {
			model = req.Model
		}
		if model == "" {
			return nil, corruptSessionErr()
		}
		purpose := att.Purpose
		if purpose == "" && req != nil {
			purpose = req.Purpose
		}
		if purpose == "" {
			return nil, corruptSessionErr()
		}
		cid := att.ConversationID
		if cid == "" && req != nil {
			cid = req.ConversationID
		}
		tid := att.TurnID
		if tid == "" && req != nil {
			tid = req.TurnID
		}
		rows = append(rows, usageRow{
			conversationID: cid,
			turnID:         tid,
			model:          model,
			purpose:        purpose,
			usage:          att.Usage,
			finalFields:    att.FinalFields,
		})
	}
	return rows, nil
}

func metricOf(rows []*usageRow, field string) (UsageMetric, error) {
	var reportedCount uint64
	var finalCount uint64
	var sum uint64
	for _, row := range rows {
		if v, ok := row.usage.Get(field); ok {
			var err error
			sum, err = util.CheckedAddSafeInt(sum, v)
			if err != nil {
				return UsageMetric{}, err
			}
			reportedCount++
		}
		if row.isFinal(field) {
			finalCount++
		}
	}
	var observed *uint64
	if reportedCount > 0 || len(rows) == 0 {
		v := sum
		observed = &v
	}
	return UsageMetric{
		Observed:         observed,
		ReportedAttempts: reportedCount,
		FinalAttempts:    finalCount,
	}, nil
}

func aggregateRows(rows []*usageRow) (UsageTotals, error) {
	attempts := uint64(len(rows))
	var incomplete uint64
	for _, r := range rows {
		if !(r.isFinal("input") && r.isFinal("output")) {
			incomplete++
		}
	}

	input, err := metricOf(rows, "input")
	if err != nil {
		return UsageTotals{}, err
	}
	output, err := metricOf(rows, "output")
	if err != nil {
		return UsageTotals{}, err
	}
	cacheRead, err := metricOf(rows, "cacheRead")
	if err != nil {
		return UsageTotals{}, err
	}
	cacheWrite, err := metricOf(rows, "cacheWrite")
	if err != nil {
		return UsageTotals{}, err
	}
	reasoning, err := metricOf(rows, "reasoning")
	if err != nil {
		return UsageTotals{}, err
	}

	var total *uint64
	if incomplete == 0 {
		var inVal, outVal uint64
		if input.Observed != nil {
			inVal = *input.Observed
		}
		if output.Observed != nil {
			outVal = *output.Observed
		}
		t, err := util.CheckedAddSafeInt(inVal, outVal)
		if err != nil {
			return UsageTotals{}, err
		}
		total = &t
	}

	var eligibleAttempts uint64
	var eligibleInputTokens uint64
	var hitTokens uint64
	for _, r := range rows {
		if r.isFinal("input") && r.isFinal("cacheRead") {
			eligibleAttempts++
			inVal, _ := r.usage.Get("input")
			crVal, _ := r.usage.Get("cacheRead")
			eligibleInputTokens, err = util.CheckedAddSafeInt(eligibleInputTokens, inVal)
			if err != nil {
				return UsageTotals{}, err
			}
			hitTokens, err = util.CheckedAddSafeInt(hitTokens, crVal)
			if err != nil {
				return UsageTotals{}, err
			}
		}
	}

	everyInput := input.FinalAttempts == attempts
	everyRead := cacheRead.FinalAttempts == attempts

	var hitRate *float64
	if eligibleInputTokens > 0 {
		v := float64(hitTokens) / float64(eligibleInputTokens)
		hitRate = &v
	}
	var attemptCoverage *float64
	if attempts > 0 {
		v := float64(eligibleAttempts) / float64(attempts)
		attemptCoverage = &v
	}
	var inputCoverage *float64
	if everyInput && input.Observed != nil && *input.Observed > 0 {
		v := float64(eligibleInputTokens) / float64(*input.Observed)
		inputCoverage = &v
	}
	var nonReadInputTokens *uint64
	if everyInput && everyRead {
		sum := new(big.Int)
		diff := new(big.Int)
		for _, r := range rows {
			inVal, _ := r.usage.Get("input")
			crVal, _ := r.usage.Get("cacheRead")
			diff.SetUint64(inVal)
			diff.Sub(diff, new(big.Int).SetUint64(crVal))
			sum.Add(sum, diff)
		}
		if sum.Sign() < 0 || !sum.IsUint64() || sum.Uint64() > util.MaxSafeInt {
			return UsageTotals{}, usageOverflowErr()
		}
		v := sum.Uint64()
		nonReadInputTokens = &v
	}

	return UsageTotals{
		Attempts:           attempts,
		IncompleteAttempts: incomplete,
		Tokens: UsageTokens{
			Input:      input,
			Output:     output,
			CacheRead:  cacheRead,
			CacheWrite: cacheWrite,
			Reasoning:  reasoning,
			Total:      total,
		},
		Cache: UsageCache{
			EligibleAttempts:    eligibleAttempts,
			EligibleInputTokens: eligibleInputTokens,
			HitTokens:           hitTokens,
			HitRate:             hitRate,
			AttemptCoverage:     attemptCoverage,
			InputCoverage:       inputCoverage,
			NonReadInputTokens:  nonReadInputTokens,
		},
	}, nil
}

// ProjectUsageFromAttempts computes the `usage-statistics@1.0.0` report across all physical attempts
// matching query, with group slices sorted by true Unicode scalar code points.
func ProjectUsageFromAttempts(
	attempts []*AttemptMeta,
	requests map[string]*RequestMeta,
	query UsageQuery,
	commitSeq uint64,
) (*UsageReport, error) {
	allRows, err := extractUsageRows(attempts, requests)
	if err != nil {
		return nil, err
	}
	filtered := make([]*usageRow, 0, len(allRows))
	for i := range allRows {
		row := &allRows[i]
		if query.ConversationID != "" && row.conversationID != query.ConversationID {
			continue
		}
		if query.TurnID != "" && row.turnID != query.TurnID {
			continue
		}
		if query.Purpose != "" && row.purpose != query.Purpose {
			continue
		}
		filtered = append(filtered, row)
	}

	byModelMap := make(map[string][]*usageRow)
	byPurposeMap := make(map[string][]*usageRow)
	byConvMap := make(map[string][]*usageRow)
	for _, row := range filtered {
		byModelMap[row.model] = append(byModelMap[row.model], row)
		byPurposeMap[row.purpose] = append(byPurposeMap[row.purpose], row)
		if row.conversationID != "" {
			byConvMap[row.conversationID] = append(byConvMap[row.conversationID], row)
		}
	}

	totals, err := aggregateRows(filtered)
	if err != nil {
		return nil, err
	}

	modelKeys := sortedUnicodeKeys(byModelMap)
	byModel := make([]UsageModelGroup, 0, len(modelKeys))
	for _, k := range modelKeys {
		agg, err := aggregateRows(byModelMap[k])
		if err != nil {
			return nil, err
		}
		byModel = append(byModel, UsageModelGroup{Model: k, Usage: agg})
	}

	purposeKeys := sortedUnicodeKeys(byPurposeMap)
	byPurpose := make([]UsagePurposeGroup, 0, len(purposeKeys))
	for _, k := range purposeKeys {
		agg, err := aggregateRows(byPurposeMap[k])
		if err != nil {
			return nil, err
		}
		byPurpose = append(byPurpose, UsagePurposeGroup{Purpose: k, Usage: agg})
	}

	convKeys := sortedUnicodeKeys(byConvMap)
	byConv := make([]UsageConversationGroup, 0, len(convKeys))
	for _, k := range convKeys {
		agg, err := aggregateRows(byConvMap[k])
		if err != nil {
			return nil, err
		}
		byConv = append(byConv, UsageConversationGroup{ConversationID: k, Usage: agg})
	}

	return &UsageReport{
		Scope:          query,
		Snapshot:       UsageSnapshotMeta{CommitSeq: commitSeq},
		Totals:         totals,
		ByModel:        byModel,
		ByPurpose:      byPurpose,
		ByConversation: byConv,
	}, nil
}

// ConfirmedSessionTokensLowerBound independently sums ONLY `finalFields`-confirmed `input` and `output`
// tokens across all unique physical attempts for `maxSessionTokens` gating.
// Returns `503 corrupt-session` on malformed/conflicting attempts and `503 usage-overflow` if the sum > MaxSafeInt.
func ConfirmedSessionTokensLowerBound(attempts []*AttemptMeta, requests map[string]*RequestMeta) (uint64, error) {
	rows, err := extractUsageRows(attempts, requests)
	if err != nil {
		return 0, err
	}
	var sum uint64
	for i := range rows {
		row := &rows[i]
		if row.isFinal("input") {
			v, _ := row.usage.Get("input")
			sum, err = util.CheckedAddSafeInt(sum, v)
			if err != nil {
				return 0, err
			}
		}
		if row.isFinal("output") {
			v, _ := row.usage.Get("output")
			sum, err = util.CheckedAddSafeInt(sum, v)
			if err != nil {
				return 0, err
			}
		}
	}
	return sum, nil
}

func sortedUnicodeKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.SortFunc(keys, compareUnicodeScalars)
	return keys
}

// compareUnicodeScalars orders two UTF-8 strings strictly by Unicode scalar code points ascending.
func compareUnicodeScalars(a, b string) int {
	for len(a) > 0 && len(b) > 0 {
		ra, sa := utf8.DecodeRuneInString(a)
		rb, sb := utf8.DecodeRuneInString(b)
		if ra != rb {
			return cmp.Compare(ra, rb)
		}
		a = a[sa:]
		b = b[sb:]
	}
	return cmp.Compare(len(a), len(b))
}
