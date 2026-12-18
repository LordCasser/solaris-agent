package observation

import (
	"cmp"
	"encoding/base64"
	"slices"
	"strconv"

	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	"github.com/LordCasser/solaris-agent/go/v2/internal/storage"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

const (
	// DefaultMessagesPageLimit is the default item cap for QueryMessagesPage.
	DefaultMessagesPageLimit = 50
	// MaxMessagesPageLimit is the hard maximum item cap for QueryMessagesPage.
	MaxMessagesPageLimit = 500

	// DefaultSummariesLimit is the default item cap for MessageSummaries.
	DefaultSummariesLimit = 200
	// MaxSummariesLimit is the hard maximum item cap for MessageSummaries.
	MaxSummariesLimit = 1_000

	// DefaultPreviewChars is the default Unicode scalar preview cap for MessageSummaries.
	DefaultPreviewChars = records.DefaultPreviewChars
	// MaxPreviewChars is the hard maximum Unicode scalar preview cap for MessageSummaries.
	MaxPreviewChars = records.MaxPreviewChars
)

// MessagesPageMode selects the range direction for QueryMessagesPage.
type MessagesPageMode string

const (
	MessagesPageModeLatest MessagesPageMode = "latest"
	MessagesPageModeBefore MessagesPageMode = "before"
	MessagesPageModeAfter  MessagesPageMode = "after"
	MessagesPageModeAround MessagesPageMode = "around"
)

// MessagesPageQuery configures range or cursor pagination for QueryMessagesPage.
type MessagesPageQuery struct {
	Mode   MessagesPageMode
	Index  uint64
	Limit  int
	Before int
	After  int
	Cursor string
}

// MessagesPageLatest builds a Latest MessagesPageQuery.
func MessagesPageLatest(limit int) MessagesPageQuery {
	return MessagesPageQuery{Mode: MessagesPageModeLatest, Limit: limit}
}

// MessagesPageBefore builds a Before(index, limit) MessagesPageQuery.
func MessagesPageBefore(index uint64, limit int) MessagesPageQuery {
	return MessagesPageQuery{Mode: MessagesPageModeBefore, Index: index, Limit: limit}
}

// MessagesPageAfter builds an After(index, limit) MessagesPageQuery.
func MessagesPageAfter(index uint64, limit int) MessagesPageQuery {
	return MessagesPageQuery{Mode: MessagesPageModeAfter, Index: index, Limit: limit}
}

// MessagesPageAround builds an Around(index, before, after) MessagesPageQuery.
func MessagesPageAround(index uint64, before, after int) MessagesPageQuery {
	return MessagesPageQuery{Mode: MessagesPageModeAround, Index: index, Before: before, After: after}
}

// MessagesPageOptions scopes QueryMessagesPage by optional conversation, branch, and compact UTF-8 JSON maxBytes.
type MessagesPageOptions struct {
	ConversationID string
	BranchID       string
	MaxBytes       *int
}

// MessagesPage is the paginated result of QueryMessagesPage (`Items` strictly ascending by `index`).
type MessagesPage struct {
	ConversationID string           `json:"conversationId"`
	BranchID       *string          `json:"branchId"`
	CommitSeq      uint64           `json:"commitSeq"`
	TotalMessages  int              `json:"totalMessages"`
	Items          []map[string]any `json:"items"`
	HasOlder       bool             `json:"hasOlder"`
	HasNewer       bool             `json:"hasNewer"`
}

// ToMap converts MessagesPage into its canonical 7-field JSON object map.
func (p *MessagesPage) ToMap() map[string]any {
	if p == nil {
		return nil
	}
	var bidVal any
	if p.BranchID != nil {
		bidVal = *p.BranchID
	}
	items := p.Items
	if items == nil {
		items = []map[string]any{}
	}
	return map[string]any{
		"conversationId": p.ConversationID,
		"branchId":       bidVal,
		"commitSeq":      p.CommitSeq,
		"totalMessages":  p.TotalMessages,
		"items":          items,
		"hasOlder":       p.HasOlder,
		"hasNewer":       p.HasNewer,
	}
}

// OlderCursor returns an encoded Before cursor pointing immediately before the oldest item
// in this page when HasOlder is true and Items is non-empty, or "" otherwise.
func (p *MessagesPage) OlderCursor() string {
	if p == nil || !p.HasOlder || len(p.Items) == 0 {
		return ""
	}
	idx, ok := util.ParseSafeNonNegInt(p.Items[0]["index"])
	if !ok {
		return ""
	}
	var bid string
	if p.BranchID != nil {
		bid = *p.BranchID
	}
	return EncodeMessagesCursor(MessagesPageModeBefore, idx, bid, p.ConversationID)
}

// NewerCursor returns an encoded After cursor pointing immediately after the newest item
// in this page when HasNewer is true and Items is non-empty, or "" otherwise.
func (p *MessagesPage) NewerCursor() string {
	if p == nil || !p.HasNewer || len(p.Items) == 0 {
		return ""
	}
	idx, ok := util.ParseSafeNonNegInt(p.Items[len(p.Items)-1]["index"])
	if !ok {
		return ""
	}
	var bid string
	if p.BranchID != nil {
		bid = *p.BranchID
	}
	return EncodeMessagesCursor(MessagesPageModeAfter, idx, bid, p.ConversationID)
}

// EncodeMessagesCursor encodes a deterministic base64url cursor binding mode, index, and optional branch/conversation.
func EncodeMessagesCursor(mode MessagesPageMode, index uint64, branchID, conversationID string) string {
	payload := map[string]any{
		"mode":  string(mode),
		"index": index,
	}
	if branchID != "" {
		payload["branchId"] = branchID
	}
	if conversationID != "" {
		payload["conversationId"] = conversationID
	}
	raw, err := util.CanonicalJSONBytes(payload)
	if err != nil {
		return ""
	}
	return base64.RawURLEncoding.EncodeToString(raw)
}

type decodedCursor struct {
	mode           MessagesPageMode
	index          uint64
	branchID       string
	conversationID string
}

func decodeMessagesCursor(raw string, explicitMode MessagesPageMode, opts MessagesPageOptions) (decodedCursor, error) {
	invalid := func() error {
		return errors.NewService("invalid-cursor", 400, "", map[string]any{"cursor": raw})
	}
	if raw == "" {
		return decodedCursor{}, invalid()
	}

	// Accept plain non-negative decimal integer string (no leading zeros except "0") as an index cursor.
	if isPlainDecimalCursor(raw) {
		idx, err := strconv.ParseUint(raw, 10, 64)
		if err != nil || idx > util.MaxSafeInt {
			return decodedCursor{}, invalid()
		}
		mode := explicitMode
		if mode == "" {
			mode = MessagesPageModeAfter
		}
		if mode != MessagesPageModeBefore && mode != MessagesPageModeAfter {
			return decodedCursor{}, invalid()
		}
		return decodedCursor{
			mode:           mode,
			index:          idx,
			branchID:       opts.BranchID,
			conversationID: opts.ConversationID,
		}, nil
	}

	// Otherwise decode strict base64url JSON cursor.
	decodedBytes, err := base64.RawURLEncoding.DecodeString(raw)
	if err != nil || len(decodedBytes) == 0 {
		return decodedCursor{}, invalid()
	}
	val, err := util.DecodeStrictJSON(decodedBytes)
	if err != nil {
		return decodedCursor{}, invalid()
	}
	obj, ok := val.(map[string]any)
	if !ok || obj == nil {
		return decodedCursor{}, invalid()
	}
	for k := range obj {
		switch k {
		case "mode", "index", "branchId", "conversationId":
		default:
			return decodedCursor{}, invalid()
		}
	}
	modeStr, okMode := obj["mode"].(string)
	mode := MessagesPageMode(modeStr)
	if !okMode || (mode != MessagesPageModeBefore && mode != MessagesPageModeAfter) {
		return decodedCursor{}, invalid()
	}
	idx, okIdx := util.ParseSafeNonNegInt(obj["index"])
	if !okIdx {
		return decodedCursor{}, invalid()
	}
	var curBranch, curConv string
	if rawBid, exists := obj["branchId"]; exists {
		s, ok := rawBid.(string)
		if !ok || s == "" {
			return decodedCursor{}, invalid()
		}
		curBranch = s
	}
	if rawCid, exists := obj["conversationId"]; exists {
		s, ok := rawCid.(string)
		if !ok || s == "" {
			return decodedCursor{}, invalid()
		}
		curConv = s
	}
	if explicitMode != "" && explicitMode != mode {
		return decodedCursor{}, invalid()
	}
	if opts.BranchID != "" && curBranch != "" && opts.BranchID != curBranch {
		return decodedCursor{}, invalid()
	}
	if opts.ConversationID != "" && curConv != "" && opts.ConversationID != curConv {
		return decodedCursor{}, invalid()
	}
	return decodedCursor{
		mode:           mode,
		index:          idx,
		branchID:       cmp.Or(opts.BranchID, curBranch),
		conversationID: cmp.Or(opts.ConversationID, curConv),
	}, nil
}

func isPlainDecimalCursor(s string) bool {
	if len(s) == 0 || (len(s) > 1 && s[0] == '0') {
		return false
	}
	for i := range len(s) {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

func normalizeAndValidateMessagesQuery(
	query MessagesPageQuery,
	opts MessagesPageOptions,
) (MessagesPageQuery, MessagesPageOptions, error) {
	if opts.MaxBytes != nil && *opts.MaxBytes < 1 {
		return query, opts, errors.NewService("invalid-arguments", 400, "", map[string]any{
			"field":    "maxBytes",
			"maxBytes": *opts.MaxBytes,
		})
	}

	effQuery := query
	effOpts := opts

	if query.Cursor != "" {
		cur, err := decodeMessagesCursor(query.Cursor, query.Mode, opts)
		if err != nil {
			return query, opts, err
		}
		effQuery.Mode = cur.mode
		effQuery.Index = cur.index
		effOpts.BranchID = cur.branchID
		effOpts.ConversationID = cur.conversationID
	}

	if effQuery.Mode == "" {
		effQuery.Mode = MessagesPageModeLatest
	}

	switch effQuery.Mode {
	case MessagesPageModeLatest:
		if effQuery.Limit == 0 {
			effQuery.Limit = DefaultMessagesPageLimit
		}
		if effQuery.Limit < 1 || effQuery.Limit > MaxMessagesPageLimit {
			return query, opts, errors.NewService("invalid-arguments", 400, "", map[string]any{
				"field": "limit",
				"limit": effQuery.Limit,
			})
		}
	case MessagesPageModeBefore, MessagesPageModeAfter:
		if effQuery.Index > util.MaxSafeInt {
			return query, opts, errors.NewService("invalid-arguments", 400, "", map[string]any{
				"field": "index",
				"index": effQuery.Index,
			})
		}
		if effQuery.Limit == 0 {
			effQuery.Limit = DefaultMessagesPageLimit
		}
		if effQuery.Limit < 1 || effQuery.Limit > MaxMessagesPageLimit {
			return query, opts, errors.NewService("invalid-arguments", 400, "", map[string]any{
				"field": "limit",
				"limit": effQuery.Limit,
			})
		}
	case MessagesPageModeAround:
		if effQuery.Index > util.MaxSafeInt {
			return query, opts, errors.NewService("invalid-arguments", 400, "", map[string]any{
				"field": "index",
				"index": effQuery.Index,
			})
		}
		if effQuery.Before < 0 || effQuery.Before > MaxMessagesPageLimit {
			return query, opts, errors.NewService("invalid-arguments", 400, "", map[string]any{
				"field":  "before",
				"before": effQuery.Before,
			})
		}
		if effQuery.After < 0 || effQuery.After > MaxMessagesPageLimit {
			return query, opts, errors.NewService("invalid-arguments", 400, "", map[string]any{
				"field": "after",
				"after": effQuery.After,
			})
		}
	default:
		return query, opts, errors.NewService("invalid-arguments", 400, "", map[string]any{
			"field": "mode",
			"mode":  string(effQuery.Mode),
		})
	}
	return effQuery, effOpts, nil
}

// QueryMessagesPage performs branch-aware, cursor/range-paginated, compact UTF-8 JSON
// byte-budgeted O(page) lazy message paging, shallow-hydrating `responseRef` via
// storage.ReadRequestResult when needed.
func QueryMessagesPage(
	j *storage.Journal,
	query MessagesPageQuery,
	opts MessagesPageOptions,
) (*MessagesPage, error) {
	effQuery, effOpts, err := normalizeAndValidateMessagesQuery(query, opts)
	if err != nil {
		return nil, err
	}
	resolved, err := resolveBranchView(j, effOpts.BranchID)
	if err != nil {
		return nil, err
	}
	cid, err := resolveConversationInBranch(j, effOpts.ConversationID, resolved.branchSeqs)
	if err != nil {
		return nil, err
	}

	commitSeq := j.Seq()
	slots := j.ResolveBranchMessagesMeta(cid, resolved.branchSeqs)
	branchIDPtr := nonEmptyStrPtr(resolved.branchID)

	totalMessages := len(slots)
	if totalMessages == 0 {
		return &MessagesPage{
			ConversationID: cid,
			BranchID:       branchIDPtr,
			CommitSeq:      commitSeq,
			TotalMessages:  0,
			Items:          []map[string]any{},
			HasOlder:       false,
			HasNewer:       false,
		}, nil
	}

	minIdx := slots[0].Meta.Index
	maxIdx := slots[totalMessages-1].Meta.Index

	type candidate struct {
		index uint64
		seq   uint64
	}
	var candidates []candidate

	switch effQuery.Mode {
	case MessagesPageModeLatest:
		start := max(0, totalMessages-effQuery.Limit)
		for i := totalMessages - 1; i >= start; i-- {
			candidates = append(candidates, candidate{index: slots[i].Meta.Index, seq: slots[i].Seq})
		}
	case MessagesPageModeBefore:
		end := lowerBoundSlot(slots, effQuery.Index)
		start := max(0, end-effQuery.Limit)
		for i := end - 1; i >= start; i-- {
			candidates = append(candidates, candidate{index: slots[i].Meta.Index, seq: slots[i].Seq})
		}
	case MessagesPageModeAfter:
		start := upperBoundSlot(slots, effQuery.Index)
		end := min(totalMessages, start+effQuery.Limit)
		for i := start; i < end; i++ {
			candidates = append(candidates, candidate{index: slots[i].Meta.Index, seq: slots[i].Seq})
		}
	case MessagesPageModeAround:
		var lo uint64
		if effQuery.Index > uint64(effQuery.Before) {
			lo = effQuery.Index - uint64(effQuery.Before)
		}
		hi := saturatingAddUint64(effQuery.Index, uint64(effQuery.After))

		loPos := lowerBoundSlot(slots, lo)
		hiPos := upperBoundSlot(slots, hi)
		if loPos < hiPos {
			win := slots[loPos:hiPos]
			var leftDesc []candidate
			var rightAsc []candidate
			for _, sl := range win {
				switch {
				case sl.Meta.Index == effQuery.Index:
					candidates = append(candidates, candidate{index: sl.Meta.Index, seq: sl.Seq})
				case sl.Meta.Index < effQuery.Index:
					leftDesc = append(leftDesc, candidate{index: sl.Meta.Index, seq: sl.Seq})
				default:
					rightAsc = append(rightAsc, candidate{index: sl.Meta.Index, seq: sl.Seq})
				}
			}
			slices.Reverse(leftDesc)
			steps := max(len(leftDesc), len(rightAsc))
			for step := range steps {
				if step < len(leftDesc) {
					candidates = append(candidates, leftDesc[step])
				}
				if step < len(rightAsc) {
					candidates = append(candidates, rightAsc[step])
				}
			}
		}
	}

	type pickedItem struct {
		index uint64
		msg   map[string]any
	}
	picked := make([]pickedItem, 0, len(candidates))
	usedBytes := 0

	for _, cand := range candidates {
		if len(picked) > 0 && effOpts.MaxBytes != nil && usedBytes >= *effOpts.MaxBytes {
			break
		}
		msg, err := j.ReadMessageAtSeq(cid, cand.index, cand.seq)
		if err != nil {
			return nil, err
		}
		if msg == nil {
			continue
		}
		if err := hydrateMessageResponseRefIfNeeded(j, msg); err != nil {
			return nil, err
		}
		rawBytes, err := util.MarshalNoEscape(msg)
		if err != nil {
			return nil, errors.NewService("corrupt-session", 503, "", nil).WithCause(err)
		}
		itemBytes := len(rawBytes)
		if len(picked) == 0 {
			usedBytes += itemBytes
			picked = append(picked, pickedItem{index: cand.index, msg: msg})
			if effOpts.MaxBytes != nil && usedBytes >= *effOpts.MaxBytes {
				break
			}
		} else {
			if effOpts.MaxBytes != nil && usedBytes+itemBytes > *effOpts.MaxBytes {
				break
			}
			usedBytes += itemBytes
			picked = append(picked, pickedItem{index: cand.index, msg: msg})
		}
	}

	slices.SortFunc(picked, func(a, b pickedItem) int {
		return cmp.Compare(a.index, b.index)
	})

	var hasOlder, hasNewer bool
	if len(picked) > 0 {
		hasOlder = picked[0].index > minIdx
		hasNewer = picked[len(picked)-1].index < maxIdx
	} else {
		switch effQuery.Mode {
		case MessagesPageModeBefore:
			hasOlder = false
			hasNewer = effQuery.Index <= maxIdx
		case MessagesPageModeAfter:
			hasOlder = effQuery.Index >= minIdx
			hasNewer = false
		case MessagesPageModeAround:
			var lo uint64
			if effQuery.Index > uint64(effQuery.Before) {
				lo = effQuery.Index - uint64(effQuery.Before)
			}
			hi := saturatingAddUint64(effQuery.Index, uint64(effQuery.After))
			hasOlder = lo > minIdx
			hasNewer = hi < maxIdx
		case MessagesPageModeLatest:
			hasOlder = false
			hasNewer = false
		}
	}

	items := make([]map[string]any, len(picked))
	for i, p := range picked {
		items[i] = p.msg
	}

	return &MessagesPage{
		ConversationID: cid,
		BranchID:       branchIDPtr,
		CommitSeq:      commitSeq,
		TotalMessages:  totalMessages,
		Items:          items,
		HasOlder:       hasOlder,
		HasNewer:       hasNewer,
	}, nil
}

func hydrateMessageResponseRefIfNeeded(j *storage.Journal, msg map[string]any) error {
	if strField(msg, "role") != "assistant" {
		return nil
	}
	rref := strField(msg, "responseRef")
	if rref == "" {
		return nil
	}
	_, hasContent := msg["content"]
	_, hasBlocks := msg["blocks"]
	if hasContent && hasBlocks {
		return nil
	}
	res, err := storage.ReadRequestResult(j, rref)
	if err != nil {
		return err
	}
	if !hasContent {
		msg["content"] = res["text"]
	}
	if !hasBlocks {
		msg["blocks"] = util.DeepCloneJSON(res["blocks"])
	}
	return nil
}

func lowerBoundSlot(slots []storage.MsgSlot, target uint64) int {
	lo, hi := 0, len(slots)
	for lo < hi {
		mid := lo + (hi-lo)/2
		if slots[mid].Meta.Index < target {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo
}

func upperBoundSlot(slots []storage.MsgSlot, target uint64) int {
	lo, hi := 0, len(slots)
	for lo < hi {
		mid := lo + (hi-lo)/2
		if slots[mid].Meta.Index <= target {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo
}

func saturatingAddUint64(a, b uint64) uint64 {
	if a > ^uint64(0)-b {
		return ^uint64(0)
	}
	return a + b
}

// ==================== MessageSummaries ====================

var validMessageSummaryRoles = []string{"user", "assistant", "tool", "event", "system"}

// MessageSummariesOptions configures zero-body-pread message outline queries.
type MessageSummariesOptions struct {
	ConversationID  string
	BranchID        string
	Roles           []string
	Cursor          int
	Limit           int
	MaxPreviewChars *int
}

// MessageSummaryPage is the paginated result of MessageSummaries.
type MessageSummaryPage struct {
	ConversationID string                   `json:"conversationId"`
	BranchID       *string                  `json:"branchId"`
	CommitSeq      uint64                   `json:"commitSeq"`
	TotalMessages  int                      `json:"totalMessages"`
	TotalMatching  int                      `json:"totalMatching"`
	Items          []records.MessageSummary `json:"items"`
	NextCursor     *int                     `json:"nextCursor"`
}

// ToMap converts MessageSummaryPage into its canonical JSON object map.
func (p *MessageSummaryPage) ToMap() map[string]any {
	if p == nil {
		return nil
	}
	var bidVal any
	if p.BranchID != nil {
		bidVal = *p.BranchID
	}
	var nextCurVal any
	if p.NextCursor != nil {
		nextCurVal = *p.NextCursor
	}
	items := make([]map[string]any, len(p.Items))
	for i, it := range p.Items {
		items[i] = messageSummaryToMap(it)
	}
	return map[string]any{
		"conversationId": p.ConversationID,
		"branchId":       bidVal,
		"commitSeq":      p.CommitSeq,
		"totalMessages":  p.TotalMessages,
		"totalMatching":  p.TotalMatching,
		"items":          items,
		"nextCursor":     nextCurVal,
	}
}

func messageSummaryToMap(m records.MessageSummary) map[string]any {
	var turnVal any
	if m.TurnID != nil {
		turnVal = *m.TurnID
	}
	var createdVal any
	if m.Role != "tool" && m.CreatedAt != nil {
		createdVal = *m.CreatedAt
	}
	out := map[string]any{
		"index":         m.Index,
		"role":          m.Role,
		"turnId":        turnVal,
		"createdAt":     createdVal,
		"hasToolCalls":  m.HasToolCalls,
		"toolCallCount": m.ToolCallCount,
		"contentBytes":  m.ContentBytes,
		"preview":       m.Preview,
	}
	if m.Role == "event" && m.Event != "" {
		out["event"] = m.Event
	}
	if m.Role == "tool" {
		if m.CallRef != "" {
			out["callRef"] = m.CallRef
		}
		if m.Name != "" {
			out["name"] = m.Name
		}
		if m.IsError != nil {
			out["isError"] = *m.IsError
		}
	}
	return out
}

// MessageSummaries executes a zero-body-pread message outline query powered strictly by
// SecondaryMetaIndex, supporting role filtering (user/assistant/tool/event/system),
// native `event` names (NO `synthetic` field), and Unicode scalar preview truncation.
func MessageSummaries(j *storage.Journal, opts MessageSummariesOptions) (*MessageSummaryPage, error) {
	limit := opts.Limit
	if limit == 0 {
		limit = DefaultSummariesLimit
	}
	if limit < 1 || limit > MaxSummariesLimit {
		return nil, errors.NewService("invalid-arguments", 400, "", map[string]any{
			"field": "limit",
			"limit": opts.Limit,
		})
	}

	maxPreview := DefaultPreviewChars
	if opts.MaxPreviewChars != nil {
		maxPreview = *opts.MaxPreviewChars
		if maxPreview < 0 || maxPreview > MaxPreviewChars {
			return nil, errors.NewService("invalid-arguments", 400, "", map[string]any{
				"field":           "maxPreviewChars",
				"maxPreviewChars": maxPreview,
			})
		}
	}

	if opts.Cursor < 0 || uint64(opts.Cursor) > util.MaxSafeInt {
		return nil, errors.NewService("invalid-arguments", 400, "", map[string]any{
			"field":  "cursor",
			"cursor": opts.Cursor,
		})
	}

	var roleFilter map[string]struct{}
	if opts.Roles != nil {
		roleFilter = make(map[string]struct{}, len(opts.Roles))
		for _, r := range opts.Roles {
			if !slices.Contains(validMessageSummaryRoles, r) {
				return nil, errors.NewService("invalid-arguments", 400, "", map[string]any{
					"field": "roles",
					"role":  r,
				})
			}
			roleFilter[r] = struct{}{}
		}
	}

	resolved, err := resolveBranchView(j, opts.BranchID)
	if err != nil {
		return nil, err
	}
	cid, err := resolveConversationInBranch(j, opts.ConversationID, resolved.branchSeqs)
	if err != nil {
		return nil, err
	}

	slots := j.ResolveBranchMessagesMeta(cid, resolved.branchSeqs)
	totalMessages := len(slots)
	commitSeq := j.Seq()
	branchIDPtr := nonEmptyStrPtr(resolved.branchID)

	matching := make([]storage.MsgSlot, 0, len(slots))
	for _, sl := range slots {
		if roleFilter != nil {
			if _, ok := roleFilter[sl.Meta.Role]; !ok {
				continue
			}
		}
		matching = append(matching, sl)
	}
	totalMatching := len(matching)

	if opts.Cursor >= totalMatching {
		return &MessageSummaryPage{
			ConversationID: cid,
			BranchID:       branchIDPtr,
			CommitSeq:      commitSeq,
			TotalMessages:  totalMessages,
			TotalMatching:  totalMatching,
			Items:          []records.MessageSummary{},
			NextCursor:     nil,
		}, nil
	}

	end := min(opts.Cursor+limit, totalMatching)
	var nextCursor *int
	if end < totalMatching {
		v := end
		nextCursor = &v
	}

	pageSlice := matching[opts.Cursor:end]
	items := make([]records.MessageSummary, len(pageSlice))
	for i, sl := range pageSlice {
		m := sl.Meta
		isTool := m.Role == "tool"
		isEvent := m.Role == "event"

		var createdAt *string
		if !isTool && m.CreatedAt != nil {
			v := *m.CreatedAt
			createdAt = &v
		}
		var turnID *string
		if m.TurnID != nil {
			v := *m.TurnID
			turnID = &v
		}
		var evName string
		if isEvent {
			evName = m.Event
		}
		var callRef, name string
		var isErr *bool
		if isTool {
			callRef = m.CallRef
			name = m.Name
			if m.IsError != nil {
				b := *m.IsError
				isErr = &b
			}
		}

		items[i] = records.MessageSummary{
			Index:         m.Index,
			Role:          m.Role,
			TurnID:        turnID,
			CreatedAt:     createdAt,
			HasToolCalls:  m.HasToolCalls,
			ToolCallCount: m.ToolCallCount,
			ContentBytes:  m.ContentBytes,
			Preview:       util.TruncateUTF8Codepoints(m.Preview, maxPreview),
			Event:         evName,
			CallRef:       callRef,
			Name:          name,
			IsError:       isErr,
		}
	}

	return &MessageSummaryPage{
		ConversationID: cid,
		BranchID:       branchIDPtr,
		CommitSeq:      commitSeq,
		TotalMessages:  totalMessages,
		TotalMatching:  totalMatching,
		Items:          items,
		NextCursor:     nextCursor,
	}, nil
}
