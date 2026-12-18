// Package taskboard implements Solaris Go SDK's L4.0 per-conversation TaskBoard
// persistence helpers, command validation and execution, cross-conversation topological
// read authorization, KV-cache-safe Layer 7 XML notice rendering, and settle guards.
//
// Layer 4.0 leaf: depends ONLY on stdlib, L0 (errors, util), L1 (definitions, records),
// and L2 (storage). Zero dependencies on surface, llm, or sibling runtime packages.
package taskboard

import (
	"cmp"
	"fmt"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/LordCasser/solaris-agent/go/v2/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	"github.com/LordCasser/solaris-agent/go/v2/internal/storage"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

const (
	// TaskBoardToolName is the canonical reserved name of the Lane 1 built-in task_board tool.
	TaskBoardToolName = "task_board"

	// Re-exported character cap constants matching records/task_board.go & Rust/TS/Python.
	MaxTaskIDChars    = records.MaxTaskIDChars
	MaxTaskTitleChars = records.MaxTaskTitleChars
	MaxTaskNoteChars  = records.MaxTaskNoteChars
	MaxHeadlineChars  = records.MaxHeadlineChars
)

// TaskBoardAction enumerates all supported TaskBoard command actions.
type TaskBoardAction string

const (
	ActionUpdate       TaskBoardAction = "update"
	ActionReplace      TaskBoardAction = "replace"
	ActionUpsert       TaskBoardAction = "upsert"
	ActionUpdateStatus TaskBoardAction = "update_status"
	ActionRemove       TaskBoardAction = "remove"
	ActionClear        TaskBoardAction = "clear"
	ActionRead         TaskBoardAction = "read"
)

// NoticeTrigger identifies why a transient Layer 7 task_board_notice is emitted.
type NoticeTrigger string

const (
	TriggerInitial   NoticeTrigger = "initial"
	TriggerCompacted NoticeTrigger = "compacted"
	TriggerStale     NoticeTrigger = "stale"
)

// TaskBoardNoticeProjection is the KV-cache-safe Layer 7 transient notice output.
type TaskBoardNoticeProjection struct {
	Reason  NoticeTrigger `json:"reason"`
	Rev     uint64        `json:"rev"`
	Content string        `json:"content"`
}

// SettleReminder is produced when requireCleanOnSettle detects in_progress tasks.
type SettleReminder struct {
	Rev           uint64   `json:"rev"`
	InProgressIDs []string `json:"inProgressIds"`
	Message       string   `json:"message"`
}

// CommandReceipt is the exact JSON receipt payload returned by task_board commands
// across TypeScript, Python, Rust, and Go.
type CommandReceipt struct {
	ConversationID string                   `json:"conversationId"`
	Rev            uint64                   `json:"rev"`
	ActiveHeadline *string                  `json:"activeHeadline"`
	Summary        records.TaskBoardSummary `json:"summary"`
	Items          []records.TaskBoardItem  `json:"items"`
}

// CommandContext supplies conversation, profile, journal commit metadata, and optional
// cross-conversation read resolvers to ApplyTaskBoardCommand.
type CommandContext struct {
	ConversationID string
	Profile        *definitions.ProfileDefinition
	Step           uint64
	CommitSeq      uint64
	MsgIndex       int64
	UpdatedAt      string

	// TargetBoardLoader resolves another conversation's board and profile for cross-conversation `read`.
	TargetBoardLoader func(targetCID string) (*records.TaskBoardRecord, *definitions.ProfileDefinition, error)
	// IsDescendant reports whether targetID is a strict descendant of ancestorID in the conversation tree.
	IsDescendant func(ancestorID, targetID string) bool
}

// CommandResult captures the post-command board state, JSON receipt, and optional journal mutation.
type CommandResult struct {
	Board   *records.TaskBoardRecord
	Receipt CommandReceipt
	Change  *storage.Change
	Mutated bool
}

// TaskBoardToolArgs represents parsed built-in `task_board` tool call arguments (`update` | `read`).
type TaskBoardToolArgs struct {
	Action         TaskBoardAction
	Items          []any
	ConversationID string
}

// EmptySummary constructs a zeroed TaskBoardSummary for rev.
func EmptySummary(rev uint64) records.TaskBoardSummary {
	return records.TaskBoardSummary{Rev: rev}
}

// BoardChange builds the atomic `conv:<cid>:board` storage.Change for record.
func BoardChange(record *records.TaskBoardRecord) storage.Change {
	return storage.Change{
		ID:    records.TaskBoardKey(record.ConversationID),
		Value: record,
	}
}

// LoadBoard loads the active-branch `conv:<cid>:board` record from j (returns nil, nil if absent).
func LoadBoard(j *storage.Journal, cid string) (*records.TaskBoardRecord, error) {
	return LoadBoardInBranch(j, cid, nil)
}

// LoadBoardInBranch loads `conv:<cid>:board` visible in branchSeqs (nil queries active branch).
// Returns (nil, nil) if no board exists on that branch, or `503 corrupt-session` if malformed.
func LoadBoardInBranch(j *storage.Journal, cid string, branchSeqs map[uint64]struct{}) (*records.TaskBoardRecord, error) {
	if j == nil || cid == "" {
		return nil, nil
	}
	raw, err := j.GetRecordInBranch(records.TaskBoardKey(cid), branchSeqs)
	if err != nil || raw == nil {
		return nil, err
	}
	return ParseTaskBoardRecord(cid, raw)
}

// LoadBoardFromMap loads and validates `conv:<cid>:board` from a working-set map.
func LoadBoardFromMap(workingSet map[string]any, cid string) (*records.TaskBoardRecord, error) {
	if workingSet == nil || cid == "" {
		return nil, nil
	}
	raw, ok := workingSet[records.TaskBoardKey(cid)]
	if !ok || raw == nil {
		return nil, nil
	}
	return ParseTaskBoardRecord(cid, raw)
}

// ParseTaskBoardRecord strictly validates a persisted `conv:<cid>:board` record.
// Structural corruption returns `503 corrupt-session`.
func ParseTaskBoardRecord(cid string, value any) (*records.TaskBoardRecord, error) {
	corrupt := func() error { return errors.NewService("corrupt-session", 503, "", nil) }
	if rec, ok := value.(*records.TaskBoardRecord); ok {
		if rec == nil || rec.ConversationID != cid || rec.Rev < 1 || rec.UpdatedAt == "" || rec.LastUpdatedCommitSeq < 1 || rec.LastUpdatedMsgIndex < -1 {
			return nil, corrupt()
		}
		return cloneBoardRecord(rec), nil
	}

	obj, ok := value.(map[string]any)
	if !ok || obj == nil {
		return nil, corrupt()
	}
	if gotCID, ok := obj["conversationId"].(string); !ok || gotCID != cid {
		return nil, corrupt()
	}
	rev, ok := util.ParseSafeNonNegInt(obj["rev"])
	if !ok || rev < 1 {
		return nil, corrupt()
	}
	updatedAt, ok := obj["updatedAt"].(string)
	if !ok || updatedAt == "" {
		return nil, corrupt()
	}
	step, ok := util.ParseSafeNonNegInt(obj["lastUpdatedStep"])
	if !ok {
		return nil, corrupt()
	}
	commitSeq, ok := util.ParseSafeNonNegInt(obj["lastUpdatedCommitSeq"])
	if !ok || commitSeq < 1 {
		return nil, corrupt()
	}
	msgIdx, ok := parseSignedSafeInt(obj["lastUpdatedMsgIndex"])
	if !ok || msgIdx < -1 {
		return nil, corrupt()
	}

	var activeHeadline *string
	if rawH, exists := obj["activeHeadline"]; exists && rawH != nil {
		hs, ok := rawH.(string)
		if !ok {
			return nil, corrupt()
		}
		activeHeadline = &hs
	}

	sumObj, ok := obj["summary"].(map[string]any)
	if !ok || sumObj == nil {
		return nil, corrupt()
	}

	rawItems, ok := obj["items"].([]any)
	if !ok {
		return nil, corrupt()
	}
	items := make([]records.TaskBoardItem, 0, len(rawItems))
	for _, rawIt := range rawItems {
		itObj, ok := rawIt.(map[string]any)
		if !ok || itObj == nil {
			return nil, corrupt()
		}
		id, okID := itObj["id"].(string)
		title, okTitle := itObj["title"].(string)
		statusStr, okStatus := itObj["status"].(string)
		itemUpdated, okUpd := itObj["updatedAt"].(string)
		if !okID || !okTitle || !okStatus || !okUpd || !records.TaskBoardStatus(statusStr).IsValid() {
			return nil, corrupt()
		}
		var note string
		if rawNote, exists := itObj["note"]; exists && rawNote != nil {
			ns, ok := rawNote.(string)
			if !ok {
				return nil, corrupt()
			}
			note = ns
		}
		items = append(items, records.TaskBoardItem{
			ID:        id,
			Title:     title,
			Status:    records.TaskBoardStatus(statusStr),
			Note:      note,
			UpdatedAt: itemUpdated,
		})
	}

	summary, _ := records.ComputeTaskBoardSummary(rev, items)
	if sRev, ok := util.ParseSafeNonNegInt(sumObj["rev"]); ok {
		summary.Rev = sRev
	}
	if v, ok := util.ParseSafeNonNegInt(sumObj["total"]); ok {
		summary.Total = int(v)
	}
	if v, ok := util.ParseSafeNonNegInt(sumObj["pending"]); ok {
		summary.Pending = int(v)
	}
	if v, ok := util.ParseSafeNonNegInt(sumObj["inProgress"]); ok {
		summary.InProgress = int(v)
	}
	if v, ok := util.ParseSafeNonNegInt(sumObj["done"]); ok {
		summary.Done = int(v)
	}
	if v, ok := util.ParseSafeNonNegInt(sumObj["blocked"]); ok {
		summary.Blocked = int(v)
	}
	if v, ok := util.ParseSafeNonNegInt(sumObj["skipped"]); ok {
		summary.Skipped = int(v)
	}

	return &records.TaskBoardRecord{
		ConversationID:       cid,
		Rev:                  rev,
		UpdatedAt:            updatedAt,
		LastUpdatedStep:      step,
		LastUpdatedCommitSeq: commitSeq,
		LastUpdatedMsgIndex:  msgIdx,
		ActiveHeadline:       activeHeadline,
		Summary:              summary,
		Items:                items,
	}, nil
}

// BuildInitialTaskBoard validates host-supplied `initialTasks` on session/conversation creation
// and constructs a `rev = 1` TaskBoardRecord (or nil if initialTasks is empty).
func BuildInitialTaskBoard(cid string, initialTasks []map[string]any, maxItems int, commitSeq uint64, createdAt string) (*records.TaskBoardRecord, error) {
	if len(initialTasks) == 0 {
		return nil, nil
	}
	if maxItems <= 0 {
		maxItems = definitions.DefaultTaskBoardMaxItems
	}
	if len(initialTasks) > maxItems {
		return nil, errors.NewService("invalid-input", 400, "", map[string]any{
			"field":    "initialTasks",
			"maxItems": maxItems,
		})
	}
	if createdAt == "" {
		createdAt = util.NowISO()
	}
	if commitSeq == 0 {
		commitSeq = 1
	}

	seen := make(map[string]struct{}, len(initialTasks))
	items := make([]records.TaskBoardItem, 0, len(initialTasks))
	for i, raw := range initialTasks {
		clean, err := validateTaskItemCommon(raw, i, false, "invalid-input")
		if err != nil {
			return nil, err
		}
		if _, dup := seen[clean.ID]; dup {
			return nil, errors.NewService("invalid-input", 400, "", map[string]any{
				"field":       fmt.Sprintf("initialTasks[%d].id", i),
				"duplicateId": clean.ID,
			})
		}
		seen[clean.ID] = struct{}{}
		clean.UpdatedAt = createdAt
		items = append(items, clean)
	}

	summary, headline := records.ComputeTaskBoardSummary(1, items)
	return &records.TaskBoardRecord{
		ConversationID:       cid,
		Rev:                  1,
		UpdatedAt:            createdAt,
		LastUpdatedStep:      0,
		LastUpdatedCommitSeq: commitSeq,
		LastUpdatedMsgIndex:  -1,
		ActiveHeadline:       headline,
		Summary:              summary,
		Items:                items,
	}, nil
}

// ParseTaskBoardArguments parses built-in `task_board` tool arguments (`update` | `read`),
// matching Rust/TypeScript/Python validation rules verbatim.
func ParseTaskBoardArguments(raw any) (*TaskBoardToolArgs, error) {
	obj, ok := raw.(map[string]any)
	if !ok || obj == nil {
		return nil, errors.NewService("invalid-arguments", 400, "", nil)
	}
	for k := range obj {
		if k != "action" && k != "items" && k != "conversationId" {
			return nil, errors.NewService("invalid-arguments", 400, "", map[string]any{"field": k})
		}
	}
	cid, err := parseOptionalConversationID(obj)
	if err != nil {
		return nil, err
	}

	action, _ := obj["action"].(string)
	switch action {
	case string(ActionUpdate):
		items, ok := extractRawItemSlice(obj["items"])
		if !ok {
			return nil, errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "items"})
		}
		return &TaskBoardToolArgs{
			Action:         ActionUpdate,
			Items:          items,
			ConversationID: cid,
		}, nil
	case string(ActionRead):
		if _, hasItems := obj["items"]; hasItems {
			return nil, errors.NewService("invalid-arguments", 400, "", map[string]any{"reason": "items-not-allowed-on-read"})
		}
		return &TaskBoardToolArgs{
			Action:         ActionRead,
			ConversationID: cid,
		}, nil
	default:
		return nil, errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "action"})
	}
}

// CanReadConversationTaskBoard enforces pure topological cross-conversation read authorization.
func CanReadConversationTaskBoard(
	callerID, targetID string,
	callerProfile, targetProfile *definitions.ProfileDefinition,
	isDescendant func(ancestorID, targetID string) bool,
) bool {
	if callerID == targetID {
		return true
	}
	visibility := definitions.TaskBoardVisibilityTree
	if targetProfile != nil && targetProfile.TaskBoard != nil && targetProfile.TaskBoard.Visibility != "" {
		visibility = targetProfile.TaskBoard.Visibility
	}
	switch visibility {
	case definitions.TaskBoardVisibilitySelf:
		return false
	case definitions.TaskBoardVisibilityAncestors:
		return isDescendant != nil && isDescendant(callerID, targetID)
	default:
		if callerProfile != nil &&
			callerProfile.Delegation != nil &&
			callerProfile.Delegation.AllowCommunication != nil &&
			!*callerProfile.Delegation.AllowCommunication &&
			(isDescendant == nil || !isDescendant(callerID, targetID)) {
			return false
		}
		return true
	}
}

// ApplyTaskBoardCommand validates and executes a TaskBoard command against existing state.
//
// Supported actions: `update`, `replace`, `upsert`, `update_status`, `remove`, `clear`, `read`.
// Enforces:
//   - `403 board-access-denied` when Profile.TaskBoard is nil (disabled), on cross-conversation mutation,
//     or on unauthorized cross-conversation `read`;
//   - `400 invalid-arguments` on invalid actions, unknown keys, missing required fields, duplicate IDs,
//     invalid statuses, character-cap violations, or item count > maxItems;
//   - Strictly monotonic `rev` on every mutating action and non-nil `Items` slice in receipts.
func ApplyTaskBoardCommand(existing *records.TaskBoardRecord, rawArgs map[string]any, cmdCtx CommandContext) (*CommandResult, error) {
	if cmdCtx.Profile == nil || cmdCtx.Profile.TaskBoard == nil {
		return nil, errors.NewService("board-access-denied", 403, "", map[string]any{"reason": "task-board-disabled"})
	}
	if rawArgs == nil {
		return nil, errors.NewService("invalid-arguments", 400, "", nil)
	}
	actionStr, ok := rawArgs["action"].(string)
	if !ok || actionStr == "" {
		return nil, errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "action"})
	}
	action := TaskBoardAction(actionStr)

	targetCID, err := parseOptionalConversationID(rawArgs)
	if err != nil {
		return nil, err
	}

	if action == ActionRead {
		if _, hasItems := rawArgs["items"]; hasItems {
			return nil, errors.NewService("invalid-arguments", 400, "", map[string]any{"reason": "items-not-allowed-on-read"})
		}
		if err := util.OnlyKeys(rawArgs, []string{"action", "conversationId"}, "invalid-arguments"); err != nil {
			return nil, err
		}
		readCID := cmp.Or(targetCID, cmdCtx.ConversationID)
		board := existing
		if readCID != cmdCtx.ConversationID {
			if cmdCtx.TargetBoardLoader == nil {
				return nil, errors.NewService("board-access-denied", 403, "", map[string]any{"conversationId": readCID})
			}
			tBoard, tProfile, err := cmdCtx.TargetBoardLoader(readCID)
			if err != nil {
				return nil, err
			}
			if !CanReadConversationTaskBoard(cmdCtx.ConversationID, readCID, cmdCtx.Profile, tProfile, cmdCtx.IsDescendant) {
				return nil, errors.NewService("board-access-denied", 403, "", map[string]any{"conversationId": readCID})
			}
			board = tBoard
		}
		receipt := buildReceipt(readCID, board)
		return &CommandResult{
			Board:   cloneBoardRecord(board),
			Receipt: receipt,
			Mutated: false,
		}, nil
	}

	// Mutating actions cannot target a different conversation.
	if targetCID != "" && targetCID != cmdCtx.ConversationID {
		return nil, errors.NewService("board-access-denied", 403, "", map[string]any{
			"conversationId": targetCID,
			"reason":         "cross-conversation-update-forbidden",
		})
	}

	maxItems := definitions.DefaultTaskBoardMaxItems
	if cmdCtx.Profile.TaskBoard.MaxItems != nil && *cmdCtx.Profile.TaskBoard.MaxItems > 0 {
		maxItems = *cmdCtx.Profile.TaskBoard.MaxItems
	}
	stamp := cmp.Or(cmdCtx.UpdatedAt, util.NowISO())
	commitSeq := cmdCtx.CommitSeq
	if commitSeq == 0 {
		commitSeq = 1
	}

	var nextItems []records.TaskBoardItem
	switch action {
	case ActionUpdate, ActionReplace:
		if err := util.OnlyKeys(rawArgs, []string{"action", "items", "conversationId"}, "invalid-arguments"); err != nil {
			return nil, err
		}
		rawItems, ok := extractRawItemSlice(rawArgs["items"])
		if !ok {
			return nil, errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "items"})
		}
		nextItems, err = buildReplacedItems(existing, rawItems, maxItems, stamp)
		if err != nil {
			return nil, err
		}

	case ActionUpsert:
		if err := util.OnlyKeys(rawArgs, []string{"action", "items", "item", "id", "title", "status", "note", "conversationId"}, "invalid-arguments"); err != nil {
			return nil, err
		}
		rawItems, err := extractUpsertItems(rawArgs)
		if err != nil {
			return nil, err
		}
		nextItems, err = buildUpsertedItems(existing, rawItems, maxItems, stamp)
		if err != nil {
			return nil, err
		}

	case ActionUpdateStatus:
		if err := util.OnlyKeys(rawArgs, []string{"action", "id", "status", "note", "conversationId"}, "invalid-arguments"); err != nil {
			return nil, err
		}
		nextItems, err = buildStatusUpdatedItems(existing, rawArgs, stamp)
		if err != nil {
			return nil, err
		}

	case ActionRemove:
		if err := util.OnlyKeys(rawArgs, []string{"action", "id", "ids", "conversationId"}, "invalid-arguments"); err != nil {
			return nil, err
		}
		nextItems, err = buildRemovedItems(existing, rawArgs)
		if err != nil {
			return nil, err
		}

	case ActionClear:
		if err := util.OnlyKeys(rawArgs, []string{"action", "conversationId"}, "invalid-arguments"); err != nil {
			return nil, err
		}
		nextItems = []records.TaskBoardItem{}

	default:
		return nil, errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "action"})
	}

	var prevRev uint64
	if existing != nil {
		prevRev = existing.Rev
	}
	nextRev := prevRev + 1
	summary, headline := records.ComputeTaskBoardSummary(nextRev, nextItems)

	nextBoard := &records.TaskBoardRecord{
		ConversationID:       cmdCtx.ConversationID,
		Rev:                  nextRev,
		UpdatedAt:            stamp,
		LastUpdatedStep:      cmdCtx.Step,
		LastUpdatedCommitSeq: commitSeq,
		LastUpdatedMsgIndex:  cmdCtx.MsgIndex,
		ActiveHeadline:       headline,
		Summary:              summary,
		Items:                nextItems,
	}
	ch := BoardChange(nextBoard)
	return &CommandResult{
		Board:   cloneBoardRecord(nextBoard),
		Receipt: buildReceipt(cmdCtx.ConversationID, nextBoard),
		Change:  &ch,
		Mutated: true,
	}, nil
}

func buildReceipt(cid string, board *records.TaskBoardRecord) CommandReceipt {
	if board == nil {
		return CommandReceipt{
			ConversationID: cid,
			Rev:            0,
			ActiveHeadline: nil,
			Summary:        EmptySummary(0),
			Items:          []records.TaskBoardItem{},
		}
	}
	var headline *string
	if board.ActiveHeadline != nil {
		h := *board.ActiveHeadline
		headline = &h
	}
	items := make([]records.TaskBoardItem, len(board.Items))
	copy(items, board.Items)
	return CommandReceipt{
		ConversationID: cid,
		Rev:            board.Rev,
		ActiveHeadline: headline,
		Summary:        board.Summary,
		Items:          items,
	}
}

func buildReplacedItems(existing *records.TaskBoardRecord, rawItems []any, maxItems int, stamp string) ([]records.TaskBoardItem, error) {
	if len(rawItems) > maxItems {
		return nil, errors.NewService("invalid-arguments", 400, "", map[string]any{
			"field":    "items",
			"maxItems": maxItems,
		})
	}
	prevByID := make(map[string]records.TaskBoardItem)
	if existing != nil {
		for _, prev := range existing.Items {
			prevByID[prev.ID] = prev
		}
	}
	seen := make(map[string]struct{}, len(rawItems))
	out := make([]records.TaskBoardItem, 0, len(rawItems))
	for i, raw := range rawItems {
		clean, err := validateTaskItemCommon(raw, i, true, "invalid-arguments")
		if err != nil {
			return nil, err
		}
		if _, dup := seen[clean.ID]; dup {
			return nil, errors.NewService("invalid-arguments", 400, "", map[string]any{
				"field":       fmt.Sprintf("items[%d].id", i),
				"duplicateId": clean.ID,
			})
		}
		seen[clean.ID] = struct{}{}
		if prev, ok := prevByID[clean.ID]; ok && prev.Title == clean.Title && prev.Status == clean.Status && prev.Note == clean.Note {
			clean.UpdatedAt = prev.UpdatedAt
		} else {
			clean.UpdatedAt = stamp
		}
		out = append(out, clean)
	}
	return out, nil
}

func extractUpsertItems(rawArgs map[string]any) ([]any, error) {
	_, hasItems := rawArgs["items"]
	_, hasItem := rawArgs["item"]
	_, hasID := rawArgs["id"]
	_, hasTitle := rawArgs["title"]
	_, hasStatus := rawArgs["status"]
	_, hasNote := rawArgs["note"]
	hasFlat := hasID || hasTitle || hasStatus || hasNote

	forms := 0
	if hasItems {
		forms++
	}
	if hasItem {
		forms++
	}
	if hasFlat {
		forms++
	}
	if forms != 1 {
		return nil, errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "items"})
	}

	if hasItems {
		slice, ok := extractRawItemSlice(rawArgs["items"])
		if !ok || len(slice) == 0 {
			return nil, errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "items"})
		}
		return slice, nil
	}
	if hasItem {
		return []any{rawArgs["item"]}, nil
	}
	flat := make(map[string]any, 4)
	for _, k := range []string{"id", "title", "status", "note"} {
		if v, exists := rawArgs[k]; exists {
			flat[k] = v
		}
	}
	return []any{flat}, nil
}

func buildUpsertedItems(existing *records.TaskBoardRecord, rawItems []any, maxItems int, stamp string) ([]records.TaskBoardItem, error) {
	out := make([]records.TaskBoardItem, 0)
	indexByID := make(map[string]int)
	if existing != nil {
		out = append(out, existing.Items...)
		for i, item := range out {
			indexByID[item.ID] = i
		}
	}

	seen := make(map[string]struct{}, len(rawItems))
	for i, raw := range rawItems {
		clean, err := validateTaskItemCommon(raw, i, true, "invalid-arguments")
		if err != nil {
			return nil, err
		}
		if _, dup := seen[clean.ID]; dup {
			return nil, errors.NewService("invalid-arguments", 400, "", map[string]any{
				"field":       fmt.Sprintf("items[%d].id", i),
				"duplicateId": clean.ID,
			})
		}
		seen[clean.ID] = struct{}{}

		if idx, exists := indexByID[clean.ID]; exists {
			prev := out[idx]
			if prev.Title == clean.Title && prev.Status == clean.Status && prev.Note == clean.Note {
				clean.UpdatedAt = prev.UpdatedAt
			} else {
				clean.UpdatedAt = stamp
			}
			out[idx] = clean
		} else {
			if len(out)+1 > maxItems {
				return nil, errors.NewService("invalid-arguments", 400, "", map[string]any{
					"field":    "items",
					"maxItems": maxItems,
				})
			}
			clean.UpdatedAt = stamp
			indexByID[clean.ID] = len(out)
			out = append(out, clean)
		}
	}
	return out, nil
}

func buildStatusUpdatedItems(existing *records.TaskBoardRecord, rawArgs map[string]any, stamp string) ([]records.TaskBoardItem, error) {
	rawID, ok := rawArgs["id"].(string)
	if !ok {
		return nil, errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "id"})
	}
	id := strings.TrimSpace(rawID)
	if id == "" || utf8.RuneCountInString(id) > MaxTaskIDChars {
		return nil, errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "id"})
	}

	rawStatus, ok := rawArgs["status"].(string)
	if !ok || !records.TaskBoardStatus(rawStatus).IsValid() {
		return nil, errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "status"})
	}
	newStatus := records.TaskBoardStatus(rawStatus)

	hasNote := false
	newNote := ""
	if rawNote, exists := rawArgs["note"]; exists {
		hasNote = true
		if rawNote != nil {
			ns, ok := rawNote.(string)
			if !ok {
				return nil, errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "note"})
			}
			trimmed := strings.TrimSpace(ns)
			if utf8.RuneCountInString(trimmed) > MaxTaskNoteChars {
				return nil, errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "note"})
			}
			newNote = trimmed
		}
	}

	if existing == nil {
		return nil, errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "id", "reason": "task-not-found"})
	}
	out := slices.Clone(existing.Items)
	idx := slices.IndexFunc(out, func(it records.TaskBoardItem) bool { return it.ID == id })
	if idx < 0 {
		return nil, errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "id", "reason": "task-not-found"})
	}
	prev := out[idx]
	updated := prev
	updated.Status = newStatus
	if hasNote {
		updated.Note = newNote
	}
	if updated.Status != prev.Status || updated.Note != prev.Note {
		updated.UpdatedAt = stamp
	}
	out[idx] = updated
	return out, nil
}

func buildRemovedItems(existing *records.TaskBoardRecord, rawArgs map[string]any) ([]records.TaskBoardItem, error) {
	_, hasID := rawArgs["id"]
	_, hasIDs := rawArgs["ids"]
	if hasID == hasIDs {
		return nil, errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "id"})
	}

	var targetIDs []string
	if hasID {
		s, ok := rawArgs["id"].(string)
		if !ok {
			return nil, errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "id"})
		}
		trimmed := strings.TrimSpace(s)
		if trimmed == "" || utf8.RuneCountInString(trimmed) > MaxTaskIDChars {
			return nil, errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "id"})
		}
		targetIDs = []string{trimmed}
	} else {
		switch arr := rawArgs["ids"].(type) {
		case []string:
			targetIDs = make([]string, len(arr))
			for i, s := range arr {
				trimmed := strings.TrimSpace(s)
				if trimmed == "" || utf8.RuneCountInString(trimmed) > MaxTaskIDChars {
					return nil, errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "ids"})
				}
				targetIDs[i] = trimmed
			}
		case []any:
			targetIDs = make([]string, len(arr))
			for i, v := range arr {
				s, ok := v.(string)
				if !ok {
					return nil, errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "ids"})
				}
				trimmed := strings.TrimSpace(s)
				if trimmed == "" || utf8.RuneCountInString(trimmed) > MaxTaskIDChars {
					return nil, errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "ids"})
				}
				targetIDs[i] = trimmed
			}
		default:
			return nil, errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "ids"})
		}
		if len(targetIDs) == 0 {
			return nil, errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "ids"})
		}
	}

	removeSet := make(map[string]struct{}, len(targetIDs))
	for _, id := range targetIDs {
		if _, dup := removeSet[id]; dup {
			return nil, errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "ids", "duplicateId": id})
		}
		removeSet[id] = struct{}{}
	}

	if existing == nil {
		return nil, errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "id", "reason": "task-not-found"})
	}
	existingSet := make(map[string]struct{}, len(existing.Items))
	for _, it := range existing.Items {
		existingSet[it.ID] = struct{}{}
	}
	for _, id := range targetIDs {
		if _, ok := existingSet[id]; !ok {
			return nil, errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "id", "reason": "task-not-found"})
		}
	}

	out := make([]records.TaskBoardItem, 0, len(existing.Items)-len(removeSet))
	for _, it := range existing.Items {
		if _, drop := removeSet[it.ID]; !drop {
			out = append(out, it)
		}
	}
	return out, nil
}

func validateTaskItemCommon(raw any, index int, requireExplicitIDAndStatus bool, errorCode string) (records.TaskBoardItem, error) {
	obj, ok := raw.(map[string]any)
	if !ok || obj == nil {
		return records.TaskBoardItem{}, errors.NewService(errorCode, 400, "", map[string]any{"field": fmt.Sprintf("items[%d]", index)})
	}
	for k := range obj {
		if k != "id" && k != "title" && k != "status" && k != "note" {
			return records.TaskBoardItem{}, errors.NewService(errorCode, 400, "", map[string]any{"field": fmt.Sprintf("items[%d].%s", index, k)})
		}
	}

	var id string
	if rawID, exists := obj["id"]; !exists {
		if requireExplicitIDAndStatus {
			return records.TaskBoardItem{}, errors.NewService(errorCode, 400, "", map[string]any{"field": fmt.Sprintf("items[%d].id", index)})
		}
		id = fmt.Sprintf("t%d", index+1)
	} else {
		s, ok := rawID.(string)
		if !ok {
			return records.TaskBoardItem{}, errors.NewService(errorCode, 400, "", map[string]any{"field": fmt.Sprintf("items[%d].id", index)})
		}
		trimmed := strings.TrimSpace(s)
		rc := utf8.RuneCountInString(trimmed)
		if rc == 0 || rc > MaxTaskIDChars {
			return records.TaskBoardItem{}, errors.NewService(errorCode, 400, "", map[string]any{"field": fmt.Sprintf("items[%d].id", index)})
		}
		id = trimmed
	}

	rawTitle, ok := obj["title"].(string)
	if !ok {
		return records.TaskBoardItem{}, errors.NewService(errorCode, 400, "", map[string]any{"field": fmt.Sprintf("items[%d].title", index)})
	}
	title := strings.TrimSpace(rawTitle)
	if rc := utf8.RuneCountInString(title); rc == 0 || rc > MaxTaskTitleChars {
		return records.TaskBoardItem{}, errors.NewService(errorCode, 400, "", map[string]any{"field": fmt.Sprintf("items[%d].title", index)})
	}

	var status records.TaskBoardStatus
	if rawStatus, exists := obj["status"]; !exists {
		if requireExplicitIDAndStatus {
			return records.TaskBoardItem{}, errors.NewService(errorCode, 400, "", map[string]any{"field": fmt.Sprintf("items[%d].status", index)})
		}
		status = records.TaskBoardStatusPending
	} else {
		s, ok := rawStatus.(string)
		if !ok || !records.TaskBoardStatus(s).IsValid() {
			return records.TaskBoardItem{}, errors.NewService(errorCode, 400, "", map[string]any{"field": fmt.Sprintf("items[%d].status", index)})
		}
		status = records.TaskBoardStatus(s)
	}

	var note string
	if rawNote, exists := obj["note"]; exists {
		s, ok := rawNote.(string)
		if !ok {
			return records.TaskBoardItem{}, errors.NewService(errorCode, 400, "", map[string]any{"field": fmt.Sprintf("items[%d].note", index)})
		}
		trimmed := strings.TrimSpace(s)
		if utf8.RuneCountInString(trimmed) > MaxTaskNoteChars {
			return records.TaskBoardItem{}, errors.NewService(errorCode, 400, "", map[string]any{"field": fmt.Sprintf("items[%d].note", index)})
		}
		note = trimmed
	}

	return records.TaskBoardItem{
		ID:     id,
		Title:  title,
		Status: status,
		Note:   note,
	}, nil
}

// ==================== Layer 7 Transient Notice & Settle Guards ====================

func escapeXML(text string) string {
	var b strings.Builder
	b.Grow(len(text))
	for _, r := range text {
		switch r {
		case '&':
			b.WriteString("&amp;")
		case '<':
			b.WriteString("&lt;")
		case '>':
			b.WriteString("&gt;")
		case '"':
			b.WriteString("&quot;")
		case '\'':
			b.WriteString("&apos;")
		default:
			b.WriteRune(r)
		}
	}
	return b.String()
}

// FormatTaskBoardXML renders the XML snapshot of board (XML-escaped, matching Rust/TS/Python verbatim).
func FormatTaskBoardXML(board *records.TaskBoardRecord) string {
	if board == nil || len(board.Items) == 0 {
		var rev uint64
		if board != nil {
			rev = board.Rev
		}
		return fmt.Sprintf(`<task_board rev="%d"/>`, rev)
	}
	var activeAttr string
	if board.ActiveHeadline != nil {
		activeAttr = fmt.Sprintf(` active="%s"`, escapeXML(*board.ActiveHeadline))
	}
	rows := make([]string, len(board.Items))
	for i, item := range board.Items {
		var noteAttr string
		if item.Note != "" {
			noteAttr = fmt.Sprintf(` note="%s"`, escapeXML(item.Note))
		}
		rows[i] = fmt.Sprintf(`  <item id="%s" status="%s"%s>%s</item>`,
			escapeXML(item.ID),
			item.Status,
			noteAttr,
			escapeXML(item.Title),
		)
	}
	return fmt.Sprintf("<task_board rev=\"%d\"%s>\n%s\n</task_board>", board.Rev, activeAttr, strings.Join(rows, "\n"))
}

// FormatTaskBoardStaleNoticeXML renders the short XML stale reminder tag matching Rust/TS/Python verbatim.
func FormatTaskBoardStaleNoticeXML(board *records.TaskBoardRecord, stepsSinceUpdate int) string {
	var rev uint64
	var activeAttr string
	if board != nil {
		rev = board.Rev
		if board.ActiveHeadline != nil {
			activeAttr = fmt.Sprintf(` active="%s"`, escapeXML(*board.ActiveHeadline))
		}
	}
	return fmt.Sprintf(
		`<task_board_notice reason="stale" rev="%d" steps="%d"%s>Update task_board when task status changes or before finishing in-progress work.</task_board_notice>`,
		rev,
		stepsSinceUpdate,
		activeAttr,
	)
}

// BuildTaskBoardNotice builds a transient Layer 7 `task_board_notice` projection for one trigger
// (`initial`, `compacted`, or `stale`). Returns nil if board is nil or empty.
func BuildTaskBoardNotice(board *records.TaskBoardRecord, trigger NoticeTrigger, stepsSinceUpdate ...int) *TaskBoardNoticeProjection {
	if board == nil || len(board.Items) == 0 {
		return nil
	}
	steps := 0
	if len(stepsSinceUpdate) > 0 && stepsSinceUpdate[0] > 0 {
		steps = stepsSinceUpdate[0]
	}
	switch trigger {
	case TriggerInitial, TriggerCompacted:
		content := FormatTaskBoardXML(board)
		if steps > 0 {
			content = content + "\n" + FormatTaskBoardStaleNoticeXML(board, steps)
		}
		return &TaskBoardNoticeProjection{
			Reason:  trigger,
			Rev:     board.Rev,
			Content: content,
		}
	case TriggerStale:
		return &TaskBoardNoticeProjection{
			Reason:  TriggerStale,
			Rev:     board.Rev,
			Content: FormatTaskBoardStaleNoticeXML(board, steps),
		}
	default:
		return nil
	}
}

// ShouldEmitStaleNotice reports whether stepsSinceUpdate has reached the configured staleSteps threshold.
func ShouldEmitStaleNotice(stepsSinceUpdate, staleSteps int) bool {
	return staleSteps > 0 && stepsSinceUpdate >= staleSteps
}

// ComputeTaskBoardNoticeFromMeta performs zero-pread deterministic Layer 7 notice evaluation
// over storage.MsgSlot metadata, matching Rust `compute_task_board_notice_from_meta` and
// TypeScript `computeTaskBoardNotice` verbatim.
func ComputeTaskBoardNoticeFromMeta(
	board *records.TaskBoardRecord,
	slots []storage.MsgSlot,
	activeCompactionView *records.CompactionViewRecord,
	staleStepsReminder int,
) *TaskBoardNoticeProjection {
	if board == nil || len(board.Items) == 0 {
		return nil
	}

	var staleNotice string
	if staleStepsReminder > 0 && board.Summary.InProgress > 0 && len(slots) > 0 {
		tail := slots[len(slots)-1]
		justReminded := tail.Meta.Role == "event" &&
			(tail.Meta.Event == records.EventTaskBoardSettleReminder || tail.Meta.Event == records.EventStrictModeNudge)
		if !justReminded {
			stepsSinceUpdate := 0
			for _, slot := range slots {
				if int64(slot.Meta.Index) <= board.LastUpdatedMsgIndex {
					continue
				}
				if slot.Meta.Role == "assistant" && slot.Meta.HasToolCalls {
					stepsSinceUpdate++
				}
			}
			if ShouldEmitStaleNotice(stepsSinceUpdate, staleStepsReminder) {
				staleNotice = FormatTaskBoardStaleNoticeXML(board, stepsSinceUpdate)
			}
		}
	}

	if board.LastUpdatedMsgIndex < 0 {
		content := FormatTaskBoardXML(board)
		if staleNotice != "" {
			content = content + "\n" + staleNotice
		}
		return &TaskBoardNoticeProjection{
			Reason:  TriggerInitial,
			Rev:     board.Rev,
			Content: content,
		}
	}

	if activeCompactionView != nil &&
		(int64(activeCompactionView.CoveredThroughMsgIndex) >= board.LastUpdatedMsgIndex ||
			activeCompactionView.CoveredThroughSeq >= board.LastUpdatedCommitSeq) {
		content := FormatTaskBoardXML(board)
		if staleNotice != "" {
			content = content + "\n" + staleNotice
		}
		return &TaskBoardNoticeProjection{
			Reason:  TriggerCompacted,
			Rev:     board.Rev,
			Content: content,
		}
	}

	if staleNotice != "" {
		return &TaskBoardNoticeProjection{
			Reason:  TriggerStale,
			Rev:     board.Rev,
			Content: staleNotice,
		}
	}
	return nil
}

// InProgressTaskIDs returns the IDs of all tasks currently in `in_progress` status.
func InProgressTaskIDs(board *records.TaskBoardRecord) []string {
	if board == nil || len(board.Items) == 0 {
		return nil
	}
	var ids []string
	for _, item := range board.Items {
		if item.Status == records.TaskBoardStatusInProgress {
			ids = append(ids, item.ID)
		}
	}
	return ids
}

// HasIncompleteTasks reports whether board has any dangling `in_progress` task items
// requiring a `task_board_settle_reminder` under `requireCleanOnSettle`.
func HasIncompleteTasks(board *records.TaskBoardRecord) bool {
	return len(InProgressTaskIDs(board)) > 0
}

// CheckCleanOnSettle evaluates whether `requireCleanOnSettle` must bounce the turn once
// for the current board revision via `task_board_settle_reminder`.
func CheckCleanOnSettle(board *records.TaskBoardRecord, lastRemindedRev *uint64) *SettleReminder {
	if board == nil {
		return nil
	}
	if lastRemindedRev != nil && *lastRemindedRev == board.Rev {
		return nil
	}
	ids := InProgressTaskIDs(board)
	if len(ids) == 0 {
		return nil
	}
	return &SettleReminder{
		Rev:           board.Rev,
		InProgressIDs: ids,
		Message: fmt.Sprintf(
			"Task board still has in_progress item(s) (%s). Update task_board to mark completed/blocked/skipped items before finishing this turn, or finish the remaining work.",
			strings.Join(ids, ", "),
		),
	}
}

func parseOptionalConversationID(obj map[string]any) (string, error) {
	rawCID, exists := obj["conversationId"]
	if !exists {
		return "", nil
	}
	s, ok := rawCID.(string)
	if !ok {
		return "", errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "conversationId"})
	}
	trimmed := strings.TrimSpace(s)
	if trimmed == "" {
		return "", errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "conversationId"})
	}
	return trimmed, nil
}

func extractRawItemSlice(raw any) ([]any, bool) {
	switch list := raw.(type) {
	case []any:
		return list, true
	case []map[string]any:
		out := make([]any, len(list))
		for i, m := range list {
			out[i] = m
		}
		return out, true
	default:
		return nil, false
	}
}

func parseSignedSafeInt(v any) (int64, bool) {
	if u, ok := util.ParseSafeNonNegInt(v); ok {
		return int64(u), true
	}
	switch x := v.(type) {
	case int:
		if x >= -1 && uint64(max(0, x)) <= util.MaxSafeInt {
			return int64(x), true
		}
	case int64:
		if x >= -1 && uint64(max(int64(0), x)) <= util.MaxSafeInt {
			return x, true
		}
	case float64:
		if x == -1 {
			return -1, true
		}
	}
	if num, ok := v.(interface{ Int64() (int64, error) }); ok {
		if i, err := num.Int64(); err == nil && i >= -1 && (i < 0 || uint64(i) <= util.MaxSafeInt) {
			return i, true
		}
	}
	return 0, false
}

func cloneBoardRecord(rec *records.TaskBoardRecord) *records.TaskBoardRecord {
	if rec == nil {
		return nil
	}
	cp := *rec
	if rec.ActiveHeadline != nil {
		h := *rec.ActiveHeadline
		cp.ActiveHeadline = &h
	}
	cp.Items = slices.Clone(rec.Items)
	if cp.Items == nil {
		cp.Items = []records.TaskBoardItem{}
	}
	return &cp
}
