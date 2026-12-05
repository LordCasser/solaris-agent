package records

import (
	"slices"
	"strings"
	"unicode/utf8"
)

// TaskBoardStatus is the lifecycle state of a single TaskBoard item.
type TaskBoardStatus string

const (
	TaskBoardStatusPending    TaskBoardStatus = "pending"
	TaskBoardStatusInProgress TaskBoardStatus = "in_progress"
	TaskBoardStatusDone       TaskBoardStatus = "done"
	TaskBoardStatusBlocked    TaskBoardStatus = "blocked"
	TaskBoardStatusSkipped    TaskBoardStatus = "skipped"

	MaxTaskIDChars    = 64
	MaxTaskTitleChars = 240
	MaxTaskNoteChars  = 1_000
	MaxHeadlineChars  = 240
)

// TaskBoardStatuses is the closed 5-value TaskBoard item status list.
var TaskBoardStatuses = []TaskBoardStatus{
	TaskBoardStatusPending,
	TaskBoardStatusInProgress,
	TaskBoardStatusDone,
	TaskBoardStatusBlocked,
	TaskBoardStatusSkipped,
}

// IsValid reports whether s is a valid TaskBoardStatus.
func (s TaskBoardStatus) IsValid() bool {
	return slices.Contains(TaskBoardStatuses, s)
}

// TaskBoardItem is one durable task item on a conversation's TaskBoard.
type TaskBoardItem struct {
	ID        string          `json:"id"`
	Title     string          `json:"title"`
	Status    TaskBoardStatus `json:"status"`
	Note      string          `json:"note,omitempty"`
	UpdatedAt string          `json:"updatedAt"`
}

// TaskBoardSummary summarizes status counts for a TaskBoard revision.
type TaskBoardSummary struct {
	Rev        uint64 `json:"rev"`
	Total      int    `json:"total"`
	Pending    int    `json:"pending"`
	InProgress int    `json:"inProgress"`
	Done       int    `json:"done"`
	Blocked    int    `json:"blocked"`
	Skipped    int    `json:"skipped"`
}

// TaskBoardRecord is the durable `conv:<cid>:board` record.
type TaskBoardRecord struct {
	ConversationID       string           `json:"conversationId"`
	Rev                  uint64           `json:"rev"`
	UpdatedAt            string           `json:"updatedAt"`
	LastUpdatedStep      uint64           `json:"lastUpdatedStep"`
	LastUpdatedCommitSeq uint64           `json:"lastUpdatedCommitSeq"`
	LastUpdatedMsgIndex  int64            `json:"lastUpdatedMsgIndex"`
	ActiveHeadline       *string          `json:"activeHeadline"`
	Summary              TaskBoardSummary `json:"summary"`
	Items                []TaskBoardItem  `json:"items"`
}

// TaskBoardKey returns the canonical journal key `conv:<cid>:board`.
func TaskBoardKey(cid string) string {
	return ConvPrefix + cid + ":board"
}

// ParseTaskBoardKey extracts cid from `conv:<cid>:board`.
func ParseTaskBoardKey(key string) (string, bool) {
	rest, ok := strings.CutPrefix(key, ConvPrefix)
	if !ok {
		return "", false
	}
	cid, ok := strings.CutSuffix(rest, ":board")
	if !ok || cid == "" || strings.Contains(cid, ":") {
		return "", false
	}
	return cid, true
}

// ComputeTaskBoardSummary computes status tallies and the optional truncated active headline.
func ComputeTaskBoardSummary(rev uint64, items []TaskBoardItem) (TaskBoardSummary, *string) {
	sum := TaskBoardSummary{
		Rev:   rev,
		Total: len(items),
	}
	var activeTitles []string
	for _, item := range items {
		switch item.Status {
		case TaskBoardStatusPending:
			sum.Pending++
		case TaskBoardStatusInProgress:
			sum.InProgress++
			if item.Title != "" {
				activeTitles = append(activeTitles, item.Title)
			}
		case TaskBoardStatusDone:
			sum.Done++
		case TaskBoardStatusBlocked:
			sum.Blocked++
		case TaskBoardStatusSkipped:
			sum.Skipped++
		}
	}
	if len(activeTitles) == 0 {
		return sum, nil
	}
	joined := strings.Join(activeTitles, " · ")
	if utf8.RuneCountInString(joined) <= MaxHeadlineChars {
		return sum, &joined
	}
	// Truncate to MaxHeadlineChars - 1 Unicode scalars plus ellipsis '…'.
	count := 0
	cut := len(joined)
	for i := range joined {
		if count == MaxHeadlineChars-1 {
			cut = i
			break
		}
		count++
	}
	truncated := joined[:cut] + "…"
	return sum, &truncated
}
