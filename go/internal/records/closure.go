package records

import (
	"slices"
	"strings"
)

// SubtreeCloseStatus is the durable barrier state of a `subtree-close:<targetId>` record.
type SubtreeCloseStatus string

const (
	SubtreeCloseClosing   SubtreeCloseStatus = "closing"
	SubtreeCloseCompleted SubtreeCloseStatus = "completed"
)

// SubtreeCloseRecord is the durable `subtree-close:<targetId>` barrier record for chunked subtree termination.
type SubtreeCloseRecord struct {
	TargetConversationID string             `json:"targetConversationId"`
	Status               SubtreeCloseStatus `json:"status"` // "closing" | "completed"
	StartedAt            string             `json:"startedAt"`
	CompletedAt          string             `json:"completedAt,omitempty"`
}

// SubtreeCloseKey returns the canonical journal key `subtree-close:<targetId>`.
func SubtreeCloseKey(targetID string) string {
	return SubtreeClosePrefix + targetID
}

// ParseSubtreeCloseKey extracts targetID from `subtree-close:<targetId>`.
func ParseSubtreeCloseKey(key string) (string, bool) {
	rest, ok := strings.CutPrefix(key, SubtreeClosePrefix)
	if !ok || rest == "" {
		return "", false
	}
	return rest, true
}

// ActiveSubtreeCloseRoots returns sorted root targetConversationIDs whose `subtree-close:*` status is "closing".
func ActiveSubtreeCloseRoots(records map[string]any) []string {
	var out []string
	for k, v := range records {
		rootID, ok := ParseSubtreeCloseKey(k)
		if !ok {
			continue
		}
		obj, ok := v.(map[string]any)
		if !ok || obj["status"] != string(SubtreeCloseClosing) {
			continue
		}
		tid, _ := obj["targetConversationId"].(string)
		if tid == "" {
			tid = rootID
		}
		out = append(out, tid)
	}
	slices.Sort(out)
	return out
}

// IsDescendantInRecords reports whether targetID is a strict descendant of ancestorID in conversation records.
func IsDescendantInRecords(records map[string]any, ancestorID, targetID string) bool {
	if ancestorID == "" || targetID == "" || ancestorID == targetID {
		return false
	}
	seen := make(map[string]struct{})
	curID := targetID
	for {
		rec, ok := records[ConversationKey(curID)].(map[string]any)
		if !ok {
			return false
		}
		pid, ok := rec["parentId"].(string)
		if !ok || pid == "" {
			return false
		}
		if pid == ancestorID {
			return true
		}
		if _, cycle := seen[pid]; cycle {
			return false
		}
		seen[pid] = struct{}{}
		curID = pid
	}
}

// IsUnderActiveSubtreeClose reports whether cid is the target or strict descendant of any active subtree-close barrier.
func IsUnderActiveSubtreeClose(records map[string]any, cid string) bool {
	roots := ActiveSubtreeCloseRoots(records)
	for _, r := range roots {
		if r == cid || IsDescendantInRecords(records, r, cid) {
			return true
		}
	}
	return false
}
