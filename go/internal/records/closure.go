package records

import (
	"cmp"
	"slices"
	"strings"

	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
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

// SubtreeReparentStatus is the durable barrier state of a `subtree-reparent:<targetId>` record.
type SubtreeReparentStatus string

const (
	SubtreeReparentReparenting SubtreeReparentStatus = "reparenting"
)

// SubtreeReparentRecord is the durable `subtree-reparent:<targetId>` barrier record for chunked
// wide-subtree reparenting (`> 512 KiB`). Tombstoned (`null`) on the final batch once all
// descendants converge.
type SubtreeReparentRecord struct {
	TargetID          string                `json:"targetId"`
	NewParentID       string                `json:"newParentId"`
	NewDepth          uint64                `json:"newDepth"`
	NewRemainingDepth uint64                `json:"newRemainingDepth"`
	MaxDepthCeiling   *uint64               `json:"maxDepthCeiling,omitempty"`
	Status            SubtreeReparentStatus `json:"status"` // "reparenting"
	UpdatedAt         string                `json:"updatedAt"`
}

// SubtreeReparentKey returns the canonical journal key `subtree-reparent:<targetId>`.
func SubtreeReparentKey(targetID string) string {
	return SubtreeReparentPrefix + targetID
}

// ParseSubtreeReparentKey extracts targetID from `subtree-reparent:<targetId>`.
func ParseSubtreeReparentKey(key string) (string, bool) {
	rest, ok := strings.CutPrefix(key, SubtreeReparentPrefix)
	if !ok || rest == "" {
		return "", false
	}
	return rest, true
}

// ActiveSubtreeReparentEntry represents one active (`status == "reparenting"`) durable
// `subtree-reparent:<targetId>` barrier in a working set.
type ActiveSubtreeReparentEntry struct {
	TargetID string
	Record   map[string]any
}

// HasActiveSubtreeReparent reports whether ws contains any active (`status == "reparenting"`)
// durable `subtree-reparent:<targetId>` barrier.
func HasActiveSubtreeReparent(ws map[string]any) bool {
	for k, v := range ws {
		if _, ok := ParseSubtreeReparentKey(k); !ok {
			continue
		}
		if obj, ok := v.(map[string]any); ok && obj["status"] == string(SubtreeReparentReparenting) {
			return true
		}
	}
	return false
}

// ActiveSubtreeReparents returns all active (`status == "reparenting"`) durable
// `subtree-reparent:<targetId>` entries sorted deterministically by `(newDepth ASC, targetId ASC)`.
func ActiveSubtreeReparents(ws map[string]any) []ActiveSubtreeReparentEntry {
	var out []ActiveSubtreeReparentEntry
	for k, v := range ws {
		keyTarget, ok := ParseSubtreeReparentKey(k)
		if !ok {
			continue
		}
		obj, ok := v.(map[string]any)
		if !ok || obj["status"] != string(SubtreeReparentReparenting) {
			continue
		}
		tid, _ := obj["targetId"].(string)
		tid = cmp.Or(tid, keyTarget)
		out = append(out, ActiveSubtreeReparentEntry{
			TargetID: tid,
			Record:   obj,
		})
	}
	slices.SortFunc(out, func(a, b ActiveSubtreeReparentEntry) int {
		da, _ := util.ParseSafeNonNegInt(a.Record["newDepth"])
		db, _ := util.ParseSafeNonNegInt(b.Record["newDepth"])
		if c := cmp.Compare(da, db); c != 0 {
			return c
		}
		return cmp.Compare(a.TargetID, b.TargetID)
	})
	return out
}
