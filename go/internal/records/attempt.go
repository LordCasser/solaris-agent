package records

import (
	"slices"
	"strconv"
	"strings"

	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

const (
	RequestPrefix = "request:"
	AttemptPrefix = "attempt:"
)

// UsageFields is the closed 5-dimension token usage field set (`usage-statistics@1.0.0`).
var UsageFields = []string{
	"input",
	"output",
	"cacheRead",
	"cacheWrite",
	"reasoning",
}

// AttemptStatuses is the closed 4-value attempt status enum across all languages.
var AttemptStatuses = []string{
	"pending",
	"succeeded",
	"failed",
	"cancelled",
}

// RequestKey returns the journal key `request:<requestRef>`.
func RequestKey(requestRef string) string {
	return RequestPrefix + requestRef
}

// AttemptKey returns the canonical suffixed journal key `attempt:<requestRef>:<number>`.
func AttemptKey(requestRef string, number uint64) string {
	return AttemptPrefix + requestRef + ":" + strconv.FormatUint(number, 10)
}

// ParseAttemptKey parses `attempt:<requestRef>:<number>` (hasSuffix=true) or legacy `attempt:<requestRef>` (hasSuffix=false).
func ParseAttemptKey(key string) (requestRef string, number uint64, hasSuffix bool, ok bool) {
	rest, found := strings.CutPrefix(key, AttemptPrefix)
	if !found || rest == "" {
		return "", 0, false, false
	}
	colon := strings.LastIndexByte(rest, ':')
	if colon < 0 {
		return rest, 0, false, true
	}
	head := rest[:colon]
	tail := rest[colon+1:]
	if head == "" || tail == "" || tail[0] == '0' {
		return "", 0, false, false
	}
	for i := range len(tail) {
		if tail[i] < '0' || tail[i] > '9' {
			return "", 0, false, false
		}
	}
	n, err := strconv.ParseUint(tail, 10, 64)
	if err != nil || n == 0 || n > util.MaxSafeInt {
		return "", 0, false, false
	}
	return head, n, true, true
}

// RequestOwner records execution ownership on a frozen model request.
type RequestOwner struct {
	ConversationID       string  `json:"conversationId"`
	TurnID               string  `json:"turnId,omitempty"`
	ParentConversationID *string `json:"parentConversationId,omitempty"`
}

// RequestRecord is the durable `request:<requestRef>` record capturing frozen model request identity.
type RequestRecord struct {
	RequestRef           string         `json:"requestRef"`
	ConversationID       string         `json:"conversationId,omitempty"`
	TurnID               string         `json:"turnId,omitempty"`
	Owner                *RequestOwner  `json:"owner,omitempty"`
	Model                string         `json:"model"`
	ModelBindingHash     string         `json:"modelBindingHash,omitempty"`
	Purpose              string         `json:"purpose"`
	EstimatedInputTokens *uint64        `json:"estimatedInputTokens,omitempty"`
	Replaces             string         `json:"replaces,omitempty"`
	AnnouncedToolPool    map[string]any `json:"announcedToolPool,omitempty"`
	Result               map[string]any `json:"result,omitempty"`
	CreatedAt            string         `json:"createdAt"`
}

// UsageSnapshot holds the 5 optional non-negative token counts and their confirmed finalFields set.
type UsageSnapshot struct {
	Input       *uint64  `json:"input,omitempty"`
	Output      *uint64  `json:"output,omitempty"`
	CacheRead   *uint64  `json:"cacheRead,omitempty"`
	CacheWrite  *uint64  `json:"cacheWrite,omitempty"`
	Reasoning   *uint64  `json:"reasoning,omitempty"`
	FinalFields []string `json:"finalFields,omitempty"`
}

// Get returns the value of one named usage dimension (`input|output|cacheRead|cacheWrite|reasoning`).
func (u UsageSnapshot) Get(field string) (uint64, bool) {
	switch field {
	case "input":
		if u.Input != nil {
			return *u.Input, true
		}
	case "output":
		if u.Output != nil {
			return *u.Output, true
		}
	case "cacheRead":
		if u.CacheRead != nil {
			return *u.CacheRead, true
		}
	case "cacheWrite":
		if u.CacheWrite != nil {
			return *u.CacheWrite, true
		}
	case "reasoning":
		if u.Reasoning != nil {
			return *u.Reasoning, true
		}
	}
	return 0, false
}

// IsFinal reports whether field appears in FinalFields.
func (u UsageSnapshot) IsFinal(field string) bool {
	return slices.Contains(u.FinalFields, field)
}

// IsEmpty reports whether all 5 token dimensions are absent.
func (u UsageSnapshot) IsEmpty() bool {
	return u.Input == nil && u.Output == nil && u.CacheRead == nil && u.CacheWrite == nil && u.Reasoning == nil
}

// EqualDimensions compares the 5 optional token dimensions for exact equality.
func (u UsageSnapshot) EqualDimensions(other UsageSnapshot) bool {
	return ptrUint64Equal(u.Input, other.Input) &&
		ptrUint64Equal(u.Output, other.Output) &&
		ptrUint64Equal(u.CacheRead, other.CacheRead) &&
		ptrUint64Equal(u.CacheWrite, other.CacheWrite) &&
		ptrUint64Equal(u.Reasoning, other.Reasoning)
}

// AttemptRecord is the durable `attempt:<requestRef>:<number>` record.
type AttemptRecord struct {
	RequestRef           string         `json:"requestRef"`
	Number               uint64         `json:"number"`
	SessionID            string         `json:"sessionId,omitempty"`
	ConversationID       string         `json:"conversationId,omitempty"`
	ParentConversationID *string        `json:"parentConversationId,omitempty"`
	TurnID               string         `json:"turnId,omitempty"`
	Model                string         `json:"model,omitempty"`
	Purpose              string         `json:"purpose,omitempty"`
	Status               string         `json:"status"`
	Usage                *UsageSnapshot `json:"usage,omitempty"`
	FinalFields          []string       `json:"finalFields,omitempty"`
	Error                map[string]any `json:"error,omitempty"`
	CreatedAt            string         `json:"createdAt"`
	FinishedAt           string         `json:"finishedAt,omitempty"`
}

func ptrUint64Equal(a, b *uint64) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}
