package records

import (
	"strings"

	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

const (
	// CallPrefix is the journal key prefix for durable tool call records.
	CallPrefix = "call:"
	// InlineArgumentBytes is the 64 KiB threshold above which rawArguments/prepared are offloaded to CAS stubs.
	InlineArgumentBytes = 65_536
	// DefaultPreviewChars is the default Unicode scalar preview cap for MessageSummary.
	DefaultPreviewChars = 160
	// MaxPreviewChars is the hard maximum Unicode scalar preview cap.
	MaxPreviewChars = 512
)

// CallKey returns the journal key `call:<callRef>`.
func CallKey(callRef string) string {
	return CallPrefix + callRef
}

// ParseOffloadStub strictly classifies an offloaded rawArguments/prepared CAS stub:
// exact 2 keys (`artifactRef`, `bytes`), lowercase 64-hex `artifactRef`, and `bytes > InlineArgumentBytes` (65,536).
func ParseOffloadStub(v any) (artifactRef string, sizeBytes uint64, ok bool) {
	obj, isMap := v.(map[string]any)
	if !isMap || len(obj) != 2 {
		return "", 0, false
	}
	aref, isStr := obj["artifactRef"].(string)
	if !isStr || !util.IsValidArtifactRef(aref) {
		return "", 0, false
	}
	b, isInt := util.ParseSafeNonNegInt(obj["bytes"])
	if !isInt || b <= InlineArgumentBytes {
		return "", 0, false
	}
	return aref, b, true
}

// CallEvidence represents either inline tool evidence or an offloaded CAS artifact reference.
type CallEvidence struct {
	Value       any    `json:"value,omitempty"`
	ArtifactRef string `json:"artifactRef,omitempty"`
	Bytes       uint64 `json:"bytes,omitzero"`
}

// CallContinuation records the `p1.<sha256>` continuation handle for large truncated tool outputs.
type CallContinuation struct {
	P1     string `json:"p1"`
	Kind   string `json:"kind"` // "evidence" | "projection"
	Bytes  uint64 `json:"bytes"`
	Digest string `json:"digest"`
}

// CallSchedule tracks five-lane tool scheduler state for one call inside a batch.
type CallSchedule struct {
	BatchRef      string   `json:"batchRef"`
	CallID        string   `json:"callId"`
	Ack           string   `json:"ack,omitempty"` // "queued" | "running"
	Delivered     bool     `json:"delivered,omitzero"`
	Content       string   `json:"content,omitempty"`
	TerminalOrder *uint64  `json:"terminalOrder,omitempty"`
	OriginRefs    []string `json:"originRefs,omitempty"`
	DeliveredRef  string   `json:"deliveredRef,omitempty"`
	AskRequestRef string   `json:"askRequestRef,omitempty"`
}

// CallRecord is the durable `call:<callRef>` tool execution record.
type CallRecord struct {
	CallRef              string              `json:"callRef"`
	CallID               string              `json:"callId,omitempty"`
	ConversationID       string              `json:"conversationId"`
	Name                 string              `json:"name"`
	RawArguments         any                 `json:"rawArguments"` // string or offload stub
	Prepared             any                 `json:"prepared"`
	Status               string              `json:"status"`           // "running" | "succeeded" | "failed" | "not-executed" | "backgrounded"
	Replay               string              `json:"replay,omitempty"` // "safe" | "unsafe"
	DispatchStarted      bool                `json:"dispatchStarted,omitzero"`
	EffectUncertain      bool                `json:"effectUncertain,omitzero"`
	ToolFingerprint      string              `json:"toolFingerprint,omitempty"`
	Schedule             *CallSchedule       `json:"schedule,omitempty"`
	Evidence             *CallEvidence       `json:"evidence,omitempty"`
	Continuation         *CallContinuation   `json:"continuation,omitempty"`
	ProducerCallRef      string              `json:"producerCallRef,omitempty"`
	InteractionID        string              `json:"interactionId,omitempty"`
	ReceiptContent       string              `json:"receiptContent,omitempty"`
	ReceiptParts         []StoredMessagePart `json:"receiptParts,omitempty"`
	ReceiptIsError       bool                `json:"receiptIsError,omitzero"`
	Error                map[string]any      `json:"error,omitempty"`
	Discovery            map[string]any      `json:"discovery,omitempty"`
	BackgroundOriginRefs []string            `json:"backgroundOriginRefs,omitempty"`
	TurnID               string              `json:"turnId"`
	RequestID            string              `json:"requestId"`
}

// TurnRecord is the durable `conv:<cid>:turn:<turnId>` record.
type TurnRecord struct {
	TurnID         string             `json:"turnId"`
	ConversationID string             `json:"conversationId"`
	RequestID      string             `json:"requestId"`
	BranchID       string             `json:"branchId"`
	Status         string             `json:"status"` // "running" | "completed" | "failed" | "cancelled"
	Output         any                `json:"output,omitempty"`
	OutputKind     string             `json:"outputKind,omitempty"` // "reply" | "contract"
	ResponseRef    string             `json:"responseRef,omitempty"`
	Error          map[string]any     `json:"error,omitempty"`
	PartialOutput  *TurnPartialOutput `json:"partialOutput,omitempty"`
	StartedAt      string             `json:"startedAt"`
	CreatedAt      string             `json:"createdAt,omitempty"`
	CompletedAt    string             `json:"completedAt,omitempty"`
	FinishedAt     string             `json:"finishedAt,omitempty"`
}

// MessageSummary is the public read-only summary entry returned by Session.MessageSummaries.
type MessageSummary struct {
	Index         uint64  `json:"index"`
	Role          string  `json:"role"`
	TurnID        *string `json:"turnId"`
	CreatedAt     *string `json:"createdAt"`
	HasToolCalls  bool    `json:"hasToolCalls"`
	ToolCallCount uint64  `json:"toolCallCount"`
	ContentBytes  uint64  `json:"contentBytes"`
	Preview       string  `json:"preview"`
	Event         string  `json:"event,omitempty"`
	CallRef       string  `json:"callRef,omitempty"`
	Name          string  `json:"name,omitempty"`
	IsError       *bool   `json:"isError,omitempty"`
}

// MessageMeta is the lightweight secondary-index metadata extracted per `conv:<cid>:msg:<index>`.
type MessageMeta struct {
	CID                   string   `json:"cid"`
	Index                 uint64   `json:"index"`
	Role                  string   `json:"role"`
	Event                 string   `json:"event,omitempty"`
	TurnID                *string  `json:"turnId"`
	CreatedAt             *string  `json:"createdAt"`
	RawCreatedAt          *string  `json:"rawCreatedAt,omitempty"`
	HasToolCalls          bool     `json:"hasToolCalls"`
	ToolCallCount         uint64   `json:"toolCallCount"`
	ContentBytes          uint64   `json:"contentBytes"`
	Preview               string   `json:"preview"`
	ImageArtifactRefs     []string `json:"imageArtifactRefs,omitempty"`
	CallRef               string   `json:"callRef,omitempty"`
	CallID                string   `json:"callId,omitempty"`
	Name                  string   `json:"name,omitempty"`
	IsError               *bool    `json:"isError,omitempty"`
	AssistantToolCallRefs []string `json:"assistantToolCallRefs,omitempty"`
	ResponseRef           string   `json:"responseRef,omitempty"`
}

// AttemptMeta is the lightweight secondary-index metadata extracted per `attempt:*` record.
type AttemptMeta struct {
	Key            string        `json:"ref"`
	RequestRef     string        `json:"requestRef"`
	Number         uint64        `json:"number"`
	ConversationID string        `json:"conversationId,omitempty"`
	TurnID         string        `json:"turnId,omitempty"`
	Model          string        `json:"model,omitempty"`
	Purpose        string        `json:"purpose,omitempty"`
	Status         string        `json:"status"`
	HasUsage       bool          `json:"hasUsage,omitzero"`
	Usage          UsageSnapshot `json:"usage,omitzero"`
	FinalFields    []string      `json:"finalFields,omitempty"`
	Malformed      bool          `json:"malformed,omitzero"`
	Digest         string        `json:"digest,omitempty"`
}

// CallMeta is the lightweight secondary-index metadata extracted per `call:<callRef>` record.
type CallMeta struct {
	CallRef                string   `json:"callRef"`
	ConversationID         string   `json:"conversationId"`
	TurnID                 *string  `json:"turnId"`
	Name                   string   `json:"name"`
	Status                 string   `json:"status"`
	DispatchStarted        bool     `json:"dispatchStarted"`
	ChangeIndex            int      `json:"changeIndex"`
	IsAdmittedSearchTools  bool     `json:"isAdmittedSearchTools,omitzero"`
	AdmittedToolNames      []string `json:"admittedToolNames,omitempty"`
	P1                     string   `json:"p1,omitempty"`
	ContinuationDigest     string   `json:"continuationDigest,omitempty"`
	ContinuationBytes      uint64   `json:"continuationBytes,omitzero"`
	EvidenceArtifactRef    string   `json:"evidenceArtifactRef,omitempty"`
	ArgsArtifactRef        string   `json:"argsArtifactRef,omitempty"`
	ArgumentsBytes         uint64   `json:"argumentsBytes,omitzero"`
	HasArgumentsBytes      bool     `json:"hasArgumentsBytes,omitzero"`
	ArgumentsOversized     bool     `json:"argumentsOversized,omitzero"`
	PreparedArtifactRef    string   `json:"preparedArtifactRef,omitempty"`
	ReceiptImageRefs       []string `json:"receiptImageRefs,omitempty"`
	IsOwnArtifact          bool     `json:"isOwnArtifact,omitzero"`
	HasUndeliveredSchedule bool     `json:"hasUndeliveredSchedule,omitzero"`
	ScheduleTerminalOrder  *uint64  `json:"scheduleTerminalOrder,omitempty"`
}

// RequestMeta is the lightweight secondary-index metadata extracted per `request:<requestRef>` record.
type RequestMeta struct {
	RequestRef            string  `json:"requestRef"`
	ConversationID        string  `json:"conversationId,omitempty"`
	TurnID                string  `json:"turnId,omitempty"`
	Model                 string  `json:"model,omitempty"`
	Purpose               string  `json:"purpose,omitempty"`
	HasResult             bool    `json:"hasResult"`
	HasAnnouncedToolPool  bool    `json:"hasAnnouncedToolPool,omitzero"`
	ResultBodyArtifactRef string  `json:"resultBodyArtifactRef,omitempty"`
	EstimatedInputTokens  *uint64 `json:"estimatedInputTokens,omitempty"`
	ModelBindingHash      string  `json:"modelBindingHash,omitempty"`
}

// TurnMeta is the lightweight secondary-index metadata extracted per `conv:<cid>:turn:<turnId>` record.
type TurnMeta struct {
	CID         string `json:"cid"`
	TurnID      string `json:"turnId"`
	Status      string `json:"status"`
	CreatedAt   string `json:"createdAt,omitempty"`
	CompletedAt string `json:"completedAt,omitempty"`
	FinishedAt  string `json:"finishedAt,omitempty"`
}

// RowMeta bundles all secondary index entries extracted from one committed journal batch.
type RowMeta struct {
	Messages []MessageMeta `json:"messages"`
	Attempts []AttemptMeta `json:"attempts"`
	Calls    []CallMeta    `json:"calls"`
	Requests []RequestMeta `json:"requests"`
	Turns    []TurnMeta    `json:"turns,omitempty"`
}

// ExtractMessageTextStats computes deterministic `(contentBytes, preview)` from a logical message map:
//   - Real text: non-empty `content`, else `\n`-joined non-empty `type=="text"` parts, else `""`.
//   - `contentBytes`: UTF-8 byte length of real text (`0` for image-only messages).
//   - `preview`: first `maxPreviewChars` Unicode scalar code points of real text, or `"[image]"` if image-only.
func ExtractMessageTextStats(msg map[string]any, maxPreviewChars int) (contentBytes uint64, preview string) {
	if msg == nil {
		return 0, ""
	}
	content, _ := msg["content"].(string)
	parts, _ := msg["parts"].([]any)

	realText := content
	if realText == "" && len(parts) > 0 {
		var texts []string
		for _, p := range parts {
			pm, ok := p.(map[string]any)
			if !ok {
				continue
			}
			if pm["type"] == "text" {
				if t, ok := pm["text"].(string); ok && t != "" {
					texts = append(texts, t)
				}
			}
		}
		realText = strings.Join(texts, "\n")
	}

	contentBytes = uint64(len(realText))
	previewSource := realText
	if previewSource == "" && len(parts) > 0 {
		for _, p := range parts {
			if pm, ok := p.(map[string]any); ok && pm["type"] == "image" {
				previewSource = "[image]"
				break
			}
		}
	}
	return contentBytes, util.TruncateUTF8Codepoints(previewSource, maxPreviewChars)
}

// ExtractImageArtifactRefs extracts deduplicated externalized image `artifactRef` strings (64-hex) from parts.
func ExtractImageArtifactRefs(parts any) []string {
	arr, ok := parts.([]any)
	if !ok || len(arr) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(arr))
	var out []string
	for _, item := range arr {
		pm, ok := item.(map[string]any)
		if !ok || pm["type"] != "image" {
			continue
		}
		aref, ok := pm["artifactRef"].(string)
		if !ok || !util.IsValidArtifactRef(aref) {
			continue
		}
		if _, dup := seen[aref]; !dup {
			seen[aref] = struct{}{}
			out = append(out, aref)
		}
	}
	return out
}

// IsEventReqKey reports whether key is a legacy/internal `conv:*:event-req:*` key.
func IsEventReqKey(key string) bool {
	return strings.HasPrefix(key, ConvPrefix) && strings.Contains(key, ":event-req:")
}

// IsAlwaysWorkingSetKey reports whether a non-null key must always stay in the bounded in-memory working set.
func IsAlwaysWorkingSetKey(key string) bool {
	if strings.HasPrefix(key, SessionPrefix) ||
		key == BindingKey ||
		key == CurrentKey ||
		strings.HasPrefix(key, BranchPrefix) ||
		strings.HasPrefix(key, NodePrefix) ||
		strings.HasPrefix(key, PointPrefix) ||
		strings.HasPrefix(key, RewindPrefix) ||
		strings.HasPrefix(key, RewindOpPrefix) ||
		strings.HasPrefix(key, ConversationPrefix) ||
		strings.HasPrefix(key, DelegationPrefix) {
		return true
	}
	if _, ok := ParseTaskBoardKey(key); ok {
		return true
	}
	if _, ok := ParseCompactionKey(key); ok {
		return true
	}
	return false
}

// ShouldKeepInWorkingSet classifies whether `(key, val)` belongs in the bounded in-memory working set.
func ShouldKeepInWorkingSet(key string, val any) bool {
	if val == nil {
		return false
	}
	if _, _, ok := ParseMessageKey(key); ok {
		return false
	}
	if strings.HasPrefix(key, RequestPrefix) || strings.HasPrefix(key, DirectivePrefix) || IsEventReqKey(key) {
		return false
	}
	obj, _ := val.(map[string]any)
	status, _ := obj["status"].(string)

	if _, _, ok := ParseTurnKey(key); ok {
		return status == "running"
	}
	if strings.HasPrefix(key, CallPrefix) {
		if status == "running" {
			return true
		}
		if sched, ok := obj["schedule"].(map[string]any); ok {
			ack, _ := sched["ack"].(string)
			delivered, _ := sched["delivered"].(bool)
			return (ack == "running" || ack == "queued") && !delivered
		}
		return false
	}
	if strings.HasPrefix(key, AttemptPrefix) {
		return status == "pending"
	}
	if strings.HasPrefix(key, InteractionPrefix) {
		return status == "pending"
	}
	if _, _, ok := ParseInboxKey(key); ok {
		if status == "queued" {
			return true
		}
		if status == "delivered" {
			if refs, ok := obj["artifactRefs"].([]any); ok && len(refs) > 0 {
				return true
			}
			if refs, ok := obj["artifactRefs"].([]string); ok && len(refs) > 0 {
				return true
			}
		}
		return false
	}
	if _, _, ok := ParsePendingDirectiveKey(key); ok {
		return status == "queued"
	}
	if strings.HasPrefix(key, SidebandPrefix) {
		return status == "running"
	}
	if strings.HasPrefix(key, SubtreeClosePrefix) {
		return status == "closing"
	}
	if strings.HasPrefix(key, SubtreeReparentPrefix) {
		return status == string(SubtreeReparentReparenting)
	}
	return true
}
