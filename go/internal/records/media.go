package records

import (
	"slices"

	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
)

// ImageMediaTypes is the closed list of supported multimodal image MIME types.
var ImageMediaTypes = []string{
	"image/png",
	"image/jpeg",
	"image/webp",
	"image/gif",
}

// IsValidImageMediaType reports whether mediaType is one of the 4 supported image MIME types.
func IsValidImageMediaType(mediaType string) bool {
	return slices.Contains(ImageMediaTypes, mediaType)
}

// StoredMessagePart is a persisted text or image part stored on StoredMessage.Parts / CallRecord.ReceiptParts.
type StoredMessagePart struct {
	Type        string `json:"type"` // "text" | "image"
	Text        string `json:"text,omitempty"`
	MediaType   string `json:"mediaType,omitempty"`
	Bytes       uint64 `json:"bytes,omitzero"`
	SHA256      string `json:"sha256,omitempty"`
	Data        string `json:"data,omitempty"`
	ArtifactRef string `json:"artifactRef,omitempty"`
	Width       int    `json:"width,omitzero"`
	Height      int    `json:"height,omitzero"`
}

// StoredToolCallEntry is one tool call declaration stored on an assistant StoredMessage.
type StoredToolCallEntry struct {
	CallRef   string `json:"callRef"`
	ID        string `json:"id"`
	Name      string `json:"name"`
	Arguments string `json:"arguments"`
}

// ReasoningFormat values allowed on ContentBlock when Type == "reasoning".
const (
	ReasoningFormatContent = "content"
	ReasoningFormatSummary = "summary"
)

// ContentBlock represents one ordered text, reasoning, or image content block on an assistant message.
// Optional reasoning metadata fields (`signature`, `redactedData`, `encryptedContent`, `reasoningId`,
// `reasoningSummary`) are omitted when empty, and `reasoningFormat` is strictly `""`, `"content"`, or `"summary"`.
type ContentBlock struct {
	Type             string `json:"type"` // "text" | "reasoning" | "image"
	Text             string `json:"text,omitempty"`
	Signature        string `json:"signature,omitempty"`
	RedactedData     string `json:"redactedData,omitempty"`
	EncryptedContent string `json:"encryptedContent,omitempty"`
	ReasoningID      string `json:"reasoningId,omitempty"`
	ReasoningFormat  string `json:"reasoningFormat,omitempty"`
	ReasoningSummary string `json:"reasoningSummary,omitempty"`
	MediaType        string `json:"mediaType,omitempty"`
	Data             string `json:"data,omitempty"`
	ArtifactRef      string `json:"artifactRef,omitempty"`
	Bytes            uint64 `json:"bytes,omitzero"`
	SHA256           string `json:"sha256,omitempty"`
}

// ValidateContentBlock validates a ContentBlock's type and strict reasoningFormat constraint.
func ValidateContentBlock(b ContentBlock) error {
	switch b.Type {
	case "text":
		return nil
	case "reasoning":
		if b.ReasoningFormat != "" && b.ReasoningFormat != ReasoningFormatContent && b.ReasoningFormat != ReasoningFormatSummary {
			return errors.NewService("invalid-content-block", 400, "", map[string]any{"field": "reasoningFormat"})
		}
		return nil
	case "image":
		if b.MediaType != "" && !IsValidImageMediaType(b.MediaType) {
			return errors.NewService("invalid-content-block", 400, "", map[string]any{"field": "mediaType"})
		}
		return nil
	default:
		return errors.NewService("invalid-content-block", 400, "", map[string]any{"field": "type"})
	}
}

// StoredMessage is the durable `conv:<cid>:msg:<index>` record in Schema v7.
type StoredMessage struct {
	Index            uint64                `json:"index"`
	Role             string                `json:"role"` // "user" | "assistant" | "tool" | "event" | "system"
	Content          string                `json:"content"`
	Model            string                `json:"model,omitempty"`
	ModelBindingHash string                `json:"modelBindingHash,omitempty"`
	Parts            []StoredMessagePart   `json:"parts,omitempty"`
	Blocks           []ContentBlock        `json:"blocks,omitempty"`
	ResponseRef      string                `json:"responseRef,omitempty"`
	ToolCalls        []StoredToolCallEntry `json:"toolCalls,omitempty"`
	CallRef          string                `json:"callRef,omitempty"`
	CallID           string                `json:"callId,omitempty"`
	Name             string                `json:"name,omitempty"`
	IsError          *bool                 `json:"isError,omitempty"`
	Event            string                `json:"event,omitempty"`
	Meta             map[string]any        `json:"meta,omitempty"`
	TurnID           string                `json:"turnId,omitempty"`
	RequestID        string                `json:"requestId,omitempty"`
	CreatedAt        string                `json:"createdAt"`
}
