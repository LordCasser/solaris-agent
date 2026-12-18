package records

import (
	"slices"
	"strings"
	"sync"
	"unicode/utf8"

	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

const (
	// MaxPartialOutputTextBytes caps cumulative serialized inner JSON bytes retained across all
	// `"text"` blocks in a cancelled turn's partialOutput (64 KiB).
	MaxPartialOutputTextBytes = 65_536

	// MaxPartialOutputReasoningBytes caps cumulative serialized inner JSON bytes retained across
	// all `"reasoning"` blocks in a cancelled turn's partialOutput (32 KiB).
	MaxPartialOutputReasoningBytes = 32_768

	// MaxPartialOutputBlocks caps the total number of distinct blocks in a cancelled turn's
	// partialOutput.
	MaxPartialOutputBlocks = 64
)

// PartialOutputBlock is one wire-stripped plain-text display block (`"text"` or `"reasoning"`)
// retained on a cancelled turn's partialOutput.
type PartialOutputBlock struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

// TurnPartialOutput is the bounded display-only partial streaming output persisted on a
// cancelled TurnRecord (`conv:<cid>:turn:<turnId>.partialOutput`).
//
// AfterMessageIndex intentionally omits `omitempty` so `nil` (empty conversation) marshals
// explicitly as `"afterMessageIndex":null`.
type TurnPartialOutput struct {
	Text              string               `json:"text"`
	Blocks            []PartialOutputBlock `json:"blocks"`
	RequestRef        string               `json:"requestRef"`
	Attempt           int                  `json:"attempt"`
	AfterMessageIndex *int                 `json:"afterMessageIndex"`
	Truncated         bool                 `json:"truncated"`
}

// TurnPartialOutputDraft holds the bounded streaming draft captured from a cancelled model
// attempt before attaching the conversation's final `afterMessageIndex` anchor at settlement.
type TurnPartialOutputDraft struct {
	Text       string
	Blocks     []PartialOutputBlock
	RequestRef string
	Attempt    int
	Truncated  bool
}

type partialOutputBlockEntry struct {
	kind       string
	blockIndex uint64
	text       []byte
}

// PartialOutputBuffer incrementally bounds streaming `text` and `reasoning` deltas for a single
// model attempt using independent serialized inner JSON byte budgets and strict prefix
// monotonicity per kind. Safe for concurrent Push/Finalize calls across goroutines.
type PartialOutputBuffer struct {
	mu                 sync.Mutex
	requestRef         string
	attempt            int
	blocks             []partialOutputBlockEntry
	usedTextBytes      int
	usedReasoningBytes int
	textExhausted      bool
	reasoningExhausted bool
	truncated          bool
}

// NewPartialOutputBuffer creates an empty PartialOutputBuffer bound to `(requestRef, attempt)`.
func NewPartialOutputBuffer(requestRef string, attempt int) *PartialOutputBuffer {
	return &PartialOutputBuffer{
		requestRef: requestRef,
		attempt:    attempt,
	}
}

// Push appends a streaming delta chunk (`kind ∈ {"text", "reasoning"}`) into the bounded buffer.
// Invalid UTF-8 sequences are replaced with U+FFFD; empty inputs are ignored. Once a kind
// overflows its independent serialized inner JSON byte budget, that kind retains the longest
// valid UTF-8 prefix that fits, sets `truncated = true`, and marks that kind exhausted so later
// shorter chunks cannot skip past the truncation point (strict prefix monotonicity), while
// preserving the other kind's independent budget.
func (b *PartialOutputBuffer) Push(kind string, blockIndex uint64, rawText string) {
	if b == nil || rawText == "" {
		return
	}
	if kind != "text" && kind != "reasoning" {
		return
	}
	clean := strings.ToValidUTF8(rawText, "\uFFFD")
	if clean == "" {
		return
	}

	b.mu.Lock()
	defer b.mu.Unlock()

	var (
		capBytes  int
		used      *int
		exhausted *bool
	)
	if kind == "text" {
		capBytes = MaxPartialOutputTextBytes
		used = &b.usedTextBytes
		exhausted = &b.textExhausted
	} else {
		capBytes = MaxPartialOutputReasoningBytes
		used = &b.usedReasoningBytes
		exhausted = &b.reasoningExhausted
	}

	if *exhausted {
		b.truncated = true
		return
	}

	sameAsLast := len(b.blocks) > 0 &&
		b.blocks[len(b.blocks)-1].kind == kind &&
		b.blocks[len(b.blocks)-1].blockIndex == blockIndex
	if !sameAsLast && len(b.blocks) >= MaxPartialOutputBlocks {
		b.truncated = true
		return
	}

	remaining := capBytes - *used
	chunkBytes := util.SerializedInnerJSONBytes(clean)

	var (
		toAppend      string
		appendedBytes int
	)
	if chunkBytes <= remaining {
		toAppend = clean
		appendedBytes = chunkBytes
	} else {
		b.truncated = true
		*exhausted = true
		toAppend, appendedBytes = serializedJSONPrefix(clean, remaining)
		if toAppend == "" {
			return
		}
	}

	if sameAsLast {
		b.blocks[len(b.blocks)-1].text = append(b.blocks[len(b.blocks)-1].text, toAppend...)
	} else {
		b.blocks = append(b.blocks, partialOutputBlockEntry{
			kind:       kind,
			blockIndex: blockIndex,
			text:       append([]byte(nil), toAppend...),
		})
	}
	*used += appendedBytes
}

// Finalize freezes the accumulated blocks into a TurnPartialOutputDraft, returning nil if zero
// non-empty blocks were retained.
func (b *PartialOutputBuffer) Finalize() *TurnPartialOutputDraft {
	if b == nil {
		return nil
	}
	b.mu.Lock()
	defer b.mu.Unlock()

	if len(b.blocks) == 0 {
		return nil
	}
	blocks := make([]PartialOutputBlock, 0, len(b.blocks))
	var textBuilder strings.Builder
	for i := range b.blocks {
		blkText := string(b.blocks[i].text)
		if blkText == "" {
			continue
		}
		blocks = append(blocks, PartialOutputBlock{
			Type: b.blocks[i].kind,
			Text: blkText,
		})
		if b.blocks[i].kind == "text" {
			textBuilder.WriteString(blkText)
		}
	}
	if len(blocks) == 0 {
		return nil
	}
	return &TurnPartialOutputDraft{
		Text:       textBuilder.String(),
		Blocks:     blocks,
		RequestRef: b.requestRef,
		Attempt:    b.attempt,
		Truncated:  b.truncated,
	}
}

// MaterializeTurnPartialOutput attaches `afterMessageIndex` (0-based index of the conversation's
// final persisted message after cancel settlement, or nil when `messageCount <= 0`) onto draft.
func MaterializeTurnPartialOutput(draft *TurnPartialOutputDraft, messageCount int) *TurnPartialOutput {
	if draft == nil || len(draft.Blocks) == 0 {
		return nil
	}
	var afterIdx *int
	if messageCount > 0 {
		v := messageCount - 1
		afterIdx = &v
	}
	return &TurnPartialOutput{
		Text:              draft.Text,
		Blocks:            slices.Clone(draft.Blocks),
		RequestRef:        draft.RequestRef,
		Attempt:           draft.Attempt,
		AfterMessageIndex: afterIdx,
		Truncated:         draft.Truncated,
	}
}

// TurnPartialOutputToMap converts po into its canonical JSON-shaped map for journal persistence.
func TurnPartialOutputToMap(po *TurnPartialOutput) map[string]any {
	if po == nil || len(po.Blocks) == 0 {
		return nil
	}
	blocks := make([]any, len(po.Blocks))
	for i, blk := range po.Blocks {
		blocks[i] = map[string]any{
			"type": blk.Type,
			"text": blk.Text,
		}
	}
	var afterIdx any
	if po.AfterMessageIndex != nil {
		afterIdx = *po.AfterMessageIndex
	}
	return map[string]any{
		"text":              po.Text,
		"blocks":            blocks,
		"requestRef":        po.RequestRef,
		"attempt":           po.Attempt,
		"afterMessageIndex": afterIdx,
		"truncated":         po.Truncated,
	}
}

// serializedJSONPrefix extracts the longest valid UTF-8 rune-boundary prefix of s whose
// `util.SerializedInnerJSONBytes` is <= maxBytes, along with that exact byte count.
func serializedJSONPrefix(s string, maxBytes int) (string, int) {
	if maxBytes <= 0 || s == "" {
		return "", 0
	}
	used := 0
	end := 0
	for i, r := range s {
		cost := serializedJSONRuneBytes(r)
		if used+cost > maxBytes {
			break
		}
		used += cost
		end = i + utf8.RuneLen(r)
	}
	return s[:end], used
}

// serializedJSONRuneBytes returns the exact byte length written by util.EncodeJSONString
// for a single valid UTF-8 rune (no HTML or U+2028/U+2029 escaping).
func serializedJSONRuneBytes(r rune) int {
	if r < utf8.RuneSelf {
		b := byte(r)
		if b >= 0x20 && b != '"' && b != '\\' {
			return 1
		}
		switch b {
		case '"', '\\', '\b', '\f', '\n', '\r', '\t':
			return 2
		default:
			return 6 // \u00xx
		}
	}
	if n := utf8.RuneLen(r); n > 0 {
		return n
	}
	return 3 // U+FFFD
}
