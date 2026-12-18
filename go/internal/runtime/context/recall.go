package rtcontext

import (
	"cmp"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"fmt"
	"math"
	"math/bits"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/LordCasser/solaris-agent/go/v2/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/llm/projection"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/tools"
	"github.com/LordCasser/solaris-agent/go/v2/internal/storage"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

// RecallMode identifies the three mutually exclusive deterministic `recall_context` modes.
type RecallMode string

const (
	RecallModeSearch RecallMode = "search"
	RecallModeRange  RecallMode = "range"
	RecallModeSlice  RecallMode = "message_slice"
)

// RecallDetail selects Range mode payload folding verbosity.
type RecallDetail string

const (
	RecallDetailCompact RecallDetail = "compact"
	RecallDetailFull    RecallDetail = "full"
)

const (
	// DefaultRecallSearchLimit and MaxRecallSearchLimit bound Search mode hits per page.
	DefaultRecallSearchLimit = 8
	MaxRecallSearchLimit     = 20

	// DefaultRecallRangeLimit and MaxRecallRangeLimit bound Range mode leaf units per page.
	DefaultRecallRangeLimit = 8
	MaxRecallRangeLimit     = 20

	// MaxRecallQuerySerializedBytes caps the JSON-escaped inner UTF-8 byte size of Search query strings.
	MaxRecallQuerySerializedBytes = 512

	// Compact mode folding thresholds and head/tail splits.
	compactToolOutputFoldBytes = 1_152
	compactToolOutputHeadBytes = 896
	compactToolOutputTailBytes = 256

	compactToolArgsFoldBytes = 1_152
	compactToolArgsHeadBytes = 896
	compactToolArgsTailBytes = 256

	compactTextFoldBytes = 4_224
	compactTextHeadBytes = 3_072
	compactTextTailBytes = 1_152

	// 4-Rung escalation ladder thresholds when unit[0] exceeds effectiveRecallBudget.
	rung1FoldBytes = 512
	rung1HeadBytes = 384
	rung1TailBytes = 128

	rung2FoldBytes = 128
	rung2HeadBytes = 96
	rung2TailBytes = 32

	searchSnippetMaxBytes = 240

	// Pure 64-bit integer fixed-point BM25F parameters.
	bm25fK1M int64 = 1200 // k1 = 1.2 scaled by 1000
	bm25fBM  int64 = 750  // b  = 0.75 scaled by 1000
)

var (
	recallAllowedModes = []string{"search", "range", "message_slice"}
	recallValidKeys    = []string{
		"query", "cursor",
		"startUnitId", "endUnitId", "detail",
		"messageIndex", "callId", "offset",
		"limit",
	}

	// 4 BM25F fields: user(30) > sig(22) > assistant(18) > tool(10).
	bm25fFieldNames   = [4]string{"user", "sig", "assistant", "tool"}
	bm25fFieldWeights = [4]int64{30, 22, 18, 10}

	// 17-entry piecewise-linear lookup table for log2(1 + i/16) * 10000.
	log2Frac1e4 = [17]int64{
		0, 875, 1699, 2479, 3219, 3923, 4594, 5236,
		5850, 6439, 7004, 7549, 8074, 8580, 9069, 9542, 10000,
	}
)

// RecallArgs holds strictly validated arguments for one of the three mutually exclusive
// `recall_context` modes (Search / Range / MessageSlice).
type RecallArgs struct {
	Mode         RecallMode   `json:"mode"`
	Query        string       `json:"query,omitempty"`
	Cursor       string       `json:"cursor,omitempty"`
	StartUnitID  string       `json:"startUnitId,omitempty"`
	EndUnitID    string       `json:"endUnitId,omitempty"`
	Detail       RecallDetail `json:"detail,omitempty"`
	MessageIndex *uint64      `json:"messageIndex,omitempty"`
	CallID       string       `json:"callId,omitempty"`
	Offset       *int         `json:"offset,omitempty"`
	Limit        *int         `json:"limit,omitempty"`
}

// RecallBudgetInput supplies the batch and context window parameters for ComputeEffectiveRecallBudget.
type RecallBudgetInput struct {
	ConfiguredMaxPageBytes int
	EffectiveToolLimit     int
	BatchSize              int
	RecallBatchCount       int
	RemainingInputTokens   int64
}

// RecallExecutionEnv bundles all local read-only state required by ExecuteRecall.
type RecallExecutionEnv struct {
	ConversationID string
	ArtifactsDir   string
	Journal        *storage.Journal
	RawMessages    []map[string]any
	Indexed        []IndexedMessage
	CompactionView *records.CompactionViewRecord
	BudgetBytes    int
}

// RecallFormattedReceipt pairs the self-capped terminal JSON receipt string with its persisted
// CallEvidence. Continuation is ALWAYS nil (recall_context is a terminal paging primitive).
type RecallFormattedReceipt struct {
	Content  string
	Payload  map[string]any
	Evidence records.CallEvidence
}

// RecallToken pairs a normalized lexical term with its fixed-point weight (1000 or 350) and
// 0-based UTF-8 byte offset within the source string.
type RecallToken struct {
	Term       string
	Weight     int64
	ByteOffset int
}

// ComputeEffectiveRecallBudget computes the batch-aware terminal page byte budget:
//
//	hardCeiling = min(configuredMax, effectiveToolLimit, max(1_024, floor(393_216 / max(1, batchSize))))
//	floorBytes  = min(2_048, hardCeiling)
//	windowShare = floor(max(0, remainingInputTokens) * 3 / (4 * max(1, recallBatchCount)))
//	effectiveRecallBudget = clamp(windowShare, floorBytes, hardCeiling)
func ComputeEffectiveRecallBudget(in RecallBudgetInput) int {
	configuredMax := in.ConfiguredMaxPageBytes
	if configuredMax < definitions.MinRecallMaxPageBytes || configuredMax > definitions.MaxRecallMaxPageBytes {
		configuredMax = definitions.DefaultRecallMaxPageBytes
	}
	effTool := in.EffectiveToolLimit
	if effTool <= 0 {
		effTool = definitions.DefaultFallbackToolOutputBytes
	}
	batchSize := max(1, in.BatchSize)
	batchCapPerCall := max(definitions.MinBatchPerCallOutputBytes, definitions.BatchToolOutputTotalCapBytes/batchSize)
	hardCeiling := min(configuredMax, effTool, batchCapPerCall)
	floorBytes := min(definitions.MinRecallMaxPageBytes, hardCeiling)

	recallCount := max(1, in.RecallBatchCount)
	rem := max(int64(0), in.RemainingInputTokens)
	var windowShare int
	if uint64(rem) > math.MaxInt64/3 {
		windowShare = hardCeiling
	} else {
		shareU64 := (uint64(rem) * 3) / (4 * uint64(recallCount))
		if shareU64 >= uint64(hardCeiling) {
			windowShare = hardCeiling
		} else {
			windowShare = int(shareU64)
		}
	}
	return min(hardCeiling, max(floorBytes, windowShare))
}

// ParseRecallArguments strictly parses and validates flat 3-mode `recall_context` arguments,
// rejecting unknown keys, missing mode keys, cross-mode conflicts, or invalid field combinations
// with `400 invalid-arguments` carrying structured self-correction `details`.
func ParseRecallArguments(raw map[string]any) (RecallArgs, error) {
	if raw == nil {
		return RecallArgs{}, errors.NewService("invalid-arguments", 400, "recall_context arguments must be a JSON object", map[string]any{
			"reason":       "invalid-arguments",
			"allowedModes": slices.Clone(recallAllowedModes),
		})
	}

	var unexpected []string
	for k := range raw {
		if !slices.Contains(recallValidKeys, k) {
			unexpected = append(unexpected, k)
		}
	}
	if len(unexpected) > 0 {
		slices.Sort(unexpected)
		return RecallArgs{}, errors.NewService("invalid-arguments", 400, "unexpected recall_context fields", map[string]any{
			"reason":         "unexpected-fields",
			"unexpectedKeys": unexpected,
			"allowedModes":   slices.Clone(recallAllowedModes),
		})
	}

	_, hasQuery := raw["query"]
	_, hasStart := raw["startUnitId"]
	_, hasMsgIdx := raw["messageIndex"]

	var modeKeys []string
	if hasQuery {
		modeKeys = append(modeKeys, "query")
	}
	if hasStart {
		modeKeys = append(modeKeys, "startUnitId")
	}
	if hasMsgIdx {
		modeKeys = append(modeKeys, "messageIndex")
	}

	if len(modeKeys) == 0 {
		details := map[string]any{
			"reason":       "missing-mode-key",
			"allowedModes": slices.Clone(recallAllowedModes),
		}
		if len(raw) > 0 {
			present := make([]string, 0, len(raw))
			for k := range raw {
				present = append(present, k)
			}
			slices.Sort(present)
			details["conflictingFields"] = present
		}
		return RecallArgs{}, errors.NewService("invalid-arguments", 400, "specify exactly one mode key: query, startUnitId, or messageIndex", details)
	}
	if len(modeKeys) > 1 {
		slices.Sort(modeKeys)
		return RecallArgs{}, errors.NewService("invalid-arguments", 400, "mutually exclusive recall_context modes cannot be combined", map[string]any{
			"reason":            "conflicting-modes",
			"conflictingFields": modeKeys,
			"allowedModes":      slices.Clone(recallAllowedModes),
		})
	}

	checkAllowedForMode := func(mode RecallMode, allowed []string) error {
		var conflicts []string
		for k := range raw {
			if !slices.Contains(allowed, k) {
				conflicts = append(conflicts, k)
			}
		}
		if len(conflicts) > 0 {
			slices.Sort(conflicts)
			return errors.NewService("invalid-arguments", 400, fmt.Sprintf("conflicting fields for recall_context %s mode", mode), map[string]any{
				"reason":            "conflicting-fields",
				"mode":              string(mode),
				"conflictingFields": conflicts,
				"allowedModes":      slices.Clone(recallAllowedModes),
			})
		}
		return nil
	}

	parseOptionalLimit := func() (*int, error) {
		rawLim, exists := raw["limit"]
		if !exists {
			return nil, nil
		}
		n, ok := util.ParseSafeNonNegInt(rawLim)
		if !ok || n < 1 || n > uint64(math.MaxInt) {
			return nil, errors.NewService("invalid-arguments", 400, "limit must be a positive integer", map[string]any{
				"field":        "limit",
				"reason":       "invalid-limit",
				"allowedModes": slices.Clone(recallAllowedModes),
			})
		}
		v := int(n)
		return &v, nil
	}

	switch {
	case hasQuery:
		if err := checkAllowedForMode(RecallModeSearch, []string{"query", "cursor", "limit"}); err != nil {
			return RecallArgs{}, err
		}
		qs, ok := raw["query"].(string)
		trimmedQ := strings.TrimSpace(qs)
		if !ok || trimmedQ == "" || util.SerializedInnerJSONBytes(trimmedQ) > MaxRecallQuerySerializedBytes {
			return RecallArgs{}, errors.NewService("invalid-arguments", 400, "query must be a non-empty string within 512 serialized UTF-8 bytes", map[string]any{
				"field":        "query",
				"reason":       "invalid-query",
				"allowedModes": slices.Clone(recallAllowedModes),
			})
		}
		var cursor string
		if rawCur, exists := raw["cursor"]; exists {
			cs, ok := rawCur.(string)
			if !ok || strings.TrimSpace(cs) == "" {
				return RecallArgs{}, errors.NewService("invalid-arguments", 400, "cursor must be a non-empty string", map[string]any{
					"field":        "cursor",
					"reason":       "invalid-cursor",
					"allowedModes": slices.Clone(recallAllowedModes),
				})
			}
			cursor = strings.TrimSpace(cs)
		}
		lim, err := parseOptionalLimit()
		if err != nil {
			return RecallArgs{}, err
		}
		return RecallArgs{
			Mode:   RecallModeSearch,
			Query:  trimmedQ,
			Cursor: cursor,
			Limit:  lim,
		}, nil

	case hasStart:
		if err := checkAllowedForMode(RecallModeRange, []string{"startUnitId", "endUnitId", "detail", "limit"}); err != nil {
			return RecallArgs{}, err
		}
		startID, ok := raw["startUnitId"].(string)
		if !ok || strings.TrimSpace(startID) == "" {
			return RecallArgs{}, errors.NewService("invalid-arguments", 400, "startUnitId must be a non-empty string", map[string]any{
				"field":        "startUnitId",
				"reason":       "invalid-unit-id",
				"allowedModes": slices.Clone(recallAllowedModes),
			})
		}
		startID = strings.TrimSpace(startID)
		endID := startID
		if rawEnd, exists := raw["endUnitId"]; exists {
			es, ok := rawEnd.(string)
			if !ok || strings.TrimSpace(es) == "" {
				return RecallArgs{}, errors.NewService("invalid-arguments", 400, "endUnitId must be a non-empty string", map[string]any{
					"field":        "endUnitId",
					"reason":       "invalid-unit-id",
					"allowedModes": slices.Clone(recallAllowedModes),
				})
			}
			endID = strings.TrimSpace(es)
		}
		detail := RecallDetailCompact
		if rawDet, exists := raw["detail"]; exists {
			ds, ok := rawDet.(string)
			if !ok || (ds != string(RecallDetailCompact) && ds != string(RecallDetailFull)) {
				return RecallArgs{}, errors.NewService("invalid-arguments", 400, "detail must be 'compact' or 'full'", map[string]any{
					"field":        "detail",
					"reason":       "invalid-detail",
					"allowedModes": slices.Clone(recallAllowedModes),
				})
			}
			detail = RecallDetail(ds)
		}
		lim, err := parseOptionalLimit()
		if err != nil {
			return RecallArgs{}, err
		}
		return RecallArgs{
			Mode:        RecallModeRange,
			StartUnitID: startID,
			EndUnitID:   endID,
			Detail:      detail,
			Limit:       lim,
		}, nil

	default: // hasMsgIdx
		if err := checkAllowedForMode(RecallModeSlice, []string{"messageIndex", "callId", "offset", "limit"}); err != nil {
			return RecallArgs{}, err
		}
		msgIdx, ok := util.ParseSafeNonNegInt(raw["messageIndex"])
		if !ok {
			return RecallArgs{}, errors.NewService("invalid-arguments", 400, "messageIndex must be a non-negative safe integer", map[string]any{
				"field":        "messageIndex",
				"reason":       "invalid-message-index",
				"allowedModes": slices.Clone(recallAllowedModes),
			})
		}
		var callID string
		if rawCID, exists := raw["callId"]; exists {
			cs, ok := rawCID.(string)
			if !ok || strings.TrimSpace(cs) == "" {
				return RecallArgs{}, errors.NewService("invalid-arguments", 400, "callId must be a non-empty string", map[string]any{
					"field":        "callId",
					"reason":       "invalid-call-id",
					"allowedModes": slices.Clone(recallAllowedModes),
				})
			}
			callID = strings.TrimSpace(cs)
		}
		var offset *int
		if rawOff, exists := raw["offset"]; exists {
			n, ok := util.ParseSafeNonNegInt(rawOff)
			if !ok || n > uint64(math.MaxInt) {
				return RecallArgs{}, errors.NewService("invalid-arguments", 400, "offset must be a non-negative integer", map[string]any{
					"field":        "offset",
					"reason":       "invalid-offset",
					"allowedModes": slices.Clone(recallAllowedModes),
				})
			}
			v := int(n)
			offset = &v
		}
		lim, err := parseOptionalLimit()
		if err != nil {
			return RecallArgs{}, err
		}
		return RecallArgs{
			Mode:         RecallModeSlice,
			MessageIndex: &msgIdx,
			CallID:       callID,
			Offset:       offset,
			Limit:        lim,
		}, nil
	}
}

// ==================== Pure int64 Fixed-Point Math & Zero-Regex Tokenizer ====================

// LnScaled1e4 computes a bit-exact cross-language pure-integer approximation of floor(ln(num/den) * 10000)
// using a 16-segment piecewise-linear log2 table (zero float64 / libm platform drift).
func LnScaled1e4(num, den int64) int64 {
	if num <= den || den <= 0 {
		return 0
	}
	q := uint64(num / den)
	k := bits.Len64(q) - 1
	// Exact 128-bit division floor((num << 16) / (den << k)).
	// Since 2^k <= num/den < 2^(k+1), (den<<k) <= num < 2^63 and (num>>48) < (den<<k) always hold.
	hi := uint64(num) >> 48
	lo := uint64(num) << 16
	divisor := uint64(den) << uint(k)
	mantU, _ := bits.Div64(hi, lo, divisor)
	mant := int64(mantU)
	if mant < 65536 {
		mant = 65536
	} else if mant > 131071 {
		mant = 131071
	}
	frac := mant - 65536
	idx := frac >> 12
	rem := frac & 4095
	log2Frac := log2Frac1e4[idx] + ((log2Frac1e4[idx+1]-log2Frac1e4[idx])*rem)/4096
	log2Val := int64(k)*10000 + log2Frac
	return max(int64(1), (log2Val*693147)/1_000_000)
}

// BM25FIDFScaled1e4 computes smoothed integer IDF ln(1 + (N - df + 0.5)/(df + 0.5)) * 10000
// = LnScaled1e4(2*N + 2, 2*df + 1).
func BM25FIDFScaled1e4(n, df int64) int64 {
	if n <= 0 || df <= 0 || df > n {
		return 0
	}
	return LnScaled1e4(2*n+2, 2*df+1)
}

// IsCJKScript reports whether r falls in the canonical CJK / Kana / Hangul Unicode scalar ranges.
func IsCJKScript(r rune) bool {
	return (r >= 0x3040 && r <= 0x30FF) ||
		(r >= 0x31F0 && r <= 0x31FF) ||
		(r >= 0x3400 && r <= 0x4DBF) ||
		(r >= 0x4E00 && r <= 0x9FFF) ||
		(r >= 0xAC00 && r <= 0xD7AF) ||
		(r >= 0xF900 && r <= 0xFAFF) ||
		(r >= 0x20000 && r <= 0x323AF)
}

func isASCIILower(r rune) bool { return r >= 'a' && r <= 'z' }
func isASCIIUpper(r rune) bool { return r >= 'A' && r <= 'Z' }
func isASCIIDigit(r rune) bool { return r >= '0' && r <= '9' }
func isASCIILetter(r rune) bool {
	return isASCIILower(r) || isASCIIUpper(r)
}
func isASCIIIdent(r rune) bool {
	return isASCIILetter(r) || isASCIIDigit(r) || r == '_'
}
func isWordRune(r rune) bool {
	if r < utf8.RuneSelf {
		return isASCIIIdent(r)
	}
	if IsCJKScript(r) {
		return false
	}
	return (r >= 0x00C0 && r <= 0x02AF && r != 0x00D7 && r != 0x00F7) ||
		(r >= 0x0370 && r <= 0x052F) ||
		(r >= 0x0590 && r <= 0x06FF) ||
		(r >= 0x0900 && r <= 0x0DFF) ||
		(r >= 0x0E00 && r <= 0x0FFF) ||
		(r >= 0x1E00 && r <= 0x1FFF)
}

func asciiLowerStr(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	for i := range len(s) {
		c := s[i]
		if c >= 'A' && c <= 'Z' {
			b.WriteByte(c + ('a' - 'A'))
		} else {
			b.WriteByte(c)
		}
	}
	return b.String()
}

func asciiLowerString(runes []rune) string {
	var b strings.Builder
	b.Grow(len(runes))
	for _, r := range runes {
		if isASCIIUpper(r) {
			b.WriteByte(byte(r + ('a' - 'A')))
		} else {
			b.WriteRune(r)
		}
	}
	return b.String()
}

// TokenizeRecallText performs zero-regex pure-rune tokenization matching all four Solaris SDKs:
//   - ASCII-only lowercase (A-Z -> a-z);
//   - Identifier splitting on `_` and ASCII camelCase / digit transitions while preserving full token;
//   - CJK script runs: length 1 -> [(c, 1000)]; length m >= 2 -> 2-grams at 1000 AND unigrams at 350.
func TokenizeRecallText(s string) []RecallToken {
	if s == "" {
		return nil
	}
	var out []RecallToken

	i := 0
	for i < len(s) {
		r, size := utf8.DecodeRuneInString(s[i:])
		if IsCJKScript(r) {
			var runes []rune
			var offsets []int
			for i < len(s) {
				cr, csize := utf8.DecodeRuneInString(s[i:])
				if !IsCJKScript(cr) {
					break
				}
				runes = append(runes, cr)
				offsets = append(offsets, i)
				i += csize
			}
			m := len(runes)
			if m == 1 {
				out = append(out, RecallToken{Term: string(runes[0]), Weight: 1000, ByteOffset: offsets[0]})
			} else {
				for j := range m - 1 {
					out = append(out, RecallToken{Term: string(runes[j : j+2]), Weight: 1000, ByteOffset: offsets[j]})
				}
				for j := range m {
					out = append(out, RecallToken{Term: string(runes[j]), Weight: 350, ByteOffset: offsets[j]})
				}
			}
			continue
		}

		if isWordRune(r) {
			var runes []rune
			var offsets []int
			hasNonUnderscore := false
			for i < len(s) {
				wr, wsize := utf8.DecodeRuneInString(s[i:])
				if !isWordRune(wr) {
					break
				}
				if wr != '_' {
					hasNonUnderscore = true
				}
				runes = append(runes, wr)
				offsets = append(offsets, i)
				i += wsize
			}
			if !hasNonUnderscore {
				continue
			}

			fullTerm := asciiLowerString(runes)
			out = append(out, RecallToken{Term: fullTerm, Weight: 1000, ByteOffset: offsets[0]})

			// Split on `_` and ASCII camelCase/digit boundaries.
			segStart := 0
			for segStart < len(runes) {
				for segStart < len(runes) && runes[segStart] == '_' {
					segStart++
				}
				if segStart >= len(runes) {
					break
				}
				segEnd := segStart
				for segEnd < len(runes) && runes[segEnd] != '_' {
					segEnd++
				}

				subStart := segStart
				for j := segStart + 1; j < segEnd; j++ {
					prev := runes[j-1]
					curr := runes[j]
					splitHere := false
					switch {
					case isASCIILower(prev) && isASCIIUpper(curr):
						splitHere = true
					case isASCIIUpper(prev) && isASCIIUpper(curr) && j+1 < segEnd && isASCIILower(runes[j+1]):
						splitHere = true
					case isASCIILetter(prev) && isASCIIDigit(curr):
						splitHere = true
					case isASCIIDigit(prev) && isASCIILetter(curr):
						splitHere = true
					}
					if splitHere {
						subTerm := asciiLowerString(runes[subStart:j])
						if subTerm != "" && subTerm != fullTerm {
							out = append(out, RecallToken{Term: subTerm, Weight: 1000, ByteOffset: offsets[subStart]})
						}
						subStart = j
					}
				}
				subTerm := asciiLowerString(runes[subStart:segEnd])
				if subTerm != "" && subTerm != fullTerm {
					out = append(out, RecallToken{Term: subTerm, Weight: 1000, ByteOffset: offsets[subStart]})
				}

				segStart = segEnd + 1
			}
			continue
		}

		i += size
	}
	return out
}

// ==================== Watermark Cursor Codec ====================

func watermarkMessageContent(msg map[string]any) string {
	if msg == nil {
		return ""
	}
	if s, ok := msg["content"].(string); ok {
		return s
	}
	parts := projection.ExtractParts(msg)
	if len(parts) == 0 {
		return ""
	}
	var segs []string
	for _, p := range parts {
		if projection.StringField(p, "type") == "text" {
			if t := projection.StringField(p, "text"); t != "" {
				segs = append(segs, t)
			}
		}
	}
	return strings.Join(segs, "\n")
}

// ComputeWatermarkTag computes the 11-char base64url lineage tag (`wmTag11`) binding a Search
// cursor to the exact watermark message on the active branch:
//
//	SHA-256("wm1\x00" + role + "\x00" + createdAt + "\x00" + turnId + "\x00" + content)[:8]
func ComputeWatermarkTag(msg map[string]any) string {
	role := projection.StringField(msg, "role")
	createdAt := projection.StringField(msg, "createdAt")
	turnID := projection.StringField(msg, "turnId")
	content := watermarkMessageContent(msg)
	var b strings.Builder
	b.Grow(4 + len(role) + 1 + len(createdAt) + 1 + len(turnID) + 1 + len(content))
	b.WriteString("wm1\x00")
	b.WriteString(role)
	b.WriteByte(0)
	b.WriteString(createdAt)
	b.WriteByte(0)
	b.WriteString(turnID)
	b.WriteByte(0)
	b.WriteString(content)
	sum := sha256.Sum256([]byte(b.String()))
	return base64.RawURLEncoding.EncodeToString(sum[:8])
}

func isValidBase64URL(s string, expectedLen int) bool {
	if len(s) != expectedLen {
		return false
	}
	for i := range len(s) {
		c := s[i]
		ok := (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '-' || c == '_'
		if !ok {
			return false
		}
	}
	return true
}

func parseCanonicalBase36(s string) (uint64, bool) {
	if len(s) == 0 || (len(s) > 1 && s[0] == '0') {
		return 0, false
	}
	for i := range len(s) {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'z')) {
			return 0, false
		}
	}
	const maxSafeInt uint64 = (1 << 53) - 1
	val, err := strconv.ParseUint(s, 36, 64)
	if err != nil || val > maxSafeInt {
		return 0, false
	}
	if strconv.FormatUint(val, 36) != s {
		return 0, false
	}
	return val, true
}

func recallCursorMAC(cid, wmTag11, query string, watermark uint64, rank int) string {
	var b strings.Builder
	b.Grow(4 + len(cid) + 1 + len(wmTag11) + 1 + len(query) + 32)
	b.WriteString("rc1\x00")
	b.WriteString(cid)
	b.WriteByte(0)
	b.WriteString(wmTag11)
	b.WriteByte(0)
	b.WriteString(query)
	b.WriteByte(0)
	b.WriteString(strconv.FormatUint(watermark, 10))
	b.WriteByte(0)
	b.WriteString(strconv.Itoa(rank))
	sum := sha256.Sum256([]byte(b.String()))
	return base64.RawURLEncoding.EncodeToString(sum[:16])
}

// EncodeRecallCursor encodes an authenticated 5-part 128-bit anti-compaction-drift search cursor:
// `rc1.<mac22>.<wmTag11>.<watermark_b36>.<rank_b36>`.
func EncodeRecallCursor(cid, wmTag11, query string, watermark uint64, rank int) string {
	mac22 := recallCursorMAC(cid, wmTag11, query, watermark, rank)
	return "rc1." + mac22 + "." + wmTag11 + "." + strconv.FormatUint(watermark, 36) + "." + strconv.FormatInt(int64(rank), 36)
}

// DecodeRecallCursor verifies and decodes a 5-part `rc1.<mac22>.<wmTag11>.<watermark_b36>.<rank_b36>` cursor.
func DecodeRecallCursor(cid, query, cursor string) (wmTag11 string, watermark uint64, rank int, err error) {
	invalidErr := func() error {
		return errors.NewService("invalid-arguments", 400, "invalid recall_context cursor", map[string]any{
			"field":  "cursor",
			"reason": "invalid-cursor",
		})
	}
	parts := strings.Split(cursor, ".")
	if len(parts) != 5 || parts[0] != "rc1" || !isValidBase64URL(parts[1], 22) || !isValidBase64URL(parts[2], 11) {
		return "", 0, 0, invalidErr()
	}
	wm, okWM := parseCanonicalBase36(parts[3])
	rkU64, okRK := parseCanonicalBase36(parts[4])
	if !okWM || !okRK || rkU64 > uint64(math.MaxInt) {
		return "", 0, 0, invalidErr()
	}
	expected := recallCursorMAC(cid, parts[2], query, wm, int(rkU64))
	if subtle.ConstantTimeCompare([]byte(parts[1]), []byte(expected)) != 1 {
		return "", 0, 0, invalidErr()
	}
	return parts[2], wm, int(rkU64), nil
}

// ==================== Unified Raw UTF-8 Coordinate Helpers ====================

func isEchoToolName(name string) bool {
	return name == tools.RecallContextToolName || name == tools.ReadArtifactToolName
}

func resolveCallMeta(j *storage.Journal, callRef string) *records.CallMeta {
	if j == nil || callRef == "" {
		return nil
	}
	_, meta, ok := j.ResolveCallMetaInBranch(callRef, nil)
	if !ok {
		return nil
	}
	return meta
}

// ExtractToolMessageLogicalText returns the unescaped logical UTF-8 text of a `role: "tool"`
// message in the unified raw UTF-8 coordinate space without touching disk:
// when the call carries a `p1.` continuation, extracts `envelope["preview"]` and reports
// `totalBytes = continuation.bytes`, `artifactRef = continuation.p1`, `hasExternalTail = true`.
func ExtractToolMessageLogicalText(msg map[string]any, callMeta *records.CallMeta) (text string, totalBytes int, artifactRef string, hasExternalTail bool) {
	raw := messageTextForDisplay(msg)
	if callMeta != nil && callMeta.P1 != "" {
		if decoded, err := util.DecodeStrictJSON([]byte(raw)); err == nil {
			if obj, ok := decoded.(map[string]any); ok && obj != nil {
				if trunc, _ := obj["truncated"].(bool); trunc {
					if prev, hasPrev := obj["preview"].(string); hasPrev {
						tot := int(callMeta.ContinuationBytes)
						if tot <= 0 {
							if tb, okTB := util.ParseSafeNonNegInt(obj["totalBytes"]); okTB && tb <= uint64(math.MaxInt) {
								tot = int(tb)
							}
						}
						if tot < len(prev) {
							tot = len(prev)
						}
						return prev, tot, callMeta.P1, tot > len(prev)
					}
				}
			}
		}
	}
	return raw, len(raw), "", false
}

// ==================== Leaf Unit Topology Resolution ====================

type recallLeafUnit struct {
	UnitID          string
	Kind            ContextUnitKind
	StartMsgIndex   uint64
	EndMsgIndex     uint64
	InActiveContext bool
	SummaryID       string
}

func buildAllLeafUnitsAndSpans(
	indexed []IndexedMessage,
	compView *records.CompactionViewRecord,
) (leaves []recallLeafUnit, spanByID map[string][2]uint64, msgByIdx map[uint64]map[string]any, maxMsgIdx int64) {
	msgByIdx = make(map[uint64]map[string]any, len(indexed))
	maxMsgIdx = -1
	for _, im := range indexed {
		if im.Message == nil {
			continue
		}
		idx := msgIndexOf(im)
		msgByIdx[idx] = im.Message
		if int64(idx) > maxMsgIdx {
			maxMsgIdx = int64(idx)
		}
	}

	spanByID = make(map[string][2]uint64)
	idxByMsg := make(map[uint64]IndexedMessage, len(indexed))
	for _, im := range indexed {
		idxByMsg[msgIndexOf(im)] = im
	}

	if compView == nil {
		rawUnits, _, _ := segmentRawUnits(indexed, 1, 1)
		leaves = make([]recallLeafUnit, 0, len(rawUnits))
		for _, u := range rawUnits {
			leaves = append(leaves, recallLeafUnit{
				UnitID:          u.UnitID,
				Kind:            u.Kind,
				StartMsgIndex:   u.StartMsgIndex,
				EndMsgIndex:     u.EndMsgIndex,
				InActiveContext: true,
			})
			spanByID[u.UnitID] = [2]uint64{u.StartMsgIndex, u.EndMsgIndex}
		}
		return leaves, spanByID, msgByIdx, maxMsgIdx
	}

	nextU := uint64(1)
	if compView.NextUnitOrdinal != nil && *compView.NextUnitOrdinal > nextU {
		nextU = *compView.NextUnitOrdinal
	}
	nextC := uint64(1)
	if compView.NextSummaryOrdinal != nil && *compView.NextSummaryOrdinal > nextC {
		nextC = *compView.NextSummaryOrdinal
	}

	for _, entry := range compView.Entries {
		switch entry.Kind {
		case "keep":
			if len(entry.UnitRanges) > 0 {
				for _, ur := range entry.UnitRanges {
					if ord, ok := ParseUnitOrdinal(ur.UnitID); ok && ord >= nextU {
						nextU = ord + 1
					}
					grp := collectIndexedRange(idxByMsg, ur.StartMsgIndex, ur.EndMsgIndex)
					leaves = append(leaves, recallLeafUnit{
						UnitID:          ur.UnitID,
						Kind:            classifyUnitMessages(grp),
						StartMsgIndex:   ur.StartMsgIndex,
						EndMsgIndex:     ur.EndMsgIndex,
						InActiveContext: true,
					})
					spanByID[ur.UnitID] = [2]uint64{ur.StartMsgIndex, ur.EndMsgIndex}
				}
			} else {
				uid := cmp.Or(entry.StartUnitID, fmt.Sprintf("u_%d", nextU))
				if ord, ok := ParseUnitOrdinal(uid); ok && ord >= nextU {
					nextU = ord + 1
				}
				grp := collectIndexedRange(idxByMsg, entry.StartMsgIndex, entry.EndMsgIndex)
				leaves = append(leaves, recallLeafUnit{
					UnitID:          uid,
					Kind:            classifyUnitMessages(grp),
					StartMsgIndex:   entry.StartMsgIndex,
					EndMsgIndex:     entry.EndMsgIndex,
					InActiveContext: true,
				})
				spanByID[uid] = [2]uint64{entry.StartMsgIndex, entry.EndMsgIndex}
			}

		case "compact":
			sid := entry.SummaryID
			if sid != "" {
				spanByID[sid] = [2]uint64{entry.StartMsgIndex, entry.EndMsgIndex}
				if ord, ok := ParseSummaryOrdinal(sid); ok && ord >= nextC {
					nextC = ord + 1
				}
			}
			for _, sr := range entry.SummaryRanges {
				if sr.UnitID != "" {
					spanByID[sr.UnitID] = [2]uint64{sr.StartMsgIndex, sr.EndMsgIndex}
					if ord, ok := ParseSummaryOrdinal(sr.UnitID); ok && ord >= nextC {
						nextC = ord + 1
					}
				}
			}
			if len(entry.UnitRanges) > 0 {
				for _, ur := range entry.UnitRanges {
					if ord, ok := ParseUnitOrdinal(ur.UnitID); ok && ord >= nextU {
						nextU = ord + 1
					}
					grp := collectIndexedRange(idxByMsg, ur.StartMsgIndex, ur.EndMsgIndex)
					leaves = append(leaves, recallLeafUnit{
						UnitID:          ur.UnitID,
						Kind:            classifyUnitMessages(grp),
						StartMsgIndex:   ur.StartMsgIndex,
						EndMsgIndex:     ur.EndMsgIndex,
						InActiveContext: false,
						SummaryID:       sid,
					})
					spanByID[ur.UnitID] = [2]uint64{ur.StartMsgIndex, ur.EndMsgIndex}
				}
			}
		}
	}

	var tail []IndexedMessage
	for _, im := range indexed {
		if msgIndexOf(im) > compView.CoveredThroughMsgIndex {
			tail = append(tail, im)
		}
	}
	if len(tail) > 0 {
		tailUnits, _, _ := segmentRawUnits(tail, nextU, nextC)
		for _, u := range tailUnits {
			leaves = append(leaves, recallLeafUnit{
				UnitID:          u.UnitID,
				Kind:            u.Kind,
				StartMsgIndex:   u.StartMsgIndex,
				EndMsgIndex:     u.EndMsgIndex,
				InActiveContext: true,
			})
			spanByID[u.UnitID] = [2]uint64{u.StartMsgIndex, u.EndMsgIndex}
		}
	}

	slices.SortFunc(leaves, func(a, b recallLeafUnit) int {
		if c := cmp.Compare(a.StartMsgIndex, b.StartMsgIndex); c != 0 {
			return c
		}
		if c := cmp.Compare(a.EndMsgIndex, b.EndMsgIndex); c != 0 {
			return c
		}
		return cmp.Compare(a.UnitID, b.UnitID)
	})
	return leaves, spanByID, msgByIdx, maxMsgIdx
}

// ==================== Unified Entry Point ====================

func canonicalRecallUnitKind(k ContextUnitKind) string {
	if k == UnitKindToolExchange {
		return "tool_step"
	}
	return string(k)
}

func budgetTooSmallErr(budgetBytes int) error {
	return errors.NewService("invalid-arguments", 400, "recall page budget too small for minimal response", map[string]any{
		"reason":      "budget-too-small",
		"budgetBytes": budgetBytes,
	})
}

// ExecuteRecall executes one of the 3 pure local deterministic `recall_context` modes (Search,
// Range, or MessageSlice) with zero model calls and hard guarantees
// `util.SerializedInnerJSONBytes(receiptJSON) <= env.BudgetBytes`.
func ExecuteRecall(env RecallExecutionEnv, args RecallArgs) (map[string]any, string, error) {
	if env.BudgetBytes <= 0 {
		env.BudgetBytes = definitions.DefaultRecallMaxPageBytes
	}

	if len(env.Indexed) == 0 && len(env.RawMessages) > 0 {
		env.Indexed = make([]IndexedMessage, 0, len(env.RawMessages))
		for _, m := range env.RawMessages {
			if m == nil {
				continue
			}
			idx, _ := util.ParseSafeNonNegInt(m["index"])
			env.Indexed = append(env.Indexed, IndexedMessage{Index: idx, Message: m})
		}
	}

	switch args.Mode {
	case RecallModeSearch:
		return executeRecallSearch(env, args)
	case RecallModeRange:
		return executeRecallRange(env, args)
	case RecallModeSlice:
		return executeRecallSlice(env, args)
	default:
		return nil, "", errors.NewService("invalid-arguments", 400, "unknown recall_context mode", map[string]any{
			"reason":       "missing-mode-key",
			"allowedModes": slices.Clone(recallAllowedModes),
		})
	}
}

// ==================== Mode 1: Search (BM25F + Watermark Cursor) ====================

type searchMsgSource struct {
	MessageIndex uint64
	Role         string
	Name         string
	CallID       string
	Text         string
}

type indexedSearchUnit struct {
	Leaf       recallLeafUnit
	NeighborP  string
	NeighborN  string
	FieldTF    [4]map[string]int64
	FieldLen   [4]int64
	MsgSources []searchMsgSource
}

func extractUnitSearchDoc(
	leaf recallLeafUnit,
	prevUID string,
	nextUID string,
	msgByIdx map[uint64]map[string]any,
	j *storage.Journal,
) (indexedSearchUnit, bool) {
	doc := indexedSearchUnit{
		Leaf:      leaf,
		NeighborP: prevUID,
		NeighborN: nextUID,
		FieldTF: [4]map[string]int64{
			make(map[string]int64),
			make(map[string]int64),
			make(map[string]int64),
			make(map[string]int64),
		},
	}

	addTokens := func(fieldIdx int, text string) {
		if text == "" {
			return
		}
		toks := TokenizeRecallText(text)
		for _, t := range toks {
			doc.FieldTF[fieldIdx][t.Term] += t.Weight
			doc.FieldLen[fieldIdx] += t.Weight
		}
	}
	ingestLiteralID := func(fieldIdx int, raw string) {
		trimmed := strings.TrimSpace(raw)
		if trimmed == "" {
			return
		}
		lower := asciiLowerStr(trimmed)
		doc.FieldTF[fieldIdx][lower] += 1000
		doc.FieldLen[fieldIdx] += 1000
	}

	hasAssistantInUnit := false
	echoCallRefs := make(map[string]struct{})
	echoCallIDs := make(map[string]struct{})
	for idx := leaf.StartMsgIndex; idx <= leaf.EndMsgIndex; idx++ {
		if m, ok := msgByIdx[idx]; ok && m != nil && projection.StringField(m, "role") == "assistant" {
			hasAssistantInUnit = true
			for _, tc := range projection.MapSlice(m["toolCalls"]) {
				if isEchoToolName(projection.StringField(tc, "name")) {
					if cref := projection.StringField(tc, "callRef"); cref != "" {
						echoCallRefs[cref] = struct{}{}
					}
					if cid := projection.StringField(tc, "id"); cid != "" {
						echoCallIDs[cid] = struct{}{}
					}
				}
			}
		}
	}

	hasNonEcho := false
	for idx := leaf.StartMsgIndex; idx <= leaf.EndMsgIndex; idx++ {
		m, ok := msgByIdx[idx]
		if !ok || m == nil {
			continue
		}
		role := projection.StringField(m, "role")
		switch role {
		case "system":
			continue
		case "user":
			text := messageTextForDisplay(m)
			addTokens(0, text)
			if text != "" {
				doc.MsgSources = append(doc.MsgSources, searchMsgSource{
					MessageIndex: idx,
					Role:         "user",
					Text:         text,
				})
				hasNonEcho = true
			}
		case "event":
			ev := projection.StringField(m, "event")
			text := messageTextForDisplay(m)
			addTokens(1, ev)
			addTokens(2, text)
			if text != "" || ev != "" {
				doc.MsgSources = append(doc.MsgSources, searchMsgSource{
					MessageIndex: idx,
					Role:         "event",
					Name:         ev,
					Text:         text,
				})
				hasNonEcho = true
			}
		case "tool":
			name := projection.StringField(m, "name")
			rawCallRef := projection.StringField(m, "callRef")
			callID := projection.StringField(m, "callId")
			callRef := cmp.Or(rawCallRef, callID)
			_, refEcho := echoCallRefs[callRef]
			_, idEcho := echoCallIDs[callID]
			if isEchoToolName(name) || refEcho || idEcho {
				continue
			}
			callMeta := resolveCallMeta(j, callRef)
			logicalText, _, _, _ := ExtractToolMessageLogicalText(m, callMeta)
			if !hasAssistantInUnit {
				addTokens(1, name)
				ingestLiteralID(1, callID)
				ingestLiteralID(1, rawCallRef)
			}
			addTokens(3, logicalText)
			if logicalText != "" || !hasAssistantInUnit {
				doc.MsgSources = append(doc.MsgSources, searchMsgSource{
					MessageIndex: idx,
					Role:         "tool",
					Name:         name,
					CallID:       callID,
					Text:         logicalText,
				})
				hasNonEcho = true
			}
		case "assistant":
			origTCs := projection.MapSlice(m["toolCalls"])
			var keptTCs []map[string]any
			for _, tc := range origTCs {
				if isEchoToolName(projection.StringField(tc, "name")) {
					continue
				}
				keptTCs = append(keptTCs, tc)
			}
			text := messageTextForDisplay(m)
			if text != "" {
				addTokens(2, text)
				doc.MsgSources = append(doc.MsgSources, searchMsgSource{
					MessageIndex: idx,
					Role:         "assistant",
					Text:         text,
				})
				hasNonEcho = true
			}
			for _, tc := range keptTCs {
				hasNonEcho = true
				tname := projection.StringField(tc, "name")
				tid := projection.StringField(tc, "id")
				tref := projection.StringField(tc, "callRef")
				targs := projection.StringField(tc, "arguments")
				addTokens(1, tname)
				ingestLiteralID(1, tid)
				ingestLiteralID(1, tref)
				addTokens(3, targs)
				if targs != "" || tname != "" || tid != "" {
					doc.MsgSources = append(doc.MsgSources, searchMsgSource{
						MessageIndex: idx,
						Role:         "assistant",
						Name:         tname,
						CallID:       tid,
						Text:         targs,
					})
				}
			}
		}
	}

	if !hasNonEcho {
		return indexedSearchUnit{}, false
	}
	// Index the unit ID itself as a single literal ID token ONLY for non-empty non-echo units.
	ingestLiteralID(1, leaf.UnitID)
	totalLen := doc.FieldLen[0] + doc.FieldLen[1] + doc.FieldLen[2] + doc.FieldLen[3]
	if totalLen == 0 {
		return indexedSearchUnit{}, false
	}
	return doc, true
}

func findBestMatchOffset(text string, qWeightByTerm map[string]int64) (offset int, matched bool) {
	if text == "" || len(qWeightByTerm) == 0 {
		return 0, false
	}
	toks := TokenizeRecallText(text)
	bestWeight := int64(0)
	bestOffset := -1
	for _, t := range toks {
		if qw, ok := qWeightByTerm[t.Term]; ok {
			if qw > bestWeight || (qw == bestWeight && (bestOffset < 0 || t.ByteOffset < bestOffset)) {
				bestWeight = qw
				bestOffset = t.ByteOffset
			}
		}
	}
	if bestOffset < 0 {
		return 0, false
	}
	return bestOffset, true
}

func buildSearchSnippet(text string, hitOffset int, maxBytes int) string {
	if text == "" || maxBytes <= 0 {
		return ""
	}
	if len(text) <= maxBytes {
		return collapseASCIIWhitespace(text)
	}
	start := max(0, hitOffset-maxBytes/3)
	// Align start forward to UTF-8 rune start.
	for start < len(text) && !utf8.RuneStart(text[start]) {
		start++
	}
	end := min(len(text), start+maxBytes)
	for end > start && end < len(text) && !utf8.RuneStart(text[end]) {
		end--
	}
	slice := collapseASCIIWhitespace(text[start:end])
	prefix := ""
	suffix := ""
	if start > 0 {
		prefix = "..."
	}
	if end < len(text) {
		suffix = "..."
	}
	avail := max(0, maxBytes-len(prefix)-len(suffix))
	return prefix + util.TruncateUTF8Bytes(slice, avail) + suffix
}

func executeRecallSearch(env RecallExecutionEnv, args RecallArgs) (map[string]any, string, error) {
	limit := DefaultRecallSearchLimit
	if args.Limit != nil {
		limit = min(*args.Limit, MaxRecallSearchLimit)
	}

	leaves, _, msgByIdx, _ := buildAllLeafUnitsAndSpans(env.Indexed, env.CompactionView)

	encodeChecked := func(res map[string]any) (map[string]any, string, error) {
		raw, err := util.MarshalNoEscape(res)
		if err != nil {
			return nil, "", err
		}
		if util.SerializedInnerJSONBytes(string(raw)) > env.BudgetBytes {
			return nil, "", budgetTooSmallErr(env.BudgetBytes)
		}
		return res, string(raw), nil
	}

	hasCursor := args.Cursor != ""
	var wmTag11 string
	var watermark uint64
	rank := 0
	if hasCursor {
		tag, wm, rk, err := DecodeRecallCursor(env.ConversationID, args.Query, args.Cursor)
		if err != nil {
			return nil, "", err
		}
		staleErr := errors.NewService("invalid-arguments", 400, "recall cursor is stale after branch rewind", map[string]any{
			"field":  "cursor",
			"reason": "stale-cursor",
		})
		if env.CompactionView == nil || !HasCompactEntry(env.CompactionView) {
			return nil, "", staleErr
		}
		// Watermark MUST be covered by a `compact` leaf unit (NOT `keep` and NOT `RawTail`)
		// AND the message at `watermark` MUST match the exact 64-bit lineage tag `wmTag11`.
		coveredByCompact := false
		for _, leaf := range leaves {
			if !leaf.InActiveContext && wm >= leaf.StartMsgIndex && wm <= leaf.EndMsgIndex {
				coveredByCompact = true
				break
			}
		}
		wmMsg, exists := msgByIdx[wm]
		if !coveredByCompact || !exists || wmMsg == nil ||
			subtle.ConstantTimeCompare([]byte(ComputeWatermarkTag(wmMsg)), []byte(tag)) != 1 {
			return nil, "", staleErr
		}
		wmTag11 = tag
		watermark = wm
		rank = rk
	}

	if env.CompactionView == nil || !HasCompactEntry(env.CompactionView) {
		return encodeChecked(map[string]any{
			"mode":         "search",
			"status":       "no_compacted_history",
			"query":        args.Query,
			"totalMatched": 0,
			"hits":         []map[string]any{},
			"hasMore":      false,
		})
	}

	// Build compacted leaf corpus with ±1 neighbor lookup across ALL branch leaf units.
	// Track maxCompactEnd across ALL compacted leaves prior to anti-echo filtering (parity with TS/Python/Rust).
	corpus := make([]indexedSearchUnit, 0, len(leaves))
	var maxCompactEnd uint64
	hasCompactLeaf := false
	for i, leaf := range leaves {
		if leaf.InActiveContext {
			continue
		}
		if hasCursor && leaf.EndMsgIndex > watermark {
			continue
		}
		if !hasCompactLeaf || leaf.EndMsgIndex > maxCompactEnd {
			maxCompactEnd = leaf.EndMsgIndex
			hasCompactLeaf = true
		}
		prevUID := ""
		if i > 0 {
			prevUID = leaves[i-1].UnitID
		}
		nextUID := ""
		if i+1 < len(leaves) {
			nextUID = leaves[i+1].UnitID
		}
		if doc, ok := extractUnitSearchDoc(leaf, prevUID, nextUID, msgByIdx, env.Journal); ok {
			corpus = append(corpus, doc)
		}
	}
	if !hasCursor {
		watermark = maxCompactEnd
		if wmMsg, ok := msgByIdx[watermark]; ok && wmMsg != nil {
			wmTag11 = ComputeWatermarkTag(wmMsg)
		}
	}

	if len(corpus) == 0 {
		if hasCursor && rank > 0 {
			return nil, "", errors.NewService("invalid-arguments", 400, "recall cursor rank exceeds matched count", map[string]any{
				"field":  "cursor",
				"reason": "invalid-cursor",
			})
		}
		return encodeChecked(map[string]any{
			"mode":         "search",
			"status":       "no_matches",
			"query":        args.Query,
			"totalMatched": 0,
			"hits":         []map[string]any{},
			"hasMore":      false,
		})
	}

	isWildcard := args.Query == "*"
	type scoredDoc struct {
		doc           indexedSearchUnit
		score         int64
		matchedFields []string
	}
	var matched []scoredDoc
	qWeightByTerm := make(map[string]int64)

	if isWildcard {
		matched = make([]scoredDoc, len(corpus))
		for i, doc := range corpus {
			nonEmpty := make([]string, 0, 4)
			for f := range 4 {
				if doc.FieldLen[f] > 0 {
					nonEmpty = append(nonEmpty, bm25fFieldNames[f])
				}
			}
			matched[i] = scoredDoc{doc: doc, score: 0, matchedFields: nonEmpty}
		}
		slices.SortFunc(matched, func(a, b scoredDoc) int {
			if c := cmp.Compare(b.score, a.score); c != 0 {
				return c
			}
			if c := cmp.Compare(b.doc.Leaf.EndMsgIndex, a.doc.Leaf.EndMsgIndex); c != 0 {
				return c
			}
			return cmp.Compare(a.doc.Leaf.UnitID, b.doc.Leaf.UnitID)
		})
	} else {
		for _, qt := range TokenizeRecallText(args.Query) {
			if prev, ok := qWeightByTerm[qt.Term]; !ok || qt.Weight > prev {
				qWeightByTerm[qt.Term] = qt.Weight
			}
		}
		if len(qWeightByTerm) == 0 {
			if hasCursor && rank > 0 {
				return nil, "", errors.NewService("invalid-arguments", 400, "recall cursor rank exceeds matched count", map[string]any{
					"field":  "cursor",
					"reason": "invalid-cursor",
				})
			}
			return encodeChecked(map[string]any{
				"mode":         "search",
				"status":       "no_matches",
				"query":        args.Query,
				"totalMatched": 0,
				"hits":         []map[string]any{},
				"hasMore":      false,
			})
		}

		nDocs := int64(len(corpus))
		var totalFieldLen [4]int64
		df := make(map[string]int64, len(qWeightByTerm))
		for _, doc := range corpus {
			for f := range 4 {
				totalFieldLen[f] += doc.FieldLen[f]
			}
			for term := range qWeightByTerm {
				if doc.FieldTF[0][term] > 0 || doc.FieldTF[1][term] > 0 ||
					doc.FieldTF[2][term] > 0 || doc.FieldTF[3][term] > 0 {
					df[term]++
				}
			}
		}
		var avgFieldLen [4]int64
		for f := range 4 {
			avgFieldLen[f] = max(int64(1), totalFieldLen[f]/nDocs)
		}

		sortedQTerms := make([]string, 0, len(qWeightByTerm))
		for term := range qWeightByTerm {
			sortedQTerms = append(sortedQTerms, term)
		}
		slices.Sort(sortedQTerms)

		for pos, doc := range corpus {
			var baseScore int64
			var fieldMatched [4]bool
			for _, term := range sortedQTerms {
				docFreq := df[term]
				if docFreq == 0 {
					continue
				}
				var pseudoTFM int64
				for f := range 4 {
					tfVal := doc.FieldTF[f][term]
					if tfVal <= 0 {
						continue
					}
					fieldMatched[f] = true
					normF := max(int64(1), (1000-bm25fBM)+(bm25fBM*doc.FieldLen[f])/avgFieldLen[f])
					// bm25fFieldWeights is scaled by 10 (3.0 -> 30); tfVal is scaled by 1000;
					// multiplying by 100 produces pseudoTF scaled by 1000 matching bm25fK1M = 1200.
					pseudoTFM += (bm25fFieldWeights[f] * tfVal * 100) / normF
				}
				if pseudoTFM <= 0 {
					continue
				}
				idf := BM25FIDFScaled1e4(nDocs, docFreq)
				sat := (pseudoTFM * (1000 + bm25fK1M)) / (pseudoTFM + bm25fK1M)
				qWeight := qWeightByTerm[term]
				termScore := max(int64(1), (idf*sat*qWeight)/1_000_000)
				baseScore += termScore
			}
			if baseScore <= 0 {
				continue
			}
			recency := int64(1000) + (150*int64(pos))/max(int64(1), nDocs-1)
			finalScore := max(int64(1), (baseScore*recency)/1000)
			mfields := make([]string, 0, 4)
			for f := range 4 {
				if fieldMatched[f] {
					mfields = append(mfields, bm25fFieldNames[f])
				}
			}
			matched = append(matched, scoredDoc{
				doc:           doc,
				score:         finalScore,
				matchedFields: mfields,
			})
		}

		// Deterministic cross-language tie-break: (score DESC, endMsgIndex DESC, unitId ASC).
		slices.SortFunc(matched, func(a, b scoredDoc) int {
			if c := cmp.Compare(b.score, a.score); c != 0 {
				return c
			}
			if c := cmp.Compare(b.doc.Leaf.EndMsgIndex, a.doc.Leaf.EndMsgIndex); c != 0 {
				return c
			}
			return cmp.Compare(a.doc.Leaf.UnitID, b.doc.Leaf.UnitID)
		})
	}

	totalMatched := len(matched)
	if hasCursor && rank > totalMatched {
		return nil, "", errors.NewService("invalid-arguments", 400, "recall cursor rank exceeds matched count", map[string]any{
			"field":  "cursor",
			"reason": "invalid-cursor",
		})
	}
	if totalMatched == 0 || rank == totalMatched {
		status := "no_matches"
		if totalMatched > 0 {
			status = "ok"
		}
		return encodeChecked(map[string]any{
			"mode":         "search",
			"status":       status,
			"query":        args.Query,
			"totalMatched": totalMatched,
			"hits":         []map[string]any{},
			"hasMore":      false,
		})
	}

	buildHit := func(item scoredDoc, snippetCap int, maxMatchedMsgs int) map[string]any {
		matchedMsgs := make([]map[string]any, 0, min(len(item.doc.MsgSources), maxMatchedMsgs))
		bestSnippetText := ""
		bestSnippetOff := 0
		if isWildcard {
			if len(item.doc.MsgSources) > 0 && maxMatchedMsgs > 0 {
				src := item.doc.MsgSources[0]
				mm := map[string]any{
					"messageIndex": src.MessageIndex,
					"role":         src.Role,
					"hitOffset":    0,
				}
				if src.Name != "" {
					mm["name"] = src.Name
				}
				if src.CallID != "" {
					mm["callId"] = src.CallID
				}
				matchedMsgs = append(matchedMsgs, mm)
				bestSnippetText = src.Text
			}
		} else {
			for _, src := range item.doc.MsgSources {
				off, hit := findBestMatchOffset(src.Text, qWeightByTerm)
				if !hit && src.Name != "" {
					if _, nameHit := findBestMatchOffset(src.Name, qWeightByTerm); nameHit {
						hit = true
						off = 0
					}
				}
				if !hit && src.CallID != "" {
					if _, ok := qWeightByTerm[asciiLowerStr(strings.TrimSpace(src.CallID))]; ok {
						hit = true
						off = 0
					}
				}
				if !hit {
					continue
				}
				if bestSnippetText == "" {
					bestSnippetText = src.Text
					bestSnippetOff = off
				}
				if len(matchedMsgs) < maxMatchedMsgs {
					mm := map[string]any{
						"messageIndex": src.MessageIndex,
						"role":         src.Role,
						"hitOffset":    off,
					}
					if src.Name != "" {
						mm["name"] = src.Name
					}
					if src.CallID != "" {
						mm["callId"] = src.CallID
					}
					matchedMsgs = append(matchedMsgs, mm)
				}
			}
			if len(matchedMsgs) == 0 && len(item.doc.MsgSources) > 0 && maxMatchedMsgs > 0 {
				// Matched on unitId or metadata not directly in MsgSources text.
				src := item.doc.MsgSources[0]
				mm := map[string]any{
					"messageIndex": src.MessageIndex,
					"role":         src.Role,
					"hitOffset":    0,
				}
				if src.Name != "" {
					mm["name"] = src.Name
				}
				if src.CallID != "" {
					mm["callId"] = src.CallID
				}
				matchedMsgs = append(matchedMsgs, mm)
				bestSnippetText = src.Text
			}
		}

		neighbors := map[string]any{}
		if item.doc.NeighborP != "" {
			neighbors["prev"] = item.doc.NeighborP
		}
		if item.doc.NeighborN != "" {
			neighbors["next"] = item.doc.NeighborN
		}

		hitMap := map[string]any{
			"unitId":          item.doc.Leaf.UnitID,
			"summaryId":       item.doc.Leaf.SummaryID,
			"kind":            canonicalRecallUnitKind(item.doc.Leaf.Kind),
			"startMsgIndex":   item.doc.Leaf.StartMsgIndex,
			"endMsgIndex":     item.doc.Leaf.EndMsgIndex,
			"score":           item.score,
			"matchedFields":   item.matchedFields,
			"snippet":         buildSearchSnippet(bestSnippetText, bestSnippetOff, snippetCap),
			"matchedMessages": matchedMsgs,
			"neighbors":       neighbors,
		}
		return hitMap
	}

	encodeSearchPage := func(hits []map[string]any, nextRank int) (map[string]any, string, error) {
		hasMore := nextRank < totalMatched
		envMap := map[string]any{
			"mode":         "search",
			"status":       "ok",
			"query":        args.Query,
			"totalMatched": totalMatched,
			"hits":         hits,
			"hasMore":      hasMore,
		}
		if hasMore {
			envMap["nextCursor"] = EncodeRecallCursor(env.ConversationID, wmTag11, args.Query, watermark, nextRank)
		}
		raw, err := util.MarshalNoEscape(envMap)
		return envMap, string(raw), err
	}

	pageEnd := min(totalMatched, rank+limit)
	packedHits := make([]map[string]any, 0, pageEnd-rank)
	var finalMap map[string]any
	var finalRaw string

	for idx := rank; idx < pageEnd; idx++ {
		candHit := buildHit(matched[idx], searchSnippetMaxBytes, 8)
		candList := append(packedHits, candHit)
		candMap, candRaw, err := encodeSearchPage(candList, idx+1)
		if err != nil {
			return nil, "", err
		}
		if util.SerializedInnerJSONBytes(candRaw) <= env.BudgetBytes {
			packedHits = candList
			finalMap = candMap
			finalRaw = candRaw
			continue
		}
		if len(packedHits) > 0 {
			// Stop cleanly before overflowing hit; packedHits already verified with hasMore=true.
			break
		}
		// First hit exceeds budget: progressively shrink snippet & matchedMessages so >= 1 hit fits.
		fitted := false
		for _, cfg := range [][2]int{{120, 4}, {64, 2}, {0, 1}, {0, 0}} {
			shrunk := buildHit(matched[idx], cfg[0], cfg[1])
			sMap, sRaw, sErr := encodeSearchPage([]map[string]any{shrunk}, idx+1)
			if sErr == nil && util.SerializedInnerJSONBytes(sRaw) <= env.BudgetBytes {
				packedHits = []map[string]any{shrunk}
				finalMap = sMap
				finalRaw = sRaw
				fitted = true
				break
			}
		}
		if !fitted {
			return nil, "", budgetTooSmallErr(env.BudgetBytes)
		}
		break
	}

	if len(packedHits) == 0 {
		return nil, "", budgetTooSmallErr(env.BudgetBytes)
	}
	if finalMap == nil || len(packedHits) < pageEnd-rank {
		var err error
		finalMap, finalRaw, err = encodeSearchPage(packedHits, rank+len(packedHits))
		if err != nil {
			return nil, "", err
		}
	}
	if util.SerializedInnerJSONBytes(finalRaw) > env.BudgetBytes {
		return nil, "", budgetTooSmallErr(env.BudgetBytes)
	}
	return finalMap, finalRaw, nil
}

// ==================== Mode 2: Range (Compacted Units + Active Stubs + 4-Rung Ladder) ====================

func truncateUTF8SuffixBytes(s string, maxBytes int) string {
	if maxBytes <= 0 || len(s) == 0 {
		return ""
	}
	if len(s) <= maxBytes {
		return s
	}
	start := len(s) - maxBytes
	for start < len(s) && !utf8.RuneStart(s[start]) {
		start++
	}
	return s[start:]
}

func foldHeadTailUTF8(
	text string,
	maxInlineBytes int,
	headBytes int,
	tailBytes int,
	trueTotalBytes int,
	hasExternalTail bool,
) (rendered string, truncated bool, resumeOffset int) {
	if maxInlineBytes == 0 {
		if trueTotalBytes == 0 && len(text) == 0 {
			return "", false, 0
		}
		return "", true, 0
	}
	if hasExternalTail {
		if len(text) <= maxInlineBytes {
			return text, true, len(text)
		}
		head := util.TruncateUTF8Bytes(text, headBytes)
		remaining := max(0, trueTotalBytes-len(head))
		return fmt.Sprintf("%s\n... [%d bytes remaining; resume at offset %d] ...", head, remaining, len(head)), true, len(head)
	}
	if len(text) <= maxInlineBytes {
		return text, false, 0
	}
	head := util.TruncateUTF8Bytes(text, headBytes)
	tail := truncateUTF8SuffixBytes(text, tailBytes)
	if len(head)+len(tail) >= len(text) {
		return text, false, 0
	}
	omitted := len(text) - len(head) - len(tail)
	return fmt.Sprintf("%s\n... [%d bytes omitted; resume at offset %d] ...\n%s", head, omitted, len(head), tail), true, len(head)
}

type rangeFoldProfile struct {
	full       bool
	toolMax    int
	toolHead   int
	toolTail   int
	argsMax    int
	argsHead   int
	argsTail   int
	textMax    int
	textHead   int
	textTail   int
	zeroBody   bool
}

func foldProfileFor(detail RecallDetail, rung int) rangeFoldProfile {
	switch rung {
	case 1:
		return rangeFoldProfile{
			toolMax: rung1FoldBytes, toolHead: rung1HeadBytes, toolTail: rung1TailBytes,
			argsMax: rung1FoldBytes, argsHead: rung1HeadBytes, argsTail: rung1TailBytes,
			textMax: rung1FoldBytes, textHead: rung1HeadBytes, textTail: rung1TailBytes,
		}
	case 2:
		return rangeFoldProfile{
			toolMax: rung2FoldBytes, toolHead: rung2HeadBytes, toolTail: rung2TailBytes,
			argsMax: rung2FoldBytes, argsHead: rung2HeadBytes, argsTail: rung2TailBytes,
			textMax: rung2FoldBytes, textHead: rung2HeadBytes, textTail: rung2TailBytes,
		}
	case 3:
		return rangeFoldProfile{zeroBody: true}
	default:
		if detail == RecallDetailFull {
			return rangeFoldProfile{full: true}
		}
		return rangeFoldProfile{
			toolMax: compactToolOutputFoldBytes, toolHead: compactToolOutputHeadBytes, toolTail: compactToolOutputTailBytes,
			argsMax: compactToolArgsFoldBytes, argsHead: compactToolArgsHeadBytes, argsTail: compactToolArgsTailBytes,
			textMax: compactTextFoldBytes, textHead: compactTextHeadBytes, textTail: compactTextTailBytes,
		}
	}
}

func renderRangeMessage(
	idx uint64,
	m map[string]any,
	j *storage.Journal,
	fp rangeFoldProfile,
	maxToolCalls int, // < 0 means unlimited
) (map[string]any, int) {
	role := projection.StringField(m, "role")
	item := map[string]any{
		"index": idx,
		"role":  role,
	}
	omittedTCs := 0

	switch role {
	case "tool":
		callRef := cmp.Or(projection.StringField(m, "callRef"), projection.StringField(m, "callId"))
		callID := projection.StringField(m, "callId")
		name := projection.StringField(m, "name")
		isErr, _ := projection.BoolField(m, "isError")
		callMeta := resolveCallMeta(j, callRef)
		logicalText, totalBytes, artifactRef, hasExt := ExtractToolMessageLogicalText(m, callMeta)

		if name != "" {
			item["name"] = name
		}
		if callID != "" {
			item["callId"] = callID
		}
		if callRef != "" {
			item["callRef"] = callRef
		}
		item["isError"] = isErr
		if artifactRef != "" {
			item["artifactRef"] = artifactRef
		}

		var rendered string
		var trunc bool
		var resumeOff int
		switch {
		case fp.zeroBody:
			rendered, trunc, resumeOff = foldHeadTailUTF8(logicalText, 0, 0, 0, totalBytes, hasExt)
		case fp.full:
			rendered = logicalText
			if hasExt {
				trunc = true
				resumeOff = len(logicalText)
			}
		default:
			rendered, trunc, resumeOff = foldHeadTailUTF8(logicalText, fp.toolMax, fp.toolHead, fp.toolTail, totalBytes, hasExt)
		}
		item["content"] = rendered
		if trunc {
			item["truncated"] = true
			item["totalBytes"] = totalBytes
			item["resumeOffset"] = resumeOff
		}

	case "assistant":
		text := messageTextForDisplay(m)
		var rendered string
		var trunc bool
		var resumeOff int
		switch {
		case fp.zeroBody:
			rendered, trunc, resumeOff = foldHeadTailUTF8(text, 0, 0, 0, len(text), false)
		case fp.full:
			rendered = text
		default:
			rendered, trunc, resumeOff = foldHeadTailUTF8(text, fp.textMax, fp.textHead, fp.textTail, len(text), false)
		}
		item["content"] = rendered
		if trunc {
			item["truncated"] = true
			item["totalBytes"] = len(text)
			item["resumeOffset"] = resumeOff
		}

		if tcs := projection.MapSlice(m["toolCalls"]); len(tcs) > 0 {
			limitTCs := len(tcs)
			if maxToolCalls >= 0 && maxToolCalls < limitTCs {
				omittedTCs = limitTCs - maxToolCalls
				limitTCs = maxToolCalls
			}
			mapped := make([]map[string]any, 0, limitTCs)
			for _, tc := range tcs[:limitTCs] {
				tcID := projection.StringField(tc, "id")
				tcRef := projection.StringField(tc, "callRef")
				tcName := projection.StringField(tc, "name")
				tcArgs := projection.StringField(tc, "arguments")
				callMeta := resolveCallMeta(j, cmp.Or(tcRef, tcID))

				trueArgsBytes := len(tcArgs)
				argsArtifactRef := ""
				argsOversized := false
				if callMeta != nil {
					if callMeta.HasArgumentsBytes {
						trueArgsBytes = int(callMeta.ArgumentsBytes)
					}
					argsArtifactRef = callMeta.ArgsArtifactRef
					argsOversized = callMeta.ArgumentsOversized
				}

				tcEntry := map[string]any{
					"id":   tcID,
					"name": tcName,
				}
				if tcRef != "" {
					tcEntry["callRef"] = tcRef
				}
				tcEntry["argumentsBytes"] = trueArgsBytes
				if argsArtifactRef != "" {
					tcEntry["argumentsArtifactRef"] = argsArtifactRef
				}
				if argsOversized {
					tcEntry["argumentsOversized"] = true
					tcEntry["arguments"] = ""
					tcEntry["truncated"] = true
				} else {
					hasExtArgs := argsArtifactRef != "" && trueArgsBytes > len(tcArgs)
					var argRendered string
					var argTrunc bool
					var argResume int
					switch {
					case fp.zeroBody:
						argRendered, argTrunc, argResume = foldHeadTailUTF8(tcArgs, 0, 0, 0, trueArgsBytes, hasExtArgs)
					case fp.full:
						argRendered = tcArgs
						if hasExtArgs {
							argTrunc = true
							argResume = 0
						}
					default:
						argRendered, argTrunc, argResume = foldHeadTailUTF8(tcArgs, fp.argsMax, fp.argsHead, fp.argsTail, trueArgsBytes, hasExtArgs)
						if hasExtArgs {
							argResume = 0
						}
					}
					tcEntry["arguments"] = argRendered
					if argTrunc {
						tcEntry["truncated"] = true
						tcEntry["resumeOffset"] = argResume
					}
				}
				mapped = append(mapped, tcEntry)
			}
			item["toolCalls"] = mapped
			if omittedTCs > 0 {
				item["omittedToolCallsCount"] = omittedTCs
			}
		}

	default: // "user", "event", etc.
		if role == "event" {
			if ev := projection.StringField(m, "event"); ev != "" {
				item["event"] = ev
			}
		}
		if name := projection.StringField(m, "name"); name != "" {
			item["name"] = name
		}
		text := messageTextForDisplay(m)
		var rendered string
		var trunc bool
		var resumeOff int
		switch {
		case fp.zeroBody:
			rendered, trunc, resumeOff = foldHeadTailUTF8(text, 0, 0, 0, len(text), false)
		case fp.full:
			rendered = text
		default:
			rendered, trunc, resumeOff = foldHeadTailUTF8(text, fp.textMax, fp.textHead, fp.textTail, len(text), false)
		}
		item["content"] = rendered
		if trunc {
			item["truncated"] = true
			item["totalBytes"] = len(text)
			item["resumeOffset"] = resumeOff
		}
	}

	return item, omittedTCs
}

func renderRangeUnit(
	leaf recallLeafUnit,
	msgByIdx map[uint64]map[string]any,
	j *storage.Journal,
	fp rangeFoldProfile,
) map[string]any {
	if leaf.InActiveContext {
		return map[string]any{
			"unitId":        leaf.UnitID,
			"kind":          canonicalRecallUnitKind(leaf.Kind),
			"status":        "in_active_context",
			"startMsgIndex": leaf.StartMsgIndex,
			"endMsgIndex":   leaf.EndMsgIndex,
		}
	}
	msgs := make([]map[string]any, 0, leaf.EndMsgIndex-leaf.StartMsgIndex+1)
	for idx := leaf.StartMsgIndex; idx <= leaf.EndMsgIndex; idx++ {
		if m, ok := msgByIdx[idx]; ok && m != nil {
			rendered, _ := renderRangeMessage(idx, m, j, fp, -1)
			msgs = append(msgs, rendered)
		}
	}
	out := map[string]any{
		"unitId":        leaf.UnitID,
		"kind":          canonicalRecallUnitKind(leaf.Kind),
		"status":        "compacted",
		"startMsgIndex": leaf.StartMsgIndex,
		"endMsgIndex":   leaf.EndMsgIndex,
		"messages":      msgs,
	}
	if leaf.SummaryID != "" {
		out["summaryId"] = leaf.SummaryID
	}
	return out
}

func executeRecallRange(env RecallExecutionEnv, args RecallArgs) (map[string]any, string, error) {
	leaves, spanByID, msgByIdx, _ := buildAllLeafUnitsAndSpans(env.Indexed, env.CompactionView)

	startSpan, okS := spanByID[args.StartUnitID]
	endSpan, okE := spanByID[args.EndUnitID]
	if !okS || !okE {
		return nil, "", errors.NewService("recall-not-found", 404, "requested unit ID not found", map[string]any{
			"startUnitId": args.StartUnitID,
			"endUnitId":   args.EndUnitID,
		})
	}
	if endSpan[1] < startSpan[0] {
		return nil, "", errors.NewService("invalid-arguments", 400, "endUnitId precedes startUnitId", map[string]any{
			"reason":      "inverted-unit-range",
			"startUnitId": args.StartUnitID,
			"endUnitId":   args.EndUnitID,
		})
	}

	selected := make([]recallLeafUnit, 0)
	for _, leaf := range leaves {
		if leaf.StartMsgIndex >= startSpan[0] && leaf.EndMsgIndex <= endSpan[1] {
			selected = append(selected, leaf)
		}
	}
	if len(selected) == 0 {
		return nil, "", errors.NewService("recall-not-found", 404, "no units found in range", map[string]any{
			"startUnitId": args.StartUnitID,
			"endUnitId":   args.EndUnitID,
		})
	}

	limit := DefaultRecallRangeLimit
	if args.Limit != nil {
		limit = min(*args.Limit, MaxRecallRangeLimit)
	}
	detail := args.Detail
	if detail == "" {
		detail = RecallDetailCompact
	}

	encodeRangePage := func(units []map[string]any, consumedCount int) (map[string]any, string, error) {
		remaining := len(selected) - consumedCount
		hasMore := remaining > 0
		envMap := map[string]any{
			"mode":           "range",
			"detail":         string(detail),
			"units":          units,
			"hasMore":        hasMore,
			"remainingUnits": remaining,
		}
		if hasMore {
			envMap["nextStartUnitId"] = selected[consumedCount].UnitID
		}
		raw, err := util.MarshalNoEscape(envMap)
		return envMap, string(raw), err
	}

	baseProfile := foldProfileFor(detail, 0)
	maxUnits := min(len(selected), limit)
	packedUnits := make([]map[string]any, 0, maxUnits)
	var finalMap map[string]any
	var finalRaw string

	for i := range maxUnits {
		rendered := renderRangeUnit(selected[i], msgByIdx, env.Journal, baseProfile)
		candUnits := append(packedUnits, rendered)
		candMap, candRaw, err := encodeRangePage(candUnits, i+1)
		if err != nil {
			return nil, "", err
		}
		if util.SerializedInnerJSONBytes(candRaw) <= env.BudgetBytes {
			packedUnits = candUnits
			finalMap = candMap
			finalRaw = candRaw
			continue
		}
		if len(packedUnits) > 0 {
			// Clean closed-unit boundary stop before unit i.
			break
		}

		// Unit 0 alone exceeds budget: apply 4-Rung escalation ladder (512B -> 128B -> 0B -> Rung 4 partial window).
		fitted := false
		for rung := 1; rung <= 3; rung++ {
			rUnit := renderRangeUnit(selected[0], msgByIdx, env.Journal, foldProfileFor(detail, rung))
			rMap, rRaw, rErr := encodeRangePage([]map[string]any{rUnit}, 1)
			if rErr == nil && util.SerializedInnerJSONBytes(rRaw) <= env.BudgetBytes {
				packedUnits = []map[string]any{rUnit}
				finalMap = rMap
				finalRaw = rRaw
				fitted = true
				break
			}
		}
		if !fitted {
			// Rung 4: ultra-wide single-step safety valve (partial message / toolCalls window with unitPartial + omittedMessageRange).
			u0 := selected[0]
			r4Unit, r4Map, r4Raw, r4Err := buildRung4PartialUnit(u0, msgByIdx, env.Journal, env.BudgetBytes, encodeRangePage)
			if r4Err != nil {
				return nil, "", r4Err
			}
			packedUnits = []map[string]any{r4Unit}
			finalMap = r4Map
			finalRaw = r4Raw
		}
		break
	}

	if finalMap == nil || len(packedUnits) < maxUnits {
		var err error
		finalMap, finalRaw, err = encodeRangePage(packedUnits, len(packedUnits))
		if err != nil {
			return nil, "", err
		}
	}
	if util.SerializedInnerJSONBytes(finalRaw) > env.BudgetBytes {
		return nil, "", budgetTooSmallErr(env.BudgetBytes)
	}
	return finalMap, finalRaw, nil
}

func buildRung4PartialUnit(
	leaf recallLeafUnit,
	msgByIdx map[uint64]map[string]any,
	j *storage.Journal,
	budgetBytes int,
	encodePage func(units []map[string]any, consumedCount int) (map[string]any, string, error),
) (map[string]any, map[string]any, string, error) {
	type indexedRaw struct {
		idx uint64
		msg map[string]any
	}
	var allMsgs []indexedRaw
	for idx := leaf.StartMsgIndex; idx <= leaf.EndMsgIndex; idx++ {
		if m, ok := msgByIdx[idx]; ok && m != nil {
			allMsgs = append(allMsgs, indexedRaw{idx: idx, msg: m})
		}
	}

	r3Profile := foldProfileFor(RecallDetailCompact, 3)

	omittedRangeObj := func(startIdx, endIdx uint64) map[string]any {
		return map[string]any{
			"startMsgIndex": startIdx,
			"endMsgIndex":   endIdx,
		}
	}

	makeUnit := func(msgs []map[string]any, omittedRange map[string]any) map[string]any {
		u := map[string]any{
			"unitId":        leaf.UnitID,
			"kind":          canonicalRecallUnitKind(leaf.Kind),
			"status":        "compacted",
			"startMsgIndex": leaf.StartMsgIndex,
			"endMsgIndex":   leaf.EndMsgIndex,
			"unitPartial":   true,
			"messages":      msgs,
		}
		if leaf.SummaryID != "" {
			u["summaryId"] = leaf.SummaryID
		}
		if omittedRange != nil {
			u["omittedMessageRange"] = omittedRange
		}
		return u
	}

	finishChecked := func(u map[string]any) (map[string]any, map[string]any, string, error) {
		m, r, err := encodePage([]map[string]any{u}, 1)
		if err != nil {
			return nil, nil, "", err
		}
		if util.SerializedInnerJSONBytes(r) > budgetBytes {
			return nil, nil, "", budgetTooSmallErr(budgetBytes)
		}
		return u, m, r, nil
	}

	if len(allMsgs) == 0 {
		return finishChecked(makeUnit([]map[string]any{}, nil))
	}

	// Step A: Fit message 0 (trimming its toolCalls via binary search if message 0 itself overflows budget).
	first := allMsgs[0]
	origTCs := projection.MapSlice(first.msg["toolCalls"])
	var tailOmit map[string]any
	if len(allMsgs) > 1 {
		tailOmit = omittedRangeObj(allMsgs[1].idx, allMsgs[len(allMsgs)-1].idx)
	}

	firstRendered, _ := renderRangeMessage(first.idx, first.msg, j, r3Profile, -1)
	testUnit := makeUnit([]map[string]any{firstRendered}, tailOmit)
	testMap, testRaw, err := encodePage([]map[string]any{testUnit}, 1)
	if err != nil {
		return nil, nil, "", err
	}

	if util.SerializedInnerJSONBytes(testRaw) > budgetBytes && len(origTCs) > 0 {
		lo, hi := 0, len(origTCs)
		var bestUnit map[string]any
		var bestMap map[string]any
		var bestRaw string
		for lo <= hi {
			mid := lo + (hi-lo)/2
			rMsg, om := renderRangeMessage(first.idx, first.msg, j, r3Profile, mid)
			omRange := tailOmit
			if omRange == nil && om > 0 {
				omRange = omittedRangeObj(first.idx, leaf.EndMsgIndex)
			}
			candU := makeUnit([]map[string]any{rMsg}, omRange)
			candM, candR, cErr := encodePage([]map[string]any{candU}, 1)
			if cErr == nil && util.SerializedInnerJSONBytes(candR) <= budgetBytes {
				bestUnit = candU
				bestMap = candM
				bestRaw = candR
				lo = mid + 1
			} else {
				hi = mid - 1
			}
		}
		if bestUnit != nil {
			return bestUnit, bestMap, bestRaw, nil
		}
		// Extreme fallback: 0 messages with omittedMessageRange covering full unit.
		return finishChecked(makeUnit([]map[string]any{}, omittedRangeObj(allMsgs[0].idx, allMsgs[len(allMsgs)-1].idx)))
	}

	if util.SerializedInnerJSONBytes(testRaw) > budgetBytes {
		return finishChecked(makeUnit([]map[string]any{}, omittedRangeObj(allMsgs[0].idx, allMsgs[len(allMsgs)-1].idx)))
	}

	// Step B: Greedily append subsequent Rung-3 skeleton messages while staying <= budgetBytes.
	keptMsgs := []map[string]any{firstRendered}
	bestUnit := testUnit
	bestMap := testMap
	bestRaw := testRaw

	for k := 1; k < len(allMsgs); k++ {
		nextMsg, _ := renderRangeMessage(allMsgs[k].idx, allMsgs[k].msg, j, r3Profile, -1)
		candMsgs := append(keptMsgs, nextMsg)
		var remRange map[string]any
		if k+1 < len(allMsgs) {
			remRange = omittedRangeObj(allMsgs[k+1].idx, allMsgs[len(allMsgs)-1].idx)
		}
		candU := makeUnit(candMsgs, remRange)
		candM, candR, cErr := encodePage([]map[string]any{candU}, 1)
		if cErr == nil && util.SerializedInnerJSONBytes(candR) <= budgetBytes {
			keptMsgs = candMsgs
			bestUnit = candU
			bestMap = candM
			bestRaw = candR
		} else {
			break
		}
	}
	return bestUnit, bestMap, bestRaw, nil
}

// ==================== Mode 3: MessageSlice (Lossless UTF-8 Byte Slicing) ====================

func alignBytesStartForward(data []byte, offset int) int {
	pos := min(offset, len(data))
	for pos < len(data) && (data[pos]&0xc0) == 0x80 {
		pos++
	}
	return pos
}

func alignBytesEndBackward(data []byte, end int) int {
	pos := min(end, len(data))
	for pos > 0 && pos < len(data) && (data[pos]&0xc0) == 0x80 {
		pos--
	}
	return pos
}

func nextBytesCharBoundary(data []byte, start int) int {
	if start >= len(data) {
		return len(data)
	}
	pos := start + 1
	for pos < len(data) && (data[pos]&0xc0) == 0x80 {
		pos++
	}
	return pos
}

func readVerifiedOffloadedRawArguments(artifactsDir, artifactRef string, expectedBytes uint64) (string, error) {
	rawBytes, err := storage.ReadVerifiedArtifact(artifactsDir, artifactRef, ".json")
	if err != nil {
		return "", err
	}
	if expectedBytes > 0 && uint64(len(rawBytes)) != expectedBytes {
		return "", errors.NewService("artifact-unavailable", 503, "arguments artifact byte length mismatch", map[string]any{
			"artifactRef": artifactRef,
		})
	}
	decoded, err := util.DecodeStrictJSON(rawBytes)
	if err != nil {
		return "", errors.NewService("artifact-unavailable", 503, "arguments artifact JSON corrupt", map[string]any{
			"artifactRef": artifactRef,
		}).WithCause(err)
	}
	switch v := decoded.(type) {
	case map[string]any:
		if len(v) == 1 {
			if rawStr, ok := v["raw"].(string); ok {
				return rawStr, nil
			}
		}
	case string:
		return v, nil
	}
	return "", errors.NewService("artifact-unavailable", 503, "invalid arguments artifact format", map[string]any{
		"artifactRef": artifactRef,
	})
}

// RecallSlicePlan holds the pure in-memory / journal metadata resolved under `SessionCore.mu`
// so CAS artifact disk I/O + SHA-256 verification and UTF-8 page encoding run strictly lock-free
// via FinalizeRecallSlice.
type RecallSlicePlan struct {
	MessageIndex uint64
	Role         string
	Event        string
	CallID       string
	CallRef      string
	ToolName     string
	IsError      bool
	ArtifactRef  string

	// Source kind (mutually exclusive):
	InlineText         string
	Oversized          bool
	OversizedBytes     uint64
	OffloadArgsRef     string
	OffloadArgsBytes   uint64
	ContinuationDigest string
	ContinuationP1     string
	ContinuationBytes  uint64

	Offset *int
	Limit  *int
}

// PrepareRecallSlice resolves the target message and call metadata purely from memory/journal
// (zero `artifacts/` disk reads), suitable for execution under `SessionCore.mu`.
func PrepareRecallSlice(env RecallExecutionEnv, args RecallArgs) (RecallSlicePlan, error) {
	if args.MessageIndex == nil {
		return RecallSlicePlan{}, errors.NewService("invalid-arguments", 400, "messageIndex is required", map[string]any{
			"field":        "messageIndex",
			"reason":       "missing-mode-key",
			"allowedModes": slices.Clone(recallAllowedModes),
		})
	}
	msgIdx := *args.MessageIndex

	var targetMsg map[string]any
	if env.Journal != nil {
		activeSlots := env.Journal.Secondary().ActiveMsgsByConv[env.ConversationID]
		slot, exists := activeSlots[msgIdx]
		if !exists || slot.Meta.Role == "system" {
			return RecallSlicePlan{}, errors.NewService("recall-not-found", 404, "message not found on active branch", map[string]any{
				"messageIndex": msgIdx,
			})
		}
		loaded, err := env.Journal.ReadMessageAtSeq(env.ConversationID, msgIdx, slot.Seq)
		if err != nil {
			return RecallSlicePlan{}, err
		}
		targetMsg = loaded
	} else {
		for _, im := range env.Indexed {
			if im.Message != nil && msgIndexOf(im) == msgIdx {
				targetMsg = im.Message
				break
			}
		}
	}

	if targetMsg == nil || projection.StringField(targetMsg, "role") == "system" {
		return RecallSlicePlan{}, errors.NewService("recall-not-found", 404, "message not found on active branch", map[string]any{
			"messageIndex": msgIdx,
		})
	}

	role := projection.StringField(targetMsg, "role")
	plan := RecallSlicePlan{
		MessageIndex: msgIdx,
		Role:         role,
		Offset:       args.Offset,
		Limit:        args.Limit,
	}

	if args.CallID != "" {
		if role != "assistant" {
			return RecallSlicePlan{}, errors.NewService("recall-not-found", 404, "callId not found on message", map[string]any{
				"messageIndex": msgIdx,
				"callId":       args.CallID,
			})
		}
		var matchedTC map[string]any
		for _, tc := range projection.MapSlice(targetMsg["toolCalls"]) {
			if projection.StringField(tc, "id") == args.CallID {
				matchedTC = tc
				break
			}
		}
		if matchedTC == nil {
			return RecallSlicePlan{}, errors.NewService("recall-not-found", 404, "callId not found on assistant message", map[string]any{
				"messageIndex": msgIdx,
				"callId":       args.CallID,
			})
		}
		plan.CallID = args.CallID
		plan.ToolName = projection.StringField(matchedTC, "name")
		plan.CallRef = cmp.Or(projection.StringField(matchedTC, "callRef"), args.CallID)

		var callObj map[string]any
		if env.Journal != nil && plan.CallRef != "" {
			rawCall, err := env.Journal.GetRecord(records.CallKey(plan.CallRef))
			if err != nil {
				return RecallSlicePlan{}, err
			}
			callObj, _ = rawCall.(map[string]any)
		}

		if callObj != nil {
			if oversized, _ := callObj["argumentsOversized"].(bool); oversized {
				plan.Oversized = true
				plan.OversizedBytes, _ = util.ParseSafeNonNegInt(callObj["argumentsBytes"])
				return plan, nil
			}
			if aref, expBytes, ok := records.ParseOffloadStub(callObj["rawArguments"]); ok {
				plan.OffloadArgsRef = aref
				plan.OffloadArgsBytes = expBytes
				plan.ArtifactRef = aref
				return plan, nil
			}
			if s, ok := callObj["rawArguments"].(string); ok {
				plan.InlineText = s
				return plan, nil
			}
		}
		plan.InlineText = projection.StringField(matchedTC, "arguments")
		return plan, nil
	}

	switch role {
	case "event":
		plan.Event = projection.StringField(targetMsg, "event")
		plan.InlineText = messageTextForDisplay(targetMsg)
	case "tool":
		plan.ToolName = projection.StringField(targetMsg, "name")
		plan.CallID = projection.StringField(targetMsg, "callId")
		plan.CallRef = cmp.Or(projection.StringField(targetMsg, "callRef"), plan.CallID)
		plan.IsError, _ = projection.BoolField(targetMsg, "isError")
		callMeta := resolveCallMeta(env.Journal, plan.CallRef)
		if callMeta != nil && callMeta.P1 != "" && callMeta.ContinuationDigest != "" {
			plan.ContinuationDigest = callMeta.ContinuationDigest
			plan.ContinuationP1 = callMeta.P1
			plan.ContinuationBytes = callMeta.ContinuationBytes
			plan.ArtifactRef = callMeta.P1
		} else {
			plan.InlineText = messageTextForDisplay(targetMsg)
		}
	default:
		plan.InlineText = messageTextForDisplay(targetMsg)
	}
	return plan, nil
}

// FinalizeRecallSlice performs lock-free CAS artifact SHA-256 verification (when needed) and
// binary-search UTF-8 page encoding strictly within budgetBytes.
func FinalizeRecallSlice(plan RecallSlicePlan, artifactsDir string, budgetBytes int) (map[string]any, string, error) {
	if budgetBytes <= 0 {
		budgetBytes = definitions.DefaultRecallMaxPageBytes
	}

	offset := 0
	if plan.Offset != nil {
		offset = *plan.Offset
	}

	if plan.Oversized {
		if offset < 0 || uint64(offset) > plan.OversizedBytes {
			return nil, "", errors.NewService("invalid-arguments", 400, "offset out of range", map[string]any{
				"field":      "offset",
				"offset":     offset,
				"totalBytes": plan.OversizedBytes,
			})
		}
		res := map[string]any{
			"mode":         "message_slice",
			"messageIndex": plan.MessageIndex,
			"role":         plan.Role,
			"callId":       plan.CallID,
			"callRef":      plan.CallRef,
			"oversized":    true,
			"offset":       offset,
			"nextOffset":   offset,
			"totalBytes":   plan.OversizedBytes,
			"text":         "",
			"done":         true,
		}
		if plan.ToolName != "" {
			res["name"] = plan.ToolName
		}
		raw, err := util.MarshalNoEscape(res)
		if err != nil {
			return nil, "", err
		}
		if util.SerializedInnerJSONBytes(string(raw)) > budgetBytes {
			return nil, "", budgetTooSmallErr(budgetBytes)
		}
		return res, string(raw), nil
	}

	fullText := plan.InlineText
	if plan.OffloadArgsRef != "" {
		loadedArgs, err := readVerifiedOffloadedRawArguments(artifactsDir, plan.OffloadArgsRef, plan.OffloadArgsBytes)
		if err != nil {
			return nil, "", err
		}
		fullText = loadedArgs
	} else if plan.ContinuationDigest != "" {
		rawBytes, err := storage.ReadVerifiedArtifactFile(
			artifactsDir,
			plan.ContinuationDigest+".json",
			plan.ContinuationDigest,
			plan.ContinuationP1,
		)
		if err != nil {
			return nil, "", err
		}
		if plan.ContinuationBytes > 0 && uint64(len(rawBytes)) != plan.ContinuationBytes {
			return nil, "", errors.NewService("artifact-unavailable", 503, "continuation byte length mismatch", map[string]any{
				"artifactRef": plan.ContinuationP1,
			})
		}
		fullText = string(rawBytes)
	}

	total := len(fullText)
	if offset < 0 || offset > total {
		return nil, "", errors.NewService("invalid-arguments", 400, "offset out of range", map[string]any{
			"field":      "offset",
			"offset":     offset,
			"totalBytes": total,
		})
	}

	reqLimit := budgetBytes
	if plan.Limit != nil {
		reqLimit = min(*plan.Limit, budgetBytes)
	}

	buildPage := func(startOff int, slice []byte, nextOff int) (map[string]any, string, error) {
		page := map[string]any{
			"mode":         "message_slice",
			"messageIndex": plan.MessageIndex,
			"role":         plan.Role,
			"offset":       startOff,
			"nextOffset":   nextOff,
			"totalBytes":   total,
			"text":         string(slice),
			"done":         nextOff >= total,
		}
		if plan.Event != "" {
			page["event"] = plan.Event
		}
		if plan.CallID != "" {
			page["callId"] = plan.CallID
		}
		if plan.CallRef != "" {
			page["callRef"] = plan.CallRef
		}
		if plan.ToolName != "" {
			page["name"] = plan.ToolName
		}
		if plan.IsError {
			page["isError"] = true
		}
		if plan.ArtifactRef != "" {
			page["artifactRef"] = plan.ArtifactRef
		}
		raw, err := util.MarshalNoEscape(page)
		return page, string(raw), err
	}

	data := []byte(fullText)
	start := alignBytesStartForward(data, offset)
	if start >= total {
		eofMap, eofRaw, err := buildPage(start, nil, total)
		if err != nil {
			return nil, "", err
		}
		if util.SerializedInnerJSONBytes(eofRaw) > budgetBytes {
			return nil, "", budgetTooSmallErr(budgetBytes)
		}
		return eofMap, eofRaw, nil
	}

	rawEnd := total
	if reqLimit < total-start {
		rawEnd = start + reqLimit
	}
	maxEnd := alignBytesEndBackward(data, rawEnd)
	if maxEnd <= start {
		// reqLimit (e.g. 1..3) narrower than multibyte rune at start: advance past 1 full code point.
		maxEnd = nextBytesCharBoundary(data, start)
	}

	fullMap, fullRaw, err := buildPage(start, data[start:maxEnd], maxEnd)
	if err != nil {
		return nil, "", err
	}
	if util.SerializedInnerJSONBytes(fullRaw) <= budgetBytes {
		return fullMap, fullRaw, nil
	}

	firstEnd := nextBytesCharBoundary(data, start)
	firstMap, firstRaw, err := buildPage(start, data[start:firstEnd], firstEnd)
	if err != nil {
		return nil, "", err
	}
	if util.SerializedInnerJSONBytes(firstRaw) > budgetBytes {
		return nil, "", budgetTooSmallErr(budgetBytes)
	}
	if firstEnd >= maxEnd {
		return firstMap, firstRaw, nil
	}

	lo := firstEnd
	hi := alignBytesEndBackward(data, maxEnd-1)
	bestMap := firstMap
	bestRaw := firstRaw
	for lo < hi {
		midRaw := lo + (hi-lo+1)/2
		mid := alignBytesEndBackward(data, midRaw)
		if mid <= lo {
			mid = nextBytesCharBoundary(data, lo)
		}
		if mid >= maxEnd {
			break
		}
		candMap, candRaw, cErr := buildPage(start, data[start:mid], mid)
		if cErr != nil {
			return nil, "", cErr
		}
		if util.SerializedInnerJSONBytes(candRaw) <= budgetBytes {
			bestMap = candMap
			bestRaw = candRaw
			lo = mid
		} else {
			hi = alignBytesEndBackward(data, mid-1)
		}
	}
	return bestMap, bestRaw, nil
}

func executeRecallSlice(env RecallExecutionEnv, args RecallArgs) (map[string]any, string, error) {
	plan, err := PrepareRecallSlice(env, args)
	if err != nil {
		return nil, "", err
	}
	return FinalizeRecallSlice(plan, env.ArtifactsDir, env.BudgetBytes)
}
