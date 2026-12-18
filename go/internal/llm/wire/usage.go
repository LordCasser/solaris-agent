package wire

import (
	"slices"

	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

// UsageFieldOrder defines the canonical 5-field usage dimension order across all protocols.
var UsageFieldOrder = [5]string{
	"input",
	"output",
	"cacheRead",
	"cacheWrite",
	"reasoning",
}

// OptionalSafeCount parses an optional/nullable usage count field strictly in `[0, util.MaxSafeInt]`.
// Nil returns (nil, nil); invalid non-null values fail with non-retryable `invalid-usage`.
func OptionalSafeCount(v any) (*uint64, error) {
	if v == nil {
		return nil, nil
	}
	n, ok := util.ParseSafeNonNegInt(v)
	if !ok {
		return nil, errors.NewModel("invalid-usage", false, "", nil)
	}
	return &n, nil
}

func firstOptionalCount(candidates ...any) (*uint64, error) {
	for _, cand := range candidates {
		n, err := OptionalSafeCount(cand)
		if err != nil {
			return nil, err
		}
		if n != nil {
			return n, nil
		}
	}
	return nil, nil
}

func getField(m map[string]any, key string) any {
	if m == nil {
		return nil
	}
	return m[key]
}

func mapOrNil(v any) map[string]any {
	m, _ := v.(map[string]any)
	return m
}

// UsageTally accumulates normalized 5-field usage frames without allowing later
// missing or null fields to erase previously confirmed counts.
type UsageTally struct {
	usage       Usage
	finalFields []string
}

// Fold merges a normalized Usage into the tally. Returns nil when incoming is empty.
func (t *UsageTally) Fold(incoming Usage, confirming bool) *ModelEvent {
	if incoming.IsEmpty() {
		return nil
	}
	var eventFinals []string
	apply := func(field string, src *uint64, dst **uint64) {
		if src == nil {
			return
		}
		v := *src
		*dst = &v
		if confirming {
			eventFinals = append(eventFinals, field)
			if !slices.Contains(t.finalFields, field) {
				t.finalFields = append(t.finalFields, field)
			}
		}
	}
	apply("input", incoming.Input, &t.usage.Input)
	apply("output", incoming.Output, &t.usage.Output)
	apply("cacheRead", incoming.CacheRead, &t.usage.CacheRead)
	apply("cacheWrite", incoming.CacheWrite, &t.usage.CacheWrite)
	apply("reasoning", incoming.Reasoning, &t.usage.Reasoning)

	if t.usage.IsEmpty() {
		return nil
	}
	snap := t.usage.Clone()
	return &ModelEvent{
		Kind:        EventUsage,
		BlockIndex:  -1,
		Usage:       &snap,
		FinalFields: eventFinals,
	}
}

// IsEmpty reports whether no usage counts have been accumulated yet.
func (t *UsageTally) IsEmpty() bool {
	return t.usage.IsEmpty()
}

// Usage returns a deep copy of the cumulative Usage.
func (t *UsageTally) Usage() Usage {
	return t.usage.Clone()
}

// FinalFields returns a copy of the confirmed final usage field names.
func (t *UsageTally) FinalFields() []string {
	return CloneFinalFields(t.finalFields)
}

// NormalizeChatUsage extracts 5-field usage from a Chat Completions frame (`raw["usage"]`,
// falling back to `raw["x_groq"]["usage"]`), supporting DeepSeek/Anthropic cache aliases
// and ignoring non-object `*_details` and unknown fields.
func NormalizeChatUsage(rawFrame map[string]any) (Usage, bool, error) {
	var selected any
	if rawFrame != nil {
		if u := rawFrame["usage"]; u != nil {
			selected = u
		} else if xgroq := mapOrNil(rawFrame["x_groq"]); xgroq != nil {
			if u := xgroq["usage"]; u != nil {
				selected = u
			}
		}
	}
	if selected == nil {
		return Usage{}, false, nil
	}
	obj, ok := selected.(map[string]any)
	if !ok || obj == nil {
		return Usage{}, false, errors.NewModel("invalid-usage", false, "", nil)
	}

	promptDetails := mapOrNil(obj["prompt_tokens_details"])
	completionDetails := mapOrNil(obj["completion_tokens_details"])

	input, err := OptionalSafeCount(obj["prompt_tokens"])
	if err != nil {
		return Usage{}, false, err
	}
	output, err := OptionalSafeCount(obj["completion_tokens"])
	if err != nil {
		return Usage{}, false, err
	}
	cacheRead, err := firstOptionalCount(
		getField(promptDetails, "cached_tokens"),
		obj["prompt_cache_hit_tokens"],
		obj["cache_read_input_tokens"],
	)
	if err != nil {
		return Usage{}, false, err
	}
	cacheWrite, err := firstOptionalCount(
		getField(promptDetails, "cache_write_tokens"),
		getField(promptDetails, "cache_creation_tokens"),
		obj["cache_creation_input_tokens"],
	)
	if err != nil {
		return Usage{}, false, err
	}
	reasoning, err := OptionalSafeCount(getField(completionDetails, "reasoning_tokens"))
	if err != nil {
		return Usage{}, false, err
	}

	out := Usage{
		Input:      input,
		Output:     output,
		CacheRead:  cacheRead,
		CacheWrite: cacheWrite,
		Reasoning:  reasoning,
	}
	if out.IsEmpty() {
		return Usage{}, false, nil
	}
	return out, true, nil
}

// NormalizeResponsesUsage extracts 5-field usage from an OpenAI Responses `response.usage` value.
func NormalizeResponsesUsage(rawUsage any) (Usage, bool, error) {
	if rawUsage == nil {
		return Usage{}, false, nil
	}
	obj, ok := rawUsage.(map[string]any)
	if !ok || obj == nil {
		return Usage{}, false, errors.NewModel("invalid-usage", false, "", nil)
	}

	inDetails := mapOrNil(obj["input_tokens_details"])
	outDetails := mapOrNil(obj["output_tokens_details"])

	input, err := OptionalSafeCount(obj["input_tokens"])
	if err != nil {
		return Usage{}, false, err
	}
	output, err := OptionalSafeCount(obj["output_tokens"])
	if err != nil {
		return Usage{}, false, err
	}
	cacheRead, err := OptionalSafeCount(getField(inDetails, "cached_tokens"))
	if err != nil {
		return Usage{}, false, err
	}
	cacheWrite, err := firstOptionalCount(
		getField(inDetails, "cache_write_tokens"),
		getField(inDetails, "cache_creation_tokens"),
	)
	if err != nil {
		return Usage{}, false, err
	}
	reasoning, err := OptionalSafeCount(getField(outDetails, "reasoning_tokens"))
	if err != nil {
		return Usage{}, false, err
	}

	out := Usage{
		Input:      input,
		Output:     output,
		CacheRead:  cacheRead,
		CacheWrite: cacheWrite,
		Reasoning:  reasoning,
	}
	if out.IsEmpty() {
		return Usage{}, false, nil
	}
	return out, true, nil
}

// AnthropicUsageAccumulator implements presence-monotonic Anthropic total-input usage tracking.
// Never uses max(), never lets missing/null fields erase earlier counts, maps
// `output_tokens_details.thinking_tokens` to `reasoning`, and rejects `total_input > util.MaxSafeInt`
// with non-retryable `invalid-usage`.
type AnthropicUsageAccumulator struct {
	rawInput   *uint64
	output     *uint64
	cacheRead  *uint64
	cacheWrite *uint64
	reasoning  *uint64
}

// Ingest merges one non-null usage object from `message_start` or `message_delta`.
// Returns true iff at least one recognized non-null count was present in raw.
func (a *AnthropicUsageAccumulator) Ingest(raw any) (bool, error) {
	obj, ok := raw.(map[string]any)
	if !ok || obj == nil {
		return false, errors.NewModel("invalid-usage", false, "", nil)
	}
	rawInput, err := OptionalSafeCount(obj["input_tokens"])
	if err != nil {
		return false, err
	}
	output, err := OptionalSafeCount(obj["output_tokens"])
	if err != nil {
		return false, err
	}
	cacheRead, err := OptionalSafeCount(obj["cache_read_input_tokens"])
	if err != nil {
		return false, err
	}
	cacheWrite, err := OptionalSafeCount(obj["cache_creation_input_tokens"])
	if err != nil {
		return false, err
	}
	outDetails := mapOrNil(obj["output_tokens_details"])
	reasoning, err := OptionalSafeCount(getField(outDetails, "thinking_tokens"))
	if err != nil {
		return false, err
	}

	nextRawInput := coalesceUint64Ptr(rawInput, a.rawInput)
	nextCacheRead := coalesceUint64Ptr(cacheRead, a.cacheRead)
	nextCacheWrite := coalesceUint64Ptr(cacheWrite, a.cacheWrite)
	if nextRawInput != nil || nextCacheRead != nil || nextCacheWrite != nil {
		if _, err := checkedTotalInput(nextRawInput, nextCacheRead, nextCacheWrite); err != nil {
			return false, err
		}
	}

	a.rawInput = nextRawInput
	a.output = coalesceUint64Ptr(output, a.output)
	a.cacheRead = nextCacheRead
	a.cacheWrite = nextCacheWrite
	a.reasoning = coalesceUint64Ptr(reasoning, a.reasoning)

	return rawInput != nil || output != nil || cacheRead != nil || cacheWrite != nil || reasoning != nil, nil
}

// ToNormalized computes the canonical total-semantics Usage and confirmed field list.
func (a *AnthropicUsageAccumulator) ToNormalized() (Usage, []string, error) {
	var u Usage
	var fields []string
	if a.rawInput != nil || a.cacheRead != nil || a.cacheWrite != nil {
		total, err := checkedTotalInput(a.rawInput, a.cacheRead, a.cacheWrite)
		if err != nil {
			return Usage{}, nil, err
		}
		u.Input = &total
		fields = append(fields, "input")
	}
	if a.output != nil {
		v := *a.output
		u.Output = &v
		fields = append(fields, "output")
	}
	if a.cacheRead != nil {
		v := *a.cacheRead
		u.CacheRead = &v
		fields = append(fields, "cacheRead")
	}
	if a.cacheWrite != nil {
		v := *a.cacheWrite
		u.CacheWrite = &v
		fields = append(fields, "cacheWrite")
	}
	if a.reasoning != nil {
		v := *a.reasoning
		u.Reasoning = &v
		fields = append(fields, "reasoning")
	}
	return u, fields, nil
}

func coalesceUint64Ptr(primary, fallback *uint64) *uint64 {
	if primary != nil {
		v := *primary
		return &v
	}
	if fallback != nil {
		v := *fallback
		return &v
	}
	return nil
}

func checkedTotalInput(rawInput, cacheRead, cacheWrite *uint64) (uint64, error) {
	var sum uint64
	for _, p := range []*uint64{rawInput, cacheRead, cacheWrite} {
		if p == nil {
			continue
		}
		if *p > util.MaxSafeInt || sum > util.MaxSafeInt-*p {
			return 0, errors.NewModel("invalid-usage", false, "", nil)
		}
		sum += *p
	}
	return sum, nil
}
