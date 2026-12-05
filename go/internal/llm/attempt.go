package llm

import (
	"cmp"
	"context"
	stderrors "errors"
	"io"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/LordCasser/solaris-agent/go/internal/errors"
	"github.com/LordCasser/solaris-agent/go/internal/llm/projection"
	"github.com/LordCasser/solaris-agent/go/internal/llm/wire"
)

var errAttemptIdleTimeout = stderrors.New("llm: attempt stream-idle-timeout")

// PartialUsage tracks cumulative 5-field usage and confirmed finalFields observed during
// one streaming attempt so mid-stream failures, timeouts, and cancellations preserve partial usage.
type PartialUsage struct {
	Usage       wire.Usage
	FinalFields []string
}

// Record merges usage and finalFields from an observed EventUsage or EventDone.
func (p *PartialUsage) Record(u *wire.Usage, finalFields []string) {
	if u != nil {
		p.Usage.Merge(*u)
	}
	for _, f := range finalFields {
		if slices.Contains(wire.UsageFieldOrder[:], f) && p.Usage.HasField(f) && !slices.Contains(p.FinalFields, f) {
			p.FinalFields = append(p.FinalFields, f)
		}
	}
}

// Snapshot returns independent copies of Usage and FinalFields.
func (p *PartialUsage) Snapshot() (wire.Usage, []string) {
	return p.Usage.Clone(), wire.CloneFinalFields(p.FinalFields)
}

// AttemptOutcome is the validated outcome of one model streaming attempt.
// On mid-stream failure, timeout, or cancellation, Usage and FinalFields preserve
// any partial usage observed prior to failure.
type AttemptOutcome struct {
	Text        string
	Blocks      []map[string]any
	ToolCalls   []wire.ModelToolCall
	StopReason  string
	Usage       wire.Usage
	FinalFields []string
}

// IsRetryableModelError reports whether err is a retryable *errors.ModelError in the
// closed 4-code retryable model failure set.
func IsRetryableModelError(err error) bool {
	me, ok := errors.AsModelError(err)
	if !ok || !me.Retryable {
		return false
	}
	retryable, known := errors.ModelRetryable(me.Code)
	return known && retryable
}

// ValidateResultBlock validates one ordered ContentBlock emitted in an assistant attempt result.
func ValidateResultBlock(block map[string]any) error {
	if block == nil {
		return errors.InvalidStreamError("invalid-content-block")
	}
	if _, ok := block["text"].(string); !ok {
		return errors.InvalidStreamError("invalid-content-block")
	}
	switch projection.StringField(block, "type") {
	case "text":
		for k := range block {
			if k != "type" && k != "text" {
				return errors.InvalidStreamError("invalid-content-block")
			}
		}
		return nil
	case "reasoning":
		for k, v := range block {
			switch k {
			case "type", "text":
			case "signature", "redactedData", "encryptedContent", "reasoningId", "reasoningSummary":
				s, ok := v.(string)
				if !ok || s == "" {
					return errors.InvalidStreamError("invalid-content-block")
				}
			case "reasoningFormat":
				s, ok := v.(string)
				if !ok || (s != "content" && s != "summary") {
					return errors.InvalidStreamError("invalid-content-block")
				}
			default:
				return errors.InvalidStreamError("invalid-content-block")
			}
		}
		return nil
	default:
		return errors.InvalidStreamError("invalid-content-block")
	}
}

func appendFallbackBlock(blocks *[]map[string]any, kind, text string) {
	if n := len(*blocks); n > 0 && projection.StringField((*blocks)[n-1], "type") == kind {
		prev := projection.StringField((*blocks)[n-1], "text")
		(*blocks)[n-1]["text"] = prev + text
		return
	}
	*blocks = append(*blocks, map[string]any{"type": kind, "text": text})
}

// RunModelAttempt executes one single-attempt model stream via protocol, enforcing:
//   - stream connect/header & inter-event `StreamIdleTimeoutMS` watchdog
//   - semantic output byte ceiling (`model-output-too-large`)
//   - strict terminal result validation (`stop` in `stop|tools|length`, non-empty toolCalls on `tools`,
//     valid `Blocks` shape, `incomplete-stream` when stream ends without `EventDone`)
//   - partial usage and `FinalFields` preservation in AttemptOutcome on any error, timeout, or cancel
//   - zero stderr output by default.
func RunModelAttempt(
	ctx context.Context,
	protocol wire.Protocol,
	req wire.ModelRequest,
	onDelta func(wire.ModelEvent),
) (AttemptOutcome, error) {
	if protocol == nil {
		protocol = NewDefaultProtocol()
	}

	started := time.Now()
	var partial PartialUsage
	partialOutcome := func() AttemptOutcome {
		u, ff := partial.Snapshot()
		return AttemptOutcome{
			Usage:       u,
			FinalFields: ff,
		}
	}

	attemptCtx, cancelAttempt := context.WithCancelCause(ctx)
	defer cancelAttempt(nil)

	armIdle := func() (*time.Timer, *atomic.Bool) {
		var timedOut atomic.Bool
		if req.StreamIdleTimeoutMS == 0 {
			return nil, &timedOut
		}
		t := time.AfterFunc(time.Duration(req.StreamIdleTimeoutMS)*time.Millisecond, func() {
			timedOut.Store(true)
			cancelAttempt(errAttemptIdleTimeout)
		})
		return t, &timedOut
	}

	openTimer, openTimedOut := armIdle()
	stream, err := protocol.Stream(attemptCtx, req)
	if openTimer != nil {
		openTimer.Stop()
	}
	if err != nil {
		if openTimedOut.Load() || stderrors.Is(context.Cause(attemptCtx), errAttemptIdleTimeout) {
			if _, isModel := errors.AsModelError(err); isModel {
				return partialOutcome(), err
			}
			return partialOutcome(), wire.StreamIdleTimeoutError(req.StreamIdleTimeoutMS, started)
		}
		return partialOutcome(), err
	}
	defer stream.Close()

	semanticLimit, _ := wire.StreamLimits(req.Entry, req.MaxOutputTokens)
	var semanticBytes uint64
	var deltaText strings.Builder
	var deltaBlocks []map[string]any
	var streamedToolCalls []wire.ModelToolCall
	var doneEv *wire.ModelEvent

	for {
		nextTimer, nextTimedOut := armIdle()
		ev, nextErr := stream.Next(attemptCtx)
		if nextTimer != nil {
			nextTimer.Stop()
		}
		if nextErr != nil {
			if stderrors.Is(nextErr, io.EOF) {
				break
			}
			if nextTimedOut.Load() || stderrors.Is(context.Cause(attemptCtx), errAttemptIdleTimeout) {
				if _, isModel := errors.AsModelError(nextErr); isModel {
					return partialOutcome(), nextErr
				}
				return partialOutcome(), wire.StreamIdleTimeoutError(req.StreamIdleTimeoutMS, started)
			}
			return partialOutcome(), nextErr
		}

		switch ev.Kind {
		case wire.EventTextDelta:
			if ev.Text != "" {
				nextSem, capErr := wire.AddSemantic(semanticBytes, ev.Text, semanticLimit)
				if capErr != nil {
					return partialOutcome(), capErr
				}
				semanticBytes = nextSem
				deltaText.WriteString(ev.Text)
				appendFallbackBlock(&deltaBlocks, "text", ev.Text)
			}
			if onDelta != nil {
				onDelta(ev)
			}

		case wire.EventReasoningDelta:
			if ev.Text != "" {
				nextSem, capErr := wire.AddSemantic(semanticBytes, ev.Text, semanticLimit)
				if capErr != nil {
					return partialOutcome(), capErr
				}
				semanticBytes = nextSem
				appendFallbackBlock(&deltaBlocks, "reasoning", ev.Text)
			}
			if onDelta != nil {
				onDelta(ev)
			}

		case wire.EventToolCall:
			if ev.ToolCall != nil {
				if len(streamedToolCalls) >= wire.MaxToolCalls {
					return partialOutcome(), errors.InvalidStreamError("tool-call-limit")
				}
				streamedToolCalls = append(streamedToolCalls, *ev.ToolCall)
			}

		case wire.EventUsage:
			partial.Record(ev.Usage, ev.FinalFields)

		case wire.EventDone:
			evCopy := ev
			doneEv = &evCopy
			partial.Record(ev.Usage, ev.FinalFields)

		case wire.EventError:
			if ev.Err != nil {
				return partialOutcome(), ev.Err
			}
			return partialOutcome(), errors.NewModel("model-error", false, "", nil)

		default:
			return partialOutcome(), errors.InvalidStreamError("invalid-result-shape")
		}
	}

	if doneEv == nil {
		return partialOutcome(), wire.IncompleteStreamError(started, nil)
	}

	switch doneEv.StopReason {
	case "stop", "tools", "length":
	default:
		return partialOutcome(), errors.InvalidStreamError("invalid-result-shape")
	}

	toolCalls := doneEv.ToolCalls
	if len(toolCalls) == 0 && len(streamedToolCalls) > 0 && doneEv.StopReason != "length" {
		toolCalls = streamedToolCalls
	}
	if doneEv.StopReason == "tools" && len(toolCalls) == 0 {
		return partialOutcome(), errors.InvalidStreamError("empty-tool-stop")
	}

	text := cmp.Or(doneEv.Text, deltaText.String())
	var blocks []map[string]any
	if doneEv.Blocks != nil {
		for _, b := range doneEv.Blocks {
			if err := ValidateResultBlock(b); err != nil {
				return partialOutcome(), err
			}
		}
		blocks = doneEv.Blocks
	} else if len(deltaBlocks) > 0 {
		blocks = deltaBlocks
	} else if text != "" {
		blocks = []map[string]any{{"type": "text", "text": text}}
	} else {
		blocks = []map[string]any{}
	}

	u, ff := partial.Snapshot()
	return AttemptOutcome{
		Text:        text,
		Blocks:      blocks,
		ToolCalls:   toolCalls,
		StopReason:  doneEv.StopReason,
		Usage:       u,
		FinalFields: ff,
	}, nil
}
