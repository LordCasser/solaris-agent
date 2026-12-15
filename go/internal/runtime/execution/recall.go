package execution

import (
	"context"
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/LordCasser/solaris-agent/go/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/internal/errors"
	rtcontext "github.com/LordCasser/solaris-agent/go/internal/runtime/context"
	"github.com/LordCasser/solaris-agent/go/internal/runtime/host"
	"github.com/LordCasser/solaris-agent/go/internal/runtime/sideband"
	"github.com/LordCasser/solaris-agent/go/internal/util"
)

const recallSynthesisSnippetMaxRunes = 64_000

// RecallArgs holds validated `recall_context` tool arguments.
type RecallArgs struct {
	StartUnitID string `json:"startUnitId"`
	EndUnitID   string `json:"endUnitId"`
	Question    string `json:"question,omitempty"`
}

// ParseRecallArguments parses and validates `recall_context` tool arguments.
func ParseRecallArguments(raw any) (RecallArgs, error) {
	obj, ok := raw.(map[string]any)
	if !ok || obj == nil {
		return RecallArgs{}, errors.NewService("invalid-arguments", 400, "", nil)
	}
	startID, endID, question, err := rtcontext.ParseRecallArguments(obj)
	if err != nil {
		return RecallArgs{}, err
	}
	return RecallArgs{
		StartUnitID: startID,
		EndUnitID:   endID,
		Question:    question,
	}, nil
}

// ExecuteRecallContext executes the built-in `recall_context` tool against archived conversation
// history:
//   - Resolves multi-generation `u_*` / `c_*` unit IDs strictly by physical message indices
//     (rejecting inverted ranges with `400 invalid-arguments`).
//   - Preserves native `role: "event"` + `event` fields via `rtcontext.RenderVerbatimMessages`.
//   - Returns verbatim with ZERO LLM calls whenever synthesis is disabled, no question was
//     supplied, or the serialized verbatim payload fits within `InlineRecallMaxChars` (12,000 chars).
//   - Otherwise invokes `sideband.RunSideband(Purpose: "recall", AbortIfOverBudget: true)` while
//     propagating caller ctx cancellation; if over-budget (`OverBudget: true`), falls back
//     smoothly to verbatim with ZERO LLM calls.
//   - Formats and bounds the receipt via `rtcontext.FormatRecallReceiptDetailed`, offloading
//     oversized recall receipts to CAS via `p1.<sha256>`.
func ExecuteRecallContext(
	ctx context.Context,
	core *host.SessionCore,
	cid string,
	callRef string,
	args RecallArgs,
	effectiveLimit int,
) (rtcontext.RecallFormattedReceipt, string, error) {
	if core == nil {
		return rtcontext.RecallFormattedReceipt{}, "", errors.NewService("session-closed", 503, "", nil)
	}
	if ctx == nil {
		ctx = context.Background()
	}

	var (
		result           rtcontext.RecallResult
		serialized       string
		synthesisEnabled bool
		artifactsDir     string
	)

	err := core.WithState(ctx, func(st *host.SessionState) error {
		artifactsDir = st.ArtifactsDir
		rawMsgs, err := st.Journal.LoadConversationMessages(cid)
		if err != nil {
			return err
		}
		compView := loadActiveCompactionView(st.Journal.WorkingSet(), cid)
		indexed := toIndexedMessages(st.Journal, cid, rawMsgs)

		verbatimRes, encodedVerbatim, err := rtcontext.BuildVerbatimRecallExcerpt(
			args.StartUnitID,
			args.EndUnitID,
			indexed,
			compView,
		)
		if err != nil {
			return err
		}
		result = verbatimRes
		serialized = encodedVerbatim

		if conv := st.GetConversation(cid); conv != nil {
			pk := strField(conv, "profileKey")
			if prof, err := core.GetProfileLocked(st, pk); err == nil && prof != nil && prof.Context != nil {
				if prof.Context.RecallSynthesis != nil && *prof.Context.RecallSynthesis {
					synthesisEnabled = true
				}
			}
		}
		return nil
	})
	if err != nil {
		return rtcontext.RecallFormattedReceipt{}, "", err
	}

	recallRequestRef := ""
	trimmedQuestion := strings.TrimSpace(args.Question)
	// Pure coordinate/range read (`question == ""`) ALWAYS serves verbatim with ZERO model sampling.
	if trimmedQuestion != "" && synthesisEnabled && utf8.RuneCountInString(serialized) > rtcontext.InlineRecallMaxChars {
		snippet := util.TruncateUTF8Codepoints(serialized, recallSynthesisSnippetMaxRunes)
		directive := fmt.Sprintf(
			"Recall synthesis request over archived messages [%d..%d] (%s..%s).\nQuestion: %s\n\nArchived verbatim records:\n%s",
			result.StartMsgIndex,
			result.EndMsgIndex,
			args.StartUnitID,
			args.EndUnitID,
			trimmedQuestion,
			snippet,
		)

		sbRes, sbErr := sideband.RunSideband(ctx, core, sideband.SidebandOptions{
			ConversationID:    cid,
			Purpose:           "recall",
			Prompt:            directive,
			ToolsMode:         definitions.SidebandToolsDisabled,
			AbortIfOverBudget: true,
		})
		if sbErr != nil {
			// Propagate cancellation/session-closed and non-model/non-policy errors;
			// degrade recall synthesis ModelError / invalid-model-error-policy cleanly to
			// verbatim so recall_context never crashes the parent turn while preserving
			// persisted failed attempt + sideband records.
			if ctx.Err() != nil || errors.IsCode(sbErr, "cancelled") || errors.IsCode(sbErr, "session-closed") {
				return rtcontext.RecallFormattedReceipt{}, "", sbErr
			}
			_, isModelErr := errors.AsModelError(sbErr)
			se, isServiceErr := errors.AsServiceError(sbErr)
			if isModelErr || (isServiceErr && (se.IsModelError || se.Code == "invalid-model-error-policy")) {
				result.SynthesisStatus = "unavailable"
				sbRes = nil
			} else {
				return rtcontext.RecallFormattedReceipt{}, "", sbErr
			}
		}
		if sbRes != nil && !sbRes.OverBudget {
			result = rtcontext.RecallResult{
				Mode:          "synthesized",
				StartUnitID:   args.StartUnitID,
				EndUnitID:     args.EndUnitID,
				StartMsgIndex: result.StartMsgIndex,
				EndMsgIndex:   result.EndMsgIndex,
				Answer:        sbRes.Output.Text,
				Synthesized:   true,
				RequestRef:    sbRes.RequestRef,
			}
			recallRequestRef = sbRes.RequestRef
		}
	}

	formatted, err := rtcontext.FormatRecallReceiptDetailed(
		artifactsDir,
		core.SessionID(),
		callRef,
		result,
		effectiveLimit,
	)
	if err != nil {
		return rtcontext.RecallFormattedReceipt{}, "", err
	}
	return formatted, recallRequestRef, nil
}
