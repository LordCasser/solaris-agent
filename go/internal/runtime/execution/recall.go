package execution

import (
	"context"
	"fmt"
	"strings"
	"unicode/utf8"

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
		startIdx         uint64
		endIdx           uint64
		verbatim         []map[string]any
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

		startStart, _, okS := rtcontext.ResolveUnitPhysicalRange(args.StartUnitID, indexed, compView)
		_, endEnd, okE := rtcontext.ResolveUnitPhysicalRange(args.EndUnitID, indexed, compView)
		if !okS || !okE {
			return errors.NewService("recall-not-found", 404, "", map[string]any{
				"startUnitId": args.StartUnitID,
				"endUnitId":   args.EndUnitID,
			})
		}
		// Validate ordering strictly by physical message indices (NEVER numeric suffix!).
		if endEnd < startStart {
			return errors.NewService("invalid-arguments", 400, "", map[string]any{
				"reason":      "inverted-unit-range",
				"startUnitId": args.StartUnitID,
				"endUnitId":   args.EndUnitID,
			})
		}

		var sliceMsgs []map[string]any
		for _, m := range rawMsgs {
			idx, ok := u64Field(m, "index")
			if !ok {
				continue
			}
			if idx >= startStart && idx <= endEnd {
				sliceMsgs = append(sliceMsgs, m)
			}
		}
		if len(sliceMsgs) == 0 {
			return errors.NewService("recall-not-found", 404, "", map[string]any{
				"startUnitId": args.StartUnitID,
				"endUnitId":   args.EndUnitID,
			})
		}

		verbatim = rtcontext.RenderVerbatimMessages(sliceMsgs)
		encoded, err := util.MarshalNoEscape(verbatim)
		if err != nil {
			return err
		}
		serialized = string(encoded)
		startIdx = startStart
		endIdx = endEnd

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

	result := rtcontext.RecallResult{
		Mode:          "verbatim",
		StartUnitID:   args.StartUnitID,
		EndUnitID:     args.EndUnitID,
		StartMsgIndex: startIdx,
		EndMsgIndex:   endIdx,
		Messages:      verbatim,
		Synthesized:   false,
	}

	recallRequestRef := ""
	serializedRunes := utf8.RuneCountInString(serialized)
	if synthesisEnabled && strings.TrimSpace(args.Question) != "" && serializedRunes > rtcontext.InlineRecallMaxChars {
		snippet := util.TruncateUTF8Codepoints(serialized, recallSynthesisSnippetMaxRunes)
		directive := fmt.Sprintf(
			"Recall synthesis request over archived messages [%d..%d] (%s..%s).\nQuestion: %s\n\nArchived verbatim records:\n%s",
			startIdx,
			endIdx,
			args.StartUnitID,
			args.EndUnitID,
			strings.TrimSpace(args.Question),
			snippet,
		)

		sbRes, sbErr := sideband.RunSideband(ctx, core, sideband.SidebandOptions{
			ConversationID:    cid,
			Purpose:           "recall",
			Prompt:            directive,
			AbortIfOverBudget: true,
		})
		if sbErr != nil {
			// Propagate cancellation immediately; on non-cancel model/budget errors degrade gracefully?
			// Match Rust parity: propagate sideband error (including ctx cancel), while OverBudget
			// returns (sbRes with OverBudget=true, nil) for graceful 0-call verbatim fallback.
			return rtcontext.RecallFormattedReceipt{}, "", sbErr
		}
		if sbRes != nil && !sbRes.OverBudget {
			result = rtcontext.RecallResult{
				Mode:          "synthesized",
				StartUnitID:   args.StartUnitID,
				EndUnitID:     args.EndUnitID,
				StartMsgIndex: startIdx,
				EndMsgIndex:   endIdx,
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
