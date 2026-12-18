package execution

import (
	"context"

	"github.com/LordCasser/solaris-agent/go/v2/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	rtcontext "github.com/LordCasser/solaris-agent/go/v2/internal/runtime/context"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/host"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/tools"
)

// RecallArgs aliases the validated flat 3-mode `recall_context` argument struct.
type RecallArgs = rtcontext.RecallArgs

// ParseRecallArguments parses and strictly validates flat 3-mode `recall_context` arguments.
func ParseRecallArguments(raw any) (RecallArgs, error) {
	obj, ok := raw.(map[string]any)
	if !ok || obj == nil {
		return RecallArgs{}, errors.NewService("invalid-arguments", 400, "recall_context arguments must be a JSON object.", map[string]any{
			"reason":       "arguments-must-be-object",
			"allowedModes": []string{"search", "range", "message_slice"},
		})
	}
	return rtcontext.ParseRecallArguments(obj)
}

// ExecuteRecallContext executes the pure local deterministic 3-mode `recall_context` tool
// (Search, Range, MessageSlice) with ZERO model/LLM calls and ZERO secondary `p1.` wrapping:
//   - Computes the batch-aware terminal page budget (`effectiveRecallBudget`) from profile
//     `context.recall.maxPageBytes`, `effectiveToolLimit`, batch size, parallel recall count,
//     and live remaining input tokens.
//   - Keeps CAS artifact disk I/O + SHA-256 verification (`MessageSlice`) and `StoreEvidence`
//     strictly outside `SessionCore.mu`.
//   - Guarantees `util.SerializedInnerJSONBytes(receipt) <= effectiveRecallBudget` in all modes.
func ExecuteRecallContext(
	ctx context.Context,
	core *host.SessionCore,
	cid string,
	callRef string,
	args RecallArgs,
	budgetIn rtcontext.RecallBudgetInput,
) (rtcontext.RecallFormattedReceipt, error) {
	if core == nil {
		return rtcontext.RecallFormattedReceipt{}, errors.NewService("session-closed", 503, "", nil)
	}
	if ctx == nil {
		ctx = context.Background()
	}

	var (
		payload         map[string]any
		encoded         string
		artifactsDir    string
		effectiveBudget int
		slicePlan       rtcontext.RecallSlicePlan
	)

	err := core.WithState(ctx, func(st *host.SessionState) error {
		artifactsDir = st.ArtifactsDir
		effBudgetIn := budgetIn
		if effBudgetIn.ConfiguredMaxPageBytes <= 0 {
			effBudgetIn.ConfiguredMaxPageBytes = definitions.DefaultRecallMaxPageBytes
			if conv := st.GetConversation(cid); conv != nil {
				pk := strField(conv, "profileKey")
				if prof, pErr := core.GetProfileLocked(st, pk); pErr == nil && prof != nil {
					effBudgetIn.ConfiguredMaxPageBytes = prof.Context.EffectiveRecallMaxPageBytes()
				}
			}
		}
		effectiveBudget = rtcontext.ComputeEffectiveRecallBudget(effBudgetIn)

		if args.Mode == rtcontext.RecallModeSlice {
			// Extract message + CallMeta/CallRecord purely under lock; defer CAS disk I/O + SHA-256 unlocked.
			plan, pErr := rtcontext.PrepareRecallSlice(rtcontext.RecallExecutionEnv{
				ConversationID: cid,
				Journal:        st.Journal,
				BudgetBytes:    effectiveBudget,
			}, args)
			if pErr != nil {
				return pErr
			}
			slicePlan = plan
			return nil
		}

		rawMsgs, err := st.Journal.LoadConversationMessages(cid)
		if err != nil {
			return err
		}
		compView := loadActiveCompactionView(st.Journal.WorkingSet(), cid)
		indexed := toIndexedMessages(st.Journal, cid, rawMsgs)

		resPayload, resEncoded, err := rtcontext.ExecuteRecall(rtcontext.RecallExecutionEnv{
			ConversationID: cid,
			ArtifactsDir:   artifactsDir,
			Journal:        st.Journal,
			RawMessages:    rawMsgs,
			Indexed:        indexed,
			CompactionView: compView,
			BudgetBytes:    effectiveBudget,
		}, args)
		if err != nil {
			return err
		}
		payload = resPayload
		encoded = resEncoded
		return nil
	})
	if err != nil {
		return rtcontext.RecallFormattedReceipt{}, err
	}

	if args.Mode == rtcontext.RecallModeSlice {
		resPayload, resEncoded, err := rtcontext.FinalizeRecallSlice(slicePlan, artifactsDir, effectiveBudget)
		if err != nil {
			return rtcontext.RecallFormattedReceipt{}, err
		}
		payload = resPayload
		encoded = resEncoded
	}

	ev, err := tools.StoreEvidence(artifactsDir, core.SessionID(), callRef, payload)
	if err != nil {
		return rtcontext.RecallFormattedReceipt{}, err
	}
	return rtcontext.RecallFormattedReceipt{
		Content:  encoded,
		Payload:  payload,
		Evidence: ev,
	}, nil
}
