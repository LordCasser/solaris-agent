package collaboration

import (
	"context"
	"fmt"
	"strings"

	"github.com/LordCasser/solaris-agent/go/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/internal/errors"
	"github.com/LordCasser/solaris-agent/go/internal/records"
	"github.com/LordCasser/solaris-agent/go/internal/runtime/host"
	"github.com/LordCasser/solaris-agent/go/internal/runtime/sideband"
	"github.com/LordCasser/solaris-agent/go/internal/util"
)

var askArgumentKeys = []string{
	"targetId",
	"question",
	"model",
	"effort",
}

// AskArgs holds validated arguments for the built-in `conversation_ask` read-only sideband tool.
type AskArgs struct {
	TargetID string
	Question string
	Model    string
	Effort   string
}

// AskResult is the structured JSON result returned by `conversation_ask`.
type AskResult struct {
	TargetID     string `json:"targetId"`
	Answer       string `json:"answer"`
	SnapshotSeq  uint64 `json:"snapshotSeq"`
	RequestRef   string `json:"requestRef,omitempty"`
	TargetClosed bool   `json:"targetClosed,omitzero"`
}

// ParseAskArgs validates `conversation_ask` arguments (`targetId`, `question`, optional `model`/`effort`).
func ParseAskArgs(raw any) (AskArgs, error) {
	obj, ok := raw.(map[string]any)
	if !ok || obj == nil {
		return AskArgs{}, errors.NewService("invalid-arguments", 400, "", nil)
	}
	if err := util.OnlyKeys(obj, askArgumentKeys, "invalid-arguments"); err != nil {
		return AskArgs{}, err
	}

	rawTarget, ok := obj["targetId"].(string)
	if !ok || strings.TrimSpace(rawTarget) == "" {
		return AskArgs{}, errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "targetId"})
	}
	rawQuestion, ok := obj["question"].(string)
	if !ok || strings.TrimSpace(rawQuestion) == "" {
		return AskArgs{}, errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "question"})
	}

	args := AskArgs{
		TargetID: strings.TrimSpace(rawTarget),
		Question: strings.TrimSpace(rawQuestion),
	}

	if rawModel, exists := obj["model"]; exists && rawModel != nil {
		s, ok := rawModel.(string)
		if !ok || len(s) == 0 {
			return AskArgs{}, errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "model"})
		}
		// Never trim model string.
		args.Model = s
	}

	if rawEffort, exists := obj["effort"]; exists && rawEffort != nil {
		s, ok := rawEffort.(string)
		if !ok || len(s) == 0 {
			return AskArgs{}, errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "effort"})
		}
		args.Effort = s
	}

	return args, nil
}

// ExecuteAsk executes read-only `conversation_ask` via L4.3 `sideband.RunSideband`:
//   - Self-target -> `400 self-target-forbidden`;
//   - Missing target -> `404 conversation-not-found`;
//   - Acquires explicit-only wait edge via `wg.AcquireAsk` (or adopts `preAcquiredLease`), allowing a
//     delegated child to read-only ask its delegator without false deadlock while still preventing
//     explicit ask/observe cycles (`409 deadlock-detected`);
//   - Passes `AllowClosed: true` to `sideband.RunSideband` so permanently closed conversations remain
//     read-only consultable;
//   - On non-closed targets, records native `role: "event"` (`conversation_consulted`) via
//     `SidebandCommit.RecordEvent` after re-verifying the live target is not closed/closing;
//   - On closed targets, performs ZERO history writeback (`OnComplete: nil`).
func ExecuteAsk(
	ctx context.Context,
	core *host.SessionCore,
	wg *DependencyWaitGraph,
	callerID string,
	args AskArgs,
	preAcquiredLease *WaitLease,
) (AskResult, error) {
	if core == nil {
		if preAcquiredLease != nil {
			preAcquiredLease.Release()
		}
		return AskResult{}, errors.NewService("session-closed", 503, "", nil)
	}
	if ctx == nil {
		ctx = context.Background()
	}

	if args.TargetID == callerID {
		if preAcquiredLease != nil {
			preAcquiredLease.Release()
		}
		return AskResult{}, errors.NewService("self-target-forbidden", 400, "", map[string]any{
			"conversationId": args.TargetID,
		})
	}

	var targetWasClosed bool
	err := core.WithState(ctx, func(st *host.SessionState) error {
		target := st.GetConversation(args.TargetID)
		if target == nil {
			return errors.NewService("conversation-not-found", 404, "", map[string]any{
				"conversationId": args.TargetID,
			})
		}
		targetWasClosed = st.IsConvRecordClosedOrClosing(args.TargetID, target)
		return nil
	})
	if err != nil {
		if preAcquiredLease != nil {
			preAcquiredLease.Release()
		}
		return AskResult{}, err
	}

	lease := preAcquiredLease
	if lease == nil && wg != nil {
		var acqErr error
		lease, acqErr = wg.AcquireAsk(callerID, args.TargetID)
		if acqErr != nil {
			return AskResult{}, acqErr
		}
	}
	if lease != nil {
		defer lease.Release()
	}

	prompt := fmt.Sprintf(
		"<peer_consultation from=%q>\n"+
			"Answer the following read-only question using your current conversation context. "+
			"Do not invoke tools. Be concise and factual.\n\n"+
			"Question: %s\n"+
			"</peer_consultation>",
		callerID,
		args.Question,
	)

	var effortOverride definitions.Override[string]
	if args.Effort != "" {
		effortOverride = definitions.Set(args.Effort)
	}

	var onComplete func(ctx context.Context, output sideband.SidebandOutput, commit *sideband.SidebandCommit) error
	if !targetWasClosed {
		onComplete = func(cbCtx context.Context, output sideband.SidebandOutput, commit *sideband.SidebandCommit) error {
			// Re-verify live target is still neither closed nor closing before recording trace.
			var stillOpen bool
			if err := core.WithState(cbCtx, func(st *host.SessionState) error {
				live := st.GetConversation(args.TargetID)
				if live != nil && !st.IsConvRecordClosedOrClosing(args.TargetID, live) {
					stillOpen = true
				}
				return nil
			}); err != nil {
				return nil
			}
			if !stillOpen {
				return nil
			}

			contentBytes, err := util.MarshalNoEscape(map[string]any{
				"fromConversationId": callerID,
				"question":           args.Question,
				"answer":             output.Text,
				"answeredBy":         args.TargetID,
			})
			if err != nil {
				return err
			}
			return commit.RecordEvent(records.RuntimeEventSpec{
				Event:   records.EventConversationConsulted,
				Content: string(contentBytes),
				Meta: map[string]any{
					"fromConversationId": callerID,
					"answeredBy":         args.TargetID,
					"snapshotSeq":        commit.SnapshotSeq(),
				},
			})
		}
	}

	sbRes, err := sideband.RunSideband(ctx, core, sideband.SidebandOptions{
		ConversationID: args.TargetID,
		Purpose:        "sideband",
		Prompt:         prompt,
		Model:          args.Model,
		Effort:         effortOverride,
		ToolsMode:      definitions.SidebandToolsDisabled,
		AllowClosed:    true,
		OnComplete:     onComplete,
	})
	if err != nil {
		return AskResult{}, err
	}

	return AskResult{
		TargetID:     args.TargetID,
		Answer:       sbRes.Output.Text,
		SnapshotSeq:  sbRes.Output.SnapshotSeq,
		RequestRef:   sbRes.RequestRef,
		TargetClosed: targetWasClosed,
	}, nil
}
