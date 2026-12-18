package errorpolicy

import (
	"encoding/json"
	stderrors "errors"
	"testing"
	"time"

	"github.com/LordCasser/solaris-agent/go/v2/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
)

func TestValidateModelErrorPolicy(t *testing.T) {
	// nil & zero value normalize to Default.
	p, err := ValidateModelErrorPolicy(nil)
	if err != nil || p.Mode != ModelErrorPolicyModeDefault || p.CustomFn != nil || !p.IsDefault() {
		t.Fatalf("nil policy: got (%+v, %v)", p, err)
	}
	p, err = ValidateModelErrorPolicy(&ModelErrorPolicy{})
	if err != nil || p.Mode != ModelErrorPolicyModeDefault || !p.IsDefault() {
		t.Fatalf("zero policy: got (%+v, %v)", p, err)
	}

	// Empty Mode with non-nil CustomFn normalizes to Custom.
	fn := func(ModelErrorContext) (ModelErrorDecision, error) { return DefaultErrorDecision(), nil }
	p, err = ValidateModelErrorPolicy(&ModelErrorPolicy{CustomFn: fn})
	if err != nil || p.Mode != ModelErrorPolicyModeCustom || p.CustomFn == nil || p.IsDefault() {
		t.Fatalf("implicit custom policy: got (%+v, %v)", p, err)
	}

	// Explicit Default and Custom.
	defPol := DefaultModelErrorPolicy()
	p, err = ValidateModelErrorPolicy(&defPol)
	if err != nil || p.Mode != ModelErrorPolicyModeDefault {
		t.Fatalf("explicit default policy: got (%+v, %v)", p, err)
	}
	custPol := CustomModelErrorPolicy(fn)
	p, err = ValidateModelErrorPolicy(&custPol)
	if err != nil || p.Mode != ModelErrorPolicyModeCustom {
		t.Fatalf("explicit custom policy: got (%+v, %v)", p, err)
	}

	// Invalid combinations -> 400 invalid-server-config { field: "modelErrorPolicy" }.
	invalids := []*ModelErrorPolicy{
		{Mode: ModelErrorPolicyModeDefault, CustomFn: fn},
		{Mode: ModelErrorPolicyModeCustom, CustomFn: nil},
		{Mode: ModelErrorPolicyMode("unknown")},
		{Mode: ModelErrorPolicyMode("unknown"), CustomFn: fn},
	}
	for i, inv := range invalids {
		_, err := ValidateModelErrorPolicy(inv)
		se, ok := errors.AsServiceError(err)
		if !ok || se.Code != "invalid-server-config" || se.Status != 400 || se.Details["field"] != "modelErrorPolicy" {
			t.Fatalf("case %d: expected 400 invalid-server-config {field: modelErrorPolicy}, got %#v", i, err)
		}
	}
}

func TestModelErrorDecisionBuildersAndNegativeSubMSDuration(t *testing.T) {
	d := RetryErrorDecision().WithDelay(250 * time.Millisecond)
	if d.Action != ModelErrorActionRetry || d.DelayMS == nil || *d.DelayMS != 250 {
		t.Fatalf("unexpected 250ms decision: %+v", d)
	}

	dZero := RetryErrorDecision().WithDelay(0)
	if dZero.DelayMS == nil || *dZero.DelayMS != 0 {
		t.Fatalf("unexpected 0ms decision: %+v", dZero)
	}

	// Negative sub-millisecond duration MUST stay negative (-1) so Evaluate fails closed!
	dNegSub := RetryErrorDecision().WithDelay(-500 * time.Microsecond)
	if dNegSub.DelayMS == nil || *dNegSub.DelayMS >= 0 {
		t.Fatalf("negative sub-ms duration must preserve negative DelayMS, got %+v", dNegSub)
	}

	// Evaluate must reject negative sub-ms duration as 400 invalid-model-error-policy { reason: "invalid-decision" }.
	res := Evaluate(EvaluateInput{
		Policy: CustomModelErrorPolicy(func(ModelErrorContext) (ModelErrorDecision, error) {
			return RetryErrorDecision().WithDelay(-500 * time.Microsecond), nil
		}),
		RetryPolicy:        definitions.ResolveModelRetry(nil),
		Purpose:            ModelErrorPurposeTurn,
		AttemptNumber:      1,
		HasModelCallBudget: true,
		Error:              errors.NewModel("model-error", false, "", nil),
	})
	if res.Kind != OutcomePolicyError || res.PolicyErr == nil ||
		res.PolicyErr.Code != "invalid-model-error-policy" || res.PolicyErr.Status != 400 ||
		res.PolicyErr.Details["reason"] != "invalid-decision" {
		t.Fatalf("expected invalid-decision for -500us duration, got %+v", res)
	}
}

func TestModelErrorSnapshotAccessorsAndDeepCloneIsolation(t *testing.T) {
	// Zero snapshot is 100% nil-safe.
	var empty ModelErrorSnapshot
	if empty.UpstreamType() != "" || empty.UpstreamCode() != "" || empty.UpstreamMessage() != "" ||
		empty.TransportSource() != "" || empty.InvalidStreamReason() != "" {
		t.Fatalf("zero snapshot accessors must return empty strings")
	}
	if _, ok := empty.HTTPStatus(); ok {
		t.Fatal("zero snapshot HTTPStatus must return (0, false)")
	}

	// Unstripped custom Details + Raw fallback HTTPStatus precedence.
	rawStatus := 524
	me := errors.NewModel("transport", true, "custom message", map[string]any{
		"transport": map[string]any{"source": "http-response-5xx", "status": uint64(502)},
		"upstream":  map[string]any{"type": "bad_gateway", "code": "gw_502", "message": "upstream boom"},
		"vendorTag": "custom-unstripped",
	}).WithRetryAfterMS(1500).WithRaw(&errors.UpstreamRawError{
		HTTPStatus: &rawStatus,
		RequestID:  "req-abc",
		JSON:       map[string]any{"metadata": map[string]any{"provider": "Bedrock"}},
	})

	snap := BuildModelErrorSnapshot(me)
	if snap.Code != "transport" || snap.Message != "custom message" || !snap.Retryable || snap.RetryAfterMS != 1500 {
		t.Fatalf("unexpected snapshot core fields: %+v", snap)
	}
	if snap.Details["vendorTag"] != "custom-unstripped" {
		t.Fatalf("snapshot Details must remain unstripped, got %#v", snap.Details)
	}
	if snap.UpstreamType() != "bad_gateway" || snap.UpstreamCode() != "gw_502" || snap.UpstreamMessage() != "upstream boom" || snap.TransportSource() != "http-response-5xx" {
		t.Fatalf("unexpected snapshot upstream/transport accessors: type=%q code=%q msg=%q src=%q",
			snap.UpstreamType(), snap.UpstreamCode(), snap.UpstreamMessage(), snap.TransportSource())
	}
	if st, ok := snap.HTTPStatus(); !ok || st != 502 {
		t.Fatalf("HTTPStatus = (%d, %v), want (502, true) from Details.transport.status", st, ok)
	}

	// Details["status"] takes precedence over transport.status and Raw.HTTPStatus.
	meTopStatus := errors.NewModel("rate-limit", true, "", map[string]any{
		"status": json.Number("429"),
	}).WithRaw(&errors.UpstreamRawError{HTTPStatus: &rawStatus})
	if st, ok := BuildModelErrorSnapshot(meTopStatus).HTTPStatus(); !ok || st != 429 {
		t.Fatalf("expected Details.status 429 precedence, got (%d, %v)", st, ok)
	}

	// Raw.HTTPStatus fallback when Details has no status.
	meRawOnly := errors.InvalidStreamError("malformed-json").WithRaw(&errors.UpstreamRawError{HTTPStatus: &rawStatus})
	snapRaw := BuildModelErrorSnapshot(meRawOnly)
	if snapRaw.InvalidStreamReason() != "malformed-json" {
		t.Fatalf("InvalidStreamReason = %q, want malformed-json", snapRaw.InvalidStreamReason())
	}
	if st, ok := snapRaw.HTTPStatus(); !ok || st != 524 {
		t.Fatalf("expected Raw.HTTPStatus fallback 524, got (%d, %v)", st, ok)
	}

	// Mutating snapshot does not mutate original ModelError.
	snap.Details["vendorTag"] = "mutated"
	snap.Raw.JSON.(map[string]any)["metadata"].(map[string]any)["provider"] = "mutated"
	if me.Details["vendorTag"] != "custom-unstripped" || me.Raw.JSON.(map[string]any)["metadata"].(map[string]any)["provider"] != "Bedrock" {
		t.Fatal("mutating ModelErrorSnapshot leaked into original ModelError")
	}

	// Mislabelled retryable=true on non-retryable code reports Retryable=false (4-code closed check).
	fakeRetryable := errors.NewModel("model-error", true, "fake", nil)
	if BuildModelErrorSnapshot(fakeRetryable).Retryable {
		t.Fatal("ModelErrorSnapshot.Retryable must reflect built-in 4-code retryability")
	}
}

func TestEvaluateDecisionValidationClampingAndHardCeilings(t *testing.T) {
	retryPol := definitions.ResolvedModelRetry{
		MaxAttempts:      3,
		InitialDelayMS:   500,
		MaxDelayMS:       1_000,
		RetryOnMidStream: false,
	}

	// 1. Default reuses exact defaultDecision.DelayMS without re-rolling jitter.
	var seenDefaultDelay uint64
	res := Evaluate(EvaluateInput{
		Policy: CustomModelErrorPolicy(func(ctx ModelErrorContext) (ModelErrorDecision, error) {
			seenDefaultDelay = ctx.DefaultDecision.DelayMS
			if ctx.DefaultDecision.Action != ModelErrorActionRetry {
				t.Errorf("expected defaultDecision=retry, got %+v", ctx.DefaultDecision)
			}
			return DefaultErrorDecision(), nil
		}),
		RetryPolicy:        retryPol,
		Purpose:            ModelErrorPurposeTurn,
		AttemptNumber:      1,
		HasModelCallBudget: true,
		Error:              errors.NewModel("transport", true, "", nil),
	})
	if res.Kind != OutcomeRetry || res.DelayMS != seenDefaultDelay {
		t.Fatalf("expected exact DelayMS reuse (%d), got %+v", seenDefaultDelay, res)
	}

	// 2. Retry with nil DelayMS when defaultDecision was Retry also reuses defaultDecision.DelayMS.
	res = Evaluate(EvaluateInput{
		Policy: CustomModelErrorPolicy(func(ctx ModelErrorContext) (ModelErrorDecision, error) {
			seenDefaultDelay = ctx.DefaultDecision.DelayMS
			return RetryErrorDecision(), nil
		}),
		RetryPolicy:        retryPol,
		Purpose:            ModelErrorPurposeTurn,
		AttemptNumber:      1,
		HasModelCallBudget: true,
		Error:              errors.NewModel("transport", true, "", nil),
	})
	if res.Kind != OutcomeRetry || res.DelayMS != seenDefaultDelay {
		t.Fatalf("expected Retry(nil) to reuse defaultDecision.DelayMS (%d), got %+v", seenDefaultDelay, res)
	}

	// 3. Explicit DelayMS > MaxDelayMS clamps cleanly to MaxDelayMS.
	res = Evaluate(EvaluateInput{
		Policy: CustomModelErrorPolicy(func(ModelErrorContext) (ModelErrorDecision, error) {
			return RetryErrorDecision().WithDelayMS(999_999), nil
		}),
		RetryPolicy:        retryPol,
		Purpose:            ModelErrorPurposeTurn,
		AttemptNumber:      1,
		HasModelCallBudget: true,
		Error:              errors.NewModel("model-error", false, "", nil),
	})
	if res.Kind != OutcomeRetry || res.DelayMS != 1_000 {
		t.Fatalf("expected DelayMS clamped to 1000, got %+v", res)
	}

	// 4. Invalid decisions: empty Action, unknown Action, DelayMS on non-Retry, negative DelayMS.
	badDecisions := []ModelErrorDecision{
		{},
		{Action: ModelErrorAction("bogus")},
		DefaultErrorDecision().WithDelayMS(10),
		FailErrorDecision().WithDelayMS(0),
		CompactAndRetryErrorDecision().WithDelayMS(5),
		RetryErrorDecision().WithDelayMS(-1),
	}
	for i, bd := range badDecisions {
		r := Evaluate(EvaluateInput{
			Policy: CustomModelErrorPolicy(func(ModelErrorContext) (ModelErrorDecision, error) {
				return bd, nil
			}),
			RetryPolicy:        retryPol,
			Purpose:            ModelErrorPurposeTurn,
			AttemptNumber:      1,
			HasModelCallBudget: true,
			Error:              errors.NewModel("model-error", false, "", nil),
		})
		if r.Kind != OutcomePolicyError || r.PolicyErr == nil || r.PolicyErr.Details["reason"] != "invalid-decision" {
			t.Fatalf("bad decision #%d (%+v): expected invalid-decision, got %+v", i, bd, r)
		}
	}

	// 5. Panic and Go error both fail closed with callback-threw.
	for _, tc := range []struct {
		name string
		fn   ModelErrorPolicyFn
	}{
		{"panic", func(ModelErrorContext) (ModelErrorDecision, error) { panic("boom") }},
		{"error", func(ModelErrorContext) (ModelErrorDecision, error) { return FailErrorDecision(), stderrors.New("err") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := Evaluate(EvaluateInput{
				Policy:             CustomModelErrorPolicy(tc.fn),
				RetryPolicy:        retryPol,
				Purpose:            ModelErrorPurposeTurn,
				AttemptNumber:      1,
				HasModelCallBudget: true,
				Error:              errors.NewModel("transport", true, "", nil),
			})
			if r.Kind != OutcomePolicyError || r.PolicyErr == nil ||
				r.PolicyErr.Code != "invalid-model-error-policy" || r.PolicyErr.Status != 400 ||
				r.PolicyErr.Details["reason"] != "callback-threw" {
				t.Fatalf("%s: expected callback-threw, got %+v", tc.name, r)
			}
		})
	}

	// 6. Hard ceilings cannot be bypassed by Retry.
	alwaysRetry := CustomModelErrorPolicy(func(ModelErrorContext) (ModelErrorDecision, error) {
		return RetryErrorDecision().WithDelayMS(10), nil
	})
	// 6a. AttemptNumber >= MaxAttempts.
	if r := Evaluate(EvaluateInput{
		Policy: alwaysRetry, RetryPolicy: retryPol, Purpose: ModelErrorPurposeTurn,
		AttemptNumber: 3, HasModelCallBudget: true, Error: errors.NewModel("transport", true, "", nil),
	}); r.Kind != OutcomeFail {
		t.Fatalf("expected OutcomeFail at maxAttempts, got %+v", r)
	}
	// 6b. HadDelta && !RetryOnMidStream.
	if r := Evaluate(EvaluateInput{
		Policy: alwaysRetry, RetryPolicy: retryPol, Purpose: ModelErrorPurposeTurn,
		AttemptNumber: 1, HadDelta: true, HasModelCallBudget: true, Error: errors.NewModel("transport", true, "", nil),
	}); r.Kind != OutcomeFail {
		t.Fatalf("expected OutcomeFail on mid-stream guard, got %+v", r)
	}
	// 6c. !HasModelCallBudget.
	if r := Evaluate(EvaluateInput{
		Policy: alwaysRetry, RetryPolicy: retryPol, Purpose: ModelErrorPurposeTurn,
		AttemptNumber: 1, HasModelCallBudget: false, Error: errors.NewModel("transport", true, "", nil),
	}); r.Kind != OutcomeFail {
		t.Fatalf("expected OutcomeFail without model call budget, got %+v", r)
	}
	// 6d. TurnDuration remaining <= 0 -> OutcomeTurnDurationExceeded; 0 < rem <= delay -> OutcomeFail; rem > delay -> OutcomeRetry.
	if r := Evaluate(EvaluateInput{
		Policy: alwaysRetry, RetryPolicy: retryPol, Purpose: ModelErrorPurposeTurn,
		AttemptNumber: 1, HasModelCallBudget: true,
		RemainingTurnFn: func() (time.Duration, bool) { return 0, true },
		Error:           errors.NewModel("transport", true, "", nil),
	}); r.Kind != OutcomeTurnDurationExceeded {
		t.Fatalf("expected OutcomeTurnDurationExceeded at rem<=0, got %+v", r)
	}
	if r := Evaluate(EvaluateInput{
		Policy: alwaysRetry, RetryPolicy: retryPol, Purpose: ModelErrorPurposeTurn,
		AttemptNumber: 1, HasModelCallBudget: true,
		RemainingTurnFn: func() (time.Duration, bool) { return 10 * time.Millisecond, true },
		Error:           errors.NewModel("transport", true, "", nil),
	}); r.Kind != OutcomeFail {
		t.Fatalf("expected OutcomeFail when rem <= delayMS, got %+v", r)
	}
	if r := Evaluate(EvaluateInput{
		Policy: alwaysRetry, RetryPolicy: retryPol, Purpose: ModelErrorPurposeTurn,
		AttemptNumber: 1, HasModelCallBudget: true,
		RemainingTurnFn: func() (time.Duration, bool) { return 25 * time.Millisecond, true },
		Error:           errors.NewModel("transport", true, "", nil),
	}); r.Kind != OutcomeRetry || r.DelayMS != 10 {
		t.Fatalf("expected OutcomeRetry(10ms) when rem > delayMS, got %+v", r)
	}

	// 7. CompactAndRetry 4-part structural guard degrades to OutcomeFail when any prerequisite unmet.
	alwaysCompact := CustomModelErrorPolicy(func(ModelErrorContext) (ModelErrorDecision, error) {
		return CompactAndRetryErrorDecision(), nil
	})
	if r := Evaluate(EvaluateInput{
		Policy: alwaysCompact, RetryPolicy: retryPol, Purpose: ModelErrorPurposeSideband,
		AttemptNumber: 1, CompactionEnabled: true, HasModelCallBudget: true,
		Error: errors.NewModel("invalid-request", false, "", nil),
	}); r.Kind != OutcomeFail {
		t.Fatalf("expected non-turn compact_and_retry to degrade to fail, got %+v", r)
	}
	if r := Evaluate(EvaluateInput{
		Policy: alwaysCompact, RetryPolicy: retryPol, Purpose: ModelErrorPurposeTurn,
		AttemptNumber: 1, OverflowCompacted: true, CompactionEnabled: true, HasModelCallBudget: true,
		Error: errors.NewModel("invalid-request", false, "", nil),
	}); r.Kind != OutcomeFail {
		t.Fatalf("expected already-compacted compact_and_retry to degrade to fail, got %+v", r)
	}
	if r := Evaluate(EvaluateInput{
		Policy: alwaysCompact, RetryPolicy: retryPol, Purpose: ModelErrorPurposeTurn,
		AttemptNumber: 1, CompactionEnabled: false, HasModelCallBudget: true,
		Error: errors.NewModel("invalid-request", false, "", nil),
	}); r.Kind != OutcomeFail {
		t.Fatalf("expected disabled compaction compact_and_retry to degrade to fail, got %+v", r)
	}
	if r := Evaluate(EvaluateInput{
		Policy: alwaysCompact, RetryPolicy: retryPol, Purpose: ModelErrorPurposeTurn,
		AttemptNumber: 1, CompactionEnabled: true, HasModelCallBudget: false,
		Error: errors.NewModel("invalid-request", false, "", nil),
	}); r.Kind != OutcomeFail {
		t.Fatalf("expected no-budget compact_and_retry to degrade to fail, got %+v", r)
	}
	if r := Evaluate(EvaluateInput{
		Policy: alwaysCompact, RetryPolicy: retryPol, Purpose: ModelErrorPurposeTurn,
		AttemptNumber: 1, CompactionEnabled: true, HasModelCallBudget: true,
		Error: errors.NewModel("invalid-request", false, "", nil),
	}); r.Kind != OutcomeCompactAndRetry {
		t.Fatalf("expected valid compact_and_retry to succeed, got %+v", r)
	}
}
