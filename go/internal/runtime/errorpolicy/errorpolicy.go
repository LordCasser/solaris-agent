// Package errorpolicy implements Solaris Go SDK's unified runtime model error handling
// policy (`AgentServerOptions.ModelErrorPolicy`, Layer 4, subRank 0).
//
// Imports only Go stdlib, L0 (internal/errors, internal/util), and L1 (internal/definitions),
// allowing L4 host, sideband, execution, L5 server, and the root facade to share one single
// pure decision evaluator and backoff calculator with zero upward dependencies.
package errorpolicy

import (
	"cmp"
	"math"
	"math/rand/v2"
	"time"

	"github.com/LordCasser/solaris-agent/go/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/internal/errors"
	"github.com/LordCasser/solaris-agent/go/internal/util"
)

// ModelErrorPolicyMode selects how runtime classified ModelErrors are decided.
type ModelErrorPolicyMode string

const (
	ModelErrorPolicyModeDefault ModelErrorPolicyMode = "default"
	ModelErrorPolicyModeCustom  ModelErrorPolicyMode = "custom"
)

// ModelErrorAction is the closed decision action used by DefaultModelErrorDecision
// and custom ModelErrorPolicyFn callbacks.
type ModelErrorAction string

const (
	ModelErrorActionDefault         ModelErrorAction = "default"
	ModelErrorActionRetry           ModelErrorAction = "retry"
	ModelErrorActionCompactAndRetry ModelErrorAction = "compact_and_retry"
	ModelErrorActionFail            ModelErrorAction = "fail"
)

// ModelErrorPurpose identifies which of the 5 sampling purposes encountered the ModelError.
type ModelErrorPurpose string

const (
	ModelErrorPurposeTurn       ModelErrorPurpose = "turn"
	ModelErrorPurposeSideband   ModelErrorPurpose = "sideband"
	ModelErrorPurposeProbe      ModelErrorPurpose = "probe"
	ModelErrorPurposeCompaction ModelErrorPurpose = "compaction"
	ModelErrorPurposeRecall     ModelErrorPurpose = "recall"
)

// ModelProtocol identifies the effective wire protocol of the failed sampling attempt.
type ModelProtocol string

const (
	ModelProtocolChatCompletions   ModelProtocol = "chat-completions"
	ModelProtocolOpenAIResponses   ModelProtocol = "openai-responses"
	ModelProtocolAnthropicMessages ModelProtocol = "anthropic-messages"
)

// DefaultModelErrorDecision is the SDK's precomputed built-in decision
// (`ModelErrorActionRetry`, `ModelErrorActionCompactAndRetry`, or `ModelErrorActionFail`).
type DefaultModelErrorDecision struct {
	Action  ModelErrorAction
	DelayMS uint64
}

// ModelErrorDecision is the closed decision returned by a custom ModelErrorPolicyFn.
type ModelErrorDecision struct {
	Action  ModelErrorAction
	DelayMS *int64
}

// DefaultErrorDecision adopts the SDK's precomputed DefaultDecision verbatim
// (reusing DefaultDecision.DelayMS without re-rolling backoff jitter).
func DefaultErrorDecision() ModelErrorDecision {
	return ModelErrorDecision{Action: ModelErrorActionDefault}
}

// RetryErrorDecision requests an in-step retry on the same frozen request.
func RetryErrorDecision() ModelErrorDecision {
	return ModelErrorDecision{Action: ModelErrorActionRetry}
}

// CompactAndRetryErrorDecision requests a single BlockingCompact followed by rebuilding
// a fresh frozen request (valid only on turn sampling when structural prerequisites hold;
// otherwise degrades deterministically to fail).
func CompactAndRetryErrorDecision() ModelErrorDecision {
	return ModelErrorDecision{Action: ModelErrorActionCompactAndRetry}
}

// FailErrorDecision terminates retries immediately and surfaces the original ModelError.
func FailErrorDecision() ModelErrorDecision {
	return ModelErrorDecision{Action: ModelErrorActionFail}
}

// WithDelayMS sets an explicit retry delay in milliseconds on a retry decision.
// Valid non-negative values are clamped at runtime to retryPolicy.MaxDelayMS; negative
// values or attaching a delay to a non-retry action fail closed with `invalid-decision`.
func (d ModelErrorDecision) WithDelayMS(ms int64) ModelErrorDecision {
	v := ms
	d.DelayMS = &v
	return d
}

// WithDelay sets an explicit retry delay from a time.Duration.
// Negative durations — including negative sub-millisecond durations such as -500us —
// store a negative millisecond value so runtime validation fails closed as `invalid-decision`.
func (d ModelErrorDecision) WithDelay(delay time.Duration) ModelErrorDecision {
	ms := delay.Milliseconds()
	if delay < 0 && ms == 0 {
		ms = -1
	}
	return d.WithDelayMS(ms)
}

// ModelErrorSnapshot is an isolated, unstripped deep-cloned view of the failed ModelError
// delivered to ModelErrorPolicyFn. Details is NOT stripped by PublicDiagnostics, preserving
// custom Protocol metadata alongside wire diagnostics, and Raw carries the orthogonal
// UpstreamRawError snapshot when available.
type ModelErrorSnapshot struct {
	Code         string
	Message      string
	Retryable    bool
	RetryAfterMS int64
	Details      map[string]any
	Raw          *errors.UpstreamRawError
}

// UpstreamType returns Details["upstream"]["type"] as a string, or "" when absent.
func (s ModelErrorSnapshot) UpstreamType() string {
	up, ok := s.Details["upstream"].(map[string]any)
	if !ok || up == nil {
		return ""
	}
	v, _ := up["type"].(string)
	return v
}

// UpstreamCode returns Details["upstream"]["code"] as a string, or "" when absent.
func (s ModelErrorSnapshot) UpstreamCode() string {
	up, ok := s.Details["upstream"].(map[string]any)
	if !ok || up == nil {
		return ""
	}
	v, _ := up["code"].(string)
	return v
}

// UpstreamMessage returns Details["upstream"]["message"] as a string, or "" when absent.
func (s ModelErrorSnapshot) UpstreamMessage() string {
	up, ok := s.Details["upstream"].(map[string]any)
	if !ok || up == nil {
		return ""
	}
	v, _ := up["message"].(string)
	return v
}

// HTTPStatus extracts an HTTP status code checking Details["status"] first, then
// Details["transport"]["status"], then Raw.HTTPStatus.
func (s ModelErrorSnapshot) HTTPStatus() (int, bool) {
	if s.Details != nil {
		if st, ok := parseHTTPStatusValue(s.Details["status"]); ok {
			return st, true
		}
		if tr, ok := s.Details["transport"].(map[string]any); ok && tr != nil {
			if st, ok := parseHTTPStatusValue(tr["status"]); ok {
				return st, true
			}
		}
	}
	if s.Raw != nil && s.Raw.HTTPStatus != nil {
		return *s.Raw.HTTPStatus, true
	}
	return 0, false
}

// TransportSource returns Details["transport"]["source"] as a string, or "" when absent.
func (s ModelErrorSnapshot) TransportSource() string {
	tr, ok := s.Details["transport"].(map[string]any)
	if !ok || tr == nil {
		return ""
	}
	v, _ := tr["source"].(string)
	return v
}

// InvalidStreamReason returns Details["reason"] as a string, or "" when absent.
func (s ModelErrorSnapshot) InvalidStreamReason() string {
	if s.Details == nil {
		return ""
	}
	v, _ := s.Details["reason"].(string)
	return v
}

func parseHTTPStatusValue(v any) (int, bool) {
	n, ok := util.ParseSafeNonNegInt(v)
	if !ok || n < 100 || n > 599 {
		return 0, false
	}
	return int(n), true
}

// ModelErrorContext is the read-only, secret-free, isolated context passed to ModelErrorPolicyFn.
type ModelErrorContext struct {
	SessionID           string
	ConversationID      string
	TurnID              string
	ProfileID           string
	Purpose             ModelErrorPurpose
	RequestRef          string
	Model               string
	ProviderID          string
	Protocol            ModelProtocol
	AttemptNumber       int
	MaxAttempts         int
	HadDelta            bool
	RetryOnMidStream    bool
	OverflowCompacted   bool
	CompactionAvailable bool
	Error               ModelErrorSnapshot
	DefaultDecision     DefaultModelErrorDecision
}

// ModelErrorPolicyFn is the synchronous custom model error policy callback invoked strictly
// outside SessionCore.mu and all internal locks, protected by defer recover() and fail-closed
// decision validation.
type ModelErrorPolicyFn func(ctx ModelErrorContext) (ModelErrorDecision, error)

// ModelErrorPolicy configures server-level runtime handling of classified ModelErrors.
// Its zero value behaves identically to ModelErrorPolicyModeDefault.
type ModelErrorPolicy struct {
	Mode     ModelErrorPolicyMode
	CustomFn ModelErrorPolicyFn
}

// DefaultModelErrorPolicy returns the canonical built-in model error policy.
func DefaultModelErrorPolicy() ModelErrorPolicy {
	return ModelErrorPolicy{Mode: ModelErrorPolicyModeDefault}
}

// CustomModelErrorPolicy wraps fn into a custom ModelErrorPolicy.
func CustomModelErrorPolicy(fn ModelErrorPolicyFn) ModelErrorPolicy {
	return ModelErrorPolicy{Mode: ModelErrorPolicyModeCustom, CustomFn: fn}
}

// IsDefault reports whether p resolves to the built-in zero-overhead default mode.
func (p ModelErrorPolicy) IsDefault() bool {
	if p.Mode == "" {
		return p.CustomFn == nil
	}
	return p.Mode == ModelErrorPolicyModeDefault
}

// ValidateModelErrorPolicy validates AgentServerOptions.ModelErrorPolicy during server assembly
// (`400 invalid-server-config { field: "modelErrorPolicy" }` on invalid combinations).
// A nil pointer or zero struct normalizes to ModelErrorPolicyModeDefault; an empty Mode with
// a non-nil CustomFn normalizes to ModelErrorPolicyModeCustom.
func ValidateModelErrorPolicy(policy *ModelErrorPolicy) (ModelErrorPolicy, error) {
	if policy == nil {
		return DefaultModelErrorPolicy(), nil
	}
	mode := policy.Mode
	if mode == "" {
		if policy.CustomFn != nil {
			mode = ModelErrorPolicyModeCustom
		} else {
			mode = ModelErrorPolicyModeDefault
		}
	}
	switch mode {
	case ModelErrorPolicyModeDefault:
		if policy.CustomFn != nil {
			return ModelErrorPolicy{}, errors.NewService("invalid-server-config", 400, "", map[string]any{"field": "modelErrorPolicy"})
		}
		return ModelErrorPolicy{Mode: ModelErrorPolicyModeDefault}, nil
	case ModelErrorPolicyModeCustom:
		if policy.CustomFn == nil {
			return ModelErrorPolicy{}, errors.NewService("invalid-server-config", 400, "", map[string]any{"field": "modelErrorPolicy"})
		}
		return ModelErrorPolicy{Mode: ModelErrorPolicyModeCustom, CustomFn: policy.CustomFn}, nil
	default:
		return ModelErrorPolicy{}, errors.NewService("invalid-server-config", 400, "", map[string]any{"field": "modelErrorPolicy"})
	}
}

// IsBuiltinRetryable reports whether err is a retryable *errors.ModelError in the closed
// 4-code built-in retryable model failure set.
func IsBuiltinRetryable(err *errors.ModelError) bool {
	if err == nil || !err.Retryable {
		return false
	}
	retryable, known := errors.ModelRetryable(err.Code)
	return known && retryable
}

// ComputeRetryDelayMS computes bounded exponential backoff with equal jitter `[0.5, 1.0)`
// after `failedAttempt` (`>= 1`), honoring `retryAfterMS` up to `policy.MaxDelayMS`:
//
//	min(policy.MaxDelayMS, max(floor(expBase * (0.5 + 0.5*U)), retryAfterMS))
func ComputeRetryDelayMS(policy definitions.ResolvedModelRetry, failedAttempt uint64, retryAfterMS uint64) uint64 {
	var shift uint64
	if failedAttempt > 1 {
		shift = min(failedAttempt-1, uint64(30))
	}
	mult := uint64(1) << shift

	var rawExp uint64
	switch {
	case policy.InitialDelayMS == 0:
		rawExp = 0
	case policy.InitialDelayMS >= policy.MaxDelayMS/mult:
		rawExp = policy.MaxDelayMS
	default:
		rawExp = policy.InitialDelayMS * mult
	}
	expBase := min(policy.MaxDelayMS, rawExp)

	var jittered uint64
	if expBase > 0 {
		jittered = uint64(math.Floor(float64(expBase) * (0.5 + 0.5*rand.Float64())))
	}
	return min(policy.MaxDelayMS, max(jittered, retryAfterMS))
}

// BuildModelErrorSnapshot constructs an isolated deep-cloned, unstripped snapshot of err.
func BuildModelErrorSnapshot(err *errors.ModelError) ModelErrorSnapshot {
	if err == nil {
		return ModelErrorSnapshot{}
	}
	var retryAfterMS int64
	if err.RetryAfterMS != nil {
		retryAfterMS = int64(min(*err.RetryAfterMS, uint64(math.MaxInt64)))
	}
	var details map[string]any
	if err.Details != nil {
		details, _ = util.DeepCloneJSON(err.Details).(map[string]any)
	}
	return ModelErrorSnapshot{
		Code:         err.Code,
		Message:      cmp.Or(err.Message, err.Code),
		Retryable:    IsBuiltinRetryable(err),
		RetryAfterMS: retryAfterMS,
		Details:      details,
		Raw:          err.Raw.Clone(),
	}
}

// EvaluateOutcomeKind classifies the final runtime outcome produced by Evaluate after
// enforcing all non-bypassable SDK safety ceilings.
type EvaluateOutcomeKind uint8

const (
	OutcomeFail EvaluateOutcomeKind = iota + 1
	OutcomeRetry
	OutcomeCompactAndRetry
	OutcomeTurnDurationExceeded
	OutcomePolicyError
)

// EvaluateInput carries all runtime context and budget state for Evaluate.
type EvaluateInput struct {
	Policy             ModelErrorPolicy
	RetryPolicy        definitions.ResolvedModelRetry
	SessionID          string
	ConversationID     string
	TurnID             string
	ProfileID          string
	Purpose            ModelErrorPurpose
	RequestRef         string
	Model              string
	ProviderID         string
	Protocol           ModelProtocol
	AttemptNumber      uint64
	HadDelta           bool
	OverflowCompacted  bool
	CompactionEnabled  bool
	HasModelCallBudget bool
	// RemainingTurnFn optionally returns the live remaining turnDurationMs budget and
	// whether a turnDurationMs bound is active (only for turn sampling).
	RemainingTurnFn func() (time.Duration, bool)
	Error           *errors.ModelError
}

// EvaluateResult holds the validated, hard-ceiling-enforced decision from Evaluate.
type EvaluateResult struct {
	Kind            EvaluateOutcomeKind
	DelayMS         uint64
	PolicyErr       *errors.ServiceError
	DefaultDecision DefaultModelErrorDecision
}

// Evaluate computes DefaultDecision, optionally invokes a custom ModelErrorPolicyFn
// strictly outside locks with panic/error/shape isolation, and enforces all hard SDK
// safety ceilings (maxAttempts, retryOnMidStream, maxTurnModelCalls, turnDurationMs,
// and compact_and_retry structural prerequisites).
func Evaluate(in EvaluateInput) EvaluateResult {
	if in.Error == nil {
		return EvaluateResult{
			Kind:            OutcomeFail,
			DefaultDecision: DefaultModelErrorDecision{Action: ModelErrorActionFail},
		}
	}

	isTurn := in.Purpose == ModelErrorPurposeTurn
	hadDelta := isTurn && in.HadDelta
	overflowCompacted := isTurn && in.OverflowCompacted
	compactionAvailable := isTurn && !overflowCompacted && in.CompactionEnabled
	hasBudget := !isTurn || in.HasModelCallBudget

	var retryAfterVal uint64
	if in.Error.RetryAfterMS != nil {
		retryAfterVal = *in.Error.RetryAfterMS
	}

	checkRemaining := func() (time.Duration, bool) {
		if !isTurn || in.RemainingTurnFn == nil {
			return 0, false
		}
		return in.RemainingTurnFn()
	}

	initRem, initBounded := checkRemaining()

	// Step 2: Precompute built-in defaultDecision (pure, zero side effects).
	var defaultDecision DefaultModelErrorDecision
	switch {
	case isTurn && in.Error.Code == "context-overflow" && compactionAvailable && hasBudget && (!initBounded || initRem > 0):
		defaultDecision = DefaultModelErrorDecision{Action: ModelErrorActionCompactAndRetry}
	case IsBuiltinRetryable(in.Error) &&
		in.AttemptNumber < uint64(in.RetryPolicy.MaxAttempts) &&
		!(hadDelta && !in.RetryPolicy.RetryOnMidStream) &&
		hasBudget:
		d := ComputeRetryDelayMS(in.RetryPolicy, in.AttemptNumber, retryAfterVal)
		if !initBounded || initRem > util.SafeDurationMS(d) {
			defaultDecision = DefaultModelErrorDecision{Action: ModelErrorActionRetry, DelayMS: d}
		} else {
			defaultDecision = DefaultModelErrorDecision{Action: ModelErrorActionFail}
		}
	default:
		defaultDecision = DefaultModelErrorDecision{Action: ModelErrorActionFail}
	}

	// Fast-path: zero snapshot/context/callback overhead in default mode.
	if in.Policy.IsDefault() {
		switch defaultDecision.Action {
		case ModelErrorActionCompactAndRetry:
			return EvaluateResult{Kind: OutcomeCompactAndRetry, DefaultDecision: defaultDecision}
		case ModelErrorActionRetry:
			return EvaluateResult{Kind: OutcomeRetry, DelayMS: defaultDecision.DelayMS, DefaultDecision: defaultDecision}
		default:
			return EvaluateResult{Kind: OutcomeFail, DefaultDecision: defaultDecision}
		}
	}

	if in.Policy.CustomFn == nil {
		return EvaluateResult{
			Kind:            OutcomePolicyError,
			PolicyErr:       invalidPolicyError("invalid-decision", nil),
			DefaultDecision: defaultDecision,
		}
	}

	// Step 3: Invoke custom policy strictly outside locks on an isolated deep-cloned context.
	turnID := ""
	if isTurn {
		turnID = in.TurnID
	}
	errCtx := ModelErrorContext{
		SessionID:           in.SessionID,
		ConversationID:      in.ConversationID,
		TurnID:              turnID,
		ProfileID:           in.ProfileID,
		Purpose:             in.Purpose,
		RequestRef:          in.RequestRef,
		Model:               in.Model,
		ProviderID:          in.ProviderID,
		Protocol:            in.Protocol,
		AttemptNumber:       int(in.AttemptNumber),
		MaxAttempts:         int(in.RetryPolicy.MaxAttempts),
		HadDelta:            hadDelta,
		RetryOnMidStream:    in.RetryPolicy.RetryOnMidStream,
		OverflowCompacted:   overflowCompacted,
		CompactionAvailable: compactionAvailable,
		Error:               BuildModelErrorSnapshot(in.Error),
		DefaultDecision:     defaultDecision,
	}

	dec, cbErr, panicked := invokePolicySafely(in.Policy.CustomFn, errCtx)
	if panicked {
		return EvaluateResult{
			Kind:            OutcomePolicyError,
			PolicyErr:       invalidPolicyError("callback-threw", nil),
			DefaultDecision: defaultDecision,
		}
	}
	if cbErr != nil {
		return EvaluateResult{
			Kind:            OutcomePolicyError,
			PolicyErr:       invalidPolicyError("callback-threw", cbErr),
			DefaultDecision: defaultDecision,
		}
	}

	// Validate closed decision shape strictly (fail-closed).
	var (
		effectiveAction  ModelErrorAction
		effectiveDelayMS uint64
	)
	switch dec.Action {
	case ModelErrorActionDefault:
		if dec.DelayMS != nil {
			return EvaluateResult{
				Kind:            OutcomePolicyError,
				PolicyErr:       invalidPolicyError("invalid-decision", nil),
				DefaultDecision: defaultDecision,
			}
		}
		effectiveAction = defaultDecision.Action
		if defaultDecision.Action == ModelErrorActionRetry {
			effectiveDelayMS = defaultDecision.DelayMS
		}
	case ModelErrorActionFail:
		if dec.DelayMS != nil {
			return EvaluateResult{
				Kind:            OutcomePolicyError,
				PolicyErr:       invalidPolicyError("invalid-decision", nil),
				DefaultDecision: defaultDecision,
			}
		}
		effectiveAction = ModelErrorActionFail
	case ModelErrorActionCompactAndRetry:
		if dec.DelayMS != nil {
			return EvaluateResult{
				Kind:            OutcomePolicyError,
				PolicyErr:       invalidPolicyError("invalid-decision", nil),
				DefaultDecision: defaultDecision,
			}
		}
		effectiveAction = ModelErrorActionCompactAndRetry
	case ModelErrorActionRetry:
		if dec.DelayMS != nil {
			if *dec.DelayMS < 0 {
				return EvaluateResult{
					Kind:            OutcomePolicyError,
					PolicyErr:       invalidPolicyError("invalid-decision", nil),
					DefaultDecision: defaultDecision,
				}
			}
			effectiveDelayMS = min(uint64(*dec.DelayMS), in.RetryPolicy.MaxDelayMS)
		} else if defaultDecision.Action == ModelErrorActionRetry {
			effectiveDelayMS = defaultDecision.DelayMS
		} else {
			effectiveDelayMS = ComputeRetryDelayMS(in.RetryPolicy, in.AttemptNumber, retryAfterVal)
		}
		effectiveAction = ModelErrorActionRetry
	default:
		return EvaluateResult{
			Kind:            OutcomePolicyError,
			PolicyErr:       invalidPolicyError("invalid-decision", nil),
			DefaultDecision: defaultDecision,
		}
	}

	// Step 4: Enforce hard non-bypassable SDK safety ceilings.
	switch effectiveAction {
	case ModelErrorActionRetry:
		if in.AttemptNumber >= uint64(in.RetryPolicy.MaxAttempts) ||
			(hadDelta && !in.RetryPolicy.RetryOnMidStream) ||
			!hasBudget {
			return EvaluateResult{Kind: OutcomeFail, DefaultDecision: defaultDecision}
		}
		if rem, bounded := checkRemaining(); bounded {
			if rem <= 0 {
				return EvaluateResult{Kind: OutcomeTurnDurationExceeded, DefaultDecision: defaultDecision}
			}
			if rem <= util.SafeDurationMS(effectiveDelayMS) {
				return EvaluateResult{Kind: OutcomeFail, DefaultDecision: defaultDecision}
			}
		}
		return EvaluateResult{
			Kind:            OutcomeRetry,
			DelayMS:         effectiveDelayMS,
			DefaultDecision: defaultDecision,
		}

	case ModelErrorActionCompactAndRetry:
		if !isTurn || !compactionAvailable || !hasBudget {
			return EvaluateResult{Kind: OutcomeFail, DefaultDecision: defaultDecision}
		}
		if rem, bounded := checkRemaining(); bounded && rem <= 0 {
			return EvaluateResult{Kind: OutcomeTurnDurationExceeded, DefaultDecision: defaultDecision}
		}
		return EvaluateResult{Kind: OutcomeCompactAndRetry, DefaultDecision: defaultDecision}

	default:
		return EvaluateResult{Kind: OutcomeFail, DefaultDecision: defaultDecision}
	}
}

func invokePolicySafely(fn ModelErrorPolicyFn, ctx ModelErrorContext) (dec ModelErrorDecision, err error, panicked bool) {
	defer func() {
		if r := recover(); r != nil {
			panicked = true
		}
	}()
	dec, err = fn(ctx)
	return dec, err, false
}

func invalidPolicyError(reason string, cause error) *errors.ServiceError {
	se := errors.NewService("invalid-model-error-policy", 400, "", map[string]any{
		"reason": reason,
	})
	if cause != nil {
		se.WithCause(cause)
	}
	return se
}
