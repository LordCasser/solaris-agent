package surface

import (
	"slices"

	"github.com/LordCasser/solaris-agent/go/v2/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

// BindingFallbackPhase identifies the lifecycle entry point evaluating a persisted binding.
type BindingFallbackPhase string

const (
	PhaseSurfaceUpdate BindingFallbackPhase = "surface_update"
	PhaseOpen          BindingFallbackPhase = "open"
	PhaseRebind        BindingFallbackPhase = "rebind"
	PhaseRewind        BindingFallbackPhase = "rewind"
	PhaseExecution     BindingFallbackPhase = "execution"
)

// BindingFallbackReason classifies why a persisted (model, effort) binding is no longer valid
// against the target HostSurfaceSnapshot.
type BindingFallbackReason string

const (
	ReasonModelUnavailable  BindingFallbackReason = "model-unavailable"
	ReasonEffortUnsupported BindingFallbackReason = "effort-unsupported"
)

// BindingFallbackMode selects how invalidated persisted bindings are handled.
type BindingFallbackMode string

const (
	BindingFallbackModeFallback BindingFallbackMode = "fallback"
	BindingFallbackModeStrict   BindingFallbackMode = "strict"
	BindingFallbackModeCustom   BindingFallbackMode = "custom"
)

// BindingFallbackAction is the outcome chosen by a custom BindingFallbackFn.
type BindingFallbackAction string

const (
	BindingFallbackActionFallback BindingFallbackAction = "fallback"
	BindingFallbackActionReject   BindingFallbackAction = "reject"
)

// BindingFallbackContext is the read-only context passed to a custom BindingFallbackFn.
// During PhaseSurfaceUpdate, LiveDefaults reflects the candidate snapshot being validated.
type BindingFallbackContext struct {
	Reason                 BindingFallbackReason
	Phase                  BindingFallbackPhase
	SessionID              string
	ConversationID         string
	ProfileID              string
	CurrentModel           string
	CurrentEffort          *string
	CurrentMaxOutputTokens *uint64
	CurrentBinding         map[string]any
	LiveDefaults           *ModelDefaultsSnapshot
}

// BindingFallbackDecision is returned by a custom BindingFallbackFn.
type BindingFallbackDecision struct {
	Action          BindingFallbackAction
	Model           string
	Effort          definitions.Override[string]
	MaxOutputTokens definitions.Override[uint64]
}

// FallbackDecision constructs a BindingFallbackDecision adopting built-in defaults for omitted fields.
func FallbackDecision() BindingFallbackDecision {
	return BindingFallbackDecision{Action: BindingFallbackActionFallback}
}

// RejectDecision constructs a BindingFallbackDecision rejecting the invalidated binding.
func RejectDecision() BindingFallbackDecision {
	return BindingFallbackDecision{Action: BindingFallbackActionReject}
}

// WithModel sets an explicit replacement model on a fallback decision.
func (d BindingFallbackDecision) WithModel(model string) BindingFallbackDecision {
	d.Model = model
	return d
}

// WithEffort sets an explicit replacement reasoning effort on a fallback decision.
func (d BindingFallbackDecision) WithEffort(effort string) BindingFallbackDecision {
	d.Effort = definitions.Set(effort)
	return d
}

// ClearEffort explicitly clears reasoning effort (omitted on wire) on a fallback decision.
func (d BindingFallbackDecision) ClearEffort() BindingFallbackDecision {
	d.Effort = definitions.Clear[string]()
	return d
}

// WithMaxOutputTokens sets an explicit maxOutputTokens value on a fallback decision.
func (d BindingFallbackDecision) WithMaxOutputTokens(n uint64) BindingFallbackDecision {
	d.MaxOutputTokens = definitions.Set(n)
	return d
}

// ClearMaxOutputTokens explicitly clears custom maxOutputTokens on a fallback decision.
func (d BindingFallbackDecision) ClearMaxOutputTokens() BindingFallbackDecision {
	d.MaxOutputTokens = definitions.Clear[uint64]()
	return d
}

// BindingFallbackFn is the synchronous custom binding-fallback callback invoked inside
// EnterCommitCallbackScope() with panic recovery and fail-closed validation.
type BindingFallbackFn func(ctx BindingFallbackContext) (BindingFallbackDecision, error)

// BindingFallbackPolicy configures server-level fallback behavior for invalidated persisted bindings.
// Its zero value defaults to BindingFallbackModeFallback.
type BindingFallbackPolicy struct {
	Mode     BindingFallbackMode
	CustomFn BindingFallbackFn
}

// DefaultBindingFallbackPolicy returns the canonical default Fallback policy.
func DefaultBindingFallbackPolicy() BindingFallbackPolicy {
	return BindingFallbackPolicy{Mode: BindingFallbackModeFallback}
}

// StrictBindingFallbackPolicy returns a Strict policy rejecting invalidated bindings.
func StrictBindingFallbackPolicy() BindingFallbackPolicy {
	return BindingFallbackPolicy{Mode: BindingFallbackModeStrict}
}

// CustomBindingFallbackPolicy wraps fn into a Custom BindingFallbackPolicy.
func CustomBindingFallbackPolicy(fn BindingFallbackFn) BindingFallbackPolicy {
	return BindingFallbackPolicy{Mode: BindingFallbackModeCustom, CustomFn: fn}
}

// ValidateBindingFallbackPolicy validates AgentServerOptions.BindingFallback during server assembly
// (`400 invalid-server-config { field: "bindingFallback" }` on invalid combinations).
func ValidateBindingFallbackPolicy(policy BindingFallbackPolicy) (BindingFallbackPolicy, error) {
	mode := policy.Mode
	if mode == "" {
		if policy.CustomFn != nil {
			mode = BindingFallbackModeCustom
		} else {
			mode = BindingFallbackModeFallback
		}
	}
	switch mode {
	case BindingFallbackModeFallback, BindingFallbackModeStrict:
		if policy.CustomFn != nil {
			return BindingFallbackPolicy{}, errors.NewService("invalid-server-config", 400, "", map[string]any{"field": "bindingFallback"})
		}
		return BindingFallbackPolicy{Mode: mode}, nil
	case BindingFallbackModeCustom:
		if policy.CustomFn == nil {
			return BindingFallbackPolicy{}, errors.NewService("invalid-server-config", 400, "", map[string]any{"field": "bindingFallback"})
		}
		return BindingFallbackPolicy{Mode: BindingFallbackModeCustom, CustomFn: policy.CustomFn}, nil
	default:
		return BindingFallbackPolicy{}, errors.NewService("invalid-server-config", 400, "", map[string]any{"field": "bindingFallback"})
	}
}

// ResolvedFallbackBinding is the output of ResolveBindingWithFallback.
type ResolvedFallbackBinding struct {
	Model                    string
	Effort                   *string
	StoredMaxOutputTokens    *uint64
	EffectiveMaxOutputTokens uint64
	FallbackReason           *BindingFallbackReason
	UpdatedActiveBinding     map[string]any
}

// BindingEffectiveEffort extracts the non-empty effort string from an activeBinding map.
func BindingEffectiveEffort(activeBinding map[string]any) *string {
	if activeBinding == nil {
		return nil
	}
	if s, ok := activeBinding["effort"].(string); ok && s != "" {
		v := s
		return &v
	}
	return nil
}

// ProfileAllowsModel reports whether profile permits modelKey.
func ProfileAllowsModel(profile *definitions.ProfileDefinition, modelKey string) bool {
	if profile == nil || modelKey == "" {
		return false
	}
	if profile.Models.Allowed != nil {
		return slices.Contains(profile.Models.Allowed, modelKey)
	}
	return modelKey == profile.Models.Default
}

// DiagnoseBindingInvalidation checks whether activeBinding's (model, effort) is valid under
// (surface, profile), returning nil when valid or the specific BindingFallbackReason when stale.
func DiagnoseBindingInvalidation(
	surface *HostSurfaceSnapshot,
	profile *definitions.ProfileDefinition,
	binding map[string]any,
) *BindingFallbackReason {
	if surface == nil || profile == nil {
		r := ReasonModelUnavailable
		return &r
	}
	model := bindingModelOrDefault(binding, profile)
	if !ProfileAllowsModel(profile, model) {
		r := ReasonModelUnavailable
		return &r
	}
	_, entry, err := definitions.LookupCatalogModel(surface.ProviderMap, model)
	if err != nil {
		r := ReasonModelUnavailable
		return &r
	}
	if eff := BindingEffectiveEffort(binding); eff != nil {
		supported := EntryReasoningEfforts(entry)
		if !definitions.IsReasoningEffort(*eff) || !slices.Contains(supported, *eff) {
			r := ReasonEffortUnsupported
			return &r
		}
	}
	return nil
}

// ResolveBindingWithFallback is the single pure binding resolver shared across surface_update,
// open, rebind, rewind, and execution phases.
//
// Custom callbacks execute inside EnterCommitCallbackScope() with defer recover(), failing closed
// with `400 invalid-fallback-binding` on panic, error, or illegal decision shape/values.
func ResolveBindingWithFallback(
	surface *HostSurfaceSnapshot,
	policy BindingFallbackPolicy,
	phase BindingFallbackPhase,
	sessionID string,
	conversationID string,
	profile *definitions.ProfileDefinition,
	currentBinding map[string]any,
) (*ResolvedFallbackBinding, error) {
	if surface == nil || profile == nil {
		return nil, errors.NewService("profile-not-found", 404, "", nil)
	}
	currentModel := bindingModelOrDefault(currentBinding, profile)
	currentEffort := BindingEffectiveEffort(currentBinding)
	currentMaxOut := bindingMaxOutputTokens(currentBinding)

	reasonPtr := DiagnoseBindingInvalidation(surface, profile, currentBinding)
	if reasonPtr == nil {
		_, entry, err := definitions.LookupCatalogModel(surface.ProviderMap, currentModel)
		if err != nil {
			return nil, err
		}
		entryMax := entryMaxOutputTokens(entry)
		effectiveMax := computeEffectiveMaxOutputTokens(currentMaxOut, profile.Models.MaxOutputTokens, entryMax)
		return &ResolvedFallbackBinding{
			Model:                    currentModel,
			Effort:                   cloneStringPtr(currentEffort),
			StoredMaxOutputTokens:    cloneUint64Ptr(currentMaxOut),
			EffectiveMaxOutputTokens: effectiveMax,
		}, nil
	}
	reason := *reasonPtr

	builtinModel := currentModel
	if reason == ReasonModelUnavailable {
		builtinModel = profile.Models.Default
	}
	_, builtinEntry, err := definitions.LookupCatalogModel(surface.ProviderMap, builtinModel)
	if err != nil {
		return nil, rejectInvalidBinding(surface, phase, reason, sessionID, conversationID, profile, currentModel, currentEffort)
	}

	effectiveMode := policy.Mode
	if effectiveMode == "" {
		if policy.CustomFn != nil {
			effectiveMode = BindingFallbackModeCustom
		} else {
			effectiveMode = BindingFallbackModeFallback
		}
	}

	switch effectiveMode {
	case BindingFallbackModeStrict:
		return nil, rejectInvalidBinding(surface, phase, reason, sessionID, conversationID, profile, currentModel, currentEffort)

	case BindingFallbackModeFallback:
		targetEffort := ResolveFallbackEffort(profile, builtinEntry)
		entryMax := entryMaxOutputTokens(builtinEntry)
		storedMax := clampInheritedMaxOutputTokens(currentMaxOut, entryMax)
		effectiveMax := computeEffectiveMaxOutputTokens(storedMax, profile.Models.MaxOutputTokens, entryMax)
		updated := buildUpdatedActiveBinding(currentBinding, builtinModel, targetEffort, storedMax)
		r := reason
		return &ResolvedFallbackBinding{
			Model:                    builtinModel,
			Effort:                   targetEffort,
			StoredMaxOutputTokens:    storedMax,
			EffectiveMaxOutputTokens: effectiveMax,
			FallbackReason:           &r,
			UpdatedActiveBinding:     updated,
		}, nil

	case BindingFallbackModeCustom:
		if policy.CustomFn == nil {
			return nil, invalidFallbackBindingError(sessionID, conversationID, profile.ID, "missing-callback", nil)
		}
		clonedBinding, _ := util.DeepCloneJSON(currentBinding).(map[string]any)
		fbCtx := BindingFallbackContext{
			Reason:                 reason,
			Phase:                  phase,
			SessionID:              sessionID,
			ConversationID:         conversationID,
			ProfileID:              profile.ID,
			CurrentModel:           currentModel,
			CurrentEffort:          cloneStringPtr(currentEffort),
			CurrentMaxOutputTokens: cloneUint64Ptr(currentMaxOut),
			CurrentBinding:         clonedBinding,
			LiveDefaults:           surface.ModelDefaults(),
		}

		decision, cbErr, panicked := invokeCustomFallback(policy.CustomFn, fbCtx)
		if panicked {
			return nil, invalidFallbackBindingError(sessionID, conversationID, profile.ID, "callback-panicked", nil)
		}
		if cbErr != nil {
			return nil, invalidFallbackBindingError(sessionID, conversationID, profile.ID, "callback-error", nil).WithCause(cbErr)
		}

		switch decision.Action {
		case BindingFallbackActionReject:
			if decision.Model != "" || !decision.Effort.IsZero() || !decision.MaxOutputTokens.IsZero() {
				return nil, invalidFallbackBindingError(sessionID, conversationID, profile.ID, "unexpected-fields", nil)
			}
			return nil, rejectInvalidBinding(surface, phase, reason, sessionID, conversationID, profile, currentModel, currentEffort)

		case BindingFallbackActionFallback:
			chosenModel := builtinModel
			if decision.Model != "" {
				chosenModel = decision.Model
			}
			if !ProfileAllowsModel(profile, chosenModel) {
				return nil, invalidFallbackBindingError(sessionID, conversationID, profile.ID, "model-not-allowed", map[string]any{"model": chosenModel})
			}
			_, chosenEntry, err := definitions.LookupCatalogModel(surface.ProviderMap, chosenModel)
			if err != nil {
				return nil, invalidFallbackBindingError(sessionID, conversationID, profile.ID, "model-not-found", map[string]any{"model": chosenModel})
			}

			supportedEfforts := EntryReasoningEfforts(chosenEntry)
			var chosenEffort *string
			switch decision.Effort.State() {
			case definitions.OverrideUnspecified:
				chosenEffort = ResolveFallbackEffort(profile, chosenEntry)
			case definitions.OverrideClear:
				chosenEffort = nil
			case definitions.OverrideSet:
				eff, _ := decision.Effort.Value()
				if !definitions.IsReasoningEffort(eff) || !slices.Contains(supportedEfforts, eff) {
					return nil, invalidFallbackBindingError(sessionID, conversationID, profile.ID, "effort-not-allowed", map[string]any{
						"model":            chosenModel,
						"effort":           eff,
						"supportedEfforts": supportedEfforts,
					})
				}
				v := eff
				chosenEffort = &v
			}

			entryMax := entryMaxOutputTokens(chosenEntry)
			var storedMax *uint64
			switch decision.MaxOutputTokens.State() {
			case definitions.OverrideUnspecified:
				storedMax = clampInheritedMaxOutputTokens(currentMaxOut, entryMax)
			case definitions.OverrideClear:
				storedMax = nil
			case definitions.OverrideSet:
				m, _ := decision.MaxOutputTokens.Value()
				if m == 0 || m > entryMax {
					return nil, invalidFallbackBindingError(sessionID, conversationID, profile.ID, "invalid-max-output-tokens", map[string]any{
						"model":           chosenModel,
						"maxOutputTokens": m,
						"limit":           entryMax,
					})
				}
				v := m
				storedMax = &v
			}

			effectiveMax := computeEffectiveMaxOutputTokens(storedMax, profile.Models.MaxOutputTokens, entryMax)
			updated := buildUpdatedActiveBinding(currentBinding, chosenModel, chosenEffort, storedMax)
			r := reason
			return &ResolvedFallbackBinding{
				Model:                    chosenModel,
				Effort:                   chosenEffort,
				StoredMaxOutputTokens:    storedMax,
				EffectiveMaxOutputTokens: effectiveMax,
				FallbackReason:           &r,
				UpdatedActiveBinding:     updated,
			}, nil

		default:
			return nil, invalidFallbackBindingError(sessionID, conversationID, profile.ID, "invalid-action", map[string]any{"action": string(decision.Action)})
		}

	default:
		return nil, invalidFallbackBindingError(sessionID, conversationID, profile.ID, "invalid-policy", nil)
	}
}

func invokeCustomFallback(fn BindingFallbackFn, fbCtx BindingFallbackContext) (dec BindingFallbackDecision, err error, panicked bool) {
	exit := EnterCommitCallbackScope()
	defer exit()
	defer func() {
		if r := recover(); r != nil {
			panicked = true
		}
	}()
	dec, err = fn(fbCtx)
	return dec, err, false
}

// ProjectBindingDeltaL3 is the pure Layer-3 binding delta projector for queued PendingDirective
// integrity and update_surface checks (projects model, effort, maxOutputTokens without upward L4 imports).
func ProjectBindingDeltaL3(
	binding map[string]any,
	behaviors []map[string]any,
	profile *definitions.ProfileDefinition,
	providers map[string]map[string]any,
) map[string]any {
	prevModel := bindingModelOrDefault(binding, profile)
	nextB, _ := util.DeepCloneJSON(binding).(map[string]any)
	if nextB == nil {
		nextB = map[string]any{}
	}
	var explicitModel string
	explicitEffort := false
	explicitMaxOut := false
	clearMaxOut := false

	for _, b := range behaviors {
		btype, _ := b["type"].(string)
		switch btype {
		case "model":
			nextB["model"] = util.DeepCloneJSON(b["model"])
			if m, ok := b["model"].(string); ok {
				explicitModel = m
			}
		case "effort":
			nextB["effort"] = util.DeepCloneJSON(b["effort"])
			explicitEffort = true
		case "maxOutputTokens":
			if b["maxOutputTokens"] == nil {
				clearMaxOut = true
			} else {
				clearMaxOut = false
				nextB["maxOutputTokens"] = util.DeepCloneJSON(b["maxOutputTokens"])
			}
			explicitMaxOut = true
		}
	}

	if explicitModel != "" && explicitModel != prevModel {
		if _, entry, err := definitions.LookupCatalogModel(providers, explicitModel); err == nil {
			if !explicitEffort {
				if eff := BindingEffectiveEffort(nextB); eff != nil {
					supported := EntryReasoningEfforts(entry)
					if !slices.Contains(supported, *eff) {
						nextB["effort"] = nil
					}
				}
			}
			if !explicitMaxOut {
				entryMax := entryMaxOutputTokens(entry)
				if m := bindingMaxOutputTokens(nextB); m != nil && *m > entryMax {
					nextB["maxOutputTokens"] = entryMax
				}
			}
		}
	}

	if clearMaxOut {
		targetModel := bindingModelOrDefault(nextB, profile)
		var entryMax *uint64
		if _, entry, err := definitions.LookupCatalogModel(providers, targetModel); err == nil {
			v := entryMaxOutputTokens(entry)
			entryMax = &v
		}
		if profile != nil && profile.Models.MaxOutputTokens != nil {
			pm := *profile.Models.MaxOutputTokens
			if entryMax != nil && *entryMax < pm {
				pm = *entryMax
			}
			nextB["maxOutputTokens"] = pm
		} else {
			delete(nextB, "maxOutputTokens")
		}
	}

	return nextB
}

// ResolveBaselineBeforeExplicitBehaviors resolves a persisted baseBinding before applying
// explicit caller behaviors (in Directive or Configure): only falls back stale inherited fields
// that are NOT explicitly overridden by explicitBehaviors, leaving explicit invalid caller args
// to fail strictly with 400.
func ResolveBaselineBeforeExplicitBehaviors(
	surface *HostSurfaceSnapshot,
	policy BindingFallbackPolicy,
	phase BindingFallbackPhase,
	sessionID string,
	conversationID string,
	profile *definitions.ProfileDefinition,
	baseBinding map[string]any,
	explicitBehaviors []map[string]any,
) (map[string]any, *BindingFallbackReason, error) {
	hasExplicitModel := false
	hasExplicitEffort := false
	for _, b := range explicitBehaviors {
		switch b["type"] {
		case "model":
			hasExplicitModel = true
		case "effort":
			hasExplicitEffort = true
		}
	}

	diag := DiagnoseBindingInvalidation(surface, profile, baseBinding)
	needsBaseline := false
	if diag != nil {
		switch *diag {
		case ReasonModelUnavailable:
			needsBaseline = !hasExplicitModel
		case ReasonEffortUnsupported:
			needsBaseline = !hasExplicitModel && !hasExplicitEffort
		}
	}
	if !needsBaseline {
		cloned, _ := util.DeepCloneJSON(baseBinding).(map[string]any)
		return cloned, nil, nil
	}

	resolved, err := ResolveBindingWithFallback(surface, policy, phase, sessionID, conversationID, profile, baseBinding)
	if err != nil {
		return nil, nil, err
	}
	if resolved.UpdatedActiveBinding != nil {
		return resolved.UpdatedActiveBinding, resolved.FallbackReason, nil
	}
	cloned, _ := util.DeepCloneJSON(baseBinding).(map[string]any)
	return cloned, resolved.FallbackReason, nil
}

func bindingModelOrDefault(binding map[string]any, profile *definitions.ProfileDefinition) string {
	if binding != nil {
		if m, ok := binding["model"].(string); ok && m != "" {
			return m
		}
	}
	return profileDefaultModelOrEmpty(profile)
}

func bindingMaxOutputTokens(binding map[string]any) *uint64 {
	if binding == nil {
		return nil
	}
	raw, exists := binding["maxOutputTokens"]
	if !exists || raw == nil {
		return nil
	}
	if n, ok := util.ParseSafeNonNegInt(raw); ok && n >= 1 {
		return &n
	}
	return nil
}

func clampInheritedMaxOutputTokens(inherited *uint64, entryMax uint64) *uint64 {
	if inherited == nil {
		return nil
	}
	v := max(min(*inherited, entryMax), uint64(1))
	return &v
}

func computeEffectiveMaxOutputTokens(stored, profileDefault *uint64, entryMax uint64) uint64 {
	if stored != nil {
		return max(min(*stored, entryMax), uint64(1))
	}
	if profileDefault != nil {
		return max(min(*profileDefault, entryMax), uint64(1))
	}
	return max(entryMax, uint64(1))
}

func buildUpdatedActiveBinding(
	currentBinding map[string]any,
	targetModel string,
	targetEffort *string,
	storedMaxOutputTokens *uint64,
) map[string]any {
	updated, _ := util.DeepCloneJSON(currentBinding).(map[string]any)
	if updated == nil {
		updated = map[string]any{}
	}
	updated["model"] = targetModel
	if targetEffort != nil {
		updated["effort"] = *targetEffort
	} else {
		if _, existed := currentBinding["effort"]; existed {
			updated["effort"] = nil
		}
	}
	if storedMaxOutputTokens != nil {
		updated["maxOutputTokens"] = *storedMaxOutputTokens
	} else {
		delete(updated, "maxOutputTokens")
	}
	return updated
}

func invalidFallbackBindingError(
	sessionID, conversationID, profileID, reason string,
	extra map[string]any,
) *errors.ServiceError {
	details := map[string]any{
		"sessionId":      sessionID,
		"conversationId": conversationID,
		"profileId":      profileID,
		"reason":         reason,
	}
	for k, v := range extra {
		details[k] = v
	}
	return errors.NewService("invalid-fallback-binding", 400, "", details)
}

func rejectInvalidBinding(
	surface *HostSurfaceSnapshot,
	phase BindingFallbackPhase,
	reason BindingFallbackReason,
	sessionID string,
	conversationID string,
	profile *definitions.ProfileDefinition,
	currentModel string,
	currentEffort *string,
) *errors.ServiceError {
	_, catalogEntry, catalogErr := definitions.LookupCatalogModel(surface.ProviderMap, currentModel)
	inCatalog := catalogErr == nil
	effStr := ""
	if currentEffort != nil {
		effStr = *currentEffort
	}
	supported := []string{}
	if inCatalog {
		supported = EntryReasoningEfforts(catalogEntry)
	}

	switch phase {
	case PhaseSurfaceUpdate:
		if reason == ReasonModelUnavailable {
			details := map[string]any{
				"sessionId":      sessionID,
				"conversationId": conversationID,
				"profileId":      profile.ID,
				"model":          currentModel,
			}
			if inCatalog && !ProfileAllowsModel(profile, currentModel) {
				details["reason"] = "outside-profile-allowed-models"
			}
			return errors.NewService("model-in-use", 409, "", details)
		}
		return errors.NewService("effort-in-use", 409, "", map[string]any{
			"sessionId":        sessionID,
			"conversationId":   conversationID,
			"profileId":        profile.ID,
			"model":            currentModel,
			"effort":           effStr,
			"supportedEfforts": supported,
		})

	case PhaseRebind:
		if reason == ReasonModelUnavailable {
			subReason := "model-not-found"
			if inCatalog {
				subReason = "outside-profile-allowed-models"
			}
			return errors.NewService("invalid-model", 400, "", map[string]any{
				"invalidModels": []any{
					map[string]any{
						"conversationId": conversationID,
						"profileId":      profile.ID,
						"model":          currentModel,
						"reason":         subReason,
					},
				},
			})
		}
		return errors.NewService("effort-not-allowed", 400, "", map[string]any{
			"conversationId":   conversationID,
			"profileId":        profile.ID,
			"model":            currentModel,
			"effort":           effStr,
			"supportedEfforts": supported,
		})

	default: // PhaseOpen, PhaseRewind, PhaseExecution
		if reason == ReasonModelUnavailable {
			subReason := "model-not-found"
			if inCatalog {
				subReason = "outside-profile-allowed-models"
			}
			return errors.NewService("implementation-incompatible", 409, "", map[string]any{
				"invalidModels": []any{
					map[string]any{
						"conversationId": conversationID,
						"profileId":      profile.ID,
						"model":          currentModel,
						"reason":         subReason,
					},
				},
			})
		}
		return errors.NewService("implementation-incompatible", 409, "", map[string]any{
			"invalidEfforts": []any{
				map[string]any{
					"conversationId":   conversationID,
					"profileId":        profile.ID,
					"model":            currentModel,
					"effort":           effStr,
					"supportedEfforts": supported,
				},
			},
		})
	}
}
