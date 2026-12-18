package session

import (
	"context"
	"maps"
	"slices"

	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/host"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/tools"
	"github.com/LordCasser/solaris-agent/go/v2/internal/storage"
	"github.com/LordCasser/solaris-agent/go/v2/internal/surface"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

// MaxSessionMetadataBytes is the compact UTF-8 JSON byte cap on `session:meta.metadata` (16 KiB).
const MaxSessionMetadataBytes = 16_384

// SetOverridesOptions configures Session.SetOverrides.
type SetOverridesOptions struct {
	// Scope selects Layer 3 ephemeral process memory (`surface.OverrideScopeMemory`, default)
	// or Layer 2 branch-scoped Journal persistence (`surface.OverrideScopeSession`).
	Scope surface.OverrideScope
}

// UpdateMetadataOptions configures Session.UpdateMetadata.
type UpdateMetadataOptions struct {
	// TouchUpdatedAt, when false (default), preserves existing `session:meta.updatedAt` and
	// performs zero journal writes on no-op patches. When true, advances `session:meta.updatedAt`
	// even when the patch causes no net metadata delta.
	TouchUpdatedAt bool
}

// SetOverrides applies a 3-state tool/group override patch (`disabled` | `enabled` | `inherit`)
// to either Layer-3 ephemeral memory (`memory`, default) or Layer-2 branch-scoped Journal storage
// (`session`). Rejects reentrant invocation from commit/tool callbacks (`409 reentrant-surface-update`)
// and emits per-conversation `tools_changed` diffs via WatchHub.
func (s *Session) SetOverrides(
	ctx context.Context,
	patch surface.SessionOverridesPatch,
	opts ...SetOverridesOptions,
) (surface.SessionOverridesView, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := surface.CheckNotReentrant(ctx); err != nil {
		return surface.SessionOverridesView{}, err
	}

	scope := surface.OverrideScopeMemory
	if len(opts) > 0 && opts[0].Scope != "" {
		scope = opts[0].Scope
	}
	if !scope.IsValid() {
		return surface.SessionOverridesView{}, errors.NewService("invalid-input", 400, "", map[string]any{
			"field": "scope",
			"scope": string(scope),
		})
	}
	if err := surface.ValidateOverridesPatch(patch); err != nil {
		return surface.SessionOverridesView{}, err
	}

	var view surface.SessionOverridesView
	err := s.core.WithState(ctx, func(st *host.SessionState) error {
		if scope == surface.OverrideScopeSession {
			if err := s.core.EnsureCompatibleLocked(st); err != nil {
				return err
			}
		}

		beforeTools := s.CaptureToolWatchStatesLocked(st)
		beforeSess := st.SessionOverridesLayer()
		beforeMem := surface.EmptyOverridesLayer()
		if st.MemoryOverrides != nil {
			beforeMem = st.MemoryOverrides.Clone()
		}

		var (
			afterSess surface.OverridesLayer
			afterMem  surface.OverridesLayer
		)
		switch scope {
		case surface.OverrideScopeMemory:
			afterMem = beforeMem.Clone()
			afterMem.ApplyPatch(patch)
			memStored := afterMem.Clone()
			st.MemoryOverrides = &memStored
			afterSess = beforeSess
		case surface.OverrideScopeSession:
			afterSess = beforeSess.Clone()
			afterSess.ApplyPatch(patch)
			afterMem = beforeMem

			recVal := afterSess.ToJSONMap()
			if _, cErr := s.core.CommitWithTimelineLocked(st, []storage.Change{{
				ID:    records.SessionOverridesKey,
				Value: recVal,
			}}, host.CommitOptions{}); cErr != nil {
				return cErr
			}
			// Keep in-memory SessionOverrides struct synchronized with journal workingSet.
			st.SessionOverrides = &records.SessionOverridesRecord{
				ToolGroups: overrideMapToStrings(afterSess.ToolGroups),
				Tools:      overrideMapToStrings(afterSess.Tools),
			}
		}

		st.OverridesRev++
		s.EmitToolsChangedDiffLocked(st, beforeTools)

		view = surface.SessionOverridesView{
			Rev:       st.OverridesRev,
			Session:   afterSess.Clone(),
			Memory:    afterMem.Clone(),
			Effective: surface.MergeOverridesLayers(afterSess, afterMem),
		}
		return nil
	})
	if err != nil {
		return surface.SessionOverridesView{}, err
	}
	s.OnIdleChange()
	return view, nil
}

// Overrides returns the current 3-layer session tool override state (`session`, `memory`,
// merged `effective`, and monotonic `rev`).
func (s *Session) Overrides() (surface.SessionOverridesView, error) {
	var view surface.SessionOverridesView
	err := s.core.WithState(context.Background(), func(st *host.SessionState) error {
		sess := st.SessionOverridesLayer()
		mem := surface.EmptyOverridesLayer()
		if st.MemoryOverrides != nil {
			mem = st.MemoryOverrides.Clone()
		}
		view = surface.SessionOverridesView{
			Rev:       st.OverridesRev,
			Session:   sess,
			Memory:    mem,
			Effective: surface.MergeOverridesLayers(sess, mem),
		}
		return nil
	})
	return view, err
}

// ListTools returns the 6-state effective tool enumeration (`enabled`, `deferred`, `admitted`,
// `disabled`, `pool-excluded`, `unavailable`) for conversationID (empty defaults to foreground).
func (s *Session) ListTools(conversationID string, filter *surface.ToolListFilter) ([]surface.SessionToolEntry, error) {
	var out []surface.SessionToolEntry
	err := s.core.WithState(context.Background(), func(st *host.SessionState) error {
		cid := s.resolveConversationIDLocked(st, conversationID)
		convMap := st.GetConversation(cid)
		if convMap == nil {
			return errors.NewService("conversation-not-found", 404, "", map[string]any{
				"conversationId": cid,
			})
		}
		profile, pErr := s.core.GetProfileLocked(st, strField(convMap, "profileKey"))
		if pErr != nil {
			return pErr
		}
		convRec := conversationRecordFromMap(convMap)
		if convRec == nil {
			return errors.NewService("corrupt-session", 503, "", nil)
		}
		effSurface := surface.SingleEffectiveSurface(st.Surface)
		ws := st.Journal.WorkingSet()
		compRec, _, _ := loadActiveCompactionView(ws, cid)
		hasBG := st.Background != nil && st.Background.HasActiveForConversation(cid)
		memOv := surface.EmptyOverridesLayer()
		if st.MemoryOverrides != nil {
			memOv = *st.MemoryOverrides
		}

		eval := tools.ResolveEffectiveTools(tools.ResolveToolsInput{
			Surface:           effSurface,
			Profile:           profile,
			Conversation:      convRec,
			SessionOverrides:  st.SessionOverridesLayer(),
			MemoryOverrides:   memOv,
			Journal:           st.Journal,
			HasCompactionView: hasCompactEntry(compRec),
			HasActiveBGTask:   hasBG,
		})
		out = surface.FilterSessionToolEntries(eval.SessionEntries, filter)
		return nil
	})
	return out, err
}

type limitKeySpec struct {
	camel string
	snake string
}

var scalarLimitKeys = []limitKeySpec{
	{camel: "maxSessionTokens", snake: "max_session_tokens"},
	{camel: "maxTurnSteps", snake: "max_turn_steps"},
	{camel: "maxTurnModelCalls", snake: "max_turn_model_calls"},
	{camel: "maxTurnToolCalls", snake: "max_turn_tool_calls"},
	{camel: "turnDurationMs", snake: "turn_duration_ms"},
	{camel: "maxQueuedInputs", snake: "max_queued_inputs"},
	{camel: "streamIdleTimeoutMs", snake: "stream_idle_timeout_ms"},
	{camel: "toolExecutionTimeoutMs", snake: "tool_execution_timeout_ms"},
}

// UpdateLimits strictly validates and persists scalar runtime limit overrides onto BOTH
// `SessionState.LimitOverrides` and `session:meta.limitOverrides` (and `session:meta.maxSessionTokens`
// when `maxSessionTokens` is updated so explicit `null` survives cold reopen cleanly).
//
// Rejects unknown/non-scalar keys (e.g. `modelRetry`) and rejects `null` on all keys EXCEPT
// `maxSessionTokens` with `400 invalid-limits`.
func (s *Session) UpdateLimits(ctx context.Context, patch map[string]any) (map[string]any, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if patch == nil {
		return nil, errors.NewService("invalid-limits", 400, "", nil)
	}

	// Reject unknown / non-scalar keys (including `modelRetry` / `model_retry`).
	for key := range patch {
		known := false
		for _, spec := range scalarLimitKeys {
			if key == spec.camel || key == spec.snake {
				known = true
				break
			}
		}
		if !known {
			return nil, errors.NewService("invalid-limits", 400, "", map[string]any{"field": key})
		}
	}

	parsed := make(map[string]*uint64, len(patch))
	for _, spec := range scalarLimitKeys {
		rawCamel, hasCamel := patch[spec.camel]
		rawSnake, hasSnake := patch[spec.snake]
		if hasCamel && hasSnake {
			return nil, errors.NewService("invalid-limits", 400, "", map[string]any{"field": spec.camel})
		}
		if !hasCamel && !hasSnake {
			continue
		}
		rawVal := rawCamel
		if hasSnake {
			rawVal = rawSnake
		}
		if rawVal == nil {
			if spec.camel != "maxSessionTokens" {
				return nil, errors.NewService("invalid-limits", 400, "", map[string]any{"field": spec.camel})
			}
			parsed[spec.camel] = nil
			continue
		}
		n, ok := util.ParseSafeNonNegInt(rawVal)
		if !ok || n < 1 || n > util.MaxSafeInt {
			return nil, errors.NewService("invalid-limits", 400, "", map[string]any{"field": spec.camel})
		}
		v := n
		parsed[spec.camel] = &v
	}

	var result map[string]any
	err := s.core.WithState(ctx, func(st *host.SessionState) error {
		st.EnsureMapsInitialized()
		meta := cloneMap(mapField(st.Journal.WorkingSet(), records.SessionMetaKey))
		if meta == nil {
			meta = map[string]any{}
		}
		overrides := cloneMap(mapField(meta, "limitOverrides"))
		if overrides == nil {
			overrides = map[string]any{}
		}

		for _, k := range slices.Sorted(maps.Keys(parsed)) {
			v := parsed[k]
			if v == nil {
				overrides[k] = nil
				if k == "maxSessionTokens" {
					meta["maxSessionTokens"] = nil
				}
			} else {
				overrides[k] = *v
				if k == "maxSessionTokens" {
					meta["maxSessionTokens"] = *v
				}
			}
		}

		meta["limitOverrides"] = overrides
		meta["updatedAt"] = util.NowISO()
		if _, cErr := s.core.CommitWithTimelineLocked(st, []storage.Change{{
			ID:    records.SessionMetaKey,
			Value: meta,
		}}, host.CommitOptions{EmitSafePoint: false}); cErr != nil {
			return cErr
		}
		for _, k := range slices.Sorted(maps.Keys(parsed)) {
			st.LimitOverrides[k] = cloneUint64Ptr(parsed[k])
		}
		result = cloneMap(overrides)
		return nil
	})
	if err != nil {
		return nil, err
	}
	s.OnIdleChange()
	return result, nil
}

// UpdateMetadata performs a top-level merge-patch update of mutable session metadata
// (`session:meta.metadata`):
//   - Allowed during active turns AND drifted/incompatible sessions;
//   - Top-level `nil` deletes a key; nested `nil` values are preserved verbatim;
//   - Empty resulting map omits `session:meta.metadata` and returns `(nil, nil)`;
//   - Enforces `<= 16_384` compact UTF-8 JSON bytes (`400 invalid-input`);
//   - Zero-write no-op when canonically unchanged (unless normalizing legacy empty `{}` or `TouchUpdatedAt`);
//   - Commits via timeline path with `EmitSafePoint: false` and emits ZERO WatchStream events.
func (s *Session) UpdateMetadata(
	ctx context.Context,
	patch map[string]any,
	opts ...UpdateMetadataOptions,
) (map[string]any, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	var o UpdateMetadataOptions
	if len(opts) > 0 {
		o = opts[0]
	}
	if patch == nil {
		return nil, errors.NewService("invalid-input", 400, "", map[string]any{"field": "metadata"})
	}

	// Normalize patch via strict JSON round-trip to reject NaN/Inf/unserializable values cleanly.
	rawPatchBytes, err := util.CanonicalJSONBytes(patch)
	if err != nil {
		return nil, errors.NewService("invalid-input", 400, "", map[string]any{"field": "metadata"})
	}
	decodedPatch, err := util.DecodeStrictJSON(rawPatchBytes)
	if err != nil {
		return nil, errors.NewService("invalid-input", 400, "", map[string]any{"field": "metadata"})
	}
	cleanPatch, ok := decodedPatch.(map[string]any)
	if !ok || cleanPatch == nil {
		return nil, errors.NewService("invalid-input", 400, "", map[string]any{"field": "metadata"})
	}

	var result map[string]any
	err = s.core.WithState(ctx, func(st *host.SessionState) error {
		meta := cloneMap(mapField(st.Journal.WorkingSet(), records.SessionMetaKey))
		if meta == nil {
			meta = map[string]any{}
		}

		rawPrev, hadPrevField := meta["metadata"]
		prevObj, prevIsMap := rawPrev.(map[string]any)
		hadLegacyEmpty := hadPrevField && (!prevIsMap || len(prevObj) == 0)

		merged := make(map[string]any)
		if prevIsMap {
			for k, v := range prevObj {
				merged[k] = util.DeepCloneJSON(v)
			}
		}

		// Top-level Merge-Patch: nil deletes top-level key; nested nil values are preserved.
		for k, v := range cleanPatch {
			if v == nil {
				delete(merged, k)
			} else {
				merged[k] = util.DeepCloneJSON(v)
			}
		}

		var nextMetaVal map[string]any
		if len(merged) > 0 {
			compact, mErr := util.MarshalNoEscape(merged)
			if mErr != nil || len(compact) > MaxSessionMetadataBytes {
				return errors.NewService("invalid-input", 400, "", map[string]any{
					"field":    "metadata",
					"maxBytes": MaxSessionMetadataBytes,
				})
			}
			nextMetaVal = merged
		}

		// Check canonical equality to short-circuit zero-write no-ops.
		prevCanonical := []byte("null")
		if prevIsMap && len(prevObj) > 0 {
			prevCanonical, _ = util.CanonicalJSONBytes(prevObj)
		}
		nextCanonical := []byte("null")
		if len(nextMetaVal) > 0 {
			nextCanonical, _ = util.CanonicalJSONBytes(nextMetaVal)
		}
		changed := !slices.Equal(prevCanonical, nextCanonical) || hadLegacyEmpty

		if !changed && !o.TouchUpdatedAt {
			if len(nextMetaVal) > 0 {
				result = cloneMap(nextMetaVal)
			}
			return nil
		}

		if len(nextMetaVal) > 0 {
			meta["metadata"] = nextMetaVal
		} else {
			delete(meta, "metadata")
		}
		if o.TouchUpdatedAt {
			meta["updatedAt"] = util.NowISO()
		}

		if _, cErr := s.core.CommitWithTimelineLocked(st, []storage.Change{{
			ID:    records.SessionMetaKey,
			Value: meta,
		}}, host.CommitOptions{EmitSafePoint: false}); cErr != nil {
			return cErr
		}

		if len(nextMetaVal) > 0 {
			result = cloneMap(nextMetaVal)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}

func overrideMapToStrings(src map[string]surface.ToolOverrideState) map[string]string {
	if len(src) == 0 {
		return nil
	}
	out := make(map[string]string, len(src))
	for k, v := range src {
		out[k] = string(v)
	}
	return out
}
