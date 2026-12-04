/** Global live `modelDefaults()` projection and open `bindingFallback` resolution policy (Layer 3). */
import { isReasoningEffort, type ReasoningEffort } from '../definitions/configOptions.js';
import type { ProfileDefinition } from '../definitions/profile.js';
import type { InputModality, ProviderModel, ProviderType } from '../definitions/provider.js';
import { ServiceError } from '../errors/serviceError.js';
import type { ActiveBinding } from '../records/conversation.js';
import { clone, isJsonObject } from '../util/json.js';
import type { HostSurfaceSnapshot, ModelBinding } from './snapshot.js';

export type BindingFallbackReason = 'effort-unsupported' | 'model-unavailable';

export type BindingFallbackPhase = 'surface_update' | 'open' | 'rebind' | 'rewind' | 'execution';

export type ModelCapabilitySummary = {
  readonly model: string;
  readonly providerId: string;
  readonly protocol: ProviderType;
  readonly contextTokens: number;
  readonly maxOutputTokens: number;
  readonly reasoningEfforts: readonly ReasoningEffort[];
  readonly inputModalities: readonly InputModality[];
};

export type ProfileModelDefaults = {
  readonly profileId: string;
  readonly defaultModel: string;
  readonly defaultEffort: ReasoningEffort | null;
  /** Effort tier derived by the built-in fallback policy for this profile's default model
   *  (does NOT predict custom callback decisions; birth-time omitted `effort` only adopts a compatible `defaultEffort`). */
  readonly fallbackEffort: ReasoningEffort | null;
  readonly defaultMaxOutputTokens: number | null;
  readonly allowedModels: readonly string[];
};

export type ModelDefaultsSnapshot = {
  readonly generation: number;
  readonly defaultProfileId: string;
  readonly profiles: Readonly<Record<string, ProfileModelDefaults>>;
  readonly models: Readonly<Record<string, ModelCapabilitySummary>>;
};

export type BindingFallbackContext = {
  readonly reason: BindingFallbackReason;
  readonly phase: BindingFallbackPhase;
  readonly sessionId: string;
  readonly conversationId: string;
  readonly profileId: string;
  readonly currentBinding: {
    readonly model: string;
    readonly effort: ReasoningEffort | null;
    readonly maxOutputTokens: number | null;
  };
  readonly liveDefaults: ModelDefaultsSnapshot;
};

export type BindingFallbackDecision =
  | {
      readonly action: 'fallback';
      readonly model?: string;
      readonly effort?: ReasoningEffort | null;
      readonly maxOutputTokens?: number | null;
    }
  | {
      readonly action: 'reject';
    };

export type ResolveBindingFallback = (ctx: BindingFallbackContext) => BindingFallbackDecision;

export type BindingFallbackPolicy = 'fallback' | 'strict' | ResolveBindingFallback;

export const DEFAULT_BINDING_FALLBACK: BindingFallbackPolicy = 'fallback';

function asciiCompare(a: string, b: string): number {
  return a < b ? -1 : a > b ? 1 : 0;
}

/** Validate `AgentServerOptions.bindingFallback` during server assembly (`400 invalid-server-config` on invalid). */
export function validateBindingFallbackPolicy(value: unknown): BindingFallbackPolicy {
  if (value === undefined) return DEFAULT_BINDING_FALLBACK;
  if (value === 'fallback' || value === 'strict' || typeof value === 'function') {
    return value as BindingFallbackPolicy;
  }
  throw new ServiceError('invalid-server-config', 400, { field: 'bindingFallback' });
}

/** Unified 3-tier built-in fallback effort rule (used ONLY for `bindingFallback` and `server.modelDefaults().profiles[id].fallbackEffort`;
 *  NEVER alters birth-time `resolveInitialBinding` or explicit model-switch omitted `effort` -> `null` semantics):
 *  1. `profile.models.defaultEffort` if configured and supported by `targetEntry.reasoningEfforts ?? []`;
 *  2. sole supported effort tier if `(targetEntry.reasoningEfforts ?? []).length === 1`;
 *  3. otherwise `null` (omit `effort` on the wire so upstream LLM default applies). */
export function resolveFallbackEffort(
  profile: ProfileDefinition,
  targetEntry: ProviderModel,
): ReasoningEffort | null {
  const supported = targetEntry.reasoningEfforts ?? [];
  if (profile.models.defaultEffort !== undefined && supported.includes(profile.models.defaultEffort)) {
    return profile.models.defaultEffort;
  }
  if (supported.length === 1) {
    return supported[0]!;
  }
  return null;
}

const modelDefaultsCache = new WeakMap<HostSurfaceSnapshot, ModelDefaultsSnapshot>();

/** Zero-side-effect, O(1) cached per-snapshot, secret-free live projection of default models & capabilities from a `HostSurfaceSnapshot`. */
export function projectModelDefaults(surface: HostSurfaceSnapshot): ModelDefaultsSnapshot {
  const cached = modelDefaultsCache.get(surface);
  if (cached !== undefined) return cached;

  const profiles: Record<string, ProfileModelDefaults> = {};
  for (const profileId of [...surface.profiles.keys()].sort(asciiCompare)) {
    const profile = surface.profiles.get(profileId)!;
    const defaultBinding = surface.modelCatalog.get(profile.models.default);
    const allowedModels = Object.freeze([...(profile.models.allowed ?? [profile.models.default])]);
    profiles[profileId] = Object.freeze({
      profileId,
      defaultModel: profile.models.default,
      defaultEffort: profile.models.defaultEffort ?? null,
      fallbackEffort: defaultBinding === undefined
        ? null
        : resolveFallbackEffort(profile, defaultBinding.entry),
      defaultMaxOutputTokens: profile.models.maxOutputTokens ?? null,
      allowedModels,
    });
  }

  const models: Record<string, ModelCapabilitySummary> = {};
  for (const modelKey of [...surface.modelCatalog.keys()].sort(asciiCompare)) {
    const binding = surface.modelCatalog.get(modelKey)!;
    models[modelKey] = Object.freeze({
      model: binding.model,
      providerId: binding.provider.id,
      protocol: binding.provider.type ?? 'chat-completions',
      contextTokens: binding.entry.contextTokens,
      maxOutputTokens: binding.entry.maxOutputTokens,
      reasoningEfforts: Object.freeze([...(binding.entry.reasoningEfforts ?? [])]),
      inputModalities: Object.freeze([...(binding.entry.inputModalities ?? ['text'])]),
    });
  }

  const snapshot: ModelDefaultsSnapshot = Object.freeze({
    generation: surface.generation,
    defaultProfileId: surface.defaultProfileId,
    profiles: Object.freeze(profiles),
    models: Object.freeze(models),
  });
  modelDefaultsCache.set(surface, snapshot);
  return snapshot;
}

export type BindingFallbackResolution =
  | {
      readonly kind: 'valid';
      readonly binding: ActiveBinding;
      readonly catalogBinding: ModelBinding;
    }
  | {
      readonly kind: 'fallback';
      readonly binding: ActiveBinding;
      readonly catalogBinding: ModelBinding;
      readonly reason: BindingFallbackReason;
    }
  | {
      readonly kind: 'reject';
      readonly reason: BindingFallbackReason;
      readonly model: string;
      readonly effort: ReasoningEffort | null;
      readonly supportedEfforts: readonly ReasoningEffort[];
    }
  | {
      readonly kind: 'invalid-fallback';
      readonly reason: BindingFallbackReason;
      readonly error: ServiceError;
    }
  | {
      readonly kind: 'missing-profile';
      readonly profileId: string;
    };

const FALLBACK_DECISION_KEYS: ReadonlySet<string> = new Set(['action', 'model', 'effort', 'maxOutputTokens']);

function buildMaterializedBinding(
  currentBinding: ActiveBinding,
  targetModel: string,
  targetEffort: ReasoningEffort | null,
  targetMaxOut: number | undefined,
): ActiveBinding {
  const { maxOutputTokens: _prevMax, effort: _prevEffort, ...rest } = currentBinding;
  return clone({
    ...rest,
    model: targetModel,
    effort: targetEffort,
    ...(targetMaxOut === undefined ? {} : { maxOutputTokens: targetMaxOut }),
  });
}

function clampInheritedMaxOut(
  inherited: number | null | undefined,
  entry: ProviderModel,
): number | undefined {
  if (inherited === undefined || inherited === null) return undefined;
  return Math.min(inherited, entry.maxOutputTokens);
}

/** Unified pure resolver for persisted `(model, effort, maxOutputTokens)` bindings across
 *  `surface_update`, `open`, `rebind`, `rewind`, and `execution` (write & read/auxiliary paths). */
export function resolveBindingWithFallback(params: {
  readonly surface: HostSurfaceSnapshot;
  readonly policy: BindingFallbackPolicy;
  readonly phase: BindingFallbackPhase;
  readonly sessionId: string;
  readonly conversationId: string;
  readonly profileId: string;
  readonly currentBinding: ActiveBinding;
}): BindingFallbackResolution {
  const { surface, policy, phase, sessionId, conversationId, profileId, currentBinding } = params;
  const profile = surface.profiles.get(profileId);
  if (profile === undefined) {
    return { kind: 'missing-profile', profileId };
  }

  const allowedModels = new Set<string>(profile.models.allowed ?? [profile.models.default]);
  const existingCatalog = surface.modelCatalog.get(currentBinding.model);
  const modelOk = existingCatalog !== undefined && allowedModels.has(currentBinding.model);
  const existingSupported: readonly ReasoningEffort[] = existingCatalog?.entry.reasoningEfforts ?? [];
  const currentEffort: ReasoningEffort | null = currentBinding.effort ?? null;

  let reason: BindingFallbackReason;
  if (modelOk) {
    const effortOk = currentEffort === null || existingSupported.includes(currentEffort);
    if (effortOk) {
      return {
        kind: 'valid',
        binding: currentBinding,
        catalogBinding: existingCatalog,
      };
    }
    reason = 'effort-unsupported';
  } else {
    reason = 'model-unavailable';
  }

  if (policy === 'strict') {
    return {
      kind: 'reject',
      reason,
      model: currentBinding.model,
      effort: currentEffort,
      supportedEfforts: [...existingSupported],
    };
  }

  const defaultTargetModel = reason === 'effort-unsupported'
    ? currentBinding.model
    : profile.models.default;

  if (policy === 'fallback') {
    const targetCatalog = surface.modelCatalog.get(defaultTargetModel);
    if (targetCatalog === undefined || !allowedModels.has(defaultTargetModel)) {
      return {
        kind: 'reject',
        reason,
        model: currentBinding.model,
        effort: currentEffort,
        supportedEfforts: [...existingSupported],
      };
    }
    const targetEffort = resolveFallbackEffort(profile, targetCatalog.entry);
    const targetMaxOut = clampInheritedMaxOut(currentBinding.maxOutputTokens, targetCatalog.entry);
    return {
      kind: 'fallback',
      binding: buildMaterializedBinding(currentBinding, targetCatalog.model, targetEffort, targetMaxOut),
      catalogBinding: targetCatalog,
      reason,
    };
  }

  // Custom synchronous callback `ResolveBindingFallback`.
  const invalidFallback = (detailReason: string, extra?: Record<string, unknown>): BindingFallbackResolution => ({
    kind: 'invalid-fallback',
    reason,
    error: new ServiceError('invalid-fallback-binding', 400, {
      reason: detailReason,
      fallbackReason: reason,
      phase,
      sessionId,
      conversationId,
      profileId,
      ...(extra ?? {}),
    }),
  });

  const ctx: BindingFallbackContext = {
    reason,
    phase,
    sessionId,
    conversationId,
    profileId,
    currentBinding: {
      model: currentBinding.model,
      effort: currentEffort,
      maxOutputTokens: currentBinding.maxOutputTokens ?? null,
    },
    liveDefaults: projectModelDefaults(surface),
  };

  let decision: unknown;
  try {
    decision = policy(ctx);
  } catch {
    return invalidFallback('callback-threw');
  }

  if (
    decision === null
    || typeof decision !== 'object'
    || Array.isArray(decision)
    || typeof (decision as { then?: unknown }).then === 'function'
    || !isJsonObject(decision)
  ) {
    return invalidFallback('invalid-decision-shape');
  }

  const action = decision.action;
  if (action === 'reject') {
    if (Object.keys(decision).some(k => k !== 'action')) {
      return invalidFallback('unexpected-keys');
    }
    return {
      kind: 'reject',
      reason,
      model: currentBinding.model,
      effort: currentEffort,
      supportedEfforts: [...existingSupported],
    };
  }

  if (action !== 'fallback') {
    return invalidFallback('invalid-action');
  }

  for (const key of Object.keys(decision)) {
    if (!FALLBACK_DECISION_KEYS.has(key)) {
      return invalidFallback('unexpected-keys', { key });
    }
  }

  let chosenModel: string;
  if (decision.model !== undefined) {
    if (typeof decision.model !== 'string' || decision.model.length === 0) {
      return invalidFallback('invalid-model');
    }
    chosenModel = decision.model;
  } else {
    chosenModel = defaultTargetModel;
  }

  if (!allowedModels.has(chosenModel)) {
    return invalidFallback('model-not-allowed', { model: chosenModel });
  }
  const targetCatalog = surface.modelCatalog.get(chosenModel);
  if (targetCatalog === undefined) {
    return invalidFallback('model-not-registered', { model: chosenModel });
  }
  const targetSupported = targetCatalog.entry.reasoningEfforts ?? [];

  let chosenEffort: ReasoningEffort | null;
  if (decision.effort === null) {
    chosenEffort = null;
  } else if (decision.effort !== undefined) {
    if (!isReasoningEffort(decision.effort) || !targetSupported.includes(decision.effort)) {
      return invalidFallback('effort-not-allowed', {
        model: chosenModel,
        effort: decision.effort,
        supportedEfforts: [...targetSupported],
      });
    }
    chosenEffort = decision.effort;
  } else {
    chosenEffort = resolveFallbackEffort(profile, targetCatalog.entry);
  }

  let chosenMaxOut: number | undefined;
  if (decision.maxOutputTokens === null) {
    chosenMaxOut = undefined;
  } else if (decision.maxOutputTokens !== undefined) {
    if (
      typeof decision.maxOutputTokens !== 'number'
      || !Number.isSafeInteger(decision.maxOutputTokens)
      || decision.maxOutputTokens < 1
      || decision.maxOutputTokens > targetCatalog.entry.maxOutputTokens
    ) {
      return invalidFallback('invalid-max-output-tokens', {
        maxOutputTokens: decision.maxOutputTokens,
        limit: targetCatalog.entry.maxOutputTokens,
      });
    }
    chosenMaxOut = decision.maxOutputTokens;
  } else {
    chosenMaxOut = clampInheritedMaxOut(currentBinding.maxOutputTokens, targetCatalog.entry);
  }

  return {
    kind: 'fallback',
    binding: buildMaterializedBinding(currentBinding, targetCatalog.model, chosenEffort, chosenMaxOut),
    catalogBinding: targetCatalog,
    reason,
  };
}

/** Resolve a persisted binding in `'execution'` phase (write or read/auxiliary consumer), throwing the canonical error on rejection or invalid callback. */
export function resolveExecutionBindingOrThrow(params: {
  readonly surface: HostSurfaceSnapshot;
  readonly policy: BindingFallbackPolicy;
  readonly sessionId: string;
  readonly conversationId: string;
  readonly profileId: string;
  readonly currentBinding: ActiveBinding;
}): {
  readonly binding: ActiveBinding;
  readonly catalogBinding: ModelBinding;
  readonly fallbackReason?: BindingFallbackReason;
} {
  const res = resolveBindingWithFallback({
    ...params,
    phase: 'execution',
  });
  if (res.kind === 'valid') {
    return { binding: res.binding, catalogBinding: res.catalogBinding };
  }
  if (res.kind === 'fallback') {
    return { binding: res.binding, catalogBinding: res.catalogBinding, fallbackReason: res.reason };
  }
  if (res.kind === 'invalid-fallback') {
    throw res.error;
  }
  if (res.kind === 'missing-profile') {
    throw new ServiceError('profile-not-found', 404, { profileId: res.profileId });
  }
  throw new ServiceError('implementation-incompatible', 409, {
    conversationId: params.conversationId,
    profileId: params.profileId,
    reason: res.reason,
    model: res.model,
    ...(res.effort === null ? {} : { effort: res.effort }),
    ...(res.reason === 'effort-unsupported' ? { supportedEfforts: [...res.supportedEfforts] } : {}),
  });
}
