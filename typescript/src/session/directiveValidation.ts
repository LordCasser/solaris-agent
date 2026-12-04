/** Stage 1 commutative slot reducer, Stage 2 joint preflight, and configure patch helpers (Layer 5). */
import { isReasoningEffort, type ReasoningEffort } from '../definitions/configOptions.js';
import type { ProfileDefinition } from '../definitions/profile.js';
import { isValidSkillId } from '../definitions/skill.js';
import { ServiceError } from '../errors/serviceError.js';
import type { InputContentPart, StoredMessagePart } from '../llm/types.js';
import type { ActiveBinding, ConversationRecord } from '../records/conversation.js';
import { effectiveMaxOutputTokens } from '../runtime/context/request.js';
import { resolveEffectiveEffort } from '../runtime/context/selection.js';
import { applyBindingDelta } from '../runtime/execution/boundary.js';
import type { DirectiveControl, ReducedBehaviorSet } from '../runtime/execution/types.js';
import {
  persistValidatedParts,
  validateInputContentParts,
  type ValidatedContentPart,
} from '../runtime/tools/imageArtifact.js';
import {
  resolveExecutionBindingOrThrow,
  type BindingFallbackPolicy,
  type BindingFallbackReason,
} from '../surface/bindingFallback.js';
import { resolveProfileAllowedSkillIds, validateExplicitSkillIds } from '../surface/skills.js';
import type { HostSurfaceSnapshot, ModelBinding } from '../surface/snapshot.js';
import { conversationPoolBoundaryTools } from '../surface/toolPool.js';
import { canPersist, clone, isJsonObject, onlyKeys } from '../util/json.js';

export type { DirectiveControl, ReducedBehaviorSet };

export type DirectiveBehavior =
  | { readonly type: 'message'; readonly content: string | readonly InputContentPart[] }
  | { readonly type: 'model'; readonly model: string }
  | { readonly type: 'effort'; readonly effort: ReasoningEffort | null }
  | { readonly type: 'maxOutputTokens'; readonly maxOutputTokens: number | null }
  | { readonly type: 'instructions'; readonly preset?: string | null }
  | { readonly type: 'settlePolicy'; readonly preset: string | null }
  | { readonly type: 'tools'; readonly tools: readonly string[] | null }
  | { readonly type: 'allowAskUser'; readonly allowAskUser: boolean }
  | { readonly type: 'skills'; readonly skills: readonly string[] }
  | { readonly type: 'timeout'; readonly turnDurationMs: number | null }
  | { readonly type: 'sessionQuota'; readonly maxSessionTokens: number | null };

export type ConfigureConversationPatch = {
  readonly model?: string;
  readonly effort?: ReasoningEffort | null;
  readonly maxOutputTokens?: number | null;
};

export type ConfigureConversationResult = {
  readonly conversation: ConversationRecord;
  readonly applied: 'immediate' | 'queued';
  readonly model: string;
  readonly effort?: ReasoningEffort;
  readonly maxOutputTokens?: number;
};

export type DirectiveOptions = {
  readonly requestId?: string;
  readonly branchId?: string;
  readonly reclaimQueuedInputs?: boolean;
  readonly cancelRunningTools?: boolean;
  readonly cascadeChildren?: boolean;
  readonly discardUncommittedDraft?: boolean;
};

export type DirectiveSubmission = {
  readonly control: DirectiveControl;
  readonly behaviors?: readonly DirectiveBehavior[];
  readonly options?: DirectiveOptions;
};

export type DirectiveResult = {
  readonly control: DirectiveControl;
  readonly conversationId: string;
  readonly requestId: string;
  readonly branchId: string;
  readonly accepted: boolean;
  readonly turnId?: string;
  readonly lifecycle: ConversationRecord['lifecycle'];
  readonly pauseReason?: ConversationRecord['pauseReason'];
  readonly binding: ActiveBinding;
  readonly replayed?: boolean;
};

export type PreflightResult = {
  readonly nextBinding: ActiveBinding;
  readonly nextMaxSessionTokens?: number | null;
};

const VALID_CONTROLS: readonly DirectiveControl[] = ['followUp', 'steer', 'interrupt', 'cancel'];

const ALLOWED_DIRECTIVE_OPTION_KEYS = [
  'requestId',
  'branchId',
  'reclaimQueuedInputs',
  'cancelRunningTools',
  'cascadeChildren',
  'discardUncommittedDraft',
] as const;

const VALIDATED_PARTS = new WeakMap<ReducedBehaviorSet, readonly ValidatedContentPart[]>();

/** Strictly validate `DirectiveOptions` keys (`400 invalid-input` on unknown fields including removed `closeConversation`). */
export function validateDirectiveOptions(options: unknown): void {
  if (options === undefined) return;
  if (!isJsonObject(options)) {
    throw new ServiceError('invalid-input', 400);
  }
  onlyKeys(options, ALLOWED_DIRECTIVE_OPTION_KEYS, 'invalid-input');
}

/** Persist any >8 KiB directive image parts to `<artifactsDir>/<sha256>.bin` AFTER Stage 2 preflight passes. */
export function materializeDirectiveMessageParts(
  reduced: ReducedBehaviorSet,
  artifactsDir: string,
): ReducedBehaviorSet {
  const validated = VALIDATED_PARTS.get(reduced);
  if (validated === undefined) return reduced;
  return {
    ...reduced,
    messageParts: persistValidatedParts(validated, artifactsDir),
  };
}

/** Stage 1: Pure commutative slot reduction.
 *  Order of behaviors never matters; duplicate slots in the same Directive fail with `conflicting-behaviors`. */
export function reduceBehaviorSet(behaviors: readonly DirectiveBehavior[] | undefined): ReducedBehaviorSet {
  if (behaviors === undefined || behaviors.length === 0) return {};
  if (!Array.isArray(behaviors)) {
    throw new ServiceError('invalid-directive', 400, { reason: 'behaviors-must-be-array' });
  }

  const seenSlots = new Set<string>();
  const out: {
    message?: string;
    messageParts?: readonly StoredMessagePart[];
    model?: string;
    effort?: ReasoningEffort | null;
    maxOutputTokens?: number | null;
    instructionPreset?: string | null;
    settlePreset?: string | null;
    tools?: readonly string[] | null;
    allowAskUser?: boolean;
    skills?: readonly string[];
    turnDurationMs?: number | null;
    maxSessionTokens?: number | null;
  } = {};
  let validatedParts: readonly ValidatedContentPart[] | undefined;

  for (const item of behaviors) {
    if (!isJsonObject(item) || typeof item.type !== 'string') {
      throw new ServiceError('invalid-directive', 400, { reason: 'invalid-behavior' });
    }
    const slot = item.type;
    if (seenSlots.has(slot)) {
      throw new ServiceError('conflicting-behaviors', 400, { slot });
    }
    seenSlots.add(slot);

    switch (slot) {
      case 'message': {
        onlyKeys(item, ['type', 'content'], 'invalid-directive');
        if (typeof item.content === 'string') {
          if (item.content.length === 0 || !canPersist(item.content)) {
            throw new ServiceError('invalid-directive', 400, { slot, reason: 'empty-message' });
          }
          out.message = item.content;
        } else if (Array.isArray(item.content)) {
          const checked = validateInputContentParts(item.content, {
            allowEmpty: false,
            structureErrorCode: 'invalid-directive',
          });
          out.message = checked.text;
          validatedParts = checked.parts;
          out.messageParts = checked.parts.map((part): StoredMessagePart =>
            part.type === 'text'
              ? { type: 'text', text: part.text }
              : {
                  type: 'image',
                  mediaType: part.mediaType,
                  bytes: part.bytes.length,
                  sha256: part.sha256,
                  ...(part.width !== undefined && part.height !== undefined
                    ? { width: part.width, height: part.height }
                    : {}),
                },
          );
        } else {
          throw new ServiceError('invalid-directive', 400, { slot, reason: 'empty-message' });
        }
        break;
      }
      case 'model': {
        onlyKeys(item, ['type', 'model'], 'invalid-directive');
        if (typeof item.model !== 'string' || item.model.trim().length === 0) {
          throw new ServiceError('invalid-directive', 400, { slot });
        }
        out.model = item.model.trim();
        break;
      }
      case 'effort': {
        onlyKeys(item, ['type', 'effort'], 'invalid-directive');
        if (item.effort === null) {
          out.effort = null;
        } else if (isReasoningEffort(item.effort)) {
          out.effort = item.effort;
        } else {
          throw new ServiceError('invalid-directive', 400, { slot });
        }
        break;
      }
      case 'maxOutputTokens': {
        onlyKeys(item, ['type', 'maxOutputTokens'], 'invalid-directive');
        if (item.maxOutputTokens === null) {
          out.maxOutputTokens = null;
        } else if (typeof item.maxOutputTokens === 'number' && Number.isSafeInteger(item.maxOutputTokens) && item.maxOutputTokens >= 1) {
          out.maxOutputTokens = item.maxOutputTokens;
        } else {
          throw new ServiceError('invalid-directive', 400, { slot });
        }
        break;
      }
      case 'instructions': {
        onlyKeys(item, ['type', 'preset'], 'invalid-directive');
        if (item.preset !== undefined && item.preset !== null && (typeof item.preset !== 'string' || item.preset === '')) {
          throw new ServiceError('invalid-directive', 400, { slot });
        }
        out.instructionPreset = item.preset === undefined ? null : (item.preset as string | null);
        break;
      }
      case 'settlePolicy': {
        onlyKeys(item, ['type', 'preset'], 'invalid-directive');
        if (item.preset !== null && (typeof item.preset !== 'string' || item.preset.trim().length === 0)) {
          throw new ServiceError('invalid-directive', 400, { slot });
        }
        out.settlePreset = item.preset === null ? null : item.preset.trim();
        break;
      }
      case 'tools': {
        onlyKeys(item, ['type', 'tools'], 'invalid-directive');
        if (item.tools === null) {
          out.tools = null;
        } else if (Array.isArray(item.tools) && !item.tools.some(t => typeof t !== 'string' || t === '')) {
          out.tools = [...new Set(item.tools as string[])];
        } else {
          throw new ServiceError('invalid-directive', 400, { slot });
        }
        break;
      }
      case 'allowAskUser': {
        onlyKeys(item, ['type', 'allowAskUser'], 'invalid-directive');
        if (typeof item.allowAskUser !== 'boolean') {
          throw new ServiceError('invalid-directive', 400, { slot });
        }
        out.allowAskUser = item.allowAskUser;
        break;
      }
      case 'skills': {
        onlyKeys(item, ['type', 'skills'], 'invalid-directive');
        if (!Array.isArray(item.skills)) {
          throw new ServiceError('invalid-input', 400, { slot, field: 'skills' });
        }
        for (const s of item.skills) {
          if (!isValidSkillId(s)) {
            throw new ServiceError('invalid-skill-id', 400, { slot, skillId: s });
          }
        }
        out.skills = [...new Set(item.skills as string[])];
        break;
      }
      case 'timeout': {
        onlyKeys(item, ['type', 'turnDurationMs'], 'invalid-directive');
        if (item.turnDurationMs !== null
          && (typeof item.turnDurationMs !== 'number' || !Number.isSafeInteger(item.turnDurationMs) || item.turnDurationMs < 1)) {
          throw new ServiceError('invalid-directive', 400, { slot });
        }
        out.turnDurationMs = item.turnDurationMs as number | null;
        break;
      }
      case 'sessionQuota': {
        onlyKeys(item, ['type', 'maxSessionTokens'], 'invalid-directive');
        if (item.maxSessionTokens !== null
          && (typeof item.maxSessionTokens !== 'number' || !Number.isSafeInteger(item.maxSessionTokens) || item.maxSessionTokens < 1)) {
          throw new ServiceError('invalid-directive', 400, { slot });
        }
        out.maxSessionTokens = item.maxSessionTokens as number | null;
        break;
      }
      default:
        throw new ServiceError('invalid-directive', 400, { slot, reason: 'unknown-behavior' });
    }
  }

  if (validatedParts !== undefined) {
    VALIDATED_PARTS.set(out, validatedParts);
  }
  return out;
}

/** Validate control-to-behavior constraints before Stage 2 preflight. */
export function validateDirectiveControl(
  control: DirectiveControl,
  reduced: ReducedBehaviorSet,
  options?: DirectiveOptions,
): void {
  if (!VALID_CONTROLS.includes(control)) {
    throw new ServiceError('invalid-directive', 400, { control });
  }
  validateDirectiveOptions(options);
  if (control === 'cancel') {
    const hasAnyBehavior = Object.keys(reduced).length > 0;
    if (hasAnyBehavior) {
      throw new ServiceError('invalid-directive', 400, {
        control,
        reason: 'cancel-accepts-no-behaviors',
      });
    }
  }
  if (control === 'followUp' && Object.keys(reduced).length === 0) {
    throw new ServiceError('invalid-directive', 400, {
      control,
      reason: 'empty-followup',
    });
  }
  if (control === 'steer' && Object.keys(reduced).length === 0) {
    throw new ServiceError('invalid-directive', 400, {
      control,
      reason: 'empty-steer',
    });
  }
  if (options?.cascadeChildren !== undefined && control !== 'cancel') {
    throw new ServiceError('invalid-directive', 400, {
      control,
      reason: 'cascadeChildren-only-allowed-on-cancel',
    });
  }
  if (options?.cancelRunningTools !== undefined && control !== 'cancel' && control !== 'interrupt') {
    throw new ServiceError('invalid-directive', 400, {
      control,
      reason: 'cancelRunningTools-only-allowed-on-cancel-or-interrupt',
    });
  }
}

/** Validate model/effort/maxOutputTokens overlay against a specific `ProfileDefinition` + `HostSurfaceSnapshot`.
 *  Shared by `preflightDirectiveBinding`, active-turn dual-surface verification, and `executeSessionConfigure`. */
export function validateModelBindingPatch(params: {
  readonly baseBinding: ActiveBinding;
  readonly reduced: Pick<ReducedBehaviorSet, 'model' | 'effort' | 'maxOutputTokens'>;
  readonly profile: ProfileDefinition;
  readonly catalog: ReadonlyMap<string, ModelBinding>;
}): {
  readonly nextModel: string;
  readonly modelBinding: ModelBinding;
  readonly nextEffort: ReasoningEffort | null | undefined;
  readonly nextMaxOutputTokens: number | undefined;
} {
  const { baseBinding, reduced, profile, catalog } = params;

  const nextModel = reduced.model ?? baseBinding.model;
  const allowedModels = profile.models.allowed ?? [profile.models.default];
  if (reduced.model !== undefined && !allowedModels.includes(nextModel)) {
    throw new ServiceError('model-not-allowed', 400, {
      model: nextModel,
      allowedModels: [...allowedModels],
    });
  }
  const modelBinding = catalog.get(nextModel);
  if (modelBinding === undefined) {
    throw new ServiceError('invalid-model', 400, { model: nextModel });
  }

  const supportedEfforts: readonly ReasoningEffort[] = modelBinding.entry.reasoningEfforts ?? [];
  let nextEffort: ReasoningEffort | null | undefined;
  if (reduced.effort !== undefined) {
    if (reduced.effort === null) {
      nextEffort = null;
    } else if (!isReasoningEffort(reduced.effort) || !supportedEfforts.includes(reduced.effort)) {
      throw new ServiceError('effort-not-allowed', 400, {
        model: nextModel,
        effort: reduced.effort,
        supportedEfforts: [...supportedEfforts],
      });
    } else {
      nextEffort = reduced.effort;
    }
  } else {
    nextEffort = baseBinding.effort;
    if (nextEffort !== undefined && nextEffort !== null && !supportedEfforts.includes(nextEffort)) {
      if (reduced.model !== undefined) {
        nextEffort = null;
      } else {
        throw new ServiceError('effort-not-allowed', 400, {
          model: nextModel,
          effort: nextEffort,
          supportedEfforts: [...supportedEfforts],
        });
      }
    }
  }

  const modelCap = effectiveMaxOutputTokens(modelBinding.entry, undefined, modelBinding.provider);
  let nextMaxOutputTokens: number | undefined;
  if (reduced.maxOutputTokens === null) {
    nextMaxOutputTokens = profile.models.maxOutputTokens !== undefined
      ? Math.min(profile.models.maxOutputTokens, modelCap)
      : undefined;
  } else if (reduced.maxOutputTokens !== undefined) {
    if (reduced.maxOutputTokens < 1 || reduced.maxOutputTokens > modelCap) {
      throw new ServiceError('invalid-sampling', 400, {
        maxOutputTokens: reduced.maxOutputTokens,
        limit: modelCap,
      });
    }
    nextMaxOutputTokens = reduced.maxOutputTokens;
  } else {
    nextMaxOutputTokens = baseBinding.maxOutputTokens ?? undefined;
    if (nextMaxOutputTokens !== undefined && nextMaxOutputTokens > modelCap) {
      nextMaxOutputTokens = modelCap;
    }
  }

  return { nextModel, modelBinding, nextEffort, nextMaxOutputTokens };
}

/** Stage 2: Zero-side-effect joint preflight against Profile, ModelCatalog, and Conversation `toolPool`. */
export function preflightDirectiveBinding(params: {
  readonly conversation: ConversationRecord;
  readonly profile: ProfileDefinition;
  readonly reduced: ReducedBehaviorSet;
  readonly catalog: ReadonlyMap<string, ModelBinding>;
  readonly surface: HostSurfaceSnapshot;
  readonly availableSkillIds?: ReadonlySet<string>;
}): PreflightResult {
  const { conversation, profile, reduced, catalog, surface, availableSkillIds } = params;
  const current = conversation.activeBinding;

  const { nextModel, modelBinding, nextEffort, nextMaxOutputTokens } = validateModelBindingPatch({
    baseBinding: current,
    reduced,
    profile,
    catalog,
  });

  const hasImageInDirective = reduced.messageParts?.some(part => part.type === 'image') === true;
  if (hasImageInDirective) {
    const supportedModalities = modelBinding.entry.inputModalities ?? ['text'];
    if (!supportedModalities.includes('image')) {
      throw new ServiceError('modality-not-supported', 400, {
        model: nextModel,
        modality: 'image',
      });
    }
  }

  let nextInstructionPreset = current.instructionPreset;
  if (reduced.instructionPreset !== undefined) {
    if (reduced.instructionPreset === null) {
      nextInstructionPreset = undefined;
    } else {
      const presets = profile.instructionPresets;
      if (presets === undefined || !Object.hasOwn(presets, reduced.instructionPreset)) {
        throw new ServiceError('invalid-instruction-preset', 400, { preset: reduced.instructionPreset });
      }
      nextInstructionPreset = reduced.instructionPreset;
    }
  }

  let nextSettlePreset = current.settlePreset;
  if (reduced.settlePreset !== undefined) {
    if (reduced.settlePreset === null) {
      nextSettlePreset = null;
    } else {
      const presets = profile.completion.settlePresets;
      if (presets === undefined || !Object.hasOwn(presets, reduced.settlePreset)) {
        throw new ServiceError('invalid-settle-preset', 400, {
          preset: reduced.settlePreset,
        });
      }
      nextSettlePreset = reduced.settlePreset;
    }
  }

  let nextTools: readonly string[] | undefined = current.tools;
  if (reduced.tools !== undefined) {
    if (reduced.tools === null) {
      nextTools = undefined;
    } else {
      const boundary = conversationPoolBoundaryTools(conversation, surface);
      const boundarySet = new Set(boundary);
      for (const name of reduced.tools) {
        if (!boundarySet.has(name)) {
          throw new ServiceError('tool-outside-pool', 403, {
            tool: name,
            poolMode: conversation.toolPool.mode,
          });
        }
      }
      nextTools = [...reduced.tools];
    }
  }

  let nextAllowAskUser = current.allowAskUser;
  if (reduced.allowAskUser !== undefined) {
    if (reduced.allowAskUser && profile.humanInteraction?.allowAskUser !== true) {
      throw new ServiceError('invalid-directive', 400, { slot: 'allowAskUser', profileId: profile.id });
    }
    nextAllowAskUser = reduced.allowAskUser;
  }

  let nextLoadedSkills: readonly string[] = current.loadedSkills;
  if (reduced.skills !== undefined) {
    const allowedSet = availableSkillIds ?? new Set(resolveProfileAllowedSkillIds(profile, surface.skills));
    nextLoadedSkills = validateExplicitSkillIds({
      skills: reduced.skills,
      serverSkills: surface.skills,
      allowedSet,
      profileId: profile.id,
    });
  }

  let nextTurnDurationMs = current.turnDurationMs;
  if (reduced.turnDurationMs !== undefined) {
    nextTurnDurationMs = reduced.turnDurationMs === null ? undefined : reduced.turnDurationMs;
  }

  const nextBinding: ActiveBinding = clone({
    model: nextModel,
    ...(nextEffort === undefined ? {} : { effort: nextEffort }),
    ...(nextMaxOutputTokens === undefined ? {} : { maxOutputTokens: nextMaxOutputTokens }),
    ...(nextInstructionPreset === undefined ? {} : { instructionPreset: nextInstructionPreset }),
    ...(nextSettlePreset === undefined ? {} : { settlePreset: nextSettlePreset }),
    ...(nextTools === undefined ? {} : { tools: [...nextTools] }),
    allowAskUser: nextAllowAskUser,
    loadedSkills: [...nextLoadedSkills],
    ...(nextTurnDurationMs === undefined ? {} : { turnDurationMs: nextTurnDurationMs }),
  });

  return {
    nextBinding,
    ...(reduced.maxSessionTokens === undefined ? {} : { nextMaxSessionTokens: reduced.maxSessionTokens }),
  };
}

export function resolveBaseForPatch(params: {
  readonly baseBinding: ActiveBinding;
  readonly reduced: Pick<ReducedBehaviorSet, 'model' | 'effort' | 'maxOutputTokens'>;
  readonly surface: HostSurfaceSnapshot;
  readonly policy: BindingFallbackPolicy;
  readonly sessionId: string;
  readonly conversationId: string;
  readonly profileId: string;
}): { readonly binding: ActiveBinding; readonly fallbackReason?: BindingFallbackReason } {
  const { baseBinding, reduced, surface, policy, sessionId, conversationId, profileId } = params;
  if (reduced.model !== undefined) {
    return { binding: baseBinding };
  }
  const profile = surface.profiles.get(profileId);
  const allowed = profile === undefined ? undefined : new Set(profile.models.allowed ?? [profile.models.default]);
  const modelValid =
    profile !== undefined
    && surface.modelCatalog.has(baseBinding.model)
    && allowed!.has(baseBinding.model);
  if (modelValid && reduced.effort !== undefined) {
    return { binding: baseBinding };
  }
  const resolved = resolveExecutionBindingOrThrow({
    surface,
    policy,
    sessionId,
    conversationId,
    profileId,
    currentBinding: baseBinding,
  });
  return {
    binding: resolved.binding,
    ...(resolved.fallbackReason === undefined ? {} : { fallbackReason: resolved.fallbackReason }),
  };
}

export function replayQueuedDeltaWithFallback(params: {
  readonly base: ActiveBinding;
  readonly delta: ReducedBehaviorSet;
  readonly surface: HostSurfaceSnapshot;
  readonly profile: ProfileDefinition;
  readonly policy: BindingFallbackPolicy;
  readonly sessionId: string;
  readonly conversationId: string;
}): { readonly binding: ActiveBinding; readonly fallbackReason?: BindingFallbackReason } {
  const { base, delta, surface, profile, policy, sessionId, conversationId } = params;
  const merged = applyBindingDelta(base, delta, surface.modelCatalog, profile);
  const resolved = resolveExecutionBindingOrThrow({
    surface,
    policy,
    sessionId,
    conversationId,
    profileId: profile.id,
    currentBinding: merged,
  });
  return {
    binding: resolved.binding,
    ...(resolved.fallbackReason === undefined ? {} : { fallbackReason: resolved.fallbackReason }),
  };
}

export function parseConfigurePatch(raw: unknown): ReducedBehaviorSet {
  if (!isJsonObject(raw)) {
    throw new ServiceError('invalid-arguments', 400);
  }
  onlyKeys(raw, ['model', 'effort', 'maxOutputTokens'], 'invalid-arguments');
  const hasModel = Object.hasOwn(raw, 'model') && raw.model !== undefined;
  const hasEffort = Object.hasOwn(raw, 'effort') && raw.effort !== undefined;
  const hasMaxOut = Object.hasOwn(raw, 'maxOutputTokens') && raw.maxOutputTokens !== undefined;
  if (!hasModel && !hasEffort && !hasMaxOut) {
    throw new ServiceError('invalid-arguments', 400, { reason: 'empty-configure-patch' });
  }
  const out: {
    model?: string;
    effort?: ReasoningEffort | null;
    maxOutputTokens?: number | null;
  } = {};
  if (hasModel) {
    if (typeof raw.model !== 'string' || raw.model.length === 0) {
      throw new ServiceError('invalid-arguments', 400, { field: 'model' });
    }
    out.model = raw.model;
  }
  if (hasEffort) {
    if (raw.effort === null) {
      out.effort = null;
    } else if (typeof raw.effort === 'string' && raw.effort.length > 0) {
      out.effort = raw.effort as ReasoningEffort;
    } else {
      throw new ServiceError('invalid-arguments', 400, { field: 'effort' });
    }
  }
  if (hasMaxOut) {
    if (raw.maxOutputTokens === null) {
      out.maxOutputTokens = null;
    } else if (typeof raw.maxOutputTokens === 'number' && Number.isSafeInteger(raw.maxOutputTokens)) {
      out.maxOutputTokens = raw.maxOutputTokens;
    } else {
      throw new ServiceError('invalid-arguments', 400, { field: 'maxOutputTokens' });
    }
  }
  return out;
}

export function buildUpdatedBinding(
  baseBinding: ActiveBinding,
  validated: ReturnType<typeof validateModelBindingPatch>,
): ActiveBinding {
  const { effort: _prevEffort, maxOutputTokens: _prevMaxOut, ...restBase } = baseBinding;
  return clone({
    ...restBase,
    model: validated.nextModel,
    ...(validated.nextEffort === undefined ? {} : { effort: validated.nextEffort }),
    ...(validated.nextMaxOutputTokens === undefined ? {} : { maxOutputTokens: validated.nextMaxOutputTokens }),
  });
}

/** Build the unified host `configure()` receipt with consistent optional-field omission (`effort` / `maxOutputTokens`). */
export function formatConfigureConversationResult(
  record: ConversationRecord,
  applied: 'immediate' | 'queued',
  projectedBinding: ActiveBinding,
): ConfigureConversationResult {
  const effBinding = applied === 'immediate' ? record.activeBinding : projectedBinding;
  const effectiveEffort = resolveEffectiveEffort(effBinding);
  return {
    conversation: record,
    applied,
    model: effBinding.model,
    ...(effectiveEffort === null ? {} : { effort: effectiveEffort }),
    ...(effBinding.maxOutputTokens === undefined || effBinding.maxOutputTokens === null
      ? {}
      : { maxOutputTokens: effBinding.maxOutputTokens }),
  };
}
