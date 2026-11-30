/** Orthogonal Directive = Control × BehaviorSet parser, Stage 1 commutative slot reducer, and Stage 2 joint preflight (Layer 2).
 *
 *  Zero business IAM / `Submitter` / legacy channel dependencies. Works uniformly across
 *  every Conversation in a Session (`main` or any child conversation). */
import { isReasoningEffort, type ReasoningEffort } from '../definitions/configOptions.js';
import type { ProfileDefinition } from '../definitions/profile.js';
import { ServiceError } from '../errors/serviceError.js';
import type { InputContentPart, StoredMessagePart } from '../llm/types.js';
import type { ActiveBinding, ConversationRecord } from '../records/conversation.js';
import type { HostSurfaceSnapshot } from '../server/surface.js';
import { canPersist, clone, isJsonObject, onlyKeys } from '../util/json.js';
import { conversationPoolBoundaryTools, type ModelBinding } from '../core/model/selection.js';
import { effectiveMaxOutputTokens } from '../core/model/request.js';
import {
  persistValidatedParts,
  validateInputContentParts,
  type ValidatedContentPart,
} from '../core/tool/imageArtifact.js';

export type DirectiveControl = 'followUp' | 'steer' | 'interrupt' | 'cancel';

export type DirectiveBehavior =
  | { readonly type: 'message'; readonly content: string | readonly InputContentPart[] }
  | { readonly type: 'model'; readonly model: string }
  | { readonly type: 'effort'; readonly effort: ReasoningEffort }
  | { readonly type: 'maxOutputTokens'; readonly maxOutputTokens: number }
  | { readonly type: 'instructions'; readonly preset?: string | null }
  | { readonly type: 'settlePolicy'; readonly preset: string | null }
  | { readonly type: 'tools'; readonly tools: readonly string[] | null }
  | { readonly type: 'allowAskUser'; readonly allowAskUser: boolean }
  | { readonly type: 'skills'; readonly skills: readonly string[] }
  | { readonly type: 'timeout'; readonly turnDurationMs: number | null }
  | { readonly type: 'sessionQuota'; readonly maxSessionTokens: number | null };

export type DirectiveOptions = {
  readonly requestId?: string;
  readonly branchId?: string;
  readonly closeConversation?: boolean;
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

export type ReducedBehaviorSet = {
  readonly message?: string;
  readonly messageParts?: readonly StoredMessagePart[];
  readonly model?: string;
  readonly effort?: ReasoningEffort;
  readonly maxOutputTokens?: number;
  readonly instructionsPreset?: string | null;
  readonly settlePreset?: string | null;
  readonly tools?: readonly string[] | null;
  readonly allowAskUser?: boolean;
  readonly skills?: readonly string[];
  readonly turnDurationMs?: number | null;
  readonly maxSessionTokens?: number | null;
};

const VALIDATED_PARTS = new WeakMap<ReducedBehaviorSet, readonly ValidatedContentPart[]>();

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

const VALID_CONTROLS: readonly DirectiveControl[] = ['followUp', 'steer', 'interrupt', 'cancel'];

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
    effort?: ReasoningEffort;
    maxOutputTokens?: number;
    instructionsPreset?: string | null;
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
      throw new ServiceError('conflicting-behaviors', 409, { slot });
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
        if (!isReasoningEffort(item.effort)) {
          throw new ServiceError('invalid-directive', 400, { slot });
        }
        out.effort = item.effort;
        break;
      }
      case 'maxOutputTokens': {
        onlyKeys(item, ['type', 'maxOutputTokens'], 'invalid-directive');
        if (typeof item.maxOutputTokens !== 'number' || !Number.isSafeInteger(item.maxOutputTokens) || item.maxOutputTokens < 1) {
          throw new ServiceError('invalid-directive', 400, { slot });
        }
        out.maxOutputTokens = item.maxOutputTokens;
        break;
      }
      case 'instructions': {
        onlyKeys(item, ['type', 'preset'], 'invalid-directive');
        if (item.preset !== undefined && item.preset !== null && (typeof item.preset !== 'string' || item.preset === '')) {
          throw new ServiceError('invalid-directive', 400, { slot });
        }
        out.instructionsPreset = item.preset === undefined ? null : (item.preset as string | null);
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
        if (!Array.isArray(item.skills) || item.skills.some(s => typeof s !== 'string' || s === '')) {
          throw new ServiceError('invalid-directive', 400, { slot });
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
  if (options?.closeConversation !== undefined && control !== 'cancel') {
    throw new ServiceError('invalid-directive', 400, {
      control,
      reason: 'closeConversation-only-allowed-on-cancel',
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

export type PreflightResult = {
  readonly nextBinding: ActiveBinding;
  readonly nextMaxSessionTokens?: number | null;
};

/** Stage 2: Zero-side-effect joint preflight against Profile, ModelCatalog, and Conversation `toolPool`.
 *
 *  Fails atomically before ANY state mutation or journal write if:
 *  - Model is not in catalog or not in `profile.models.allowed`
 *  - Target model's `reasoningEfforts` does not support the resolved `effort`
 *  - `maxOutputTokens` exceeds target model/provider output ceiling
 *  - `instructions.preset` does not exist in `profile.instructionPresets`
 *  - `tools` attempts to exceed `conversation.toolPool` boundary (`403 tool-outside-pool`)
 *  - `allowAskUser: true` is requested when `profile.humanInteraction?.allowAskUser !== true` */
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

  // 1. Model validation
  const nextModel = reduced.model ?? current.model;
  const allowedModels = profile.models.allowed ?? [profile.models.default];
  if (reduced.model !== undefined && !allowedModels.includes(nextModel)) {
    throw new ServiceError('model-not-allowed', 400, { model: nextModel, allowed: allowedModels });
  }
  const modelBinding = catalog.get(nextModel);
  if (modelBinding === undefined) {
    throw new ServiceError('invalid-model', 400, { model: nextModel });
  }

  // 1b. Input modality validation against target model's `inputModalities` (defaults to `['text']`)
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

  // 2. Effort validation against target model's `reasoningEfforts`
  //    Per `provider.ts`, omitting `reasoningEfforts` allows any standard ReasoningEffort level;
  //    when `reasoningEfforts` IS declared, enforce membership strictly!
  let nextEffort = reduced.effort !== undefined ? reduced.effort : current.effort;
  const supportedEfforts = modelBinding.entry.reasoningEfforts;
  if (reduced.effort !== undefined) {
    if (supportedEfforts !== undefined && !supportedEfforts.includes(reduced.effort)) {
      throw new ServiceError('effort-not-supported', 400, {
        model: nextModel,
        effort: reduced.effort,
        supported: supportedEfforts,
      });
    }
  } else if (nextEffort !== undefined && supportedEfforts !== undefined && !supportedEfforts.includes(nextEffort)) {
    if (reduced.model !== undefined) {
      nextEffort = undefined;
    } else {
      throw new ServiceError('effort-not-supported', 400, {
        model: nextModel,
        effort: nextEffort,
        supported: supportedEfforts,
      });
    }
  }

  // 3. Output token cap validation
  const modelCap = effectiveMaxOutputTokens(modelBinding.entry, undefined, modelBinding.provider);
  let nextMaxOutputTokens = reduced.maxOutputTokens !== undefined
    ? reduced.maxOutputTokens
    : current.maxOutputTokens;
  if (reduced.maxOutputTokens !== undefined && reduced.maxOutputTokens > modelCap) {
    throw new ServiceError('max-output-tokens-exceeded', 400, {
      model: nextModel,
      requested: reduced.maxOutputTokens,
      limit: modelCap,
    });
  }
  if (nextMaxOutputTokens !== undefined && nextMaxOutputTokens > modelCap) {
    nextMaxOutputTokens = modelCap;
  }

  // 4. Instructions preset validation
  let nextInstructionsPreset = current.instructionsPreset;
  if (reduced.instructionsPreset !== undefined) {
    if (reduced.instructionsPreset === null) {
      nextInstructionsPreset = undefined;
    } else {
      if (profile.instructionPresets === undefined || !(reduced.instructionsPreset in profile.instructionPresets)) {
        throw new ServiceError('invalid-instructions-preset', 400, { preset: reduced.instructionsPreset });
      }
      nextInstructionsPreset = reduced.instructionsPreset;
    }
  }

  // 4b. `settlePolicy` preset validation against `profile.completion.settlePresets`
  let nextSettlePreset = current.settlePreset;
  if (reduced.settlePreset !== undefined) {
    if (reduced.settlePreset === null) {
      nextSettlePreset = null;
    } else {
      const presets = profile.completion.settlePresets;
      if (presets === undefined || !Object.hasOwn(presets, reduced.settlePreset)) {
        throw new ServiceError('invalid-directive', 400, {
          slot: 'settlePolicy',
          preset: reduced.settlePreset,
        });
      }
      nextSettlePreset = reduced.settlePreset;
    }
  }

  // 5. Monotonic tool narrowing against `conversation.toolPool` boundary (without memory overrides); `null` clears narrowing.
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

  // 6. `allowAskUser` monotonicity against profile declaration
  let nextAllowAskUser = current.allowAskUser;
  if (reduced.allowAskUser !== undefined) {
    if (reduced.allowAskUser && profile.humanInteraction?.allowAskUser !== true) {
      throw new ServiceError('invalid-directive', 400, { slot: 'allowAskUser', profileId: profile.id });
    }
    nextAllowAskUser = reduced.allowAskUser;
  }

  // 7. Skills validation
  let nextSkills = current.skills;
  if (reduced.skills !== undefined) {
    if (availableSkillIds !== undefined) {
      for (const skillId of reduced.skills) {
        if (!availableSkillIds.has(skillId)) {
          throw new ServiceError('skill-not-found', 404, { id: skillId });
        }
      }
    }
    nextSkills = [...reduced.skills];
  }

  // 8. Turn duration timeout override
  let nextTurnDurationMs = current.turnDurationMs;
  if (reduced.turnDurationMs !== undefined) {
    nextTurnDurationMs = reduced.turnDurationMs === null ? undefined : reduced.turnDurationMs;
  }

  const nextBinding: ActiveBinding = clone({
    model: nextModel,
    ...(nextEffort === undefined ? {} : { effort: nextEffort }),
    ...(nextMaxOutputTokens === undefined ? {} : { maxOutputTokens: nextMaxOutputTokens }),
    ...(nextInstructionsPreset === undefined ? {} : { instructionsPreset: nextInstructionsPreset }),
    ...(nextSettlePreset === undefined ? {} : { settlePreset: nextSettlePreset }),
    ...(nextTools === undefined ? {} : { tools: [...nextTools] }),
    allowAskUser: nextAllowAskUser,
    ...(nextSkills === undefined ? {} : { skills: [...nextSkills] }),
    ...(nextTurnDurationMs === undefined ? {} : { turnDurationMs: nextTurnDurationMs }),
  });

  return {
    nextBinding,
    ...(reduced.maxSessionTokens === undefined ? {} : { nextMaxSessionTokens: reduced.maxSessionTokens }),
  };
}
