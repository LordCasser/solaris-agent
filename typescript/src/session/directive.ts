/** Orthogonal Directive = Control × BehaviorSet parser, Stage 1 commutative slot reducer, Stage 2 joint preflight, and Stage 3 execution (Layer 2).
 *
 *  Zero business IAM / `Submitter` / legacy channel dependencies. Works uniformly across
 *  every Conversation in a Session (`main` or any child conversation). */
import { isReasoningEffort, type ReasoningEffort } from '../definitions/configOptions.js';
import type { ProfileDefinition } from '../definitions/profile.js';
import { isValidSkillId } from '../definitions/skill.js';
import { ServiceError } from '../errors/serviceError.js';
import type { InputContentPart, StoredMessagePart } from '../llm/types.js';
import {
  conversationChange,
  loadQueuedPendingDirectives,
  pendingDirectiveChange,
  pendingDirectiveKey,
  sessionMetaChange,
  type ActiveBinding,
  type ConversationRecord,
  type PauseReason,
  type SessionMetaRecord,
} from '../records/conversation.js';
import { effectiveMaxOutputTokens } from '../runtime/context/request.js';
import { applyBindingDelta, hasDirectiveMessage } from '../runtime/execution/boundary.js';
import type { ConversationTurnDriver } from '../runtime/execution/turnDriver.js';
import type { DirectiveControl, ReducedBehaviorSet } from '../runtime/execution/types.js';
import {
  persistValidatedParts,
  validateInputContentParts,
  type ValidatedContentPart,
} from '../runtime/tools/imageArtifact.js';
import type { Change } from '../storage/journal.js';
import { resolveProfileAllowedSkillIds, validateExplicitSkillIds } from '../surface/skills.js';
import type { CommitMutex, HostSurfaceSnapshot, ModelBinding } from '../surface/snapshot.js';
import { conversationPoolBoundaryTools } from '../surface/toolPool.js';
import { newRef } from '../util/ids.js';
import { canPersist, canonicalJson, clone, isJsonObject, onlyKeys } from '../util/json.js';
import { now } from '../util/time.js';
import type { ConversationRegistry } from './registry.js';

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

  // 1. Model validation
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

  // 2. Effort validation against target model's `reasoningEfforts` (absent means `[]`)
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

  // 3. Output token cap validation (explicit out-of-range -> 400 invalid-sampling; null resets via clamped profile default)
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

  // 4. Instruction preset validation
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

  // 4b. `settlePolicy` preset validation against `profile.completion.settlePresets`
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

  // 7. Skills validation (`activeBinding.loadedSkills` exact replacement; `[]` clears all pinned skills)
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

  // 8. Turn duration timeout override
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

export type DirectiveExecutionContext = {
  readonly artifactsDir: string;
  readonly commitMutex: CommitMutex;
  readonly registry: ConversationRegistry;
  readonly drivers: ReadonlyMap<string, ConversationTurnDriver>;
  readonly inFlightDirectives: Map<string, { fingerprint: string; promise: Promise<DirectiveResult> }>;
  requireOpen(): void;
  requireCompatible(): void;
  isCompatible(): boolean;
  isClosing(conversationId: string): boolean;
  closeConversationSubtree(
    conversationId: string,
    options?: {
      readonly skipCompatibleCheck?: boolean;
      readonly buildExtraChanges?: (conv: ConversationRecord) => readonly Change[];
    },
  ): Promise<{ readonly conversationId: string; readonly lifecycle: 'closed'; readonly closedAt: string; readonly closedSubtreeCount: number; readonly alreadyClosed: boolean }>;
  getBranchRecords(): ReadonlyMap<string, unknown>;
  getSurface(): HostSurfaceSnapshot;
  ensureDriver(conversationId: string): ConversationTurnDriver;
};

/** Stage 1-3 directive submission with single-flight idempotency, atomic preflight, and driver dispatch. */
export async function executeSessionDirective(
  ctx: DirectiveExecutionContext,
  conversationId: string,
  control: DirectiveControl,
  behaviors?: readonly DirectiveBehavior[],
  options?: DirectiveOptions,
): Promise<DirectiveResult> {
  ctx.requireOpen();
  const requestId = options?.requestId ?? newRef();

  // Stage 1: Commutative slot reduction & control constraints (zero side effects!)
  const reduced = reduceBehaviorSet(behaviors);
  validateDirectiveControl(control, reduced, options);

  const closeConv = options?.closeConversation === true;
  const reclaimQueued = options?.reclaimQueuedInputs ?? (control === 'cancel');
  const cancelRunningTools = options?.cancelRunningTools ?? (control === 'cancel');
  const cascadeChildren = options?.cascadeChildren ?? (control === 'cancel');
  const discardUncommittedDraft = options?.discardUncommittedDraft ?? false;

  const fingerprint = canonicalJson({
    control,
    reduced,
    closeConversation: closeConv,
    reclaimQueuedInputs: reclaimQueued,
    cancelRunningTools,
    cascadeChildren,
    discardUncommittedDraft,
  });
  const idemKey = `directive:${conversationId}:${requestId}`;

  // Single-flight deduplication for concurrent identical requestIds.
  const activeInFlight = ctx.inFlightDirectives.get(idemKey);
  if (activeInFlight !== undefined) {
    if (activeInFlight.fingerprint !== fingerprint) {
      throw new ServiceError('request-id-conflict', 409, { requestId, conversationId });
    }
    const res = await activeInFlight.promise;
    return { ...res, replayed: true };
  }

  const workPromise = (async (): Promise<DirectiveResult> => {
    if (control === 'cancel') {
      // Stage 2 (cancel): atomic preflight + idempotency check under lock.
      const cancelPre = await ctx.commitMutex.run(async () => {
        ctx.requireOpen();
        const existing = ctx.getBranchRecords().get(idemKey);
        if (isJsonObject(existing)) {
          if (existing.fingerprint === fingerprint && isJsonObject(existing.result)) {
            return { replayed: true as const, result: clone(existing.result) as DirectiveResult };
          }
          throw new ServiceError('request-id-conflict', 409, { requestId, conversationId });
        }
        // Universal `cancel` remains available even when `compatible === false`
        // so drifted sessions with active HITL can always be cancelled and then rebound.
        const conv = ctx.registry.peek(conversationId);
        if (conv === undefined) throw new ServiceError('conversation-not-found', 404, { conversationId });
        if (conv.lifecycle === 'closed' || ctx.isClosing(conversationId)) {
          throw new ServiceError('conversation-closed', 409, { conversationId });
        }
        if (closeConv && conversationId === ctx.registry.rootConversationId) {
          throw new ServiceError('cannot-close-root', 409, { conversationId });
        }
        if (options?.branchId !== undefined && options.branchId !== conv.activeBranchId) {
          throw new ServiceError('stale-branch', 409, {
            expected: conv.activeBranchId,
            actual: options.branchId,
          });
        }
        return { replayed: false as const };
      });
      if (cancelPre.replayed) {
        return { ...cancelPre.result, replayed: true };
      }

      if (closeConv) {
        let capturedOutcome: DirectiveResult | null = null;
        await ctx.closeConversationSubtree(conversationId, {
          skipCompatibleCheck: true,
          buildExtraChanges: closedConv => {
            const res: DirectiveResult = {
              control,
              conversationId,
              requestId,
              branchId: closedConv.activeBranchId,
              accepted: true,
              lifecycle: closedConv.lifecycle,
              binding: closedConv.activeBinding,
            };
            capturedOutcome = res;
            return [{
              id: idemKey,
              value: { requestId, control, fingerprint, result: res, createdAt: now() },
            }];
          },
        });
        if (capturedOutcome !== null) return capturedOutcome;
        const latest = ctx.registry.get(conversationId)!;
        return {
          control,
          conversationId,
          requestId,
          branchId: latest.activeBranchId,
          accepted: true,
          lifecycle: latest.lifecycle,
          binding: latest.activeBinding,
        };
      }

      // Cancel strict descendants bottom-up when `cascadeChildren` is enabled (default true) without closing persistent descendants.
      if (cascadeChildren) {
        const descendants = ctx.registry.subtreeIds(conversationId).filter(id => id !== conversationId).reverse();
        for (const cid of descendants) {
          const rec = ctx.registry.peek(cid);
          if (rec === undefined || rec.lifecycle === 'closed' || ctx.isClosing(cid)) continue;
          await ctx.ensureDriver(cid).submitCancel(newRef(), false, undefined, true);
        }
      }

      // Cancel target conversation AND persist directive idempotency record in ONE atomic commit batch.
      let capturedOutcome: DirectiveResult | null = null;
      await ctx.ensureDriver(conversationId).submitCancel(
        requestId,
        false,
        nextConv => {
          const res: DirectiveResult = {
            control,
            conversationId,
            requestId,
            branchId: nextConv.activeBranchId,
            accepted: true,
            lifecycle: nextConv.lifecycle,
            binding: nextConv.activeBinding,
          };
          capturedOutcome = res;
          return [{
            id: idemKey,
            value: { requestId, control, fingerprint, result: res, createdAt: now() },
          }];
        },
        reclaimQueued,
      );
      if (capturedOutcome !== null) return capturedOutcome;
      const latest = ctx.registry.get(conversationId)!;
      return {
        control,
        conversationId,
        requestId,
        branchId: latest.activeBranchId,
        accepted: true,
        lifecycle: latest.lifecycle,
        binding: latest.activeBinding,
      };
    }

    // Stage 2 + 3 (`followUp` / `steer` / `interrupt`): ONE single commitMutex acquisition & ONE atomic batch.
    return await ctx.commitMutex.run(async () => {
      ctx.requireOpen();
      const branchRecords = ctx.getBranchRecords();
      const existing = branchRecords.get(idemKey);
      if (isJsonObject(existing)) {
        if (existing.fingerprint === fingerprint && isJsonObject(existing.result)) {
          // If a durably queued directive survived SIGKILL and has not yet been drained,
          // replaying the identical requestId while the conversation is idle wakes it cleanly.
          const pendingRec = branchRecords.get(pendingDirectiveKey(conversationId, requestId));
          const convRec = ctx.registry.peek(conversationId);
          if (isJsonObject(pendingRec) && pendingRec.status === 'queued' && convRec?.lifecycle === 'idle' && ctx.isCompatible()) {
            ctx.ensureDriver(conversationId).wakeForPendingWork('queued');
          }
          return { ...(clone(existing.result) as DirectiveResult), replayed: true };
        }
        throw new ServiceError('request-id-conflict', 409, { requestId, conversationId });
      }

      ctx.requireCompatible();

      const conv = ctx.registry.peek(conversationId);
      if (conv === undefined) throw new ServiceError('conversation-not-found', 404, { conversationId });
      if (conv.lifecycle === 'closed' || ctx.isClosing(conversationId)) {
        throw new ServiceError('conversation-closed', 409, { conversationId });
      }
      if (options?.branchId !== undefined && options.branchId !== conv.activeBranchId) {
        throw new ServiceError('stale-branch', 409, {
          expected: conv.activeBranchId,
          actual: options.branchId,
        });
      }

      const existingDriver = ctx.drivers.get(conversationId);
      const isMidTurnOverride = (control === 'steer' || control === 'interrupt') && existingDriver?.isRunning === true;
      const surface = isMidTurnOverride
        ? existingDriver.effectiveTurnSurface()
        : ctx.getSurface();
      const profile = surface.profiles.get(conv.profileKey);
      if (profile === undefined) throw new ServiceError('profile-not-found', 404, { profileId: conv.profileKey });

      const availableSkills = new Set(resolveProfileAllowedSkillIds(profile, surface.skills));
      let projectedBinding = conv.activeBinding;
      if (existingDriver !== undefined && existingDriver.isRunning) {
        if (existingDriver.pendingInterrupt !== null) {
          projectedBinding = applyBindingDelta(
            projectedBinding,
            existingDriver.pendingInterrupt.reduced,
            surface.modelCatalog,
            profile,
          );
        }
        for (const queuedSteer of existingDriver.steerQueue) {
          projectedBinding = applyBindingDelta(projectedBinding, queuedSteer.reduced, surface.modelCatalog, profile);
        }
        if (control === 'followUp') {
          for (const queuedFollowUp of existingDriver.followUpQueue) {
            projectedBinding = applyBindingDelta(projectedBinding, queuedFollowUp.reduced, surface.modelCatalog, profile);
          }
        }
      } else if (conv.lifecycle === 'idle' && control === 'followUp') {
        const durableQueued = loadQueuedPendingDirectives(branchRecords, conversationId);
        for (const rec of durableQueued) {
          if (rec.control !== 'followUp') {
            projectedBinding = applyBindingDelta(
              projectedBinding,
              rec.reduced as ReducedBehaviorSet,
              surface.modelCatalog,
              profile,
            );
          }
        }
        for (const rec of durableQueued) {
          if (rec.control === 'followUp') {
            projectedBinding = applyBindingDelta(
              projectedBinding,
              rec.reduced as ReducedBehaviorSet,
              surface.modelCatalog,
              profile,
            );
          }
        }
      }
      const checked = preflightDirectiveBinding({
        conversation: { ...conv, activeBinding: projectedBinding },
        profile,
        reduced,
        catalog: surface.modelCatalog,
        surface,
        availableSkillIds: availableSkills,
      });

      // Active-turn dual-surface validation: prevent mid-turn `steer`/`interrupt` from binding a model retired on `liveSurface`.
      if (
        isMidTurnOverride
        && (reduced.model !== undefined || reduced.effort !== undefined || reduced.maxOutputTokens !== undefined)
      ) {
        const liveSurface = ctx.getSurface();
        const liveProfile = liveSurface.profiles.get(conv.profileKey);
        if (liveProfile === undefined) {
          throw new ServiceError('profile-not-found', 404, { profileId: conv.profileKey });
        }
        validateModelBindingPatch({
          baseBinding: projectedBinding,
          reduced,
          profile: liveProfile,
          catalog: liveSurface.modelCatalog,
        });
      }

      const persistedReduced = materializeDirectiveMessageParts(reduced, ctx.artifactsDir);
      const driver = ctx.ensureDriver(conversationId);
      const pendingItem = {
        requestId,
        control,
        reduced: persistedReduced,
        nextBinding: checked.nextBinding,
        nextMaxSessionTokens: checked.nextMaxSessionTokens,
        closeConversation: closeConv,
        reclaimQueuedInputs: reclaimQueued,
        cancelRunningTools,
        discardUncommittedDraft,
      };

      let outcome: DirectiveResult | null = null;
      const buildIdemChanges = (applied: {
        turnId?: string;
        lifecycle: ConversationRecord['lifecycle'];
        pauseReason?: PauseReason;
        binding?: ActiveBinding;
      }): readonly Change[] => {
        const res: DirectiveResult = {
          control,
          conversationId,
          requestId,
          branchId: conv.activeBranchId,
          accepted: true,
          ...(applied.turnId === undefined ? {} : { turnId: applied.turnId }),
          lifecycle: applied.lifecycle,
          ...(applied.pauseReason === undefined ? {} : { pauseReason: applied.pauseReason }),
          binding: applied.binding ?? checked.nextBinding,
        };
        outcome = res;
        return [{
          id: idemKey,
          value: { requestId, control, fingerprint, result: res, createdAt: now() },
        }];
      };

      const applied: {
        turnId?: string;
        lifecycle: ConversationRecord['lifecycle'];
        pauseReason?: PauseReason;
        binding?: ActiveBinding;
      } = control === 'followUp'
        ? driver.submitFollowUp(pendingItem, buildIdemChanges)
        : control === 'steer'
          ? driver.submitSteer(pendingItem, buildIdemChanges)
          : driver.submitInterrupt(pendingItem, buildIdemChanges);

      if (outcome !== null) return outcome;
      return {
        control,
        conversationId,
        requestId,
        branchId: conv.activeBranchId,
        accepted: true,
        ...(applied.turnId === undefined ? {} : { turnId: applied.turnId }),
        lifecycle: applied.lifecycle,
        ...(applied.pauseReason === undefined ? {} : { pauseReason: applied.pauseReason }),
        binding: applied.binding ?? checked.nextBinding,
      };
    });
  })();

  ctx.inFlightDirectives.set(idemKey, { fingerprint, promise: workPromise });
  try {
    return await workPromise;
  } finally {
    if (ctx.inFlightDirectives.get(idemKey)?.promise === workPromise) {
      ctx.inFlightDirectives.delete(idemKey);
    }
  }
}

export type ConfigureExecutionContext = {
  readonly commitMutex: CommitMutex;
  readonly registry: ConversationRegistry;
  readonly drivers: ReadonlyMap<string, ConversationTurnDriver>;
  requireOpen(): void;
  requireCompatible(): void;
  isClosing(conversationId: string): boolean;
  getBranchRecords(): ReadonlyMap<string, unknown>;
  getSurface(): HostSurfaceSnapshot;
  ensureDriver(conversationId: string): ConversationTurnDriver;
  commitInternal(changes: readonly Change[], options?: { readonly safePoint?: boolean }): number;
};

export type ConfigureExecutionResult = {
  readonly record: ConversationRecord;
  readonly applied: 'immediate' | 'queued';
  readonly projectedBinding: ActiveBinding;
};

function parseConfigurePatch(raw: unknown): ReducedBehaviorSet {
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

function buildUpdatedBinding(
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

/** Dedicated non-waking, safe-boundary configuration primitive shared by `conversations.configure()`,
 *  `handle.configure()`, and built-in `conversation_configure`. */
export async function executeSessionConfigure(
  ctx: ConfigureExecutionContext,
  conversationId: string,
  patch: ConfigureConversationPatch,
  options?: { readonly requiredAncestor?: string },
): Promise<ConfigureExecutionResult> {
  ctx.requireOpen();
  const reduced = parseConfigurePatch(patch);
  const requiredAncestor = options?.requiredAncestor;

  return await ctx.commitMutex.run(async () => {
    ctx.requireOpen();
    ctx.requireCompatible();

    const conv = ctx.registry.peek(conversationId);
    if (conv === undefined) {
      throw new ServiceError('conversation-not-found', 404, { conversationId });
    }
    if (requiredAncestor !== undefined && !ctx.registry.isDescendant(requiredAncestor, conversationId)) {
      throw new ServiceError('not-descendant', 403, {
        callerId: requiredAncestor,
        targetId: conversationId,
      });
    }
    if (conv.lifecycle === 'closed' || ctx.isClosing(conversationId)) {
      if (requiredAncestor !== undefined) {
        throw new ServiceError('target-closed', 409, {
          conversationId,
          retention: conv.retention,
          canAsk: true,
          ...(conv.closedAt === undefined ? {} : { closedAt: conv.closedAt }),
        });
      }
      throw new ServiceError('conversation-closed', 409, { conversationId });
    }

    const existingDriver = ctx.drivers.get(conversationId);
    const liveSurface = ctx.getSurface();
    const liveProfile = liveSurface.profiles.get(conv.profileKey);
    if (liveProfile === undefined) {
      throw new ServiceError('profile-not-found', 404, { profileId: conv.profileKey });
    }

    // 1. Active turn: project `activeBinding -> queued interrupt -> queued steer`, dual-validate against
    //    BOTH `pinnedCoreSurface` and `liveSurface`, enqueue non-interruptive config-only `steer`.
    if (conv.lifecycle === 'active' || existingDriver?.isRunning === true) {
      const pinnedSurface = existingDriver !== undefined ? existingDriver.effectiveTurnSurface() : liveSurface;
      const pinnedProfile = pinnedSurface.profiles.get(conv.profileKey);
      if (pinnedProfile === undefined) {
        throw new ServiceError('profile-not-found', 404, { profileId: conv.profileKey });
      }
      let projectedBinding = conv.activeBinding;
      if (existingDriver !== undefined && existingDriver.isRunning) {
        if (existingDriver.pendingInterrupt !== null) {
          projectedBinding = applyBindingDelta(
            projectedBinding,
            existingDriver.pendingInterrupt.reduced,
            pinnedSurface.modelCatalog,
            pinnedProfile,
          );
        }
        for (const queuedSteer of existingDriver.steerQueue) {
          projectedBinding = applyBindingDelta(
            projectedBinding,
            queuedSteer.reduced,
            pinnedSurface.modelCatalog,
            pinnedProfile,
          );
        }
      }
      const validatedPinned = validateModelBindingPatch({
        baseBinding: projectedBinding,
        reduced,
        profile: pinnedProfile,
        catalog: pinnedSurface.modelCatalog,
      });
      validateModelBindingPatch({
        baseBinding: projectedBinding,
        reduced,
        profile: liveProfile,
        catalog: liveSurface.modelCatalog,
      });
      const nextBinding = buildUpdatedBinding(projectedBinding, validatedPinned);
      const driver = ctx.ensureDriver(conversationId);
      driver.enqueueConfigSteer({
        requestId: newRef(),
        control: 'steer',
        reduced,
        nextBinding,
      });
      return {
        record: ctx.registry.get(conversationId)!,
        applied: 'queued',
        projectedBinding: nextBinding,
      };
    }

    // 2. Paused: update `activeBinding` in-place while strictly preserving `lifecycle: 'paused'`,
    //    `pauseReason`, `pauseNote`, and `activeTurnId` (NEVER wakes the conversation).
    if (conv.lifecycle === 'paused') {
      const validated = validateModelBindingPatch({
        baseBinding: conv.activeBinding,
        reduced,
        profile: liveProfile,
        catalog: liveSurface.modelCatalog,
      });
      const nextBinding = buildUpdatedBinding(conv.activeBinding, validated);
      const updatedConv: ConversationRecord = {
        ...conv,
        activeBinding: nextBinding,
      };
      ctx.commitInternal([conversationChange(updatedConv)]);
      ctx.registry.adoptConversation(updatedConv);
      return {
        record: clone(updatedConv),
        applied: 'immediate',
        projectedBinding: nextBinding,
      };
    }

    // 3. Idle: inspect durable queued directives to preserve strict FIFO ordering and zero ghost turns.
    const branchRecords = ctx.getBranchRecords();
    const rawDurableQueued = loadQueuedPendingDirectives(branchRecords, conversationId);
    if (rawDurableQueued.length === 0) {
      const validated = validateModelBindingPatch({
        baseBinding: conv.activeBinding,
        reduced,
        profile: liveProfile,
        catalog: liveSurface.modelCatalog,
      });
      const nextBinding = buildUpdatedBinding(conv.activeBinding, validated);
      const updatedConv: ConversationRecord = {
        ...conv,
        activeBinding: nextBinding,
        lifecycle: 'idle',
        pauseReason: undefined,
        pauseNote: undefined,
        activeTurnId: null,
      };
      ctx.commitInternal([conversationChange(updatedConv)], { safePoint: true });
      ctx.registry.adoptConversation(updatedConv);
      return {
        record: clone(updatedConv),
        applied: 'immediate',
        projectedBinding: nextBinding,
      };
    }

    const durableQueued = [
      ...rawDurableQueued.filter(rec => rec.control !== 'followUp'),
      ...rawDurableQueued.filter(rec => rec.control === 'followUp'),
    ];
    let projectedBinding = conv.activeBinding;
    let hasAnyMessage = false;
    for (const rec of durableQueued) {
      const recReduced = rec.reduced as ReducedBehaviorSet;
      if (hasDirectiveMessage(recReduced)) hasAnyMessage = true;
      projectedBinding = applyBindingDelta(projectedBinding, recReduced, liveSurface.modelCatalog, liveProfile);
    }
    const validated = validateModelBindingPatch({
      baseBinding: projectedBinding,
      reduced,
      profile: liveProfile,
      catalog: liveSurface.modelCatalog,
    });
    const nextBinding = buildUpdatedBinding(projectedBinding, validated);

    if (!hasAnyMessage) {
      const stamp = now();
      const changes: Change[] = [];
      const settledIds = new Set<string>();
      let nextMeta: SessionMetaRecord | null = null;
      for (const rec of durableQueued) {
        const recReduced = rec.reduced as ReducedBehaviorSet;
        const maxSessionTokens = recReduced.maxSessionTokens !== undefined
          ? recReduced.maxSessionTokens
          : rec.nextMaxSessionTokens;
        if (maxSessionTokens !== undefined) {
          nextMeta = { ...(nextMeta ?? ctx.registry.meta), maxSessionTokens };
        }
        changes.push(pendingDirectiveChange({ ...rec, status: 'included', settledAt: stamp }));
        settledIds.add(rec.requestId);
      }
      if (nextMeta !== null) {
        changes.push(sessionMetaChange(nextMeta));
      }
      const updatedConv: ConversationRecord = {
        ...conv,
        activeBinding: nextBinding,
        lifecycle: 'idle',
        pauseReason: undefined,
        pauseNote: undefined,
        activeTurnId: null,
      };
      changes.push(conversationChange(updatedConv));
      ctx.commitInternal(changes, { safePoint: true });
      if (nextMeta !== null) ctx.registry.adoptMeta(nextMeta);
      ctx.registry.adoptConversation(updatedConv);
      existingDriver?.pruneSettledQueues(settledIds);
      return {
        record: clone(updatedConv),
        applied: 'immediate',
        projectedBinding: nextBinding,
      };
    }

    const driver = ctx.ensureDriver(conversationId);
    driver.enqueueConfigFollowUp({
      requestId: newRef(),
      control: 'followUp',
      reduced,
      nextBinding,
    });
    return {
      record: ctx.registry.get(conversationId)!,
      applied: 'queued',
      projectedBinding: nextBinding,
    };
  });
}
