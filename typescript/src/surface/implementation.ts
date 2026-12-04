/** Deterministic per-session structural implementation descriptor & SHA-256 hash (`version: 7`) + active-branch referential integrity checks. */
import { createHash } from 'node:crypto';
import type { ReasoningEffort } from '../definitions/configOptions.js';
import type { ProfileDefinition } from '../definitions/profile.js';
import { modelBindingHash } from '../definitions/provider.js';
import { DEFAULT_TOOL_GROUP, DEFAULT_TOOL_KIND, type ToolDefinition } from '../definitions/tool.js';
import { getBranchMetaView } from '../records/branchMetaView.js';
import {
  CONVERSATION_PREFIX,
  parseConversationRecord,
  parseSessionMeta,
  SESSION_META_KEY,
  type ActiveBinding,
  type PendingDirectiveRecord,
} from '../records/conversation.js';
import { canonicalJson, isJsonObject } from '../util/json.js';
import {
  DEFAULT_BINDING_FALLBACK,
  resolveBindingWithFallback,
  type BindingFallbackPhase,
  type BindingFallbackPolicy,
  type BindingFallbackReason,
} from './bindingFallback.js';
import { declaredToolBackground, type HostSurfaceSnapshot, type ModelBinding } from './snapshot.js';

function asciiCompare(a: string, b: string): number {
  return a < b ? -1 : a > b ? 1 : 0;
}

/** Active-branch seeds used to compute structural implementation hash (`version: 7`). */
export type ActiveBranchImplementationSeeds = {
  readonly rootProfileId: string;
  readonly seedProfileIds: readonly string[];
  readonly boundModelKeys: readonly string[];
};

export type FallbackSeedOptions = {
  readonly surface: HostSurfaceSnapshot;
  readonly policy?: BindingFallbackPolicy;
  readonly sessionId?: string;
  readonly phase?: BindingFallbackPhase;
};

/** Extract active-branch `rootProfileId`, `seedProfileIds` (`{ rootProfileId } ∪ active-branch conv profileKeys`),
 *  and `boundModelKeys` (active-branch conv effective `activeBinding.model` via `bindingFallback`, excluding queued directives!). */
export function extractActiveBranchImplementationSeeds(
  branchRecords: ReadonlyMap<string, unknown>,
  fallbackRootProfileId: string,
  fallbackOpts?: FallbackSeedOptions,
): ActiveBranchImplementationSeeds {
  let rootConvId = 'main';
  const rawMeta = branchRecords.get(SESSION_META_KEY);
  let sessionId = fallbackOpts?.sessionId ?? '';
  if (rawMeta !== undefined) {
    const meta = parseSessionMeta(rawMeta);
    rootConvId = meta.rootConversationId;
    if (sessionId === '') sessionId = meta.sessionId;
  }

  let rootProfileId: string | undefined;
  const profileIds = new Set<string>();
  const boundModels = new Set<string>();

  for (const key of branchRecords.keys()) {
    if (!key.startsWith(CONVERSATION_PREFIX)) continue;
    const val = branchRecords.get(key);
    if (!isJsonObject(val)) continue;
    const cid = key.slice(CONVERSATION_PREFIX.length);
    const rec = parseConversationRecord(cid, val);
    profileIds.add(rec.profileKey);
    let effectiveModel = rec.activeBinding.model;
    if (fallbackOpts !== undefined) {
      const resolved = resolveBindingWithFallback({
        surface: fallbackOpts.surface,
        policy: fallbackOpts.policy ?? DEFAULT_BINDING_FALLBACK,
        phase: fallbackOpts.phase ?? 'open',
        sessionId,
        conversationId: cid,
        profileId: rec.profileKey,
        currentBinding: rec.activeBinding,
      });
      if (resolved.kind === 'valid' || resolved.kind === 'fallback') {
        effectiveModel = resolved.binding.model;
      }
    }
    boundModels.add(effectiveModel);
    if (cid === rootConvId) {
      rootProfileId = rec.profileKey;
    }
  }

  const effectiveRoot = rootProfileId ?? fallbackRootProfileId;
  profileIds.add(effectiveRoot);

  return {
    rootProfileId: effectiveRoot,
    seedProfileIds: [...profileIds].sort(asciiCompare),
    boundModelKeys: [...boundModels].sort(asciiCompare),
  };
}

/** Structural-only profile descriptor (v7): strips soft text, knowledge, limits, context, unused allowed models/profiles,
 *  instructionPresets, settlePresets/maxSettleBounces, and humanInteraction soft timeouts. */
function structuralProfileDescriptor(profile: ProfileDefinition): Record<string, unknown> {
  return {
    id: profile.id,
    tools: [...profile.tools].sort(asciiCompare),
    ...(profile.deferredTools === undefined ? {} : { deferredTools: [...profile.deferredTools].sort(asciiCompare) }),
    toolPool: {
      mode: profile.toolPool?.mode ?? 'locked',
      groups: [...(profile.toolPool?.groups ?? [])],
      dynamicDelivery: profile.toolPool?.dynamicDelivery ?? 'deferred',
      discovery: profile.toolPool?.discovery ?? 'auto',
    },
    completion: {
      ...(profile.completion.mode === 'open'
        ? { mode: 'open' }
        : {
            mode: profile.completion.mode,
            outputSchema: profile.completion.outputSchema,
            hasValidate: profile.completion.validate !== undefined,
          }),
      ...(profile.completion.onBeforeSettle === undefined ? {} : { hasSettlePolicy: true }),
    },
    retention: profile.retention,
    ...(profile.delegation === undefined
      ? {}
      : {
          delegation: {
            maxDepth: profile.delegation.maxDepth,
            // Internal v7 hash descriptor key stays `maxActiveChildren` for v0.19.0 v7 volume compatibility.
            maxActiveChildren: profile.delegation.maxOpenChildren,
            ...(profile.delegation.defaultRetention === undefined
              ? {}
              : { defaultRetention: profile.delegation.defaultRetention }),
            ...(profile.delegation.allowCommunication === undefined
              ? {}
              : { allowCommunication: profile.delegation.allowCommunication }),
            ...(profile.delegation.inheritSkills === undefined
              ? {}
              : { inheritSkills: profile.delegation.inheritSkills }),
          },
        }),
    ...(profile.toolScheduling === undefined
      ? {}
      : {
          toolScheduling: {
            ...(profile.toolScheduling.maxConcurrentTools === undefined
              ? {}
              : { maxConcurrentTools: profile.toolScheduling.maxConcurrentTools }),
            ...(profile.toolScheduling.serialTools === undefined
              ? {}
              : { serialTools: [...profile.toolScheduling.serialTools].sort(asciiCompare) }),
          },
        }),
    ...(profile.background === undefined ? {} : { background: profile.background }),
    ...(profile.humanInteraction === undefined
      ? {}
      : {
          humanInteraction: {
            ...(profile.humanInteraction.allowAskUser === undefined
              ? {}
              : { allowAskUser: profile.humanInteraction.allowAskUser }),
            ...(profile.humanInteraction.onAskTimeout === undefined
              ? {}
              : { onAskTimeout: profile.humanInteraction.onAskTimeout }),
            ...(profile.humanInteraction.onApprovalTimeout === undefined
              ? {}
              : { onApprovalTimeout: profile.humanInteraction.onApprovalTimeout }),
            ...(profile.humanInteraction.approvalPolicy === undefined
              ? {}
              : {
                  approvalPolicy: typeof profile.humanInteraction.approvalPolicy === 'function'
                    ? 'predicate'
                    : profile.humanInteraction.approvalPolicy,
                }),
          },
        }),
    ...(profile.taskBoard === undefined ? {} : { taskBoard: profile.taskBoard }),
  };
}

/** Structural-only core tool descriptor (v7): strips soft `description` and `usagePrompt`. */
function structuralToolDescriptor(tool: ToolDefinition): Record<string, unknown> {
  const bg = declaredToolBackground(tool.background);
  return {
    name: tool.name,
    parameters: tool.parameters,
    kind: tool.kind ?? DEFAULT_TOOL_KIND,
    group: tool.group ?? DEFAULT_TOOL_GROUP,
    ...(tool.delivery === undefined ? {} : { delivery: tool.delivery }),
    replay: tool.replay,
    ...(tool.idempotent === true ? { idempotent: true } : {}),
    ...(tool.toModelParts === undefined ? {} : { multimodal: true }),
    ...(tool.approvalPolicy === undefined
      ? {}
      : { approvalPolicy: typeof tool.approvalPolicy === 'function' ? 'predicate' : tool.approvalPolicy }),
    ...(bg === undefined ? {} : { background: bg }),
  };
}

/** Compute structural implementation descriptor (`version: 7`) strictly over active-branch `seedProfileIds` and `boundModels`.
 *  Excludes soft text, knowledge/skills, limits, context, unused models/profiles/presets, and dynamic `toolGroups`. */
export function sessionImplementationDescriptor(params: {
  readonly rootProfileId: string;
  readonly seedProfileIds: Iterable<string>;
  readonly boundModelKeys?: Iterable<string>;
  readonly profiles: ReadonlyMap<string, ProfileDefinition>;
  readonly modelCatalog: ReadonlyMap<string, ModelBinding>;
  readonly coreTools: ReadonlyMap<string, ToolDefinition>;
}): Record<string, unknown> {
  const { rootProfileId, profiles, modelCatalog, coreTools } = params;
  const seedSet = new Set<string>([rootProfileId, ...params.seedProfileIds]);

  const foundProfiles: ProfileDefinition[] = [];
  const missingProfiles: string[] = [];
  const referencedToolNames = new Set<string>();
  const boundModelSet = new Set<string>(params.boundModelKeys ?? []);

  for (const pid of [...seedSet].sort(asciiCompare)) {
    const profile = profiles.get(pid);
    if (profile === undefined) {
      missingProfiles.push(pid);
      continue;
    }
    foundProfiles.push(profile);
    boundModelSet.add(profile.models.default);
    for (const name of profile.tools) referencedToolNames.add(name);
    for (const name of profile.deferredTools ?? []) referencedToolNames.add(name);
  }

  const boundModels: Record<string, string | null> = {};
  for (const modelKey of [...boundModelSet].sort(asciiCompare)) {
    const binding = modelCatalog.get(modelKey);
    boundModels[modelKey] = binding === undefined
      ? null
      : modelBindingHash(binding.model, binding.provider, binding.entry);
  }

  const sortedTools = [...referencedToolNames]
    .sort(asciiCompare)
    .map(name => coreTools.get(name))
    .filter((t): t is ToolDefinition => t !== undefined && (t.group ?? DEFAULT_TOOL_GROUP) === DEFAULT_TOOL_GROUP)
    .map(structuralToolDescriptor);

  return {
    version: 7,
    rootProfileId,
    ...(missingProfiles.length === 0 ? {} : { missingProfiles }),
    boundModels,
    profiles: foundProfiles.map(structuralProfileDescriptor),
    tools: sortedTools,
  };
}

export function implementationHash(descriptor: Record<string, unknown>): string {
  return createHash('sha256').update(canonicalJson(descriptor), 'utf8').digest('hex');
}

export type ModelReferenceIssue = {
  readonly conversationId: string;
  readonly profileId: string;
  readonly model: string;
};

export type EffortReferenceIssue = {
  readonly conversationId: string;
  readonly profileId: string;
  readonly model: string;
  readonly effort: ReasoningEffort;
  readonly supportedEfforts: readonly ReasoningEffort[];
};

export type FallbackReferenceIssue = {
  readonly conversationId: string;
  readonly profileId: string;
  readonly reason: BindingFallbackReason;
  readonly code: 'invalid-fallback-binding';
};

export type PresetReferenceIssue = {
  readonly conversationId: string;
  readonly profileId: string;
  readonly preset: string;
};

export type ConversationFallbackPlan = {
  readonly binding: ActiveBinding;
  readonly reason: BindingFallbackReason;
};

export type ReferentialIntegrityResult = {
  readonly ok: boolean;
  readonly missingProfiles: readonly string[];
  readonly invalidModels: readonly ModelReferenceIssue[];
  readonly invalidEfforts: readonly EffortReferenceIssue[];
  readonly invalidFallbackBindings: readonly FallbackReferenceIssue[];
  readonly missingInstructionPresets: readonly PresetReferenceIssue[];
  readonly missingSettlePresets: readonly PresetReferenceIssue[];
  /** Non-closed active conversations whose persisted `activeBinding` resolved via `bindingFallback`. */
  readonly conversationFallbacks: ReadonlyMap<string, ConversationFallbackPlan>;
};

export type ReferentialIntegrityOptions = {
  readonly policy?: BindingFallbackPolicy;
  readonly sessionId?: string;
  readonly phase?: BindingFallbackPhase;
  /** Whether an invalid/throwing custom fallback callback should throw `400 invalid-fallback-binding`
   *  (defaults to `phase !== 'open'`). Read-only views pass `false` to record into `invalidFallbackBindings`. */
  readonly throwOnInvalidFallback?: boolean;
};

/** Verify active-branch referential integrity across all visible conversations AND queued directives,
 *  resolving stale `(model, effort)` bindings through `bindingFallback` consistently across `open`, `rebind`, `rewind`, and `execution`. */
export function checkSessionReferentialIntegrity(
  branchRecords: ReadonlyMap<string, unknown>,
  surface: HostSurfaceSnapshot,
  options?: ReferentialIntegrityOptions,
): ReferentialIntegrityResult {
  const policy = options?.policy ?? DEFAULT_BINDING_FALLBACK;
  const phase = options?.phase ?? 'open';
  const shouldThrowOnInvalidFallback = options?.throwOnInvalidFallback ?? (phase !== 'open');
  let sessionId = options?.sessionId ?? '';
  if (sessionId === '') {
    const rawMeta = branchRecords.get(SESSION_META_KEY);
    if (rawMeta !== undefined) {
      sessionId = parseSessionMeta(rawMeta).sessionId;
    }
  }

  const missingProfilesSet = new Set<string>();
  const invalidModels: ModelReferenceIssue[] = [];
  const invalidModelSeen = new Set<string>();
  const invalidEfforts: EffortReferenceIssue[] = [];
  const invalidEffortSeen = new Set<string>();
  const invalidFallbackBindings: FallbackReferenceIssue[] = [];
  const invalidFallbackSeen = new Set<string>();
  const missingInstructionPresets: PresetReferenceIssue[] = [];
  const missingInstSeen = new Set<string>();
  const missingSettlePresets: PresetReferenceIssue[] = [];
  const missingSettleSeen = new Set<string>();
  const conversationFallbacks = new Map<string, ConversationFallbackPlan>();

  const convProfileById = new Map<string, string>();

  const recordInvalidModel = (conversationId: string, profileId: string, model: string): void => {
    const key = `${conversationId}\0${profileId}\0${model}`;
    if (!invalidModelSeen.has(key)) {
      invalidModelSeen.add(key);
      invalidModels.push({ conversationId, profileId, model });
    }
  };

  const recordInvalidEffort = (
    conversationId: string,
    profileId: string,
    model: string,
    effort: ReasoningEffort,
    supportedEfforts: readonly ReasoningEffort[],
  ): void => {
    const key = `${conversationId}\0${profileId}\0${model}\0${effort}`;
    if (!invalidEffortSeen.has(key)) {
      invalidEffortSeen.add(key);
      invalidEfforts.push({ conversationId, profileId, model, effort, supportedEfforts: [...supportedEfforts] });
    }
  };

  const recordInvalidFallback = (
    conversationId: string,
    profileId: string,
    reason: BindingFallbackReason,
  ): void => {
    const key = `${conversationId}\0${profileId}\0${reason}`;
    if (!invalidFallbackSeen.has(key)) {
      invalidFallbackSeen.add(key);
      invalidFallbackBindings.push({ conversationId, profileId, reason, code: 'invalid-fallback-binding' });
    }
  };

  const recordMissingInst = (conversationId: string, profileId: string, preset: string): void => {
    const key = `${conversationId}\0${profileId}\0${preset}`;
    if (!missingInstSeen.has(key)) {
      missingInstSeen.add(key);
      missingInstructionPresets.push({ conversationId, profileId, preset });
    }
  };

  const recordMissingSettle = (conversationId: string, profileId: string, preset: string): void => {
    const key = `${conversationId}\0${profileId}\0${preset}`;
    if (!missingSettleSeen.has(key)) {
      missingSettleSeen.add(key);
      missingSettlePresets.push({ conversationId, profileId, preset });
    }
  };

  const checkBinding = (
    conversationId: string,
    profileId: string,
    binding: ActiveBinding,
    recordForNonClosedConv: boolean,
  ): void => {
    const profile = surface.profiles.get(profileId);
    if (profile === undefined) {
      missingProfilesSet.add(profileId);
      return;
    }
    const resolved = resolveBindingWithFallback({
      surface,
      policy,
      phase,
      sessionId,
      conversationId,
      profileId,
      currentBinding: binding,
    });
    if (resolved.kind === 'fallback') {
      if (recordForNonClosedConv) {
        conversationFallbacks.set(conversationId, {
          binding: resolved.binding,
          reason: resolved.reason,
        });
      }
    } else if (resolved.kind === 'reject') {
      if (resolved.reason === 'model-unavailable') {
        recordInvalidModel(conversationId, profileId, resolved.model);
      } else if (resolved.effort !== null) {
        recordInvalidEffort(conversationId, profileId, resolved.model, resolved.effort, resolved.supportedEfforts);
      }
    } else if (resolved.kind === 'invalid-fallback') {
      if (shouldThrowOnInvalidFallback) {
        throw resolved.error;
      }
      recordInvalidFallback(conversationId, profileId, resolved.reason);
    }

    if (binding.instructionPreset !== undefined) {
      const presets = profile.instructionPresets;
      if (presets === undefined || !Object.hasOwn(presets, binding.instructionPreset)) {
        recordMissingInst(conversationId, profileId, binding.instructionPreset);
      }
    }
    if (typeof binding.settlePreset === 'string') {
      const presets = profile.completion.settlePresets;
      if (presets === undefined || !Object.hasOwn(presets, binding.settlePreset)) {
        recordMissingSettle(conversationId, profileId, binding.settlePreset);
      }
    }
  };

  for (const key of branchRecords.keys()) {
    if (!key.startsWith(CONVERSATION_PREFIX)) continue;
    const val = branchRecords.get(key);
    if (!isJsonObject(val)) continue;
    const cid = key.slice(CONVERSATION_PREFIX.length);
    const rec = parseConversationRecord(cid, val);
    convProfileById.set(cid, rec.profileKey);
    checkBinding(cid, rec.profileKey, rec.activeBinding, rec.lifecycle !== 'closed');
  }

  const metaView = getBranchMetaView(branchRecords);
  if (metaView !== undefined) {
    for (const slot of metaView.lifecycleByKind('pending-directive')) {
      if (slot.meta.status !== 'queued') continue;
      const raw = branchRecords.get(slot.meta.id);
      if (!isJsonObject(raw) || raw.status !== 'queued') continue;
      const rec = raw as unknown as PendingDirectiveRecord;
      const profileId = convProfileById.get(rec.conversationId);
      if (profileId === undefined || rec.nextBinding === undefined) continue;
      checkBinding(rec.conversationId, profileId, rec.nextBinding, false);
    }
  } else {
    for (const key of branchRecords.keys()) {
      if (!key.includes(':pending-directive:')) continue;
      const raw = branchRecords.get(key);
      if (!isJsonObject(raw) || raw.status !== 'queued') continue;
      const rec = raw as unknown as PendingDirectiveRecord;
      const profileId = convProfileById.get(rec.conversationId);
      if (profileId === undefined || rec.nextBinding === undefined) continue;
      checkBinding(rec.conversationId, profileId, rec.nextBinding, false);
    }
  }

  const missingProfiles = [...missingProfilesSet].sort(asciiCompare);
  return {
    ok:
      missingProfiles.length === 0
      && invalidModels.length === 0
      && invalidEfforts.length === 0
      && invalidFallbackBindings.length === 0
      && missingInstructionPresets.length === 0
      && missingSettlePresets.length === 0,
    missingProfiles,
    invalidModels,
    invalidEfforts,
    invalidFallbackBindings,
    missingInstructionPresets,
    missingSettlePresets,
    conversationFallbacks,
  };
}
