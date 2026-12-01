/** Deterministic per-session structural implementation descriptor & SHA-256 hash (`version: 6`) + active-branch referential integrity checks. */
import { createHash } from 'node:crypto';
import type { ProfileDefinition } from '../definitions/profile.js';
import { modelBindingHash } from '../definitions/provider.js';
import { DEFAULT_TOOL_GROUP, DEFAULT_TOOL_KIND, type ToolDefinition } from '../definitions/tool.js';
import { getBranchMetaView } from '../records/branchMetaView.js';
import {
  CONVERSATION_PREFIX,
  parseConversationRecord,
  parseSessionMeta,
  SESSION_META_KEY,
  type PendingDirectiveRecord,
} from '../records/conversation.js';
import { canonicalJson, isJsonObject } from '../util/json.js';
import { declaredToolBackground, type HostSurfaceSnapshot, type ModelBinding } from './snapshot.js';

function asciiCompare(a: string, b: string): number {
  return a < b ? -1 : a > b ? 1 : 0;
}

/** Active-branch seeds used to compute structural implementation hash (`version: 6`). */
export type ActiveBranchImplementationSeeds = {
  readonly rootProfileId: string;
  readonly seedProfileIds: readonly string[];
  readonly boundModelKeys: readonly string[];
};

/** Extract active-branch `rootProfileId`, `seedProfileIds` (`{ rootProfileId } ∪ active-branch conv profileKeys`),
 *  and `boundModelKeys` (active-branch conv `activeBinding.model`, excluding queued directives!). */
export function extractActiveBranchImplementationSeeds(
  branchRecords: ReadonlyMap<string, unknown>,
  fallbackRootProfileId: string,
): ActiveBranchImplementationSeeds {
  let rootConvId = 'main';
  const rawMeta = branchRecords.get(SESSION_META_KEY);
  if (rawMeta !== undefined) {
    rootConvId = parseSessionMeta(rawMeta).rootConversationId;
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
    boundModels.add(rec.activeBinding.model);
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

/** Structural-only profile descriptor (v6): strips soft text, knowledge, limits, context, unused allowed models/profiles,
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
            maxActiveChildren: profile.delegation.maxActiveChildren,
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

/** Structural-only core tool descriptor (v6): strips soft `description` and `usagePrompt`. */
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

/** Compute structural implementation descriptor (`version: 6`) strictly over active-branch `seedProfileIds` and `boundModels`.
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
    version: 6,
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

export type PresetReferenceIssue = {
  readonly conversationId: string;
  readonly profileId: string;
  readonly preset: string;
};

export type ReferentialIntegrityResult = {
  readonly ok: boolean;
  readonly missingProfiles: readonly string[];
  readonly invalidModels: readonly ModelReferenceIssue[];
  readonly missingInstructionPresets: readonly PresetReferenceIssue[];
  readonly missingSettlePresets: readonly PresetReferenceIssue[];
};

/** Verify active-branch referential integrity across all visible conversations AND queued directives. */
export function checkSessionReferentialIntegrity(
  branchRecords: ReadonlyMap<string, unknown>,
  surface: HostSurfaceSnapshot,
): ReferentialIntegrityResult {
  const missingProfilesSet = new Set<string>();
  const invalidModels: ModelReferenceIssue[] = [];
  const invalidModelSeen = new Set<string>();
  const missingInstructionPresets: PresetReferenceIssue[] = [];
  const missingInstSeen = new Set<string>();
  const missingSettlePresets: PresetReferenceIssue[] = [];
  const missingSettleSeen = new Set<string>();

  const convProfileById = new Map<string, string>();

  const recordInvalidModel = (conversationId: string, profileId: string, model: string): void => {
    const key = `${conversationId}\0${profileId}\0${model}`;
    if (!invalidModelSeen.has(key)) {
      invalidModelSeen.add(key);
      invalidModels.push({ conversationId, profileId, model });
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
    binding: { readonly model: string; readonly instructionPreset?: string; readonly settlePreset?: string | null },
  ): void => {
    const profile = surface.profiles.get(profileId);
    if (profile === undefined) {
      missingProfilesSet.add(profileId);
      return;
    }
    const allowedModels = new Set(profile.models.allowed ?? [profile.models.default]);
    if (!surface.modelCatalog.has(binding.model) || !allowedModels.has(binding.model)) {
      recordInvalidModel(conversationId, profileId, binding.model);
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
    checkBinding(cid, rec.profileKey, rec.activeBinding);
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
      checkBinding(rec.conversationId, profileId, rec.nextBinding);
    }
  } else {
    for (const key of branchRecords.keys()) {
      if (!key.includes(':pending-directive:')) continue;
      const raw = branchRecords.get(key);
      if (!isJsonObject(raw) || raw.status !== 'queued') continue;
      const rec = raw as unknown as PendingDirectiveRecord;
      const profileId = convProfileById.get(rec.conversationId);
      if (profileId === undefined || rec.nextBinding === undefined) continue;
      checkBinding(rec.conversationId, profileId, rec.nextBinding);
    }
  }

  const missingProfiles = [...missingProfilesSet].sort(asciiCompare);
  return {
    ok:
      missingProfiles.length === 0
      && invalidModels.length === 0
      && missingInstructionPresets.length === 0
      && missingSettlePresets.length === 0,
    missingProfiles,
    invalidModels,
    missingInstructionPresets,
    missingSettlePresets,
  };
}
