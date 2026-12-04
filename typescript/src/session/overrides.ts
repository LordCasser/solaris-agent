/** Session-scoped 3-layer tool overrides (`memory` / `session`), 6-state `listTools`, and `tools_changed` watch diff emission. */
import {
  DEFAULT_TOOL_GROUP,
  isReservedToolName,
  TOOL_GROUP,
  TOOL_NAME,
} from '../definitions/tool.js';
import { ServiceError } from '../errors/serviceError.js';
import type { SessionWatchObserver } from '../observation/watch.js';
import {
  sessionOverridesChange,
  type CompactionViewRecord,
  type SessionOverridesLayer,
  type SessionOverridesPatch,
  type SessionOverridesView,
  type ToolOverrideState,
} from '../records/conversation.js';
import {
  hasConversationInboxArtifacts,
  hasConversationPersistedArtifacts,
} from '../runtime/collaboration/inbox.js';
import {
  assembleConversationCapabilities,
  listSessionToolsFromCapabilities,
} from '../runtime/context/selection.js';
import type { ConversationTurnDriver } from '../runtime/execution/turnDriver.js';
import type { BackgroundTasks } from '../runtime/scheduler/background.js';
import type { Change } from '../storage/journal.js';
import type { CommitMutex } from '../surface/concurrency.js';
import { resolveProfileAllowedSkillIds } from '../surface/skills.js';
import {
  surfaceSkillCanonical,
  type HostSurfaceSnapshot,
} from '../surface/snapshot.js';
import {
  deriveAdmittedDeferredTools,
  resolveConversationToolStates,
  type ListToolsFilter,
  type SessionOverridesPair,
  type SessionToolView,
} from '../surface/toolPool.js';
import { canonicalJson, isJsonObject, onlyKeys } from '../util/json.js';
import { now } from '../util/time.js';
import type { ConversationRegistry } from './registry.js';

export type SetOverridesOptions = {
  readonly scope?: 'memory' | 'session';
};

export type ConversationToolWatchSnapshot = {
  readonly poolGroups: ReadonlyMap<string, boolean>;
  readonly availableTools: ReadonlySet<string>;
};

/** Per-conversation canonical descriptor map (`skillId -> canonicalJson(surfaceSkillCanonical)`) for `skills_changed`. */
export type ConversationSkillWatchSnapshot = ReadonlyMap<string, string>;

export type MutableOverridesLayer = {
  toolGroups: Record<string, 'disabled' | 'enabled'>;
  tools: Record<string, 'disabled' | 'enabled'>;
};

const VALID_OVERRIDE_STATES = new Set<ToolOverrideState>(['disabled', 'enabled', 'inherit']);

function asciiCompare(a: string, b: string): number {
  return a < b ? -1 : a > b ? 1 : 0;
}

export function validateOverridesPatch(raw: unknown): SessionOverridesPatch {
  if (!isJsonObject(raw)) {
    throw new ServiceError('invalid-override', 400, { reason: 'patch-not-object' });
  }
  onlyKeys(raw, ['toolGroups', 'tools'], 'invalid-override');

  let toolGroups: Record<string, ToolOverrideState> | undefined;
  if (raw.toolGroups !== undefined) {
    if (!isJsonObject(raw.toolGroups)) {
      throw new ServiceError('invalid-override', 400, { field: 'toolGroups' });
    }
    toolGroups = {};
    for (const [gid, state] of Object.entries(raw.toolGroups)) {
      if (gid === DEFAULT_TOOL_GROUP || !TOOL_GROUP.test(gid)) {
        throw new ServiceError('invalid-override', 400, { field: 'toolGroups', group: gid });
      }
      if (typeof state !== 'string' || !VALID_OVERRIDE_STATES.has(state as ToolOverrideState)) {
        throw new ServiceError('invalid-override', 400, { field: 'toolGroups', group: gid });
      }
      toolGroups[gid] = state as ToolOverrideState;
    }
  }

  let tools: Record<string, ToolOverrideState> | undefined;
  if (raw.tools !== undefined) {
    if (!isJsonObject(raw.tools)) {
      throw new ServiceError('invalid-override', 400, { field: 'tools' });
    }
    tools = {};
    for (const [name, state] of Object.entries(raw.tools)) {
      if (!TOOL_NAME.test(name) || isReservedToolName(name)) {
        throw new ServiceError('invalid-override', 400, { field: 'tools', tool: name });
      }
      if (typeof state !== 'string' || !VALID_OVERRIDE_STATES.has(state as ToolOverrideState)) {
        throw new ServiceError('invalid-override', 400, { field: 'tools', tool: name });
      }
      tools[name] = state as ToolOverrideState;
    }
  }

  return {
    ...(toolGroups === undefined ? {} : { toolGroups }),
    ...(tools === undefined ? {} : { tools }),
  };
}

export function applyOverridesToLayer(
  base: SessionOverridesLayer,
  patch: SessionOverridesPatch,
): MutableOverridesLayer {
  const toolGroups: Record<string, 'disabled' | 'enabled'> = { ...base.toolGroups };
  if (patch.toolGroups !== undefined) {
    for (const [gid, state] of Object.entries(patch.toolGroups)) {
      if (state === 'inherit') delete toolGroups[gid];
      else toolGroups[gid] = state;
    }
  }
  const tools: Record<string, 'disabled' | 'enabled'> = { ...base.tools };
  if (patch.tools !== undefined) {
    for (const [name, state] of Object.entries(patch.tools)) {
      if (state === 'inherit') delete tools[name];
      else tools[name] = state;
    }
  }
  return { toolGroups, tools };
}

export function buildOverridesView(
  rev: number,
  memory: SessionOverridesLayer,
  session: SessionOverridesLayer,
): SessionOverridesView {
  return {
    rev,
    memory: {
      toolGroups: { ...memory.toolGroups },
      tools: { ...memory.tools },
    },
    session: {
      toolGroups: { ...session.toolGroups },
      tools: { ...session.tools },
    },
    effective: {
      toolGroups: { ...session.toolGroups, ...memory.toolGroups },
      tools: { ...session.tools, ...memory.tools },
    },
  };
}

export type OverridesContext = {
  readonly commitMutex: CommitMutex;
  readonly registry: ConversationRegistry;
  readonly drivers: ReadonlyMap<string, ConversationTurnDriver>;
  readonly backgroundTasks: BackgroundTasks;
  readonly watchers: ReadonlySet<SessionWatchObserver>;
  requireOpen(): void;
  getSurface(): HostSurfaceSnapshot;
  getBranchRecords(): ReadonlyMap<string, unknown>;
  firstCommitSeq(id: string): number | undefined;
  activeCompactionViewOf(cid: string): CompactionViewRecord | null;
  getOverridesPair(): SessionOverridesPair;
  getOverridesRev(): number;
  setSessionOverrides(next: MutableOverridesLayer): void;
  setMemoryOverrides(next: MutableOverridesLayer): void;
  incrementOverridesRev(): void;
  commitInternal(changes: readonly Change[]): number;
};

/** Read-only 3-layer tool enumeration (`system` mounted tools + `registered` tools with 6-state resolution). */
export function listSessionTools(
  ctx: OverridesContext,
  conversationId?: string,
  filter?: ListToolsFilter,
): SessionToolView[] {
  ctx.requireOpen();
  const cid = conversationId ?? ctx.registry.foregroundConversationId;
  const conv = ctx.registry.peek(cid);
  if (conv === undefined) {
    throw new ServiceError('conversation-not-found', 404, { conversationId: cid });
  }
  const surface = ctx.getSurface();
  const profile = surface.profiles.get(conv.profileKey);
  if (profile === undefined) {
    throw new ServiceError('profile-not-found', 404, { profileId: conv.profileKey });
  }
  const driver = ctx.drivers.get(cid);
  const branchRecords = ctx.getBranchRecords();
  const caps = driver !== undefined
    ? driver.assembleCapabilities(conv, surface)
    : assembleConversationCapabilities({
        conversation: conv,
        profile,
        surface,
        overrides: ctx.getOverridesPair(),
        workspaceInstructions: surface.workspaceInstructions,
        admittedDeferredTools: deriveAdmittedDeferredTools(
          branchRecords,
          cid,
          id => ctx.firstCommitSeq(id),
        ),
        hasCompactedHistory: ctx.activeCompactionViewOf(cid) !== null,
        hasAnyDescendants: ctx.registry.hasAnyDescendants(cid),
        hasActiveBackgroundTasks: ctx.backgroundTasks.hasActiveForConversation(cid),
        hasInboxArtifacts: hasConversationInboxArtifacts(branchRecords, cid),
        hasOwnPersistedArtifacts: hasConversationPersistedArtifacts(branchRecords, cid),
        effort: conv.activeBinding.effort,
      });
  return listSessionToolsFromCapabilities(caps, filter);
}

/** Snapshot per-conversation pool group enabled states & available tools for `tools_changed` diffing. */
export function captureConversationToolWatchStates(
  ctx: OverridesContext,
): Map<string, ConversationToolWatchSnapshot> {
  const surface = ctx.getSurface();
  const overrides = ctx.getOverridesPair();
  const branchRecords = ctx.getBranchRecords();
  const out = new Map<string, ConversationToolWatchSnapshot>();
  for (const conv of ctx.registry.all()) {
    const profile = surface.profiles.get(conv.profileKey);
    if (profile === undefined) continue;
    const admitted = deriveAdmittedDeferredTools(
      branchRecords,
      conv.conversationId,
      id => ctx.firstCommitSeq(id),
    );
    const resolved = resolveConversationToolStates({
      conversation: conv,
      profile,
      surface,
      overrides,
      admittedOrdered: admitted,
    });
    out.set(conv.conversationId, {
      poolGroups: resolved.poolGroupStates,
      availableTools: resolved.effectiveAvailableTools,
    });
  }
  return out;
}

/** Emit transient `tools_changed` watch events for every conversation whose effective tool pool changed. */
export function emitToolsChangedDiff(
  ctx: OverridesContext,
  before: ReadonlyMap<string, ConversationToolWatchSnapshot>,
  generation: number,
): void {
  if (ctx.watchers.size === 0) return;
  const after = captureConversationToolWatchStates(ctx);
  const cids = new Set<string>([...before.keys(), ...after.keys()]);
  const sortedCids = [...cids].sort(asciiCompare);
  const overridesRev = ctx.getOverridesRev();

  for (const cid of sortedCids) {
    const prev = before.get(cid) ?? { poolGroups: new Map<string, boolean>(), availableTools: new Set<string>() };
    const curr = after.get(cid) ?? { poolGroups: new Map<string, boolean>(), availableTools: new Set<string>() };

    const addedGroups: string[] = [];
    const removedGroups: string[] = [];
    const disabledGroups: string[] = [];
    const enabledGroups: string[] = [];
    for (const [gid, enabled] of curr.poolGroups) {
      if (!prev.poolGroups.has(gid)) {
        addedGroups.push(gid);
      } else {
        const prevEnabled = prev.poolGroups.get(gid)!;
        if (prevEnabled && !enabled) disabledGroups.push(gid);
        else if (!prevEnabled && enabled) enabledGroups.push(gid);
      }
    }
    for (const gid of prev.poolGroups.keys()) {
      if (!curr.poolGroups.has(gid)) {
        removedGroups.push(gid);
      }
    }

    const addedTools: string[] = [];
    const removedTools: string[] = [];
    for (const name of curr.availableTools) {
      if (!prev.availableTools.has(name)) addedTools.push(name);
    }
    for (const name of prev.availableTools) {
      if (!curr.availableTools.has(name)) removedTools.push(name);
    }

    addedGroups.sort(asciiCompare);
    removedGroups.sort(asciiCompare);
    disabledGroups.sort(asciiCompare);
    enabledGroups.sort(asciiCompare);
    addedTools.sort(asciiCompare);
    removedTools.sort(asciiCompare);

    if (
      addedGroups.length === 0
      && removedGroups.length === 0
      && disabledGroups.length === 0
      && enabledGroups.length === 0
      && addedTools.length === 0
      && removedTools.length === 0
    ) {
      continue;
    }

    for (const watcher of [...ctx.watchers]) {
      if (watcher.conversationId === undefined || watcher.conversationId === cid) {
        try {
          watcher.push({
            type: 'tools_changed',
            conversationId: cid,
            generation,
            overridesRev,
            addedGroups,
            removedGroups,
            disabledGroups,
            enabledGroups,
            addedTools,
            removedTools,
          });
        } catch {
          // Isolate observer errors.
        }
      }
    }
  }
}

/** Snapshot per-non-closed-conversation visible skill canonical descriptors for `skills_changed` diffing.
 *  Covers all non-closed conversations (including `ephemeral`; excluding `closed`). */
export function captureConversationSkillWatchStates(
  ctx: OverridesContext,
): Map<string, ConversationSkillWatchSnapshot> {
  const surface = ctx.getSurface();
  const out = new Map<string, ConversationSkillWatchSnapshot>();
  for (const conv of ctx.registry.all()) {
    if (conv.lifecycle === 'closed') continue;
    const profile = surface.profiles.get(conv.profileKey);
    const descriptors = new Map<string, string>();
    if (profile !== undefined) {
      const allowedIds = resolveProfileAllowedSkillIds(profile, surface.skills);
      for (const id of allowedIds) {
        const skill = surface.skills.get(id);
        if (skill !== undefined) {
          descriptors.set(id, canonicalJson(surfaceSkillCanonical(skill)));
        }
      }
    }
    out.set(conv.conversationId, descriptors);
  }
  return out;
}

/** Emit transient `skills_changed` watch events for every non-closed conversation whose effective visible
 *  skill canonical descriptors changed (`addedSkills`, `removedSkills`, `updatedSkills` sorted ASCII). */
export function emitSkillsChangedDiff(
  ctx: OverridesContext,
  before: ReadonlyMap<string, ConversationSkillWatchSnapshot>,
  generation: number,
): void {
  if (ctx.watchers.size === 0) return;
  const after = captureConversationSkillWatchStates(ctx);
  const cids = new Set<string>([...before.keys(), ...after.keys()]);
  const sortedCids = [...cids].sort(asciiCompare);

  for (const cid of sortedCids) {
    const prev = before.get(cid) ?? new Map<string, string>();
    const curr = after.get(cid) ?? new Map<string, string>();

    const addedSkills: string[] = [];
    const removedSkills: string[] = [];
    const updatedSkills: string[] = [];

    for (const [id, currCanon] of curr) {
      const prevCanon = prev.get(id);
      if (prevCanon === undefined) {
        addedSkills.push(id);
      } else if (prevCanon !== currCanon) {
        updatedSkills.push(id);
      }
    }
    for (const id of prev.keys()) {
      if (!curr.has(id)) {
        removedSkills.push(id);
      }
    }

    addedSkills.sort(asciiCompare);
    removedSkills.sort(asciiCompare);
    updatedSkills.sort(asciiCompare);

    if (addedSkills.length === 0 && removedSkills.length === 0 && updatedSkills.length === 0) {
      continue;
    }

    for (const watcher of [...ctx.watchers]) {
      if (watcher.conversationId === undefined || watcher.conversationId === cid) {
        try {
          watcher.push({
            type: 'skills_changed',
            conversationId: cid,
            generation,
            addedSkills,
            removedSkills,
            updatedSkills,
          });
        } catch {
          // Isolate observer errors.
        }
      }
    }
  }
}

/** Apply tristate (`'disabled' | 'enabled' | 'inherit'`) overrides to this Session (`scope: 'memory'` or `'session'`). */
export async function applySessionOverrides(
  ctx: OverridesContext,
  patch: SessionOverridesPatch,
  options?: SetOverridesOptions,
): Promise<SessionOverridesView> {
  ctx.requireOpen();
  if (options !== undefined && !isJsonObject(options)) {
    throw new ServiceError('invalid-override', 400, { field: 'options' });
  }
  if (options !== undefined) {
    onlyKeys(options, ['scope'], 'invalid-override');
  }
  const scope = options?.scope ?? 'memory';
  if (scope !== 'memory' && scope !== 'session') {
    throw new ServiceError('invalid-override', 400, { field: 'scope' });
  }
  const validated = validateOverridesPatch(patch);

  return await ctx.commitMutex.run(async () => {
    ctx.requireOpen();
    const before = captureConversationToolWatchStates(ctx);
    const pair = ctx.getOverridesPair();
    if (scope === 'session') {
      const nextLayer = applyOverridesToLayer(pair.session, validated);
      ctx.commitInternal([
        sessionOverridesChange({
          toolGroups: { ...nextLayer.toolGroups },
          tools: { ...nextLayer.tools },
          updatedAt: now(),
        }),
      ]);
      ctx.setSessionOverrides(nextLayer);
    } else {
      ctx.setMemoryOverrides(applyOverridesToLayer(pair.memory, validated));
    }
    ctx.incrementOverridesRev();
    emitToolsChangedDiff(ctx, before, ctx.getSurface().generation);
    const updated = ctx.getOverridesPair();
    return buildOverridesView(ctx.getOverridesRev(), updated.memory, updated.session);
  });
}
