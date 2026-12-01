/** Neutral ToolPool boundary evaluation, 3-layer override resolution, 6-status tool views, and 4-segment ordering. */
import type { ProfileDefinition } from '../definitions/profile.js';
import {
  DEFAULT_TOOL_GROUP,
  DEFAULT_TOOL_KIND,
  matchAnyGroupPattern,
  type ToolDefinition,
  type ToolDelivery,
  type ToolOwner,
} from '../definitions/tool.js';
import { getBranchMetaView } from '../records/branchMetaView.js';
import {
  emptyOverridesLayer,
  loadConversationMessages,
  type ConversationRecord,
  type SessionOverridesLayer,
} from '../records/conversation.js';
import { clone, isJsonObject } from '../util/json.js';
import {
  toolFingerprint,
  type HostSurfaceSnapshot,
  type ToolGroupSnapshot,
} from './snapshot.js';

/** Filter accepted by `server.listTools(filter?)` and `session.listTools(conversationId?, filter?)`. */
export type ListToolsFilter = {
  readonly owner?: ToolOwner;
  readonly kind?: string;
  readonly group?: string;
};

/** Read-only server-level registered tool entry returned by `server.listTools`. */
export type ServerToolView = {
  readonly name: string;
  readonly owner: 'registered';
  readonly kind: string;
  readonly group: string;
  readonly delivery: ToolDelivery;
  readonly enabled: boolean;
  readonly description: string;
  readonly fingerprint: string;
};

/** Six-state effective tool resolution status returned by `session.listTools`. */
export type SessionToolStatus =
  | 'active'
  | 'deferred'
  | 'narrowed_by_binding'
  | 'disabled_by_session'
  | 'disabled_by_server'
  | 'outside_pool';

/** Deciding override layer for a tool entry in `session.listTools`. */
export type OverrideScope = 'memory' | 'session' | 'none';

/** Read-only session/conversation tool entry returned by `session.listTools`. */
export type SessionToolView = {
  readonly name: string;
  readonly owner: ToolOwner;
  readonly kind: string;
  readonly group: string;
  readonly delivery: ToolDelivery;
  readonly description: string;
  readonly fingerprint: string;
  readonly status: SessionToolStatus;
  readonly overrideScope: OverrideScope;
  readonly admitted: boolean;
};

export type ResolvedRegisteredTool = {
  readonly tool: ToolDefinition;
  readonly kind: string;
  readonly group: string;
  readonly delivery: ToolDelivery;
  readonly status: SessionToolStatus;
  readonly overrideScope: OverrideScope;
  readonly admitted: boolean;
};

export type ResolvedConversationTools = {
  /** Every registered tool on `surface`, sorted (`default` by name ASCII, then dynamic groups by `(group, name)` ASCII). */
  readonly registered: readonly ResolvedRegisteredTool[];
  /** Lookup map by tool name. */
  readonly byName: ReadonlyMap<string, ResolvedRegisteredTool>;
  /** Segment 1: non-deferred static core tools (`Profile.tools` declaration order). */
  readonly activeStaticCore: readonly ToolDefinition[];
  /** Segment 3: eager dynamic group tools (`(group, name)` ASCII order). */
  readonly activeEagerDynamic: readonly ToolDefinition[];
  /** Segment 4: admitted deferred tools (Journal physical `commitSeq` order). */
  readonly activeAdmittedDeferred: readonly ToolDefinition[];
  /** Unadmitted deferred tools still awaiting `search_tools`. */
  readonly deferredPool: readonly ToolDefinition[];
  /** Union of active domain tools and deferred pool (`activeDomainTools ∪ deferredPool`). */
  readonly effectiveAvailableTools: ReadonlySet<string>;
  /** Effective group enablement for dynamic groups matching this conversation's pool (used by `tools_changed`). */
  readonly poolGroupStates: ReadonlyMap<string, boolean>;
};

export type SessionOverridesPair = {
  readonly memory: SessionOverridesLayer;
  readonly session: SessionOverridesLayer;
};

function asciiCompare(a: string, b: string): number {
  return a < b ? -1 : a > b ? 1 : 0;
}

/** Enumerate registered tools from the current `HostSurfaceSnapshot` (`owner: 'system'` returns `[]`). */
export function listServerTools(surface: HostSurfaceSnapshot, filter: ListToolsFilter = {}): ServerToolView[] {
  if (filter.owner === 'system') return [];
  const entries: ServerToolView[] = [];
  const coreList = [...surface.coreTools.values()].sort((a, b) => asciiCompare(a.name, b.name));
  for (const tool of coreList) {
    const kind = tool.kind ?? DEFAULT_TOOL_KIND;
    const group = DEFAULT_TOOL_GROUP;
    if (filter.kind !== undefined && kind !== filter.kind) continue;
    if (filter.group !== undefined && group !== filter.group) continue;
    entries.push({
      name: tool.name,
      owner: 'registered',
      kind,
      group,
      delivery: tool.delivery ?? 'eager',
      enabled: true,
      description: tool.description,
      fingerprint: toolFingerprint(tool),
    });
  }
  const sortedGroups = [...surface.toolGroups.values()].sort((a, b) => asciiCompare(a.groupId, b.groupId));
  for (const groupSnap of sortedGroups) {
    if (filter.group !== undefined && groupSnap.groupId !== filter.group) continue;
    const groupTools = [...groupSnap.tools.values()].sort((a, b) => asciiCompare(a.name, b.name));
    for (const tool of groupTools) {
      const kind = tool.kind ?? groupSnap.kind;
      if (filter.kind !== undefined && kind !== filter.kind) continue;
      entries.push({
        name: tool.name,
        owner: 'registered',
        kind,
        group: groupSnap.groupId,
        delivery: tool.delivery ?? groupSnap.delivery ?? 'deferred',
        enabled: groupSnap.enabled,
        description: tool.description,
        fingerprint: toolFingerprint(tool),
      });
    }
  }
  return clone(entries);
}

/** Compute deterministic monotonic intersection of two tool name lists, preserving declaration order. */
export function intersectTools(parent: readonly string[], requested: readonly string[]): string[] {
  const allowed = new Set(parent);
  const seen = new Set<string>();
  const out: string[] = [];
  for (const name of requested) {
    if (allowed.has(name) && !seen.has(name)) {
      seen.add(name);
      out.push(name);
    }
  }
  return out;
}

/** Single-precedence effective delivery resolution (`design.md` §5.3):
 *  1. `Profile.deferredTools` contains `tool.name` -> `'deferred'`
 *  2. `tool.delivery` declared -> `tool.delivery`
 *  3. `groupSnap.delivery` declared -> `groupSnap.delivery`
 *  4. Core tool (`group === 'default'`) -> `'eager'`; dynamic group -> `Profile.toolPool.dynamicDelivery ?? 'deferred'` */
export function effectiveDelivery(
  tool: ToolDefinition,
  groupSnap: ToolGroupSnapshot | undefined,
  profile: ProfileDefinition,
): ToolDelivery {
  if (profile.deferredTools !== undefined && profile.deferredTools.includes(tool.name)) {
    return 'deferred';
  }
  if (tool.delivery !== undefined) {
    return tool.delivery;
  }
  if (groupSnap !== undefined && groupSnap.delivery !== undefined) {
    return groupSnap.delivery;
  }
  if ((tool.group ?? DEFAULT_TOOL_GROUP) === DEFAULT_TOOL_GROUP) {
    return 'eager';
  }
  return profile.toolPool?.dynamicDelivery ?? 'deferred';
}

/** Pure static core boundary of a conversation (NEVER includes overrides, activeBinding narrowing, or admitted state). */
export function conversationStaticBoundary(
  conversation: ConversationRecord,
  surface: HostSurfaceSnapshot,
): string[] {
  if (conversation.toolPool.mode === 'locked') {
    return conversation.toolPool.tools.filter(name => surface.coreTools.has(name));
  }
  const profileTools = surface.profiles.get(conversation.profileKey)?.tools ?? [];
  const source = conversation.toolPool.allowedTools ?? profileTools;
  return source.filter(name => surface.coreTools.has(name));
}

/** Pure dynamic group patterns of a conversation (NEVER includes overrides). */
export function conversationGroupPatterns(
  conversation: ConversationRecord,
  surface: HostSurfaceSnapshot,
): readonly string[] {
  if (conversation.toolPool.mode === 'locked') return [];
  if (conversation.toolPool.allowedGroups !== undefined) {
    return conversation.toolPool.allowedGroups;
  }
  return surface.profiles.get(conversation.profileKey)?.toolPool?.groups ?? [];
}

/** Pure total pool boundary tools of a conversation (for `Directive({ type: 'tools' })` & delegation; NEVER includes overrides). */
export function conversationPoolBoundaryTools(
  conversation: ConversationRecord,
  surface: HostSurfaceSnapshot,
): string[] {
  if (conversation.toolPool.mode === 'locked') {
    return conversation.toolPool.tools.filter(name => surface.allTools.has(name));
  }
  const seen = new Set<string>();
  const out: string[] = [];
  for (const name of conversationStaticBoundary(conversation, surface)) {
    if (!seen.has(name)) {
      seen.add(name);
      out.push(name);
    }
  }
  const patterns = conversationGroupPatterns(conversation, surface);
  if (patterns.length > 0) {
    const sortedGroupIds = [...surface.toolGroups.keys()].sort(asciiCompare);
    for (const gid of sortedGroupIds) {
      if (!matchAnyGroupPattern(patterns, gid)) continue;
      const groupSnap = surface.toolGroups.get(gid)!;
      const names = [...groupSnap.tools.keys()].sort(asciiCompare);
      for (const name of names) {
        if (!seen.has(name)) {
          seen.add(name);
          out.push(name);
        }
      }
    }
  }
  return out;
}

/** Pure capability ceiling of a `ProfileDefinition` against `surface` (`profile.tools ∪ matching dynamic group tools`). */
export function profileCapTools(
  profile: ProfileDefinition,
  surface: HostSurfaceSnapshot,
): string[] {
  const seen = new Set<string>();
  const out: string[] = [];
  for (const name of profile.tools) {
    if (surface.allTools.has(name) && !seen.has(name)) {
      seen.add(name);
      out.push(name);
    }
  }
  const patterns = profile.toolPool?.groups ?? [];
  if (patterns.length > 0) {
    const sortedGroupIds = [...surface.toolGroups.keys()].sort(asciiCompare);
    for (const gid of sortedGroupIds) {
      if (!matchAnyGroupPattern(patterns, gid)) continue;
      const groupSnap = surface.toolGroups.get(gid)!;
      const names = [...groupSnap.tools.keys()].sort(asciiCompare);
      for (const name of names) {
        if (surface.allTools.has(name) && !seen.has(name)) {
          seen.add(name);
          out.push(name);
        }
      }
    }
  }
  return out;
}

/** Pure derivation of admitted deferred tool names in exact Journal physical `commitSeq` (then declaration index) order. */
export function deriveAdmittedDeferredTools(
  records: ReadonlyMap<string, unknown>,
  conversationId: string,
  firstCommitSeq: (recordId: string) => number | undefined,
): string[] {
  const declOrderByCallRef = new Map<string, number>();
  let declCounter = 0;

  const metaView = getBranchMetaView(records);
  if (metaView !== undefined) {
    for (const slot of metaView.messagesForConversation(conversationId)) {
      if (slot.meta.role === 'assistant' && slot.meta.assistantToolCallRefs !== undefined) {
        for (const callRef of slot.meta.assistantToolCallRefs) {
          declOrderByCallRef.set(callRef, declCounter);
          declCounter += 1;
        }
      }
    }

    const hits: Array<{
      readonly commitSeq: number;
      readonly declOrder: number;
      readonly changeIndex: number;
      readonly callRef: string;
      readonly names: readonly string[];
    }> = [];

    for (const slot of metaView.calls(conversationId)) {
      if (slot.meta.isAdmittedSearchTools !== true || slot.meta.admittedToolNames === undefined || slot.meta.admittedToolNames.length === 0) {
        continue;
      }
      const key = `call:${slot.meta.callRef}`;
      hits.push({
        commitSeq: firstCommitSeq(key) ?? slot.seq,
        declOrder: declOrderByCallRef.get(slot.meta.callRef) ?? Number.MAX_SAFE_INTEGER,
        changeIndex: slot.meta.changeIndex,
        callRef: slot.meta.callRef,
        names: slot.meta.admittedToolNames,
      });
    }

    hits.sort(
      (a, b) =>
        a.commitSeq - b.commitSeq
        || a.declOrder - b.declOrder
        || a.changeIndex - b.changeIndex
        || asciiCompare(a.callRef, b.callRef),
    );

    const admitted: string[] = [];
    const seen = new Set<string>();
    for (const hit of hits) {
      for (const name of hit.names) {
        if (!seen.has(name)) {
          seen.add(name);
          admitted.push(name);
        }
      }
    }
    return admitted;
  }

  for (const msg of loadConversationMessages(records, conversationId)) {
    if (msg.role === 'assistant' && msg.toolCalls !== undefined) {
      for (const tc of msg.toolCalls) {
        declOrderByCallRef.set(tc.callRef, declCounter);
        declCounter += 1;
      }
    }
  }

  const hits: Array<{
    readonly commitSeq: number;
    readonly declOrder: number;
    readonly callRef: string;
    readonly names: readonly string[];
  }> = [];

  for (const key of records.keys()) {
    if (!key.startsWith('call:')) continue;
    const value = records.get(key);
    if (!isJsonObject(value)) continue;
    if (value.conversationId !== conversationId || value.status !== 'succeeded' || value.name !== 'search_tools') continue;
    if (!isJsonObject(value.discovery) || !Array.isArray(value.discovery.candidates)) continue;
    const callRef = key.slice('call:'.length);
    const names: string[] = [];
    for (const item of value.discovery.candidates) {
      if (isJsonObject(item) && typeof item.name === 'string' && item.name.length > 0) {
        names.push(item.name);
      }
    }
    if (names.length === 0) continue;
    hits.push({
      commitSeq: firstCommitSeq(key) ?? Number.MAX_SAFE_INTEGER,
      declOrder: declOrderByCallRef.get(callRef) ?? Number.MAX_SAFE_INTEGER,
      callRef,
      names,
    });
  }

  hits.sort(
    (a, b) =>
      a.commitSeq - b.commitSeq
      || a.declOrder - b.declOrder
      || asciiCompare(a.callRef, b.callRef),
  );

  const admitted: string[] = [];
  const seen = new Set<string>();
  for (const hit of hits) {
    for (const name of hit.names) {
      if (!seen.has(name)) {
        seen.add(name);
        admitted.push(name);
      }
    }
  }
  return admitted;
}

/** Single authoritative 3-layer tool resolution algebra (`Layer 3 memory > Layer 2 session > Layer 1 server`).
 *  Shared by capability assembly, `session.listTools`, `tools_changed` diffing, and pre-dispatch re-check. */
export function resolveConversationToolStates(params: {
  readonly conversation: ConversationRecord;
  readonly profile: ProfileDefinition;
  readonly surface: HostSurfaceSnapshot;
  readonly overrides?: SessionOverridesPair;
  readonly admittedOrdered: readonly string[];
}): ResolvedConversationTools {
  const { conversation, profile, surface, admittedOrdered } = params;
  const memLayer = params.overrides?.memory ?? emptyOverridesLayer();
  const sesLayer = params.overrides?.session ?? emptyOverridesLayer();

  const lockedSet = conversation.toolPool.mode === 'locked'
    ? new Set(conversation.toolPool.tools)
    : null;
  const dynamicCoreAllowed = conversation.toolPool.mode === 'dynamic'
    ? new Set(conversation.toolPool.allowedTools ?? profile.tools)
    : null;
  const dynamicGroupPatterns = conversation.toolPool.mode === 'dynamic'
    ? (conversation.toolPool.allowedGroups ?? profile.toolPool?.groups ?? [])
    : [];
  const bindingToolsSet = conversation.activeBinding.tools !== undefined
    ? new Set(conversation.activeBinding.tools)
    : null;
  const admittedSet = new Set(admittedOrdered);

  const orderedRegistered: ToolDefinition[] = [];
  for (const t of [...surface.coreTools.values()].sort((a, b) => asciiCompare(a.name, b.name))) {
    orderedRegistered.push(t);
  }
  const sortedGroupIds = [...surface.toolGroups.keys()].sort(asciiCompare);
  for (const gid of sortedGroupIds) {
    const gSnap = surface.toolGroups.get(gid)!;
    for (const t of [...gSnap.tools.values()].sort((a, b) => asciiCompare(a.name, b.name))) {
      orderedRegistered.push(t);
    }
  }

  const registered: ResolvedRegisteredTool[] = [];
  const byName = new Map<string, ResolvedRegisteredTool>();
  const poolGroupStates = new Map<string, boolean>();

  const evaluateGroup = (g: string, groupInPool: boolean): {
    readonly enabled: boolean;
    readonly disabledReason: 'disabled_by_session' | 'disabled_by_server' | null;
    readonly decidingScope: OverrideScope;
    readonly overrideActive: boolean;
  } => {
    if (g === DEFAULT_TOOL_GROUP) {
      return { enabled: true, disabledReason: null, decidingScope: 'none', overrideActive: false };
    }
    const gSnap = surface.toolGroups.get(g);
    const serverEnabled = gSnap?.enabled === true;
    const memG = memLayer.toolGroups[g];
    const sesG = sesLayer.toolGroups[g];
    const ovG = memG ?? sesG;
    const ovGScope: OverrideScope = memG !== undefined ? 'memory' : sesG !== undefined ? 'session' : 'none';

    if (ovG === 'disabled') {
      return { enabled: false, disabledReason: 'disabled_by_session', decidingScope: ovGScope, overrideActive: true };
    }
    if (ovG === 'enabled') {
      if (conversation.toolPool.mode === 'dynamic' && groupInPool) {
        return { enabled: true, disabledReason: null, decidingScope: ovGScope, overrideActive: true };
      }
      return {
        enabled: serverEnabled,
        disabledReason: serverEnabled ? null : 'disabled_by_server',
        decidingScope: serverEnabled ? ovGScope : 'none',
        overrideActive: serverEnabled,
      };
    }
    return {
      enabled: serverEnabled,
      disabledReason: serverEnabled ? null : 'disabled_by_server',
      decidingScope: 'none',
      overrideActive: false,
    };
  };

  for (const gid of sortedGroupIds) {
    const gSnap = surface.toolGroups.get(gid)!;
    const groupRelevant = conversation.toolPool.mode === 'dynamic'
      ? matchAnyGroupPattern(dynamicGroupPatterns, gid)
      : [...gSnap.tools.keys()].some(name => lockedSet!.has(name));
    if (groupRelevant) {
      poolGroupStates.set(gid, evaluateGroup(gid, groupRelevant).enabled);
    }
  }

  for (const tool of orderedRegistered) {
    const g = tool.group ?? DEFAULT_TOOL_GROUP;
    const groupSnap = g === DEFAULT_TOOL_GROUP ? undefined : surface.toolGroups.get(g);
    const kind = tool.kind ?? groupSnap?.kind ?? DEFAULT_TOOL_KIND;
    const delivery = effectiveDelivery(tool, groupSnap, profile);

    const inPool = conversation.toolPool.mode === 'locked'
      ? lockedSet!.has(tool.name)
      : g === DEFAULT_TOOL_GROUP
        ? dynamicCoreAllowed!.has(tool.name)
        : matchAnyGroupPattern(dynamicGroupPatterns, g);

    let status: SessionToolStatus;
    let overrideScope: OverrideScope = 'none';
    let admitted = false;

    if (!inPool) {
      status = 'outside_pool';
      overrideScope = 'none';
    } else {
      const groupEval = evaluateGroup(g, true);
      if (!groupEval.enabled) {
        status = groupEval.disabledReason!;
        overrideScope = groupEval.decidingScope;
      } else {
        const memT = memLayer.tools[tool.name];
        const sesT = sesLayer.tools[tool.name];
        const ovT = memT ?? sesT;
        const ovTScope: OverrideScope = memT !== undefined ? 'memory' : sesT !== undefined ? 'session' : 'none';

        if (ovT === 'disabled') {
          status = 'disabled_by_session';
          overrideScope = ovTScope;
        } else {
          overrideScope = groupEval.overrideActive ? groupEval.decidingScope : ovTScope;
          if (bindingToolsSet !== null && !bindingToolsSet.has(tool.name)) {
            status = 'narrowed_by_binding';
          } else if (delivery === 'deferred') {
            admitted = admittedSet.has(tool.name);
            status = admitted ? 'active' : 'deferred';
          } else {
            status = 'active';
          }
        }
      }
    }

    const entry: ResolvedRegisteredTool = { tool, kind, group: g, delivery, status, overrideScope, admitted };
    registered.push(entry);
    byName.set(tool.name, entry);
  }

  // Segment 1: active non-deferred static core tools in `Profile.tools` declaration order
  const activeStaticCore: ToolDefinition[] = [];
  const seenStatic = new Set<string>();
  for (const name of profile.tools) {
    const entry = byName.get(name);
    if (entry !== undefined && entry.group === DEFAULT_TOOL_GROUP && entry.status === 'active' && entry.delivery === 'eager') {
      activeStaticCore.push(entry.tool);
      seenStatic.add(name);
    }
  }
  for (const entry of registered) {
    if (entry.group === DEFAULT_TOOL_GROUP && entry.status === 'active' && entry.delivery === 'eager' && !seenStatic.has(entry.tool.name)) {
      activeStaticCore.push(entry.tool);
      seenStatic.add(entry.tool.name);
    }
  }

  // Segment 3: active eager dynamic group tools in `(group, name)` ASCII order
  const activeEagerDynamic: ToolDefinition[] = [];
  for (const entry of registered) {
    if (entry.group !== DEFAULT_TOOL_GROUP && entry.status === 'active' && entry.delivery === 'eager') {
      activeEagerDynamic.push(entry.tool);
    }
  }

  // Segment 4: admitted deferred tools (core + dynamic) strictly in Journal physical `commitSeq` order
  const activeAdmittedDeferred: ToolDefinition[] = [];
  for (const name of admittedOrdered) {
    const entry = byName.get(name);
    if (entry !== undefined && entry.status === 'active' && entry.delivery === 'deferred' && entry.admitted) {
      activeAdmittedDeferred.push(entry.tool);
    }
  }

  // Unadmitted deferred pool: static core in `Profile.tools` order, then dynamic groups in `(group, name)` ASCII order
  const deferredPool: ToolDefinition[] = [];
  const seenDeferred = new Set<string>();
  for (const name of profile.tools) {
    const entry = byName.get(name);
    if (entry !== undefined && entry.group === DEFAULT_TOOL_GROUP && entry.status === 'deferred') {
      deferredPool.push(entry.tool);
      seenDeferred.add(name);
    }
  }
  for (const entry of registered) {
    if (entry.status === 'deferred' && !seenDeferred.has(entry.tool.name)) {
      deferredPool.push(entry.tool);
      seenDeferred.add(entry.tool.name);
    }
  }

  const effectiveAvailableTools = new Set<string>();
  for (const t of activeStaticCore) effectiveAvailableTools.add(t.name);
  for (const t of activeEagerDynamic) effectiveAvailableTools.add(t.name);
  for (const t of activeAdmittedDeferred) effectiveAvailableTools.add(t.name);
  for (const t of deferredPool) effectiveAvailableTools.add(t.name);

  return {
    registered,
    byName,
    activeStaticCore,
    activeEagerDynamic,
    activeAdmittedDeferred,
    deferredPool,
    effectiveAvailableTools,
    poolGroupStates,
  };
}
