/** Co-located runtime capability assembly (Layer 4a), domain tool usagePrompt assembly (Layer 4b), 3-layer tool resolution, and 4-segment ordering. */
import type { ReasoningEffort } from '../../definitions/configOptions.js';
import type { ProfileDefinition } from '../../definitions/profile.js';
import type { Provider, ProviderModel } from '../../definitions/provider.js';
import { splitModel } from '../../definitions/provider.js';
import {
  DEFAULT_TOOL_GROUP,
  DEFAULT_TOOL_KIND,
  matchAnyGroupPattern,
  type ToolDefinition,
  type ToolDelivery,
} from '../../definitions/tool.js';
import { ServiceError } from '../../errors/serviceError.js';
import {
  emptyOverridesLayer,
  loadConversationMessages,
  type ConversationRecord,
  type SessionOverridesLayer,
} from '../../records/conversation.js';
import type {
  HostSurfaceSnapshot,
  ListToolsFilter,
  OverrideScope,
  SessionToolStatus,
  SessionToolView,
  ToolGroupSnapshot,
} from '../../server/surface.js';
import { isJsonObject } from '../../util/json.js';
import {
  loadAskUserGuidance,
  loadDelegationGuidance,
  loadFence,
  loadGuard,
  loadSubmitOutputGuidance,
  loadTaskBoardGuidance,
} from '../context/messages.js';
import { toolFingerprint } from '../tool/discovery.js';
import {
  ASK_USER_TOOL,
  BACKGROUND_TASK_TOOL,
  CONVERSATION_ASK_TOOL,
  CONVERSATION_CANCEL_TOOL,
  CONVERSATION_OBSERVE_TOOL,
  CONVERSATION_SEND_TOOL,
  CONVERSATION_SPAWN_TOOL,
  LOAD_SKILL_TOOL,
  READ_ARTIFACT_TOOL,
  RECALL_CONTEXT_TOOL,
  SEARCH_SKILLS_TOOL,
  SEARCH_TOOLS_TOOL,
  TASK_BOARD_TOOL,
} from '../tool/registry.js';
import type { SkillCatalogEntry } from '../tool/skillTools.js';
import { buildSubmitTurnOutputTool } from '../tool/submitTurnOutput.js';
import { schedulingGuidance } from './schedulingPrompt.js';

export type ModelBinding = {
  readonly model: string;
  readonly provider: Provider;
  readonly entry: ProviderModel;
};

function asciiCompare(a: string, b: string): number {
  return a < b ? -1 : a > b ? 1 : 0;
}

/** Resolve every provider/model pair into a flat catalog map keyed by `"provider/model"`. */
export function buildModelCatalog(providers: readonly Provider[]): Map<string, ModelBinding> {
  const map = new Map<string, ModelBinding>();
  for (const provider of providers) {
    for (const entry of provider.models) {
      map.set(`${provider.id}/${entry.id}`, { model: `${provider.id}/${entry.id}`, provider, entry });
    }
  }
  return map;
}

/** Resolve one `"provider/model"` key against the catalog. */
export function resolveCatalogModel(catalog: ReadonlyMap<string, ModelBinding>, key: string): ModelBinding {
  splitModel(key);
  const binding = catalog.get(key);
  if (binding === undefined) throw new ServiceError('invalid-model', 400, { model: key });
  return binding;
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

  for (const [key, value] of records) {
    if (!key.startsWith('call:') || !isJsonObject(value)) continue;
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

  // Ordered iteration: `'default'` core tools by ASCII name, then dynamic groups by `(group, name)` ASCII.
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

  // Track group relevance for `poolGroupStates` (`tools_changed` event).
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
      // `locked` cannot widen or enable a server-disabled group via `'enabled'`,
      // but when server is already enabled (e.g., L3 memory `'enabled'` canceling L2 session `'disabled'`),
      // preserve `ovGScope` as the deciding override layer!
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
          // Group key takes precedence over tool key when a group override enabled a standby group.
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
  // (followed by any extra locked core tools in ASCII order).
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

  // Segment 3: active eager dynamic group tools in `(group, name)` ASCII order (already sorted in `registered`).
  const activeEagerDynamic: ToolDefinition[] = [];
  for (const entry of registered) {
    if (entry.group !== DEFAULT_TOOL_GROUP && entry.status === 'active' && entry.delivery === 'eager') {
      activeEagerDynamic.push(entry.tool);
    }
  }

  // Segment 4: admitted deferred tools (core + dynamic) strictly in Journal physical `commitSeq` order.
  const activeAdmittedDeferred: ToolDefinition[] = [];
  for (const name of admittedOrdered) {
    const entry = byName.get(name);
    if (entry !== undefined && entry.status === 'active' && entry.delivery === 'deferred' && entry.admitted) {
      activeAdmittedDeferred.push(entry.tool);
    }
  }

  // Unadmitted deferred pool: static core in `Profile.tools` order, then dynamic groups in `(group, name)` ASCII order.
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

export type SkillDisclosureMode =
  | { readonly kind: 'none' }
  | { readonly kind: 'inline-index'; readonly entries: readonly SkillCatalogEntry[] }
  | { readonly kind: 'search'; readonly entries: readonly SkillCatalogEntry[]; readonly searchHitIds: ReadonlySet<string> };

export type AssembledCapabilities = {
  /** Exact active ToolDefinitions in 4-segment deterministic order:
   *  [1: eager static core] -> [2: built-in system] -> [3: eager dynamic groups] -> [4: admitted deferred]. */
  readonly tools: Map<string, ToolDefinition>;
  /** Ordered domain tool definitions that are currently active & admitted (`[Seg1, Seg3, Seg4]`). */
  readonly activeDomainTools: readonly ToolDefinition[];
  /** Deferred tools still hidden pending `search_tools` admission. */
  readonly deferredPool: readonly ToolDefinition[];
  /** Complete resolved 3-layer registered tool states (shared with `listTools` & pre-dispatch check). */
  readonly resolved: ResolvedConversationTools;
  /** Complete deterministic static system prompt combining Layers 1, 2, 3, 4a, 4b, and 5. */
  readonly systemPrefix: string;
  /** Whether async scheduling is enabled on this conversation. */
  readonly schedulingEnabled: boolean;
  /** Concurrency limit N (>= 1). */
  readonly concurrencyLimit: number;
  /** Serial tools subset active for this conversation. */
  readonly serialTools: readonly string[];
  /** Whether `background_task` is mounted on demand. */
  readonly backgroundControlMounted: boolean;
};

export type AssemblyInputs = {
  readonly conversation: ConversationRecord;
  readonly profile: ProfileDefinition;
  readonly surface: HostSurfaceSnapshot;
  readonly overrides?: SessionOverridesPair;
  readonly workspaceInstructions?: string;
  readonly admittedDeferredTools: readonly string[];
  readonly hasCompactedHistory: boolean;
  readonly hasTreePeers: boolean;
  readonly hasActiveBackgroundTasks?: boolean;
  readonly skillSnapshot: Readonly<Record<string, string>>;
  readonly skillDisclosure: SkillDisclosureMode;
  readonly defaultSkillIds?: readonly string[];
  readonly effort?: ReasoningEffort;
};

/** Co-located capability assembly (Layers 1–5) with 3-layer override resolution and 4-segment outbound tool ordering. */
export function assembleConversationCapabilities(inputs: AssemblyInputs): AssembledCapabilities {
  const {
    conversation,
    profile,
    surface,
    overrides,
    workspaceInstructions,
    admittedDeferredTools,
    hasCompactedHistory,
    hasTreePeers,
    hasActiveBackgroundTasks = false,
    skillSnapshot,
    skillDisclosure,
    defaultSkillIds,
  } = inputs;

  const resolved = resolveConversationToolStates({
    conversation,
    profile,
    surface,
    overrides,
    admittedOrdered: admittedDeferredTools,
  });

  const activeDomainTools: ToolDefinition[] = [
    ...resolved.activeStaticCore,
    ...resolved.activeEagerDynamic,
    ...resolved.activeAdmittedDeferred,
  ];
  const deferredPool = resolved.deferredPool;

  // Build Segment 2 (built-in system tools) in fixed constant order with co-located Layer 4a guidance.
  const systemTools: ToolDefinition[] = [];
  const layer4aSections: string[] = [];

  // 2.1 CompletionPolicy (`submit_turn_output`)
  if (profile.completion.mode === 'strict' || profile.completion.mode === 'collaborative') {
    systemTools.push(buildSubmitTurnOutputTool(profile.completion));
    layer4aSections.push(loadSubmitOutputGuidance());
  }

  // 2.2 Deferred tool discovery (`search_tools`): mounted when `discovery === 'always'` OR `deferredPool` non-empty
  const discoveryMode = profile.toolPool?.discovery ?? 'auto';
  if (discoveryMode === 'always' || deferredPool.length > 0) {
    systemTools.push(SEARCH_TOOLS_TOOL);
    layer4aSections.push(
      '<deferred_tools>\nAdditional domain tools are available via `search_tools({ query })`. Call `search_tools` first to inspect and admit them before calling them by name.\n</deferred_tools>',
    );
  }

  // 2.3 HITL `ask_user`
  if (conversation.activeBinding.allowAskUser === true) {
    systemTools.push(ASK_USER_TOOL);
    layer4aSections.push(loadAskUserGuidance());
  }

  // 2.4 Optional `task_board`
  if (profile.taskBoard !== undefined) {
    systemTools.push(TASK_BOARD_TOOL);
    layer4aSections.push(loadTaskBoardGuidance());
  }

  // 2.5 Delegation & cross-conversation collaboration
  const delegation = profile.delegation;
  const canSpawn = delegation !== undefined
    && (delegation.allowedProfiles === undefined || delegation.allowedProfiles.length > 0)
    && conversation.depth < conversation.maxDepthCeiling
    && conversation.remainingDepth > 0
    && delegation.maxActiveChildren > 0;
  const canCommunicate = (delegation !== undefined && delegation.allowCommunication !== false) || hasTreePeers;

  let mountedCollaboration = false;
  if (canSpawn) {
    systemTools.push(CONVERSATION_SPAWN_TOOL);
    mountedCollaboration = true;
  }
  if (delegation !== undefined) {
    systemTools.push(CONVERSATION_CANCEL_TOOL);
    mountedCollaboration = true;
  }
  if (canCommunicate) {
    systemTools.push(CONVERSATION_OBSERVE_TOOL);
    systemTools.push(CONVERSATION_ASK_TOOL);
    systemTools.push(CONVERSATION_SEND_TOOL);
    mountedCollaboration = true;
  }
  if (mountedCollaboration) {
    layer4aSections.push(loadDelegationGuidance());
  }

  // 2.6 On-demand `background_task`: mounted when `profile.background` declared, any reachable tool declares
  //     `tool.background`, OR this conversation currently has an active/unconsumed background task!
  const hasBackgroundTool = activeDomainTools.some(t => t.background !== undefined)
    || deferredPool.some(t => t.background !== undefined);
  const backgroundControlMounted = profile.background !== undefined || hasBackgroundTool || hasActiveBackgroundTasks;
  if (backgroundControlMounted) {
    systemTools.push(BACKGROUND_TASK_TOOL);
  }

  // 2.7 Skills discovery & loading (`search_skills` / `load_skill`)
  const layer5Sections: string[] = [];
  if (profile.knowledge?.staticText) {
    layer5Sections.push(`<workspace_knowledge>\n${profile.knowledge.staticText}\n</workspace_knowledge>`);
  }
  for (const skillId of defaultSkillIds ?? profile.knowledge?.defaultSkills ?? []) {
    const body = skillSnapshot[skillId];
    if (body !== undefined) {
      layer5Sections.push(`<skill id="${skillId}">\n${body}\n</skill>`);
    }
  }
  if (skillDisclosure.kind === 'inline-index' && skillDisclosure.entries.length > 0) {
    systemTools.push(LOAD_SKILL_TOOL);
    const lines = skillDisclosure.entries.map(e => `- ${e.id}: ${e.description} (when: ${e.whenToUse})`).join('\n');
    layer5Sections.push(`<available_skills>\nUse load_skill({ id }) to read a skill:\n${lines}\n</available_skills>`);
  } else if (skillDisclosure.kind === 'search' && skillDisclosure.entries.length > 0) {
    systemTools.push(SEARCH_SKILLS_TOOL);
    if (skillDisclosure.searchHitIds.size > 0) {
      systemTools.push(LOAD_SKILL_TOOL);
    }
    layer5Sections.push('<available_skills>\nUse search_skills({ query }) to discover relevant skills, then load_skill({ id }) to read matched entries.\n</available_skills>');
  }

  // 2.8 `recall_context` and `read_artifact`
  const hasAnyOtherTool = activeDomainTools.length > 0 || systemTools.length > 0;
  if (hasCompactedHistory) {
    systemTools.push(RECALL_CONTEXT_TOOL);
    systemTools.push(READ_ARTIFACT_TOOL);
  } else if (hasAnyOtherTool) {
    systemTools.push(READ_ARTIFACT_TOOL);
  }

  // Assemble exact 4-segment outbound `tools` Map:
  // [Seg 1: eager static core] -> [Seg 2: built-in system] -> [Seg 3: eager dynamic groups] -> [Seg 4: admitted deferred]
  const tools = new Map<string, ToolDefinition>();
  for (const t of resolved.activeStaticCore) tools.set(t.name, t);
  for (const t of systemTools) tools.set(t.name, t);
  for (const t of resolved.activeEagerDynamic) tools.set(t.name, t);
  for (const t of resolved.activeAdmittedDeferred) tools.set(t.name, t);

  // Unified single-mode async scheduling guidance (Layer 2)
  const schedulingEnabled = profile.toolScheduling !== undefined;
  const concurrencyLimit = profile.toolScheduling !== undefined
    ? (profile.toolScheduling.maxConcurrentTools ?? 4)
    : 1;
  const serialTools = (profile.toolScheduling?.serialTools ?? []).filter(name =>
    resolved.effectiveAvailableTools.has(name),
  );
  if (schedulingEnabled && tools.size > 0) {
    layer4aSections.push(schedulingGuidance(concurrencyLimit));
  }

  // Layer 4b: active admitted domain tool `usagePrompt` in deterministic order (`[Seg1, Seg3, Seg4]`)
  const layer4bSections: string[] = [];
  for (const tool of activeDomainTools) {
    if (tool.usagePrompt !== undefined && tool.usagePrompt.length > 0) {
      layer4bSections.push(`<tool_usage name="${tool.name}">\n${tool.usagePrompt}\n</tool_usage>`);
    }
  }

  // Assemble deterministic 5-layer static system prefix (L1 -> L2 -> L3 -> L4a -> L4b -> L5).
  const hasAnyTools = tools.size > 0;
  const roleInstructions = conversation.activeBinding.instructionsPreset !== undefined
    && profile.instructionPresets?.[conversation.activeBinding.instructionsPreset] !== undefined
    ? profile.instructionPresets[conversation.activeBinding.instructionsPreset]!
    : profile.instructions;

  const prefixParts: string[] = [hasAnyTools ? loadGuard() : loadFence()];
  if (workspaceInstructions && workspaceInstructions.trim().length > 0) {
    prefixParts.push(workspaceInstructions.trim());
  }
  if (roleInstructions.trim().length > 0) {
    prefixParts.push(roleInstructions.trim());
  }
  if (layer4aSections.length > 0) {
    prefixParts.push(layer4aSections.join('\n\n'));
  }
  if (layer4bSections.length > 0) {
    prefixParts.push(layer4bSections.join('\n\n'));
  }
  if (layer5Sections.length > 0) {
    prefixParts.push(layer5Sections.join('\n\n'));
  }

  return {
    tools,
    activeDomainTools,
    deferredPool,
    resolved,
    systemPrefix: prefixParts.join('\n\n'),
    schedulingEnabled,
    concurrencyLimit,
    serialTools,
    backgroundControlMounted,
  };
}

/** Project read-only `session.listTools(conversationId?, filter?)` view from `AssembledCapabilities`. */
export function listSessionToolsFromCapabilities(
  caps: AssembledCapabilities,
  filter: ListToolsFilter = {},
): SessionToolView[] {
  const out: SessionToolView[] = [];
  if (filter.owner === undefined || filter.owner === 'system') {
    for (const tool of caps.tools.values()) {
      if (tool.system === undefined) continue;
      if (filter.kind !== undefined && filter.kind !== 'system') continue;
      if (filter.group !== undefined && filter.group !== 'system') continue;
      out.push({
        name: tool.name,
        owner: 'system',
        kind: 'system',
        group: 'system',
        delivery: 'eager',
        description: tool.description,
        fingerprint: toolFingerprint(tool),
        status: 'active',
        overrideScope: 'none',
        admitted: false,
      });
    }
  }
  if (filter.owner === undefined || filter.owner === 'registered') {
    for (const item of caps.resolved.registered) {
      if (filter.kind !== undefined && item.kind !== filter.kind) continue;
      if (filter.group !== undefined && item.group !== filter.group) continue;
      out.push({
        name: item.tool.name,
        owner: 'registered',
        kind: item.kind,
        group: item.group,
        delivery: item.delivery,
        description: item.tool.description,
        fingerprint: toolFingerprint(item.tool),
        status: item.status,
        overrideScope: item.overrideScope,
        admitted: item.admitted,
      });
    }
  }
  return out;
}
