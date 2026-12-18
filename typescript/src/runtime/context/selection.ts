/** Co-located runtime capability assembly (Layer 4a), domain tool usagePrompt assembly (Layer 4b), 4-segment tool mounting, and unified initial model binding resolution. */
import { isReasoningEffort, type ReasoningEffort } from '../../definitions/configOptions.js';
import type { ProfileDefinition } from '../../definitions/profile.js';
import type { ToolDefinition } from '../../definitions/tool.js';
import { ServiceError } from '../../errors/serviceError.js';
import type { ActiveBinding, ConversationRecord } from '../../records/conversation.js';
import {
  chooseSkillDisclosure,
  formatSkillCatalogLine,
  onDemandSkillEntriesFor,
  resolveProfileAllowedSkillIds,
} from '../../surface/skills.js';
import { toolFingerprint, type HostSurfaceSnapshot, type ModelBinding } from '../../surface/snapshot.js';
import {
  resolveConversationToolStates,
  type ListToolsFilter,
  type ResolvedConversationTools,
  type SessionOverridesPair,
  type SessionToolView,
} from '../../surface/toolPool.js';
import {
  ASK_USER_TOOL,
  BACKGROUND_TASK_TOOL,
  CONVERSATION_ASK_TOOL,
  CONVERSATION_CANCEL_TOOL,
  CONVERSATION_CONFIGURE_TOOL,
  CONVERSATION_DELEGATE_TOOL,
  CONVERSATION_OBSERVE_TOOL,
  CONVERSATION_SEND_TOOL,
  CONVERSATION_SPAWN_TOOL,
  CONVERSATION_TERMINATE_TOOL,
  LOAD_SKILL_TOOL,
  READ_ARTIFACT_TOOL,
  RECALL_CONTEXT_TOOL,
  SEARCH_SKILLS_TOOL,
  SEARCH_TOOLS_TOOL,
  TASK_BOARD_TOOL,
} from './registry.js';
import { buildSubmitTurnOutputTool } from '../tools/submitTurnOutput.js';
import {
  loadAskUserGuidance,
  loadDelegationGuidance,
  loadFence,
  loadGuard,
  loadSubmitOutputGuidance,
  loadTaskBoardGuidance,
} from './messages.js';
import { schedulingGuidance } from '../scheduler/scheduleProjection.js';
import { buildDeferredToolCatalog } from './request.js';

export type ResolvedInitialModelBinding = {
  readonly model: string;
  readonly effort?: ReasoningEffort | null;
  readonly maxOutputTokens?: number;
};

/** Resolve effective `effort` for a conversation binding.
 *  Birth-time `resolveInitialBinding` already materializes `profile.models.defaultEffort` onto `activeBinding.effort`
 *  (value when supported, `null` when unsupported), and legacy v0.17.0 records omit `effort` when cleared.
 *  Treating `binding.effort ?? null` as the single source of truth keeps `boundary.ts` sampling, `activity()`/`snapshot`,
 *  `conversation_observe`, `SpawnResolveContext.parentEffort`, `conversation_configure` receipts, and `conversation_binding`
 *  events 100% consistent without leaking an unsupported hot-updated `profile.models.defaultEffort`. */
export function resolveEffectiveEffort(
  binding: Pick<ActiveBinding, 'effort'>,
): ReasoningEffort | null {
  return binding.effort ?? null;
}

/** Unified birth-time model/effort/maxOutputTokens binding resolution shared by `createSession`, `conversations.create`, and `spawnChild`.
 *  - NEVER calls `.trim()` on `requestedModel`.
 *  - Treats omitted `entry.reasoningEfforts` as `[]` (no effort tiers supported).
 *  - Writes `effort: null` when explicitly cleared (`null`) or when inherited `profile.models.defaultEffort` is unsupported by the chosen model.
 *  - Clamps inherited `profile.models.maxOutputTokens` to `entry.maxOutputTokens` when `explicitMaxOutputTokens` is omitted or `null`, and omits key if profile defines none. */
export function resolveInitialBinding(params: {
  readonly profile: ProfileDefinition;
  readonly modelCatalog: ReadonlyMap<string, ModelBinding>;
  readonly requestedModel?: string;
  readonly explicitEffort?: ReasoningEffort | null;
  readonly explicitMaxOutputTokens?: number | null;
}): ResolvedInitialModelBinding {
  const { profile, modelCatalog, requestedModel, explicitEffort, explicitMaxOutputTokens } = params;

  if (requestedModel !== undefined && (typeof requestedModel !== 'string' || requestedModel.length === 0)) {
    throw new ServiceError('invalid-arguments', 400, { field: 'model' });
  }
  const chosenModel = requestedModel ?? profile.models.default;
  const allowedModels = profile.models.allowed ?? [profile.models.default];
  if (!allowedModels.includes(chosenModel)) {
    throw new ServiceError('model-not-allowed', 400, {
      model: chosenModel,
      allowedModels: [...allowedModels],
    });
  }
  const catalogBinding = modelCatalog.get(chosenModel);
  if (catalogBinding === undefined) {
    throw new ServiceError('invalid-model', 400, { model: chosenModel });
  }
  const supportedEfforts: readonly ReasoningEffort[] = catalogBinding.entry.reasoningEfforts ?? [];

  let effort: ReasoningEffort | null | undefined;
  if (explicitEffort === null) {
    effort = null;
  } else if (explicitEffort !== undefined) {
    if (typeof explicitEffort !== 'string') {
      throw new ServiceError('invalid-arguments', 400, { field: 'effort' });
    }
    if (!isReasoningEffort(explicitEffort) || !supportedEfforts.includes(explicitEffort)) {
      throw new ServiceError('effort-not-allowed', 400, {
        effort: explicitEffort,
        model: chosenModel,
        supportedEfforts: [...supportedEfforts],
      });
    }
    effort = explicitEffort;
  } else if (profile.models.defaultEffort !== undefined) {
    effort = supportedEfforts.includes(profile.models.defaultEffort)
      ? profile.models.defaultEffort
      : null;
  } else {
    effort = undefined;
  }

  const limit = catalogBinding.entry.maxOutputTokens;
  let maxOutputTokens: number | undefined;
  if (explicitMaxOutputTokens !== undefined && explicitMaxOutputTokens !== null) {
    if (typeof explicitMaxOutputTokens !== 'number' || !Number.isSafeInteger(explicitMaxOutputTokens)) {
      throw new ServiceError('invalid-arguments', 400, { field: 'maxOutputTokens' });
    }
    if (explicitMaxOutputTokens < 1 || explicitMaxOutputTokens > limit) {
      throw new ServiceError('invalid-sampling', 400, {
        maxOutputTokens: explicitMaxOutputTokens,
        limit,
      });
    }
    maxOutputTokens = explicitMaxOutputTokens;
  } else if (profile.models.maxOutputTokens !== undefined) {
    maxOutputTokens = Math.min(profile.models.maxOutputTokens, limit);
  }

  return {
    model: chosenModel,
    ...(effort === undefined ? {} : { effort }),
    ...(maxOutputTokens === undefined ? {} : { maxOutputTokens }),
  };
}

const CONFIGURE_GUIDANCE_LINE =
  '- `conversation_configure`: update a strict descendant conversation\'s `model` and/or `effort` (`null` clears effort) without waking paused targets or interrupting running tool batches.';

function injectConfigureGuidance(basePrompt: string): string {
  const lines = basePrompt.split('\n');
  const spawnIdx = lines.findIndex(line => line.startsWith('- `conversation_spawn`:'));
  if (spawnIdx >= 0) {
    lines.splice(spawnIdx + 1, 0, CONFIGURE_GUIDANCE_LINE);
    return lines.join('\n');
  }
  const cancelIdx = lines.findIndex(line => line.startsWith('- `conversation_cancel`:'));
  if (cancelIdx >= 0) {
    lines.splice(cancelIdx, 0, CONFIGURE_GUIDANCE_LINE);
    return lines.join('\n');
  }
  const closeTagIdx = lines.lastIndexOf('</conversation_collaboration>');
  if (closeTagIdx >= 0) {
    lines.splice(closeTagIdx, 0, CONFIGURE_GUIDANCE_LINE);
    return lines.join('\n');
  }
  return `${basePrompt}\n${CONFIGURE_GUIDANCE_LINE}`;
}

const MANAGE_AND_COMM_PROMPT = [
  '<conversation_collaboration>',
  'Coordinate with existing conversations using the mounted `conversation_*` tools:',
  '- `conversation_cancel`: cancel active work on a strict descendant subtree without closing persistent descendants.',
  '- `conversation_terminate`: permanently terminate a strict descendant subtree (cancelling any active work, freeing open child slots, and preserving read-only history).',
  '- `conversation_observe`: inspect target conversation status (`wait: false`, including `acceptsSend`, `lastTurnId`, and `closedAt` when closed) or suspend zero-slot waiting for settlement/messages (`wait: true`).',
  '- `conversation_ask`: ask a read-only question against another conversation\'s closed context without interrupting its active turn (works on closed targets too).',
  '- `conversation_delegate`: formally delegate a result-bearing task to an existing conversation (`1 delegation = 1 dedicated Turn`, queued FIFO if busy; tracked by this turn\'s CompletionGate and delivered via `delegation_settled`).',
  '- `conversation_send`: fire-and-forget asynchronous inbox delivery (wakes idle targets unless `autoWake: false`; does not block CompletionGate; closed targets reject with `target-closed` — use `conversation_ask` for read-only questions).',
  'Native `delegation_assigned`, `delegation_settled`, `conversation_consulted`, and `conversation_inbox_delivery` runtime events in history record delegated turns, consultations, and inbound messages.',
  '</conversation_collaboration>',
].join('\n');

const COMMUNICATION_ONLY_PROMPT = [
  '<conversation_collaboration>',
  'Communicate with other conversations using the mounted `conversation_*` tools:',
  '- `conversation_observe`: inspect target conversation status (`wait: false`, including `acceptsSend`, `lastTurnId`, and `closedAt` when closed) or suspend zero-slot waiting for settlement/messages (`wait: true`).',
  '- `conversation_ask`: ask a read-only question against another conversation\'s closed context without interrupting its active turn (works on closed targets too).',
  '- `conversation_delegate`: formally delegate a result-bearing task to an existing conversation (`1 delegation = 1 dedicated Turn`, queued FIFO if busy; tracked by this turn\'s CompletionGate and delivered via `delegation_settled`).',
  '- `conversation_send`: fire-and-forget asynchronous inbox delivery (wakes idle targets unless `autoWake: false`; does not block CompletionGate; closed targets reject with `target-closed` — use `conversation_ask` for read-only questions).',
  'Native `delegation_assigned`, `delegation_settled`, `conversation_consulted`, and `conversation_inbox_delivery` runtime events in history record delegated turns, consultations, and inbound messages.',
  '</conversation_collaboration>',
].join('\n');

export const RECALL_CONTEXT_GUIDANCE = [
  '<recall_context>',
  'Compacted history anchors include a `<unit_spine>` index of replaced units (`u_<N>`). To inspect exact archived details without guessing:',
  '1. Search compacted units by keywords/identifiers: `recall_context({ query, cursor?, limit? })` (returns matching `unitId`s, `±1` neighbors, and `hitOffset` byte coordinates).',
  '2. Read closed units in order: `recall_context({ startUnitId, endUnitId?, detail?, limit? })` (`detail: "compact"` folds large tool payloads with `resumeOffset`; follow `nextStartUnitId` when `hasMore` is true).',
  '3. Read any folded message or tool-call arguments losslessly by UTF-8 byte slice: `recall_context({ messageIndex, callId?, offset?, limit? })`.',
  '</recall_context>',
].join('\n');

export type AssembledCapabilities = {
  /** Exact active ToolDefinitions in 4-segment deterministic order:
   *  [1: eager static core] -> [2: built-in system] -> [3: eager dynamic groups] -> [4: admitted deferred]. */
  readonly tools: Map<string, ToolDefinition>;
  /** Ordered domain tool definitions that are currently active & admitted (`[Seg1, Seg3, Seg4]`). */
  readonly activeDomainTools: readonly ToolDefinition[];
  /** All eligible deferred tools, including previously admitted tools. */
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
  /** Whether `conversation_spawn` is mounted on this conversation (drives capability-aware error receipts). */
  readonly canSpawn: boolean;
};

export type AssemblyInputs = {
  readonly conversation: ConversationRecord;
  readonly profile: ProfileDefinition;
  readonly surface: HostSurfaceSnapshot;
  readonly overrides?: SessionOverridesPair;
  readonly workspaceInstructions?: string;
  readonly admittedDeferredTools: readonly string[];
  readonly includeDeferredToolCatalog?: boolean;
  readonly hasCompactedHistory: boolean;
  /** Whether the active branch has at least one direct child `conversation:*` with `parentId === self` (including `closed`). */
  readonly hasAnyDescendants: boolean;
  readonly hasActiveBackgroundTasks?: boolean;
  readonly hasInboxArtifacts?: boolean;
  readonly hasOwnPersistedArtifacts?: boolean;
  readonly effort?: ReasoningEffort | null;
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
    includeDeferredToolCatalog = true,
    hasCompactedHistory,
    hasAnyDescendants,
    hasActiveBackgroundTasks = false,
    hasInboxArtifacts = false,
    hasOwnPersistedArtifacts = false,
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
  const deferredPool = [...resolved.activeAdmittedDeferred, ...resolved.deferredPool];

  // Build Segment 2 (built-in system tools) in fixed constant order with co-located Layer 4a guidance.
  const systemTools: ToolDefinition[] = [];
  const layer4aSections: string[] = [];

  // 2.1 CompletionPolicy (`submit_turn_output`)
  if (profile.completion.mode === 'strict' || profile.completion.mode === 'collaborative') {
    systemTools.push(buildSubmitTurnOutputTool(profile.completion));
    layer4aSections.push(loadSubmitOutputGuidance());
  }

  // 2.2 Deferred tool discovery shares the same eligible pool for disclosure and selection.
  const discoveryMode = profile.toolPool?.discovery ?? 'auto';
  const hasSearchTools = discoveryMode === 'always' || deferredPool.length > 0;
  if (hasSearchTools) {
    systemTools.push(SEARCH_TOOLS_TOOL);
    if (includeDeferredToolCatalog) layer4aSections.push(buildDeferredToolCatalog(deferredPool, discoveryMode));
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

  // 2.5 Delegation & cross-conversation collaboration (3-tier monotonic-sticky mounting & co-sourced Layer 4a)
  const delegation = profile.delegation;
  const hasDelegation = delegation !== undefined;
  const canSpawn = hasDelegation
    && (delegation.allowedProfiles === undefined || delegation.allowedProfiles.length > 0)
    && conversation.depth < conversation.maxDepthCeiling
    && conversation.remainingDepth > 0
    && delegation.maxOpenChildren > 0;
  const canManageChildren = hasDelegation && (canSpawn || hasAnyDescendants);
  const canConfigure = hasDelegation && delegation.allowConfigure === true && (canSpawn || hasAnyDescendants);
  const canCommunicate = hasDelegation && (delegation.allowCommunication === true || canManageChildren);

  if (canSpawn) {
    systemTools.push(CONVERSATION_SPAWN_TOOL);
  }
  if (canConfigure) {
    systemTools.push(CONVERSATION_CONFIGURE_TOOL);
  }
  if (canManageChildren) {
    systemTools.push(CONVERSATION_CANCEL_TOOL);
    systemTools.push(CONVERSATION_TERMINATE_TOOL);
  }
  if (canCommunicate) {
    systemTools.push(CONVERSATION_OBSERVE_TOOL);
    systemTools.push(CONVERSATION_ASK_TOOL);
    systemTools.push(CONVERSATION_DELEGATE_TOOL);
    systemTools.push(CONVERSATION_SEND_TOOL);
  }
  if (canSpawn) {
    const base = loadDelegationGuidance();
    layer4aSections.push(canConfigure ? injectConfigureGuidance(base) : base);
  } else if (canManageChildren) {
    layer4aSections.push(canConfigure ? injectConfigureGuidance(MANAGE_AND_COMM_PROMPT) : MANAGE_AND_COMM_PROMPT);
  } else if (canCommunicate) {
    layer4aSections.push(COMMUNICATION_ONLY_PROMPT);
  }

  // 2.6 On-demand `background_task`: mounted when `profile.background` declared, any reachable tool declares
  //     `tool.background`, OR this conversation currently has an active/unconsumed background task!
  const hasBackgroundTool = activeDomainTools.some(t => t.background !== undefined)
    || deferredPool.some(t => t.background !== undefined);
  const backgroundControlMounted = profile.background !== undefined || hasBackgroundTool || hasActiveBackgroundTasks;
  if (backgroundControlMounted) {
    systemTools.push(BACKGROUND_TASK_TOOL);
  }

  // 2.7 Skills pinned prefix (`activeBinding.loadedSkills` is single source of truth!) & non-silent two-stage disclosure
  const layer5Sections: string[] = [];
  if (profile.knowledge?.staticText) {
    layer5Sections.push(`<workspace_knowledge>\n${profile.knowledge.staticText}\n</workspace_knowledge>`);
  }
  const allowedSkillIds = new Set(resolveProfileAllowedSkillIds(profile, surface.skills));
  const pinnedSkillIds = conversation.activeBinding.loadedSkills;
  for (const skillId of pinnedSkillIds) {
    if (!allowedSkillIds.has(skillId)) continue;
    const skill = surface.skills.get(skillId);
    if (skill !== undefined) {
      layer5Sections.push(`<skill id="${skillId}">\n${skill.body}\n</skill>`);
    }
  }
  const onDemand = onDemandSkillEntriesFor(profile, surface.skills, pinnedSkillIds);
  const skillDisclosure = chooseSkillDisclosure(onDemand.entries, onDemand.disclosure, onDemand.catalogBudgetTokens);
  let hasLoadSkill = false;
  if (skillDisclosure.kind === 'inline-index' && skillDisclosure.entries.length > 0) {
    systemTools.push(LOAD_SKILL_TOOL);
    hasLoadSkill = true;
    const lines = skillDisclosure.entries.map(formatSkillCatalogLine).join('\n');
    layer5Sections.push(`<available_skills>\nUse load_skill({ id }) to read a skill:\n${lines}\n</available_skills>`);
  } else if (skillDisclosure.kind === 'search' && skillDisclosure.entries.length > 0) {
    // Non-silent search mode: ALWAYS mount BOTH `search_skills` AND `load_skill` from Turn 1!
    systemTools.push(SEARCH_SKILLS_TOOL);
    systemTools.push(LOAD_SKILL_TOOL);
    hasLoadSkill = true;
    const nsSummary = Object.entries(skillDisclosure.namespaceCounts)
      .map(([ns, count]) => `${ns} (${count})`)
      .join(', ');
    layer5Sections.push(
      `<available_skills mode="search" total="${skillDisclosure.entries.length}">\n`
      + `Namespaces: ${nsSummary}\n`
      + 'Use search_skills({ query, prefix?, limit? }) to find relevant skills, then load_skill({ id }) to read them.\n'
      + '</available_skills>',
    );
  }

  // 2.8 `recall_context` and `read_artifact` (unified cross-language mounting predicate)
  const shouldMountReadArtifact =
    activeDomainTools.length > 0
    || hasSearchTools
    || canCommunicate
    || hasLoadSkill
    || hasCompactedHistory
    || hasInboxArtifacts
    || hasOwnPersistedArtifacts;
  if (hasCompactedHistory) {
    systemTools.push(RECALL_CONTEXT_TOOL);
    if (includeDeferredToolCatalog) {
      layer4aSections.push(RECALL_CONTEXT_GUIDANCE);
    }
  }
  if (shouldMountReadArtifact) {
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
  const roleInstructions = conversation.activeBinding.instructionPreset !== undefined
    && profile.instructionPresets !== undefined
    && Object.hasOwn(profile.instructionPresets, conversation.activeBinding.instructionPreset)
    ? profile.instructionPresets[conversation.activeBinding.instructionPreset]!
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
    canSpawn,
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
