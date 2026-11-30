/** Co-located runtime capability assembly (Layer 4a), domain tool usagePrompt assembly (Layer 4b), and model binding. */
import type { ReasoningEffort } from '../../definitions/configOptions.js';
import type { ProfileDefinition } from '../../definitions/profile.js';
import type { Provider, ProviderModel } from '../../definitions/provider.js';
import { splitModel } from '../../definitions/provider.js';
import type { ToolDefinition } from '../../definitions/tool.js';
import { ServiceError } from '../../errors/serviceError.js';
import type { ConversationRecord } from '../../records/conversation.js';
import {
  loadAskUserGuidance,
  loadDelegationGuidance,
  loadFence,
  loadGuard,
  loadSubmitOutputGuidance,
  loadTaskBoardGuidance,
} from '../context/messages.js';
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

export type SkillDisclosureMode =
  | { readonly kind: 'none' }
  | { readonly kind: 'inline-index'; readonly entries: readonly SkillCatalogEntry[] }
  | { readonly kind: 'search'; readonly entries: readonly SkillCatalogEntry[]; readonly searchHitIds: ReadonlySet<string> };

export type AssembledCapabilities = {
  /** Exact active ToolDefinitions (domain tools + co-located built-in runtime tools). */
  readonly tools: Map<string, ToolDefinition>;
  /** Ordered domain tool definitions that are currently active & admitted. */
  readonly activeDomainTools: readonly ToolDefinition[];
  /** Deferred tools still hidden pending `search_tools` admission. */
  readonly deferredPool: readonly ToolDefinition[];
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
  readonly registry: ReadonlyMap<string, ToolDefinition>;
  readonly workspaceInstructions?: string;
  readonly admittedDeferredTools: ReadonlySet<string>;
  readonly hasCompactedHistory: boolean;
  readonly hasTreePeers: boolean;
  readonly skillSnapshot: Readonly<Record<string, string>>;
  readonly skillDisclosure: SkillDisclosureMode;
  readonly defaultSkillIds?: readonly string[];
  readonly effort?: ReasoningEffort;
};

/** Co-located capability assembly (Layers 1–5):
 *  - Every built-in runtime tool and its Layer 4a system prompt are evaluated at the SAME site;
 *    when a capability is disabled, BOTH its schema and its guidance are physically absent.
 *  - Layer 4b injects `ToolDefinition.usagePrompt` ONLY for currently active & admitted
 *    domain tools in deterministic declaration order (never for un-admitted deferred tools). */
export function assembleConversationCapabilities(inputs: AssemblyInputs): AssembledCapabilities {
  const {
    conversation,
    profile,
    registry,
    workspaceInstructions,
    admittedDeferredTools,
    hasCompactedHistory,
    hasTreePeers,
    skillSnapshot,
    skillDisclosure,
    defaultSkillIds,
  } = inputs;

  const tools = new Map<string, ToolDefinition>();
  const activeDomainTools: ToolDefinition[] = [];
  const deferredPool: ToolDefinition[] = [];
  const deferredSet = new Set(profile.deferredTools ?? []);
  const birthSet = new Set(conversation.birthTools);

  // 1. Domain tools: activeBinding.tools intersected with birthTools.
  //    Deferred tools stay hidden until admitted via `search_tools`.
  for (const name of conversation.activeBinding.tools) {
    if (!birthSet.has(name)) continue;
    const def = registry.get(name);
    if (def === undefined) continue;
    if (deferredSet.has(name) && !admittedDeferredTools.has(name)) {
      deferredPool.push(def);
      continue;
    }
    tools.set(def.name, def);
    activeDomainTools.push(def);
  }

  const layer4aSections: string[] = [];

  // 2. CompletionPolicy: `submit_turn_output` co-located with `runtime/submit-output.md`.
  if (profile.completion.mode === 'strict' || profile.completion.mode === 'collaborative') {
    const submitTool = buildSubmitTurnOutputTool(profile.completion);
    tools.set(submitTool.name, submitTool);
    layer4aSections.push(loadSubmitOutputGuidance());
  }

  // 3. Deferred tool discovery: `search_tools` ONLY when discoverable deferred pool is non-empty.
  if (deferredPool.length > 0) {
    tools.set(SEARCH_TOOLS_TOOL.name, SEARCH_TOOLS_TOOL);
    layer4aSections.push(
      '<deferred_tools>\nAdditional domain tools are available via `search_tools({ query })`. Call `search_tools` first to inspect and admit them before calling them by name.\n</deferred_tools>',
    );
  }

  // 4. Human-in-the-loop `ask_user` co-located with `interaction/ask-user.md`.
  if (conversation.activeBinding.allowAskUser === true) {
    tools.set(ASK_USER_TOOL.name, ASK_USER_TOOL);
    layer4aSections.push(loadAskUserGuidance());
  }

  // 4b. Optional per-conversation `task_board` co-located with `runtime/task-board.md` (zero overhead when disabled).
  if (profile.taskBoard !== undefined) {
    tools.set(TASK_BOARD_TOOL.name, TASK_BOARD_TOOL);
    layer4aSections.push(loadTaskBoardGuidance());
  }

  // 5. Delegation & cross-conversation collaboration co-located with `runtime/delegation.md`.
  const delegation = profile.delegation;
  const canSpawn = delegation !== undefined
    && (delegation.allowedProfiles === undefined || delegation.allowedProfiles.length > 0)
    && conversation.depth < conversation.maxDepthCeiling
    && conversation.remainingDepth > 0
    && delegation.maxActiveChildren > 0;
  const canCommunicate = (delegation !== undefined && delegation.allowCommunication !== false) || hasTreePeers;

  let mountedCollaboration = false;
  if (canSpawn) {
    tools.set(CONVERSATION_SPAWN_TOOL.name, CONVERSATION_SPAWN_TOOL);
    mountedCollaboration = true;
  }
  if (delegation !== undefined) {
    tools.set(CONVERSATION_CANCEL_TOOL.name, CONVERSATION_CANCEL_TOOL);
    mountedCollaboration = true;
  }
  if (canCommunicate) {
    tools.set(CONVERSATION_OBSERVE_TOOL.name, CONVERSATION_OBSERVE_TOOL);
    tools.set(CONVERSATION_ASK_TOOL.name, CONVERSATION_ASK_TOOL);
    tools.set(CONVERSATION_SEND_TOOL.name, CONVERSATION_SEND_TOOL);
    mountedCollaboration = true;
  }
  if (mountedCollaboration) {
    layer4aSections.push(loadDelegationGuidance());
  }

  // 6. On-demand `background_task`: mounted ONLY when `profile.background` is declared OR
  //    any reachable tool declares `tool.background` (including `kind: 'service'`).
  const hasBackgroundTool = activeDomainTools.some(t => t.background !== undefined)
    || deferredPool.some(t => t.background !== undefined);
  const backgroundControlMounted = profile.background !== undefined || hasBackgroundTool;
  if (backgroundControlMounted) {
    tools.set(BACKGROUND_TASK_TOOL.name, BACKGROUND_TASK_TOOL);
  }

  // 7. Skills discovery & loading (`search_skills` / `load_skill`).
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
    tools.set(LOAD_SKILL_TOOL.name, LOAD_SKILL_TOOL);
    const lines = skillDisclosure.entries.map(e => `- ${e.id}: ${e.description} (when: ${e.whenToUse})`).join('\n');
    layer5Sections.push(`<available_skills>\nUse load_skill({ id }) to read a skill:\n${lines}\n</available_skills>`);
  } else if (skillDisclosure.kind === 'search' && skillDisclosure.entries.length > 0) {
    tools.set(SEARCH_SKILLS_TOOL.name, SEARCH_SKILLS_TOOL);
    if (skillDisclosure.searchHitIds.size > 0) {
      tools.set(LOAD_SKILL_TOOL.name, LOAD_SKILL_TOOL);
    }
    layer5Sections.push('<available_skills>\nUse search_skills({ query }) to discover relevant skills, then load_skill({ id }) to read matched entries.\n</available_skills>');
  }

  // 8. `read_artifact` (whenever any tool is mounted) and `recall_context` (whenever compacted history exists).
  if (hasCompactedHistory) {
    tools.set(RECALL_CONTEXT_TOOL.name, RECALL_CONTEXT_TOOL);
    tools.set(READ_ARTIFACT_TOOL.name, READ_ARTIFACT_TOOL);
  } else if (tools.size > 0) {
    tools.set(READ_ARTIFACT_TOOL.name, READ_ARTIFACT_TOOL);
  }

  // 9. Unified single-mode async scheduling guidance (Layer 2).
  const schedulingEnabled = profile.toolScheduling !== undefined;
  const concurrencyLimit = profile.toolScheduling !== undefined
    ? (profile.toolScheduling.maxConcurrentTools ?? 4)
    : 1;
  const serialTools = (profile.toolScheduling?.serialTools ?? []).filter(name => birthSet.has(name));
  if (schedulingEnabled && tools.size > 0) {
    layer4aSections.push(schedulingGuidance(concurrencyLimit));
  }

  // 10. Layer 4b: active admitted domain tool `usagePrompt` in deterministic order.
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
    systemPrefix: prefixParts.join('\n\n'),
    schedulingEnabled,
    concurrencyLimit,
    serialTools,
    backgroundControlMounted,
  };
}
