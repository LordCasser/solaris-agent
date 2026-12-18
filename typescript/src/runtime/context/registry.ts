/** Server-level domain tool registry and built-in runtime tool definitions (Layers 1–5). */
import type { ToolDefinition } from '../../definitions/tool.js';
import { ServiceError } from '../../errors/serviceError.js';
import type { ModelTool } from '../../llm/types.js';
import { ASK_USER_TOOL } from '../interaction.js';
import { BACKGROUND_TASK_TOOL } from '../scheduler/backgroundSpec.js';
import { TASK_BOARD_TOOL } from '../taskboard.js';

export { ASK_USER_TOOL, BACKGROUND_TASK_TOOL, TASK_BOARD_TOOL };

/** Built-in `read_artifact`: bounded UTF-8 byte paging over stored evidence / projection artifacts. */
export const READ_ARTIFACT_TOOL: ToolDefinition = {
  name: 'read_artifact',
  description:
    'Read one bounded UTF-8 byte slice of a saved tool result or oversized skill body by artifactRef. '
    + 'When a receipt shows "[truncated model text; source=...]" or "read_artifact({...})", '
    + 'call this tool with those arguments and continue with nextOffset until done is true. '
    + 'Parameters: {artifactRef, offset?, limit?} (offset defaults to 0; limit defaults to and clamps to the active model\'s dynamic context-aware output limit).',
  parameters: {
    type: 'object',
    properties: {
      artifactRef: { type: 'string' },
      offset: { type: 'integer' },
      limit: { type: 'integer' },
    },
    required: ['artifactRef'],
    additionalProperties: false,
  },
  system: 'read-artifact',
  execute: () => {
    throw new ServiceError('internal-error', 500);
  },
  replay: 'safe',
  idempotent: true,
};

/** Built-in `recall_context`: 100% local deterministic 3-mode compacted-history recall (Search | Range | MessageSlice). */
export const RECALL_CONTEXT_TOOL: ToolDefinition = {
  name: 'recall_context',
  description:
    'Inspect compacted historical context locally across 3 mutually exclusive modes: '
    + 'Search {query, cursor?, limit?}, '
    + 'Range {startUnitId, endUnitId?, detail?, limit?}, '
    + 'or MessageSlice {messageIndex, callId?, offset?, limit?}.',
  parameters: {
    type: 'object',
    properties: {
      query: { type: 'string', minLength: 1 },
      cursor: { type: 'string', minLength: 1 },
      startUnitId: { type: 'string', minLength: 1 },
      endUnitId: { type: 'string', minLength: 1 },
      detail: { type: 'string', enum: ['compact', 'full'] },
      messageIndex: { type: 'integer', minimum: 0 },
      callId: { type: 'string', minLength: 1 },
      offset: { type: 'integer', minimum: 0 },
      limit: { type: 'integer', minimum: 1 },
    },
    additionalProperties: false,
  },
  system: 'recall',
  execute: () => {
    throw new ServiceError('internal-error', 500);
  },
  replay: 'safe',
  idempotent: true,
};

/** Built-in `search_tools`: discover deferred domain tools allowed on this conversation. */
export const SEARCH_TOOLS_TOOL: ToolDefinition = {
  name: 'search_tools',
  description:
    'Discover deferred domain tools with {query, group?, limit?}, or admit tools by exact canonical name with {names}. '
    + 'A case-sensitive full name or an unambiguous exact short name also admits one tool. '
    + 'Admitted tools expose their schemas and usage prompts in the next model request; call active tools directly.',
  parameters: {
    type: 'object',
    properties: {
      query: {
        type: 'string',
        minLength: 1,
        description: 'Keywords, exact tool name, or * to list. Omit when using names.',
      },
      group: {
        type: 'string',
        minLength: 1,
        description: 'Exact group ID filter (valid with query only).',
      },
      limit: {
        type: 'integer',
        minimum: 1,
        maximum: 20,
        description: 'Maximum discovery results to return (1-20, default 10; valid with query only).',
      },
      names: {
        type: 'array',
        items: { type: 'string', minLength: 1 },
        minItems: 1,
        maxItems: 20,
        description: 'Exact canonical deferred tool names to admit in order. Do not combine with query, group, or limit.',
      },
    },
    additionalProperties: false,
  },
  system: 'search-tools',
  execute: () => {
    throw new ServiceError('internal-error', 500);
  },
  replay: 'safe',
  idempotent: true,
};

/** Built-in `search_skills`: search discoverable on-demand skills in the frozen session skill catalog. */
export const SEARCH_SKILLS_TOOL: ToolDefinition = {
  name: 'search_skills',
  description: 'Search the session on-demand skill catalog by query (supports "*" and optional namespace prefix/limit).',
  parameters: {
    type: 'object',
    properties: {
      query: { type: 'string' },
      prefix: { type: 'string' },
      limit: { type: 'integer' },
    },
    required: ['query'],
    additionalProperties: false,
  },
  system: 'skill-search',
  execute: () => {
    throw new ServiceError('internal-error', 500);
  },
  replay: 'safe',
  idempotent: true,
};

/** Built-in `load_skill`: load the full SKILL.md body of an allowed skill identifier into the tool receipt. */
export const LOAD_SKILL_TOOL: ToolDefinition = {
  name: 'load_skill',
  description: 'Load the full SKILL.md content of an allowed skill by its id.',
  parameters: {
    type: 'object',
    properties: {
      id: { type: 'string' },
    },
    required: ['id'],
    additionalProperties: false,
  },
  system: 'skill-load',
  execute: () => {
    throw new ServiceError('internal-error', 500);
  },
  replay: 'safe',
  idempotent: true,
};

/** Built-in `conversation_spawn`: spawn a supervised child conversation under an allowed profile. */
export const CONVERSATION_SPAWN_TOOL: ToolDefinition = {
  name: 'conversation_spawn',
  description:
    'Spawn a supervised child conversation bound to an allowed profile. '
    + 'When prompt is provided, immediately starts its first delegated turn and binds a formal delegation; '
    + 'when prompt is omitted, creates an idle child conversation without starting a turn. '
    + 'Retention defaults to the profile setting ("persistent" or "ephemeral").',
  parameters: {
    type: 'object',
    properties: {
      conversationId: { type: 'string', description: 'Optional stable identifier for the child conversation.' },
      profileId: { type: 'string', description: 'Profile id allowed by the parent delegation policy.' },
      prompt: { type: 'string', description: 'Optional initial task prompt for the child conversation (non-whitespace when provided).' },
      retention: { type: 'string', enum: ['persistent', 'ephemeral'] },
      remainingDepth: { type: 'integer', description: 'Optional remaining subtree depth cap (>= 0).' },
      tools: { type: 'array', items: { type: 'string' }, description: 'Optional subset of allowed business tools.' },
      skills: { type: 'array', items: { type: 'string' }, description: 'Optional subset of parent-visible skills allowed on the child profile.' },
      allowAskUser: { type: 'boolean', description: 'Optional override for ask_user permission.' },
      model: { type: 'string', minLength: 1, description: 'Optional model key allowed by the child profile.' },
      effort: { type: ['string', 'null'], description: 'Optional reasoning effort tier or null to clear.' },
    },
    required: ['profileId'],
    additionalProperties: false,
  },
  system: 'conversation',
  execute: () => {
    throw new ServiceError('internal-error', 500);
  },
  replay: 'unsafe',
  idempotent: false,
};

/** Built-in `conversation_configure`: update a strict descendant conversation's model and/or reasoning effort. */
export const CONVERSATION_CONFIGURE_TOOL: ToolDefinition = {
  name: 'conversation_configure',
  description:
    'Update a strict descendant conversation\'s model and/or reasoning effort (null clears effort) without waking paused targets '
    + 'or interrupting running tool batches. Applies immediately on idle/paused targets and at the next safe boundary on active targets.',
  parameters: {
    type: 'object',
    properties: {
      targetId: { type: 'string', minLength: 1 },
      model: { type: 'string', minLength: 1 },
      effort: { type: ['string', 'null'] },
    },
    required: ['targetId'],
    additionalProperties: false,
  },
  system: 'conversation',
  execute: () => {
    throw new ServiceError('internal-error', 500);
  },
  replay: 'unsafe',
  idempotent: false,
};

/** Built-in `conversation_observe`: inspect or zero-slot wait on target conversations. */
export const CONVERSATION_OBSERVE_TOOL: ToolDefinition = {
  name: 'conversation_observe',
  description:
    'Inspect target conversation states (`wait: false`) or suspend zero-slot waiting (`wait: true`) until any target settles/pauses/reparents, '
    + 'an inbound cross-conversation message arrives, external steer/interrupt arrives, or timeoutMs expires.',
  parameters: {
    type: 'object',
    properties: {
      conversationIds: { type: 'array', items: { type: 'string' } },
      wait: { type: 'boolean' },
      timeoutMs: { type: 'integer' },
    },
  },
  system: 'conversation',
  execute: () => {
    throw new ServiceError('internal-error', 500);
  },
  replay: 'safe',
  idempotent: true,
};

/** Built-in `conversation_ask`: non-intrusive read-only sideband consultation with native event trace. */
export const CONVERSATION_ASK_TOOL: ToolDefinition = {
  name: 'conversation_ask',
  description:
    'Ask another conversation in the same tree a read-only question using its non-intrusive sideband snapshot without interrupting its work. '
    + 'Records a native conversation_consulted runtime event on the target.',
  parameters: {
    type: 'object',
    properties: {
      targetId: { type: 'string' },
      question: { type: 'string' },
    },
    required: ['targetId', 'question'],
  },
  system: 'conversation',
  execute: () => {
    throw new ServiceError('internal-error', 500);
  },
  replay: 'safe',
  idempotent: true,
};

/** Built-in `conversation_delegate`: formal result-bearing task delegation (`1 delegation = 1 dedicated Turn`). */
export const CONVERSATION_DELEGATE_TOOL: ToolDefinition = {
  name: 'conversation_delegate',
  description:
    'Delegate a formal, result-bearing task to an existing non-closed, non-paused conversation in the same session. '
    + 'Each delegation executes as its own dedicated turn on the target (queued FIFO if the target is busy), participates in this turn\'s CompletionGate, '
    + 'and delivers its settled outcome via a delegation_settled runtime event.',
  parameters: {
    type: 'object',
    properties: {
      targetId: { type: 'string', minLength: 1 },
      prompt: { type: 'string', minLength: 1 },
      artifactRefs: { type: 'array', items: { type: 'string' } },
    },
    required: ['targetId', 'prompt'],
    additionalProperties: false,
  },
  system: 'conversation',
  execute: () => {
    throw new ServiceError('internal-error', 500);
  },
  replay: 'unsafe',
  idempotent: false,
};

/** Built-in `conversation_send`: fire-and-forget 4-state inbox message delivery (OTP cast). */
export const CONVERSATION_SEND_TOOL: ToolDefinition = {
  name: 'conversation_send',
  description:
    'Send a fire-and-forget asynchronous message to another conversation inbox in the same session (does not block CompletionGate). '
    + 'Wakes idle targets by default (`autoWake !== false`), queues for active/paused targets, and rejects closed targets.',
  parameters: {
    type: 'object',
    properties: {
      targetId: { type: 'string', minLength: 1 },
      content: { type: 'string', minLength: 1 },
      autoWake: { type: 'boolean' },
      artifactRefs: { type: 'array', items: { type: 'string' } },
    },
    required: ['targetId', 'content'],
    additionalProperties: false,
  },
  system: 'conversation',
  execute: () => {
    throw new ServiceError('internal-error', 500);
  },
  replay: 'unsafe',
  idempotent: false,
};

/** Built-in `conversation_cancel`: cascade-cancel active work on a strict descendant conversation subtree. */
export const CONVERSATION_CANCEL_TOOL: ToolDefinition = {
  name: 'conversation_cancel',
  description:
    'Cancel active work on a strict descendant conversation subtree without permanently closing persistent descendants. '
    + 'Fails with not-descendant for non-descendants.',
  parameters: {
    type: 'object',
    properties: {
      targetId: { type: 'string' },
    },
    required: ['targetId'],
  },
  system: 'conversation',
  execute: () => {
    throw new ServiceError('internal-error', 500);
  },
  replay: 'unsafe',
  idempotent: false,
};

/** Built-in `conversation_terminate`: permanently terminate a strict descendant conversation subtree and reclaim open child slots. */
export const CONVERSATION_TERMINATE_TOOL: ToolDefinition = {
  name: 'conversation_terminate',
  description:
    'Permanently terminate a strict descendant conversation subtree on the current branch (cancelling any active work and releasing open child slots). '
    + 'Idempotent on already-closed descendant subtrees; fails with not-descendant for non-descendants. '
    + 'Terminated conversations enter lifecycle "closed" and remain readable via conversation_ask and conversation_observe.',
  parameters: {
    type: 'object',
    properties: {
      targetId: { type: 'string', minLength: 1 },
    },
    required: ['targetId'],
    additionalProperties: false,
  },
  system: 'conversation',
  execute: () => {
    throw new ServiceError('internal-error', 500);
  },
  replay: 'unsafe',
  idempotent: false,
};

/** Build the server-level domain tool registry; duplicate names are rejected. */
export function buildRegistry(tools: readonly ToolDefinition[]): Map<string, ToolDefinition> {
  const registry = new Map<string, ToolDefinition>();
  for (const tool of tools) {
    if (registry.has(tool.name)) throw new ServiceError('invalid-tool-name');
    registry.set(tool.name, tool);
  }
  return registry;
}

/** Project a tool definition map into the outbound model tool schema list. */
export function modelTools(definitions: ReadonlyMap<string, ToolDefinition>): ModelTool[] {
  return [...definitions.values()].map(tool => ({
    name: tool.name,
    description: tool.description,
    parameters: tool.parameters,
  }));
}
