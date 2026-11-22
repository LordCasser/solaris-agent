/** Server-level tool registry and the per-conversation effective tool set. */
import type { ToolDefinition } from '../../definitions/tool.js';
import { ServiceError } from '../../errors/serviceError.js';
import type { ModelTool } from '../../llm/types.js';

/** The system end tool: closes the current turn; its arguments become the output. */
export const END_TOOL: ToolDefinition = {
  name: 'end',
  description: 'End the current turn. The arguments must be a JSON object; it becomes the turn output. Call end alone, without other tool calls.',
  parameters: { type: 'object' },
  system: 'end',
  execute: (): unknown => {
    throw new ServiceError('internal-error', 500);
  },
  sources: [],
  replay: 'unsafe',
};

/** The same end tool with a scenario-locked completion schema (a workflow investigation). */
export function lockedEndTool(parameters: Record<string, unknown>): ToolDefinition {
  return { ...END_TOOL, parameters };
}

/** The system recall tool: lexical evidence from one adopted compaction range.

    Execution is the tool batch, not `execute`. The schema is the frozen
    identity: a historical business tool with the same name does not match it. */
export const RECALL_TOOL: ToolDefinition = {
  name: 'recall',
  description: '查询已压缩掉的事实，按返回坐标读原文，附件走 read_artifact。参数只接受 {query,cursor?} 或 {ref,offset?,limit?}。查询返回证据坐标；精读返回该坐标的一页原文。',
  parameters: {
    type: 'object',
    properties: {
      query: { type: 'string' },
      cursor: { type: 'string' },
      ref: { type: 'string' },
      offset: { type: 'integer' },
      limit: { type: 'integer' },
    },
  },
  system: 'recall',
  execute: (): unknown => {
    throw new ServiceError('internal-error', 500);
  },
  sources: [],
  replay: 'unsafe',
};

/** The system read_artifact tool: one bounded read of a stored evidence artifact. */
export const READ_ARTIFACT_TOOL: ToolDefinition = {
  name: 'read_artifact',
  description: 'Read one bounded UTF-8 byte slice of a saved tool result by artifactRef. When a tool receipt shows the two lines "[truncated model text; source=...]" and "read_artifact({...})", call this tool with exactly those arguments. Always continue with the returned nextOffset until done is true. Do not call the original tool again to recover omitted bytes. offset is a byte offset into the saved text; JSON string escaping does not change that offset. Parameters: {artifactRef, offset, limit} (limit 1..8192). Returns text, nextOffset and done.',
  parameters: {
    type: 'object',
    properties: {
      artifactRef: { type: 'string' },
      offset: { type: 'integer' },
      limit: { type: 'integer' },
    },
    required: ['artifactRef', 'offset', 'limit'],
  },
  system: 'read-artifact',
  execute: (): unknown => {
    throw new ServiceError('internal-error', 500);
  },
  sources: [],
  replay: 'unsafe',
};

/** Build the server-level registry from the declared tools; duplicates are rejected. */
export function buildRegistry(tools: readonly ToolDefinition[]): Map<string, ToolDefinition> {
  const registry = new Map<string, ToolDefinition>();
  for (const tool of tools) {
    if (registry.has(tool.name)) throw new ServiceError('invalid-tool-name');
    registry.set(tool.name, tool);
  }
  return registry;
}

/** Reject an interactive channel that names a tool the registry does not hold. */
export function requireKnownTools(names: readonly string[], registry: ReadonlyMap<string, ToolDefinition>): void {
  for (const name of names) {
    if (!registry.has(name)) throw new ServiceError('invalid-channel');
  }
}

/** Resolve one conversation tool declaration onto its inheritable face.

    `declared === undefined` inherits the ceiling — every registered user tool
    when the channel has no ceiling (workflow and loop), the channel's
    resolved tools for an interactive channel's delegation targets. `[]`
    selects no user tools. An explicit list keeps declaration order and drops
    names outside the ceiling. Assembly rejects an unregistered name with
    `invalid-channel`; a refresh passes `rejectUnknown: false` to drop a name
    the registry no longer lists instead of refusing. System tools are not
    resolved here. */
export function resolveConversationTools(
  declared: readonly string[] | undefined,
  registry: ReadonlyMap<string, ToolDefinition>,
  ceiling?: readonly string[],
  options: { rejectUnknown?: boolean } = {},
): ToolDefinition[] {
  const inheritable = ceiling === undefined
    ? [...registry.values()]
    : ceiling.flatMap(name => {
      const tool = registry.get(name);
      return tool === undefined ? [] : [tool];
    });
  if (declared === undefined) return inheritable;
  const allowed = new Set(inheritable.map(tool => tool.name));
  const resolved: ToolDefinition[] = [];
  for (const name of declared) {
    const tool = registry.get(name);
    if (tool === undefined) {
      if (options.rejectUnknown !== false) throw new ServiceError('invalid-channel');
      continue;
    }
    if (allowed.has(name)) resolved.push(tool);
  }
  return resolved;
}

/** Resolve the effective tools of one tool-enabled conversation: its declared user tools plus the system tools.

    `end` is added only when the caller passes a locked completion tool
    (a workflow investigation or a delegation child). An interactive main
    face omits it. `read_artifact` stays on every tool-enabled face. */
export function effectiveTools(names: readonly string[], registry: ReadonlyMap<string, ToolDefinition>, end?: ToolDefinition): Map<string, ToolDefinition> {
  const effective = new Map<string, ToolDefinition>();
  for (const name of names) {
    const tool = registry.get(name);
    if (tool !== undefined) effective.set(name, tool);
  }
  if (end !== undefined) effective.set(end.name, end);
  effective.set(READ_ARTIFACT_TOOL.name, READ_ARTIFACT_TOOL);
  return effective;
}

/** Project the effective tool set into the model-visible schema list. */
export function modelTools(definitions: ReadonlyMap<string, ToolDefinition>): ModelTool[] {
  return [...definitions.values()].map(tool => ({
    name: tool.name,
    description: tool.description,
    parameters: tool.parameters,
  }));
}
