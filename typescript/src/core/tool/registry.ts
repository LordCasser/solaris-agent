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

/** The system read_artifact tool: one bounded read of a stored evidence artifact. */
export const READ_ARTIFACT_TOOL: ToolDefinition = {
  name: 'read_artifact',
  description: 'Read one bounded UTF-8 byte slice of a saved tool evidence artifact by its artifactRef. Parameters: {artifactRef, offset, limit} (byte offsets, limit 1..8192); returns the slice, nextOffset and done.',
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

/** Resolve the effective tools of one tool-enabled conversation: its declared user tools plus the system tools.

    `end` keeps the given scenario schema when one is locked (a workflow
    investigation declares its own completion contract). */
export function effectiveTools(names: readonly string[], registry: ReadonlyMap<string, ToolDefinition>, end?: ToolDefinition): Map<string, ToolDefinition> {
  const effective = new Map<string, ToolDefinition>();
  for (const name of names) {
    const tool = registry.get(name);
    if (tool !== undefined) effective.set(name, tool);
  }
  effective.set(END_TOOL.name, end ?? END_TOOL);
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
