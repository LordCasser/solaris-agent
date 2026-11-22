/** Schemas and fixed guidance of the four coordination system tools.

    The names are reserved for the SDK: a channel that declares delegation
    offers them to its conversations, and a forged call of a hidden tool
    still routes here so the declaration bounds — not the model's tool list —
    decide. */
import type { ToolDefinition } from '../../../definitions/tool.js';
import { ServiceError } from '../../../errors/serviceError.js';
import type { Schema } from '../../tool/schema.js';
import { argumentViolation, jsonPointer } from '../../tool/schema.js';

const CREATE: ToolDefinition = {
  name: 'conversation_create',
  description: 'Create an independent supervised child conversation and return immediately with its conversationId and wait parameters. Do independent work first, then pass the returned wait object to conversation_observe; do not create sleep tasks or poll snapshots.',
  parameters: {
    type: 'object',
    properties: { key: { type: 'string' }, target: { type: 'string' }, material: { type: 'string' } },
    required: ['key', 'target'],
  },
  system: 'conversation',
  execute: (): unknown => {
    throw new ServiceError('internal-error', 500);
  },
  sources: [],
  replay: 'unsafe',
};

const OBSERVE: ToolDefinition = {
  name: 'conversation_observe',
  description: 'Observe same-tree conversations without reading their history. Omit conversationIds for direct children. wait=true suspends this call without model calls until a target finishes or a message arrives. Wait on the original dependency ids only when they are needed next; independent work may continue first. Do not create sleep tasks or poll snapshots.',
  parameters: {
    type: 'object',
    properties: { conversationIds: { type: 'array', items: { type: 'string' } }, wait: { type: 'boolean' } },
  },
  system: 'conversation',
  execute: (): unknown => {
    throw new ServiceError('internal-error', 500);
  },
  sources: [],
  replay: 'unsafe',
};

const CANCEL: ToolDefinition = {
  name: 'conversation_cancel',
  description: 'Cancel a direct child of this turn and its descendants. Local cancellation does not undo external side effects.',
  parameters: {
    type: 'object',
    properties: { conversationId: { type: 'string' } },
    required: ['conversationId'],
  },
  system: 'conversation',
  execute: (): unknown => {
    throw new ServiceError('internal-error', 500);
  },
  sources: [],
  replay: 'unsafe',
};

const MESSAGE: ToolDefinition = {
  name: 'conversation_message',
  description: 'ask makes one independent, tool-free inquiry against the target closed context; send durably supplies information for the target next safe model boundary. Neither grants permissions.',
  parameters: {
    type: 'object',
    properties: { mode: { type: 'string', enum: ['ask', 'send'] }, conversationId: { type: 'string' }, content: { type: 'string' }, artifactRef: { type: 'string', description: 'Optional in send mode only. One reachable p1. continuation to hand off.' } },
    required: ['mode', 'conversationId', 'content'],
  },
  system: 'conversation',
  execute: (): unknown => {
    throw new ServiceError('internal-error', 500);
  },
  sources: [],
  replay: 'unsafe',
};

/** Every coordination tool by its reserved name. */
export const COORDINATION_TOOLS: ReadonlyMap<string, ToolDefinition> = new Map(
  [CREATE, OBSERVE, CANCEL, MESSAGE].map(tool => [tool.name, tool]),
);

/** The tools offered to one conversation; deep generations lose create. */
export function offer(maxGeneration: number, generation: number): ToolDefinition[] {
  const offered = generation < maxGeneration ? [CREATE, OBSERVE, CANCEL, MESSAGE] : [OBSERVE, CANCEL, MESSAGE];
  return offered;
}

/** Validate one coordination call's raw arguments against its reserved schema.

    The schema subset checks shape; undeclared fields are rejected outright,
    so the model cannot smuggle identity or permission fields past the tool
    contract. */
export function prepareArguments(spec: ToolDefinition, rawArguments: string): Record<string, unknown> {
  let value: unknown;
  try {
    value = JSON.parse(rawArguments);
  } catch {
    throw argumentFailure('$', 'json');
  }
  const violation = argumentViolation(spec.parameters as Schema, value, 'arguments', '$');
  if (violation !== null) throw argumentFailure(violation.field, violation.expected);
  const properties = (spec.parameters.properties ?? {}) as Record<string, unknown>;
  for (const key of Object.keys(value as Record<string, unknown>)) {
    if (!(key in properties)) throw argumentFailure(jsonPointer('$', key), 'schema');
  }
  const args = value as Record<string, unknown>;
  if (spec === MESSAGE) {
    if (typeof args.content !== 'string' || args.content.length < 1 || args.content.length > 16384) throw argumentFailure('$/content', 'schema');
    if ('artifactRef' in args && (args.mode !== 'send' || typeof args.artifactRef !== 'string' || !/^p1\.[0-9a-f]{64}$/.test(args.artifactRef))) {
      throw argumentFailure('$/artifactRef', 'schema');
    }
    // A referenced prepared send can be verified from its inbox without reading its argument file.
    if (args.mode === 'send') return { mode: 'send', conversationId: args.conversationId, content: args.content,
      ...(args.artifactRef === undefined ? {} : { artifactRef: args.artifactRef }) };
  }
  return args;
}

/** The first argument constraint, without the submitted value. */
function argumentFailure(field: string, expected: string): ServiceError {
  return new ServiceError('invalid-arguments', 400, { constraint: 'arguments', field, expected });
}
