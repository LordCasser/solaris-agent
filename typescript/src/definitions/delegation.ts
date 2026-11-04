/** Delegation declaration: supervised child targets and recursion bounds.

    A channel that declares delegation offers the four reserved coordination
    system tools to its conversations; `targets` names each creatable child
    configuration. The frozen declaration travels with the channel; the
    server resolves each target against its provider catalog and tool
    registry at assembly. */
import { ServiceError } from '../errors/serviceError.js';
import { isJsonObject } from '../util/json.js';
import { CHANNEL_NAME } from './configOptions.js';
import { readConversationConfiguration } from './workflowChannel.js';
import type { WorkflowBinding, WorkflowConfiguration } from './workflowChannel.js';

const FIELDS = ['maxGeneration', 'maxChildren', 'targets'];
const LIMIT = Number.MAX_SAFE_INTEGER;

/** One frozen delegation declaration of a channel. */
export type Delegation = {
  maxGeneration: number;
  maxChildren: number;
  targets: Readonly<Record<string, WorkflowConfiguration>>;
};

export type DelegationInput = {
  maxGeneration: number;
  maxChildren: number;
  targets: Readonly<Record<string, unknown>>;
};

/** The server-resolved runtime binding of one delegation declaration. */
export type DelegationBinding = {
  maxGeneration: number;
  maxChildren: number;
  targets: ReadonlyMap<string, WorkflowBinding>;
};

/** Read one recursion bound: a plain safe integer inside the range. */
function readBound(value: unknown): number {
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 0 || value > LIMIT) {
    throw new ServiceError('invalid-delegation');
  }
  return value;
}

/** Freeze the declared targets; each must carry its `end` completion schema. */
function readTargets(value: unknown): Record<string, WorkflowConfiguration> {
  if (!isJsonObject(value)) throw new ServiceError('invalid-delegation');
  const targets: Record<string, WorkflowConfiguration> = {};
  for (const [name, declared] of Object.entries(value)) {
    if (!CHANNEL_NAME.test(name)) throw new ServiceError('invalid-delegation');
    const configuration = readConversationConfiguration(name, declared);
    if (configuration.end === undefined) throw new ServiceError('invalid-delegation');
    targets[name] = configuration;
  }
  return targets;
}

/** Validate and freeze one delegation declaration. */
export function parseDelegation(value: unknown): Delegation {
  if (!isJsonObject(value)) throw new ServiceError('invalid-delegation');
  for (const field of FIELDS) {
    if (!(field in value)) throw new ServiceError('invalid-delegation');
  }
  if (Object.keys(value).length !== FIELDS.length) throw new ServiceError('invalid-delegation');
  const maxGeneration = readBound(value.maxGeneration);
  const maxChildren = readBound(value.maxChildren);
  if (maxChildren < 1) throw new ServiceError('invalid-delegation');
  return { maxGeneration, maxChildren, targets: readTargets(value.targets) };
}
