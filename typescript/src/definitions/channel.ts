/** Union of the channel kinds one session can hold; each kind selects its own strategy. */
import { ServiceError } from '../errors/serviceError.js';
import { isJsonObject, onlyKeys } from '../util/json.js';
import type { GenerationChannel } from './generationChannel.js';
import type { InteractiveChannel } from './interactiveChannel.js';
import type { LoopChannel } from './loopChannel.js';
import type { WorkflowChannel } from './workflowChannel.js';

export type Channel = GenerationChannel | InteractiveChannel | WorkflowChannel | LoopChannel;

/** Host choice for compacted-history recall. Absent means evidence only. */
export type RecallDeclaration = { synthesis: boolean };

/** Freeze one optional recall declaration. Generation never accepts the key. */
export function readRecall(value: unknown): RecallDeclaration | undefined {
  if (value === undefined) return undefined;
  if (!isJsonObject(value)) throw new ServiceError('invalid-channel');
  onlyKeys(value, ['synthesis'], 'invalid-channel');
  if (typeof value.synthesis !== 'boolean') throw new ServiceError('invalid-channel');
  return { synthesis: value.synthesis };
}