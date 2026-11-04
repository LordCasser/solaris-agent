/** Public generation channel declaration: config plus optional output validator. */
import { ServiceError } from '../errors/serviceError.js';
import { isJsonObject, onlyKeys } from '../util/json.js';
import { CHANNEL_NAME, readLimits, readSampling } from './configOptions.js';
import type { Limits, Sampling } from './configOptions.js';
import { splitModel } from './provider.js';

export type { Limits, Sampling };

const INPUT_KEYS = ['name', 'version', 'model', 'instructions', 'sampling', 'limits', 'readOutput'];

export type ReadOutput = (text: string, content: string) => unknown;

export type GenerationChannel = {
  kind: 'generation';
  name: string;
  version: string;
  model: string;
  instructions: string;
  sampling: Sampling;
  limits: Limits;
  readOutput?: ReadOutput;
};

export type GenerationChannelInput = {
  name: string;
  version: string;
  model: string;
  instructions: string;
  sampling?: Sampling;
  limits?: Limits;
  readOutput?: ReadOutput;
};

/** Validate and freeze one generation channel declaration. */
export function defineGenerationChannel(input: GenerationChannelInput): GenerationChannel {
  const raw = input as unknown;
  if (!isJsonObject(raw)) throw new ServiceError('invalid-channel');
  onlyKeys(raw, INPUT_KEYS, 'invalid-channel');
  if (typeof raw.name !== 'string' || !CHANNEL_NAME.test(raw.name)) throw new ServiceError('invalid-channel-id');
  if (typeof raw.version !== 'string' || !raw.version) throw new ServiceError('invalid-channel');
  if (typeof raw.model !== 'string') throw new ServiceError('invalid-model');
  splitModel(raw.model);
  if (typeof raw.instructions !== 'string') throw new ServiceError('invalid-instructions');
  if (raw.readOutput !== undefined && typeof raw.readOutput !== 'function') throw new ServiceError('invalid-read-output');
  const channel: GenerationChannel = {
    kind: 'generation',
    name: raw.name,
    version: raw.version,
    model: raw.model,
    instructions: raw.instructions,
    sampling: readSampling(raw.sampling),
    limits: readLimits(raw.limits, ['timeoutMs']),
  };
  if (raw.readOutput !== undefined) channel.readOutput = raw.readOutput as ReadOutput;
  return channel;
}
