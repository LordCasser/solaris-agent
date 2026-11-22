/** Public generation channel declaration: config plus optional output validator. */
import { ServiceError } from '../errors/serviceError.js';
import { isJsonObject, onlyKeys } from '../util/json.js';
import { CHANNEL_NAME, readLimits, readSampling } from './configOptions.js';
import type { Limits, Sampling } from './configOptions.js';
import { captureInstructionPresets, freezeSurface, keepDiscoverable, keepKnowledge } from './configuration.js';
import type { ConfigurationDeclaration, ConfigurationSurface, DiscoverableSkillEntry, InstructionPresetTable } from './configuration.js';
import { splitModel } from './provider.js';

export type { Limits, Sampling };

const INPUT_KEYS = ['name', 'version', 'model', 'instructions', 'sampling', 'limits', 'readOutput', 'configuration'];

/** A generation declaration never accepts recall; the key is refused by onlyKeys. */

export type ReadOutput = (text: string, content: string) => unknown;

export type GenerationChannel = {
  kind: 'generation';
  name: string;
  version: string;
  model: string;
  instructions: string;
  sampling: Sampling;
  limits: Limits;
  /** The frozen public configuration surface; absent opens nothing. */
  configuration?: ConfigurationSurface;
  /** Private preset text by selector; never part of the public snapshot. */
  instructionPresets?: InstructionPresetTable;
  /** Host skill directory captured at declaration. Absent means no knowledge declaration. */
  knowledgeDirectory?: string;
  /** Declared ids, or null when `ids` was omitted and init discovers them. */
  knowledgeIds?: readonly string[] | null;
  /** Host-authored discoverable entries. Absent means discovery is off. */
  discoverableEntries?: readonly DiscoverableSkillEntry[];
  /** The directory used when knowledge did not supply one. */
  discoverableDirectory?: string;
  /** Token budget for one catalog disclosure. Absent until discovery is declared. */
  catalogBudgetTokens?: number;
  readOutput?: ReadOutput;
};

export type GenerationChannelInput = {
  name: string;
  version: string;
  model: string;
  instructions: string;
  sampling?: Sampling;
  limits?: Limits;
  /** The public configuration surface this channel opens to callers. */
  configuration?: ConfigurationDeclaration;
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
  const configuration = freezeSurface(channel, raw.configuration);
  if (configuration !== undefined) channel.configuration = configuration;
  const presets = captureInstructionPresets(raw.configuration);
  if (Object.keys(presets).length > 0) channel.instructionPresets = presets;
  keepKnowledge(channel, raw.configuration);
  keepDiscoverable(channel, raw.configuration);
  return channel;
}
