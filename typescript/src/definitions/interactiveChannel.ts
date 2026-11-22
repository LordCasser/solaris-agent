/** Public interactive channel declaration: the main conversation's fixed config. */
import { ServiceError } from '../errors/serviceError.js';
import { clone, isJsonObject, onlyKeys } from '../util/json.js';
import { CHANNEL_NAME, readLimits, readSampling } from './configOptions.js';
import type { Limits, Sampling } from './configOptions.js';
import { captureDeclaration, captureInstructionPresets, freezeSurface, keepDiscoverable, keepKnowledge } from './configuration.js';
import type { DiscoverableSkillEntry } from './configuration.js';
import type { ConfigurationDeclaration, ConfigurationSurface, InstructionPresetTable } from './configuration.js';
import { readRecall } from './channel.js';
import type { RecallDeclaration } from './channel.js';
import { parseDelegation } from './delegation.js';
import type { Delegation, DelegationInput } from './delegation.js';
import { splitModel } from './provider.js';
import { readDeferredNames, TOOL_NAME } from './tool.js';

const INPUT_KEYS = ['name', 'version', 'model', 'instructions', 'sampling', 'limits', 'tools', 'deferredTools', 'delegation', 'configuration', 'recall'];

/** One interactive channel: the configuration every turn of the main conversation reuses. */
export type InteractiveChannel = {
  kind: 'interactive';
  name: string;
  version: string;
  model: string;
  instructions: string;
  sampling: Sampling;
  limits: Limits;
  /** The user-tool upper bound: names resolved against the server registry. */
  tools: readonly string[];
  /** Ordinary tools whose schemas stay hidden until a directory search. Omission shows every tool. */
  deferredTools?: readonly string[];
  /** The supervised delegation declaration; absent keeps F4 semantics. */
  delegation?: Delegation;
  /** The frozen public configuration surface; absent opens nothing. */
  configuration?: ConfigurationSurface;
  /** The host declaration assembly freezes the surface from again over its tool faces. */
  configurationDeclaration?: ConfigurationDeclaration;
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
  /** Host synthesis choice. Absent and `{synthesis:false}` both freeze evidence-only recall. */
  recall?: RecallDeclaration;
};

export type InteractiveChannelInput = {
  name: string;
  version: string;
  model: string;
  instructions: string;
  sampling?: Sampling;
  limits?: Limits;
  tools?: readonly string[];
  /** Registered ordinary names to hide. Omission and `[]` show every selected tool. */
  deferredTools?: readonly string[];
  delegation?: DelegationInput;
  /** The public configuration surface this channel opens to callers. */
  configuration?: ConfigurationDeclaration;
  /** Optional compacted-history recall. Omission keeps lexical evidence only. */
  recall?: RecallDeclaration;
};

/** Read the declared tool names; an omitted list means no user tools. */
function readTools(value: unknown): readonly string[] {
  if (value === undefined) return [];
  if (!Array.isArray(value) || value.some(item => typeof item !== 'string' || !TOOL_NAME.test(item))) {
    throw new ServiceError('invalid-channel');
  }
  return clone(value);
}

/** Validate and freeze one interactive channel declaration. */
export function defineInteractiveChannel(input: InteractiveChannelInput): InteractiveChannel {
  const raw = input as unknown;
  if (!isJsonObject(raw)) throw new ServiceError('invalid-channel');
  onlyKeys(raw, INPUT_KEYS, 'invalid-channel');
  if (typeof raw.name !== 'string' || !CHANNEL_NAME.test(raw.name)) throw new ServiceError('invalid-channel-id');
  if (typeof raw.version !== 'string' || !raw.version) throw new ServiceError('invalid-channel');
  if (typeof raw.model !== 'string') throw new ServiceError('invalid-model');
  splitModel(raw.model);
  if (typeof raw.instructions !== 'string') throw new ServiceError('invalid-instructions');
  const channel: InteractiveChannel = {
    kind: 'interactive',
    name: raw.name,
    version: raw.version,
    model: raw.model,
    instructions: raw.instructions,
    sampling: readSampling(raw.sampling),
    limits: readLimits(raw.limits, ['timeoutMs', 'maxModelCalls', 'maxToolCalls', 'maxQueuedInputs', 'maxConcurrentTools']),
    tools: readTools(raw.tools),
  };
  const deferredTools = readDeferredNames(raw.deferredTools);
  if (deferredTools !== undefined) channel.deferredTools = deferredTools;
  if (raw.delegation !== undefined) channel.delegation = parseDelegation(raw.delegation);
  const configuration = freezeSurface(channel, raw.configuration);
  if (configuration !== undefined) channel.configuration = configuration;
  const declaration = captureDeclaration(raw.configuration);
  if (declaration !== undefined) channel.configurationDeclaration = declaration;
  const presets = captureInstructionPresets(raw.configuration);
  if (Object.keys(presets).length > 0) channel.instructionPresets = presets;
  keepKnowledge(channel, raw.configuration);
  keepDiscoverable(channel, raw.configuration);
  const recall = readRecall(raw.recall);
  if (recall !== undefined) channel.recall = recall;
  return channel;
}
