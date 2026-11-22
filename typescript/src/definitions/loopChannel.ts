/** Public loop channel declaration: fixed-interval rounds over workflow configs.

    A loop session admits one fixed external input and then runs one workflow
    round per point of `intervalMs` counted from that admission. `initial`
    parses the fixed input into every round's state, `advance` drives one
    round through the workflow context, and the optional `readOutput` checks a
    round's output. Rounds share nothing but the input: each one owns its
    submission, its checkpoint and its conversation tree. */
import { ServiceError } from '../errors/serviceError.js';
import { isJsonObject, onlyKeys } from '../util/json.js';
import { CHANNEL_NAME, readLimits } from './configOptions.js';
import type { Limits } from './configOptions.js';
import { captureDeclaration, captureInstructionPresets, freezeSurface, keepDiscoverable, keepKnowledge } from './configuration.js';
import type { DiscoverableSkillEntry } from './configuration.js';
import type { ConfigurationDeclaration, ConfigurationSurface, InstructionPresetTable } from './configuration.js';
import { readRecall } from './channel.js';
import type { RecallDeclaration } from './channel.js';
import { parseDelegation } from './delegation.js';
import type { Delegation, DelegationInput } from './delegation.js';
import { readExecute } from './workflowChannel.js';
import type {
  WorkflowAdvance,
  WorkflowConfiguration,
  WorkflowConfigurationInput,
  WorkflowInitial,
  WorkflowProgressProjection,
  WorkflowReadOutput,
} from './workflowChannel.js';

const INPUT_KEYS = ['name', 'version', 'intervalMs', 'execute', 'initial', 'advance', 'progress', 'readOutput', 'delegation', 'limits', 'configuration', 'recall'];

/** The declared limits of one round: its deadline and its investigation budgets.

    Queueing, interruption or manual compaction declarations belong to other
    channels and are rejected here instead of silently ignored. */
const ROUND_LIMITS: readonly string[] = ['timeoutMs', 'maxModelCalls', 'maxToolCalls', 'maxConcurrentTools'];

/** One loop channel: the same execute block a workflow declares, plus the interval. */
export type LoopChannel = {
  kind: 'loop';
  name: string;
  version: string;
  /** The fixed interval between points, in milliseconds; a positive safe integer. */
  intervalMs: number;
  execute: { configurations: Readonly<Record<string, WorkflowConfiguration>> };
  initial: WorkflowInitial;
  advance: WorkflowAdvance;
  progress?: WorkflowProgressProjection;
  /** The per-round execution limits; a round's deadline starts at its admission. */
  limits: Limits;
  readOutput?: WorkflowReadOutput;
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

export type LoopChannelInput = {
  name: string;
  version: string;
  intervalMs: number;
  execute: { configurations: Readonly<Record<string, WorkflowConfigurationInput>> };
  initial: WorkflowInitial;
  advance: WorkflowAdvance;
  progress?: WorkflowProgressProjection;
  readOutput?: WorkflowReadOutput;
  delegation?: DelegationInput;
  limits?: Limits;
  /** The public configuration surface this channel opens to callers. */
  configuration?: ConfigurationDeclaration;
  /** Optional compacted-history recall. Omission keeps lexical evidence only. */
  recall?: RecallDeclaration;
};

/** Require one declared interval: a positive safe integer, or invalid-channel. */
function readInterval(value: unknown): number {
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 1) throw new ServiceError('invalid-channel');
  return value;
}

/** Validate and freeze one loop channel declaration.

    `intervalMs` is the fixed point spacing, `initial` re-parses the fixed
    input into each round's state, `advance` drives one round per invocation
    through its WorkflowContext, `readOutput` validates the finished output
    before the round completes, and `delegation` declares the supervised child
    targets of the round's investigations. */
export function defineLoopChannel(input: LoopChannelInput): LoopChannel {
  const raw = input as unknown;
  if (!isJsonObject(raw)) throw new ServiceError('invalid-channel');
  onlyKeys(raw, INPUT_KEYS, 'invalid-channel');
  if (typeof raw.name !== 'string' || !CHANNEL_NAME.test(raw.name)) throw new ServiceError('invalid-channel-id');
  if (typeof raw.version !== 'string' || !raw.version) throw new ServiceError('invalid-channel');
  const intervalMs = readInterval(raw.intervalMs);
  if (typeof raw.initial !== 'function' || typeof raw.advance !== 'function') throw new ServiceError('invalid-channel');
  if (raw.progress !== undefined && typeof raw.progress !== 'function') throw new ServiceError('invalid-progress');
  if (raw.readOutput !== undefined && typeof raw.readOutput !== 'function') throw new ServiceError('invalid-read-output');
  const channel: LoopChannel = {
    kind: 'loop',
    name: raw.name,
    version: raw.version,
    intervalMs,
    execute: readExecute(raw.execute),
    initial: raw.initial as WorkflowInitial,
    advance: raw.advance as WorkflowAdvance,
    limits: readLimits(raw.limits, ROUND_LIMITS),
  };
  if (raw.progress !== undefined) channel.progress = raw.progress as WorkflowProgressProjection;
  if (raw.readOutput !== undefined) channel.readOutput = raw.readOutput as WorkflowReadOutput;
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