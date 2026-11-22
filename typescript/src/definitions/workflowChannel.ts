/** Public workflow channel declaration: named configurations plus program callbacks. */
import type { WorkflowContext } from '../core/execution/workflow/context.js';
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
import type { Provider, ProviderModel } from './provider.js';
import { readDeferredNames, TOOL_NAME } from './tool.js';
import type { ToolDefinition } from './tool.js';

const INPUT_KEYS = ['name', 'version', 'execute', 'initial', 'advance', 'progress', 'readOutput', 'delegation', 'limits', 'configuration', 'recall'];
const EXECUTE_KEYS = ['configurations'];
const CONFIGURATION_KEYS = ['model', 'instructions', 'sampling', 'tools', 'deferredTools', 'end'];

/** The declared budgets of one workflow: its deadline and its investigation ceilings.

    The correction loop that feeds a missing `end` back to the model, and a
    loop where `end` is never authorized, both stay bounded only if a ceiling
    exists; a workflow declaring none stays unbounded. `timeoutMs` is the
    absolute deadline of each admitted input, counted from that admission.
    Omitting it leaves the input without a deadline. */
const INVESTIGATION_LIMITS: readonly string[] = ['timeoutMs', 'maxModelCalls', 'maxToolCalls', 'maxConcurrentTools'];

/** One frozen named configuration: what a direct request or an investigation samples. */
export type WorkflowConfiguration = {
  name: string;
  model: string;
  instructions: string;
  sampling: Sampling;
  /** The declared user tools, three-state; see `readTools` for the assembly meaning. */
  tools?: readonly string[];
  /** Ordinary tools whose schemas stay hidden. Omission and `[]` show the effective tools. */
  deferredTools?: readonly string[];
  /** The investigation completion schema; a configuration without it cannot investigate. */
  end?: Record<string, unknown>;
};

/** The checkpoint one `advance` invocation reads: parsed state plus committed progress.

    `state` is parsed once by `initial` and never rewritten afterwards; each
    `save` appends the phase result as the next sequentially keyed entry of
    `saved` (`"1"`, `"2"`, …) rather than updating `state`.
    `investigations` and `requests` hold the stable-key entries, and `revision`
    counts committed changes. A loop round also reads its ordinal and its
    trusted schedule. */
export type WorkflowProgress = {
  state: unknown;
  saved: Record<string, unknown>;
  investigations: Record<string, unknown>;
  requests: Record<string, unknown>;
  revision: number;
  round?: number;
  schedule?: { source: string; scheduledAt: string; deadlineAt?: string };
};

/** Declare a synchronous JSON business projection; evaluated by the checkpoint writer. */
export type WorkflowProgressProjection = (checkpoint: WorkflowProgress) => unknown;

export type WorkflowAdvance = (progress: WorkflowProgress, context: WorkflowContext) => void | Promise<void>;

/** Parse the admitted business input into the workflow state; must return JSON. */
export type WorkflowInitial = (content: string) => unknown;

/** Validate the finished output against the parsed state before the input completes. */
export type WorkflowReadOutput = (output: unknown, state: unknown) => unknown;

/** One configuration resolved to its runtime binding by the server. */
export type WorkflowBinding = {
  configuration: WorkflowConfiguration;
  provider: Provider;
  model: ProviderModel;
  tools: readonly ToolDefinition[];
};

export type WorkflowChannel = {
  kind: 'workflow';
  name: string;
  version: string;
  execute: { configurations: Readonly<Record<string, WorkflowConfiguration>> };
  initial: WorkflowInitial;
  advance: WorkflowAdvance;
  progress?: WorkflowProgressProjection;
  /** The declared deadline and investigation budgets; an omitted one stays off. */
  limits: Limits;
  readOutput?: WorkflowReadOutput;
  /** The supervised delegation declaration; absent keeps F6 semantics. */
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

export type WorkflowChannelInput = {
  name: string;
  version: string;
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

/** One host-authored configuration: the sampling and tool defaults are omitted. */
export type WorkflowConfigurationInput = {
  model: string;
  instructions: string;
  sampling?: Sampling;
  tools?: readonly string[];
  /** Registered ordinary names to hide. Omission and `[]` show every selected tool. */
  deferredTools?: readonly string[];
  end?: Record<string, unknown>;
};

/** Read one conversation's declared user tools, keeping the declaration three-state.

    `undefined` (the field omitted, or an explicit `null`) inherits the
    inheritable face: every registered user tool for a workflow/loop
    configuration, the interactive channel's resolved tools for its delegation
    targets. `[]` is an explicit empty selection and disables user tools. A
    non-empty list is an explicit selection intersected with that face. This
    reader only freezes the declaration; the server resolves those states
    against the registry. The returned list shares nothing with the caller's. */
function readTools(value: unknown): readonly string[] | undefined {
  if (value === undefined || value === null) return undefined;
  if (!Array.isArray(value) || value.some(item => typeof item !== 'string' || !TOOL_NAME.test(item))) {
    throw new ServiceError('invalid-channel');
  }
  if (new Set(value).size !== value.length) throw new ServiceError('invalid-channel');
  return clone(value);
}

/** Read the investigation completion schema: an object root, or absent. */
function readEnd(value: unknown): Record<string, unknown> | undefined {
  if (value === undefined) return undefined;
  if (!isJsonObject(value) || value.type !== 'object') throw new ServiceError('invalid-channel');
  return clone(value);
}

/** Validate and freeze one conversation configuration declaration.

    A delegation target uses the same shape, so the reader is shared: a
    model, instructions, an optional sampling and three-state tool
    declaration, and an optional completion schema. */
export function readConversationConfiguration(name: string, value: unknown): WorkflowConfiguration {
  if (!isJsonObject(value)) throw new ServiceError('invalid-channel');
  onlyKeys(value, CONFIGURATION_KEYS, 'invalid-channel');
  if (typeof value.model !== 'string') throw new ServiceError('invalid-model');
  splitModel(value.model);
  if (typeof value.instructions !== 'string') throw new ServiceError('invalid-instructions');
  const configuration: WorkflowConfiguration = {
    name,
    model: value.model,
    instructions: value.instructions,
    sampling: readSampling(value.sampling),
  };
  const tools = readTools(value.tools);
  if (tools !== undefined) configuration.tools = tools;
  const deferredTools = readDeferredNames(value.deferredTools);
  if (deferredTools !== undefined) configuration.deferredTools = deferredTools;
  const end = readEnd(value.end);
  if (end !== undefined) configuration.end = end;
  return configuration;
}

function readConfiguration(name: string, value: unknown): WorkflowConfiguration {
  return readConversationConfiguration(name, value);
}

/** Freeze the declared execute block; at least one configuration is required.

    A loop channel declares the same block, so the reader is shared: a loop
    round drives investigations and direct requests through it unchanged. */
export function readExecute(value: unknown): { configurations: Readonly<Record<string, WorkflowConfiguration>> } {
  if (!isJsonObject(value)) throw new ServiceError('invalid-channel');
  onlyKeys(value, EXECUTE_KEYS, 'invalid-channel');
  const declared = value.configurations;
  if (!isJsonObject(declared) || Object.keys(declared).length === 0) throw new ServiceError('invalid-channel');
  const configurations: Record<string, WorkflowConfiguration> = {};
  for (const [name, configuration] of Object.entries(declared)) {
    if (!CHANNEL_NAME.test(name)) throw new ServiceError('invalid-channel');
    configurations[name] = readConfiguration(name, configuration);
  }
  return { configurations };
}

/** Validate and freeze one workflow channel declaration.

    `initial` parses the admitted input into the workflow state, `advance`
    drives one phase per invocation through its WorkflowContext handle, the
    optional `readOutput` validates the finished output against the state
    before the input completes, `limits` optionally sets the input deadline and
    bounds each investigation's model rounds and tool calls, and the optional
    `delegation` declares the supervised child targets of the channel's
    investigations. */
export function defineWorkflowChannel(input: WorkflowChannelInput): WorkflowChannel {
  const raw = input as unknown;
  if (!isJsonObject(raw)) throw new ServiceError('invalid-channel');
  onlyKeys(raw, INPUT_KEYS, 'invalid-channel');
  if (typeof raw.name !== 'string' || !CHANNEL_NAME.test(raw.name)) throw new ServiceError('invalid-channel-id');
  if (typeof raw.version !== 'string' || !raw.version) throw new ServiceError('invalid-channel');
  if (typeof raw.initial !== 'function' || typeof raw.advance !== 'function') throw new ServiceError('invalid-channel');
  if (raw.progress !== undefined && typeof raw.progress !== 'function') throw new ServiceError('invalid-progress');
  if (raw.readOutput !== undefined && typeof raw.readOutput !== 'function') throw new ServiceError('invalid-read-output');
  const channel: WorkflowChannel = {
    kind: 'workflow',
    name: raw.name,
    version: raw.version,
    execute: readExecute(raw.execute),
    initial: raw.initial as WorkflowInitial,
    advance: raw.advance as WorkflowAdvance,
    limits: readLimits(raw.limits, INVESTIGATION_LIMITS),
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