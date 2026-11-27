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

const INPUT_KEYS = ['name', 'version', 'model', 'instructions', 'sampling', 'limits', 'tools', 'deferredTools', 'delegation', 'configuration', 'recall', 'background', 'toolScheduling'];

/** System tools the batch already runs as ordered barriers; a channel cannot list them again. */
const FORCED_SERIAL_TOOL_NAMES: readonly string[] = [
  'end',
  'read_artifact',
  'recall',
  'search_tools',
  'search_skills',
  'conversation_create',
  'conversation_observe',
  'conversation_cancel',
  'conversation_message',
  'background_task',
];

/** Freeze one optional tool-scheduling declaration; omission keeps the experiment closed.

    The declaration enables the experiment for this channel's main conversation
    and its delegation children and picks a static capability tier.
    `mode: 'overlap'` is the lightweight tier: concurrent overlap, micro-batch
    coalescing and late-result delivery, with no scheduling fields and no
    control tool. `mode: 'control'` and an omitted `mode` are the full
    orchestration tier, frozen as the same declaration so the implementation
    hash and child inheritance have one canonical default. `serialTools` names
    ordinary host tools that must not overlap other ordinary work; `load_skill`
    may be listed, every other system name is already a serial barrier and is
    refused here. An empty list narrows nothing and is omitted. The declaration
    only freezes names: whether a name is registered and inside the channel's
    `tools` is an assembly check. */
function readToolScheduling(value: unknown): ToolScheduling | undefined {
  if (value === undefined) return undefined;
  if (!isJsonObject(value)) throw new ServiceError('invalid-channel');
  onlyKeys(value, ['mode', 'serialTools'], 'invalid-channel');
  const scheduling: ToolScheduling = {};
  // Only the non-default tier is frozen. `control` and an omitted mode are
  // one declaration, so hash comparison never needs a second default path.
  if (value.mode !== undefined && value.mode !== 'control') {
    if (value.mode !== 'overlap') throw new ServiceError('invalid-channel');
    scheduling.mode = 'overlap';
  }
  if (value.serialTools !== undefined) {
    if (!Array.isArray(value.serialTools) || value.serialTools.some(item => typeof item !== 'string' || !TOOL_NAME.test(item))) {
      throw new ServiceError('invalid-channel');
    }
    if (new Set(value.serialTools).size !== value.serialTools.length) throw new ServiceError('invalid-channel');
    for (const name of value.serialTools) {
      if (FORCED_SERIAL_TOOL_NAMES.includes(name)) throw new ServiceError('invalid-channel');
    }
    // An empty list is no narrowing, the same declaration as `{}`.
    if (value.serialTools.length > 0) scheduling.serialTools = clone(value.serialTools);
  }
  return scheduling;
}


/** Freeze one optional background declaration; omission keeps the experiment closed. */
function readBackground(value: unknown): BackgroundDeclaration | undefined {
  if (value === undefined) return undefined;
  if (!isJsonObject(value)) throw new ServiceError('invalid-channel');
  onlyKeys(value, ['maxTasks', 'allowDetach'], 'invalid-channel');
  const maxTasks = value.maxTasks;
  if (maxTasks !== undefined && (typeof maxTasks !== 'number' || !Number.isSafeInteger(maxTasks) || maxTasks < 1 || maxTasks > 32)) {
    throw new ServiceError('invalid-channel');
  }
  if (value.allowDetach !== undefined && typeof value.allowDetach !== 'boolean') throw new ServiceError('invalid-channel');
  const background: BackgroundDeclaration = {};
  if (maxTasks !== undefined) background.maxTasks = maxTasks;
  if (value.allowDetach !== undefined) background.allowDetach = value.allowDetach;
  return clone(background);
}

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
  /** The background-task experiment declaration; absent keeps the experiment closed for this channel. */
  background?: BackgroundDeclaration;
  /** The async tool-scheduling experiment (project 2); absent keeps the original batch contract. */
  toolScheduling?: ToolScheduling;
};

/** Static capability tier of the tool-scheduling experiment.

    `overlap` is the lightweight tier. `control` is the full orchestration
    tier and the default when `mode` is omitted. */
export type ToolSchedulingMode = 'overlap' | 'control';

/** The interactive channel's async tool-scheduling declaration (project 2); absence keeps the original contract.

    `{}` enables the full orchestration tier (`control`). `mode: 'overlap'`
    selects the lightweight tier: concurrent overlap, micro-batch coalescing
    and late-result delivery, without `queue_id`/`force_serial` on business
    tools and without the `background_task` control tool. `mode: 'control'`
    freezes as `{}`, so the two spellings are one declaration. `serialTools`
    names host tools that never overlap other ordinary work in the same turn;
    each must be a registered ordinary tool inside the channel's `tools`
    (assembly refuses otherwise), and an empty list is omitted.
    `load_skill` may be listed; other system names are already ordered and are
    refused at declaration. Children inherit the tier and the policy
    intersected with their own effective tools. Both enter the implementation
    hash and the session binding, so a session bound under one tier cannot
    execute under another without a rebind, and a refreshed registry or a
    runtime selection cannot widen what an old request saw. */
export type ToolScheduling = {
  /** Static capability tier; omitted means 'control'. Frozen only for 'overlap'. */
  mode?: ToolSchedulingMode;
  serialTools?: readonly string[];
};

/** The interactive channel's background-task declaration; absence keeps the experiment closed.

    `{}` enables the experiment; the runtime then grants the default quota of
    8 background tasks. `maxTasks` bounds the session-wide quota shared by the
    main conversation and its delegation children and accepts 1..32.
    `allowDetach` admits `background_task(detach)` ownership transfer for this
    channel's tasks; omission declines it. */
export type BackgroundDeclaration = {
  maxTasks?: number;
  allowDetach?: boolean;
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
  /** The background-task experiment declaration. Omission keeps it closed; `{}` enables it. */
  background?: BackgroundDeclaration;
  /** The async tool-scheduling declaration. Omission keeps the original contract; `{}` enables the `control` tier. */
  toolScheduling?: ToolScheduling;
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
  const background = readBackground(raw.background);
  if (background !== undefined) channel.background = background;
  const toolScheduling = readToolScheduling(raw.toolScheduling);
  if (toolScheduling !== undefined) channel.toolScheduling = toolScheduling;
  return channel;
}
