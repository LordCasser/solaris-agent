/** The public configuration surface: its frozen projection, its host defaults, and the PUT reader.

    A channel may open part of its own declaration for caller selection. The
    frozen surface keeps two independent halves: `options` is what a caller
    may choose — instruction presets reduced to a display label, the skills
    directory reduced to its ids — and `values` is the host default of every
    opened field, captured from this channel. The creation batch stores one
    snapshot in the session record, so a later deployment change or a mutated
    declaration never moves what an existing session offers.

    The PUT side reads one complete replacement of the sparse explicit layer
    against that same snapshot. Every shape decision is made here — unknown
    fields, null, duplicate array items, types, ranges, undeclared selectors,
    and a model/output pair that cannot fit the selected model. A caller that
    receives a refusal must not have written. */
import { ServiceError } from '../errors/serviceError.js';
import { clone, isJsonObject } from '../util/json.js';
import type { Channel } from './channel.js';
import type { Sampling } from './configOptions.js';
import { splitModel } from './provider.js';
import type { ProviderModel } from './provider.js';

const SURFACE_FIELDS: readonly string[] = ['conversations', 'limits', 'delegation', 'knowledge', 'discoverableSkills'];
const CONVERSATION_FIELDS: readonly string[] = ['instructions', 'model', 'maxOutputTokens', 'tools'];
const DELEGATION_FIELDS: readonly string[] = ['maxGeneration', 'maxChildren', 'targets'];

/** The limit names each channel kind may open for per-input selection.

    Every name still needs its host ceiling: `channel.limits` is the only
    source, so a name this channel did not declare is refused even when the
    kind nominally allows it (`maxTransitions` has no TypeScript host ceiling
    yet). */
const LIMIT_FIELDS: Readonly<Record<string, readonly string[]>> = {
  generation: ['timeoutMs'],
  interactive: ['timeoutMs', 'maxModelCalls', 'maxToolCalls'],
  workflow: ['timeoutMs', 'maxModelCalls', 'maxToolCalls', 'maxTransitions'],
  loop: ['timeoutMs', 'maxModelCalls', 'maxToolCalls', 'maxTransitions'],
};

const SAFE_INT = 2 ** 53 - 1;
/** Frozen requests reserve no extra headroom yet (`core/model/request.ts`). */
const HEADROOM_TOKENS = 0;

/** Journal id of the sparse explicit layer.

    The public view is derived: missing fields are filled from the creation
    snapshot, and this record never stores that filled view or the
    declaration. A branched session also keeps the branch's current layer at
    `configuration:<branchId>`, so a rebind can clear it without moving the
    branch head; ancestor reads still use `EXPLICIT_KEY`, whose commit seq is
    the timeline node that carried it. */
export const EXPLICIT_KEY = 'configuration';

/** Journal id of one branch's current explicit layer. */
export function branchExplicitId(branchId: string): string {
  return `${EXPLICIT_KEY}:${branchId}`;
}

/** An inclusive integer range whose maximum is the host ceiling. */
export type Bounds = { min: number; max: number };

/** The visible name of one instruction preset; the private text stays host-side. */
export type InstructionOptions = Record<string, { label: string }>;

/** One conversation selector's open fields, as the API shows them. */
export type ConversationOption = {
  instructions?: InstructionOptions;
  model?: readonly string[];
  maxOutputTokens?: Bounds;
  tools?: readonly string[];
};

/** The delegation limits one channel may open. */
export type DelegationOption = {
  maxGeneration?: Bounds;
  maxChildren?: Bounds;
  targets?: readonly string[];
};

/** The whole declaration projection a caller may choose from. */
export type ConfigurationOptions = {
  conversations?: Readonly<Record<string, ConversationOption>>;
  limits?: Readonly<Record<string, Bounds>>;
  delegation?: DelegationOption;
  /** The selectable skill ids; the host directory never appears here. */
  knowledge?: readonly string[];
  /** Discoverable skill ids, in host order. Metadata and the directory stay off this view. */
  discoverableSkills?: readonly string[];
};

/** One conversation selector's current selection, filled over its defaults. */
export type ConversationValue = {
  instructions?: string;
  model?: string;
  maxOutputTokens?: number;
  tools?: readonly string[];
};

export type DelegationValue = {
  maxGeneration?: number;
  maxChildren?: number;
  targets?: readonly string[];
};

/** The current selection of every opened field, host defaults filled in. */
export type ConfigurationValues = {
  conversations?: Readonly<Record<string, ConversationValue>>;
  limits?: Readonly<Record<string, number>>;
  delegation?: DelegationValue;
  knowledge?: readonly string[];
  /** The input's discoverable ceiling. `[]` turns discovery off; omission means the channel did not declare it. */
  discoverableSkills?: readonly string[];
};

/** What the creation batch freezes: the visible projection and its defaults. */
export type ConfigurationSurface = { options: ConfigurationOptions; values: ConfigurationValues };

/** The public read view and the PUT receipt. */
export type ConfigurationView = {
  sessionId: string;
  commitSeq: number;
  /** Present exactly when the session has a current branch marker. */
  branchId?: string;
  options: ConfigurationOptions;
  values: ConfigurationValues;
};

/** One host instruction preset: a display label and the private text behind it. */
export type InstructionPresetsDeclaration = Record<string, { label?: string; value: string }>;

/** Private preset text by selector and preset id: the deployment page, not the caller's.

    The journal stores only the preset id. Dispatch resolves that id against
    this table, which is the channel's own declaration, never the explicit
    layer. */
export type InstructionPresetTable = Readonly<Record<string, Readonly<Record<string, string>>>>;

/** One conversation selector as the host declares it. */
export type ConversationDeclaration = {
  instructions?: InstructionPresetsDeclaration;
  model?: readonly string[];
  maxOutputTokens?: Bounds;
  tools?: readonly string[];
};

/** The host-facing declaration of one public configuration surface.

    Its knowledge entry names the host directory because nothing but the host
    ever sees this object: the frozen surface keeps only the ids. This is the
    caller's own object, so it is not readonly — only the frozen snapshot is. */
export type ConfigurationDeclaration = {
  conversations?: Record<string, ConversationDeclaration>;
  limits?: Record<string, Bounds>;
  delegation?: { maxGeneration?: Bounds; maxChildren?: Bounds; targets?: readonly string[] };
  knowledge?: { directory: string; ids?: readonly string[] };
  /** Host-authored discoverable skills. Descriptions are not read from the files. */
  discoverableSkills?: DiscoverableSkillsDeclaration;
};

/** One host-authored directory entry. The text is explicit; nothing is inferred from the file. */
export type DiscoverableSkillEntry = { id: string; description: string; whenToUse: string };

/** The host declaration of one discoverable catalog.

    `directory` is required only when `knowledge` is absent. When both are set,
    the knowledge directory is the only root and this field must be omitted.
    `catalogBudgetTokens` is private to the session snapshot; the public
    surface keeps ids only. */
export type DiscoverableSkillsDeclaration = {
  directory?: string;
  entries: DiscoverableSkillEntry[];
  catalogBudgetTokens?: number;
};

/** What session init freezes beside the journal for one discoverable declaration. */
export type CapturedDiscoverableSkills = {
  entries: readonly DiscoverableSkillEntry[];
  directory?: string;
  catalogBudgetTokens: number;
};

/** One named position a selector may address, with its host facts. */
type Position = { model: string; outputCap?: number; tools?: ToolCeiling };

/** Tool ceiling of a conversation that omitted `tools`.

    The face it inherits is resolved by assembly, so the declaration-time
    surface opens no `tools` option for that position and the assembly
    rebuild provides it. */
const DEFERRED = Symbol('deferred-tools');

/** What one configuration position narrows: its own declared names, the
    deferred omission, or nothing at all when the position has no user tools. */
type ToolCeiling = readonly string[] | typeof DEFERRED;

function invalid(): ServiceError {
  return new ServiceError('invalid-configuration');
}

/** A safe integer at or above `floor`; booleans and floats are not integers. */
function safeInt(value: unknown, floor: number): value is number {
  return typeof value === 'number' && Number.isSafeInteger(value) && value >= floor && value <= SAFE_INT;
}

/** Freeze one inclusive range whose maximum is the host ceiling.

    The frozen default is that ceiling, so the range has to contain it.
    Combined with "max must not exceed the ceiling", max equals the host
    value and min sits at or below it. */
function bounds(value: unknown, floor: number, ceiling: number): Bounds {
  if (!isJsonObject(value) || Object.keys(value).length !== 2 || !('min' in value) || !('max' in value)) throw invalid();
  const low = value.min;
  const high = value.max;
  if (!safeInt(low, floor) || !safeInt(high, floor) || low > ceiling || high !== ceiling) throw invalid();
  return { min: low, max: high };
}

/** Freeze a non-empty exact model list that still contains the host model. */
function modelList(value: unknown, host: string): readonly string[] {
  if (!Array.isArray(value) || value.length === 0 || new Set(value).size !== value.length) throw invalid();
  for (const model of value) {
    if (typeof model !== 'string') throw invalid();
    try {
      splitModel(model);
    } catch (error) {
      if (error instanceof ServiceError) throw invalid();
      throw error;
    }
  }
  if (!value.includes(host)) throw invalid();
  return [...value];
}

/** Freeze one name list: unique non-empty strings. */
function names(value: unknown): readonly string[] {
  if (!Array.isArray(value) || new Set(value).size !== value.length) throw invalid();
  for (const name of value) {
    if (typeof name !== 'string' || name === '') throw invalid();
  }
  return [...value];
}

/** Freeze a unique subset of one host name list, preserving its order. */
function nameList(value: unknown, allowed: readonly string[]): readonly string[] {
  const frozen = names(value);
  const known = new Set(allowed);
  for (const name of frozen) {
    if (!known.has(name)) throw invalid();
  }
  return frozen;
}

/** Names one public `tools` option opens, never beyond the tool face.

    At declaration time the face is the conversation's own ceiling, so
    opening a name outside it is a declaration error. After assembly the
    face is what the conversation really has: the registry and the channel
    ceiling have already narrowed the declaration, and the host's open list
    keeps the names that face still holds. */
function toolOption(declared: unknown, face: readonly string[], assembled: boolean): readonly string[] {
  if (!assembled) return nameList(declared, face);
  const allowed = new Set(face);
  return names(declared).filter(name => allowed.has(name));
}

/** Project named presets to `{label}` only. Private text is dropped. */
function instructionOptions(value: unknown): InstructionOptions {
  if (!isJsonObject(value) || Object.keys(value).length === 0) throw invalid();
  const projected: InstructionOptions = {};
  for (const [presetId, preset] of Object.entries(value)) {
    if (presetId === '') throw invalid();
    if (!isJsonObject(preset) || Object.keys(preset).some(key => key !== 'label' && key !== 'value')) throw invalid();
    if (typeof preset.value !== 'string') throw invalid();
    let label = presetId;
    if ('label' in preset) {
      if (typeof preset.label !== 'string') throw invalid();
      label = preset.label;
    }
    projected[presetId] = { label };
  }
  return projected;
}

/** One position with its host model and optional host facts. */
function position(model: string, sampling: Sampling, tools?: ToolCeiling): Position {
  return { model, ...(sampling.maxOutputTokens === undefined ? {} : { outputCap: sampling.maxOutputTokens }), ...(tools === undefined ? {} : { tools }) };
}

/** Names a public selector may narrow, or the deferred omission.

    An omitted conversation declaration inherits a face that is not known
    until assembly, so the declaration-time surface cannot project `tools` on
    it. `undefined` means the position has no user tools at all. */
function toolCeiling(tools: readonly string[] | undefined): ToolCeiling {
  return tools === undefined ? DEFERRED : [...tools];
}

/** The tool ceiling one configuration position resolves to.

    Without an effective map this is the declaration-time view: the
    conversation's own ceiling, or the deferred omission. Assembly passes the
    user tools it resolved for each selector, which replaces that ceiling
    with the face the conversation really has. */
function toolFace(effective: ReadonlyMap<string, readonly string[]> | undefined, selector: string, declared: readonly string[] | undefined): ToolCeiling {
  if (effective === undefined) return toolCeiling(declared);
  return effective.get(selector) ?? DEFERRED;
}

/** The host sampling positions a configuration selector may name.

    Generation uses `generate`, interactive uses `main`, and workflow/loop use
    each `execute.configurations` name. Declared delegation targets are
    `delegate:<name>`. Each position carries the host model, its sampling
    output cap (when the host set one), and the tool ceiling `toolFace`
    resolves. Generation has no user tools at all. */
function positions(channel: Channel, effective?: ReadonlyMap<string, readonly string[]>): Map<string, Position> {
  const found = new Map<string, Position>();
  if (channel.kind === 'generation') {
    found.set('generate', position(channel.model, channel.sampling));
    return found;
  }
  if (channel.kind === 'interactive') {
    found.set('main', position(channel.model, channel.sampling, toolFace(effective, 'main', channel.tools)));
  } else {
    for (const [name, configuration] of Object.entries(channel.execute.configurations)) {
      found.set(name, position(configuration.model, configuration.sampling, toolFace(effective, name, configuration.tools)));
    }
  }
  for (const [name, target] of Object.entries(channel.delegation?.targets ?? {})) {
    const selector = `delegate:${name}`;
    found.set(selector, position(target.model, target.sampling, toolFace(effective, selector, target.tools)));
  }
  return found;
}

/** Freeze the declared conversations block against this channel's positions. */
function conversationSurface(channel: Channel, declared: unknown, effective?: ReadonlyMap<string, readonly string[]>): { options: Record<string, ConversationOption>; values: Record<string, ConversationValue> } {
  if (!isJsonObject(declared)) throw invalid();
  const open = positions(channel, effective);
  for (const selector of Object.keys(declared)) {
    if (!open.has(selector)) throw invalid();
  }
  const options: Record<string, ConversationOption> = {};
  const values: Record<string, ConversationValue> = {};
  for (const [selector, choice] of Object.entries(declared)) {
    if (!isJsonObject(choice) || Object.keys(choice).some(key => !CONVERSATION_FIELDS.includes(key))) throw invalid();
    const place = open.get(selector) as Position;
    const projected: ConversationOption = {};
    const selected: ConversationValue = {};
    if ('instructions' in choice) projected.instructions = instructionOptions(choice.instructions);
    if ('model' in choice) {
      projected.model = modelList(choice.model, place.model);
      selected.model = place.model;
    }
    if ('maxOutputTokens' in choice) {
      if (place.outputCap === undefined) throw invalid();
      projected.maxOutputTokens = bounds(choice.maxOutputTokens, 1, place.outputCap);
      selected.maxOutputTokens = place.outputCap;
    }
    if ('tools' in choice && place.tools !== DEFERRED) {
      if (place.tools === undefined) throw invalid();
      projected.tools = toolOption(choice.tools, place.tools, effective !== undefined);
      selected.tools = [...place.tools];
    }
    if (Object.keys(projected).length > 0) {
      options[selector] = projected;
      values[selector] = selected;
    }
  }
  return { options, values };
}

/** Freeze the declared per-input budgets against this channel's ceilings. */
function limitSurface(channel: Channel, declared: unknown): { options: Record<string, Bounds>; values: Record<string, number> } {
  const allowed = LIMIT_FIELDS[channel.kind];
  if (allowed === undefined || !isJsonObject(declared) || Object.keys(declared).some(name => !allowed.includes(name))) throw invalid();
  const ceilings = channel.limits as Record<string, number | undefined>;
  const options: Record<string, Bounds> = {};
  const values: Record<string, number> = {};
  for (const [name, range] of Object.entries(declared)) {
    const ceiling = ceilings[name];
    if (ceiling === undefined) throw invalid();
    options[name] = bounds(range, 1, ceiling);
    values[name] = ceiling;
  }
  return { options, values };
}

/** Freeze the declared delegation limits against this channel's bounds. */
function delegationSurface(channel: Channel, declared: unknown): { options: DelegationOption; values: DelegationValue } {
  const delegation = channel.kind === 'generation' ? undefined : channel.delegation;
  if (delegation === undefined || !isJsonObject(declared) || Object.keys(declared).some(name => !DELEGATION_FIELDS.includes(name))) throw invalid();
  const options: DelegationOption = {};
  const values: DelegationValue = {};
  if ('maxGeneration' in declared) {
    options.maxGeneration = bounds(declared.maxGeneration, 0, delegation.maxGeneration);
    values.maxGeneration = delegation.maxGeneration;
  }
  if ('maxChildren' in declared) {
    options.maxChildren = bounds(declared.maxChildren, 1, delegation.maxChildren);
    values.maxChildren = delegation.maxChildren;
  }
  if ('targets' in declared) {
    const names = Object.keys(delegation.targets);
    options.targets = nameList(declared.targets, names);
    values.targets = names;
  }
  return { options, values };
}

/** Project knowledge to its id list. The directory is host-private.

    Existence of those ids is a session-init scan and is not checked here.
    Omitting `ids` freezes an empty public list until that scan replaces it
    with the ids it actually found. */
function knowledgeSurface(declared: unknown): { options: readonly string[]; values: readonly string[] } {
  if (!isJsonObject(declared) || Object.keys(declared).some(key => key !== 'directory' && key !== 'ids')) throw invalid();
  if (typeof declared.directory !== 'string' || declared.directory === '') throw invalid();
  // A declared `ids` keeps its own value: `null` is not "discover everything".
  const ids = 'ids' in declared ? declared.ids : [];
  if (!Array.isArray(ids) || new Set(ids).size !== ids.length || ids.some(id => typeof id !== 'string' || id === '')) throw invalid();
  return { options: [...ids], values: [] };
}

/** Keep the host directory and whether `ids` was omitted.

    `null` means the field was omitted; session init then opens every
    discovered id. A list is the declared catalog. This does not read the
    directory. Callers use it after `freezeSurface` has accepted the shape. */
export function captureKnowledge(declaration: unknown): { directory: string; ids: readonly string[] | null } | undefined {
  if (!isJsonObject(declaration) || !('knowledge' in declaration)) return undefined;
  const declared = declaration.knowledge;
  if (!isJsonObject(declared)) return undefined;
  const directory = declared.directory;
  if (typeof directory !== 'string' || directory === '') return undefined;
  if (!('ids' in declared) || !Array.isArray(declared.ids)) return { directory, ids: null };
  return { directory, ids: [...declared.ids] };
}

/** Store a captured knowledge declaration on a channel. No directory means none. */
export function keepKnowledge(channel: { knowledgeDirectory?: string; knowledgeIds?: readonly string[] | null }, declaration: unknown): void {
  const captured = captureKnowledge(declaration);
  if (captured === undefined) return;
  channel.knowledgeDirectory = captured.directory;
  channel.knowledgeIds = captured.ids;
}

const DISCOVERABLE_KEYS = ['directory', 'entries', 'catalogBudgetTokens'];
const ENTRY_KEYS = ['id', 'description', 'whenToUse'];
const DEFAULT_CATALOG_BUDGET = 512;

/** Freeze one discoverable declaration. Absent means discovery stays off.

    The directory is not read here. A second directory beside `knowledge`, a
    blank entry, a duplicate id, or a budget that is not a positive safe
    integer is `invalid-configuration`. Metadata is copied as the host wrote
    it. */
export function captureDiscoverable(declaration: unknown): CapturedDiscoverableSkills | undefined {
  if (!isJsonObject(declaration) || !('discoverableSkills' in declaration)) return undefined;
  const declared = declaration.discoverableSkills;
  if (!isJsonObject(declared) || Object.keys(declared).some(key => !DISCOVERABLE_KEYS.includes(key)) || !('entries' in declared)) throw invalid();
  const knowledge = 'knowledge' in declaration;
  let directory: string | undefined;
  if (knowledge) {
    if ('directory' in declared) throw invalid();
  } else {
    if (typeof declared.directory !== 'string' || declared.directory === '') throw invalid();
    directory = declared.directory;
  }
  if (!Array.isArray(declared.entries)) throw invalid();
  const entries: DiscoverableSkillEntry[] = [];
  const seen = new Set<string>();
  for (const item of declared.entries) {
    if (!isJsonObject(item) || Object.keys(item).length !== ENTRY_KEYS.length || ENTRY_KEYS.some(key => !Object.hasOwn(item, key))) throw invalid();
    const id = requiredText(item.id);
    const description = requiredText(item.description);
    const whenToUse = requiredText(item.whenToUse);
    if (seen.has(id)) throw invalid();
    seen.add(id);
    entries.push({ id, description, whenToUse });
  }
  let catalogBudgetTokens = DEFAULT_CATALOG_BUDGET;
  if ('catalogBudgetTokens' in declared) {
    const budget = declared.catalogBudgetTokens;
    if (typeof budget !== 'number' || !Number.isSafeInteger(budget) || budget < 1) throw invalid();
    catalogBudgetTokens = budget;
  }
  return { entries, catalogBudgetTokens, ...(directory === undefined ? {} : { directory }) };
}

/** Store a captured discoverable declaration on a channel. This does not scan. */
export function keepDiscoverable(channel: { discoverableEntries?: readonly DiscoverableSkillEntry[]; discoverableDirectory?: string; catalogBudgetTokens?: number }, declaration: unknown): void {
  const captured = captureDiscoverable(declaration);
  if (captured === undefined) return;
  channel.discoverableEntries = captured.entries;
  channel.catalogBudgetTokens = captured.catalogBudgetTokens;
  if (captured.directory !== undefined) channel.discoverableDirectory = captured.directory;
}

/** A non-empty string. Whitespace alone is blank metadata, not a description. */
function requiredText(value: unknown): string {
  if (typeof value !== 'string' || value.trim() === '') throw invalid();
  return value;
}

/** Capture the private preset text one declaration keeps off its public snapshot.

    Keyed by selector and preset id. The frozen surface keeps only the display
    label, so this is the one place the deployment's instruction text stays:
    the channel holds it, and nothing writes it to the journal. A missing or
    empty declaration captures nothing. */
export function captureInstructionPresets(declaration: unknown): InstructionPresetTable {
  if (!isJsonObject(declaration) || !isJsonObject(declaration.conversations)) return {};
  const captured: Record<string, Readonly<Record<string, string>>> = {};
  for (const [selector, choice] of Object.entries(declaration.conversations)) {
    if (!isJsonObject(choice) || !isJsonObject(choice.instructions)) continue;
    const texts: Record<string, string> = {};
    for (const [presetId, preset] of Object.entries(choice.instructions)) {
      if (isJsonObject(preset) && typeof preset.value === 'string') texts[presetId] = preset.value;
    }
    if (Object.keys(texts).length > 0) captured[selector] = texts;
  }
  return captured;
}

/** Keep the host's configuration declaration for the assembly rebuild.

    The definition-time surface is a preview: it cannot resolve a
    conversation that omitted `tools`, and it does not know the registry.
    `createAgentServer` freezes the adopted channel's surface again from this
    copy over the effective tool faces. A later edit of the host's object
    therefore cannot replace an adopted declaration. */
export function captureDeclaration(declaration: unknown): ConfigurationDeclaration | undefined {
  if (declaration === undefined || declaration === null) return undefined;
  return clone(declaration) as ConfigurationDeclaration;
}

/** Validate one public configuration surface and freeze its read snapshot.

    `undefined`/`null` means the channel opens nothing. A declaration is
    copied into `{options, values}`: instruction presets keep only `label`,
    knowledge keeps only ids, and every opened field's value is the host
    default captured from this channel. The returned value shares nothing with
    the caller's object. Shape, unknown fields, unknown selectors, and a range
    that cannot contain the host default raise `invalid-configuration`.

    `effective` maps a conversation selector to the user tool names the
    assembled conversation really has. `createAgentServer` passes it once
    every binding is resolved, because a conversation that omitted `tools`
    inherits a face only assembly knows, and an explicit list is narrowed by
    the registry and the channel ceiling. Each `tools` option then stays
    within that face and its host default becomes the face itself. Without
    the map — the definition-time call — a position keeps its declared
    ceiling, and a conversation that omitted `tools` keeps no `tools` option
    until assembly. */
export function freezeSurface(channel: Channel, declaration: unknown, effective?: ReadonlyMap<string, readonly string[]>): ConfigurationSurface | undefined {
  if (declaration === undefined || declaration === null) return undefined;
  if (!isJsonObject(declaration) || Object.keys(declaration).some(key => !SURFACE_FIELDS.includes(key))) throw invalid();
  const options: ConfigurationOptions = {};
  const values: ConfigurationValues = {};
  if ('conversations' in declaration) {
    const section = conversationSurface(channel, declaration.conversations, effective);
    if (Object.keys(section.options).length > 0) {
      options.conversations = section.options;
      values.conversations = section.values;
    }
  }
  if ('limits' in declaration) {
    const section = limitSurface(channel, declaration.limits);
    if (Object.keys(section.options).length > 0) {
      options.limits = section.options;
      values.limits = section.values;
    }
  }
  if ('delegation' in declaration) {
    const section = delegationSurface(channel, declaration.delegation);
    if (Object.keys(section.options).length > 0) {
      options.delegation = section.options;
      values.delegation = section.values;
    }
  }
  if ('knowledge' in declaration) {
    const section = knowledgeSurface(declaration.knowledge);
    options.knowledge = section.options;
    values.knowledge = section.values;
  }
  if ('discoverableSkills' in declaration) {
    const captured = captureDiscoverable(declaration);
    if (captured === undefined) throw invalid();
    const ids = captured.entries.map(entry => entry.id);
    options.discoverableSkills = ids;
    values.discoverableSkills = [...ids];
  }
  return { options, values };
}

/** Reject `null` anywhere in one submitted layer, and any non-JSON leaf.

    A key is only absent or present: `null` is never a way to ask for the
    default, because the whole replacement already omits what it does not
    select. */
function noNull(value: unknown): void {
  if (value === null) throw invalid();
  if (Array.isArray(value)) {
    for (const item of value) noNull(item);
    return;
  }
  if (isJsonObject(value)) {
    for (const item of Object.values(value)) noNull(item);
    return;
  }
  if (typeof value === 'string' || typeof value === 'boolean' || typeof value === 'number') return;
  throw invalid();
}

/** Read one submitted integer against an opened range. */
function ranged(value: unknown, bounds: Bounds | undefined): number {
  if (bounds === undefined) throw invalid();
  if (!safeInt(bounds.min, 0) || !safeInt(bounds.max, 0) || !safeInt(value, 0) || value < bounds.min || value > bounds.max) throw invalid();
  return value;
}

/** Read a unique subset of one opened name list. */
function uniqueStrings(value: unknown, allowed: readonly string[] | undefined): readonly string[] {
  if (!Array.isArray(value) || allowed === undefined) throw invalid();
  const known = new Set(allowed);
  if (new Set(value).size !== value.length) throw invalid();
  for (const item of value) {
    if (typeof item !== 'string' || item === '' || !known.has(item)) throw invalid();
  }
  return [...value];
}

/** Reject a pair that is in range but does not fit the selected model.

    The selected model is the submitted one, else the selector's creation
    default. The output cap is the submitted one, else the selector's
    creation default, else the model's own limit. A pair whose output exceeds
    the model's limit, or whose output cannot share the model's context
    window with the fixed headroom, is refused. */
function fitOutput(selector: string, stored: Record<string, unknown>, defaults: ConfigurationValues, models: ReadonlyMap<string, ProviderModel>): void {
  const current = defaults.conversations?.[selector] ?? {};
  const chosen = stored.model;
  const model = typeof chosen === 'string' ? chosen : current.model;
  if (typeof model !== 'string') throw invalid();
  const entry = models.get(model);
  if (entry === undefined) throw invalid();
  const submitted = stored.maxOutputTokens;
  const fallback = current.maxOutputTokens;
  const output = typeof submitted === 'number'
    ? submitted
    : (typeof fallback === 'number' && safeInt(fallback, 1) ? fallback : entry.maxOutputTokens);
  if (output > entry.maxOutputTokens) throw invalid();
  if (output + HEADROOM_TOKENS >= entry.contextTokens) throw invalid();
}

/** Read one conversation selector's submitted choice. */
function explicitConversation(selector: string, choice: unknown, option: ConversationOption | undefined, defaults: ConfigurationValues, models: ReadonlyMap<string, ProviderModel>): Record<string, unknown> {
  if (!isJsonObject(choice) || Object.keys(choice).length === 0 || option === undefined) throw invalid();
  if (Object.keys(choice).some(key => !(key in option))) throw invalid();
  const stored: Record<string, unknown> = {};
  if ('instructions' in choice) {
    const preset = choice.instructions;
    const presets = option.instructions;
    if (typeof preset !== 'string' || presets === undefined || !(preset in presets)) throw invalid();
    stored.instructions = preset;
  }
  if ('model' in choice) {
    const model = choice.model;
    const allowed = option.model;
    if (typeof model !== 'string' || allowed === undefined || !allowed.includes(model)) throw invalid();
    stored.model = model;
  }
  if ('maxOutputTokens' in choice) stored.maxOutputTokens = ranged(choice.maxOutputTokens, option.maxOutputTokens);
  if ('tools' in choice) stored.tools = uniqueStrings(choice.tools, option.tools);
  if ('model' in stored || 'maxOutputTokens' in stored) fitOutput(selector, stored, defaults, models);
  return stored;
}

/** Read the submitted conversations block: a non-empty subset of the opened selectors. */
function explicitConversations(declared: unknown, option: Readonly<Record<string, ConversationOption>> | undefined, defaults: ConfigurationValues, models: ReadonlyMap<string, ProviderModel>): Record<string, Record<string, unknown>> {
  if (!isJsonObject(declared) || Object.keys(declared).length === 0 || option === undefined) throw invalid();
  if (Object.keys(declared).some(selector => !(selector in option))) throw invalid();
  const selected: Record<string, Record<string, unknown>> = {};
  for (const [selector, choice] of Object.entries(declared)) {
    selected[selector] = explicitConversation(selector, choice, option[selector], defaults, models);
  }
  return selected;
}

/** Read the submitted budgets block: every name keeps its opened range. */
function explicitLimits(declared: unknown, option: Readonly<Record<string, Bounds>> | undefined): Record<string, number> {
  if (!isJsonObject(declared) || Object.keys(declared).length === 0 || option === undefined) throw invalid();
  if (Object.keys(declared).some(name => !(name in option))) throw invalid();
  const stored: Record<string, number> = {};
  for (const [name, value] of Object.entries(declared)) stored[name] = ranged(value, option[name]);
  return stored;
}

/** Read the submitted delegation block: recursion bounds and target subset. */
function explicitDelegation(declared: unknown, option: DelegationOption | undefined): Record<string, unknown> {
  if (!isJsonObject(declared) || Object.keys(declared).length === 0 || option === undefined) throw invalid();
  if (Object.keys(declared).some(name => !(name in option))) throw invalid();
  const stored: Record<string, unknown> = {};
  for (const [name, value] of Object.entries(declared)) {
    stored[name] = name === 'targets' ? uniqueStrings(value, option.targets) : ranged(value, option[name as 'maxGeneration' | 'maxChildren']);
  }
  return stored;
}

/** Validate one full replacement of the sparse explicit layer.

    Shape is decided entirely here: unknown fields, null, duplicate array
    items, types, ranges, undeclared selectors, and a model/output pair that
    cannot fit the selected model's output limit or the fixed headroom inside
    its context window. Any of those raise `invalid-configuration` and the
    caller must not have written. `{}` is the empty layer, which the caller
    stores to restore host defaults. The returned object is safe to persist
    and shares nothing with `values`.

    `models` is the session's catalog by `provider/model`; the creation
    snapshot is the only source of host model and output defaults. */
export function acceptExplicit(options: ConfigurationOptions, defaults: ConfigurationValues, values: unknown, models: ReadonlyMap<string, ProviderModel>): Record<string, unknown> {
  if (!isJsonObject(values)) throw invalid();
  noNull(values);
  if (Object.keys(values).length === 0) return {};
  if (Object.keys(values).some(key => !(key in options))) throw invalid();
  const explicit: Record<string, unknown> = {};
  if ('conversations' in values) explicit.conversations = explicitConversations(values.conversations, options.conversations, defaults, models);
  if ('limits' in values) explicit.limits = explicitLimits(values.limits, options.limits);
  if ('delegation' in values) explicit.delegation = explicitDelegation(values.delegation, options.delegation);
  if ('knowledge' in values) explicit.knowledge = uniqueStrings(values.knowledge, options.knowledge);
  // Membership is reported only after the caller can read the id. Shape is
  // decided here; the session compares the list with the options afterward.
  if ('discoverableSkills' in values) explicit.discoverableSkills = exactStrings(values.discoverableSkills);
  return explicit;
}

/** A list of unique non-empty strings, with no membership check. */
function exactStrings(value: unknown): readonly string[] {
  if (!Array.isArray(value) || new Set(value).size !== value.length) throw invalid();
  for (const item of value) {
    if (typeof item !== 'string' || item === '') throw invalid();
  }
  return [...value];
}

/** Fill one explicit layer over the host defaults.

    Sections merge one level down (a conversation selector or a limit name).
    Every other value, including lists, replaces the default. The result
    shares nothing with either argument. */
export function projectValues(defaults: ConfigurationValues, explicit: Record<string, unknown>): ConfigurationValues {
  const merged = clone(defaults) as Record<string, unknown>;
  for (const [key, value] of Object.entries(explicit)) {
    const current = merged[key];
    if (isJsonObject(value) && isJsonObject(current)) {
      for (const [name, selected] of Object.entries(value)) {
        const base = current[name];
        current[name] = isJsonObject(selected) && isJsonObject(base) ? { ...base, ...clone(selected) } : clone(selected);
      }
    } else {
      merged[key] = clone(value);
    }
  }
  // The sections were shaped by `acceptExplicit` before this layer was stored.
  return merged as unknown as ConfigurationValues;
}
