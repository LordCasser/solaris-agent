/** Copy one admitted input's fixed selection onto the request about to freeze.

    The input record holds the resolved values: host defaults over the explicit
    layer at the instant it was admitted. Dispatch reads that copy for the model
    key, output budget, ordinary tools, instruction preset and `skill:` sources;
    it never reads the session's current explicit layer. A record written before
    selections existed keeps the caller's binding.
 */
import { ServiceError } from '../../errors/serviceError.js';
import { modelBindingHash } from '../../definitions/provider.js';
import type { Provider, ProviderModel } from '../../definitions/provider.js';
import type { ModelMessage, ModelTool } from '../../llm/types.js';
import { isJsonObject } from '../../util/json.js';
import { CONVERSATION_KEY } from '../conversation/conversation.js';
import type { FrozenRequest, RequestSource } from './request.js';

/** One admitted input record, as far as its stored selection is concerned. */
export type SelectionRecord = { readonly selection?: unknown };

/** A catalog entry together with the provider that owns its route. */
export type ModelBinding = { provider: Provider; entry: ProviderModel };

/** The host facts one stored selection resolves against. */
export type SelectionHost = {
  /** The binding for one `provider/model` key in the session's configured scope. */
  bindingFor(model: string): ModelBinding | undefined;
  /** The deployment's private instruction text of one selector's preset id. */
  presetFor(selector: string, presetId: string): string | undefined;
};

/** What one dispatch copies its selection from: the admitted record and its host facts. */
export type SelectionSource = { readonly record: SelectionRecord; readonly host: SelectionHost };

/** The parts of one frozen request a selection may replace.

    `prefix` is the selector's own system-prefix assembly: only `main` and
    `generate` replace it, because only those requests carry a deployment
    instruction preset instead of their conversation's fixed contract.
    `ordinary` names the declared user tools of this selector, so narrowing
    leaves system tools (the end declaration, coordination) in place. */
export type SelectionInput = {
  record: unknown;
  selector: string | null;
  source: RequestSource;
  binding: ModelBinding;
  messages: ModelMessage[];
  prefix?: (instructions: string) => string;
  specs?: readonly ModelTool[];
  ordinary?: readonly string[];
};

/** One request's fields after its input's selection was copied over them. */
export type SelectedRequest = {
  source: RequestSource;
  binding: ModelBinding;
  messages: ModelMessage[];
  specs: readonly ModelTool[] | undefined;
};

function corrupt(): ServiceError {
  return new ServiceError('corrupt-session', 503);
}

/** The configuration selector of one conversation record, if it has one. */
export function selectorOf(key: string, conversation: unknown): string | null {
  if (key === CONVERSATION_KEY) return 'main';
  if (!isJsonObject(conversation)) return null;
  const name = conversation.configuration;
  if (typeof name === 'string' && name !== '') return name;
  const target = conversation.target;
  if (typeof target === 'string' && target !== '') return `delegate:${target}`;
  return null;
}

/** ``skill:<id>`` copied from the input, or undefined when it selected none. */
export function skillSources(record: unknown): readonly string[] | undefined {
  const selection = storedSelection(record);
  if (selection === undefined) return undefined;
  const knowledge = selection.knowledge;
  if (!Array.isArray(knowledge) || knowledge.length === 0) return undefined;
  const sources: string[] = [];
  for (const item of knowledge) {
    if (typeof item !== 'string' || item === '') throw corrupt();
    sources.push(`skill:${item}`);
  }
  return sources;
}

/** Read one selected tool-name list; a non-string entry is corruption. */
function toolNames(value: unknown): readonly string[] {
  if (!Array.isArray(value)) throw corrupt();
  const names: string[] = [];
  for (const name of value) {
    if (typeof name !== 'string') throw corrupt();
    names.push(name);
  }
  return names;
}

/** Ordinary tool names fixed for one selector, or undefined when it set none.

    A caller that also captures an executable face narrows it by these names,
    so a call for a tool this input never offered cannot be dispatched. */
export function selectedTools(record: unknown, selector: string | null): readonly string[] | undefined {
  const choice = selectedChoice(record, selector);
  if (choice === undefined || !('tools' in choice)) return undefined;
  return toolNames(choice.tools);
}

/** Copy one input's selected skill sources onto its request; empty stays omitted.

    Relayed sources travel with the internal messages this history consumed:
    they keep a later request checking the material that message carried, as a
    reference, never as an authorization the message granted. */
export function attachSources(request: FrozenRequest, record: unknown, messages: readonly SourceMessage[] = []): void {
  const sources = uniqueSources([...(skillSources(record) ?? []), ...relayedSources(messages)]);
  if (sources.length > 0) request.sources = sources;
}

/** The one field relayed material needs from a stored history message. */
export type SourceMessage = { readonly role: string; readonly sources?: unknown };

/** Validate and copy one frozen source list; absent means none. */
export function checkedSources(value: unknown): readonly string[] {
  if (value === undefined || value === null) return [];
  if (!Array.isArray(value)) throw corrupt();
  const sources: string[] = [];
  for (const item of value) {
    if (typeof item !== 'string' || item === '') throw corrupt();
    if (sources.includes(item)) throw corrupt();
    sources.push(item);
  }
  return sources;
}

/** Deduplicate one source list, keeping the first occurrence order. */
export function uniqueSources(sources: readonly string[]): readonly string[] {
  const found: string[] = [];
  for (const source of sources) {
    if (!found.includes(source)) found.push(source);
  }
  return found;
}

/** Material sources of the internal messages one history already adopted.

    Only a consumed internal message carries `sources`; an ordinary user input
    never does. The copy travels with the text so the next send keeps checking
    the material that message relayed. */
export function relayedSources(messages: readonly SourceMessage[] | undefined): readonly string[] {
  if (messages === undefined) return [];
  const found: string[] = [];
  for (const message of messages) {
    if (message.role !== 'user') continue;
    found.push(...checkedSources(message.sources));
  }
  return uniqueSources(found);
}

/** Return the binding, messages and specs this input already selected.

    A record without a selection keeps the caller's binding untouched. The
    instruction preset id is resolved against the deployment's own table;
    nothing here re-reads the explicit layer.
 */
export function applySelection(host: SelectionHost, input: SelectionInput): SelectedRequest {
  const choice = selectedChoice(input.record, input.selector);
  if (choice === undefined) {
    return { source: input.source, binding: input.binding, messages: input.messages, specs: specsOf(input.specs) };
  }
  const model = 'model' in choice ? choice.model : input.source.model;
  if (typeof model !== 'string' || model === '') throw corrupt();
  const sampling = { ...input.source.sampling };
  if ('maxOutputTokens' in choice) {
    const output = choice.maxOutputTokens;
    if (typeof output !== 'number' || !Number.isSafeInteger(output)) throw corrupt();
    sampling.maxOutputTokens = output;
  }
  const binding = model === input.source.model ? input.binding : host.bindingFor(model);
  if (binding === undefined) throw corrupt();
  const messages = withPreset(host, input, choice);
  const specs = 'tools' in choice
    ? narrow(input.specs, input.ordinary ?? [], choice.tools)
    : input.specs;
  return { source: { model, sampling }, binding, messages, specs: specsOf(specs) };
}

/** Resolve the exact frozen route before authorizing or resolving its credential.
 * An unfingerprinted request can only use its original execution position's provider. */
export function frozenBinding(host: SelectionHost, request: FrozenRequest, carrier: Provider): ModelBinding {
  const binding = host.bindingFor(request.model);
  if (binding === undefined || (binding.entry.wireModelId ?? binding.entry.id) !== request.wireModel
    || (request.modelBindingHash === undefined
      ? binding.provider.id !== carrier.id
      : modelBindingHash(request.model, binding.provider, binding.entry) !== request.modelBindingHash)) {
    throw new ServiceError('implementation-incompatible', 409);
  }
  return binding;
}

/** The stored selection of one input, or undefined when it has none. */
function storedSelection(record: unknown): Record<string, unknown> | undefined {
  if (!isJsonObject(record) || !('selection' in record)) return undefined;
  const selection = record.selection;
  if (!isJsonObject(selection)) throw corrupt();
  return selection;
}

/** One selector's choice inside the stored selection, if it names that selector. */
function selectedChoice(record: unknown, selector: string | null): Record<string, unknown> | undefined {
  const selection = storedSelection(record);
  if (selection === undefined || typeof selector !== 'string') return undefined;
  const conversations = selection.conversations;
  if (!isJsonObject(conversations) || !(selector in conversations)) return undefined;
  const choice = conversations[selector];
  if (!isJsonObject(choice)) throw corrupt();
  return choice;
}

/** Replace the request's system prefix with one deployment instruction preset.

    Only `main` and `generate` carry the preset-open prefix, and only a system
    first message is that prefix: the conversation's own history is never
    rewritten. A preset id the deployment no longer holds leaves the request
    as assembled. */
function withPreset(host: SelectionHost, input: SelectionInput, choice: Record<string, unknown>): ModelMessage[] {
  const messages = input.messages;
  if (input.selector !== 'main' && input.selector !== 'generate') return messages;
  if (!('instructions' in choice) || input.prefix === undefined) return messages;
  const presetId = choice.instructions;
  if (typeof presetId !== 'string' || presetId === '') throw corrupt();
  const text = host.presetFor(input.selector, presetId);
  if (text === undefined || messages.length === 0 || messages[0]?.role !== 'system') return messages;
  return [{ role: 'system', content: input.prefix(text) }, ...messages.slice(1)];
}

/** Keep only the selected ordinary tools; every other schema stays. */
function narrow(specs: readonly ModelTool[] | undefined, ordinary: readonly string[], names: unknown): readonly ModelTool[] | undefined {
  if (specs === undefined) return undefined;
  const allowed = new Set(toolNames(names));
  const declared = new Set(ordinary);
  return specs.filter(spec => !declared.has(spec.name) || allowed.has(spec.name));
}

/** A tool-free request stays tool-free instead of freezing an empty list. */
function specsOf(specs: readonly ModelTool[] | undefined): readonly ModelTool[] | undefined {
  return specs !== undefined && specs.length > 0 ? specs : undefined;
}
