/** Per-channel implementation identity: the deployed declared-surface hash.

    The availableHash is computed once at assembly from exactly the parts of
    one channel's resolved deployment that execute and recover the sessions
    bound to it — its instructions, the resolved catalog model identity, the
    declared user-tool names (sorted, duplicates collapsed; not the registry
    face a refresh installs), the declared limits and sampling, each
    workflow/loop configuration, the delegation targets and the loop
    interval. Everything else (serve-side transport declarations of
    providers, other channels' surfaces, credential values, callbacks, and
    the MCP list a refresh replaces) stays out, so an unrelated channel,
    assembly change, or tool-list refresh can never make a session
    incompatible.

    The descriptor is plain JSON and hashes through canonical serialization
    (sorted keys, no whitespace), so the same declarations produce the same
    hash across restarts and processes. */
import { createHash } from 'node:crypto';
import type { Channel } from '../definitions/channel.js';
import type { DelegationBinding } from '../definitions/delegation.js';
import type { Provider, ProviderModel } from '../definitions/provider.js';
import type { Limits, Sampling } from '../definitions/configOptions.js';
import type { WorkflowBinding } from '../definitions/workflowChannel.js';

/** Declared limits that resumed work is re-checked against: a recovered turn
    or investigation counts its original calls against the deployed ceiling.
    `timeoutMs` and `maxQueuedInputs` only act at input admission (deadlines
    are absolute on the input record), and `maxConcurrentTools` is snapshotted
    into the session record at creation — a deployment changing any of those
    cannot alter how an existing session executes or recovers, so it must not
    make that session incompatible. */
const RECOVERY_LIMITS: readonly string[] = ['maxModelCalls', 'maxToolCalls'];

/** The resolved catalog identity a channel's requests freeze against. */
function modelIdentity(provider: Provider, model: ProviderModel): Record<string, unknown> {
  return { provider: provider.id, entry: model };
}

/** The recovery-relevant declared limits, in the fixed field order. */
function recoveryLimits(limits: Limits): Record<string, number> {
  const declared: Record<string, number> = {};
  for (const name of RECOVERY_LIMITS) {
    const value = limits[name as keyof Limits];
    if (value !== undefined) declared[name] = value;
  }
  return declared;
}

/** Declared tool names in canonical order.

    The hash is the deployment declaration, not the registry intersection a
    refresh computes. Declaration order does not matter, and a repeated name
    collapses, so two spellings of the same list hash the same. */
function declaredToolNames(names: readonly string[]): string[] {
  return [...new Set(names)].sort();
}

/** One workflow/loop configuration's execution-relevant declaration.

    Tool names are `configuration.tools`, the same helper interactive uses
    for `channel.tools`. Delegation targets share this descriptor. The
    resolved `binding.tools` face stays out: an MCP refresh may drop or add
    names there without moving the hash. */
function configurationDescriptor(binding: WorkflowBinding): Record<string, unknown> {
  const { configuration } = binding;
  return {
    instructions: configuration.instructions,
    model: configuration.model,
    sampling: { ...configuration.sampling },
    tools: declaredToolNames(configuration.tools),
    end: configuration.end ?? null,
  };
}

/** The delegation targets' declared conversations and recursion bounds. */
function delegationDescriptor(delegation: DelegationBinding | undefined): Record<string, unknown> | null {
  if (delegation === undefined) return null;
  const targets: Record<string, unknown> = {};
  for (const [name, binding] of delegation.targets) targets[name] = configurationDescriptor(binding);
  return { targets, maxGeneration: delegation.maxGeneration, maxChildren: delegation.maxChildren };
}

/** The declared execution surface of one channel, as canonical JSON data.

    `provider`/`model` are the channel-level resolved catalog bindings.
    Tool names are the declaration: interactive `channel.tools`, each
    configuration's `tools`, and each delegation target's `tools`, all
    through `declaredToolNames`. Generation and loop channels carry no user
    tools at channel level. The optional sixth argument is the refresh-time
    registry intersection; it does not enter the descriptor, so an MCP list
    change cannot move `availableHash`. */
export function implementationDescriptor(
  channel: Channel,
  provider: Provider,
  model: ProviderModel,
  configurations: ReadonlyMap<string, WorkflowBinding>,
  delegation: DelegationBinding | undefined,
  _resolvedInteractiveTools?: readonly string[],
): Record<string, unknown> {
  if (channel.kind === 'generation' || channel.kind === 'interactive') {
    const descriptor: Record<string, unknown> = {
      kind: channel.kind,
      instructions: channel.instructions,
      model: modelIdentity(provider, model),
      sampling: { ...channel.sampling },
      limits: recoveryLimits(channel.limits),
    };
    if (channel.kind === 'interactive') {
      descriptor.tools = declaredToolNames(channel.tools);
      descriptor.delegation = delegationDescriptor(delegation);
    }
    return descriptor;
  }
  const configurations_: Record<string, unknown> = {};
  for (const [name, binding] of configurations) configurations_[name] = configurationDescriptor(binding);
  const descriptor: Record<string, unknown> = {
    kind: channel.kind,
    limits: recoveryLimits(channel.limits),
    configurations: configurations_,
    delegation: delegationDescriptor(delegation),
  };
  if (channel.kind === 'loop') descriptor.intervalMs = channel.intervalMs;
  return descriptor;
}

/** One JSON value's canonical form: sorted object keys, no whitespace.

    Declarations are validated JSON data (plain objects, arrays, strings,
    safe integers, booleans and null), so the serialization only has to fix
    key order and separators for the hash to be stable. A non-finite number
    is not JSON data: it refuses like `Journal.append` does instead of
    hashing a stand-in spelling. */
function canonical(value: unknown): string {
  if (value === null) return 'null';
  if (typeof value === 'string') return JSON.stringify(value);
  if (typeof value === 'number' || typeof value === 'boolean') {
    if (typeof value === 'number' && !Number.isFinite(value)) throw new TypeError('non-finite number');
    return String(value);
  }
  if (Array.isArray(value)) return `[${value.map(canonical).join(',')}]`;
  const record = value as Record<string, unknown>;
  const keys = Object.keys(record).sort();
  return `{${keys.map(key => `${JSON.stringify(key)}:${canonical(record[key])}`).join(',')}}`;
}

/** The stable sha256 of one descriptor's canonical JSON form. */
export function implementationHash(descriptor: Record<string, unknown>): string {
  return createHash('sha256').update(canonical(descriptor), 'utf8').digest('hex');
}
