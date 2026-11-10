/** Per-channel implementation identity: the deployed declared-surface hash.

    The availableHash is computed once at assembly from exactly the parts of
    one channel's resolved deployment that execute and recover the sessions
    bound to it — its instructions, the resolved catalog model identity, the
    declared user-tool names, the declared limits and sampling, each
    workflow/loop configuration, the delegation targets and the loop
    interval. Everything else (serve-side transport declarations of
    providers, other channels' surfaces, credential values, callbacks) stays
    out, so an unrelated channel or assembly change can never make a session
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

/** One workflow/loop configuration's execution-relevant declaration. */
function configurationDescriptor(binding: WorkflowBinding): Record<string, unknown> {
  const { configuration } = binding;
  return {
    instructions: configuration.instructions,
    model: configuration.model,
    sampling: { ...configuration.sampling },
    tools: [...binding.tools].map(tool => tool.name).sort(),
    end: configuration.end ?? null,
  };
}

/** The delegation targets' resolved conversations and recursion bounds. */
function delegationDescriptor(delegation: DelegationBinding | undefined): Record<string, unknown> | null {
  if (delegation === undefined) return null;
  const targets: Record<string, unknown> = {};
  for (const [name, binding] of delegation.targets) targets[name] = configurationDescriptor(binding);
  return { targets, maxGeneration: delegation.maxGeneration, maxChildren: delegation.maxChildren };
}

/** The declared execution surface of one channel, as canonical JSON data.

    `provider`/`model` are the channel-level resolved bindings;
    `configurations` and `delegation` carry their per-configuration resolved
    faces. Generation and loop channels carry no user tools; workflow and
    loop declare none at channel level. */
export function implementationDescriptor(
  channel: Channel,
  provider: Provider,
  model: ProviderModel,
  configurations: ReadonlyMap<string, WorkflowBinding>,
  delegation: DelegationBinding | undefined,
  resolvedInteractiveTools?: readonly string[],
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
      // Assembly hashes the declared names (every one resolved). A refresh
      // passes the names still in the registry: a dropped name moves the
      // hash, a schema-only change does not.
      descriptor.tools = [...(resolvedInteractiveTools ?? channel.tools)].sort();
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
