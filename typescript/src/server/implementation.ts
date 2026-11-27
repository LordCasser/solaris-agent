/** Per-channel implementation identity: the deployed declared-surface hash.

    The availableHash is computed once at assembly from exactly the parts of
    one channel's resolved deployment that execute and recover the sessions
    bound to it — its instructions, the resolved catalog model identity, the
    declared user-tool names (sorted, duplicates collapsed; not the registry
    face a refresh installs), the declared limits and sampling, each
    workflow/loop configuration, the delegation targets and the loop
    interval. Tool names are that declaration, never the resolved face. A
    conversation `tools` declaration keeps its three states in the
    descriptor: `null` when omitted (inherit the ceiling), `[]` when
    explicitly empty, and the sorted names when listed. Omitting `tools` and
    declaring `[]` are different deployment statements, so they must not
    share a hash. The interactive channel's own `tools` stays normalised by
    the channel declaration (omission becomes `[]`), so it never carries the
    inherited state. An interactive channel's declared background policy
    enters the same way, at channel level: the main conversation and its
    delegation children share one capacity, and a session bound under one
    policy must not run under another without an explicit rebind. Once the
    experiment is enabled, the policies of the available tools that opted in
    enter as `backgroundTools`, so a direct tool's changed lifetime or detach
    eligibility is another deployment for a frozen request that named it,
    not a dispatch under a policy the request never saw. An MCP tool-list
    refresh replaces the resolved face and must not move this hash. The
    interactive channel's declared tool-scheduling policy (project 2) enters
    the same way at channel level: `{}` enables the default `control` tier
    and the sorted `serialTools` names follow. Only `mode: 'overlap'` is
    written, because `control` is the default and freezes as `{}`. A session
    bound under one tier or policy must not run under another without an
    explicit rebind. With the scheduling experiment enabled, the reachable
    tools' background policies enter as
    `backgroundTools` even without a `background` declaration, since the
    services it admits are that experiment's own declarations. A binding
    to a custom Chat gateway also keeps the provider's effective access
    configuration for recovery. The gateway descriptor carries the
    credential reference and uses only validated static declarations, so
    rotating the resolved secret keeps the hash.

    The descriptor is plain JSON and hashes through canonical serialization
    (sorted keys, no whitespace), so the same declarations produce the same
    hash across restarts and processes. */
import { createHash } from 'node:crypto';
import { declaredToolBackground } from '../core/tool/discovery.js';
import type { Channel } from '../definitions/channel.js';
import type { DelegationBinding } from '../definitions/delegation.js';
import type { Provider, ProviderModel } from '../definitions/provider.js';
import type { Limits, Sampling } from '../definitions/configOptions.js';
import type { InteractiveChannel } from '../definitions/interactiveChannel.js';
import type { ToolDefinition } from '../definitions/tool.js';
import type { WorkflowBinding } from '../definitions/workflowChannel.js';
import { canonicalJson } from '../util/json.js';

/** Declared limits that resumed work is re-checked against: a recovered turn
    or investigation counts its original calls against the deployed ceiling.
    `timeoutMs` and `maxQueuedInputs` only act at input admission (deadlines
    are absolute on the input record), and `maxConcurrentTools` is snapshotted
    into the session record at creation — a deployment changing any of those
    cannot alter how an existing session executes or recovers, so it must not
    make that session incompatible. */
const RECOVERY_LIMITS: readonly string[] = ['maxModelCalls', 'maxToolCalls'];

/** Include access configuration only for bindings that use a gateway extension. */
function gatewayDescriptor(provider: Provider): Record<string, unknown> | undefined {
  const { auth, endpoint, baseUrl } = provider;
  const query = endpoint?.query ?? {};
  const staticHeaders = Object.entries(endpoint?.headers ?? {});
  const defaultAuthHeader = auth.scheme === 'bearer' ? 'authorization' : 'x-api-key';
  // Provider validation restricts both classes of header names to ASCII.
  const authHeader = auth.header?.toLowerCase() ?? defaultAuthHeader;
  if (baseUrl !== undefined && Object.keys(query).length === 0 && staticHeaders.length === 0 && authHeader === defaultAuthHeader) {
    return undefined;
  }
  return {
    address: baseUrl === undefined ? { url: provider.endpoint.url } : { baseUrl },
    query,
    headers: Object.fromEntries(staticHeaders.map(([name, value]) => [name.toLowerCase(), value])),
    type: provider.type ?? 'chat-completions',
    outputLimitField: provider.outputLimitField ?? 'max_completion_tokens',
    auth: { scheme: auth.scheme, header: authHeader, credentialRef: auth.credentialRef },
  };
}

/** The resolved catalog identity a channel's requests freeze against. */
function modelIdentity(provider: Provider, model: ProviderModel): Record<string, unknown> {
  const gateway = gatewayDescriptor(provider);
  return { provider: provider.id, entry: model, ...(gateway === undefined ? {} : { gateway }) };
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

/** Declared tool names in canonical order, keeping the declaration three-state.

    The hash is the deployment declaration, not the resolved face a refresh
    computes. Declaration order does not matter, and a repeated name
    collapses, so two spellings of the same list hash the same. An omitted
    conversation declaration (`undefined`) means "inherit the ceiling" and is
    a different deployment statement from an explicit `[]` ("no user tools"),
    so the descriptor keeps `null` apart from an empty list. A registry
    refresh cannot change either. */
function declaredToolNames(names: readonly string[] | undefined): string[] | null {
  return names === undefined ? null : [...new Set(names)].sort();
}

/** Non-empty deferred names in canonical order. Omission and `[]` stay out of the hash. */
function declaredDeferred(names: readonly string[] | undefined): string[] | undefined {
  if (names === undefined || names.length === 0) return undefined;
  return [...new Set(names)].sort();
}

/** The interactive channel's declared background policy, spelling only the declared fields.

    The declaration enables the experiment: a channel without one keeps its
    historical hash, and a declaration with every field omitted (all defaults)
    is a different deployment from no declaration. An explicitly undefined
    field is the same statement as an omitted one. Delegation targets and
    workflow/loop configurations declare no policy of their own; they share
    the channel's, so nothing is added to their descriptors. */
function backgroundDescriptor(background: InteractiveChannel['background']): Record<string, unknown> | undefined {
  if (background === undefined) return undefined;
  const declared: Record<string, unknown> = {};
  if (background.maxTasks !== undefined) declared.maxTasks = background.maxTasks;
  if (background.allowDetach !== undefined) declared.allowDetach = background.allowDetach;
  return declared;
}

/** The background policies of the available tools that opted in, keyed by sorted name.

    Written only when the channel enabled an experiment: a closed channel
    ignores tool opt-ins, so they stay out of its hash. Only a definition that
    declares `background` is written, spelled exactly as its definition
    fingerprint spells it. The caller passes one selection rule for both the
    main face and the delegation faces; a repeated name collapses to one
    entry, and the order of the passed list does not matter. */
function backgroundToolsDescriptor(channel: InteractiveChannel, tools: readonly ToolDefinition[] | undefined): Record<string, Record<string, unknown>> | undefined {
  if ((channel.background === undefined && channel.toolScheduling === undefined) || tools === undefined) return undefined;
  const declared: Record<string, Record<string, unknown>> = {};
  for (const tool of tools) {
    const background = declaredToolBackground(tool.background);
    if (background !== undefined) declared[tool.name] = background;
  }
  const names = Object.keys(declared).sort();
  if (names.length === 0) return undefined;
  return Object.fromEntries(names.map(name => [name, declared[name]]));
}

/** The interactive channel's declared tool-scheduling policy (project 2), spelling only declared fields.

    The declaration enables the experiment: a channel without one keeps its
    historical hash, and a declaration with every field omitted (`{}`) is a
    different deployment from no declaration. Only `mode: 'overlap'` is
    written, because `control` is the default and freezes as the same
    declaration as `{}`. Names are sorted and deduplicated, and an empty
    list is omitted, since it narrows nothing. Delegation targets
    inherit the tier and the policy through the channel, so nothing is added
    to their descriptors. */
function toolSchedulingDescriptor(scheduling: InteractiveChannel['toolScheduling']): Record<string, unknown> | undefined {
  if (scheduling === undefined) return undefined;
  const declared: Record<string, unknown> = {};
  if (scheduling.mode === 'overlap') declared.mode = 'overlap';
  // An empty list narrows nothing, the same descriptor as an omitted one.
  if (scheduling.serialTools !== undefined && scheduling.serialTools.length > 0) {
    declared.serialTools = [...new Set(scheduling.serialTools)].sort();
  }
  return declared;
}

/** One workflow/loop configuration's execution-relevant declaration.

    Tool names are `configuration.tools`, read through the same helper as
    interactive `channel.tools`; an omitted declaration keeps `null` (inherit)
    apart from an explicit `[]`. Delegation targets share this descriptor. The
    resolved `binding.tools` face stays out: an MCP refresh may drop or add
    names there without moving the hash. */
function configurationDescriptor(binding: WorkflowBinding): Record<string, unknown> {
  const { configuration, provider } = binding;
  const gateway = gatewayDescriptor(provider);
  const deferredTools = declaredDeferred(configuration.deferredTools);
  return {
    instructions: configuration.instructions,
    model: configuration.model,
    ...(gateway === undefined ? {} : { gateway }),
    sampling: { ...configuration.sampling },
    tools: declaredToolNames(configuration.tools),
    ...(deferredTools === undefined ? {} : { deferredTools }),
    end: configuration.end ?? null,
  };
}

/** The delegation targets' declared conversations and recursion bounds.

    Each target is a conversation declaration, so its `tools` keeps the same
    three-state form: `null` for an omitted declaration, `[]` for an explicit
    empty list, and the sorted names when listed. */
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
    through `declaredToolNames`. The channel's own `tools` is already
    normalised by its declaration, while a configuration or delegation target
    keeps its declared state: `null` (omitted, inherit), `[]` (explicitly
    empty) or the sorted names. An interactive channel's declared background
    policy enters at channel level only when declared, and only then do the
    policies of its available opted-in tools enter as `backgroundTools`; the
    declared tool-scheduling policy (project 2) enters beside it and also
    turns on `backgroundTools` for the reachable tools.
    Generation and loop channels carry no user tools at channel level. The
    optional sixth argument is the refresh-time resolved face; it does not
    enter the descriptor, so an MCP list change cannot move `availableHash`.
    The optional seventh argument is the registry's opted-in definitions for
    this channel's main and delegation faces, selected by the same rule at
    binding and at refresh. */
export function implementationDescriptor(
  channel: Channel,
  provider: Provider,
  model: ProviderModel,
  configurations: ReadonlyMap<string, WorkflowBinding>,
  delegation: DelegationBinding | undefined,
  _resolvedInteractiveTools?: readonly string[],
  backgroundTools?: readonly ToolDefinition[],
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
      const deferredTools = declaredDeferred(channel.deferredTools);
      if (deferredTools !== undefined) descriptor.deferredTools = deferredTools;
      const background = backgroundDescriptor(channel.background);
      if (background !== undefined) descriptor.background = background;
      const backgroundTools_ = backgroundToolsDescriptor(channel, backgroundTools);
      if (backgroundTools_ !== undefined) descriptor.backgroundTools = backgroundTools_;
      const toolScheduling = toolSchedulingDescriptor(channel.toolScheduling);
      if (toolScheduling !== undefined) descriptor.toolScheduling = toolScheduling;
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

/** The stable sha256 of one descriptor's canonical JSON form. */
export function implementationHash(descriptor: Record<string, unknown>): string {
  return createHash('sha256').update(canonicalJson(descriptor), 'utf8').digest('hex');
}
