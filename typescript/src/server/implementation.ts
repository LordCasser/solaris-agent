/** Deterministic per-session implementation descriptor & SHA-256 hash over reachable Profiles, Providers, and Tools. */
import { createHash } from 'node:crypto';
import { declaredToolBackground } from '../core/tool/discovery.js';
import type { ProfileDefinition } from '../definitions/profile.js';
import { splitModel, type Provider } from '../definitions/provider.js';
import type { ToolDefinition } from '../definitions/tool.js';
import { canonicalJson } from '../util/json.js';

function profileDescriptor(profile: ProfileDefinition): Record<string, unknown> {
  return {
    id: profile.id,
    instructions: profile.instructions,
    ...(profile.instructionPresets === undefined ? {} : { instructionPresets: profile.instructionPresets }),
    models: profile.models,
    tools: [...profile.tools].sort(),
    ...(profile.deferredTools === undefined ? {} : { deferredTools: [...profile.deferredTools].sort() }),
    completion: {
      ...(profile.completion.mode === 'open'
        ? { mode: 'open' }
        : {
            mode: profile.completion.mode,
            outputSchema: profile.completion.outputSchema,
            hasValidator: profile.completion.validate !== undefined,
          }),
      ...(profile.completion.onBeforeSettle === undefined ? {} : { hasSettlePolicy: true }),
      ...(profile.completion.settlePresets === undefined
        ? {}
        : { settlePresetNames: Object.keys(profile.completion.settlePresets).sort() }),
      ...(profile.completion.maxSettleBounces === undefined
        ? {}
        : { maxSettleBounces: profile.completion.maxSettleBounces }),
    },
    retention: profile.retention,
    ...(profile.delegation === undefined ? {} : { delegation: profile.delegation }),
    ...(profile.toolScheduling === undefined ? {} : { toolScheduling: profile.toolScheduling }),
    ...(profile.background === undefined ? {} : { background: profile.background }),
    ...(profile.taskBoard === undefined ? {} : { taskBoard: profile.taskBoard }),
    ...(profile.humanInteraction === undefined
      ? {}
      : {
          humanInteraction: {
            ...profile.humanInteraction,
            ...(profile.humanInteraction.approvalPolicy !== undefined
              ? {
                  approvalPolicy: typeof profile.humanInteraction.approvalPolicy === 'function'
                    ? 'predicate'
                    : profile.humanInteraction.approvalPolicy,
                }
              : {}),
          },
        }),
    ...(profile.context === undefined ? {} : { context: profile.context }),
    limits: {
      ...(profile.limits.maxTurnSteps === undefined ? {} : { maxTurnSteps: profile.limits.maxTurnSteps }),
      ...(profile.limits.maxTurnModelCalls === undefined ? {} : { maxTurnModelCalls: profile.limits.maxTurnModelCalls }),
      ...(profile.limits.maxTurnToolCalls === undefined ? {} : { maxTurnToolCalls: profile.limits.maxTurnToolCalls }),
    },
  };
}

function providerDescriptor(provider: Provider, referencedModels?: ReadonlySet<string>): Record<string, unknown> {
  const models = referencedModels === undefined
    ? provider.models
    : provider.models.filter(m => referencedModels.has(`${provider.id}/${m.id}`));
  return {
    id: provider.id,
    type: provider.type ?? 'chat-completions',
    models,
    ...(provider.baseUrl === undefined
      ? {
          endpoint: {
            url: provider.endpoint.url,
            ...(provider.endpoint.query === undefined ? {} : { query: provider.endpoint.query }),
            ...(provider.endpoint.headers === undefined
              ? {}
              : {
                  headers: Object.fromEntries(
                    Object.entries(provider.endpoint.headers).map(([k, v]) => [k.toLowerCase(), v]).sort(([a], [b]) => a.localeCompare(b)),
                  ),
                }),
          },
        }
      : { baseUrl: provider.baseUrl }),
    auth: {
      scheme: provider.auth.scheme,
      header: provider.auth.header?.toLowerCase() ?? (provider.auth.scheme === 'bearer' ? 'authorization' : 'x-api-key'),
      credentialRef: provider.auth.credentialRef,
    },
  };
}

function toolDescriptor(tool: ToolDefinition): Record<string, unknown> {
  const bg = declaredToolBackground(tool.background);
  return {
    name: tool.name,
    description: tool.description,
    parameters: tool.parameters,
    ...(tool.usagePrompt === undefined ? {} : { usagePrompt: tool.usagePrompt }),
    ...(tool.toModelParts === undefined ? {} : { multimodal: true }),
    ...(tool.idempotent === true ? { idempotent: true } : {}),
    ...(tool.approvalPolicy === undefined
      ? {}
      : { approvalPolicy: typeof tool.approvalPolicy === 'function' ? 'predicate' : tool.approvalPolicy }),
    ...(bg === undefined ? {} : { background: bg }),
  };
}

/** Compute the implementation descriptor scoped strictly to `seedProfileIds` and their reachable delegation graph.
 *  Adding an unrelated global Profile/Provider/Tool on `AgentServer` will NOT invalidate sessions on `seedProfileIds`. */
export function sessionImplementationDescriptor(
  seedProfileIds: string | Iterable<string>,
  profiles: ReadonlyMap<string, ProfileDefinition>,
  providers: readonly Provider[],
  tools: ReadonlyMap<string, ToolDefinition>,
  workspaceInstructions?: string,
): Record<string, unknown> {
  const reachableProfiles = new Map<string, ProfileDefinition>();
  const queue: string[] = typeof seedProfileIds === 'string' ? [seedProfileIds] : [...seedProfileIds];
  while (queue.length > 0) {
    const pid = queue.shift()!;
    if (reachableProfiles.has(pid)) continue;
    const p = profiles.get(pid);
    if (p === undefined) continue;
    reachableProfiles.set(pid, p);
    if (p.delegation !== undefined) {
      const nextIds = p.delegation.allowedProfiles ?? [...profiles.keys()];
      for (const targetId of nextIds) {
        if (!reachableProfiles.has(targetId)) queue.push(targetId);
      }
    }
  }

  const referencedModels = new Set<string>();
  const referencedProviderIds = new Set<string>();
  const referencedToolNames = new Set<string>();

  for (const p of reachableProfiles.values()) {
    const models = [
      p.models.default,
      ...(p.models.allowed ?? []),
      ...(p.context?.compaction?.model !== undefined ? [p.context.compaction.model] : []),
    ];
    for (const modelKey of models) {
      referencedModels.add(modelKey);
      const split = splitModel(modelKey);
      if (split !== null) referencedProviderIds.add(split[0]);
    }
    for (const name of p.tools) referencedToolNames.add(name);
    for (const name of p.deferredTools ?? []) referencedToolNames.add(name);
  }

  const sortedProfiles = [...reachableProfiles.values()]
    .sort((a, b) => a.id.localeCompare(b.id))
    .map(profileDescriptor);
  const sortedProviders = providers
    .filter(p => referencedProviderIds.has(p.id))
    .sort((a, b) => a.id.localeCompare(b.id))
    .map(p => providerDescriptor(p, referencedModels));
  const sortedTools = [...referencedToolNames]
    .sort((a, b) => a.localeCompare(b))
    .map(name => tools.get(name))
    .filter((t): t is ToolDefinition => t !== undefined)
    .map(toolDescriptor);

  return {
    version: 4,
    profiles: sortedProfiles,
    providers: sortedProviders,
    tools: sortedTools,
    ...(workspaceInstructions === undefined ? {} : { workspaceInstructions }),
  };
}

/** Global server-wide implementation descriptor (used when no root profile is specified). */
export function implementationDescriptor(
  profiles: readonly ProfileDefinition[],
  providers: readonly Provider[],
  tools: readonly ToolDefinition[],
  workspaceInstructions?: string,
): Record<string, unknown> {
  const sortedProfiles = [...profiles]
    .sort((a, b) => a.id.localeCompare(b.id))
    .map(profileDescriptor);
  const sortedProviders = [...providers]
    .sort((a, b) => a.id.localeCompare(b.id))
    .map(p => providerDescriptor(p));
  const sortedTools = [...tools]
    .sort((a, b) => a.name.localeCompare(b.name))
    .map(toolDescriptor);
  return {
    version: 4,
    profiles: sortedProfiles,
    providers: sortedProviders,
    tools: sortedTools,
    ...(workspaceInstructions === undefined ? {} : { workspaceInstructions }),
  };
}

export function implementationHash(descriptor: Record<string, unknown>): string {
  return createHash('sha256').update(canonicalJson(descriptor), 'utf8').digest('hex');
}
