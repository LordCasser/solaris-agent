/** In-process runtime assembly: server creation, cold load, recovery, close. */
import { mkdirSync } from 'node:fs';
import { join } from 'node:path';
import type { Channel } from '../definitions/channel.js';
import type { Provider, ProviderModel } from '../definitions/provider.js';
import type { WorkflowBinding, WorkflowChannel, WorkflowConfiguration } from '../definitions/workflowChannel.js';
import type { InteractiveChannel } from '../definitions/interactiveChannel.js';
import type { LoopChannel } from '../definitions/loopChannel.js';
import type { DelegationBinding } from '../definitions/delegation.js';
import { splitModel, validateProvider } from '../definitions/provider.js';
import type { ToolDefinition } from '../definitions/tool.js';
import { ServiceError } from '../errors/serviceError.js';
import { chatCompletions } from '../llm/protocol.js';
import type { ProviderProtocol } from '../llm/types.js';
import { buildRegistry, requireKnownTools } from '../core/tool/registry.js';
import { requireAuthority, Session } from '../session/session.js';
import type { Authorize, ResolveCredential, SessionOptions } from '../session/session.js';
import { Journal } from '../storage/journal.js';
import { VolumeLock } from '../storage/lock.js';
import { isJsonObject } from '../util/json.js';
import { isUuid } from '../util/ids.js';

export type AgentServerOptions = {
  dataDir: string;
  channels: readonly Channel[];
  providers: readonly Provider[];
  registeredTools?: readonly ToolDefinition[];
  authorize: Authorize;
  resolveCredential: ResolveCredential;
  protocol?: ProviderProtocol;
};

export type CreateSessionRequest = { channel: string; sessionId: string; principal: unknown };

type Binding = {
  channel: Channel;
  provider: Provider;
  model: ProviderModel;
  configurations: ReadonlyMap<string, WorkflowBinding>;
  /** The resolved delegation targets; only a channel that declared them has them. */
  delegation: DelegationBinding | undefined;
};

type ServerOptions = {
  dataDir: string;
  bindings: Map<string, Binding>;
  registry: ReadonlyMap<string, ToolDefinition>;
  authorize: Authorize;
  resolveCredential: ResolveCredential;
  protocol: ProviderProtocol;
};

/** Resolve one "provider/model" key against the provider catalog. */
function resolveModel(catalog: Map<string, Provider>, key: string): { provider: Provider; model: ProviderModel } {
  const [providerId, modelId] = splitModel(key);
  const provider = catalog.get(providerId);
  if (provider === undefined) throw new ServiceError('unknown-provider');
  const model = provider.models.find(item => item.id === modelId);
  if (model === undefined) throw new ServiceError('invalid-model');
  return { provider, model };
}

/** Whether one channel resolves its model per named configuration. */
function configuredChannel(channel: Channel): channel is WorkflowChannel | LoopChannel {
  return channel.kind === 'workflow' || channel.kind === 'loop';
}

/** Resolve one channel's declared model key; a configured channel has several. */
function binding(catalog: Map<string, Provider>, registry: ReadonlyMap<string, ToolDefinition>, channel: Channel): Binding {
  if (configuredChannel(channel)) {
    const configurations = workflowConfigurations(catalog, registry, channel);
    const first = configurations.values().next().value as WorkflowBinding;
    return { channel, provider: first.provider, model: first.model, configurations, delegation: delegationBinding(catalog, registry, channel) };
  }
  const resolved = resolveModel(catalog, channel.model);
  const delegation = channel.kind === 'interactive' ? delegationBinding(catalog, registry, channel) : undefined;
  return { channel, provider: resolved.provider, model: resolved.model, configurations: new Map(), delegation };
}

/** Resolve one frozen conversation configuration to its runtime binding. */
function conversationBinding(catalog: Map<string, Provider>, registry: ReadonlyMap<string, ToolDefinition>, configuration: WorkflowConfiguration): WorkflowBinding {
  requireKnownTools(configuration.tools, registry);
  const resolved = resolveModel(catalog, configuration.model);
  const tools = configuration.tools.map(tool => registry.get(tool) as ToolDefinition);
  return { configuration, provider: resolved.provider, model: resolved.model, tools };
}

/** Resolve every named configuration of one configured channel, per declared key. */
function workflowConfigurations(catalog: Map<string, Provider>, registry: ReadonlyMap<string, ToolDefinition>, channel: WorkflowChannel | LoopChannel): Map<string, WorkflowBinding> {
  const configurations = new Map<string, WorkflowBinding>();
  for (const [name, configuration] of Object.entries(channel.execute.configurations)) {
    configurations.set(name, conversationBinding(catalog, registry, configuration));
  }
  return configurations;
}

/** Resolve every declared delegation target; the frozen bounds travel unchanged. */
function delegationBinding(catalog: Map<string, Provider>, registry: ReadonlyMap<string, ToolDefinition>, channel: InteractiveChannel | WorkflowChannel | LoopChannel): DelegationBinding | undefined {
  const declaration = channel.delegation;
  if (declaration === undefined) return undefined;
  const targets = new Map<string, WorkflowBinding>();
  for (const [name, configuration] of Object.entries(declaration.targets)) {
    targets.set(name, conversationBinding(catalog, registry, configuration));
  }
  return { maxGeneration: declaration.maxGeneration, maxChildren: declaration.maxChildren, targets };
}

/** Owner identity of a principal: its namespace and id, else null.

    A principal without a verifiable namespace/id claims no identity, so a
    session record without one stays reopenable. */
function principalKey(principal: unknown): string | null {
  if (!isJsonObject(principal)) return null;
  const namespace = principal.namespace;
  const id = principal.id;
  if (typeof namespace !== 'string' || typeof id !== 'string') return null;
  return JSON.stringify([namespace, id]);
}

/** Registry key of one session: the registry is scoped per channel. */
function sessionKey(channel: string, sessionId: string): string {
  return `${channel}\u0000${sessionId}`;
}

/** Release a rejected journal's handle without masking the rejection reason. */
function closeQuietly(journal: Journal): void {
  try {
    journal.close();
  } catch (error) {
    if (!(error instanceof ServiceError)) throw error;
  }
}

/** Check a logged session record against the request before reuse.

    The persisted channel must match the requested channel (a misplaced
    journal is corruption). A persisted owner binds the session to one
    principal by namespace and id; a different principal is forbidden
    without revealing whether the session exists. A record without an
    owner claims no identity, so it stays reopenable. */
function verifyLogged(journal: Journal, channel: string, principal: unknown): void {
  const record = journal.records.get('session');
  if (!isJsonObject(record) || record.channel !== channel) throw new ServiceError('corrupt-session', 503);
  const owner = principalKey(record.owner);
  if (owner !== null && owner !== principalKey(principal)) throw new ServiceError('forbidden', 403);
}

/** Registry of live sessions over one volume-locked data directory.

    A server owns its volume lock from construction until `close()` completes:
    the OS releases the SQLite transaction when the process dies, so ownership
    is bound to the server's lifetime. Hosts must close servers explicitly to
    release a volume they still hold. */
export class AgentServer {
  readonly dataDir: string;
  readonly authorize: Authorize;
  readonly resolveCredential: ResolveCredential;
  readonly protocol: ProviderProtocol;
  readonly registry: ReadonlyMap<string, ToolDefinition>;
  private readonly bindings: Map<string, Binding>;
  private readonly lock: VolumeLock;
  private readonly sessions = new Map<string, Session>();
  private closed = false;

  constructor(options: ServerOptions) {
    this.dataDir = options.dataDir;
    this.bindings = options.bindings;
    this.authorize = options.authorize;
    this.resolveCredential = options.resolveCredential;
    this.protocol = options.protocol;
    this.registry = options.registry;
    this.lock = new VolumeLock(options.dataDir);
  }

  /** Create one session, or idempotently reopen the logged one. */
  createSession(request: CreateSessionRequest): Session {
    if (this.closed) throw new ServiceError('server-closed', 503);
    const binding = this.bindings.get(request.channel);
    if (binding === undefined) throw new ServiceError('unknown-channel', 404);
    if (!isUuid(request.sessionId)) throw new ServiceError('invalid-session-id');
    requireAuthority(this.authorize, {
      action: 'create',
      channel: request.channel,
      sessionId: request.sessionId,
      principal: request.principal,
    });
    const key = sessionKey(request.channel, request.sessionId);
    const existing = this.sessions.get(key);
    if (existing !== undefined) {
      const owner = principalKey(existing.principal);
      if (owner !== null && owner !== principalKey(request.principal)) throw new ServiceError('forbidden', 403);
      return existing;
    }
    const journal = new Journal(join(this.dataDir, request.channel, `${request.sessionId}.jsonl`));
    let session: Session;
    try {
      session = this.openSession(binding, journal, request);
    } catch (error) {
      // A rejected journal never enters the registry: release its handle, then
      // re-raise the original reason.
      closeQuietly(journal);
      throw error;
    }
    this.sessions.set(key, session);
    return session;
  }

  /** Explicit recovery entry: finalize interrupted inputs in loaded sessions. */
  recover(): void {
    for (const session of this.sessions.values()) session.recover();
  }

  /** Settle in-flight work, close every journal, then release the volume lock.

      Every started attempt is cancelled and awaited before its journal closes;
      waiting is cooperative and has no extra upper bound. One session's cleanup
      failure — ServiceError or not — does not stop the others, the server ends
      up closed, and the volume ownership is always released. The first failure
      is re-raised after cleanup completes. */
  async close(): Promise<void> {
    let failure: unknown = null;
    try {
      for (const session of this.sessions.values()) {
        try {
          await session.close();
        } catch (error) {
          if (failure === null) failure = error;
        }
      }
      this.sessions.clear();
    } finally {
      this.closed = true;
      this.lock.close();
    }
    if (failure !== null) throw failure;
  }

  /** Build a new session over an empty journal, or restore a replayed one. */
  private openSession(binding: Binding, journal: Journal, request: CreateSessionRequest): Session {
    if (journal.seq > 0) verifyLogged(journal, request.channel, request.principal);
    const options: Omit<SessionOptions, 'createdAt'> = {
      sessionId: request.sessionId,
      channel: binding.channel,
      provider: binding.provider,
      model: binding.model,
      journal,
      protocol: this.protocol,
      tools: this.registry,
      configurations: binding.configurations,
      ...(binding.delegation === undefined ? {} : { delegation: binding.delegation }),
      authorize: this.authorize,
      resolveCredential: this.resolveCredential,
      principal: request.principal,
    };
    if (journal.seq === 0) return Session.create(options);
    return Session.restore(options);
  }
}

/** Validate deployment declarations and assemble one in-process server. */
export function createAgentServer(options: AgentServerOptions): AgentServer {
  if (typeof options.authorize !== 'function' || typeof options.resolveCredential !== 'function') {
    throw new ServiceError('invalid-callbacks');
  }
  const catalog = new Map<string, Provider>();
  for (const provider of options.providers) {
    const checked = validateProvider(provider);
    if (catalog.has(checked.id)) throw new ServiceError('invalid-provider-id');
    catalog.set(checked.id, checked);
  }
  const registry = buildRegistry(options.registeredTools ?? []);
  const bindings = new Map<string, Binding>();
  for (const channel of options.channels) {
    if (bindings.has(channel.name)) throw new ServiceError('invalid-channel-id');
    if (channel.kind === 'interactive') requireKnownTools(channel.tools, registry);
    bindings.set(channel.name, binding(catalog, registry, channel));
  }
  mkdirSync(options.dataDir, { recursive: true });
  return new AgentServer({
    dataDir: options.dataDir,
    bindings,
    registry,
    authorize: options.authorize,
    resolveCredential: options.resolveCredential,
    protocol: options.protocol ?? chatCompletions,
  });
}
