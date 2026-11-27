/** In-process runtime assembly: server creation, cold load, recovery, close. */
import { existsSync, mkdirSync, readdirSync, rmSync, unlinkSync } from 'node:fs';
import { basename, join } from 'node:path';
import type { Channel } from '../definitions/channel.js';
import type { GenerationChannel } from '../definitions/generationChannel.js';
import type { Provider, ProviderModel } from '../definitions/provider.js';
import type { WorkflowBinding, WorkflowChannel, WorkflowConfiguration } from '../definitions/workflowChannel.js';
import type { InteractiveChannel } from '../definitions/interactiveChannel.js';
import type { LoopChannel } from '../definitions/loopChannel.js';
import type { Delegation, DelegationBinding } from '../definitions/delegation.js';
import { splitModel, validateProvider } from '../definitions/provider.js';
import { RESERVED_TOOL_NAMES } from '../definitions/tool.js';
import type { ToolDefinition } from '../definitions/tool.js';
import { convertFace, McpToolSource } from '../definitions/mcpTool.js';
import { freezeSurface } from '../definitions/configuration.js';
import type { ConfigurationSurface } from '../definitions/configuration.js';
import { connect as connectMcp } from '../core/tool/mcp.js';
import type { McpConnection } from '../core/tool/mcp.js';
import type { SessionView } from '../core/surface/views.js';
import type { SessionHandle } from '../session/public.js';
import { ServiceError } from '../errors/serviceError.js';
import { chatCompletions } from '../llm/protocol.js';
import type { ProviderProtocol } from '../llm/types.js';
import { buildRegistry, requireKnownTools, resolveConversationTools } from '../core/tool/registry.js';
import { hasOpenWork } from '../records/timeline.js';
import { removeSnapshot } from '../session/skills.js';
import { authorityDecision, requireAuthority, Session } from '../session/session.js';
import type { Action, Authorize, ResolveCredential, SessionOptions } from '../session/session.js';
import { backgroundResourcesActive, openWork } from '../session/timeline.js';
import { holdsNoWait } from '../session/loop.js';
import { closeWatchers } from '../session/watch.js';
import { Journal } from '../storage/journal.js';
import { VolumeLock } from '../storage/lock.js';
import { clone, isJsonObject } from '../util/json.js';
import { isUuid } from '../util/ids.js';
import { now } from '../util/time.js';
import { implementationDescriptor, implementationHash } from './implementation.js';

export type AgentServerOptions = {
  dataDir: string;
  channels: readonly Channel[];
  providers: readonly Provider[];
  registeredTools?: readonly ToolDefinition[];
  /** MCP sources the host already connected. Assembly does not connect. */
  mcpSources?: readonly McpToolSource[];
  authorize: Authorize;
  resolveCredential: ResolveCredential;
  protocol?: ProviderProtocol;
};

export type CreateSessionRequest = { channel: string; sessionId: string; principal: unknown; metadata?: unknown };

export type OpenSessionRequest = { channel: string; sessionId: string; principal: unknown };

export type ListSessionsRequest = { channel: string; principal: unknown };

export type DeleteSessionRequest = { channel: string; sessionId: string };

export type RebindSessionRequest = { channel: string; sessionId: string; expectedHead: unknown; implementationHash: unknown };

type Binding = {
  channel: Channel;
  provider: Provider;
  model: ProviderModel;
  configurations: ReadonlyMap<string, WorkflowBinding>;
  /** The resolved delegation targets; only a channel that declared them has them. */
  delegation: DelegationBinding | undefined;
  /** The deployed implementation identity every session of this channel binds. */
  availableHash: string;
};

type McpFace = { connection: McpConnection; face: readonly ToolDefinition[] };

type ServerOptions = {
  dataDir: string;
  bindings: Map<string, Binding>;
  registry: ReadonlyMap<string, ToolDefinition>;
  localTools: readonly ToolDefinition[];
  mcp: Map<McpToolSource, McpFace>;
  authorize: Authorize;
  resolveCredential: ResolveCredential;
  protocol: ProviderProtocol;
};

/** Journal record key of an accepted delete, committed before the file cleanup.

    The tombstone marks the session removed from the visible set first, so a
    cleanup interrupted afterwards cannot present the leftover through list,
    open, recover or a same-id create. */
const DELETED_KEY = 'deleted';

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

/** Scheduling fields the `control` tier appends to every published tool schema.

    A host definition that already occupies one of them at its root cannot be
    told apart from the experiment's own projection, so a `control` channel
    refuses it at assembly and at refresh. The `overlap` tier appends nothing,
    so a business tool may own these names. */
const RESERVED_SCHEDULING_FIELDS: readonly string[] = ['queue_id', 'force_serial'];

/** Whether one object schema already declares a reserved scheduling field at its root. */
function occupiesSchedulingField(schema: Record<string, unknown>): boolean {
  const properties = schema.properties;
  if (isJsonObject(properties) && RESERVED_SCHEDULING_FIELDS.some(field => Object.hasOwn(properties, field))) return true;
  const required = schema.required;
  return Array.isArray(required) && required.some(item => RESERVED_SCHEDULING_FIELDS.includes(item as string));
}

/** Whether a tool's background declaration marks it a long-running service (project 2). */
function isService(tool: ToolDefinition): boolean {
  return tool.background?.kind === 'service';
}

/** The scheduling-relevant rules over one channel's reachable tool definitions.

    Reachable means this channel's main face, its deferred names (already
    inside `tools`) and each delegation target's face: a tool that is only
    registered but unreachable from this channel does not bind it. Every
    refusal is `invalid-channel`, at assembly and again at refresh, so a
    refreshed face that would break the channel's contract never swaps in.
    An omitted `mode` is `control`.

    - A service (`background.kind: 'service'`) needs the `control` tier: a
      channel without `toolScheduling` keeps the project 1 contract and
      refuses it (`service-requires-tool-scheduling`), and the `overlap` tier
      never mounts the control tool a service's lifecycle needs, so admitting
      one would leak an unmanageable task (`service-requires-control-mode`).
    - With either tier, only a service may declare `allowDetach`; an ordinary
      P1 tool that keeps `allowDetach` is refused (`detach-requires-service`).
      Without the experiment the P1 declaration stands unchanged.
    - With the `control` tier, a reachable definition whose root schema
      already occupies `queue_id` or `force_serial` is refused, as is a
      delegation target whose `end` schema does. The `overlap` tier appends
      no scheduling fields, so those names stay the host's own.
    - At assembly, `serialTools` must name registered ordinary tools inside
      `tools`, for both tiers. A refresh does not repeat that check: like the
      channel's own `tools`, a serial name the registry no longer lists drops
      out of the face instead of refusing the refresh, and a call to it lands
      on the existing `tool-not-allowed` path. The declaration and the hash
      keep it. */
function requireSchedulingTools(channel: InteractiveChannel, registry: ReadonlyMap<string, ToolDefinition>, delegation: DelegationBinding | undefined, phase: 'assembly' | 'refresh'): void {
  const scheduling = channel.toolScheduling;
  const mode = scheduling === undefined ? undefined : scheduling.mode ?? 'control';
  const reachable: ToolDefinition[] = [];
  const seen = new Set<string>();
  const add = (name: string): void => {
    if (seen.has(name)) return;
    const tool = registry.get(name);
    if (tool === undefined) return;
    seen.add(name);
    reachable.push(tool);
  };
  for (const name of channel.tools) add(name);
  for (const target of delegation?.targets.values() ?? []) {
    for (const tool of target.tools) add(tool.name);
  }
  for (const tool of reachable) {
    if (scheduling === undefined) {
      if (isService(tool)) throw new ServiceError('invalid-channel', 400, { tool: tool.name, reason: 'service-requires-tool-scheduling' });
      continue;
    }
    if (mode === 'overlap' && isService(tool)) {
      throw new ServiceError('invalid-channel', 400, { tool: tool.name, reason: 'service-requires-control-mode' });
    }
    if (tool.background?.allowDetach === true && !isService(tool)) {
      throw new ServiceError('invalid-channel', 400, { tool: tool.name, reason: 'detach-requires-service' });
    }
    if (mode === 'control' && occupiesSchedulingField(tool.parameters)) {
      throw new ServiceError('invalid-channel', 400, { tool: tool.name, reason: 'reserved-scheduling-field' });
    }
  }
  if (mode === 'control') {
    for (const target of delegation?.targets.values() ?? []) {
      if (target.configuration.end !== undefined && occupiesSchedulingField(target.configuration.end)) {
        throw new ServiceError('invalid-channel', 400, { tool: 'end', reason: 'reserved-scheduling-field' });
      }
    }
  }
  if (phase !== 'assembly' || scheduling?.serialTools === undefined) return;
  const allowed = new Set(channel.tools);
  for (const name of scheduling.serialTools) {
    if (!registry.has(name) || !allowed.has(name)) throw new ServiceError('invalid-channel');
  }
}

/** Resolve one channel's declared model key; a configured channel has several.

    The resolved face also fixes the channel's implementation identity: the
    hash covers only this channel's own declared execution surface, so an
    unrelated channel's change never makes another channel's session
    incompatible. */
function binding(catalog: Map<string, Provider>, registry: ReadonlyMap<string, ToolDefinition>, channel: Channel): Binding {
  if (configuredChannel(channel)) {
    const configurations = workflowConfigurations(catalog, registry, channel);
    const delegation = delegationBinding(catalog, registry, channel);
    const first = configurations.values().next().value as WorkflowBinding;
    return {
      channel, provider: first.provider, model: first.model, configurations, delegation,
      availableHash: availableHashOf(channel, first.provider, first.model, configurations, delegation),
    };
  }
  const resolved = resolveModel(catalog, channel.model);
  if (channel.kind === 'interactive') requireDeferred(channel.deferredTools, channel.tools, registry);
  const delegation = channel.kind === 'interactive' ? delegationBinding(catalog, registry, channel, channel.tools) : undefined;
  if (channel.kind === 'interactive') requireSchedulingTools(channel, registry, delegation, 'assembly');
  return {
    channel, provider: resolved.provider, model: resolved.model, configurations: new Map(), delegation,
    availableHash: availableHashOf(channel, resolved.provider, resolved.model, new Map(), delegation, undefined, backgroundToolsFor(channel, registry, delegation)),
  };
}

/** The deployed implementation identity of one channel's resolved declaration. */
function availableHashOf(channel: Channel, provider: Provider, model: ProviderModel, configurations: ReadonlyMap<string, WorkflowBinding>, delegation: DelegationBinding | undefined, interactiveTools?: readonly string[], backgroundTools?: readonly ToolDefinition[]): string {
  return implementationHash(implementationDescriptor(channel, provider, model, configurations, delegation, interactiveTools, backgroundTools));
}

/** Background-capable tools on this channel's main face and delegation faces.

    Other channel kinds omit the argument, and a channel that enabled neither
    experiment does too: tool opt-in then stays out of the hash. The
    scheduling experiment (project 2) binds every reachable background policy
    even without a `background` declaration, because its services are that
    experiment's own declarations. A repeated name is one definition. */
function backgroundToolsFor(channel: Channel, registry: ReadonlyMap<string, ToolDefinition>, delegation: DelegationBinding | undefined): readonly ToolDefinition[] | undefined {
  if (channel.kind !== 'interactive' || (channel.background === undefined && channel.toolScheduling === undefined)) return undefined;
  const seen = new Set<string>();
  const tools: ToolDefinition[] = [];
  const add = (tool: ToolDefinition | undefined): void => {
    if (tool?.background === undefined || seen.has(tool.name)) return;
    seen.add(tool.name);
    tools.push(tool);
  };
  for (const name of channel.tools) add(registry.get(name));
  if (delegation !== undefined) {
    for (const target of delegation.targets.values()) {
      for (const tool of target.tools) add(tool);
    }
  }
  return tools;
}

/** One channel's binding re-resolved after an MCP refresh.

    A name the registry no longer lists drops out of the face instead of
    refusing the refresh; calls to it land on the existing `tool-not-allowed`
    semantics. An omitted conversation declaration inherits the current
    ceiling again — the whole registry for a workflow/loop configuration, the
    re-resolved channel tools for an interactive target. The implementation
    identity is recomputed from the declarations, not this face: a refresh
    that adds, drops or re-schemas a tool leaves the hash unchanged, except
    a background opt-in on an enabled channel's main or delegation face. */
function refreshedBinding(binding: Binding, registry: ReadonlyMap<string, ToolDefinition>): Binding {
  // The interactive channel's resolved tools are its delegation targets' ceiling.
  const ceiling = binding.channel.kind === 'interactive'
    ? binding.channel.tools.filter(name => registry.has(name))
    : undefined;
  const face = (configuration: WorkflowConfiguration): ToolDefinition[] =>
    resolveConversationTools(configuration.tools, registry, ceiling, { rejectUnknown: false });
  const configurations = new Map<string, WorkflowBinding>();
  for (const [name, resolved] of binding.configurations) {
    configurations.set(name, { ...resolved, tools: face(resolved.configuration) });
  }
  let delegation = binding.delegation;
  if (delegation !== undefined) {
    const targets = new Map<string, WorkflowBinding>();
    for (const [name, resolved] of delegation.targets) {
      targets.set(name, { ...resolved, tools: face(resolved.configuration) });
    }
    delegation = { maxGeneration: delegation.maxGeneration, maxChildren: delegation.maxChildren, targets };
  }
  // The refreshed faces must keep the channel's scheduling contract: a
  // service, detach or reserved-field conflict refuses before anything swaps.
  if (binding.channel.kind === 'interactive') requireSchedulingTools(binding.channel, registry, delegation, 'refresh');
  return {
    channel: binding.channel,
    provider: binding.provider,
    model: binding.model,
    configurations,
    delegation,
    availableHash: availableHashOf(binding.channel, binding.provider, binding.model, configurations, delegation, ceiling, backgroundToolsFor(binding.channel, registry, delegation)),
  };
}

/** The user tool names each configuration selector of one channel really has.

    `main` is an interactive channel's declared tools narrowed by the
    registry, each workflow or loop configuration is its binding's face, and
    `delegate:<target>` is the target binding's face. Generation opens no
    tool selector. */
function effectiveFaces(channel: Channel, registry: ReadonlyMap<string, ToolDefinition>, configurations: ReadonlyMap<string, WorkflowBinding>, delegation: DelegationBinding | undefined): Map<string, readonly string[]> {
  const faces = new Map<string, readonly string[]>();
  if (channel.kind === 'interactive') faces.set('main', channel.tools.filter(name => registry.has(name)));
  for (const [name, binding] of configurations) faces.set(name, binding.tools.map(face => face.name));
  for (const [name, binding] of delegation?.targets ?? []) faces.set(`delegate:${name}`, binding.tools.map(face => face.name));
  return faces;
}

/** Re-freeze each adopted channel's public surface over its tool faces.

    The definition-time surface cannot open `tools` on a conversation that
    omitted them, and elsewhere it only knows the declared ceiling. Once a
    binding set is resolved, a channel's public surface is built again: a
    `tools` option stays within the effective face and its host default
    becomes that face itself. Only the adopted copy is meant to change — the
    host's declaration, its defaults and the implementation hash (which
    hashes declared names) keep what the deployment declared.

    This only computes the surfaces, so a caller that is replacing a whole
    binding set (an MCP refresh) can validate everything before anything is
    adopted. `adoptSurfaces` installs the result. */
function rebuiltSurfaces(bindings: ReadonlyMap<string, Binding>, registry: ReadonlyMap<string, ToolDefinition>): Map<string, ConfigurationSurface> {
  const surfaces = new Map<string, ConfigurationSurface>();
  for (const [name, binding] of bindings) {
    const channel = binding.channel;
    const declaration = 'configurationDeclaration' in channel ? channel.configurationDeclaration : undefined;
    if (declaration === undefined) continue;
    const surface = freezeSurface(channel, declaration, effectiveFaces(channel, registry, binding.configurations, binding.delegation));
    if (surface !== undefined) surfaces.set(name, surface);
  }
  return surfaces;
}

/** Install rebuilt public surfaces on the channels these bindings hold.

    Sessions born afterwards freeze the new surface into their own record;
    an existing session keeps the snapshot it created with, so a refresh
    never rewrites an admitted selection. This shares the atomic segment of
    the caller's binding swap and must not be split across an await. */
function adoptSurfaces(bindings: ReadonlyMap<string, Binding>, surfaces: ReadonlyMap<string, ConfigurationSurface>): void {
  for (const [name, surface] of surfaces) {
    const binding = bindings.get(name);
    if (binding === undefined || binding.channel.kind === 'generation') continue;
    binding.channel.configuration = surface;
  }
}

/** Convert each already-connected MCP source. Assembly does not connect.

    An unconnected source or a non-source refuses before any session exists.
    Nothing here opens or closes a connection. Public details name the
    declared prefix, not the launch command. */
function mcpRegistration(sources: readonly McpToolSource[]): Map<McpToolSource, McpFace> {
  const registered = new Map<McpToolSource, McpFace>();
  for (const source of sources) {
    if (!(source instanceof McpToolSource)) throw new ServiceError('invalid-tool');
    const connection = source.connection;
    if (connection === null) {
      throw new ServiceError('invalid-channel', 400, {
        toolSource: source.namePrefix,
        reason: 'mcp-source-not-connected',
      });
    }
    registered.set(source, { connection, face: convertFace(connection, source) });
  }
  return registered;
}

/** Resolve one frozen conversation configuration to its runtime binding.

    `tools` keeps its three states: omitted inherits the inheritable face
    (every registered user tool when `ceiling` is absent), `[]` selects none,
    and an explicit list intersects that face. An unregistered explicit name
    refuses assembly with `invalid-channel`. */
function conversationBinding(catalog: Map<string, Provider>, registry: ReadonlyMap<string, ToolDefinition>, configuration: WorkflowConfiguration, ceiling?: readonly string[]): WorkflowBinding {
  const tools = resolveConversationTools(configuration.tools, registry, ceiling);
  requireDeferred(configuration.deferredTools, tools.map(tool => tool.name), registry);
  const resolved = resolveModel(catalog, configuration.model);
  return { configuration, provider: resolved.provider, model: resolved.model, tools };
}

/** Reject a deferred name that is repeated, reserved, unregistered, or outside the static face.

    The face is the position's ordinary ceiling after the channel cap: an
    inherited configuration uses the registry, an explicit list uses that
    intersection, and an interactive channel uses its declared `tools`. */
function requireDeferred(names: readonly string[] | undefined, face: readonly string[], registry: ReadonlyMap<string, ToolDefinition>): void {
  if (names === undefined) return;
  const allowed = new Set(face);
  const seen = new Set<string>();
  for (const name of names) {
    if (seen.has(name) || RESERVED_TOOL_NAMES.includes(name) || !registry.has(name) || !allowed.has(name)) {
      throw new ServiceError('invalid-channel');
    }
    seen.add(name);
  }
}

/** Resolve every named configuration of one configured channel, per declared key.

    A workflow or loop channel has no channel-level ceiling, so an omitted
    `tools` inherits the whole registered user face. */
function workflowConfigurations(catalog: Map<string, Provider>, registry: ReadonlyMap<string, ToolDefinition>, channel: WorkflowChannel | LoopChannel): Map<string, WorkflowBinding> {
  const configurations = new Map<string, WorkflowBinding>();
  for (const [name, configuration] of Object.entries(channel.execute.configurations)) {
    configurations.set(name, conversationBinding(catalog, registry, configuration));
  }
  return configurations;
}

/** Resolve every declared delegation target; the frozen bounds travel unchanged.

    `ceiling` is the interactive channel's resolved user tools, or absent when
    the channel has no tool ceiling and its targets inherit the registry. Each
    target uses the same three states as a workflow configuration. */
function delegationBinding(catalog: Map<string, Provider>, registry: ReadonlyMap<string, ToolDefinition>, channel: InteractiveChannel | WorkflowChannel | LoopChannel, ceiling?: readonly string[]): DelegationBinding | undefined {
  const declaration = channel.delegation;
  if (declaration === undefined) return undefined;
  const targets = new Map<string, WorkflowBinding>();
  for (const [name, configuration] of Object.entries(declaration.targets)) {
    targets.set(name, conversationBinding(catalog, registry, configuration, ceiling));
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

/** Validate optional create metadata: omitted stays absent, objects pass.

    An explicit non-object is the contract's `invalid-metadata` refusal; the
    check runs before any persistence, so a refused create leaves no file,
    no session and no initialization record. */
function metadataValue(metadata: unknown): unknown {
  if (metadata === undefined || metadata === null || isJsonObject(metadata)) return metadata;
  throw new ServiceError('invalid-metadata');
}

/** Clear one removed session's journal file and its artifact directories.

    Called only after the removal is committed (the tombstone is already in
    the journal), so a failure here leaves an already-removed session whose
    leftover files no entry presents as valid. Stored response bodies and
    tool evidence keep two artifact roots in this implementation; both clear.
    The derived publication sidecar clears with them: a same-id recreate is a
    new object and must never inherit the old object's `.index/`. */
function clearSessionFiles(journal: Journal): void {
  const stem = journal.path.slice(0, -'.jsonl'.length);
  journal.close();
  try {
    unlinkSync(journal.path);
  } catch {
    throw new ServiceError('storage-failed', 503);
  }
  for (const directory of [`${stem}.artifacts`, join(stem, 'artifacts'), `${stem}.index`]) {
    try {
      rmSync(directory, { recursive: true, force: true });
    } catch {
      throw new ServiceError('storage-failed', 503);
    }
  }
  removeSnapshot(journal.path);
}

/** Whether this journal belongs to a session already removed from the visible
    set by an accepted delete whose file cleanup may have been interrupted. */
function removed(journal: Journal): boolean {
  return journal.records.has(DELETED_KEY);
}

/** Check a logged session record against the request before reuse.

    The persisted channel must match the requested channel (a misplaced
    journal is corruption). A persisted owner binds the session to one
    principal by namespace and id; a different principal is forbidden
    without revealing whether the session exists. A record without an
    owner claims no identity, so it stays reopenable. */
function verifyLogged(journal: Journal, channel: string, principal: unknown): void {
  const record = loggedRecord(journal, channel);
  const owner = principalKey(record.owner);
  if (owner !== null && owner !== principalKey(principal)) throw new ServiceError('forbidden', 403);
}

/** The persisted session record of one logged journal.

    The persisted channel must match the requested channel (a misplaced
    journal is corruption). */
function loggedRecord(journal: Journal, channel: string): Record<string, unknown> {
  const record = journal.records.get('session');
  if (!isJsonObject(record) || record.channel !== channel) throw new ServiceError('corrupt-session', 503);
  return record;
}

/** Whether one session still holds work a delete may not cut through.

    The open-work counts are the committed facts `whenIdle` reads. Live
    background work is a separate read: a task that may still be running,
    including one whose stop is unconfirmed, also refuses the delete.
    A loop schedule that still holds future triggers keeps the session
    busy too: deleting it would strand those triggers, and stopping them
    is the explicit cancel decision delete must not imply. */
function deleteBusy(session: Session): boolean {
  if (hasOpenWork(openWork(session)) || backgroundResourcesActive(session)) return true;
  const schedule = session.loop?.record;
  return schedule !== undefined && schedule !== null && !holdsNoWait(schedule);
}

/** One assembled runtime as its host may use it.

    The host creates, opens, lists, rebinds and deletes sessions, refreshes the
    MCP faces, drives explicit recovery and closes the volume. What a session is
    handed back as is `SessionHandle`, so the runtime never presents its own
    registry of live sessions or their journals. The readonly facts are the
    assembly inputs this server runs with, echoed back for the host's own
    diagnostics. */
export interface AgentServerHandle {
  readonly dataDir: string;
  readonly authorize: Authorize;
  readonly resolveCredential: ResolveCredential;
  readonly protocol: ProviderProtocol;
  /** The merged local and MCP registration. Refresh replaces the map. */
  readonly registry: ReadonlyMap<string, ToolDefinition>;
  createSession(request: CreateSessionRequest): SessionHandle;
  openSession(request: OpenSessionRequest): SessionHandle;
  listSessions(request: ListSessionsRequest): SessionView[];
  deleteSession(request: DeleteSessionRequest): void;
  rebindSession(request: RebindSessionRequest): SessionView;
  recover(): void;
  refreshMcpTools(source: McpToolSource): Promise<{ added: string[]; removed: string[] }>;
  close(): Promise<void>;
}

/** Registry of live sessions over one volume-locked data directory.

    A server owns its volume lock from construction until `close()` completes:
    the OS releases the SQLite transaction when the process dies, so ownership
    is bound to the server's lifetime. Hosts must close servers explicitly to
    release a volume they still hold. */
export class AgentServer implements AgentServerHandle {
  readonly dataDir: string;
  readonly authorize: Authorize;
  readonly resolveCredential: ResolveCredential;
  readonly protocol: ProviderProtocol;
  /** The merged local and MCP registration. Refresh replaces the map. */
  registry: ReadonlyMap<string, ToolDefinition>;
  private readonly bindings: Map<string, Binding>;
  private readonly localTools: readonly ToolDefinition[];
  private readonly mcp: Map<McpToolSource, McpFace>;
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
    this.localTools = options.localTools;
    this.mcp = options.mcp;
    this.lock = new VolumeLock(options.dataDir);
  }

  /** Create one session, or idempotently reopen the logged one.

      `metadata` is an optional JSON object saved atomically inside the first
      initialization batch, next to the session identity and owner; an
      explicit non-object refuses with `invalid-metadata` before anything
      persists. An idempotent retry returns the original session with its
      first-saved metadata — retry parameters never overwrite it. A retry
      that lands on the leftover of an accepted delete whose file cleanup
      was interrupted finishes that cleanup first, then creates a genuinely
      new object. */
  createSession(request: CreateSessionRequest): Session {
    if (this.closed) throw new ServiceError('server-closed', 503);
    const binding = this.bindings.get(request.channel);
    if (binding === undefined) throw new ServiceError('unknown-channel', 404);
    if (!isUuid(request.sessionId)) throw new ServiceError('invalid-session-id');
    const metadata = metadataValue(request.metadata);
    requireAuthority(this.authorize, {
      action: 'create',
      channel: request.channel,
      sessionId: request.sessionId,
      principal: request.principal,
    });
    const key = sessionKey(request.channel, request.sessionId);
    const existing = this.sessions.get(key);
    if (existing !== undefined) {
      verifyLogged(existing.journal, request.channel, request.principal);
      return existing;
    }
    const path = this.journalPath(request.channel, request.sessionId);
    let journal = new Journal(path);
    let session: Session;
    try {
      if (removed(journal)) {
        // Tombstone leftover: finish the interrupted cleanup first, then
        // initialize a genuinely new object on the same id.
        clearSessionFiles(journal);
        journal = new Journal(path);
      }
      session = this.buildSession(binding, journal, request.channel, request.sessionId, request.principal, metadata);
    } catch (error) {
      // A rejected journal never enters the registry: release its handle, then
      // re-raise the original reason.
      closeQuietly(journal);
      throw error;
    }
    this.sessions.set(key, session);
    return session;
  }

  /** Open an existing session without creating or scheduling anything.

      The current `read` decision gates the entry before existence is
      resolved. A live handle returns as-is; a cold session loads from its
      replayed journal and joins the registry, but nothing it left behind
      recovers or dispatches until the host explicitly calls `recover()`.
      A missing, uninitialized or already-removed session refuses with
      `session-not-found`: open never creates a journal file, an empty
      session or an initialization record. */
  openSession(request: OpenSessionRequest): Session {
    if (this.closed) throw new ServiceError('server-closed', 503);
    const binding = this.bindings.get(request.channel);
    if (binding === undefined) throw new ServiceError('unknown-channel', 404);
    if (!isUuid(request.sessionId)) throw new ServiceError('invalid-session-id');
    requireAuthority(this.authorize, {
      action: 'read',
      channel: request.channel,
      sessionId: request.sessionId,
      principal: request.principal,
    });
    const key = sessionKey(request.channel, request.sessionId);
    const existing = this.sessions.get(key);
    if (existing !== undefined) {
      verifyLogged(existing.journal, request.channel, request.principal);
      return existing;
    }
    const path = this.journalPath(request.channel, request.sessionId);
    if (!existsSync(path)) throw new ServiceError('session-not-found', 404);
    const journal = new Journal(path);
    let session: Session;
    try {
      if (removed(journal) || !journal.records.has('session')) throw new ServiceError('session-not-found', 404);
      verifyLogged(journal, request.channel, request.principal);
      session = Session.restore(this.sessionOptions(binding, request.channel, request.sessionId, request.principal, journal, undefined));
    } catch (error) {
      closeQuietly(journal);
      throw error;
    }
    this.sessions.set(key, session);
    return session;
  }

  /** List the channel's currently readable sessions with their views.

      A read-only entry: the channel-level `read` decision gates the
      listing, and every delivered item rechecks the caller's current
      `read` permission. Sessions whose record binds another principal
      stay unlisted without a callback. Enumeration neither recovers,
      schedules, nor creates: cold sessions load from their journals only
      to project their views and never join the registry. The result is
      the bounded whole visible set sorted by session id — the contract
      declares no pagination for this entry. */
  listSessions(request: ListSessionsRequest): SessionView[] {
    if (this.closed) throw new ServiceError('server-closed', 503);
    const binding = this.bindings.get(request.channel);
    if (binding === undefined) throw new ServiceError('unknown-channel', 404);
    requireAuthority(this.authorize, {
      action: 'read',
      channel: request.channel,
      sessionId: null,
      principal: request.principal,
    });
    const caller = principalKey(request.principal);
    const live = new Map<string, Session>();
    for (const [key, session] of this.sessions) {
      const separator = key.indexOf('\u0000');
      if (key.slice(0, separator) === request.channel) live.set(key.slice(separator + 1), session);
    }
    const items: SessionView[] = [];
    for (const sessionId of [...live.keys()].sort()) {
      const session = live.get(sessionId) as Session;
      const record = session.journal.records.get('session');
      const owner = isJsonObject(record) ? principalKey(record.owner) : null;
      if (owner !== null && owner !== caller) continue;
      if (this.allowed('read', request.channel, sessionId, request.principal)) items.push(session.viewProjection());
    }
    const directory = join(this.dataDir, request.channel);
    if (existsSync(directory)) {
      const paths = readdirSync(directory, { withFileTypes: true })
        .filter(entry => entry.isFile() && entry.name.endsWith('.jsonl'))
        .map(entry => join(directory, entry.name))
        .sort();
      for (const path of paths) {
        const sessionId = basenameOf(path);
        if (live.has(sessionId) || !isUuid(sessionId)) continue;
        const view = this.coldView(binding, request.channel, sessionId, path, caller, request.principal);
        if (view !== null) items.push(view);
      }
    }
    items.sort(compareSessionId);
    return items;
  }

  /** Delete one quiescent session, then clear its persistent files.

      The current `delete` decision is checked for the session's own bound
      principal. A busy session — the open-work criterion above, plus a
      loop schedule holding future triggers — refuses with `session-busy`
      and is never implicitly cancelled, stopped or dropped. The check and
      the removal share one synchronous segment, so no admission, stop or
      terminal can interleave. The tombstone commit marks the session
      removed first; only then do the registry entry, the journal file and
      the session's artifact directories clear, so an interrupted cleanup
      cannot present the session again through list, open, recover or a
      same-id create. A missing object refuses with `session-not-found`. */
  deleteSession(request: DeleteSessionRequest): void {
    if (this.closed) throw new ServiceError('server-closed', 503);
    const binding = this.bindings.get(request.channel);
    if (binding === undefined) throw new ServiceError('unknown-channel', 404);
    if (!isUuid(request.sessionId)) throw new ServiceError('invalid-session-id');
    const key = sessionKey(request.channel, request.sessionId);
    let session = this.sessions.get(key);
    let cold: Session | null = null;
    if (session === undefined) {
      const path = this.journalPath(request.channel, request.sessionId);
      if (!existsSync(path)) throw new ServiceError('session-not-found', 404);
      const journal = new Journal(path);
      try {
        if (removed(journal)) {
          // Accepted-delete leftover: finish the cleanup; the object no
          // longer presents as a valid session.
          clearSessionFiles(journal);
          throw new ServiceError('session-not-found', 404);
        }
        cold = Session.restore(this.sessionOptions(binding, request.channel, request.sessionId, loggedRecord(journal, request.channel).owner, journal, undefined));
      } catch (error) {
        closeQuietly(journal);
        throw error;
      }
      session = cold;
    }
    try {
      requireAuthority(this.authorize, {
        action: 'delete',
        channel: request.channel,
        sessionId: request.sessionId,
        principal: session.principal,
      });
      if (deleteBusy(session)) throw new ServiceError('session-busy', 409);
      session.journal.append([{ id: DELETED_KEY, value: { sessionId: request.sessionId, channel: request.channel, deletedAt: now() } }]);
    } catch (error) {
      if (cold !== null) closeQuietly(cold.journal);
      throw error;
    }
    // The visible set loses the session first, then the files clear; no
    // await separates the two, and the tombstone is already committed.
    this.sessions.delete(key);
    closeWatchers(session.watchers);
    clearSessionFiles(session.journal);
  }

  /** Rebind one quiescent interactive session to the deployed implementation.

      The `configure` decision is checked for the session's own bound
      principal. Session resolution is the same as delete's: a live handle
      is used as-is; otherwise the journal cold-loads (a removed or missing
      one refuses with `session-not-found`) without joining the registry.
      The whole check-and-commit path is synchronous, so it forms one serial
      commit boundary: the caller's `{branchId, head}` confirmation, the
      deployment-hash confirmation and the quiescence criterion (the same
      open-work source `deleteSession` reads) are re-checked against the
      state that the binding append commits into. A mismatching head or
      hash refuses with 409 (`stale-branch` / `implementation-mismatch`)
      without mis-admitting a concurrent update; busy work refuses with
      `session-busy` and is never implicitly cancelled or migrated.
      Success appends the accepted binding snapshot — the initial record
      and every earlier one stay addressable through the journal's version
      history — mirrors the new bound hash and returns the updated view
      with its `implementation` section. A session already bound to the
      deployed hash re-accepts the same confirmation without appending.
      Rebind changes no input, no history, no frozen request and no branch
      head: only inputs admitted afterwards run under the new binding. */
  rebindSession(request: RebindSessionRequest): SessionView {
    if (this.closed) throw new ServiceError('server-closed', 503);
    const binding = this.bindings.get(request.channel);
    if (binding === undefined) throw new ServiceError('unknown-channel', 404);
    if (!isUuid(request.sessionId)) throw new ServiceError('invalid-session-id');
    const key = sessionKey(request.channel, request.sessionId);
    let session = this.sessions.get(key);
    let cold: Session | null = null;
    if (session === undefined) {
      const path = this.journalPath(request.channel, request.sessionId);
      if (!existsSync(path)) throw new ServiceError('session-not-found', 404);
      const journal = new Journal(path);
      try {
        if (removed(journal)) throw new ServiceError('session-not-found', 404);
        cold = Session.restore(this.sessionOptions(binding, request.channel, request.sessionId, loggedRecord(journal, request.channel).owner, journal, undefined));
      } catch (error) {
        closeQuietly(journal);
        throw error;
      }
      session = cold;
    }
    try {
      session.rebind({ expectedHead: request.expectedHead, implementationHash: request.implementationHash });
      const view = session.viewProjection();
      if (cold !== null) cold.journal.close();
      return view;
    } catch (error) {
      if (cold !== null) closeQuietly(cold.journal);
      throw error;
    }
  }

  /** Explicit recovery entry: finalize interrupted inputs in loaded sessions. */
  recover(): void {
    for (const session of this.sessions.values()) session.recover();
  }

  /** Reconnect one declared MCP source and replace its registered face.

      Reconnects, re-lists and re-converts, then rebuilds the registration:
      this source's new definitions replace its old ones, every other source
      and the local tools stay, and each channel, workflow configuration and
      delegation target re-resolves against the new registry — an explicit
      declaration intersects it, an omitted one inherits it, and a name the
      source no longer lists drops out instead of refusing the refresh.
      Each adopted channel's public configuration surface is rebuilt over the
      refreshed faces in that same commit, so a session created afterwards
      opens exactly the tools the channel now has; a session created earlier
      keeps the surface snapshot it froze. The candidate registry, bindings
      and surfaces validate before anything is swapped.
      A failure keeps the old face, closes the new connection and throws.
      The previous connection closes only after the swap, and only after
      `drain` reports that its in-flight `callTool` calls have finished, so
      closing it does not cut off a frozen request already executing there.
      A turn already driving keeps the face it captured at its start; the
      next turn of a live session reads the new face. Returns the sorted name diff. */
  async refreshMcpTools(source: McpToolSource): Promise<{ added: string[]; removed: string[] }> {
    if (this.closed) throw new ServiceError('server-closed', 503);
    if (!(source instanceof McpToolSource)) throw new ServiceError('invalid-tool');
    const current = this.mcp.get(source);
    if (current === undefined) throw new ServiceError('invalid-channel', 400, { reason: 'unknown-mcp-source' });
    const connection = await connectMcp(source);
    let face: readonly ToolDefinition[];
    let registry: ReadonlyMap<string, ToolDefinition>;
    let bindings: Map<string, Binding>;
    let surfaces: Map<string, ConfigurationSurface>;
    try {
      face = convertFace(connection, source);
      const candidate = [...this.localTools];
      for (const [key, existing] of this.mcp) candidate.push(...(key === source ? face : existing.face));
      registry = buildRegistry(candidate);
      bindings = new Map<string, Binding>();
      for (const [name, binding] of this.bindings) bindings.set(name, refreshedBinding(binding, registry));
      surfaces = rebuiltSurfaces(bindings, registry);
    } catch (error) {
      await connection.close();
      throw error;
    }
    this.registry = registry;
    for (const [name, binding] of bindings) this.bindings.set(name, binding);
    adoptSurfaces(bindings, surfaces);
    this.mcp.set(source, { connection, face });
    source.store(connection);
    this.refreshSessions();
    await current.connection.drain();
    await current.connection.close();
    const oldNames = new Set(current.face.map(tool => tool.name));
    const newNames = new Set(face.map(tool => tool.name));
    return {
      added: [...newNames].filter(name => !oldNames.has(name)).sort(),
      removed: [...oldNames].filter(name => !newNames.has(name)).sort(),
    };
  }

  /** Move live sessions onto the refreshed faces. In-flight captures stay put. */
  private refreshSessions(): void {
    for (const session of this.sessions.values()) {
      const binding = this.bindings.get(session.channel.name);
      if (binding === undefined) continue;
      session.adoptRegistration(this.registry, binding.configurations, binding.availableHash, binding.delegation?.targets);
    }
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
      for (const { connection } of this.mcp.values()) {
        try {
          await connection.close();
        } catch (error) {
          if (failure === null) failure = error;
        }
      }
      this.mcp.clear();
      this.closed = true;
      this.lock.close();
    }
    if (failure !== null) throw failure;
  }

  /** The journal file path of one session on this volume. */
  private journalPath(channel: string, sessionId: string): string {
    return join(this.dataDir, channel, `${sessionId}.jsonl`);
  }

  /** One item-level three-state decision.

      A refused or currently unavailable item stops its delivery; the list
      keeps the entries that remain authorized. */
  private allowed(action: Action, channel: string, sessionId: string | null, principal: unknown): boolean {
    return authorityDecision(this.authorize, { action, channel, sessionId, principal }) === true;
  }

  /** Project one cold session for the list without registering it.

      Removed journals and uninitialized orphans are skipped; a misplaced
      or corrupt journal is reported instead of silently hidden. The
      loaded journal always closes before returning. */
  private coldView(binding: Binding, channel: string, sessionId: string, path: string, caller: string | null, principal: unknown): SessionView | null {
    const journal = new Journal(path);
    try {
      if (removed(journal) || !journal.records.has('session')) return null;
      const owner = principalKey(loggedRecord(journal, channel).owner);
      if (owner !== null && owner !== caller) return null;
      if (!this.allowed('read', channel, sessionId, principal)) return null;
      return Session.restore(this.sessionOptions(binding, channel, sessionId, principal, journal, undefined)).viewProjection();
    } finally {
      closeQuietly(journal);
    }
  }

  /** Build a new session over an empty journal, or restore a replayed one. */
  private buildSession(binding: Binding, journal: Journal, channel: string, sessionId: string, principal: unknown, metadata: unknown): Session {
    const options = this.sessionOptions(binding, channel, sessionId, principal, journal, metadata);
    if (journal.seq > 0) verifyLogged(journal, channel, principal);
    if (journal.seq === 0) return Session.create(options);
    return Session.restore(options);
  }

  /** The resolved runtime options shared by the create, open, list and delete paths. */
  private sessionOptions(binding: Binding, channel: string, sessionId: string, principal: unknown, journal: Journal, metadata: unknown): Omit<SessionOptions, 'createdAt'> {
    return {
      sessionId,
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
      principal,
      availableHash: binding.availableHash,
      ...(metadata === undefined || metadata === null ? {} : { metadata }),
    };
  }
}

/** The session id of one journal path: the `.jsonl` file name without its suffix. */
function basenameOf(path: string): string {
  return basename(path, '.jsonl');
}

/** Codepoint order over session ids, matching the sorted bounded whole. */
function compareSessionId(a: SessionView, b: SessionView): number {
  return a.sessionId < b.sessionId ? -1 : a.sessionId > b.sessionId ? 1 : 0;
}

/** Copy one assembly container without copying the objects inside it.

    A later append, clear, or item replacement on the host's array or plain
    object must not retarget the server. Channel and tool elements are
    structurally copied afterwards; connected MCP sources stay the caller's
    instances because `refreshMcpTools` manages those objects. Shapes this
    function does not copy are left unchanged so the existing validator
    still reports them. */
function containerSnapshot<T>(container: T): T {
  if (Array.isArray(container)) return container.slice() as T;
  if (isPlainObject(container)) return { ...container } as T;
  return container;
}

/** One configuration, with its JSON fields independent of the host's object. */
function adoptConfiguration(configuration: WorkflowConfiguration): WorkflowConfiguration {
  const adopted: WorkflowConfiguration = {
    name: configuration.name,
    model: configuration.model,
    instructions: configuration.instructions,
    sampling: clone(configuration.sampling),
  };
  if (configuration.tools !== undefined) adopted.tools = clone(configuration.tools);
  if (configuration.deferredTools !== undefined) adopted.deferredTools = clone(configuration.deferredTools);
  if (configuration.end !== undefined) adopted.end = clone(configuration.end);
  return adopted;
}

/** Copy a configuration map without retaining the host's record. */
function adoptConfigurations(configurations: Readonly<Record<string, WorkflowConfiguration>>): Record<string, WorkflowConfiguration> {
  const adopted: Record<string, WorkflowConfiguration> = {};
  for (const [name, configuration] of Object.entries(configurations)) adopted[name] = adoptConfiguration(configuration);
  return adopted;
}

/** Copy one delegation declaration; target configurations are adopted too. */
function adoptDelegation(delegation: Delegation): Delegation {
  return {
    maxGeneration: delegation.maxGeneration,
    maxChildren: delegation.maxChildren,
    targets: adoptConfigurations(delegation.targets),
  };
}

/** Copy one channel declaration. Callbacks stay the host's functions.
 *
 * The frozen configuration surface and the declaration assembly rebuilds it
 * from travel as their own copies: a later mutation of the host's
 * declaration must not retarget an assembled channel. */
function adoptChannel(channel: Channel): Channel {
  const adopted = adoptDeclaration(channel);
  if (channel.configuration !== undefined) adopted.configuration = clone(channel.configuration);
  if (adopted.kind !== 'generation' && channel.kind !== 'generation' && channel.configurationDeclaration !== undefined) {
    adopted.configurationDeclaration = clone(channel.configurationDeclaration);
  }
  // 私有预设正文与快照一起随装配对象独立:宿主后来的声明修改不能改写在途 session。
  if (channel.instructionPresets !== undefined) adopted.instructionPresets = clone(channel.instructionPresets);
  if (channel.knowledgeDirectory !== undefined) {
    adopted.knowledgeDirectory = channel.knowledgeDirectory;
    adopted.knowledgeIds = channel.knowledgeIds === null || channel.knowledgeIds === undefined ? channel.knowledgeIds : [...channel.knowledgeIds];
  }
  if (channel.discoverableEntries !== undefined) {
    adopted.discoverableEntries = channel.discoverableEntries.map(entry => ({ ...entry }));
    adopted.catalogBudgetTokens = channel.catalogBudgetTokens;
  }
  if (channel.discoverableDirectory !== undefined) adopted.discoverableDirectory = channel.discoverableDirectory;
  return adopted;
}

/** Copy the kind-specific fields of one channel declaration. */
function adoptDeclaration(channel: Channel): Channel {
  if (channel.kind === 'generation') return adoptGeneration(channel);
  if (channel.kind === 'interactive') return adoptInteractive(channel);
  if (channel.kind === 'workflow') return adoptWorkflow(channel);
  if (channel.kind === 'loop') return adoptLoop(channel);
  return channel;
}

/** Copy the JSON fields of one generation channel. */
function adoptGeneration(channel: GenerationChannel): GenerationChannel {
  const adopted: GenerationChannel = {
    kind: 'generation',
    name: channel.name,
    version: channel.version,
    model: channel.model,
    instructions: channel.instructions,
    sampling: clone(channel.sampling),
    limits: clone(channel.limits),
  };
  if (channel.readOutput !== undefined) adopted.readOutput = channel.readOutput;
  return adopted;
}

/** Copy the JSON fields of one interactive channel, including its tool names. */
function adoptInteractive(channel: InteractiveChannel): InteractiveChannel {
  const adopted: InteractiveChannel = {
    kind: 'interactive',
    name: channel.name,
    version: channel.version,
    model: channel.model,
    instructions: channel.instructions,
    sampling: clone(channel.sampling),
    limits: clone(channel.limits),
    tools: clone(channel.tools),
  };
  if (channel.deferredTools !== undefined) adopted.deferredTools = clone(channel.deferredTools);
  if (channel.background !== undefined) adopted.background = clone(channel.background);
  if (channel.toolScheduling !== undefined) adopted.toolScheduling = clone(channel.toolScheduling);
  if (channel.delegation !== undefined) adopted.delegation = adoptDelegation(channel.delegation);
  if (channel.recall !== undefined) adopted.recall = { synthesis: channel.recall.synthesis };
  return adopted;
}

/** Copy the JSON fields of one workflow channel, including each configuration. */
function adoptWorkflow(channel: WorkflowChannel): WorkflowChannel {
  const adopted: WorkflowChannel = {
    kind: 'workflow',
    name: channel.name,
    version: channel.version,
    execute: { configurations: adoptConfigurations(channel.execute.configurations) },
    initial: channel.initial,
    advance: channel.advance,
    limits: clone(channel.limits),
  };
  if (channel.progress !== undefined) adopted.progress = channel.progress;
  if (channel.readOutput !== undefined) adopted.readOutput = channel.readOutput;
  if (channel.delegation !== undefined) adopted.delegation = adoptDelegation(channel.delegation);
  if (channel.recall !== undefined) adopted.recall = { synthesis: channel.recall.synthesis };
  return adopted;
}

/** Copy the JSON fields of one loop channel, including each configuration. */
function adoptLoop(channel: LoopChannel): LoopChannel {
  const adopted: LoopChannel = {
    kind: 'loop',
    name: channel.name,
    version: channel.version,
    intervalMs: channel.intervalMs,
    execute: { configurations: adoptConfigurations(channel.execute.configurations) },
    initial: channel.initial,
    advance: channel.advance,
    limits: clone(channel.limits),
  };
  if (channel.progress !== undefined) adopted.progress = channel.progress;
  if (channel.readOutput !== undefined) adopted.readOutput = channel.readOutput;
  if (channel.delegation !== undefined) adopted.delegation = adoptDelegation(channel.delegation);
  if (channel.recall !== undefined) adopted.recall = { synthesis: channel.recall.synthesis };
  return adopted;
}

/** Copy one tool definition. `parse`, `execute` and `toModel` stay the host's functions. */
function adoptTool(tool: ToolDefinition): ToolDefinition {
  const adopted: ToolDefinition = {
    name: tool.name,
    description: tool.description,
    parameters: clone(tool.parameters),
    execute: tool.execute,
    sources: clone(tool.sources),
    replay: tool.replay,
  };
  if (tool.system !== undefined) adopted.system = tool.system;
  if (tool.parse !== undefined) adopted.parse = tool.parse;
  if (tool.toModel !== undefined) adopted.toModel = tool.toModel;
  if (tool.background !== undefined) adopted.background = clone(tool.background);
  return adopted;
}

/** A plain JSON object, not an array, a class instance, or a host callback. */
function isPlainObject(value: unknown): value is Record<string, unknown> {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) return false;
  const prototype = Object.getPrototypeOf(value);
  return prototype === Object.prototype || prototype === null;
}

/** Validate deployment declarations and assemble one in-process server.

    An interactive channel's declared `tools` resolve against the registry
    (an unregistered name refuses with `invalid-channel`) and are that
    channel's user-tool upper bound; a workflow or loop configuration omits
    `tools` to inherit the whole registry, uses `[]` for no user tools, or
    intersects an explicit list with that face. Delegation targets do the
    same, under the interactive ceiling when the channel has one. Once every
    binding is resolved, each adopted channel's public configuration surface
    is frozen again over those faces (`rebuiltSurfaces`), so a `tools` option
    and its host default never exceed the tools the conversation really has. */
export function createAgentServer(options: AgentServerOptions): AgentServerHandle {
  if (typeof options.authorize !== 'function' || typeof options.resolveCredential !== 'function') {
    throw new ServiceError('invalid-callbacks');
  }
  const channels = [...containerSnapshot(options.channels)].map(adoptChannel);
  const providers = containerSnapshot(options.providers);
  const registeredTools = options.registeredTools === undefined ? undefined : [...containerSnapshot(options.registeredTools)].map(adoptTool);
  const mcpSources = options.mcpSources === undefined ? undefined : containerSnapshot(options.mcpSources);
  const catalog = new Map<string, Provider>();
  for (const provider of providers) {
    const checked = validateProvider(provider);
    if (catalog.has(checked.id)) throw new ServiceError('invalid-provider-id');
    catalog.set(checked.id, checked);
  }
  const localTools = registeredTools === undefined ? [] : [...registeredTools];
  const mcp = mcpRegistration(mcpSources === undefined ? [] : [...mcpSources]);
  const registry = buildRegistry([...localTools, ...[...mcp.values()].flatMap(entry => [...entry.face])]);
  const bindings = new Map<string, Binding>();
  for (const channel of channels) {
    if (bindings.has(channel.name)) throw new ServiceError('invalid-channel-id');
    if (channel.kind === 'interactive') requireKnownTools(channel.tools, registry);
    bindings.set(channel.name, binding(catalog, registry, channel));
  }
  adoptSurfaces(bindings, rebuiltSurfaces(bindings, registry));
  mkdirSync(options.dataDir, { recursive: true });
  return new AgentServer({
    dataDir: options.dataDir,
    bindings,
    registry,
    localTools,
    mcp,
    authorize: options.authorize,
    resolveCredential: options.resolveCredential,
    protocol: options.protocol ?? chatCompletions,
  });
}
