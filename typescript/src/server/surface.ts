/** Immutable versioned HostSurfaceSnapshot, tool-group validation, retirement tracking, and reentrancy-guarded CommitMutex. */
import { AsyncLocalStorage } from 'node:async_hooks';
import { buildModelCatalog, type ModelBinding } from '../core/model/selection.js';
import { declaredToolBackground, toolFingerprint } from '../core/tool/discovery.js';
import {
  validateProfileToolPool,
  type ProfileDefinition,
} from '../definitions/profile.js';
import { validateProvider, type Provider } from '../definitions/provider.js';
import {
  DEFAULT_TOOL_GROUP,
  DEFAULT_TOOL_KIND,
  RESERVED_TOOL_NAMES,
  TOOL_GROUP,
  TOOL_KIND,
  TOOL_NAME,
  type ToolDefinition,
  type ToolDelivery,
  type ToolOwner,
} from '../definitions/tool.js';
import { ServiceError } from '../errors/serviceError.js';
import { canonicalJson, clone, isJsonObject, onlyKeys } from '../util/json.js';

/** Atomic upsert declaration for one dynamic tool group (`groupId !== 'default'`). */
export type ToolGroupUpdate = {
  readonly tools: readonly ToolDefinition[];
  readonly kind?: string;
  readonly delivery?: ToolDelivery;
  readonly enabled?: boolean;
};

/** Validated immutable snapshot of one dynamic tool group. */
export type ToolGroupSnapshot = {
  readonly groupId: string;
  readonly kind: string;
  readonly delivery?: ToolDelivery;
  readonly enabled: boolean;
  readonly tools: ReadonlyMap<string, ToolDefinition>;
};

/** Patch accepted by `server.updateSurface(patch)`. */
export type UpdateSurfacePatch = {
  readonly providers?: readonly Provider[];
  readonly profiles?: readonly ProfileDefinition[];
  readonly defaultProfileId?: string;
  readonly registeredTools?: readonly ToolDefinition[];
  readonly toolGroups?: Readonly<Record<string, ToolGroupUpdate | null>>;
  readonly workspaceInstructions?: string | null;
  readonly refreshOpenSessionSkills?: boolean;
};

/** Structured result returned by `server.updateSurface(patch)`. */
export type UpdateSurfaceResult = {
  readonly generation: number;
  readonly changed: boolean;
  readonly retired: Promise<void>;
  readonly skillsRefreshed?: boolean;
  readonly bindingFailures?: Readonly<Record<string, string>>;
  readonly skillRefreshFailures?: Readonly<Record<string, string>>;
};

/** Filter accepted by `server.listTools(filter?)` and `session.listTools(conversationId?, filter?)`. */
export type ListToolsFilter = {
  readonly owner?: ToolOwner;
  readonly kind?: string;
  readonly group?: string;
};

/** Read-only server-level registered tool entry returned by `server.listTools`. */
export type ServerToolView = {
  readonly name: string;
  readonly owner: 'registered';
  readonly kind: string;
  readonly group: string;
  readonly delivery: ToolDelivery;
  readonly enabled: boolean;
  readonly description: string;
  readonly fingerprint: string;
};

/** Six-state effective tool resolution status returned by `session.listTools`. */
export type SessionToolStatus =
  | 'active'
  | 'deferred'
  | 'narrowed_by_binding'
  | 'disabled_by_session'
  | 'disabled_by_server'
  | 'outside_pool';

/** Deciding override layer for a tool entry in `session.listTools`. */
export type OverrideScope = 'memory' | 'session' | 'none';

/** Read-only session/conversation tool entry returned by `session.listTools`. */
export type SessionToolView = {
  readonly name: string;
  readonly owner: ToolOwner;
  readonly kind: string;
  readonly group: string;
  readonly delivery: ToolDelivery;
  readonly description: string;
  readonly fingerprint: string;
  readonly status: SessionToolStatus;
  readonly overrideScope: OverrideScope;
  readonly admitted: boolean;
};

/** Immutable versioned host surface snapshot owned by `AgentServer`. */
export type HostSurfaceSnapshot = {
  readonly generation: number;
  readonly providers: readonly Provider[];
  readonly modelCatalog: ReadonlyMap<string, ModelBinding>;
  readonly profiles: ReadonlyMap<string, ProfileDefinition>;
  readonly defaultProfileId: string;
  /** Startup MCP tools connected via `AgentServerOptions.mcpSources` (preserved across `updateSurface`). */
  readonly startupMcpTools: readonly ToolDefinition[];
  /** Static host `registeredTools` (replaced wholesale by `updateSurface({ registeredTools })`). */
  readonly staticRegisteredTools: readonly ToolDefinition[];
  /** Combined static core tools = `startupMcpTools ∪ staticRegisteredTools` (every entry has `group === 'default'`). */
  readonly coreTools: ReadonlyMap<string, ToolDefinition>;
  /** Dynamic tool groups keyed by ASCII `groupId` (never `'default'`). */
  readonly toolGroups: ReadonlyMap<string, ToolGroupSnapshot>;
  /** Union of `coreTools` and all `toolGroups[g].tools` with globally unique tool names. */
  readonly allTools: ReadonlyMap<string, ToolDefinition>;
  readonly workspaceInstructions?: string;
};

const activeCommitMutexes = new AsyncLocalStorage<ReadonlySet<CommitMutex>>();
const activeServerTokens = new AsyncLocalStorage<ReadonlySet<object>>();
const EMPTY_MUTEX_SET: ReadonlySet<CommitMutex> = new Set();
const EMPTY_SERVER_SET: ReadonlySet<object> = new Set();

/** Assert the current async task is NOT reentering a `CommitMutex` belonging to `serverToken`. */
export function assertNotReentrantForServer(serverToken: object): void {
  if (activeServerTokens.getStore()?.has(serverToken)) {
    throw new ServiceError('reentrant-surface-update', 409);
  }
}

/** Run a detached background task or timer outside the caller's `CommitMutex` AsyncLocalStorage context. */
export function runDetachedFromCommitLock<T>(fn: () => T): T {
  return activeCommitMutexes.run(EMPTY_MUTEX_SET, () =>
    activeServerTokens.run(EMPTY_SERVER_SET, fn),
  );
}

/** FIFO async mutex with task-local `AsyncLocalStorage` reentrancy detection (`409 reentrant-surface-update`). */
export class CommitMutex {
  private chain: Promise<void> = Promise.resolve();

  constructor(private readonly serverToken?: object) {}

  isHeldByCurrentTask(): boolean {
    return activeCommitMutexes.getStore()?.has(this) === true;
  }

  assertNotReentrant(): void {
    if (this.isHeldByCurrentTask()) {
      throw new ServiceError('reentrant-surface-update', 409);
    }
  }

  acquire(): Promise<() => void> {
    if (this.isHeldByCurrentTask()) {
      return Promise.reject(new ServiceError('reentrant-surface-update', 409));
    }
    let releaseFn!: () => void;
    const gate = new Promise<void>(resolve => {
      releaseFn = resolve;
    });
    const acquired = this.chain.then(() => releaseFn);
    this.chain = this.chain.then(() => gate);
    return acquired;
  }

  async run<T>(fn: () => Promise<T> | T): Promise<T> {
    const release = await this.acquire();
    try {
      const nextMutexes = new Set(activeCommitMutexes.getStore());
      nextMutexes.add(this);
      const nextServers = new Set(activeServerTokens.getStore());
      if (this.serverToken !== undefined) nextServers.add(this.serverToken);
      return await activeCommitMutexes.run(nextMutexes, () =>
        activeServerTokens.run(nextServers, () => fn()),
      );
    } finally {
      release();
    }
  }

  /** Run `fn` inside the task-local context of a set of already-acquired mutexes (used by `updateSurface`). */
  static runInContext<T>(
    mutexes: Iterable<CommitMutex>,
    serverToken: object,
    fn: () => Promise<T> | T,
  ): Promise<T> | T {
    const nextMutexes = new Set(activeCommitMutexes.getStore());
    for (const m of mutexes) nextMutexes.add(m);
    const nextServers = new Set(activeServerTokens.getStore());
    nextServers.add(serverToken);
    return activeCommitMutexes.run(nextMutexes, () =>
      activeServerTokens.run(nextServers, () => fn()),
    );
  }
}

/** Tracks in-flight and approved-pending domain tool leases per `ToolDefinition` instance for `updateSurface().retired`. */
export class ToolRetirementTracker {
  private readonly counts = new Map<ToolDefinition, number>();
  private readonly waiters = new Set<{ readonly targets: ReadonlySet<ToolDefinition>; readonly resolve: () => void }>();

  acquire(def: ToolDefinition): () => void {
    this.counts.set(def, (this.counts.get(def) ?? 0) + 1);
    let released = false;
    return () => {
      if (released) return;
      released = true;
      const next = (this.counts.get(def) ?? 1) - 1;
      if (next <= 0) this.counts.delete(def);
      else this.counts.set(def, next);
      this.checkWaiters();
    };
  }

  /** Return a Promise that resolves once all currently active leases for any `ToolDefinition` in `retiredTools` drain. */
  waitForDrain(retiredTools: ReadonlySet<ToolDefinition>): Promise<void> {
    if (retiredTools.size === 0 || !this.hasActive(retiredTools)) {
      return Promise.resolve();
    }
    return new Promise<void>(resolve => {
      const entry = { targets: retiredTools, resolve };
      this.waiters.add(entry);
    });
  }

  private hasActive(targets: ReadonlySet<ToolDefinition>): boolean {
    for (const def of targets) {
      if ((this.counts.get(def) ?? 0) > 0) return true;
    }
    return false;
  }

  private checkWaiters(): void {
    for (const waiter of [...this.waiters]) {
      if (!this.hasActive(waiter.targets)) {
        this.waiters.delete(waiter);
        waiter.resolve();
      }
    }
  }
}

function asciiCompare(a: string, b: string): number {
  return a < b ? -1 : a > b ? 1 : 0;
}

function validateDomainToolBasics(raw: unknown): ToolDefinition {
  if (!isJsonObject(raw)) throw new ServiceError('invalid-tool', 400);
  if (typeof raw.name !== 'string' || !TOOL_NAME.test(raw.name)) {
    throw new ServiceError('invalid-tool', 400, { field: 'name' });
  }
  if (RESERVED_TOOL_NAMES.includes(raw.name)) {
    throw new ServiceError('reserved-tool-name', 400, { tool: raw.name });
  }
  if (typeof raw.description !== 'string' || raw.description.length === 0) {
    throw new ServiceError('invalid-tool', 400, { tool: raw.name, field: 'description' });
  }
  if (!isJsonObject(raw.parameters) || raw.parameters.type !== 'object') {
    throw new ServiceError('invalid-tool', 400, { tool: raw.name, field: 'parameters' });
  }
  if (typeof raw.execute !== 'function') {
    throw new ServiceError('invalid-tool', 400, { tool: raw.name, field: 'execute' });
  }
  if (raw.kind !== undefined && (typeof raw.kind !== 'string' || !TOOL_KIND.test(raw.kind))) {
    throw new ServiceError('invalid-tool', 400, { tool: raw.name, field: 'kind' });
  }
  if (raw.group !== undefined && (typeof raw.group !== 'string' || !TOOL_GROUP.test(raw.group))) {
    throw new ServiceError('invalid-tool', 400, { tool: raw.name, field: 'group' });
  }
  if (raw.delivery !== undefined && raw.delivery !== 'eager' && raw.delivery !== 'deferred') {
    throw new ServiceError('invalid-tool', 400, { tool: raw.name, field: 'delivery' });
  }
  if (raw.system !== undefined) {
    throw new ServiceError('invalid-tool', 400, { tool: raw.name, field: 'system' });
  }
  return raw as unknown as ToolDefinition;
}

function normalizeToolGroup(groupId: string, spec: unknown): ToolGroupSnapshot {
  if (!TOOL_GROUP.test(groupId) || groupId === DEFAULT_TOOL_GROUP) {
    throw new ServiceError('invalid-tool', 400, { group: groupId, reason: 'invalid-tool-group' });
  }
  if (!isJsonObject(spec)) {
    throw new ServiceError('invalid-tool', 400, { group: groupId });
  }
  onlyKeys(spec, ['tools', 'kind', 'delivery', 'enabled'], 'invalid-tool');
  if (!Array.isArray(spec.tools)) {
    throw new ServiceError('invalid-tool', 400, { group: groupId, field: 'tools' });
  }
  if (spec.kind !== undefined && (typeof spec.kind !== 'string' || !TOOL_KIND.test(spec.kind))) {
    throw new ServiceError('invalid-tool', 400, { group: groupId, field: 'kind' });
  }
  if (spec.delivery !== undefined && spec.delivery !== 'eager' && spec.delivery !== 'deferred') {
    throw new ServiceError('invalid-tool', 400, { group: groupId, field: 'delivery' });
  }
  if (spec.enabled !== undefined && typeof spec.enabled !== 'boolean') {
    throw new ServiceError('invalid-tool', 400, { group: groupId, field: 'enabled' });
  }

  const checkedTools: ToolDefinition[] = [];
  for (const item of spec.tools) {
    const tool = validateDomainToolBasics(item);
    if (tool.group !== undefined && tool.group !== groupId) {
      throw new ServiceError('invalid-tool', 400, {
        tool: tool.name,
        group: tool.group,
        expectedGroup: groupId,
      });
    }
    checkedTools.push(tool);
  }

  // Group kind unique inference rule (design.md §2.2):
  let groupKind: string;
  if (typeof spec.kind === 'string') {
    groupKind = spec.kind;
    for (const tool of checkedTools) {
      if (tool.kind !== undefined && tool.kind !== groupKind) {
        throw new ServiceError('invalid-tool', 400, {
          group: groupId,
          tool: tool.name,
          kind: tool.kind,
          groupKind,
        });
      }
    }
  } else {
    const explicitKinds = new Set<string>();
    for (const tool of checkedTools) {
      if (tool.kind !== undefined) explicitKinds.add(tool.kind);
    }
    if (explicitKinds.size === 0) {
      groupKind = DEFAULT_TOOL_KIND;
    } else if (explicitKinds.size === 1) {
      groupKind = [...explicitKinds][0]!;
    } else {
      throw new ServiceError('invalid-tool', 400, {
        group: groupId,
        kinds: [...explicitKinds].sort(asciiCompare),
        reason: 'mixed-tool-group-kinds',
      });
    }
  }

  const toolsMap = new Map<string, ToolDefinition>();
  for (const tool of checkedTools) {
    if (toolsMap.has(tool.name)) {
      throw new ServiceError('tool-name-conflict', 409, {
        tool: tool.name,
        existingGroup: groupId,
        incomingGroup: groupId,
      });
    }
    const normalized: ToolDefinition = {
      ...tool,
      kind: tool.kind ?? groupKind,
      group: groupId,
    };
    toolsMap.set(normalized.name, normalized);
  }

  return {
    groupId,
    kind: groupKind,
    ...(spec.delivery === undefined ? {} : { delivery: spec.delivery }),
    enabled: spec.enabled ?? true,
    tools: toolsMap,
  };
}

/** Validate and build a complete immutable `HostSurfaceSnapshot`.
 *  Enforces strict core (`'default'`) vs dynamic (`toolGroups`) partition, reserved names,
 *  cross-group name uniqueness (`409 tool-name-conflict`), and profile core-tool references. */
export function buildHostSurfaceSnapshot(params: {
  readonly generation: number;
  readonly providers: readonly Provider[];
  readonly profiles: readonly ProfileDefinition[];
  readonly defaultProfileId?: string;
  readonly startupMcpTools: readonly ToolDefinition[];
  readonly staticRegisteredTools: readonly ToolDefinition[];
  readonly existingToolGroups?: ReadonlyMap<string, ToolGroupSnapshot>;
  readonly toolGroupPatch?: Readonly<Record<string, ToolGroupUpdate | null>>;
  readonly workspaceInstructions?: string;
  readonly replacedCoreTools?: boolean;
}): HostSurfaceSnapshot {
  if (!Array.isArray(params.providers) || params.providers.length === 0) {
    throw new ServiceError('invalid-server-config', 400, { field: 'providers' });
  }
  if (!Array.isArray(params.profiles) || params.profiles.length === 0) {
    throw new ServiceError('invalid-server-config', 400, { field: 'profiles' });
  }
  if (params.workspaceInstructions !== undefined && typeof params.workspaceInstructions !== 'string') {
    throw new ServiceError('invalid-server-config', 400, { field: 'workspaceInstructions' });
  }

  // 1. Validate providers & build model catalog
  const validatedProviders: Provider[] = [];
  const providerIds = new Set<string>();
  for (const provider of params.providers) {
    const clean = validateProvider(provider);
    if (providerIds.has(clean.id)) throw new ServiceError('duplicate-provider', 400, { id: clean.id });
    providerIds.add(clean.id);
    validatedProviders.push(clean);
  }
  const modelCatalog = buildModelCatalog(validatedProviders);

  // 2. Validate profiles, models, delegation targets, and toolPool patterns
  const profileMap = new Map<string, ProfileDefinition>();
  for (const profile of params.profiles) {
    if (profile === null || typeof profile !== 'object' || Array.isArray(profile) || typeof profile.id !== 'string' || profile.id === '') {
      throw new ServiceError('invalid-profile', 400);
    }
    if (profileMap.has(profile.id)) {
      throw new ServiceError('duplicate-profile', 400, { profileId: profile.id });
    }
    if (profile.toolPool !== undefined) {
      validateProfileToolPool(profile.toolPool);
    }
    if (!modelCatalog.has(profile.models.default)) {
      throw new ServiceError('invalid-model', 400, { profileId: profile.id, model: profile.models.default });
    }
    for (const allowedModel of profile.models.allowed ?? []) {
      if (!modelCatalog.has(allowedModel)) {
        throw new ServiceError('invalid-model', 400, { profileId: profile.id, model: allowedModel });
      }
    }
    if (profile.context?.compaction?.model !== undefined && !modelCatalog.has(profile.context.compaction.model)) {
      throw new ServiceError('invalid-model', 400, { profileId: profile.id, model: profile.context.compaction.model });
    }
    profileMap.set(profile.id, profile);
  }
  for (const profile of profileMap.values()) {
    for (const targetId of profile.delegation?.allowedProfiles ?? []) {
      if (!profileMap.has(targetId)) {
        throw new ServiceError('profile-not-found', 400, { profileId: targetId });
      }
    }
  }
  const defaultProfileId = params.defaultProfileId ?? params.profiles[0]!.id;
  if (!profileMap.has(defaultProfileId)) {
    throw new ServiceError('profile-not-found', 400, { profileId: defaultProfileId });
  }

  // 3. Validate & build core tools (`startupMcpTools ∪ staticRegisteredTools`, strictly group === 'default')
  const coreTools = new Map<string, ToolDefinition>();
  const normalizedStartupMcp: ToolDefinition[] = [];
  for (const rawTool of params.startupMcpTools) {
    const tool = validateDomainToolBasics(rawTool);
    if (tool.group !== undefined && tool.group !== DEFAULT_TOOL_GROUP) {
      throw new ServiceError('invalid-tool', 400, { tool: tool.name, group: tool.group, expectedGroup: DEFAULT_TOOL_GROUP });
    }
    if (coreTools.has(tool.name)) {
      throw new ServiceError('tool-name-conflict', 409, {
        tool: tool.name,
        existingGroup: DEFAULT_TOOL_GROUP,
        incomingGroup: DEFAULT_TOOL_GROUP,
      });
    }
    const resolvedKind = tool.kind ?? 'mcp';
    const normalized: ToolDefinition =
      tool.kind === resolvedKind && tool.group === DEFAULT_TOOL_GROUP
        ? tool
        : { ...tool, kind: resolvedKind, group: DEFAULT_TOOL_GROUP };
    normalizedStartupMcp.push(normalized);
    coreTools.set(normalized.name, normalized);
  }

  const normalizedStatic: ToolDefinition[] = [];
  for (const rawTool of params.staticRegisteredTools) {
    const tool = validateDomainToolBasics(rawTool);
    if (tool.group !== undefined && tool.group !== DEFAULT_TOOL_GROUP) {
      throw new ServiceError('invalid-tool', 400, {
        tool: tool.name,
        group: tool.group,
        expectedGroup: DEFAULT_TOOL_GROUP,
      });
    }
    if (coreTools.has(tool.name)) {
      throw new ServiceError('tool-name-conflict', 409, {
        tool: tool.name,
        existingGroup: DEFAULT_TOOL_GROUP,
        incomingGroup: DEFAULT_TOOL_GROUP,
      });
    }
    const resolvedKind = tool.kind ?? DEFAULT_TOOL_KIND;
    const normalized: ToolDefinition =
      tool.kind === resolvedKind && tool.group === DEFAULT_TOOL_GROUP
        ? tool
        : { ...tool, kind: resolvedKind, group: DEFAULT_TOOL_GROUP };
    normalizedStatic.push(normalized);
    coreTools.set(normalized.name, normalized);
  }

  // 4. Merge & validate dynamic `toolGroups` (keys !== 'default')
  const toolGroups = new Map<string, ToolGroupSnapshot>();
  if (params.existingToolGroups !== undefined) {
    for (const [gid, snap] of params.existingToolGroups) {
      toolGroups.set(gid, snap);
    }
  }
  const incomingGroups = new Set<string>();
  if (params.toolGroupPatch !== undefined) {
    if (!isJsonObject(params.toolGroupPatch)) {
      throw new ServiceError('invalid-tool', 400, { field: 'toolGroups' });
    }
    for (const [groupId, spec] of Object.entries(params.toolGroupPatch)) {
      if (!TOOL_GROUP.test(groupId) || groupId === DEFAULT_TOOL_GROUP) {
        throw new ServiceError('invalid-tool', 400, { group: groupId, reason: 'invalid-tool-group' });
      }
      if (spec === null) {
        toolGroups.delete(groupId);
      } else {
        toolGroups.set(groupId, normalizeToolGroup(groupId, spec));
        incomingGroups.add(groupId);
      }
    }
  }

  // 5. Cross-group global uniqueness check -> `409 tool-name-conflict`
  const allTools = new Map<string, ToolDefinition>();
  const ownerGroupOf = new Map<string, string>();

  // Register untouched existing dynamic groups first when `registeredTools` was replaced so
  // `existingGroup` accurately names the untouched dynamic group and `incomingGroup` is `'default'`.
  const sortedGroupIds = [...toolGroups.keys()].sort(asciiCompare);
  if (params.replacedCoreTools === true) {
    for (const gid of sortedGroupIds) {
      if (incomingGroups.has(gid)) continue;
      for (const tool of toolGroups.get(gid)!.tools.values()) {
        allTools.set(tool.name, tool);
        ownerGroupOf.set(tool.name, gid);
      }
    }
    for (const tool of coreTools.values()) {
      const existingGroup = ownerGroupOf.get(tool.name);
      if (existingGroup !== undefined) {
        throw new ServiceError('tool-name-conflict', 409, {
          tool: tool.name,
          existingGroup,
          incomingGroup: DEFAULT_TOOL_GROUP,
        });
      }
      allTools.set(tool.name, tool);
      ownerGroupOf.set(tool.name, DEFAULT_TOOL_GROUP);
    }
    for (const gid of sortedGroupIds) {
      if (!incomingGroups.has(gid)) continue;
      for (const tool of toolGroups.get(gid)!.tools.values()) {
        const existingGroup = ownerGroupOf.get(tool.name);
        if (existingGroup !== undefined) {
          throw new ServiceError('tool-name-conflict', 409, {
            tool: tool.name,
            existingGroup,
            incomingGroup: gid,
          });
        }
        allTools.set(tool.name, tool);
        ownerGroupOf.set(tool.name, gid);
      }
    }
  } else {
    for (const tool of coreTools.values()) {
      allTools.set(tool.name, tool);
      ownerGroupOf.set(tool.name, DEFAULT_TOOL_GROUP);
    }
    // Untouched existing groups before incoming groups so conflict details distinguish existing vs incoming cleanly.
    for (const pass of [false, true]) {
      for (const gid of sortedGroupIds) {
        if (incomingGroups.has(gid) !== pass) continue;
        for (const tool of toolGroups.get(gid)!.tools.values()) {
          const existingGroup = ownerGroupOf.get(tool.name);
          if (existingGroup !== undefined) {
            throw new ServiceError('tool-name-conflict', 409, {
              tool: tool.name,
              existingGroup,
              incomingGroup: gid,
            });
          }
          allTools.set(tool.name, tool);
          ownerGroupOf.set(tool.name, gid);
        }
      }
    }
  }

  // 6. Enforce Profile.tools, Profile.deferredTools, Profile.toolScheduling.serialTools reference ONLY coreTools
  for (const profile of profileMap.values()) {
    for (const toolName of profile.tools) {
      if (!coreTools.has(toolName)) {
        throw new ServiceError('tool-not-registered', 400, { profileId: profile.id, tool: toolName });
      }
    }
    for (const toolName of profile.deferredTools ?? []) {
      if (!coreTools.has(toolName)) {
        throw new ServiceError('tool-not-registered', 400, { profileId: profile.id, tool: toolName });
      }
    }
    for (const toolName of profile.toolScheduling?.serialTools ?? []) {
      if (!coreTools.has(toolName)) {
        throw new ServiceError('tool-not-registered', 400, { profileId: profile.id, tool: toolName });
      }
    }
  }

  return {
    generation: params.generation,
    providers: validatedProviders,
    modelCatalog,
    profiles: profileMap,
    defaultProfileId,
    startupMcpTools: normalizedStartupMcp,
    staticRegisteredTools: normalizedStatic,
    coreTools,
    toolGroups,
    allTools,
    ...(params.workspaceInstructions === undefined ? {} : { workspaceInstructions: params.workspaceInstructions }),
  };
}

function surfaceToolCanonical(tool: ToolDefinition): Record<string, unknown> {
  const bg = declaredToolBackground(tool.background);
  return {
    name: tool.name,
    description: tool.description,
    parameters: tool.parameters,
    kind: tool.kind ?? DEFAULT_TOOL_KIND,
    group: tool.group ?? DEFAULT_TOOL_GROUP,
    ...(tool.delivery === undefined ? {} : { delivery: tool.delivery }),
    ...(tool.usagePrompt === undefined ? {} : { usagePrompt: tool.usagePrompt }),
    replay: tool.replay,
    idempotent: tool.idempotent,
    hasParse: tool.parse !== undefined,
    hasToModel: tool.toModel !== undefined,
    hasToModelParts: tool.toModelParts !== undefined,
    ...(tool.approvalPolicy === undefined
      ? {}
      : { approvalPolicy: typeof tool.approvalPolicy === 'function' ? 'predicate' : tool.approvalPolicy }),
    ...(bg === undefined ? {} : { background: bg }),
  };
}

function surfaceProfileCanonical(profile: ProfileDefinition): Record<string, unknown> {
  return {
    id: profile.id,
    instructions: profile.instructions,
    ...(profile.instructionPresets === undefined ? {} : { instructionPresets: profile.instructionPresets }),
    models: profile.models,
    tools: profile.tools,
    ...(profile.deferredTools === undefined ? {} : { deferredTools: profile.deferredTools }),
    toolPool: {
      mode: profile.toolPool?.mode ?? 'locked',
      groups: [...(profile.toolPool?.groups ?? [])],
      dynamicDelivery: profile.toolPool?.dynamicDelivery ?? 'deferred',
      discovery: profile.toolPool?.discovery ?? 'auto',
    },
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
        : { settlePresetNames: Object.keys(profile.completion.settlePresets).sort(asciiCompare) }),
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
    ...(profile.knowledge === undefined ? {} : { knowledge: profile.knowledge }),
    ...(profile.context === undefined ? {} : { context: profile.context }),
    limits: profile.limits,
  };
}

function surfaceProviderCanonical(provider: Provider): Record<string, unknown> {
  const effectiveType = provider.type ?? 'chat-completions';
  const defaultOutputLimitField = effectiveType === 'openai-responses'
    ? 'max_output_tokens'
    : effectiveType === 'anthropic-messages'
      ? 'max_tokens'
      : 'max_completion_tokens';
  const normalizedEndpoint = provider.endpoint === undefined
    ? undefined
    : {
        ...(provider.endpoint.url === undefined ? {} : { url: provider.endpoint.url }),
        ...(provider.endpoint.query === undefined ? {} : { query: provider.endpoint.query }),
        ...(provider.endpoint.headers === undefined
          ? {}
          : {
              headers: Object.fromEntries(
                Object.entries(provider.endpoint.headers)
                  .map(([k, v]) => [k.toLowerCase(), v])
                  .sort(([a], [b]) => asciiCompare(a, b)),
              ),
            }),
      };
  return {
    id: provider.id,
    type: effectiveType,
    models: provider.models,
    ...(provider.baseUrl === undefined ? {} : { baseUrl: provider.baseUrl }),
    ...(normalizedEndpoint === undefined ? {} : { endpoint: normalizedEndpoint }),
    outputLimitField: provider.outputLimitField ?? defaultOutputLimitField,
    auth: {
      scheme: provider.auth.scheme,
      header: provider.auth.header?.toLowerCase() ?? (provider.auth.scheme === 'bearer' ? 'authorization' : 'x-api-key'),
      credentialRef: provider.auth.credentialRef,
    },
  };
}

/** Pure canonical declaration descriptor of a full `HostSurfaceSnapshot` (excludes executable function identities). */
export function hostSurfaceCanonicalDescriptor(surface: HostSurfaceSnapshot): string {
  const groups = [...surface.toolGroups.values()]
    .sort((a, b) => asciiCompare(a.groupId, b.groupId))
    .map(g => ({
      groupId: g.groupId,
      kind: g.kind,
      ...(g.delivery === undefined ? {} : { delivery: g.delivery }),
      enabled: g.enabled,
      tools: [...g.tools.values()]
        .sort((a, b) => asciiCompare(a.name, b.name))
        .map(surfaceToolCanonical),
    }));
  const core = [...surface.coreTools.values()]
    .sort((a, b) => asciiCompare(a.name, b.name))
    .map(surfaceToolCanonical);
  const profiles = [...surface.profiles.values()]
    .sort((a, b) => asciiCompare(a.id, b.id))
    .map(surfaceProfileCanonical);
  const providers = [...surface.providers]
    .sort((a, b) => asciiCompare(a.id, b.id))
    .map(surfaceProviderCanonical);
  return canonicalJson({
    defaultProfileId: surface.defaultProfileId,
    workspaceInstructions: surface.workspaceInstructions ?? null,
    providers,
    profiles,
    coreTools: core,
    toolGroups: groups,
  });
}

function sameToolCallbacks(a: ToolDefinition, b: ToolDefinition): boolean {
  return (
    a.execute === b.execute
    && a.parse === b.parse
    && a.toModel === b.toModel
    && a.toModelParts === b.toModelParts
    && a.approvalPolicy === b.approvalPolicy
  );
}

function sameProfileCallbacks(a: ProfileDefinition, b: ProfileDefinition): boolean {
  if (a.humanInteraction?.approvalPolicy !== b.humanInteraction?.approvalPolicy) return false;
  if (a.completion.onBeforeSettle !== b.completion.onBeforeSettle) return false;
  const aVal = a.completion.mode !== 'open' ? a.completion.validate : undefined;
  const bVal = b.completion.mode !== 'open' ? b.completion.validate : undefined;
  if (aVal !== bVal) return false;
  const aPresets = a.completion.settlePresets;
  const bPresets = b.completion.settlePresets;
  if (aPresets === undefined && bPresets === undefined) return true;
  if (aPresets === undefined || bPresets === undefined) return false;
  const aKeys = Object.keys(aPresets);
  const bKeys = Object.keys(bPresets);
  if (aKeys.length !== bKeys.length) return false;
  for (const key of aKeys) {
    if (aPresets[key] !== bPresets[key]) return false;
  }
  return true;
}

/** Compare two `HostSurfaceSnapshot`s separating pure canonical declaration equality from callback closure identity. */
export function diffHostSurfaceSnapshots(
  prev: HostSurfaceSnapshot,
  next: HostSurfaceSnapshot,
): {
  readonly declarationsChanged: boolean;
  readonly callbacksChanged: boolean;
  readonly retiredTools: ReadonlySet<ToolDefinition>;
} {
  const declarationsChanged = hostSurfaceCanonicalDescriptor(prev) !== hostSurfaceCanonicalDescriptor(next);

  let callbacksChanged = false;
  if (!declarationsChanged) {
    // Compare all tool & profile executable references using strict `===`.
    if (prev.allTools.size !== next.allTools.size || prev.profiles.size !== next.profiles.size) {
      callbacksChanged = true;
    } else {
      for (const [name, oldTool] of prev.allTools) {
        const newTool = next.allTools.get(name);
        if (newTool === undefined || !sameToolCallbacks(oldTool, newTool)) {
          callbacksChanged = true;
          break;
        }
      }
      if (!callbacksChanged) {
        for (const [pid, oldProfile] of prev.profiles) {
          const newProfile = next.profiles.get(pid);
          if (newProfile === undefined || !sameProfileCallbacks(oldProfile, newProfile)) {
            callbacksChanged = true;
            break;
          }
        }
      }
    }
  }

  const retiredTools = new Set<ToolDefinition>();
  for (const [name, oldTool] of prev.allTools) {
    const newTool = next.allTools.get(name);
    const oldGroup = oldTool.group ?? DEFAULT_TOOL_GROUP;
    const oldEnabled = oldGroup === DEFAULT_TOOL_GROUP ? true : (prev.toolGroups.get(oldGroup)?.enabled ?? true);
    const newGroup = newTool?.group ?? DEFAULT_TOOL_GROUP;
    const newEnabled = newTool === undefined
      ? false
      : newGroup === DEFAULT_TOOL_GROUP
        ? true
        : (next.toolGroups.get(newGroup)?.enabled ?? true);
    if (
      newTool === undefined
      || oldGroup !== newGroup
      || (oldEnabled && !newEnabled)
      || !sameToolCallbacks(oldTool, newTool)
      || toolFingerprint(oldTool) !== toolFingerprint(newTool)
    ) {
      retiredTools.add(oldTool);
    }
  }

  return { declarationsChanged, callbacksChanged, retiredTools };
}

/** Enumerate registered tools from the current `HostSurfaceSnapshot` (`owner: 'system'` returns `[]`). */
export function listServerTools(surface: HostSurfaceSnapshot, filter: ListToolsFilter = {}): ServerToolView[] {
  if (filter.owner === 'system') return [];
  const entries: ServerToolView[] = [];
  const coreList = [...surface.coreTools.values()].sort((a, b) => asciiCompare(a.name, b.name));
  for (const tool of coreList) {
    const kind = tool.kind ?? DEFAULT_TOOL_KIND;
    const group = DEFAULT_TOOL_GROUP;
    if (filter.kind !== undefined && kind !== filter.kind) continue;
    if (filter.group !== undefined && group !== filter.group) continue;
    entries.push({
      name: tool.name,
      owner: 'registered',
      kind,
      group,
      delivery: tool.delivery ?? 'eager',
      enabled: true,
      description: tool.description,
      fingerprint: toolFingerprint(tool),
    });
  }
  const sortedGroups = [...surface.toolGroups.values()].sort((a, b) => asciiCompare(a.groupId, b.groupId));
  for (const groupSnap of sortedGroups) {
    if (filter.group !== undefined && groupSnap.groupId !== filter.group) continue;
    const groupTools = [...groupSnap.tools.values()].sort((a, b) => asciiCompare(a.name, b.name));
    for (const tool of groupTools) {
      const kind = tool.kind ?? groupSnap.kind;
      if (filter.kind !== undefined && kind !== filter.kind) continue;
      entries.push({
        name: tool.name,
        owner: 'registered',
        kind,
        group: groupSnap.groupId,
        delivery: tool.delivery ?? groupSnap.delivery ?? 'deferred',
        enabled: groupSnap.enabled,
        description: tool.description,
        fingerprint: toolFingerprint(tool),
      });
    }
  }
  return clone(entries);
}
