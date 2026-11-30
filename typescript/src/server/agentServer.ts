/** AgentServer entrypoint: declarative Profiles, Providers, Tools, MCP sources, and Session lifecycle (zero IAM). */
import { existsSync, mkdirSync, readdirSync, rmSync } from 'node:fs';
import { join } from 'node:path';
import { convertFace, type McpToolSource } from '../definitions/mcpTool.js';
import type { ProfileDefinition } from '../definitions/profile.js';
import { validateProvider, type Provider } from '../definitions/provider.js';
import type { ToolDefinition } from '../definitions/tool.js';
import { ServiceError } from '../errors/serviceError.js';
import { defaultProtocol } from '../llm/defaultProtocol.js';
import type { ProviderProtocol } from '../llm/types.js';
import { CONVERSATION_PREFIX, parseConversationRecord, ROOT_CONVERSATION_ID } from '../records/conversation.js';
import { Journal } from '../storage/journal.js';
import { VolumeLock } from '../storage/lock.js';
import { newRef } from '../util/ids.js';
import { isJsonObject } from '../util/json.js';
import { buildModelCatalog, type ModelBinding } from '../core/model/selection.js';
import { removeSkillSnapshot } from '../core/model/skillCatalog.js';
import { buildRegistry } from '../core/tool/registry.js';
import type { InteractionHook } from '../session/interactions.js';
import type { TopologyPolicy } from '../session/registry.js';
import { Session, type ResolveCredential } from '../session/session.js';
import { implementationHash, sessionImplementationDescriptor } from './implementation.js';

export type AgentServerOptions = {
  readonly dataDir: string;
  readonly profiles: readonly ProfileDefinition[];
  readonly providers: readonly Provider[];
  readonly registeredTools?: readonly ToolDefinition[];
  readonly mcpSources?: readonly McpToolSource[];
  readonly resolveCredential: ResolveCredential;
  readonly protocol?: ProviderProtocol;
  readonly workspaceInstructions?: string;
  readonly onInteraction?: InteractionHook;
  readonly topologyPolicy?: TopologyPolicy;
  readonly defaultProfileId?: string;
};

export type CreateSessionOptions = {
  readonly sessionId?: string;
  readonly profileId?: string;
  readonly metadata?: Record<string, unknown>;
  readonly maxSessionTokens?: number | null;
};

export type AgentServer = {
  createSession(options?: CreateSessionOptions): Promise<Session>;
  openSession(sessionId: string): Promise<Session>;
  deleteSession(sessionId: string): Promise<void>;
  listSessions(): string[];
  profiles(): readonly ProfileDefinition[];
  close(): Promise<void>;
};

const SESSION_ID_SHAPE = /^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$/;

/** Create a Solaris AgentServer holding an exclusive volume lock over `dataDir`. */
export async function createAgentServer(options: AgentServerOptions): Promise<AgentServer> {
  if (!isJsonObject(options)) throw new ServiceError('invalid-server-config', 400);
  if (typeof options.dataDir !== 'string' || options.dataDir.trim().length === 0) {
    throw new ServiceError('invalid-server-config', 400, { field: 'dataDir' });
  }
  if (!Array.isArray(options.profiles) || options.profiles.length === 0) {
    throw new ServiceError('invalid-server-config', 400, { field: 'profiles' });
  }
  if (!Array.isArray(options.providers) || options.providers.length === 0) {
    throw new ServiceError('invalid-server-config', 400, { field: 'providers' });
  }
  if (typeof options.resolveCredential !== 'function') {
    throw new ServiceError('invalid-server-config', 400, { field: 'resolveCredential' });
  }

  // Validate providers & build model catalog
  const validatedProviders: Provider[] = [];
  const providerIds = new Set<string>();
  for (const provider of options.providers) {
    const clean = validateProvider(provider);
    if (providerIds.has(clean.id)) throw new ServiceError('duplicate-provider', 400, { id: clean.id });
    providerIds.add(clean.id);
    validatedProviders.push(clean);
  }
  const modelCatalog: Map<string, ModelBinding> = buildModelCatalog(validatedProviders);

  // Build domain tool registry (local + optional MCP sources)
  const allTools: ToolDefinition[] = [...(options.registeredTools ?? [])];
  const mcpSources = [...(options.mcpSources ?? [])];
  for (const source of mcpSources) {
    const conn = await source.connect();
    allTools.push(...convertFace(conn, source));
  }
  const registry = buildRegistry(allTools);

  // Validate profile uniqueness, model references, and tool references
  const profileMap = new Map<string, ProfileDefinition>();
  for (const profile of options.profiles) {
    if (profileMap.has(profile.id)) {
      throw new ServiceError('duplicate-profile', 400, { profileId: profile.id });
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
    for (const toolName of profile.tools) {
      if (!registry.has(toolName)) {
        throw new ServiceError('tool-not-registered', 400, { profileId: profile.id, tool: toolName });
      }
    }
    profileMap.set(profile.id, profile);
  }

  // Validate delegation allowedProfiles references
  for (const profile of profileMap.values()) {
    for (const targetId of profile.delegation?.allowedProfiles ?? []) {
      if (!profileMap.has(targetId)) {
        throw new ServiceError('profile-not-found', 400, { profileId: targetId });
      }
    }
  }

  const defaultProfileId = options.defaultProfileId ?? options.profiles[0]!.id;
  if (!profileMap.has(defaultProfileId)) {
    throw new ServiceError('profile-not-found', 400, { profileId: defaultProfileId });
  }

  const availableHashFor = (seedProfileIds: string | Iterable<string>): string => {
    const descriptor = sessionImplementationDescriptor(
      seedProfileIds,
      profileMap,
      validatedProviders,
      registry,
      options.workspaceInstructions,
    );
    return implementationHash(descriptor);
  };

  const lock = new VolumeLock(options.dataDir);
  const sessionsDir = join(options.dataDir, 'sessions');
  mkdirSync(sessionsDir, { recursive: true });

  const openSessions = new Map<string, Session>();
  let serverClosed = false;

  const sessionPath = (sessionId: string): string => join(sessionsDir, `${sessionId}.jsonl`);

  const assertOpen = (): void => {
    if (serverClosed) throw new ServiceError('server-closed', 503);
  };

  return {
    async createSession(createOpts: CreateSessionOptions = {}): Promise<Session> {
      assertOpen();
      const sessionId = createOpts.sessionId ?? newRef();
      if (!SESSION_ID_SHAPE.test(sessionId)) {
        throw new ServiceError('invalid-session-id', 400, { sessionId });
      }
      const profileId = createOpts.profileId ?? defaultProfileId;
      if (!profileMap.has(profileId)) {
        throw new ServiceError('profile-not-found', 404, { profileId });
      }
      const path = sessionPath(sessionId);
      if (openSessions.has(sessionId) || existsSync(path)) {
        throw new ServiceError('session-already-exists', 409, { sessionId });
      }
      const availableHash = availableHashFor(profileId);
      const journal = new Journal(path);
      try {
        const session = Session.create(
          {
            sessionId,
            journal,
            profiles: profileMap,
            providers: validatedProviders,
            modelCatalog,
            registry,
            protocol: options.protocol ?? defaultProtocol,
            resolveCredential: options.resolveCredential,
            availableHash,
            computeAvailableHash: profileIds => availableHashFor(profileIds),
            workspaceInstructions: options.workspaceInstructions,
            onInteraction: options.onInteraction,
            topologyPolicy: options.topologyPolicy,
            onClose: () => {
              openSessions.delete(sessionId);
            },
          },
          {
            profileId,
            metadata: createOpts.metadata,
            maxSessionTokens: createOpts.maxSessionTokens,
          },
        );
        openSessions.set(sessionId, session);
        return session;
      } catch (error) {
        journal.close();
        throw error;
      }
    },

    async openSession(sessionId: string): Promise<Session> {
      assertOpen();
      if (!SESSION_ID_SHAPE.test(sessionId)) {
        throw new ServiceError('invalid-session-id', 400, { sessionId });
      }
      const existing = openSessions.get(sessionId);
      if (existing !== undefined) return existing;
      const path = sessionPath(sessionId);
      if (!existsSync(path)) {
        throw new ServiceError('session-not-found', 404, { sessionId });
      }
      const journal = new Journal(path);
      try {
        const persistedProfileIds = new Set<string>();
        for (const [key, val] of journal.records) {
          if (!key.startsWith(CONVERSATION_PREFIX) || !isJsonObject(val)) continue;
          const cid = key.slice(CONVERSATION_PREFIX.length);
          persistedProfileIds.add(parseConversationRecord(cid, val).profileKey);
        }
        if (persistedProfileIds.size === 0) persistedProfileIds.add(defaultProfileId);
        const availableHash = availableHashFor(persistedProfileIds);
        const session = new Session({
          sessionId,
          journal,
          profiles: profileMap,
          providers: validatedProviders,
          modelCatalog,
          registry,
          protocol: options.protocol ?? defaultProtocol,
          resolveCredential: options.resolveCredential,
          availableHash,
          computeAvailableHash: profileIds => availableHashFor(profileIds),
          workspaceInstructions: options.workspaceInstructions,
          onInteraction: options.onInteraction,
          topologyPolicy: options.topologyPolicy,
          onClose: () => {
            openSessions.delete(sessionId);
          },
        });
        openSessions.set(sessionId, session);
        return session;
      } catch (error) {
        journal.close();
        throw error;
      }
    },

    async deleteSession(sessionId: string): Promise<void> {
      assertOpen();
      if (!SESSION_ID_SHAPE.test(sessionId)) {
        throw new ServiceError('invalid-session-id', 400, { sessionId });
      }
      const path = sessionPath(sessionId);
      const existing = openSessions.get(sessionId);
      if (existing !== undefined) {
        if (existing.hasActiveWork()) {
          throw new ServiceError('session-busy', 409, { sessionId });
        }
        await existing.close();
      } else if (!existsSync(path)) {
        throw new ServiceError('session-not-found', 404, { sessionId });
      }
      rmSync(path, { force: true });
      rmSync(join(sessionsDir, sessionId), { recursive: true, force: true });
      rmSync(join(sessionsDir, `${sessionId}.artifacts`), { recursive: true, force: true });
      rmSync(join(sessionsDir, `${sessionId}.index`), { recursive: true, force: true });
      removeSkillSnapshot(path);
    },

    listSessions(): string[] {
      assertOpen();
      if (!existsSync(sessionsDir)) return [];
      return readdirSync(sessionsDir)
        .filter(name => name.endsWith('.jsonl'))
        .map(name => name.slice(0, -'.jsonl'.length))
        .sort();
    },

    profiles(): readonly ProfileDefinition[] {
      return [...profileMap.values()];
    },

    async close(): Promise<void> {
      if (serverClosed) return;
      serverClosed = true;
      for (const session of [...openSessions.values()]) {
        await session.close().catch(() => undefined);
      }
      openSessions.clear();
      for (const source of mcpSources) {
        await source.connection?.client.close().catch(() => undefined);
      }
      lock.close();
    },
  };
}
