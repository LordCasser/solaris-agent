/** AgentServer entrypoint: declarative Profiles, Providers, Tools, MCP sources, and Session lifecycle (zero IAM). */
import {
  closeSync,
  copyFileSync,
  existsSync,
  fsyncSync,
  linkSync,
  mkdirSync,
  openSync,
  readdirSync,
  readFileSync,
  renameSync,
  rmSync,
  writeSync,
} from 'node:fs';
import { join } from 'node:path';
import { convertFace, type McpToolSource } from '../definitions/mcpTool.js';
import type { ProfileDefinition } from '../definitions/profile.js';
import { validateProvider, type Provider } from '../definitions/provider.js';
import type { ToolDefinition } from '../definitions/tool.js';
import { ServiceError } from '../errors/serviceError.js';
import { defaultProtocol } from '../llm/defaultProtocol.js';
import type { ProviderProtocol } from '../llm/types.js';
import {
  CONVERSATION_PREFIX,
  CONV_PREFIX,
  parseConversationRecord,
  parseTurnKey,
  ROOT_CONVERSATION_ID,
  SESSION_META_KEY,
  SIDEBAND_PREFIX,
  validateConversationMetadata,
} from '../records/conversation.js';
import { INTERACTION_PREFIX } from '../records/interaction.js';
import type { TaskBoardItemInput } from '../records/taskBoard.js';
import {
  BRANCH_PREFIX,
  checkedTimeline,
  CURRENT_KEY,
  NODE_PREFIX,
  POINT_PREFIX,
  REWIND_PREFIX,
  visible,
  type VisibleRange,
} from '../records/timeline.js';
import { Journal, MAX_RECORD_BYTES } from '../storage/journal.js';
import { VolumeLock } from '../storage/lock.js';
import { newRef } from '../util/ids.js';
import { clone, isJsonObject, onlyKeys, persistableReplacer } from '../util/json.js';
import { buildModelCatalog, type ModelBinding } from '../core/model/selection.js';
import { removeSkillSnapshot } from '../core/model/skillCatalog.js';
import { buildRegistry } from '../core/tool/registry.js';
import type { InteractionHook } from '../session/interactions.js';
import type { TopologyPolicy } from '../session/registry.js';
import {
  Session,
  type ResolveCredential,
  type ResolveSpawnMetadata,
  type ResolveSpawnMetadataContext,
} from '../session/session.js';
import { pointReady } from '../session/timelineCommit.js';
import { implementationHash, sessionImplementationDescriptor } from './implementation.js';

export type { ResolveSpawnMetadata, ResolveSpawnMetadataContext };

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
  readonly resolveSpawnMetadata?: ResolveSpawnMetadata;
  readonly topologyPolicy?: TopologyPolicy;
  readonly defaultProfileId?: string;
};

export type CreateSessionOptions = {
  readonly sessionId?: string;
  readonly profileId?: string;
  readonly metadata?: Record<string, unknown>;
  readonly initialTasks?: readonly TaskBoardItemInput[];
  readonly maxSessionTokens?: number | null;
};

export type ForkSessionOptions = {
  readonly pointId?: string;
  readonly newSessionId?: string;
  readonly metadata?: Record<string, unknown>;
};

export type AgentServer = {
  createSession(options?: CreateSessionOptions): Promise<Session>;
  openSession(sessionId: string): Promise<Session>;
  forkSession(sourceSessionId: string, options?: ForkSessionOptions): Promise<Session>;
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
  if (options.resolveSpawnMetadata !== undefined && typeof options.resolveSpawnMetadata !== 'function') {
    throw new ServiceError('invalid-server-config', 400, { field: 'resolveSpawnMetadata' });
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

  const server: AgentServer = {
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
            resolveSpawnMetadata: options.resolveSpawnMetadata,
            topologyPolicy: options.topologyPolicy,
            onClose: () => {
              openSessions.delete(sessionId);
            },
          },
          {
            profileId,
            metadata: createOpts.metadata,
            initialTasks: createOpts.initialTasks,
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
          resolveSpawnMetadata: options.resolveSpawnMetadata,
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

    async forkSession(sourceSessionId: string, forkOpts: ForkSessionOptions = {}): Promise<Session> {
      assertOpen();
      if (!SESSION_ID_SHAPE.test(sourceSessionId)) {
        throw new ServiceError('invalid-session-id', 400, { sessionId: sourceSessionId });
      }
      if (!isJsonObject(forkOpts)) {
        throw new ServiceError('invalid-input', 400);
      }
      onlyKeys(forkOpts, ['pointId', 'newSessionId', 'metadata'], 'invalid-input');
      if (forkOpts.pointId !== undefined && (typeof forkOpts.pointId !== 'string' || forkOpts.pointId.trim().length === 0)) {
        throw new ServiceError('invalid-input', 400, { field: 'pointId' });
      }
      const newSessionId = forkOpts.newSessionId ?? newRef();
      if (!SESSION_ID_SHAPE.test(newSessionId)) {
        throw new ServiceError('invalid-session-id', 400, { sessionId: newSessionId });
      }
      const sourcePath = sessionPath(sourceSessionId);
      const existingSource = openSessions.get(sourceSessionId);
      if (existingSource === undefined && !existsSync(sourcePath)) {
        throw new ServiceError('session-not-found', 404, { sessionId: sourceSessionId });
      }
      const destPath = sessionPath(newSessionId);
      if (openSessions.has(newSessionId) || existsSync(destPath)) {
        throw new ServiceError('session-already-exists', 409, { sessionId: newSessionId });
      }
      const cleanMetadata = validateConversationMetadata(forkOpts.metadata);

      const resolveVisibleForNode = (
        timeline: ReturnType<typeof checkedTimeline>,
        nodeId: string,
      ): ReturnType<typeof visible> => {
        const cur = timeline.current === null ? null : visible(timeline, timeline.current.branchId, nodeId);
        if (cur !== null) return cur;
        for (const br of timeline.branches.values()) {
          const found = visible(timeline, br.branchId, nodeId);
          if (found !== null) return found;
        }
        return null;
      };

      let targetSeq: number;
      let cutRange: VisibleRange | null;

      if (existingSource !== undefined) {
        const timeline = checkedTimeline(existingSource.journal.records);
        if (forkOpts.pointId === undefined) {
          const range = visible(timeline);
          const snap = range?.seqs === null || range === null
            ? existingSource.journal.records
            : existingSource.journal.snapshot({ seqs: range.seqs });
          if (existingSource.hasActiveWork() || !pointReady(snap)) {
            throw new ServiceError('session-busy', 409, { sessionId: sourceSessionId });
          }
          targetSeq = range?.untilSeq ?? existingSource.journal.seq;
          cutRange = range;
        } else {
          const point = timeline.points.get(forkOpts.pointId);
          if (point === undefined) {
            throw new ServiceError('safe-point-not-found', 404, { pointId: forkOpts.pointId });
          }
          const targetNode = timeline.nodes.get(point.nodeId);
          if (targetNode === undefined) throw new ServiceError('corrupt-session', 503);
          const resolved = resolveVisibleForNode(timeline, point.nodeId);
          if (resolved === null) {
            throw new ServiceError('safe-point-not-found', 404, { pointId: forkOpts.pointId });
          }
          targetSeq = targetNode.seq;
          cutRange = resolved;
        }
      } else {
        const tempJournal = new Journal(sourcePath);
        try {
          const timeline = checkedTimeline(tempJournal.records);
          if (forkOpts.pointId === undefined) {
            const range = visible(timeline);
            const snap = range?.seqs === null || range === null
              ? tempJournal.records
              : tempJournal.snapshot({ seqs: range.seqs });
            if (!pointReady(snap)) {
              throw new ServiceError('session-busy', 409, { sessionId: sourceSessionId });
            }
            targetSeq = range?.untilSeq ?? tempJournal.seq;
            cutRange = range;
          } else {
            const point = timeline.points.get(forkOpts.pointId);
            if (point === undefined) {
              throw new ServiceError('safe-point-not-found', 404, { pointId: forkOpts.pointId });
            }
            const targetNode = timeline.nodes.get(point.nodeId);
            if (targetNode === undefined) throw new ServiceError('corrupt-session', 503);
            const resolved = resolveVisibleForNode(timeline, point.nodeId);
            if (resolved === null) {
              throw new ServiceError('safe-point-not-found', 404, { pointId: forkOpts.pointId });
            }
            targetSeq = targetNode.seq;
            cutRange = resolved;
          }
        } finally {
          tempJournal.close();
        }
      }

      if (!Number.isSafeInteger(targetSeq) || targetSeq < 1) {
        throw new ServiceError('corrupt-session', 503);
      }

      const visibleSeqs = cutRange?.seqs ?? null;
      const rawText = readFileSync(sourcePath, 'utf8');
      const rawLines = rawText.split('\n').filter(line => line.length > 0);
      if (rawLines.length < targetSeq) {
        throw new ServiceError('corrupt-session', 503);
      }
      const prefixRows = rawLines.slice(0, targetSeq).map((line, index) => {
        const row = JSON.parse(line) as { version: number; seq: number; changes: Array<{ id: string; value: unknown }> };
        if (row.seq !== index + 1 || !Array.isArray(row.changes)) {
          throw new ServiceError('corrupt-session', 503);
        }
        return row;
      });

      const filteredRows = visibleSeqs === null
        ? prefixRows
        : prefixRows.filter(row => visibleSeqs.has(row.seq));
      if (filteredRows.length === 0) {
        throw new ServiceError('corrupt-session', 503);
      }

      const oldSeqList = filteredRows.map(r => r.seq);
      const seqMap = new Map<number, number>();
      for (let i = 0; i < filteredRows.length; i += 1) {
        seqMap.set(filteredRows[i]!.seq, i + 1);
      }
      const remapSeq = (s: number): number => {
        if (!Number.isSafeInteger(s) || s <= 0) return 0;
        const hit = seqMap.get(s);
        if (hit !== undefined) return hit;
        let mapped = 1;
        for (let i = 0; i < oldSeqList.length; i += 1) {
          if (oldSeqList[i]! <= s) mapped = i + 1;
          else break;
        }
        return mapped;
      };

      const forkBranchId = cutRange?.branchId ?? newRef();
      const visibleNodeSet = cutRange !== null && cutRange.nodes.length > 0 ? new Set(cutRange.nodes) : null;
      const rootNodeId = cutRange?.nodes[0];

      let rootConversationId = ROOT_CONVERSATION_ID;
      for (const ch of filteredRows[0]!.changes) {
        if (ch.id === SESSION_META_KEY && isJsonObject(ch.value) && typeof ch.value.rootConversationId === 'string') {
          rootConversationId = ch.value.rootConversationId;
        }
      }
      const rootConvKey = `${CONVERSATION_PREFIX}${rootConversationId}`;

      let lastVisibleMetaNewSeq = 1;
      let lastVisibleRootConvNewSeq = 1;
      for (let i = 0; i < filteredRows.length; i += 1) {
        const newSeq = i + 1;
        for (const ch of filteredRows[i]!.changes) {
          if (ch.id === SESSION_META_KEY) lastVisibleMetaNewSeq = newSeq;
          if (ch.id === rootConvKey) lastVisibleRootConvNewSeq = newSeq;
        }
      }

      const serializedLines: string[] = [];
      for (let i = 0; i < filteredRows.length; i += 1) {
        const row = filteredRows[i]!;
        const newSeq = i + 1;
        let rowNodeId: string | undefined = cutRange?.nodes[i];
        const rewrittenChanges: Array<{ id: string; value: unknown }> = [];

        for (const ch of row.changes) {
          // Drop stale multi-branch / rewind markers so the forked session opens onto one clean unfrozen branch.
          if (
            ch.id.startsWith(BRANCH_PREFIX)
            || ch.id === CURRENT_KEY
            || ch.id.startsWith(REWIND_PREFIX)
            || ch.id.startsWith('rewind-op:')
          ) {
            continue;
          }
          if (ch.id.startsWith(POINT_PREFIX) && isJsonObject(ch.value)) {
            if (visibleNodeSet !== null && typeof ch.value.nodeId === 'string' && !visibleNodeSet.has(ch.value.nodeId)) {
              continue;
            }
            rewrittenChanges.push(ch);
            continue;
          }
          if (ch.id.startsWith(NODE_PREFIX) && isJsonObject(ch.value)) {
            const nid = typeof ch.value.nodeId === 'string' ? ch.value.nodeId : ch.id.slice(NODE_PREFIX.length);
            rowNodeId = nid;
            rewrittenChanges.push({
              id: ch.id,
              value: {
                ...ch.value,
                seq: newSeq,
                depth: newSeq,
              },
            });
            continue;
          }
          if (ch.id === SESSION_META_KEY && isJsonObject(ch.value)) {
            rewrittenChanges.push({
              id: ch.id,
              value: {
                ...ch.value,
                sessionId: newSessionId,
                ...(cleanMetadata !== undefined && newSeq === lastVisibleMetaNewSeq
                  ? { metadata: clone(cleanMetadata) }
                  : {}),
              },
            });
            continue;
          }
          if (ch.id.startsWith(CONVERSATION_PREFIX) && isJsonObject(ch.value)) {
            rewrittenChanges.push({
              id: ch.id,
              value: {
                ...ch.value,
                activeBranchId: forkBranchId,
                ...(ch.id === rootConvKey && cleanMetadata !== undefined && newSeq === lastVisibleRootConvNewSeq
                  ? { metadata: clone(cleanMetadata) }
                  : {}),
              },
            });
            continue;
          }
          if (ch.id.startsWith(INTERACTION_PREFIX) && isJsonObject(ch.value)) {
            rewrittenChanges.push({
              id: ch.id,
              value: {
                ...ch.value,
                sessionId: newSessionId,
              },
            });
            continue;
          }
          if (ch.id.startsWith(CONV_PREFIX) && ch.id.includes(':compaction:') && isJsonObject(ch.value)) {
            rewrittenChanges.push({
              id: ch.id,
              value: {
                ...ch.value,
                branchId: forkBranchId,
                coveredThroughSeq: remapSeq(Number(ch.value.coveredThroughSeq ?? 1)),
              },
            });
            continue;
          }
          if (ch.id.startsWith(CONV_PREFIX) && ch.id.endsWith(':board') && isJsonObject(ch.value)) {
            rewrittenChanges.push({
              id: ch.id,
              value: {
                ...ch.value,
                lastUpdatedCommitSeq: remapSeq(Number(ch.value.lastUpdatedCommitSeq ?? 0)),
              },
            });
            continue;
          }
          if (parseTurnKey(ch.id) !== null && isJsonObject(ch.value)) {
            rewrittenChanges.push({
              id: ch.id,
              value: {
                ...ch.value,
                branchId: forkBranchId,
              },
            });
            continue;
          }
          if (ch.id.startsWith(SIDEBAND_PREFIX) && isJsonObject(ch.value)) {
            rewrittenChanges.push({
              id: ch.id,
              value: {
                ...ch.value,
                branchId: forkBranchId,
                snapshotSeq: remapSeq(Number(ch.value.snapshotSeq ?? 0)),
              },
            });
            continue;
          }
          if (ch.id.startsWith('request:') && isJsonObject(ch.value) && isJsonObject(ch.value.owner)) {
            rewrittenChanges.push({
              id: ch.id,
              value: {
                ...ch.value,
                owner: {
                  ...ch.value.owner,
                  branchId: forkBranchId,
                },
              },
            });
            continue;
          }
          if (ch.id.startsWith('directive:') && isJsonObject(ch.value) && isJsonObject(ch.value.result)) {
            rewrittenChanges.push({
              id: ch.id,
              value: {
                ...ch.value,
                result: {
                  ...ch.value.result,
                  branchId: forkBranchId,
                },
              },
            });
            continue;
          }
          if (
            ch.id.startsWith('post-event:')
            && isJsonObject(ch.value)
            && isJsonObject(ch.value.result)
            && typeof ch.value.result.commitSeq === 'number'
          ) {
            rewrittenChanges.push({
              id: ch.id,
              value: {
                ...ch.value,
                result: {
                  ...ch.value.result,
                  commitSeq: remapSeq(ch.value.result.commitSeq),
                },
              },
            });
            continue;
          }
          rewrittenChanges.push(ch);
        }

        if (rootNodeId !== undefined && rowNodeId !== undefined) {
          rewrittenChanges.push({
            id: `${BRANCH_PREFIX}${forkBranchId}`,
            value: {
              branchId: forkBranchId,
              head: rowNodeId,
              baseHead: rootNodeId,
              createdSeq: 1,
            },
          });
          rewrittenChanges.push({
            id: CURRENT_KEY,
            value: {
              branchId: forkBranchId,
              head: rowNodeId,
            },
          });
        }

        const encoded = `${JSON.stringify({ version: row.version, seq: newSeq, changes: rewrittenChanges }, persistableReplacer)}\n`;
        if (Buffer.byteLength(encoded, 'utf8') > MAX_RECORD_BYTES) {
          throw new ServiceError('record-too-large', 413);
        }
        serializedLines.push(encoded);
      }

      const fullPayloadText = serializedLines.join('');
      const referencedDigests = new Set<string>(fullPayloadText.match(/[0-9a-f]{64}/g) ?? []);

      const copyReferencedArtifacts = (srcDir: string, dstDir: string): void => {
        if (referencedDigests.size === 0 || !existsSync(srcDir)) return;
        let createdDir = false;
        for (const entry of readdirSync(srcDir, { withFileTypes: true })) {
          if (!entry.isFile() || entry.name.startsWith('.')) continue;
          const dotIdx = entry.name.indexOf('.');
          const stem = dotIdx > 0 ? entry.name.slice(0, dotIdx) : entry.name;
          if (!referencedDigests.has(stem)) continue;
          if (!createdDir) {
            mkdirSync(dstDir, { recursive: true });
            createdDir = true;
          }
          const srcFile = join(srcDir, entry.name);
          const dstFile = join(dstDir, entry.name);
          try {
            linkSync(srcFile, dstFile);
          } catch {
            copyFileSync(srcFile, dstFile);
          }
        }
      };

      const srcSessionSubdir = join(sessionsDir, sourceSessionId, 'artifacts');
      const destSessionRoot = join(sessionsDir, newSessionId);
      const destSessionSubdir = join(destSessionRoot, 'artifacts');
      const srcDotArtifactsDir = join(sessionsDir, `${sourceSessionId}.artifacts`);
      const destDotArtifactsDir = join(sessionsDir, `${newSessionId}.artifacts`);
      const srcSkillsPath = join(sessionsDir, `${sourceSessionId}.skills.json`);
      const destSkillsPath = join(sessionsDir, `${newSessionId}.skills.json`);
      const tempPath = join(sessionsDir, `.fork-${newRef()}.tmp`);

      try {
        copyReferencedArtifacts(srcSessionSubdir, destSessionSubdir);
        copyReferencedArtifacts(srcDotArtifactsDir, destDotArtifactsDir);
        if (existsSync(srcSkillsPath)) {
          copyFileSync(srcSkillsPath, destSkillsPath);
        }

        const payload = Buffer.from(fullPayloadText, 'utf8');
        const fd = openSync(tempPath, 'wx');
        try {
          let offset = 0;
          while (offset < payload.length) {
            offset += writeSync(fd, payload, offset);
          }
          fsyncSync(fd);
        } finally {
          closeSync(fd);
        }
        renameSync(tempPath, destPath);
      } catch (error) {
        rmSync(tempPath, { force: true });
        rmSync(destPath, { force: true });
        rmSync(destSessionRoot, { recursive: true, force: true });
        rmSync(destDotArtifactsDir, { recursive: true, force: true });
        rmSync(destSkillsPath, { force: true });
        throw error;
      }

      return await server.openSession(newSessionId);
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

  return server;
}
