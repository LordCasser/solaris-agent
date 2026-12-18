/** Comprehensive v0.8.0 adversarial verification suite:
 *  - Tool taxonomy (`kind`/`group`/`delivery`), core vs dynamic partition, reserved names, `409 tool-name-conflict`
 *  - Schema v5 & `409 session-schema-unsupported` (`openSession`, cold `forkSession`, unopened `deleteSession`)
 *  - Neutral `ToolPool` (`locked` vs `dynamic`), `Directive(tools | null)`, delegation convergence & `reparent`
 *  - Single `server.updateSurface(patch)`, concurrent upserts, full-branch `surface-in-use`/`model-in-use`,
 *    closure-refresh + `retired` drain, reentrancy guard `409 reentrant-surface-update`, two-phase skill refresh,
 *    sync `BINDING_KEY` advance (never washing cold-opened drift), deleted-profile `rebind` `404`
 *  - 3-layer override stack (`memory > session > server`), 6-state `listTools`, `effectiveDelivery`,
 *    `discovery: 'always'`, 4-segment ordering + pure Journal `commitSeq` order, `background_task` retention
 *  - Layer 7 `<tool_changes>` (budget, XML escape, 2048B truncation, 502 retry ACK, offline restart,
 *    Anthropic double Layer 7 + Extended Thinking + BP3), core turn pinning, 3-point pre-dispatch re-check
 *    (including crash-recovered HITL), `tools_changed` watch events
 *  - `sideband` / `probe` / `compaction` / `SettleProbe` `toolsMode: 'inherit' | 'disabled'` across all 3 wire adapters */
import assert from 'node:assert/strict';
import { existsSync, mkdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import test from 'node:test';
import {
  anthropicMessages,
  chatCompletions,
  createAgentServer,
  defineProfile,
  defineTool,
  intersectGroupPatterns,
  isValidGroupPattern,
  LAYER7_NOTICE_NAMES,
  McpToolSource,
  ModelError,
  openaiResponses,
  RESERVED_TOOL_NAMES,
  ServiceError,
  SESSION_SCHEMA_VERSION,
  type ModelPayload,
  type ModelRequest,
  type Provider,
  type WatchEvent,
} from '../src/index.js';
import {
  buildToolChangesNotice,
  providerRequest,
  type FrozenRequest,
} from '../src/runtime/context/request.js';
import { wireAnthropicMessagesInput } from '../src/llm/anthropicMessages.js';
import { wireOpenaiResponsesInput } from '../src/llm/openaiResponses.js';
import { wireInput } from '../src/llm/protocol.js';
import { CommitMutex, assertNotReentrantForServer } from '../src/surface/concurrency.js';
import { getSessionServerControl, getSessionJournalForInternal } from '../src/session/session.js';
import { DEFAULT_PROVIDER, makeProfile, MockProtocol, tempDataDir } from './fakes.js';

function makeSimpleTool(
  name: string,
  opts: {
    kind?: string;
    group?: string;
    delivery?: 'eager' | 'deferred';
    description?: string;
    usagePrompt?: string;
    approvalPolicy?: 'never' | 'always';
    background?: { foregroundTimeoutMs?: number; maxLifetimeMs?: number; allowDetach?: boolean };
    parse?: (args: unknown) => unknown;
    execute?: (args: unknown, ctx: unknown) => unknown | Promise<unknown>;
  } = {},
) {
  return defineTool({
    name,
    description: opts.description ?? `Tool ${name}`,
    parameters: { type: 'object', properties: { v: { type: 'string' } } },
    ...(opts.kind === undefined ? {} : { kind: opts.kind }),
    ...(opts.group === undefined ? {} : { group: opts.group }),
    ...(opts.delivery === undefined ? {} : { delivery: opts.delivery }),
    ...(opts.usagePrompt === undefined ? {} : { usagePrompt: opts.usagePrompt }),
    ...(opts.approvalPolicy === undefined ? {} : { approvalPolicy: opts.approvalPolicy }),
    ...(opts.background === undefined ? {} : { background: opts.background }),
    ...(opts.parse === undefined ? {} : { parse: opts.parse }),
    execute: opts.execute ?? (args => ({ tool: name, args })),
  });
}

async function waitFor<T>(fn: () => T | undefined | null, timeoutMs = 4000): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const val = fn();
    if (val !== undefined && val !== null) return val;
    await new Promise(r => setTimeout(r, 10));
  }
  throw new Error('waitFor timed out');
}

function countNonSyntheticToolReceiptsSinceLastUser(messages: ModelPayload['messages']): number {
  let lastUserIdx = -1;
  for (let i = messages.length - 1; i >= 0; i -= 1) {
    if (messages[i]!.role === 'user') {
      lastUserIdx = i;
      break;
    }
  }
  let count = 0;
  for (let i = lastUserIdx + 1; i < messages.length; i += 1) {
    const m = messages[i]!;
    if (m.role === 'tool') count += 1;
  }
  return count;
}

// ============================================================================
// 1. Tool Taxonomy, Core vs Dynamic Partition, Reserved Names, Conflict, MCP Preservation
// ============================================================================

test('v0.8.0 P0-1: tool taxonomy, core/dynamic strict partition, kind inference, 409 tool-name-conflict, and startup mcpSources preservation', async t => {
  const dataDir = tempDataDir(t, 'solaris-v080-tax-');

  // Reserved names include `tool_changes_notice`, Layer 7 notice set has both notices
  assert.ok(RESERVED_TOOL_NAMES.includes('tool_changes_notice'));
  assert.deepEqual([...LAYER7_NOTICE_NAMES].sort(), ['task_board_notice', 'tool_changes_notice']);
  assert.throws(
    () => makeSimpleTool('tool_changes_notice'),
    (e: unknown) => e instanceof ServiceError && e.code === 'reserved-tool-name' && e.status === 400,
  );

  // Invalid kind / group / delivery rejected at defineTool
  assert.throws(
    () => makeSimpleTool('bad_kind', { kind: 'UPPER_CASE' }),
    (e: unknown) => e instanceof ServiceError && e.code === 'invalid-tool' && e.status === 400,
  );
  assert.throws(
    () => makeSimpleTool('bad_group', { group: 'has space' }),
    (e: unknown) => e instanceof ServiceError && e.code === 'invalid-tool' && e.status === 400,
  );
  assert.throws(
    () => makeSimpleTool('bad_deliv', { delivery: 'lazy' as 'eager' }),
    (e: unknown) => e instanceof ServiceError && e.code === 'invalid-tool' && e.status === 400,
  );

  // Core registeredTools MUST have group === 'default' (or omitted)
  await assert.rejects(
    createAgentServer({
      dataDir,
      profiles: [makeProfile()],
      providers: [DEFAULT_PROVIDER],
      registeredTools: [makeSimpleTool('core_bad', { group: 'mcp:gh' })],
      resolveCredential: () => 'k',
      protocol: new MockProtocol(),
    }),
    (e: unknown) => e instanceof ServiceError && e.code === 'invalid-tool' && e.status === 400,
  );

  // Dynamic toolGroups MUST NOT use reserved key 'default' or invalid key
  for (const badKey of ['default', 'bad group', '-leading']) {
    await assert.rejects(
      createAgentServer({
        dataDir,
        profiles: [makeProfile()],
        providers: [DEFAULT_PROVIDER],
        toolGroups: { [badKey]: { tools: [makeSimpleTool('t1')] } },
        resolveCredential: () => 'k',
        protocol: new MockProtocol(),
      }),
      (e: unknown) => e instanceof ServiceError && e.code === 'invalid-tool' && e.status === 400,
    );
  }

  // Group kind inference: mixed tool kinds without explicit group kind -> 400 invalid-tool
  await assert.rejects(
    createAgentServer({
      dataDir,
      profiles: [makeProfile()],
      providers: [DEFAULT_PROVIDER],
      toolGroups: {
        'mixed:grp': {
          tools: [
            makeSimpleTool('t_mcp', { kind: 'mcp' }),
            makeSimpleTool('t_plug', { kind: 'plugin' }),
          ],
        },
      },
      resolveCredential: () => 'k',
      protocol: new MockProtocol(),
    }),
    (e: unknown) => e instanceof ServiceError && e.code === 'invalid-tool' && e.status === 400,
  );

  // Profile.tools / deferredTools / serialTools referencing a dynamic group tool -> 400 tool-not-registered
  const dynTool = makeSimpleTool('gh_issue', { kind: 'mcp' });
  const coreTool = makeSimpleTool('core_echo');
  const rawProfileBadDeferred = { ...makeProfile({ tools: ['core_echo'] }), deferredTools: ['gh_issue'] };
  const rawProfileBadSerial = {
    ...makeProfile({ tools: ['core_echo'] }),
    toolScheduling: { maxConcurrentTools: 2, serialTools: ['gh_issue'] },
  };
  for (const badProfile of [
    makeProfile({ tools: ['gh_issue'] }),
    rawProfileBadDeferred,
    rawProfileBadSerial,
  ]) {
    await assert.rejects(
      createAgentServer({
        dataDir,
        profiles: [badProfile],
        providers: [DEFAULT_PROVIDER],
        registeredTools: [coreTool],
        toolGroups: { 'mcp:gh': { tools: [dynTool] } },
        resolveCredential: () => 'k',
        protocol: new MockProtocol(),
      }),
      (e: unknown) => e instanceof ServiceError && e.code === 'tool-not-registered' && e.status === 400,
    );
  }

  // Cross-group & core-vs-group duplicate name -> 409 tool-name-conflict with details
  await assert.rejects(
    createAgentServer({
      dataDir,
      profiles: [makeProfile({ tools: ['core_echo'] })],
      providers: [DEFAULT_PROVIDER],
      registeredTools: [coreTool],
      toolGroups: { 'mcp:gh': { tools: [makeSimpleTool('core_echo', { kind: 'mcp' })] } },
      resolveCredential: () => 'k',
      protocol: new MockProtocol(),
    }),
    (e: unknown) =>
      e instanceof ServiceError
      && e.code === 'tool-name-conflict'
      && e.status === 409
      && (e.details as Record<string, unknown>)?.tool === 'core_echo'
      && (e.details as Record<string, unknown>)?.existingGroup === 'default'
      && (e.details as Record<string, unknown>)?.incomingGroup === 'mcp:gh',
  );

  // Fake startup McpToolSource to verify `kind: 'mcp'` auto-set AND preserved across `updateSurface({ registeredTools })`
  const fakeMcpSource = new McpToolSource(['fake-mcp'], null, 'startmcp_');
  fakeMcpSource.store({
    client: {
      callTool: async () => ({ content: [{ type: 'text', text: 'mcp-ok' }] }),
      close: async () => undefined,
    },
    tools: [
      {
        name: 'ping',
        description: 'Startup MCP ping',
        inputSchema: { type: 'object', properties: {} },
      },
    ],
  } as never);

  const server = await createAgentServer({
    dataDir,
    profiles: [makeProfile({ tools: ['core_echo', 'startmcp_ping'], toolPool: { mode: 'dynamic', groups: ['*'] } })],
    providers: [DEFAULT_PROVIDER],
    registeredTools: [coreTool],
    mcpSources: [fakeMcpSource],
    toolGroups: {
      'mcp:gh': { tools: [makeSimpleTool('gh_pr', { kind: 'mcp' })] }, // auto-infers kind: 'mcp'
      'ext:plain': { tools: [makeSimpleTool('plain_a')], enabled: false }, // auto-infers kind: 'custom'
    },
    resolveCredential: () => 'k',
    protocol: new MockProtocol(),
  });
  t.after(() => server.close());

  // server.listTools: `owner: 'system'` -> []
  assert.deepEqual(server.listTools({ owner: 'system' }), []);
  const allSrv = server.listTools();
  const byName = new Map(allSrv.map(item => [item.name, item]));
  assert.equal(byName.get('core_echo')?.kind, 'custom');
  assert.equal(byName.get('core_echo')?.group, 'default');
  assert.equal(byName.get('core_echo')?.delivery, 'eager');
  assert.equal(byName.get('startmcp_ping')?.kind, 'mcp');
  assert.equal(byName.get('startmcp_ping')?.group, 'default');
  assert.equal(byName.get('gh_pr')?.kind, 'mcp');
  assert.equal(byName.get('gh_pr')?.group, 'mcp:gh');
  assert.equal(byName.get('gh_pr')?.delivery, 'deferred');
  assert.equal(byName.get('gh_pr')?.enabled, true);
  assert.equal(byName.get('plain_a')?.kind, 'custom');
  assert.equal(byName.get('plain_a')?.enabled, false);
  assert.deepEqual(server.listTools({ kind: 'mcp' }).map(x => x.name).sort(), ['gh_pr', 'startmcp_ping']);
  assert.deepEqual(server.listTools({ group: 'mcp:gh' }).map(x => x.name), ['gh_pr']);

  // `updateSurface({ registeredTools })` replaces ONLY static core tools and preserves startup `mcpSources`!
  const coreTool2 = makeSimpleTool('core_v2');
  const res = await server.updateSurface({
    registeredTools: [coreTool2],
    profiles: [makeProfile({ tools: ['core_v2', 'startmcp_ping'], toolPool: { mode: 'dynamic', groups: ['*'] } })],
  });
  assert.equal(res.changed, true);
  assert.equal(res.generation, 2);
  const afterNames = server.listTools({ group: 'default' }).map(x => x.name).sort();
  assert.deepEqual(afterNames, ['core_v2', 'startmcp_ping']);
});

// ============================================================================
// 2. Schema v5 & 409 session-schema-unsupported (NEVER 503 corrupt-session)
// ============================================================================

test('v0.8.0 / v2.0.0 P0-2: schema v8 rejects v4, v5, v6, v7, and v9 journals with 409 session-schema-unsupported on openSession, cold forkSession, and unopened deleteSession', async t => {
  assert.equal(SESSION_SCHEMA_VERSION, 8);
  const dataDir = tempDataDir(t, 'solaris-v080-schema-');
  const server = await createAgentServer({
    dataDir,
    profiles: [makeProfile()],
    providers: [DEFAULT_PROVIDER],
    resolveCredential: () => 'k',
    protocol: new MockProtocol(),
  });
  t.after(() => server.close());

  const session = await server.createSession({ sessionId: 'v8-seed' });
  assert.equal(session.view().schemaVersion, 8);
  await session.close();

  const seedJournalPath = join(dataDir, 'sessions', 'v8-seed', 'journal.jsonl');
  const seedRaw = readFileSync(seedJournalPath, 'utf8');

  const writeMutatedJournal = (sid: string, targetVersion: number, useLegacyBirthTools: boolean): void => {
    const dir = join(dataDir, 'sessions', sid);
    mkdirSync(dir, { recursive: true });
    const lines = seedRaw.trim().split('\n').map(line => {
      const row = JSON.parse(line) as { version: number; seq: number; changes: Array<{ id: string; value: Record<string, unknown> }> };
      for (const ch of row.changes) {
        if (ch.id === 'session:meta') {
          ch.value.sessionId = sid;
          ch.value.schemaVersion = targetVersion;
        }
        if (ch.id.startsWith('conversation:') && useLegacyBirthTools) {
          delete ch.value.toolPool;
          ch.value.birthTools = ['legacy_tool'];
        }
      }
      return JSON.stringify(row);
    });
    writeFileSync(join(dir, 'journal.jsonl'), `${lines.join('\n')}\n`, 'utf8');
  };

  writeMutatedJournal('legacy-v4', 4, true);
  writeMutatedJournal('legacy-v5', 5, false);
  writeMutatedJournal('legacy-v6', 6, false);
  writeMutatedJournal('legacy-v7', 7, false);
  writeMutatedJournal('future-v9', 9, false);

  for (const [sid, expectedFound] of [['legacy-v4', 4], ['legacy-v5', 5], ['legacy-v6', 6], ['legacy-v7', 7], ['future-v9', 9]] as const) {
    const checkErr = (e: unknown): boolean =>
      e instanceof ServiceError
      && e.code === 'session-schema-unsupported'
      && e.status === 409
      && (e.details as Record<string, unknown>)?.found === expectedFound
      && (e.details as Record<string, unknown>)?.supported === 8;

    await assert.rejects(() => server.openSession(sid), checkErr);
    await assert.rejects(() => server.forkSession(sid, { newSessionId: `${sid}-fork` }), checkErr);
    await assert.rejects(() => server.deleteSession(sid), checkErr);
  }
});

// ============================================================================
// 3. Neutral ToolPool, Directive(tools | null), Delegation Convergence & Reparent
// ============================================================================

test('v0.8.0 P0-3: neutral ToolPool (locked vs dynamic), Directive tools narrowing + null reset, delegation convergence & reparent', async t => {
  // Pattern algebra unit checks
  assert.equal(isValidGroupPattern('*'), true);
  assert.equal(isValidGroupPattern('mcp:*'), true);
  assert.equal(isValidGroupPattern('mcp:github'), true);
  assert.equal(isValidGroupPattern('mcp:*:foo'), false);
  assert.equal(isValidGroupPattern('*foo'), false);
  assert.equal(isValidGroupPattern(''), false);
  assert.deepEqual(intersectGroupPatterns(['*'], ['mcp:*', 'mcp:github', 'plugin:a']), ['mcp:*', 'plugin:a']);
  assert.deepEqual(intersectGroupPatterns(['mcp:*'], ['mcp:gh*', 'other:x']), ['mcp:gh*']);
  assert.deepEqual(intersectGroupPatterns(['mcp:github'], ['mcp:*']), ['mcp:github']);
  assert.deepEqual(intersectGroupPatterns(['a:*'], ['b:*']), []);

  // Invalid Profile.toolPool.groups rejected -> 400 invalid-profile
  assert.throws(
    () => makeProfile({ toolPool: { mode: 'dynamic', groups: ['mcp:*:bad'] } }),
    (e: unknown) => e instanceof ServiceError && e.code === 'invalid-profile' && e.status === 400,
  );

  const dataDir = tempDataDir(t, 'solaris-v080-pool-');
  const toolA = makeSimpleTool('tool_a');
  const toolB = makeSimpleTool('tool_b');
  const ghTool = makeSimpleTool('gh_pr', { kind: 'mcp', delivery: 'eager' });
  const slackTool = makeSimpleTool('slack_post', { kind: 'mcp', delivery: 'eager' });

  const dynParentProfile = makeProfile({
    id: 'dyn_parent',
    tools: ['tool_a', 'tool_b'],
    toolPool: { mode: 'dynamic', groups: ['mcp:*'], dynamicDelivery: 'eager' },
    delegation: { allowedProfiles: ['dyn_child', 'locked_child'], maxDepth: 3, maxOpenChildren: 8 },
  });
  const dynChildProfile = makeProfile({
    id: 'dyn_child',
    tools: ['tool_a'],
    toolPool: { mode: 'dynamic', groups: ['mcp:gh*'], dynamicDelivery: 'eager' },
    delegation: { allowedProfiles: ['dyn_child', 'locked_child'], maxDepth: 2, maxOpenChildren: 4 },
  });
  const lockedChildProfile = makeProfile({
    id: 'locked_child',
    tools: ['tool_a', 'tool_b'],
    delegation: { allowedProfiles: ['dyn_child'], maxDepth: 2, maxOpenChildren: 4 },
  });

  const protocol = new MockProtocol(req => {
    const hasReceipt = countNonSyntheticToolReceiptsSinceLastUser(req.payload.messages) > 0;
    const lastUser = [...req.payload.messages].reverse().find(m => m.role === 'user')?.content ?? '';
    if (!hasReceipt && lastUser === 'spawn-dyn') {
      return {
        text: '',
        stop: 'tools',
        toolCalls: [{ id: 's1', name: 'conversation_spawn', arguments: JSON.stringify({ profileId: 'dyn_child', prompt: 'hi', conversationId: 'c_dyn' }) }],
      };
    }
    if (!hasReceipt && lastUser === 'spawn-dyn-explicit') {
      return {
        text: '',
        stop: 'tools',
        toolCalls: [{ id: 's2', name: 'conversation_spawn', arguments: JSON.stringify({ profileId: 'dyn_child', prompt: 'hi', conversationId: 'c_explicit', tools: ['tool_a'] }) }],
      };
    }
    if (!hasReceipt && lastUser === 'spawn-from-locked') {
      return {
        text: '',
        stop: 'tools',
        toolCalls: [{ id: 's3', name: 'conversation_spawn', arguments: JSON.stringify({ profileId: 'dyn_child', prompt: 'hi', conversationId: 'c_from_locked' }) }],
      };
    }
    return { text: 'ok', stop: 'stop' };
  });

  const server = await createAgentServer({
    dataDir,
    profiles: [dynParentProfile, dynChildProfile, lockedChildProfile],
    providers: [DEFAULT_PROVIDER],
    registeredTools: [toolA, toolB],
    toolGroups: {
      'mcp:github': { tools: [ghTool] },
    },
    resolveCredential: () => 'k',
    protocol,
  });
  t.after(() => server.close());

  const session = await server.createSession({ profileId: 'dyn_parent' });
  const main = session.conversations.get('main')!;
  // Dynamic root omits allowedTools/allowedGroups so it follows Profile live!
  assert.deepEqual(main.record().toolPool, { mode: 'dynamic' });
  assert.equal(main.record().activeBinding.tools, undefined);

  // Create a locked child before injecting mcp:slack
  const lockedC = await session.conversations.create({
    conversationId: 'locked_c',
    parentId: 'main',
    profileId: 'locked_child',
  });
  assert.deepEqual(lockedC.record().toolPool, { mode: 'locked', tools: ['tool_a', 'tool_b'] });

  // Inject mcp:slack dynamically: dynamic main sees it; locked_c stays locked!
  await server.updateSurface({ toolGroups: { 'mcp:slack': { tools: [slackTool] } } });
  assert.equal(main.listTools().find(x => x.name === 'slack_post')?.status, 'active');
  assert.equal(lockedC.listTools().find(x => x.name === 'slack_post')?.status, 'outside_pool');

  // Directive({ type: 'tools' }) narrows dynamic conversation including dynamic tools; outside-pool -> 403 tool-outside-pool; null resets!
  await main.directive('followUp', [
    { type: 'tools', tools: ['tool_a', 'gh_pr'] },
    { type: 'message', content: 'narrowed' },
  ]);
  await main.whenIdle();
  assert.deepEqual(main.record().activeBinding.tools, ['tool_a', 'gh_pr']);
  assert.equal(main.listTools().find(x => x.name === 'tool_b')?.status, 'narrowed_by_binding');
  assert.equal(main.listTools().find(x => x.name === 'gh_pr')?.status, 'active');

  await assert.rejects(
    main.directive('followUp', [{ type: 'tools', tools: ['nonexistent_tool'] }, { type: 'message', content: 'bad' }]),
    (e: unknown) => e instanceof ServiceError && e.code === 'tool-outside-pool' && e.status === 403,
  );

  // Also apply memory override disabling mcp:github on main BEFORE spawning `dyn_child`
  // -> delegation MUST use parentBoundary ONLY (ignoring memory override AND activeBinding.tools narrowing!)
  await session.setOverrides({ toolGroups: { 'mcp:github': 'disabled' } }, { scope: 'memory' });
  await main.submit('spawn-dyn');
  await session.whenIdle();
  const cDyn = session.conversations.get('c_dyn')!;
  assert.deepEqual(cDyn.record().toolPool, {
    mode: 'dynamic',
    allowedTools: ['tool_a'],
    allowedGroups: ['mcp:gh*'],
  });

  // Reset activeBinding narrowing with `tools: null`
  await main.directive('followUp', [{ type: 'tools', tools: null }, { type: 'message', content: 'cleared' }]);
  await main.whenIdle();
  assert.equal(main.record().activeBinding.tools, undefined);
  assert.equal(main.listTools().find(x => x.name === 'tool_b')?.status, 'active');

  // Dynamic parent + explicit `tools` -> child converges to `locked`!
  await main.submit('spawn-dyn-explicit');
  await session.whenIdle();
  assert.deepEqual(session.conversations.get('c_explicit')!.record().toolPool, {
    mode: 'locked',
    tools: ['tool_a'],
  });

  // Locked parent spawning a `dynamic` child profile -> child MUST converge to `locked`!
  await lockedC.submit('spawn-from-locked');
  await session.whenIdle();
  const cFromLocked = session.conversations.get('c_from_locked')!;
  assert.deepEqual(cFromLocked.record().toolPool, {
    mode: 'locked',
    tools: ['tool_a'],
  });

  // Reparenting `c_from_locked` directly under `dynamic` `main` MUST NEVER widen or unlock its toolPool!
  await session.conversations.reparent('c_from_locked', 'main');
  assert.deepEqual(cFromLocked.record().toolPool, {
    mode: 'locked',
    tools: ['tool_a'],
  });

  // Host custom `toolPool` on `conversations.create` + `session.listTools()` default to `foregroundConversationId`
  const customChild = await session.conversations.create({
    conversationId: 'c_custom',
    parentId: 'main',
    profileId: 'dyn_child',
    toolPool: { mode: 'dynamic', allowedTools: ['tool_a'], allowedGroups: ['mcp:github'] },
  });
  assert.deepEqual(customChild.record().toolPool, {
    mode: 'dynamic',
    allowedTools: ['tool_a'],
    allowedGroups: ['mcp:github'],
  });
  await session.conversations.setForeground('c_from_locked');
  assert.equal(session.listTools().find(x => x.name === 'gh_pr')?.status, 'outside_pool');
  await session.conversations.setForeground('c_custom');
  assert.equal(session.listTools().find(x => x.name === 'gh_pr')?.status, 'disabled_by_session');
  await session.close();
});

// ============================================================================
// 4. server.updateSurface: Concurrent Upserts, Full-Branch Integrity, Closure Refresh + Retired Drain, Reentrancy Guard
// ============================================================================

test('v0.8.0 P0-4: updateSurface concurrent upserts, full-branch surface-in-use/model-in-use, closure reconnect + retired drain, and 409 reentrant-surface-update', async t => {
  const dataDir = tempDataDir(t, 'solaris-v080-update-');
  const coreA = makeSimpleTool('core_a');

  let releaseInFlightOldTool!: () => void;
  const oldToolRunning = Promise.withResolvers<void>();
  const oldToolDone = new Promise<void>(r => { releaseInFlightOldTool = r; });
  let oldExecCount = 0;
  let newExecCount = 0;

  const ghToolV1 = makeSimpleTool('gh_call', {
    kind: 'mcp',
    delivery: 'eager',
    execute: async () => {
      oldExecCount += 1;
      oldToolRunning.resolve();
      await oldToolDone;
      return { conn: 'v1' };
    },
  });
  const ghToolV2 = makeSimpleTool('gh_call', {
    kind: 'mcp',
    delivery: 'eager',
    execute: () => {
      newExecCount += 1;
      return { conn: 'v2' };
    },
  });
  const slackTool = makeSimpleTool('slack_call', { kind: 'mcp', delivery: 'eager' });

  const mainProf = makeProfile({
    id: 'main',
    tools: ['core_a'],
    toolPool: { mode: 'dynamic', groups: ['mcp:*'], dynamicDelivery: 'eager' },
    delegation: { allowedProfiles: ['worker'], maxDepth: 2, maxOpenChildren: 4 },
  });
  const workerProf = makeProfile({
    id: 'worker',
    tools: ['core_a'],
  });

  let releaseSpawnHook!: () => void;
  const spawnHookEntered = Promise.withResolvers<void>();
  const spawnHookGate = new Promise<void>(r => { releaseSpawnHook = r; });
  let blockSpawnHook = false;

  const protocol = new MockProtocol(req => {
    const hasToolReceipt = countNonSyntheticToolReceiptsSinceLastUser(req.payload.messages) > 0;
    const lastUser = [...req.payload.messages].reverse().find(m => m.role === 'user')?.content ?? '';
    if (!hasToolReceipt && lastUser === 'run-gh') {
      return { text: '', stop: 'tools', toolCalls: [{ id: 'g1', name: 'gh_call', arguments: '{}' }] };
    }
    if (!hasToolReceipt && lastUser === 'run-gh-2') {
      return { text: '', stop: 'tools', toolCalls: [{ id: 'g2', name: 'gh_call', arguments: '{}' }] };
    }
    if (!hasToolReceipt && lastUser === 'spawn-worker') {
      return { text: '', stop: 'tools', toolCalls: [{ id: 'spw', name: 'conversation_spawn', arguments: JSON.stringify({ profileId: 'worker', prompt: 'work' }) }] };
    }
    return { text: 'done', stop: 'stop' };
  });

  const server = await createAgentServer({
    dataDir,
    profiles: [mainProf, workerProf],
    providers: [DEFAULT_PROVIDER],
    registeredTools: [coreA],
    bindingFallback: 'strict',
    resolveSpawn: async () => {
      if (blockSpawnHook) {
        spawnHookEntered.resolve();
        await spawnHookGate;
      }
      return { metadata: { ok: true } };
    },
    resolveCredential: () => 'k',
    protocol,
  });
  t.after(() => server.close());

  // 1. Concurrent group upserts must NEVER lose updates
  const [u1, u2] = await Promise.all([
    server.updateSurface({ toolGroups: { 'mcp:github': { tools: [ghToolV1] } } }),
    server.updateSurface({ toolGroups: { 'mcp:slack': { tools: [slackTool] } } }),
  ]);
  assert.equal(u1.changed, true);
  assert.equal(u2.changed, true);
  assert.deepEqual(server.listTools({ kind: 'mcp' }).map(x => x.name).sort(), ['gh_call', 'slack_call']);
  const genBeforeReconnect = Math.max(u1.generation, u2.generation);

  // 2. Closure-only reconnect: same schema, new `execute` closure!
  const session = await server.createSession({ profileId: 'main' });
  const watchEvents: WatchEvent[] = [];
  const watchAbort = new AbortController();
  const watchStream = session.watch({ conversationId: 'main', signal: watchAbort.signal });
  const watchReader = (async () => {
    for await (const ev of watchStream) {
      watchEvents.push(ev);
    }
  })();

  const main = session.conversations.get('main')!;
  // Start Turn 1 executing ghToolV1 (pauses inside old execute)
  await main.submit('run-gh');
  await oldToolRunning.promise;
  assert.equal(oldExecCount, 1);

  // Swap ghToolV1 -> ghToolV2 while old call is in-flight
  const reconnectRes = await server.updateSurface({
    toolGroups: { 'mcp:github': { tools: [ghToolV2] } },
  });
  assert.equal(reconnectRes.changed, false, 'closure-only refresh MUST report changed: false');
  assert.equal(reconnectRes.generation, genBeforeReconnect, 'closure-only refresh MUST NOT bump generation');

  // Verify `retired` does NOT resolve while old call is still running!
  let retiredResolved = false;
  void reconnectRes.retired.then(() => { retiredResolved = true; });
  await new Promise(r => setTimeout(r, 40));
  assert.equal(retiredResolved, false, 'retired MUST wait for in-flight old closure');

  // Release old tool -> retired resolves & Turn 1 completes!
  releaseInFlightOldTool();
  await reconnectRes.retired;
  assert.equal(retiredResolved, true);
  await main.whenIdle();

  // Next call to `gh_call` MUST execute the NEW closure (`ghToolV2`) AND emit ZERO `<tool_changes>` / `tools_changed`!
  await main.submit('run-gh-2');
  await main.whenIdle();
  assert.equal(newExecCount, 1, 'new execute closure MUST run after closure-only refresh');
  assert.equal(watchEvents.filter(e => e.type === 'tools_changed').length, 0, 'closure-only refresh MUST emit zero tools_changed events');
  const lastTurnReq = protocol.requests.at(-2)!; // turn 2 first request
  assert.equal(
    lastTurnReq.payload.messages.some(m => typeof m.content === 'string' && m.content.includes('<tool_changes>')),
    false,
    'closure-only refresh MUST NOT emit <tool_changes>',
  );
  watchAbort.abort();
  await watchReader;

  // 3. Active-branch referential checks (v0.18.0): frozen historical branch does NOT block retiring `prov/smart`,
  //    but `rewind(spSmart)` rejects 409 implementation-incompatible; active `pendingSpawn` & queued `PendingDirective` DO block!
  const spInitial = session.safePoints().at(-1)!.pointId;
  // Switch model to `prov/smart` then rewind back to `spInitial` (which used `prov/fast`)
  await main.directive('followUp', [
    { type: 'model', model: 'prov/smart' },
    { type: 'message', content: 'on-smart' },
  ]);
  await main.whenIdle();
  const spSmart = session.safePoints().at(-1)!.pointId;
  await session.rewind(spInitial);

  // Deleting `prov/smart` (only used on the frozen/rewound branch!) NOW SUCCEEDS in `updateSurface` (v0.18.0)!
  const providerWithoutSmart: Provider = {
    ...DEFAULT_PROVIDER,
    models: DEFAULT_PROVIDER.models.filter(m => m.id !== 'smart'),
  };
  await server.updateSurface({
    providers: [providerWithoutSmart],
    profiles: [
      makeProfile({ id: 'main', tools: ['core_a'], models: { default: 'prov/fast', allowed: ['prov/fast', 'prov/tiny'] }, toolPool: { mode: 'dynamic', groups: ['mcp:*'], dynamicDelivery: 'eager' }, delegation: { allowedProfiles: ['worker'], maxDepth: 2, maxOpenChildren: 4 } }),
      makeProfile({ id: 'worker', tools: ['core_a'], models: { default: 'prov/fast', allowed: ['prov/fast', 'prov/tiny'] } }),
    ],
  });
  // Rewinding onto the frozen branch referencing the retired `prov/smart` MUST reject atomically with `409 implementation-incompatible`!
  await assert.rejects(
    session.rewind(spSmart),
    (e: unknown) => e instanceof ServiceError && e.code === 'implementation-incompatible' && e.status === 409,
  );
  // Restore `DEFAULT_PROVIDER` for subsequent active-branch pendingSpawn / queued-directive checks.
  await server.updateSurface({
    providers: [DEFAULT_PROVIDER],
    profiles: [mainProf, workerProf],
  });

  // PendingSpawn referencing `worker` profile blocks deleting `worker` with `409 surface-in-use`!
  blockSpawnHook = true;
  await main.submit('spawn-worker');
  await spawnHookEntered.promise;
  // Also queue a followUp with `prov/tiny` while active to verify queued PendingDirective check!
  await main.directive('followUp', [
    { type: 'model', model: 'prov/tiny' },
    { type: 'message', content: 'queued-tiny' },
  ]);
  await assert.rejects(
    server.updateSurface({
      profiles: [makeProfile({ id: 'main', tools: ['core_a'], toolPool: { mode: 'dynamic', groups: ['mcp:*'], dynamicDelivery: 'eager' } })],
    }),
    (e: unknown) => e instanceof ServiceError && e.code === 'surface-in-use' && e.status === 409,
  );
  // Deleting `prov/tiny` referenced by queued PendingDirective -> `409 model-in-use`!
  const providerWithoutTiny: Provider = {
    ...DEFAULT_PROVIDER,
    models: DEFAULT_PROVIDER.models.filter(m => m.id !== 'tiny'),
  };
  await assert.rejects(
    server.updateSurface({
      providers: [providerWithoutTiny],
      profiles: [
        makeProfile({ id: 'main', tools: ['core_a'], models: { default: 'prov/fast', allowed: ['prov/fast', 'prov/smart'] }, toolPool: { mode: 'dynamic', groups: ['mcp:*'], dynamicDelivery: 'eager' }, delegation: { allowedProfiles: ['worker'], maxDepth: 2, maxOpenChildren: 4 } }),
        makeProfile({ id: 'worker', tools: ['core_a'], models: { default: 'prov/fast', allowed: ['prov/fast', 'prov/smart'] } }),
      ],
    }),
    (e: unknown) => e instanceof ServiceError && e.code === 'model-in-use' && e.status === 409,
  );

  releaseSpawnHook();
  await session.whenIdle();

  // 4. Reentrancy guard: calling `updateSurface` or `setOverrides` inside `CommitMutex` throws `409 reentrant-surface-update`!
  const ctrl = getSessionServerControl(session);
  await ctrl.commitMutex.run(async () => {
    await assert.rejects(
      () => server.updateSurface({ workspaceInstructions: 'reentrant' }),
      (e: unknown) => e instanceof ServiceError && e.code === 'reentrant-surface-update' && e.status === 409,
    );
    await assert.rejects(
      () => session.setOverrides({ tools: { core_a: 'disabled' } }, { scope: 'session' }),
      (e: unknown) => e instanceof ServiceError && e.code === 'reentrant-surface-update' && e.status === 409,
    );
  });

  // Standalone CommitMutex reentrancy sanity check
  const token = {};
  const standaloneMutex = new CommitMutex(token);
  await standaloneMutex.run(async () => {
    assert.throws(
      () => assertNotReentrantForServer(token),
      (e: unknown) => e instanceof ServiceError && e.code === 'reentrant-surface-update' && e.status === 409,
    );
  });

  await session.close();
});

// ============================================================================
// 5. Two-Phase Skill Refresh, Sync BINDING_KEY Advance (Never Washing Drift), Dynamic MCP Offline Compat, Deleted Profile Rebind 404
// ============================================================================

test('v0.8.0 P0-5: dynamic MCP offline compat, sync BINDING_KEY advance (never washing cold drift), deleted profile rebind 404, and two-phase skill refresh', async t => {
  const dataDir = tempDataDir(t, 'solaris-v080-skills-');
  const skillV1 = { id: 'guide', description: 'Guide v1', body: 'SKILL_BODY_V1' };
  const skillV2 = { id: 'guide', description: 'Guide v2', body: 'SKILL_BODY_V2' };

  const coreAV1 = makeSimpleTool('core_a');
  const coreAV2 = defineTool({
    name: 'core_a',
    description: 'Tool core_a v2',
    parameters: { type: 'object', properties: { mode: { type: 'string' } } },
    execute: () => ({ ok: true }),
  });
  const ghTool = makeSimpleTool('gh_pr', { kind: 'mcp' });

  const makeProfWithSkill = (withSkill: boolean, skillId = 'guide') =>
    makeProfile({
      id: 'main',
      tools: ['core_a'],
      toolPool: { mode: 'dynamic', groups: ['mcp:*'] },
      ...(withSkill
        ? { knowledge: { defaultSkills: [skillId] } }
        : {}),
    });

  const extraProf = makeProfile({ id: 'disposable', tools: ['core_a'] });

  // Boot Server 1: create S1 (dynamic MCP), S2 (will stay compatible during hot-update), S3 (will be drifted), S4 (disposable profile)
  const server1 = await createAgentServer({
    dataDir,
    profiles: [makeProfWithSkill(true), extraProf],
    providers: [DEFAULT_PROVIDER],
    registeredTools: [coreAV1],
    toolGroups: { 'mcp:github': { tools: [ghTool] } },
    skills: [skillV1],
    workspaceInstructions: 'WS_V1',
    resolveCredential: () => 'k',
    protocol: new MockProtocol(),
  });

  const s1 = await server1.createSession({ sessionId: 'S1', profileId: 'main' });
  await s1.submit('hello s1');
  await s1.whenIdle();
  await s1.close();

  const s3 = await server1.createSession({ sessionId: 'S3-drifted', profileId: 'main' });
  await s3.close();

  const s4 = await server1.createSession({ sessionId: 'S4-deleted-prof', profileId: 'disposable' });
  await s4.submit('history readable');
  await s4.whenIdle();
  await s4.close();
  await server1.close();

  // Boot Server 2 WITHOUT `mcp:github` (same core schema): S1 MUST stay `compatible: true`!
  const server2 = await createAgentServer({
    dataDir,
    profiles: [makeProfWithSkill(true)], // `disposable` deleted!
    providers: [DEFAULT_PROVIDER],
    registeredTools: [coreAV1],
    skills: [skillV1],
    workspaceInstructions: 'WS_V1',
    resolveCredential: () => 'k',
    protocol: new MockProtocol(),
  });
  const s1Cold = await server2.openSession('S1');
  assert.equal(s1Cold.view().implementation?.compatible, true, 'removing dynamic mcp group offline MUST remain compatible');
  await s1Cold.close();

  // Cold-opened S4 whose profile was deleted stays `compatible: false`, history readable, and `rebind()` returns `404 profile-not-found`!
  const s4Cold = await server2.openSession('S4-deleted-prof');
  assert.equal(s4Cold.view().implementation?.compatible, false);
  assert.equal(s4Cold.messages().items.length, 2);
  await assert.rejects(
    () => s4Cold.rebind(),
    (e: unknown) => e instanceof ServiceError && e.code === 'profile-not-found' && e.status === 404,
  );
  await s4Cold.close();
  await server2.close();

  // Boot Server 3 with DIFFERENT core tool parameters schema (`coreAV2`) so S3 cold-opens as `compatible: false`, while fresh S2 is `compatible: true`!
  const protocol3 = new MockProtocol();
  const server3 = await createAgentServer({
    dataDir,
    profiles: [makeProfWithSkill(true)],
    providers: [DEFAULT_PROVIDER],
    registeredTools: [coreAV2],
    skills: [skillV1],
    workspaceInstructions: 'WS_V2',
    resolveCredential: () => 'k',
    protocol: protocol3,
  });
  t.after(() => server3.close());

  const s2 = await server3.createSession({ sessionId: 'S2-compat', profileId: 'main' });
  const s3Cold = await server3.openSession('S3-drifted');
  assert.equal(s2.view().implementation?.compatible, true);
  assert.equal(s3Cold.view().implementation?.compatible, false);

  // Invalid skill ID in updateSurface MUST abort Phase 1 BEFORE swapping surface!
  await assert.rejects(
    () => server3.updateSurface({
      skills: [{ id: '../bad-skill', description: 'Bad', body: 'Bad' }],
      workspaceInstructions: 'WS_ABORTED',
    }),
    (e: unknown) => e instanceof ServiceError && e.code === 'invalid-skill' && e.status === 400,
  );
  // Confirm surface was NOT mutated on abort!
  await s2.submit('still v2');
  await s2.whenIdle();
  assert.ok(protocol3.requests.at(-1)!.payload.messages[0]!.content.includes('WS_V2'));
  assert.ok(!protocol3.requests.at(-1)!.payload.messages[0]!.content.includes('WS_ABORTED'));

  // Update skill to V2 + update core tool schema + `workspaceInstructions: 'WS_V3'` (in-memory live surface)
  const coreAV3 = defineTool({
    name: 'core_a',
    description: 'Tool core_a v3',
    parameters: { type: 'object', properties: { mode: { type: 'string' }, strict: { type: 'boolean' } } },
    execute: () => ({ ok: true }),
  });
  const upRes = await server3.updateSurface({
    registeredTools: [coreAV3],
    skills: [skillV2],
    workspaceInstructions: 'WS_V3',
  });
  assert.equal(upRes.changed, true);
  assert.equal(upRes.bindingFailures, undefined);

  // S2 (was compatible) advanced BINDING_KEY synchronously & sees WS_V3 + SKILL_BODY_V2!
  assert.equal(s2.view().implementation?.compatible, true);
  // S3 (was cold-opened incompatible) MUST REMAIN incompatible (NEVER washed!)
  assert.equal(s3Cold.view().implementation?.compatible, false);

  await s2.submit('check v3');
  await s2.whenIdle();
  const sysPromptV3 = protocol3.requests.at(-1)!.payload.messages[0]!.content;
  assert.ok(sysPromptV3.includes('WS_V3'));
  assert.ok(sysPromptV3.includes('SKILL_BODY_V2'));

  // Cold reopen S2 reads live in-memory SKILL_BODY_V2 from HostSurface AND stays compatible: true!
  await s2.close();
  await s3Cold.close();

  const s2Reopened = await server3.openSession('S2-compat');
  assert.equal(s2Reopened.view().implementation?.compatible, true);
  await s2Reopened.submit('after reopen');
  await s2Reopened.whenIdle();
  assert.ok(protocol3.requests.at(-1)!.payload.messages[0]!.content.includes('SKILL_BODY_V2'));

  // v0.11.0: removing a skill pinned in `loadedSkills` succeeds cleanly (no `409 skill-in-use`) and omits it on next turn!
  const clearPinnedRes = await server3.updateSurface({
    profiles: [makeProfWithSkill(false)],
    skills: [],
  });
  assert.equal(clearPinnedRes.changed, true);
  await s2Reopened.submit('after clearing pinned skill');
  await s2Reopened.whenIdle();
  assert.ok(!protocol3.requests.at(-1)!.payload.messages[0]!.content.includes('SKILL_BODY_V2'));
  await s2Reopened.close();

  // For a session whose skills are unpinned (`skills: []` at birth), cold reopen stays clean with zero skills!
  const s2OnDemand = await server3.createSession({ sessionId: 'S2-ondemand', profileId: 'main', skills: [] });
  await s2OnDemand.close();

  const s2Cleared = await server3.openSession('S2-ondemand');
  await s2Cleared.submit('after clear skills');
  await s2Cleared.whenIdle();
  assert.ok(!protocol3.requests.at(-1)!.payload.messages[0]!.content.includes('guide'));
  await s2Cleared.close();
});

// ============================================================================
// 6. 3-Layer Override Stack, 6-State listTools, effectiveDelivery, discovery:'always', 4-Segment Order, background_task Retention
// ============================================================================

test('v0.8.0 P0-6: 3-layer overrides (memory/session/rewind/fork), 6-state listTools, effectiveDelivery, 4-segment order + Journal commitSeq order, and background_task retention', async t => {
  const dataDir = tempDataDir(t, 'solaris-v080-overrides-');

  const coreZ = makeSimpleTool('core_z');
  const coreA = makeSimpleTool('core_a');
  const coreDef = makeSimpleTool('core_def', { delivery: 'eager' }); // overridden by Profile.deferredTools -> 'deferred'
  const coreEager = makeSimpleTool('core_eager', { delivery: 'eager' });

  const ghZ = makeSimpleTool('gh_z', { kind: 'mcp', delivery: 'deferred', usagePrompt: 'USAGE_GH_Z' });
  const ghA = makeSimpleTool('gh_a', { kind: 'mcp', delivery: 'deferred', usagePrompt: 'USAGE_GH_A' });
  const ghEager = makeSimpleTool('gh_eager', { kind: 'mcp', delivery: 'eager' });
  const betaTool = makeSimpleTool('beta_x', { kind: 'mcp' }); // inherits group delivery -> 'eager'

  let bgRelease!: () => void;
  const bgGate = new Promise<void>(r => { bgRelease = r; });
  const bgTool = makeSimpleTool('bg_worker', {
    kind: 'mcp',
    delivery: 'eager',
    background: { foregroundTimeoutMs: 100, maxLifetimeMs: 10_000, allowDetach: true },
    execute: async () => {
      await bgGate;
      return { bg: 'done' };
    },
  });

  const dynProfile = makeProfile({
    id: 'dyn',
    tools: ['core_z', 'core_a', 'core_def', 'core_eager'],
    deferredTools: ['core_def'],
    toolPool: { mode: 'dynamic', groups: ['mcp:*'], dynamicDelivery: 'deferred', discovery: 'always' },
  });
  const lockedProfile = makeProfile({
    id: 'locked',
    tools: ['core_a'],
    toolPool: { mode: 'locked', groups: ['mcp:beta'] },
  });

  const protocol = new MockProtocol(req => {
    const toolCount = countNonSyntheticToolReceiptsSinceLastUser(req.payload.messages);
    const lastUser = [...req.payload.messages].reverse().find(m => m.role === 'user')?.content ?? '';
    if (lastUser === 'admit-z-then-a') {
      if (toolCount === 0) {
        return { text: '', stop: 'tools', toolCalls: [{ id: 'st1', name: 'search_tools', arguments: '{"query":"gh_z"}' }] };
      }
      if (toolCount === 1) {
        return { text: '', stop: 'tools', toolCalls: [{ id: 'st2', name: 'search_tools', arguments: '{"query":"gh_a"}' }] };
      }
      return { text: 'admitted', stop: 'stop' };
    }
    if (lastUser === 'start-bg' && toolCount === 0) {
      return { text: '', stop: 'tools', toolCalls: [{ id: 'bg1', name: 'bg_worker', arguments: '{}' }] };
    }
    return { text: 'ok', stop: 'stop' };
  });

  const server = await createAgentServer({
    dataDir,
    profiles: [dynProfile, lockedProfile],
    providers: [DEFAULT_PROVIDER],
    registeredTools: [coreZ, coreA, coreDef, coreEager],
    toolGroups: {
      'mcp:github': { tools: [ghZ, ghA, ghEager], delivery: 'deferred', enabled: true },
      'mcp:beta': { tools: [betaTool], delivery: 'eager', enabled: false }, // standby group!
      'mcp:bg': { tools: [bgTool], enabled: true },
    },
    resolveCredential: () => 'k',
    protocol,
  });
  t.after(() => server.close());

  const s1 = await server.createSession({ sessionId: 'S_OV', profileId: 'dyn' });
  const sLocked = await server.createSession({ sessionId: 'S_LOCKED', profileId: 'locked' });

  // Validation: reject 'default' group and reserved system tool names with 400 invalid-override; allow unknown future names!
  await assert.rejects(
    () => s1.setOverrides({ toolGroups: { default: 'disabled' } }),
    (e: unknown) => e instanceof ServiceError && e.code === 'invalid-override' && e.status === 400,
  );
  await assert.rejects(
    () => s1.setOverrides({ tools: { search_tools: 'disabled' } }),
    (e: unknown) => e instanceof ServiceError && e.code === 'invalid-override' && e.status === 400,
  );
  await assert.rejects(
    () => s1.setOverrides({ tools: { tool_changes_notice: 'disabled' } }),
    (e: unknown) => e instanceof ServiceError && e.code === 'invalid-override' && e.status === 400,
  );
  // Future unknown group/tool names ARE allowed!
  const ovFuture = await s1.setOverrides({ toolGroups: { 'mcp:future': 'disabled' }, tools: { future_tool: 'disabled' } });
  assert.equal(ovFuture.rev, 1);

  // Standby group `mcp:beta` (`enabled: false`):
  // - On `locked`, `'enabled'` CANNOT override server standby -> stays `disabled_by_server`!
  await sLocked.setOverrides({ toolGroups: { 'mcp:beta': 'enabled' } });
  assert.equal(sLocked.listTools().find(x => x.name === 'beta_x')?.status, 'disabled_by_server');
  assert.equal(sLocked.listTools().find(x => x.name === 'gh_eager')?.status, 'outside_pool');

  // - On `dynamic`, `'enabled'` CAN enable standby group!
  await s1.setOverrides({ toolGroups: { 'mcp:beta': 'enabled' } }, { scope: 'memory' });
  const betaView = s1.listTools().find(x => x.name === 'beta_x')!;
  assert.equal(betaView.status, 'active');
  assert.equal(betaView.delivery, 'eager'); // inherited from group.delivery
  assert.equal(betaView.overrideScope, 'memory');

  // Effective delivery precedence check:
  // core_def has tool.delivery='eager' BUT is in Profile.deferredTools -> MUST be 'deferred'!
  assert.equal(s1.listTools().find(x => x.name === 'core_def')?.delivery, 'deferred');
  assert.equal(s1.listTools().find(x => x.name === 'core_def')?.status, 'deferred');
  assert.equal(s1.listTools().find(x => x.name === 'gh_eager')?.delivery, 'eager'); // tool.delivery overrides group.delivery!

  // Tool-level `'enabled'` cancels lower-layer tool-level `'disabled'` ONLY, never overrides a closed group!
  await s1.setOverrides({ tools: { core_a: 'disabled' } }, { scope: 'session' });
  assert.equal(s1.listTools().find(x => x.name === 'core_a')?.status, 'disabled_by_session');
  assert.equal(s1.listTools().find(x => x.name === 'core_a')?.overrideScope, 'session');

  await s1.setOverrides({ tools: { core_a: 'enabled' } }, { scope: 'memory' });
  assert.equal(s1.listTools().find(x => x.name === 'core_a')?.status, 'active');
  assert.equal(s1.listTools().find(x => x.name === 'core_a')?.overrideScope, 'memory');

  await s1.setOverrides({ toolGroups: { 'mcp:github': 'disabled' }, tools: { gh_eager: 'enabled' } }, { scope: 'memory' });
  assert.equal(s1.listTools().find(x => x.name === 'gh_eager')?.status, 'disabled_by_session', 'tool-level enabled MUST NOT bypass disabled group');
  assert.equal(s1.listTools().find(x => x.name === 'gh_eager')?.overrideScope, 'memory');
  // Re-enable mcp:github for ordering test
  await s1.setOverrides({ toolGroups: { 'mcp:github': 'inherit' }, tools: { gh_eager: 'inherit' } }, { scope: 'memory' });

  // 4-segment ordering + pure Journal commitSeq order + Layer 4b usagePrompt admission:
  // Admit `gh_z` FIRST, then `gh_a` SECOND -> Segment 4 MUST preserve `[gh_z, gh_a]` even after cold reopen!
  await s1.submit('admit-z-then-a');
  await s1.whenIdle();

  const reqBeforeAdmit = protocol.requests[0]!;
  // `discovery: 'always'` mounts `search_tools` on turn 1; Layer 4b has NO `USAGE_GH_Z` yet!
  assert.ok((reqBeforeAdmit.payload.tools ?? []).some(x => x.name === 'search_tools'));
  assert.ok(!reqBeforeAdmit.payload.messages[0]!.content.includes('USAGE_GH_Z'));

  const reqAfterBoth = protocol.requests[2]!;
  assert.ok(reqAfterBoth.payload.messages[0]!.content.includes('USAGE_GH_Z'));
  assert.ok(reqAfterBoth.payload.messages[0]!.content.includes('USAGE_GH_A'));
  const toolOrder = (reqAfterBoth.payload.tools ?? []).map(x => x.name);
  // Seg 1: core_z, core_a, core_eager (Profile.tools declaration order!)
  // Seg 2: system tools (`search_tools`, `background_task`, `read_artifact`)
  // Seg 3: eager dynamic (`mcp:beta/beta_x`, `mcp:bg/bg_worker`, `mcp:github/gh_eager` in (group,name) ASCII order!)
  // Seg 4: admitted deferred (`gh_z`, `gh_a` in Journal commitSeq order!)
  assert.equal(toolOrder[0], 'core_z');
  assert.equal(toolOrder[1], 'core_a');
  assert.equal(toolOrder[2], 'core_eager');
  const idxBeta = toolOrder.indexOf('beta_x');
  const idxBg = toolOrder.indexOf('bg_worker');
  const idxGhEager = toolOrder.indexOf('gh_eager');
  const idxGhZ = toolOrder.indexOf('gh_z');
  const idxGhA = toolOrder.indexOf('gh_a');
  assert.ok(idxBeta > 2 && idxBg > idxBeta && idxGhEager > idxBg, `Seg3 ASCII order mismatch: ${toolOrder.join(',')}`);
  assert.ok(idxGhZ > idxGhEager && idxGhA === idxGhZ + 1, `Seg4 commitSeq order mismatch: ${toolOrder.join(',')}`);

  // `scope: 'session'` survives rewind/fork properly, while `scope: 'memory'` survives updateSurface & rewind but NOT fork/close!
  await s1.setOverrides({ toolGroups: { 'mcp:github': 'disabled' } }, { scope: 'session' });
  await s1.submit('after-session-disable');
  await s1.whenIdle();
  const spDisabled = s1.safePoints().at(-1)!.pointId;

  await s1.setOverrides({ toolGroups: { 'mcp:github': 'inherit' } }, { scope: 'session' });
  assert.equal(s1.listTools().find(x => x.name === 'gh_eager')?.status, 'active');

  // Fork at `spDisabled`: forked session inherits `session` override (`mcp:github: 'disabled'`), NOT `memory` override (`mcp:beta: 'enabled'`)!
  const forked = await server.forkSession('S_OV', { pointId: spDisabled, newSessionId: 'S_OV_FORK' });
  assert.equal(forked.overrides().session.toolGroups['mcp:github'], 'disabled');
  assert.equal(forked.overrides().memory.toolGroups['mcp:beta'], undefined);
  assert.equal(forked.listTools().find(x => x.name === 'gh_eager')?.status, 'disabled_by_session');
  assert.equal(forked.listTools().find(x => x.name === 'beta_x')?.status, 'disabled_by_server');
  await forked.close();

  // Rewind S_OV to `spDisabled`: `session` override rolls back to disabled, `memory` override (`mcp:beta: 'enabled'`) is preserved!
  await s1.rewind(spDisabled);
  assert.equal(s1.overrides().session.toolGroups['mcp:github'], 'disabled');
  assert.equal(s1.overrides().memory.toolGroups['mcp:beta'], 'enabled');

  // `updateSurface` preserves BOTH memory and session overrides!
  await server.updateSurface({ workspaceInstructions: 'RELOAD_KEEP_OVERRIDES' });
  assert.equal(s1.overrides().memory.toolGroups['mcp:beta'], 'enabled');
  assert.equal(s1.overrides().session.toolGroups['mcp:github'], 'disabled');

  // Cold reopen S_OV: `session` overrides survive, `memory` overrides clear, AND admitted `[gh_z, gh_a]` order survives!
  await s1.setOverrides({ toolGroups: { 'mcp:github': 'inherit' }, tools: { core_a: 'inherit' } }, { scope: 'session' });
  await s1.close();
  const s1Reopened = await server.openSession('S_OV');
  assert.equal(s1Reopened.overrides().memory.toolGroups['mcp:beta'], undefined);
  await s1Reopened.submit('verify-reopen-order');
  await s1Reopened.whenIdle();
  const reopenOrder = (protocol.requests.at(-1)!.payload.tools ?? []).map(x => x.name);
  assert.ok(reopenOrder.indexOf('gh_z') >= 0 && reopenOrder.indexOf('gh_a') === reopenOrder.indexOf('gh_z') + 1);

  // `background_task` stays mounted while an active background task exists even after its group is disabled!
  await s1Reopened.submit('start-bg');
  await s1Reopened.whenIdle();
  await s1Reopened.setOverrides({ toolGroups: { 'mcp:bg': 'disabled' } }, { scope: 'memory' });
  assert.equal(s1Reopened.listTools().find(x => x.name === 'bg_worker')?.status, 'disabled_by_session');
  assert.equal(
    s1Reopened.listTools(undefined, { owner: 'system' }).some(x => x.name === 'background_task'),
    true,
    'background_task MUST remain mounted while an active background task exists for the conversation',
  );
  bgRelease();
  await s1Reopened.close();
  await sLocked.close();
});

// ============================================================================
// 7. Layer 7 <tool_changes>, Anthropic Double Layer 7 + Extended Thinking + BP3,
//    Core Turn Pinning, 3-Point Pre-Dispatch Re-Check (including Crash-Recovered HITL), tools_changed WatchStream
// ============================================================================

test('v0.8.0 P0-7: <tool_changes> format/truncation/502-retry/offline-restart, Anthropic double Layer 7 + thinking + BP3, core pinning, 3-point re-check, and tools_changed', async t => {
  // 7a. Unit test `<tool_changes>` formatting, XML escaping, <= 2048 UTF-8 byte truncation, and search_tools tail gating
  const bigTools = Array.from({ length: 120 }, (_, i) => `very_long_tool_name_number_${String(i).padStart(3, '0')}_with_amp`);
  const noticeTrunc = buildToolChangesNotice({
    prev: { standalone: ['old_core'], groups: { 'mcp:keep': { kind: 'mcp', tools: ['keep_a'] }, 'mcp:gone': { kind: 'mcp', tools: ['gone_1'] } } },
    curr: { standalone: ['new_core'], groups: { 'mcp:keep': { kind: 'mcp', tools: ['keep_a', ...bigTools] }, 'mcp:added': { kind: 'mcp', tools: ['add_1', 'add_2'] } } },
    searchToolsMounted: false,
  });
  assert.ok(noticeTrunc !== undefined);
  assert.ok(Buffer.byteLength(noticeTrunc.content, 'utf8') <= 2048, 'must be <= 2048 UTF-8 bytes');
  assert.ok(noticeTrunc.content.includes('Added groups: mcp:added [mcp]'));
  assert.ok(!noticeTrunc.content.includes('add_1'), 'whole added group MUST NOT expand into individual tools');
  assert.ok(noticeTrunc.content.includes('Removed groups: mcp:gone [mcp]'));
  assert.ok(!noticeTrunc.content.includes('gone_1'), 'whole removed group MUST NOT expand into individual tools');
  assert.ok(noticeTrunc.content.includes('Added tools: '));
  assert.ok(noticeTrunc.content.includes('... and '));
  assert.ok(!noticeTrunc.content.includes('Use search_tools'), 'must omit search_tools guidance when not mounted');

  const noticeXml = buildToolChangesNotice({
    prev: { standalone: ['a&b'], groups: {} },
    curr: { standalone: ['c<d>'], groups: {} },
    searchToolsMounted: true,
  });
  assert.ok(noticeXml !== undefined);
  assert.ok(noticeXml.content.includes('c&lt;d&gt;'));
  assert.ok(noticeXml.content.includes('a&amp;b'));
  assert.ok(noticeXml.content.includes('Use search_tools({ query, group?, limit? }) to discover deferred tools, or search_tools({ names }) to admit exact canonical names.'));

  // 7b. Anthropic wire adapter with DOUBLE Layer 7 notices (`task_board_notice` + `tool_changes_notice`) + Extended Thinking + BP3!
  const fakeFrozen: FrozenRequest = {
    requestRef: 'req_double',
    purpose: 'turn',
    owner: { conversationId: 'main', branchId: 'b1', turnId: 't1' },
    model: 'anth/claude',
    wireModel: 'claude-3-7-sonnet',
    providerId: 'anth',
    maxOutputTokens: 4096,
    effort: 'medium',
    messages: [
      { role: 'system', content: 'STATIC_SYS_PREFIX' },
      { role: 'user', content: 'step 1' },
      {
        role: 'assistant',
        content: 'working',
        model: 'anth/claude',
        blocks: [
          { type: 'reasoning', text: 'thought', signature: 'sig_valid_123' },
          { type: 'text', text: 'working' },
        ],
      },
      { role: 'user', content: 'step 2' },
    ],
    tools: [{ name: 'core_a', description: 'A', parameters: { type: 'object', properties: {} } }],
    budget: {
      contextTokens: 200_000,
      estimatedInputTokens: 100,
      reservedOutputTokens: 4096,
      headroomTokens: 1024,
      availableInputBudget: 194_880,
      remainingInputTokens: 194_780,
      ratio: 0.001,
    },
    layer7Notices: [
      { event: 'task_board_notice', content: '<task_board>TB_BODY</task_board>' },
      { event: 'tool_changes_notice', content: '<tool_changes>\nAdded groups: mcp:gh [mcp]\n</tool_changes>' },
    ],
    createdAt: new Date().toISOString(),
  };
  const projectedReq = providerRequest(fakeFrozen);
  const anthBody = wireAnthropicMessagesInput(
    {
      model: projectedReq.wireModel,
      messages: projectedReq.messages,
      tools: projectedReq.tools,
      maxOutputTokens: projectedReq.maxOutputTokens,
      effort: projectedReq.effort,
    },
    undefined,
    'anth/claude',
  );
  // Thinking MUST stay enabled! `system[0]` MUST stay byte-identical without notices!
  assert.ok(anthBody.thinking !== undefined, 'double Layer 7 notices MUST NOT disable Extended Thinking');
  const anthSystem = anthBody.system as Array<{ text: string }>;
  assert.equal(anthSystem[0]!.text, 'STATIC_SYS_PREFIX');
  // Tail user message has BOTH notices folded in exact order [task_board_notice, tool_changes_notice] AFTER BP3!
  const anthMsgs = anthBody.messages as Array<{ role: string; content: Array<Record<string, unknown>> }>;
  const boundaryMsg = anthMsgs[anthMsgs.length - 2]!;
  assert.ok(boundaryMsg.content.some(b => b.cache_control !== undefined), 'BP3 sits on second-to-last durable message');
  const tailMsg = anthMsgs.at(-1)!;
  assert.equal(tailMsg.role, 'user');
  const tailTexts = tailMsg.content.filter(b => b.type === 'text').map(b => String(b.text));
  assert.deepEqual(tailTexts, ['step 2', '<task_board>TB_BODY</task_board>', '<tool_changes>\nAdded groups: mcp:gh [mcp]\n</tool_changes>']);
  // Folded Layer 7 notices MUST NOT carry cache_control!
  assert.equal(tailMsg.content[1]!.cache_control, undefined);
  assert.equal(tailMsg.content[2]!.cache_control, undefined);

  // 7c. Live E2E: first turn suppressed, 502 failure does NOT ACK baseline, retry ACKs, WatchStream `tools_changed`, offline restart diff, core turn pinning!
  const dataDir = tempDataDir(t, 'solaris-v080-l7-');
  const coreA = makeSimpleTool('core_a');
  const gh1 = makeSimpleTool('gh_1', { kind: 'mcp' });
  const gh2 = makeSimpleTool('gh_2', { kind: 'mcp' });

  let failOnceWith502 = false;
  let midTurnToolGate: Promise<void> | null = null;
  let midTurnToolStarted: (() => void) | null = null;

  const slowCore = makeSimpleTool('slow_core', {
    execute: async () => {
      midTurnToolStarted?.();
      if (midTurnToolGate !== null) await midTurnToolGate;
      return { ok: true };
    },
  });

  const protocol = new MockProtocol(req => {
    if (failOnceWith502) {
      failOnceWith502 = false;
      return { error: new ModelError('transport', true) };
    }
    const lastUser = [...req.payload.messages].reverse().find(m => m.role === 'user')?.content ?? '';
    const hasReceipt = countNonSyntheticToolReceiptsSinceLastUser(req.payload.messages) > 0;
    if (lastUser === 'pin-test' && !hasReceipt) {
      return { text: '', stop: 'tools', toolCalls: [{ id: 'sc1', name: 'slow_core', arguments: '{}' }] };
    }
    return { text: 'plain-reply', stop: 'stop' };
  });

  const dynProfOpen = makeProfile({
    id: 'main',
    tools: ['core_a', 'slow_core'],
    toolPool: { mode: 'dynamic', groups: ['mcp:*'] },
    completion: { mode: 'open' },
    limits: { modelRetry: { maxAttempts: 1 } },
  });

  const server = await createAgentServer({
    dataDir,
    profiles: [dynProfOpen],
    providers: [DEFAULT_PROVIDER],
    registeredTools: [coreA, slowCore],
    resolveCredential: () => 'k',
    protocol,
  });
  t.after(() => server.close());

  const session = await server.createSession({ sessionId: 'S_L7', profileId: 'main' });
  const toolsChangedEvents: Array<Extract<WatchEvent, { type: 'tools_changed' }>> = [];
  const wsAbort = new AbortController();
  const ws = session.watch({ conversationId: 'main', signal: wsAbort.signal });
  const wsLoop = (async () => {
    for await (const ev of ws) {
      if (ev.type === 'tools_changed') toolsChangedEvents.push(ev);
    }
  })();

  // Turn 1: NO `<tool_changes>` on first turn!
  await session.submit('turn-1');
  await session.whenIdle();
  assert.equal(
    protocol.requests[0]!.payload.messages.some(m => typeof m.content === 'string' && m.content.includes('<tool_changes>')),
    false,
  );

  // Add `mcp:github` -> WatchStream receives `tools_changed` with `addedGroups: ['mcp:github']`
  await server.updateSurface({ toolGroups: { 'mcp:github': { tools: [gh1] } } });
  const ev1 = await waitFor(() => toolsChangedEvents[0]);
  assert.deepEqual(ev1.addedGroups, ['mcp:github']);
  assert.deepEqual(ev1.addedTools, ['gh_1']);

  // Turn 2 fails with 502 -> MUST NOT ACK baseline!
  failOnceWith502 = true;
  await session.submit('turn-2-fail');
  await session.whenIdle();
  assert.equal(session.turns('main').at(-1)?.status, 'failed');
  assert.ok(protocol.requests[1]!.payload.messages.some(m => typeof m.content === 'string' && m.content.includes('Added groups: mcp:github [mcp]')));

  // Turn 3 succeeds -> STILL delivers `Added groups: mcp:github [mcp]` and ACKs baseline!
  await session.submit('turn-3-ok');
  await session.whenIdle();
  assert.ok(protocol.requests[2]!.payload.messages.some(m => typeof m.content === 'string' && m.content.includes('Added groups: mcp:github [mcp]')));

  // Turn 4: zero change -> NO `<tool_changes>`!
  await session.submit('turn-4-clean');
  await session.whenIdle();
  assert.equal(
    protocol.requests[3]!.payload.messages.some(m => typeof m.content === 'string' && m.content.includes('<tool_changes>')),
    false,
  );

  // Disable `mcp:github` via session override -> WatchStream receives `disabledGroups: ['mcp:github']`!
  await session.setOverrides({ toolGroups: { 'mcp:github': 'disabled' } }, { scope: 'memory' });
  const ev2 = await waitFor(() => toolsChangedEvents[1]);
  assert.deepEqual(ev2.disabledGroups, ['mcp:github']);
  assert.equal(ev2.overridesRev, 1);

  wsAbort.abort();
  await wsLoop;

  // Core turn pinning: start a turn running `slow_core`, then hot-update core `completion.mode` to `'strict'` AND add `mcp:gh2`!
  // Active turn MUST finish with plain reply (core pinned to `open`!), while Step 2 sees `<tool_changes>` for `mcp:gh2`!
  const startedP = Promise.withResolvers<void>();
  const gateP = Promise.withResolvers<void>();
  midTurnToolStarted = () => startedP.resolve();
  midTurnToolGate = gateP.promise;

  await session.submit('pin-test');
  await startedP.promise;

  const dynProfStrict = makeProfile({
    id: 'main',
    tools: ['core_a', 'slow_core'],
    toolPool: { mode: 'dynamic', groups: ['mcp:*'] },
    completion: {
      mode: 'strict',
      outputSchema: { type: 'object', properties: { ok: { type: 'boolean' } }, required: ['ok'] },
    },
  });
  await server.updateSurface({
    profiles: [dynProfStrict],
    toolGroups: { 'mcp:gh2': { tools: [gh2] } },
  });
  gateP.resolve();
  await session.whenIdle();
  // Active turn MUST have completed cleanly with plain reply despite core changing to strict mid-turn!
  const pinnedTurn = session.turns('main').at(-1)!;
  assert.equal(pinnedTurn.status, 'completed');
  if (pinnedTurn.status === 'completed') {
    assert.equal(pinnedTurn.output, 'plain-reply');
  }
  // AND Step 2 of the active turn SAW the new dynamic group `mcp:gh2`!
  assert.ok(
    protocol.requests.at(-1)!.payload.messages.some(m => typeof m.content === 'string' && m.content.includes('Added groups: mcp:gh2 [mcp]')),
  );

  // Offline restart MCP diff: close server, reopen WITHOUT `mcp:gh2`, turn sees `Removed groups: mcp:gh2 [mcp]`!
  await session.close();
  await server.close();

  const protocolRestart = new MockProtocol([{ text: 'after-restart', stop: 'stop' }]);
  const serverRestart = await createAgentServer({
    dataDir,
    profiles: [dynProfOpen],
    providers: [DEFAULT_PROVIDER],
    registeredTools: [coreA, slowCore],
    resolveCredential: () => 'k',
    protocol: protocolRestart,
  });
  t.after(() => serverRestart.close());
  const sReopen = await serverRestart.openSession('S_L7');
  // Rebind because we switched back from strict -> open core profile
  await sReopen.rebind();
  await sReopen.submit('post-offline-check');
  await sReopen.whenIdle();
  assert.ok(
    protocolRestart.requests[0]!.payload.messages.some(m => typeof m.content === 'string' && m.content.includes('Removed groups: mcp:gh2 [mcp]')),
  );
  await sReopen.close();
});

test('v0.8.0 P0-8: 3-point atomic pre-dispatch re-check (pre-approval, post-approval schema/disable, and crash-recovered HITL after core hot-update)', async t => {
  const dataDir = tempDataDir(t, 'solaris-v080-recheck-');

  let execCount = 0;
  let blockerGate = Promise.withResolvers<void>();
  let blockerStarted = Promise.withResolvers<void>();

  const blockerTool = makeSimpleTool('blocker', {
    execute: async () => {
      blockerStarted.resolve();
      await blockerGate.promise;
      return { unblocked: true };
    },
  });

  const guardedToolV1 = makeSimpleTool('guarded_op', {
    kind: 'mcp',
    delivery: 'eager',
    description: 'Guarded v1',
    approvalPolicy: 'always',
    execute: () => {
      execCount += 1;
      return { ran: 'v1' };
    },
  });

  const guardedToolV2ChangedSchema = makeSimpleTool('guarded_op', {
    kind: 'mcp',
    delivery: 'eager',
    description: 'Guarded v2 CHANGED SCHEMA',
    approvalPolicy: 'always',
    execute: () => {
      execCount += 1;
      return { ran: 'v2' };
    },
  });

  const coreHitlV1 = makeSimpleTool('core_hitl', {
    description: 'Core HITL v1',
    approvalPolicy: 'always',
    execute: () => {
      execCount += 1;
      return { core: 'v1' };
    },
  });

  const coreHitlV2 = makeSimpleTool('core_hitl', {
    description: 'Core HITL v2 CHANGED',
    approvalPolicy: 'always',
    execute: () => {
      execCount += 1;
      return { core: 'v2' };
    },
  });

  const profile = makeProfile({
    id: 'main',
    tools: ['blocker', 'core_hitl'],
    toolPool: { mode: 'dynamic', groups: ['mcp:*'], dynamicDelivery: 'eager' },
    toolScheduling: { maxConcurrentTools: 1 }, // serializes blocker before guarded_op!
    humanInteraction: { approvalTimeoutMs: 60_000 },
  });

  const protocol = new MockProtocol(req => {
    const hasReceipt = countNonSyntheticToolReceiptsSinceLastUser(req.payload.messages) > 0;
    const lastUser = [...req.payload.messages].reverse().find(m => m.role === 'user')?.content ?? '';
    if (!hasReceipt && lastUser === 'point-1') {
      return {
        text: '',
        stop: 'tools',
        toolCalls: [
          { id: 'b1', name: 'blocker', arguments: '{}' },
          { id: 'g1', name: 'guarded_op', arguments: '{}' },
        ],
      };
    }
    if (!hasReceipt && lastUser === 'point-2-disable') {
      return { text: '', stop: 'tools', toolCalls: [{ id: 'g2', name: 'guarded_op', arguments: '{}' }] };
    }
    if (!hasReceipt && lastUser === 'point-2-schema') {
      return { text: '', stop: 'tools', toolCalls: [{ id: 'g3', name: 'guarded_op', arguments: '{}' }] };
    }
    if (!hasReceipt && lastUser === 'point-3-crash-hitl') {
      return { text: '', stop: 'tools', toolCalls: [{ id: 'ch1', name: 'core_hitl', arguments: '{}' }] };
    }
    return { text: 'settled', stop: 'stop' };
  });

  const server = await createAgentServer({
    dataDir,
    profiles: [profile],
    providers: [DEFAULT_PROVIDER],
    registeredTools: [blockerTool, coreHitlV1],
    toolGroups: { 'mcp:sec': { tools: [guardedToolV1] } },
    resolveCredential: () => 'k',
    protocol,
  });

  const session = await server.createSession({ sessionId: 'S_RECHECK', profileId: 'main' });

  // Point 1: disable `mcp:sec` while `guarded_op` is queued behind `blocker` BEFORE `evaluateToolApproval`!
  await session.submit('point-1');
  await blockerStarted.promise;
  await session.setOverrides({ toolGroups: { 'mcp:sec': 'disabled' } }, { scope: 'memory' });
  blockerGate.resolve();
  await session.whenIdle();

  assert.equal(execCount, 0, 'Point 1: disabled tool MUST NOT execute');
  assert.equal(session.interactions.listPending().length, 0, 'Point 1: MUST NOT create HITL interaction');
  const p1Fact = session.toolFacts('main').find(f => f.name === 'guarded_op')!;
  assert.equal(p1Fact.status, 'not-executed');
  assert.equal(p1Fact.error?.code, 'tool-disabled');

  // Re-enable `mcp:sec`
  await session.setOverrides({ toolGroups: { 'mcp:sec': 'inherit' } }, { scope: 'memory' });

  // Point 2a: tool disabled AFTER HITL created, BEFORE approval resolved!
  await session.submit('point-2-disable');
  const inter2a = await waitFor(() => session.interactions.listPending({ kind: 'tool_approval' })[0]);
  await session.setOverrides({ toolGroups: { 'mcp:sec': 'disabled' } }, { scope: 'memory' });
  await session.interactions.resolve(inter2a.interactionId, { approved: true });
  await session.whenIdle();

  assert.equal(execCount, 0, 'Point 2a: disabled-during-HITL tool MUST NOT execute');
  const p2aFact = session.toolFacts('main').filter(f => f.name === 'guarded_op').at(-1)!;
  assert.equal(p2aFact.status, 'not-executed');
  assert.equal(p2aFact.error?.code, 'tool-disabled');

  // Re-enable `mcp:sec`
  await session.setOverrides({ toolGroups: { 'mcp:sec': 'inherit' } }, { scope: 'memory' });

  // Point 2b: tool schema changed via `updateSurface` AFTER HITL created, BEFORE approval resolved!
  await session.submit('point-2-schema');
  const inter2b = await waitFor(() => session.interactions.listPending({ kind: 'tool_approval' })[0]);
  await server.updateSurface({ toolGroups: { 'mcp:sec': { tools: [guardedToolV2ChangedSchema] } } });
  await session.interactions.resolve(inter2b.interactionId, { approved: true });
  await session.whenIdle();

  assert.equal(execCount, 0, 'Point 2b: schema-changed-during-HITL tool MUST NOT execute');
  const p2bFact = session.toolFacts('main').filter(f => f.name === 'guarded_op').at(-1)!;
  assert.equal(p2bFact.status, 'not-executed');
  assert.equal(p2bFact.error?.code, 'tool-changed');

  // Point 3: Core hot-update advances BINDING_KEY -> crash/close -> reopen with hot-updated core (`coreHitlV2`) ->
  //          `recover()` resumes surviving unexpired HITL -> approval blocks with `not-executed` / `tool-changed`!
  await session.submit('point-3-crash-hitl');
  const inter3 = await waitFor(() => session.interactions.listPending({ kind: 'tool_approval' })[0]);
  // Hot-update core `core_hitl` schema (sync advances BINDING_KEY while HITL is pending!)
  await server.updateSurface({ registeredTools: [blockerTool, coreHitlV2] });
  // Simulate crash/restart leaving unexpired HITL interaction on disk
  await session.close();
  await server.close();

  const protocolAfterCrash = new MockProtocol([{ text: 'after-hitl-block', stop: 'stop' }]);
  const serverAfterCrash = await createAgentServer({
    dataDir,
    profiles: [profile],
    providers: [DEFAULT_PROVIDER],
    registeredTools: [blockerTool, coreHitlV2],
    resolveCredential: () => 'k',
    protocol: protocolAfterCrash,
  });
  t.after(() => serverAfterCrash.close());

  const recovered = await serverAfterCrash.openSession('S_RECHECK');
  assert.equal(recovered.view().implementation?.compatible, true);
  const report = await recovered.recover();
  assert.equal(report.compatible, true);
  assert.equal(report.pendingInteractions, 1);

  await recovered.interactions.resolve(inter3.interactionId, { approved: true });
  await recovered.whenIdle();

  assert.equal(execCount, 0, 'Point 3: crash-recovered HITL with changed core schema MUST NOT execute');
  const p3Fact = recovered.toolFacts('main').find(f => f.name === 'core_hitl')!;
  assert.equal(p3Fact.status, 'not-executed');
  assert.equal(p3Fact.error?.code, 'tool-changed');
  assert.equal(recovered.turns('main').at(-1)?.status, 'completed');
  // Point 3b: ordinary active turn interrupted by crash right after core hot-update (sync BINDING_KEY)
  // settles conservatively via `recover()` to `failed(recovered-interrupted)` (never half-resumes under new core)!
  const ordStreamEntered = Promise.withResolvers<void>();
  const ordStreamGate = Promise.withResolvers<void>();
  protocolAfterCrash.enqueue({
    text: 'never-sent',
    stop: 'stop',
    onStart: () => ordStreamEntered.resolve(),
    gate: ordStreamGate.promise,
  });
  const sOrd = await serverAfterCrash.createSession({ sessionId: 'S_ORD_CRASH', profileId: 'main' });
  await sOrd.submit('in-flight-turn');
  await ordStreamEntered.promise;
  // Hot-update core `workspaceInstructions` while turn is active -> sync advances `BINDING_KEY` on disk!
  await serverAfterCrash.updateSurface({ workspaceInstructions: 'HOT_CORE_CRASH' });
  // Snapshot journal bytes right here to simulate sudden SIGKILL mid-stream!
  const crashedRaw = readFileSync(join(dataDir, 'sessions', 'S_ORD_CRASH', 'journal.jsonl'));
  ordStreamGate.resolve();
  await sOrd.whenIdle();
  await sOrd.close();

  const crashDir = tempDataDir(t, 'solaris-v080-ordcrash-');
  mkdirSync(join(crashDir, 'sessions', 'S_ORD_CRASH'), { recursive: true });
  writeFileSync(join(crashDir, 'sessions', 'S_ORD_CRASH', 'journal.jsonl'), crashedRaw);
  const serverCrashVerify = await createAgentServer({
    dataDir: crashDir,
    profiles: [profile],
    providers: [DEFAULT_PROVIDER],
    registeredTools: [blockerTool, coreHitlV2],
    workspaceInstructions: 'HOT_CORE_CRASH',
    resolveCredential: () => 'k',
    protocol: new MockProtocol(),
  });
  t.after(() => serverCrashVerify.close());
  const crashedSession = await serverCrashVerify.openSession('S_ORD_CRASH');
  assert.equal(crashedSession.view().implementation?.compatible, true);
  const ordReport = await crashedSession.recover();
  assert.equal(ordReport.compatible, true);
  assert.deepEqual(ordReport.recoveredConversations, ['main']);
  const ordTurn = crashedSession.turns('main').at(-1)!;
  assert.equal(ordTurn.status, 'failed');
  if (ordTurn.status === 'failed') {
    assert.equal(ordTurn.code, 'interrupted-by-crash');
  }
  await crashedSession.close();
  await recovered.close();
});

// ============================================================================
// 8. sideband / probe / compaction / SettleProbe `toolsMode: 'inherit' | 'disabled'` across all 3 wire adapters
// ============================================================================

test('v0.8.0 P0-9: sideband/probe/compaction/SettleProbe toolsMode inherit vs disabled folds tool history cleanly across all 3 wire protocols', async t => {
  const dataDir = tempDataDir(t, 'solaris-v080-sideband-');
  const coreTool = makeSimpleTool('calc');
  const dynTool = makeSimpleTool('gh_lookup', { kind: 'mcp', delivery: 'eager' });
  const deferredTool = makeSimpleTool('doc_search', { kind: 'mcp', delivery: 'deferred' });

  let settleProbeRan = false;
  const profile = makeProfile({
    id: 'main',
    tools: ['calc'],
    toolPool: { mode: 'dynamic', groups: ['mcp:*'], dynamicDelivery: 'eager' },
    context: { compaction: { toolsMode: 'disabled' } },
    completion: {
      mode: 'open',
      onBeforeSettle: async ctx => {
        if (!settleProbeRan) {
          settleProbeRan = true;
          const res = await ctx.probe({
            prompt: 'Verify answer in JSON',
            toolsMode: 'disabled',
            outputSchema: { type: 'object', properties: { ok: { type: 'boolean' } }, required: ['ok'] },
          });
          assert.deepEqual(res.output, { ok: true });
        }
        return { action: 'settle' };
      },
    },
  });

  const capturedSidebandPayloads: ModelPayload[] = [];
  const protocol = new MockProtocol(req => {
    const lastContent = req.payload.messages.at(-1)?.content ?? '';
    if (req.payload.responseFormat?.name === 'compaction') {
      capturedSidebandPayloads.push(req.payload);
      const units = [...lastContent.matchAll(/- (u_\d+) \[/g)].map(m => m[1]!);
      return {
        text: JSON.stringify({
          spans: [{ action: 'compact', startUnitId: units[0], endUnitId: units.at(-1), summary: 'Compacted without tools.', preservedRefs: null }],
        }),
        stop: 'stop',
      };
    }
    if (lastContent.includes('Verify answer') || lastContent.includes('PROBE_')) {
      capturedSidebandPayloads.push(req.payload);
      return { text: JSON.stringify({ ok: true }), stop: 'stop' };
    }
    const hasReceipt = countNonSyntheticToolReceiptsSinceLastUser(req.payload.messages) > 0;
    if (!hasReceipt && lastContent.startsWith('do-tool-work')) {
      return { text: 'calling tool', stop: 'tools', toolCalls: [{ id: 'c_calc', name: 'calc', arguments: '{"v":"42"}' }] };
    }
    return { text: 'final-answer', stop: 'stop' };
  });

  const server = await createAgentServer({
    dataDir,
    profiles: [profile],
    providers: [DEFAULT_PROVIDER],
    registeredTools: [coreTool],
    toolGroups: { 'mcp:gh': { tools: [dynTool] }, 'mcp:docs': { tools: [deferredTool] } },
    resolveCredential: () => 'k',
    protocol,
  });
  t.after(() => server.close());

  const session = await server.createSession({ profileId: 'main' });
  const main = session.conversations.get('main')!;

  // Run Turn 1 with a real tool call + tool receipt AND settleProbe (`toolsMode: 'disabled'`)!
  await main.submit('do-tool-work ' + 'X'.repeat(600));
  await main.whenIdle();
  assert.equal(settleProbeRan, true);

  // SettleProbe payload (index 0) used `toolsMode: 'disabled'` -> ZERO tools, ZERO toolChoice, folded history!
  const settlePayload = capturedSidebandPayloads[0]!;
  assert.equal(settlePayload.tools, undefined);
  assert.equal(settlePayload.toolChoice, undefined);
  assert.doesNotMatch(settlePayload.messages[0]!.content, /deferred_tools|search_tools/);
  assert.equal(settlePayload.messages.some(m => m.role === 'tool'), false);
  assert.equal(settlePayload.messages.some(m => m.role === 'assistant' && m.toolCalls && m.toolCalls.length > 0), false);
  assert.ok(settlePayload.messages.some(m => m.content.includes('[tool_call calc id=c_calc]')));
  assert.ok(settlePayload.messages.some(m => m.content.includes('[tool_result calc id=c_calc]')));

  // Disable `mcp:gh` in session memory, then probe with BOTH `toolsMode: 'inherit'` AND `toolsMode: 'disabled'`!
  await session.setOverrides({ toolGroups: { 'mcp:gh': 'disabled' } }, { scope: 'memory' });

  const inheritRes = await main.probe({
    prompt: 'PROBE_INHERIT',
    toolsMode: 'inherit',
    outputSchema: { type: 'object', properties: { ok: { type: 'boolean' } }, required: ['ok'] },
  });
  const disabledRes = await main.probe({
    prompt: 'PROBE_DISABLED',
    toolsMode: 'disabled',
    outputSchema: { type: 'object', properties: { ok: { type: 'boolean' } }, required: ['ok'] },
  });
  assert.deepEqual(inheritRes.output, { ok: true });
  assert.deepEqual(disabledRes.output, { ok: true });

  const inheritPayload = capturedSidebandPayloads[1]!;
  const disabledPayload = capturedSidebandPayloads[2]!;

  // Inherit keeps tools + toolChoice: 'none', excludes session-disabled `gh_lookup`, and carries ZERO Layer 7 notices!
  assert.equal(inheritPayload.toolChoice, 'none');
  assert.equal(inheritPayload.messages[0]!.content, protocol.requests[0]!.payload.messages[0]!.content);
  assert.match(inheritPayload.messages[0]!.content, /<deferred_tools mode="inline" total="1">/);
  assert.ok(inheritPayload.tools?.some(tool => tool.name === 'search_tools'));
  assert.ok((inheritPayload.tools ?? []).some(x => x.name === 'calc'));
  assert.equal((inheritPayload.tools ?? []).some(x => x.name === 'gh_lookup'), false);
  assert.equal(inheritPayload.messages.some(m => m.content.includes('<tool_changes>')), false);

  // Disabled omits tools & toolChoice AND has strictly smaller budget `estimatedInputTokens`!
  assert.equal(disabledPayload.tools, undefined);
  assert.equal(disabledPayload.toolChoice, undefined);
  assert.doesNotMatch(disabledPayload.messages[0]!.content, /deferred_tools|search_tools/);
  const inheritReqRec = getSessionJournalForInternal(session).records.get(`request:${inheritRes.requestRef}`) as FrozenRequest;
  const disabledReqRec = getSessionJournalForInternal(session).records.get(`request:${disabledRes.requestRef}`) as FrozenRequest;
  assert.ok(
    disabledReqRec.budget.estimatedInputTokens < inheritReqRec.budget.estimatedInputTokens,
    'toolsMode=disabled MUST exclude tools schema from budget estimation',
  );

  // Verify ALL 3 wire adapters serialize `disabledPayload` cleanly with ZERO tool_calls/function_call/tool_use/tool_result!
  const chatBody = wireInput(disabledPayload) as Record<string, unknown>;
  assert.equal('tools' in chatBody, false);
  assert.equal('tool_choice' in chatBody, false);
  const chatMsgs = chatBody.messages as Array<Record<string, unknown>>;
  assert.equal(chatMsgs.some(m => m.role === 'tool' || 'tool_calls' in m), false);

  const respBody = wireOpenaiResponsesInput(disabledPayload);
  assert.equal('tools' in respBody, false);
  assert.equal('tool_choice' in respBody, false);
  const respInput = respBody.input as Array<Record<string, unknown>>;
  assert.equal(respInput.some(item => item.type === 'function_call' || item.type === 'function_call_output'), false);

  const anthBody = wireAnthropicMessagesInput(disabledPayload);
  assert.equal('tools' in anthBody, false);
  assert.equal('tool_choice' in anthBody, false);
  const anthMsgs = anthBody.messages as Array<{ role: string; content: Array<Record<string, unknown>> }>;
  for (const msg of anthMsgs) {
    assert.equal(msg.content.some(b => b.type === 'tool_use' || b.type === 'tool_result'), false);
  }

  // Compaction inherits `profile.context.compaction.toolsMode: 'disabled'`!
  const compOut = await main.compact();
  assert.equal(compOut.compacted, true);
  const compPayload = capturedSidebandPayloads[3]!;
  assert.equal(compPayload.tools, undefined);
  assert.equal(compPayload.toolChoice, undefined);
  assert.doesNotMatch(compPayload.messages[0]!.content, /deferred_tools|search_tools/);

  // Sideband NEVER advanced `<tool_changes>` baseline: Turn 2 still sees `Removed groups: mcp:gh [mcp]`!
  await main.submit('after-sidebands');
  await main.whenIdle();
  assert.ok(
    protocol.requests.at(-1)!.payload.messages.some(m => typeof m.content === 'string' && m.content.includes('Removed groups: mcp:gh [mcp]')),
  );

  // Unused protocol references sanity check
  void chatCompletions;
  void openaiResponses;
  void anthropicMessages;

  await session.close();
});

test('v0.8.0 Review R1-1 (P0-1, P2-4, P2-5b): invalid tool override key fails fast with 400 without corrupting journal, locked memory override preserves overrideScope, and dual toolPool+tools rejected', async t => {
  const dataDir = tempDataDir(t, 'solaris-v080-r1-1-');
  const coreA = makeSimpleTool('core_a');
  const g1Tool = makeSimpleTool('g1_tool', { kind: 'mcp', delivery: 'eager' });
  const profile = makeProfile({ id: 'main', tools: ['core_a'] });

  const server = await createAgentServer({
    dataDir,
    profiles: [profile],
    providers: [DEFAULT_PROVIDER],
    registeredTools: [coreA],
    toolGroups: { 'mcp:g1': { tools: [g1Tool], enabled: true } },
    resolveCredential: () => 'k',
    protocol: new MockProtocol([]),
  });
  t.after(() => server.close());

  const session = await server.createSession({ sessionId: 'S_R1_1', profileId: 'main' });

  // P0-1: malformed tool override names MUST throw 400 invalid-override and NEVER persist to journal!
  for (const badName of ['mcp:bad', 'bad space', 'bad/slash', '']) {
    await assert.rejects(
      () => session.setOverrides({ tools: { [badName]: 'disabled' } }, { scope: 'session' }),
      (e: unknown) => e instanceof ServiceError && e.code === 'invalid-override' && e.status === 400,
    );
  }
  // Confirm journal reopens cleanly with zero corruption.
  await session.close();
  const reopened = await server.openSession('S_R1_1');
  assert.deepEqual(reopened.overrides().session.tools, {});

  // P2-5b: host `conversations.create` passing BOTH custom `toolPool` AND `tools` -> 400 invalid-input.
  await assert.rejects(
    () => reopened.conversations.create({
      parentId: 'main',
      profileId: 'main',
      toolPool: { mode: 'locked', tools: ['core_a'] },
      tools: ['core_a'],
    }),
    (e: unknown) => e instanceof ServiceError && e.code === 'invalid-input' && e.status === 400,
  );

  // P2-4: locked conversation with custom toolPool including a server-enabled dynamic tool:
  // L2 session disables group -> disabled_by_session(session); L3 memory re-enables group -> active(memory)!
  const child = await reopened.conversations.create({
    parentId: 'main',
    profileId: 'main',
    conversationId: 'locked_dyn',
    toolPool: { mode: 'locked', tools: ['core_a', 'g1_tool'] },
  });
  await reopened.setOverrides({ toolGroups: { 'mcp:g1': 'disabled' } }, { scope: 'session' });
  const afterSessDis = child.listTools({ owner: 'registered' }).find(x => x.name === 'g1_tool')!;
  assert.equal(afterSessDis.status, 'disabled_by_session');
  assert.equal(afterSessDis.overrideScope, 'session');

  await reopened.setOverrides({ toolGroups: { 'mcp:g1': 'enabled' } }, { scope: 'memory' });
  const afterMemEn = child.listTools({ owner: 'registered' }).find(x => x.name === 'g1_tool')!;
  assert.equal(afterMemEn.status, 'active');
  assert.equal(afterMemEn.overrideScope, 'memory');

  await reopened.close();
});

test('v0.8.0 Review R1-2 (P1-1): cold-opened incompatible session with offline-deleted profile/model never deadlocks unrelated updateSurface calls', async t => {
  const dataDir = tempDataDir(t, 'solaris-v080-r1-2-');
  const coreA = makeSimpleTool('core_a');
  const dynTool = makeSimpleTool('dyn_x', { kind: 'mcp', delivery: 'eager' });

  const providerWithRetired: Provider = {
    ...DEFAULT_PROVIDER,
    models: [
      ...DEFAULT_PROVIDER.models,
      { id: 'retired-m', contextTokens: 128_000, maxOutputTokens: 4096 },
    ],
  };
  const retiredModelKey = `${DEFAULT_PROVIDER.id}/retired-m`;
  const mainProf = makeProfile({ id: 'main', tools: ['core_a'] });
  const retiredProf = makeProfile({
    id: 'retired_prof',
    tools: ['core_a'],
    models: { default: retiredModelKey, allowed: [retiredModelKey] },
  });

  // Step 1: create session on `retired_prof` + `prov/retired-m`, then shut down server.
  const server1 = await createAgentServer({
    dataDir,
    profiles: [mainProf, retiredProf],
    providers: [providerWithRetired],
    registeredTools: [coreA],
    resolveCredential: () => 'k',
    protocol: new MockProtocol([]),
  });
  const sRetired = await server1.createSession({ sessionId: 'S_COLD_INCOMPAT', profileId: 'retired_prof' });
  await sRetired.close();
  await server1.close();

  // Step 2: restart WITHOUT `retired_prof` and WITHOUT `prov/retired-m`.
  const server2 = await createAgentServer({
    dataDir,
    profiles: [mainProf],
    providers: [DEFAULT_PROVIDER],
    registeredTools: [coreA],
    resolveCredential: () => 'k',
    protocol: new MockProtocol([]),
  });
  t.after(() => server2.close());

  const coldOpened = await server2.openSession('S_COLD_INCOMPAT');
  assert.equal(coldOpened.view().implementation?.compatible, false);

  // Unrelated `updateSurface` MUST succeed while `coldOpened` remains open!
  const upd = await server2.updateSurface({ toolGroups: { 'mcp:new': { tools: [dynTool] } } });
  assert.equal(upd.changed, true);
  assert.equal(upd.generation, 2);

  // Meanwhile, a live compatible session on `main` STILL blocks removing `main` / `openai/gpt-4.1-mini` in THIS update!
  const liveSession = await server2.createSession({ sessionId: 'S_LIVE_MAIN', profileId: 'main' });
  const altProf = makeProfile({ id: 'alt', tools: ['core_a'] });
  await assert.rejects(
    () => server2.updateSurface({ profiles: [altProf], defaultProfileId: 'alt' }),
    (e: unknown) => e instanceof ServiceError && e.code === 'surface-in-use' && e.status === 409,
  );

  await liveSession.close();
  await coldOpened.close();
});

test('v0.8.0 Review R1-3 (P1-2): updateSurface detects endpoint.headers/query and outputLimitField updates on baseUrl providers', async t => {
  const dataDir = tempDataDir(t, 'solaris-v080-r1-3-');
  const capturedProviders: Provider[] = [];
  const protocol = new MockProtocol(req => {
    capturedProviders.push(req.provider);
    return { text: 'ok', stop: 'stop' };
  });

  const server = await createAgentServer({
    dataDir,
    profiles: [makeProfile({ id: 'main', tools: [] })],
    providers: [DEFAULT_PROVIDER],
    registeredTools: [],
    resolveCredential: () => 'k',
    protocol,
  });
  t.after(() => server.close());

  const session = await server.createSession({ sessionId: 'S_PROV_UPD', profileId: 'main' });

  // 1) Add endpoint.headers + endpoint.query to an existing `baseUrl` provider.
  const baseUrlProvider: Provider = {
    id: DEFAULT_PROVIDER.id,
    type: DEFAULT_PROVIDER.type,
    auth: DEFAULT_PROVIDER.auth,
    models: DEFAULT_PROVIDER.models,
    baseUrl: DEFAULT_PROVIDER.baseUrl!,
    endpoint: { headers: { 'X-Tenant': 'acme' }, query: { api_version: '2026-01' } },
  };
  const r1 = await server.updateSurface({ providers: [baseUrlProvider] });
  assert.equal(r1.changed, true);
  assert.equal(r1.generation, 2);

  await session.submit('turn-1');
  await session.whenIdle();
  assert.equal(capturedProviders.at(-1)!.endpoint?.headers?.['X-Tenant'], 'acme');
  assert.equal(capturedProviders.at(-1)!.endpoint?.query?.api_version, '2026-01');

  // Re-applying same normalized header (lowercase key) is a true no-op (`changed === false`).
  const rNoop = await server.updateSurface({
    providers: [{
      id: DEFAULT_PROVIDER.id,
      type: DEFAULT_PROVIDER.type,
      auth: DEFAULT_PROVIDER.auth,
      models: DEFAULT_PROVIDER.models,
      baseUrl: DEFAULT_PROVIDER.baseUrl!,
      endpoint: { headers: { 'x-tenant': 'acme' }, query: { api_version: '2026-01' } },
    }],
  });
  assert.equal(rNoop.changed, false);
  assert.equal(rNoop.generation, 2);

  // 2) Change `outputLimitField` on the same `baseUrl` provider -> MUST be detected (`changed === true`)!
  const provWithMaxTokens: Provider = {
    ...baseUrlProvider,
    outputLimitField: 'max_tokens',
  };
  const r2 = await server.updateSurface({ providers: [provWithMaxTokens] });
  assert.equal(r2.changed, true);
  assert.equal(r2.generation, 3);

  await session.conversations.get('main')!.submit('turn-2');
  await session.whenIdle();
  assert.equal(capturedProviders.at(-1)!.outputLimitField, 'max_tokens');

  await session.close();
});

test('v0.8.0 Review R1-4 (P1-3): pre-Journal first-line check rejects v4 with zero index/manifest.json writes and v6 extended request.result with 409 session-schema-unsupported', async t => {
  const dataDir = tempDataDir(t, 'solaris-v080-r1-4-');
  const server = await createAgentServer({
    dataDir,
    profiles: [makeProfile({ id: 'main', tools: [] })],
    providers: [DEFAULT_PROVIDER],
    registeredTools: [],
    resolveCredential: () => 'k',
    protocol: new MockProtocol([]),
  });
  t.after(() => server.close());

  // 1) Create a v5 session, close it, wipe `index/`, downgrade line 1 to `schemaVersion: 4`.
  const s = await server.createSession({ sessionId: 'S_ZERO_SIDE_EFFECT_V4', profileId: 'main' });
  await s.close();

  const sessionDir = join(dataDir, 'sessions', 'S_ZERO_SIDE_EFFECT_V4');
  const journalPath = join(sessionDir, 'journal.jsonl');
  const indexDir = join(sessionDir, 'index');
  const manifestPath = join(indexDir, 'manifest.json');
  rmSync(indexDir, { recursive: true, force: true });
  assert.equal(existsSync(manifestPath), false);

  const lines = readFileSync(journalPath, 'utf8').trim().split('\n');
  const row0 = JSON.parse(lines[0]!) as { version: number; seq: number; changes: Array<{ id: string; value: Record<string, unknown> }> };
  for (const ch of row0.changes) {
    if (ch.id === 'session:meta') ch.value.schemaVersion = 4;
  }
  lines[0] = JSON.stringify(row0);
  writeFileSync(journalPath, `${lines.join('\n')}\n`, 'utf8');

  await assert.rejects(
    () => server.openSession('S_ZERO_SIDE_EFFECT_V4'),
    (e: unknown) => e instanceof ServiceError && e.code === 'session-schema-unsupported' && e.status === 409 && e.details?.found === 4 && e.details?.supported === 8,
  );
  // Zero disk side effects: `index/manifest.json` MUST NOT have been created!
  assert.equal(existsSync(manifestPath), false);

  // 2) Synthetic v9 journal with an extended future `request.result` record shape (which Journal's
  //    `response.ts` codec would otherwise reject as `503 corrupt-session`!).
  const v9Dir = join(dataDir, 'sessions', 'S_FUTURE_V9_EXT');
  mkdirSync(v9Dir, { recursive: true });
  const v9JournalPath = join(v9Dir, 'journal.jsonl');
  const v9ManifestPath = join(v9Dir, 'index', 'manifest.json');
  const v9Lines = [
    JSON.stringify({
      version: 1,
      seq: 1,
      changes: [
        {
          id: 'session:meta',
          value: {
            sessionId: 'S_FUTURE_V9_EXT',
            schemaVersion: 9,
            rootConversationId: 'main',
            foregroundConversationId: 'main',
            createdAt: new Date().toISOString(),
          },
        },
      ],
    }),
    JSON.stringify({
      version: 1,
      seq: 2,
      changes: [
        {
          id: 'request:req_future_1',
          value: {
            id: 'req_future_1',
            result: {
              // Future v9 responseRef format unrecognized by v8 `response.ts` codec
              responseRef: 'future_v9_non_hex_codec_ref',
              futureExtraField: { nested: true },
            },
          },
        },
      ],
    }),
  ];
  writeFileSync(v9JournalPath, `${v9Lines.join('\n')}\n`, 'utf8');

  for (const op of [
    () => server.openSession('S_FUTURE_V9_EXT'),
    () => server.forkSession('S_FUTURE_V9_EXT'),
    () => server.deleteSession('S_FUTURE_V9_EXT'),
  ]) {
    await assert.rejects(
      op,
      (e: unknown) => e instanceof ServiceError && e.code === 'session-schema-unsupported' && e.status === 409 && e.details?.found === 9 && e.details?.supported === 8,
    );
  }
  assert.equal(existsSync(v9ManifestPath), false);
});

test('v0.8.0 Review R1-5 (P2-3, P2-5c, streaming schema-change): sideband.onComplete allows updateSurface/setOverrides without deadlock, mid-stream schema change fails tool-changed with zero parse execution, and hot-swapped parse closure runs after Point 1', async t => {
  const dataDir = tempDataDir(t, 'solaris-v080-r1-5-');

  let parseV1Calls = 0;
  let execV1Calls = 0;
  let parseV2Calls = 0;
  let execV2Calls = 0;

  const streamToolV1 = makeSimpleTool('stream_op', {
    kind: 'mcp',
    delivery: 'eager',
    description: 'stream op v1',
    parse: args => {
      parseV1Calls += 1;
      return args;
    },
    execute: () => {
      execV1Calls += 1;
      return { v: 1 };
    },
  });

  const streamToolV2ChangedSchema = makeSimpleTool('stream_op', {
    kind: 'mcp',
    delivery: 'eager',
    description: 'stream op v2 CHANGED SCHEMA',
    parse: args => {
      parseV2Calls += 1;
      return args;
    },
    execute: () => {
      execV2Calls += 1;
      return { v: 2 };
    },
  });

  let blockerStarted = Promise.withResolvers<void>();
  let blockerGate = Promise.withResolvers<void>();
  const blocker = makeSimpleTool('blocker', {
    execute: async () => {
      blockerStarted.resolve();
      await blockerGate.promise;
      return { unblocked: true };
    },
  });

  let oldHotParseCalls = 0;
  let newHotParseCalls = 0;
  const hotSwapToolOld = makeSimpleTool('hot_parse_op', {
    kind: 'mcp',
    delivery: 'eager',
    description: 'hot parse op',
    parse: args => {
      oldHotParseCalls += 1;
      return { ...(args as Record<string, unknown>), from: 'old' };
    },
    execute: args => ({ seen: args }),
  });
  const hotSwapToolNew = makeSimpleTool('hot_parse_op', {
    kind: 'mcp',
    delivery: 'eager',
    description: 'hot parse op',
    parse: args => {
      newHotParseCalls += 1;
      return { ...(args as Record<string, unknown>), from: 'new' };
    },
    execute: args => ({ seen: args }),
  });

  const profile = makeProfile({
    id: 'main',
    tools: ['blocker'],
    toolPool: { mode: 'dynamic', groups: ['mcp:*'], dynamicDelivery: 'eager' },
    toolScheduling: { maxConcurrentTools: 1 },
  });

  // Streaming protocol allowing mid-stream hook BEFORE `BatchAdmit`!
  let midStreamHook: (() => Promise<void>) | null = null;
  const protocol = new MockProtocol(async (req, _sig, idx) => {
    if (req.payload.messages.some(m => typeof m.content === 'string' && m.content.includes('sideband-reentry-probe'))) {
      return { text: 'sideband-ok', stop: 'stop' };
    }
    const hasReceipt = countNonSyntheticToolReceiptsSinceLastUser(req.payload.messages) > 0;
    const lastUser = [...req.payload.messages].reverse().find(m => m.role === 'user')?.content ?? '';
    if (!hasReceipt && lastUser === 'trigger-mid-stream-change') {
      if (midStreamHook !== null) {
        const fn = midStreamHook;
        midStreamHook = null;
        await fn();
      }
      return {
        text: '',
        stop: 'tools',
        toolCalls: [{ id: 'tc_stream_1', name: 'stream_op', arguments: '{}' }],
      };
    }
    if (!hasReceipt && lastUser === 'trigger-hot-parse-swap') {
      return {
        text: '',
        stop: 'tools',
        toolCalls: [
          { id: 'tc_blk', name: 'blocker', arguments: '{}' },
          { id: 'tc_hot', name: 'hot_parse_op', arguments: '{}' },
        ],
      };
    }
    return { text: `done-${idx}`, stop: 'stop' };
  });

  const server = await createAgentServer({
    dataDir,
    profiles: [profile],
    providers: [DEFAULT_PROVIDER],
    registeredTools: [blocker],
    toolGroups: {
      'mcp:stream': { tools: [streamToolV1] },
      'mcp:hot': { tools: [hotSwapToolOld] },
    },
    resolveCredential: () => 'k',
    protocol,
  });
  t.after(() => server.close());

  const session = await server.createSession({ sessionId: 'S_R1_5', profileId: 'main' });
  const main = session.conversations.get('main')!;

  // Part A: `sideband.onComplete` runs OUTSIDE `commitMutex`, so calling `server.updateSurface` AND
  // `session.setOverrides({ scope: 'session' })` inside `onComplete` succeeds with ZERO deadlock/409!
  const sbTool = makeSimpleTool('sb_added', { kind: 'mcp', delivery: 'eager' });
  let onCompleteRan = false;
  const sbOutcome = await main.sideband({
    kind: 'reentry-probe',
    directivePrompt: 'sideband-reentry-probe',
    onComplete: async (_out, commit) => {
      const upd = await server.updateSurface({ toolGroups: { 'mcp:sb': { tools: [sbTool] } } });
      assert.equal(upd.changed, true);
      await session.setOverrides({ toolGroups: { 'mcp:sb': 'disabled' } }, { scope: 'session' });
      commit.setConversationMeta('test_ns', { fromOnComplete: true });
      onCompleteRan = true;
    },
  });
  assert.equal(sbOutcome.committed, true);
  assert.equal(onCompleteRan, true);
  assert.equal(session.overrides().session.toolGroups['mcp:sb'], 'disabled');

  // Part B: Change `stream_op`'s schema DURING STREAMING (before `BatchAdmit`)!
  midStreamHook = async () => {
    const r = await server.updateSurface({ toolGroups: { 'mcp:stream': { tools: [streamToolV2ChangedSchema] } } });
    assert.equal(r.changed, true);
  };
  await session.submit('trigger-mid-stream-change');
  await session.whenIdle();

  const streamCalls = [...getSessionJournalForInternal(session).records.entries()]
    .filter(([k]) => k.startsWith('call:'))
    .map(([, v]) => v as Record<string, unknown>)
    .filter(c => c.name === 'stream_op');
  assert.equal(streamCalls.length, 1);
  assert.equal(streamCalls[0]!.status, 'not-executed');
  assert.equal((streamCalls[0]!.error as Record<string, unknown>).code, 'tool-changed');
  assert.equal(parseV1Calls, 0, 'P2-3: stale def.parse MUST NOT execute when Point 1 catches tool-changed');
  assert.equal(parseV2Calls, 0);
  assert.equal(execV1Calls, 0);
  assert.equal(execV2Calls, 0);

  // Part C (P2-3): Hot-swap `hot_parse_op`'s `parse` closure while it is queued behind `blocker`!
  await main.submit('trigger-hot-parse-swap');
  await blockerStarted.promise;
  const swapRes = await server.updateSurface({ toolGroups: { 'mcp:hot': { tools: [hotSwapToolNew] } } });
  assert.equal(swapRes.changed, false, 'closure-only refresh preserves generation');
  blockerGate.resolve();
  await session.whenIdle();

  assert.equal(oldHotParseCalls, 0, 'P2-3: old parse closure MUST NOT run when hot-swapped before start()');
  assert.equal(newHotParseCalls, 1, 'P2-3: fresh hot-swapped parse closure MUST run after Point 1 passes');

  await session.close();
});

test('v0.8.0 Review R2-1 (P1-1): active turn pins core tool across Point 1/2 and Step 2 on core schema hot-update, retired waits for coreV1, and Turn 2 runs coreV2', async t => {
  const dataDir = tempDataDir(t, 'solaris-v080-r2-1-');

  let v1Calls = 0;
  let v2Calls = 0;
  const firstCallStarted = Promise.withResolvers<void>();
  const firstCallGate = Promise.withResolvers<void>();

  const coreV1 = makeSimpleTool('core_op', {
    description: 'core op v1',
    execute: async () => {
      v1Calls += 1;
      if (v1Calls === 1) {
        firstCallStarted.resolve();
        await firstCallGate.promise;
      }
      return { ver: 'v1', n: v1Calls };
    },
  });

  const coreV2 = makeSimpleTool('core_op', {
    description: 'core op v2 CHANGED SCHEMA',
    execute: () => {
      v2Calls += 1;
      return { ver: 'v2', n: v2Calls };
    },
  });

  const profile = makeProfile({
    id: 'main',
    tools: ['core_op'],
    toolScheduling: { maxConcurrentTools: 1 },
  });

  const protocol = new MockProtocol(req => {
    const receipts = countNonSyntheticToolReceiptsSinceLastUser(req.payload.messages);
    const lastUser = [...req.payload.messages].reverse().find(m => m.role === 'user')?.content ?? '';
    if (lastUser === 'turn-1') {
      if (receipts === 0) {
        // Step 1: 2 calls serialized via maxConcurrentTools=1 (#1 in-flight during updateSurface, #2 queued for Point 1/2!)
        return {
          text: '',
          stop: 'tools',
          toolCalls: [
            { id: 'c1', name: 'core_op', arguments: '{}' },
            { id: 'c2', name: 'core_op', arguments: '{}' },
          ],
        };
      }
      if (receipts === 2) {
        // Step 2 of SAME Turn 1: invokes `core_op` again under `pinnedCoreSurface`!
        return {
          text: '',
          stop: 'tools',
          toolCalls: [{ id: 'c3', name: 'core_op', arguments: '{}' }],
        };
      }
      return { text: 'turn-1-done', stop: 'stop' };
    }
    if (lastUser === 'turn-2') {
      if (receipts === 0) {
        return {
          text: '',
          stop: 'tools',
          toolCalls: [{ id: 'c4', name: 'core_op', arguments: '{}' }],
        };
      }
      return { text: 'turn-2-done', stop: 'stop' };
    }
    return { text: 'done', stop: 'stop' };
  });

  const server = await createAgentServer({
    dataDir,
    profiles: [profile],
    providers: [DEFAULT_PROVIDER],
    registeredTools: [coreV1],
    resolveCredential: () => 'k',
    protocol,
  });
  t.after(() => server.close());

  const session = await server.createSession({ sessionId: 'S_R2_1', profileId: 'main' });
  const main = session.conversations.get('main')!;

  // Start Turn 1: c1 starts executing coreV1 and blocks on gate; c2 is queued behind c1!
  await session.submit('turn-1');
  await firstCallStarted.promise;

  // Hot-update core tool schema `coreV1 -> coreV2` mid-turn!
  const upd = await server.updateSurface({ registeredTools: [coreV2] });
  assert.equal(upd.changed, true);

  let retiredResolved = false;
  void upd.retired.then(() => { retiredResolved = true; });
  await new Promise(r => setTimeout(r, 40));
  assert.equal(retiredResolved, false, 'updateSurface().retired MUST wait while coreV1 is in-flight');

  // Release c1 -> c1 finishes, c2 runs through Point 1/2 on pinned coreV1, Step 2 c3 runs on pinned coreV1!
  firstCallGate.resolve();
  await upd.retired;
  assert.equal(retiredResolved, true);
  await session.whenIdle();

  assert.equal(v1Calls, 3, 'in-flight c1, queued Point 1/2 c2, and Step 2 c3 MUST all execute coreV1');
  assert.equal(v2Calls, 0);
  const turn1 = session.turns('main').at(-1)!;
  assert.equal(turn1.status, 'completed');
  const turn1Facts = session.toolFacts('main').filter(f => f.name === 'core_op');
  assert.equal(turn1Facts.length, 3);
  assert.ok(turn1Facts.every(f => f.status === 'succeeded'), 'no false tool-changed failures on pinned core tool');

  // Turn 2 picks up `coreV2` cleanly!
  await main.submit('turn-2');
  await session.whenIdle();

  assert.equal(v1Calls, 3);
  assert.equal(v2Calls, 1, 'Turn 2 MUST execute updated coreV2');
  const turn2Req = protocol.requests.find(r =>
    r.payload.messages.some(m => m.role === 'user' && m.content === 'turn-2')
    && countNonSyntheticToolReceiptsSinceLastUser(r.payload.messages) === 0,
  )!;
  assert.equal(
    turn2Req.payload.tools?.find(x => x.name === 'core_op')?.description,
    'core op v2 CHANGED SCHEMA',
  );

  await session.close();
});

test('v0.8.0 Review R2-2 (P1-2): mid-turn steer/interrupt onto hot-added model rejects atomically against pinnedCoreSurface while active turn stays healthy and followUp executes Turn 2 on m2', async t => {
  const dataDir = tempDataDir(t, 'solaris-v080-r2-2-');

  const holdStarted = Promise.withResolvers<void>();
  const holdGate = Promise.withResolvers<void>();
  let holdAborted = false;

  const holdTool = makeSimpleTool('hold_turn', {
    execute: async (_args, ctx) => {
      holdStarted.resolve();
      const signal = (ctx as { signal: AbortSignal }).signal;
      signal.addEventListener('abort', () => { holdAborted = true; }, { once: true });
      await holdGate.promise;
      return { held: true };
    },
  });

  const provV1: Provider = {
    id: 'prov',
    type: 'chat-completions',
    baseUrl: 'https://example.invalid/v1',
    auth: { scheme: 'bearer', credentialRef: 'key' },
    models: [{ id: 'fast', contextTokens: 32768, maxOutputTokens: 2048 }],
  };
  const provV2: Provider = {
    ...provV1,
    models: [
      ...provV1.models,
      { id: 'm2', contextTokens: 65536, maxOutputTokens: 4096 },
    ],
  };

  const profV1 = makeProfile({
    id: 'main',
    tools: ['hold_turn'],
    models: { default: 'prov/fast', allowed: ['prov/fast'] },
  });
  const profV2 = makeProfile({
    id: 'main',
    tools: ['hold_turn'],
    models: { default: 'prov/fast', allowed: ['prov/fast', 'prov/m2'] },
  });

  const protocol = new MockProtocol(req => {
    const receipts = countNonSyntheticToolReceiptsSinceLastUser(req.payload.messages);
    const lastUser = [...req.payload.messages].reverse().find(m => m.role === 'user')?.content ?? '';
    if (lastUser === 'turn-1' && receipts === 0) {
      return { text: '', stop: 'tools', toolCalls: [{ id: 'h1', name: 'hold_turn', arguments: '{}' }] };
    }
    return { text: `reply-on-${req.payload.model}`, stop: 'stop' };
  });

  const server = await createAgentServer({
    dataDir,
    profiles: [profV1],
    providers: [provV1],
    registeredTools: [holdTool],
    resolveCredential: () => 'k',
    protocol,
  });
  t.after(() => server.close());

  const session = await server.createSession({ sessionId: 'S_R2_2', profileId: 'main' });
  const main = session.conversations.get('main')!;

  // Start Turn 1 pinned to `provV1` / `profV1` (`prov/fast` only) and block inside `hold_turn`.
  await session.submit('turn-1');
  await holdStarted.promise;

  // Hot-add model `prov/m2` into provider + profile allowed list mid-turn!
  const upd = await server.updateSurface({ providers: [provV2], profiles: [profV2] });
  assert.equal(upd.changed, true);

  // Mid-turn `steer` onto newly added `prov/m2` MUST reject atomically at preflight against `pinnedCoreSurface`!
  await assert.rejects(
    () => main.directive('steer', [{ type: 'model', model: 'prov/m2' }]),
    (e: unknown) => e instanceof ServiceError && e.status === 400 && (e.code === 'invalid-model' || e.code === 'model-not-allowed'),
  );

  // Mid-turn `interrupt` onto newly added `prov/m2` MUST ALSO reject atomically BEFORE aborting Turn 1!
  await assert.rejects(
    () => main.directive('interrupt', [{ type: 'model', model: 'prov/m2' }]),
    (e: unknown) => e instanceof ServiceError && e.status === 400 && (e.code === 'invalid-model' || e.code === 'model-not-allowed'),
  );
  assert.equal(holdAborted, false, 'rejected interrupt MUST NOT abort active turn');

  // `followUp` switching to `prov/m2` preflights against LIVE surface -> succeeds and queues for Turn 2!
  const fu = await main.directive('followUp', [
    { type: 'model', model: 'prov/m2' },
    { type: 'message', content: 'run-on-m2' },
  ]);
  assert.equal(fu.accepted, true);

  // Release Turn 1 -> Turn 1 completes cleanly on `prov/fast`, then Turn 2 automatically runs on `prov/m2`!
  holdGate.resolve();
  await session.whenIdle();

  const turns = session.turns('main');
  assert.equal(turns.length, 2);
  assert.equal(turns[0]!.status, 'completed');
  if (turns[0]!.status === 'completed') {
    assert.equal(turns[0]!.output, 'reply-on-fast');
  }
  assert.equal(turns[1]!.status, 'completed');
  if (turns[1]!.status === 'completed') {
    assert.equal(turns[1]!.output, 'reply-on-m2');
  }
  assert.equal(protocol.requests.at(-1)!.payload.model, 'm2');

  await session.close();
});
