/** v0.6.0 integration & adversarial test suite:
 *  1. Universal `CompletionGate` settle policy (`onBeforeSettle`, `settlePresets`, `maxSettleBounces`, `Directive` `settlePolicy`, `ctx.probe()`, `Paused(host_pause)`, child `conversation_observe(wait=true)` non-premature wake, zero fake `role: 'user'`)
 *  2. Optional per-conversation `TaskBoard` (`taskBoard: true | TaskBoardOptions`, `initialTasks`, Lane 1 `task_board` `update | read`, 100% Prefix KV Cache preservation, Layer 7 staleness & post-compaction recovery, `requireCleanOnSettle`, `WatchStream(task_board)` + `activity()` + `taskBoard()`, `rewind`, topological `visibility: 'tree' | 'ancestors' | 'self'`)
 *  3. Dynamic child isolation (`resolveSpawnMetadata`) & all-callback `conversationMetadata` parity (`ApprovalEvaluationContext`, `ToolContext`, `TurnValidationContext`, `TurnSettleContext`) + Confused Deputy rejection
 *  4. Native storage-layer `AgentServer.forkSession` (quiescent & historical `pointId`, active source fork from earlier `pointId`, `>8 KiB` artifact & `.bin` image preservation, `metadata` override, independent concurrent evolution) */
import assert from 'node:assert/strict';
import { randomBytes } from 'node:crypto';
import { existsSync, readdirSync } from 'node:fs';
import { join } from 'node:path';
import test from 'node:test';
import {
  DEFAULT_MAX_SETTLE_BOUNCES,
  DEFAULT_TASK_BOARD_MAX_ITEMS,
  DEFAULT_TASK_BOARD_STALE_STEPS,
  DEFAULT_TASK_BOARD_VISIBILITY,
  RESERVED_TOOL_NAMES,
  ServiceError,
  createAgentServer,
  defineProfile,
  defineTool,
  type ProviderProtocol,
  type WatchEvent,
} from '../src/index.js';
import { wireAnthropicMessagesInput } from '../src/llm/anthropicMessages.js';
import { DEFAULT_PROVIDER, tempDataDir } from './fakes.js';

function makePngBytes(width: number, height: number, payloadBytes = 9000): Buffer {
  const signature = Buffer.from([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a]);
  const ihdrData = Buffer.alloc(13);
  ihdrData.writeUInt32BE(width, 0);
  ihdrData.writeUInt32BE(height, 4);
  ihdrData[8] = 8;
  ihdrData[9] = 2;
  const ihdrChunk = Buffer.alloc(4 + 4 + 13 + 4);
  ihdrChunk.writeUInt32BE(13, 0);
  ihdrChunk.write('IHDR', 4, 'ascii');
  ihdrData.copy(ihdrChunk, 8);

  const idatPayload = randomBytes(payloadBytes);
  const idatChunk = Buffer.alloc(4 + 4 + idatPayload.length + 4);
  idatChunk.writeUInt32BE(idatPayload.length, 0);
  idatChunk.write('IDAT', 4, 'ascii');
  idatPayload.copy(idatChunk, 8);

  const iendChunk = Buffer.from([0x00, 0x00, 0x00, 0x00, 0x49, 0x45, 0x4e, 0x44, 0xae, 0x42, 0x60, 0x82]);
  return Buffer.concat([signature, ihdrChunk, idatChunk, iendChunk]);
}

test('v0.6.0 SettleGate: open mode onBeforeSettle + ctx.probe() bounces in-turn with zero fake user messages and never prematurely wakes parent observe(wait=true)', async t => {
  const dataDir = tempDataDir(t);
  const checkTestsTool = defineTool({
    name: 'run_checks',
    description: 'Run regression checks.',
    parameters: { type: 'object', properties: {} },
    execute: () => ({ passed: true }),
  });

  const probeSystemSnapshots: string[] = [];
  const probeSawCandidateTexts: string[] = [];
  let workerChecksRan = false;

  const workerProfile = defineProfile({
    id: 'worker',
    instructions: 'Complete goal thoroughly.',
    models: { default: 'prov/fast' },
    tools: ['run_checks'],
    completion: {
      mode: 'open',
      maxSettleBounces: 3,
      onBeforeSettle: async ctx => {
        assert.equal(ctx.maxSettleBounces, 3);
        assert.equal(ctx.candidate.kind, 'reply');
        const probeRes = await ctx.probe<{ verified: boolean }>({
          prompt: 'Verify whether run_checks was executed.',
          outputSchema: {
            type: 'object',
            properties: { verified: { type: 'boolean' } },
            required: ['verified'],
          },
        });
        if (!probeRes.output.verified) {
          return {
            action: 'continue',
            feedback: 'You have not run `run_checks` yet. Run it before concluding.',
            source: 'goal-verifier',
          };
        }
        return {
          action: 'settle',
          normalizedOutput: `${ctx.candidate.text} [verified]`,
        };
      },
    },
    retention: 'persistent',
  });

  const coordinatorProfile = defineProfile({
    id: 'coordinator',
    instructions: 'Delegate to worker and observe until settled.',
    models: { default: 'prov/fast' },
    tools: ['run_checks'],
    completion: { mode: 'open' },
    delegation: { allowedProfiles: ['worker'], maxDepth: 2, maxActiveChildren: 2, allowCommunication: true },
  });

  let coordinatorStep = 0;
  let workerStep = 0;
  const foregroundSystems: string[] = [];

  const protocol: ProviderProtocol = {
    async *stream(req) {
      if (req.payload.toolChoice === 'none') {
        probeSystemSnapshots.push(req.payload.messages[0]!.content);
        const secondLast = req.payload.messages[req.payload.messages.length - 2]!;
        if (secondLast.role === 'assistant') {
          probeSawCandidateTexts.push(secondLast.content);
        }
        yield {
          type: 'result',
          text: JSON.stringify({ verified: workerChecksRan }),
          stop: 'stop',
        };
        return;
      }

      const sys = req.payload.messages[0]!.content;
      if (sys.includes('Delegate to worker')) {
        coordinatorStep += 1;
        if (coordinatorStep === 1) {
          yield {
            type: 'result',
            text: '',
            stop: 'tools',
            toolCalls: [
              {
                id: 'sp_1',
                name: 'conversation_spawn',
                arguments: JSON.stringify({
                  conversationId: 'worker_1',
                  profileId: 'worker',
                  prompt: 'Ship feature X',
                }),
              },
            ],
          };
          return;
        }
        if (coordinatorStep === 2) {
          yield {
            type: 'result',
            text: '',
            stop: 'tools',
            toolCalls: [
              {
                id: 'obs_1',
                name: 'conversation_observe',
                arguments: JSON.stringify({
                  conversationIds: ['worker_1'],
                  wait: true,
                  timeoutMs: 10_000,
                }),
              },
            ],
          };
          return;
        }
        yield { type: 'result', text: 'Coordinator received verified worker output.', stop: 'stop' };
        return;
      }

      foregroundSystems.push(sys);
      workerStep += 1;
      if (workerStep === 1) {
        await new Promise(r => setTimeout(r, 40));
        yield { type: 'result', text: 'Draft conclusion without checks.', stop: 'stop' };
        return;
      }
      if (workerStep === 2) {
        const userMsgs = req.payload.messages.filter(m => m.role === 'user');
        assert.equal(userMsgs.length, 1, 'must NEVER inject fake role:user for settle feedback');
        const toolMsgs = req.payload.messages.filter(m => m.role === 'tool');
        assert.ok(toolMsgs.some(m => m.content.includes('run_checks')));
        yield {
          type: 'result',
          text: '',
          stop: 'tools',
          toolCalls: [{ id: 'chk_1', name: 'run_checks', arguments: '{}' }],
        };
        return;
      }
      workerChecksRan = true;
      yield { type: 'result', text: 'All checks passed.', stop: 'stop' };
    },
  };

  const server = await createAgentServer({
    dataDir,
    profiles: [coordinatorProfile, workerProfile],
    providers: [DEFAULT_PROVIDER],
    registeredTools: [checkTestsTool],
    resolveCredential: () => 'secret',
    protocol,
  });

  const session = await server.createSession({ profileId: 'coordinator' });
  const watchEvents: WatchEvent[] = [];
  const watchStream = session.watch();
  const watchCollector = (async () => {
    for await (const ev of watchStream) {
      watchEvents.push(ev);
    }
  })();

  await session.submit('Coordinate feature X');
  await session.whenIdle();
  await watchStream.return();
  await watchCollector;

  const worker = session.conversations.get('worker_1')!;
  const workerTurns = worker.turns();
  assert.equal(workerTurns.length, 1);
  assert.equal(workerTurns[0]!.status, 'completed');
  if (workerTurns[0]!.status === 'completed') {
    assert.equal(workerTurns[0]!.output, 'All checks passed. [verified]');
  }

  const workerCompletedEvents = watchEvents.filter(
    ev => ev.type === 'turn_completed' && ev.conversationId === 'worker_1',
  );
  assert.equal(workerCompletedEvents.length, 1, 'must emit exactly one turn_completed for worker_1');

  const obsFacts = session.toolFacts('main').filter(f => f.name === 'conversation_observe');
  assert.equal(obsFacts.length, 1);
  const obsValue = obsFacts[0]!.value as { reason: string; conversations: Array<{ lastTurnOutput: unknown }> };
  assert.equal(obsValue.reason, 'settled');
  assert.equal(obsValue.conversations[0]!.lastTurnOutput, 'All checks passed. [verified]');

  assert.deepEqual(probeSawCandidateTexts, ['Draft conclusion without checks.', 'All checks passed.']);
  assert.equal(probeSystemSnapshots[0], foregroundSystems[0]);
  assert.equal(foregroundSystems[1], foregroundSystems[0]);

  const rawWorkerMsgs = worker.rawMessages();
  assert.equal(rawWorkerMsgs.filter(m => m.role === 'user').length, 1);
  assert.ok(rawWorkerMsgs.some(m => m.role === 'tool' && m.name === 'completion_settle_feedback' && m.synthetic === true));

  await server.close();
});

test('v0.6.0 SettleGate: runtime Directive settlePolicy presets, cold reopen persistence, maxSettleBounces ceiling, and Paused(host_pause)', async t => {
  assert.equal(DEFAULT_MAX_SETTLE_BOUNCES, 5);
  const dataDir = tempDataDir(t);
  let pauseOnce = true;
  const makeAppProfile = () =>
    defineProfile({
      id: 'agent',
      instructions: 'Flexible agent.',
      models: { default: 'prov/fast' },
      completion: {
        mode: 'open',
        maxSettleBounces: 2,
        settlePresets: {
          loopGuard: () => ({ action: 'continue', feedback: 'Keep iterating.' }),
          reviewGate: () => {
            if (pauseOnce) {
              pauseOnce = false;
              return { action: 'pause', reason: 'awaiting-host-signoff' };
            }
            return { action: 'settle' };
          },
        },
      },
    });

  let callCount = 0;
  const protocol: ProviderProtocol = {
    async *stream() {
      callCount += 1;
      yield { type: 'result', text: `Reply #${callCount}`, stop: 'stop' };
    },
  };

  let server = await createAgentServer({
    dataDir,
    profiles: [makeAppProfile()],
    providers: [DEFAULT_PROVIDER],
    resolveCredential: () => 'secret',
    protocol,
  });

  let session = await server.createSession({ sessionId: 'sess_presets', profileId: 'agent' });
  const main = session.conversations.foreground();

  await assert.rejects(
    () =>
      main.directive('followUp', [
        { type: 'settlePolicy', preset: 'nonexistent' },
        { type: 'message', content: 'hi' },
      ]),
    (err: unknown) => err instanceof ServiceError && err.code === 'invalid-settle-preset' && err.status === 400,
  );
  assert.equal(main.record().activeBinding.settlePreset, undefined);

  await main.directive('followUp', [
    { type: 'settlePolicy', preset: 'loopGuard' },
    { type: 'message', content: 'Run bounded loop' },
  ]);
  await session.whenIdle();
  assert.equal(callCount, 3, '1 initial + 2 bounces = 3 model calls, then safely settled');
  assert.equal(main.record().activeBinding.settlePreset, 'loopGuard');
  assert.equal(main.turns().at(-1)?.status, 'completed');

  await server.close();
  server = await createAgentServer({
    dataDir,
    profiles: [makeAppProfile()],
    providers: [DEFAULT_PROVIDER],
    resolveCredential: () => 'secret',
    protocol,
  });
  session = await server.openSession('sess_presets');
  const reopenedMain = session.conversations.foreground();
  assert.equal(reopenedMain.record().activeBinding.settlePreset, 'loopGuard');

  await reopenedMain.directive('followUp', [
    { type: 'settlePolicy', preset: null },
    { type: 'message', content: 'Single shot now' },
  ]);
  await session.whenIdle();
  assert.equal(callCount, 4, 'preset: null disables settle bounces');
  assert.equal(reopenedMain.record().activeBinding.settlePreset, null);

  await reopenedMain.directive('followUp', [
    { type: 'settlePolicy', preset: 'reviewGate' },
    { type: 'message', content: 'Prepare release' },
  ]);
  await reopenedMain.whenIdle();
  assert.equal(reopenedMain.record().lifecycle, 'paused');
  assert.equal(reopenedMain.record().pauseReason, 'host_pause');
  assert.equal(reopenedMain.phase(), 'Paused');

  await reopenedMain.steer('Approved by host, finalize.');
  await session.whenIdle();
  assert.equal(reopenedMain.record().lifecycle, 'idle');
  assert.equal(reopenedMain.record().pauseReason, undefined);
  assert.equal(reopenedMain.turns().at(-1)?.status, 'completed');

  await server.close();
});

test('v0.6.0 TaskBoard: default tree config, initialTasks, ImmediateControl co-batching, 100% KV prefix stability, stale & post-compaction Layer 7 projection, requireCleanOnSettle, WatchStream, and rewind', async t => {
  assert.ok(RESERVED_TOOL_NAMES.includes('task_board'));
  assert.equal(DEFAULT_TASK_BOARD_VISIBILITY, 'tree');
  assert.equal(DEFAULT_TASK_BOARD_STALE_STEPS, 4);
  assert.equal(DEFAULT_TASK_BOARD_MAX_ITEMS, 24);

  assert.throws(
    () =>
      defineTool({
        name: 'task_board',
        description: 'Collision attempt',
        parameters: { type: 'object', properties: {} },
        execute: () => ({}),
      }),
    (err: unknown) => err instanceof ServiceError && err.code === 'reserved-tool-name',
  );

  const dataDir = tempDataDir(t);
  const workTool = defineTool({
    name: 'step_work',
    description: 'Perform one unit of domain work.',
    parameters: { type: 'object', properties: { n: { type: 'integer' } }, required: ['n'] },
    execute: (args: { n: number }) => ({ stepDone: args.n, pad: 'X'.repeat(400) }),
  });

  const boardOffProfile = defineProfile({
    id: 'no_board',
    instructions: 'Plain profile without task board.',
    models: { default: 'prov/fast' },
    tools: ['step_work'],
  });
  assert.equal(boardOffProfile.taskBoard, undefined);

  const boardOnProfile = defineProfile({
    id: 'with_board',
    instructions: 'Profile with task board.',
    models: { default: 'prov/fast' },
    tools: ['step_work'],
    toolScheduling: { maxConcurrentTools: 1 },
    taskBoard: true,
  });
  assert.deepEqual(boardOnProfile.taskBoard, {
    visibility: 'tree',
    staleStepsReminder: 4,
    requireCleanOnSettle: true,
    maxItems: 24,
  });

  const seenSystems: string[] = [];
  const seenToolSets: string[][] = [];
  const seenNotices: Array<string | null> = [];
  let turnStep = 0;

  const protocol: ProviderProtocol = {
    async *stream(req) {
      if (req.payload.responseFormat?.name === 'compaction') {
        const prompt = req.payload.messages.at(-1)!.content;
        const units = [...prompt.matchAll(/- (u_\d+) \[/g)].map(m => m[1]!);
        yield {
          type: 'result',
          text: JSON.stringify({
            spans: [{ action: 'compact', startUnitId: units[0], endUnitId: units.at(-1), summary: 'Compacted earlier board setup.' }],
          }),
          stop: 'stop',
        };
        return;
      }

      const sys = req.payload.messages[0]!.content;
      if (sys.includes('Plain profile without task board.')) {
        assert.ok(!(req.payload.tools ?? []).some(t => t.name === 'task_board'));
        assert.ok(!sys.includes('task_board_guidance'));
        yield { type: 'result', text: 'Done plain.', stop: 'stop' };
        return;
      }

      seenSystems.push(sys);
      seenToolSets.push((req.payload.tools ?? []).map(t => t.name));
      const tailMsg = req.payload.messages.at(-1)!;
      const prevMsg = req.payload.messages.at(-2);
      const isBoardNotice =
        tailMsg.role === 'tool'
        && prevMsg?.role === 'assistant'
        && prevMsg.toolCalls?.[0]?.name === 'task_board_notice';
      seenNotices.push(isBoardNotice ? tailMsg.content : null);

      turnStep += 1;
      if (turnStep === 1) {
        assert.ok(isBoardNotice && tailMsg.content.includes('<task_board rev="1">'));
        assert.ok(tailMsg.content.includes('Audit auth'));
        yield {
          type: 'result',
          text: '',
          stop: 'tools',
          toolCalls: [
            {
              id: 'tb_1',
              name: 'task_board',
              arguments: JSON.stringify({
                action: 'update',
                items: [
                  { id: 't1', title: 'Audit auth', status: 'in_progress', note: 'Checking tokens' },
                  { id: 't2', title: 'Write tests', status: 'pending' },
                ],
              }),
            },
            { id: 'w_1', name: 'step_work', arguments: '{"n":1}' },
          ],
        };
        return;
      }
      if (turnStep >= 2 && turnStep <= 5) {
        yield {
          type: 'result',
          text: '',
          stop: 'tools',
          toolCalls: [{ id: `w_${turnStep}`, name: 'step_work', arguments: JSON.stringify({ n: turnStep }) }],
        };
        return;
      }
      if (turnStep === 6) {
        assert.ok(isBoardNotice && tailMsg.content.includes('reason="stale"'));
        assert.ok(tailMsg.content.includes('steps="4"'));
        yield { type: 'result', text: 'Premature finish with dangling in_progress.', stop: 'stop' };
        return;
      }
      if (turnStep === 7) {
        const lastTool = req.payload.messages.filter(m => m.role === 'tool').at(-1);
        assert.ok(lastTool?.content.includes('task-board-in-progress'));
        yield {
          type: 'result',
          text: '',
          stop: 'tools',
          toolCalls: [
            {
              id: 'tb_2',
              name: 'task_board',
              arguments: JSON.stringify({
                action: 'update',
                items: [
                  { id: 't1', title: 'Audit auth', status: 'done' },
                  { id: 't2', title: 'Write tests', status: 'done' },
                ],
              }),
            },
          ],
        };
        return;
      }
      if (turnStep === 8) {
        yield { type: 'result', text: 'All tasks cleanly completed.', stop: 'stop' };
        return;
      }
      assert.ok(isBoardNotice && tailMsg.content.includes('<task_board rev="3">'));
      yield { type: 'result', text: 'Post-compaction turn done.', stop: 'stop' };
    },
  };

  const server = await createAgentServer({
    dataDir,
    profiles: [boardOnProfile, boardOffProfile],
    providers: [DEFAULT_PROVIDER],
    registeredTools: [workTool],
    resolveCredential: () => 'secret',
    protocol,
  });

  const plainSession = await server.createSession({ profileId: 'no_board' });
  await plainSession.submit('Hello');
  await plainSession.whenIdle();
  assert.equal(plainSession.taskBoard(), null);

  const session = await server.createSession({
    profileId: 'with_board',
    initialTasks: [
      { id: 't1', title: 'Audit auth', status: 'pending' },
      { id: 't2', title: 'Write tests', status: 'pending' },
    ],
  });
  assert.equal(session.taskBoard()?.rev, 1);
  assert.equal(session.activity().conversations[0]!.activeHeadline, null);
  assert.equal(session.activity().conversations[0]!.taskBoard?.total, 2);

  const boardEvents: Extract<WatchEvent, { type: 'task_board' }>[] = [];
  const watch = session.watch();
  const collectPromise = (async () => {
    for await (const ev of watch) {
      if (ev.type === 'task_board') boardEvents.push(ev);
    }
  })();

  const spStart = session.safePoints().at(-1)!.pointId;

  await session.submit('Execute plan');
  await session.whenIdle();

  assert.equal(seenSystems.length, 8);
  for (const s of seenSystems) assert.equal(s, seenSystems[0]);
  for (const ts of seenToolSets) assert.deepEqual(ts, seenToolSets[0]);

  assert.deepEqual(seenNotices.slice(1, 5), [null, null, null, null]);

  assert.equal(boardEvents.length, 2);
  assert.equal(boardEvents[0]!.rev, 2);
  assert.equal(boardEvents[0]!.activeHeadline, 'Audit auth');
  assert.equal(boardEvents[1]!.rev, 3);
  assert.equal(boardEvents[1]!.summary.done, 2);

  const compacted = await session.compact();
  assert.equal(compacted.compacted, true);
  await session.submit('Continue after compaction');
  await session.whenIdle();
  assert.equal(turnStep, 9);

  await session.rewind(spStart);
  assert.equal(session.taskBoard()?.rev, 1);
  assert.equal(session.taskBoard()?.summary.done, 0);

  await watch.return();
  await collectPromise;
  await server.close();
});

test('v0.6.0 TaskBoard visibility (`tree` | `ancestors` | `self`) & zero-sampling `conversation_observe` summary', async t => {
  const dataDir = tempDataDir(t);
  const coordProfile = defineProfile({
    id: 'coord',
    instructions: 'Coordinator',
    models: { default: 'prov/fast' },
    delegation: { allowedProfiles: ['child_tree', 'child_anc', 'child_self'], maxDepth: 2, maxActiveChildren: 4, allowCommunication: true },
    taskBoard: true,
  });
  const childTreeProfile = defineProfile({
    id: 'child_tree',
    instructions: 'Tree child',
    models: { default: 'prov/fast' },
    taskBoard: { visibility: 'tree', requireCleanOnSettle: false },
  });
  const childAncProfile = defineProfile({
    id: 'child_anc',
    instructions: 'Ancestors child',
    models: { default: 'prov/fast' },
    taskBoard: { visibility: 'ancestors', requireCleanOnSettle: false },
  });
  const childSelfProfile = defineProfile({
    id: 'child_self',
    instructions: 'Self-only child',
    models: { default: 'prov/fast' },
    taskBoard: { visibility: 'self', requireCleanOnSettle: false },
  });

  let peerStep = 0;
  const protocol: ProviderProtocol = {
    async *stream(req) {
      const sys = req.payload.messages[0]!.content;
      if (sys.includes('Tree child')) {
        peerStep += 1;
        if (peerStep === 1) {
          yield {
            type: 'result',
            text: '',
            stop: 'tools',
            toolCalls: [
              { id: 'r_anc', name: 'task_board', arguments: JSON.stringify({ action: 'read', conversationId: 'c_anc' }) },
              { id: 'r_self', name: 'task_board', arguments: JSON.stringify({ action: 'read', conversationId: 'c_self' }) },
              { id: 'w_other', name: 'task_board', arguments: JSON.stringify({ action: 'update', conversationId: 'c_anc', items: [] }) },
            ],
          };
          return;
        }
        yield { type: 'result', text: 'Peer checks done.', stop: 'stop' };
        return;
      }
      yield { type: 'result', text: 'Done.', stop: 'stop' };
    },
  };

  const server = await createAgentServer({
    dataDir,
    profiles: [coordProfile, childTreeProfile, childAncProfile, childSelfProfile],
    providers: [DEFAULT_PROVIDER],
    resolveCredential: () => 'secret',
    protocol,
  });

  const session = await server.createSession({ profileId: 'coord' });
  await session.conversations.create({
    conversationId: 'c_tree',
    profileId: 'child_tree',
    initialTasks: [{ id: '1', title: 'Public indexing', status: 'in_progress' }],
  });
  const ancHandle = await session.conversations.create({
    conversationId: 'c_anc',
    profileId: 'child_anc',
    initialTasks: [{ id: '1', title: 'Ancestor-visible work', status: 'in_progress' }],
  });
  await session.conversations.create({
    conversationId: 'c_self',
    profileId: 'child_self',
    initialTasks: [{ id: '1', title: 'Secret internal step', status: 'in_progress' }],
  });
  assert.equal(ancHandle.taskBoard()?.activeHeadline, 'Ancestor-visible work');

  const treeHandle = session.conversations.get('c_tree')!;
  await treeHandle.followUp('Check sibling boards');
  await treeHandle.whenIdle();
  const siblingFacts = session.toolFacts('c_tree').filter(f => f.name === 'task_board');
  assert.equal(siblingFacts.length, 3);
  for (const f of siblingFacts) {
    assert.equal(f.status, 'failed');
    assert.equal(f.error?.code, 'board-access-denied');
  }

  let coordDone = false;
  const coordProtocol: ProviderProtocol = {
    async *stream() {
      if (!coordDone) {
        coordDone = true;
        yield {
          type: 'result',
          text: '',
          stop: 'tools',
          toolCalls: [
            {
              id: 'obs_1',
              name: 'conversation_observe',
              arguments: JSON.stringify({ conversationIds: ['c_tree', 'c_anc', 'c_self'], wait: false }),
            },
            {
              id: 'read_tree',
              name: 'task_board',
              arguments: JSON.stringify({ action: 'read', conversationId: 'c_tree' }),
            },
            {
              id: 'read_self_denied',
              name: 'task_board',
              arguments: JSON.stringify({ action: 'read', conversationId: 'c_self' }),
            },
          ],
        };
        return;
      }
      yield { type: 'result', text: 'Observed.', stop: 'stop' };
    },
  };
  await server.close();

  const server2 = await createAgentServer({
    dataDir,
    profiles: [coordProfile, childTreeProfile, childAncProfile, childSelfProfile],
    providers: [DEFAULT_PROVIDER],
    resolveCredential: () => 'secret',
    protocol: coordProtocol,
  });
  const reopened = await server2.openSession(session.sessionId);
  await reopened.submit('Inspect children');
  await reopened.whenIdle();

  const obsFact = reopened.toolFacts('main').find(f => f.name === 'conversation_observe')!;
  const obsItems = (obsFact.value as {
    conversations: Array<{ conversationId: string; activeHeadline?: string | null; taskBoard?: { inProgress: number } }>;
  }).conversations;
  const byId = new Map(obsItems.map(i => [i.conversationId, i]));
  assert.equal(byId.get('c_tree')?.activeHeadline, 'Public indexing');
  assert.equal(byId.get('c_anc')?.activeHeadline, 'Ancestor-visible work');
  assert.equal(byId.get('c_self')?.activeHeadline, undefined, 'visibility:self must not leak to parent observe');
  assert.equal(byId.get('c_self')?.taskBoard, undefined);

  const mainBoardReads = reopened.toolFacts('main').filter(f => f.name === 'task_board');
  assert.equal(mainBoardReads[0]!.status, 'succeeded');
  assert.equal(mainBoardReads[1]!.status, 'failed');
  assert.equal(mainBoardReads[1]!.error?.code, 'board-access-denied');

  await server2.close();
});

test('v0.6.0 resolveSpawnMetadata & all-callback conversationMetadata parity + Confused Deputy rejection', async t => {
  const dataDir = tempDataDir(t);
  const seenApprovalMeta: Array<Record<string, unknown> | undefined> = [];
  const seenToolMeta: Array<Record<string, unknown> | undefined> = [];
  const seenValidateMeta: Array<Record<string, unknown> | undefined> = [];
  const seenSettleMeta: Array<Record<string, unknown> | undefined> = [];
  let hookCalls = 0;

  const writeFileTool = defineTool({
    name: 'write_isolated',
    description: 'Write inside isolated worktree.',
    parameters: { type: 'object', properties: { file: { type: 'string' } }, required: ['file'] },
    approvalPolicy: (_args, ctx) => {
      seenApprovalMeta.push(ctx.conversationMetadata ? { ...ctx.conversationMetadata } : undefined);
      return { status: 'allow' };
    },
    execute: (_args, ctx) => {
      seenToolMeta.push(ctx.conversationMetadata ? { ...ctx.conversationMetadata } : undefined);
      return { worktree: ctx.conversationMetadata?.worktree };
    },
  });

  const childProfile = defineProfile({
    id: 'isolated_worker',
    instructions: 'Isolated worker.',
    models: { default: 'prov/fast' },
    tools: ['write_isolated'],
    completion: {
      mode: 'strict',
      outputSchema: {
        type: 'object',
        properties: { done: { type: 'boolean' } },
        required: ['done'],
      },
      validate: (_cand, ctx) => {
        seenValidateMeta.push(ctx.conversationMetadata ? { ...ctx.conversationMetadata } : undefined);
        return { accepted: true };
      },
      onBeforeSettle: ctx => {
        seenSettleMeta.push(ctx.conversationMetadata ? { ...ctx.conversationMetadata } : undefined);
        return { action: 'settle' };
      },
    },
  });

  const parentProfile = defineProfile({
    id: 'parent',
    instructions: 'Parent coordinator.',
    models: { default: 'prov/fast' },
    tools: ['write_isolated'],
    delegation: { allowedProfiles: ['isolated_worker'], maxDepth: 2, maxActiveChildren: 3, allowCommunication: true },
  });

  let parentStep = 0;
  const childSteps = new Map<string, number>();

  const protocol: ProviderProtocol = {
    async *stream(req) {
      const sys = req.payload.messages[0]!.content;
      if (sys.includes('Parent coordinator.')) {
        parentStep += 1;
        if (parentStep === 1) {
          yield {
            type: 'result',
            text: '',
            stop: 'tools',
            toolCalls: [
              {
                id: 'forged_meta',
                name: 'conversation_spawn',
                arguments: JSON.stringify({
                  conversationId: 'evil',
                  profileId: 'isolated_worker',
                  prompt: 'hack',
                  metadata: { worktree: '/root' },
                }),
              },
              {
                id: 'bad_prof',
                name: 'conversation_spawn',
                arguments: JSON.stringify({
                  conversationId: 'bad',
                  profileId: 'parent',
                  prompt: 'disallowed profile',
                }),
              },
            ],
          };
          return;
        }
        if (parentStep === 2) {
          assert.equal(hookCalls, 0, 'invalid/unauthorized spawns must NEVER invoke resolveSpawnMetadata');
          yield {
            type: 'result',
            text: '',
            stop: 'tools',
            toolCalls: [
              {
                id: 'sp_a',
                name: 'conversation_spawn',
                arguments: JSON.stringify({
                  conversationId: 'w_a',
                  profileId: 'isolated_worker',
                  prompt: 'Task A',
                }),
              },
              {
                id: 'sp_b',
                name: 'conversation_spawn',
                arguments: JSON.stringify({
                  conversationId: 'w_b',
                  profileId: 'isolated_worker',
                  prompt: 'Task B',
                }),
              },
            ],
          };
          return;
        }
        yield { type: 'result', text: 'Spawned both.', stop: 'stop' };
        return;
      }

      const userPrompt = req.payload.messages.find(m => m.role === 'user')!.content;
      const step = (childSteps.get(userPrompt) ?? 0) + 1;
      childSteps.set(userPrompt, step);
      if (step === 1) {
        yield {
          type: 'result',
          text: '',
          stop: 'tools',
          toolCalls: [{ id: 'wr_1', name: 'write_isolated', arguments: '{"file":"index.ts"}' }],
        };
        return;
      }
      yield {
        type: 'result',
        text: '',
        stop: 'tools',
        toolCalls: [{ id: 'sub_1', name: 'submit_turn_output', arguments: '{"done":true}' }],
      };
    },
  };

  const server = await createAgentServer({
    dataDir,
    profiles: [parentProfile, childProfile],
    providers: [DEFAULT_PROVIDER],
    registeredTools: [writeFileTool],
    resolveCredential: () => 'secret',
    protocol,
    resolveSpawn: async ctx => {
      hookCalls += 1;
      assert.deepEqual(ctx.parentMetadata, { tenant: 'acme', worktree: '/tmp/wt-main' });
      await new Promise(r => setTimeout(r, 10));
      return {
        metadata: {
          tenant: ctx.parentMetadata?.tenant,
          worktree: `/tmp/wt-${ctx.childConversationId}`,
        },
      };
    },
  });

  const session = await server.createSession({
    profileId: 'parent',
    metadata: { tenant: 'acme', worktree: '/tmp/wt-main' },
  });
  await session.submit('Run isolated workers');
  await session.whenIdle();

  assert.equal(hookCalls, 2);
  assert.deepEqual(session.conversations.get('w_a')!.record().metadata, {
    tenant: 'acme',
    worktree: '/tmp/wt-w_a',
  });
  assert.deepEqual(session.conversations.get('w_b')!.record().metadata, {
    tenant: 'acme',
    worktree: '/tmp/wt-w_b',
  });

  const sortByWt = (arr: Array<Record<string, unknown> | undefined>) =>
    [...arr].sort((a, b) => String(a?.worktree).localeCompare(String(b?.worktree)));
  const expected = [
    { tenant: 'acme', worktree: '/tmp/wt-w_a' },
    { tenant: 'acme', worktree: '/tmp/wt-w_b' },
  ];
  assert.deepEqual(sortByWt(seenApprovalMeta), expected);
  assert.deepEqual(sortByWt(seenToolMeta), expected);
  assert.deepEqual(sortByWt(seenValidateMeta), expected);
  assert.deepEqual(sortByWt(seenSettleMeta), expected);

  await server.close();
});

test('v0.6.0 forkSession: error guards, historical safe-point fork while source advances, >8KiB artifact & .bin image hardlink/copy, and independent concurrent evolution', async t => {
  const dataDir = tempDataDir(t);
  const bigDumpTool = defineTool({
    name: 'big_dump',
    description: 'Emit >52 KiB tool output stored in .artifacts/ with p1 continuation.',
    parameters: { type: 'object', properties: {} },
    execute: () => 'ARTIFACT_HEADER:' + 'Z'.repeat(60_000) + ':ARTIFACT_TAIL',
  });

  const profile = defineProfile({
    id: 'fork_agent',
    instructions: 'Forkable visual & artifact agent.',
    models: { default: 'mock/vision' },
    tools: ['big_dump'],
    taskBoard: { visibility: 'tree', requireCleanOnSettle: false },
  });

  const providers = [
    {
      id: 'mock',
      type: 'chat-completions' as const,
      baseUrl: 'https://mock.local/v1',
      auth: { scheme: 'bearer' as const, credentialRef: 'k' },
      models: [
        {
          id: 'vision',
          contextTokens: 128_000,
          maxOutputTokens: 16_384,
          inputModalities: ['text' as const, 'image' as const],
        },
      ],
    },
  ];

  let capturedArtifactRef = '';
  const slowTurn3Started = Promise.withResolvers<void>();
  const releaseSlowTurn3 = Promise.withResolvers<void>();

  const protocol: ProviderProtocol = {
    async *stream(req) {
      const lastUser = [...req.payload.messages].reverse().find(m => m.role === 'user')!;
      if (lastUser.content.includes('Turn 1: produce big artifact')) {
        const hasTool = req.payload.messages.at(-1)?.role === 'tool';
        if (!hasTool) {
          yield {
            type: 'result',
            text: '',
            stop: 'tools',
            toolCalls: [
              { id: 'bd_1', name: 'big_dump', arguments: '{}' },
              {
                id: 'tb_1',
                name: 'task_board',
                arguments: JSON.stringify({
                  action: 'update',
                  items: [{ id: 'k1', title: 'Turn 1 milestone', status: 'done' }],
                }),
              },
            ],
          };
          return;
        }
        const dumpReceipt = req.payload.messages.find(m => m.role === 'tool' && m.callId === 'bd_1')!;
        const match = /"artifactRef":"([^"]+)"/.exec(dumpReceipt.content);
        assert.ok(match, `expected truncated artifactRef in receipt: ${dumpReceipt.content.slice(0, 200)}`);
        capturedArtifactRef = match[1]!;
        yield { type: 'result', text: 'Turn1Done:' + 'R'.repeat(9000), stop: 'stop' };
        return;
      }

      if (lastUser.content.includes('Turn 2 on S1')) {
        const hasTool = req.payload.messages.at(-1)?.role === 'tool';
        if (!hasTool) {
          yield {
            type: 'result',
            text: '',
            stop: 'tools',
            toolCalls: [
              {
                id: 'tb_2',
                name: 'task_board',
                arguments: JSON.stringify({
                  action: 'update',
                  items: [
                    { id: 'k1', title: 'Turn 1 milestone', status: 'done' },
                    { id: 'k2', title: 'Turn 2 S1 only', status: 'done' },
                  ],
                }),
              },
            ],
          };
          return;
        }
        yield { type: 'result', text: 'S1 Turn 2 finished.', stop: 'stop' };
        return;
      }

      if (lastUser.content.includes('Slow Turn 3 on S1')) {
        slowTurn3Started.resolve();
        await releaseSlowTurn3.promise;
        yield { type: 'result', text: 'S1 Turn 3 finished.', stop: 'stop' };
        return;
      }

      if (lastUser.content.includes('Forked S2 read artifact')) {
        const lastMsg = req.payload.messages.at(-1)!;
        if (lastMsg.role !== 'tool') {
          const firstUser = req.payload.messages.find(m => m.role === 'user')!;
          assert.ok(firstUser.parts?.some(p => p.type === 'image' && (p.data?.length ?? 0) > 100));
          yield {
            type: 'result',
            text: '',
            stop: 'tools',
            toolCalls: [
              {
                id: 'ra_1',
                name: 'read_artifact',
                arguments: JSON.stringify({ artifactRef: capturedArtifactRef, offset: 0, limit: 128 }),
              },
            ],
          };
          return;
        }
        assert.ok(lastMsg.content.includes('ARTIFACT_HEADER:'));
        yield { type: 'result', text: 'S2 successfully read Turn 1 artifact!', stop: 'stop' };
        return;
      }

      yield { type: 'result', text: 'Fallback.', stop: 'stop' };
    },
  };

  const server = await createAgentServer({
    dataDir,
    profiles: [profile],
    providers,
    registeredTools: [bigDumpTool],
    resolveCredential: () => 'secret',
    protocol,
  });

  await assert.rejects(
    () => server.forkSession('missing_session'),
    (err: unknown) => err instanceof ServiceError && err.code === 'session-not-found' && err.status === 404,
  );

  const pngBase64 = makePngBytes(64, 64, 9500).toString('base64');
  const s1 = await server.createSession({
    sessionId: 'S1',
    profileId: 'fork_agent',
    metadata: { origin: 's1' },
  });

  await s1.submit([
    { type: 'text', text: 'Turn 1: produce big artifact' },
    { type: 'image', mediaType: 'image/png', data: pngBase64 },
  ]);
  await s1.whenIdle();
  assert.ok(capturedArtifactRef !== '');
  const p1 = s1.safePoints().at(-1)!.pointId;

  await assert.rejects(
    () => server.forkSession('S1', { newSessionId: 'S1' }),
    (err: unknown) => err instanceof ServiceError && err.code === 'session-already-exists' && err.status === 409,
  );
  await assert.rejects(
    () => server.forkSession('S1', { pointId: 'nonexistent_point', newSessionId: 'S_bad' }),
    (err: unknown) => err instanceof ServiceError && err.code === 'safe-point-not-found' && err.status === 404,
  );

  await s1.submit('Turn 2 on S1');
  await s1.whenIdle();
  assert.equal(s1.turns().length, 2);
  assert.equal(s1.taskBoard()?.rev, 2);

  await s1.submit('Slow Turn 3 on S1');
  await slowTurn3Started.promise;

  await assert.rejects(
    () => server.forkSession('S1', { newSessionId: 'S_busy_fail' }),
    (err: unknown) => err instanceof ServiceError && err.code === 'session-busy' && err.status === 409,
  );

  const s2 = await server.forkSession('S1', {
    pointId: p1,
    newSessionId: 'S2',
    metadata: { origin: 's2-fork', branchTag: 'experiment' },
  });

  assert.equal(s2.sessionId, 'S2');
  assert.equal(s2.view().sessionId, 'S2');
  assert.deepEqual(s2.view().metadata, { origin: 's2-fork', branchTag: 'experiment' });
  // v0.11.0: forkSession({ metadata }) overrides ONLY session:meta.metadata and preserves conversation:<root>.metadata!
  assert.deepEqual(s2.conversations.foreground().record().metadata, {
    origin: 's1',
  });
  const s2InitialTurns = s2.turns();
  assert.equal(s2InitialTurns.length, 1, 'S2 must only contain Turn 1 up to P1');
  assert.equal(s2InitialTurns[0]!.status, 'completed');
  if (s2InitialTurns[0]!.status === 'completed') {
    assert.ok(String(s2InitialTurns[0]!.output).startsWith('Turn1Done:'));
  }
  assert.equal(s2.taskBoard()?.rev, 1, 'S2 TaskBoard must be at Turn 1 rev=1');

  await s2.submit('Forked S2 read artifact');
  await s2.whenIdle();
  const s2FinalTurns = s2.turns();
  assert.equal(s2FinalTurns.length, 2);
  assert.equal(s2FinalTurns[1]!.status, 'completed');
  if (s2FinalTurns[1]!.status === 'completed') {
    assert.equal(s2FinalTurns[1]!.output, 'S2 successfully read Turn 1 artifact!');
  }

  releaseSlowTurn3.resolve();
  await s1.whenIdle();
  assert.equal(s1.turns().length, 3);
  assert.deepEqual(s1.view().metadata, { origin: 's1' });

  const s3 = await server.forkSession('S2', { newSessionId: 'S3' });
  assert.equal(s3.view().sessionId, 'S3');
  assert.equal(s3.turns().length, 2);
  assert.deepEqual(server.listSessions(), ['S1', 'S2', 'S3']);

  await server.close();
});

test('v0.6.0 Adversarial regressions: Anthropic Extended Thinking + cache breakpoints with task_board_notice, concurrent spawn TOCTOU/cancel, strict host_pause resume, turnDurationMs settle abort, and rewound-branch forkSession', async t => {
  const dataDir = tempDataDir(t);

  // 1. [P0-1] & [P2-2]: Anthropic Messages with `effort: 'high'`, `initialTasks(in_progress)`, and `staleStepsReminder: 2`
  //    keeps `thinking: { type: 'enabled' }` alive across every step, keeps `cache_control` on durable blocks,
  //    delivers `stale` even when `initial` never updated `task_board`, and rejects `initialTasks` when `taskBoard` disabled.
  const anthropicProvider = {
    id: 'anth',
    type: 'anthropic-messages' as const,
    baseUrl: 'https://api.anthropic.example/v1',
    auth: { scheme: 'x-api-key' as const, credentialRef: 'anth_key' },
    models: [
      {
        id: 'claude-sonnet',
        contextTokens: 64000,
        maxOutputTokens: 8192,
        reasoningEfforts: ['low', 'medium', 'high'] as Array<'low' | 'medium' | 'high'>,
      },
    ],
  };

  const noopTool = defineTool({
    name: 'step_ping',
    description: 'Simple step ping.',
    parameters: { type: 'object', properties: { n: { type: 'number' } } },
    execute: args => ({ ok: true, n: (args as { n?: number }).n ?? 0 }),
  });

  const disabledBoardProfile = defineProfile({
    id: 'no_board',
    instructions: 'No board.',
    models: { default: 'anth/claude-sonnet' },
    retention: 'persistent',
  });

  const anthropicBoardProfile = defineProfile({
    id: 'anth_board',
    instructions: 'Anthropic thinking + board.',
    models: {
      default: 'anth/claude-sonnet',
      allowed: ['anth/claude-sonnet'],
      defaultEffort: 'high',
    },
    tools: ['step_ping'],
    taskBoard: { staleStepsReminder: 2, requireCleanOnSettle: false },
    completion: {
      mode: 'open',
      onBeforeSettle: () => ({ action: 'settle', normalizedOutput: 'normalized-plain-reply' }),
    },
    retention: 'persistent',
  });

  const capturedWireBodies: Array<Record<string, unknown>> = [];
  let anthStep = 0;
  const anthProtocol: ProviderProtocol = {
    async *stream(req) {
      const wired = wireAnthropicMessagesInput(
        req.payload,
        req.provider.models[0],
        `${req.provider.id}/${req.provider.models[0]!.id}`,
      );
      capturedWireBodies.push(wired);
      anthStep += 1;
      if (anthStep <= 3) {
        yield {
          type: 'result',
          text: '',
          stop: 'tools',
          blocks: [
            { type: 'reasoning', text: `thought-${anthStep}`, signature: `sig_${anthStep}` },
          ],
          toolCalls: [{ id: `sp_${anthStep}`, name: 'step_ping', arguments: JSON.stringify({ n: anthStep }) }],
        };
        return;
      }
      yield {
        type: 'result',
        text: 'Raw final reply',
        stop: 'stop',
        blocks: [
          { type: 'reasoning', text: 'final-thought', signature: 'sig_final' },
          { type: 'text', text: 'Raw final reply' },
        ],
      };
    },
  };

  const sAnthServer = await createAgentServer({
    dataDir: join(dataDir, 'anth'),
    profiles: [disabledBoardProfile, anthropicBoardProfile],
    providers: [anthropicProvider],
    registeredTools: [noopTool],
    resolveCredential: () => 'secret',
    protocol: anthProtocol,
  });

  await assert.rejects(
    () =>
      sAnthServer.createSession({
        profileId: 'no_board',
        initialTasks: [{ id: 'bad', title: 'Should fail', status: 'pending' }],
      }),
    (err: unknown) => err instanceof ServiceError && err.code === 'invalid-input' && err.status === 400,
  );

  const anthSession = await sAnthServer.createSession({
    sessionId: 'S_anth',
    profileId: 'anth_board',
    initialTasks: [{ id: 't_init', title: 'Initial in-progress task', status: 'in_progress' }],
  });
  await anthSession.submit('Run 3 tool steps with thinking');
  await anthSession.whenIdle();

  assert.equal(capturedWireBodies.length, 4);
  for (let i = 0; i < capturedWireBodies.length; i += 1) {
    const body = capturedWireBodies[i]!;
    assert.deepEqual(
      (body.thinking as { type?: string } | undefined)?.type,
      'enabled',
      `Anthropic thinking must remain enabled on step ${i + 1}`,
    );
    const msgs = body.messages as Array<{ role: string; content: Array<Record<string, unknown>> }>;
    assert.equal(msgs.at(-1)?.role, 'user', 'Tail wire message must be user (never unsigned synthetic assistant)');
    // Verify no fake `tool_use` for `task_board_notice` was sent to Anthropic
    for (const m of msgs) {
      for (const blk of m.content) {
        assert.notEqual(blk.name, 'task_board_notice');
      }
    }
  }
  // Step 3 (after 2 domain tool steps without updating initial board) MUST carry BOTH initial snapshot AND stale nudge!
  const step3TailBlocks = (capturedWireBodies[2]!.messages as Array<{ content: Array<{ type: string; text?: string }> }>).at(-1)!.content;
  const step3Text = step3TailBlocks.filter(b => b.type === 'text').map(b => b.text ?? '').join('\n');
  assert.ok(step3Text.includes('<task_board rev="1"'), 'Step 3 must still project initial board');
  assert.ok(step3Text.includes('<task_board_notice reason="stale"'), 'Step 3 must also project stale reminder');

  // [P2-1] Verify string `normalizedOutput` on `reply` preserves `outputKind: 'reply'` and survives cold reopen!
  const anthTurn0 = anthSession.turns()[0]!;
  assert.equal(anthTurn0.status, 'completed');
  if (anthTurn0.status === 'completed') {
    assert.equal(anthTurn0.output, 'normalized-plain-reply');
    assert.equal(anthTurn0.outputKind, 'reply');
  }
  await sAnthServer.close();
  const sAnthReopened = await createAgentServer({
    dataDir: join(dataDir, 'anth'),
    profiles: [disabledBoardProfile, anthropicBoardProfile],
    providers: [anthropicProvider],
    registeredTools: [noopTool],
    resolveCredential: () => 'secret',
    protocol: anthProtocol,
  });
  const anthCold = await sAnthReopened.openSession('S_anth');
  const coldTurn = anthCold.turns()[0]!;
  assert.equal(coldTurn.status, 'completed');
  if (coldTurn.status === 'completed') {
    assert.equal(coldTurn.output, 'normalized-plain-reply');
    assert.equal(coldTurn.outputKind, 'reply');
  }
  await sAnthReopened.close();

  // 2. [P1-1]: Concurrent `conversation_spawn` TOCTOU reservation (`conversationId` & `maxActiveChildren`) + cancel abort
  let hookCalls: string[] = [];
  const hookEntered = Promise.withResolvers<void>();
  const releaseHook = Promise.withResolvers<void>();

  const parentSpawnProfile = defineProfile({
    id: 'spawn_parent',
    instructions: 'Spawn parent.',
    models: { default: 'prov/fast' },
    delegation: { allowedProfiles: ['spawn_child'], maxDepth: 2, maxActiveChildren: 1 },
    toolScheduling: { maxConcurrentTools: 4 },
    retention: 'persistent',
  });
  const childSpawnProfile = defineProfile({
    id: 'spawn_child',
    instructions: 'Spawn child.',
    models: { default: 'prov/fast' },
    retention: 'persistent',
  });

  let spawnPhase = 0;
  const spawnProtocol: ProviderProtocol = {
    async *stream(req) {
      const lastUser = [...req.payload.messages].reverse().find(m => m.role === 'user');
      if (lastUser?.content.includes('Test oversubscribe')) {
        if (req.payload.messages.at(-1)?.role !== 'tool') {
          yield {
            type: 'result',
            text: '',
            stop: 'tools',
            toolCalls: [
              { id: 'sp_a', name: 'conversation_spawn', arguments: JSON.stringify({ conversationId: 'dup_w', profileId: 'spawn_child', prompt: 'Child run' }) },
              { id: 'sp_b', name: 'conversation_spawn', arguments: JSON.stringify({ conversationId: 'dup_w', profileId: 'spawn_child', prompt: 'Child run 2' }) },
              { id: 'sp_c', name: 'conversation_spawn', arguments: JSON.stringify({ conversationId: 'extra_w', profileId: 'spawn_child', prompt: 'Child run 3' }) },
            ],
          };
          return;
        }
        yield { type: 'result', text: 'Oversubscribe batch done', stop: 'stop' };
        return;
      }
      if (lastUser?.content.includes('Test cancel during spawn')) {
        spawnPhase += 1;
        if (spawnPhase === 1) {
          yield {
            type: 'result',
            text: '',
            stop: 'tools',
            toolCalls: [
              { id: 'sp_cancel', name: 'conversation_spawn', arguments: JSON.stringify({ conversationId: 'zombie_w', profileId: 'spawn_child', prompt: 'Should never exist' }) },
            ],
          };
          return;
        }
      }
      yield { type: 'result', text: 'Child finished', stop: 'stop' };
    },
  };

  let blockHookForCancel = false;
  const spawnServer = await createAgentServer({
    dataDir: join(dataDir, 'spawn_race'),
    profiles: [parentSpawnProfile, childSpawnProfile],
    providers: [DEFAULT_PROVIDER],
    resolveCredential: () => 'secret',
    resolveSpawn: async ({ childConversationId }) => {
      hookCalls.push(childConversationId);
      if (blockHookForCancel) {
        hookEntered.resolve();
        await releaseHook.promise;
      } else {
        await new Promise(r => setTimeout(r, 20));
      }
      return { metadata: { wt: childConversationId } };
    },
    protocol: spawnProtocol,
  });

  const spawnSess = await spawnServer.createSession({ sessionId: 'S_spawn', profileId: 'spawn_parent' });
  await spawnSess.submit('Test oversubscribe');
  await spawnSess.whenIdle();
  // Both `dup_w` duplicate AND `extra_w` (exceeding maxActiveChildren=1) MUST be rejected BEFORE calling resolveSpawnMetadata!
  assert.deepEqual(hookCalls, ['dup_w']);

  // Close `dup_w` so slot frees up, then test parent cancel while `resolveSpawnMetadata` is awaiting
  await spawnSess.directive('cancel', [], { conversationId: 'dup_w', closeConversation: true });
  hookCalls = [];
  blockHookForCancel = true;
  await spawnSess.submit('Test cancel during spawn');
  await hookEntered.promise;
  await spawnSess.directive('cancel', [], { conversationId: 'main', closeConversation: false });
  releaseHook.resolve();
  await spawnSess.whenIdle();
  assert.equal(
    spawnSess.conversations.get('zombie_w'),
    undefined,
    'Cancelled parent turn must never persist a zombie child after resolveSpawnMetadata resolves',
  );
  await spawnServer.close();

  // 3. [P1-3] & [P2-1] & [P1-2]:
  //    - `turnDurationMs` expiry aborts `ctx.signal` inside async `onBeforeSettle`
  //    - `strict` mode `Paused(host_pause)` persists `pauseNote`, rejects `forkSession` without `pointId` while `Paused`,
  //      and resumes cleanly without forcing a duplicate `submit_turn_output`!
  let settleSignalAborted = false;
  let allowStrictSettle = false;
  let submitOutputCallCount = 0;

  const strictPauseProfile = defineProfile({
    id: 'strict_pause',
    instructions: 'Strict pause test.',
    models: { default: 'prov/fast' },
    completion: {
      mode: 'strict',
      outputSchema: {
        type: 'object',
        properties: { verdict: { type: 'string' } },
        required: ['verdict'],
      },
      onBeforeSettle: () =>
        allowStrictSettle
          ? { action: 'settle' }
          : { action: 'pause', reason: 'awaiting external deployment window' },
      settlePresets: {
        slowTimeout: async ctx => {
          ctx.signal.addEventListener('abort', () => {
            settleSignalAborted = true;
          });
          await new Promise<void>((_resolve, reject) => {
            ctx.signal.addEventListener('abort', () => reject(ctx.signal.reason ?? new Error('aborted')), { once: true });
          });
          return { action: 'settle' };
        },
      },
    },
    retention: 'persistent',
  });

  const strictProtocol: ProviderProtocol = {
    async *stream(req) {
      const lastUser = [...req.payload.messages].reverse().find(m => m.role === 'user');
      if (lastUser?.content.includes('Timeout settle')) {
        if (req.payload.messages.at(-1)?.role !== 'tool') {
          yield {
            type: 'result',
            text: '',
            stop: 'tools',
            toolCalls: [{ id: 'so_t', name: 'submit_turn_output', arguments: '{"verdict":"timeout_case"}' }],
          };
          return;
        }
      }
      if (req.payload.messages.at(-1)?.role !== 'tool') {
        submitOutputCallCount += 1;
        yield {
          type: 'result',
          text: '',
          stop: 'tools',
          toolCalls: [{ id: `so_${submitOutputCallCount}`, name: 'submit_turn_output', arguments: '{"verdict":"ship_it"}' }],
        };
        return;
      }
      yield { type: 'result', text: 'Unexpected extra sampling', stop: 'stop' };
    },
  };

  const strictServer = await createAgentServer({
    dataDir: join(dataDir, 'strict_pause'),
    profiles: [strictPauseProfile],
    providers: [DEFAULT_PROVIDER],
    resolveCredential: () => 'secret',
    protocol: strictProtocol,
  });

  const strictSess = await strictServer.createSession({ sessionId: 'S_strict', profileId: 'strict_pause' });
  const strictMain = strictSess.conversations.foreground();
  await strictMain.followUp('Deliver contract output');
  await strictMain.whenIdle();

  assert.equal(strictMain.record().lifecycle, 'paused');
  assert.equal(strictMain.record().pauseReason, 'host_pause');
  assert.equal(strictMain.record().pauseNote, 'awaiting external deployment window');
  assert.equal(strictSess.activity().conversations[0]?.pauseNote, 'awaiting external deployment window');
  assert.equal(submitOutputCallCount, 1);

  // [P1-2] Forking an open Paused session without `pointId` MUST reject with `409 session-busy` (matching cold closed check)!
  await assert.rejects(
    () => strictServer.forkSession('S_strict', { newSessionId: 'S_paused_bad' }),
    (err: unknown) => err instanceof ServiceError && err.code === 'session-busy' && err.status === 409,
  );

  // Resume after clearing gate -> settles directly WITHOUT calling `submit_turn_output` a second time!
  allowStrictSettle = true;
  await strictMain.resume();
  await strictMain.whenIdle();
  assert.equal(strictMain.record().lifecycle, 'idle');
  assert.equal(strictMain.record().pauseNote, undefined);
  assert.equal(submitOutputCallCount, 1, 'Resuming Paused(host_pause) after accepted submit_turn_output must not force a duplicate call');
  const settledStrictTurn = strictMain.turns()[0]!;
  assert.equal(settledStrictTurn.status, 'completed');
  if (settledStrictTurn.status === 'completed') {
    assert.deepEqual(settledStrictTurn.output, { verdict: 'ship_it' });
  }

  // [P2-R2-1] Cancelling a Paused(host_pause) conversation clears `pauseNote`, and `conversation_state` watch events carry `pauseNote`!
  const watchAbort = new AbortController();
  const strictWatch = strictSess.watch({ signal: watchAbort.signal });
  const strictWatchEvents: WatchEvent[] = [];
  const drainStrictWatch = (async () => {
    for await (const ev of strictWatch) strictWatchEvents.push(ev);
  })();
  allowStrictSettle = false;
  await strictMain.directive('followUp', [
    { type: 'settlePolicy', preset: null },
    { type: 'message', content: 'Pause then cancel' },
  ]);
  // Re-enable default `onBeforeSettle` on a fresh turn by creating child or testing via preset — wait: `preset: null` disables `onBeforeSettle`,
  // so test via a child conversation with default `onBeforeSettle` (`allowStrictSettle = false`)!
  await strictMain.whenIdle();
  const pauseCancelChild = await strictSess.conversations.create({
    conversationId: 'strict_pause_cancel',
    profileId: 'strict_pause',
  });
  await pauseCancelChild.followUp('Pause then cancel child');
  await pauseCancelChild.whenIdle();
  assert.equal(pauseCancelChild.record().lifecycle, 'paused');
  assert.equal(pauseCancelChild.record().pauseNote, 'awaiting external deployment window');
  await pauseCancelChild.cancel({ closeConversation: false });
  assert.equal(pauseCancelChild.record().lifecycle, 'idle');
  assert.equal(pauseCancelChild.record().pauseNote, undefined, 'Cancelling Paused(host_pause) must clear pauseNote');
  assert.equal(
    strictSess.activity('strict_pause_cancel').conversations[0]?.pauseNote,
    undefined,
    'Activity view must not retain stale pauseNote after cancel',
  );
  watchAbort.abort();
  await drainStrictWatch;
  assert.ok(
    strictWatchEvents.some(
      ev =>
        ev.type === 'conversation_state'
        && ev.conversationId === 'strict_pause_cancel'
        && ev.lifecycle === 'paused'
        && ev.pauseNote === 'awaiting external deployment window',
    ),
    'WatchEvent conversation_state must carry pauseNote on Paused(host_pause)',
  );

  // [P1-3] Verify `turnDurationMs` expiry during async `onBeforeSettle` immediately aborts `ctx.signal`!
  await strictMain.directive('followUp', [
    { type: 'settlePolicy', preset: 'slowTimeout' },
    { type: 'timeout', turnDurationMs: 250 },
    { type: 'message', content: 'Timeout settle' },
  ]);
  await strictMain.whenIdle();
  assert.equal(settleSignalAborted, true, 'ctx.signal must abort immediately when turnDurationMs expires');
  const failedTimeoutTurn = strictMain.turns().at(-1)!;
  assert.equal(failedTimeoutTurn.status, 'failed');
  if (failedTimeoutTurn.status === 'failed') {
    assert.equal(failedTimeoutTurn.code, 'turn-duration-exceeded');
  }
  await strictServer.close();

  // 4. [P1-2]: `forkSession` across `rewind` strips dead branches, preserves `session:meta` after cold reopen,
  //    and copies ONLY referenced `<sha256>` artifacts (excluding post-`pointId` & dead-branch artifacts)!
  const bigArtifactTool = defineTool({
    name: 'emit_blob',
    description: 'Emit >16 KiB tool blob.',
    parameters: { type: 'object', properties: { tag: { type: 'string' } }, required: ['tag'] },
    execute: args => ({
      tag: (args as { tag: string }).tag,
      payload: `${(args as { tag: string }).tag}:` + 'Z'.repeat(18_000),
    }),
  });
  const rewindForkProfile = defineProfile({
    id: 'rewind_fork',
    instructions: 'Rewind + fork test.',
    models: { default: 'prov/fast' },
    tools: ['emit_blob'],
    retention: 'persistent',
  });
  const rewindForkProtocol: ProviderProtocol = {
    async *stream(req) {
      const lastUser = [...req.payload.messages].reverse().find(m => m.role === 'user')!;
      if (req.payload.messages.at(-1)?.role !== 'tool') {
        const tag = lastUser.content.includes('Turn1')
          ? 'BLOB_T1'
          : lastUser.content.includes('DeadBranchTurn2')
            ? 'BLOB_DEAD_B1'
            : 'BLOB_LIVE_B2';
        yield {
          type: 'result',
          text: '',
          stop: 'tools',
          toolCalls: [{ id: `eb_${tag}`, name: 'emit_blob', arguments: JSON.stringify({ tag }) }],
        };
        return;
      }
      yield { type: 'result', text: `Done:${lastUser.content}`, stop: 'stop' };
    },
  };

  const rfDataDir = join(dataDir, 'rewind_fork');
  const rfServer = await createAgentServer({
    dataDir: rfDataDir,
    profiles: [rewindForkProfile],
    providers: [DEFAULT_PROVIDER],
    registeredTools: [bigArtifactTool],
    resolveCredential: () => 'secret',
    protocol: rewindForkProtocol,
  });

  const rfS1 = await rfServer.createSession({
    sessionId: 'RF_S1',
    profileId: 'rewind_fork',
    metadata: { tag: 's1-initial' },
  });
  await rfS1.submit('Turn1');
  await rfS1.whenIdle();
  const spTurn1 = rfS1.safePoints().at(-1)!.pointId;

  // Mutate `session:meta` AND produce a dead-branch artifact on B1, then rewind back to `spTurn1`!
  await rfS1.updateLimits({ maxSessionTokens: 999_999 });
  await rfS1.submit('DeadBranchTurn2');
  await rfS1.whenIdle();
  const deadBranchId = rfS1.view().branch!.branchId;
  await rfS1.rewind(spTurn1);

  // Run live Turn 3 on B2
  await rfS1.submit('LiveBranchTurn3');
  await rfS1.whenIdle();
  const spTurn3 = rfS1.safePoints().at(-1)!.pointId;

  const s1ArtifactFiles = readdirSync(join(rfDataDir, 'sessions', 'RF_S1', 'artifacts'));
  assert.equal(s1ArtifactFiles.length, 3, 'RF_S1 physically holds T1 + DeadB1 + LiveB2 artifacts');

  // Fork `RF_P1` from `spTurn1` -> must have ONLY 1 artifact (`BLOB_T1`), zero dead/future artifacts!
  const rfForkP1 = await rfServer.forkSession('RF_S1', {
    pointId: spTurn1,
    newSessionId: 'RF_P1',
    metadata: { tag: 'fork-p1' },
  });
  const p1ArtifactFiles = readdirSync(join(rfDataDir, 'sessions', 'RF_P1', 'artifacts'));
  assert.equal(p1ArtifactFiles.length, 1, 'Fork at spTurn1 must only link/copy Turn 1 referenced artifact');
  assert.equal(rfForkP1.turns().length, 1);
  assert.equal(rfForkP1.view().maxSessionTokens, null, 'Historical fork at spTurn1 precedes updateLimits');

  // Fork `RF_P3` from `spTurn3` (on B2 after rewind!) -> must have ONLY 2 artifacts (`BLOB_T1` + `BLOB_LIVE_B2`),
  // dead branch `deadBranchId` must NOT exist in `RF_P3`, and cold reopen must preserve `RF_P3` metadata!
  const rfForkP3 = await rfServer.forkSession('RF_S1', {
    pointId: spTurn3,
    newSessionId: 'RF_P3',
    metadata: { tag: 'fork-p3' },
  });
  const p3ArtifactFiles = readdirSync(join(rfDataDir, 'sessions', 'RF_P3', 'artifacts'));
  assert.equal(p3ArtifactFiles.length, 2, 'Fork at spTurn3 must exclude dead-branch artifact BLOB_DEAD_B1');
  assert.throws(
    () => rfForkP3.listSafePoints({ branchId: deadBranchId }),
    (err: unknown) => err instanceof ServiceError && err.code === 'branch-not-found',
  );
  assert.equal(existsSync(join(rfDataDir, 'sessions', 'RF_P3', 'journal.jsonl')), true);

  await rfServer.close();
  const rfReopened = await createAgentServer({
    dataDir: rfDataDir,
    profiles: [rewindForkProfile],
    providers: [DEFAULT_PROVIDER],
    registeredTools: [bigArtifactTool],
    resolveCredential: () => 'secret',
    protocol: rewindForkProtocol,
  });
  const coldP3 = await rfReopened.openSession('RF_P3');
  assert.equal(coldP3.view().sessionId, 'RF_P3');
  assert.deepEqual(coldP3.view().metadata, { tag: 'fork-p3' });
  // v0.11.0: rewind(spTurn1) preserves live session-global maxSessionTokens in the forkNode atomic batch!
  assert.equal(coldP3.view().maxSessionTokens, 999_999);
  assert.equal(coldP3.turns().length, 2);
  await rfReopened.close();
});
