/** S7: an original root/loop investigation keeps its spent budget after rebuilding. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { createAgentServer, defineLoopChannel, defineTool, defineWorkflowChannel } from '../src/index.js';
import type { WorkflowContext } from '../src/index.js';
import type { FrozenRequest } from '../src/core/model/request.js';
import type { CallRecord } from '../src/core/tool/records.js';
import type { ModelEvent, ProviderProtocol } from '../src/llm/types.js';
import { parseAttemptKey, uniqueAttemptForms } from '../src/records/attempt.js';
import { checkedRecord } from '../src/records/checkpoint.js';
import type { Session } from '../src/session/session.js';
import { PendingProtocol, PRINCIPAL, PROVIDER, ScriptedProtocol } from './fakes.js';
import type { AgentServer } from '../src/server/agentServer.js';

const END = { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] };

async function bounded<T>(work: Promise<T>): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    return await Promise.race([work, new Promise<never>((_, reject) => {
      timer = setTimeout(() => reject(new Error('budget test exceeded 3 seconds')), 3000);
    })]);
  } finally { clearTimeout(timer); }
}

async function until(predicate: () => boolean): Promise<void> {
  const deadline = Date.now() + 3000;
  while (!predicate()) {
    if (Date.now() >= deadline) throw new Error('expected investigation state was not committed');
    await delay(2);
  }
}

function requests(session: Session): [string, FrozenRequest][] {
  // 片 4 hydrate：先翻转恢复窗口（一次公开读），再取与 dense 一致的逻辑记录。
  session.journal.snapshot();
  return [...session.journal.records].filter(([id]) => id.startsWith('request:')) as [string, FrozenRequest][];
}

for (const kind of ['workflow', 'loop'] as const) {
  for (const interruption of ['pending-model', 'closed-model', 'closed-tool'] as const) {
    test(`${kind} ${interruption}: cold replay is inert and recover keeps the original key budget`, async t => {
      const dataDir = mkdtempSync(join(tmpdir(), 'solaris-investigation-budget-'));
      const sessionId = randomUUID();
      const budget = interruption === 'closed-tool' ? 'tool' : 'model';
      const pending = new PendingProtocol();
      const toolStarted = Promise.withResolvers<void>();
      const toolGate = Promise.withResolvers<unknown>();
      let executions = 0;
      let initials = 0;
      let cacheReads = 0;
      let recovering = false;
      const fetch = defineTool({
        name: 'fetch', description: 'Fetch one source.', parameters: { type: 'object' }, sources: ['resource:budget'],
        execute: () => {
          executions += 1;
          if (recovering) return { excess: true };
          toolStarted.resolve();
          return toolGate.promise;
        },
      });
      const input = {
        name: 'flow', version: '1', initial: (content: string) => { initials += 1; return content; },
        limits: { maxModelCalls: budget === 'model' ? 1 : 3, maxToolCalls: 1 },
        execute: { configurations: {
          direct: { model: 'prov/text', instructions: 'Direct.' },
          probe: { model: 'prov/text', instructions: 'Probe.', tools: ['fetch'], end: END },
        } },
        advance: async (_progress: unknown, ctx: WorkflowContext) => {
          assert.equal(await ctx.request('direct', 'direct', 'not an investigation answer'), 'direct');
          if (recovering) {
            assert.deepEqual(await ctx.investigate('done', 'probe', 'done'), { answer: 'done' });
            cacheReads += 1;
            ctx.finish(await ctx.investigate('work', 'probe', 'work'));
          } else {
            ctx.finish(await Promise.all(['done', 'work'].map(key => ctx.investigate(key, 'probe', key))));
          }
        },
      };
      const channel = kind === 'workflow' ? defineWorkflowChannel(input) : defineLoopChannel({ ...input, intervalMs: 3_600_000 });
      const first: ProviderProtocol = { async *stream(request, signal): AsyncGenerator<ModelEvent> {
        const material = request.payload.messages[1].content;
        if (material === 'not an investigation answer') {
          yield { type: 'result', text: 'direct', stop: 'stop' };
        } else if (material === 'done') {
          yield { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: 'done_end', name: 'end', arguments: '{"answer":"done"}' }] };
        } else if (budget === 'tool') {
          yield { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: 'work_fetch', name: 'fetch', arguments: '{}' }] };
        } else yield* pending.stream(request, signal);
      } };
      const build = (protocol: ProviderProtocol) => createAgentServer({
        dataDir, channels: [channel], providers: [PROVIDER], registeredTools: [fetch], protocol,
        authorize: () => true, resolveCredential: () => 'secret',
      }) as AgentServer;
      let server = build(first);
      t.after(async () => { toolGate.resolve({ late: true }); pending.release(); await server.close(); rmSync(dataDir, { recursive: true, force: true }); });
      let session = server.createSession({ channel: 'flow', sessionId, principal: PRINCIPAL });
      const original = await session.submit('original', 'question');
      await bounded(budget === 'model' ? pending.started.promise : toolStarted.promise);
      await until(() => checkedRecord(session.journal.records.get('workflow')).investigations.done?.status === 'completed');
      const checkpoint = structuredClone(checkedRecord(session.journal.records.get('workflow')));
      const workKey = checkpoint.investigations.work.conversationKey;
      assert.equal(workKey, `conversation:investigation:${kind === 'loop' ? 'r1:' : ''}work`);
      const oldTurn = (session.journal.records.get(workKey) as { turnId: string }).turnId;
      const frozen = requests(session).filter(([, value]) => value.owner.conversationKey === workKey);
      assert.equal(frozen.length, 1);
      const [requestId, request] = frozen[0];
      assert.equal(request.origin, kind === 'workflow' ? 'investigation' : 'loop-round');
      assert.equal(request.purpose, 'answer');
      assert.deepEqual(request.owner, { submissionId: 'original', conversationKey: workKey, turnId: oldTurn });
      const attemptId = [...session.journal.records.keys()].find(id => parseAttemptKey(id)?.requestRef === requestId.slice('request:'.length));
      assert.ok(attemptId !== undefined);
      assert.equal((session.journal.records.get(attemptId) as { status: string }).status, budget === 'model' ? 'pending' : 'succeeded');
      if (budget === 'tool') {
        const calls = [...session.journal.records].filter(([id]) => id.startsWith('call:')).map(([, value]) => value as CallRecord);
        assert.ok(calls.some(call => call.name === 'fetch' && call.turnId === oldTurn && call.requestId === 'original' && call.status === 'running'));
      }
      const acceptedAt = session.inputs.get('original')?.acceptedAt;
      const prefix = readFileSync(session.journal.path);
      await bounded(server.close());
      if (interruption === 'pending-model') writeFileSync(session.journal.path, prefix);
      recovering = true;
      const after = new ScriptedProtocol([{ toolCalls: [{ id: 'excess_fetch', name: 'fetch', arguments: '{}' }] }]);
      const coldBytes = readFileSync(session.journal.path);
      server = build(after);
      session = server.createSession({ channel: 'flow', sessionId, principal: PRINCIPAL });
      assert.equal(after.calls, 0, 'opening must not dispatch');
      assert.equal(checkedRecord(session.journal.records.get('workflow')).investigations.done.status, 'completed');
      assert.equal((session.journal.records.get(attemptId) as { status: string }).status,
        interruption === 'pending-model' ? 'pending' : budget === 'model' ? 'failed' : 'succeeded');
      if (interruption === 'closed-model') assert.equal((session.journal.records.get(attemptId) as { error: { code: string } }).error.code, 'stop-unknown');
      assert.deepEqual(readFileSync(session.journal.path), coldBytes);
      assert.equal(session.recover(), true);
      const restored = await session.submit('original', 'ignored');
      assert.deepEqual(await bounded(restored.wait()), { status: 'failed', code: `${budget}-limit` });
      await bounded(session.whenIdle());
      assert.equal(after.calls, budget === 'model' ? 0 : 1, 'model exhaustion freezes no replacement request; tool refusal precedes external execution');
      assert.equal(requests(session).filter(([, value]) => value.owner.conversationKey === workKey).length, budget === 'model' ? 1 : 2);
      assert.equal(executions, budget === 'model' ? 0 : 1, 'recovery cannot dispatch an excess external tool');
      assert.equal(cacheReads, 1, 'completed sibling is reused after its current read check');
      assert.equal(initials, 1);
      assert.equal(session.inputs.get('original')?.acceptedAt, acceptedAt);
      assert.deepEqual(session.journal.records.get(requestId), request, 'the original request payload and owner stay frozen');
      assert.equal((session.journal.records.get(attemptId) as { number: number }).number, 1);
      const recovered = checkedRecord(session.journal.records.get('workflow'));
      assert.deepEqual(recovered.investigations.done, checkpoint.investigations.done);
      assert.equal(recovered.investigations.work.conversationKey, workKey);
      assert.notEqual((session.journal.records.get(workKey) as { turnId: string }).turnId, oldTurn);
      assert.equal(recovered.round, checkpoint.round, 'loop resumes its original round');
      assert.equal((await bounded(original.wait())).status, 'failed');
    });
  }
}

test('the existing attempt resolver charges a mixed pending/terminal identity once and retains real retry ordinals', () => {
  const pending = { number: 1, status: 'pending', startedAt: '2026-01-01T00:00:00.000Z' };
  const stopped = { number: 1, status: 'failed', error: { code: 'stop-unknown' } };
  const records = new Map<string, typeof pending | typeof stopped>([
    ['attempt:original', pending],
    ['attempt:original:1', stopped],
    ['attempt:original:2', { ...pending, number: 2 }],
  ]);
  const forms = [...records].map(([id, value]) => {
    const key = parseAttemptKey(id);
    assert.ok(key !== null);
    return { id, value, requestRef: key.requestRef, number: key.number ?? value.number };
  });
  const unique = uniqueAttemptForms(forms);
  assert.equal(unique.length, 2);
  assert.deepEqual(unique.map(form => form.id), ['attempt:original:1', 'attempt:original:2']);
  assert.throws(() => uniqueAttemptForms([...forms, { id: 'attempt:original', requestRef: 'original', number: 1, value: { ...stopped, error: { code: 'deadline' } } }]),
    { code: 'corrupt-session' });
});
