/** S7 investigation end facts and candidate share the original Journal commit. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { createAgentServer, defineLoopChannel, defineWorkflowChannel, ServiceError } from '../src/index.js';
import type { WorkflowContext } from '../src/index.js';
import type { Session } from '../src/session/session.js';
import type { ModelEvent, ModelRequest, ProviderProtocol } from '../src/llm/types.js';
import type { Change } from '../src/storage/journal.js';
import type { ConversationMessage } from '../src/core/conversation/conversation.js';
import type { CallRecord } from '../src/core/tool/records.js';
import { PRINCIPAL, PROVIDER, ScriptedProtocol } from './fakes.js';
import { useClock } from '../src/util/time.js';
import type { Clock } from '../src/util/time.js';
import type { AgentServer } from '../src/server/agentServer.js';

const END = { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] };
type Advance = (_progress: unknown, ctx: WorkflowContext) => Promise<void>;
type Row = { seq: number; changes: Change[] };

function start(t: TestContext, protocol: ProviderProtocol, advance: Advance, kind: 'workflow' | 'loop' = 'workflow', delegated = false, timeoutMs?: number) {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-atomic-end-'));
  const input = {
    name: 'flow', version: '1', initial: (content: string) => content, advance,
    execute: { configurations: { probe: { model: 'prov/text', instructions: 'Probe.', end: END } } },
    ...(delegated ? { delegation: { maxGeneration: 1, maxChildren: 1, targets: { child: { model: 'prov/text', instructions: 'Child.', end: END } } } } : {}),
  };
  const channel = kind === 'workflow' ? defineWorkflowChannel(input) : defineLoopChannel({ ...input, intervalMs: 3_600_000, ...(timeoutMs === undefined ? {} : { limits: { timeoutMs } }) });
  const server = createAgentServer({ dataDir, channels: [channel], providers: [PROVIDER], authorize: () => true, resolveCredential: () => 'secret', protocol }) as AgentServer;
  t.after(async () => { await server.close(); rmSync(dataDir, { recursive: true, force: true }); });
  return { server, session: server.createSession({ channel: 'flow', sessionId: randomUUID(), principal: PRINCIPAL }) };
}

function end(answer = 'done'): ModelEvent {
  return event('end', JSON.stringify({ answer }));
}
function event(name: string, args: string): ModelEvent {
  return { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: `provider_${name}`, name, arguments: args }] };
}
function rows(session: Session): Row[] {
  return readFileSync(session.journal.path, 'utf8').trimEnd().split('\n').map(line => JSON.parse(line) as Row);
}
function calls(session: Session): CallRecord[] {
  return [...session.journal.records.entries()].filter(([id]) => id.startsWith('call:')).map(([, value]) => value as CallRecord);
}
function history(session: Session, conversationId: string): ConversationMessage[] {
  return [...session.journal.records.entries()].filter(([id]) => id.startsWith(`message:${conversationId}:`)).map(([, value]) => value as ConversationMessage).sort((a, b) => a.index - b.index);
}
async function bounded<T>(promise: Promise<T>): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    return await Promise.race([promise, new Promise<never>((_resolve, reject) => { timer = setTimeout(() => reject(new Error('operation timed out')), 3000); })]);
  } finally { clearTimeout(timer); }
}
async function until(predicate: () => boolean): Promise<void> {
  const endAt = Date.now() + 3000;
  while (!predicate()) {
    if (Date.now() >= endAt) throw new Error('expected state was not reached');
    await delay(2);
  }
}

for (const kind of ['workflow', 'loop'] as const) {
  test(`${kind} first standalone end commits its call, receipt and candidate in one batch`, async t => {
    const protocol = new ScriptedProtocol([{ toolCalls: [{ id: 'end_0', name: 'end', arguments: '{"answer":"done"}' }] }]);
    const { session } = start(t, protocol, async (_progress, ctx) => ctx.finish(await ctx.investigate('k', 'probe', 'material')), kind);
    assert.deepEqual(await bounded((await session.submit('r1', 'question')).wait()), { status: 'completed', output: { answer: 'done' } });
    const call = calls(session)[0];
    const batch = rows(session).find(row => row.changes.some(change => change.id === `call:${call.callRef}`));
    assert.ok(batch !== undefined);
    assert.ok(batch.changes.some(change => change.id === 'workflow'), 'successful end facts must not precede the candidate checkpoint');
    const messages = batch.changes.filter(change => change.id.startsWith('message:')).map(change => change.value as ConversationMessage);
    assert.deepEqual(messages.map(message => message.role), ['assistant', 'tool']);
    assert.equal(messages[1].callRef, call.callRef);
    assert.equal(session.workflow?.record().investigations.k.status, 'completed');
    assert.equal(protocol.calls, 1);
  });
}

for (const kind of ['workflow', 'loop'] as const) {
  test(`${kind} real Journal refuses the whole candidate batch without successful end facts or carrier adoption`, async t => {
    const candidate = { answer: 'x'.repeat(600_000) };
    const protocol = new ScriptedProtocol([{ toolCalls: [{ id: 'end_large', name: 'end', arguments: JSON.stringify(candidate) }] }]);
    const { session } = start(t, protocol, async (_progress, ctx) => {
      ctx.save('s'.repeat(600_000));
      let delivered = false;
      await assert.rejects(ctx.investigate('k', 'probe', 'material').then(value => { delivered = true; return value; }), error => {
        assert.ok(error instanceof ServiceError);
        assert.equal(error.code, 'record-too-large');
        return true;
      });
      assert.equal(delivered, false);
      assert.deepEqual(calls(session), []);
      assert.equal(session.workflow?.record().investigations.k.status, 'active');
      assert.equal(session.workflow?.record().investigations.k.candidate, undefined);
      const carrier = session.workflow?.carrier('k');
      assert.ok(carrier !== undefined);
      assert.deepEqual(carrier.messages.map(message => message.role), ['system', 'user']);
      assert.equal(history(session, carrier.conversation.conversationId).length, 2);
      ctx.finish({ refused: true });
    }, kind);
    assert.deepEqual(await bounded((await session.submit('r1', 'question')).wait()), { status: 'completed', output: { refused: true } });
    assert.ok(rows(session).every(row => row.changes.every(change => !change.id.startsWith('call:'))));
  });
}

function clockHook(t: TestContext): { at?: string; onNow?: () => void } {
  const hook: { at?: string; onNow?: () => void } = {};
  const replacement: Clock = {
    now: () => { hook.onNow?.(); return hook.at ?? previous.now(); },
    callLater: (milliseconds, callback) => previous.callLater(milliseconds, callback),
  };
  const previous = useClock(replacement);
  t.after(() => useClock(previous));
  return hook;
}

for (const stop of ['cancel', 'close', 'deadline'] as const) {
  test(`${stop} from end receipt timestamp wins the final candidate gate with zero successful end`, async t => {
    const hook = clockHook(t);
    let session: Session;
    let stopped: Promise<unknown> | undefined;
    let receiptClocks = 0;
    let reached = false;
    const protocol: ProviderProtocol = {
      async *stream() {
        hook.onNow = () => {
          // The model succeeded first; the next two timestamps stage the end
          // declaration and its receipt, which have not entered Journal yet.
          const succeeded = [...session.journal.records.values()].some(value => typeof value === 'object' && value !== null && 'status' in value && value.status === 'succeeded');
          if (!succeeded || ++receiptClocks !== 2) return;
          hook.onNow = undefined;
          reached = true;
          if (stop === 'cancel') stopped = session.cancel();
          else if (stop === 'close') stopped = session.close();
          else hook.at = session.inputs.get('r1')?.deadlineAt;
        };
        yield end();
      },
    };
    ({ session } = start(t, protocol, async (_progress, ctx) => ctx.finish(await ctx.investigate('k', 'probe', 'material')), stop === 'deadline' ? 'loop' : 'workflow', false, 60_000));
    const result = await bounded((await session.submit('r1', 'question')).wait());
    if (stopped !== undefined) await bounded(stopped);
    assert.equal(reached, true);
    assert.deepEqual(result, stop === 'cancel' ? { status: 'cancelled' } : { status: 'failed', code: stop === 'close' ? 'stop-unknown' : 'deadline' });
    assert.deepEqual(calls(session), []);
    assert.notEqual(session.workflow?.record().investigations.k.status, 'completed');
    const conversation = session.journal.records.get(`conversation:investigation:${stop === 'deadline' ? 'r1:' : ''}k`) as { conversationId: string };
    assert.equal(history(session, conversation.conversationId).length, 2);
  });
}

for (const arrival of ['before end', 'during join'] as const) {
  test(`delegated message ${arrival} defers the old candidate after pairing end and keeps next-round indexes continuous`, async t => {
    const send = Promise.withResolvers<void>();
    const childEnd = Promise.withResolvers<void>();
    const parentEnd = Promise.withResolvers<void>();
    t.after(() => { send.resolve(); childEnd.resolve(); parentEnd.resolve(); });
    let parentRequests = 0;
    let childRequests = 0;
    let secondPayload: ModelRequest | undefined;
    const protocol: ProviderProtocol = {
      async *stream(request) {
        if (request.payload.messages[0].content.includes('Child.')) {
          if (++childRequests === 1) {
            await send.promise;
            const parentId = /your parent conversation ID is ([^.;\s]+)/.exec(request.payload.messages[0].content)?.[1];
            assert.ok(parentId !== undefined);
            yield event('conversation_message', JSON.stringify({ mode: 'send', conversationId: parentId, content: 'new material' }));
          } else {
            await childEnd.promise;
            yield end('child done');
          }
        } else if (++parentRequests === 1) {
          yield event('conversation_create', '{"key":"c","target":"child","material":"find facts"}');
        } else if (parentRequests === 2) {
          await parentEnd.promise;
          yield end('old');
        } else {
          secondPayload = request;
          yield end('new');
        }
      },
    };
    const { session } = start(t, protocol, async (_progress, ctx) => ctx.finish(await ctx.investigate('k', 'probe', 'material')), 'workflow', true);
    const submission = await session.submit('r1', 'question');
    await until(() => parentRequests === 2 && childRequests === 1);
    if (arrival === 'during join') {
      parentEnd.resolve();
      await until(() => (session.delegation?.waiters.length ?? 0) > 0);
      assert.equal(calls(session).filter(call => call.name === 'end').length, 0, 'uncommitted end is held across child join');
    }
    send.resolve();
    await until(() => [...(session.delegation?.inbox.values() ?? [])].some(message => message.delivery === 'pending'));
    parentEnd.resolve();
    childEnd.resolve();
    assert.deepEqual(await bounded(submission.wait()), { status: 'completed', output: { answer: 'new' } });
    assert.equal(parentRequests, 3);
    assert.ok(secondPayload !== undefined);
    // 完成门先 claim 已接纳消息,推迟的 end 回执按当前 count 重排在其后:
    // 下一轮请求按物理顺序读回 [claimed material, deferred end, end receipt]。
    assert.deepEqual(secondPayload.payload.messages.map(message => message.role), ['system', 'user', 'assistant', 'tool', 'user', 'assistant', 'tool']);
    assert.equal(secondPayload.payload.messages.filter(message => message.role === 'user').at(-1)?.content.includes('new material'), true);
    const conversation = session.journal.records.get('conversation:investigation:k') as { conversationId: string; turnId: string };
    const messages = history(session, conversation.conversationId);
    assert.deepEqual(messages.map(message => message.index), [0, 1, 2, 3, 4, 5, 6, 7, 8]);
    assert.deepEqual(messages.map(message => message.role), ['system', 'user', 'assistant', 'tool', 'user', 'assistant', 'tool', 'assistant', 'tool']);
    // 推迟的 end 回执落在被 claim 的内部消息之后,而不是覆盖它
    const internal = messages.find(message => message.role === 'user' && message.content.includes('new material'));
    assert.ok(internal !== undefined);
    assert.ok(messages.filter(message => message.role === 'tool' && message.name === 'end')[0]!.index > internal.index);
    const parentCalls = calls(session).filter(call => call.turnId === conversation.turnId);
    assert.deepEqual(parentCalls.map(call => [call.name, call.status]), [['conversation_create', 'succeeded'], ['end', 'succeeded'], ['end', 'succeeded']]);
    for (const call of parentCalls) assert.equal(messages.filter(message => message.callRef === call.callRef).length, 1);
    const oldEnd = parentCalls[1];
    const deferredBatch = rows(session).find(row => row.changes.some(change => change.id === `call:${oldEnd.callRef}`));
    assert.ok(deferredBatch !== undefined);
    assert.equal(deferredBatch.changes.some(change => change.id === 'workflow'), false, 'deferred end pairs without adopting its old candidate');
    assert.deepEqual(session.workflow?.record().investigations.k.candidate, { answer: 'new' });
  });
}
