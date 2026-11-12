/** S7 first increment: one invocation driver per key and independent sibling commits. */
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
import type { Authorize, Session } from '../src/session/session.js';
import type { ModelEvent, ModelRequest, ProviderProtocol } from '../src/llm/types.js';
import { PRINCIPAL, PROVIDER, ScriptedProtocol } from './fakes.js';
import { useClock } from '../src/util/time.js';
import type { Clock } from '../src/util/time.js';
import type { InvestigationConversation } from '../src/core/execution/workflow/investigation.js';
import type { FrozenRequest } from '../src/core/model/request.js';
import type { CallRecord } from '../src/core/tool/records.js';
import type { AgentServer } from '../src/server/agentServer.js';

const END = { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] };
type Advance = (_progress: unknown, ctx: WorkflowContext) => Promise<void>;

function channel(advance: Advance, kind: 'workflow' | 'loop' = 'workflow') {
  const input = {
    name: 'flow', version: '1', initial: (content: string) => content, advance,
    execute: { configurations: { probe: { model: 'prov/text', instructions: 'Probe.', end: END } } },
  };
  return kind === 'workflow' ? defineWorkflowChannel(input) : defineLoopChannel({ ...input, intervalMs: 3_600_000 });
}

function start(t: TestContext, protocol: ProviderProtocol, advance: Advance, kind: 'workflow' | 'loop' = 'workflow', authorize: Authorize = () => true): Session {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-investigations-'));
  const server = createAgentServer({ dataDir, channels: [channel(advance, kind)], providers: [PROVIDER], authorize, resolveCredential: () => 'secret', protocol }) as AgentServer;
  t.after(async () => { await server.close(); rmSync(dataDir, { recursive: true, force: true }); });
  return server.createSession({ channel: 'flow', sessionId: randomUUID(), principal: PRINCIPAL });
}

async function bounded<T>(promise: Promise<T>): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    return await Promise.race([promise, new Promise<never>((_resolve, reject) => { timer = setTimeout(() => reject(new Error('operation timed out')), 3000); })]);
  } finally { clearTimeout(timer); }
}

async function until(predicate: () => boolean): Promise<void> {
  const end = Date.now() + 3000;
  while (!predicate()) {
    if (Date.now() >= end) throw new Error('expected committed state was not reached');
    await delay(2);
  }
}

function code(expected: string): (error: unknown) => boolean {
  return error => { assert.ok(error instanceof ServiceError); assert.equal(error.code, expected); return true; };
}

class HeldProtocol implements ProviderProtocol {
  readonly requests: ModelRequest[] = [];
  readonly gates = new Map(['K2', 'K4', 'k'].map(key => [key, Promise.withResolvers<void>()]));
  stream = async function* (this: HeldProtocol, request: ModelRequest): AsyncGenerator<ModelEvent> {
    this.requests.push(request);
    const key = request.payload.messages[1].content;
    await this.gates.get(key)?.promise;
    yield { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: `end_${key}`, name: 'end', arguments: JSON.stringify({ answer: key }) }] };
  };
  release(): void { for (const gate of this.gates.values()) gate.resolve(); }
}

test('same-key in-flight duplicate rejects before a second dispatch and leaves the first running', async t => {
  const protocol = new HeldProtocol();
  t.after(() => protocol.release());
  const session = start(t, protocol, async (_progress, ctx) => {
    const first = ctx.investigate('k', 'probe', 'k');
    void first.catch(() => undefined); // Keep the red-case cleanup from abandoning the original waiter.
    await assert.rejects(bounded(ctx.investigate('k', 'probe', 'k')), code('invalid-workflow-call'));
    assert.equal(protocol.requests.length, 1);
    protocol.release();
    ctx.finish(await first);
  });
  assert.deepEqual(await bounded((await session.submit('r1', 'question')).wait()), { status: 'completed', output: { answer: 'k' } });
  assert.equal(protocol.requests.length, 1);
});

for (const kind of ['workflow', 'loop'] as const) {
  test(`${kind} Promise.all overlaps K2/K4, completes in reverse order and keeps both identities and candidates`, async t => {
    const protocol = new HeldProtocol();
    t.after(() => protocol.release());
    const completed: string[] = [];
    const session = start(t, protocol, async (_progress, ctx) => {
      const results = await Promise.all(['K2', 'K4'].map(async key => {
        const result = await ctx.investigate(key, 'probe', key);
        completed.push(key);
        return result;
      }));
      ctx.finish(results);
    }, kind);
    const submission = await session.submit('r1', 'question');
    await until(() => protocol.requests.length === 2);
    assert.deepEqual(checkpoint(session).investigations.K2.status, 'active');
    assert.deepEqual(checkpoint(session).investigations.K4.status, 'active');
    assert.deepEqual(completed, []);
    protocol.gates.get('K4')?.resolve();
    await until(() => checkpoint(session).investigations.K4.status === 'completed');
    assert.equal(checkpoint(session).investigations.K2.status, 'active');
    assert.deepEqual(completed, ['K4']);
    protocol.gates.get('K2')?.resolve();
    assert.deepEqual(await bounded(submission.wait()), { status: 'completed', output: [{ answer: 'K2' }, { answer: 'K4' }] });
    assert.deepEqual(completed, ['K4', 'K2']);
    const record = checkpoint(session);
    const conversations = ['K2', 'K4'].map(key => {
      const entry = record.investigations[key];
      assert.equal(entry.status, 'completed');
      assert.deepEqual(entry.candidate, { answer: key });
      return session.journal.records.get(entry.conversationKey) as InvestigationConversation;
    });
    assert.equal(new Set(conversations.map(item => item.conversationId)).size, 2);
    assert.equal(new Set(conversations.map(item => item.turnId)).size, 2);
    for (const [at, conversation] of conversations.entries()) {
      assert.equal(conversation.key, `conversation:investigation:${kind === 'loop' ? 'r1:' : ''}${['K2', 'K4'][at]}`);
      const frozen = [...session.journal.records.entries()].filter(([id]) => id.startsWith('request:')).map(([, value]) => value as FrozenRequest)
        .filter(request => request.owner.turnId === conversation.turnId);
      assert.equal(frozen.length, 1);
      assert.equal(frozen[0].origin, kind === 'loop' ? 'loop-round' : 'investigation');
      assert.equal(frozen[0].owner.submissionId, 'r1');
      assert.equal(frozen[0].owner.conversationKey, conversation.key);
      const calls = [...session.journal.records.entries()].filter(([id]) => id.startsWith('call:')).map(([, value]) => value as CallRecord)
        .filter(call => call.turnId === conversation.turnId);
      assert.equal(calls.length, 1);
      assert.equal(calls[0].status, 'succeeded');
      assert.equal(calls[0].name, 'end');
      const history = [...session.journal.records.entries()].filter(([id]) => id.startsWith(`message:${conversation.conversationId}:`));
      assert.equal(history.length, 4, 'opening material, declaration and receipt remain on their own carrier');
    }
    const revisions = readFileSync(session.journal.path, 'utf8').trimEnd().split('\n')
      .flatMap(line => (JSON.parse(line) as { changes: { id: string; value: { revision: number } }[] }).changes)
      .filter(change => change.id === 'workflow').map(change => change.value.revision);
    assert.deepEqual(revisions, [0, 1, 2, 3, 4]);
  });
}

function checkpoint(session: Session) {
  assert.ok(session.workflow !== null);
  return session.workflow.record();
}

/** Invoke a single host callback from the existing timestamp seam. */
function clockHook(t: TestContext): { next?: () => void } {
  const hook: { next?: () => void } = {};
  const replacement: Clock = {
    now: () => {
      const callback = hook.next;
      hook.next = undefined;
      callback?.();
      return previous.now();
    },
    callLater: (milliseconds, callback) => previous.callLater(milliseconds, callback),
  };
  const previous = useClock(replacement);
  t.after(() => useClock(previous));
  return hook;
}

test('creation timestamp reentry registers the key before callbacks and retains a newly opened sibling', async t => {
  const protocol = new HeldProtocol();
  t.after(() => protocol.release());
  const hook = clockHook(t);
  let sibling: Promise<unknown> | undefined;
  let duplicate: Promise<unknown> | undefined;
  const session = start(t, protocol, async (_progress, ctx) => {
    hook.next = () => {
      duplicate = ctx.investigate('K2', 'probe', 'K2');
      void duplicate.catch(() => undefined);
      sibling = ctx.investigate('K4', 'probe', 'K4');
    };
    const first = ctx.investigate('K2', 'probe', 'K2');
    assert.ok(duplicate !== undefined && sibling !== undefined);
    await assert.rejects(duplicate, code('invalid-workflow-call'));
    assert.deepEqual(Object.keys(checkpoint(session).investigations).sort(), ['K2', 'K4']);
    protocol.release();
    ctx.finish(await Promise.all([first, sibling]));
  });
  assert.deepEqual(await bounded((await session.submit('r1', 'question')).wait()), { status: 'completed', output: [{ answer: 'K2' }, { answer: 'K4' }] });
  assert.equal(protocol.requests.length, 2);
});

test('completed cache reads recheck the original sources, block same-key callback reentry and never sample', async t => {
  const protocol = new HeldProtocol();
  protocol.release();
  let mode: 'allow' | 'deny' | 'unknown' = 'allow';
  let cachedRead = false;
  let reenter: (() => void) | undefined;
  let duplicate: Promise<unknown> | undefined;
  let reads = 0;
  const session = start(t, protocol, async (_progress, ctx) => {
    const first = await ctx.investigate('k', 'probe', 'k');
    cachedRead = true;
    reenter = () => { duplicate = ctx.investigate('k', 'probe', 'k'); void duplicate.catch(() => undefined); };
    assert.deepEqual(await ctx.investigate('k', 'unused-cache-name', 'unused'), first);
    assert.ok(duplicate !== undefined);
    await assert.rejects(duplicate, code('invalid-workflow-call'));
    mode = 'deny';
    await assert.rejects(ctx.investigate('k', 'probe'), code('forbidden'));
    mode = 'unknown';
    await assert.rejects(ctx.investigate('k', 'probe'), code('authorization-unavailable'));
    mode = 'allow';
    assert.deepEqual(await ctx.investigate('k', 'probe'), first, 'all rejection exits release the key');
    ctx.finish(first);
  }, 'workflow', access => {
    if (cachedRead && access.action === 'read' && access.tool?.name === 'end') {
      reads += 1;
      assert.deepEqual(access.tool.arguments, { answer: 'k' });
      const callback = reenter;
      reenter = undefined;
      callback?.();
      return mode === 'allow' ? true : mode === 'deny' ? false : undefined;
    }
    return true;
  });
  assert.deepEqual(await bounded((await session.submit('r1', 'question')).wait()), { status: 'completed', output: { answer: 'k' } });
  assert.equal(reads, 4);
  assert.equal(protocol.requests.length, 1);
});

test('real Journal creation rejection adopts no carrier or checkpoint and releases the key for retry', async t => {
  const protocol = new HeldProtocol();
  protocol.release();
  const session = start(t, protocol, async (_progress, ctx) => {
    const before = readFileSync(session.journal.path, 'utf8');
    const seq = session.journal.seq;
    await assert.rejects(ctx.investigate('k', 'probe', 'x'.repeat(1_048_576)), code('record-too-large'));
    assert.equal(session.journal.seq, seq);
    assert.equal(readFileSync(session.journal.path, 'utf8'), before);
    assert.equal(session.workflow?.carrier('k'), undefined);
    assert.deepEqual(checkpoint(session).investigations, {});
    assert.equal(protocol.requests.length, 0);
    await assert.rejects(ctx.investigate('k', 'missing'), code('invalid-workflow-call'));
    ctx.finish(await ctx.investigate('k', 'probe', 'k'));
  });
  assert.deepEqual(await bounded((await session.submit('r1', 'question')).wait()), { status: 'completed', output: { answer: 'k' } });
  assert.equal(protocol.requests.length, 1);
});

test('real Journal candidate rejection publishes no candidate and keeps the original active carrier', async t => {
  const candidate = { answer: 'x'.repeat(600_000) };
  const protocol = new ScriptedProtocol([{ toolCalls: [{ id: 'large_end', name: 'end', arguments: JSON.stringify(candidate) }] }]);
  const session = start(t, protocol, async (_progress, ctx) => {
    ctx.save('s'.repeat(600_000));
    let delivered = false;
    await assert.rejects(ctx.investigate('k', 'probe', 'k').then(value => { delivered = true; return value; }), code('record-too-large'));
    assert.equal(delivered, false);
    assert.equal(checkpoint(session).investigations.k.status, 'active');
    assert.equal(checkpoint(session).investigations.k.candidate, undefined);
    const carrier = session.workflow?.carrier('k');
    assert.ok(carrier !== undefined);
    assert.equal(carrier.messages.length, 2, 'rejected atomic completion adopts neither end declaration nor receipt');
    assert.equal([...session.journal.records.keys()].filter(id => id.startsWith('call:')).length, 0);
    ctx.finish({ rejected: true });
  });
  assert.deepEqual(await bounded((await session.submit('r1', 'question')).wait()), { status: 'completed', output: { rejected: true } });
  const revisions = readFileSync(session.journal.path, 'utf8');
  assert.ok(!revisions.includes('"status":"completed","candidate"'));
});
