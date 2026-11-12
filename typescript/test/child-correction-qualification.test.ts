/** A child correction never lands after a synchronous host stop inside its own batch's callbacks. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { createAgentServer, defineInteractiveChannel } from '../src/index.js';
import type { ConversationMessage } from '../src/core/conversation/conversation.js';
import { END_FEEDBACK } from '../src/core/tool/end.js';
import type { ModelEvent, ModelResult, ProviderProtocol } from '../src/llm/types.js';
import type { Session } from '../src/session/session.js';
import type { Change } from '../src/storage/journal.js';
import { clock, useClock } from '../src/util/time.js';
import { PRINCIPAL, PROVIDER } from './fakes.js';
import type { AgentServer } from '../src/server/agentServer.js';

const END = { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] };
const provider = { ...PROVIDER, models: [{ id: 'text', contextTokens: 2_000_000, maxOutputTokens: 200_000 }] };
const plain: ModelResult = { text: 'plain correction body', blocks: [{ type: 'reasoning', text: 'why' }, { type: 'text', text: 'plain correction body' }], stop: 'stop' };
const end: ModelResult = { text: '', stop: 'tools', toolCalls: [{ id: 'end', name: 'end', arguments: '{"answer":"done"}' }] };
function object(value: unknown): Record<string, unknown> {
  assert.ok(value !== null && typeof value === 'object' && !Array.isArray(value)); return value as Record<string, unknown>;
}
function bounded<T>(work: PromiseLike<T>): Promise<T> {
  const raced = Promise.withResolvers<T>(); const timer = setTimeout(() => raced.reject(new Error('child qualification test exceeded 3 seconds')), 3000);
  return Promise.race([work, raced.promise]).finally(() => clearTimeout(timer));
}
function entries(session: Session, prefix: string): [string, Record<string, unknown>][] {
  return [...session.journal.records].filter(([id]) => id.startsWith(prefix)).map(([id, value]) => [id, object(value)]);
}
function rows(session: Session): { seq: number; changes: Change[] }[] {
  return readFileSync(session.journal.path, 'utf8').trimEnd().split('\n').map(line => JSON.parse(line));
}
/** One interactive parent that creates a child; the child answers plain, then ends. */
function harness(t: TestContext) {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-child-qualification-')); const sessionId = randomUUID();
  const servers: ReturnType<typeof createAgentServer>[] = []; const counts = { parent: 0, child: 0 };
  const protocol: ProviderProtocol = { async *stream(request) {
    if (request.payload.messages[0].content.includes('CHILD.')) {
      counts.child += 1;
      // Round 1 is the plain stop under test; round 2 ends so the child can finish.
      yield counts.child === 1 ? { type: 'result', ...plain, responseRef: 'provider-forged' } as ModelEvent : { type: 'result', ...end };
      return;
    }
    counts.parent += 1;
    yield counts.parent === 1
      ? { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: 'create', name: 'conversation_create', arguments: '{"key":"probe","target":"probe","material":"go"}' }] } as ModelEvent
      : { type: 'result', text: 'parent done', stop: 'stop' } as ModelEvent;
  } };
  const delegation = { maxGeneration: 1, maxChildren: 1, targets: { probe: { model: 'prov/text', instructions: 'CHILD.', end: END } } };
  const server = createAgentServer({ dataDir, providers: [provider], protocol, resolveCredential: () => 'secret',
    channels: [defineInteractiveChannel({ name: 'flow', version: '1', model: 'prov/text', instructions: 'PARENT.', delegation })],
    authorize: () => true }) as AgentServer; servers.push(server);
  const session = server.createSession({ channel: 'flow', sessionId, principal: PRINCIPAL });
  t.after(async () => { try { for (const item of servers) await bounded(item.close()); } finally { rmSync(dataDir, { recursive: true, force: true }); } });
  return { session, counts, server };
}
function child(session: Session) { const found = [...session.delegation!.children.values()][0]; assert.ok(found); return found; }
function corrections(session: Session): [string, ConversationMessage][] {
  return entries(session, `message:${child(session).record.conversationId}:`)
    .filter(([, value]) => value.role === 'assistant' && value.toolCalls === undefined) as [string, ConversationMessage][];
}
/** Fire one real public stop decision the first time an adopted child answer precedes its correction. */
function stopWhenAdopted(t: TestContext, session: Session, stop: () => Promise<unknown>) {
  const prior = clock(); const state = { fired: false }; const errors: string[] = [];
  useClock({ now: () => {
    const at = prior.now();
    if (state.fired) return at;
    const adopted = entries(session, 'request:').some(([, value]) => value.result !== undefined
      && String(object(value.owner).conversationKey).startsWith('conversation:child:'));
    const feedback = entries(session, 'message:').some(([, value]) => value.content === END_FEEDBACK);
    if (!adopted || feedback) return at;
    state.fired = true;
    void stop().catch(error => errors.push(String((error as { code?: string }).code ?? error)));
    return at;
  }, callLater: prior.callLater });
  t.after(() => useClock(prior));
  return { state, errors };
}

for (const action of ['cancel', 'close'] as const) test(`synchronous ${action} between the adopted child answer and its correction writes neither message nor feedback`, async t => {
  const h = harness(t);
  const injection = stopWhenAdopted(t, h.session, () => (action === 'cancel' ? h.session.cancel() : h.session.close()));
  const result = await bounded((await h.session.submit('r1', 'go')).wait());
  await bounded(h.session.whenIdle());
  assert.equal(injection.state.fired, true); assert.deepEqual(injection.errors, []);
  if (action === 'cancel') assert.deepEqual(result, { status: 'cancelled' });
  else assert.notEqual(result.status, 'completed');
  // Zero correction, zero feedback, and no second model round was dispatched.
  assert.deepEqual(corrections(h.session), []); assert.equal(h.counts.child, 1);
  const cid = child(h.session).record.conversationId;
  assert.equal(entries(h.session, `message:${cid}:`).filter(([, value]) => value.content === END_FEEDBACK).length, 0);
  // cancel terminalizes this child; close only sets the session-wide closing flag.
  if (action === 'cancel') assert.equal(child(h.session).record.status, 'cancelled');
  else assert.equal(h.session.delegation!.closing, true);
  assert.equal(rows(h.session).flatMap(row => row.changes).filter(change => change.id === `message:${cid}:2`).length, 0);
  // The adopted canonical result and its succeeded attempt stay readable.
  const adopted = entries(h.session, 'request:').filter(([, value]) => value.result !== undefined
    && String(object(value.owner).conversationKey).startsWith('conversation:child:'));
  assert.equal(adopted.length, 1); const [key, value] = adopted[0];
  assert.deepEqual(value.result, { text: plain.text, blocks: plain.blocks, stop: plain.stop });
  const ref = key.slice('request:'.length);
  const attempt = object(h.session.journal.records.get(`attempt:${ref}:1`));
  assert.equal(attempt.status, 'succeeded'); assert.equal(attempt.responseRef, ref);
  // Precise timeline for this child's own ref: adoption, then the host stop, then nothing.
  const history = rows(h.session);
  const adoption = history.find(row => row.changes.some(change => change.id === key && object(change.value).result !== undefined));
  assert.ok(adoption);
  const decision = action === 'cancel' ? history.find(row => row.changes.some(change => change.id === 'stop'))?.seq : undefined;
  if (action === 'cancel') { assert.ok(decision !== undefined); assert.ok(adoption.seq < decision, 'the child answer is adopted before the host stop decides'); }
  else assert.equal(adoption.seq, history.at(-1)!.seq, 'a synchronous close appends nothing after the adopted child answer');
  assert.equal(history.flatMap(row => row.changes).filter(change => change.id.startsWith(`message:${cid}:`)).length, 2, 'only the opening prefix exists');
});

test('without reentry the same child correction still commits its adopted reference and runtime feedback', async t => {
  const h = harness(t);
  assert.deepEqual(await bounded((await h.session.submit('r1', 'go')).wait()), { status: 'completed', output: 'parent done' });
  await bounded(h.session.whenIdle());
  assert.equal(h.counts.child, 2); const [[key, message]] = corrections(h.session); assert.ok(message);
  const ref = message.responseRef; assert.equal(typeof ref, 'string'); assert.notEqual(ref, 'provider-forged');
  assert.equal(message.content, plain.text); assert.deepEqual(message.blocks, plain.blocks);
  assert.equal(message.index, 2); assert.equal(message.requestId, 'r1'); assert.equal(message.turnId, child(h.session).record.turnId);
  const feedback = object(h.session.journal.records.get(`message:${child(h.session).record.conversationId}:3`));
  assert.deepEqual(feedback, { index: 3, role: 'user', content: END_FEEDBACK, createdAt: message.createdAt, requestId: 'r1', turnId: child(h.session).record.turnId });
  const seq = h.session.journal.versions(key)[0].commitSeq;
  assert.equal(h.session.journal.versions(`message:${child(h.session).record.conversationId}:3`)[0].commitSeq, seq);
  assert.deepEqual(object(h.session.journal.records.get(`request:${ref}`)).result, { text: plain.text, blocks: plain.blocks, stop: plain.stop });
  assert.equal(child(h.session).record.status, 'completed');
});
