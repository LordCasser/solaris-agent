import assert from 'node:assert/strict';
import test from 'node:test';
import { sessionActivity } from '../src/core/surface/activity.js';
import type { ActivityRuntime } from '../src/core/surface/activity.js';
import { ServiceError } from '../src/errors/serviceError.js';

type Entry = readonly [string, unknown];
const NOW = '2026-03-01T00:00:00+00:00';
const LATER = '2026-03-01T00:00:02+00:00';
const ROOT = 'conversation:investigation:opaque:scan';
const CHILD = 'conversation:child:t-root:kid';
const session = (kind = 'interactive'): Entry => ['session', { sessionId: 's1', channel: 'ch', kind }];
const main: Entry = ['conversation', { conversationId: 'main', kind: 'interactive', createdAt: NOW }];
const input = (id: string, status = 'included', turnId: string | undefined = 't1', extra = {}): Entry =>
  [`input:${id}`, { requestId: id, status, ...(status === 'included' && turnId !== undefined ? { turnId } : {}), ...extra }];
const turn = (id = 't1', requestId = 'r1', status = 'running', extra = {}): Entry =>
  [`turn:${id}`, { turnId: id, requestId, status, startedAt: NOW,
    ...(status === 'completed' ? { output: 'private output' } : {}),
    ...(['failed', 'blocked'].includes(status) ? { code: 'authorization-unavailable' } : {}), ...extra }];
const request = (ref = 'q1', submissionId = 'r1', turnId: string | null = 't1', conversationKey: string | null = 'conversation', extra = {}): Entry =>
  [`request:${ref}`, { model: 'p/m', wireModel: 'm', origin: 'interactive-turn', purpose: 'answer',
    owner: { submissionId, ...(turnId === null ? {} : { turnId, conversationKey }) },
    messages: [{ content: 'private prompt' }], frozenAt: NOW, ...extra }];
const attempt = (ref = 'q1', number = 1, status = 'pending', extra = {}): Entry =>
  [`attempt:${ref}:${number}`, { number, status, startedAt: NOW, ...extra }];
const call = (ref = 'c1', name = 'lookup', extra = {}): Entry =>
  [`call:${ref}`, { callRef: ref, name, status: 'running', turnId: 't1', requestId: 'r1',
    rawArguments: '{"private":"arguments"}', prepared: { private: 'prepared' }, ...extra }];
const root = (conversationId = 'root', turnId = 't-root', key = ROOT): Entry =>
  [key, { key, conversationId, turnId, configuration: 'scan' }];
const opening = (cid = 'root', turnId = 't-root', requestId = 'r1'): Entry =>
  [`message:${cid}:1`, { index: 1, turnId, requestId, createdAt: NOW, role: 'user', content: 'private material' }];
const checkpoint = (status = 'active', code?: string): Entry =>
  ['workflow', { state: {}, saved: {}, requests: {}, revision: 0,
    investigations: { scan: { conversationKey: ROOT, status, ...(code === undefined ? {} : { code }) } } }];
const child = (extra = {}): Entry => [CHILD, { key: CHILD, conversationId: 'child', turnId: 't-child', requestId: 'r1',
  target: 'scan', generation: 1, status: 'working', delegationKey: 'kid', material: 'private child',
  parent: { conversationKey: ROOT, conversationId: 'root', turnId: 't-root' }, ...extra }];
const records = (...entries: Entry[]): Map<string, unknown> => new Map(entries);
const interactive = (...extra: Entry[]) => records(session(), main, input('r1'), turn(), ...extra);
const workflow = (...extra: Entry[]) => records(session('workflow'), input('r1', 'accepted', undefined), root(), opening(), checkpoint(), ...extra);
const code = (expected: string, status: number) => (error: unknown): boolean =>
  error instanceof ServiceError && error.code === expected && error.status === status;

// These are physical writer identities, not logical-key aliases or fake conversations.
test('main is idle without an included turn; generation never gets a placeholder', () => {
  const idle = sessionActivity(records(session(), main, input('queued', 'queued', undefined)), 4);
  assert.deepEqual(idle, { sessionId: 's1', commitSeq: 4, conversations: [{
    conversationId: 'main', parentConversationId: null, turnId: null, generation: 0,
    status: 'idle', activity: 'idle', modelCalls: 0, toolCalls: 0, lastEventAt: null,
  }], requests: [] });
  const direct = sessionActivity(records(session('generation'), input('r1', 'accepted', undefined),
    request('q1', 'r1', null, null, { origin: 'generation' }), attempt()), 5);
  assert.deepEqual(direct.conversations, []);
  assert.equal(direct.requests[0].conversationId, null);
  assert.ok(!('inputs' in direct));
  assert.ok(!('partials' in direct));
});

test('main chooses an open included main turn before latest admitted main, ignoring child turns', () => {
  const data = records(session(), main, input('z-first', 'included', 't-first'), turn('t-first', 'z-first'),
    input('a-last', 'included', 't-last'), turn('t-last', 'a-last', 'completed'),
    turn('child-turn', 'z-first', 'running'));
  assert.equal(sessionActivity(data, 1).conversations[0].turnId, 't-first');
  data.set('turn:t-first', turn('t-first', 'z-first', 'completed')[1]);
  const latest = sessionActivity(data, 2).conversations[0];
  assert.equal(latest.turnId, 't-last');
  assert.equal(latest.status, 'completed');
  assert.equal(latest.activity, 'idle');
});

test('program roots expose their opaque reference and children retain frozen parent/generation', () => {
  const view = sessionActivity(workflow(child()), 7, { activeTurns: ['t-root', 't-child'] });
  const byId = new Map(view.conversations.map(item => [item.conversationId, item]));
  assert.equal(byId.get('root')?.investigationRef, ROOT);
  assert.equal(byId.get('root')?.parentConversationId, null);
  assert.equal(byId.get('root')?.generation, 0);
  assert.equal(byId.get('child')?.parentConversationId, 'root');
  assert.equal(byId.get('child')?.generation, 1);
  assert.equal(byId.get('child')?.turnId, 't-child');
  assert.ok(!('investigationRef' in byId.get('child')!));
  assert.ok(!('investigationRef' in sessionActivity(interactive(), 1).conversations[0]));
});

test('live summaries distinguish driver, model and tools from orphaned durable pending', () => {
  const data = interactive(request(), attempt(), call());
  const cold = sessionActivity(data, 1);
  assert.equal(cold.requests[0].status, 'unknown');
  assert.equal(cold.conversations[0].status, 'blocked');
  assert.equal(cold.conversations[0].activity, 'waiting');
  const tool = sessionActivity(data, 1, { activeTurns: ['t1'], activeToolCalls: ['c1'] });
  assert.equal(tool.conversations[0].status, 'working');
  assert.equal(tool.conversations[0].activity, 'tool');
  const model = sessionActivity(data, 1, { activeRequests: ['q1'], activeToolCalls: ['c1'], activeTurns: ['t1'] });
  assert.equal(model.requests[0].status, 'running');
  assert.equal(model.conversations[0].activity, 'model');
});

test('blocked remains a checkpoint with actual activity while settled turns stay idle; completed request survives owner stop', () => {
  const runtime = { activeTurns: ['t1'], activeRequests: ['q1'], activeToolCalls: ['c1'] };
  const blocked = sessionActivity(interactive(turn('t1', 'r1', 'blocked'), request(), attempt(), call()), 3, runtime);
  assert.equal(blocked.conversations[0].status, 'blocked');
  assert.equal(blocked.conversations[0].activity, 'model');
  assert.equal(sessionActivity(interactive(turn('t1', 'r1', 'blocked')), 3).conversations[0].activity, 'waiting');
  for (const status of ['completed', 'failed', 'cancelled']) {
    const view = sessionActivity(interactive(turn('t1', 'r1', status), request(), attempt('q1', 1, 'succeeded'), call()), 3, runtime);
    assert.equal(view.conversations[0].status, status);
    assert.equal(view.conversations[0].activity, 'idle');
    assert.equal(view.requests[0].status, 'completed');
  }
  const stopped = sessionActivity(interactive(turn('t1', 'r1', 'cancelled'),
    request(), attempt(), request('q2'), attempt('q2', 1, 'failed'), request('q3')), 4, runtime);
  assert.deepEqual(stopped.requests.map(item => item.status), ['cancelled', 'cancelled', 'cancelled']);
  const rootStop = sessionActivity(workflow(input('r1', 'cancelled', undefined), child({ status: 'cancelled' }),
    request('q1', 'r1', 't-root', ROOT), attempt()), 5, { activeTurns: ['t-root'] });
  assert.equal(rootStop.conversations.find(item => item.conversationId === 'root')?.status, 'cancelled');
  assert.equal(rootStop.requests[0].status, 'cancelled');
});

test('coordination waits and unstarted declarations never masquerade as an ordinary live tool', () => {
  for (const entry of [
    call('c1', 'conversation_observe', { prepared: { wait: true } }),
    call('c1', 'conversation_message', { prepared: { mode: 'ask' } }),
    call('c1', 'lookup', { dispatchStarted: false }),
    call('c1', 'lookup', { status: 'succeeded' }),
  ]) {
    assert.equal(sessionActivity(interactive(entry), 1, { activeTurns: ['t1'], activeToolCalls: ['c1'] }).conversations[0].activity, 'waiting');
  }
  const send = interactive(call('c1', 'conversation_message', { dispatchStarted: true, prepared: { mode: 'send' } }));
  assert.equal(sessionActivity(send, 1, { activeTurns: ['t1'], activeToolCalls: ['c1'] }).conversations[0].activity, 'tool');
  assert.equal(sessionActivity(send, 1, { activeTurns: ['t1'] }).conversations[0].activity, 'waiting');
  const ask = request('ask', 'r1', 't1', 'conversation', { purpose: 'ask' });
  assert.equal(sessionActivity(interactive(ask, attempt('ask'), call('c1', 'conversation_message', { prepared: { mode: 'ask' } })),
    1, { activeTurns: ['t1'], activeRequests: ['ask'], activeToolCalls: ['c1'] }).conversations[0].activity, 'model');
});

test('model and tool counters count unique same-turn identities across every purpose, including legacy attempts', () => {
  const data = interactive(request(), attempt(), ['attempt:q1', { number: 1, status: 'pending', startedAt: NOW }],
    attempt('q1', 2, 'failed'), request('ask', 'r1', 't1', 'conversation', { purpose: 'ask' }), attempt('ask', 1, 'succeeded'),
    request('summary', 'r1', 't1', 'conversation', { purpose: 'summary', summaryFor: 'q1' }), attempt('summary'),
    call('c1'), call('c2', 'conversation_observe'), call('foreign', 'lookup', { turnId: 'other' }),
    input('r2', 'included', 't2'), turn('t2', 'r2', 'completed'),
    request('old', 'r2', 't2'), attempt('old'));
  const row = sessionActivity(data, 1).conversations[0];
  assert.equal(row.turnId, 't1');
  assert.equal(row.modelCalls, 4);
  assert.equal(row.toolCalls, 2);
  assert.equal(sessionActivity(data, 1).requests.find(item => item.requestRef === 'q1')?.status, 'failed');
  data.set('attempt:q1:3', { number: 3, status: 'pending' });
  assert.equal(sessionActivity(data, 1).requests.find(item => item.requestRef === 'q1')?.status, 'unknown');
  assert.equal(sessionActivity(data, 1, { activeRequests: ['q1'] }).requests.find(item => item.requestRef === 'q1')?.status, 'running');
});

test('authoritative attempt forms settle status and accepted result remains completed', () => {
  const data = interactive(request(), ['attempt:q1', { number: 1, status: 'pending' }], attempt('q1', 1, 'succeeded'));
  assert.equal(sessionActivity(data, 1).requests[0].status, 'completed');
  assert.equal(sessionActivity(data, 1).conversations[0].modelCalls, 1);
  data.set('attempt:q1', { number: 1, status: 'failed' });
  assert.throws(() => sessionActivity(data, 1), code('corrupt-session', 503));
  assert.equal(sessionActivity(interactive(request('q1', 'r1', 't1', 'conversation', { result: { status: 'completed', text: 'secret' } })), 1).requests[0].status, 'completed');
});

test('lastEventAt uses the latest saved same-turn event and preserves its original timestamp text', () => {
  const data = interactive(request(), attempt('q1', 1, 'pending', { finishedAt: '2026-03-01T00:00:01Z' }),
    call('c1', 'lookup', { updatedAt: '2026-03-01T00:00:01.500Z' }),
    ['message:1', { index: 1, turnId: 't1', createdAt: LATER, content: 'private message' }],
    ['message:other:1', { index: 1, turnId: 'other', createdAt: '2099-01-01T00:00:00Z' }]);
  assert.equal(sessionActivity(data, 1).conversations[0].lastEventAt, LATER);
  const noTimes = workflow();
  noTimes.set('message:root:1', { index: 1, requestId: 'r1', turnId: 't-root', content: 'secret' });
  assert.equal(sessionActivity(noTimes, 1).conversations[0].lastEventAt, null);
});

test('root recovery keeps old requests on original physical id and child frozen parent', () => {
  const data = workflow(root('new-root', 'new-turn'), opening('new-root', 'new-turn'), child(),
    request('old', 'r1', 't-root', ROOT, { origin: 'investigation' }), attempt('old', 1, 'succeeded'),
    request('new', 'r1', 'new-turn', ROOT, { origin: 'investigation' }), attempt('new'),
    request('child', 'r1', 't-child', CHILD, { origin: 'child-workflow' }), attempt('child'));
  const view = sessionActivity(data, 8);
  assert.deepEqual(Object.fromEntries(view.requests.map(item => [item.requestRef, item.conversationId])),
    { child: 'child', new: 'new-root', old: 'root' });
  assert.equal(view.conversations.find(item => item.conversationId === 'child')?.parentConversationId, 'root');
  assert.ok(!view.conversations.some(item => item.conversationId === 'root'));
  assert.throws(() => sessionActivity(data, 8, undefined, 'root'), code('conversation-not-found', 404));
  const scoped = sessionActivity(data, 8, undefined, 'new-root');
  assert.equal(scoped.conversations.length, 1);
  assert.deepEqual(scoped.requests.map(item => item.requestRef), ['new']);
  data.set(CHILD, child({ parent: { conversationKey: ROOT, conversationId: 'wrong', turnId: 't-root' } })[1]);
  assert.throws(() => sessionActivity(data, 8), code('corrupt-session', 503));
});

test('scope accepts exactly a real current conversation id and excludes direct requests', () => {
  const data = workflow(request('root', 'r1', 't-root', ROOT), attempt('root'),
    request('direct', 'r1', null, null, { origin: 'investigation' }));
  const view = sessionActivity(data, 2, undefined, 'root');
  assert.equal(view.conversations.length, 1);
  assert.deepEqual(view.requests.map(item => item.requestRef), ['root']);
  for (const value of ['', 3, null]) assert.throws(() => sessionActivity(data, 2, undefined, value as string), code('invalid-activity-scope', 400));
  for (const value of [ROOT, 'main', 'missing']) assert.throws(() => sessionActivity(data, 2, undefined, value), code('conversation-not-found', 404));
});

test('loop exposes only active or latest admitted round, including direct requests', () => {
  const oldRoot = 'conversation:investigation:r1:scan';
  const newRoot = 'conversation:investigation:r2:scan';
  const data = records(session('loop'),
    input('r1', 'completed', undefined, { round: 1 }), input('r2', 'accepted', undefined, { round: 2 }),
    root('old', 'old-turn', oldRoot), opening('old', 'old-turn', 'r1'),
    root('new', 'new-turn', newRoot), opening('new', 'new-turn', 'r2'),
    ['workflow', { investigations: { scan: { conversationKey: newRoot, status: 'active' } } }],
    ['loop', { active: 'r2', rounds: 2 }],
    request('old', 'r1', 'old-turn', oldRoot), request('new', 'r2', 'new-turn', newRoot),
    request('direct', 'r2', null, null));
  for (const active of ['r2', null]) {
    data.set('loop', { active, rounds: 2 });
    const view = sessionActivity(data, 3);
    assert.deepEqual(view.conversations.map(item => item.conversationId), ['new']);
    assert.deepEqual(view.requests.map(item => item.requestRef), ['direct', 'new']);
    assert.throws(() => sessionActivity(data, 3, undefined, 'old'), code('conversation-not-found', 404));
  }
});

test('previews bind their exact committed request, attempt, conversation and turn while foreign ones drop', () => {
  const data = interactive(request(), attempt(), request('done'), attempt('done', 1, 'succeeded'));
  const partial = { requestRef: 'q1', attempt: 1, conversationId: 'main', turnId: 't1', blocks: [{ text: 'preview' }] };
  const runtime: ActivityRuntime = { activeRequests: ['q1'], partials: [partial, { ...partial, conversationId: 'other' },
    { ...partial, turnId: 'other' }, { ...partial, attempt: 2 }, { ...partial, requestRef: 'done' },
    { ...partial, requestRef: 'foreign' }, { requestRef: 'q1', attempt: 1, blocks: [] }] };
  const before = structuredClone(data);
  const runtimeBefore = structuredClone(runtime);
  const view = sessionActivity(data, 3, runtime);
  // 纯投影只核原 attempt 身份与未失效 owner,不要求 pending/running:已收尾
  // 请求的身份匹配草稿与未显式身份的草稿仍按提交身份绑定交付。
  assert.deepEqual(view.partials, [partial, { ...partial, requestRef: 'done' },
    { requestRef: 'q1', attempt: 1, conversationId: 'main', turnId: 't1', blocks: [] }]);
  assert.deepEqual(data, before);
  assert.deepEqual(runtime, runtimeBefore);
  (view.partials![0].blocks[0] as { text: string }).text = 'changed';
  assert.deepEqual(runtime, runtimeBefore);
  data.set('attempt:q1:2', { number: 2, status: 'pending' });
  assert.ok(!('partials' in sessionActivity(data, 4, { partials: [partial] })));
  data.set('turn:t1', turn('t1', 'r1', 'cancelled')[1]);
  // 取消的 turn 不再由纯投影丢弃身份匹配的草稿(丢弃发生在 settle 扫描);错序照旧丢弃。
  assert.deepEqual(sessionActivity(data, 5, { partials: [{ ...partial, attempt: 2 }] }).partials,
    [{ ...partial, attempt: 2, conversationId: 'main', turnId: 't1' }]);
  assert.ok(!('partials' in sessionActivity(data, 5, { partials: [{ ...partial, attempt: 3 }] })));
});

test('activity never reads or leaks request, message, call arguments, prepared bodies or artifacts', () => {
  const forbidden = () => { throw new Error('body was read'); };
  const q = request()[1] as Record<string, unknown>;
  Object.defineProperty(q, 'messages', { get: forbidden });
  Object.defineProperty(q, 'payload', { get: forbidden });
  const c = call('c1', 'lookup')[1] as Record<string, unknown>;
  Object.defineProperty(c, 'rawArguments', { get: forbidden });
  Object.defineProperty(c, 'prepared', { get: forbidden });
  Object.defineProperty(c, 'evidence', { get: forbidden });
  const message = { turnId: 't1', createdAt: NOW };
  Object.defineProperty(message, 'content', { get: forbidden });
  const view = sessionActivity(interactive(['request:q1', q], attempt(), ['call:c1', c], ['message:1', message]),
    1, { activeToolCalls: ['c1'], activeTurns: ['t1'], status: 'completed', conversations: [{ status: 'completed' }] } as ActivityRuntime);
  const serialized = JSON.stringify(view);
  for (const field of ['owner', 'role', 'payload', 'messages', 'prepared', 'content', 'private', 'rawArguments', 'body']) {
    assert.ok(!serialized.includes(field), field);
  }
  assert.equal(view.conversations[0].status, 'working');
  assert.equal(view.conversations[0].activity, 'tool');
});

test('summary chains retain the exact frozen owner and reject missing sources, cycles and mismatches', () => {
  const source = request('answer');
  const summary = request('summary', 'r1', 't1', 'conversation', { purpose: 'summary', summaryFor: 'answer' });
  const nested = request('nested', 'r1', 't1', 'conversation', { purpose: 'summary', summaryFor: 'summary' });
  assert.equal(sessionActivity(interactive(source, summary, nested), 1).requests.length, 3);
  assert.throws(() => sessionActivity(interactive(summary), 1), code('corrupt-session', 503));
  assert.throws(() => sessionActivity(interactive(source, summary,
    request('answer', 'r1', 't1', 'conversation', { purpose: 'summary', summaryFor: 'summary' })), 1), code('corrupt-session', 503));
  assert.throws(() => sessionActivity(interactive(source, input('r2', 'included', 't2'), turn('t2', 'r2'),
    request('summary', 'r2', 't2', 'conversation', { purpose: 'summary', summaryFor: 'answer' })), 1), code('corrupt-session', 503));
  assert.throws(() => sessionActivity(interactive(source,
    request('summary', 'r1', 't1', 'conversation', { purpose: 'answer', summaryFor: 'answer' })), 1), code('corrupt-session', 503));
});

test('previews survive inactive dispatches and completed, failed, cancelled or stopped owners by identity', () => {
  const preview = { requestRef: 'q1', attempt: 1, conversationId: 'main', turnId: 't1', blocks: [{ text: 'draft' }] };
  // 无活跃调度:纯投影不要求 dispatch active,身份绑定即交付(保留窗口)。
  assert.deepEqual(sessionActivity(interactive(request(), attempt()), 1, { partials: [preview] }).partials, [preview]);
  for (const status of ['completed', 'failed', 'cancelled']) {
    const view = sessionActivity(interactive(turn('t1', 'r1', status), request(), attempt()),
      1, { activeRequests: ['q1'], partials: [preview] });
    assert.deepEqual(view.partials, [preview]);
  }
  const directPreview = { ...preview, conversationId: null, turnId: null };
  for (const status of ['completed', 'failed', 'cancelled', 'discarded']) {
    const data = records(session('generation'), input('r1', status, undefined), request('q1', 'r1', null, null), attempt());
    assert.deepEqual(sessionActivity(data, 1, { activeRequests: ['q1'], partials: [directPreview] }).partials, [directPreview]);
  }
  const view = sessionActivity(interactive(request(), attempt(),
    ['stop', { status: 'cancelled', requestId: 'r1', requestedAt: NOW }]), 1, { activeRequests: ['q1'], partials: [preview] });
  assert.deepEqual(view.partials, [preview]);
});

test('pending requests with finished owners ignore stale active refs and keep preview eligibility', () => {
  for (const ownerKind of ['input', 'turn'] as const) for (const status of ['completed', 'failed', 'cancelled', 'discarded']) {
    if (ownerKind === 'turn' && status === 'discarded') continue;
    const data = ownerKind === 'input'
      ? records(session('generation'), input('r1', status, undefined), request('q1', 'r1', null, null), attempt())
      : interactive(turn('t1', 'r1', status), request(), attempt());
    const preview = { requestRef: 'q1', attempt: 1, conversationId: ownerKind === 'input' ? null : 'main',
      turnId: ownerKind === 'input' ? null : 't1', blocks: [{ text: 'draft' }] };
    const runtime = { activeRequests: ['q1'], partials: [preview] };
    const view = sessionActivity(data, 1, runtime);
    const stopped = status === 'cancelled' || status === 'discarded';
    assert.equal(view.requests[0].status, stopped ? 'cancelled' : 'unknown', `${ownerKind} ${status}`);
    // 已收尾 owner 不再剥夺身份匹配草稿的投影资格;active ref 只影响 request 状态。
    assert.deepEqual(view.partials, [preview]);
    data.set('attempt:q1:1', attempt('q1', 1, 'failed')[1]);
    assert.equal(sessionActivity(data, 1, runtime).requests[0].status, stopped ? 'cancelled' : 'failed');
    data.set('attempt:q1:1', attempt('q1', 1, 'succeeded')[1]);
    assert.equal(sessionActivity(data, 1, runtime).requests[0].status, 'completed');
  }
  const preview = { requestRef: 'q1', attempt: 1, conversationId: 'main', turnId: 't1', blocks: [] };
  const live = interactive(request(), attempt());
  assert.equal(sessionActivity(live, 1, { activeRequests: ['q1'], partials: [preview] }).requests[0].status, 'running');
  assert.equal(sessionActivity(live, 1, { activeRequests: ['q1'], partials: [preview] }).partials?.length, 1);
  assert.equal(sessionActivity(live, 1).requests[0].status, 'unknown');
});

test('ordinary failed or completed owners do not cancel failed attempts; actual stops do', () => {
  for (const status of ['failed', 'completed']) {
    const data = records(session('generation'), input('r1', status, undefined), request('q1', 'r1', null, null), attempt('q1', 1, 'failed'));
    assert.equal(sessionActivity(data, 1).requests[0].status, 'failed');
  }
  const stopped = interactive(request(), attempt('q1', 1, 'failed'), ['stop', { status: 'cancelled', requestId: 'r1', requestedAt: NOW }]);
  assert.equal(sessionActivity(stopped, 1).requests[0].status, 'cancelled');
  for (const field of ['completedAt', 'failedAt', 'cancelledAt', 'blockedAt']) {
    const data = workflow(input('r1', 'blocked', undefined, { [field]: LATER }));
    assert.equal(sessionActivity(data, 1).conversations[0].lastEventAt, LATER);
  }
});
