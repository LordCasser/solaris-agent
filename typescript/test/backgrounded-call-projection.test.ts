/** A handed-off tool call as a stored record and as a public projection.

    A handoff record is the dispatch's running record with `backgrounded` in
    place of `running`, and its single receipt pairs in the same batch. The
    runtime that produces that batch is a separate change with its own cases;
    these assert the stored shape and what the pure projections make of it:
    the parser, a real Journal replay, the fact page, the tool event cursor
    and the activity view. */
import assert from 'node:assert/strict';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { ActivityRuntime } from '../src/core/surface/activity.js';
import { sessionActivity } from '../src/core/surface/activity.js';
import type { ToolFactOptions } from '../src/core/surface/facts.js';
import { toolFacts } from '../src/core/surface/facts.js';
import type { ToolEvent } from '../src/core/surface/toolEvents.js';
import { toolEventCursor } from '../src/core/surface/toolEvents.js';
import { loadCalls, parseCall } from '../src/core/tool/records.js';
import { ServiceError } from '../src/errors/serviceError.js';
import { Journal } from '../src/storage/journal.js';

/** The Session background capacity: also the most origins one control call names. */
const CAPACITY = 32;
const AT = '2026-03-01T00:00:00.000Z';
const SCOPE = { requestId: 'r1', conversationId: 'main' };
const uuid = (index: number): string => `00000000-0000-4000-8000-${String(index).padStart(12, '0')}`;
const ORIGIN = uuid(1);
const CONTROL = uuid(2);
const SIBLING = uuid(3);
const LOWER = 'abcdefab-0000-4000-8000-00000000000a';
const UPPER = LOWER.toUpperCase();
const CONTINUATION = { p1: `p1.${'a'.repeat(64)}`, kind: 'evidence', bytes: 10, digest: 'b'.repeat(64) };
const corrupt = (error: unknown): boolean => error instanceof ServiceError && error.code === 'corrupt-session' && error.status === 503;

/** The dispatch's running record, settled as handed off: same identity and facts, no result of its own. */
function handoff(extra: Record<string, unknown> = {}): Record<string, unknown> {
  return { callRef: ORIGIN, name: 'work', rawArguments: '{"value":"x"}', prepared: { value: 'x' }, status: 'backgrounded',
    sources: ['original'], turnId: 't1', requestId: 'r1', ...extra };
}

/** The control call that consumed the task's outcome under its own identity. */
function consumer(extra: Record<string, unknown> = {}): Record<string, unknown> {
  return { callRef: CONTROL, name: 'background_task', rawArguments: '{}', status: 'succeeded', sources: [],
    prepared: { action: 'wait', taskIds: [ORIGIN], mode: 'all', until: 'terminal', timeoutMs: 30000 },
    evidence: { value: { status: 'completed', result: 'late' } }, backgroundOriginRefs: [ORIGIN], turnId: 't1', requestId: 'r1', ...extra };
}

const origins = (count: number, first = 10): string[] => Array.from({ length: count }, (_, index) => uuid(index + first));

test('parseCall accepts a handoff and a control call\'s origins, and refuses every other shape', () => {
  const parsed = parseCall(ORIGIN, handoff());
  assert.equal(parsed.status, 'backgrounded');
  for (const field of ['evidence', 'continuation', 'backgroundOriginRefs']) assert.equal(Object.hasOwn(parsed, field), false);
  // `null` is the writer's absent evidence, the same as on every other status.
  assert.equal(parseCall(ORIGIN, handoff({ evidence: null })).status, 'backgrounded');
  for (const extra of [{ evidence: { value: 1 } }, { evidence: { artifactRef: 'a'.repeat(64), bytes: 3 } }, { continuation: CONTINUATION }]) {
    assert.throws(() => parseCall(ORIGIN, handoff(extra)), corrupt);
  }
  // Only a handoff is constrained: the same evidence still belongs to an ordinary success.
  assert.deepEqual(parseCall(ORIGIN, handoff({ status: 'succeeded', evidence: { value: 1 } })).evidence, { value: 1 });
  for (const status of ['background', 'handed-off', 'completed']) assert.throws(() => parseCall(ORIGIN, handoff({ status })), corrupt);

  assert.deepEqual(parseCall(CONTROL, consumer()).backgroundOriginRefs, [ORIGIN]);
  const full = origins(CAPACITY);
  assert.deepEqual(parseCall(CONTROL, consumer({ backgroundOriginRefs: full })).backgroundOriginRefs, full);
  // A generated reference is spelled in lowercase; the same UUID in uppercase is not one.
  assert.deepEqual(parseCall(CONTROL, consumer({ backgroundOriginRefs: [ORIGIN, LOWER] })).backgroundOriginRefs, [ORIGIN, LOWER]);
  // Empty, over capacity, repeated, the control itself, not a generated reference, not a list.
  for (const backgroundOriginRefs of [[], [...full, uuid(60)], [ORIGIN, ORIGIN], [CONTROL], ['task-1'], [UPPER],
    [ORIGIN, 7], [ORIGIN, null], 'x', {}]) {
    assert.throws(() => parseCall(CONTROL, consumer({ backgroundOriginRefs })), corrupt);
  }
  // Another tool, another control status, and a handoff itself never name origins.
  for (const [name, status] of [['work', 'succeeded'], ['read_artifact', 'succeeded'], ['background_task', 'running'],
    ['background_task', 'failed'], ['background_task', 'not-executed']] as const) {
    assert.throws(() => parseCall(CONTROL, consumer({ name, status })), corrupt);
  }
  assert.throws(() => parseCall(ORIGIN, handoff({ backgroundOriginRefs: [CONTROL] })), corrupt);
});

test('a real Journal replays the stored handoff and control record, and refuses a damaged one from its bytes', t => {
  const directory = mkdtempSync(join(tmpdir(), 'solaris-backgrounded-replay-'));
  const opened: Journal[] = [];
  t.after(() => {
    for (const journal of opened) journal.close();
    rmSync(directory, { recursive: true, force: true });
  });
  const open = (name: string): Journal => {
    const journal = new Journal(join(directory, name));
    opened.push(journal);
    return journal;
  };
  const full = origins(CAPACITY);
  const writer = open('session.jsonl');
  writer.append([{ id: `call:${ORIGIN}`, value: handoff() }, { id: `call:${CONTROL}`, value: consumer({ backgroundOriginRefs: full }) }]);
  writer.close();
  const bytes = readFileSync(writer.path);
  const calls = loadCalls(open('session.jsonl').records);
  assert.deepEqual(calls.get(ORIGIN), handoff());
  assert.deepEqual(calls.get(CONTROL)?.backgroundOriginRefs, full);
  assert.deepEqual(readFileSync(writer.path), bytes, 'a replay reads the stored lines and rewrites none');

  const damaged: readonly [string, Record<string, unknown>][] = [
    [`call:${ORIGIN}`, handoff({ evidence: { value: 1 } })],
    [`call:${ORIGIN}`, handoff({ continuation: CONTINUATION })],
    [`call:${ORIGIN}`, handoff({ backgroundOriginRefs: [CONTROL] })],
    [`call:${CONTROL}`, consumer({ backgroundOriginRefs: [...full, uuid(60)] })],
    [`call:${CONTROL}`, consumer({ backgroundOriginRefs: [ORIGIN, ORIGIN] })],
    [`call:${CONTROL}`, consumer({ backgroundOriginRefs: [CONTROL] })],
    [`call:${CONTROL}`, consumer({ backgroundOriginRefs: ['task-1'] })],
    [`call:${CONTROL}`, consumer({ status: 'failed' })],
  ];
  for (const [index, [id, value]] of damaged.entries()) {
    const name = `damaged-${String(index)}.jsonl`;
    const damagedWriter = open(name);
    damagedWriter.append([{ id, value }]);
    damagedWriter.close();
    assert.throws(() => loadCalls(open(name).records), corrupt, name);
  }
});

/** One interactive main turn: the origin and its consumer are declared and each receipted once. */
function journal(): Map<string, unknown> {
  return new Map<string, unknown>([
    ['session', { sessionId: 's1', channel: 'ch', kind: 'interactive' }],
    ['conversation', { conversationId: 'main', kind: 'interactive', createdAt: AT }],
    ['input:r1', { requestId: 'r1', status: 'included', turnId: 't1' }],
    ['turn:t1', { turnId: 't1', requestId: 'r1', status: 'running', startedAt: AT }],
    ['request:q1', { model: 'p/m', wireModel: 'm', origin: 'interactive-turn', purpose: 'answer',
      owner: { submissionId: 'r1', turnId: 't1', conversationKey: 'conversation' },
      messages: [{ content: 'private prompt' }], frozenAt: AT }],
    ['attempt:q1:1', { number: 1, status: 'pending', startedAt: AT }],
    [`call:${ORIGIN}`, handoff()],
    [`call:${CONTROL}`, consumer()],
    ['message:1', { index: 1, role: 'user', turnId: 't1', requestId: 'r1', content: 'private material', createdAt: AT }],
    ['message:2', { index: 2, role: 'assistant', turnId: 't1', requestId: 'r1', content: '', createdAt: AT,
      toolCalls: [{ callRef: ORIGIN, id: 'p1', name: 'work', arguments: '{"value":"x"}' },
        { callRef: CONTROL, id: 'p2', name: 'background_task', arguments: '{}' }] }],
    ['message:3', { index: 3, role: 'tool', turnId: 't1', requestId: 'r1', callRef: ORIGIN, name: 'work', isError: false,
      content: 'handed to the background', createdAt: AT }],
    ['message:4', { index: 4, role: 'tool', turnId: 't1', requestId: 'r1', callRef: CONTROL, name: 'background_task', isError: false,
      content: '{"status":"completed"}', createdAt: AT }],
  ]);
}

test('facts and tool events publish a handoff as its own state and never complete it', () => {
  const origin = { callRef: ORIGIN, name: 'work', status: 'backgrounded', turnId: 't1', conversationId: 'main', prepared: { value: { value: 'x' } } };
  // Live dispatch behind the handoff, on whichever dispatch tier wrote it, changes nothing.
  for (const [extra, activeToolCalls] of [[{}, []], [{ dispatchStarted: true }, [ORIGIN]], [{}, undefined]] as const) {
    const data = journal();
    data.set(`call:${ORIGIN}`, handoff(extra));
    const runtime = activeToolCalls === undefined ? {} : { activeToolCalls };
    const page = toolFacts(data, 9, { scope: SCOPE, runtime } as ToolFactOptions);
    assert.deepEqual(page.items.map(item => [item.callRef, item.status]), [[ORIGIN, 'backgrounded'], [CONTROL, 'completed']]);
    assert.deepEqual(page.items[0], origin);
    assert.equal('evidence' in page.items[0], false);
    assert.equal('code' in page.items[0], false);
    // The consumer's own evidence is a reference to its own record, never to the handoff.
    assert.deepEqual(page.items[1].evidence?.ref.callRef, CONTROL);
    const events = [...toolEventCursor(data, 9, activeToolCalls === undefined ? undefined : { runtime })];
    assert.deepEqual(events.map(event => [event.callRef, event.status, event.finishedAt]),
      [[ORIGIN, 'backgrounded', null], [CONTROL, 'completed', null]]);
    assert.equal(Object.keys(events[0]).length, 11);
  }
  // A consumer without its receipt is unknown; the handoff it reads stays handed off.
  const unpaired = journal();
  unpaired.delete('message:4');
  assert.deepEqual(toolFacts(unpaired, 8, { scope: SCOPE }).items.map(item => item.status), ['backgrounded', 'unknown']);
  assert.equal([...toolEventCursor(unpaired, 8)][0].status, 'backgrounded');
  // Without its own receipt the handoff is still no success of any kind.
  const unreceipted = journal();
  unreceipted.delete('message:3');
  assert.equal(toolFacts(unreceipted, 8, { scope: SCOPE }).items[0].status, 'backgrounded');
  for (const status of ['background', 'handed-off']) {
    const data = journal();
    data.set(`call:${ORIGIN}`, handoff({ status }));
    assert.throws(() => [...toolEventCursor(data, 8)], corrupt);
  }
});

test('activity keeps a handed-off call out of the foreground tool state', () => {
  const live: ActivityRuntime = { activeTurns: ['t1'] };
  const row = (data: Map<string, unknown>, runtime: ActivityRuntime) => sessionActivity(data, 10, runtime).conversations[0];
  // The task may still be running: its dispatch is no longer the conversation's foreground work.
  // The handoff stays one call of its turn, beside the control call that consumed it.
  const waiting = row(journal(), { ...live, activeToolCalls: [ORIGIN] });
  assert.deepEqual([waiting.status, waiting.activity, waiting.toolCalls], ['working', 'waiting', 2]);
  assert.deepEqual([row(journal(), live).activity, row(journal(), { activeToolCalls: [ORIGIN] }).activity], ['waiting', 'waiting']);
  // A real foreground dispatch of the same turn is still the tool state; the handoff adds nothing to it.
  const data = journal();
  data.set(`call:${SIBLING}`, { callRef: SIBLING, name: 'work', rawArguments: '{}', prepared: {}, status: 'running', dispatchStarted: true,
    turnId: 't1', requestId: 'r1' });
  assert.equal(row(data, { ...live, activeToolCalls: [ORIGIN, SIBLING] }).activity, 'tool');
  assert.equal(row(data, { ...live, activeToolCalls: [ORIGIN] }).activity, 'waiting');
  // A model request is foreground work of its own; a settled turn is idle whatever the runtime still lists.
  assert.equal(row(journal(), { ...live, activeRequests: ['q1'], activeToolCalls: [ORIGIN] }).activity, 'model');
  const settled = journal();
  settled.set('turn:t1', { turnId: 't1', requestId: 'r1', status: 'cancelled', startedAt: AT });
  const done = row(settled, { ...live, activeToolCalls: [ORIGIN] });
  assert.deepEqual([done.status, done.activity, done.toolCalls], ['cancelled', 'idle', 2]);
});
