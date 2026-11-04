/** F9-1 timeline records: shapes, revisions, replay checks, derived index.

    The scenarios mirror `python/tests/test_timeline_records.py`. The central
    one is the design's A1..A4 / B4 fork: attribution is the SET of commit seqs
    on the ancestor chain, so a contiguous commit window would swallow A4 into
    B and the seq set is the only sufficient test. */
import assert from 'node:assert/strict';
import test from 'node:test';

import { ServiceError } from '../src/errors/serviceError.js';
import {
  BRANCH_PREFIX,
  CURRENT_KEY,
  NODE_PREFIX,
  POINT_PREFIX,
  chain,
  checkedTimeline,
  freeze,
  newBranch,
  newCurrent,
  newNode,
  newPoint,
  pointKind,
  visible,
  withHead,
} from '../src/records/timeline.js';
import type { TimelineIndex, TimelineNode } from '../src/records/timeline.js';

type Records = Map<string, unknown>;
type Recorder = Record<string, unknown>;

function isCode(error: unknown, code: string): boolean {
  return error instanceof ServiceError && error.code === code;
}

function corrupt(error: unknown): boolean {
  return error instanceof ServiceError && error.code === 'corrupt-session' && error.status === 503;
}

/** The design's A1..A4 / B4 fork as replayed journal records.

    A runs n1..n4 (seq 1..4), B forks at n3 (created at seq 5) and continues
    with n5 (seq 6, "B4"). The conversation records beside them must be
    ignored: only nodes, branches, points and the marker are timeline facts. */
function timelineRecords(): Records {
  return new Map<string, unknown>([
    [`${NODE_PREFIX}n1`, { nodeId: 'n1', parent: null, seq: 1, depth: 1 }],
    [`${NODE_PREFIX}n2`, { nodeId: 'n2', parent: 'n1', seq: 2, depth: 2 }],
    [`${NODE_PREFIX}n3`, { nodeId: 'n3', parent: 'n2', seq: 3, depth: 3 }],
    [`${NODE_PREFIX}n4`, { nodeId: 'n4', parent: 'n3', seq: 4, depth: 4 }],
    [`${NODE_PREFIX}n5`, { nodeId: 'n5', parent: 'n3', seq: 6, depth: 4 }],
    [`${BRANCH_PREFIX}b1`, { branchId: 'b1', head: 'n4', baseHead: 'n1', createdSeq: 1, frozen: true }],
    [`${BRANCH_PREFIX}b2`, { branchId: 'b2', head: 'n5', baseHead: 'n3', createdSeq: 5 }],
    [`${POINT_PREFIX}p1`, { pointId: 'p1', nodeId: 'n1', kind: 'interactive-start' }],
    [`${POINT_PREFIX}p2`, { pointId: 'p2', nodeId: 'n3', kind: 'interactive-turn' }],
    [CURRENT_KEY, { branchId: 'b2', head: 'n5' }],
    ['conversation:main', { conversationId: 'c1', messageCount: 1, key: 'conversation:main' }],
    ['message:c1:0', { index: 0, role: 'system', content: 'prefix' }],
  ]);
}

/** The same records with one journal key replaced by a copy carrying new values. */
function changed(records: Records, key: string, values: Recorder): Records {
  const copy = new Map(records);
  const value = records.get(key) as Recorder;
  copy.set(key, { ...value, ...values });
  return copy;
}

/** The same records with one journal key replaced by a copy without one field. */
function dropped(records: Records, key: string, field: string): Records {
  const copy = new Map(records);
  const value = records.get(key) as Recorder;
  copy.set(key, Object.fromEntries(Object.entries(value).filter(([name]) => name !== field)));
  return copy;
}

/** The same records with one journal key removed. */
function without(records: Records, key: string): Records {
  const copy = new Map(records);
  copy.delete(key);
  return copy;
}

/** One node's record rewritten under a different journal key. */
function renamed(records: Records, key: string, alias: string): Records {
  const copy = new Map(records);
  copy.set(alias, records.get(key));
  copy.delete(key);
  return copy;
}

/** A one-node timeline, so a root relation stands on its own. */
function singleNode(depth: number): Records {
  return new Map<string, unknown>([
    [`${NODE_PREFIX}n1`, { nodeId: 'n1', parent: null, seq: 1, depth }],
    [`${BRANCH_PREFIX}b1`, { branchId: 'b1', head: 'n1', baseHead: 'n1', createdSeq: 1 }],
    [CURRENT_KEY, { branchId: 'b1', head: 'n1' }],
  ]);
}

function assertCorruptRecords(records: Records): void {
  assert.throws(() => checkedTimeline(records), corrupt);
}

function assertAllCorrupt(cases: Record<string, () => Records>): void {
  for (const [name, build] of Object.entries(cases)) {
    assert.throws(() => checkedTimeline(build()), corrupt, name);
  }
}

test('a node is born with the depth of its parent', () => {
  const root = newNode('n1', null, 1);
  const child = newNode('n2', root, 2);
  assert.deepEqual(root, { nodeId: 'n1', parent: null, seq: 1, depth: 1 });
  assert.deepEqual(child, { nodeId: 'n2', parent: 'n1', seq: 2, depth: 2 });
});

test('a node rejects a parent that is not older', () => {
  const root = newNode('n1', null, 3);
  assert.throws(() => newNode('n2', root, 3), (error: unknown) => isCode(error, 'invalid-change'));
  assert.throws(() => newNode('n2', root, 2), (error: unknown) => isCode(error, 'invalid-change'));
});

test('a node rejects a non-positive sequence', () => {
  for (const seq of [0, -1, 1.5, Number.NaN]) {
    assert.throws(() => newNode('n1', null, seq), (error: unknown) => isCode(error, 'invalid-change'), `${seq}`);
  }
});

test('a branch carries its head, its fork node and the creation commit', () => {
  const branch = newBranch('b1', 'n1', 'n1', 1);
  assert.deepEqual(branch, { branchId: 'b1', head: 'n1', baseHead: 'n1', createdSeq: 1 });
  assert.deepEqual(newCurrent('b1', 'n2'), { branchId: 'b1', head: 'n2' });
  assert.throws(() => newBranch('b1', 'n1', 'n1', 0), (error: unknown) => isCode(error, 'invalid-change'));
});

test('a frozen branch takes no revision and keeps its head', () => {
  const branch = newBranch('b1', 'n1', 'n1', 1);
  const frozen = freeze(branch);
  assert.equal(frozen.frozen, true);
  assert.equal(branch.frozen, undefined);
  assert.throws(() => withHead(frozen, 'n2'), (error: unknown) => isCode(error, 'invalid-change'));
  assert.equal(frozen.head, 'n1');
  assert.equal(withHead(branch, 'n2').head, 'n2');
});

test('point kinds are derived from the channel and the position', () => {
  assert.equal(pointKind('interactive', true), 'interactive-start');
  assert.equal(pointKind('interactive', false), 'interactive-turn');
  assert.equal(pointKind('workflow', true), 'workflow-start');
  assert.equal(pointKind('workflow', false), 'workflow-checkpoint');
  assert.throws(() => pointKind('loop', true), (error: unknown) => isCode(error, 'invalid-change'));
  assert.throws(() => pointKind('generation', false), (error: unknown) => isCode(error, 'invalid-change'));
});

test('a point record rejects an unknown kind', () => {
  assert.deepEqual(newPoint('p1', 'n1', 'workflow-start'), { pointId: 'p1', nodeId: 'n1', kind: 'workflow-start' });
  assert.throws(() => newPoint('p1', 'n1', 'generation-start'), (error: unknown) => isCode(error, 'invalid-change'));
});

test('the ancestor chain runs root first and ends at the head', () => {
  const index = checkedTimeline(timelineRecords());
  assert.deepEqual(chain(index, 'n4'), ['n1', 'n2', 'n3', 'n4']);
  assert.deepEqual(chain(index, 'n5'), ['n1', 'n2', 'n3', 'n5']);
  assert.deepEqual(chain(index, 'n1'), ['n1']);
  assert.throws(() => chain(index, 'nope'), corrupt);
});

test('a dangling link in a hand-built index is reported as damage', () => {
  const nodes = new Map<string, TimelineNode>([
    ['n1', { nodeId: 'n1', parent: 'n2', seq: 1, depth: 1 }],
    ['n2', { nodeId: 'n2', parent: 'n1', seq: 2, depth: 2 }],
  ]);
  const index: TimelineIndex = { nodes, branches: new Map(), points: new Map(), current: null };
  assert.throws(() => chain(index, 'n1'), corrupt);
});

test('the visible range is the branch path and its commit seq set', () => {
  const index = checkedTimeline(timelineRecords());
  const range = visible(index);
  assert.ok(range !== null);
  assert.equal(range.branchId, 'b2');
  assert.equal(range.head, 'n5');
  assert.deepEqual(range.nodes, ['n1', 'n2', 'n3', 'n5']);
  assert.deepEqual([...(range.seqs ?? [])].sort((a, b) => a - b), [1, 2, 3, 6]);
  assert.equal(range.baseSeq, 1);
  assert.equal(range.untilSeq, 6);
});

test('A4 stays out of B: the seq set excludes it, the commit window does not', () => {
  const index = checkedTimeline(timelineRecords());
  const range = visible(index, 'b2');
  assert.ok(range !== null);
  const { baseSeq, untilSeq, seqs } = range;
  assert.ok(baseSeq !== null && untilSeq !== null && seqs !== null);

  const a4 = index.nodes.get('n4');
  assert.ok(a4 !== undefined);
  const insideWindow = a4.seq >= baseSeq && a4.seq <= untilSeq;
  assert.equal(insideWindow, true, 'a contiguous window [1, 6] would admit A4 (seq 4)');
  assert.equal(seqs.has(a4.seq), false, 'the seq set excludes A4 (seq 4)');

  const bPath = chain(index, 'n5');
  assert.deepEqual(bPath, ['n1', 'n2', 'n3', 'n5']);
  assert.equal(bPath.includes('n4'), false);
  assert.equal(range.seqs?.has(index.nodes.get('n5')?.seq ?? 0), true, 'B4 (seq 6) is visible');
});

test('the frozen branch still reads its own later commits', () => {
  const index = checkedTimeline(timelineRecords());
  const frozen = visible(index, 'b1');
  assert.ok(frozen !== null);
  assert.deepEqual(frozen.nodes, ['n1', 'n2', 'n3', 'n4']);
  assert.equal(frozen.untilSeq, 4);
  assert.equal(frozen.seqs?.has(4), true);
  assert.equal(frozen.seqs?.has(6), false);
});

test('an explicit head stays on its own branch path', () => {
  const index = checkedTimeline(timelineRecords());
  const prefix = visible(index, 'b2', 'n3');
  assert.ok(prefix !== null);
  assert.deepEqual(prefix.nodes, ['n1', 'n2', 'n3']);
  assert.equal(prefix.head, 'n3');
  assert.equal(prefix.untilSeq, 3);
  assert.deepEqual([...(prefix.seqs ?? [])].sort((a, b) => a - b), [1, 2, 3]);
  assert.equal(visible(index, 'b2', 'n4'), null);
  assert.equal(visible(index, 'b1', 'n5'), null);
});

test('an unknown branch or head does not resolve', () => {
  const index = checkedTimeline(timelineRecords());
  assert.equal(visible(index, 'nope'), null);
  assert.equal(visible(index, 'b2', 'nope'), null);
});

test('the index carries points, branches and the current marker', () => {
  const index = checkedTimeline(timelineRecords());
  assert.deepEqual([...index.points.keys()].sort(), ['p1', 'p2']);
  assert.equal(index.points.get('p2')?.nodeId, 'n3');
  assert.deepEqual(index.current, { branchId: 'b2', head: 'n5' });
  assert.equal(index.branches.get('b1')?.frozen, true);
  assert.equal(index.nodes.get('n5')?.seq, 6);
});

test('the index keeps the batch it read', () => {
  const records = timelineRecords();
  const index = checkedTimeline(records);
  records.set(`${NODE_PREFIX}n5`, { nodeId: 'n5', parent: 'n3', seq: 9, depth: 4 });
  assert.equal(index.nodes.get('n5')?.seq, 6);
});

test('non-timeline records are ignored and each read gets a fresh range', () => {
  const index = checkedTimeline(timelineRecords());
  assert.deepEqual([...index.nodes.keys()].sort(), ['n1', 'n2', 'n3', 'n4', 'n5']);
  assert.deepEqual([...index.branches.keys()].sort(), ['b1', 'b2']);
  const first = visible(index);
  assert.ok(first !== null);
  (first.nodes as string[]).push('n4');
  (first.seqs as Set<number>).add(4);
  const second = visible(index);
  assert.deepEqual(second?.nodes, ['n1', 'n2', 'n3', 'n5']);
  assert.equal(second?.seqs?.has(4), false);
});

test('replay is order independent, repeatable and does not mutate its input', () => {
  const records = timelineRecords();
  const before = new Map(records);
  const first = checkedTimeline(records);
  assert.deepEqual(new Map(records), before);
  const reversed = new Map([...records].reverse());
  assert.deepEqual(checkedTimeline(reversed), first);
  assert.deepEqual(checkedTimeline(timelineRecords()), first);
});

test('a session that wrote no timeline records indexes no branch', () => {
  const index = checkedTimeline(new Map());
  assert.equal(index.nodes.size, 0);
  assert.equal(index.branches.size, 0);
  assert.equal(index.points.size, 0);
  assert.equal(index.current, null);
});

test('a linear session keeps every commit visible without inventing main', () => {
  const linear = new Map<string, unknown>([
    ['conversation:main', { conversationId: 'c1', messageCount: 1 }],
    ['message:c1:0', { index: 0, role: 'system', content: 'prefix' }],
  ]);
  const index = checkedTimeline(linear);
  assert.deepEqual(visible(index), { branchId: null, head: null, nodes: [], seqs: null, baseSeq: null, untilSeq: null });
  assert.equal(visible(index, 'main'), null);
});

test('node violations are corruption', () => {
  assertAllCorrupt({
    key: () => renamed(timelineRecords(), `${NODE_PREFIX}n2`, `${NODE_PREFIX}zz`),
    missing: () => dropped(timelineRecords(), `${NODE_PREFIX}n2`, 'depth'),
    extra: () => changed(timelineRecords(), `${NODE_PREFIX}n2`, { branchId: 'b1' }),
    parent: () => changed(timelineRecords(), `${NODE_PREFIX}n2`, { parent: 'zz' }),
    'old parent': () => changed(timelineRecords(), `${NODE_PREFIX}n2`, { seq: 1 }),
    depth: () => changed(timelineRecords(), `${NODE_PREFIX}n2`, { depth: 3 }),
    'root depth': () => singleNode(2),
    seq: () => changed(timelineRecords(), `${NODE_PREFIX}n2`, { seq: 0 }),
    'not object': () => new Map(timelineRecords()).set(`${NODE_PREFIX}n2`, []),
    'parent type': () => changed(timelineRecords(), `${NODE_PREFIX}n1`, { parent: 1 }),
    'empty id': () => changed(timelineRecords(), `${NODE_PREFIX}n2`, { nodeId: '' }),
  });
});

test('branch violations are corruption', () => {
  assertAllCorrupt({
    key: () => renamed(timelineRecords(), `${BRANCH_PREFIX}b2`, `${BRANCH_PREFIX}zz`),
    missing: () => dropped(timelineRecords(), `${BRANCH_PREFIX}b2`, 'baseHead'),
    extra: () => changed(timelineRecords(), `${BRANCH_PREFIX}b2`, { seed: 'x' }),
    head: () => changed(timelineRecords(), `${BRANCH_PREFIX}b2`, { head: 'zz' }),
    base: () => changed(timelineRecords(), `${BRANCH_PREFIX}b2`, { baseHead: 'zz' }),
    'created early': () => changed(timelineRecords(), `${BRANCH_PREFIX}b2`, { createdSeq: 2 }),
    'base off path': () => changed(timelineRecords(), `${BRANCH_PREFIX}b2`, { baseHead: 'n4' }),
    'frozen type': () => changed(timelineRecords(), `${BRANCH_PREFIX}b1`, { frozen: 'yes' }),
  });
});

test('point violations are corruption', () => {
  assertAllCorrupt({
    key: () => renamed(timelineRecords(), `${POINT_PREFIX}p2`, `${POINT_PREFIX}zz`),
    node: () => changed(timelineRecords(), `${POINT_PREFIX}p2`, { nodeId: 'zz' }),
    kind: () => changed(timelineRecords(), `${POINT_PREFIX}p2`, { kind: 'any' }),
    missing: () => dropped(timelineRecords(), `${POINT_PREFIX}p2`, 'kind'),
  });
});

test('current marker violations are corruption', () => {
  assertAllCorrupt({
    branch: () => changed(timelineRecords(), CURRENT_KEY, { branchId: 'zz' }),
    head: () => changed(timelineRecords(), CURRENT_KEY, { head: 'n4' }),
    frozen: () => changed(timelineRecords(), CURRENT_KEY, { branchId: 'b1', head: 'n4' }),
    'missing field': () => dropped(timelineRecords(), CURRENT_KEY, 'head'),
    'only current': () => new Map([[CURRENT_KEY, { branchId: 'b1', head: 'n1' }]]),
  });
});

test('a written timeline without a current marker is corruption', () => {
  assertCorruptRecords(without(timelineRecords(), CURRENT_KEY));
  assertCorruptRecords(without(singleNode(1), CURRENT_KEY));
});

test('a timeline that is not a mapping of records is corruption', () => {
  assert.throws(() => checkedTimeline(new Map([[NODE_PREFIX + 'n1', []]])), corrupt);
  assert.throws(() => checkedTimeline(new Map([[NODE_PREFIX + 'n1', null]])), corrupt);
});