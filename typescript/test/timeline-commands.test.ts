/** F9-2 timeline commands: the safe-point query and the rewind command.

    The timeline records here are appended as commit batches, which is the shape
    the business layers write them in: this increment delivers the query over
    committed records and the command that forks at one of them, not the
    node/point writing of a business commit. Every case therefore reads the same
    projections a live append produces.

    The scenarios cover the four contract requirements this increment owns: the
    complete parent/child boundary (only a closed snapshot offers a point, and
    `blocked` and a started close are not closure), the switch after the current
    branch settled (busy refusal, whole-pair expected head, no implicit cancel),
    persistent atomicity and idempotency (one batch, `created` three states, one
    winner per head), and preparation being separate from admission (rewind
    admits nothing). */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';

import {
  createAgentServer,
  defineGenerationChannel,
  defineInteractiveChannel,
  defineLoopChannel,
  defineWorkflowChannel,
  ServiceError,
} from '../src/index.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Authorize, Session } from '../src/session/session.js';
import { openWork } from '../src/session/timeline.js';
import type { BranchRef, RewindReceipt, SafePointPage } from '../src/session/timeline.js';
import type { OpenWork } from '../src/records/timeline.js';
import { checkedTimeline, visible } from '../src/records/timeline.js';
import { FakeProtocol, PRINCIPAL, PROVIDER, ScriptProtocol } from './fakes.js';

type Recorded = Record<string, unknown>;
type Change = { id: string; value: unknown };
type JournalLine = { version: number; seq: number; changes: Change[] };

const END_SCHEMA = { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] };
const CONFIGURATIONS = { probe: { model: 'prov/text', instructions: 'Probe.', end: END_SCHEMA } };

/** One node commit record: the producing batch's seq and the path depth. */
function nodeChange(nodeId: string, parent: string | null, seq: number, depth: number): Change {
  return { id: `node:${nodeId}`, value: { nodeId, parent, seq, depth } };
}

/** One branch record. */
function branchChange(branchId: string, head: string, baseHead: string, createdSeq: number): Change {
  return { id: `branch:${branchId}`, value: { branchId, head, baseHead, createdSeq } };
}

/** One safe-point record on a node. */
function pointChange(pointId: string, nodeId: string): Change {
  return { id: `point:${pointId}`, value: { pointId, nodeId, kind: 'interactive-turn' } };
}

/** The current marker: writing it is the switch. */
function currentChange(branchId: string, head: string): Change {
  return { id: 'current', value: { branchId, head } };
}

/** Append `steps` synthetic business commits after the session's current head.

    Interactive/workflow sessions already own a real create root, so the
    fixture extends that branch instead of inventing a second root. Generation
    and loop have no timeline; their unsupported-capability cases may still
    seed a detached timeline to prove that capability follows kind, not data. */
function grow(session: Session, options: { branchId?: string; steps?: number; prefix?: string; from?: string } = {}): void {
  const current = checkedTimeline(session.journal.records).current;
  const branchId = options.branchId ?? current?.branchId ?? 'b1';
  const steps = options.steps ?? 4;
  const prefix = options.prefix ?? 'n';
  let head = options.from ?? current?.head ?? null;
  let depth = head === null ? 1 : depthOf(session, head) + 1;
  for (let step = 1; step <= steps; step += 1) {
    const nodeId = `${prefix}${step}`;
    const seq = session.journal.seq + 1;
    const changes: Change[] = [nodeChange(nodeId, head, seq, depth), pointChange(`p${nodeId}`, nodeId)];
    changes.push(head === null ? branchChange(branchId, nodeId, nodeId, seq) : continued(session, branchId, nodeId));
    changes.push(currentChange(branchId, nodeId));
    session.journal.append(changes);
    head = nodeId;
    depth += 1;
  }
}

/** The branch record keeping a continuing branch's own head, fork and creation. */
function continued(session: Session, branchId: string, head: string): Change {
  const stored = session.journal.records.get(`branch:${branchId}`) as Recorded;
  return branchChange(branchId, head, stored.baseHead as string, stored.createdSeq as number);
}

/** One committed node's depth. */
function depthOf(session: Session, nodeId: string): number {
  return (session.journal.records.get(`node:${nodeId}`) as Recorded).depth as number;
}

/** The persisted batches of one session, parsed row by row. */
function lines(dataDir: string, session: Session): JournalLine[] {
  return readFileSync(join(dataDir, session.channel.name, `${session.sessionId}.jsonl`), 'utf8')
    .trimEnd().split('\n').map(line => JSON.parse(line) as JournalLine);
}

/** Which record prefixes the journal carries, so a case can say what a command added. */
function prefixes(dataDir: string, session: Session): Set<string> {
  return new Set(lines(dataDir, session).flatMap(row => row.changes.map(change => change.id.split(':')[0])));
}

/** The point ids of one page, in the order it publishes them. */
function ids(page: SafePointPage): string[] {
  return page.items.map(item => item.pointId);
}

/** The selected branch/head pair of one committed fixture snapshot. */
function selected(session: Session): BranchRef {
  const current = checkedTimeline(session.journal.records).current;
  assert.ok(current !== null, 'the fixture must have a selected branch');
  return { branchId: current.branchId, head: current.head };
}

/** The UUID point written by the real interactive create batch. */
function startPoint(session: Session): string {
  const point = [...checkedTimeline(session.journal.records).points.values()]
    .find(candidate => candidate.kind === 'interactive-start');
  assert.ok(point !== undefined, 'interactive create must commit its start point');
  return point.pointId;
}

/** The real create node at the root of the selected path. */
function rootNode(session: Session): string {
  const range = visible(checkedTimeline(session.journal.records));
  assert.ok(range !== null && range.nodes[0] !== undefined);
  return range.nodes[0];
}

/** Real create point followed by the four deterministic fixture points. */
function fixturePoints(session: Session): string[] {
  return [startPoint(session), 'pn1', 'pn2', 'pn3', 'pn4'];
}

function isCode(error: unknown, code: string, status: number): boolean {
  assert.ok(error instanceof ServiceError, `${String(error)} is a service error`);
  assert.equal(error.code, code);
  assert.equal(error.status, status);
  return true;
}

type Harness = { server: AgentServer; dataDir: string };

/** Assemble one server carrying every channel kind, over a fresh data directory. */
function start(t: TestContext, protocol?: ScriptProtocol, authorize?: Authorize): Harness {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-timeline-'));
  const servers: AgentServer[] = [];
  t.after(async () => {
    for (const server of servers) await server.close();
    rmSync(dataDir, { recursive: true, force: true });
  });
  const server = createAgentServer({
    dataDir,
    channels: [
      defineGenerationChannel({ name: 'gen', version: '1', model: 'prov/text', instructions: 'Answer.' }),
      defineInteractiveChannel({ name: 'chat', version: '1', model: 'prov/text', instructions: 'Chat.' }),
      defineWorkflowChannel({ name: 'flow', version: '1', execute: { configurations: CONFIGURATIONS }, initial: () => ({}), advance: () => undefined }),
      defineLoopChannel({ name: 'tick', version: '1', intervalMs: 3_600_000, execute: { configurations: CONFIGURATIONS }, initial: () => ({}), advance: () => undefined }),
    ],
    providers: [PROVIDER],
    authorize: authorize ?? (() => true),
    resolveCredential: () => 'secret',
    protocol: protocol ?? new FakeProtocol(),
  }) as AgentServer;
  servers.push(server);
  return { server, dataDir };
}

/** One session of the named channel on a fresh id. */
function open(harness: Harness, channel = 'chat'): Session {
  return harness.server.createSession({ channel, sessionId: randomUUID(), principal: PRINCIPAL });
}

/** One quiet interactive session with four commits after its real create root. */
function forked(t: TestContext, authorize?: Authorize): { harness: Harness; session: Session } {
  const harness = start(t, undefined, authorize);
  const session = open(harness);
  grow(session);
  return { harness, session };
}

test('safePoints is a read: one fixed snapshot of a branch path, zero writes, read-authorized', t => {
  const seen: string[] = [];
  const { harness, session } = forked(t, access => {
    seen.push(access.action);
    return true;
  });
  const path = join(harness.dataDir, 'chat', `${session.sessionId}.jsonl`);
  const before = readFileSync(path, 'utf8');
  const page = session.safePoints();
  assert.deepEqual(seen, ['create', 'read'], 'the query asks for read once');
  assert.deepEqual(ids(page), fixturePoints(session), 'real create root precedes the four fixture points');
  assert.deepEqual(page.branch, selected(session));
  assert.equal(page.untilCommit, session.journal.seq);
  const item = page.items[3];
  const stored = session.journal.records.get('point:pn3') as Recorded;
  assert.deepEqual(
    { pointId: item.pointId, nodeId: item.nodeId, kind: item.kind },
    stored,
    'an item keeps the committed point',
  );
  const node = session.journal.records.get(`node:${item.nodeId}`) as Recorded;
  assert.equal(item.commitSeq, node.seq, 'commitSeq is that node seq, not the page bound');
  assert.notEqual(item.commitSeq, page.untilCommit, 'pn3 is not the snapshot upper bound');
  assert.equal(item.branchId, page.branch?.branchId, 'this single branch created the node');
  assert.equal(Object.hasOwn(item, 'requestId'), false, 'requestId is not derived');
  assert.deepEqual(Object.keys(item).sort(), ['branchId', 'commitSeq', 'kind', 'nodeId', 'pointId']);
  assert.deepEqual(session.safePoints(), page, 'a fixed snapshot repeats its page');
  assert.equal(page.cursor, null, 'a page without further points has no continuation token');
  assert.deepEqual(Object.keys(page).sort(), ['branch', 'cursor', 'items', 'untilCommit']);
  assert.equal(readFileSync(path, 'utf8'), before, 'a read writes no byte');

  assert.throws(() => session.safePoints({ limit: 0 }), (error: unknown) => isCode(error, 'invalid-input', 400));
  assert.throws(() => session.safePoints({ limit: 201 }), (error: unknown) => isCode(error, 'invalid-input', 400));
  assert.throws(() => session.safePoints({ branch: 'nope' }), (error: unknown) => isCode(error, 'invalid-branch-id', 400));

  // Interactive create is now the first real business commit: it owns the
  // root node, branch/current marker and start point in that same batch.
  const created = open(harness);
  const createdPage = created.safePoints();
  assert.deepEqual(ids(createdPage), [startPoint(created)], 'create publishes the real root point');
  assert.deepEqual(createdPage.branch, selected(created));
  assert.throws(
    () => created.rewind({ operationId: 'op1', pointId: 'missing', expectedHead: selected(created) }),
    (error: unknown) => isCode(error, 'rewind-point-not-found', 404),
    'a rooted session distinguishes an unknown point from a missing branch',
  );

  // A damaged timeline is refused as damage, never degraded to an empty page.
  const damaged = open(harness);
  grow(damaged);
  const damagedHead = selected(damaged);
  damaged.journal.append([{ id: 'point:p9', value: { pointId: 'p9', nodeId: 'n-gone', kind: 'interactive-turn' } }]);
  assert.throws(() => damaged.safePoints(), (error: unknown) => isCode(error, 'corrupt-session', 503));
  assert.throws(
    () => damaged.rewind({ operationId: 'op1', pointId: 'pn3', expectedHead: damagedHead }),
    (error: unknown) => isCode(error, 'corrupt-session', 503),
    'a damaged timeline is not a foldable one',
  );
});

test('every open source withholds the points and refuses the switch', async t => {
  const cases: readonly { name: string; records: Change[]; open: Partial<OpenWork> }[] = [
    {
      name: 'unsettled input',
      open: { unsettledInputs: 1 },
      records: [
        { id: 'input:r9', value: { requestId: 'r9', content: 'hi', status: 'included', acceptedAt: 'now', turnId: 't9' } },
        { id: 'turn:t9', value: { turnId: 't9', requestId: 'r9', status: 'running', startedAt: 'now' } },
      ],
    },
    {
      name: 'queued input',
      open: { queuedInputs: 1 },
      records: [{ id: 'input:r8', value: { requestId: 'r8', content: 'hi', status: 'queued', acceptedAt: 'now' } }],
    },
    {
      name: 'unclaimed steer',
      open: { queuedInputs: 1 },
      records: [{ id: 'input:s', value: { requestId: 's', status: 'queued', delivery: 'next-step', branchId: 'b1', content: 'later', acceptedAt: 'now' } }],
    },
    {
      name: 'in-flight tool call',
      open: { unpairedCalls: 1 },
      records: [{ id: 'call:x1', value: { callRef: 'x1', status: 'running', turnId: 't1' } }],
    },
    {
      name: 'in-flight model attempt',
      open: { unsettledInputs: 1, unpairedCalls: 1 },
      records: [
        { id: 'input:r7', value: { requestId: 'r7', content: 'hi', status: 'included', acceptedAt: 'now', turnId: 't7' } },
        { id: 'turn:t7', value: { turnId: 't7', requestId: 'r7', status: 'running', startedAt: 'now' } },
        { id: 'attempt:ref1:1', value: { number: 1, status: 'pending', startedAt: 'now' } },
      ],
    },
    {
      name: 'open child',
      open: { openChildren: 1 },
      records: [{ id: 'conversation:child:t1:k', value: { status: 'working' } }],
    },
    {
      name: 'pending auxiliary work',
      open: { pendingAuxiliary: 1 },
      records: [{ id: 'inbox:m1', value: { messageId: 'm1', delivery: 'pending' } }],
    },
    {
      name: 'scheduled round',
      open: { scheduledRounds: 1 },
      records: [{ id: 'loop', value: { anchorAt: 'a', intervalMs: 1, rounds: 1, first: 'loop-1', active: 'loop-1', nextAt: 'b' } }],
    },
  ];
  const harness = start(t);
  for (const row of cases) {
    const session = open(harness);
    grow(session);
    session.journal.append(row.records);
    const expected = selected(session);
    const committed = lines(harness.dataDir, session).length;
    assert.throws(
      () => session.rewind({ operationId: 'op1', pointId: 'pn3', expectedHead: expected }),
      (error: unknown) => isCode(error, 'rewind-busy', 409),
      row.name,
    );
    await assert.rejects(session.compact({ operationId: 'compact', expectedHead: expected }),
      (error: unknown) => isCode(error, 'compaction-busy', 409), row.name);
    assert.equal(lines(harness.dataDir, session).length, committed, `${row.name}: a refusal writes no fact`);
    assert.deepEqual(ids(session.safePoints()), fixturePoints(session), `${row.name}: busy work does not hide previously committed points`);
    assert.deepEqual(session.safePoints().branch, expected, `${row.name}: the branch snapshot still resolves`);

    const quiet = { unpairedCalls: 0, queuedInputs: 0, unsettledInputs: 0, openChildren: 0, pendingAuxiliary: 0, scheduledRounds: 0, closing: false };
    assert.deepEqual(openWork(session), { ...quiet, ...row.open }, `${row.name}: one source each`);
  }

  // Closed facts fold: a terminal input, a paired call, a settled attempt, a
  // finished child and a consumed message are all finished work.
  const settled = open(harness);
  grow(settled);
  settled.journal.append([
    { id: 'input:r1', value: { requestId: 'r1', content: 'hi', status: 'completed', output: 'ok', acceptedAt: 'now', completedAt: 'now' } },
    { id: 'call:x1', value: { callRef: 'x1', status: 'succeeded', turnId: 't1' } },
    { id: 'attempt:ref1:1', value: { number: 1, status: 'failed', error: { code: 'x' }, finishedAt: 'now' } },
    { id: 'conversation:child:t1:k', value: { status: 'completed' } },
    { id: 'inbox:m1', value: { messageId: 'm1', delivery: 'consumed' } },
  ]);
  assert.deepEqual(ids(settled.safePoints()), fixturePoints(settled), 'closed facts keep the points');
  assert.equal(settled.rewind({ operationId: 'op1', pointId: 'pn4', expectedHead: selected(settled) }).created, true, 'closed facts allow the switch');

  // A pending attempt is in flight only while a live input owns it: an attempt's
  // terminal is written before its input's, so one left pending under finished
  // inputs is a dispatch whose local closure is already saved. Counting it would
  // make a stopped session unforkable forever, which the contract forbids.
  const orphan = open(harness);
  grow(orphan);
  orphan.journal.append([
    { id: 'input:r1', value: { requestId: 'r1', content: 'hi', status: 'completed', output: 'ok', acceptedAt: 'now', completedAt: 'now' } },
    { id: 'attempt:ref1:1', value: { number: 1, status: 'pending', startedAt: 'now' } },
  ]);
  assert.equal(openWork(orphan).unpairedCalls, 0, 'an orphan attempt is not in flight');
  assert.equal(orphan.rewind({ operationId: 'op1', pointId: 'pn4', expectedHead: selected(orphan) }).created, true, 'a stopped dispatch leaves the timeline foldable');

  // An interactive input keeps its `included` delivery state for good, so the
  // turn record — not the input — says whether that work finished.
  const finished = start(t);
  const turnDone = open(finished);
  grow(turnDone);
  await (await turnDone.submit('r1', 'hi')).wait();
  assert.equal((turnDone.journal.records.get('input:r1') as Recorded).status, 'included', 'the input record keeps its delivery state');
  const doneTurnId = (turnDone.journal.records.get('input:r1') as Recorded).turnId as string;
  assert.equal((turnDone.journal.records.get(`turn:${doneTurnId}`) as Recorded).status, 'completed');
  const donePoints = turnDone.safePoints();
  assert.deepEqual(donePoints.items.map(point => point.kind), [
    'interactive-start',
    'interactive-turn',
    'interactive-turn',
    'interactive-turn',
    'interactive-turn',
    'interactive-turn',
  ], 'a completed turn adds its own safe boundary after the fixture path');
  assert.deepEqual(ids(donePoints).slice(0, 5), fixturePoints(turnDone));
  await turnDone.whenIdle();
  assert.equal(turnDone.rewind({ operationId: 'op1', pointId: 'pn3', expectedHead: selected(turnDone) }).created, true, 'a finished conversation may fork');

  // A started close is not a business finish either: the session is mid-close
  // while its turn is still in flight, so it offers no point and refuses.
  const pending = new ScriptProtocol({ holdFirst: true });
  const closing = start(t, pending);
  const busy = open(closing);
  grow(busy);
  await busy.submit('r1', 'hi');
  await pending.started.promise;
  const shutdown = busy.close();
  assert.deepEqual(ids(busy.safePoints()), fixturePoints(busy), 'a started close does not hide previously committed points');
  assert.throws(
    () => busy.rewind({ operationId: 'op1', pointId: 'pn4', expectedHead: selected(busy) }),
    (error: unknown) => isCode(error, 'rewind-busy', 409),
  );
  pending.release();
  await shutdown;
});

test('a blocked checkpoint is not closure', async t => {
  const harness = start(t, new ScriptProtocol(), access => (access.action === 'execute' ? null : true));
  const session = open(harness);
  grow(session);
  const submission = await session.submit('r1', 'hi');
  assert.deepEqual(await submission.wait(), { status: 'blocked', code: 'authorization-unavailable' });
  assert.equal(session.view().status, 'blocked', 'the query still answers');
  assert.deepEqual(ids(session.safePoints()), fixturePoints(session), 'a blocked checkpoint does not hide previously committed points');
  assert.throws(
    () => session.rewind({ operationId: 'op1', pointId: 'pn4', expectedHead: selected(session) }),
    (error: unknown) => isCode(error, 'rewind-busy', 409),
    'the caller stops first',
  );

  await session.cancel();
  const stoppedPoints = session.safePoints();
  assert.deepEqual(stoppedPoints.items.map(point => point.kind), [
    'interactive-start',
    'interactive-turn',
    'interactive-turn',
    'interactive-turn',
    'interactive-turn',
    'interactive-turn',
  ], 'the saved stop closes work at its own terminal boundary');
  assert.deepEqual(ids(stoppedPoints).slice(0, 5), fixturePoints(session));
  assert.equal(session.rewind({ operationId: 'op1', pointId: 'pn4', expectedHead: selected(session) }).created, true, 'a settled branch may fork');
});

test('rewind commits the switch once, keeps the receipt, and admits nothing', t => {
  const { harness, session } = forked(t);
  const before = { rows: lines(harness.dataDir, session).length, prefixes: prefixes(harness.dataDir, session) };
  const expected = selected(session);
  const leftBefore = session.journal.records.get(`branch:${expected.branchId}`) as Recorded;
  const call = { operationId: 'op1', pointId: 'pn3', expectedHead: expected };
  const first: RewindReceipt = session.rewind(call);

  const rows = lines(harness.dataDir, session);
  assert.equal(rows.length, before.rows + 1, 'one persistent commit');
  assert.equal(first.commitSeq, rows.at(-1)?.seq, 'the receipt reports its own commit');
  assert.deepEqual(rows.at(-1)?.changes.map(change => change.id.split(':')[0]), ['branch', 'branch', 'current', 'rewind'], 'freeze, start, select, receipt');
  const records = session.journal.records;
  assert.deepEqual(records.get(`branch:${expected.branchId}`), { ...leftBefore, frozen: true }, 'the left branch freezes without a rewritten head');
  assert.deepEqual(records.get(`branch:${first.branch.branchId}`), { branchId: first.branch.branchId, head: 'n3', baseHead: 'n3', createdSeq: first.commitSeq }, 'createdSeq is the creating commit, not the inherited head\'s seq');
  assert.deepEqual(records.get('current'), first.branch, 'current selects the new branch');
  assert.deepEqual(first.from, expected);
  assert.equal(first.branch.head, 'n3', 'the starting node is the point node');
  assert.deepEqual([...prefixes(harness.dataDir, session)].filter(prefix => !before.prefixes.has(prefix)), ['rewind'], 'no input, turn, message, request or attempt is written');
  assert.deepEqual(ids(session.safePoints()), [startPoint(session), 'pn1', 'pn2', 'pn3'], 'the new branch sees only its own path');

  // Idempotency: same id and arguments replay the original commit; other
  // arguments conflict; a different operation on the same head is stale.
  const committed = rows.length;
  const states: readonly { name: string; receipt: () => RewindReceipt; created: boolean }[] = [
    { name: 'first', receipt: () => first, created: true },
    { name: 'replay', receipt: () => session.rewind(call), created: false },
  ];
  for (const state of states) {
    const receipt = state.receipt();
    assert.equal(receipt.created, state.created, state.name);
    assert.deepEqual([receipt.branch, receipt.from, receipt.commitSeq], [first.branch, first.from, first.commitSeq], state.name);
  }
  assert.equal(lines(harness.dataDir, session).length, committed, 'a replay adds no commit');

  for (const changed of [{ ...call, pointId: 'pn2' }, { ...call, expectedHead: { branchId: expected.branchId, head: 'n3' } }]) {
    assert.throws(() => session.rewind(changed), (error: unknown) => isCode(error, 'rewind-id-conflict', 409), JSON.stringify(changed));
  }
  assert.throws(() => session.rewind({ ...call, operationId: 'op2' }), (error: unknown) => isCode(error, 'stale-branch', 409), 'the head already switched');
  assert.throws(
    () => session.rewind({ operationId: 'op3', pointId: 'pn3', expectedHead: { branchId: first.branch.branchId, head: 'n4' } }),
    (error: unknown) => isCode(error, 'stale-branch', 409),
    'a shared head still needs the whole pair',
  );
  const refusals: readonly { change: Recorded; code: string; status: number }[] = [
    { change: { pointId: 'nope' }, code: 'rewind-point-not-found', status: 404 },
    { change: { pointId: '' }, code: 'invalid-input', status: 400 },
    { change: { expectedHead: { branchId: expected.branchId, head: '' } }, code: 'invalid-head', status: 400 },
    { change: { expectedHead: { branchId: 'other', head: 'n4' } }, code: 'invalid-branch-id', status: 400 },
    // The body shape is checked whole before either field is judged, exactly
    // as Python's shared `_expected` does (close-contract-gaps C mirror).
    { change: { expectedHead: { branchId: expected.branchId } }, code: 'invalid-input', status: 400 },
  ];
  for (const row of refusals) {
    assert.throws(
      () => session.rewind({ operationId: 'op4', pointId: 'pn3', expectedHead: first.branch, ...row.change }),
      (error: unknown) => isCode(error, row.code, row.status),
      JSON.stringify(row.change),
    );
  }
  assert.equal(lines(harness.dataDir, session).length, committed, 'no conflict writes a fact');

  const second = session.rewind({ operationId: 'op2', pointId: 'pn1', expectedHead: first.branch });
  const again = session.rewind(call);
  assert.deepEqual([again.branch, again.created], [first.branch, false], 'a receipt reports its own commit');
  assert.deepEqual(session.journal.records.get('current'), second.branch, 'a replay never rolls current back');
});

test('a frozen branch stays readable, keeps forking, and the sibling commit stays out', t => {
  const { session } = forked(t);
  const expected = selected(session);
  const original = session.journal.records.get(`branch:${expected.branchId}`) as Recorded;
  const root = rootNode(session);
  const receipt = session.rewind({ operationId: 'op1', pointId: 'pn3', expectedHead: expected });
  const branchId = receipt.branch.branchId;
  grow(session, { branchId, steps: 1, prefix: 'b', from: 'n3' });

  const range = visible(checkedTimeline(session.journal.records), branchId);
  assert.ok(range !== null && range.baseSeq !== null && range.untilSeq !== null && range.seqs !== null);
  assert.deepEqual(range.nodes, [root, 'n1', 'n2', 'n3', 'b1'], 'B continues from A3 and carries B4');
  const a4 = (session.journal.records.get('node:n4') as Recorded).seq as number;
  assert.ok(a4 >= range.baseSeq && a4 <= range.untilSeq, 'a contiguous commit window would admit A4');
  assert.equal(range.seqs.has(a4), false, 'the seq set excludes A4');
  assert.deepEqual(ids(session.safePoints()), [startPoint(session), 'pn1', 'pn2', 'pn3', 'pb1'], 'A4 and its point stay off the new path');
  assert.deepEqual(ids(session.safePoints({ branch: expected.branchId })), fixturePoints(session), 'the frozen branch stays readable');

  // A frozen branch accepts no more revision, so continuing along it needs a
  // new branch — which freezes it and leaves A untouched.
  const third = session.rewind({ operationId: 'op2', pointId: 'pn2', expectedHead: { branchId, head: 'b1' } });
  assert.deepEqual(third.from, { branchId, head: 'b1' });
  assert.equal(third.branch.head, 'n2');
  assert.deepEqual(session.journal.records.get(`branch:${branchId}`), { branchId, head: 'b1', baseHead: 'n3', createdSeq: receipt.commitSeq, frozen: true }, 'leaving a branch freezes it at its own head');
  assert.equal((session.journal.records.get(`branch:${third.branch.branchId}`) as Recorded).frozen, undefined, 'the selected branch is live');
  assert.deepEqual(session.journal.records.get(`branch:${expected.branchId}`), { ...original, frozen: true }, 'the first branch keeps its head');
});

test('capabilities declare rewind and manual compaction by kind, rejecting unsupported controls', async t => {
  const harness = start(t);
  const rows: readonly { channel: string; kind: string; rewind: boolean }[] = [
    { channel: 'chat', kind: 'interactive', rewind: true },
    { channel: 'flow', kind: 'workflow', rewind: true },
    { channel: 'gen', kind: 'generation', rewind: false },
    { channel: 'tick', kind: 'loop', rewind: false },
  ];
  for (const row of rows) {
    const session = open(harness, row.channel);
    assert.equal(session.view().kind, row.kind);
    assert.deepEqual(session.view().capabilities, { rewind: row.rewind, manualCompact: row.kind === 'interactive', interruptInTurn: row.kind === 'interactive' }, row.kind);
    if (row.kind !== 'interactive') {
      await assert.rejects(session.compact({ operationId: '', expectedHead: { branchId: '', head: '' } }),
        (error: unknown) => isCode(error, 'unsupported-capability', 400), row.kind);
    }
  }

  const seen: string[] = [];
  const refused = start(t, undefined, access => {
    seen.push(access.action);
    return true;
  });
  for (const channel of ['gen', 'tick']) {
    const session = open(refused, channel);
    grow(session);
    seen.length = 0;
    assert.throws(() => session.safePoints(), (error: unknown) => isCode(error, 'unsupported-capability', 400), channel);
    assert.throws(
      () => session.rewind({ operationId: 'op1', pointId: 'pn3', expectedHead: { branchId: 'b1', head: 'n4' } }),
      (error: unknown) => isCode(error, 'unsupported-capability', 400),
      channel,
    );
    assert.deepEqual(seen, [], `${channel}: the kind is decided before any authorization`);
  }
});