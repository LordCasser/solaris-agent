/** Safe-point items keep the branch that created each node, and that node's seq.

    `page.branch` stays the branch the query selected. `requestId` is not part of
    this derivation. The fixture appends timeline batches the same way a business
    commit does, then reads them only through `Session.safePoints`. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';

import { createAgentServer, defineInteractiveChannel } from '../src/index.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Session } from '../src/session/session.js';
import type { BranchRef, SafePoint, SafePointPage } from '../src/session/timeline.js';
import { checkedTimeline } from '../src/records/timeline.js';
import { FakeProtocol, PRINCIPAL, PROVIDER } from './fakes.js';

type Change = { id: string; value: unknown };
type Recorded = Record<string, unknown>;

function nodeChange(nodeId: string, parent: string | null, seq: number, depth: number): Change {
  return { id: `node:${nodeId}`, value: { nodeId, parent, seq, depth } };
}

function branchChange(branchId: string, head: string, baseHead: string, createdSeq: number): Change {
  return { id: `branch:${branchId}`, value: { branchId, head, baseHead, createdSeq } };
}

function pointChange(pointId: string, nodeId: string): Change {
  return { id: `point:${pointId}`, value: { pointId, nodeId, kind: 'interactive-turn' } };
}

function currentChange(branchId: string, head: string): Change {
  return { id: 'current', value: { branchId, head } };
}

function depthOf(session: Session, nodeId: string): number {
  return (session.journal.records.get(`node:${nodeId}`) as Recorded).depth as number;
}

function continued(session: Session, branchId: string, head: string): Change {
  const stored = session.journal.records.get(`branch:${branchId}`) as Recorded;
  return branchChange(branchId, head, stored.baseHead as string, stored.createdSeq as number);
}

/** Append `steps` commits after the current head, one node and point each. */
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

function nodeSeq(session: Session, nodeId: string): number {
  const value = session.journal.records.get(`node:${nodeId}`);
  assert.ok(value !== null && typeof value === 'object' && 'seq' in value && typeof value.seq === 'number');
  return value.seq;
}

function ids(page: SafePointPage): string[] {
  return page.items.map(item => item.pointId);
}

function branchOf(page: SafePointPage): BranchRef {
  assert.ok(page.branch !== null, 'the query names a branch');
  return page.branch;
}

/** Fields this derivation owns; `requestId` must stay absent. */
function stamp(item: SafePoint): { branchId: string | null; commitSeq: number; requestId: unknown } {
  const published = item as SafePoint & { requestId?: unknown };
  return { branchId: published.branchId, commitSeq: published.commitSeq, requestId: published.requestId };
}

function workspace(t: TestContext): { server: AgentServer; session: Session; reopen: () => Promise<Session> } {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-point-fields-'));
  const channel = defineInteractiveChannel({ name: 'chat', version: '1', model: 'prov/text', instructions: 'Chat.' });
  const servers: AgentServer[] = [];
  const open = (protocol: FakeProtocol): AgentServer => {
    const server = createAgentServer({
      dataDir,
      channels: [channel],
      providers: [PROVIDER],
      authorize: () => true,
      resolveCredential: () => 'secret',
      protocol,
    }) as AgentServer;
    servers.push(server);
    return server;
  };
  let server = open(new FakeProtocol());
  const sessionId = randomUUID();
  t.after(async () => {
    for (const current of servers) await current.close();
    rmSync(dataDir, { recursive: true, force: true });
  });
  return {
    server,
    session: server.createSession({ channel: 'chat', sessionId, principal: PRINCIPAL }),
    async reopen(): Promise<Session> {
      await server.close();
      server = open(new FakeProtocol());
      return server.createSession({ channel: 'chat', sessionId, principal: PRINCIPAL });
    },
  };
}

test('one branch stamps each node seq, not the page bound', t => {
  const { session } = workspace(t);
  grow(session, { steps: 3 });
  session.journal.append([{ id: 'note:tail', value: { ok: true } }]);
  const page = session.safePoints();
  const branchId = branchOf(page).branchId;
  assert.ok(page.items.length >= 3);
  assert.deepEqual(Object.keys(page).sort(), ['branch', 'cursor', 'items', 'untilCommit']);
  assert.equal(page.untilCommit, session.journal.seq);
  assert.equal(page.cursor, null);
  const seqs: number[] = [];
  for (const item of page.items) {
    const seq = nodeSeq(session, item.nodeId);
    const published = stamp(item);
    assert.equal(published.commitSeq, seq);
    assert.notEqual(published.commitSeq, page.untilCommit);
    assert.equal(published.branchId, branchId);
    assert.equal(published.requestId, undefined);
    assert.deepEqual(Object.keys(item).sort(), ['branchId', 'commitSeq', 'kind', 'nodeId', 'pointId']);
    seqs.push(seq);
  }
  assert.equal(new Set(seqs).size, seqs.length);
  assert.notEqual(seqs[0], seqs[seqs.length - 1]);
});

test('a fork keeps the branch that created each point', t => {
  const { session } = workspace(t);
  grow(session, { steps: 3 });
  const before = session.safePoints();
  assert.ok(before.items.length >= 4);
  const forkPoint = before.items.at(-2);
  const later = before.items.at(-1);
  assert.ok(forkPoint !== undefined && later !== undefined);
  const ancestors = before.items.slice(0, -1);
  const branchA = branchOf(before).branchId;
  const receipt = session.rewind({
    operationId: 'fork-a3', pointId: forkPoint.pointId, expectedHead: branchOf(before),
  });
  const branchB = receipt.branch.branchId;
  assert.notEqual(branchB, branchA);
  grow(session, { branchId: branchB, steps: 1, prefix: 'b', from: receipt.branch.head });
  const page = session.safePoints({ branch: branchB });
  const selected = branchOf(page);
  assert.equal(selected.branchId, branchB);
  assert.equal(branchOf(session.safePoints()).branchId, branchB);
  assert.deepEqual(ids(page).slice(0, -1), ancestors.map(item => item.pointId));
  assert.equal(ids(page).includes(later.pointId), false);
  for (const item of page.items.slice(0, -1)) {
    const published = stamp(item);
    assert.equal(published.branchId, branchA);
    assert.equal(published.commitSeq, nodeSeq(session, item.nodeId));
    assert.notEqual(published.branchId, selected.branchId);
  }
  const forkItem = page.items.find(item => item.pointId === forkPoint.pointId);
  assert.ok(forkItem !== undefined);
  assert.equal(stamp(forkItem).branchId, branchA);
  const created = page.items.at(-1);
  assert.ok(created !== undefined);
  const createdStamp = stamp(created);
  assert.equal(createdStamp.branchId, branchB);
  assert.equal(createdStamp.commitSeq, nodeSeq(session, created.nodeId));
  assert.notEqual(createdStamp.commitSeq, stamp(forkItem).commitSeq);
  const branchRecord = session.journal.records.get(`branch:${branchB}`) as Recorded;
  assert.ok(typeof branchRecord.createdSeq === 'number' && branchRecord.createdSeq > stamp(forkItem).commitSeq);
});

test('later pages and a cold open keep each point', async t => {
  const space = workspace(t);
  const session = space.session;
  grow(session, { steps: 3 });
  const full = session.safePoints();
  assert.ok(full.items.length >= 4);
  for (const item of full.items) assert.equal(stamp(item).commitSeq, nodeSeq(session, item.nodeId));
  assert.notEqual(stamp(full.items[0]).commitSeq, stamp(full.items[1]).commitSeq);
  const first = session.safePoints({ limit: 2 });
  assert.ok(first.cursor !== null);
  const second = session.safePoints({ cursor: first.cursor, limit: 2 });
  assert.deepEqual(first.items, full.items.slice(0, 2));
  assert.deepEqual(second.items, full.items.slice(2, 4));
  assert.deepEqual(second.branch, first.branch);
  assert.equal(second.untilCommit, first.untilCommit);
  const walked: string[] = [];
  let cursor: string | null = null;
  for (let pageCount = 0; pageCount < 8; pageCount += 1) {
    const page: SafePointPage = cursor === null
      ? session.safePoints({ limit: 2 })
      : session.safePoints({ cursor, limit: 2 });
    walked.push(...ids(page));
    cursor = page.cursor;
    if (cursor === null) break;
  }
  assert.equal(cursor, null);
  assert.deepEqual(walked, ids(full));

  const receipt = session.rewind({
    operationId: 'page-fork', pointId: full.items[0].pointId, expectedHead: branchOf(full),
  });
  grow(session, { branchId: receipt.branch.branchId, steps: 1, prefix: 'c', from: receipt.branch.head });
  assert.ok(session.journal.seq > first.untilCommit);
  assert.notEqual(session.view().branch?.branchId, branchOf(first).branchId);
  assert.notEqual(receipt.branch.branchId, branchOf(first).branchId);
  const again = session.safePoints({ cursor: first.cursor, limit: 2 });
  assert.deepEqual(again.items, second.items);
  assert.deepEqual(again.branch, first.branch);
  assert.equal(again.untilCommit, first.untilCommit);
  assert.deepEqual(again.items.map(stamp), second.items.map(stamp));

  const reopened = await space.reopen();
  assert.deepEqual(reopened.safePoints({ cursor: first.cursor, limit: 2 }), again);
});
