/** Rewind operation identities: public bounds, zero-fact refusals and durable replay. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { ServiceError } from '../src/index.js';
import type { Authorize, Session } from '../src/session/session.js';
import { makeInteractiveServer, PRINCIPAL, ScriptProtocol } from './fakes.js';

async function bounded<T>(work: Promise<T>): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    return await Promise.race([work, new Promise<never>((_, reject) => {
      timer = setTimeout(() => reject(new Error('rewind identity test exceeded 3s')), 3000);
    })]);
  } finally { clearTimeout(timer); }
}

function workspace(t: TestContext, authorize: Authorize = () => true) {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-rewind-id-'));
  const protocol = new ScriptProtocol();
  let server = makeInteractiveServer(dataDir, protocol, { authorize });
  t.after(async () => {
    await bounded(server.close());
    rmSync(dataDir, { recursive: true, force: true });
  });
  return {
    protocol,
    open: () => server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL }),
    async reopen(sessionId: string): Promise<Session> {
      await bounded(server.close());
      server = makeInteractiveServer(dataDir, protocol, { authorize });
      return server.createSession({ channel: 'chat', sessionId, principal: PRINCIPAL });
    },
  };
}

async function complete(session: Session, requestId: string): Promise<void> {
  const submission = await bounded(session.submit(requestId, requestId));
  assert.equal((await bounded(submission.wait())).status, 'completed');
  await bounded(session.whenIdle());
}

function code(expected: string, status = 400): (error: unknown) => boolean {
  return error => {
    assert.ok(error instanceof ServiceError);
    assert.equal(error.code, expected);
    assert.equal(error.status, status);
    return true;
  };
}

function unchanged(session: Session, protocol: ScriptProtocol, run: () => unknown): void {
  const bytes = readFileSync(session.journal.path);
  const seq = session.journal.seq;
  const current = structuredClone(session.journal.records.get('current'));
  const records = structuredClone([...session.journal.records]);
  const dispatches = protocol.requests.length;
  run();
  assert.deepEqual(readFileSync(session.journal.path), bytes, 'no appended byte');
  assert.equal(session.journal.seq, seq);
  assert.deepEqual(session.journal.records.get('current'), current, 'no selected head change');
  assert.deepEqual([...session.journal.records], records, 'no branch, receipt or other fact change');
  assert.equal(protocol.requests.length, dispatches, 'no model dispatch');
}

function identity(length: number): string {
  return 'A0z_.:-'.repeat(Math.ceil(length / 7)).slice(0, length);
}

test('rewind accepts 128, 1, 120 and 121 ASCII characters and preserves the original operationId', async t => {
  const space = workspace(t);
  for (const operationId of [identity(128), '7', identity(120), identity(121)]) {
    const session = space.open();
    await complete(session, 'finished');
    const page = session.safePoints();
    const point = page.items.at(-1);
    assert.ok(page.branch !== null && point !== undefined && point.kind === 'interactive-turn');
    const seq = session.journal.seq;
    const dispatches = space.protocol.requests.length;
    const receipt = session.rewind({ operationId, pointId: point.pointId, expectedHead: page.branch });
    assert.equal(receipt.created, true);
    assert.equal(receipt.operationId, operationId);
    assert.equal(receipt.commitSeq, seq + 1);
    assert.equal(receipt.branch.head, point.nodeId);
    assert.deepEqual(session.journal.records.get('current'), receipt.branch);
    assert.equal((session.journal.records.get(`rewind:${operationId}`) as { operationId: string }).operationId, operationId);
    assert.equal(space.protocol.requests.length, dispatches, 'rewind prepares a branch without dispatch');
  }
});

test('invalid rewind identities return invalid-request-id/400 before authorization and publish no facts', async t => {
  let checks = 0;
  const space = workspace(t, () => { checks += 1; return true; });
  const session = space.open();
  await complete(session, 'finished');
  const page = session.safePoints();
  assert.ok(page.branch !== null);
  const request = { pointId: page.items[1].pointId, expectedHead: page.branch };
  const beforeChecks = checks;
  const invalid: unknown[] = [
    identity(129), '', '_first', '.first', ':first', '-first', '/first',
    'with/slash', 'with space', 'withé', '重绕',
    'trailing\n', 'trailing\r', 'trailing\r\n', 'trailing\u2028', 'trailing\u2029',
    undefined, null, 0, false, {}, [],
  ];
  for (const operationId of invalid) {
    unchanged(session, space.protocol, () => assert.throws(
      () => session.rewind({ ...request, operationId: operationId as string }),
      code('invalid-request-id'),
      String(JSON.stringify(operationId)),
    ));
  }
  assert.equal(checks, beforeChecks, 'identity validation precedes every host authorization callback');
});

test('128-character receipt retries keep current authorization, conflict rules and cold replay without switching', async t => {
  const decisions: { rewind: boolean | null | undefined; read: boolean | null | undefined } = { rewind: true, read: true };
  const space = workspace(t, access => access.action === 'rewind' || access.action === 'read' ? decisions[access.action] : true);
  let session = space.open();
  await complete(session, 'A1');
  const prefix = session.safePoints().items.at(-1);
  assert.ok(prefix !== undefined);
  await complete(session, 'A2');
  const page = session.safePoints();
  assert.ok(page.branch !== null);
  const request = { operationId: identity(128), pointId: prefix.pointId, expectedHead: page.branch };
  const first = session.rewind(request);
  await complete(session, 'B1');
  const advanced = session.safePoints();
  assert.ok(advanced.branch !== null);
  const later = session.rewind({ operationId: 'later-rewind', pointId: prefix.pointId, expectedHead: advanced.branch });

  for (const phase of ['live', 'cold'] as const) {
    if (phase === 'cold') session = await space.reopen(session.sessionId);
    for (const action of ['rewind', 'read'] as const) {
      for (const decision of [false, null, undefined]) {
        decisions[action] = decision;
        unchanged(session, space.protocol, () => assert.throws(
          () => session.rewind(request),
          code(decision === false ? 'forbidden' : 'authorization-unavailable', decision === false ? 403 : 503),
          `${phase}: current ${action}=${String(decision)}`,
        ));
      }
      decisions[action] = true;
    }
    unchanged(session, space.protocol, () => assert.deepEqual(session.rewind(request), { ...first, created: false }));
    assert.deepEqual(session.journal.records.get('current'), later.branch, `${phase}: the old receipt never selects its branch again`);
    for (const conflicting of [
      { ...request, pointId: page.items[0].pointId },
      { ...request, expectedHead: later.branch },
    ]) {
      unchanged(session, space.protocol, () => assert.throws(() => session.rewind(conflicting), code('rewind-id-conflict', 409)));
    }
  }
});
