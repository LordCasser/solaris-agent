/** Trusted followUp submitter: native admission, replay, and projection isolation. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { createAgentServer, defineGenerationChannel, defineInteractiveChannel, defineLoopChannel, defineWorkflowChannel, ServiceError } from '../src/index.js';
import type { Submitter } from '../src/index.js';
import type { Channel } from '../src/definitions/channel.js';
import type { ProviderProtocol } from '../src/llm/types.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Access, Authorize, Session } from '../src/session/session.js';
import type { Submission } from '../src/session/submission.js';
import { clock, useClock } from '../src/util/time.js';
import { FakeProtocol, PendingProtocol, PRINCIPAL, PROVIDER } from './fakes.js';

const declaration = { name: 'chat', version: '1', model: 'prov/text', instructions: 'Answer.' };
const sender = (id: string): { namespace: string; id: string } => ({ namespace: 'mail', id });

function isCode(error: unknown, code: string, status = 400): boolean {
  assert.ok(error instanceof ServiceError);
  assert.equal(error.code, code);
  assert.equal(error.status, status);
  return true;
}

function bounded<T>(work: Promise<T>): Promise<T> {
  const result = Promise.withResolvers<T>();
  const timer = setTimeout(() => result.reject(new Error('submitter admission exceeded 3 seconds')), 3_000);
  void work.then(result.resolve, result.reject);
  return result.promise.finally(() => clearTimeout(timer));
}

function input(session: Session, requestId: string): Record<string, unknown> {
  const value = session.journal.records.get(`input:${requestId}`);
  assert.ok(typeof value === 'object' && value !== null);
  return value as Record<string, unknown>;
}

function workspace(t: TestContext, protocol: ProviderProtocol, channel: Channel = defineInteractiveChannel(declaration), authorize: Authorize = () => true) {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-submitter-admission-'));
  const sessionId = randomUUID();
  const build = (driver: ProviderProtocol) => createAgentServer({
    dataDir, channels: [channel], providers: [PROVIDER], protocol: driver, authorize, resolveCredential: () => 'secret',
  }) as AgentServer;
  let server = build(protocol);
  const session = server.createSession({ channel: channel.name, sessionId, principal: PRINCIPAL });
  t.after(async () => {
    try { await bounded(server.close()); }
    finally { rmSync(dataDir, { recursive: true, force: true }); }
  });
  return {
    session,
    async reopen(driver: ProviderProtocol = protocol): Promise<Session> {
      await bounded(server.close());
      server = build(driver);
      return server.createSession({ channel: channel.name, sessionId, principal: PRINCIPAL });
    },
  };
}

function visible(session: Session): string {
  return JSON.stringify({
    view: session.view(),
    inputs: session.listInputs(),
    found: [...session.submissions.keys()].map(requestId => session.findInput(requestId)),
    messages: session.messages(),
    activity: session.activity(),
  });
}

test('two followUps freeze distinct submitters without replacing principal, views, or model material', async t => {
  const protocol = new PendingProtocol();
  const submits: Access[] = [];
  const claimedA = sender('sender-a');
  const claimedB = sender('sender-b');
  const { session } = workspace(t, protocol, undefined, access => {
    if (access.action === 'submit') {
      if (access.submitter !== undefined) (access.submitter as { id: string }).id = 'snapshot';
      submits.push({ ...access, submitter: access.submitter === undefined ? undefined : { ...access.submitter } });
    }
    return true;
  });
  const active = await session.submit('A', 'from-a', { submitter: claimedA });
  await bounded(protocol.started.promise);
  claimedA.id = 'caller-a';
  const queued = await session.submit('B', 'from-b', { mode: 'followUp', submitter: claimedB });
  claimedB.namespace = 'caller-b';
  assert.equal(submits.length, 2);
  assert.equal(submits[0]?.principal, PRINCIPAL);
  assert.equal(submits[1]?.principal, PRINCIPAL);
  assert.deepEqual(submits.map(access => access.submitter?.namespace), ['mail', 'mail']);
  assert.deepEqual(input(session, 'A').submitter, sender('sender-a'));
  assert.deepEqual(input(session, 'B').submitter, sender('sender-b'));
  assert.equal(input(session, 'A').status, 'included');
  assert.equal(input(session, 'B').status, 'queued');
  assert.equal(input(session, 'B').branchId, input(session, 'A').branchId);
  const text = visible(session);
  assert.equal(text.includes('sender-a'), false);
  assert.equal(text.includes('sender-b'), false);
  assert.equal(text.includes('mail'), false);
  for (const line of readFileSync(session.journal.path, 'utf8').split('\n')) {
    if (line.includes('"input:')) continue;
    assert.equal(line.includes('sender-'), false);
  }
  assert.equal(active.requestId, 'A');
  assert.equal(queued.requestId, 'B');
  assert.equal(protocol.calls, 1);
});

test('a plain followUp omits submitter, and a bound one survives inclusion and public results', async t => {
  const protocol = new FakeProtocol();
  const { session } = workspace(t, protocol);
  const plain = await session.submit('plain', 'plain-body');
  assert.equal((await bounded(plain.wait())).status, 'completed');
  assert.equal('submitter' in input(session, 'plain'), false);
  const bound = await session.submit('bound', 'bound-body', { submitter: sender('sender-a') });
  assert.deepEqual(await bounded(bound.wait()), { status: 'completed', output: 'answer' });
  await bounded(session.whenIdle());
  assert.equal(input(session, 'bound').status, 'included');
  assert.deepEqual(input(session, 'bound').submitter, sender('sender-a'));
  assert.equal(JSON.stringify(protocol.requests).includes('sender-a'), false);
  assert.equal(JSON.stringify(await bound.wait()).includes('sender-a'), false);
  assert.equal(visible(session).includes('sender-a'), false);
  assert.equal(visible(session).includes('mail'), false);
});

test('replay copies the attempt before read and does not adopt the callback mutation', async t => {
  const options: { submitter: { namespace: string; id: string } } = { submitter: sender('sender-a') };
  let arm = false;
  let reads = 0;
  const { session } = workspace(t, new FakeProtocol(), undefined, access => {
    if (access.action === 'read') {
      reads += 1;
      if (arm) {
        options.submitter.namespace = 'changed';
        options.submitter.id = 'mutated-by-read';
      }
      return true;
    }
    return true;
  });
  const original = await session.submit('A', 'from-a', { submitter: sender('sender-a') });
  assert.equal((await bounded(original.wait())).status, 'completed');
  const bytes = readFileSync(session.journal.path);
  arm = true;
  reads = 0;
  assert.equal(await session.submit('A', 'ignored', options), original);
  assert.equal(reads, 1);
  assert.deepEqual(input(session, 'A').submitter, sender('sender-a'));
  assert.deepEqual(readFileSync(session.journal.path), bytes);
  assert.equal(await session.submit('A', ''), original);
  await assert.rejects(session.submit('A', 'x', { submitter: sender('sender-b') }), error => isCode(error, 'submitter-conflict', 409));
  assert.deepEqual(readFileSync(session.journal.path), bytes);
});

test('a refused read wins over a staged shape error or a conflicting identity', async t => {
  for (const decision of [false, null] as const) {
    const options: { submitter?: unknown } = { submitter: { namespace: '', id: 'sender-a' } };
    let reads = 0;
    const { session } = workspace(t, new FakeProtocol(), undefined, access => {
      if (access.action === 'read') {
        reads += 1;
        options.submitter = sender('sender-b');
        return decision;
      }
      return true;
    });
    const original = await session.submit('A', 'from-a', { submitter: sender('sender-a') });
    const bytes = readFileSync(session.journal.path);
    reads = 0;
    await assert.rejects(session.submit('A', 'x', options as { submitter?: Submitter }), error => isCode(
      error, decision === false ? 'forbidden' : 'authorization-unavailable', decision === false ? 403 : 503));
    assert.equal(reads, 1);
    await assert.rejects(session.submit('A', 'x', { submitter: sender('sender-b') }), error => isCode(
      error, decision === false ? 'forbidden' : 'authorization-unavailable', decision === false ? 403 : 503));
    assert.equal(reads, 2);
    assert.equal(original.requestId, 'A');
    assert.deepEqual(readFileSync(session.journal.path), bytes);
  }
});

test('an allowed read reports a shape staged before the callback repaired it', async t => {
  const options: { submitter: unknown } = { submitter: { namespace: 'mail', id: '' } };
  let arm = false;
  const { session } = workspace(t, new FakeProtocol(), undefined, access => {
    if (arm && access.action === 'read') options.submitter = sender('sender-a');
    return true;
  });
  const admitted = await session.submit('A', 'from-a', { submitter: sender('sender-a') });
  assert.equal((await bounded(admitted.wait())).status, 'completed');
  await bounded(session.whenIdle());
  const bytes = readFileSync(session.journal.path);
  arm = true;
  await assert.rejects(session.submit('A', 'x', options as { submitter: Submitter }), error => isCode(error, 'invalid-submitter'));
  assert.deepEqual(readFileSync(session.journal.path), bytes);
});

test('new interactive followUp rejects a bad submitter before submit authorization', async t => {
  let submits = 0;
  const { session } = workspace(t, new FakeProtocol(), undefined, access => {
    if (access.action === 'submit') submits += 1;
    return true;
  });
  const before = readFileSync(session.journal.path);
  const bad = [null, [], 'a', 1, { namespace: 'mail' }, { id: 'sender-a' }, { namespace: '', id: 'sender-a' },
    { namespace: 'mail', id: '' }, { namespace: 'mail', id: 'sender-a', extra: 1 }, { namespace: 1, id: 'sender-a' }];
  for (const submitter of bad) {
    await assert.rejects(session.submit('bad', 'body', { submitter: submitter as Submitter }), error => isCode(error, 'invalid-submitter'));
  }
  await assert.rejects(session.submit('empty', '', { submitter: sender('sender-a') }), error => isCode(error, 'invalid-input'));
  await assert.rejects(session.submit('steer', '', { mode: 'steer', submitter: sender('sender-a') }), error => isCode(error, 'invalid-input'));
  await assert.rejects(session.submit('steer-body', 'body', { mode: 'steer', submitter: sender('sender-a') }), error => isCode(error, 'unsupported-capability'));
  assert.equal(submits, 0);
  assert.deepEqual(readFileSync(session.journal.path), before);
  assert.equal(session.submissions.size, 0);
});

test('other channels reject a new submitter and an old id conflicts only after read', async t => {
  const configurations = { ask: { model: 'prov/text', instructions: 'Ask.' } };
  const channels = [
    defineGenerationChannel({ ...declaration, name: 'gen' }),
    defineWorkflowChannel({ name: 'flow', version: '1', execute: { configurations }, initial: content => ({ content }), advance: (_progress, ctx) => ctx.finish('done') }),
    defineLoopChannel({ name: 'tick', version: '1', intervalMs: 3_600_000, execute: { configurations }, initial: content => ({ content }), advance: (_progress, ctx) => ctx.finish('done') }),
  ];
  for (const channel of channels) {
    let submits = 0;
    let reads = 0;
    let read: boolean | null = true;
    const { session } = workspace(t, new FakeProtocol(), channel, access => {
      if (access.action === 'submit') submits += 1;
      if (access.action === 'read') { reads += 1; return read; }
      return true;
    });
    const before = readFileSync(session.journal.path);
    await assert.rejects(session.submit('new', 'body', { submitter: sender('sender-a') }), error => isCode(error, 'unsupported-capability'));
    assert.equal(submits, 0);
    assert.deepEqual(readFileSync(session.journal.path), before);
    const original = await session.submit('original', 'body');
    assert.equal((await bounded(original.wait())).status, 'completed');
    const settled = readFileSync(session.journal.path);
    submits = 0;
    reads = 0;
    await assert.rejects(session.submit('original', 'x', { submitter: sender('sender-a') }), error => isCode(error, 'submitter-conflict', 409));
    assert.equal(reads, 1);
    assert.equal(submits, 0);
    read = false;
    await assert.rejects(session.submit('original', 'x', { submitter: sender('sender-a') }), error => isCode(error, 'forbidden', 403));
    read = true;
    assert.equal(await session.submit('original', ''), original);
    assert.deepEqual(readFileSync(session.journal.path), settled);
  }
});

test('submit denial costs no record, and cold reopen keeps the frozen identity', async t => {
  let allow = false;
  let seen: Access | undefined;
  const claimed = sender('sender-a');
  const space = workspace(t, new FakeProtocol(), undefined, access => {
    if (access.action === 'submit') {
      seen = { ...access, submitter: access.submitter === undefined ? undefined : { ...access.submitter } };
      if (access.submitter !== undefined) (access.submitter as { id: string }).id = 'snapshot';
      claimed.namespace = 'caller';
      return allow;
    }
    return true;
  });
  const before = readFileSync(space.session.journal.path);
  await assert.rejects(space.session.submit('A', 'from-a', { submitter: claimed }), error => isCode(error, 'forbidden', 403));
  assert.equal(seen?.principal, PRINCIPAL);
  assert.equal(seen?.action, 'submit');
  assert.equal(seen?.submitter?.namespace, 'mail');
  assert.deepEqual(readFileSync(space.session.journal.path), before);
  assert.equal(space.session.submissions.size, 0);
  allow = true;
  claimed.namespace = 'mail';
  claimed.id = 'sender-a';
  const admitted = await space.session.submit('A', 'from-a', { submitter: claimed });
  assert.equal((await bounded(admitted.wait())).status, 'completed');
  const restored = await space.reopen(new FakeProtocol());
  const bytes = readFileSync(restored.journal.path);
  assert.deepEqual(input(restored, 'A').submitter, sender('sender-a'));
  const replay = await restored.submit('A', 'ignored', { submitter: sender('sender-a') });
  assert.equal(await restored.submit('A', 'again', { submitter: sender('sender-a') }), replay);
  assert.equal(await restored.submit('A', ''), replay);
  await assert.rejects(restored.submit('A', 'x', { submitter: sender('sender-b') }), error => isCode(error, 'submitter-conflict', 409));
  assert.deepEqual(readFileSync(restored.journal.path), bytes);
  const broken = bytes.toString('utf8').replace('"namespace":"mail"', '"namespace":""');
  assert.notEqual(broken, bytes.toString('utf8'));
  writeFileSync(restored.journal.path, broken);
  await assert.rejects(space.reopen(new FakeProtocol()), error => isCode(error, 'corrupt-session', 503));
});

test('authorize and clock reentry compare the outer identity after the current read', async t => {
  for (const trigger of ['authorize', 'clock'] as const) for (const same of [true, false]) {
    let nested: Promise<Submission> | undefined;
    let afterNested: Buffer | undefined;
    let reads = 0;
    let deny = false;
    let entered = false;
    const { session } = workspace(t, new FakeProtocol(), undefined, access => {
      if (access.action === 'read') { reads += 1; return deny ? false : true; }
      if (trigger === 'authorize' && access.action === 'submit' && !entered) {
        entered = true;
        nested = session.submit('A', 'inner', { submitter: sender(same ? 'sender-a' : 'inner') });
        afterNested = readFileSync(session.journal.path);
        reads = 0;
      }
      return true;
    });
    const previous = clock();
    let armed = trigger === 'clock';
    if (trigger === 'clock') useClock({
      now: () => {
        if (armed) {
          armed = false;
          nested = session.submit('A', 'inner', { submitter: sender(same ? 'sender-a' : 'inner') });
          afterNested = readFileSync(session.journal.path);
          reads = 0;
        }
        return previous.now();
      },
      callLater: (milliseconds, callback) => previous.callLater(milliseconds, callback),
    });
    try {
      reads = 0;
      const outer = session.submit('A', 'outer', { submitter: sender('sender-a') });
      assert.ok(nested !== undefined && afterNested !== undefined);
      if (same) assert.equal(await bounded(outer), await bounded(nested));
      else await assert.rejects(outer, error => isCode(error, 'submitter-conflict', 409));
      assert.ok(reads >= 1);
      assert.equal(session.submissions.size, 1);
      assert.equal(input(session, 'A').content, 'inner');
      assert.deepEqual(input(session, 'A').submitter, sender(same ? 'sender-a' : 'inner'));
      await bounded((await nested).wait());
      await bounded(session.whenIdle());
      const settled = readFileSync(session.journal.path);
      deny = true;
      reads = 0;
      await assert.rejects(session.submit('A', 'later', { submitter: sender('other') }), error => isCode(error, 'forbidden', 403));
      assert.equal(reads, 1);
      assert.deepEqual(input(session, 'A').submitter, sender(same ? 'sender-a' : 'inner'));
      assert.deepEqual(readFileSync(session.journal.path), settled);
    } finally { useClock(previous); }
  }
});

test('authorize reentry compares a carried identity before an invalid or stale branch', async t => {
  for (const branchId of ['', 'not-the-current-branch']) for (const decision of ['same', 'conflict', 'denied'] as const) {
    let nested: Promise<Submission> | undefined;
    let entered = false;
    let reads = 0;
    const { session } = workspace(t, new FakeProtocol(), undefined, access => {
      if (access.action === 'read') { reads += 1; return decision === 'denied' ? false : true; }
      if (access.action === 'submit' && !entered) {
        entered = true;
        nested = session.submit('A', 'inner', { submitter: sender(decision === 'conflict' ? 'inner' : 'sender-a') });
        reads = 0;
      }
      return true;
    });
    reads = 0;
    const outer = session.submit('A', 'outer', { submitter: sender('sender-a'), branchId });
    assert.ok(nested !== undefined);
    if (decision === 'same') assert.equal(await bounded(outer), await bounded(nested));
    else if (decision === 'conflict') await assert.rejects(outer, error => isCode(error, 'submitter-conflict', 409));
    else await assert.rejects(outer, error => isCode(error, 'forbidden', 403));
    assert.ok(reads >= 1);
    assert.equal(session.submissions.size, 1);
    assert.equal(input(session, 'A').content, 'inner');
    assert.deepEqual(input(session, 'A').submitter, sender(decision === 'conflict' ? 'inner' : 'sender-a'));
    assert.equal([...session.journal.records.keys()].filter(key => key.startsWith('input:')).length, 1);
    await bounded((await nested).wait());
  }
});
