/** Interactive channel tests: main-conversation history, FIFO queue, message pages, stop semantics. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { spawnSync } from 'node:child_process';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';

import { defineInteractiveChannel, defineTool, ModelError, ServiceError } from '../src/index.js';
import type { ProviderProtocol } from '../src/llm/types.js';
import { HEADINGS, sourceMessages } from '../src/core/context/compaction.js';
import { captureHistory, readContext } from '../src/session/history.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Session } from '../src/session/session.js';
import { lastContent, makeInteractiveServer, makeServer, makeToolsServer, PendingProtocol, PRINCIPAL, ScriptProtocol, ScriptedProtocol } from './fakes.js';

type JournalLine = { version: number; seq: number; changes: { id: string; value: Record<string, unknown> }[] };

type Harness = { server: AgentServer; dataDir: string; session: Session };

/** Register the shared cleanup: close every server opened by a test, then drop its volume. */
function cleanup(t: TestContext, dataDir: string): AgentServer[] {
  const servers: AgentServer[] = [];
  t.after(async () => {
    for (const server of servers) await server.close();
    rmSync(dataDir, { recursive: true, force: true });
  });
  return servers;
}

function start(t: TestContext, protocol: ProviderProtocol): Harness {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-interactive-'));
  const servers = cleanup(t, dataDir);
  const server = makeInteractiveServer(dataDir, protocol);
  servers.push(server);
  const session = server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  return { server, dataDir, session };
}

function journalLines(dataDir: string, session: Session): JournalLine[] {
  const text = readFileSync(join(dataDir, 'chat', `${session.sessionId}.jsonl`), 'utf8');
  return text.trimEnd().split('\n').map(line => JSON.parse(line) as JournalLine);
}

function values(lines: JournalLine[], id: string): Record<string, unknown>[] {
  return lines.flatMap(line => line.changes).filter(change => change.id === id).map(change => change.value);
}

function entries(lines: JournalLine[], prefix: string): { id: string; value: Record<string, unknown> }[] {
  return lines.flatMap(line => line.changes).filter(change => change.id.startsWith(prefix));
}

/** The latest record value of one turn, addressed by its own turn id.

    A turn is keyed `turn:<turnId>`, and the input that opened it names that id:
    the input's own id is not a turn key, so a lookup by requestId has to go
    through the input record the turn opened. */
function turnOf(lines: JournalLine[], requestId: string): Record<string, unknown> {
  const input = values(lines, `input:${requestId}`).at(-1);
  assert.ok(input !== undefined, `input ${requestId} must be committed`);
  const turnId = input.turnId;
  assert.equal(typeof turnId, 'string', `input ${requestId} must be bound to a turn`);
  const turn = values(lines, `turn:${turnId as string}`).at(-1);
  assert.ok(turn !== undefined, `turn ${turnId as string} must be committed`);
  return turn;
}

function isCode(error: unknown, code: string): boolean {
  assert.ok(error instanceof ServiceError);
  assert.equal(error.code, code);
  return true;
}

test('a second turn reuses the committed main-conversation history', async t => {
  const protocol = new ScriptProtocol({ answer: content => `answer:${content}` });
  const { dataDir, session } = start(t, protocol);
  assert.deepEqual(await (await session.submit('r1', 'hello')).wait(), { status: 'completed', output: 'answer:hello' });
  assert.deepEqual(await (await session.submit('r2', 'again')).wait(), { status: 'completed', output: 'answer:again' });
  const lines = journalLines(dataDir, session);
  const binding = values(lines, 'binding').at(-1) as { boundHash: string; availableHash: string };
  assert.deepEqual(session.view(), {
    sessionId: session.sessionId,
    channel: 'chat',
    kind: 'interactive',
    status: 'completed',
    createdAt: session.createdAt,
    capabilities: { rewind: true, manualCompact: true, interruptInTurn: true },
    branch: session.safePoints().branch,
    active: false,
    implementation: { boundHash: binding.availableHash, availableHash: binding.availableHash, compatible: true },
  });
  const history = protocol.requests[1].payload.messages;
  assert.deepEqual(history.map(message => message.role), ['system', 'user', 'assistant', 'user']);
  assert.deepEqual(history.slice(1).map(message => message.content), ['hello', 'answer:hello', 'again']);
  assert.ok(history[0].content.startsWith('<material_isolation>'));
  assert.ok(history[0].content.includes('Answer each question.'));
  const initialIds = lines[0].changes.map(change => change.id);
  const rootNode = initialIds.find(id => id.startsWith('node:'));
  const rootBranch = initialIds.find(id => id.startsWith('branch:'));
  const rootPoint = initialIds.find(id => id.startsWith('point:'));
  assert.ok(rootNode !== undefined && rootBranch !== undefined && rootPoint !== undefined);
  assert.deepEqual(initialIds, ['session', 'conversation', 'message:0', 'binding', rootNode, rootBranch, 'current', rootPoint]);
  assert.equal(lines[0].changes[0].value.kind, 'interactive');
  assert.deepEqual(entries(lines, 'message:').map(change => change.id), [
    'message:0',
    'message:1',
    'message:2',
    'message:3',
    'message:4',
  ]);
  const turn = turnOf(lines, 'r1');
  assert.equal(turn.status, 'completed');
  assert.equal(typeof turn.turnId, 'string');
  assert.equal(typeof turn.responseRef, 'string');
  assert.equal(Object.hasOwn(turn, 'output'), false);
  const logicalTurn = session.journal.records.get(`turn:${turn.turnId}`) as Record<string, unknown>;
  assert.equal(logicalTurn.output, 'answer:hello');
  assert.equal(session.response(turn.responseRef as string).text, logicalTurn.output);
  const requests = [...session.journal.records.keys()].filter(id => id.startsWith('request:'));
  assert.equal(requests.length, 2);
  assert.ok(requests.includes(`request:${turn.responseRef}`));
  assert.equal(entries(lines, 'request:').length, 4);
  for (const [index, id] of requests.entries()) {
    const ref = id.slice('request:'.length);
    const physical = values(lines, id);
    assert.equal(physical.length, 2);
    assert.deepEqual(physical.map(request => (request.messages as unknown[]).length), [2 + index * 2, 2 + index * 2]);
    assert.equal(Object.hasOwn(physical[0], 'result'), false);
    assert.ok(Object.hasOwn(physical[1], 'result'));
    const { result: physicalResult, ...physicalMetadata } = physical[1];
    assert.ok(physicalResult !== undefined);
    assert.deepEqual(physicalMetadata, physical[0]);
    const revisions = session.journal.versions(id);
    assert.equal(revisions.length, 2);
    const original = revisions[0].value as Record<string, unknown>;
    const { result, ...metadata } = revisions[1].value as Record<string, unknown>;
    assert.equal(Object.hasOwn(original, 'result'), false);
    assert.ok(result !== undefined);
    assert.deepEqual(metadata, original);
    assert.deepEqual(metadata.messages, original.messages);
    const batch = lines.find(line => line.changes.some(change => change.id === id && Object.hasOwn(change.value, 'result')));
    assert.ok(batch !== undefined);
    assert.equal(batch.seq, revisions[1].commitSeq);
    const succeeded = batch.changes.filter(change => change.id.startsWith('attempt:') && change.value.status === 'succeeded');
    assert.equal(succeeded.length, 1);
    assert.equal(succeeded[0].value.responseRef, ref);
    assert.ok(succeeded[0].id.startsWith(`attempt:${ref}:`));
  }
});

test('an interrupt wins the exact gap between transport exit and successful result adoption', async t => {
  const protocol = new ScriptProtocol({ holdFirst: true });
  const { session } = start(t, protocol);
  const root = await session.submit('root', 'initial');
  await protocol.started.promise;
  const turnId = session.findInput('root')!.turnId!;
  const originalCommit = session.commitAttempt.bind(session);
  let correction: ReturnType<Session['submit']> | undefined;
  let loser: Promise<void> | undefined;
  session.commitAttempt = (...args) => {
    const [, ref, attempt] = args;
    if (attempt.status === 'succeeded' && correction === undefined) {
      const observation = session.findAttemptObservation(ref, attempt.number)!;
      assert.equal(observation.isActive, false);
      assert.equal(observation.started, true);
      correction = session.submit('correction', 'revised', { mode: 'interrupt', turnId });
      loser = assert.rejects(session.submit('concurrent', 'too late', { mode: 'interrupt', turnId }),
        error => isCode(error, 'no-interruptible-answer'));
    }
    return originalCommit(...args);
  };
  protocol.release();
  assert.deepEqual(await root.wait(), { status: 'completed', output: 'echo:revised' });
  assert.ok(correction && loser);
  await loser;
  assert.deepEqual(await (await correction).wait(), await root.wait());
  assert.equal(protocol.requests.length, 2);
  assert.deepEqual(session.messages().messages.map(message => message.content),
    ['initial', '本轮回答采样已被打断。', 'revised', 'echo:revised']);
});

test('late metering during drain completes only the invalidated attempt', async t => {
  const measured = Promise.withResolvers<void>();
  let first = true;
  const { session } = start(t, { async *stream(_request, signal) {
    if (first) {
      first = false;
      yield { type: 'usage', usage: { input: 10, output: 1 }, finalFields: ['input'] };
      measured.resolve();
      await new Promise<void>(resolve => signal.addEventListener('abort', () => resolve(), { once: true }));
      yield { type: 'usage', usage: { output: 2 }, finalFields: ['output'] };
      yield { type: 'delta', kind: 'text', text: 'abandoned' };
      return;
    }
    yield { type: 'result', stop: 'stop', text: 'fresh', usage: { input: 15, output: 3 }, finalFields: ['input', 'output'] };
  } });
  const original = await session.submit('root', 'initial');
  await measured.promise;
  const fixed = await session.submit('fix', 'correct', { mode: 'interrupt', turnId: session.findInput('root')!.turnId });
  assert.deepEqual(await fixed.wait(), await original.wait());
  const totals = session.usage({ requestId: 'fix' }).totals;
  assert.equal(totals.attempts, 2);
  assert.equal(totals.incompleteAttempts, 0);
  assert.equal(totals.tokens.input.observed, 25);
  assert.equal(totals.tokens.output.observed, 5);
});

test('input and activity watchers drop buffered deltas after the attempt is interrupted', async t => {
  const release = Promise.withResolvers<void>();
  const buffered = Promise.withResolvers<void>();
  let round = 0;
  const protocol: ProviderProtocol = { async *stream(_request, signal) {
    if (++round === 1) {
      await release.promise;
      yield { type: 'delta', kind: 'reasoning', text: 'stale preview' };
      buffered.resolve();
      await new Promise<void>(resolve => signal.addEventListener('abort', () => resolve(), { once: true }));
      return;
    }
    yield { type: 'result', stop: 'stop', text: 'new reply' };
  } };
  const { session } = start(t, protocol);
  const root = await session.submit('root', 'question');
  const turnId = session.findInput('root')!.turnId!;
  const input = session.watch({ requestId: 'root' });
  const activity = session.watch();
  try {
    release.resolve();
    await buffered.promise;
    assert.deepEqual(session.activity().partials?.[0]?.blocks, [{ type: 'reasoning', text: 'stale preview' }]);
    await session.submit('fix', 'correct', { mode: 'interrupt', turnId });
    await root.wait();
    const seq = session.journal.seq;
    for await (const event of input) {
      assert.notEqual(event.type, 'delta');
      assert.ok(!JSON.stringify(event.partial ?? null).includes('stale preview'));
      if (event.type === 'result') break;
    }
    for await (const event of activity) {
      assert.notEqual(event.type, 'delta');
      assert.ok(!JSON.stringify(event).includes('stale preview'));
      if (event.commitSeq >= seq) break;
    }
  } finally { await input.return(); await activity.return(); }
});

test('compaction and frozen source mapping skip the physical control slot', async t => {
  const started = Promise.withResolvers<void>();
  let calls = 0;
  const summaries: string[] = [];
  const { session } = start(t, { async *stream(request, signal) {
    if (++calls === 1) {
      started.resolve();
      await new Promise<void>(resolve => signal.addEventListener('abort', () => resolve(), { once: true }));
      return;
    }
    const source = request.payload.messages[1]?.content;
    if (source?.startsWith('Historical source only;')) {
      summaries.push(source);
      yield { type: 'result', stop: 'stop', text: HEADINGS.map(heading => `${heading}\nknown`).join('\n') };
      return;
    }
    yield { type: 'result', stop: 'stop', text: calls === 2 ? 'material '.repeat(500) : 'kept tail '.repeat(1000) };
  } });
  const root = await session.submit('root', 'original');
  await started.promise;
  await session.submit('fix', 'corrected', { mode: 'interrupt', turnId: session.findInput('root')!.turnId });
  await root.wait();
  await (await session.submit('next', 'keep this tail')).wait();
  await session.whenIdle();
  const all = session.messages().messages;
  const note = all.find(message => message.kind === 'interrupt')!;
  const fixed = captureHistory(session);
  const history = readContext(session, fixed);
  const frozen = [...session.journal.records.values()].find(value => {
    const record = value as { owner?: { submissionId?: string }; purpose?: string };
    return record.owner?.submissionId === 'next' && record.purpose === 'answer';
  }) as { messages: Parameters<typeof sourceMessages>[2] };
  const original = sourceMessages(fixed.records, session.interactive!.history, frozen.messages, 'main');
  assert.deepEqual(original.map(m => m.content).slice(-2), ['material '.repeat(500), 'keep this tail']);
  assert.ok(!history.original.some(m => m.index === note.index));
  const receipt = await session.compact({ operationId: 'summary', expectedHead: session.safePoints().branch! });
  assert.equal(receipt.status, 'adopted');
  assert.equal(summaries.length, 1);
  assert.ok(!summaries[0].includes(note.content));
  assert.ok(!summaries[0].includes(`"message:${note.index}"`));
  assert.equal(session.messages().messages.find(m => m.kind === 'interrupt')!.index, note.index);
});

function crashTool(execute: (args: unknown) => string) {
  return defineTool({ name: 'echo', description: 'Record a mark',
    parameters: { type: 'object', properties: { mark: { type: 'string' } }, required: ['mark'] }, execute, toModel: value => String(value) });
}

for (const point of ['half-effect', 'effect', 'half-claim', 'claimed', 'frozen', 'registered', 'candidates'] as const) {
  test(`hard process exit at interrupt ${point} resumes only proven work`, async t => {
    const dir = mkdtempSync(join(tmpdir(), 'solaris-interrupt-exit-'));
    const id = randomUUID();
    const servers = cleanup(t, dir);
    const writer = `
      import { appendFileSync, writeSync } from 'node:fs';
      import { makeToolsServer, PRINCIPAL } from ${JSON.stringify(new URL('./fakes.js', import.meta.url).href)};
      import { defineTool } from ${JSON.stringify(new URL('../src/index.js', import.meta.url).href)};
      const tool = (${crashTool.toString()})(() => 'echo');
      const [dir, id, point] = process.argv.slice(1);
      const entered = Promise.withResolvers();
      let samples = 0;
      let samplingSignal;
      const protocol = { async *stream(request, signal) {
        if (++samples === 1) {
          samplingSignal = signal;
          entered.resolve();
          await new Promise(resolve => signal.addEventListener('abort', resolve, {once:true}));
          return;
        }
        yield {type:'result', text:'', stop:'tools', toolCalls:['a','b'].map(mark => ({id:mark, name:'echo', arguments:JSON.stringify({mark})}))};
      }};
      const server = makeToolsServer(dir, protocol, {tools:[tool]});
      const session = server.createSession({channel:'chat', sessionId:id, principal:PRINCIPAL});
      await session.submit('root','question'); await entered.promise;
      const turnId = session.findInput('root').turnId;
      if (point === 'half-effect') {
        session.journal.writeAll = (fd, bytes) => {
          writeSync(fd, bytes.subarray(0, Math.floor(bytes.length / 2)));
          throw new Error('simulated partial write');
        };
        try { await session.submit('fix','correct',{mode:'interrupt',turnId}); }
        catch (error) {
          if (error.code === 'storage-failed' && !samplingSignal.aborted && !session.journal.records.has('input:fix')) process.exit(71);
        }
        process.exit(11);
      }
      const original = session.journal.append.bind(session.journal);
      let claimed = false;
      session.journal.append = changes => {
        const claim = changes.some(c => c.id === 'input:fix' && c.value.status === 'included');
        if (claim && point === 'half-claim') {
          appendFileSync(session.journal.path, '{"version":1,"seq":');
          process.exit(71);
        }
        const seq = original(changes);
        if (point === 'effect' && changes.some(c => c.id.startsWith('interrupt:'))) process.exit(71);
        if (claim) { claimed = true; if (point === 'claimed') process.exit(71); }
        if (claimed && changes.some(c => c.id.startsWith('request:') && !c.value.result) && point === 'frozen') process.exit(71);
        if (claimed && changes.some(c => c.id.startsWith('attempt:') && c.value.status === 'pending') && point === 'registered') process.exit(71);
        if (claimed && changes.some(c => c.id.startsWith('request:') && c.value.result) && point === 'candidates') process.exit(71);
        return seq;
      };
      await session.submit('fix','correct',{mode:'interrupt',turnId}); await session.whenIdle(); process.exit(10);
    `;
    const child = spawnSync(process.execPath, ['--input-type=module', '-e', writer, dir, id, point], { encoding: 'utf8', timeout: 20_000 });
    assert.equal(child.status, 71, child.stderr || child.error?.message);
    const dispatched: unknown[] = [];
    const protocol = new ScriptedProtocol([{ text: 'recovered' }]);
    let execute = true;
    const server = makeToolsServer(dir, protocol, { tools: [crashTool(args => { dispatched.push(args); return 'echo'; })],
      authorize: access => access.action !== 'execute' || execute });
    servers.push(server);
    const session = server.openSession({ channel: 'chat', sessionId: id, principal: PRINCIPAL });
    if (point === 'half-effect') {
      assert.equal(session.findInput('fix'), null);
      assert.ok(!session.messages().messages.some(message => message.kind === 'interrupt'));
      session.recover();
      await session.whenIdle();
      assert.equal(session.findInput('root')!.error?.code, 'result-unknown');
      assert.equal(protocol.calls, 0);
      return;
    }
    const originalSeq = session.journal.seq;
    const requests = () => [...session.journal.records.keys()].filter(key => key.startsWith('request:'));
    const frozen = requests().at(-1)!;
    const handle = await session.submit('fix', 'ignored');
    assert.equal(session.findInput('fix')!.delivery, point === 'effect' || point === 'half-claim' ? 'pending' : 'included');
    assert.equal(session.journal.seq, originalSeq);
    assert.equal(protocol.calls, 0);
    if (point === 'registered') {
      execute = false;
      assert.throws(() => session.recover(), error => isCode(error, 'forbidden'));
      assert.equal(session.journal.seq, originalSeq);
      execute = true;
    }
    assert.equal(session.recover(), true);
    session.recover();
    await session.whenIdle();
    assert.equal(session.messages().messages.filter(m => m.role === 'user' && m.requestId === 'fix').length, 1);
    assert.equal(session.journal.versions('input:fix').filter(v => (v.value as { status?: string }).status === 'included').length, 1);
    assert.equal(requests().length, point === 'candidates' ? 3 : 2);
    if (point === 'registered') {
      assert.deepEqual(await handle.wait(), { status: 'failed', code: 'result-unknown' });
      assert.equal(protocol.calls, 0);
    } else {
      assert.deepEqual(await handle.wait(), { status: 'completed', output: 'recovered' });
      assert.equal(protocol.calls, 1);
    }
    if (point === 'frozen') {
      assert.equal(requests().at(-1), frozen);
      assert.equal(session.journal.records.has(`attempt:${frozen.slice(8)}:1`), true);
    }
    if (point === 'candidates') {
      assert.deepEqual(dispatched, [{ mark: 'a' }, { mark: 'b' }]);
      const decisions = session.messages().messages.filter(message => message.toolCalls !== undefined);
      assert.equal(decisions.length, 1);
      assert.deepEqual(decisions[0].toolCalls!.map(call => [call.id, call.name]), [['a', 'echo'], ['b', 'echo']]);
      assert.deepEqual(protocol.requests[0].payload.messages.filter(m => m.role === 'tool').map(m => m.callId), ['a', 'b']);
    }
  });
}

test('inputs arriving during a turn queue FIFO and start automatically after it', async t => {
  const protocol = new ScriptProtocol({ holdFirst: true, answer: content => `answer:${content}` });
  const { dataDir, session } = start(t, protocol);
  const first = await session.submit('r1', 'first');
  await protocol.started.promise;
  const second = await session.submit('r2', 'second');
  const third = await session.submit('r3', 'third');
  assert.equal(protocol.requests.length, 1);
  assert.equal(session.view().status, 'running');
  const queued = journalLines(dataDir, session);
  assert.equal((values(queued, 'input:r2').at(-1) as Record<string, unknown>).status, 'queued');
  assert.equal((values(queued, 'input:r3').at(-1) as Record<string, unknown>).status, 'queued');
  protocol.release();
  assert.deepEqual(await first.wait(), { status: 'completed', output: 'answer:first' });
  assert.deepEqual(await third.wait(), { status: 'completed', output: 'answer:third' });
  assert.deepEqual(await second.wait(), { status: 'completed', output: 'answer:second' });
  assert.deepEqual(protocol.requests.map(request => lastContent(request)), ['first', 'second', 'third']);
  assert.deepEqual(protocol.requests.map(request => request.payload.messages.length), [2, 4, 6]);
  assert.equal(session.view().status, 'completed');
});

test('messages paginate by physical index and never return the private prefix', async t => {
  const protocol = new ScriptProtocol({ answer: content => `answer:${content}` });
  const { session } = start(t, protocol);
  await (await session.submit('r1', 'hello')).wait();
  await (await session.submit('r2', 'again')).wait();
  const all = session.messages();
  assert.deepEqual(all.messages.map(item => [item.index, item.role, item.content]), [
    [1, 'user', 'hello'],
    [2, 'assistant', 'answer:hello'],
    [3, 'user', 'again'],
    [4, 'assistant', 'answer:again'],
  ]);
  assert.equal(all.nextCursor, null);
  assert.deepEqual(all.messages.map(item => item.requestId), ['r1', 'r1', 'r2', 'r2']);
  const head = session.messages({ limit: 3 });
  assert.deepEqual(head.messages.map(item => item.index), [1, 2, 3]);
  assert.equal(typeof head.nextCursor, 'string');
  const tail = session.messages({ limit: 3, cursor: head.nextCursor ?? '' });
  assert.deepEqual(tail.messages.map(item => item.index), [4]);
  assert.equal(tail.nextCursor, null);
  assert.throws(() => session.messages({ limit: 0 }), (error: unknown) => isCode(error, 'invalid-input'));
  assert.throws(() => session.messages({ cursor: '' }), (error: unknown) => isCode(error, 'invalid-cursor'));
  assert.throws(() => session.messages({ cursor: '9' }), (error: unknown) => isCode(error, 'invalid-cursor'));
});

test('cancel stops the active turn and discards the queued inputs in one batch', async t => {
  const protocol = new PendingProtocol({ swallowCancel: true });
  const { dataDir, session } = start(t, protocol);
  const first = await session.submit('r1', 'hello');
  await protocol.started.promise;
  const second = await session.submit('r2', 'again');
  assert.deepEqual(await session.cancel(), { status: 'cancelled' });
  assert.deepEqual(await first.wait(), { status: 'cancelled' });
  assert.deepEqual(await second.wait(), { status: 'discarded', code: 'cancelled' });
  assert.equal(protocol.calls, 1);
  assert.equal(session.view().status, 'cancelled');
  const lines = journalLines(dataDir, session);
  assert.equal(turnOf(lines, 'r1').status, 'cancelled');
  assert.equal((values(lines, 'input:r2').at(-1) as Record<string, unknown>).status, 'discarded');
  // The attempt was registered as pending before dispatch; the abandoned
  // stream that ignored cancellation ends as stop-unknown.
  const attempts = entries(lines, 'attempt:');
  assert.deepEqual(attempts.map(change => change.value.status), ['pending', 'failed']);
  assert.deepEqual(attempts.at(-1)?.value.error, { code: 'stop-unknown' });
  protocol.release();
  await new Promise(resolve => setTimeout(resolve, 25));
  assert.deepEqual(await first.wait(), { status: 'cancelled' });
  assert.equal(turnOf(journalLines(dataDir, session), 'r1').status, 'cancelled');
  const third = await session.submit('r3', 'next');
  assert.deepEqual(await third.wait(), { status: 'completed', output: 'late' });
  assert.deepEqual(session.messages().messages.map(item => item.content), ['hello', 'next', 'late']);
});

test('a failed turn discards the queued inputs instead of starting them', async t => {
  const protocol = new ScriptProtocol({ holdFirst: true, fail: new ModelError('model-auth') });
  const { dataDir, session } = start(t, protocol);
  const first = await session.submit('r1', 'hello');
  await protocol.started.promise;
  const second = await session.submit('r2', 'again');
  protocol.release();
  assert.deepEqual(await first.wait(), { status: 'failed', code: 'model-auth', retryable: false });
  assert.deepEqual(await second.wait(), { status: 'discarded', code: 'model-auth' });
  assert.equal(protocol.requests.length, 1);
  assert.equal(session.view().status, 'failed');
  const lines = journalLines(dataDir, session);
  assert.equal(turnOf(lines, 'r1').status, 'failed');
  const attempts = entries(lines, 'attempt:');
  assert.deepEqual(attempts.map(change => change.value.status), ['pending', 'failed']);
  assert.deepEqual(attempts.at(-1)?.value.error, { code: 'model-auth' });
  assert.equal((values(lines, 'input:r2').at(-1) as Record<string, unknown>).reason, 'model-auth');
});

test('restart keeps the conversation history for the next turn', async t => {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-interactive-'));
  const servers = cleanup(t, dataDir);
  const sessionId = randomUUID();
  const first = new ScriptProtocol({ answer: content => `answer:${content}` });
  const server = makeInteractiveServer(dataDir, first);
  servers.push(server);
  const session = server.createSession({ channel: 'chat', sessionId, principal: PRINCIPAL });
  assert.deepEqual(await (await session.submit('r1', 'hello')).wait(), { status: 'completed', output: 'answer:hello' });
  await server.close();
  const second = new ScriptProtocol({ answer: content => `answer:${content}` });
  const reopened = makeInteractiveServer(dataDir, second);
  servers.push(reopened);
  const restored = reopened.createSession({ channel: 'chat', sessionId, principal: PRINCIPAL });
  assert.equal(restored.view().status, 'completed');
  assert.deepEqual(restored.messages().messages.map(item => item.content), ['hello', 'answer:hello']);
  assert.deepEqual(await (await restored.submit('r2', 'again')).wait(), { status: 'completed', output: 'answer:again' });
  const history = second.requests[0].payload.messages;
  assert.deepEqual(history.map(message => message.role), ['system', 'user', 'assistant', 'user']);
  assert.deepEqual(history.slice(1).map(message => message.content), ['hello', 'answer:hello', 'again']);
  assert.equal(first.requests.length, 1);
});

test('recover finalizes the restored turn and discards its queued inputs', async t => {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-interactive-'));
  const servers = cleanup(t, dataDir);
  const sessionId = randomUUID();
  const first = new PendingProtocol();
  const server = makeInteractiveServer(dataDir, first);
  servers.push(server);
  const session = server.createSession({ channel: 'chat', sessionId, principal: PRINCIPAL });
  await session.submit('r1', 'hello');
  await first.started.promise;
  await session.submit('r2', 'again');
  await server.close();
  const second = new ScriptProtocol();
  const reopened = makeInteractiveServer(dataDir, second);
  servers.push(reopened);
  const restored = reopened.createSession({ channel: 'chat', sessionId, principal: PRINCIPAL });
  assert.equal(restored.view().status, 'running');
  const interrupted = await restored.submit('r1', 'hello');
  const queued = await restored.submit('r2', 'again');
  assert.equal(restored.recover(), true);
  assert.deepEqual(await interrupted.wait(), { status: 'failed', code: 'result-unknown' });
  assert.deepEqual(await queued.wait(), { status: 'discarded', code: 'result-unknown' });
  assert.equal(second.requests.length, 0);
  assert.equal(restored.recover(), false);
  assert.equal(restored.view().status, 'failed');
});

test('interactive channel validates its tools declaration and non-interactive history reads', async t => {
  const declaration = { name: 'chat', version: '1', model: 'prov/text', instructions: 'Answer.', tools: 'echo' } as unknown as Parameters<typeof defineInteractiveChannel>[0];
  assert.throws(() => defineInteractiveChannel(declaration), (error: unknown) => isCode(error, 'invalid-channel'));
  assert.deepEqual(defineInteractiveChannel({ name: 'chat', version: '1', model: 'prov/text', instructions: 'Answer.', tools: [] }).tools, []);
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-interactive-'));
  const servers = cleanup(t, dataDir);
  const server = makeServer(dataDir, new ScriptProtocol());
  servers.push(server);
  const generation = server.createSession({ channel: 'gen', sessionId: randomUUID(), principal: PRINCIPAL });
  assert.throws(() => generation.messages(), (error: unknown) => isCode(error, 'unsupported-capability'));
});
