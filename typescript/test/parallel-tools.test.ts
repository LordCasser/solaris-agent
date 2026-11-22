/** S6 public-entry bounded tool groups, durable dispatch, stop and recovery. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync, readdirSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import {
  createAgentServer, defineInteractiveChannel, defineLoopChannel,
  defineTool, defineWorkflowChannel,
} from '../src/index.js';
import type { ToolDefinition, ToolInput } from '../src/definitions/tool.js';
import type { ModelToolCall, ProviderProtocol } from '../src/llm/types.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Authorize, Session } from '../src/session/session.js';
import type { CallRecord } from '../src/core/tool/records.js';
import type { ConversationMessage } from '../src/core/conversation/conversation.js';
import { PRINCIPAL, PROVIDER, ScriptedProtocol } from './fakes.js';

const ARGUMENTS = { type: 'object', properties: { n: { type: 'number' } }, required: ['n'] };
const END = { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] };
type Channel = ReturnType<typeof defineInteractiveChannel | typeof defineWorkflowChannel | typeof defineLoopChannel>;
type Row = { seq: number; changes: { id: string; value: Record<string, unknown> }[] };

function call(n: number, name = 'work', args = JSON.stringify({ n })): ModelToolCall {
  return { id: `provider_${n}`, name, arguments: args };
}

function flow(limit = 2): Channel {
  return defineWorkflowChannel({
    name: 'flow', version: '1', limits: { maxConcurrentTools: limit },
    execute: { configurations: { probe: { model: 'prov/text', instructions: 'Probe.', tools: ['work'], end: END } } },
    initial: content => content,
    advance: async (_progress, ctx) => ctx.finish(await ctx.investigate('probe', 'probe', 'material')),
  });
}

function chat(limit?: number, extra: { timeoutMs?: number; maxToolCalls?: number } = {}): Channel {
  return defineInteractiveChannel({
    name: 'chat', version: '1', model: 'prov/text', instructions: 'Use tools.', tools: ['work'],
    limits: { ...(limit === undefined ? {} : { maxConcurrentTools: limit }), ...extra },
  });
}

class Workspace {
  readonly dataDir = mkdtempSync(join(tmpdir(), 'solaris-parallel-'));
  readonly servers: AgentServer[] = [];

  constructor(t: TestContext) {
    t.after(async () => {
      for (const server of this.servers) await server.close();
      rmSync(this.dataDir, { recursive: true, force: true });
    });
  }

  open(protocol: ProviderProtocol, channel: Channel, tools: readonly ToolDefinition[], authorize: Authorize = () => true, sessionId: string = randomUUID()): { server: AgentServer; session: Session } {
    const server = createAgentServer({ dataDir: this.dataDir, channels: [channel], providers: [PROVIDER], registeredTools: tools, authorize, resolveCredential: () => 'secret', protocol }) as AgentServer;
    this.servers.push(server);
    return { server, session: server.createSession({ channel: channel.name, sessionId, principal: PRINCIPAL }) };
  }
}

function work(execute: (args: { n: number }) => unknown | Promise<unknown>, extra: Partial<Omit<ToolInput<{ n: number }, unknown>, 'execute'>> = {}): ToolDefinition {
  return defineTool({ name: 'work', description: 'Independent work.', parameters: ARGUMENTS, execute, ...extra });
}

function calls(session: Session): CallRecord[] {
  return [...session.journal.records.entries()].filter(([id]) => id.startsWith('call:')).map(([, value]) => value as CallRecord);
}

function messages(session: Session): ConversationMessage[] {
  return [...session.journal.records.entries()].filter(([id]) => id.startsWith('message:')).map(([, value]) => value as ConversationMessage);
}

function rows(session: Session): Row[] {
  return readFileSync(session.journal.path, 'utf8').trimEnd().split('\n').map(line => JSON.parse(line) as Row);
}

async function bounded<T>(promise: Promise<T>, message = 'operation timed out'): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    // 10s wait budget: node --test runs this suite with internal parallelism,
    // and a 150ms deadline case must not fail on scheduler lag, only on behavior.
    return await Promise.race([promise, new Promise<never>((_resolve, reject) => { timer = setTimeout(() => reject(new Error(message)), 10_000); })]);
  } finally {
    clearTimeout(timer);
  }
}

async function until(predicate: () => boolean): Promise<void> {
  const deadline = Date.now() + 10_000;
  while (!predicate()) {
    if (Date.now() >= deadline) throw new Error('expected committed state was not reached');
    await delay(2);
  }
}

function assertPairs(session: Session, names: readonly string[]): void {
  const history = messages(session);
  const declared = history.flatMap(message => message.toolCalls ?? []);
  const receipts = history.filter(message => message.role === 'tool');
  assert.deepEqual(declared.map(entry => entry.name), names);
  assert.deepEqual(receipts.map(receipt => receipt.callRef), declared.map(entry => entry.callRef));
  assert.equal(new Set(receipts.map(receipt => receipt.callRef)).size, declared.length);
}

test('workflow N=2 overlaps five tools in fixed groups and pairs reverse completions in model order', async t => {
  const gates = Array.from({ length: 5 }, () => Promise.withResolvers<void>());
  const started: number[] = [];
  const finished: number[] = [];
  let active = 0;
  let peak = 0;
  let session: Session;
  const tool = work(async ({ n }) => {
    const paired = messages(session).filter(message => message.role === 'tool').length;
    assert.equal(paired, Math.floor(n / 2) * 2, 'a later group starts only after the preceding group paired');
    const current = calls(session).slice(Math.floor(n / 2) * 2, Math.floor(n / 2) * 2 + 2);
    assert.ok(current.every(record => record.status === 'running' && record.dispatchStarted === true));
    started.push(n);
    peak = Math.max(peak, ++active);
    await gates[n].promise;
    active -= 1;
    finished.push(n);
    return { n };
  });
  const protocol = new ScriptedProtocol([{ toolCalls: [0, 1, 2, 3, 4].map(n => call(n)) }, { toolCalls: [call(9, 'end', '{"answer":"done"}')] }]);
  ({ session } = new Workspace(t).open(protocol, flow(), [tool]));
  const submission = await session.submit('r1', 'question');
  await until(() => started.length === 2);
  assert.deepEqual(calls(session).map(record => record.dispatchStarted), [true, true, false, false, false]);
  const declaration = rows(session).find(row => row.changes.some(change => Array.isArray(change.value.toolCalls)));
  assert.equal(declaration?.changes.filter(change => change.id.startsWith('call:') && change.value.dispatchStarted === false).length, 5);
  gates[1].resolve();
  await until(() => finished.includes(1));
  assert.deepEqual(started, [0, 1]);
  assert.equal(messages(session).filter(message => message.role === 'tool').length, 0);
  gates[0].resolve();
  await until(() => started.length === 4);
  gates[3].resolve();
  await until(() => finished.includes(3));
  assert.deepEqual(started, [0, 1, 2, 3]);
  gates[2].resolve();
  await until(() => started.length === 5);
  gates[4].resolve();
  assert.deepEqual(await bounded(submission.wait()), { status: 'completed', output: { answer: 'done' } });
  assert.equal(peak, 2);
  assert.deepEqual(finished, [1, 0, 3, 2, 4]);
  assert.equal(protocol.calls, 2);
  assertPairs(session, ['work', 'work', 'work', 'work', 'work', 'end']);
  assert.deepEqual(protocol.requests[1].payload.messages.filter(message => message.role === 'tool').map(message => JSON.parse(message.content) as unknown), [0, 1, 2, 3, 4].map(n => ({ n })));
});

test('interactive omission and explicit one stay serial: safe marks entry, unsafe marks the dispatch', async t => {
  for (const limit of [undefined, 1]) {
    for (const replay of ['safe', 'unsafe'] as const) {
      const gate = Promise.withResolvers<void>();
      const started: number[] = [];
      const tool = work(async ({ n }) => {
        started.push(n);
        if (n === 0) await gate.promise;
        return { n };
      }, { replay });
      const protocol = new ScriptedProtocol([{ toolCalls: [call(0), call(1)] }, { text: 'done' }]);
      const { session } = new Workspace(t).open(protocol, chat(limit), [tool]);
      const submission = await session.submit('r1', 'question');
      await until(() => started.length === 1);
      assert.deepEqual(started, [0]);
      assert.equal(calls(session).length, 2, 'entry commits the call and its unentered sibling');
      assert.equal(calls(session)[0].status, 'running');
      assert.equal(calls(session)[0].dispatchStarted, undefined);
      assert.deepEqual(calls(session)[0].prepared, { n: 0 });
      assert.equal(messages(session).flatMap(message => message.toolCalls ?? []).length, 2);
      if (replay === 'safe') {
        assert.equal(calls(session)[1].dispatchStarted, false);
        assert.equal(calls(session)[1].prepared, null);
      }
      gate.resolve();
      assert.equal((await bounded(submission.wait())).status, 'completed');
      assert.deepEqual(started, [0, 1]);
      assertPairs(session, ['work', 'work']);
      if (replay === 'safe') {
        const commit = rows(session).find(row => row.changes.some(change => Array.isArray(change.value.toolCalls)));
        const marked = commit?.changes.filter(change => change.id.startsWith('call:'));
        assert.equal(marked?.length, 2);
        assert.equal(marked?.[0].value.status, 'running');
        assert.equal(marked?.[1].value.dispatchStarted, false);
        assert.equal(commit?.changes.filter(change => change.value.role === 'tool').length, 0, 'receipts are not in the entry commit');
      }
    }
  }
});

test('interactive preparations authorize the same prepared objects and sources while ordinary failures keep all positions', async t => {
  const authorized: unknown[] = [];
  const executed: unknown[] = [];
  const tool = work(args => {
    executed.push(args);
    if (args.n === 11) throw new Error('ordinary failure');
    return args;
  }, { parse: value => ({ n: (value as { n: number }).n + 10 }), sources: ['source:work'], replay: 'safe' });
  const protocol = new ScriptedProtocol([
    { toolCalls: [call(0), call(1), call(2), call(3, 'work', '{"n":"invalid"}'), call(4, 'missing')] },
    { text: 'done' },
  ]);
  const { session } = new Workspace(t).open(protocol, chat(2), [tool], request => {
    if (request.action === 'execute' && request.tool?.name === 'work') {
      assert.deepEqual(request.sources, ['source:work']);
      authorized.push(request.tool.arguments);
      return (request.tool.arguments as { n: number }).n !== 12;
    }
    return true;
  });
  assert.equal((await bounded((await session.submit('r1', 'question')).wait())).status, 'completed');
  assert.deepEqual(executed, [{ n: 10 }, { n: 11 }]);
  assert.strictEqual(executed[0], authorized[0]);
  assert.strictEqual(executed[1], authorized[1]);
  assert.deepEqual(calls(session).map(record => [record.status, record.error?.code]), [
    ['succeeded', undefined], ['failed', 'tool-error'], ['not-executed', 'forbidden'],
    ['failed', 'invalid-arguments'], ['not-executed', 'tool-not-allowed'],
  ]);
  assert.deepEqual(calls(session).map(record => record.prepared), [{ n: 10 }, { n: 11 }, { n: 12 }, null, null]);
  assertPairs(session, ['work', 'work', 'work', 'work', 'missing']);
});

test('authorization unknown starts none of its group and retains preceding groups and in-memory refusals', async t => {
  const started: number[] = [];
  const tool = work(args => { started.push(args.n); return args; });
  const protocol = new ScriptedProtocol([{ toolCalls: [call(0), call(1), call(2), call(3), call(4), call(5)] }]);
  const { session } = new Workspace(t).open(protocol, chat(3), [tool], request => {
    if (request.action !== 'execute' || request.tool?.name !== 'work') return true;
    const n = (request.tool.arguments as { n: number }).n;
    return n === 3 ? false : n === 5 ? null : true;
  });
  assert.deepEqual(await bounded((await session.submit('r1', 'question')).wait()), { status: 'blocked', code: 'authorization-unavailable' });
  assert.deepEqual(started, [0, 1, 2]);
  assert.deepEqual(calls(session).map(record => [record.status, record.error?.code]), [
    ['succeeded', undefined], ['succeeded', undefined], ['succeeded', undefined],
    ['not-executed', 'forbidden'], ['not-executed', 'authorization-unavailable'], ['not-executed', 'authorization-unavailable'],
  ]);
  assert.equal(protocol.calls, 1);
  assertPairs(session, Array(6).fill('work') as string[]);
});

test('invalid arguments remain ahead of an unknown authorization and later groups never execute', async t => {
  const started: number[] = [];
  const protocol = new ScriptedProtocol([{ toolCalls: [call(0, 'work', '{'), call(1), call(2), call(3)] }]);
  const { session } = new Workspace(t).open(protocol, chat(2), [work(args => { started.push(args.n); return args; })], request => {
    return request.action === 'execute' && request.tool?.name === 'work' ? null : true;
  });
  assert.deepEqual(await bounded((await session.submit('r1', 'question')).wait()), { status: 'blocked', code: 'authorization-unavailable' });
  assert.deepEqual(started, []);
  assert.deepEqual(calls(session).map(record => record.error?.code), ['invalid-arguments', 'authorization-unavailable', 'authorization-unavailable', 'authorization-unavailable']);
  assertPairs(session, Array(4).fill('work') as string[]);
});

test('authorization callback cancel wins before dispatch even when it returns unknown', async t => {
  let session: Session;
  let cancellation: Promise<unknown> | undefined;
  const started: number[] = [];
  const protocol = new ScriptedProtocol([{ toolCalls: [call(0), call(1), call(2)] }]);
  ({ session } = new Workspace(t).open(protocol, chat(2), [work(args => { started.push(args.n); return args; })], request => {
    if (request.action === 'execute' && request.tool?.name === 'work') {
      cancellation = session.cancel();
      return null;
    }
    return true;
  }));
  const submission = await session.submit('r1', 'question');
  assert.equal((await bounded(submission.wait())).status, 'cancelled');
  if (cancellation !== undefined) await bounded(cancellation);
  await bounded(session.whenIdle());
  assert.deepEqual(started, []);
  assert.deepEqual(calls(session).map(record => [record.status, record.error?.code]), Array.from({ length: 3 }, () => ['not-executed', 'cancelled']));
  assertPairs(session, ['work', 'work', 'work']);
});

test('synchronous first execute cancel prevents starting already-marked siblings or later groups', async t => {
  let session: Session;
  let cancellation: Promise<unknown> | undefined;
  const started: number[] = [];
  const protocol = new ScriptedProtocol([{ toolCalls: [call(0), call(1), call(2)] }]);
  ({ session } = new Workspace(t).open(protocol, chat(2), [work(args => {
    started.push(args.n);
    cancellation = session.cancel();
    return args;
  })]));
  const submission = await session.submit('r1', 'question');
  assert.equal((await bounded(submission.wait())).status, 'cancelled');
  if (cancellation !== undefined) await bounded(cancellation);
  await bounded(session.whenIdle());
  assert.deepEqual(started, [0]);
  assert.deepEqual(calls(session).map(record => record.status), ['failed', 'failed', 'not-executed']);
  assert.equal(protocol.calls, 1);
  assertPairs(session, ['work', 'work', 'work']);
});

test('cancel while two tools ignore cancellation pairs once and discards their late results', async t => {
  const gate = Promise.withResolvers<void>();
  const started: number[] = [];
  const protocol = new ScriptedProtocol([{ toolCalls: [call(0), call(1), call(2), call(3)] }]);
  const { session } = new Workspace(t).open(protocol, chat(2), [work(async args => { started.push(args.n); await gate.promise; return args; })]);
  const submission = await session.submit('r1', 'question');
  await until(() => started.length === 2);
  await bounded(session.cancel());
  await bounded(session.whenIdle());
  assert.equal((await submission.wait()).status, 'cancelled');
  assert.deepEqual(calls(session).map(record => record.status), ['failed', 'failed', 'not-executed', 'not-executed']);
  const saved = readFileSync(session.journal.path, 'utf8');
  gate.resolve();
  await delay(10);
  assert.equal(readFileSync(session.journal.path, 'utf8'), saved);
  assert.deepEqual(started, [0, 1]);
  assert.equal(protocol.calls, 1);
  assertPairs(session, ['work', 'work', 'work', 'work']);
});

test('cancel before the second group preserves the first paired results and never starts the next group', async t => {
  let session: Session;
  let cancellation: Promise<unknown> | undefined;
  const started: number[] = [];
  const protocol = new ScriptedProtocol([{ toolCalls: [call(0), call(1), call(2), call(3)] }]);
  ({ session } = new Workspace(t).open(protocol, chat(2), [work(args => { started.push(args.n); return args; })], request => {
    if (request.action === 'execute' && request.tool?.name === 'work' && (request.tool.arguments as { n: number }).n === 2) {
      assert.equal(messages(session).filter(message => message.role === 'tool').length, 2);
      cancellation = session.cancel();
    }
    return true;
  }));
  const submission = await session.submit('r1', 'question');
  assert.equal((await bounded(submission.wait())).status, 'cancelled');
  if (cancellation !== undefined) await bounded(cancellation);
  assert.deepEqual(started, [0, 1]);
  assert.deepEqual(calls(session).map(record => record.status), ['succeeded', 'succeeded', 'not-executed', 'not-executed']);
  assert.equal(protocol.calls, 1);
  assertPairs(session, ['work', 'work', 'work', 'work']);
});

test('cancel after external results but before pairing prevents adopting projected late results', async t => {
  let session: Session;
  let cancellation: Promise<unknown> | undefined;
  const started: number[] = [];
  const protocol = new ScriptedProtocol([{ toolCalls: [call(0), call(1), call(2)] }]);
  const tool = work(args => { started.push(args.n); return args; }, { toModel: value => {
    if ((value as { n: number }).n === 0) cancellation = session.cancel();
    return JSON.stringify(value);
  } });
  ({ session } = new Workspace(t).open(protocol, chat(2), [tool]));
  const submission = await session.submit('r1', 'question');
  assert.equal((await bounded(submission.wait())).status, 'cancelled');
  if (cancellation !== undefined) await bounded(cancellation);
  await bounded(session.whenIdle());
  assert.deepEqual(started, [0, 1]);
  assert.deepEqual(calls(session).map(record => record.status), ['failed', 'failed', 'not-executed']);
  assert.ok(calls(session).every(record => record.evidence === undefined));
  assert.equal(protocol.calls, 1);
  assertPairs(session, ['work', 'work', 'work']);
});

test('workflow close keeps its original dispatch checkpoint without a delegation port', async t => {
  const gate = Promise.withResolvers<void>();
  const started: number[] = [];
  const workspace = new Workspace(t);
  const tool = work(async args => { started.push(args.n); await gate.promise; return args; });
  const protocol = new ScriptedProtocol([{ toolCalls: [call(0), call(1), call(2)] }]);
  const { server, session } = workspace.open(protocol, flow(), [tool]);
  const submission = await session.submit('r1', 'question');
  await until(() => started.length === 2);
  const checkpoint = readFileSync(session.journal.path, 'utf8');
  await bounded(server.close());
  assert.deepEqual(await bounded(submission.wait()), { status: 'failed', code: 'stop-unknown' });
  assert.equal(readFileSync(session.journal.path, 'utf8'), checkpoint);
  const coldProtocol = new ScriptedProtocol([]);
  const cold = workspace.open(coldProtocol, flow(), [tool], () => true, session.sessionId).session;
  assert.deepEqual(calls(cold).map(record => record.dispatchStarted), [true, true, false]);
  assert.equal(coldProtocol.calls, 0);
  gate.resolve();
  await delay(10);
  assert.equal(readFileSync(cold.journal.path, 'utf8'), checkpoint);
  assert.deepEqual(started, [0, 1]);
});

test('original deadline timer ends concurrent waits with failed deadline and leaves later calls unexecuted', async t => {
  const gate = Promise.withResolvers<void>();
  const started: number[] = [];
  const protocol = new ScriptedProtocol([{ toolCalls: [call(0), call(1), call(2)] }]);
  // 2s deadline: the two gated tools must start first; under full-suite load the
  // model round plus dispatch can exceed 150ms, and the deadline semantics it
  // asserts are identical for any value that fires while the tools are gated.
  const { session } = new Workspace(t).open(protocol, chat(2, { timeoutMs: 2000 }), [work(async args => { started.push(args.n); await gate.promise; return args; })]);
  const submission = await session.submit('r1', 'question');
  await until(() => started.length === 2);
  assert.deepEqual(await bounded(submission.wait()), { status: 'failed', code: 'deadline' });
  await bounded(session.whenIdle());
  assert.deepEqual(calls(session).map(record => [record.status, record.error?.code]), [['failed', 'deadline'], ['failed', 'deadline'], ['not-executed', 'deadline']]);
  assert.equal(protocol.calls, 1);
  const saved = readFileSync(session.journal.path, 'utf8');
  gate.resolve();
  await delay(10);
  assert.equal(readFileSync(session.journal.path, 'utf8'), saved);
});

test('parallel large arguments keep one artifact copy per original form and execute the authorized prepared objects', async t => {
  const blob = 'large-content-'.repeat(40000);
  const raw = JSON.stringify({ n: 7, blob });
  const gate = Promise.withResolvers<void>();
  const executed: unknown[] = [];
  const authorized: unknown[] = [];
  const tool = work(async args => { executed.push(args); await gate.promise; return { n: args.n }; }, {
    parse: value => ({ ...(value as { n: number; blob: string }), n: 8 }), sources: ['source:large'],
  });
  const protocol = new ScriptedProtocol([{ toolCalls: [call(0, 'work', raw), call(1, 'work', raw)] }, { text: 'done' }]);
  const { session } = new Workspace(t).open(protocol, chat(2), [tool], request => {
    if (request.action === 'execute' && request.tool?.name === 'work') {
      assert.deepEqual(request.sources, ['source:large']);
      authorized.push(request.tool.arguments);
    }
    return true;
  });
  const submission = await session.submit('r1', 'question');
  await until(() => executed.length === 2);
  assert.strictEqual(executed[0], authorized[0]);
  assert.strictEqual(executed[1], authorized[1]);
  assert.deepEqual(executed[0], { n: 8, blob });
  assert.ok(calls(session).every(record => record.rawArguments.includes('argumentsRef') && (record.prepared as { preparedRef?: string }).preparedRef !== undefined));
  gate.resolve();
  assert.equal((await bounded(submission.wait())).status, 'completed');
  const text = readFileSync(session.journal.path, 'utf8');
  assert.equal(text.includes(blob), false);
  assert.ok(text.trimEnd().split('\n').every(line => Buffer.byteLength(line, 'utf8') + 1 <= 1024 * 1024));
  const directory = join(session.journal.path.slice(0, -'.jsonl'.length), 'artifacts');
  const contents = readdirSync(directory).map(file => JSON.parse(readFileSync(join(directory, file), 'utf8')) as unknown);
  assert.equal(contents.filter(value => typeof value === 'string' && value === raw).length, 1);
  assert.equal(contents.filter(value => typeof value === 'object' && value !== null && (value as { blob?: string }).blob === blob).length, 1);
  assertPairs(session, ['work', 'work']);
});

test('a parse-amplified oversized position stays invalid without consuming its group sibling execution', async t => {
  const started: number[] = [];
  const authorized: number[] = [];
  const tool = work(args => { started.push(args.n); return args; }, { parse: value => {
    const args = value as { n: number };
    return args.n === 0 ? { ...args, blob: 'x'.repeat(1024 * 1024 + 1) } : args;
  } });
  const protocol = new ScriptedProtocol([{ toolCalls: [call(0), call(1)] }, { text: 'done' }]);
  const { session } = new Workspace(t).open(protocol, chat(2), [tool], request => {
    if (request.action === 'execute' && request.tool?.name === 'work') authorized.push((request.tool.arguments as { n: number }).n);
    return true;
  });
  assert.equal((await bounded((await session.submit('r1', 'question')).wait())).status, 'completed');
  assert.deepEqual(authorized, [1]);
  assert.deepEqual(started, [1]);
  assert.deepEqual(calls(session).map(record => [record.status, record.error?.code]), [['not-executed', 'tool-arguments-too-large'], ['succeeded', undefined]]);
  assertPairs(session, ['work', 'work']);
});

test('real dispatch append size rejection starts no new external action and pairs the never-dispatched positions', async t => {
  const wide: Record<string, string> = {};
  for (let index = 0; index < 4000; index += 1) wide[`field${index}`] = 'x';
  assert.ok(Buffer.byteLength(JSON.stringify(wide)) < 65536, 'prepared remains inline per call');
  const width = 20;
  for (const preceding of [0, width]) {
    const started: number[] = [];
    const tool = work(args => { started.push(args.n); return args; }, { parse: value => {
      const args = value as { n: number };
      return args.n < preceding ? args : { ...args, ...wide };
    } });
    const protocol = new ScriptedProtocol([{ toolCalls: Array.from({ length: preceding + width }, (_unused, n) => call(n)) }]);
    const { session } = new Workspace(t).open(protocol, chat(width), [tool]);
    const result = await bounded((await session.submit('r1', 'question')).wait());
    assert.deepEqual(result, { status: 'failed', code: 'record-too-large' });
    assert.deepEqual(started, Array.from({ length: preceding }, (_unused, n) => n));
    assert.equal(calls(session).length, preceding + width);
    assert.ok(calls(session).slice(0, preceding).every(record => record.status === 'succeeded'));
    assert.ok(calls(session).slice(preceding).every(record => record.status === 'not-executed' && record.error?.code === 'record-too-large'));
    assert.equal(rows(session).flatMap(row => row.changes).filter(change => change.value.dispatchStarted === true).length, preceding);
    assertPairs(session, Array(preceding + width).fill('work') as string[]);
  }
});

test('close keeps true and false unsafe markers cold-readable and recover closes without repeating external actions', async t => {
  const workspace = new Workspace(t);
  const gate = Promise.withResolvers<void>();
  const started: number[] = [];
  const tool = work(async args => { started.push(args.n); await gate.promise; return args; }, { replay: 'unsafe' });
  const protocol = new ScriptedProtocol([{ toolCalls: [call(0), call(1), call(2), call(3)] }]);
  const { server, session } = workspace.open(protocol, chat(2), [tool]);
  const submission = await session.submit('r1', 'question');
  await until(() => started.length === 2);
  const checkpoint = readFileSync(session.journal.path, 'utf8');
  await bounded(server.close());
  assert.deepEqual(await bounded(submission.wait()), { status: 'failed', code: 'stop-unknown' });
  assert.equal(readFileSync(session.journal.path, 'utf8'), checkpoint, 'close preserves the original resumable dispatch checkpoint');
  const reopenedProtocol = new ScriptedProtocol([]);
  const reopened = workspace.open(reopenedProtocol, chat(2), [tool], () => true, session.sessionId).session;
  assert.deepEqual(calls(reopened).map(record => record.dispatchStarted), [true, true, false, false]);
  assert.equal(readFileSync(reopened.journal.path, 'utf8'), checkpoint, 'cold loading is read-only');
  assert.equal(reopenedProtocol.calls, 0);
  reopened.recover();
  const restored = await reopened.submit('r1', 'ignored');
  assert.deepEqual(await bounded(restored.wait()), { status: 'failed', code: 'result-unknown' });
  assert.deepEqual(calls(reopened).map(record => [record.status, record.error?.code]), [
    ['failed', 'result-unknown'], ['failed', 'result-unknown'], ['not-executed', 'result-unknown'], ['not-executed', 'result-unknown'],
  ]);
  assertPairs(reopened, ['work', 'work', 'work', 'work']);
  const recovered = readFileSync(reopened.journal.path, 'utf8');
  gate.resolve();
  await delay(10);
  reopened.recover();
  assert.equal(readFileSync(reopened.journal.path, 'utf8'), recovered);
  assert.deepEqual(started, [0, 1]);
  assert.equal(reopenedProtocol.calls, 0);
});

test('read_artifact is a barrier with prior receipts durable before read and following tools', async t => {
  const { refFor } = await import('../src/core/tool/evidence.js');
  const output = { blob: 'x'.repeat(9000) };
  const artifactRef = refFor(output);
  const stages: string[] = [];
  let session: Session;
  const firstGate = Promise.withResolvers<void>();
  const protocol = new ScriptedProtocol([
    { toolCalls: [call(0), call(1), call(2, 'read_artifact', JSON.stringify({ artifactRef, offset: 0, limit: 8192 })), call(3), call(4)] },
    { text: 'done' },
  ]);
  const tool = work(async args => {
    stages.push(`start:${args.n}`);
    if (args.n < 2) await firstGate.promise;
    if (args.n > 2) assert.equal(messages(session).filter(message => message.role === 'tool').length, 3);
    return args.n === 0 ? output : args;
  }, { sources: ['source:blob'] });
  ({ session } = new Workspace(t).open(protocol, chat(2), [tool], request => {
    if (request.action === 'read' && request.tool?.name === 'read_artifact' && calls(session).some(record => record.name === 'read_artifact' && record.status === 'running')) {
      assert.equal(messages(session).filter(message => message.role === 'tool').length, 2);
      assert.deepEqual(request.sources, ['source:blob']);
      stages.push('read');
    }
    return true;
  }));
  const submission = await session.submit('r1', 'question');
  await until(() => stages.length === 2);
  assert.deepEqual(stages, ['start:0', 'start:1']);
  firstGate.resolve();
  assert.equal((await bounded(submission.wait())).status, 'completed');
  assert.deepEqual(stages.slice(0, 5), ['start:0', 'start:1', 'read', 'start:3', 'start:4']);
  const readCall = calls(session).find(record => record.name === 'read_artifact');
  assert.equal(readCall?.status, 'succeeded');
  const start = rows(session).find(row => row.changes.some(change => change.id === `call:${readCall?.callRef}` && change.value.dispatchStarted === true));
  assert.equal(start?.changes.filter(change => change.id.startsWith('call:')).length, 1, 'system dispatch changes only its own marker');
  assertPairs(session, ['work', 'work', 'read_artifact', 'work', 'work']);
});

test('every reserved conversation name stays a separate barrier even without delegation', async t => {
  const stages: number[] = [];
  let session: Session;
  const names = ['conversation_create', 'conversation_observe', 'conversation_cancel', 'conversation_message'];
  const batch = names.flatMap((name, index) => [call(index * 2), call(index * 2 + 1, name, '{}')]);
  batch.push(call(8));
  const protocol = new ScriptedProtocol([{ toolCalls: batch }, { text: 'done' }]);
  ({ session } = new Workspace(t).open(protocol, chat(2), [work(args => {
    stages.push(args.n);
    assert.equal(messages(session).filter(message => message.role === 'tool').length, args.n);
    return args;
  })]));
  assert.equal((await bounded((await session.submit('r1', 'question')).wait())).status, 'completed');
  assert.deepEqual(stages, [0, 2, 4, 6, 8]);
  assert.deepEqual(calls(session).filter(record => record.name !== 'work').map(record => record.error?.code), Array(4).fill('tool-not-allowed'));
  assertPairs(session, batch.map(entry => entry.name));
});

test('delegated child inherits the channel limit and admitted observe remains a barrier with untouched siblings', async t => {
  const gates = [Promise.withResolvers<void>(), Promise.withResolvers<void>()];
  const started: number[] = [];
  let session: Session;
  const childProtocol = new ScriptedProtocol([{ toolCalls: [call(20), call(21)] }, { toolCalls: [call(22, 'end', '{"answer":"child"}')] }]);
  const mainProtocol = new ScriptedProtocol([
    { toolCalls: [call(10, 'conversation_create', '{"key":"child","target":"probe"}'), call(11, 'conversation_observe', '{"wait":true}'), call(0), call(1)] },
    { text: 'done' },
  ]);
  const protocol: ProviderProtocol = {
    stream(request) {
      return request.payload.messages[0].content.includes('S6_CHILD') ? childProtocol.stream(request) : mainProtocol.stream(request);
    },
  };
  const channel = defineInteractiveChannel({
    name: 'chat', version: '1', model: 'prov/text', instructions: 'S6_PARENT', tools: ['work'], limits: { maxConcurrentTools: 2 },
    delegation: { maxGeneration: 1, maxChildren: 2, targets: { probe: { model: 'prov/text', instructions: 'S6_CHILD', tools: ['work'], end: END } } },
  });
  ({ session } = new Workspace(t).open(protocol, channel, [work(async args => {
    started.push(args.n);
    if (args.n >= 20) await gates[args.n - 20].promise;
    else assert.ok([...session.journal.records.entries()].some(([id, value]) => id.startsWith('conversation:child:') && (value as { status: string }).status === 'completed'));
    return args;
  })]));
  const submission = await session.submit('r1', 'question');
  await until(() => started.length === 2 && calls(session).some(record => record.name === 'conversation_observe' && (record.prepared as { wait?: boolean } | null)?.wait === true));
  assert.deepEqual(started, [20, 21]);
  const waiting = calls(session).find(record => record.name === 'conversation_observe');
  assert.equal(waiting?.status, 'running');
  assert.notEqual(waiting?.dispatchStarted, false, 'system admission must replace its undeclared-dispatch marker');
  assert.deepEqual(calls(session).filter(record => record.name === 'work' && [0, 1].includes((JSON.parse(record.rawArguments) as { n: number }).n)).map(record => record.dispatchStarted), [false, false]);
  gates[1].resolve();
  await delay(5);
  assert.deepEqual(started, [20, 21]);
  gates[0].resolve();
  assert.equal((await bounded(submission.wait())).status, 'completed');
  assert.deepEqual(started, [20, 21, 0, 1]);
  assert.equal(childProtocol.calls, 2);
  assert.equal(mainProtocol.calls, 2);
  assert.equal(calls(session).find(record => record.name === 'conversation_observe')?.status, 'succeeded');
  for (const scope of ['message:', ...[...session.journal.records.entries()].filter(([id]) => id.startsWith('conversation:child:')).map(([, value]) => `message:${(value as { conversationId: string }).conversationId}:`)]) {
    const history = [...session.journal.records.entries()].filter(([id]) => id.startsWith(scope) && /^\d+$/.test(id.slice(scope.length))).map(([, value]) => value as ConversationMessage);
    assert.deepEqual(history.filter(message => message.role === 'tool').map(message => message.callRef), history.flatMap(message => message.toolCalls ?? []).map(entry => entry.callRef));
  }
});

test('an admitted system wait resumes its original call after cold reopen and closes false siblings without dispatch', async t => {
  const workspace = new Workspace(t);
  const gate = Promise.withResolvers<void>();
  const started: number[] = [];
  const tool = work(async args => { started.push(args.n); if (args.n >= 20) await gate.promise; return args; });
  const childProtocol = new ScriptedProtocol([{ toolCalls: [call(20), call(21), call(22)] }]);
  const mainProtocol = new ScriptedProtocol([{ toolCalls: [
    call(9), call(10, 'conversation_create', '{"key":"child","target":"probe"}'),
    call(11, 'conversation_observe', '{"wait":true}'), call(0),
  ] }]);
  const protocol: ProviderProtocol = { stream: request => request.payload.messages[0].content.includes('S6_CHILD') ? childProtocol.stream(request) : mainProtocol.stream(request) };
  const channel = defineInteractiveChannel({
    name: 'chat', version: '1', model: 'prov/text', instructions: 'S6_PARENT', tools: ['work'], limits: { maxConcurrentTools: 2 },
    delegation: { maxGeneration: 1, maxChildren: 2, targets: { probe: { model: 'prov/text', instructions: 'S6_CHILD', tools: ['work'], end: END } } },
  });
  const { server, session } = workspace.open(protocol, channel, [tool]);
  await session.submit('r1', 'question');
  await until(() => started.length === 3 && calls(session).some(record => record.name === 'conversation_observe' && (record.prepared as { wait?: boolean } | null)?.wait === true));
  const original = calls(session).find(record => record.name === 'conversation_observe') as CallRecord;
  assert.notEqual(original.dispatchStarted, false);
  const checkpoint = readFileSync(session.journal.path, 'utf8');
  await bounded(server.close());
  assert.equal(readFileSync(session.journal.path, 'utf8'), checkpoint);
  const resumedProtocol = new ScriptedProtocol([{ text: 'resumed' }]);
  const checkedResume: ProviderProtocol = { stream(request) {
    const declared = request.payload.messages.flatMap(message => message.role === 'assistant' ? message.toolCalls ?? [] : []);
    const paired = request.payload.messages.flatMap(message => message.role === 'tool' ? [message.callId] : []);
    assert.deepEqual(paired, declared.map(entry => entry.id), 'the original batch must be fully paired before the resumed model');
    return resumedProtocol.stream(request);
  } };
  const resumed = workspace.open(checkedResume, channel, [tool], () => true, session.sessionId).session;
  assert.equal(resumedProtocol.calls, 0);
  resumed.recover();
  assert.equal((await bounded((await resumed.submit('r1', 'ignored')).wait())).status, 'completed');
  assert.equal(calls(resumed).find(record => record.callRef === original.callRef)?.status, 'succeeded');
  assert.equal(calls(resumed).find(record => record.rawArguments === '{"n":0}')?.status, 'not-executed');
  assert.equal(calls(resumed).find(record => record.rawArguments === '{"n":22}')?.status, 'not-executed');
  assert.deepEqual(started, [9, 20, 21]);
  assert.equal(resumedProtocol.calls, 1);
  const recovered = readFileSync(resumed.journal.path, 'utf8');
  gate.resolve();
  await delay(10);
  assert.equal(readFileSync(resumed.journal.path, 'utf8'), recovered);
});

test('recovered admitted wait retains the full original turn tool quota before the next model batch', async t => {
  const workspace = new Workspace(t);
  const gate = Promise.withResolvers<void>();
  const started: number[] = [];
  const tool = work(async args => {
    started.push(args.n);
    if (args.n === 20) await gate.promise;
    return args;
  });
  const childProtocol = new ScriptedProtocol([{ toolCalls: [call(20)] }]);
  const mainProtocol = new ScriptedProtocol([{ toolCalls: [
    call(9), call(10, 'conversation_create', '{"key":"child","target":"probe"}'),
    call(11, 'conversation_observe', '{"wait":true}'), call(0),
  ] }]);
  const protocol: ProviderProtocol = { stream: request => request.payload.messages[0].content.includes('S6_QUOTA_CHILD') ? childProtocol.stream(request) : mainProtocol.stream(request) };
  const channel = defineInteractiveChannel({
    name: 'chat', version: '1', model: 'prov/text', instructions: 'S6_QUOTA_PARENT', tools: ['work'],
    limits: { maxConcurrentTools: 2, maxToolCalls: 4 },
    delegation: { maxGeneration: 1, maxChildren: 2, targets: { probe: { model: 'prov/text', instructions: 'S6_QUOTA_CHILD', tools: ['work'], end: END } } },
  });
  const { server, session } = workspace.open(protocol, channel, [tool]);
  await session.submit('r1', 'question');
  await until(() => started.includes(20) && calls(session).some(record => record.name === 'conversation_observe' && (record.prepared as { wait?: boolean } | null)?.wait === true));
  const turn = [...session.journal.records.entries()].find(([id]) => id.startsWith('turn:'))?.[1] as { turnId: string };
  assert.equal(calls(session).filter(record => record.turnId === turn.turnId).length, 4, 'system and undispatched ordinary positions already consume the original quota');
  const checkpoint = readFileSync(session.journal.path, 'utf8');
  await bounded(server.close());
  const resumedProtocol = new ScriptedProtocol([{ toolCalls: [call(30), call(31)] }, { text: 'unexpected over-budget completion' }]);
  const resumed = workspace.open(resumedProtocol, channel, [tool], () => true, session.sessionId).session;
  assert.equal(resumedProtocol.calls, 0, 'cold reopen does not dispatch');
  assert.equal(readFileSync(resumed.journal.path, 'utf8'), checkpoint);
  resumed.recover();
  assert.deepEqual(await bounded((await resumed.submit('r1', 'ignored')).wait()), { status: 'failed', code: 'tool-limit' });
  assert.deepEqual(started, [9, 20], 'the entire over-budget resumed batch must execute zero new external actions');
  assert.equal(resumedProtocol.calls, 1);
  assert.equal(calls(resumed).filter(record => record.turnId === turn.turnId).length, 4, 'the refused model batch is not admitted or charged twice');
  gate.resolve();
});

test('child batches retain their own committed quota across model rounds', async t => {
  const started: number[] = [];
  const childProtocol = new ScriptedProtocol([
    { toolCalls: [call(20), call(21)] }, { toolCalls: [call(22), call(23)] },
    { toolCalls: [call(24), call(25)] }, { toolCalls: [call(26, 'end', '{"answer":"unexpected"}')] },
  ]);
  const mainProtocol = new ScriptedProtocol([{ toolCalls: [
    call(0, 'conversation_create', '{"key":"child","target":"probe"}'),
    call(1, 'conversation_observe', '{"wait":true}'),
  ] }, { text: 'parent done' }]);
  const protocol: ProviderProtocol = { stream: request => request.payload.messages[0].content.includes('S6_QUOTA_CHILD') ? childProtocol.stream(request) : mainProtocol.stream(request) };
  const channel = defineInteractiveChannel({
    name: 'chat', version: '1', model: 'prov/text', instructions: 'S6_QUOTA_PARENT', tools: ['work'],
    limits: { maxConcurrentTools: 2, maxToolCalls: 4 },
    delegation: { maxGeneration: 1, maxChildren: 2, targets: { probe: { model: 'prov/text', instructions: 'S6_QUOTA_CHILD', tools: ['work'], end: END } } },
  });
  const { session } = new Workspace(t).open(protocol, channel, [work(args => { started.push(args.n); return args; })]);
  assert.equal((await bounded((await session.submit('r1', 'question')).wait())).status, 'completed');
  assert.deepEqual(started, [20, 21, 22, 23], 'two exact-limit groups may run but the next whole batch may not');
  const child = [...session.journal.records.entries()].find(([id]) => id.startsWith('conversation:child:'))?.[1] as { turnId: string; status: string; code: string };
  assert.equal(child.status, 'failed');
  assert.equal(child.code, 'tool-limit');
  assert.equal(calls(session).filter(record => record.turnId === child.turnId).length, 4, 'parent coordination calls do not consume child quota and record replacements do not double charge');
  assert.equal(childProtocol.calls, 3);
});

test('a recovered child admitted wait retains its original quota independently of parent and descendants', async t => {
  const workspace = new Workspace(t);
  const gate = Promise.withResolvers<void>();
  const started: number[] = [];
  const tool = work(async args => { started.push(args.n); if (args.n === 40) await gate.promise; return args; });
  const mainProtocol = new ScriptedProtocol([{ toolCalls: [
    call(0, 'conversation_create', '{"key":"child","target":"probe"}'),
    call(1, 'conversation_observe', '{"wait":true}'),
  ] }]);
  const childProtocol = new ScriptedProtocol([{ toolCalls: [
    call(20), call(21, 'conversation_create', '{"key":"grand","target":"deep"}'),
    call(22, 'conversation_observe', '{"wait":true}'), call(23),
  ] }]);
  const grandProtocol = new ScriptedProtocol([{ toolCalls: [call(40)] }]);
  const protocol: ProviderProtocol = { stream(request) {
    const prefix = request.payload.messages[0].content;
    return prefix.includes('S6_QUOTA_GRAND') ? grandProtocol.stream(request)
      : prefix.includes('S6_QUOTA_CHILD') ? childProtocol.stream(request) : mainProtocol.stream(request);
  } };
  const channel = defineInteractiveChannel({
    name: 'chat', version: '1', model: 'prov/text', instructions: 'S6_QUOTA_PARENT', tools: ['work'],
    limits: { maxConcurrentTools: 2, maxToolCalls: 4 },
    delegation: { maxGeneration: 2, maxChildren: 2, targets: {
      probe: { model: 'prov/text', instructions: 'S6_QUOTA_CHILD', tools: ['work'], end: END },
      deep: { model: 'prov/text', instructions: 'S6_QUOTA_GRAND', tools: ['work'], end: END },
    } },
  });
  const { server, session } = workspace.open(protocol, channel, [tool]);
  await session.submit('r1', 'question');
  await until(() => started.includes(40) && calls(session).filter(record => record.name === 'conversation_observe' && (record.prepared as { wait?: boolean } | null)?.wait === true).length === 2);
  const child = [...session.journal.records.entries()].find(([id, value]) => id.startsWith('conversation:child:') && (value as { target: string }).target === 'probe')?.[1] as { turnId: string };
  assert.equal(calls(session).filter(record => record.turnId === child.turnId).length, 4);
  const checkpoint = readFileSync(session.journal.path, 'utf8');
  await bounded(server.close());
  const resumedChildProtocol = new ScriptedProtocol([{ toolCalls: [call(30), call(31)] }, { toolCalls: [call(32, 'end', '{"answer":"unexpected"}')] }]);
  const resumedMainProtocol = new ScriptedProtocol([{ text: 'parent done' }]);
  const resumedProtocol: ProviderProtocol = { stream: request => request.payload.messages[0].content.includes('S6_QUOTA_CHILD') ? resumedChildProtocol.stream(request) : resumedMainProtocol.stream(request) };
  const resumed = workspace.open(resumedProtocol, channel, [tool], () => true, session.sessionId).session;
  assert.equal(resumedChildProtocol.calls + resumedMainProtocol.calls, 0);
  assert.equal(readFileSync(resumed.journal.path, 'utf8'), checkpoint);
  resumed.recover();
  assert.equal((await bounded((await resumed.submit('r1', 'ignored')).wait())).status, 'completed');
  const closedChild = [...resumed.journal.records.entries()].find(([id, value]) => id.startsWith('conversation:child:') && (value as { target: string }).target === 'probe')?.[1] as { status: string; code: string };
  assert.equal(closedChild.status, 'failed');
  assert.equal(closedChild.code, 'tool-limit');
  assert.deepEqual(started, [20, 40], 'the resumed child must not dispatch an over-budget ordinary batch');
  assert.equal(calls(resumed).filter(record => record.turnId === child.turnId).length, 4);
  assert.equal(resumedChildProtocol.calls, 1);
  assert.equal(resumedMainProtocol.calls, 1);
  gate.resolve();
});

test('loop investigation uses the same bounded consumer and retains the original round deadline', async t => {
  const gates = [Promise.withResolvers<void>(), Promise.withResolvers<void>()];
  const started: number[] = [];
  const protocol = new ScriptedProtocol([{ toolCalls: [call(0), call(1), call(2)] }, { toolCalls: [call(3, 'end', '{"answer":"round"}')] }]);
  const channel = defineLoopChannel({
    name: 'loop', version: '1', intervalMs: 3600000, limits: { maxConcurrentTools: 2, timeoutMs: 1500 },
    execute: { configurations: { probe: { model: 'prov/text', instructions: 'Loop.', tools: ['work'], end: END } } },
    initial: content => content,
    advance: async (_progress, ctx) => ctx.finish(await ctx.investigate('probe', 'probe', 'material')),
  });
  const { session } = new Workspace(t).open(protocol, channel, [work(async args => {
    started.push(args.n);
    if (args.n < 2) await gates[args.n].promise;
    return args;
  })]);
  const submission = await session.submit('r1', 'question');
  await until(() => started.length === 2);
  assert.deepEqual(started, [0, 1]);
  gates[1].resolve();
  await delay(5);
  assert.deepEqual(started, [0, 1]);
  gates[0].resolve();
  assert.deepEqual(await bounded(submission.wait()), { status: 'completed', output: { answer: 'round' } });
  assert.deepEqual(started, [0, 1, 2]);
  assert.equal(protocol.calls, 2);
  assertPairs(session, ['work', 'work', 'work', 'end']);
  await bounded(session.cancel());
});

test('full batch quota and end mixed rejection both precede all parallel dispatch', async t => {
  for (const kind of ['quota', 'end'] as const) {
    const started: number[] = [];
    const protocol = new ScriptedProtocol([
      { toolCalls: kind === 'quota' ? [call(0), call(1), call(2)] : [call(0), call(1, 'end', '{}')] }, { text: 'done' },
    ]);
    const { session } = new Workspace(t).open(protocol, chat(2, kind === 'quota' ? { maxToolCalls: 2 } : {}), [work(args => { started.push(args.n); return args; })]);
    const result = await bounded((await session.submit('r1', 'question')).wait());
    if (kind === 'quota') {
      assert.deepEqual(started, []);
      assert.deepEqual(result, { status: 'failed', code: 'tool-limit' });
      assert.equal(calls(session).length, 0);
    } else {
      assert.deepEqual(started, [0]);
      assert.deepEqual(result, { status: 'completed', output: 'done' });
      assert.deepEqual(calls(session).map(record => [record.name, record.status, record.error?.code]), [
        ['work', 'succeeded', undefined],
        ['end', 'not-executed', 'tool-not-allowed'],
      ]);
    }
  }
});
