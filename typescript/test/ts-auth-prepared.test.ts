/** Authorization sees the prepared value: the permission-bypass regressions.

    The host's decision and the dispatch must be about one and the same value,
    so `parse` cannot rewrite what runs behind the authorization's back. The
    chain is: parse + schema (raw and parse result) → the prepared-size bound
    → persist raw + prepared → authorize the prepared object → re-read the stop
    before dispatch → execute that very value. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';

import { createAgentServer, defineInteractiveChannel, defineTool } from '../src/index.js';
import type { ToolDefinition } from '../src/definitions/tool.js';
import type { Access, Authorize, Session } from '../src/session/session.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { ToolStep } from './fakes.js';
import { PROVIDER, PRINCIPAL, ScriptedProtocol } from './fakes.js';

type JournalLine = { version: number; seq: number; changes: { id: string; value: Record<string, unknown> }[] };

const WORD_SCHEMA = { type: 'object', properties: { word: { type: 'string' } }, required: ['word'] };

/** Uppercase the declared word; the value the host must be shown. */
function shout(value: unknown): unknown {
  return { word: (value as { word: string }).word.toUpperCase() };
}

/** One tool name's dispatch authorization facts, in the order the host was asked. */
function dispatchAsks(accesses: readonly Access[], name: string): Access[] {
  return accesses.filter(access => access.action === 'execute' && access.tool?.name === name);
}

/** The standard word tool; `executed` records every dispatch value. */
function wordTool(parse?: (value: unknown) => unknown): { tool: ToolDefinition; executed: unknown[] } {
  const executed: unknown[] = [];
  const tool = defineTool({
    name: 'word',
    description: 'Use the word.',
    parameters: WORD_SCHEMA,
    ...(parse === undefined ? {} : { parse }),
    execute: args => {
      executed.push(args);
      return { done: true };
    },
  });
  return { tool, executed };
}

function wordToolNamed(name: string): ToolDefinition {
  return defineTool({
    name,
    description: 'Use the word.',
    parameters: WORD_SCHEMA,
    execute: () => ({ done: true }),
  });
}

function start(t: TestContext, steps: readonly ToolStep[], tools: readonly ToolDefinition[], authorize: Authorize, channelTools: readonly string[]): { session: Session; dataDir: string } {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-auth-prepared-'));
  const servers: AgentServer[] = [];
  t.after(async () => {
    for (const server of servers) await server.close();
    rmSync(dataDir, { recursive: true, force: true });
  });
  const channel = defineInteractiveChannel({
    name: 'chat',
    version: '1',
    model: 'prov/text',
    instructions: 'Use the tools.',
    sampling: { maxOutputTokens: 256 },
    tools: channelTools,
  });
  const server = createAgentServer({
    dataDir,
    channels: [channel],
    providers: [PROVIDER],
    registeredTools: tools,
    authorize,
    resolveCredential: () => 'secret',
    protocol: new ScriptedProtocol(steps),
  }) as AgentServer;
  servers.push(server);
  return { session: server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL }), dataDir };
}

function callRecords(dataDir: string, session: Session): Record<string, unknown>[] {
  // D1 分档:unsafe 工具先落一条 running 派发标记行、终态随后同 id 覆盖;
  // 读取按 record id 取最新值,保持首次提交顺序。
  const text = readFileSync(join(dataDir, 'chat', `${session.sessionId}.jsonl`), 'utf8');
  const latest = new Map<string, Record<string, unknown>>();
  for (const change of text
    .trimEnd()
    .split('\n')
    .map(line => JSON.parse(line) as JournalLine)
    .flatMap(line => line.changes)
    .filter(change => change.id.startsWith('call:'))) {
    latest.set(change.id, change.value as Record<string, unknown>);
  }
  return [...latest.values()];
}

function errorOf(record: Record<string, unknown>): Record<string, unknown> {
  return record.error as Record<string, unknown>;
}

test('a) authorization sees the prepared object, exactly the value that runs', async t => {
  const accesses: Access[] = [];
  const { tool, executed } = wordTool(shout);
  const { session, dataDir } = start(t, [{ toolCalls: [{ id: 'c1', name: 'word', arguments: '{"word":"hi"}' }] }, { text: 'final' }], [tool], access => {
    accesses.push(access);
    return true;
  }, ['word']);
  assert.deepEqual(await (await session.submit('r1', 'hello')).wait(), { status: 'completed', output: 'final' });

  const asks = dispatchAsks(accesses, 'word');
  assert.equal(asks.length, 1, 'the dispatch asked for authorization');
  // The bypass surface: the value the host decided on is the object that runs,
  // not the model's raw string that `parse` was free to rewrite.
  assert.equal(typeof asks[0].tool?.arguments, 'object');
  assert.deepEqual(asks[0].tool?.arguments, { word: 'HI' });
  assert.deepEqual(executed, [{ word: 'HI' }]);
  assert.equal(JSON.stringify(asks[0].tool?.arguments) === JSON.stringify(executed[0]), true);

  const [record] = callRecords(dataDir, session);
  assert.equal(record.status, 'succeeded');
  // Both facts persist: the model's original string and the value that ran.
  assert.equal(record.rawArguments, '{"word":"hi"}');
  assert.deepEqual(record.prepared, { word: 'HI' });
});

test('b) a parse result violating the declared schema is refused before dispatch', async t => {
  const accesses: Access[] = [];
  const { tool, executed } = wordTool(() => ({ word: 12345 }));
  const { session, dataDir } = start(t, [{ toolCalls: [{ id: 'c1', name: 'word', arguments: '{"word":"hi"}' }] }, { text: 'corrected' }], [tool], access => {
    accesses.push(access);
    return true;
  }, ['word']);
  assert.deepEqual(await (await session.submit('r1', 'hello')).wait(), { status: 'completed', output: 'corrected' });
  assert.deepEqual(executed, []);
  assert.deepEqual(dispatchAsks(accesses, 'word'), []);
  const [record] = callRecords(dataDir, session);
  assert.equal(record.status, 'not-executed');
  assert.equal(errorOf(record).code, 'invalid-arguments');
  assert.match(String(errorOf(record).message), /arguments\.word: expected string/);
});

test('c) a parse result over the persisted bound is refused before dispatch', async t => {
  const accesses: Access[] = [];
  const big = 'x'.repeat(1024 * 1024 + 1);
  const { tool, executed } = wordTool(() => ({ word: big }));
  const { session, dataDir } = start(t, [{ toolCalls: [{ id: 'c1', name: 'word', arguments: '{"word":"hi"}' }] }, { text: 'corrected' }], [tool], access => {
    accesses.push(access);
    return true;
  }, ['word']);
  assert.deepEqual(await (await session.submit('r1', 'hello')).wait(), { status: 'completed', output: 'corrected' });
  // Nothing ran first and failed afterwards: no dispatch, no oversized artifact.
  assert.deepEqual(executed, []);
  assert.deepEqual(dispatchAsks(accesses, 'word'), []);
  const [record] = callRecords(dataDir, session);
  assert.equal(record.status, 'not-executed');
  assert.equal(errorOf(record).code, 'tool-arguments-too-large');
  assert.equal(record.prepared, null);
});

test('d) a denied authorization keeps the prepared call unexecuted', async t => {
  const { tool, executed } = wordTool(shout);
  const { session, dataDir } = start(t, [{ toolCalls: [{ id: 'c1', name: 'word', arguments: '{"word":"hi"}' }] }, { text: 'gave up' }], [tool], access => {
    return !(access.action === 'execute' && access.tool?.name === 'word');
  }, ['word']);
  assert.deepEqual(await (await session.submit('r1', 'hello')).wait(), { status: 'completed', output: 'gave up' });
  assert.deepEqual(executed, []);
  const [record] = callRecords(dataDir, session);
  assert.equal(record.status, 'not-executed');
  assert.deepEqual(errorOf(record), { code: 'forbidden', message: 'execution denied' });
  // The denial was decided on the value that would have run, and keeps its snapshot.
  assert.deepEqual(record.prepared, { word: 'HI' });
});

test('e) a stop saved during an earlier call closes the next call without dispatching it', async t => {
  const stopping = Promise.withResolvers<unknown>();
  const { tool, executed } = wordTool(shout);
  const { session, dataDir } = start(t, [{ toolCalls: [
    { id: 'c1', name: 'echo', arguments: '{"word":"first"}' },
    { id: 'c2', name: 'word', arguments: '{"word":"hi"}' },
  ] }], [wordToolNamed('echo'), tool], access => {
    // The stop lands inside this call's own authorization window: the saved
    // decision outranks the host's answer, so nothing may dispatch after it.
    if (access.action === 'execute' && access.tool?.name === 'word') stopping.resolve(session.cancel());
    return true;
  }, ['echo', 'word']);
  const submission = await session.submit('r1', 'hello');
  assert.deepEqual(await submission.wait(), { status: 'cancelled' });
  // cancel() waits for the driving work, so the batch's own facts are final here.
  await stopping.promise;
  const records = callRecords(dataDir, session);
  assert.deepEqual(records.map(record => [record.name, record.status]), [
    ['echo', 'succeeded'],
    ['word', 'not-executed'],
  ]);
  assert.equal(errorOf(records[1]).code, 'cancelled');
  assert.deepEqual(executed, []);
  // The never-dispatched call still keeps its prepared snapshot: parsing already
  // produced that fact, so the record says exactly what was refused.
  assert.deepEqual(records[1].prepared, { word: 'HI' });
});
