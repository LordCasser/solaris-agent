/** read_artifact: a reference reads only inside the conversation that produced it.

    Spec `tool-conversations:42` — knowing an artifact identifier, or belonging
    to the same session, is no read grant. A reference is therefore resolved
    against the reading conversation's own committed calls *before* the host is
    asked: an unowned reference never becomes an authorization question, an
    owned one is authorized with the sources its producing tool declared, and a
    denial refuses the call without reading a byte. */
import assert from 'node:assert/strict';
import { createHash, randomUUID } from 'node:crypto';
import { copyFileSync, existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';

import { defineTool } from '../src/index.js';
import type { ToolDefinition } from '../src/definitions/tool.js';
import type { ModelToolCall } from '../src/llm/types.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Access, Session } from '../src/session/session.js';
import { makeToolsServer, PRINCIPAL, ScriptedProtocol } from './fakes.js';

/** The payload above the 8KiB inline bound, so its evidence becomes an artifact. */
const PAYLOAD = { data: 'x'.repeat(9000), for: 'hi' };
const REF = createHash('sha256').update(JSON.stringify(PAYLOAD), 'utf8').digest('hex');
const DECLARED_SOURCES: readonly string[] = ['artifact:report'];
const BIG_SCHEMA = { type: 'object', properties: { query: { type: 'string' } }, required: ['query'] };

type Harness = { dataDir: string; server: AgentServer; accesses: Access[] };

/** The producing tool: it declares the material scope its evidence comes from. */
function bigTool(sources: readonly string[] = []): ToolDefinition {
  return defineTool({
    name: 'big',
    description: 'Return a large value.',
    parameters: BIG_SCHEMA,
    sources,
    execute: () => PAYLOAD,
  });
}

/** One model tool call; the batch assigns its own callRef. */
function call(id: string, name: string, args: unknown): ModelToolCall {
  return { id, name, arguments: JSON.stringify(args) };
}

/** One read_artifact call for the shared artifact reference. */
function readCall(): ModelToolCall {
  return call('c_read', 'read_artifact', { artifactRef: REF, offset: 0, limit: 32 });
}

function start(t: TestContext, protocol: ScriptedProtocol, assembly: { tools: readonly ToolDefinition[]; authorize?: (access: Access) => boolean }): Harness {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-read-ownership-'));
  const accesses: Access[] = [];
  const server = makeToolsServer(dataDir, protocol, {
    tools: assembly.tools,
    channelTools: ['big'],
    authorize: access => {
      accesses.push(access);
      return assembly.authorize === undefined ? true : assembly.authorize(access);
    },
  });
  t.after(async () => {
    await server.close();
    rmSync(dataDir, { recursive: true, force: true });
  });
  return { dataDir, server, accesses };
}

function open(harness: Harness): Session {
  return harness.server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
}

/** The artifacts directory of one session. */
function artifactsOf(harness: Harness, session: Session): string {
  return join(harness.dataDir, 'chat', session.sessionId, 'artifacts');
}

/** Every committed call record of one session, in first-commit order.

    An unsafe tool commits a running dispatch row ahead of its dispatch and
    the terminal replaces it later, so the per-id latest keeps one record
    per call (the tool chain under test declares no replay field). */
function recordsOf(harness: Harness, session: Session): Record<string, unknown>[] {
  const text = readFileSync(join(harness.dataDir, 'chat', `${session.sessionId}.jsonl`), 'utf8');
  const latest = new Map<string, Record<string, unknown>>();
  for (const change of text.trimEnd().split('\n')
    .flatMap(line => (JSON.parse(line) as { changes: { id: string; value: unknown }[] }).changes)
    .filter(change => change.id.startsWith('call:'))) {
    latest.set(change.id, change.value as Record<string, unknown>);
  }
  return [...latest.values()];
}

test("another conversation's artifact reference is refused without asking the host", async t => {
  const protocol = new ScriptedProtocol([
    { toolCalls: [call('c_big', 'big', { query: 'hi' })] },
    { text: 'stored' },
    { toolCalls: [readCall()] },
    { text: 'refused' },
  ]);
  let reader: Session | undefined;
  const dispatchReads: Access[] = [];
  const harness = start(t, protocol, { tools: [bigTool()], authorize: access => {
    if (reader !== undefined && access.action === 'read' && access.tool?.name === 'read_artifact'
      && ![...reader.journal.records.values()].some(value => (value as { name?: string }).name === 'read_artifact')) dispatchReads.push(access);
    return true;
  } });
  const producer = open(harness);
  assert.deepEqual(await (await producer.submit('r1', 'hello')).wait(), { status: 'completed', output: 'stored' });
  reader = open(harness);
  // The same artifact bytes are placed in the reader's own directory: the file
  // exists and its digest matches, so ownership is the only thing left to judge.
  mkdirSync(artifactsOf(harness, reader), { recursive: true });
  copyFileSync(join(artifactsOf(harness, producer), `${REF}.json`), join(artifactsOf(harness, reader), `${REF}.json`));
  assert.equal(existsSync(join(artifactsOf(harness, reader), `${REF}.json`)), true);
  assert.deepEqual(await (await reader.submit('r2', 'read it')).wait(), { status: 'completed', output: 'refused' });
  const record = recordsOf(harness, reader)[0];
  assert.equal(record.name, 'read_artifact');
  assert.equal(record.status, 'failed');
  assert.equal((record.error as { code?: string }).code, 'artifact-not-found');
  const receipt = reader.messages().messages.find(item => item.name === 'read_artifact');
  assert.equal(receipt?.isError, true);
  assert.equal(receipt?.content.includes('xxxx'), false);
  // Capture only dispatch questions: later history delivery separately checks
  // the failed call's original prepared arguments under current read rights.
  assert.deepEqual(dispatchReads, []);
});

test("a reference this conversation produced reads back with its producing tool's sources", async t => {
  const protocol = new ScriptedProtocol([
    { toolCalls: [call('c_big', 'big', { query: 'hi' })] },
    { toolCalls: [readCall()] },
    { text: 'read it' },
  ]);
  const harness = start(t, protocol, { tools: [bigTool(DECLARED_SOURCES)] });
  const session = open(harness);
  assert.deepEqual(await (await session.submit('r1', 'hello')).wait(), { status: 'completed', output: 'read it' });
  const records = recordsOf(harness, session);
  assert.deepEqual(records.map(record => [record.name, record.status]), [['big', 'succeeded'], ['read_artifact', 'succeeded']]);
  const receipt = session.messages().messages.find(item => item.name === 'read_artifact');
  assert.equal(receipt?.isError, false);
  assert.ok(receipt?.content.includes('xxxx'));
  assert.ok(receipt?.content.includes('"nextOffset":32'));
  const read = harness.accesses.find(access => access.action === 'read' && access.tool?.name === 'read_artifact');
  assert.deepEqual(read?.tool, { name: 'read_artifact', arguments: { artifactRef: REF, offset: 0, limit: 32 } });
  assert.deepEqual(read?.sources, DECLARED_SOURCES);
});

test('a denied read authorization refuses the call without reading the artifact', async t => {
  const protocol = new ScriptedProtocol([
    { toolCalls: [call('c_big', 'big', { query: 'hi' })] },
    { toolCalls: [readCall()] },
    { text: 'denied' },
  ]);
  const harness = start(t, protocol, { tools: [bigTool()], authorize: access => !(access.action === 'read' && access.tool?.name === 'read_artifact') });
  const session = open(harness);
  assert.deepEqual(await (await session.submit('r1', 'hello')).wait(), { status: 'failed', code: 'forbidden' });
  const read = recordsOf(harness, session)[1];
  assert.equal(read.name, 'read_artifact');
  assert.equal(read.status, 'not-executed');
  assert.equal((read.error as { code?: string }).code, 'forbidden');
  assert.equal(read.evidence, undefined);
  assert.throws(() => session.messages(), { code: 'forbidden' });
  // Inspect the committed fact only in the test: public delivery remains denied.
  const receipt = session.interactive?.history.find(item => item.name === 'read_artifact');
  assert.equal(receipt?.isError, true);
  assert.equal(receipt?.content.includes('xxxx'), false);
});
