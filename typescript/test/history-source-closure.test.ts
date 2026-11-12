/** History delivery keeps a removed tool's frozen sources instead of an empty grant. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { defineTool, ServiceError } from '../src/index.js';
import { captureHistory, readContext } from '../src/session/history.js';
import type { Session } from '../src/session/session.js';
import type { Authorize } from '../src/session/session.js';
import { makeToolsServer, PRINCIPAL, ScriptedProtocol } from './fakes.js';

const SECRET = 'doc:secret';

test('a removed tool is not reread through empty sources', async (t) => {
  const directory = mkdtempSync(join(tmpdir(), 'solaris-history-sources-'));
  const toolReads: { name: string; sources: readonly string[] | undefined }[] = [];
  let emptyOnly = false;
  const authorize: Authorize = (access) => {
    if (access.action !== 'read' || access.tool === undefined) return true;
    toolReads.push({ name: access.tool.name, sources: access.sources === undefined ? undefined : [...access.sources] });
    if (!emptyOnly) return true;
    return (access.sources ?? []).length === 0;
  };
  const lookup = defineTool({
    name: 'lookup',
    description: 'Read one document.',
    parameters: { type: 'object', properties: {} },
    sources: [SECRET],
    execute: () => 'secret-body',
  });
  const server = makeToolsServer(directory, new ScriptedProtocol([
    { toolCalls: [{ id: 'c1', name: 'lookup', arguments: '{}' }] },
    { text: 'done' },
  ]), { authorize, tools: [lookup], channelTools: ['lookup'] });
  t.after(async () => {
    await server.close();
    rmSync(directory, { recursive: true, force: true });
  });
  const session = server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL }) as Session;
  assert.equal((await (await session.submit('r1', 'question')).wait()).status, 'completed');
  await session.whenIdle();
  const saved = [...session.journal.records.values()].find((value) => (
    value !== null && typeof value === 'object' && (value as { name?: unknown }).name === 'lookup'
  )) as { sources?: unknown };
  assert.deepEqual(saved.sources, [SECRET]);

  toolReads.length = 0;
  const page = session.messages();
  assert.equal(page.messages.some((message) => message.role === 'tool' && message.content.includes('secret-body')), true);
  const declared = toolReads.filter((read) => read.name === 'lookup');
  assert.ok(declared.length > 0);
  assert.ok(declared.every((read) => read.sources?.length === 1 && read.sources[0] === SECRET));

  session.adoptRegistration(new Map(), new Map(), session.view().implementation!.availableHash, undefined);
  toolReads.length = 0;
  emptyOnly = true;
  const forbidden = (value: unknown) => value instanceof ServiceError && value.code === 'forbidden' && value.status === 403;
  assert.throws(() => session.messages(), forbidden);
  assert.throws(() => readContext(session, captureHistory(session)), forbidden);
  const removed = toolReads.filter((read) => read.name === 'lookup');
  assert.ok(removed.length > 0);
  assert.ok(removed.every((read) => read.sources?.length === 1 && read.sources[0] === SECRET));

  const stripped = [];
  for (const [id, value] of session.journal.records) {
    if (!id.startsWith('call:') || value === null || typeof value !== 'object' || !Object.hasOwn(value, 'sources')) continue;
    const copy = structuredClone(value) as Record<string, unknown>;
    delete copy.sources;
    stripped.push({ id, value: copy });
  }
  assert.ok(stripped.length > 0);
  session.appendBusiness(stripped);
  toolReads.length = 0;
  assert.throws(() => session.messages(), forbidden);
  const fallback = toolReads.filter((read) => read.name === 'lookup');
  assert.ok(fallback.length > 0);
  assert.ok(fallback.every((read) => read.sources?.length === 1 && read.sources[0] === SECRET));
});
