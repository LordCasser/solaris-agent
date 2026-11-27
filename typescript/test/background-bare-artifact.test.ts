/** A short background projection can expose the raw evidence by its bare digest. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import fs from 'node:fs';
import { syncBuiltinESMExports } from 'node:module';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import test from 'node:test';
import { createAgentServer, defineInteractiveChannel, defineTool } from '../src/index.js';
import { artifactsDirOf } from '../src/core/tool/evidence.js';
import { loadCalls } from '../src/core/tool/records.js';
import type { ModelEvent, ModelToolCall } from '../src/llm/types.js';
import type { AgentServer } from '../src/server/agentServer.js';
import { PRINCIPAL, PROVIDER } from './fakes.js';

const call = (id: string, name: string, args: unknown): ModelToolCall => ({ id, name, arguments: JSON.stringify(args) });
const tools = (...toolCalls: ModelToolCall[]): ModelEvent => ({ type: 'result', stop: 'tools', text: '', toolCalls });

test('a bare digest from a short background projection rechecks the original resource before reading evidence', { timeout: 12000 }, async t => {
  const dir = fs.mkdtempSync(join(tmpdir(), 'solaris-background-bare-'));
  const result = Promise.withResolvers<{ secret: string }>();
  const raw = { secret: 'private raw result '.repeat(900) };
  const resource = { id: 'report-source' };
  const sources = ['reports'];
  const display = 'Report ready.';
  const job = defineTool({
    name: 'report', description: 'Load a report.', parameters: { type: 'object' }, sources,
    parse: () => resource,
    background: { foregroundTimeoutMs: 100, maxLifetimeMs: 8000 },
    execute: (_args, { signal }) => {
      signal?.addEventListener('abort', () => result.resolve(raw), { once: true });
      return result.promise;
    },
    toModel: value => { assert.deepEqual(value, raw); return display; },
  });
  const channel = defineInteractiveChannel({
    name: 'chat', version: '1', model: 'prov/text', instructions: 'Report', tools: [job.name], background: {},
  });
  const accesses: { name: string; arguments: unknown; sources: readonly string[] }[] = [];
  const evidenceReads = new Map<number, number>();
  const pagedLimits = new Set<number>();
  let activeLimit: number | undefined;
  let checking = false;
  let taskId = '';
  let digest = '';
  const server = createAgentServer({
    dataDir: dir, channels: [channel], providers: [PROVIDER], registeredTools: [job], resolveCredential: () => 'secret',
    authorize(access) {
      if (access.action !== 'read' || access.tool === undefined) return true;
      const { name, arguments: args } = access.tool;
      if (name === 'read_artifact') {
        const { limit } = args as { limit: number };
        // Later request and history reads can authorize a previously paired page again.
        if (pagedLimits.has(limit)) return true;
        pagedLimits.add(limit);
        activeLimit = limit;
        checking = true;
      }
      if (!checking) return true;
      accesses.push({ ...access.tool, sources: [...(access.sources ?? [])] });
      if (name !== job.name) return true;
      checking = false;
      return activeLimit !== 1024;
    },
    protocol: { async *stream(request) {
      const last = request.payload.messages.findLast(message => message.role !== 'system');
      if (last?.role === 'user') {
        yield tools(call('start', job.name, {}));
      } else if (last?.role === 'tool' && last.callId === 'start') {
        ({ taskId } = JSON.parse(last.content));
        result.resolve(raw);
        yield tools(call('collect', 'background_task', { action: 'wait', taskIds: [taskId] }));
      } else if (last?.role === 'tool' && last.callId === 'collect') {
        assert.ok(last.content.includes(display));
        assert.ok(!last.content.includes('private raw result'));
        const marker = /\n\[artifact:([0-9a-f]{64})\]$/.exec(last.content);
        assert.ok(marker, 'the wait publishes a bare evidence digest');
        digest = marker[1];
        yield tools(
          call('allowed', 'read_artifact', { artifactRef: digest, offset: 0, limit: 1023 }),
          call('denied', 'read_artifact', { artifactRef: digest, offset: 0, limit: 1024 }),
        );
      } else {
        activeLimit = undefined;
        checking = false;
        yield { type: 'result', stop: 'stop', text: 'Finished.' };
      }
    } },
  }) as AgentServer;
  t.after(async () => { result.resolve(raw); await server.close(); fs.rmSync(dir, { recursive: true, force: true }); });
  const session = server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  const artifactsDir = artifactsDirOf(session.journal.path);
  const originalRead = fs.readFileSync;
  t.mock.method(fs, 'readFileSync', (...args: Parameters<typeof fs.readFileSync>) => {
    if (activeLimit !== undefined && typeof args[0] === 'string' && dirname(args[0]) === artifactsDir) {
      evidenceReads.set(activeLimit, (evidenceReads.get(activeLimit) ?? 0) + 1);
    }
    return originalRead(...args);
  });
  syncBuiltinESMExports();
  try {
    assert.deepEqual(await (await session.submit('input', 'Load the report.')).wait(), { status: 'completed', output: 'Finished.' });
  } finally {
    t.mock.restoreAll();
    syncBuiltinESMExports();
  }

  const records = [...loadCalls(session.journal.records).values()];
  const collection = records.find(record => record.name === 'background_task');
  assert.ok(collection?.evidence && 'artifactRef' in collection.evidence);
  assert.equal(collection.evidence.artifactRef, digest);
  assert.equal(collection.continuation, undefined);
  const pages = records.filter(record => record.name === 'read_artifact');
  assert.deepEqual(pages.map(record => record.status), ['succeeded', 'not-executed']);
  assert.equal(pages[0].producerCallRef, collection.callRef);
  assert.equal(pages[1].error?.code, 'forbidden');
  assert.equal(pages[1].evidence, undefined);
  const receipts = session.messages().messages.filter(message => message.name === 'read_artifact');
  assert.match(JSON.parse(receipts[0].content).text, /private raw result/);
  assert.ok(receipts[1].isError);
  assert.ok(!receipts[1].content.includes('private raw result'));
  assert.deepEqual([...evidenceReads], [[1023, 1]]);
  assert.deepEqual(accesses, [1023, 1024].flatMap(limit => [
    { name: 'read_artifact', arguments: { artifactRef: digest, offset: 0, limit }, sources },
    { name: 'background_task', arguments: collection.prepared, sources },
    { name: job.name, arguments: resource, sources },
  ]));
});
