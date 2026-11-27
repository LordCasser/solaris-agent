/** A scheduled attachment send must be verifiable as soon as it wakes its recipient. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';

import { createAgentServer, defineInteractiveChannel, defineTool } from '../src/index.js';
import type { ModelEvent, ModelMessage } from '../src/llm/types.js';
import { PRINCIPAL, PROVIDER } from './fakes.js';

const CHILD_INSTRUCTIONS = 'Fetch the original report in the child conversation.';
const HANDOFF = 'Report from the child';
const TAIL = 'End of the original report.';
const REPORT = `${'海面观测记录已复核。\n'.repeat(330)}${TAIL}`;
const NO_ARGS = { type: 'object', properties: {}, additionalProperties: false };

type JournalChange = { id: string; value: Record<string, unknown> };
type JournalRow = { seq: number; changes: JournalChange[] };
type ArtifactPage = { artifactRef: string; text: string; nextOffset: number; done: boolean };

function toolReply(id: string, name: string, args: unknown): ModelEvent {
  return { type: 'result', text: '', stop: 'tools', toolCalls: [{ id, name, arguments: JSON.stringify(args) }] };
}

function receipt(messages: readonly ModelMessage[], id: string): string {
  const matches = messages.filter(message => message.role === 'tool' && message.callId === id);
  assert.equal(matches.length, 1, `expected one receipt for ${id}`);
  return matches[0].content;
}

function observeDispatch({ id, value }: JournalChange): boolean {
  return id.startsWith('call:') && value.name === 'conversation_observe'
    && value.status === 'running' && value.dispatchStarted === true;
}

test('scheduled attachment send publishes one accepted receipt with the inbox and wakes the waiting parent', { timeout: 15_000 }, async t => {
  const scope = { channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL };
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-scheduled-inbox-'));
  const log = join(dataDir, scope.channel, `${scope.sessionId}.jsonl`);
  const journal = (): JournalRow[] => readFileSync(log, 'utf8').trimEnd().split('\n').map(line => JSON.parse(line) as JournalRow);
  let server: ReturnType<typeof createAgentServer> | undefined;
  t.after(async () => {
    try { await server?.close(); }
    finally { rmSync(dataDir, { recursive: true, force: true }); }
  });

  const producerRefs: string[] = [];
  let formats = 0;
  const fetchReport = defineTool({
    name: 'fetch_report', description: 'Fetch the complete report.', parameters: NO_ARGS, sources: ['reports'],
    execute(_args, context) {
      producerRefs.push(context.callRef);
      return REPORT;
    },
    toModel(value) { formats += 1; return value; },
  });
  const channel = defineInteractiveChannel({
    name: scope.channel, version: '1', model: 'prov/text', instructions: 'Delegate fetching the report.',
    tools: [fetchReport.name], configuration: { conversations: { main: { tools: [] } } },
    delegation: { maxGeneration: 1, maxChildren: 1, targets: {
      report: { model: 'prov/text', instructions: CHILD_INSTRUCTIONS, tools: [fetchReport.name], end: NO_ARGS },
    } },
    toolScheduling: {}, limits: { timeoutMs: 10_000 },
  });

  let childRequests = 0;
  let parentRequests = 0;
  let artifactRef: string | undefined;
  const pages: ArtifactPage[] = [];
  server = createAgentServer({
    dataDir, channels: [channel], registeredTools: [fetchReport],
    providers: [{ ...PROVIDER, models: [{ ...PROVIDER.models[0], contextTokens: 64_000 }] }],
    authorize: () => true, resolveCredential: () => 'unused',
    protocol: { async *stream({ payload }, signal) {
      const { messages } = payload;
      if (messages[0].content.includes(CHILD_INSTRUCTIONS)) {
        switch (childRequests++) {
          case 0:
            yield toolReply('fetch', fetchReport.name, {});
            return;
          case 1:
            artifactRef = receipt(messages, 'fetch').match(/p1\.[a-f0-9]{64}/)?.[0];
            assert.ok(artifactRef);
            // Let the parent's committed wait park before the child sends.
            while (!journal().some(row => row.changes.some(observeDispatch))) await delay(5, undefined, { signal });
            yield toolReply('send', 'conversation_message', { mode: 'send', conversationId: 'main', content: HANDOFF, artifactRef });
            return;
          case 2:
            yield toolReply('end', 'end', {});
            return;
          default:
            throw new Error('unexpected child request');
        }
      }

      assert.ok(!payload.tools?.some(tool => tool.name === fetchReport.name));
      switch (parentRequests++) {
        case 0:
          yield toolReply('create', 'conversation_create', { key: 'report', target: 'report', material: 'Fetch the report.' });
          return;
        case 1: {
          const { conversationId } = JSON.parse(receipt(messages, 'create'));
          assert.equal(typeof conversationId, 'string');
          yield toolReply('observe', 'conversation_observe', { conversationIds: [conversationId], wait: true });
          return;
        }
        case 2: {
          assert.equal(JSON.parse(receipt(messages, 'observe')).reason, 'message');
          const delivered = messages.filter(message => message.role === 'user' && message.content.includes(HANDOFF));
          assert.equal(delivered.length, 1);
          assert.ok(delivered[0].content.includes(`Handed-off artifactRef: ${artifactRef}`));
          break;
        }
        default: {
          const page = JSON.parse(receipt(messages, `page-${pages.length}`)) as ArtifactPage;
          assert.equal(page.artifactRef, artifactRef);
          assert.ok(page.nextOffset > (pages.at(-1)?.nextOffset ?? 0));
          pages.push(page);
          if (page.done) {
            yield { type: 'result', text: page.text.slice(-TAIL.length), stop: 'stop' };
            return;
          }
        }
      }
      yield toolReply(`page-${pages.length}`, 'read_artifact', { artifactRef, offset: pages.at(-1)?.nextOffset ?? 0, limit: 8192 });
    } },
  });
  const session = server.createSession(scope);
  session.configure({ conversations: { main: { tools: [] } } }, { branchId: session.configuration().branchId });
  const result = await (await session.submit('report', 'Read the report and return its ending.')).wait();
  assert.deepEqual(result, { status: 'completed', output: TAIL });
  await session.whenIdle();
  assert.equal(producerRefs.length, 1);
  assert.equal(formats, 1);
  assert.ok(pages.length > 1);
  assert.equal(pages.map(page => page.text).join(''), REPORT);
  assert.equal(pages.at(-1)?.nextOffset, Buffer.byteLength(REPORT));

  const rows = journal();
  const pending = ({ id, value }: JournalChange): boolean => id.startsWith('inbox:') && value.delivery === 'pending';
  const publications = rows.filter(row => row.changes.some(pending));
  assert.equal(publications.length, 1);
  const [published] = publications;
  const inbox = published.changes.find(pending);
  assert.ok(inbox);
  const sendRef = inbox.id.slice('inbox:'.length);
  assert.partialDeepStrictEqual(inbox.value.handoff, { artifactRef, producerCallRef: producerRefs[0] });
  assert.ok(rows.some(row => row.seq < published.seq && row.changes.some(observeDispatch)));
  assert.ok(published.changes.some(({ id, value }) => id === `call:${sendRef}` && value.status === 'succeeded'));
  const changes = rows.flatMap(row => row.changes);
  const receipts = changes.filter(({ id, value }) => id.startsWith('message:') && value.role === 'tool' && value.callRef === sendRef);
  assert.equal(receipts.length, 1);
  assert.ok(published.changes.includes(receipts[0]), 'the accepted receipt must be in the pending inbox commit');
  assert.deepEqual(JSON.parse(String(receipts[0].value.content)), { messageId: sendRef, accepted: true, artifactRef });
  assert.equal(changes.filter(({ id, value }) => id === inbox.id && value.delivery === 'consumed').length, 1);
  const reads = changes.filter(({ id, value }) => id.startsWith('call:') && value.name === 'read_artifact' && value.status === 'succeeded');
  assert.deepEqual(reads.map(({ value }) => value.producerCallRef), pages.map(() => producerRefs[0]));
});
