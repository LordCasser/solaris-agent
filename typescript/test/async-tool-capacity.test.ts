/** Public SDK admission and pairing at the scheduled ordinary backlog limit. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { addAbortListener } from 'node:events';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { createAgentServer, defineInteractiveChannel, defineTool } from '../src/index.js';
import type { AgentServerHandle, SessionHandle } from '../src/index.js';
import type { ModelEvent, ModelRequest, ModelToolCall, ProviderProtocol } from '../src/llm/types.js';
import { PRINCIPAL, PROVIDER } from './fakes.js';

const CAPACITY = 256;
const STEP_MS = 12_000;
const FAST = 0;
const HELD = 1;

function work(n: number): ModelToolCall {
  return { id: `w${n}`, name: 'work', arguments: JSON.stringify({ n }) };
}

function list(id: string): ModelToolCall {
  return { id, name: 'background_task', arguments: '{"action":"list","limit":1}' };
}

function bounded<T>(work: Promise<T>, label: string): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  const timeout = new Promise<never>((_resolve, reject) => {
    timer = setTimeout(() => reject(new Error(`${label} exceeded ${STEP_MS} ms`)), STEP_MS);
  });
  return Promise.race([work, timeout]).finally(() => clearTimeout(timer));
}

function history(session: SessionHandle) {
  const page = session.messages({ limit: 200 });
  const messages = [...page.messages];
  let cursor = page.nextCursor;
  while (cursor !== null) {
    const more = session.messages({ cursor, limit: 200 });
    messages.push(...more.messages);
    cursor = more.nextCursor;
  }
  return messages;
}

function assertHistoryPairing(session: SessionHandle, batches: readonly ModelToolCall[][]): void {
  const messages = history(session);
  const declarations = messages.flatMap(message => message.toolCalls === undefined ? [] : [message.toolCalls]);
  assert.deepEqual(declarations.map(batch => batch.map(call => call.id)), batches.map(batch => batch.map(call => call.id)));
  const receipts = messages.filter(message => message.role === 'tool');
  assert.deepEqual(
    receipts.map(({ callId, callRef }) => [callId, callRef]),
    declarations.flatMap(batch => batch.map(({ id, callRef }) => [id, callRef])),
  );
}

test('ordinary backlog rejects the whole overflowing batch and leaves room for control within the tool quota', { timeout: 40_000 }, async t => {
  const fastEntered = Promise.withResolvers<void>();
  const finishFast = Promise.withResolvers<void>();
  const finishHeld = Promise.withResolvers<void>();
  const checkOverflow = Promise.withResolvers<void>();
  const sendQuotaBatch = Promise.withResolvers<void>();
  const entries: number[] = [];
  const exited: number[] = [];
  const requests: ModelRequest[] = [];
  const admitted = [
    Array.from({ length: CAPACITY }, (_, n) => work(n)),
    [work(CAPACITY), list('at-capacity')],
    [work(CAPACITY + 1), list('mixed-overflow')],
  ];
  const spent = admitted.flat().length;
  const protocol: ProviderProtocol = {
    async *stream(request): AsyncGenerator<ModelEvent> {
      const round = requests.push(request);
      let toolCalls = admitted[round - 1];
      if (round === 4) {
        checkOverflow.resolve();
        await sendQuotaBatch.promise;
        toolCalls = [list('over-tool-limit')];
      }
      if (toolCalls === undefined) throw new Error(`Unexpected provider request ${round}`);
      yield { type: 'result', stop: 'tools', text: '', toolCalls };
    },
  };
  const tool = defineTool({
    name: 'work', description: 'Controlled ordinary work.',
    parameters: { type: 'object', properties: { n: { type: 'integer' } }, required: ['n'] },
    execute: async ({ n }: { n: number }, { signal }) => {
      entries.push(n);
      if (n === FAST) fastEntered.resolve();
      const gate = n === FAST ? finishFast : finishHeld;
      const abort = signal === undefined ? undefined : addAbortListener(signal, () => gate.resolve());
      try { await gate.promise; }
      finally { abort?.[Symbol.dispose](); }
      exited.push(n);
      return n;
    },
  });
  const channel = defineInteractiveChannel({
    name: 'chat', version: '1', model: 'prov/text', instructions: 'Use the tools.', tools: [tool.name],
    toolScheduling: {}, limits: { maxConcurrentTools: 1, maxToolCalls: spent, timeoutMs: 35_000 },
  });
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-async-tool-capacity-'));
  let server: AgentServerHandle | undefined;
  t.after(async () => {
    finishFast.resolve();
    finishHeld.resolve();
    sendQuotaBatch.resolve();
    try { await server?.close(); }
    finally { rmSync(dataDir, { recursive: true, force: true }); }
  });
  server = createAgentServer({
    dataDir, channels: [channel], registeredTools: [tool],
    // Keep the original 256 short ACKs in context so their pairing is observable at the provider.
    providers: [{ ...PROVIDER, models: [{ id: 'text', contextTokens: 65_536, maxOutputTokens: 4_096 }] }],
    authorize: () => true, resolveCredential: () => 'secret', protocol,
  });
  const session = server.createSession({ channel: channel.name, sessionId: randomUUID(), principal: PRINCIPAL });
  const submission = await session.submit('capacity', 'Check admission at the ordinary backlog limit.');

  await bounded(fastEntered.promise, 'first ordinary host entry');
  assert.deepEqual(entries, [FAST]);
  finishFast.resolve();
  await bounded(checkOverflow.promise, 'provider receives the overflow receipts');
  assert.deepEqual(entries, [FAST, HELD]);
  assert.deepEqual(exited, [FAST], 'one ordinary slot stays occupied throughout the capacity checks');

  // The fast call has been delivered and the replacement brings outstanding ordinary work back to 256.
  const snapshot = requests[2].payload.messages.filter(message => message.role === 'system' && message.content.startsWith('<tasks ')).at(-1)?.content;
  assert.ok(snapshot);
  assert.match(snapshot, /\brunning_count="1"/);
  assert.match(snapshot, /\bunassigned_count="255"/);
  const providerReceipts = requests[3].payload.messages.filter(message => message.role === 'tool');
  assert.deepEqual(providerReceipts.map(receipt => receipt.callId), admitted.flatMap(batch => batch.map(call => call.id)));
  const receipts = new Map(history(session).filter(message => message.role === 'tool').map(receipt => [receipt.callId, receipt]));
  const control = receipts.get('at-capacity');
  assert.ok(control && control.isError === false);
  const page = JSON.parse(control.content) as { items: unknown[]; nextCursor?: string };
  assert.equal(page.items.length, 1);
  assert.equal(typeof page.nextCursor, 'string');
  for (const call of admitted[2]) {
    const receipt = receipts.get(call.id);
    assert.ok(receipt && receipt.isError === true, `${call.id} has one refused original receipt`);
    assert.match(receipt.content, /^tool-scheduling-capacity\b/);
    assert.equal(providerReceipts.find(message => message.callId === call.id)?.content, receipt.content);
  }
  assertHistoryPairing(session, admitted);

  // The rejected batch and the successful list still spend the channel's tool-call quota.
  sendQuotaBatch.resolve();
  assert.deepEqual(await bounded(submission.wait(), 'channel tool-call limit'), { status: 'failed', code: 'tool-limit' });
  assert.equal(requests.length, 4);
  assert.deepEqual(entries, [FAST, HELD]);
  assertHistoryPairing(session, admitted);
});
