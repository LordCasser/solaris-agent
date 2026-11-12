/** Public history keeps the accepted assistant answer's own ordered blocks. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { createAgentServer, defineInteractiveChannel } from '../src/index.js';
import type { ConversationMessage } from '../src/core/conversation/conversation.js';
import type { ContentBlock, ModelEvent, ModelResult } from '../src/llm/types.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Session } from '../src/session/session.js';
import { messageView } from '../src/core/surface/views.js';
import { PRINCIPAL, PROVIDER } from './fakes.js';

const ASSISTANT_KEYS = ['blocks', 'content', 'createdAt', 'index', 'requestId', 'responseRef', 'role', 'turnId'];

/** One real volume: each open server owns the lock, then a cold open reads the same journal. */
class HistorySpace {
  readonly dataDir = mkdtempSync(join(tmpdir(), 'solaris-history-blocks-'));
  private server: AgentServer | null = null;

  constructor(t: TestContext) {
    t.after(async () => {
      await this.close();
      rmSync(this.dataDir, { recursive: true, force: true });
    });
  }

  /** The volume allows one owner at a time, so the previous server closes first. */
  async open(results: readonly ModelResult[], sessionId: string = randomUUID()): Promise<Session> {
    await this.close();
    const pending = [...results];
    const channel = defineInteractiveChannel({ name: 'chat', version: '1', model: 'prov/text', instructions: 'MAIN.' });
    const server = createAgentServer({
      dataDir: this.dataDir, channels: [channel], providers: [PROVIDER], registeredTools: [],
      authorize: () => true, resolveCredential: () => 'secret',
      protocol: {
        async *stream(): AsyncGenerator<ModelEvent> {
          const next = pending.shift();
          assert.ok(next, 'the public history read must not sample again');
          yield { type: 'result', ...next };
        },
      },
    }) as AgentServer;
    this.server = server;
    return server.createSession({ channel: 'chat', sessionId, principal: PRINCIPAL });
  }

  /** Release the volume so the same journal can be reopened cold. */
  async close(): Promise<void> {
    const server = this.server;
    this.server = null;
    if (server !== null) await server.close();
  }
}

async function answer(session: Session, id: string, result: ModelResult): Promise<void> {
  assert.deepEqual(await (await session.submit(id, id)).wait(), { status: 'completed', output: result.text });
}

/** The stored message behind one public item, so the projection is checked against its source. */
function stored(session: Session, index: number): ConversationMessage {
  const value = session.journal.records.get(`message:${index}`);
  assert.ok(value !== null && typeof value === 'object');
  return value as ConversationMessage;
}

function responseBlocks(session: Session, itemIndex: number): ContentBlock[] {
  const ref = stored(session, itemIndex).responseRef;
  assert.equal(typeof ref, 'string');
  return session.response(ref as string).blocks;
}

test('public history keeps the accepted ordered blocks through Unicode, empty and adjacent reasoning', async t => {
  const blocks: ContentBlock[] = [
    { type: 'reasoning', text: '考🙂"\\\n' },
    { type: 'reasoning', text: '' },
    { type: 'text', text: '' },
    { type: 'text', text: '雪🙂"\\\ne\u0301終' },
    { type: 'reasoning', text: 'after' },
  ];
  const text = blocks.filter(block => block.type === 'text').map(block => block.text).join('');
  const original = structuredClone(blocks);
  const session = await new HistorySpace(t).open([{ text, blocks, stop: 'stop' }]);
  await answer(session, 'r1', { text, blocks, stop: 'stop' });

  const page = session.messages();
  const assistant = page.messages.find(message => message.role === 'assistant');
  assert.ok(assistant, 'the accepted assistant message is public');
  assert.deepEqual(assistant.blocks, original, 'order, empty blocks, adjacency and Unicode survive the projection');
  assert.equal(assistant.content, text);
  assert.deepEqual(Object.keys(assistant).sort(), ASSISTANT_KEYS);
  assert.equal(assistant.responseRef, stored(session, assistant.index).responseRef, 'the accepted reference passes through as committed');
  assert.equal(Object.hasOwn(assistant, 'toolCalls'), false, 'a plain answer declares no tool calls');
  assert.deepEqual(assistant.blocks, responseBlocks(session, assistant.index), 'history and the accepted response agree');
  assert.deepEqual(assistant.blocks, stored(session, assistant.index).blocks, 'the projection copies the stored body verbatim');
  assert.equal(Object.hasOwn(page.messages[0], 'blocks'), false, 'only the assistant answer carries blocks');
  assert.deepEqual(blocks, original, 'reading history does not mutate the protocol result');
});

test('a stored empty body stays an explicit empty array, while a message without blocks gains none', async t => {
  const space = new HistorySpace(t);
  const empty = await space.open([{ text: '', blocks: [], stop: 'stop' }]);
  await answer(empty, 'r1', { text: '', blocks: [], stop: 'stop' });
  const emptyItem = empty.messages().messages.find(message => message.role === 'assistant');
  assert.ok(emptyItem);
  assert.equal(Object.hasOwn(emptyItem, 'blocks'), true, 'a stored empty body is present, not omitted');
  assert.deepEqual(emptyItem.blocks, []);
  assert.deepEqual(emptyItem.blocks, stored(empty, emptyItem.index).blocks);

  // The public writer always stores an accepted body, so a blockless assistant
  // record is the legacy shape this projection must leave alone: the negative
  // lives on the projection itself instead of a fabricated public history.
  const legacy: ConversationMessage = { index: 7, role: 'assistant', content: 'legacy answer', createdAt: 'saved' };
  const view = messageView(legacy);
  assert.ok(view);
  assert.equal(Object.hasOwn(view, 'blocks'), false, 'no stored blocks means no projected field');
  assert.equal(view.content, 'legacy answer');
});

test('cold reopen and a fixed cursor page return the same accepted blocks', async t => {
  const space = new HistorySpace(t);
  const blocks: ContentBlock[] = [{ type: 'text', text: 'first 雪' }, { type: 'reasoning', text: 'why' }, { type: 'text', text: '' }];
  const first = await space.open([
    { text: 'first 雪', blocks, stop: 'stop' },
    { text: 'second', blocks: [{ type: 'text', text: 'second' }], stop: 'stop' },
  ]);
  await answer(first, 'r1', { text: 'first 雪', blocks, stop: 'stop' });
  await answer(first, 'r2', { text: 'second', blocks: [{ type: 'text', text: 'second' }], stop: 'stop' });
  const head = first.messages({ limit: 1 });
  assert.ok(head.nextCursor !== null);
  const expected = first.messages({ cursor: head.nextCursor, limit: 1 });
  assert.deepEqual(expected.messages[0].blocks, blocks);

  await space.close();
  const cold = await space.open([], first.sessionId);
  assert.deepEqual(cold.messages({ cursor: head.nextCursor, limit: 1 }), expected);
  assert.deepEqual(cold.messages().messages[1].blocks, blocks);
  assert.deepEqual(cold.messages().messages[3].blocks, [{ type: 'text', text: 'second' }]);
});

test('a reader mutating the returned blocks changes neither a later read nor the original result', async t => {
  const blocks: ContentBlock[] = [{ type: 'reasoning', text: 'why' }, { type: 'text', text: '雪🙂' }];
  const original = structuredClone(blocks);
  const session = await new HistorySpace(t).open([{ text: '雪🙂', blocks, stop: 'stop' }]);
  await answer(session, 'r1', { text: '雪🙂', blocks, stop: 'stop' });

  const item = session.messages().messages.find(message => message.role === 'assistant');
  assert.ok(item);
  const returned = item.blocks;
  assert.ok(returned);
  returned[0].text = 'reader changed';
  returned.push({ type: 'text', text: 'injected' });
  const request = structuredClone([...session.journal.records].filter(([key]) => key.startsWith('request:')));

  const later = session.messages().messages.find(message => message.role === 'assistant');
  assert.deepEqual(later?.blocks, original);
  assert.deepEqual(responseBlocks(session, item.index), original);
  assert.deepEqual(stored(session, item.index).blocks, original);
  assert.deepEqual([...session.journal.records].filter(([key]) => key.startsWith('request:')), request);
  assert.deepEqual(blocks, original);
});
