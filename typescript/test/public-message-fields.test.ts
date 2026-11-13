/** Public messages pass through an assistant's committed responseRef and toolCalls.

    Python and Rust publish the committed message whole, so an accepted answer's
    explicit reference and a tool declaration batch's calls are consumer-visible
    fields there. These cases pin the same shape for TypeScript across the real
    completion, the Journal, the input watch and a cold reopen. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { createAgentServer, defineInteractiveChannel, defineTool } from '../src/index.js';
import type { ConversationMessage } from '../src/core/conversation/conversation.js';
import type { MessageView } from '../src/core/surface/views.js';
import type { ToolDefinition } from '../src/definitions/tool.js';
import type { ModelEvent, ProviderProtocol } from '../src/llm/types.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Session } from '../src/session/session.js';
import type { WatchInputEvent } from '../src/session/watch.js';
import { PRINCIPAL, PROVIDER } from './fakes.js';

const CALL = { id: 'provider-1', name: 'echo', arguments: '{"query":"雪🙂"}' };

function echo(): ToolDefinition {
  return defineTool({
    name: 'echo',
    description: 'Echo the query back.',
    parameters: { type: 'object', properties: { query: { type: 'string' } }, required: ['query'] },
    execute: args => ({ echoed: (args as { query: string }).query }),
  });
}

/** One real volume: each open server owns the lock, then a cold open reads the same journal. */
class MessageSpace {
  readonly dataDir = mkdtempSync(join(tmpdir(), 'solaris-message-fields-'));
  private server: AgentServer | null = null;

  constructor(t: TestContext) {
    t.after(async () => {
      await this.close();
      rmSync(this.dataDir, { recursive: true, force: true });
    });
  }

  /** Release the volume so the same journal can be reopened cold. */
  async close(): Promise<void> {
    const server = this.server;
    this.server = null;
    if (server !== null) await server.close();
  }

  async open(protocol: ProviderProtocol, sessionId: string = randomUUID()): Promise<Session> {
    await this.close();
    const channel = defineInteractiveChannel({ name: 'chat', version: '1', model: 'prov/text', instructions: 'MAIN.', tools: ['echo'] });
    const server = createAgentServer({
      dataDir: this.dataDir, channels: [channel], providers: [PROVIDER], registeredTools: [echo()],
      authorize: () => true, resolveCredential: () => 'secret', protocol,
    }) as AgentServer;
    this.server = server;
    return server.createSession({ channel: 'chat', sessionId, principal: PRINCIPAL });
  }
}

/** One tool declaration batch, then the accepted answer. */
function toolThenFinal(): ProviderProtocol {
  const pending: ModelEvent[] = [
    { type: 'result', text: '', stop: 'tools', toolCalls: [{ ...CALL }] },
    { type: 'result', text: 'final 雪', stop: 'stop' },
  ];
  return {
    async *stream(): AsyncGenerator<ModelEvent> {
      const next = pending.shift();
      assert.ok(next, 'the public history read must not sample again');
      yield next;
    },
  };
}

/** A cold open only reads: the public history must not sample again. */
function noSampling(): ProviderProtocol {
  return { async *stream(): AsyncGenerator<ModelEvent> { assert.fail('the public history read must not sample again'); } };
}

async function completed(session: Session): Promise<void> {
  assert.deepEqual(await (await session.submit('r1', 'go')).wait(), { status: 'completed', output: 'final 雪' });
}

/** The stored message behind one public item, so the projection is checked against its source. */
function stored(session: Session, index: number): ConversationMessage {
  const value = session.journal.records.get(`message:${index}`);
  assert.ok(value !== null && typeof value === 'object');
  return value as ConversationMessage;
}

async function bounded<T>(work: Promise<T>): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    return await Promise.race([work, new Promise<never>((_, reject) => {
      timer = setTimeout(() => reject(new Error('message fields test exceeded 3s')), 3000);
    })]);
  } finally { clearTimeout(timer); }
}

/** Deliver one item of an input observation. */
async function eventOf(watch: AsyncIterableIterator<WatchInputEvent>): Promise<WatchInputEvent> {
  return (await bounded(watch.next())).value as WatchInputEvent;
}

/** Drain up to and including the terminal result. */
async function drain(watch: AsyncIterableIterator<WatchInputEvent>): Promise<WatchInputEvent[]> {
  const events: WatchInputEvent[] = [];
  for (let index = 0; index < 40; index += 1) {
    events.push(await eventOf(watch));
    if (events.at(-1)?.type === 'result') break;
  }
  return events;
}

async function exhausted(watch: AsyncIterableIterator<WatchInputEvent>): Promise<void> {
  assert.deepEqual(await bounded(watch.next()), { done: true, value: undefined });
}

test('public history carries the committed reference and declarations as stored', async t => {
  const session = await new MessageSpace(t).open(toolThenFinal());
  await completed(session);
  const page = session.messages();
  assert.deepEqual(page.messages.map(message => message.role), ['user', 'assistant', 'tool', 'assistant']);
  const [user, declaration, receipt, answer] = page.messages;

  // No message without its own fact gains the key: nothing projects undefined
  // or null. The declaration adopts its batch's result, so it carries the
  // stored reference like every other assistant message; user and receipt
  // never do.
  for (const item of [user, receipt]) {
    assert.equal(Object.hasOwn(item, 'responseRef'), false);
    assert.equal(item.responseRef, undefined);
  }
  assert.equal(Object.hasOwn(user, 'toolCalls'), false);
  assert.equal(Object.hasOwn(receipt, 'toolCalls'), false);
  assert.equal(Object.hasOwn(answer, 'toolCalls'), false);

  // The declaration batch keeps its stored shape field by field, no more, no less.
  const saved = stored(session, declaration.index);
  assert.ok(Array.isArray(saved.toolCalls) && saved.toolCalls.length === 1);
  assert.deepEqual(Object.keys(saved.toolCalls[0]).sort(), ['arguments', 'callRef', 'id', 'name']);
  assert.deepEqual(declaration.toolCalls, saved.toolCalls);
  assert.equal(declaration.responseRef, saved.responseRef);
  assert.equal(receipt.callRef, declaration.toolCalls![0].callRef);

  // A tool receipt publishes exactly the pairing identity, not the stored clock
  // or the opening input. callId is the provider id of that callRef, never the
  // internal callRef itself.
  assert.deepEqual(Object.keys(receipt).sort(), ['callId', 'callRef', 'content', 'index', 'isError', 'name', 'role', 'turnId']);
  assert.equal(receipt.callId, declaration.toolCalls![0].id);
  assert.notEqual(receipt.callId, receipt.callRef);
  assert.equal(Object.hasOwn(receipt, 'createdAt'), false);
  assert.equal(Object.hasOwn(receipt, 'requestId'), false);
  for (const item of [user, declaration, answer]) {
    assert.equal(typeof item.createdAt, 'string');
    assert.equal(Object.hasOwn(item, 'callId'), false);
  }
  assert.equal(Object.hasOwn(declaration, 'responseRef'), true);
  assert.equal(Object.hasOwn(declaration, 'toolCalls'), true);
  assert.equal(typeof answer.responseRef, 'string');
  assert.deepEqual(Object.keys(page).sort(), ['branchId', 'head', 'messages', 'nextCursor', 'untilCommit']);

  // The declaration can sit on an earlier page. The receipt still names that
  // batch's provider id; the page shell stays {messages, nextCursor, ...}.
  const opened = session.messages({ limit: 2 });
  assert.equal(opened.messages.some(message => message.role === 'tool'), false);
  assert.equal(typeof opened.nextCursor, 'string');
  const followed = session.messages({ cursor: opened.nextCursor!, limit: 1 });
  assert.equal(followed.messages.length, 1);
  assert.equal(followed.messages[0].role, 'tool');
  assert.deepEqual(Object.keys(followed.messages[0]).sort(), Object.keys(receipt).sort());
  assert.equal(followed.messages[0].callId, declaration.toolCalls![0].id);
  assert.deepEqual(Object.keys(followed).sort(), Object.keys(page).sort());

  // The accepted answer exposes exactly the stored reference.
  const reference = stored(session, answer.index).responseRef;
  assert.equal(typeof reference, 'string');
  assert.equal(answer.responseRef, reference);

  // The projection copies: a reader cannot reach the stored batch or reference.
  declaration.toolCalls![0].name = 'reader changed';
  answer.responseRef = 'reader changed';
  assert.deepEqual(stored(session, declaration.index).toolCalls, saved.toolCalls);
  assert.equal(stored(session, answer.index).responseRef, reference);
  assert.deepEqual(session.messages().messages[1].toolCalls, saved.toolCalls);
  assert.equal(session.messages().messages[3].responseRef, reference);
});

test('watch message events deliver the same committed reference and declarations', async t => {
  const held = Promise.withResolvers<void>();
  const release = Promise.withResolvers<void>();
  t.after(() => release.resolve());
  let steps = 0;
  const protocol: ProviderProtocol = {
    async *stream(): AsyncGenerator<ModelEvent> {
      if (++steps === 1) {
        held.resolve();
        await release.promise;
        yield { type: 'result', text: '', stop: 'tools', toolCalls: [{ ...CALL }] };
        return;
      }
      yield { type: 'result', text: 'final 雪', stop: 'stop' };
    },
  };
  const session = await new MessageSpace(t).open(protocol);
  const submission = await session.submit('r1', 'go');
  await held.promise;
  const watch = session.watch({ requestId: 'r1' });
  release.resolve();
  const events = await drain(watch);
  const views = events.filter(event => event.type === 'message').map(event => event.message!);

  // Registered after the admission batch, the watcher receives the rest of the
  // turn's messages in physical order: declaration batch, receipt, answer.
  assert.deepEqual(views.map(view => view.role), ['assistant', 'tool', 'assistant']);
  const declaration = views[0];
  const receipt = views[1];
  const answer = views[2];
  assert.deepEqual(declaration.toolCalls, stored(session, declaration.index).toolCalls);
  assert.equal(Object.hasOwn(receipt, 'responseRef'), false);
  assert.equal(answer.responseRef, stored(session, answer.index).responseRef);

  // Each DTO is exactly the public history projection of its physical index.
  const page = session.messages();
  for (const view of views) assert.deepEqual(view, page.messages.find(item => item.index === view.index));
  await exhausted(watch);
  assert.equal((await bounded(submission.wait())).status, 'completed');
});

test('a cold reopen returns the same public message projection', async t => {
  const space = new MessageSpace(t);
  const session = await space.open(toolThenFinal());
  await completed(session);
  const before = session.messages();
  await space.close();
  const cold = await space.open(noSampling(), session.sessionId);
  assert.deepEqual(cold.messages(), before);
});
