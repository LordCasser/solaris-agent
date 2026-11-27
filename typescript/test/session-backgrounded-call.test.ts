/** A committed handoff as the public Session reads settle it: facts, activity and watch.

    Every case drives the real public Session handle over a real server and a
    real Journal. The runtime that hands a call to the background is a
    separate change with its own cases; the one internal write here stages
    the writer's handoff batch through the session's own business boundary
    (`appendBusiness`) and is marked in place. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { createAgentServer, defineInteractiveChannel, defineTool } from '../src/index.js';
import type { WatchEvent } from '../src/index.js';
import type { ToolEvent } from '../src/core/surface/toolEvents.js';
import { messageChange } from '../src/core/conversation/conversation.js';
import { toolReceiptMessage } from '../src/core/tool/records.js';
import type { ToolDefinition } from '../src/definitions/tool.js';
import type { ModelEvent, ProviderProtocol } from '../src/llm/types.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Session } from '../src/session/session.js';
import type { WatchActivityEvent } from '../src/session/watch.js';
import { now } from '../src/util/time.js';
import { FakeProtocol, PRINCIPAL, PROVIDER, ScriptedProtocol } from './fakes.js';

const PARAMETERS = { type: 'object', properties: { value: { type: 'string' } } };
const SCOPE = { requestId: 'r1', conversationId: 'main' };

async function bounded<T>(promise: Promise<T>): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    return await Promise.race([promise, new Promise<never>((_, reject) => {
      timer = setTimeout(() => reject(new Error('handoff session test exceeded 3s')), 3000);
    })]);
  } finally { clearTimeout(timer); }
}

/** One delivered notice: its activity item, then exactly its own `count` tool items. */
async function groupOf(watch: AsyncIterableIterator<WatchEvent>, count: number): Promise<{ activity: WatchActivityEvent; tools: ToolEvent[] }> {
  const activity = (await bounded(watch.next())).value as WatchActivityEvent;
  assert.notEqual(activity.type, 'tool');
  const tools: ToolEvent[] = [];
  for (let index = 0; index < count; index += 1) {
    const event = (await bounded(watch.next())).value as ToolEvent;
    assert.equal(event.type, 'tool');
    assert.equal(event.commitSeq, activity.commitSeq);
    tools.push(event);
  }
  return { activity, tools };
}

/** The next physical index of the main conversation's history. */
function nextIndex(session: Session): number {
  let next = 0;
  for (const key of session.journal.records.keys()) {
    const matched = /^message:(\d+)$/.exec(key);
    if (matched !== null) next = Math.max(next, Number(matched[1]) + 1);
  }
  return next;
}

/** One real server per open, all over one data directory, so a later open is a cold replay. */
function workspace(t: TestContext, tool: ToolDefinition) {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-session-backgrounded-'));
  const servers: AgentServer[] = [];
  const channel = defineInteractiveChannel({ name: 'chat', version: '1', model: 'prov/text', instructions: 'Main.', tools: ['work'] });
  const identity = { channel: channel.name, sessionId: randomUUID(), principal: { ...PRINCIPAL } };
  t.after(async () => {
    for (const server of servers) await server.close();
    rmSync(dataDir, { recursive: true, force: true });
  });
  return {
    open: (protocol: ProviderProtocol): Session => {
      const server = createAgentServer({
        dataDir, channels: [channel],
        providers: [{ ...PROVIDER, models: [{ ...PROVIDER.models[0], contextTokens: 262144, maxOutputTokens: 200 }] }],
        registeredTools: [tool], authorize: () => true, resolveCredential: () => 'secret', protocol,
      }) as AgentServer;
      servers.push(server);
      return server.createSession(identity) as Session;
    },
    close: (): Promise<void> => bounded(servers.at(-1)!.close()),
  };
}

test('a committed handoff settles in facts, activity and watch, and a cold open parses it as handed off', { timeout: 5000 }, async t => {
  const gate = Promise.withResolvers<void>();
  const started = Promise.withResolvers<void>();
  t.after(() => gate.resolve());
  const held = defineTool({ name: 'work', description: 'Held.', parameters: PARAMETERS, sources: ['original'], execute: () => {
    started.resolve();
    return gate.promise.then(() => 'late');
  } });
  const toolCall: ModelEvent = { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: 'w', name: 'work', arguments: '{}' }] };
  const { open, close } = workspace(t, held);
  const session = open(new ScriptedProtocol([toolCall, { text: 'done' }]));
  const submission = await session.submit('r1', 'go');
  await bounded(started.promise);
  const [callId, dispatch] = [...session.journal.records].find(([id]) => id.startsWith('call:'))!;
  const running = dispatch as Record<string, unknown>;
  const callRef = callId.slice('call:'.length);
  const { turnId, requestId } = running as { turnId: string; requestId: string };
  assert.equal(running.status, 'running');

  const watch = session.watch();
  const before = await groupOf(watch, 1);
  assert.equal(before.activity.type, 'snapshot');
  assert.deepEqual([before.activity.conversations[0].status, before.activity.conversations[0].activity, before.tools[0].status],
    ['working', 'tool', 'running']);

  // The writer's handoff batch: the dispatch's own record, settled as handed
  // off, and its single receipt in the same commit.
  const receipt = toolReceiptMessage(nextIndex(session), callRef, 'work', JSON.stringify({ status: 'backgrounded', taskId: callRef }),
    false, now(), requestId, turnId);
  session.appendBusiness([{ id: callId, value: { ...running, status: 'backgrounded' } }, messageChange(receipt)]);
  const handoffSeq = session.journal.seq;

  const settled = session.toolFacts(SCOPE).items;
  assert.deepEqual(settled, [{ callRef, name: 'work', status: 'backgrounded', turnId, conversationId: 'main', prepared: { value: {} } }]);
  // The dispatch is still tool work this process holds; that no longer makes it a foreground tool.
  assert.deepEqual([...session.activeToolCalls], [callRef]);
  const live = session.activity().conversations[0];
  assert.deepEqual([live.status, live.activity, live.toolCalls], ['working', 'waiting', 1]);
  const after = await groupOf(watch, 1);
  assert.equal(after.activity.type, 'activity');
  assert.equal(after.activity.commitSeq, handoffSeq);
  assert.deepEqual([after.activity.conversations[0].status, after.activity.conversations[0].activity], ['working', 'waiting']);
  assert.deepEqual([after.tools[0].callRef, after.tools[0].status, after.tools[0].commitSeq, after.tools[0].finishedAt],
    [callRef, 'backgrounded', handoffSeq, null]);
  await watch.return();

  // The stop that ends the turn leaves the committed handoff alone: still one
  // receipt, and no later state written back onto the original call.
  await session.cancel();
  assert.equal((await bounded(submission.wait())).status, 'cancelled');
  assert.deepEqual(session.toolFacts(SCOPE).items, settled);
  assert.equal(session.messages().messages.filter(message => message.role === 'tool' && message.callRef === callRef).length, 1);
  gate.resolve();
  await close();

  // Cold open replays the stored record through the call parser; nothing is dispatched.
  const coldProtocol = new FakeProtocol();
  const cold = open(coldProtocol);
  assert.deepEqual(cold.toolFacts(SCOPE).items, settled);
  const row = cold.activity().conversations[0];
  assert.deepEqual([row.status, row.activity], ['cancelled', 'idle']);
  const coldWatch = cold.watch();
  const snapshot = await groupOf(coldWatch, 1);
  assert.equal(snapshot.activity.type, 'snapshot');
  assert.deepEqual([snapshot.tools[0].callRef, snapshot.tools[0].status, snapshot.tools[0].finishedAt], [callRef, 'backgrounded', null]);
  await coldWatch.return();
  assert.equal(coldProtocol.calls, 0);
});
