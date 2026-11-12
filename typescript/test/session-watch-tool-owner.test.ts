/** F11 watch group owner: a tool item asks with its own notice's physical records.

    Every item of one watch group belongs to the same committed notice, so both
    kinds must prove the same committed owner: the activity item and each of its
    tool items ask their two metadata reads with the group's complete physical
    records — the map the activity item already proved — and never with the
    fixed branch's projection, whose `session` record can still name a previous
    owner at that seq.

    The discrimination is a host-controlled reader fixture, not a public owner
    transfer: a host raw `session` batch (legal JSON, no timeline node) revises
    the committed owner, the server is closed, and the same real journal is
    cold-opened as the owner that record now names. The server's own cold-open
    check accepts that journal, so the reader must not contradict it. A control
    group leaves the session record untouched and is delivered as before; the
    treatment group's activity item already succeeds on the unfixed reader while
    its tool item reports `forbidden`/403, because that item derived the owner
    from the fixed path instead of the notice.
*/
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
import type { ProviderProtocol } from '../src/llm/types.js';
import { captureHistory } from '../src/session/history.js';
import type { WatchActivityEvent } from '../src/session/watch.js';
import { PRINCIPAL, PROVIDER, ScriptedProtocol } from './fakes.js';
import type { AgentServer } from '../src/server/agentServer.js';

type Server = ReturnType<typeof createAgentServer>;
type Principal = { namespace: string; id: string };

const PARAMETERS = { type: 'object', properties: { value: { type: 'string' } } };
/** The committed owner this fixture starts with. */
const WRITER: Principal = { ...PRINCIPAL };
/** The other committed owner the controlled session revision names. */
const READER: Principal = { namespace: 'test', id: 'bob' };

/** One real volume whose server can be closed and cold-opened over the same journal. */
function volume(t: TestContext) {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-session-watch-tool-owner-'));
  const servers: Server[] = [];
  const sessionId = randomUUID();
  /** Open one server over that volume as one principal; `close()` is idempotent. */
  const open = (principal: Principal, protocol: ProviderProtocol) => {
    const server = createAgentServer({
      dataDir,
      channels: [defineInteractiveChannel({ name: 'chat', version: '1', model: 'prov/text', instructions: 'Main.', tools: ['work'] })],
      providers: [PROVIDER],
      registeredTools: [defineTool({ name: 'work', description: 'Work.', parameters: PARAMETERS, execute: args => args })],
      authorize: () => true,
      resolveCredential: () => 'secret',
      protocol,
    }) as AgentServer;
    servers.push(server);
    return { server, session: server.createSession({ channel: 'chat', sessionId, principal }) };
  };
  t.after(async () => {
    for (const server of servers) await server.close();
    rmSync(dataDir, { recursive: true, force: true });
  });
  return open;
}

/** One delivered item, bounded so a delivery that never resolves fails here. */
async function next(watch: AsyncIterableIterator<WatchEvent>): Promise<WatchEvent> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    return (await Promise.race([watch.next(), new Promise<never>((_, reject) => {
      timer = setTimeout(() => reject(new Error('watch tool owner test exceeded 3s')), 3000);
    })])).value as WatchEvent;
  } finally { clearTimeout(timer); }
}

/** One notice's activity item and exactly its own single tool item. */
async function group(watch: AsyncIterableIterator<WatchEvent>): Promise<{ activity: WatchActivityEvent; tool: ToolEvent }> {
  const first = await next(watch);
  assert.notEqual(first.type, 'tool');
  const second = await next(watch);
  assert.equal(second.type, 'tool');
  const activity = first as WatchActivityEvent;
  const tool = second as ToolEvent;
  // Both items belong to the same committed notice.
  assert.equal(tool.commitSeq, activity.commitSeq);
  return { activity, tool };
}

/** The `session` record's committed owner in one records map, as written. */
function ownerIn(records: ReadonlyMap<string, unknown>): unknown {
  const record = records.get('session') as { owner?: unknown } | undefined;
  assert.notEqual(record, undefined);
  return record?.owner;
}

test('a tool item asks with its own notice physical owner, not the fixed path owner', async t => {
  const open = volume(t);
  // One real turn with one committed tool call on the fixed path.
  const writer = open(WRITER, new ScriptedProtocol([
    { toolCalls: [{ id: '1', name: 'work', arguments: '{"value":"a"}' }] },
    { text: 'done' },
  ]));
  const submission = await writer.session.submit('r1', 'go');
  assert.equal((await submission.wait()).status, 'completed');
  await writer.session.whenIdle();
  const refs = [...writer.session.journal.records.keys()]
    .filter(key => key.startsWith('call:'))
    .map(key => key.slice('call:'.length));
  assert.equal(refs.length, 1);

  // Control: an ordinary host batch that leaves the session record alone. Both
  // items of this group already share the one committed owner.
  writer.session.commitBatch([{ id: 'probe:control', value: { at: 'control' } }]);
  const control = writer.session.watch();
  const unchanged = await group(control);
  assert.equal(unchanged.activity.type, 'snapshot');
  assert.equal(unchanged.tool.callRef, refs[0]);
  await control.return();

  // The controlled revision: the host commits the session record through the
  // public raw batch with another owner. It writes no timeline node, so the
  // fixed branch's projection keeps the earlier owner at this seq.
  const committed = writer.session.journal.records.get('session') as Record<string, unknown>;
  assert.equal((committed.owner as Principal).id, WRITER.id);
  writer.session.commitBatch([{ id: 'session', value: { ...committed, owner: READER } }]);
  await writer.server.close();

  // Cold-open the same real journal as the owner it now names: the server's own
  // check accepts it, so the reader must agree with that committed owner.
  const reader = open(READER, new ScriptedProtocol([{ text: 'idle' }]));
  assert.deepEqual(reader.session.principal, READER);
  assert.deepEqual(ownerIn(reader.session.journal.snapshot()), READER);
  // That same seq's fixed path still names the earlier owner: the map a tool
  // item must not ask with.
  const path = captureHistory(reader.session);
  assert.deepEqual(ownerIn(path.records), WRITER);
  // The original call record itself is untouched by the revision.
  assert.deepEqual([...path.records.keys()].filter(key => key.startsWith('call:')), [`call:${refs[0]}`]);

  const watch = reader.session.watch();
  const revised = await group(watch);
  assert.equal(revised.activity.type, 'snapshot');
  assert.equal(revised.tool.callRef, refs[0]);
  assert.equal(revised.tool.status, 'completed');
  await watch.return();
  assert.equal(reader.session.watchers.size, 0);
});
