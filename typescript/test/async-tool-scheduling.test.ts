/** Layer 2: Unified single-mode 5-lane async ToolScheduler, zero schema injection, ACK coalescing, and settled notices. */
import assert from 'node:assert/strict';
import test from 'node:test';
import { defineTool } from '../src/index.js';
import { makeProfile, makeTestServer, MockProtocol, tempDataDir } from './fakes.js';

test('unified single-mode async scheduling overlaps parallel calls, keeps host queue_id untouched, and delivers late results', async t => {
  const dataDir = tempDataDir(t, 'solaris-l2-sched-');
  let active = 0;
  let peak = 0;
  const bothStarted = Promise.withResolvers<void>();
  const releaseSlow = Promise.withResolvers<void>();
  const receivedArgs: unknown[] = [];

  const probeTool = defineTool({
    name: 'probe',
    description: 'Host tool owning queue_id and force_serial parameters.',
    parameters: {
      type: 'object',
      properties: {
        id: { type: 'integer' },
        queue_id: { type: 'string' },
        force_serial: { type: 'boolean' },
      },
      required: ['id'],
    },
    execute: async (args: { id: number; queue_id?: string; force_serial?: boolean }) => {
      receivedArgs.push(args);
      active += 1;
      peak = Math.max(peak, active);
      if (active === 2) bothStarted.resolve();
      if (args.id === 1) {
        await Promise.race([bothStarted.promise, new Promise(r => setTimeout(r, 1500))]);
      } else {
        await Promise.race([releaseSlow.promise, new Promise(r => setTimeout(r, 3000))]);
      }
      active -= 1;
      return { probeId: args.id, hostQueue: args.queue_id ?? null };
    },
  });

  let sawActiveOrLate = false;
  const protocol = new MockProtocol(async (request, _signal, callIndex) => {
    const tools = request.payload.tools ?? [];
    const probeSchema = tools.find(tool => tool.name === 'probe');
    assert.ok(probeSchema !== undefined);
    // Zero business schema injection & background_task absent
    assert.equal(tools.some(tool => tool.name === 'background_task'), false);
    const props = (probeSchema.parameters as { properties: Record<string, { type: string }> }).properties;
    assert.equal(props.queue_id?.type, 'string');
    assert.equal(props.force_serial?.type, 'boolean');

    const msgs = request.payload.messages;
    if (callIndex === 1) {
      // Clean first turn carries zero <tasks> notices (neither system nor event)
      assert.equal(msgs.some(m => m.role === 'system' && m.content.startsWith('<tasks ')), false);
      assert.equal(msgs.some(m => m.role === 'event' && m.event === 'tool_scheduling_results'), false);
      return {
        text: '',
        stop: 'tools',
        toolCalls: [
          { id: 'tc1', name: 'probe', arguments: '{"id":1,"queue_id":"biz-q1","force_serial":true}' },
          { id: 'tc2', name: 'probe', arguments: '{"id":2,"queue_id":"biz-q2"}' },
        ],
      };
    }

    const hasActiveTasks = msgs.some(
      m => m.role === 'event' && m.event === 'tool_scheduling_results' && m.content.startsWith('<tasks view="active"'),
    );
    const lateResultMsg = msgs.find(
      m => m.role === 'event' && m.event === 'tool_scheduling_results' && m.content.includes('"tool_scheduling_results"'),
    );
    const hasLateResults = lateResultMsg !== undefined;
    if (hasActiveTasks || hasLateResults) sawActiveOrLate = true;
    if (hasActiveTasks) releaseSlow.resolve();

    const sawProbe1 = msgs.some(m => m.content.includes('"probeId":1') || m.content.includes('\\"probeId\\":1'));
    const sawProbe2 = msgs.some(m => m.content.includes('"probeId":2') || m.content.includes('\\"probeId\\":2'));
    if (sawProbe1 && sawProbe2) {
      return { text: 'both-probes-complete', stop: 'stop' };
    }
    return { text: 'speculative-early-stop', stop: 'stop' };
  });

  const profile = makeProfile({
    id: 'sched-p',
    tools: ['probe'],
    toolScheduling: { maxConcurrentTools: 2 },
  });
  const server = await makeTestServer(dataDir, protocol, {
    profiles: [profile],
    registeredTools: [probeTool],
  });
  t.after(() => server.close());

  const session = await server.createSession({ profileId: 'sched-p' });
  await session.submit('probe both');
  await session.whenIdle();

  assert.equal(peak, 2, 'two concurrent calls must overlap');
  assert.equal(sawActiveOrLate, true);
  assert.deepEqual(
    [...receivedArgs].sort((a, b) => (a as { id: number }).id - (b as { id: number }).id),
    [
      { id: 1, queue_id: 'biz-q1', force_serial: true },
      { id: 2, queue_id: 'biz-q2' },
    ],
  );
  const turns = session.turns('main');
  assert.equal(turns[0]!.status, 'completed');
  if (turns[0]!.status === 'completed') {
    assert.equal(turns[0]!.output, 'both-probes-complete');
  }
  await session.close();
});

test('serialTools execute strictly serially without overlapping', async t => {
  const dataDir = tempDataDir(t, 'solaris-l2-serial-');
  let active = 0;
  let peak = 0;
  const order: number[] = [];

  const serialTool = defineTool({
    name: 'db_migrate',
    description: 'Exclusive serial migration.',
    parameters: { type: 'object', properties: { step: { type: 'integer' } }, required: ['step'] },
    execute: async (args: { step: number }) => {
      active += 1;
      peak = Math.max(peak, active);
      order.push(args.step);
      await new Promise(r => setTimeout(r, 40));
      active -= 1;
      return { done: args.step };
    },
  });

  const protocol = new MockProtocol([
    {
      text: '',
      stop: 'tools',
      toolCalls: [
        { id: 'm1', name: 'db_migrate', arguments: '{"step":1}' },
        { id: 'm2', name: 'db_migrate', arguments: '{"step":2}' },
      ],
    },
    { text: 'migrated', stop: 'stop' },
  ]);

  const profile = makeProfile({
    id: 'serial-p',
    tools: ['db_migrate'],
    toolScheduling: { maxConcurrentTools: 4, serialTools: ['db_migrate'] },
  });
  const server = await makeTestServer(dataDir, protocol, {
    profiles: [profile],
    registeredTools: [serialTool],
  });
  t.after(() => server.close());

  const session = await server.createSession({ profileId: 'serial-p' });
  await session.submit('migrate');
  await session.whenIdle();

  assert.equal(peak, 1);
  assert.deepEqual(order, [1, 2]);
  await session.close();
});
