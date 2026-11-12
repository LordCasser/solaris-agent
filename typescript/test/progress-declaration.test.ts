/** Progress callbacks are declarations; assembly never evaluates their result. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { createAgentServer, defineWorkflowChannel, defineLoopChannel, ServiceError } from '../src/index.js';
import type { WorkflowChannelInput, WorkflowProgressProjection } from '../src/definitions/workflowChannel.js';
import { PRINCIPAL, PROVIDER } from './fakes.js';
import type { AgentServer } from '../src/server/agentServer.js';

for (const kind of ['workflow', 'loop'] as const) {
  const base: WorkflowChannelInput = {
    name: kind, version: '1', execute: { configurations: { main: { model: 'prov/text', instructions: 'Probe.' } } },
    initial: () => { throw new Error('unexpected initial'); },
    advance: () => { throw new Error('unexpected advance'); },
  };
  const define = (input: WorkflowChannelInput) => kind === 'workflow'
    ? defineWorkflowChannel(input) : defineLoopChannel({ ...input, intervalMs: 1000 });

  test(`${kind} omits absent and undefined progress declarations`, () => {
    assert.equal(Object.hasOwn(define(base), 'progress'), false);
    assert.equal(Object.hasOwn(define({ ...base, progress: undefined }), 'progress'), false);
  });

  test(`${kind} rejects nonfunction progress without calling business callbacks`, () => {
    for (const progress of [null, false, true, 0, 1, '', 'callback', {}, [], { then() { throw new Error('unexpected then'); } }]) {
      assert.throws(() => define({ ...base, progress } as unknown as WorkflowChannelInput),
        (value: unknown) => value instanceof ServiceError && value.code === 'invalid-progress' && value.status === 400);
    }
  });

  test(`${kind} retains sync and async function references through real session creation without evaluation`, async t => {
    let calls = 0;
    const sync: WorkflowProgressProjection = checkpoint => {
      calls += 1;
      return { revision: checkpoint.revision, round: checkpoint.round, state: checkpoint.state };
    };
    const asyncProjection: WorkflowProgressProjection = async checkpoint => {
      calls += 1;
      return { revision: checkpoint.revision };
    };
    const trap = () => { throw new Error('unexpected dispatch'); };
    for (const progress of [sync, asyncProjection]) {
      const dataDir = mkdtempSync(join(tmpdir(), 'solaris-progress-declaration-'));
      const channel = define({ ...base, progress });
      assert.equal(channel.progress, progress);
      const server = createAgentServer({ dataDir, channels: [channel], providers: [PROVIDER], authorize: () => true,
        resolveCredential: trap, protocol: { stream: trap } }) as AgentServer;
      t.after(async () => { await server.close(); rmSync(dataDir, { recursive: true, force: true }); });
      const session = server.createSession({ channel: channel.name, sessionId: randomUUID(), principal: PRINCIPAL });
      assert.ok(session.channel.kind === 'workflow' || session.channel.kind === 'loop');
      assert.equal(session.channel.progress, progress);
      assert.equal(session.journal.seq, 1);
      assert.equal(calls, 0);
      await server.close();
    }
    assert.equal(calls, 0);
  });
}
