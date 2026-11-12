import assert from 'node:assert/strict';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { randomUUID } from 'node:crypto';

import { createAgentServer, defineWorkflowChannel } from '../src/index.js';
import { FakeProtocol, makeInteractiveServer, PRINCIPAL, PROVIDER } from './fakes.js';
import type { AgentServer } from '../src/server/agentServer.js';

test('an empty rewound interactive branch has its own summary and preserves the old result', { timeout: 5000 }, async t => {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-s3-branch-view-'));
  const protocol = new FakeProtocol({ text: 'A result' });
  const server = makeInteractiveServer(dataDir, protocol);
  t.after(async () => {
    await server.close();
    rmSync(dataDir, { recursive: true, force: true });
  });

  const session = server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  const original = await session.submit('branch-view-a', 'A input');
  const originalResult = await original.wait();
  assert.deepEqual(originalResult, { status: 'completed', output: 'A result' });
  await session.whenIdle();

  const snapshot = session.safePoints();
  assert.ok(snapshot.branch !== null);
  const point = snapshot.items.find(item => item.kind === 'interactive-turn');
  assert.ok(point !== undefined);
  const fork = session.rewind({ operationId: 'branch-view-rewind', pointId: point.pointId, expectedHead: snapshot.branch });

  const bytesBeforeView = readFileSync(session.journal.path);
  const callsBeforeView = protocol.calls;
  const view = session.view();
  assert.deepEqual(view.branch, fork.branch);
  assert.notEqual(view.branch, fork.branch);
  assert.equal(view.status, 'open');
  assert.equal(view.active, false);
  assert.deepEqual(readFileSync(session.journal.path), bytesBeforeView);
  assert.equal(protocol.calls, callsBeforeView);
  assert.deepEqual(await original.wait(), originalResult);
});

test('a cold empty workflow fork stays idle until its own continuation is accepted', { timeout: 5000 }, async t => {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-s3-workflow-view-'));
  const started = Promise.withResolvers<void>();
  const release = Promise.withResolvers<void>();
  let holdContinuation = false;
  let executionDecision: boolean | null = true;
  const protocol = new FakeProtocol();
  const channel = defineWorkflowChannel({
    name: 'flow',
    version: '1',
    execute: { configurations: { ask: { model: 'prov/text', instructions: 'Advance.' } } },
    initial: content => ({ content }),
    advance: async (progress, context) => {
      if (progress.revision === 0) {
        context.save({ saved: true });
        return;
      }
      if (holdContinuation) {
        started.resolve();
        await release.promise;
      }
      context.finish(holdContinuation ? 'B result' : 'A result');
    },
  });
  const buildServer = () => createAgentServer({
    dataDir,
    channels: [channel],
    providers: [PROVIDER],
    protocol,
    authorize: access => access.action === 'execute' ? executionDecision : true,
    resolveCredential: () => 'secret',
  }) as AgentServer;
  let server = buildServer();
  const sessionId = randomUUID();
  const session = server.createSession({ channel: 'flow', sessionId, principal: PRINCIPAL });
  t.after(async () => {
    release.resolve();
    await server.close();
    rmSync(dataDir, { recursive: true, force: true });
  });

  const original = await session.submit('workflow-view-a', 'A input');
  const originalResult = await original.wait();
  await session.whenIdle();
  const point = session.safePoints().items.find(item => item.kind === 'workflow-checkpoint');
  assert.ok(point !== undefined);
  const current = session.safePoints().branch;
  assert.ok(current !== null);
  const branch = session.rewind({
    operationId: 'workflow-view-rewind',
    pointId: point.pointId,
    expectedHead: current,
  }).branch;

  await server.close();
  server = buildServer();
  const cold = server.createSession({ channel: 'flow', sessionId, principal: PRINCIPAL });
  const bytesBeforeView = readFileSync(cold.journal.path);
  const empty = cold.view();
  assert.deepEqual(empty.branch, branch);
  assert.equal(empty.status, 'open');
  assert.equal(empty.active, false);
  assert.equal(cold.recover(), false);
  assert.deepEqual(readFileSync(cold.journal.path), bytesBeforeView);
  assert.equal(protocol.calls, 0);

  holdContinuation = true;
  const continuation = await cold.continueWorkflow('workflow-view-b', { branchId: branch.branchId });
  await started.promise;
  const running = cold.view();
  assert.deepEqual(running.branch, cold.safePoints().branch);
  assert.equal(running.branch?.branchId, branch.branchId);
  assert.equal(running.status, 'accepted');
  assert.equal(running.active, true);

  release.resolve();
  assert.deepEqual(await continuation.wait(), { status: 'completed', output: 'B result' });
  await cold.whenIdle();
  const settled = cold.view();
  assert.equal(settled.status, 'completed');
  assert.equal(settled.active, false);
  assert.deepEqual(await original.wait(), originalResult);

  const currentBranch = cold.safePoints().branch;
  assert.ok(currentBranch !== null);
  executionDecision = null;
  const blockedBranch = cold.rewind({
    operationId: 'workflow-view-rewind-blocked',
    pointId: point.pointId,
    expectedHead: currentBranch,
  }).branch;
  const blocked = await cold.continueWorkflow('workflow-view-blocked', { branchId: blockedBranch.branchId });
  assert.deepEqual(await blocked.wait(), { status: 'blocked', code: 'authorization-unavailable' });
  await cold.whenIdle();
  const blockedView = cold.view();
  assert.equal(blockedView.branch?.branchId, blockedBranch.branchId);
  assert.equal(blockedView.status, 'blocked');
  assert.equal(blockedView.active, true);
  assert.deepEqual(await original.wait(), originalResult);
  assert.equal(protocol.calls, 0);
});
